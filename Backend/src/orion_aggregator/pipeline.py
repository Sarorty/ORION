"""Оркестратор конвейера: очередь → загрузка → сборка ленты → журнал.

Урок предшественника, прямо определяющий границу транзакций ниже (Task 9
brief, §Context, пункт D1): воркер падал МЕЖДУ скачиванием и коммитом —
задача переподхватывалась, страница скачивалась заново, и метрика
«повторных скачиваний одной страницы ≤ 1,05» ломалась не воротами
(классификатором), а очередью. Отсюда — две независимые границы:

1. `claim()` коммитится СРАЗУ И ОТДЕЛЬНО от обработки задач, которые он
   выдал. Аренда обязана остаться реальной, даже если обработка одной из
   выданных задач упадёт, — иначе задача тихо откатилась бы обратно в
   READY вместо того, чтобы повиснуть в RUNNING до истечения аренды, и
   симулированное падение воркера (см. тесты) перестало бы быть падением:
   `reap_expired` было бы попросту нечего реанимировать.
2. Запись каждой отдельной задачи (RawItem/Fetch/Publication/Decision) и её
   `complete()` коммитятся ОДНИМ вызовом `session.commit()` — в одной и той
   же транзакции. Если обработка задачи бросает исключение до этого
   коммита, транзакция откатывается целиком: blob уже мог быть записан на
   диск (адресация по содержимому делает повторную запись не-операцией —
   Р1 задачи 8), но ни одна строка БД не оказывается наполовину
   зафиксированной.

`Pipeline.run_once` открывает ОДНУ сессию из `session_factory` на весь
вызов и использует `session.commit()`/`session.rollback()` как границы
для (1) и (2) выше, вместо того чтобы открывать отдельное соединение под
каждый шаг: `Source`, созданный тестом через ту же сессию (см.
`tests/pipeline/conftest.py`), должен быть виден задачам этой же сессии
без промежуточного commit; если та же сессия ловит незакоммиченные записи
между шагами savepoint'ами (см. `tests/conftest.py`), `session.commit()`
внутри одного теста освобождает savepoint данного шага, а последующий
`session.rollback()` откатывает только НЕЗАВЕРШЁННЫЙ шаг — ровно то
поведение, которое требуется здесь (проверено эмпирически при подготовке
задачи: релиз одного savepoint'а не откатывается более поздним rollback'ом
к другому savepoint'у).

Ревью задачи 9 (Finding 2): `queue` принимается как абстрактный
`queue.protocol.TaskQueue`, а не как конкретный `PostgresTaskQueue`, —
`Pipeline` не импортирует и не конструирует конкретную реализацию нигде.
Коммит остаётся полностью в руках `Pipeline` (см. выше) — он держит
`session` и вызывает `session.commit()`/`session.rollback()` сам; `queue`
лишь исполняет SQL НА ЭТОЙ ЖЕ сессии, что и остальные записи задачи, и не
обязан уметь коммитить сам себя. Вызывающий код (в тестах —
`tests/pipeline/conftest.py`) обязан связать `queue` и `session_factory`
с ОДНОЙ и той же сессией — иначе `queue.complete()` окажется в другой
транзакции, чем записи задачи, и решение 7 задачи (комментарий выше)
нарушится. `Pipeline` этого не проверяет и не может: `TaskQueue` — Protocol,
у него физически нет метода, которым можно было бы сверить сессию.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.collectors.feed import collect_feed
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.fetching.downloader import Downloader, FetchResult
from orion_aggregator.journal import DecisionJournal, PipelineStage
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import PublicationRepository
from orion_aggregator.models.raw_item import RawItem, RawItemKind
from orion_aggregator.models.source import Source
from orion_aggregator.queue.protocol import ClaimedTask, TaskKind, TaskQueue, TaskSpec
from orion_aggregator.storage.protocol import BlobStore

_CLAIM_KINDS: list[TaskKind] = [TaskKind.COLLECT_LIST, TaskKind.FETCH_PAGE]
_CLAIM_BATCH_SIZE = 8
"""Сколько задач берётся за один вызов `run_once`. Число не влияет на
корректность — каждая задача всё равно обрабатывается в собственной
транзакции (см. докстринг модуля), — только на то, сколько задач рискует
остаться в RUNNING при падении посреди пачки."""

_SOURCE_RULES_VERSION = 1
"""Этап 0 не содержит специфичных для источника правил разбора — версия
зафиксирована на 1 до появления такого механизма на более поздних этапах."""


class SessionContext(Protocol):
    """То немногое, что `Pipeline` требует от результата `session_factory()`
    — форма `async with maker() as session: ...`. Обычный
    `AsyncSession`, будучи и сам себе асинхронным контекстным менеджером
    (`__aenter__` возвращает `self`), этому протоколу удовлетворяет "как
    есть"; тестовая фабрика может отдавать ОДНУ и ту же сессию на все
    вызовы, оборачивая её в `contextlib.asynccontextmanager`, ничего не
    закрывая на выходе (см. `tests/pipeline/conftest.py`)."""

    async def __aenter__(self) -> AsyncSession: ...

    async def __aexit__(self, *exc_info: object) -> bool | None: ...


class Pipeline:
    """Связывает очередь, хранилище, загрузчик и журнал решений в один
    проход обработки источника: от точки входа до публикации или
    типизированного отказа."""

    def __init__(
        self,
        session_factory: Callable[[], SessionContext],
        queue: TaskQueue,
        blobs: BlobStore,
        downloader: Downloader,
        config_snapshot_id: int,
        settings: Settings,
    ) -> None:
        self._session_factory = session_factory
        self._queue = queue
        self._blobs = blobs
        self._downloader = downloader
        self._config_snapshot_id = config_snapshot_id
        # Используется только для длительности аренды claim() (task_lease_s)
        # — сам `queue` уже сконструирован вызывающим кодом со своими
        # настройками (в т.ч. default_host_interval_ms), Pipeline их не
        # видит и не обязан видеть.
        self._settings = settings

    async def enqueue_source(self, source: Source) -> uuid.UUID:
        """Ставит в очередь `COLLECT_LIST` для источника.

        Всё, что нужно обработчику задачи, кладётся в `payload` заранее —
        `_process_collect_list` ниже намеренно не перечитывает строку
        `Source` из БД внутри своей транзакции: обработка задачи может
        оказаться на ДРУГОМ соединении (в проде — обычно так и есть), для
        которого строка, ещё не закоммиченная тем соединением, что вызвало
        `enqueue_source`, попросту не существует.
        """
        entry_point = source.entry_point_url
        normalized_entry = normalize_url(entry_point)
        async with self._session_factory() as session:
            task_id = await self._queue.enqueue(
                TaskSpec(
                    kind=TaskKind.COLLECT_LIST,
                    source_id=source.id,
                    url_normalized=None,
                    host=normalized_entry.host if normalized_entry is not None else None,
                    payload={"entry_point_url": entry_point},
                )
            )
            await session.commit()
            return task_id

    async def run_once(self, worker_id: str) -> int:
        """Захватывает пачку задач и обрабатывает их одну за другой.

        Возвращает 0, когда очередь пуста, — этим завершается цикл
        `while (n := await pipeline.run_once(...)):` (критерий готовности
        этапа 0).
        """
        async with self._session_factory() as session:
            claimed = await self._queue.claim(
                worker_id,
                _CLAIM_KINDS,
                limit=_CLAIM_BATCH_SIZE,
                lease=timedelta(seconds=self._settings.task_lease_s),
            )
            # Аренда коммитится ОТДЕЛЬНО и НЕМЕДЛЕННО (см. докстринг
            # модуля, п.1): падение обработки одной из выданных задач ниже
            # не должно откатывать сам факт того, что она была выдана.
            await session.commit()

            for task in claimed:
                journal = DecisionJournal(session, self._config_snapshot_id)
                try:
                    if task.kind is TaskKind.COLLECT_LIST:
                        await self._process_collect_list(session, journal, task)
                    else:
                        await self._process_fetch_page(session, journal, task)
                    await self._queue.complete(task.id)
                    # complete() — В ТОЙ ЖЕ транзакции, что и записи этой
                    # задачи (см. докстринг модуля, п.2): один
                    # `session.commit()` на весь блок.
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise
            return len(claimed)

    async def _process_collect_list(
        self, session: AsyncSession, journal: DecisionJournal, task: ClaimedTask
    ) -> None:
        entry_point_url = str(task.payload["entry_point_url"])
        result = await self._downloader.fetch(entry_point_url)
        entry_point_normalized = normalize_url(entry_point_url)
        await journal.record(
            stage=PipelineStage.COLLECT,
            outcome=result.outcome,
            reason=_fetch_reason(result, subject="точка входа источника"),
            source_id=task.source_id,
            url_normalized=entry_point_normalized.value if entry_point_normalized else None,
            url_raw=entry_point_url,
            source_rules_version=_SOURCE_RULES_VERSION,
        )
        if result.outcome is not Outcome.ACCEPTED or result.blob is None:
            return

        content = await self._blobs.get(result.blob.sha256)
        collected = collect_feed(content, result.final_url)
        if collected.skipped:
            # Решение 4 задачи: вызывающий узнаёт, сколько ссылок не
            # нормализовалось, и обязан это зажурналировать, а не молча
            # потерять — ровно так терялись ошибки разбора у предшественника.
            await journal.record(
                stage=PipelineStage.COLLECT,
                outcome=Outcome.NOT_AN_ARTICLE,
                reason=(
                    f"{collected.skipped} ссылок(и) записей ленты "
                    "не нормализовались и пропущены"
                ),
                source_id=task.source_id,
                url_normalized=None,
                url_raw=entry_point_url,
                source_rules_version=_SOURCE_RULES_VERSION,
            )

        for entry in collected.entries:
            already_known = await session.execute(
                select(RawItem.id).where(RawItem.url_normalized == entry.url_normalized).limit(1)
            )
            is_duplicate = already_known.scalar_one_or_none() is not None

            # RawItem пишется ВСЕГДА, вне зависимости от исхода ворот —
            # это сырая запись факта «мы это видели» (см. models/raw_item.py),
            # а не решение о том, стоит ли её обрабатывать дальше.
            session.add(
                RawItem(
                    source_id=task.source_id,
                    kind=RawItemKind.FEED_ENTRY,
                    url_raw=entry.url_raw,
                    url_normalized=entry.url_normalized,
                    payload=entry.payload,
                )
            )

            if is_duplicate:
                # Ворота этапа 0 намеренно минимальны (решение 5 задачи):
                # нормализовать адрес и отсеять уже известный по
                # `url_normalized`. Ничего больше — настоящие ворота
                # появятся этапом 3.
                await journal.record(
                    stage=PipelineStage.GATE,
                    outcome=Outcome.DUPLICATE_BY_URL,
                    reason="адрес уже был обнаружен в предыдущем обходе источника",
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    url_raw=entry.url_raw,
                    source_rules_version=_SOURCE_RULES_VERSION,
                )
                continue

            entry_host = normalize_url(entry.url_normalized)
            await self._queue.enqueue(
                TaskSpec(
                    kind=TaskKind.FETCH_PAGE,
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    host=entry_host.host if entry_host is not None else None,
                    payload={"url_raw": entry.url_raw},
                )
            )

    async def _process_fetch_page(
        self, session: AsyncSession, journal: DecisionJournal, task: ClaimedTask
    ) -> None:
        url = task.url_normalized
        if url is None:
            # Контракт очереди это гарантирует (FETCH_PAGE всегда ставится
            # с url_normalized — см. `_process_collect_list` выше), но
            # mypy об этом не знает; узкое исключение вместо молчаливого
            # пропуска некорректной задачи.
            raise ValueError(f"задача FETCH_PAGE {task.id} без url_normalized")
        url_raw = str(task.payload.get("url_raw", url))

        result = await self._downloader.fetch(url)

        fetch_row = Fetch(
            source_id=task.source_id,
            url_normalized=url,
            final_url=result.final_url,
            status_code=result.status_code,
            response_headers=result.headers,
            content_sha256=result.blob.sha256 if result.blob is not None else None,
            content_size=result.blob.size if result.blob is not None else None,
            elapsed_ms=result.elapsed_ms,
            cascade_step=result.cascade_step,
            outcome=result.outcome,
        )
        session.add(fetch_row)
        await session.flush()

        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=result.outcome,
            reason=_fetch_reason(result, subject="страница"),
            source_id=task.source_id,
            url_normalized=url,
            url_raw=url_raw,
            source_rules_version=_SOURCE_RULES_VERSION,
        )

        repo = PublicationRepository(session)
        await repo.upsert(
            source_id=task.source_id,
            url_normalized=url,
            url_raw=url_raw,
            outcome=result.outcome,
            fetch_id=fetch_row.id,
            content_sha256=result.blob.sha256 if result.blob is not None else None,
        )


def _fetch_reason(result: FetchResult, *, subject: str) -> str:
    """Общая формулировка причины для стадий COLLECT и FETCH — обе просто
    докладывают исход `Downloader.fetch`, различаясь только тем, ЧТО
    именно было загружено (`subject`: «точка входа источника» / «страница»)."""
    if result.outcome is Outcome.ACCEPTED:
        return f"{subject} получен(а) и принят(а) по содержанию"
    return f"{subject} не принят(а), исход: {result.outcome.value}"
