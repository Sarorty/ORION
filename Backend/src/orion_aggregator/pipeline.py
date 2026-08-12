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
   зафиксированной. Отказ упавшей задачи (`fail()` плюс запись причины в
   журнал решений) пишется ПОСЛЕ этого отката — своей, третьей транзакцией,
   и обработка пачки продолжается со следующей задачи: исключение одной
   задачи не должно стоить всех остальных (аудит этапа 0, находка 4.2, и
   комментарий в `run_once`).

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
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol
from urllib.parse import urljoin

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.collectors.feed import collect_feed
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup, group_of
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.fetching.downloader import Downloader, FetchResult
from orion_aggregator.journal import DecisionJournal, PipelineStage
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication, PublicationRepository
from orion_aggregator.models.raw_item import RawItem, RawItemKind
from orion_aggregator.models.source import Source
from orion_aggregator.queue.protocol import (
    ClaimedTask,
    FailResult,
    TaskKind,
    TaskQueue,
    TaskSpec,
    TaskStatus,
)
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

_TASK_STAGES: dict[TaskKind, PipelineStage] = {
    TaskKind.COLLECT_LIST: PipelineStage.COLLECT,
    TaskKind.FETCH_PAGE: PipelineStage.FETCH,
}
"""Узел конвейера, к которому относится задача каждого вида. Нужен записи об
отказе задачи, упавшей с исключением: своей стадии у такого отказа нет —
исключение могло случиться на любом шаге обработки, — а стадия задачи
известна всегда."""

_MAX_ERROR_CHARS = 300
"""Сообщение исключения в причине отказа обрезается: `Decision.reason` —
`TEXT` без предела, но причина читается человеком в общем ряду с остальными,
и трассировка чужой библиотеки на несколько килобайт делает журнал
нечитаемым, не добавляя к диагнозу ничего сверх типа исключения и первой
строки сообщения."""

_TERMINAL_GROUPS: frozenset[OutcomeGroup] = frozenset(
    {OutcomeGroup.TAKEN, OutcomeGroup.NOT_MATERIAL}
)
"""Группы исходов, на которых разбор адреса ОКОНЧЕН: «материал взят» и
«материал оказался не тем». Группы 3-4 («взять не удалось», «извлечь не
удалось») терминальными НЕ являются — §3 плана называет группу 3
«изменился внешний мир, повод посмотреть», а не «отбросить окончательно»
(сверка 3.1, ответ 1)."""

_TERMINAL_OUTCOMES: tuple[Outcome, ...] = tuple(
    outcome for outcome in Outcome if group_of(outcome) in _TERMINAL_GROUPS
)
"""Множество терминальных исходов ВЫЧИСЛЯЕТСЯ из `domain.outcomes`, а не
перечисляется здесь строками: список исходов уже дважды дрейфовал (последним
добавился `response_too_large`), и перечисление разошлось бы с ним молча —
новый исход просто не попал бы ни под одну ветку."""


@dataclass(frozen=True, slots=True)
class RoundResult:
    """Исход одного круга обработчика (Р1).

    Число захваченных задач само по себе не отвечает на вопрос, ради
    которого воркер его спрашивает: ноль означает и «очередь пуста», и «все
    готовые задачи отсеяны воротами хоста». Цикл
    `while (n := await run_once(...))`, стоявший в документах этапа 0 как
    критерий готовности, при боевом интервале ворот (2000 мс) обрабатывает
    одну задачу и останавливается, оставив полку пустой.
    """

    claimed: int
    settled: int
    """Сколько задач круга покинуло очередь ПО ДЕЙСТВИЮ САМОГО КРУГА:
    успешно завершённые его `complete()` плюс умершие на его `fail()` по
    исчерпании попыток. Отличается от `claimed` на те, что ушли в повтор.

    Считается по СУДЬБЕ задачи, а не по группе исхода, и разница не
    словесная: «терминальный исход» (`_TERMINAL_GROUPS` выше) — суждение о
    МАТЕРИАЛЕ, и страница, ответившая 503, даёт исход нетерминальной группы,
    хотя задача завершена и из очереди ушла. Определение через группу отдало
    бы этот счётчик маршрутизации исходов, которая меняется отдельно и
    смысл счётчика менять не должна.

    «ПО ДЕЙСТВИЮ САМОГО КРУГА» — вторая половина определения, и она столь же
    существенна. Очередь вправе ОТКАЗАТЬ кругу: `complete()` возвращает
    `False`, а `fail()` — `FailResult(recorded=False, ...)`, если задача уже
    не наша (Р2). За таким отказом стоит ровно одно из двух: задачу перехватил
    другой воркер — тогда её судьбу отчитает он, — либо её похоронил такт
    обслуживания по истечении аренды, и тогда она уже уехала в
    `ReapResult.dead`, откуда её смерть и попадёт в журнал решений. Засчитав
    такую задачу ещё и здесь, круг посчитал бы ОДНУ смерть дважды на двух
    разных поверхностях отчётности — и приёмочные метрики раздулись бы ровно
    на разницу.

    Поэтому отвергнутое очередью действие не считается ничем, и `dead` сама по
    себе основанием не является: она означает лишь, что задача мертва, а не
    что её похоронил этот круг. Обе стороны закреплены прогоном
    (`tests/pipeline/test_round_result.py`), потому что различие видно только
    в поведении, а не в типах."""
    next_ready_at: datetime | None
    """Считается в КОНЦЕ круга, вызовом `TaskQueue.next_ready_at` — после
    того, как круг поставил порождённые им задачи. Значение, взятое при
    захвате, устарело бы к этому моменту."""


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

    async def enqueue_source(self, source: Source) -> uuid.UUID | None:
        """Ставит в очередь `COLLECT_LIST` для источника. `None` — живая
        задача обхода этого источника по этому же адресу уже стоит (Р4):
        планировщик обхода на медленном источнике поставил бы вторую, пока
        первая ещё в работе, и источник опрашивался бы вдвое чаще заявленного.

        Задача обхода НЕСЁТ АДРЕС ТОЧКИ ВХОДА, и это не украшение: на нём
        держится и её уникальность (частичный индекс не видит задачу с NULL —
        NULL в PostgreSQL различны), и вход задачи 10 во вложенные карты
        сайта. Если нормализация не состоялась (битый адрес в реестре,
        неподдерживаемая схема), ключом становится адрес КАК ЕСТЬ — тот же
        выбор и по той же причине, что уже сделан для `Fetch.url_normalized` в
        `_process_collect_list`: ключ похуже несравнимо лучше отсутствующего.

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
                    url_normalized=(
                        normalized_entry.value if normalized_entry is not None else entry_point
                    ),
                    host=normalized_entry.host if normalized_entry is not None else None,
                    # Исходный адрес — КАК ЕСТЬ, не нормализованный: по нему
                    # реально уйдёт запрос (`_process_collect_list` читает
                    # `payload["entry_point_url"]`), а нормализация — функция
                    # сравнения и сознательно теряет информацию.
                    url_raw=entry_point,
                    payload={"entry_point_url": entry_point},
                )
            )
            await session.commit()
            return task_id

    async def run_once(self, worker_id: str) -> RoundResult:
        """Захватывает пачку задач, обрабатывает их одну за другой и
        возвращает ИСХОД круга (Р1).

        Цикл `while (n := await pipeline.run_once(...)):`, который документы
        этапа 0 приводили как критерий готовности, НЕВЕРЕН и здесь отменён.
        Ноль захваченных задач не означает пустую очередь: `claim()` отбирает
        кандидатов с предикатом `hg.next_allowed_at <= clock_timestamp()`,
        поэтому ноль возвращается и тогда, когда все готовые задачи отсеяны
        воротами хоста. При боевом интервале (2000 мс) такой цикл
        обрабатывает одну задачу и останавливается, оставив полку пустой.
        Вместо него — цикл, который спит до `RoundResult.next_ready_at` и
        останавливается только на `None`.

        `claimed` считает ВСЕ выданные задачи, включая упавшие: пачка
        обработана до конца в любом случае, а исход каждой задачи виден в
        журнале решений и в её `last_outcome`, а не в этом числе. `settled`
        считает только те, что покинули очередь ПО ДЕЙСТВИЮ ЭТОГО КРУГА, —
        успешно завершённые и умершие по исчерпании попыток; ушедшая в
        повтор задача не считается, как не считается и та, чьё завершение или
        отказ очередь отвергла (задача уже не наша — Р2). Полное определение
        со всеми оговорками — у поля `RoundResult.settled`, и при любом
        расхождении управляет оно.
        """
        settled = 0
        async with self._session_factory() as session:
            claim_result = await self._queue.claim(
                worker_id,
                _CLAIM_KINDS,
                limit=_CLAIM_BATCH_SIZE,
                lease=timedelta(seconds=self._settings.task_lease_s),
            )
            # Аренда коммитится ОТДЕЛЬНО и НЕМЕДЛЕННО (см. докстринг
            # модуля, п.1): падение обработки одной из выданных задач ниже
            # не должно откатывать сам факт того, что она была выдана.
            await session.commit()

            for task in claim_result.tasks:
                journal = DecisionJournal(session, self._config_snapshot_id)
                try:
                    if task.kind is TaskKind.COLLECT_LIST:
                        await self._process_collect_list(session, journal, task)
                    else:
                        await self._process_fetch_page(session, journal, task)
                    completed = await self._queue.complete(task.id, worker_id)
                    # complete() — В ТОЙ ЖЕ транзакции, что и записи этой
                    # задачи (см. докстринг модуля, п.2): один
                    # `session.commit()` на весь блок.
                    await session.commit()
                    # Задача покинула очередь — считается ПОСЛЕ коммита, а не
                    # до: незакоммиченное завершение задачи не факт. `False`
                    # от `complete()` (задача уже не наша — Р2) считается
                    # несостоявшимся завершением: очередь эту задачу не
                    # отпускала, и `settled` расти не имеет права. Записи
                    # задачи при этом остаются закоммиченными и потерей не
                    # являются — повторная обработка того же адреса
                    # идемпотентна (`PublicationRepository.upsert`, адресация
                    # копий по SHA-256). Запись такого случая в журнал
                    # появляется в задаче 4 вместе со стадией QUEUE.
                    if completed:
                        settled += 1
                except Exception as error:  # noqa: BLE001
                    # Перехват намеренно слепой, и `noqa` выше стоит именно
                    # поэтому: любое исключение обработки одной задачи — это
                    # ровно тот случай, ради которого написана эта ветка, а
                    # перечислить заранее, чем именно упадёт разбор чужого
                    # HTML, нельзя. `BLE001` молчит, когда исключение
                    # пробрасывают дальше, — но пробрасывать его здесь и
                    # значит вернуть находку 4.2.
                    #
                    # Исключение одной задачи НЕ прекращает обработку пачки
                    # (аудит этапа 0, находка 4.2). Раньше здесь стоял
                    # `raise`: задачи, стоявшие в пачке ПОСЛЕ отравленной, не
                    # обрабатывались вовсе — при том что `claim()` уже сжёг
                    # им попытку, а `reap_expired`/`fail` не двигают
                    # `run_after`, поэтому порядок выдачи от раунда к раунду
                    # один и тот же и отравленная задача каждый раз снова
                    # оказывалась впереди. Хвост пачки детерминированно
                    # доезжал до `dead`, не оставив ни строки `fetch`, ни
                    # записи в журнале, ни публикации: потерянное не попадало
                    # НИ В ЧИСЛИТЕЛЬ, НИ В ЗНАМЕНАТЕЛЬ приёмочных метрик, и
                    # метрика улучшалась ровно тем, что мы потеряли материал.
                    #
                    # Порядок ниже существенен: `rollback` откатывает
                    # незавершённую транзакцию задачи целиком (см. докстринг
                    # модуля, п.2), и только ПОСЛЕ него сессия годится для
                    # записи отказа. `fail()` и запись в журнал коммитятся
                    # вместе, одной транзакцией: отказ без причины в журнале
                    # — та же молчаливая потеря, только на один шаг позже.
                    await session.rollback()
                    outcome_of_failure = await self._record_task_failure(
                        session, task, worker_id, error
                    )
                    await session.commit()
                    # Умершая задача очередь ПОКИНУЛА, вернувшаяся в повтор —
                    # нет. Судьба берётся у очереди (`fail()` применяет порог
                    # попыток), а не пересчитывается здесь. Отказ, который
                    # очередь НЕ ПРИНЯЛА (`recorded is False` — задача уже не
                    # наша), очередь никуда не двигал вовсе, поэтому не
                    # считается ничем: сама по себе `dead` в этом случае
                    # означает лишь, что задача умерла раньше и не в этом
                    # круге.
                    if outcome_of_failure.recorded and outcome_of_failure.status is TaskStatus.DEAD:
                        settled += 1
                    continue

            # ПОСЛЕ обработки пачки и последнего коммита, а не при захвате:
            # круг сам порождает задачи (обход листинга ставит FETCH_PAGE), и
            # значение, взятое в начале, отчиталось бы о пустой очереди при
            # непочатых задачах — см. `TaskQueue.next_ready_at`.
            next_ready_at = await self._queue.next_ready_at(_CLAIM_KINDS)
            return RoundResult(
                claimed=len(claim_result.tasks),
                settled=settled,
                next_ready_at=next_ready_at,
            )

    async def _record_task_failure(
        self, session: AsyncSession, task: ClaimedTask, worker_id: str, error: Exception
    ) -> FailResult:
        """Отказ задачи, упавшей с исключением: возврат в очередь (или смерть
        по исчерпании попыток) плюс запись причины в журнал решений.

        Исход — `UNKNOWN_FAILURE` (группа 4, «извлечь не удалось»): всё, что
        `Downloader` умеет назвать, он уже назвал типизированным исходом и
        исключением не бросает, — сюда попадает ровно то, чему мы имени не
        нашли. Это и есть та доля, которую меряет `generic_outcome_share`;
        прятать её под именуемым исходом значило бы ослепить метрику,
        заведённую ровно для «мы систематически не умеем назвать, что
        произошло».

        Запись делается на КАЖДОМ падении, а не только на последнем (когда
        задача умирает): промежуточные попытки иначе не видны нигде, кроме
        `task.attempts`, а смерть задачи — не одномоментное событие, а итог
        серии одинаковых отказов, который по одной последней записи не
        восстановить. Признак «задача умерла» при этом стоит в `details`
        отдельным полем, а не выводится из текста причины.
        """
        # Текст отказа идёт И в очередь (`task.last_error`), И в журнал
        # решений ниже (аудит этапа 0, находка 6.1): в журнале он часть
        # причины, по которой считаются метрики, а в строке очереди — ответ
        # на вопрос «чем упала ВОТ ЭТА задача» тому, кто смотрит на очередь, а
        # не на журнал. Тип исключения стоит перед сообщением: сообщение
        # бывает пустым, тип — никогда.
        result = await self._queue.fail(
            task.id,
            worker_id,
            Outcome.UNKNOWN_FAILURE,
            None,
            error=f"{type(error).__name__}: {_short_error(error)}",
        )
        journal = DecisionJournal(session, self._config_snapshot_id)
        if not result.recorded:
            # `fail()` отказался трогать задачу: к моменту вызова она была уже
            # не `running` либо числилась за другим воркером — аренда истекла и
            # её реанимировал `reap_expired`, её перехватил другой воркер или
            # она уже завершена (см. queue/postgres.py, Р-владелец-задачи).
            # Написать здесь «возвращена в очередь» значило бы соврать журналу,
            # по которому считаются метрики, — ровно та болезнь
            # предшественника, ради которой журнал и заведён.
            fate = (
                "отказ в очередь не записан: задача уже не принадлежала этому "
                f"воркеру (статус {result.status.value})"
            )
        elif result.status is TaskStatus.DEAD:
            fate = "попытки исчерпаны, задача переведена в dead и больше не будет выполнена"
        else:
            # `recorded` означает, что оператор отработал, а он пишет ровно два
            # статуса — DEAD или READY; ветка выше забрала первый.
            fate = "задача возвращена в очередь для повторной попытки"
        await journal.record(
            stage=_TASK_STAGES[task.kind],
            outcome=Outcome.UNKNOWN_FAILURE,
            reason=(
                f"обработка задачи {task.kind.value} прервана исключением "
                f"{type(error).__name__} на попытке {task.attempts}: "
                f"{_short_error(error)}; {fate}"
            ),
            source_id=task.source_id,
            url_normalized=task.url_normalized,
            # Исходный адрес — ИЗ КОЛОНКИ захваченной задачи (`ClaimedTask.
            # url_raw`), а не разбором её `payload`. До Р4 здесь стояла
            # функция `_task_url_raw`, SQL-двойник которой жил в очереди: две
            # копии одного разбора, уже разъезжавшиеся на порядке ключей,
            # пустой строке и не-строковых значениях. Обе сняты — путь
            # сторожа аренды (`DeadTask.url_raw`) и этот путь читают теперь
            # одну и ту же колонку.
            url_raw=task.url_raw,
            source_rules_version=_SOURCE_RULES_VERSION,
            details={
                "task_id": str(task.id),
                "task_kind": task.kind.value,
                # Читается тестами и будущими метриками как признак смерти:
                # текст причины для этого не годится, он для человека. Стоит
                # ФАКТИЧЕСКИЙ статус из `FailResult`, в том числе когда отказ
                # записан не был, — предположение о судьбе задачи в журнал
                # попасть не имеет права.
                "task_status": result.status.value,
                "attempts": task.attempts,
                "error_type": type(error).__name__,
            },
        )
        # Судьба задачи возвращается вызывающему целиком, обеими половинами:
        # `run_once` считает по ней `RoundResult.settled` (задача, ушедшая в
        # повтор, очередь не покинула; отказ, который очередь не приняла, её
        # не двигал вовсе), и пересчитывать порог попыток на своей стороне он
        # не имеет права — иначе `task_max_attempts` сравнивался бы в двух
        # местах и мог бы разъехаться.
        return result

    async def _process_collect_list(
        self, session: AsyncSession, journal: DecisionJournal, task: ClaimedTask
    ) -> None:
        entry_point_url = str(task.payload["entry_point_url"])
        result = await self._downloader.fetch(entry_point_url)
        entry_point_normalized = normalize_url(entry_point_url)

        # Строка слоя загрузок пишется и здесь, на стадии COLLECT, — тем же
        # набором полей, что и на стадии FETCH_PAGE (аудит этапа 0, находка
        # 5.1). Раньше при успешной загрузке ленты тело попадало в хранилище
        # копий, а ссылаться на него было нечему: `final_url`, `status_code`,
        # `response_headers`, `elapsed_ms`, `fetched_at`, `cascade_step` —
        # всё, что решение Р4 требует хранить рядом с телом, — для лент не
        # сохранялось нигде. Единственным следом оставалась запись журнала, в
        # которой стоит адрес ИЗ РЕЕСТРА: переезд точки входа на другой адрес
        # (урок §3.5) по данным не восстанавливался, а слой загрузок был слеп
        # к целой стадии — на редко публикующем источнике вплоть до всех
        # запросов разом.
        #
        # Пишется ВСЕГДА, до и независимо от исхода, — ровно как в
        # `_process_fetch_page`: слой загрузок хранит попытки, а не успехи,
        # и `elapsed_ms` неудавшейся загрузки ленты для здоровья источника
        # значит не меньше удавшейся.
        session.add(
            _fetch_row(
                source_id=task.source_id,
                # `url_normalized` в схеме NOT NULL, а нормализация может не
                # состояться (точка входа с неподдерживаемой схемой, битый
                # адрес в реестре). Тогда ключом становится адрес КАК ЕСТЬ:
                # строка с ненормализованным ключом хуже нормализованной, но
                # несравнимо лучше отсутствующей — потерять единственный след
                # загрузки из-за того, что адрес некрасив, значит вернуть
                # ровно ту слепоту, которую эта запись и лечит.
                url_normalized=(
                    entry_point_normalized.value
                    if entry_point_normalized is not None
                    else entry_point_url
                ),
                result=result,
            )
        )
        await session.flush()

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
            #
            # Исход — `UNKNOWN_FAILURE` (группа 4, «извлечь не удалось»), а
            # не `NOT_AN_ARTICLE` (группа 2, «материал оказался не тем»):
            # ссылка, которую МЫ не сумели нормализовать, — это наш провал
            # разбора, а не суждение о материале, и приёмка тот же самый
            # случай уже называет так же (`classify.classify_body`: «тип не
            # назван, не смогли определить» → `UNKNOWN_FAILURE`). Материал
            # при этом не теряется (`url_normalized=None`, публикации нет),
            # но группа решает, попадёт ли запись в `generic_outcome_share`
            # — метрику, заведённую ровно чтобы ловить «мы систематически не
            # умеем назвать, что произошло». Под группой 2 собственные
            # провалы разбора не попадали в неё ни числителем, ни
            # знаменателем: смысл групп расходился между двумя файлами.
            await journal.record(
                stage=PipelineStage.COLLECT,
                outcome=Outcome.UNKNOWN_FAILURE,
                reason=(
                    f"{collected.skipped} ссылок(и) записей ленты не нормализовались и пропущены"
                ),
                source_id=task.source_id,
                url_normalized=None,
                url_raw=entry_point_url,
                source_rules_version=_SOURCE_RULES_VERSION,
            )

        # Дедупликация ВНУТРИ одного прохода — по множеству в памяти (ответ 1,
        # пункт 3): одна лента может содержать две записи с одним
        # нормализованным адресом (например, тот же адрес с меткой рассылки в
        # параметрах), а публикации, по которой ворота ниже узнали бы дубль,
        # в этот момент ещё нет ни у одной из них — она появится только после
        # выполнения задачи FETCH_PAGE. Без множества обе записи встали бы в
        # очередь и обе были бы скачаны.
        seen_in_this_pass: set[str] = set()

        for entry in collected.entries:
            # RawItem пишется ВСЕГДА, вне зависимости от исхода ворот —
            # это сырая запись факта «мы это видели» (см. models/raw_item.py),
            # а не решение о том, стоит ли её обрабатывать дальше.
            #
            # `id` задаётся здесь, а не колоночным default'ом при вставке
            # (аудит этапа 0, находка 6.2): он нужен ниже, в payload задачи
            # FETCH_PAGE, ДО того как строка попадёт в базу, — иначе пришлось
            # бы делать `flush()` на каждую запись ленты ради одного значения.
            raw_item_id = uuid.uuid4()
            session.add(
                RawItem(
                    id=raw_item_id,
                    source_id=task.source_id,
                    kind=RawItemKind.FEED_ENTRY,
                    url_raw=entry.url_raw,
                    url_normalized=entry.url_normalized,
                    payload=entry.payload,
                )
            )

            # Ворота спрашивают о РЕШЕНИИ, а не о СВИДЕТЕЛЬСТВЕ (сверка 3.1,
            # ответ 1). Раньше здесь стоял запрос к `raw_item` — «эта ссылка
            # уже появлялась в листинге», — но `raw_item` пишется всегда, до
            # и независимо от того, чем кончится загрузка: одна временная
            # сетевая ошибка (503, таймаут, ограничение частоты) навсегда
            # выбрасывала публикацию, потому что на следующем обходе адрес
            # уже «известен» и отклоняется как дубль. `raw_item` — сырой
            # слой, запись факта появления ссылки; вопрос ворот другой:
            # «мы уже разобрались с этим адресом окончательно?» Ответ на него
            # живёт в `publication`, и только у исходов ТЕРМИНАЛЬНЫХ групп
            # (см. `_TERMINAL_OUTCOMES`): публикация с исходом групп 3-4
            # означает «адрес ещё не разобран», и адрес ставится в очередь
            # заново. Проверка исхода дублирует условие, при котором
            # публикация вообще создаётся (см. `_process_fetch_page`), — это
            # намеренно: публикацию может создать и другой путь (более
            # поздний этап, ручной ввод), а инвариант ворот не должен
            # зависеть от чужой дисциплины.
            reason: str | None = None
            if entry.url_normalized in seen_in_this_pass:
                reason = "адрес уже встречался в этой же ленте на этом проходе"
            elif await self._is_settled(session, entry.url_normalized):
                reason = "адрес уже разобран: на полке есть публикация с терминальным исходом"
            seen_in_this_pass.add(entry.url_normalized)

            if reason is not None:
                await journal.record(
                    stage=PipelineStage.GATE,
                    outcome=Outcome.DUPLICATE_BY_URL,
                    reason=reason,
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    url_raw=entry.url_raw,
                    source_rules_version=_SOURCE_RULES_VERSION,
                )
                continue

            entry_host = normalize_url(entry.url_normalized)
            # Исходный адрес, ДОСТРОЕННЫЙ от финального адреса ленты, — тот же
            # самый, что уезжает в `payload` ниже. Два места, одно значение:
            # колонка `task.url_raw` — ключ записи о смерти задачи (её читают
            # оба пути — сторож аренды и `fail()`), а `payload` остаётся
            # соглашением конвейера с самим собой (`_process_fetch_page`).
            request_url = urljoin(result.final_url, entry.url_raw)
            queued = await self._queue.enqueue(
                TaskSpec(
                    kind=TaskKind.FETCH_PAGE,
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    host=entry_host.host if entry_host is not None else None,
                    # В payload кладётся адрес, по которому реально уйдёт
                    # запрос (см. `_process_fetch_page`), поэтому он обязан
                    # быть абсолютным: `FeedEntry.url_raw` — ссылка из ленты
                    # КАК ЕСТЬ, и она бывает относительной (абсолютной
                    # `collect_feed` делает только нормализованную форму).
                    # База — ФИНАЛЬНЫЙ адрес загрузки ленты, тот же, от
                    # которого достраивался `url_normalized` (урок §3.5:
                    # достройка от адреса конфигурации теряла поддомен и
                    # превращала все ссылки в 404). Нормализация при этом НЕ
                    # применяется — она функция сравнения, см. ниже.
                    #
                    # `raw_item_id` едет здесь же (аудит этапа 0, находка 6.2):
                    # публикацию создаёт ДРУГАЯ задача в ДРУГОЙ транзакции, и
                    # связать её с сырьём постфактум нечем — совпадение
                    # `url_normalized` не тождество (одна ссылка приходит из
                    # разных источников и обходов, строк сырья на один адрес
                    # бывает несколько). Строка сырья и эта задача коммитятся
                    # одной транзакцией, поэтому к моменту, когда задача будет
                    # выдана, строка уже есть — FK выполним.
                    payload={
                        "url_raw": request_url,
                        "raw_item_id": str(raw_item_id),
                    },
                    url_raw=request_url,
                )
            )
            if queued is None:
                # Живая задача на этот адрес уже стоит (Р4). Это РЕШЕНИЕ
                # ворот, и оно обязано попасть в журнал: журнал ведётся по
                # УВИДЕННЫМ адресам, а не по поставленным задачам, и молчание
                # здесь сделало бы повторный обход листинга невидимым — ровно
                # та слепота, из-за которой у предшественника полнота сбора
                # ссылок была 21,4%.
                #
                # Проверка `seen_in_this_pass` выше остаётся и срабатывает
                # раньше: у неё своя, более точная причина («адрес уже
                # встречался в этой же ленте»). Индекс — ВТОРАЯ линия, та, что
                # держит инвариант между разными проходами и разными
                # воркерами, где множества в памяти одного прохода нет.
                await journal.record(
                    stage=PipelineStage.GATE,
                    outcome=Outcome.DUPLICATE_BY_URL,
                    reason="живая задача на этот адрес уже стоит",
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    url_raw=entry.url_raw,
                    source_rules_version=_SOURCE_RULES_VERSION,
                )

    async def _is_settled(self, session: AsyncSession, url_normalized: str) -> bool:
        """Разобран ли адрес окончательно — есть ли публикация с исходом
        терминальной группы. Это и есть предикат ворот (см. вызов выше).

        Фильтр по `_TERMINAL_OUTCOMES` НЕ избыточен, хотя и выглядит таковым:
        живого пути к нетерминальной публикации сегодня нет (его закрывает
        проверка группы в `_process_fetch_page`), но схема такую строку
        принимает молча — CHECK на `publication.outcome` перечисляет весь
        словарь исходов, а не только терминальные, — и создать её может любой
        другой путь (более поздний этап, ручной ввод, ремонтный скрипт). Как
        только строка появилась, предикат без фильтра отвечает True, ворота
        выдают `duplicate_by_url`, а `upsert` с его `DO NOTHING` переписать
        её уже не может: адрес закрыт навсегда и молча. Это ровно дефект 3.1
        сверки, один раз уже стоивший потерянных статей.

        Снятие фильтра роняет
        `tests/pipeline/test_gate_and_request_address.py::
        test_the_gate_predicate_closes_an_address_only_on_a_terminal_outcome`
        — тест кладёт нетерминальную публикацию напрямую через репозиторий,
        поэтому проверяет предикат сам по себе, а не в композиции с соседним
        стражем.
        """
        settled = await session.execute(
            select(Publication.id)
            .where(
                Publication.url_normalized == url_normalized,
                Publication.outcome.in_(_TERMINAL_OUTCOMES),
            )
            .limit(1)
        )
        return settled.scalar_one_or_none() is not None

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

        # В сеть уходит ИСХОДНЫЙ адрес, не нормализованный (сверка 3.2,
        # ответ 2). §4 плана требует нормализовать «до любых сравнений» —
        # про сравнения, не про адрес запроса: `normalize_url` принудительно
        # переписывает схему на https, снимает завершающий слэш, выбрасывает
        # параметры вроде `ref` и переупорядочивает остальные, то есть
        # сознательно теряет информацию ради сравнимости. Точка входа
        # источника запрашивается по исходному адресу с самого начала
        # (см. `_process_collect_list`) — теперь конвейер симметричен.
        # `url_normalized` остаётся ключом дедупликации и значением
        # `Fetch.url_normalized`; перенаправление, если исходный адрес на
        # него ответит, фиксируется в `Fetch.final_url`.
        result = await self._downloader.fetch(url_raw)

        fetch_row = _fetch_row(source_id=task.source_id, url_normalized=url, result=result)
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

        if group_of(result.outcome) not in _TERMINAL_GROUPS:
            # Неудачная загрузка НЕ создаёт строку на полке (ответ 1, пункт 2):
            # исходы групп «взять не удалось» и «извлечь не удалось» — не
            # решение об адресе, а сообщение о том, что решения пока нет.
            # Строка `fetch` и запись в журнале выше сохраняют факт попытки
            # целиком, так что не теряется ничего; полка хранит материал, а
            # не следы неудач. Попутно это обезвреживает `DO NOTHING` в
            # `upsert`: строки-пустышки с чужим исходом и пустым
            # `content_sha256`, которую нельзя переписать и которая навсегда
            # закрывала бы адрес для ворот, больше не возникает.
            return

        repo = PublicationRepository(session)
        await repo.upsert(
            source_id=task.source_id,
            url_normalized=url,
            url_raw=url_raw,
            outcome=result.outcome,
            raw_item_id=_task_raw_item_id(task),
            fetch_id=fetch_row.id,
            content_sha256=result.blob.sha256 if result.blob is not None else None,
        )


def _fetch_row(*, source_id: uuid.UUID | None, url_normalized: str, result: FetchResult) -> Fetch:
    """Строка слоя загрузок по итогу одной попытки — ОДНА на обе стадии.

    Общий конструктор, а не два одинаковых списка полей на COLLECT и
    FETCH_PAGE (аудит этапа 0, находка 5.1): именно расхождение двух стадий
    и было дефектом — у одной набор полей был полным, у другой строки не было
    вовсе. Пока набор один на обе, разъехаться им нечем.

    Ни одно поле здесь не необязательно, хотя схема почти всё разрешает
    оставить пустым (находка 7.5): `response_headers` — единственное место,
    где живут `etag`/`last-modified`/`content-type` ответа, а на них строится
    условный GET этапа 1, которым держится приёмочный порог `refetch_ratio`;
    `cascade_step` — единственный признак, каким шагом каскада получено тело;
    `elapsed_ms` — единственный источник для здоровья источника. Их нельзя
    переснять позже: страницы меняются.
    """
    return Fetch(
        source_id=source_id,
        url_normalized=url_normalized,
        final_url=result.final_url,
        status_code=result.status_code,
        response_headers=result.headers,
        content_sha256=result.blob.sha256 if result.blob is not None else None,
        content_size=result.blob.size if result.blob is not None else None,
        elapsed_ms=result.elapsed_ms,
        cascade_step=result.cascade_step,
        outcome=result.outcome,
    )


def _short_error(error: Exception) -> str:
    """Первая строка сообщения исключения, обрезанная до `_MAX_ERROR_CHARS`.
    Пустое сообщение (`raise OSError()`) заменяется на «без сообщения»:
    `DecisionJournal.record` отклоняет пустую причину, а причина собирается
    из этой строки."""
    message = str(error).strip().splitlines()
    first = message[0].strip() if message else ""
    if not first:
        return "без сообщения"
    if len(first) > _MAX_ERROR_CHARS:
        return first[:_MAX_ERROR_CHARS] + "…"
    return first


def _task_raw_item_id(task: ClaimedTask) -> uuid.UUID | None:
    """Строка сырья, из которой выросла эта задача, — если задача её несёт.

    Читается защитно и МОЛЧА даёт `None` на всём, что не разбирается,
    — по асимметрии цены (правило `fetching/classify.py`). Отсутствующая
    связь стоит одной непроставленной ссылки: публикация всё равно создаётся,
    материал не теряется. Исключение здесь стоило бы самой публикации:
    payload у задачи один и тот же на каждой попытке, поэтому отказ был бы
    детерминированным — задача доехала бы до `dead`, а адрес остался бы без
    материала совсем.

    Задачи, поставленные ДО появления этой связи, законно приходят без ключа:
    очередь переживает перезапуск (в том числе развёртывание новой версии),
    и на момент выкатки в ней лежат задачи старой формы.
    """
    payload = task.payload if isinstance(task.payload, dict) else {}
    raw = payload.get("raw_item_id")
    if raw is None:
        return None
    try:
        return uuid.UUID(str(raw))
    except ValueError:
        return None


def _fetch_reason(result: FetchResult, *, subject: str) -> str:
    """Общая формулировка причины для стадий COLLECT и FETCH — обе просто
    докладывают исход `Downloader.fetch`, различаясь только тем, ЧТО
    именно было загружено (`subject`: «точка входа источника» / «страница»)."""
    if result.outcome is Outcome.ACCEPTED:
        return f"{subject} получен(а) и принят(а) по содержанию"
    return f"{subject} не принят(а), исход: {result.outcome.value}"
