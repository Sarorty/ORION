"""Общие фикстуры вертикального среза (задача 9): смоделированный HTTP,
загрузчик, хранилище с возможностью симулировать падение, и сам `Pipeline`.

Ни один тест этого пакета не обращается к сети — весь HTTP замощен
`httpx.MockTransport` поверх файлов из `tests/fixtures/http/`, прочитанных
с диска (решение 9 задачи).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.fetching.robots import RobotsGate
from orion_aggregator.journal import ConfigSnapshotRegistry, drop_decision_partitions_older_than
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import Pipeline, SessionContext
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskStatus
from orion_aggregator.storage.filesystem import FilesystemBlobStore
from orion_aggregator.storage.protocol import BlobRef, BlobStore

pytestmark = pytest.mark.asyncio

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"


def _load_fixture(name: str) -> bytes:
    return (_FIXTURES_DIR / name).read_bytes()


# ---------------------------------------------------------------------------
# HTTP-транспорт: маршруты по точному URL, отданные из файлов на диске.
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Route:
    status_code: int
    content_type: str
    body: bytes | None = None
    stream: httpx.AsyncByteStream | None = None
    extra_headers: dict[str, str] = field(default_factory=dict)
    unreachable: bool = False
    """Хост не отвечает ВООБЩЕ: транспорт бросает `httpx.ConnectError`, а не
    отдаёт код ответа. Маршрутом кода ответа этого не выразить, а ветка нужна
    настоящая: и `Downloader` (`source_unreachable`), и ворота вежливости
    (`unreachable` — полный запрет по RFC 9309 §2.3.1.4) рождаются именно из
    исключения транспорта, а не из статуса."""


class _TrackingByteStream(httpx.AsyncByteStream):
    """Отдаёт содержимое несколькими чанками и запоминает, сколько из них
    реально было потреблено, — единственный способ ДОКАЗАТЬ (а не
    предположить), что `Downloader` прерывает чтение потока ПОСРЕДИ него,
    не дочитывая тело до конца, когда превышен потолок размера."""

    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks
        self.consumed_chunks = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            self.consumed_chunks += 1
            yield chunk

    @property
    def total_chunks(self) -> int:
        return len(self._chunks)


@pytest.fixture
def huge_body_stream() -> _TrackingByteStream:
    # 20 чанков по 1024 байта = 20 КиБ — заведомо больше тестового потолка
    # (см. фикстуру `settings`: max_response_bytes=4096), но достаточно
    # маленько, чтобы тест оставался быстрым.
    return _TrackingByteStream([b"x" * 1024 for _ in range(20)])


_OVERSIZED_ENTRY_FEED = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<feed xmlns="http://www.w3.org/2005/Atom">'
    "<title>Лента с одной огромной статьёй</title>"
    "<id>https://a.example/oversized-feed/</id>"
    "<updated>2026-08-01T00:00:00Z</updated>"
    "<entry>"
    "<title>Огромная статья</title>"
    '<link href="https://a.example/huge" rel="alternate"/>'
    "<id>https://a.example/huge</id>"
    "<published>2026-08-01T00:00:00Z</published>"
    "</entry>"
    "</feed>"
).encode()
"""Лента с ЕДИНСТВЕННОЙ записью, указывающей на `/huge` (см. `_Route` ниже,
маршрут отдаёт тело через `huge_body_stream`, больше тестового потолка
размера). Существует для проверки, что превышение потолка размера,
случившееся при обработке `FETCH_PAGE`, доходит до строк `fetch`/
`publication`/`decision` как `RESPONSE_TOO_LARGE`, а не `UNKNOWN_FAILURE`
(ревью задачи 9, Finding 1) — изолированного теста `Downloader` для этого
недостаточно: нарушение жило именно в том, как `Pipeline` прокидывает
`result.outcome` дальше."""


@pytest.fixture
def http_routes(huge_body_stream: _TrackingByteStream) -> dict[str, _Route]:
    html = "text/html; charset=utf-8"
    return {
        "https://a.example/feed/": _Route(
            200, "application/atom+xml; charset=utf-8", body=_load_fixture("unit42_feed.xml")
        ),
        # С завершающим "/" — ровно так, как записи стоят в `unit42_feed.xml`:
        # FETCH_PAGE запрашивает ИСХОДНЫЙ адрес из payload задачи, а не
        # нормализованный (сверка 3.2, ответ 2), а `normalize_url` этот слэш
        # снимает (domain/url.py, _normalize_path). Маршруты намеренно
        # замощены ТОЛЬКО по исходной форме: запрос по нормализованной
        # ("…/campaign-one") маршрута не найдёт и получит 404 — то есть
        # тесты этого пакета падают, если конвейер снова начнёт ходить в сеть
        # по ключу дедупликации.
        "https://a.example/blog/campaign-one/": _Route(
            200, html, body=_load_fixture("unit42_article_1.html")
        ),
        "https://a.example/blog/campaign-two/": _Route(
            200, html, body=_load_fixture("unit42_article_2.html")
        ),
        "https://a.example/blog/campaign-three/": _Route(
            200, html, body=_load_fixture("unit42_article_3.html")
        ),
        # Случай предшественника (§3.7): «не найдено», отданное с кодом 200.
        "https://a.example/gone": _Route(200, html, body=_load_fixture("not_found.html")),
        # Интерстишиал защиты от роботов — заголовок cf-mitigated ЕСТЬ,
        # статус необычный (403), тело — характерные маркеры.
        "https://a.example/bot-protected": _Route(
            403,
            html,
            body=_load_fixture("bot_protection.html"),
            extra_headers={"cf-mitigated": "managed_challenge"},
        ),
        "https://a.example/x": _Route(200, html, body=_load_fixture("unit42_article_1.html")),
        "https://a.example/huge": _Route(200, html, stream=huge_body_stream),
        "https://a.example/oversized-feed/": _Route(
            200, "application/atom+xml; charset=utf-8", body=_OVERSIZED_ENTRY_FEED
        ),
    }


@pytest.fixture
def recorded_requests() -> list[httpx.Request]:
    return []


def _make_handler(
    routes: dict[str, _Route], recorded: list[httpx.Request]
) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        recorded.append(request)
        route = routes.get(str(request.url))
        if route is None:
            return httpx.Response(
                404, content=b"not mapped in test fixture", headers={"content-type": "text/plain"}
            )
        if route.unreachable:
            raise httpx.ConnectError("симулированный отказ соединения", request=request)
        headers = {"content-type": route.content_type, **route.extra_headers}
        if route.stream is not None:
            return httpx.Response(route.status_code, stream=route.stream, headers=headers)
        return httpx.Response(route.status_code, content=route.body or b"", headers=headers)

    return handler


@pytest_asyncio.fixture
async def http_client(
    http_routes: dict[str, _Route], recorded_requests: list[httpx.Request], settings: Settings
) -> AsyncIterator[httpx.AsyncClient]:
    # Клиент собирается ТОЙ ЖЕ фабрикой, что и в проде
    # (`fetching.client.make_http_client`), а не своим вызовом конструктора с
    # своими параметрами: иначе тесты конвейера проверяли бы объект, который
    # никогда не уходит в сеть, и расхождение параметров прода с тестовыми
    # осталось бы незамеченным — ровно то, чем стали находки 6.3 и 6.4.
    transport = httpx.MockTransport(_make_handler(http_routes, recorded_requests))
    async with make_http_client(settings, transport=transport) as client:
        yield client


# ---------------------------------------------------------------------------
# Настройки, хранилище (с возможностью симулировать падение), загрузчик.
# ---------------------------------------------------------------------------


@pytest.fixture
def settings() -> Settings:
    """Боевой интервал ворот, а не ноль (Р1).

    Ноль был поставлен этапом 0 ради плотного цикла `while (n := await
    run_once(...))` и ровно этим скрывал поломку: при боевом значении падают
    18 тестов конвейера из 36 (измерено при подготовке задачи 1). Значение
    берётся из умолчания самого `Settings`, а не константой 2000: иначе
    расхождение теста с боевой настройкой снова стало бы невидимым, а `.env`
    разработчика молча меняло бы смысл всех тестов пакета.
    """
    return get_settings().model_copy(
        update={
            "default_host_interval_ms": Settings.model_fields["default_host_interval_ms"].default,
            "max_response_bytes": 4096,
        }
    )


@dataclass
class _CrashingBlobStore:
    """Обёртка над реальным `BlobStore` с двумя независимыми способами
    уронить обработку.

    `armed` — падение ОДИН раз: `put()` пишет содержимое ПО-НАСТОЯЩЕМУ (файл
    физически попадает на диск), а сразу вслед за этим бросает исключение и
    сам себя разоружает. Это и есть «настоящее падение посреди обработки» из
    решения 8 задачи — не заглушка без действия: содержимое к моменту
    исключения уже лежит в хранилище, только строки БД ещё не закоммичены.

    `poison_marker` — падение ПОВТОРЯЕМОЕ: `put()` бросает `OSError` на
    каждом содержимом, где встречается маркер, и не разоружается никогда.
    Одноразового падения для аудитовой находки 4.2 недостаточно: отравленная
    задача обязана падать на КАЖДОМ обходе, иначе она проходит со второй
    попытки и «хвост пачки» не успевает состариться до `dead`. `OSError`, а
    не `ValueError`: ошибка файловой системы в хранилище — ровно тот класс
    настоящего бага, о котором говорит находка, и она не должна случайно
    попасть под перехват `ValueError` в `Downloader.fetch` (находка 4.1).
    """

    inner: BlobStore
    armed: bool = False
    poison_marker: bytes | None = None

    async def put(self, content: bytes) -> BlobRef:
        if self.poison_marker is not None and self.poison_marker in content:
            raise OSError("симулированный отказ файловой системы при записи blob")
        ref = await self.inner.put(content)
        if self.armed:
            self.armed = False
            raise RuntimeError("симулированное падение воркера сразу после записи blob")
        return ref

    async def get(self, sha256: str) -> bytes:
        return await self.inner.get(sha256)

    async def exists(self, sha256: str) -> bool:
        return await self.inner.exists(sha256)

    async def delete(self, sha256: str) -> bool:
        return await self.inner.delete(sha256)


@pytest.fixture
def blob_store(tmp_path: Path) -> _CrashingBlobStore:
    return _CrashingBlobStore(FilesystemBlobStore(tmp_path))


@pytest_asyncio.fixture
async def downloader(
    http_client: httpx.AsyncClient, settings: Settings, blob_store: _CrashingBlobStore
) -> Downloader:
    return Downloader(http_client, settings, blob_store)


# ---------------------------------------------------------------------------
# Очередь, слепок конфигурации, источник, сам Pipeline.
# ---------------------------------------------------------------------------


@pytest.fixture
def queue(session: AsyncSession, settings: Settings) -> PostgresTaskQueue:
    return PostgresTaskQueue(session, settings)


@pytest_asyncio.fixture
async def config_snapshot_id(session: AsyncSession) -> int:
    registry = ConfigSnapshotRegistry(session)
    return await registry.ensure({"pipeline_test": "task-9-walking-skeleton"})


@pytest.fixture
def pipeline_session_factory(session: AsyncSession) -> Callable[[], SessionContext]:
    """`Pipeline` открывает "сессию" на каждый `run_once()`/`enqueue_source()`
    через `session_factory()`. В проде это была бы фабрика, отдающая
    СВЕЖЕЕ соединение на каждый вызов; здесь — ОДНА и та же сессия теста
    (`session`, savepoint-изолированная), обёрнутая в асинхронный
    контекстный менеджер, который НИЧЕГО не закрывает на выходе. Иначе
    делать нельзя: `Source`, созданный тестом через `session`, и всё, что
    `Pipeline` пишет через session_factory, обязаны жить на ОДНОМ
    соединении — иначе внешний ключ `source_id` не разрешился бы со
    стороны другого, ещё не увидевшего закоммиченную строку `Source`,
    соединения (см. докстринг `pipeline.py`)."""

    @asynccontextmanager
    async def factory() -> AsyncIterator[AsyncSession]:
        yield session

    return factory


@pytest.fixture
def robots(
    pipeline_session_factory: Callable[[], SessionContext],
    http_client: httpx.AsyncClient,
    settings: Settings,
) -> RobotsGate:
    """Ворота вежливости поверх ТОГО ЖЕ смоделированного транспорта, что и
    загрузчик: `/robots.txt` пакета не замощён по умолчанию, поэтому отдаёт 404
    — «файла нет, ограничений нет» (RFC 9309 §2.3.1.3). Сцены, которым нужен
    другой ответ, замащивают его сами (см. `test_robots_gate.py`).

    Фабрика сессий — ТА ЖЕ, что у конвейера, то есть одна savepoint-сессия теста
    на всех. Это не обход контракта ворот, а его выполнение в тестовой обвязке:
    `commit()` на такой сессии ОСВОБОЖДАЕТ savepoint текущего шага, поэтому
    записанный воротами кэш переживает последующий `rollback()` упавшей задачи —
    ровно то свойство, которое в проде даёт отдельное соединение (см. докстринг
    `pipeline.py` про границы транзакций и `RobotsGate` про свою транзакцию)."""
    return RobotsGate(pipeline_session_factory, http_client, settings)


@pytest.fixture
def pipeline(
    pipeline_session_factory: Callable[[], SessionContext],
    queue: PostgresTaskQueue,
    robots: RobotsGate,
    blob_store: _CrashingBlobStore,
    downloader: Downloader,
    config_snapshot_id: int,
    settings: Settings,
) -> Pipeline:
    # `Pipeline` принимает ФАБРИКУ очереди от сессии (задача 5, шаг 5), и в
    # проде она строит новую `PostgresTaskQueue` на каждый круг. Здесь фабрика
    # отдаёт ТУ ЖЕ фикстуру `queue`, и это не обход контракта, а его
    # выполнение: `pipeline_session_factory` отдаёт одну и ту же сессию теста,
    # а `queue` построена поверх неё же — то есть очередь и сессия круга
    # смотрят на одно соединение, чего фабрика и требует. Заодно очередь
    # остаётся ДОСТИЖИМОЙ для теста: часть проверок подменяет её методы
    # (`test_a_failure_to_complete_the_task_rolls_back_the_rows_it_wrote`), а
    # подменять объект, который конвейер создаёт внутри себя, нечем.
    return Pipeline(
        pipeline_session_factory,
        lambda _session: queue,
        robots,
        blob_store,
        downloader,
        config_snapshot_id,
        settings,
    )


@pytest_asyncio.fixture
async def source(session: AsyncSession) -> Source:
    src = Source(
        name="ORION Test Feed",
        home_url="https://a.example/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


# ---------------------------------------------------------------------------
# Цикл воркера в тестах: круг, ожидание до названного круга срока, остановка.
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class DrainResult:
    claimed: int
    settled: int
    rounds: int


# ---------------------------------------------------------------------------
# Проба: прямые вопросы к базе своим SQL.
# ---------------------------------------------------------------------------


_OBSERVATION_COLUMNS = (
    "crawl_id, task_id, outcome, outcome_group, counts_as_failure, unavailable_kind, "
    "status_code, content_size, content_sha256, elapsed_ms, links_found, links_skipped, "
    "links_passed_gate, links_enqueued, schedule_lag_s, parse_rules_version, observed_at"
)


class _DbProbe:
    """Прямые вопросы к базе — своим SQL, а не через модели и репозитории:
    проба, спрашивающая тем же кодом, которым писали, совпала бы с ним и в
    ошибке.

    ЖИВЁТ ЗДЕСЬ, А НЕ В `tests/health/conftest.py`, где была заведена: с
    появлением второго пакета-потребителя (сцены выбора сборщика сверяют
    наблюдение с журналом) копия пробы разъехалась бы с оригиналом молча — и
    разъехалась бы в списке колонок наблюдения, по которому обе стороны и
    сверяются. Пакет здоровья берёт её отсюда импортом, тем же приёмом, что и
    остальные общие фикстуры.

    Смотрит ТОЙ ЖЕ сессией, что и конвейер: сессия тестов savepoint-изолирована
    и наружу ничего не коммитит, поэтому независимое соединение не увидело бы
    ни одной строки.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        result = await self._session.execute(sa.text(sql), params or {})
        return result.scalar_one()

    async def observations(self, source_id: uuid.UUID) -> list[Any]:
        result = await self._session.execute(
            sa.text(
                f"SELECT {_OBSERVATION_COLUMNS} FROM source_observation "
                "WHERE source_id = :source_id ORDER BY id"
            ),
            {"source_id": source_id},
        )
        return list(result.all())

    async def single_observation(self, source_id: uuid.UUID) -> Any:
        rows = await self.observations(source_id)
        assert len(rows) == 1, f"наблюдений не одно, а {len(rows)}"
        return rows[0]

    async def count_observations(self, source_id: uuid.UUID) -> int:
        return int(
            await self._scalar(
                "SELECT count(*) FROM source_observation WHERE source_id = :source_id",
                {"source_id": source_id},
            )
        )

    async def count_fetches(
        self, *, source_id: uuid.UUID | None = None, crawl_id: uuid.UUID | None = None
    ) -> int:
        conditions: list[str] = []
        params: dict[str, Any] = {}
        if source_id is not None:
            conditions.append("source_id = :source_id")
            params["source_id"] = source_id
        if crawl_id is not None:
            conditions.append("crawl_id = :crawl_id")
            params["crawl_id"] = crawl_id
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        return int(await self._scalar(f'SELECT count(*) FROM "fetch"{where}', params))

    async def count_accepted(self, *, crawl_id: uuid.UUID) -> int:
        """Принятые публикации ОДНОГО обхода — через `fetch.crawl_id`, то есть
        через ту самую связь, ради которой колонка и заведена."""
        return int(
            await self._scalar(
                'SELECT count(*) FROM publication p JOIN "fetch" f ON f.id = p.fetch_id '
                "WHERE f.crawl_id = :crawl_id AND p.outcome = 'accepted'",
                {"crawl_id": crawl_id},
            )
        )

    async def count_decisions(self, source_id: uuid.UUID) -> int:
        return int(
            await self._scalar(
                "SELECT count(*) FROM decision WHERE source_id = :source_id",
                {"source_id": source_id},
            )
        )

    async def table_is_not_partitioned(self, name: str) -> bool:
        """Обе половины сразу: таблица существует И она обычная (`relkind='r'`),
        а не партиционированная (`'p'`). Проверка одного лишь отсутствия в
        `pg_partitioned_table` была бы зелёной и для таблицы, которой нет."""
        return bool(
            await self._scalar(
                "SELECT c.relkind = 'r' FROM pg_class c "
                "WHERE c.relname = :name AND c.relnamespace = 'public'::regnamespace",
                {"name": name},
            )
        )

    async def run_decision_retention(self, *, months: int) -> tuple[str, ...]:
        return await drop_decision_partitions_older_than(self._session, months)

    async def month_shifted_by(self, months: int) -> Any:
        """Первое число месяца, отстоящего от текущего на `months`, ПО ЧАСАМ
        БАЗЫ. Календарных литералов в тестах нет намеренно: прибитый к дате
        тест краснеет на исправном коде в следующем месяце."""
        return await self._scalar(
            "SELECT (date_trunc('month', now()) + make_interval(months => :n))::date",
            {"n": months},
        )


@pytest.fixture
def db_probe(session: AsyncSession) -> _DbProbe:
    return _DbProbe(session)


async def advance_clock_to(session: AsyncSession, moment: datetime) -> None:
    """Перевод часов вперёд для тестов: сроки, назначенные НЕ ПОЗЖЕ `moment`,
    отматываются на «сейчас».

    Почему не `asyncio.sleep(...)` до `moment`. Круг выдаёт по одной задаче на
    хост, все задачи пакета живут на одном хосте, интервал боевой — честное
    ожидание стоит 2 с на задачу. Полный срез (4 задачи) — 8 с вместо
    измеренных 0.48 с, а тест смерти задачи (5 попыток на бэкоффе до часа) не
    уложится и в потолок 30 с на тест из `pyproject.toml`, то есть перестанет
    падать по делу и начнёт падать по таймауту.

    Почему это не обход контракта. Отматывается ровно тот срок, который круг
    САМ назвал в `next_ready_at`, и только он: фильтр `<= moment` оставляет на
    месте задачу, отложенную дальше (бэкофф повтора). Приём не новый — этап 0
    уже двигал `run_after` вместо системных часов в
    `test_a_task_that_dies_writes_the_reason_to_the_journal`; здесь к нему
    добавлены ворота хоста, потому что ворота — вторая половина того же срока.
    """
    await session.execute(
        sa.update(HostGate)
        .where(HostGate.next_allowed_at <= moment)
        .values(next_allowed_at=sa.func.clock_timestamp())
    )
    await session.execute(
        sa.update(Task)
        .where(Task.status == TaskStatus.READY, Task.run_after <= moment)
        .values(run_after=sa.func.clock_timestamp())
    )


async def drain(
    pipeline: Pipeline, session: AsyncSession, worker_id: str = "w1", max_rounds: int = 64
) -> DrainResult:
    """Цикл воркера в форме, которую предписывает Р1: круг, затем сон до
    `next_ready_at`, и остановка только когда его нет.

    Помощник — не обёртка ради краткости, а НЕПРЕРЫВНАЯ проверка контракта:
    вечно непустой `next_ready_at` упирается в `max_rounds` и падает с
    внятным текстом, преждевременный `None` оставляет задачи необработанными
    и роняет утверждения самого теста.
    """
    claimed = settled = 0
    for rounds in range(1, max_rounds + 1):
        result = await pipeline.run_once(worker_id)
        claimed += result.claimed
        settled += result.settled
        if result.next_ready_at is None:
            return DrainResult(claimed, settled, rounds)
        await advance_clock_to(session, result.next_ready_at)
    raise AssertionError(
        f"очередь не сошлась за {max_rounds} кругов: next_ready_at не становится None"
    )


async def crawl_source(pipeline: Pipeline, session: AsyncSession, source: Source) -> None:
    """Полный обход ОДНОГО источника: постановка задачи обхода и `drain`.

    Живёт рядом с `drain`, а не в файле сцены, потому что обе прежние копии
    были побайтно одинаковы, а докстринги у них разъехались последней фразой —
    то есть разъезжаться копии уже начали. Общий помощник этот класс правки
    закрывает: пары «одинаковое тело, разные слова» больше нет.

    Собственно смысл помощника — форма цикла, предписанная Р1 (круг, сон до
    названного самим кругом `next_ready_at`, остановка по `None`). Прежний
    `while await pipeline.run_once("w1"): pass` при боевом интервале ворот
    заканчивался после ПЕРВОГО круга: статья живёт на одном хосте с лентой,
    ворота хоста держат его до срока, и до стадии FETCH_PAGE дело не доходило
    вовсе — ни одна страница не доезжала ни до слоя загрузок, ни до полки.
    """
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)


async def fetches_of(session: AsyncSession, url_normalized: str) -> list[Fetch]:
    """Все строки слоя загрузок по нормализованному адресу, в порядке базы.

    Список, а не одна строка: у повторяемого адреса строк несколько, и сцены
    проверяют именно их число. Вторая копия этого запроса жила рядом со второй
    копией `crawl_source` — переехали обе вместе.
    """
    rows = await session.execute(sa.select(Fetch).where(Fetch.url_normalized == url_normalized))
    return list(rows.scalars().all())
