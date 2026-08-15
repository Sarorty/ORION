"""Фикстуры воркера: НАСТОЯЩИЙ движок, СВОЯ база, независимая проба.

Три отличия от `tests/pipeline/conftest.py`, и каждое вынужденное.

1. **Своя база на пакет.** Тесты этого пакета КОММИТЯТ: воркер собирается на
   `async_sessionmaker`, круг открывает свою сессию, `LeaseKeeper` и
   обслуживание — свои, и проверяется ровно то, что видно ДРУГОМУ соединению.
   Savepoint-изолированная сессия из `tests/conftest.py` для этого не годится
   вовсе, а общая с остальным набором база не годится потому, что
   закоммиченные строки из неё уже не исчезают: `tests/test_metrics.py`
   считает решения в окне `[2000, 2100)`, то есть увидел бы каждую запись,
   оставленную здесь, а тест ретенции отцепляет партиции журнала целиком.
2. **Пустое состояние перед каждым тестом.** По той же причине: то, что
   закоммичено, остаётся до `TRUNCATE`, и «три публикации» второго теста
   превратились бы в шесть.
3. **Ожидание — настоящее.** `advance_clock_to` (`tests/pipeline/conftest.py`)
   отматывает сроки в БД, но воркер спит по СВОИМ часам, и отмотать их нечем.
   Поэтому интервалы, по которым он спит, — параметр фикстуры с малым
   значением (`_fast_settings`), а не боевое умолчание: тест на 60-секундном
   продлении аренды не может пройти за отведённые ему 30 секунд.

Маршруты HTTP переиспользуются ИМПОРТОМ из `tests/pipeline/conftest.py`, а не
копией: две копии одного набора маршрутов разъедутся молча, и разъедутся
именно тогда, когда фикстуру поправят в одном месте из двух.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from db_provisioning import (
    build_database_url,
    create_database,
    drop_database,
    generate_database_name,
    maintenance_url,
)
from pipeline.conftest import (  # noqa: F401 — фикстуры маршрутов, а не копия
    _make_handler,
    http_routes,
    huge_body_stream,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.fetching.robots import RobotsGate
from orion_aggregator.journal import ConfigSnapshotRegistry, DecisionJournal, PipelineStage
from orion_aggregator.maintenance import Maintenance
from orion_aggregator.models.source import Source
from orion_aggregator.pipeline import Pipeline
from orion_aggregator.queue import postgres as postgres_queue
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import ClaimResult, ReapResult, TaskKind, TaskStatus
from orion_aggregator.storage.filesystem import FilesystemBlobStore
from orion_aggregator.worker import LeaseKeeper, Worker, install_stop_handlers, make_worker_id

pytestmark = pytest.mark.asyncio

_ENTRY_POINT = "https://a.example/feed/"

_TRUNCATE = sa.text(
    # Имена в кавычках: `fetch` — зарезервированное слово PostgreSQL, и без
    # кавычек оператор не разбирается вовсе.
    'TRUNCATE TABLE config_snapshot, sources, task, host_gate, raw_item, "fetch", '
    "publication, decision, robots_txt RESTART IDENTITY CASCADE"
)

# ОБХОД ЗАМОРОЗКИ СНИМКА, НАЗВАННЫЙ ВСЛУХ.
#
# `CASCADE` выше уносит не только перечисленные таблицы: без него `TRUNCATE
# sources` вообще отказывается работать («cannot truncate a table referenced in
# a foreign key constraint»), а с ним каскад идёт по всем, кто ссылается на
# `sources`. Замерено на голове миграций — двенадцать таблиц, и среди них
# `reachable_subset_member`, состав замороженного снимка достижимого
# подмножества.
#
# Снимок неизменяем схемой: `UPDATE` и `DELETE` по нему отбивает триггер
# (ревизии 0014 и 0016). Значит эта уборка не могла чистить состав `DELETE`'ом
# и чистила его каскадом от `TRUNCATE` — то есть держалась на том, что
# построчные триггеры `TRUNCATE` не видят вовсе. Ревизия 0017 дыру закрыла:
# ровно ею состав снимка стирался одним оператором без единой ошибки, а под
# сохранной меткой — ключом, которым метрика выбирает знаменатель, —
# вписывался другой состав.
#
# Пустое состояние перед каждым тестом этому пакету нужно по-настоящему (см.
# пункт 2 докстринга модуля), поэтому обход остаётся; меняется то, что он
# ПЕРЕСТАЁТ БЫТЬ МОЛЧАЛИВЫМ.
#
# ТОЛЬКО `reachable_subset_member`, БЕЗ РОДИТЕЛЯ: каскад идёт от таблицы к тем,
# кто на неё ССЫЛАЕТСЯ, а `reachable_subset` на `sources` не ссылается и в
# уборку не попадает — замерено тем же прогоном. Снимать защиту с таблицы,
# которую уборка не трогает, значило бы расширить обход без причины.
#
# `USER`, А НЕ `ALL`: `ALL` снял бы заодно системные триггеры внешних ключей, и
# уборка перестала бы спотыкаться о нарушенные связи — вот это было бы
# настоящим ослаблением.
_UNFREEZE_MEMBERS = sa.text("ALTER TABLE reachable_subset_member DISABLE TRIGGER USER")
_REFREEZE_MEMBERS = sa.text("ALTER TABLE reachable_subset_member ENABLE TRIGGER USER")


def _first_of_next_month(day: date) -> date:
    """Своя копия арифметики месяца — намеренно, а не импорт из `journal.py`:
    проба обязана считать имя и границы партиции НЕЗАВИСИМО от кода, который
    их создаёт, иначе тест сверял бы выражение с самим собой."""
    if day.month == 12:
        return date(day.year + 1, 1, 1)
    return date(day.year, day.month + 1, 1)


# ---------------------------------------------------------------------------
# База: своя на пакет, пустая на каждый тест.
# ---------------------------------------------------------------------------


@pytest.fixture(scope="package")
def worker_database() -> Iterator[str]:
    """Своя эфемерная база на весь пакет — тем же механизмом, что и сессионная
    фикстура `migrated_database` (см. её докстринг и `tests/db_provisioning.py`).

    Синхронная и на пакет, а не асинхронная и на тест: `command.upgrade` —
    блокирующий вызов alembic, который внутри себя делает `asyncio.run`, и
    платить за десять миграций на каждый тест незачем.
    """
    base_url = str(get_settings().test_database_url)
    admin_url = maintenance_url(base_url)
    name = generate_database_name()

    asyncio.run(create_database(admin_url, name))
    url = build_database_url(base_url, name)
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", url)
    try:
        command.upgrade(cfg, "head")
        yield url
    finally:
        asyncio.run(drop_database(admin_url, name))


@pytest.fixture
def immediate_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Растущая задержка повтора (60 с на первой попытке) — в ноль.

    Она НЕ предмет этих тестов: её парность у `fail()` и у сторожа аренды
    закреплена прогоном в `tests/queue`
    (`test_the_reaper_and_fail_apply_the_same_backoff`, попытки 0–8). Здесь она
    мешала бы измеримо: тест убитого воркера требует, чтобы второе воплощение
    ДОВЕЛО реанимированную задачу до конца, а реанимированная задача уезжает
    на минуту вперёд — то есть тест падал бы по потолку в 30 секунд, ничего не
    проверив.

    Фикстура НЕ `autouse`: нагрузку несёт ровно один тест
    (`test_a_killed_worker_loses_no_work_and_the_next_incarnation_finishes_it`),
    и он просит её явно. Пакетная подмена была бы шире необходимого — а всякая
    подмена, действующая на тесты, которым она не нужна, однажды скроет от них
    поломку.
    """
    monkeypatch.setattr(postgres_queue, "_BACKOFF_BASE_S", 0)


@pytest_asyncio.fixture
async def database_url(worker_database: str) -> AsyncIterator[str]:
    """Тот же URL, но с гарантией пустых таблиц: всё, что тесты этого пакета
    пишут, закоммичено и само не исчезает."""
    engine = make_engine(worker_database)
    try:
        # Три оператора в ОДНОЙ транзакции, и `ENABLE` без `try/finally`
        # намеренно: `ALTER TABLE` в PostgreSQL транзакционен, поэтому упавшая
        # уборка откатывает вместе с собой и снятие триггера — оставить базу
        # без заморозки она не может, а `finally` возвращал бы триггер в уже
        # отравленной транзакции и подменил бы причину отказа вторичной
        # ошибкой.
        async with engine.begin() as connection:
            await connection.execute(_UNFREEZE_MEMBERS)
            await connection.execute(_TRUNCATE)
            await connection.execute(_REFREEZE_MEMBERS)
    finally:
        await engine.dispose()
    yield worker_database


@pytest_asyncio.fixture
async def engine(database_url: str) -> AsyncIterator[AsyncEngine]:
    created = make_engine(database_url)
    yield created
    await created.dispose()


@pytest.fixture
def session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Настоящая фабрика сессий — та же, что в проде (`make_sessionmaker`), а
    не обёртка вокруг одной сессии теста: круг, продление аренды и
    обслуживание обязаны сидеть на РАЗНЫХ соединениях."""
    return make_sessionmaker(engine)


# ---------------------------------------------------------------------------
# Настройки: боевые для политики сна, ускоренные для цикла.
# ---------------------------------------------------------------------------


@pytest.fixture
def worker_settings() -> Settings:
    """БОЕВЫЕ умолчания настроек воркера — тем же приёмом, что и боевой
    интервал ворот в `tests/pipeline/conftest.py`: значения берутся из
    умолчаний самого `Settings`, а не литералами, иначе `.env` разработчика
    молча менял бы смысл проверок политики сна."""
    return get_settings().model_copy(
        update={
            name: Settings.model_fields[name].default
            for name in ("worker_idle_sleep_s", "worker_min_sleep_s", "worker_id_prefix")
        }
    )


@pytest.fixture
def fast_settings(worker_settings: Settings, tmp_path: Path) -> Settings:
    """Настройки для тестов ЦИКЛА: те же боевые, но с малыми интервалами сна.

    Воркер спит по своим часам, и отмотать их, как отматывает сроки в базе
    `advance_clock_to`, нечем. При боевом простое (5 с) и боевом интервале
    ворот (2000 мс) один прогон из десяти кругов упирался бы в потолок 30 с на
    тест — то есть падал бы по таймауту, а не по делу. Уменьшены РОВНО две
    величины ожидания; всё остальное (аренда, порог попыток, дроссели
    обслуживания) остаётся боевым.
    """
    return worker_settings.model_copy(
        update={
            "default_host_interval_ms": 10,
            "worker_idle_sleep_s": 0.05,
            "blob_root": tmp_path,
        }
    )


# ---------------------------------------------------------------------------
# Проба: независимое соединение, смотрящее на базу глазами другого процесса.
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Decision:
    stage: str
    outcome: str
    reason: str
    details: dict[str, Any]


class _DbProbe:
    """Тонкая обёртка над НЕЗАВИСИМЫМ соединением.

    Каждый вызов открывает свою транзакцию и закрывает её (`engine.begin()`):
    незакрытая транзакция пробы держала бы блокировки на строках очереди и
    подвешивала бы воркера, который работает параллельно с ней в тех же
    тестах.
    """

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def _scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        async with self._engine.begin() as connection:
            result = await connection.execute(sa.text(sql), params or {})
            return result.scalar_one()

    async def count_publications(self) -> int:
        return int(await self._scalar("SELECT count(*) FROM publication"))

    async def count_tasks(
        self, *, status: TaskStatus | None = None, worker_id: str | None = None
    ) -> int:
        conditions = []
        params: dict[str, Any] = {}
        if status is not None:
            conditions.append("status = :status")
            params["status"] = status.value
        if worker_id is not None:
            conditions.append("worker_id = :worker_id")
            params["worker_id"] = worker_id
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        return int(await self._scalar(f"SELECT count(*) FROM task{where}", params))

    async def max_fetches_per_url(self) -> int:
        return int(
            await self._scalar(
                "SELECT COALESCE(max(n), 0) FROM "
                '(SELECT count(*) AS n FROM "fetch" GROUP BY url_normalized) AS per_url'
            )
        )

    async def lease_until_of_single_running_task(self) -> datetime:
        moment: datetime = await self._scalar(
            "SELECT lease_until FROM task WHERE status = 'running'"
        )
        return moment

    async def hand_the_running_task_to(self, worker_id: str) -> None:
        """Передаёт единственную работающую задачу другому воркеру — ровно то,
        что делает сторож аренды, реанимировав её, и другой воркер, её
        перехвативший (Р2)."""
        async with self._engine.begin() as connection:
            result = await connection.execute(
                sa.text(
                    "UPDATE task SET worker_id = :worker_id WHERE status = 'running' RETURNING id"
                ),
                {"worker_id": worker_id},
            )
            assert len(result.all()) == 1, "передавать было нечего: работающая задача не одна"

    async def month(self, months_ago: int) -> date:
        """Месяц по часам БД, а не процесса, — тот же источник, из которого
        читает границу обслуживание."""
        moment: date = await self._scalar(
            "SELECT (date_trunc('month', now()) - make_interval(months => :n))::date",
            {"n": months_ago},
        )
        return moment

    async def _partition_name(self, month: date | None, months_ago: int | None) -> str:
        resolved = month if month is not None else await self.month(months_ago or 0)
        return f"decision_{resolved:%Y_%m}"

    async def partition_exists(
        self, month: date | None = None, *, months_ago: int | None = None
    ) -> bool:
        name = await self._partition_name(month, months_ago)
        return bool(await self._scalar(f"SELECT to_regclass('{name}') IS NOT NULL"))

    async def partition_count(
        self, month: date | None = None, *, months_ago: int | None = None
    ) -> int:
        """Сколько партиций журнала с этим именем ПРИЦЕПЛЕНО к `decision`.
        Считается по `pg_inherits`, а не по `pg_class`: отцепленная, но не
        удалённая таблица осталась бы видна по имени и выглядела бы как
        партиция, которой она уже не является."""
        name = await self._partition_name(month, months_ago)
        return int(
            await self._scalar(
                "SELECT count(*) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                "WHERE i.inhparent = 'decision'::regclass AND c.relname = :name",
                {"name": name},
            )
        )

    async def drop_partition(
        self, month: date | None = None, *, months_ago: int | None = None
    ) -> None:
        name = await self._partition_name(month, months_ago)
        async with self._engine.begin() as connection:
            await connection.execute(sa.text(f'DROP TABLE IF EXISTS "{name}"'))

    async def create_partition(self, *, months_ago: int = 0, month: date | None = None) -> str:
        """Создаёт партицию журнала за названный месяц и возвращает её имя.

        Границы и имя считаются здесь, своим кодом, а не вызовом
        `journal.ensure_decision_partition`: партиция, созданная тем же кодом,
        который её потом ищет, совпала бы с ним и в ошибке.
        """
        start = month if month is not None else await self.month(months_ago)
        end = _first_of_next_month(start)
        name = f"decision_{start:%Y_%m}"
        async with self._engine.begin() as connection:
            await connection.execute(
                sa.text(
                    f'CREATE TABLE IF NOT EXISTS "{name}" PARTITION OF decision '
                    f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
                )
            )
        return name

    async def single_decision_for(self, url_normalized: str | None) -> _Decision:
        """Ровно ОДНА запись журнала на этот адрес — `scalar_one`-подобная
        строгость намеренна: вторая запись о той же смерти и есть та поломка,
        ради которой запись сведена в одну функцию."""
        async with self._engine.begin() as connection:
            result = await connection.execute(
                sa.text(
                    "SELECT stage, outcome, reason, details::text AS details FROM decision "
                    "WHERE url_normalized = :url"
                ),
                {"url": url_normalized},
            )
            row = result.one()
        return _Decision(
            stage=row.stage,
            outcome=row.outcome,
            reason=row.reason,
            details=json.loads(row.details),
        )


@pytest_asyncio.fixture
async def db_probe(database_url: str) -> AsyncIterator[_DbProbe]:
    probe_engine = make_engine(database_url)
    yield _DbProbe(probe_engine)
    await probe_engine.dispose()


# ---------------------------------------------------------------------------
# Загрузчик, слепок конфигурации, источник с поставленной задачей обхода.
# ---------------------------------------------------------------------------


@pytest.fixture
def blob_store(tmp_path: Path) -> FilesystemBlobStore:
    """Одно хранилище на всех воркеров теста — как в проде: адресация по
    содержимому делает повторную запись не-операцией."""
    return FilesystemBlobStore(tmp_path)


def _slow_handler(
    routes: dict[str, Any], recorded: list[httpx.Request], delay_s: float
) -> Callable[[httpx.Request], Any]:
    """Тот же обработчик маршрутов, что и у конвейера, но с задержкой:
    медленный источник — единственное, что отличает долгую задачу от
    повисшей, и подделывать его сном внутри `Downloader` значило бы проверять
    не тот код."""
    inner = _make_handler(routes, recorded)

    async def handler(request: httpx.Request) -> httpx.Response:
        if delay_s:
            await asyncio.sleep(delay_s)
        return inner(request)

    return handler


@pytest_asyncio.fixture
async def downloader(
    http_routes: dict[str, Any],  # noqa: F811 — фикстура из tests/pipeline/conftest.py
    fast_settings: Settings,
    blob_store: FilesystemBlobStore,
) -> AsyncIterator[Downloader]:
    transport = httpx.MockTransport(_slow_handler(http_routes, [], 0.0))
    async with make_http_client(fast_settings, transport=transport) as client:
        yield Downloader(client, fast_settings, blob_store)


@pytest_asyncio.fixture
async def robots_client(
    http_routes: dict[str, Any],  # noqa: F811 — фикстура из tests/pipeline/conftest.py
    fast_settings: Settings,
) -> AsyncIterator[httpx.AsyncClient]:
    """Клиент для ворот вежливости там, где своего клиента у сборки нет
    (`seeded_source` строит конвейер только ради `enqueue_source`). Транспорт тот
    же, что у загрузчика: ворота обязаны быть настоящими даже там, где их не
    спрашивают, — конвейер без ворот собираться не должен вовсе."""
    transport = httpx.MockTransport(_slow_handler(http_routes, [], 0.0))
    async with make_http_client(fast_settings, transport=transport) as client:
        yield client


@pytest_asyncio.fixture
async def config_snapshot_id(session_factory: async_sessionmaker[AsyncSession]) -> int:
    async with session_factory() as session:
        snapshot_id = await ConfigSnapshotRegistry(session).ensure({"worker_test": "task-5"})
        await session.commit()
    return snapshot_id


@pytest_asyncio.fixture
async def source_row(session_factory: async_sessionmaker[AsyncSession]) -> Source:
    """Источник, ЗАКОММИЧЕННЫЙ до старта воркера: круг открывает своё
    соединение, и незакоммиченной строки для него не существует."""
    source = Source(
        name="ORION Test Feed",
        home_url="https://a.example/",
        type=SourceType.FEED,
        entry_point_url=_ENTRY_POINT,
        next_crawl_at=datetime.now(UTC),
    )
    async with session_factory() as session:
        session.add(source)
        await session.commit()
    return source


@pytest_asyncio.fixture
async def seeded_source(
    source_row: Source,
    session_factory: async_sessionmaker[AsyncSession],
    fast_settings: Settings,
    blob_store: FilesystemBlobStore,
    downloader: Downloader,
    robots_client: httpx.AsyncClient,
    config_snapshot_id: int,
) -> Source:
    """Источник плюс поставленная задача обхода — ПРОДОВЫМ путём
    (`Pipeline.enqueue_source`), а не своей вставкой: постановка знает про
    payload задачи обхода, и вторая копия этого знания разъехалась бы с
    обработчиком молча."""
    pipeline = Pipeline(
        session_factory,
        lambda session: PostgresTaskQueue(session, fast_settings),
        RobotsGate(session_factory, robots_client, fast_settings),
        blob_store,
        downloader,
        config_snapshot_id,
        fast_settings,
    )
    await pipeline.enqueue_source(source_row)
    return source_row


# ---------------------------------------------------------------------------
# Очередь на своём соединении и очередь с крючками (падение, сигнал).
# ---------------------------------------------------------------------------


class _CommittingQueue:
    """`reap_expired` на СВОЁМ соединении, с немедленным коммитом.

    Коммит здесь не удобство: тест зовёт сторожа аренды, пока воркер держит ту
    же строку в работе, и незакрытая транзакция пробы блокировала бы его
    `complete()` до конца теста — то есть подвешивала бы прогон вместо того,
    чтобы что-то проверить.
    """

    def __init__(
        self, session_factory: async_sessionmaker[AsyncSession], settings: Settings
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings

    async def reap_expired(self, now: datetime | None = None) -> ReapResult:
        async with self._session_factory() as session:
            result = await PostgresTaskQueue(session, self._settings).reap_expired(now)
            await session.commit()
        return result


@pytest.fixture
def queue_on_own_session(
    session_factory: async_sessionmaker[AsyncSession], fast_settings: Settings
) -> _CommittingQueue:
    return _CommittingQueue(session_factory, fast_settings)


class _HookedQueue:
    """Очередь, к `claim` которой привязан крючок теста.

    Крючок стоит ИМЕННО на захвате и срабатывает ПОСЛЕ него: и «убить процесс
    посреди круга», и «прислать SIGTERM посреди круга» означают одно — задачи
    уже выданы под аренду, а круг ещё не закончен. Падение при этом
    коммитится: `run_once` фиксирует аренду сразу после захвата, и падение,
    случившееся до коммита, откатило бы саму выдачу — задача не осталась бы в
    `running`, и проверять было бы нечего.
    """

    def __init__(
        self,
        inner: PostgresTaskQueue,
        session: AsyncSession,
        *,
        crash: bool,
        send_signal: bool,
        fired: list[bool],
    ) -> None:
        self._inner = inner
        self._session = session
        self._crash = crash
        self._signal = send_signal
        self._fired = fired

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def claim(
        self, worker_id: str, kinds: list[TaskKind], limit: int, lease: timedelta
    ) -> ClaimResult:
        result = await self._inner.claim(worker_id, kinds, limit, lease)
        if result.tasks and not self._fired:
            self._fired.append(True)
            if self._signal:
                os.kill(os.getpid(), signal.SIGTERM)
            if self._crash:
                await self._session.commit()
                raise RuntimeError("симулированное убийство воркера посреди круга")
        return result


@dataclass
class LeaseRenewalFaults:
    """Программа сбоев продления аренды и счёт того, что случилось на самом деле.

    Счёт нужен обеими половинами, иначе сцена вакуумна с той или другой
    стороны: без `failed` она зелена и тогда, когда сбой не сработал вовсе (то
    есть проверялся исправный путь), без `succeeded` — тогда, когда продление
    после сбоя не случилось ни разу, а срок аренды в базе двинуло что-то
    другое.
    """

    fail_first: int = 0
    failed: int = 0
    succeeded: int = 0


class _RenewalFailingQueue:
    """Очередь, у которой первые `faults.fail_first` продлений падают, а
    следующие проходят.

    Так падает ПЕРЕХОДЯЩИЙ сбой — обрыв соединения, таймаут пула, — а не
    отказ базы навсегда: сцена о том, что после одной неудачи продление
    продолжается. Поэтому подменяется ровно `extend_lease` и ровно на
    названное число первых вызовов, а всё остальное делегируется настоящей
    очереди: продлить после сбоя обязано по-настоящему, и проверяется это
    строкой в базе, а не счётчиком.

    Счётчик живёт в `faults`, а не в самом объекте, потому что переживать он
    обязан смену сессии: `LeaseKeeper` строит очередь заново на каждый круг
    продления, и поле объекта обнулялось бы вместе с ней. Тот же приём, что у
    `_CountingQueue`.
    """

    def __init__(self, inner: PostgresTaskQueue, faults: LeaseRenewalFaults) -> None:
        self._inner = inner
        self._faults = faults

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def extend_lease(self, task_id: uuid.UUID, worker_id: str, lease: timedelta) -> bool:
        if self._faults.failed < self._faults.fail_first:
            self._faults.failed += 1
            raise RuntimeError("симулированный обрыв соединения при продлении аренды")
        renewed = await self._inner.extend_lease(task_id, worker_id, lease)
        self._faults.succeeded += 1
        return renewed


@pytest.fixture
def lease_renewal_faults() -> LeaseRenewalFaults:
    """Пустая программа сбоев: пока сцена не попросит `fail_first_renewals`,
    продление идёт настоящей очередью и счётчики остаются нулями."""
    return LeaseRenewalFaults()


# ---------------------------------------------------------------------------
# Сам воркер.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def worker_factory(
    database_url: str,
    fast_settings: Settings,
    blob_store: FilesystemBlobStore,
    http_routes: dict[str, Any],  # noqa: F811 — фикстура из tests/pipeline/conftest.py
    config_snapshot_id: int,
    lease_renewal_faults: LeaseRenewalFaults,
) -> AsyncIterator[Callable[..., Any]]:
    """Собирает воркера ровно так, как это делает прод-точка входа: свой
    движок, `make_sessionmaker` поверх него, фабрика очереди ОТ СЕССИИ, и
    никакой сессии на весь цикл ни у кого.

    `renew_interval_s` умалчивает боевые 60 с — то же значение, что в проде.
    Тесты аренды передают 0,2 с явно: они живут 2,5–4 секунды, и при боевом
    умолчании первое продление не наступило бы ни разу, то есть падали бы они
    не потому, что продление сломано, а потому, что его не успело случиться.
    """
    engines: list[AsyncEngine] = []
    clients: list[httpx.AsyncClient] = []
    uninstallers: list[Callable[[], None]] = []

    async def factory(
        *,
        lease: timedelta | None = None,
        slow_fetch_s: float = 0.0,
        renew_interval_s: float | None = None,
        lease_keeper: bool = True,
        signal_after_first_claim: bool = False,
        crash_after_first_claim: bool = False,
        idle_sleep_s: float | None = None,
        reap_interval_s: float | None = None,
        fail_first_renewals: int = 0,
    ) -> Worker:
        settings = fast_settings
        if lease is not None:
            settings = settings.model_copy(update={"task_lease_s": int(lease.total_seconds())})
        if reap_interval_s is not None:
            # Дроссель сторожа аренды — параметр, потому что боевые 30 секунд
            # означают: за один прогон воркера сторож отработает РОВНО ОДИН раз,
            # на принудительном такте перед первым кругом. Сцена, которой нужен
            # такт ВНУТРИ цикла, при боевом значении проверяла бы не тот путь.
            settings = settings.model_copy(update={"reap_interval_s": reap_interval_s})
        if idle_sleep_s is not None:
            # Сон на простое — параметр, потому что его ДЛИНУ проверяет
            # отдельная сцена: на боевых пяти секундах она стоила бы
            # `max_rounds × 5` секунд и не уложилась бы в потолок теста.
            settings = settings.model_copy(update={"worker_idle_sleep_s": idle_sleep_s})
        renew_every = (
            renew_interval_s
            if renew_interval_s is not None
            else settings.worker_lease_renew_interval_s
        )

        own_engine = make_engine(database_url)
        engines.append(own_engine)
        session_factory = make_sessionmaker(own_engine)

        transport = httpx.MockTransport(_slow_handler(http_routes, [], slow_fetch_s))
        client = make_http_client(settings, transport=transport)
        clients.append(client)
        own_downloader = Downloader(client, settings, blob_store)

        # Ворота вежливости — на ТОМ ЖЕ клиенте, что загрузчик, и на той же
        # фабрике сессий, как в проде. `/robots.txt` в маршрутах пакета не
        # замощён и отдаёт 404: «файла нет, ограничений нет» (RFC 9309
        # §2.3.1.3), то есть сцены воркера проверяют свои свойства, а не
        # вежливость.
        robots = RobotsGate(session_factory, client, settings)

        def plain_queue_factory(session: AsyncSession) -> PostgresTaskQueue:
            return PostgresTaskQueue(session, settings)

        fired: list[bool] = []

        def queue_factory(session: AsyncSession) -> Any:
            queue = plain_queue_factory(session)
            if not (signal_after_first_claim or crash_after_first_claim):
                return queue
            return _HookedQueue(
                queue,
                session,
                crash=crash_after_first_claim,
                send_signal=signal_after_first_claim,
                fired=fired,
            )

        # Очередь ПРОДЛЕНИЯ — отдельная от очереди круга: сбой продления
        # обязан бить только по продлению, иначе сцена мерила бы заодно и
        # устойчивость круга, а это другое свойство и другой тест.
        keeper_queue_factory: Callable[[AsyncSession], Any] = plain_queue_factory
        if fail_first_renewals:
            lease_renewal_faults.fail_first = fail_first_renewals

            def renewal_queue_factory(session: AsyncSession) -> Any:
                return _RenewalFailingQueue(plain_queue_factory(session), lease_renewal_faults)

            keeper_queue_factory = renewal_queue_factory

        worker_id = make_worker_id(settings.worker_id_prefix)
        keeper = (
            LeaseKeeper(
                session_factory,
                keeper_queue_factory,
                worker_id,
                timedelta(seconds=settings.task_lease_s),
                renew_every,
            )
            if lease_keeper
            else None
        )

        pipeline = Pipeline(
            session_factory,
            queue_factory,
            robots,
            blob_store,
            own_downloader,
            config_snapshot_id,
            settings,
            lease_keeper=keeper,
        )
        maintenance = Maintenance(
            session_factory, plain_queue_factory, None, config_snapshot_id, settings
        )
        stop = asyncio.Event()
        if signal_after_first_claim:
            # Обработчик ставится ТЕМ ЖЕ кодом, что и в проде: тест, поставивший
            # свой, проверял бы собственную заглушку, а не мягкую остановку.
            uninstallers.append(install_stop_handlers(asyncio.get_running_loop(), stop))
        return Worker(worker_id, pipeline, maintenance, settings, stop)

    yield factory

    for uninstall in uninstallers:
        uninstall()
    for client in clients:
        await client.aclose()
    for own_engine in engines:
        await own_engine.dispose()


# ---------------------------------------------------------------------------
# Обслуживание: подменяемый месяц, считающая очередь, протухшие задачи.
# ---------------------------------------------------------------------------


class _CountingQueue:
    """Очередь, считающая вызовы `reap_expired`.

    Дросселирование проверяется именно ОТСУТСТВИЕМ вызова, а не его
    дешевизной, поэтому нужен счётчик, переживающий смену сессии: обслуживание
    строит очередь из своей сессии на каждый такт, и обычный объект-очередь
    обнулялся бы вместе с ней.
    """

    def __init__(self, settings: Settings) -> None:
        self.reap_calls = 0
        self._settings = settings
        self._session: AsyncSession | None = None

    def bind(self, session: AsyncSession) -> _CountingQueue:
        self._session = session
        return self

    async def reap_expired(self, now: datetime | None = None) -> ReapResult:
        self.reap_calls += 1
        assert self._session is not None
        return await PostgresTaskQueue(self._session, self._settings).reap_expired(now)


class _FailingQueue:
    """Сторож аренды, падающий так, как он падает в жизни: две одновременные
    уборки берут строки в разном порядке и получают взаимоблокировку. Отказ
    сторожа аренды — не гипотеза, а штатное событие на нескольких воркерах."""

    async def reap_expired(self, now: datetime | None = None) -> ReapResult:
        raise RuntimeError("симулированная взаимоблокировка двух сторожей аренды")


class _CommitRefusingSession:
    """Сессия, у которой падает `commit()`, — обрыв соединения между работой и
    её фиксацией. Всё остальное делегируется настоящей сессии: подменяется
    ровно та точка, в которой обслуживание обещает не ронять воркера."""

    def __init__(self, inner: AsyncSession) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def commit(self) -> None:
        raise RuntimeError("симулированный обрыв соединения при коммите такта обслуживания")


@pytest_asyncio.fixture
async def maintenance_factory(
    session_factory: async_sessionmaker[AsyncSession],
    fast_settings: Settings,
    config_snapshot_id: int,
) -> AsyncIterator[Callable[..., Any]]:
    async def factory(
        *,
        month_source: list[date] | None = None,
        monotonic: Callable[[], float] | None = None,
        counting_queue: bool = False,
        retention_months: int | None = None,
        failing_reap: bool = False,
        failing_commit: bool = False,
    ) -> Maintenance:
        settings = fast_settings
        if retention_months is not None:
            # `model_copy` не валидирует — и это здесь нужно: настройка ЗАПРЕЩАЕТ
            # отрицательный срок хранения (`ge=0`), но пол текущего месяца в SQL
            # обязан держать и то значение, которое настройка не пропустит.
            settings = settings.model_copy(update={"decision_retention_months": retention_months})

        counter = _CountingQueue(settings) if counting_queue else None

        def queue_factory(session: AsyncSession) -> Any:
            if failing_reap:
                return _FailingQueue()
            if counter is not None:
                return counter.bind(session)
            return PostgresTaskQueue(session, settings)

        sessions = session_factory
        if failing_commit:

            @asynccontextmanager
            async def refusing_sessions() -> AsyncIterator[Any]:
                async with session_factory() as session:
                    yield _CommitRefusingSession(session)

            sessions = refusing_sessions  # type: ignore[assignment]

        extra: dict[str, Any] = {}
        if month_source is not None:
            months = list(month_source)

            async def next_month(session: AsyncSession) -> date:
                # Последний названный месяц повторяется: тесту важна ГРАНИЦА,
                # а не длина списка.
                return months.pop(0) if len(months) > 1 else months[0]

            extra["month_source"] = next_month
        if monotonic is not None:
            extra["monotonic"] = monotonic

        maintenance = Maintenance(
            sessions, queue_factory, None, config_snapshot_id, settings, **extra
        )
        if counter is not None:
            # Атрибут ТЕСТОВЫЙ: обслуживание строит очередь из своей сессии на
            # каждый такт, и публичного `queue` у него нет и быть не должно.
            maintenance.queue = counter  # type: ignore[attr-defined]
        return maintenance

    yield factory


@dataclass(frozen=True, slots=True)
class _SeededTask:
    id: uuid.UUID
    url_normalized: str


_INSERT_EXPIRED_TASK = sa.text(
    """
    INSERT INTO task (id, kind, status, source_id, url_normalized, url_raw, host, payload,
                      priority, run_after, claimed_at, lease_until, worker_id, attempts,
                      last_outcome, created_at, updated_at)
    VALUES (:id, 'fetch_page', 'running', :source_id, :url, :url, 'expired.example',
            '{}'::jsonb, 0, clock_timestamp(), clock_timestamp(),
            clock_timestamp() + make_interval(secs => :lease_offset_s), :worker_id, :attempts,
            :outcome, clock_timestamp(), clock_timestamp())
    """
)


async def _seed_expired(
    session_factory: async_sessionmaker[AsyncSession],
    source: Source,
    *,
    number: int,
    attempts: int,
    outcome: Outcome | None,
    lease_offset_s: float = -60.0,
) -> _SeededTask:
    """Задача, зависшая за мёртвым воркером: `running`, владелец — идентификатор,
    которого больше нет ни у кого.

    `lease_offset_s` отсчитывается от часов БАЗЫ: отрицательный — аренда уже
    истекла (обычный случай), положительный — истечёт через столько секунд, и
    сторож аренды доберётся до неё не сразу, а на одном из следующих тактов.
    """
    task_id = uuid.uuid4()
    url = f"https://expired.example/{number}"
    async with session_factory() as session:
        await session.execute(
            _INSERT_EXPIRED_TASK,
            {
                "id": task_id,
                "source_id": source.id,
                "url": url,
                "worker_id": "orion-погибший-воркер",
                "attempts": attempts,
                "outcome": outcome.value if outcome is not None else None,
                "lease_offset_s": lease_offset_s,
            },
        )
        await session.commit()
    return _SeededTask(id=task_id, url_normalized=url)


@pytest_asyncio.fixture
async def expired_tasks(
    session_factory: async_sessionmaker[AsyncSession], source_row: Source, fast_settings: Settings
) -> list[_SeededTask]:
    """Две задачи с истёкшей арендой и НЕИСЧЕРПАННЫМИ попытками — обе обязаны
    вернуться в очередь, и ровно по одному разу на двоих обслуживаний."""
    return [
        await _seed_expired(
            session_factory,
            source_row,
            number=number,
            attempts=1,
            outcome=Outcome.SOURCE_UNREACHABLE,
        )
        for number in range(2)
    ]


@pytest_asyncio.fixture
async def exhausted_task(
    session_factory: async_sessionmaker[AsyncSession], source_row: Source, fast_settings: Settings
) -> _SeededTask:
    """Задача, которой сторож аренды выпишет смерть: попытки исчерпаны, и
    последний известный исход у неё ЕСТЬ."""
    return await _seed_expired(
        session_factory,
        source_row,
        number=100,
        attempts=fast_settings.task_max_attempts,
        outcome=Outcome.SOURCE_UNREACHABLE,
    )


@pytest_asyncio.fixture
async def expiring_soon_task(
    session_factory: async_sessionmaker[AsyncSession], source_row: Source, fast_settings: Settings
) -> _SeededTask:
    """Задача, аренда которой истечёт ЧЕРЕЗ СЕКУНДУ: на первом такте
    обслуживания она ещё жива, а похоронит её такт ВНУТРИ цикла воркера.

    Секунда — не наугад: первый такт делается первым же действием `run()`, то
    есть в первые миллисекунды прогона (вся сюита из 32 тестов пакета идёт
    20 с), а такт круга, до которого доживает эта задача, приходится на время
    после сна между кругами.
    """
    return await _seed_expired(
        session_factory,
        source_row,
        number=300,
        attempts=fast_settings.task_max_attempts,
        outcome=Outcome.SOURCE_UNREACHABLE,
        lease_offset_s=1.0,
    )


@pytest_asyncio.fixture
async def silently_expired_task(
    session_factory: async_sessionmaker[AsyncSession], source_row: Source, fast_settings: Settings
) -> _SeededTask:
    """Та же смерть, но задача НИ РАЗУ не сообщила исхода: зависший
    обработчик, ради которого метрика обобщённых исходов и заведена."""
    return await _seed_expired(
        session_factory,
        source_row,
        number=200,
        attempts=fast_settings.task_max_attempts,
        outcome=None,
    )


@pytest_asyncio.fixture
async def journal_write(
    session_factory: async_sessionmaker[AsyncSession], config_snapshot_id: int
) -> Callable[[], Any]:
    """Запись решения ЗА ТЕКУЩИЙ МЕСЯЦ — проверка того, что ретенция не
    отцепила партицию, в которую пишет каждая стадия конвейера."""

    async def write() -> None:
        async with session_factory() as session:
            await DecisionJournal(session, config_snapshot_id).record(
                stage=PipelineStage.QUEUE,
                outcome=Outcome.UNKNOWN_FAILURE,
                reason="проверка того, что партиция текущего месяца на месте",
                source_id=None,
                url_normalized="https://retention.example/probe",
                source_rules_version=1,
            )
            await session.commit()

    return write
