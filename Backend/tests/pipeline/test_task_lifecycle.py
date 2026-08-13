"""Границы транзакций конвейера: что становится ФАКТОМ и в какой момент.

Докстринг `pipeline.py` объявляет две независимые границы (уроки
предшественника D1 и находка 4.2 аудита), и обе до этого файла держались на
одном честном слове:

1. `enqueue_source` коммитит поставленную задачу сам. В проде фабрика сессий
   отдаёт на каждый вызов СВОЁ соединение, и `__aexit__` закрывает его без
   коммита — снятие `session.commit()` означает, что задача `COLLECT_LIST`
   исчезает вместе с сессией, а источник молча не обходится НИКОГДА, не
   оставив ни строки в журнале, ни ошибки. Общая фикстура `pipeline`
   (см. `conftest.py`) отдаёт ОДНУ живую сессию на все вызовы и границу
   транзакции здесь проверить принципиально не может — поэтому тесты этого
   файла работают на настоящих отдельных соединениях.
2. Записи задачи (`RawItem`/`Fetch`/`Publication`/`Decision`) и её
   `complete()` коммитятся ОДНИМ вызовом `session.commit()`. Если обработка
   падает до этого коммита — не остаётся НИ ОДНОЙ наполовину записанной
   строки. Существующие тесты падения (`test_a_crash_between_fetch_and_...`,
   `test_a_poisoned_task_...`) роняют обработку РАНЬШЕ, чем пишется строка
   `fetch`, поэтому «наполовину записанная задача» ими не воспроизводится
   вовсе: и при откате, и при коммите база выглядит одинаково пустой.

Ни один тест здесь не ходит в сеть — весь HTTP замощен `httpx.MockTransport`
поверх фикстур `tests/fixtures/http/` (см. `conftest.py` этого пакета).
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.journal import ConfigSnapshotRegistry
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.raw_item import RawItem
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import Pipeline
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskKind, TaskStatus
from orion_aggregator.storage.protocol import BlobStore

pytestmark = pytest.mark.asyncio


async def _rows(session, model):
    result = await session.execute(select(model))
    return list(result.scalars().all())


# ---------------------------------------------------------------------------
# Граница 1: enqueue_source коммитит задачу сам.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def committed_source(migrated_database: str) -> AsyncIterator[Source]:
    """Источник, закоммиченный ПО-НАСТОЯЩЕМУ, на собственном соединении.

    Откатывающаяся фикстура `session` здесь не годится: проверяется ровно
    видимость записи ДРУГОМУ соединению, а незакоммиченный источник не виден
    ему и сам по себе — тест зеленел бы (или падал) по постороннему поводу.
    """
    engine = make_engine(migrated_database)
    maker = make_sessionmaker(engine)
    async with maker() as setup:
        source = Source(
            name="Committed Entry Point",
            home_url="https://committed.example/",
            type=SourceType.FEED,
            entry_point_url="https://committed.example/feed/",
            next_crawl_at=datetime.now(UTC),
        )
        setup.add(source)
        await setup.commit()
    try:
        yield source
    finally:
        async with maker() as cleanup:
            # Задачи первыми: `task.source_id` объявлен ON DELETE RESTRICT
            # (аудит этапа 0, находка 5.7).
            await cleanup.execute(sa.delete(Task).where(Task.source_id == source.id))
            await cleanup.execute(sa.delete(Source).where(Source.id == source.id))
            await cleanup.commit()
        await engine.dispose()


async def test_enqueue_source_commits_the_task_before_it_returns(
    migrated_database: str,
    committed_source: Source,
    blob_store: BlobStore,
    downloader: Downloader,
    robots_factory,
    settings: Settings,
) -> None:
    """Задача, поставленная `enqueue_source`, видна ДРУГОМУ соединению.

    Это и есть та единственная разница, которую снятие `session.commit()` из
    `enqueue_source` делает наблюдаемой: в тестовой сборке всё пишется в одну
    и ту же сессию, и без коммита набор остаётся целиком зелёным, а в проде
    источник тихо выпадает из обхода навсегда — без записи в журнале, без
    исхода, без ошибки. Дремлющий источник, который перестал обходиться и не
    даёт ни одного сигнала, — ровно провал предшественника.
    """
    engine = make_engine(migrated_database)
    maker = make_sessionmaker(engine)
    writer = maker()
    reader = maker()
    try:
        snapshot_id = await ConfigSnapshotRegistry(writer).ensure({"pipeline_test": "enqueue"})
        await writer.commit()
        queue = PostgresTaskQueue(writer, settings)

        @asynccontextmanager
        async def factory() -> AsyncIterator[AsyncSession]:
            yield writer

        pipeline = Pipeline(
            factory,
            lambda _session: queue,
            robots_factory,
            blob_store,
            downloader,
            snapshot_id,
            settings,
        )
        task_id = await pipeline.enqueue_source(committed_source)

        # `reader` — отдельное соединение и отдельная транзакция: незакоммиченной
        # строки для него не существует.
        seen = await reader.get(Task, task_id)
        assert seen is not None, (
            "enqueue_source вернул id задачи, которой нет ни для кого, кроме его "
            "собственной сессии, — в проде эта задача исчезнет вместе с ней"
        )
        assert seen.kind is TaskKind.COLLECT_LIST
        assert seen.status is TaskStatus.READY
    finally:
        await writer.rollback()
        await writer.close()
        await reader.rollback()
        await reader.close()
        await engine.dispose()


async def test_the_entry_point_task_carries_the_host_of_its_entry_point(session, pipeline, source):
    """Ворота вежливости — по ХОСТУ (`models/host_gate.py`), и задача без
    `host` их не проходит вовсе: `claim()` берёт такие задачи отдельным CTE
    `null_host_candidates`, не подчиняющимся ни воротам, ни правилу «одна
    задача на хост за вызов».

    У `FETCH_PAGE` то же самое уже сторожат тесты падения (задача без хоста
    выдавалась бы пачками, и счёт захваченных задач ломался бы), а у
    `COLLECT_LIST` — нет: лент на источник по одной, и промах остаётся
    невидимым ровно до того дня, когда десяток источников одного хоста
    опрашивается залпом и хост отвечает 429 или защитой от роботов.
    """
    task_id = await pipeline.enqueue_source(source)

    task = await session.get(Task, task_id, populate_existing=True)
    assert task is not None
    assert task.host == "a.example"


# ---------------------------------------------------------------------------
# Граница 2: записи задачи и её complete() — одна транзакция.
# ---------------------------------------------------------------------------


async def test_a_crash_after_the_fetch_row_leaves_no_half_written_task(
    session, pipeline, source, blob_store, monkeypatch
):
    """Падение ПОСЛЕ того, как строка `fetch` и запись журнала уже отправлены
    в базу, не оставляет от задачи ничего.

    Момент падения выбран намеренно поздним. `_process_collect_list` пишет
    строку слоя загрузок и решение стадии COLLECT, делает `flush()` — и только
    потом идёт в хранилище за телом ленты. Отказ хранилища на ЧТЕНИИ (а не на
    записи, как в соседних тестах падения) попадает ровно в этот промежуток:
    строки уже во flush'е, `complete()` ещё не вызван. Замена `rollback()` на
    `commit()` в обработчике исключения фиксирует именно это состояние —
    задача при переподхвате запишет строку `fetch` второй раз, а как только за
    `upsert` появится следующий шаг (разбор, дата, язык — этап 1), тем же
    коммитом уедет НЕПОЛНАЯ публикация: та же ложная приёмка, только позже.
    """

    async def refuses_to_read(sha256: str) -> bytes:
        raise OSError("симулированный отказ файловой системы при чтении blob")

    monkeypatch.setattr(blob_store, "get", refuses_to_read)

    await pipeline.enqueue_source(source)
    assert (await pipeline.run_once("w1")).claimed == 1

    assert await _rows(session, Fetch) == [], (
        "строка слоя загрузок упавшей задачи осталась зафиксированной — "
        "при переподхвате она будет записана второй раз"
    )
    assert await _rows(session, RawItem) == []
    # В журнале остаётся РОВНО запись об отказе задачи (её пишет
    # `_record_task_failure` уже ПОСЛЕ отката, своей транзакцией) — и ничего
    # из того, что успела записать сама обработка.
    decisions = await _rows(session, Decision)
    assert [d.details.get("task_kind") for d in decisions] == [TaskKind.COLLECT_LIST.value]


async def test_a_failure_to_complete_the_task_rolls_back_the_rows_it_wrote(
    session, pipeline, source, queue, monkeypatch
):
    """`complete()` живёт В ТОЙ ЖЕ транзакции, что и записи своей задачи.

    Проверяется это единственным способом, каким транзакционную границу вообще
    можно наблюдать снаружи: `complete()` роняется, и если он был внутри
    транзакции задачи — вместе с ним обязано откатиться всё, что задача
    записала. Вынесенный вперёд `session.commit()` (записи фиксируются, а
    завершение задачи уходит за границу своей транзакции) оставляет строки на
    месте, и тест краснеет.

    Цена вынесенного вперёд коммита в проде не гипотетическая: задача остаётся
    RUNNING со всеми своими записями, `reap_expired` по истечении аренды
    возвращает её в READY, и та же страница скачивается и обрабатывается
    второй раз — ровно метрика «повторных скачиваний одной страницы ≤ 1,05»,
    которую этап 0 обязан удержать.
    """

    async def refuses_to_complete(task_id, worker_id) -> None:
        raise RuntimeError("симулированный отказ очереди при завершении задачи")

    monkeypatch.setattr(queue, "complete", refuses_to_complete)

    await pipeline.enqueue_source(source)
    assert (await pipeline.run_once("w1")).claimed == 1

    assert await _rows(session, Fetch) == []
    assert await _rows(session, RawItem) == []
    # Задачи, которые обработка успела поставить в очередь, — часть той же
    # транзакции и обязаны откатиться вместе с остальным.
    fetch_tasks = await session.execute(
        select(sa.func.count()).select_from(Task).where(Task.kind == TaskKind.FETCH_PAGE)
    )
    assert fetch_tasks.scalar_one() == 0
