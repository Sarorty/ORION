import asyncio
import contextlib
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
import sqlalchemy as sa
import sqlalchemy.exc
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import _task_url_raw
from orion_aggregator.queue.postgres import PostgresTaskQueue, backoff_for_attempt
from orion_aggregator.queue.protocol import (
    ClaimedTask,
    ClaimResult,
    TaskKind,
    TaskSpec,
    TaskStatus,
)

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def source(session: AsyncSession) -> Source:
    """Источник внутри savepoint-транзакции фикстуры `session`: виден в этой
    же сессии, откатывается вместе с тестом — годится для всех тестов,
    работающих через один общий `session`."""
    src = Source(
        name="Queue Test Source",
        home_url="https://queue-source.example/",
        type=SourceType.FEED,
        entry_point_url="https://queue-source.example/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


@pytest_asyncio.fixture
async def source_id(migrated_database: str) -> AsyncIterator[uuid.UUID]:
    """Источник, закоммиченный по-настоящему через собственное соединение —
    нужен тестам, которые открывают НЕСКОЛЬКО независимых соединений и должны
    видеть его как реально существующую (закоммиченную) строку, а не как
    содержимое чужого незакоммиченного savepoint'а."""
    engine = make_engine(migrated_database)
    maker = make_sessionmaker(engine)
    async with maker() as s:
        src = Source(
            name="Queue Concurrency Source",
            home_url="https://queue-concurrency-source.example/",
            type=SourceType.FEED,
            entry_point_url="https://queue-concurrency-source.example/feed/",
            next_crawl_at=datetime.now(UTC),
        )
        s.add(src)
        await s.commit()
        sid = src.id
    try:
        yield sid
    finally:
        async with maker() as s:
            # Задачи удаляются ЯВНО и первыми: `task.source_id` объявлен
            # ON DELETE RESTRICT (аудит этапа 0, находка 5.7 — удаление
            # источника не имеет права молча уносить чужие строки), поэтому
            # источник с непустой очередью не удалится. Это по-прежнему два
            # оператора, а не обход строк по одной.
            await s.execute(sa.delete(Task).where(Task.source_id == sid))
            await s.execute(sa.delete(Source).where(Source.id == sid))
            await s.commit()
        await engine.dispose()


@pytest_asyncio.fixture
async def session_factory(
    migrated_database: str,
) -> AsyncIterator[Callable[[], AsyncSession]]:
    """Каждый вызов возвращает сессию на СОБСТВЕННОМ движке/соединении.

    Общая фикстура `session` держит одно соединение (и одну транзакцию) на
    весь тест — этого недостаточно для проверки `SKIP LOCKED`: он значим
    только между РЕАЛЬНО параллельными транзакциями на разных соединениях,
    а не внутри одной. Возвращаем фабрику, а не готовую сессию, чтобы тест
    сам решал, сколько независимых соединений ему нужно.
    """
    engines: list[AsyncEngine] = []

    def factory() -> AsyncSession:
        engine = make_engine(migrated_database)
        engines.append(engine)
        return make_sessionmaker(engine)()

    yield factory

    for engine in engines:
        await engine.dispose()


async def test_claim_returns_a_ready_task(session, source):
    q = PostgresTaskQueue(session)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host="a.example",
            payload={},
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert [c.url_normalized for c in claimed] == ["https://a.example/x"]


async def test_a_task_is_never_claimed_twice_concurrently(session_factory, source_id):
    """SKIP LOCKED: два воркера в параллельных транзакциях не берут одну задачу.

    Детерминизм без гонки по реальному времени: воркер 1 захватывает задачу
    и НЕ коммитит — блокировка строки удерживается, пока мы явно не вызовем
    commit. Пока она удержана, воркер 2 (второе, независимое соединение)
    обязан её пропустить (SKIP LOCKED), а не встать в очередь на неё и не
    получить её повторно. Приоритет 10 у concurrent-a.example гарантирует,
    что воркер 1 детерминированно захватит именно эту задачу первой (иначе
    выбор между двумя ready-задачами с одинаковым приоритетом был бы
    нестабилен). Таймаут на claim() воркера 2 превращает потенциальное
    зависание (если бы claim() был устроен как обычный FOR UPDATE без
    SKIP LOCKED и ждал освобождения строки) в явный провал теста, а не в
    вечное ожидание.
    """
    setup = session_factory()
    try:
        q_setup = PostgresTaskQueue(setup)
        id1 = await q_setup.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source_id,
                url_normalized="https://concurrent-a.example/1",
                host="concurrent-a.example",
                payload={},
                priority=10,
            )
        )
        id2 = await q_setup.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source_id,
                url_normalized="https://concurrent-b.example/1",
                host="concurrent-b.example",
                payload={},
                priority=0,
            )
        )
        await setup.commit()
    finally:
        await setup.close()

    s1 = session_factory()
    s2 = session_factory()
    try:
        q1 = PostgresTaskQueue(s1)
        q2 = PostgresTaskQueue(s2)
        claimed1 = (
            await q1.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
        ).tasks
        claimed2 = (
            await asyncio.wait_for(
                q2.claim("w2", [TaskKind.FETCH_PAGE], limit=2, lease=timedelta(seconds=60)),
                timeout=5,
            )
        ).tasks
        await s1.commit()
        await s2.commit()
    finally:
        await s1.close()
        await s2.close()

    ids1 = {c.id for c in claimed1}
    ids2 = {c.id for c in claimed2}
    assert ids1.isdisjoint(ids2)
    assert ids1 | ids2 == {id1, id2}

    cleanup = session_factory()
    try:
        await cleanup.execute(sa.delete(Task).where(Task.id.in_([id1, id2])))
        await cleanup.execute(
            sa.delete(HostGate).where(
                HostGate.host.in_(["concurrent-a.example", "concurrent-b.example"])
            )
        )
        await cleanup.commit()
    finally:
        await cleanup.close()


async def test_claim_never_hands_the_same_task_to_two_of_n_concurrent_workers(
    session_factory, source_id
):
    """Critical-регресс (найден нагрузочным прогоном задачи 11, не пойман ни
    юнит-тестами, ни двумя ревью): `claim()` выбирал кандидатов БЕЗ блокировки,
    затем блокировал их по id вторым шагом — классическое
    time-of-check-to-time-of-use окно. `SKIP LOCKED` ничего не давало: если
    конкурент к моменту нашей блокировки уже закоммитил свой `UPDATE`, строка
    физически свободна, и мы блокировали и обновляли её заново (задача
    выдавалась дважды, `attempts` натикивал 2 за один раунд). Эмпирически на
    `orion_load` при 16 конкурентных воркерах: 100–300 повторных выдач на
    500–600 задач, до 75% дублей на части прогонов.

    ЭТОТ ТЕСТ СИЛЬНО ВЕРОЯТНОСТНЫЙ, НЕ ДЕТЕРМИНИРОВАННЫЙ, и это осознанный
    выбор, а не недосмотр: уязвимое окно — между двумя CTE ВНУТРИ одного
    атомарного SQL-запроса (`candidates`/`null_host_candidates` без лока и
    `locked` с `FOR UPDATE SKIP LOCKED`), и Python-код не может прерваться
    посреди одного запроса, чтобы гарантированно вставить туда конкурента —
    в отличие от `test_a_task_is_never_claimed_twice_concurrently` выше, где
    гонка разнесена по двум ЯВНЫМ шагам (claim без commit, потом второй
    claim) и потому детерминируема через удержание лока. Здесь единственный
    способ воспроизвести гонку — запустить реальную конкурентную нагрузку
    (много воркеров, общий пул задач, независимые соединения, запущены
    через `asyncio.gather`) и положиться на то, что вероятность попадания в
    окно высока при достаточном объёме и параллелизме. Параметры ниже (300
    хостов, 16 воркеров, два независимых раунда) подобраны эмпирически: на
    сломанной реализации (без `AND status = 'ready'` в `locked`/`updated`)
    эти параметры ловили от 0 до 75% дублей за раунд при прямой проверке
    против `orion_load` (см. отчёт задачи 6) — то есть хотя бы один из двух
    раундов почти наверняка поймает регресс, если она вернётся, но
    гарантии на 100% нет ни у одного теста этой формы.
    """
    n_workers = 16
    n_hosts = 300
    # Заметно меньше n_hosts, а не "запросить всё": воркер, забирающий весь
    # пул одним вызовом, обычно успевает закоммититься раньше, чем другие
    # воркеры вообще начнут свой шаг кандидатов, и гонка гаснет сама собой
    # не из-за фикса, а из-за отсутствия оставшегося пересечения. Малый
    # limit держит пул «живым» дольше, оставляя конкуренцию на несколько
    # раундов блокировки подряд — так это и воспроизводилось на orion_load.
    claim_limit = 40

    async def one_round() -> None:
        setup = session_factory()
        task_ids: list[uuid.UUID] = []
        try:
            q_setup = PostgresTaskQueue(setup)
            for h in range(n_hosts):
                tid = await q_setup.enqueue(
                    TaskSpec(
                        kind=TaskKind.FETCH_PAGE,
                        source_id=source_id,
                        url_normalized=f"https://race-{h}.example/x",
                        host=f"race-{h}.example",
                        payload={},
                    )
                )
                task_ids.append(tid)
            await setup.commit()
        finally:
            await setup.close()

        async def one_worker(worker_id: str) -> list[uuid.UUID]:
            s = session_factory()
            try:
                q = PostgresTaskQueue(s)
                claimed = (
                    await q.claim(
                        worker_id,
                        [TaskKind.FETCH_PAGE],
                        limit=claim_limit,
                        lease=timedelta(seconds=60),
                    )
                ).tasks
                await s.commit()
                return [c.id for c in claimed]
            finally:
                await s.close()

        try:
            results = await asyncio.gather(*(one_worker(f"w{i}") for i in range(n_workers)))
            all_ids = [tid for batch in results for tid in batch]
            duplicates = {tid: c for tid, c in Counter(all_ids).items() if c > 1}
            assert duplicates == {}, (
                f"claim() выдал одну и ту же задачу нескольким воркерам: {duplicates}"
            )

            check = session_factory()
            try:
                rows = await check.execute(
                    sa.select(Task.id, Task.attempts).where(Task.id.in_(task_ids))
                )
                over_claimed = [(tid, attempts) for tid, attempts in rows.all() if attempts > 1]
                assert over_claimed == [], f"attempts > 1 после одного раунда: {over_claimed}"
            finally:
                await check.close()
        finally:
            cleanup = session_factory()
            try:
                await cleanup.execute(sa.delete(Task).where(Task.id.in_(task_ids)))
                await cleanup.execute(
                    sa.delete(HostGate).where(
                        HostGate.host.in_([f"race-{h}.example" for h in range(n_hosts)])
                    )
                )
                await cleanup.commit()
            finally:
                await cleanup.close()

    # Два независимых раунда — не для "детерминизма" (его здесь нет и не
    # может быть), а чтобы поднять вероятность попадания в окно хотя бы
    # одним из них, раз ни один раунд её не гарантирует.
    await one_round()
    await one_round()


async def test_expired_lease_returns_the_task_to_ready(session, source):
    """Ответ на «падение обработчика между скачиванием и коммитом» (решение Р1).

    host=None — намеренно: reap_expired не трогает host_gate (упавший воркер
    трактуется так же, как явный fail(), без скидки по воротам хоста), так что
    у этого теста, в отличие от test_host_gate_defers_the_next_task_of_the_same_host,
    нет причин завязываться на политесс-тайминг. С реальным хостом второй
    claim() ниже конкурировал бы с воротами, которые сам же первый claim()
    выставил, — это было бы про host_gate, а не про аренду.
    """
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host=None,
            payload={},
        )
    )
    await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))
    assert (await q.reap_expired(datetime.now(UTC))).requeued == 1
    # Возврат по аренде теперь откладывает задачу растущей задержкой (Р3), и
    # без отматывания срока второй claim() не нашёл бы её вовсе. Тест — про
    # то, что задача ВЕРНУЛАСЬ в очередь и сохранила счётчик попыток; саму
    # задержку сторожит `test_a_task_returned_by_the_reaper_is_not_claimable_at_once`.
    await _reopen_after_the_reaper(session, task_id)
    again = (await q.claim("w2", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))).tasks
    assert again[0].id == task_id
    assert again[0].attempts == 2


async def test_attempts_are_capped_and_the_task_dies(session, source):
    """После task_max_attempts повторов статус DEAD, задача больше не выдаётся."""
    q = PostgresTaskQueue(session)
    settings = get_settings()
    # host=None: тест проверяет именно предел попыток, а не ворота хоста —
    # с реальным хостом вторая попытка в этом же цикле была бы отложена
    # host_gate раньше, чем истощится счётчик попыток (см. host_gate-тесты).
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host=None,
            payload={},
        )
    )

    for _ in range(settings.task_max_attempts):
        claimed = (
            await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
        ).tasks
        assert len(claimed) == 1
        assert claimed[0].id == task_id
        # retry_after=0, а не None: дефолтный экспоненциальный бэкофф увёл бы
        # run_after в будущее и следующая итерация не нашла бы задачу готовой.
        await q.fail(claimed[0].id, "w1", Outcome.TIMEOUT, retry_after=timedelta(seconds=0))

    task = await session.get(Task, task_id, populate_existing=True)
    assert task is not None
    assert task.status == TaskStatus.DEAD

    again = (await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))).tasks
    assert again == []


async def test_host_gate_defers_the_next_task_of_the_same_host(session, source):
    """Ограничение частоты — по хосту, а не пауза между источниками (источники §3)."""
    q = PostgresTaskQueue(session)
    for path in ("x", "y"):
        await q.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source.id,
                url_normalized=f"https://a.example/{path}",
                host="a.example",
                payload={},
            )
        )
    first = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert len(first) == 1  # второй адрес того же хоста отложен воротами хоста
    second = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert second == []


async def test_different_hosts_are_claimed_together(session, source):
    """Два разных хоста выдаются одним claim() — лимит действует на хост, а не
    глобально на весь вызов."""
    q = PostgresTaskQueue(session)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host="a.example",
            payload={},
        )
    )
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://b.example/y",
            host="b.example",
            payload={},
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert len(claimed) == 2
    assert {c.host for c in claimed} == {"a.example", "b.example"}


async def test_null_host_tasks_are_not_limited_to_one_per_claim(session, source):
    """`host IS NULL` — единственная причина, по которой candidates в claim()
    разбит на два CTE (решение 5 задачи): DISTINCT ON (host) схлопнул бы ВСЕ
    задачи без хоста в одну группу (NULL = NULL для DISTINCT ON), выдав только
    одну из них за вызов. `null_host_candidates` обходит это, не подчиняясь
    ограничению «одна задача на хост за вызов» вовсе."""
    q = PostgresTaskQueue(session)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://no-host.example/1",
            host=None,
            payload={},
        )
    )
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://no-host.example/2",
            host=None,
            payload={},
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert len(claimed) == 2
    assert {c.url_normalized for c in claimed} == {
        "https://no-host.example/1",
        "https://no-host.example/2",
    }


async def test_queue_survives_a_restart(migrated_database, source_id):
    """Критерий готовности этапа 0: очередь переживает перезапуск.

    enqueue в одном engine, dispose, новый engine — задача на месте, в
    статусе READY. Реальный commit обязателен: перезапуск роняет процесс
    воркера, а не транзакцию БД, поэтому откатывающаяся фикстура `session`
    здесь не годится — нужен факт, переживший настоящий commit.
    """
    engine1 = make_engine(migrated_database)
    maker1 = make_sessionmaker(engine1)
    try:
        async with maker1() as s1:
            q1 = PostgresTaskQueue(s1)
            task_id = await q1.enqueue(
                TaskSpec(
                    kind=TaskKind.FETCH_PAGE,
                    source_id=source_id,
                    url_normalized="https://restart.example/x",
                    host="restart.example",
                    payload={},
                )
            )
            await s1.commit()
    finally:
        await engine1.dispose()

    # "Перезапуск": совершенно новый движок, никак не связанный с прежним
    # соединением/пулом — как будто предыдущий процесс воркера умер.
    engine2 = make_engine(migrated_database)
    maker2 = make_sessionmaker(engine2)
    try:
        async with maker2() as s2:
            task = await s2.get(Task, task_id)
            assert task is not None
            assert task.status == TaskStatus.READY
    finally:
        async with maker2() as cleanup:
            await cleanup.execute(sa.delete(Task).where(Task.id == task_id))
            await cleanup.commit()
        await engine2.dispose()


async def test_backoff_for_attempt_doubles_and_caps_at_one_hour():
    """Решение 6 задачи: экспоненциальный бэкофф вынесен в отдельную
    тестируемую функцию — база 60с, удвоение, потолок в час."""
    assert backoff_for_attempt(1) == timedelta(seconds=60)
    assert backoff_for_attempt(2) == timedelta(seconds=120)
    assert backoff_for_attempt(3) == timedelta(seconds=240)
    assert backoff_for_attempt(4) == timedelta(seconds=480)
    assert backoff_for_attempt(5) == timedelta(seconds=960)
    assert backoff_for_attempt(7) == timedelta(seconds=3600)
    assert backoff_for_attempt(10) == timedelta(seconds=3600)


async def test_extend_lease_pushes_the_deadline_forward(session, source):
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host=None,
            payload={},
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=5))
    ).tasks
    original_lease_until = claimed[0].lease_until

    assert await q.extend_lease(task_id, "w1", timedelta(seconds=120)) is True

    task = await session.get(Task, task_id, populate_existing=True)
    assert task is not None
    assert task.lease_until is not None
    assert task.lease_until > original_lease_until


async def test_payload_round_trips_as_a_dict_through_raw_sql_claim(session, source):
    """`claim()` читает JSONB через сырой `sa.text()`, а не через ORM-колонку —
    нужно отдельно убедиться, что asyncpg всё равно декодирует его в dict, а
    не отдаёт вызывающему сырую JSON-строку (ниже по конвейеру код читает
    payload как словарь)."""
    q = PostgresTaskQueue(session)
    payload = {"nested": {"a": 1}, "list": [1, 2, 3]}
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host=None,
            payload=payload,
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    ).tasks
    assert isinstance(claimed[0].payload, dict)
    assert claimed[0].payload == payload


async def test_claim_advances_updated_at(session, source):
    """`task.updated_at` объявлен с `onupdate=clock_timestamp()` в ORM, но
    каждая мутация задачи в PostgresTaskQueue идёт сырым `sa.text()` —
    `onupdate` это ORM/Core-конструкция, сырой SQL её не видит и не запускает.
    `claim()` обязан продвигать `updated_at` явным присваиванием в самом
    UPDATE. Сравнение — не тавтология: `clock_timestamp()`, а не `now()`
    (см. models/source.py) — время реального выполнения оператора, а не
    момент начала транзакции, который в фикстуре `session` один и тот же для
    enqueue и claim()."""
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/x",
            host=None,
            payload={},
        )
    )
    before = await session.get(Task, task_id, populate_existing=True)
    assert before is not None
    original_updated_at = before.updated_at

    await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))

    after = await session.get(Task, task_id, populate_existing=True)
    assert after is not None
    assert after.updated_at > original_updated_at


async def test_host_gate_min_interval_ms_defaults_from_settings(session, monkeypatch):
    """`HostGate.min_interval_ms` несёт Python-side default (models/host_gate.py)
    для строк, создаваемых через ORM напрямую — в отличие от `gate_upsert`
    в `_CLAIM_SQL`, который сам передаёт значение и этот default не проходит.

    Ожидаемое значение задаётся ЛИТЕРАЛОМ, а настройка переопределяется через
    окружение. Раньше тест сверял `gate.min_interval_ms` с
    `get_settings().default_host_interval_ms` — то есть обе стороны равенства
    вычислялись одним и тем же выражением, и он оставался зелёным, даже если
    default вообще переставал смотреть на настройки (`default=2000` константой).
    Единственное, что он был способен поймать, — полное отсутствие
    Python-side default'а: тогда NOT NULL дал бы IntegrityError.

    `cache_clear()` обязателен с обеих сторон: `get_settings` кэширован
    `lru_cache`, и без сброса ни новое значение не подхватится, ни старое не
    вернётся следующим тестам.
    """
    monkeypatch.setenv("ORION_DEFAULT_HOST_INTERVAL_MS", "777")
    get_settings.cache_clear()
    try:
        gate = HostGate(host="orm-default.example", next_allowed_at=datetime.now(UTC))
        session.add(gate)
        await session.flush()
        assert gate.min_interval_ms == 777
    finally:
        monkeypatch.undo()
        get_settings.cache_clear()


async def test_complete_leaves_alone_a_task_that_is_not_running(session, source):
    """`complete()` переводит в `done` только задачу, которую кто-то держит в
    работе (аудит этапа 0, находка 4.5).

    До правки оператор адресовал строку одним лишь `id` и штамповал `done`
    поверх ЛЮБОГО состояния. Оба воспроизведённых случая ниже — молчаливая
    потеря адреса, самая дорогая ошибка по правилу `fetching/classify.py`:
    задача, помеченная `done`, из очереди больше не выйдет, а публикации по
    ней нет и не было. Задача в `ready` вообще никем не выполнялась; задача в
    `dead` исчерпала попытки и обязана остаться видимым отказом, а не
    превратиться в тихий успех.

    Чего эта проверка не закрывала — перехват задачи новым владельцем: там
    статус как раз `running`. Его закрывает сверка `worker_id` (Р2 этапа 1),
    и сторожит её `test_a_stale_owner_cannot_complete_the_task_of_its_new_owner`;
    здесь проверяется вторая половина предиката, статус, — обе нужны, и обе
    поодиночке выживали в мутационном прогоне.
    """
    q = PostgresTaskQueue(session)
    ready_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/never-claimed",
            host="a.example",
            payload={},
        )
    )
    dead_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://b.example/dead",
            host="b.example",
            payload={},
        )
    )
    await session.execute(
        sa.update(Task).where(Task.id == dead_id).values(status=TaskStatus.DEAD.value)
    )
    await session.flush()

    assert await q.complete(ready_id, "w1") is False
    assert await q.complete(dead_id, "w1") is False
    await session.flush()

    statuses = dict(
        (
            await session.execute(
                sa.select(Task.id, Task.status).where(Task.id.in_([ready_id, dead_id]))
            )
        ).all()
    )
    assert statuses[ready_id] == TaskStatus.READY
    assert statuses[dead_id] == TaskStatus.DEAD


async def test_fail_does_not_resurrect_a_finished_task(session, source):
    """Обратная половина находки 4.5: `fail()` воскрешал терминальную `done`
    обратно в `ready`.

    Цена этой половины другая и меньшая — не потеря, а повторная работа по
    уже обработанному адресу (её съедает идемпотентный `upsert` публикации),
    поэтому чинится она не ради катастрофы, а ради того, чтобы `done` значило
    `done`. Возврат `fail()` при этом обязан говорить правду: статус, в
    котором задача НАХОДИТСЯ, а не тот, в который её собирались перевести, —
    иначе `Pipeline._record_task_failure` запишет в журнал решений отказ,
    которого не было.
    """
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/done",
            host="a.example",
            payload={},
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert [c.id for c in claimed] == [task_id]
    assert await q.complete(task_id, "w1") is True
    await session.flush()

    returned = await q.fail(task_id, "w1", Outcome.TIMEOUT, retry_after=None)

    assert returned.recorded is False
    assert returned.status is TaskStatus.DONE
    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.status == TaskStatus.DONE
    assert row.last_outcome is None


# Параметры гоночного теста ниже (находка 4.4). Окно между CTE `candidates` и
# CTE `locked` — это ДЛИТЕЛЬНОСТЬ САМОГО ОПЕРАТОРА `claim()`, других способов
# его открыть нет: посев делает шаг кандидатов достаточно долгим, чтобы
# короткий UPDATE конкурента гарантированно уложился внутрь. Подобрано
# прогоном на PostgreSQL 17 в docker compose: 8000 задач с широким `host`
# (сортировка `DISTINCT ON (host)` при `work_mem = 64kB` уходит на диск) дают
# ~280 мс на claim(). Порог `_EPQ_MIN_CLAIM_S` — не украшение: если на чьей-то
# машине посев окажется мал и claim() отработает быстро, тест обязан сказать
# об этом вслух, а не зазеленеть, ничего не проверив.
_EPQ_HOST_PREFIX = "epq-"
_EPQ_TASKS = 8000
_EPQ_HOST_WIDTH = 400
_EPQ_MIN_CLAIM_S = 0.15


async def test_claim_does_not_hand_out_a_task_whose_run_after_moved_into_the_future(
    session_factory, source_id
):
    """Шаг блокировки перепроверяет не только статус, но и срок (находка 4.4).

    Сценарий, ради которого тест написан: воркер X получил 429 и вызвал
    `fail(RATE_LIMITED, retry_after=...)` — задача снова `ready`, но
    `run_after` сдвинут вперёд. Воркер Y, чей снапшот старше этого коммита,
    доходит до шага `locked`: строка свободна, статус подходит — и задача
    выдаётся немедленно, в обход и экспоненциальной задержки, и `Retry-After`
    самого источника.

    Механика, без которой тест не читается. `claim()` — ОДИН оператор в
    READ COMMITTED, снапшот снимается на его старте. CTE `candidates`
    отбирает строку по СТАРОЙ версии (`run_after` в прошлом), а CTE `locked`,
    беря `FOR UPDATE`, натыкается на версию, закоммиченную конкурентом уже
    ПОСЛЕ этого снапшота, и перепроверяет по ней свой `WHERE` (механизм
    EvalPlanQual). Пока в `WHERE` стоял только `status = 'ready'`,
    перепроверка проходила: статус-то `ready`.

    Отсюда форма теста — гонка, а не последовательный прогон: между двумя CTE
    одного оператора Python-код конкурента не вставит, окно открывается
    только тем, что оператор ДОЛГО считает.

    Три условия, каждое из которых пришлось выяснить прогоном, — без любого
    из них тест зеленеет молча, ничего не проверив:

    1. `ANALYZE` после посева ОБЯЗАТЕЛЕН. На пустой статистике планировщик
       считает `task` крошечной и строит для `locked` план с сортировкой под
       `LockRows`; на такой форме плана строка до блокировки не доходит и
       гонка не воспроизводится ВООБЩЕ. Со свежей статистикой шаг `locked`
       идёт по `ix_task_claim_ready` — ровно тот план, который нагрузочный
       прогон видит на боевых объёмах. Та же причина, по которой `ANALYZE`
       стоит в `scripts/loadtest_queue.py`: в проде статистика свежая,
       разовый посев её не отражает.
    2. Конкурент обязан закоммитить ПОЗЖЕ снапшота. `pg_stat_activity`
       показывает оператор активным раньше, чем снапшот снят (между ними —
       планирование), поэтому конкурент, стартующий сразу по факту
       `state = 'active'`, успевал влезть ДО снапшота. Он ждёт треть
       замеренной длительности claim() — заведомо больше планирования и
       заведомо меньше всего оператора.
    3. Конкурент обязан закоммитить РАНЬШЕ шага `locked`, то есть пока
       оператор ещё считает; это проверяется прямо — на момент коммита
       `claim()` не завершён.

    Длительность claim() калибруется отдельным прогоном без конкурента — так
    тест приспосабливается к скорости машины вместо зашитой паузы.
    """
    setup = session_factory()
    worker = session_factory()
    rival = session_factory()
    monitor = session_factory()

    async def seed() -> uuid.UUID:
        await setup.execute(
            sa.text(
                """
                INSERT INTO task (id, kind, status, source_id, url_normalized, host,
                                  payload, priority, run_after, attempts,
                                  created_at, updated_at)
                SELECT gen_random_uuid(), 'fetch_page', 'ready', :sid,
                       'https://' || :prefix || i || '.example/x',
                       :prefix || lpad(i::text, :width, '0') || '.example',
                       '{}'::jsonb, 0, clock_timestamp() - interval '1 minute', 0,
                       clock_timestamp(), clock_timestamp()
                FROM generate_series(1, :n) AS i
                """
            ),
            {
                "sid": source_id,
                "prefix": _EPQ_HOST_PREFIX,
                "width": _EPQ_HOST_WIDTH,
                "n": _EPQ_TASKS,
            },
        )
        # Приоритет 100 — чтобы шаг `locked` (ORDER BY priority DESC LIMIT 1)
        # взял в блокировку именно цель гонки, а не случайную строку посева.
        target = (
            await setup.execute(
                sa.text(
                    """
                    INSERT INTO task (id, kind, status, source_id, url_normalized, host,
                                      payload, priority, run_after, attempts,
                                      created_at, updated_at)
                    VALUES (gen_random_uuid(), 'fetch_page', 'ready', :sid,
                            'https://' || :prefix || 'target.example/x',
                            :prefix || 'target.example',
                            '{}'::jsonb, 100, clock_timestamp() - interval '1 minute', 0,
                            clock_timestamp(), clock_timestamp())
                    RETURNING id
                    """
                ),
                {"sid": source_id, "prefix": _EPQ_HOST_PREFIX},
            )
        ).scalar_one()
        await setup.commit()
        # См. п.1 докстринга: без свежей статистики план `locked` другой, и
        # гонка не воспроизводится ни на сломанном коде, ни на исправленном.
        await setup.execute(sa.text("ANALYZE task"))
        await setup.commit()
        return target

    async def claim_once() -> list[ClaimedTask]:
        result = await PostgresTaskQueue(worker).claim(
            "w-epq", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60)
        )
        return result.tasks

    async def claim_is_active(pid: int) -> bool:
        state = (
            await monitor.execute(
                sa.text(
                    "SELECT state FROM pg_stat_activity "
                    "WHERE pid = :pid AND query LIKE '%all_candidates%'"
                ),
                {"pid": pid},
            )
        ).scalar_one_or_none()
        await monitor.rollback()
        return state == "active"

    async def wait_until_claim_starts(pid: int) -> bool:
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if await claim_is_active(pid):
                return True
            await asyncio.sleep(0.002)
        return False

    async def reset_target(target: uuid.UUID) -> None:
        await setup.execute(
            sa.text(
                "UPDATE task SET status = 'ready', attempts = 0, worker_id = NULL, "
                "lease_until = NULL, claimed_at = NULL, "
                "run_after = clock_timestamp() - interval '1 minute' WHERE id = :id"
            ),
            {"id": target},
        )
        await setup.commit()

    async def race_once(pid: int, target: uuid.UUID, delay: float) -> tuple[bool, list[uuid.UUID]]:
        """Один заход. Возвращает (окно открылось, выданные claim() id)."""
        claim_task = asyncio.create_task(claim_once())
        started = await wait_until_claim_starts(pid)
        committed_inside_the_window = False
        if started:
            await asyncio.sleep(delay)
            try:
                await rival.execute(
                    sa.text(
                        "UPDATE task SET run_after = clock_timestamp() + interval '1 hour', "
                        "updated_at = clock_timestamp() WHERE id = :id"
                    ),
                    {"id": target},
                )
                await rival.commit()
                committed_inside_the_window = not claim_task.done()
            except sqlalchemy.exc.DBAPIError:
                # Строку уже держит claim() — шаг `locked` дошёл до неё раньше
                # нас, и окно этого захода закрылось.
                await rival.rollback()
        claimed = await claim_task
        await worker.commit()
        return committed_inside_the_window, [c.id for c in claimed]

    try:
        target_id = await seed()
        # `SET` без `LOCAL` переживает коммит, но откатывается вместе с
        # транзакцией, в которой выполнен, — поэтому коммит здесь, до
        # прогрева и калибровки, которые заканчиваются откатом.
        await worker.execute(sa.text("SET work_mem = '64kB'"))
        await worker.execute(sa.text("SET max_parallel_workers_per_gather = 0"))
        worker_pid: int = (await worker.execute(sa.text("SELECT pg_backend_pid()"))).scalar_one()
        await worker.commit()
        # Прогрев (asyncpg разбирает оператор при первом исполнении на этом
        # соединении) и следом калибровка — второй прогон уже без разбора.
        # Оба отката возвращают захваченное обратно в очередь.
        await claim_once()
        await worker.rollback()
        calibration_started = asyncio.get_running_loop().time()
        await claim_once()
        claim_duration = asyncio.get_running_loop().time() - calibration_started
        await worker.rollback()
        # Тот же прогрев наблюдателю: его первый запрос стоил столько же, и
        # конкурент выходил на сцену уже сильно после старта claim().
        await claim_is_active(worker_pid)
        await rival.execute(sa.text("SET lock_timeout = '2s'"))
        await rival.commit()

        assert claim_duration >= _EPQ_MIN_CLAIM_S, (
            f"claim() на посеве из {_EPQ_TASKS} задач отработал за "
            f"{claim_duration * 1000:.0f} мс — окна, в которое должен попасть "
            "конкурент, фактически нет, и тест ничего не проверит. Поднимите "
            "_EPQ_TASKS."
        )

        window_opened = False
        claimed_ids: list[uuid.UUID] = []
        for _ in range(3):
            window_opened, claimed_ids = await race_once(worker_pid, target_id, claim_duration / 3)
            if window_opened:
                break
            await reset_target(target_id)

        assert window_opened, (
            "гоночное окно ни разу не открылось: конкурент не успел закоммитить "
            "перенос run_after, пока claim() считал кандидатов. Тест ничего не "
            "проверил."
        )
        assert target_id not in claimed_ids, (
            "claim() выдал задачу, чей run_after к моменту блокировки был уже в "
            "будущем: шаг locked перепроверил только status"
        )
        row = (
            await setup.execute(
                sa.text("SELECT status, attempts FROM task WHERE id = :id"), {"id": target_id}
            )
        ).one()
        assert row.status == TaskStatus.READY
        assert row.attempts == 0, "задача не выдана, но попытка списана"
    finally:
        for s in (worker, rival, monitor):
            await s.rollback()
        await setup.execute(sa.text("DELETE FROM task WHERE source_id = :sid"), {"sid": source_id})
        await setup.execute(
            sa.text("DELETE FROM host_gate WHERE host LIKE :pattern"),
            {"pattern": f"{_EPQ_HOST_PREFIX}%"},
        )
        await setup.commit()
        for s in (setup, worker, rival, monitor):
            await s.close()


async def test_fail_records_the_error_text_passed_to_it(session, source):
    """Аудит этапа 0, находка 6.1: `task.last_error` был недостижим через
    собственный интерфейс очереди — `fail(task_id, outcome, retry_after)`
    текста отказа не принимал вовсе, поэтому колонка оставалась NULL всегда,
    ни писателя, ни читателя.

    Колонка не удалена, а подключена: `last_outcome` отвечает на вопрос «что
    это был за отказ» словарём исходов, а `last_error` — на вопрос «а что там
    было на самом деле», и без второго `dead`-задача неотличима от соседней
    `dead`-задачи с тем же обобщённым исходом. Текст пишется рядом с исходом,
    одним оператором и под той же блокировкой: два разных места означали бы
    две версии одного отказа.
    """
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/boom",
            host="a.example",
            payload={},
        )
    )
    await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))

    result = await q.fail(
        task_id, "w1", Outcome.UNKNOWN_FAILURE, retry_after=None, error="OSError: диск отвалился"
    )

    assert result.recorded is True
    assert result.status is TaskStatus.READY
    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.last_outcome == Outcome.UNKNOWN_FAILURE
    assert row.last_error == "OSError: диск отвалился"


async def test_a_task_with_run_after_in_the_future_is_not_claimed_until_it_comes_due(
    session, source
):
    """`TaskSpec.run_after` заведён впрок (аудит этапа 0, находка 6.5): на
    этапе 0 его не задаёт никто — отложенную постановку задачи здесь ставить
    некому, а отложенный ПОВТОР идёт через `fail(retry_after=...)`, который
    двигает ту же колонку.

    Поле оставлено, а не удалено, и потому обязано БЫТЬ ПРОВЕРЕННЫМ: «заведено
    впрок» без теста означает лишь, что дефект в нём обнаружит тот, кто первым
    им воспользуется, — планировщик обхода этапа 1, который будет ставить
    задачи по `source.next_crawl_at`. Здесь проверяется ровно то, ради чего
    поле существует: задача со сроком в будущем не выдаётся, а та же задача,
    когда срок настал, — выдаётся.
    """
    q = PostgresTaskQueue(session)
    spec = TaskSpec(
        kind=TaskKind.FETCH_PAGE,
        source_id=source.id,
        url_normalized="https://later.example/article",
        host="later.example",
        payload={},
        run_after=datetime.now(UTC) + timedelta(hours=1),
    )
    task_id = await q.enqueue(spec)

    assert (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks == []

    # Срок настал — двигаем сам срок, а не системные часы.
    await session.execute(
        sa.update(Task).where(Task.id == task_id).values(run_after=sa.func.clock_timestamp())
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert [c.id for c in claimed] == [task_id]


# ---------------------------------------------------------------------------
# Ворота хоста: ветка ON CONFLICT. Существующий тест ворот
# (`test_host_gate_defers_the_next_task_of_the_same_host`) проходит только по
# ветке INSERT — по ней хост идёт РОВНО ОДИН РАЗ за свою жизнь, а все
# последующие claim() идут по ветке DO UPDATE, которую не сторожил никто.
# ---------------------------------------------------------------------------


async def test_the_gate_of_a_known_host_advances_by_the_interval_stored_in_its_row(session, source):
    """Ворота уже существующего хоста продвигаются, и продвигаются на ЕГО
    собственный интервал, а не на дефолт из настроек.

    Две мутации, обе выживавшие. `ON CONFLICT DO NOTHING` вместо `DO UPDATE`:
    хост ограничивается один раз за всю жизнь, дальше очередь ходит к нему без
    единой паузы — 429, защита от роботов, и источник выпадает целиком.
    Интервал из настроек вместо `host_gate.min_interval_ms`: обнуляется ровно
    тот рычаг, которым более поздняя задача поднимает интервал в ответ на
    `RATE_LIMITED`/`BOT_PROTECTION` (см. докстринг `queue/postgres.py`,
    Р-reap) — поднятый до десяти минут интервал молча схлопывается обратно в
    двухсекундный дефолт.

    `min_interval_ms` строки намеренно на три порядка больше дефолта: разницу
    между «взяли из строки» и «взяли из настроек» должно быть видно без
    измерения времени с точностью до миллисекунд.
    """
    q = PostgresTaskQueue(session)
    host = "gated.example"
    session.add(
        HostGate(
            host=host,
            # Ворота открыты (срок в прошлом) — иначе задача не была бы выдана
            # вовсе и ветка ON CONFLICT не исполнилась бы.
            next_allowed_at=datetime.now(UTC) - timedelta(hours=1),
            min_interval_ms=600_000,
        )
    )
    await session.flush()
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{host}/x",
            host=host,
            payload={},
        )
    )

    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert len(claimed) == 1  # иначе ворота не трогались и проверка ниже вакуумна

    gate = await session.get(HostGate, host, populate_existing=True)
    assert gate is not None
    now = (await session.execute(sa.text("SELECT clock_timestamp()"))).scalar_one()
    deferred_by = gate.next_allowed_at - now
    assert deferred_by > timedelta(minutes=9), (
        f"ворота существующего хоста сдвинуты на {deferred_by} вместо ~10 минут: "
        "либо строка не обновилась вовсе, либо интервал взят не из неё"
    )
    assert deferred_by <= timedelta(minutes=10)


async def test_a_gate_closed_under_a_running_claim_is_not_rolled_back_by_it(
    session_factory, source_id
):
    """`GREATEST(host_gate.next_allowed_at, clock_timestamp())` — не украшение:
    без него claim(), заставший чужой отложенный срок, СБРАСЫВАЕТ его.

    Сценарий именно тот, который докстринг `queue/postgres.py` называет
    незакрытым: ворота хоста перепроверяются только в CTE `candidates`, то есть
    по снапшоту. Пока оператор claim() считает кандидатов, соседняя транзакция
    успевает отодвинуть `next_allowed_at` на час вперёд (так этап 1 будет
    отвечать на `RATE_LIMITED`/`BOT_PROTECTION`). Задача всё равно будет
    выдана — это принятая цена, — но `gate_upsert` обязан НАСЛОИТЬ свой
    интервал на чужой срок, а не заменить его собой: иначе один опоздавший
    claim() снимает часовую паузу, назначенную после реального рейт-лимита, и
    хост получает шквал ровно тогда, когда попросил подождать.

    Гонка здесь детерминированная, а не вероятностная: соседняя транзакция
    ДЕРЖИТ строку `host_gate` незакоммиченной, поэтому claim() читает ворота
    старой версии (candidates идёт без блокировки), доходит до `gate_upsert` и
    встаёт на блокировке уникального индекса. Отпускаем её ровно тогда, когда
    claim() уже внутри окна — и `ON CONFLICT DO UPDATE` видит уже НОВУЮ,
    закоммиченную версию строки.
    """
    host = "greatest.example"
    interval_ms = 600_000
    deferred_until = datetime.now(UTC) + timedelta(hours=1)

    setup = session_factory()
    rival = session_factory()
    worker = session_factory()
    check = session_factory()
    task_id: uuid.UUID | None = None
    claim_task: asyncio.Task[ClaimResult] | None = None
    try:
        q_setup = PostgresTaskQueue(setup)
        task_id = await q_setup.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source_id,
                url_normalized=f"https://{host}/x",
                host=host,
                payload={},
            )
        )
        setup.add(
            HostGate(
                host=host,
                next_allowed_at=datetime.now(UTC) - timedelta(hours=1),
                min_interval_ms=interval_ms,
            )
        )
        await setup.commit()

        # Соседняя транзакция закрывает ворота и НЕ коммитит: строка заперта,
        # но для чужого снапшота ворота всё ещё открыты.
        await rival.execute(
            sa.update(HostGate).where(HostGate.host == host).values(next_allowed_at=deferred_until)
        )

        claim_task = asyncio.create_task(
            PostgresTaskQueue(worker).claim(
                "w-greatest", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60)
            )
        )
        # claim() обязан упереться в блокировку строки host_gate: если он
        # успевает завершиться, окна нет и тест ничего не проверил.
        await asyncio.sleep(0.3)
        assert not claim_task.done(), (
            "claim() завершился, не дойдя до заблокированной строки host_gate: "
            "гоночного окна не было, тест ничего не проверил"
        )

        await rival.commit()
        claimed = await asyncio.wait_for(claim_task, timeout=10)
        await worker.commit()
        assert [c.id for c in claimed.tasks] == [task_id]

        gate = await check.get(HostGate, host)
        assert gate is not None
        assert gate.next_allowed_at == deferred_until + timedelta(milliseconds=interval_ms), (
            f"ворота стоят на {gate.next_allowed_at}: отложенный соседом срок "
            f"{deferred_until} потерян, интервал наложен на «сейчас»"
        )
    finally:
        # Провалившийся ассерт оставляет claim() висеть на блокировке, которую
        # уже некому отпустить: снимаем его до того, как закрывать сессии.
        if claim_task is not None and not claim_task.done():
            claim_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await claim_task
        for s in (rival, worker, check):
            await s.rollback()
        if task_id is not None:
            await setup.execute(sa.delete(Task).where(Task.id == task_id))
        await setup.execute(sa.delete(HostGate).where(HostGate.host == host))
        await setup.commit()
        for s in (setup, rival, worker, check):
            await s.close()


# ---------------------------------------------------------------------------
# Отбор кандидатов: срок, вид, хост, приоритет и размер пачки.
# ---------------------------------------------------------------------------


async def test_a_deferred_task_does_not_shadow_a_ready_task_of_the_same_host(session, source):
    """Отложенная задача не заслоняет собой готовую задачу того же хоста.

    `candidates` берёт `DISTINCT ON (host)` — РОВНО ОДНУ задачу на хост, — и
    отбор внутри хоста идёт по приоритету. Если из этого отбора убрать проверку
    срока, представителем хоста становится задача, до которой очередь ещё не
    дошла: следующий шаг (`locked`) её отбросит по тому же сроку, но вторую
    задачу того же хоста уже никто не предложит. Хост, у которого одна задача
    ушла в часовой бэкофф после 429, перестаёт обходиться целиком — молча и до
    истечения чужого срока.

    Проверка срока в `locked` этого не лечит и лечить не может: она отсекает
    неготовую задачу, а не подставляет вместо неё готовую.
    """
    q = PostgresTaskQueue(session)
    host = "shadow.example"
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{host}/deferred",
            host=host,
            payload={},
            # Приоритет выше — значит внутри хоста представителем стала бы
            # именно она, если бы срок не проверялся.
            priority=10,
            run_after=datetime.now(UTC) + timedelta(hours=1),
        )
    )
    ready_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{host}/ready",
            host=host,
            payload={},
            priority=0,
        )
    )

    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks

    assert [c.id for c in claimed] == [ready_id]


async def test_claim_returns_only_the_kinds_it_was_asked_for(session, source):
    """`claim(kinds=...)` — часть контракта очереди, и её не проверял никто:
    единственный сегодняшний вызывающий просит оба вида сразу.

    Цена промаха не сегодняшняя, а завтрашняя, и она конкретная: задача уходит
    в чужую ветку обработки, `payload` не той формы, `KeyError` — и цикл
    падений вместо работы. Отказ при этом шумный, поэтому тест дешёвый; но
    контракт, который не проверен ничем, перестаёт быть контрактом.
    """
    q = PostgresTaskQueue(session)
    collect_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.COLLECT_LIST,
            source_id=source.id,
            url_normalized=None,
            host="kinds-a.example",
            payload={"entry_point_url": "https://kinds-a.example/feed/"},
        )
    )
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://kinds-b.example/x",
            host="kinds-b.example",
            payload={},
        )
    )

    claimed = (
        await q.claim("w1", [TaskKind.COLLECT_LIST], limit=10, lease=timedelta(seconds=60))
    ).tasks

    assert [(c.id, c.kind) for c in claimed] == [(collect_id, TaskKind.COLLECT_LIST)]


async def test_claim_hands_out_no_more_tasks_than_the_limit(session, source):
    """`limit` — не пожелание: воркер берёт задачи ПОД АРЕНДУ, и взятое сверх
    того, что он успеет обработать, доживает до истечения аренды, возвращается
    `reap_expired` в очередь и качается заново. Плюс каждая такая задача тратит
    попытку: несколько кругов — и материал молча уходит в `dead`.

    Хост у задач намеренно отсутствует: с хостом «одна задача на хост за вызов»
    ограничило бы выдачу раньше `LIMIT`, и проверялись бы ворота, а не размер
    пачки.
    """
    q = PostgresTaskQueue(session)
    for number in range(5):
        await q.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source.id,
                url_normalized=f"https://no-host.example/{number}",
                host=None,
                payload={},
            )
        )

    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=2, lease=timedelta(seconds=60))
    ).tasks

    assert len(claimed) == 2


async def test_the_urgent_task_of_a_host_is_the_one_claimed(session, source):
    """Приоритет внутри хоста: представителем хоста в `candidates` становится
    САМАЯ срочная его задача, а не любая.

    `TaskSpec.priority` — заведённое и используемое поле (на нём стоит,
    например, отбор цели в гоночном тесте ниже), но что очередь его уважает, не
    проверял ни один тест. Инверсия порядка не теряет материал, а откладывает
    его: срочная задача уезжает за обычной, и каждая такая перестановка стоит
    целого интервала ворот хоста.
    """
    q = PostgresTaskQueue(session)
    host = "prio.example"
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{host}/ordinary",
            host=host,
            payload={},
            priority=0,
        )
    )
    urgent_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{host}/urgent",
            host=host,
            payload={},
            priority=10,
        )
    )

    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks

    assert [c.id for c in claimed] == [urgent_id]


async def test_the_urgent_task_wins_the_last_place_in_the_batch(session, source):
    """Тот же приоритет, но на ДРУГОМ шаге: `locked` режет пачку по `LIMIT`, и
    порядок внутри неё решает, кто в пачку попадёт, а кто подождёт следующего
    вызова. Хосты разные — здесь отбор идёт уже между хостами, а не внутри
    одного, то есть проверяется вторая сортировка, а не первая.
    """
    q = PostgresTaskQueue(session)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://prio-slow.example/x",
            host="prio-slow.example",
            payload={},
            priority=0,
        )
    )
    urgent_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://prio-fast.example/x",
            host="prio-fast.example",
            payload={},
            priority=10,
        )
    )

    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    ).tasks

    assert [c.id for c in claimed] == [urgent_id]


# ---------------------------------------------------------------------------
# Аренда: кто её ставит, кто снимает и кого имеет право трогать reap_expired.
# ---------------------------------------------------------------------------


async def test_finishing_a_task_releases_its_lease(session, source):
    """Аренду снимают ОБА завершающих оператора — и `complete()`, и `fail()`.

    Аренда это утверждение «задачу СЕЙЧАС кто-то ведёт», и оставить её на
    завершённой задаче значит соврать о состоянии очереди тому единственному
    механизму, который по ней и работает: `reap_expired` отличает брошенную
    задачу от живой ровно по паре «статус + аренда». Пока обе половины на
    месте, каждая по отдельности кажется избыточной — и именно поэтому обе
    выживали в мутационном прогоне поодиночке.

    Владельца задачи снимает только `fail()`, и это не асимметрия ради
    асимметрии: задача возвращается в очередь, и `worker_id` прошлой попытки в
    ней был бы враньём, — а у `done` он остаётся историей «кто это сделал»,
    которую больше взять неоткуда. Проверяется поэтому по-разному.

    `claimed_at` проверяется здесь же: `claim()` — единственное место, где он
    вообще пишется, и без него «когда задачу взяли в работу» не восстановить
    ниоткуда.
    """
    q = PostgresTaskQueue(session)
    done_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://lease.example/done",
            host=None,
            payload={},
        )
    )
    failed_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://lease.example/failed",
            host=None,
            payload={},
        )
    )

    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    ).tasks
    assert {c.id for c in claimed} == {done_id, failed_id}
    for task_id in (done_id, failed_id):
        running = await session.get(Task, task_id, populate_existing=True)
        assert running is not None
        assert running.lease_until is not None
        assert running.claimed_at is not None, "claim() не отметил, когда задача взята в работу"
        assert running.worker_id == "w1"

    assert await q.complete(done_id, "w1") is True
    assert (
        await q.fail(failed_id, "w1", Outcome.TIMEOUT, retry_after=timedelta(seconds=0))
    ).recorded

    for task_id, expected in ((done_id, TaskStatus.DONE), (failed_id, TaskStatus.READY)):
        finished = await session.get(Task, task_id, populate_existing=True)
        assert finished is not None
        assert finished.status == expected
        assert finished.lease_until is None, "аренда пережила завершение задачи"

    returned = await session.get(Task, failed_id, populate_existing=True)
    assert returned is not None
    assert returned.claimed_at is None
    assert returned.worker_id is None, "вернувшаяся в очередь задача числится за прошлым воркером"


async def test_reap_clears_the_lease_and_leaves_alone_a_task_that_is_not_running(session, source):
    """`reap_expired` реанимирует брошенные задачи по паре «статус + истёкшая
    аренда», и первая половина этой пары не менее существенна, чем вторая.

    Проверяется сам предикат, а не его композиция с дисциплиной соседей:
    завершённой задаче аренда возвращается ПРЯМО, в обход `complete()`. Живого
    пути к такому состоянию сегодня нет — его закрывает `lease_until = NULL` в
    `complete()`/`fail()`, — но схема его допускает, и создать его может любой
    другой путь (ремонтный скрипт, будущая ветка кода, забывшая занулить
    аренду). Как только оно возникло, reap без проверки статуса воскрешает
    завершённую задачу в READY: страница качается второй раз, а `attempts`
    тикает в пустую. Ровно так же устроен и соседний тест предиката ворот
    конвейера — инвариант не имеет права зависеть от чужой аккуратности.

    Заодно проверяется, что реанимация СНИМАЕТ аренду: READY-задача с висящей
    арендой врёт о состоянии очереди ровно так же, как `done` с арендой.
    """
    q = PostgresTaskQueue(session)
    abandoned_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://reap.example/abandoned",
            host=None,
            payload={},
        )
    )
    done_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://reap.example/done",
            host=None,
            payload={},
        )
    )
    await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=-1))
    assert await q.complete(done_id, "w1") is True
    await session.execute(
        sa.update(Task)
        .where(Task.id == done_id)
        .values(lease_until=datetime.now(UTC) - timedelta(hours=1))
    )
    await session.flush()

    assert (await q.reap_expired(datetime.now(UTC))).requeued == 1

    abandoned = await session.get(Task, abandoned_id, populate_existing=True)
    assert abandoned is not None
    assert abandoned.status == TaskStatus.READY
    assert abandoned.lease_until is None, "реанимированная задача осталась с чужой арендой"
    assert abandoned.claimed_at is None
    assert abandoned.worker_id is None

    done = await session.get(Task, done_id, populate_existing=True)
    assert done is not None
    assert done.status == TaskStatus.DONE, "reap воскресил завершённую задачу"


async def test_reap_kills_a_task_that_has_exhausted_its_attempts(session, source):
    """Порог попыток у `reap_expired` — тот же, что у `fail()`.

    Порог существует в двух копиях: Python-функция `_attempts_exhausted` и
    строка `_ATTEMPTS_EXHAUSTED_SQL`, потому что пакетный `UPDATE` не может
    вызвать Python построчно. Комментарий у обеих прямо просит менять их
    вместе — а сторожила до сих пор только Python-копия
    (`test_attempts_are_capped_and_the_task_dies` идёт через `fail()`).
    Разъехавшись, копии дают реанимированной задаче лишнюю попытку сверх
    `task_max_attempts`: лишний поход в сеть по адресу, который уже признан
    безнадёжным.

    Аренда выдаётся заведомо истёкшей (`lease=-1`), поэтому «падение воркера»
    здесь не ждёт реального времени.
    """
    q = PostgresTaskQueue(session)
    settings = get_settings()
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://exhausted.example/x",
            host=None,
            payload={},
        )
    )

    for attempt in range(1, settings.task_max_attempts + 1):
        if attempt > 1:
            # Возврат по аренде откладывает задачу растущей задержкой (Р3):
            # без отматывания срока следующий круг не нашёл бы её готовой, и
            # счётчик попыток не дошёл бы до предела вовсе.
            await _reopen_after_the_reaper(session, task_id)
        claimed = (
            await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))
        ).tasks
        assert [c.id for c in claimed] == [task_id]
        assert claimed[0].attempts == attempt
        await q.reap_expired(datetime.now(UTC))

    task = await session.get(Task, task_id, populate_existing=True)
    assert task is not None
    assert task.attempts == settings.task_max_attempts
    assert task.status == TaskStatus.DEAD
    assert (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    ).tasks == []


async def test_extend_lease_does_not_revive_a_task_the_reaper_took_back(session, source):
    """Продлить можно только ту аренду, которая ещё существует.

    Сценарий: аренда воркера истекла, `reap_expired` вернул задачу в очередь —
    и тут приходит `extend_lease()` от прежнего воркера, который об этом ещё не
    знает. Без проверки статуса он ставит аренду задаче, которая сейчас в
    READY (а то и уже ведётся другим воркером): задача исчезает из выдачи до
    конца этой призрачной аренды, а `reap_expired` реанимировать её не может —
    она не `running`.

    Чего эта проверка не закрывала — перехват задачи новым владельцем: там
    статус как раз `running`. Его закрывает сверка `worker_id` (Р2 этапа 1),
    и сторожит её `test_a_stale_owner_cannot_prolong_a_lease_it_no_longer_holds`;
    здесь проверяется вторая половина предиката — статус.
    """
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://stale.example/x",
            host=None,
            payload={},
        )
    )
    await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))
    assert (await q.reap_expired(datetime.now(UTC))).requeued == 1

    assert await q.extend_lease(task_id, "w1", timedelta(minutes=5)) is False

    task = await session.get(Task, task_id, populate_existing=True)
    assert task is not None
    assert task.status == TaskStatus.READY
    assert task.lease_until is None, "extend_lease выдал аренду задаче, которую никто не ведёт"


# ---------------------------------------------------------------------------
# Время пробуждения: `next_ready_at`. Ноль захваченных задач и пустая очередь —
# разные состояния, и различает их только этот метод (задача 1 этапа 1, Р1).
# ---------------------------------------------------------------------------


async def _clock(session: AsyncSession) -> datetime:
    """Часы БАЗЫ, а не Python: и ворота, и сроки задач выставляются
    `clock_timestamp()` внутри SQL, и сравнивать их с `datetime.now()`
    процесса значило бы сравнивать двое разных часов."""
    moment: datetime = (await session.execute(sa.text("SELECT clock_timestamp()"))).scalar_one()
    return moment


async def test_a_claim_that_took_nothing_because_of_the_gate_is_not_an_empty_queue(session, source):
    """СТОРОЖ решения Р1 и долга этапа 0 («`run_once` не различает пустую
    очередь и закрытые ворота хоста»). Измерено: при боевом интервале
    документированный цикл `while (n := await run_once(...))` обрабатывает одну
    задачу и останавливается, оставив полку пустой. Ноль захваченных задач
    обязан отличаться от пустой очереди — и различает их не `claim`, а
    `next_ready_at`."""
    q = PostgresTaskQueue(session)
    host = "gate-vs-empty.example"
    for path in ("x", "y"):
        await q.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source.id,
                url_normalized=f"https://{host}/{path}",
                host=host,
                payload={},
            )
        )

    first = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    assert len(first.tasks) == 1, "вторая задача того же хоста обязана быть отложена воротами"

    before = await _clock(session)
    second = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))

    assert second.tasks == []
    wake_up = await q.next_ready_at([TaskKind.FETCH_PAGE])
    assert wake_up is not None, (
        "очередь названа пустой, хотя в ней стоит готовая задача, отсеянная воротами хоста"
    )
    assert wake_up > before


async def test_an_empty_queue_reports_no_wake_up_time_at_all(session, source):
    """Обратная половина того же сторожа: `None` означает «готовых задач нет
    вовсе», и только это. Без пары к тесту выше реализация, возвращающая время
    всегда, прошла бы первый тест и обманула цикл воркера."""
    q = PostgresTaskQueue(session)

    assert await q.next_ready_at([TaskKind.COLLECT_LIST, TaskKind.FETCH_PAGE]) is None


async def test_the_wake_up_time_is_when_a_task_becomes_claimable_not_earlier(session, source):
    """Раздел «Интерфейсы» задаёт минимум ПО ЗАДАЧАМ от
    `GREATEST(run_after, ворота хоста)`. Минимум двух минимумов — отдельно по
    срокам и отдельно по воротам — назвал бы момент, в который не готова ни
    одна задача: задача с ранним `run_after` на закрытом хосте и задача с
    поздним `run_after` на открытом дают именно такую пару."""
    q = PostgresTaskQueue(session)
    now = await _clock(session)
    open_host = "wake-open.example"
    closed_host = "wake-closed.example"
    gate_opens_at = now + timedelta(seconds=5)
    late = now + timedelta(hours=1)
    session.add(HostGate(host=open_host, next_allowed_at=now - timedelta(hours=1)))
    session.add(HostGate(host=closed_host, next_allowed_at=gate_opens_at))
    await session.flush()
    # A: срок далеко в будущем, ворота открыты.
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{open_host}/late",
            host=open_host,
            payload={},
            run_after=late,
        )
    )
    # B: срок уже настал, но ворота закрыты ещё пять секунд.
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{closed_host}/soon",
            host=closed_host,
            payload={},
            run_after=now - timedelta(minutes=1),
        )
    )

    wake_up = await q.next_ready_at([TaskKind.FETCH_PAGE])

    assert wake_up == gate_opens_at, (
        "минимум взят не по задачам: «сейчас» означает минимум двух минимумов "
        "(ранний срок одной задачи и открытые ворота другой), а в этот момент "
        "не готова ни одна из них"
    )
    assert wake_up != late


async def test_the_wake_up_time_ignores_kinds_the_worker_did_not_ask_for(session, source):
    """Фильтр по `kinds` — часть сигнатуры: воркер, обслуживающий только
    FETCH_PAGE, не должен просыпаться из-за COLLECT_LIST, которую он всё равно
    не возьмёт. Это не экономия, а разница между сном и вечным холостым
    циклом."""
    q = PostgresTaskQueue(session)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.COLLECT_LIST,
            source_id=source.id,
            url_normalized=None,
            host="kinds-only.example",
            payload={"entry_point_url": "https://kinds-only.example/feed/"},
        )
    )

    assert await q.next_ready_at([TaskKind.FETCH_PAGE]) is None
    # Иначе проверка выше вакуумна: «None» могло бы означать и то, что метод
    # не видит вообще ничего.
    assert await q.next_ready_at([TaskKind.COLLECT_LIST]) is not None


async def test_the_wake_up_time_sees_the_gate_the_claim_just_moved(session, source):
    """Измеренная ловушка реализации, названная и в «Интерфейсах»: соседний CTE
    НЕ видит эффектов `UPDATE`-CTE того же оператора (проверено на PG 17 —
    `nxt` видит 3 готовых там, где после оператора их 2). Значит расчёт нельзя
    втащить внутрь `_CLAIM_SQL`: он вернул бы старое время ворот. Вызов в той
    же транзакции сразу после захвата обязан видеть уже сдвинутые ворота."""
    q = PostgresTaskQueue(session)
    interval = timedelta(milliseconds=get_settings().default_host_interval_ms)
    assert interval > timedelta(0), "с нулевым интервалом тест ничего не проверяет"
    host = "just-moved.example"
    for path in ("x", "y"):
        await q.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source.id,
                url_normalized=f"https://{host}/{path}",
                host=host,
                payload={},
            )
        )

    before = await _clock(session)
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    assert len(claimed.tasks) == 1

    wake_up = await q.next_ready_at([TaskKind.FETCH_PAGE])

    assert wake_up is not None
    assert wake_up >= before + interval, (
        f"время пробуждения {wake_up} назначено раньше, чем ворота, сдвинутые "
        f"только что состоявшимся захватом ({before} + {interval})"
    )


async def test_the_wake_up_time_does_not_count_tasks_that_are_already_running(session, source):
    """Вторая половина той же ловушки: только что захваченная задача больше не
    готова. Расчёт, считающий её, вернул бы «сейчас», и воркер крутился бы
    вхолостую ровно столько, сколько длится обработка пачки."""
    q = PostgresTaskQueue(session)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://running-only.example/x",
            host="running-only.example",
            payload={},
        )
    )

    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    assert len(claimed.tasks) == 1

    assert await q.next_ready_at([TaskKind.FETCH_PAGE]) is None


async def test_a_task_without_a_host_is_reported_by_its_run_after_alone(session, source):
    """Задачи без хоста идут отдельным CTE `null_host_candidates` и воротам не
    подчиняются вовсе (`queue/postgres.py`). Их время пробуждения — ровно их
    `run_after`; `LEFT JOIN host_gate` не имеет права превратить его в NULL.

    ПРОСРОЧЕННАЯ задача проверяется отдельно, и это не дубль ради симметрии:
    заглушка `COALESCE(hg.next_allowed_at, clock_timestamp())` вместо
    `COALESCE(hg.next_allowed_at, t.run_after)` на задаче со сроком в будущем
    неотличима (`GREATEST` всё равно выберет срок), а на просроченной
    подменяет её срок на «сейчас» — то есть `LEFT JOIN` начинает сообщать не
    то время, которое задача назвала. Проверено мутационным прогоном при
    подготовке задачи: без второй половины теста подмена выживает.
    """
    q = PostgresTaskQueue(session)
    upcoming = datetime.now(UTC) + timedelta(seconds=30)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://no-host.example/deferred",
            host=None,
            payload={},
            run_after=upcoming,
        )
    )

    assert await q.next_ready_at([TaskKind.FETCH_PAGE]) == upcoming

    overdue = datetime.now(UTC) - timedelta(minutes=1)
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://no-host.example/overdue",
            host=None,
            payload={},
            run_after=overdue,
        )
    )

    assert await q.next_ready_at([TaskKind.FETCH_PAGE]) == overdue


# ---------------------------------------------------------------------------
# Владелец задачи (Р2) и растущая задержка при возврате по аренде (Р3).
# ---------------------------------------------------------------------------


async def _reopen_after_the_reaper(session: AsyncSession, task_id: uuid.UUID) -> None:
    """Отматывает срок, который возврат по истечении аренды назначил задаче (Р3).

    Тестам про ВЛАДЕЛЬЦА растущая задержка мешает и к их предмету отношения
    не имеет: после `reap_expired` задача готова уже не сразу, и следующий
    `claim()` не нашёл бы её вовсе — сцену «задачу перехватил воркер B»
    построить было бы нечем. Саму задержку сторожат
    `test_a_task_returned_by_the_reaper_is_not_claimable_at_once` и
    `test_the_reaper_and_fail_apply_the_same_backoff`; здесь она только
    декорация, и отматывается ровно она.
    """
    await session.execute(
        sa.update(Task).where(Task.id == task_id).values(run_after=sa.func.clock_timestamp())
    )


async def _hand_the_task_over_to_a_new_owner(
    session: AsyncSession, q: PostgresTaskQueue, source: Source
) -> uuid.UUID:
    """Сцена решения Р2: задачу взял воркер A, его аренда истекла,
    `reap_expired` вернул задачу в очередь, и её захватил воркер B. Строка
    снова `running` — но уже не наша, и по одному лишь статусу это неотличимо.

    `host=None` намеренно: ворота хоста к владельцу задачи отношения не имеют,
    а с реальным хостом второй `claim()` конкурировал бы с воротами, которые
    выставил первый.
    """
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://owner.example/x",
            host=None,
            payload={},
        )
    )
    await q.claim("A", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))
    assert (await q.reap_expired(datetime.now(UTC))).requeued == 1
    await _reopen_after_the_reaper(session, task_id)
    taken_by_b = (
        await q.claim("B", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    ).tasks
    assert [c.id for c in taken_by_b] == [task_id], (
        "сцена не построена: воркер B задачу не взял, и проверять сверку владельца не на чем"
    )
    return task_id


async def test_a_stale_owner_cannot_complete_the_task_of_its_new_owner(session, source):
    """Решение Р2 и незакрытый путь этапа 0, названный прямо в докстринге
    `queue/postgres.py` (Р-владелец-задачи): аренда воркера A истекла,
    `reap_expired` вернул задачу, воркер B её захватил — она снова `running`, и
    проверка `status = 'running'` опоздавший `complete()` от A пропускает.
    Ложный `complete()` — молчаливая потеря адреса: задача `done`, публикации
    нет и не будет."""
    q = PostgresTaskQueue(session)
    task_id = await _hand_the_task_over_to_a_new_owner(session, q, source)

    assert await q.complete(task_id, "A") is False

    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.status == TaskStatus.RUNNING, "опоздавший complete() закрыл чужую задачу"
    assert row.worker_id == "B"


async def test_the_real_owner_still_completes_its_task(session, source):
    """Парный сторож: сверка владельца не имеет права сломать обычный путь.
    Без него реализация `return False` всегда прошла бы тест выше."""
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://owner.example/mine",
            host=None,
            payload={},
        )
    )
    claimed = (
        await q.claim("A", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    ).tasks
    assert [c.id for c in claimed] == [task_id]

    assert await q.complete(task_id, "A") is True

    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.status == TaskStatus.DONE


async def test_a_stale_owner_cannot_fail_the_task_of_its_new_owner(session, source):
    """Та же Р2 со стороны `fail()`: опоздавший отказ от A сбрасывал бы
    задачу B в `ready` вместе с чужой арендой — B продолжал бы работу над
    задачей, которая уже выдана третьему."""
    q = PostgresTaskQueue(session)
    task_id = await _hand_the_task_over_to_a_new_owner(session, q, source)

    result = await q.fail(task_id, "A", Outcome.TIMEOUT, retry_after=None)

    assert result.recorded is False
    assert result.status is TaskStatus.RUNNING
    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.worker_id == "B", "чужой отказ снял с задачи её нынешнего владельца"
    assert row.status == TaskStatus.RUNNING
    assert row.last_outcome is None
    assert row.lease_until is not None, "чужой отказ снял аренду работающего воркера"


async def test_a_refused_fail_still_reports_the_status_it_found(session, source):
    """`FailResult` различает «записали, задача ушла в такой-то статус» и
    «задача не наша», и во втором случае обязан назвать фактический статус:
    `Pipeline._record_task_failure` пишет его в журнал решений, по которому
    считаются метрики. Одним `None` этот случай схлопывался бы с отказом в
    записи, и в журнал уехало бы выдуманное «возвращена в очередь»."""
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://owner.example/already-done",
            host=None,
            payload={},
        )
    )
    await q.claim("A", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    assert await q.complete(task_id, "A") is True

    result = await q.fail(task_id, "A", Outcome.TIMEOUT, retry_after=None)

    assert result.recorded is False
    assert result.status is TaskStatus.DONE, (
        "отказ в записи назван, а фактический статус задачи — нет: журналу нечего написать"
    )


async def test_a_stale_owner_cannot_prolong_a_lease_it_no_longer_holds(session, source):
    """`extend_lease` без сверки владельца — самый тихий из трёх: он продлевает
    аренду B, не меняя ни статуса, ни счётчиков, поэтому не виден вообще нигде,
    кроме растущего времени до реанимации."""
    q = PostgresTaskQueue(session)
    task_id = await _hand_the_task_over_to_a_new_owner(session, q, source)
    before = await session.get(Task, task_id, populate_existing=True)
    assert before is not None
    lease_of_b = before.lease_until

    assert await q.extend_lease(task_id, "A", timedelta(seconds=300)) is False

    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.lease_until == lease_of_b, "чужой extend_lease продлил аренду нынешнего владельца"


async def test_a_task_returned_by_the_reaper_is_not_claimable_at_once(session, source):
    """Решение Р3. `_REAP_SQL` возвращал задачу в `ready`, не трогая
    `run_after`: задача, которая ВЕШАЕТ воркера, возвращалась мгновенно и
    вешала следующего — худший случай из возможных. После правки возврат по
    аренде получает ту же растущую задержку, что и явный `fail()`."""
    q = PostgresTaskQueue(session)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://hangs.example/x",
            host=None,
            payload={},
        )
    )
    await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))

    before = await _clock(session)
    assert (await q.reap_expired(datetime.now(UTC))).requeued == 1

    assert (
        await q.claim("w2", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
    ).tasks == [], "задача, повесившая воркера, немедленно выдана следующему"

    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.status == TaskStatus.READY
    deferred_by = row.run_after - before
    assert abs(deferred_by - backoff_for_attempt(1)) <= timedelta(seconds=1), (
        f"возврат по аренде отложил задачу на {deferred_by} вместо {backoff_for_attempt(1)}"
    )


_NEVER_EXHAUSTED = 1000
"""Предел попыток, до которого не добирается ни один из проверяемых ниже
номеров. Нужен потому, что мёртвой задаче `run_after` не двигают вовсе
(`test_the_reaper_does_not_defer_a_task_it_buried`): при боевом пределе в пять
попыток больше половины точек сверки формулы проверяли бы не формулу, а ветку
смерти."""


@pytest.mark.parametrize("attempts", list(range(9)))
async def test_the_reaper_and_fail_apply_the_same_backoff(session, source, attempts):
    """Формула бэкоффа живёт в двух местах — Python (`backoff_for_attempt`,
    построчный путь `fail`) и SQL (`_BACKOFF_SQL`, пакетный путь reap), — по
    той же причине, по которой уже раздвоен `_ATTEMPTS_EXHAUSTED_SQL`:
    пакетный `UPDATE` не может вызвать Python на строку. Раз копии две, их
    парность обязана быть закреплена тестом, а не комментарием. Совпадение
    проверено прогоном на попытках 0–8: 60/60/120/240/480/960/1920/3600/3600."""
    q = PostgresTaskQueue(
        session, get_settings().model_copy(update={"task_max_attempts": _NEVER_EXHAUSTED})
    )
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://backoff.example/{attempts}",
            host=None,
            payload={},
        )
    )
    # Попытки проставляются прямо, а не натикиваются захватами: `claim()`
    # прибавляет по одной, и дойти до восьмой через восемь кругов значило бы
    # мерить цикл, а не формулу.
    await session.execute(
        sa.update(Task)
        .where(Task.id == task_id)
        .values(
            status=TaskStatus.RUNNING.value,
            worker_id="w1",
            attempts=attempts,
            claimed_at=datetime.now(UTC),
            lease_until=datetime.now(UTC) - timedelta(hours=1),
        )
    )
    await session.flush()

    before = await _clock(session)
    result = await q.reap_expired(datetime.now(UTC))

    assert (result.requeued, result.dead) == (1, [])
    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.status == TaskStatus.READY
    deferred_by = row.run_after - before
    assert abs(deferred_by - backoff_for_attempt(attempts)) <= timedelta(seconds=1), (
        f"на attempts={attempts} SQL-копия формулы отложила задачу на {deferred_by}, "
        f"а Python-копия называет {backoff_for_attempt(attempts)}: копии разъехались"
    )


async def test_the_reaper_reports_the_tasks_it_buried(session, source):
    """Решение Р5 требует записать смерть задачи в журнал, а очередь журнала
    не ведёт и вести не должна («Интерфейсы»). Значит `reap_expired` обязан
    ВЕРНУТЬ ушедших в `dead` со всем, что нужно записи: вид задачи (даёт
    стадию), источник, оба адреса, попытки и последний исход."""
    q = PostgresTaskQueue(session)
    settings = get_settings()
    url_raw = "https://buried.example/article/?utm_source=letter"
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://buried.example/article",
            host=None,
            payload={"url_raw": url_raw},
        )
    )
    await session.execute(
        sa.update(Task)
        .where(Task.id == task_id)
        .values(
            status=TaskStatus.RUNNING.value,
            worker_id="w1",
            attempts=settings.task_max_attempts,
            last_outcome=Outcome.TIMEOUT.value,
            claimed_at=datetime.now(UTC),
            lease_until=datetime.now(UTC) - timedelta(hours=1),
        )
    )
    await session.flush()

    result = await q.reap_expired(datetime.now(UTC))

    assert result.requeued == 0
    assert len(result.dead) == 1
    dead = result.dead[0]
    assert dead.id == task_id
    assert dead.kind is TaskKind.FETCH_PAGE
    assert dead.source_id == source.id
    assert dead.url_normalized == "https://buried.example/article"
    assert dead.attempts == settings.task_max_attempts
    assert dead.last_outcome is Outcome.TIMEOUT
    assert dead.url_raw == url_raw, (
        "в записи о смерти стоит ключ дедупликации, а не адрес, по которому задача ходила"
    )


async def test_a_task_that_died_without_ever_reporting_has_no_last_outcome(session, source):
    """`DeadTask.last_outcome is None` — это не пропуск, а факт: задача умерла
    по истечении аренды, ни разу не сообщив, что с ней случилось. Подменить его
    выдуманным исходом значило бы соврать журналу; запись такой смерти честно
    поднимает долю обобщённых исходов, ради чего метрика и заведена
    («Интерфейсы»)."""
    q = PostgresTaskQueue(session)
    settings = get_settings()
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://silent.example/x",
            host=None,
            payload={},
        )
    )

    reaped = None
    for attempt in range(1, settings.task_max_attempts + 1):
        if attempt > 1:
            await _reopen_after_the_reaper(session, task_id)
        claimed = (
            await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))
        ).tasks
        assert [c.id for c in claimed] == [task_id]
        assert claimed[0].attempts == attempt
        # `fail()` не вызывается ни разу: задача каждый раз просто повисает.
        reaped = await q.reap_expired(datetime.now(UTC))

    assert reaped is not None
    assert reaped.requeued == 0
    assert [d.id for d in reaped.dead] == [task_id]
    assert reaped.dead[0].last_outcome is None, (
        "задаче, ни разу не сообщившей об исходе, приписан исход"
    )


async def test_the_reaper_does_not_defer_a_task_it_buried(session, source):
    """`run_after` мёртвой задачи не двигается — ровно как в `_FAIL_UPDATE_SQL`
    (`CASE WHEN :dead THEN run_after ELSE …`). Двигать срок задаче, которая
    больше никогда не выполнится, значит писать в строку неправду."""
    q = PostgresTaskQueue(session)
    settings = get_settings()
    due = datetime.now(UTC) - timedelta(minutes=1)
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://doomed.example/x",
            host=None,
            payload={},
            run_after=due,
        )
    )
    await session.execute(
        sa.update(Task)
        .where(Task.id == task_id)
        .values(
            status=TaskStatus.RUNNING.value,
            worker_id="w1",
            attempts=settings.task_max_attempts,
            claimed_at=datetime.now(UTC),
            lease_until=datetime.now(UTC) - timedelta(hours=1),
        )
    )
    await session.flush()

    result = await q.reap_expired(datetime.now(UTC))

    assert [d.id for d in result.dead] == [task_id]
    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.status == TaskStatus.DEAD
    assert row.run_after == due, (
        "срок мёртвой задачи сдвинут: строка обещает повтор, которого не будет"
    )


async def test_the_reaper_still_leaves_the_host_gate_alone(session, source):
    """СТОРОЖ на Р-reap этапа 0: `reap_expired` не имеет права откатывать
    `next_allowed_at` назад. Задача 2 переписывает `_REAP_SQL` целиком, и это
    ровно тот момент, когда ранее вылеченное возвращается незамеченным. Хост,
    которому подняли интервал после настоящего рейт-лимита, не должен терять
    защиту от того, что у нас упал воркер."""
    q = PostgresTaskQueue(session)
    host = "reap-gate.example"
    await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{host}/x",
            host=host,
            payload={},
        )
    )
    claimed = (
        await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=-1))
    ).tasks
    assert len(claimed) == 1
    # Хосту подняли интервал после настоящего рейт-лимита — ровно та защита,
    # которую падение НАШЕГО воркера снимать не имеет права.
    deferred_until = datetime.now(UTC) + timedelta(hours=1)
    await session.execute(
        sa.update(HostGate)
        .where(HostGate.host == host)
        .values(next_allowed_at=deferred_until, min_interval_ms=600_000)
    )
    await session.flush()

    assert (await q.reap_expired(datetime.now(UTC))).requeued == 1

    gate = await session.get(HostGate, host, populate_existing=True)
    assert gate is not None
    assert gate.next_allowed_at == deferred_until, (
        f"ворота хоста откачены на {gate.next_allowed_at}: пауза, назначенная после "
        "рейт-лимита, снята реанимацией нашей же зависшей задачи"
    )


# Пары «payload -> ожидаемый исходный адрес» для сверки двух копий разбора
# (см. `test_the_queue_and_the_pipeline_read_the_same_raw_url`). Ожидание
# задано ЛИТЕРАЛОМ, а не вычислено любой из копий: тест, сравнивающий копии
# только друг с другом, зеленеет и когда обе врут одинаково.
_URL_NORMALIZED_OF_THE_SEAM = "https://seam.example/article"
_RAW_URL_CASES: list[tuple[str, dict[str, object], str]] = [
    (
        "обход листинга",
        {"entry_point_url": "https://seam.example/feed/"},
        "https://seam.example/feed/",
    ),
    (
        "загрузка страницы",
        {"url_raw": "https://seam.example/article/?utm=1"},
        "https://seam.example/article/?utm=1",
    ),
    # Порядок ключей: обе копии обязаны предпочесть `entry_point_url`.
    (
        "оба ключа сразу",
        {
            "entry_point_url": "https://seam.example/feed/",
            "url_raw": "https://seam.example/article/",
        },
        "https://seam.example/feed/",
    ),
    # Пустая строка — НЕ адрес. Ровно здесь `COALESCE` без `NULLIF` расходился
    # с Python-копией: SQL отдавал `''`, Python проваливался дальше.
    ("пустой url_raw", {"url_raw": ""}, _URL_NORMALIZED_OF_THE_SEAM),
    (
        "пустой entry_point_url поверх непустого url_raw",
        {"entry_point_url": "", "url_raw": "https://seam.example/article/"},
        "https://seam.example/article/",
    ),
    ("пустой payload", {}, _URL_NORMALIZED_OF_THE_SEAM),
    ("явный null", {"entry_point_url": None}, _URL_NORMALIZED_OF_THE_SEAM),
    # Значение не-строкового типа — тоже не адрес. Здесь копии расходились
    # вторым способом: `0` в Python ложен, а его текст `'0'` в SQL истинен.
    ("нуль вместо адреса", {"url_raw": 0}, _URL_NORMALIZED_OF_THE_SEAM),
    (
        "false вместо адреса поверх непустого url_raw",
        {"entry_point_url": False, "url_raw": "https://seam.example/article/"},
        "https://seam.example/article/",
    ),
    ("пустой список вместо адреса", {"url_raw": []}, _URL_NORMALIZED_OF_THE_SEAM),
]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [(payload, expected) for _, payload, expected in _RAW_URL_CASES],
    ids=[name for name, _, _ in _RAW_URL_CASES],
)
async def test_the_queue_and_the_pipeline_read_the_same_raw_url(session, source, payload, expected):
    """Исходный адрес задачи разбирается ДВУМЯ копиями — Python
    (`pipeline._task_url_raw`, построчный путь записи об отказе) и SQL
    (`queue.postgres._TASK_URL_RAW_SQL`, пакетный путь сторожа аренды), — по
    той же причине, по которой уже раздвоены `_ATTEMPTS_EXHAUSTED_SQL` и
    формула задержки: пакетный `UPDATE` не может вызвать Python на строку.

    Раз копии две, их парность обязана быть закреплена прогоном, а не
    комментарием. Цена расхождения конкретная и ближайшая: `DeadTask.url_raw`
    уезжает в журнал решений задачей 4, и на первой же задаче, где копии
    отвечают по-разному, очередь запишет в журнал один адрес, а конвейер той
    же задачи — другой. Молча.

    Оба измеренных расхождения закреплены отдельными случаями: обратный
    порядок ключей и пустая строка, которую `COALESCE` без `NULLIF` считает
    значением. Ожидаемый ответ задан литералом, а не вычислен одной из копий:
    иначе тест остался бы зелёным, когда обе копии врут одинаково.
    """
    q = PostgresTaskQueue(session)
    settings = get_settings()
    task_id = await q.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=_URL_NORMALIZED_OF_THE_SEAM,
            host=None,
            payload=payload,
        )
    )
    await session.execute(
        sa.update(Task)
        .where(Task.id == task_id)
        .values(
            status=TaskStatus.RUNNING.value,
            worker_id="w1",
            attempts=settings.task_max_attempts,
            claimed_at=datetime.now(UTC),
            lease_until=datetime.now(UTC) - timedelta(hours=1),
        )
    )
    await session.flush()

    # SQL-копия — через тот единственный путь, по которому она и работает.
    reaped = await q.reap_expired(datetime.now(UTC))
    assert len(reaped.dead) == 1
    from_the_queue = reaped.dead[0].url_raw

    # Python-копия — на том же payload и том же нормализованном адресе.
    from_the_pipeline = _task_url_raw(
        ClaimedTask(
            id=task_id,
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=_URL_NORMALIZED_OF_THE_SEAM,
            host=None,
            payload=payload,
            attempts=settings.task_max_attempts,
            lease_until=datetime.now(UTC),
        )
    )

    assert from_the_queue == expected, "SQL-копия разбора прочитала не тот адрес"
    assert from_the_pipeline == expected, "Python-копия разбора прочитала не тот адрес"
    assert from_the_queue == from_the_pipeline, (
        f"копии разбора разъехались на payload {payload}: очередь читает "
        f"{from_the_queue!r}, конвейер — {from_the_pipeline!r}, и в журнал "
        "решений уедут два разных адреса одной задачи"
    )


async def test_fail_reads_the_owner_under_a_lock_not_from_its_snapshot(session_factory, source_id):
    """Сверка владельца в `fail()` — на ДВУХ реальных соединениях, а не внутри
    одной сессии в savepoint'е.

    Остальные тесты владельца строят сцену в одной сессии, и там «прочитали
    статус и владельца под `FOR UPDATE`» неотличимо от «прочитали их из своего
    снапшота»: конкурента, который меняет строку между двумя операторами
    `fail()`, в одной сессии просто нет. То, что окно между чтением и записью
    закрыто блокировкой, до этого теста оставалось РАССУЖДЕНИЕМ о механике
    PostgreSQL — ровно тем сортом утверждения, которое этот модуль уже дважды
    ловил на неверности (см. докстринг модуля про EvalPlanQual и про дубль
    предиката ворот).

    Гонка здесь детерминированная, а не вероятностная — тем же приёмом, что и
    в `test_a_gate_closed_under_a_running_claim_is_not_rolled_back_by_it`:
    соседняя транзакция ДЕРЖИТ строку задачи незакоммиченной, поэтому `fail()`
    воркера A обязан на ней встать. Пока он стоит, для его снапшота владельцем
    всё ещё числится A. Отпускаем соседа ровно тогда, когда `fail()` уже внутри
    окна, — и ответ обязан быть посчитан по НОВОЙ, закоммиченной версии строки:
    `recorded is False`, задача не наша.

    Сосед меняет владельца прямым `UPDATE`, а не парой «reap + claim»: тесту
    нужна ровно одна вещь — чтобы строка сменила владельца в ДРУГОЙ
    транзакции, — а путь, которым она его сменила, к предмету проверки
    отношения не имеет и стоил бы отдельной сцены с отматыванием срока.
    """
    setup = session_factory()
    worker = session_factory()
    rival = session_factory()
    task_id: uuid.UUID | None = None
    fail_task: asyncio.Task[object] | None = None
    try:
        q_setup = PostgresTaskQueue(setup)
        task_id = await q_setup.enqueue(
            TaskSpec(
                kind=TaskKind.FETCH_PAGE,
                source_id=source_id,
                url_normalized="https://two-connections.example/x",
                host=None,
                payload={},
            )
        )
        await setup.commit()

        claimed = (
            await PostgresTaskQueue(worker).claim(
                "A", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60)
            )
        ).tasks
        assert [c.id for c in claimed] == [task_id]
        await worker.commit()

        # Сосед перехватывает задачу и НЕ коммитит: строка заперта, но для
        # чужого снапшота владельцем по-прежнему числится A.
        await rival.execute(sa.update(Task).where(Task.id == task_id).values(worker_id="B"))

        fail_task = asyncio.create_task(
            PostgresTaskQueue(worker).fail(task_id, "A", Outcome.TIMEOUT, retry_after=None)
        )
        await asyncio.sleep(0.3)
        assert not fail_task.done(), (
            "fail() не встал на заблокированной строке, то есть читал владельца "
            "из своего снапшота: гоночного окна не было, тест ничего не проверил"
        )

        await rival.commit()
        result = await asyncio.wait_for(fail_task, timeout=10)
        await worker.commit()

        assert result.recorded is False, (
            "fail() записал отказ в задачу, которую перехватили, пока он ждал "
            "блокировки: между чтением и обновлением осталось окно"
        )
        assert result.status is TaskStatus.RUNNING

        check = await worker.execute(
            sa.text("SELECT status, worker_id, last_outcome FROM task WHERE id = :id"),
            {"id": task_id},
        )
        row = check.one()
        assert row.status == TaskStatus.RUNNING.value
        assert row.worker_id == "B", "чужой отказ снял с задачи её нынешнего владельца"
        assert row.last_outcome is None
    finally:
        # Провалившийся ассерт оставляет fail() висеть на блокировке, которую
        # уже некому отпустить: снимаем его до того, как закрывать сессии.
        if fail_task is not None and not fail_task.done():
            fail_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await fail_task
        for s in (rival, worker):
            await s.rollback()
        if task_id is not None:
            await setup.execute(sa.delete(Task).where(Task.id == task_id))
            await setup.commit()
        for s in (setup, worker, rival):
            await s.close()
