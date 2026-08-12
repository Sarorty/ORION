import asyncio
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.queue.postgres import PostgresTaskQueue, backoff_for_attempt
from orion_aggregator.queue.protocol import TaskKind, TaskSpec, TaskStatus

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
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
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
        claimed1 = await q1.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
        claimed2 = await asyncio.wait_for(
            q2.claim("w2", [TaskKind.FETCH_PAGE], limit=2, lease=timedelta(seconds=60)),
            timeout=5,
        )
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
                claimed = await q.claim(
                    worker_id, [TaskKind.FETCH_PAGE], limit=claim_limit, lease=timedelta(seconds=60)
                )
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
    assert await q.reap_expired(datetime.now(UTC)) == 1
    again = await q.claim("w2", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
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
        claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
        assert len(claimed) == 1
        assert claimed[0].id == task_id
        # retry_after=0, а не None: дефолтный экспоненциальный бэкофф увёл бы
        # run_after в будущее и следующая итерация не нашла бы задачу готовой.
        await q.fail(claimed[0].id, Outcome.TIMEOUT, retry_after=timedelta(seconds=0))

    task = await session.get(Task, task_id, populate_existing=True)
    assert task is not None
    assert task.status == TaskStatus.DEAD

    again = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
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
    first = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    assert len(first) == 1  # второй адрес того же хоста отложен воротами хоста
    second = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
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
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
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
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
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
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=5))
    original_lease_until = claimed[0].lease_until

    await q.extend_lease(task_id, timedelta(seconds=120))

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
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60))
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


async def test_host_gate_min_interval_ms_defaults_from_settings(session):
    """`HostGate.min_interval_ms` несёт Python-side default (models/host_gate.py)
    для строк, создаваемых через ORM напрямую — в отличие от `gate_upsert`
    в `_CLAIM_SQL`, который сам передаёт значение и этот default не проходит."""
    gate = HostGate(host="orm-default.example", next_allowed_at=datetime.now(UTC))
    session.add(gate)
    await session.flush()
    assert gate.min_interval_ms == get_settings().default_host_interval_ms
