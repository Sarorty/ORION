import asyncio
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
from orion_aggregator.queue.postgres import PostgresTaskQueue, backoff_for_attempt
from orion_aggregator.queue.protocol import ClaimedTask, TaskKind, TaskSpec, TaskStatus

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

    Чего эта проверка НЕ закрывает — см. докстринг `queue/postgres.py`,
    раздел про находку 4.5: если задачу уже перехватил новый владелец, она
    как раз `running`, предикат проходит, и чужой `complete()` срабатывает.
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

    await q.complete(ready_id)
    await q.complete(dead_id)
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
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    assert [c.id for c in claimed] == [task_id]
    await q.complete(task_id)
    await session.flush()

    returned = await q.fail(task_id, Outcome.TIMEOUT, retry_after=None)

    assert returned is TaskStatus.DONE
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
        return await PostgresTaskQueue(worker).claim(
            "w-epq", [TaskKind.FETCH_PAGE], limit=1, lease=timedelta(seconds=60)
        )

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

    status = await q.fail(
        task_id, Outcome.UNKNOWN_FAILURE, retry_after=None, error="OSError: диск отвалился"
    )

    assert status is TaskStatus.READY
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

    assert await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60)) == []

    # Срок настал — двигаем сам срок, а не системные часы.
    await session.execute(
        sa.update(Task).where(Task.id == task_id).values(run_after=sa.func.clock_timestamp())
    )
    claimed = await q.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=timedelta(seconds=60))
    assert [c.id for c in claimed] == [task_id]
