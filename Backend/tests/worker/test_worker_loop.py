"""Цикл воркера на настоящей базе: перезапуск, мягкая остановка, аренда,
два воркера рядом. Сети нет — HTTP замощён `httpx.MockTransport`."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from orion_aggregator.queue.protocol import TaskStatus

pytestmark = pytest.mark.asyncio


async def test_the_worker_runs_on_a_real_sessionmaker_and_the_lease_is_committed(
    worker_factory, seeded_source, db_probe
):
    """Стык, на котором конструкция этапа 0 не собиралась в проде: `queue` был
    привязан к сессии в конструкторе, а сессию круг открывал сам — с настоящим
    `async_sessionmaker` захват и `commit()` оказывались в разных транзакциях,
    и аренда не фиксировалась никогда. Шаг 5 этой задачи заменяет это фабрикой
    очереди от сессии; тест поднимает НАСТОЯЩИЙ движок (не общую сессию теста)
    и требует результат на полке — с прежней сборкой он не появится вовсе."""
    worker = await worker_factory()
    await worker.run(max_rounds=10)
    assert await db_probe.count_publications() == 3
    assert await db_probe.count_tasks(status=TaskStatus.READY) == 0
    assert await db_probe.count_tasks(status=TaskStatus.DONE) == 4  # обход плюс три страницы


async def test_sigterm_stops_the_worker_between_rounds_and_never_inside_one(
    worker_factory, seeded_source, db_probe
):
    """Мягкая остановка: сигнал, пришедший ПОСРЕДИ круга, не бросает пачку.
    Задачи, уже выданные `claim()`, дорабатываются — иначе остановка обменяла
    бы секунды на минуты простоя, пока не истечёт их аренда."""
    worker = await worker_factory(signal_after_first_claim=True)
    report = await worker.run()
    assert report.stopped_by_signal is True
    assert report.settled == report.claimed
    assert await db_probe.count_tasks(status=TaskStatus.RUNNING) == 0


async def test_a_gracefully_stopped_worker_leaves_no_task_of_its_own_in_running(
    worker_factory, seeded_source, db_probe
):
    """Аренда не бросается: после штатной остановки ни одна задача не осталась
    висеть за этим воркером. Иначе каждая остановка (в т.ч. выкатка новой
    версии) стоила бы `task_lease_s` простоя на каждой задаче пачки.

    `claimed > 0` — не украшение: без него утверждение о нуле висящих задач
    выполняется и тогда, когда воркер не взял в работу ничего."""
    worker = await worker_factory()
    report = await worker.run(max_rounds=3)
    assert report.claimed > 0
    assert await db_probe.count_tasks(worker_id=worker.worker_id, status=TaskStatus.RUNNING) == 0


async def test_a_killed_worker_loses_no_work_and_the_next_incarnation_finishes_it(
    worker_factory, seeded_source, db_probe
):
    """Очередь предшественника жила в памяти и терялась целиком при каждом
    перезапуске, а перезапуск был раз в шесть часов. Здесь воркер убивается
    ПОСРЕДИ круга (без мягкой остановки), его задачи остаются в `running`;
    второе воплощение с ДРУГИМ `worker_id` доводит их до конца после
    `reap_expired`, и материал не теряется и не дублируется."""
    first = await worker_factory(crash_after_first_claim=True, lease=timedelta(seconds=-1))
    with pytest.raises(RuntimeError):
        await first.run()
    assert await db_probe.count_tasks(status=TaskStatus.RUNNING) > 0

    second = await worker_factory()
    assert second.worker_id != first.worker_id
    await second.run(max_rounds=10)
    assert await db_probe.count_publications() == 3
    assert await db_probe.max_fetches_per_url() == 1


async def test_two_workers_never_download_the_same_page_twice(
    worker_factory, seeded_source, db_probe
):
    """Два воркера на одной очереди — штатный режим, а не редкость. `SKIP
    LOCKED` плюс сверка владельца (Р2) обязаны дать разделение работы, а не
    её удвоение: у предшественника одна страница скачивалась до трёх раз."""
    left, right = await worker_factory(), await worker_factory()
    await asyncio.gather(left.run(max_rounds=10), right.run(max_rounds=10))
    assert await db_probe.count_publications() == 3
    assert await db_probe.max_fetches_per_url() == 1


@pytest.mark.parametrize("renewing, expected_requeued", [(True, 0), (False, 1)])
async def test_a_long_task_keeps_its_lease_only_while_it_is_renewed(
    worker_factory, seeded_source, db_probe, queue_on_own_session, renewing, expected_requeued
):
    """Продление аренды (`extend_lease`) — единственное, что отличает долгую
    задачу от повисшей. Без него медленный источник выглядит как упавший
    воркер: `reap_expired` возвращает его задачу в очередь, второй воркер
    качает ту же страницу, а первый доводит свою до конца — та самая тройная
    загрузка одной страницы.

    Обе половины параметризации обязательны: `requeued == 0` сам по себе
    выполняется и тогда, когда возвращать было нечего, поэтому контрольный
    прогон БЕЗ продления обязан дать единицу.

    `renew_interval_s=0.2` — не украшение: при боевом умолчании (60 с) первое
    продление не наступило бы за три секунды теста вовсе, и половина
    `renewing=True` падала бы на исправном коде."""
    worker = await worker_factory(
        lease=timedelta(seconds=1),
        slow_fetch_s=3.0,
        lease_keeper=renewing,
        renew_interval_s=0.2,
    )
    runner = asyncio.create_task(worker.run(max_rounds=1))
    await asyncio.sleep(2.0)
    assert await db_probe.count_tasks(status=TaskStatus.RUNNING) == 1
    reaped = await queue_on_own_session.reap_expired(datetime.now(UTC))
    assert reaped.requeued == expected_requeued
    await runner


async def test_lease_renewal_is_visible_to_another_connection_before_the_task_commits(
    worker_factory, seeded_source, db_probe
):
    """Продление обязано идти СВОИМ соединением. Сделанное на сессии задачи,
    оно осталось бы невидимым до её коммита — то есть было бы бесполезно ровно
    в том случае, ради которого написано.

    Аренда 2 с при `slow_fetch_s=3.0` и продлении каждые 0,2 с: между двумя
    замерами (t≈1,5 и t≈2,5) укладывается пять продлений, поэтому `after >
    before` — утверждение о механизме, а не о везении."""
    worker = await worker_factory(
        lease=timedelta(seconds=2), slow_fetch_s=3.0, renew_interval_s=0.2
    )
    runner = asyncio.create_task(worker.run(max_rounds=1))
    await asyncio.sleep(1.5)
    before = await db_probe.lease_until_of_single_running_task()
    await asyncio.sleep(1.0)
    after = await db_probe.lease_until_of_single_running_task()
    assert after > before
    await runner


async def test_lease_renewal_stops_when_the_task_is_no_longer_ours(
    worker_factory, seeded_source, queue_on_own_session, db_probe
):
    """`extend_lease` возвращает `False`, если владелец сменился (Р2).
    Продолжать продлевать чужую аренду значило бы бесконечно держать задачу за
    воркером, который её уже потерял.

    Задача передана чужому воркеру на t≈0,5, следующее продление приходится на
    t≈0,6 (интервал 0,2 с) и получает `False`; проверка на t≈2,5 — с запасом.
    При боевом умолчании в 60 с проверять было бы нечего: продления не
    случилось бы ни одного."""
    worker = await worker_factory(
        lease=timedelta(seconds=1), slow_fetch_s=4.0, renew_interval_s=0.2
    )
    runner = asyncio.create_task(worker.run(max_rounds=1))
    await asyncio.sleep(0.5)
    await db_probe.hand_the_running_task_to("someone-else")
    await asyncio.sleep(2.0)
    assert worker.lease_keeper.lost is True
    await runner
