"""Цикл воркера на настоящей базе: перезапуск, мягкая остановка, аренда,
два воркера рядом. Сети нет — HTTP замощён `httpx.MockTransport`."""

import asyncio
import time
from datetime import timedelta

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


async def test_a_worker_that_finished_its_rounds_leaves_no_task_of_its_own_in_running(
    worker_factory, seeded_source, db_probe
):
    """Аренда не бросается: после выхода из цикла ни одна задача не осталась
    висеть за этим воркером. Иначе каждая остановка (в т.ч. выкатка новой
    версии) стоила бы `task_lease_s` простоя на каждой задаче пачки.

    Имя теста называет то, что он делает: цикл здесь кончается исчерпанием
    `max_rounds`, а не сигналом (мягкую остановку по сигналу проверяет
    `test_sigterm_stops_the_worker_between_rounds_and_never_inside_one`).
    Прежнее имя обещало остановку по сигналу и вводило в заблуждение.

    `claimed > 0` — не украшение: без него утверждение о нуле висящих задач
    выполняется и тогда, когда воркер не взял в работу ничего."""
    worker = await worker_factory()
    report = await worker.run(max_rounds=3)
    assert report.claimed > 0
    assert await db_probe.count_tasks(worker_id=worker.worker_id, status=TaskStatus.RUNNING) == 0


async def test_an_idle_worker_sleeps_between_rounds_instead_of_polling_the_database(
    worker_factory, db_probe
):
    """Сон между кругами — это дроссель, а не вежливость.

    Круг на пустой очереди стоит захвата и запроса ближайшего срока; без сна
    воркер крутил бы их непрерывно. Замер: двадцать кругов на пустой очереди
    идут 1,17 с как есть и 0,13 с, если врезку сна убрать, — на боевых пяти
    секундах это около полутораста пар «захват + опрос» в секунду НА КАЖДОГО
    воркера при полностью простаивающей очереди, то есть дороже, чем
    недросселированный сторож аренды, ради которого дроссель и заведён.

    Проверяется не «функция считает правильно» (это шесть тестов политики), а
    то, что цикл её ОТРАБАТЫВАЕТ: между кругами обязано пройти не меньше, чем
    воркер сам себе назначил. Последний круг не спит — спать ради круга,
    которого не будет, незачем, — отсюда `rounds - 1`.
    """
    idle_sleep_s = 0.2
    rounds = 5
    worker = await worker_factory(idle_sleep_s=idle_sleep_s)
    assert await db_probe.count_tasks() == 0, "очередь не пуста — сцена о простое вакуумна"

    started = time.monotonic()
    report = await worker.run(max_rounds=rounds)
    elapsed = time.monotonic() - started

    assert report.rounds == rounds
    assert report.claimed == 0
    assert elapsed >= (rounds - 1) * idle_sleep_s, (
        f"{rounds} кругов на пустой очереди уложились в {elapsed:.3f} с — "
        f"воркер не спит между кругами, а опрашивает базу непрерывно"
    )


async def test_a_task_buried_by_maintenance_is_not_counted_as_settled_by_the_worker(
    worker_factory, exhausted_task, expiring_soon_task, db_probe
):
    """`settled` — то, что закрыл САМ КРУГ, и ничего сверх.

    Задача, похороненная тактом обслуживания по истечении аренды, уезжает в
    `ReapResult.dead` и отчитывается отчётом обслуживания. Досчитать её ещё и
    воркеру значило бы посчитать ОДНУ смерть дважды на двух поверхностях
    отчётности — и ровно на эту разницу раздулись бы приёмочные величины.

    Хоронят здесь ДВА такта, и это не избыточность: при боевом дросселе (30 с)
    сторож аренды за один прогон воркера отрабатывает ровно один раз — на
    принудительном такте ПЕРЕД циклом, — и сцена не увидела бы прибавки,
    сделанной внутри цикла. Поэтому дроссель обнулён, а вторая задача умирает
    посреди цикла: `exhausted_task` хоронит такт перед первым кругом,
    `expiring_soon_task` — такт второго круга.

    Проверка невакуумна: обе смерти в этом прогоне действительно случились
    (иначе складывать было бы нечего)."""
    worker = await worker_factory(idle_sleep_s=1.2, reap_interval_s=0.0)

    report = await worker.run(max_rounds=2)

    assert await db_probe.count_tasks(status=TaskStatus.DEAD) == 2, (
        "такт обслуживания похоронил не обеих — складывать нечего, сцена вакуумна"
    )
    assert report.settled == 0, (
        "воркер засчитал себе смерть, которую записал такт обслуживания, — "
        "одна смерть посчитана дважды"
    )


@pytest.mark.usefixtures("immediate_retry")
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
    reaped = await queue_on_own_session.reap_expired()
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


async def test_lease_renewal_survives_a_transient_failure_and_renews_on_the_next_turn(
    worker_factory, seeded_source, db_probe, lease_renewal_faults
):
    """Одна неудача продления не имеет права выключить продление НАВСЕГДА.

    Обрыв соединения, таймаут пула, отказ коммита — переходящие сбои: они
    говорят «эта попытка не доехала», а не «аренда потеряна». На боевых
    умолчаниях следующая попытка приходит через 60 с, а аренда живёт 300 с —
    у страховки четыре запаса подряд, и тратить их все на первом же сбое
    значит отдать задачу сторожу аренды молча: флаг `lost` на этом пути не
    поднимается, и ни код, ни журнал не знают, что страховки больше нет. Это
    ровно та повторная загрузка одной страницы, против которой написан
    `LeaseKeeper`.

    Проверяется ФАКТ продления в базе, а не отсутствие исключения: срок
    аренды обязан уехать вперёд ПОСЛЕ упавшей попытки. Обе половины счёта
    обязательны — `failed == 1` говорит, что сбой действительно случился
    (иначе сцена зелена на исправном пути), `succeeded` говорит, что срок
    двинуло именно продление.

    Часы: продления идут каждые 0,4 с, первое (t≈0,45) падает. К t≈0,9 сбой
    уже позади, к t≈1,9 после него прошло ещё не меньше двух продлений. Обе
    отметки — внутри окна `running`: страница отдаётся 2 с, и столько же
    `robots.txt` перед ней. Боевые 60 с здесь непроверяемы вовсе: за жизнь
    сцены не случилось бы ни одного продления.
    """
    worker = await worker_factory(slow_fetch_s=2.0, renew_interval_s=0.4, fail_first_renewals=1)
    runner = asyncio.create_task(worker.run(max_rounds=1))

    await asyncio.sleep(0.9)
    assert lease_renewal_faults.failed == 1, (
        "первое продление не упало — сцена проверяет исправный путь, а не выживание после сбоя"
    )
    before = await db_probe.lease_until_of_single_running_task()

    await asyncio.sleep(1.0)
    after = await db_probe.lease_until_of_single_running_task()

    assert after > before, (
        "срок аренды не сдвинулся после упавшего продления — цикл продления "
        "завершился на первом же переходящем сбое"
    )
    assert lease_renewal_faults.succeeded > 0, (
        "срок аренды двинуло не продление: после сбоя не прошло ни одного"
    )
    assert worker.lease_keeper.lost is False, "сбой продления — не потеря задачи"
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
