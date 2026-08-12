"""Задача 1 этапа 1: круг обработчика возвращает исход, а не число задач (Р1)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy as sa
from sqlalchemy import select

from orion_aggregator.config import Settings
from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskSpec, TaskStatus

from .conftest import advance_clock_to, drain

pytestmark = pytest.mark.asyncio

_ARTICLE_MARKER = b"<article>"
"""Маркер, по которому отравленное хранилище отказывает: он есть в каждой
статье фикстур `unit42_article_*.html` и отсутствует в ленте
`unit42_feed.xml`. То есть отравлена ровно стадия FETCH_PAGE, а обход ленты
проходит как обычно — иначе первый круг теста не состоялся бы вовсе."""

_FEED_MARKER = b"<subtitle>"
"""Зеркало `_ARTICLE_MARKER`: этот маркер есть в ленте `unit42_feed.xml` и
отсутствует в статьях. Отравляет стадию COLLECT_LIST, то есть САМУЮ ПЕРВУЮ
задачу источника, — тестам ниже нужен круг, который падает сразу, без
предварительного обхода ленты и без ожидания ворот хоста."""


async def _the_collect_task(session) -> Task:
    rows = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .execution_options(populate_existing=True)
    )
    return rows.scalar_one()


async def test_the_pipeline_fixture_runs_at_the_production_host_interval(settings: Settings):
    """СТОРОЖ на саму фикстуру. Этап 0 обнулял `default_host_interval_ms`, и
    ровно это скрывало Р1: при боевом значении падают 18 тестов конвейера из 36
    (измерено). Обнуление — самый дешёвый способ снова сделать все тесты
    зелёными, ничего не починив, поэтому оно запрещено тестом, а не
    комментарием."""
    assert (
        settings.default_host_interval_ms
        == Settings.model_fields["default_host_interval_ms"].default
    )
    assert settings.default_host_interval_ms > 0


async def test_a_round_stopped_by_the_gate_does_not_look_like_an_empty_queue(
    session, pipeline, source
):
    """СТОРОЖ Р1 на уровне конвейера. Круг, у которого ворота закрыты, обязан
    вернуть `claimed == 0` и НЕПУСТОЙ `next_ready_at`: цикл воркера различает
    «сделано всё» и «сейчас нельзя» только этим полем."""
    await pipeline.enqueue_source(source)
    first = await pipeline.run_once("w1")
    assert first.claimed == 1

    # Три FETCH_PAGE, поставленные первым кругом, стоят на том же хосте, что и
    # только что обойдённая лента, — ворота закрыты, и круг не возьмёт ничего.
    ready = await session.execute(
        select(sa.func.count()).select_from(Task).where(Task.status == TaskStatus.READY)
    )
    assert ready.scalar_one() == 3

    second = await pipeline.run_once("w1")

    assert second.claimed == 0
    assert second.settled == 0
    assert second.next_ready_at is not None, (
        "круг с закрытыми воротами неотличим от круга при пустой очереди: "
        "воркер уснёт навсегда при трёх готовых задачах"
    )


async def test_a_round_reports_the_tasks_it_created_itself(session, pipeline, source):
    """Причина, по которой «Интерфейсы» считают `next_ready_at` в КОНЦЕ круга,
    а не берут его при захвате, — измеренная, а не стилистическая. Обработка
    COLLECT_LIST сама рождает три FETCH_PAGE уже после захвата. Круг,
    пересказавший ответ, полученный в начале, отчитается о пустой очереди при
    трёх непочатых задачах, и воркер уснёт навсегда — ровно та поломка,
    которую Р1 чинит, этажом выше."""
    await pipeline.enqueue_source(source)
    first = await pipeline.run_once("w1")
    assert first.claimed == 1
    assert first.next_ready_at is not None, (
        "круг отчитался о пустой очереди, хотя сам только что поставил в неё три задачи FETCH_PAGE"
    )


async def test_settled_counts_only_the_tasks_that_left_the_queue(
    session, pipeline, source, blob_store
):
    """`settled` отличается от `claimed` на те задачи, что ушли в повтор
    (Р1). Величина считается по СУДЬБЕ задачи (`done`/`dead`), а не по группе
    исхода: задача 4 меняет маршрутизацию исходов и не имеет права менять
    смысл этого счётчика."""
    await pipeline.enqueue_source(source)

    passed = await pipeline.run_once("w1")
    assert (passed.claimed, passed.settled) == (1, 1)
    assert passed.next_ready_at is not None

    # Та же пачка, но хранилище отказывает на теле статьи: задача уходит в
    # повтор (попытки не исчерпаны), очередь она не покидает.
    blob_store.poison_marker = _ARTICLE_MARKER
    await advance_clock_to(session, passed.next_ready_at)

    poisoned = await pipeline.run_once("w1")

    assert poisoned.claimed == 1
    assert poisoned.settled == 0, "задача, ушедшая в повтор, посчитана покинувшей очередь"
    retried = await session.execute(
        select(Task).where(Task.kind == TaskKind.FETCH_PAGE, Task.attempts > 0)
    )
    assert [task.status for task in retried.scalars().all()] == [TaskStatus.READY]


async def test_a_completion_refused_by_the_queue_does_not_count_as_settled(
    session, pipeline, source, queue, monkeypatch
):
    """Вторая половина того же счётчика, и она пришла с Р2 (задача 2 этапа 1):
    `complete()`, вернувший `False`, — НЕ завершение. Задача осталась в очереди
    у другого владельца, и `settled` расти не имеет права: величина считает
    задачи, ПОКИНУВШИЕ очередь, а засчитав отклонённое завершение, круг
    отчитался бы об уходе задачи, которая никуда не ушла.

    Найдено мутационным прогоном: без этого сторожа замена `if completed:` на
    безусловный `settled += 1` оставляла весь пакет зелёным — требование
    существовало только в комментарии.

    Записи задачи при этом остаются закоммиченными и потерей не являются:
    повторная обработка того же адреса идемпотентна
    (`PublicationRepository.upsert`, адресация копий по SHA-256).
    """
    await pipeline.enqueue_source(source)

    # Перехват задачи ровно между обработкой и её завершением. Подмена
    # делегирует настоящему `complete()`, поэтому сверка владельца исполняется
    # по-настоящему, а не имитируется ответом-заглушкой.
    real_complete = queue.complete

    async def hand_over_then_complete(task_id, worker_id):
        await session.execute(sa.update(Task).where(Task.id == task_id).values(worker_id="w2"))
        return await real_complete(task_id, worker_id)

    monkeypatch.setattr(queue, "complete", hand_over_then_complete)

    result = await pipeline.run_once("w1")

    assert result.claimed == 1
    assert result.settled == 0, "круг засчитал уход из очереди задачи, которая из неё не ушла"
    collected = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .execution_options(populate_existing=True)
    )
    task = collected.scalar_one()
    assert task.status == TaskStatus.RUNNING, "чужая задача закрыта нашим завершением"
    assert task.worker_id == "w2"


async def test_a_death_the_round_itself_recorded_counts_as_settled(
    session, pipeline, source, queue, blob_store, settings: Settings
):
    """Первая половина пары про `settled`: смерть задачи, записанную СВОИМ
    `fail()`, круг обязан засчитать. Без этой половины реализация «никогда не
    считать смерть» прошла бы парный тест ниже, ничего не сломав.

    Предел попыток занижен не настройкой, а состоянием самой задачи: круг
    доводит `attempts` до предела своим `claim()`, и первый же отказ хоронит
    задачу — без пяти кругов на растущей задержке.
    """
    assert settings.task_max_attempts > 0, (
        "тест о смерти по исчерпании попыток вакуумен при нулевом пределе попыток"
    )
    blob_store.poison_marker = _FEED_MARKER
    await pipeline.enqueue_source(source)
    await session.execute(
        sa.update(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .values(attempts=settings.task_max_attempts - 1)
    )

    result = await pipeline.run_once("w1")

    assert result.claimed == 1
    assert result.settled == 1, "смерть задачи, записанная самим кругом, не засчитана"
    task = await _the_collect_task(session)
    assert task.status == TaskStatus.DEAD


async def test_a_failure_refused_because_the_task_was_already_buried_is_not_settled(
    session, pipeline, source, queue, blob_store, settings: Settings, monkeypatch
):
    """Вторая половина пары: `dead` сама по себе основанием НЕ является.

    Сцена — стык круга с тактом обслуживания (задача 5). Аренда круга истекла,
    такт обслуживания забрал задачу и похоронил её по исчерпании попыток,
    и только потом до очереди доходит `fail()` этого круга. Очередь его
    отвергает (`recorded is False`), а статус называет фактический — `dead`.

    Засчитать такую задачу в `settled` значило бы посчитать ОДНУ смерть дважды
    на двух разных поверхностях отчётности: такт обслуживания уже отчитался о
    ней через `ReapResult.dead`, откуда она и уедет в журнал решений. Разница
    видна только в поведении — в типах `FailResult.status` в обоих случаях
    один и тот же, — поэтому сторож обязателен: без него условие круга
    сворачивается обратно к `status is DEAD`, и весь пакет остаётся зелёным
    (проверено мутационным прогоном).

    Задачу хоронит НАСТОЯЩИЙ `reap_expired`, а не подменённый ответ: подмена
    только выставляет истёкшую аренду и исчерпанные попытки — то есть ровно
    то состояние, в котором такт обслуживания и застал бы её, — а дальше
    делегирует настоящему `fail()`.
    """
    blob_store.poison_marker = _FEED_MARKER
    await pipeline.enqueue_source(source)

    real_fail = queue.fail

    async def bury_then_fail(task_id, worker_id, outcome, retry_after, error=None):
        await session.execute(
            sa.update(Task)
            .where(Task.id == task_id)
            .values(
                attempts=settings.task_max_attempts,
                lease_until=datetime.now(UTC) - timedelta(hours=1),
            )
        )
        reaped = await queue.reap_expired(datetime.now(UTC))
        assert [d.id for d in reaped.dead] == [task_id], (
            "сцена не построена: такт обслуживания задачу не похоронил, и "
            "отвергать `fail()` очереди не за что"
        )
        return await real_fail(task_id, worker_id, outcome, retry_after, error)

    monkeypatch.setattr(queue, "fail", bury_then_fail)

    result = await pipeline.run_once("w1")

    assert result.claimed == 1
    assert result.settled == 0, (
        "круг засчитал смерть, которую записал не он: та же смерть уже "
        "отчитана тактом обслуживания через ReapResult.dead, и в метриках "
        "она удвоится"
    )
    task = await _the_collect_task(session)
    assert task.status == TaskStatus.DEAD


async def test_the_worker_loop_drains_the_queue_by_waiting_for_the_gate(
    session, queue, pipeline, source
):
    """Критерий готовности этапа 0, переписанный под честный цикл: цикл
    останавливается по `next_ready_at is None`, а не по «ноль захваченных».
    При боевом интервале это единственная форма цикла, которая доходит до
    полки."""
    await pipeline.enqueue_source(source)
    result = await drain(pipeline, session)
    assert (result.claimed, result.settled) == (4, 4)
    # Кругов ровно столько же, сколько задач: все четыре живут на одном хосте
    # (`a.example`), а ворота отдают по одной задаче на хост за круг, поэтому
    # каждый круг берёт ровно одну и последний останавливает цикл, вернув
    # `next_ready_at is None`. Число названо явно, потому что цикл, тратящий
    # холостой круг на задачу, дошёл бы до полки с теми же публикациями и
    # остался бы незамеченным до упора в `max_rounds`.
    assert result.rounds == 4
    publications = list((await session.execute(select(Publication))).scalars().all())
    assert len(publications) == 3
    statuses = list((await session.execute(select(Task.status))).scalars().all())
    assert set(statuses) == {TaskStatus.DONE}


async def test_the_drain_helper_refuses_to_release_a_deadline_the_round_did_not_name(
    session, queue, pipeline, source
):
    """СТОРОЖ на тестовый помощник. `advance_clock_to` отматывает назад ТОЛЬКО
    те сроки, которые круг сам назвал в `next_ready_at`. Иначе помощник открыл
    бы и задачу, отложенную бэкоффом на час, — и тесты повторов (задача 2)
    проходили бы вакуумно, проверяя не то, что написано в их имени.

    Половин у срока две, и проверяются обе: `task.run_after` и
    `host_gate.next_allowed_at`. Вторая — не симметрия ради симметрии, она
    измерена: со сторожем только по `run_after` снятие фильтра
    `WHERE next_allowed_at <= moment` из помощника оставляло весь пакет
    зелёным. Цена невидимости конкретная и ближайшая: хост с собственным
    большим `min_interval_ms` (очередь позволяет ему разойтись с дефолтом —
    это рычаг ответа на `RATE_LIMITED`) стоит рядом с обычным, круг называет
    время пробуждения по обычному, а помощник без фильтра открывает заодно и
    дальние ворота. Тест «воркер не ходит к хосту раньше ЕГО интервала»
    (задача 2) на таком помощнике пройдёт, не проверив ничего.
    """
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")

    # Одну из трёх поставленных задач откладываем на час — так выглядит
    # задача, ушедшая в повтор с бэкоффом; остальные ждут только ворот.
    deferred_until = datetime.now(UTC) + timedelta(hours=1)
    deferred_id = (
        await session.execute(select(Task.id).where(Task.status == TaskStatus.READY).limit(1))
    ).scalar_one()
    await session.execute(
        sa.update(Task).where(Task.id == deferred_id).values(run_after=deferred_until)
    )

    # Соседний хост со своим, много большим интервалом: его ворота закрыты на
    # час, и задача за ними ждёт своей очереди честно.
    far_host = "slow-gate.example"
    gate_closed_until = datetime.now(UTC) + timedelta(hours=1)
    session.add(HostGate(host=far_host, next_allowed_at=gate_closed_until, min_interval_ms=600_000))
    await queue.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized=f"https://{far_host}/article",
            host=far_host,
            payload={"url_raw": f"https://{far_host}/article"},
        )
    )
    await session.flush()

    gated = await pipeline.run_once("w1")
    assert gated.claimed == 0, "ворота обоих хостов закрыты — брать нечего"
    assert gated.next_ready_at is not None
    assert gated.next_ready_at < deferred_until, (
        "круг назвал сроком пробуждения бэкофф отложенной задачи, хотя две "
        "другие ждут только ворот хоста"
    )
    assert gated.next_ready_at < gate_closed_until, (
        "круг назвал сроком пробуждения дальние ворота соседнего хоста"
    )

    await advance_clock_to(session, gated.next_ready_at)

    still_deferred = await session.get(Task, deferred_id, populate_existing=True)
    assert still_deferred is not None
    assert still_deferred.run_after == deferred_until, (
        "помощник отмотал срок, которого круг не называл: тест повтора после "
        "такого помощника проверял бы не то, что написано в его имени"
    )
    still_closed = await session.get(HostGate, far_host, populate_existing=True)
    assert still_closed is not None
    assert still_closed.next_allowed_at == gate_closed_until, (
        "помощник открыл ворота, которых круг не называл: тест вежливости к "
        "хосту после такого помощника проверял бы не то, что написано в его имени"
    )
