"""Задача 1 этапа 1: круг обработчика возвращает исход, а не число задач (Р1)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy as sa
from sqlalchemy import select

from orion_aggregator.config import Settings
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

from .conftest import advance_clock_to, drain

pytestmark = pytest.mark.asyncio

_ARTICLE_MARKER = b"<article>"
"""Маркер, по которому отравленное хранилище отказывает: он есть в каждой
статье фикстур `unit42_article_*.html` и отсутствует в ленте
`unit42_feed.xml`. То есть отравлена ровно стадия FETCH_PAGE, а обход ленты
проходит как обычно — иначе первый круг теста не состоялся бы вовсе."""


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
    publications = list((await session.execute(select(Publication))).scalars().all())
    assert len(publications) == 3
    statuses = list((await session.execute(select(Task.status))).scalars().all())
    assert set(statuses) == {TaskStatus.DONE}


async def test_the_drain_helper_refuses_to_release_a_deadline_the_round_did_not_name(
    session, pipeline, source
):
    """СТОРОЖ на тестовый помощник. `advance_clock_to` отматывает назад ТОЛЬКО
    те сроки, которые круг сам назвал в `next_ready_at`. Иначе помощник открыл
    бы и задачу, отложенную бэкоффом на час, — и тесты повторов (задача 2)
    проходили бы вакуумно, проверяя не то, что написано в их имени."""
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
    await session.flush()

    gated = await pipeline.run_once("w1")
    assert gated.claimed == 0
    assert gated.next_ready_at is not None
    assert gated.next_ready_at < deferred_until, (
        "круг назвал сроком пробуждения бэкофф отложенной задачи, хотя две "
        "другие ждут только ворот хоста"
    )

    await advance_clock_to(session, gated.next_ready_at)

    still_deferred = await session.get(Task, deferred_id, populate_existing=True)
    assert still_deferred is not None
    assert still_deferred.run_after == deferred_until, (
        "помощник отмотал срок, которого круг не называл: тест повтора после "
        "такого помощника проверял бы не то, что написано в его имени"
    )
