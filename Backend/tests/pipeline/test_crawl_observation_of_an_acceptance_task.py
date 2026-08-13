"""Строка наблюдения пишется у задачи, ПРИНАДЛЕЖАЩЕЙ ОБХОДУ, — и только у неё.

ЗАЧЕМ ЭТОТ СТОРОЖ ПОЯВИЛСЯ. Приёмочный прогон этапа 1 ставит задачи обхода
сам, поимённо по членам снимка достижимого подмножества, а не через
планировщик. Пока `Pipeline.enqueue_source` не клал `crawl_id`, такие задачи
обходу не принадлежали, и `source_observation` по ним не писалась вовсе.
Померено модельным прогоном: пятнадцать источников, тридцать четыре взятых
задачи, НОЛЬ строк наблюдения.

Молчаливой эта потеря не была бы, если бы наблюдения читал кто-то громкий. Их
читает покрытие подмножества — третье число приёмочной метрики Р9, — и читает
так: «нет наблюдения в окне → источник не обойден вовсе». То есть отчёт о
приёмке про источник, обойденный трижды, утверждал бы, что до него не дошли,
и выглядел бы при этом полностью заполненным. Разбивка по четырём причинам
молчания вырождалась в одну, и та неверная.

ДВЕ СЦЕНЫ, А НЕ ОДНА, и это существенно. Утверждение «наблюдение есть»
проверяет только половину предмета: код, пишущий наблюдение ВСЕГДА, прошёл бы
его — и тем самым сломал бы другое свойство, ради которого `crawl_id`
необязателен (задача не от обхода — законное состояние, наблюдение к ней
привязать не к чему). Поэтому вторая сцена требует, чтобы без `crawl_id`
наблюдения НЕ было, а здоровье источника при этом писалось.
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import func, select

from orion_aggregator.models.source_observation import SourceObservation

from .conftest import drain

pytestmark = pytest.mark.asyncio


async def _observations(session) -> list[SourceObservation]:
    found = await session.execute(select(SourceObservation))
    return list(found.scalars().all())


async def test_a_task_carrying_a_crawl_id_leaves_an_observation(session, pipeline, source):
    """Путь приёмочного прогона: задача поставлена руками, но с `crawl_id`."""
    crawl_id = uuid.uuid4()
    await pipeline.enqueue_source(source, crawl_id=crawl_id)
    await drain(pipeline, session)

    observations = await _observations(session)
    assert len(observations) == 1, (
        "обход с названным crawl_id обязан оставить ровно одну строку наблюдения: "
        "по ним покрытие подмножества отличает «обойден, но пуст» от «не обойден»"
    )
    assert observations[0].crawl_id == crawl_id
    assert observations[0].source_id == source.id


async def test_a_task_without_a_crawl_id_leaves_no_observation(session, pipeline, source):
    """Обратная половина: задача, не принадлежащая обходу, наблюдения НЕ
    оставляет — иначе `crawl_id` пришлось бы выдумывать там, где обхода нет.

    Здоровье источника при этом пишется наравне со всеми (Р6: по исходу КАЖДОЙ
    задачи), и это видно по продвинутому `last_response_at`: отсутствие
    наблюдения не означает, что задача прошла мимо учёта.
    """
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    assert await _observations(session) == []
    total = await session.execute(select(func.count()).select_from(SourceObservation))
    assert total.scalar_one() == 0
    await session.refresh(source)
    assert source.last_response_at is not None, (
        "здоровье источника обязано писаться и без crawl_id: наблюдения нет, учёта — есть"
    )
