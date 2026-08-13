"""Стадия в строке слоя загрузок — проставленная В МОМЕНТ ЗАПИСИ, а не
восстановленная потом соединением с реестром по адресу точки входа.

Долг этапа 0, измеримый: обе точки записи слоя загрузок — опрос точки входа и
скачивание страницы — зовут ОДИН `_fetch_row`, и до этой задачи строки двух
стадий были неотличимы. Источник, обойдённый 24 раза за сутки, давал +24 в
числитель `refetch_ratio` и +1 в знаменатель: метрика показывала 24 повторных
скачивания там, где ни одна СТРАНИЦА не скачивалась дважды.

Вычислять принадлежность на лету (соединять `fetch` с `sources` по
нормализованной точке входа) отвергнуто: точка входа переезжает — урок §3.5,
из-за него же существует `final_url`, — и после переезда старые строки молча
меняют смысл. Стадия известна в момент записи, там и пишется.

ПРОД-ПУТЬ СТОРОЖИТСЯ ЗДЕСЬ ЦЕЛИКОМ: тесты гоняют настоящий обход через
`Pipeline`, а не подставляют `stage` своей вставкой. Проверка, кладущая строки
мимо конвейера, зеленела бы и при `_fetch_row`, забывшем стадию у одной из двух
точек вызова.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from orion_aggregator.journal import PipelineStage
from orion_aggregator.metrics import refetch_ratio
from orion_aggregator.models.fetch import Fetch

from .conftest import drain

pytestmark = pytest.mark.asyncio

_WIDE_SINCE = datetime(2000, 1, 1, tzinfo=UTC)
_WIDE_UNTIL = datetime(2100, 1, 1, tzinfo=UTC)
"""Окно заведомо шире любого «сейчас» прогона: строки слоя загрузок пишет
конвейер с меткой от часов базы, и привязываться к ним тесту нечем."""

_FEED_NORMALIZED = "https://a.example/feed"
"""Нормализованная точка входа фикстуры `source` (`https://a.example/feed/`):
`normalize_url` снимает завершающий слэш."""

_ARTICLE_NORMALIZED = "https://a.example/blog/campaign-one"


async def _stages(session, url_normalized: str) -> list[PipelineStage]:
    rows = await session.execute(
        select(Fetch.stage).where(Fetch.url_normalized == url_normalized).order_by(Fetch.fetched_at)
    )
    return list(rows.scalars().all())


async def test_entry_point_poll_writes_a_fetch_row_with_the_collect_stage(
    session, pipeline, source
):
    """Обе точки записи слоя загрузок зовут один `_fetch_row`; без стадии,
    проставленной в момент записи, метрика повторных скачиваний остаётся
    ложной, сколько бы колонок мы ни завели."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    assert await _stages(session, _FEED_NORMALIZED) == [PipelineStage.COLLECT]


async def test_page_download_writes_a_fetch_row_with_the_fetch_stage(session, pipeline, source):
    """Задача FETCH_PAGE → строка `fetch` со стадией FETCH. Обе стадии
    проверяются по отдельности: одна общая проверка «стадии разные» зеленела бы
    и при перепутанных местами значениях."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    assert await _stages(session, _ARTICLE_NORMALIZED) == [PipelineStage.FETCH]


async def test_only_two_stages_ever_appear_in_the_download_layer(session, pipeline, source):
    """Область допустимых значений колонки названа в докстринге модели, и здесь
    она проверяется на прод-пути: строк слоя загрузок не порождает ни одна
    другая стадия. Перечисление при этом взято ОБЩЕЕ (`PipelineStage`), чтобы
    не заводить второй словарь стадий, который разойдётся с первым."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    rows = await session.execute(select(Fetch.stage))
    assert set(rows.scalars().all()) == {PipelineStage.COLLECT, PipelineStage.FETCH}


async def test_repeated_entry_point_polls_do_not_look_like_repeated_page_downloads(
    session, pipeline, source
):
    """ТА САМАЯ поломка, ради которой заведена колонка, — на прод-пути и
    численно.

    Два обхода подряд: точка входа опрошена дважды (второй обход не ставит ни
    одной страничной задачи — все три адреса уже разобраны и ворота статей их
    не пускают), страницы скачаны по одному разу. В слое загрузок пять строк по
    четырём адресам.

    Числа различают три реализации: без фильтра по стадии — 5/4 = 1.25 (порог
    1,05 не взят на исправной системе), при фильтре, оставляющем только опросы,
    — 2/1 = 2.0, и только при верном фильтре — 3/3 = 1.0.
    """
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    assert await _stages(session, _FEED_NORMALIZED) == [
        PipelineStage.COLLECT,
        PipelineStage.COLLECT,
    ]
    total = (await session.execute(select(Fetch.id))).scalars().all()
    assert len(total) == 5

    assert await refetch_ratio(session, since=_WIDE_SINCE, until=_WIDE_UNTIL) == 1.0
