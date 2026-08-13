"""Хранилище валидаторов само по себе — обе линии обороны от пустой строки.

Через конвейер сюда не попасть: `_store_validators` не зовёт `store()` на
ответе без валидаторов вовсе, и это правильно — но ровно поэтому вторая линия
(отказ самого репозитория) и третья (CHECK схемы) остаются недостижимыми, а
недостижимую защиту не сторожит ничто. Измерено: снятие отказа в `store()` не
роняет ни одного теста сюиты. Отсюда прямые вызовы, минующие конвейер.
"""

from __future__ import annotations

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.fetching.downloader import Validators
from orion_aggregator.models.http_validator import HttpValidatorRepository

pytestmark = pytest.mark.asyncio

_URL = "https://a.example/feed"


async def test_storing_a_pair_of_empty_validators_is_refused_outright(session: AsyncSession):
    """Строка без единого валидатора означала бы, что мы отправим ПУСТОЙ
    условный запрос. Отказ — видимый и до похода в базу."""
    repository = HttpValidatorRepository(session)
    with pytest.raises(ValueError, match="пусты оба"):
        await repository.store(
            url_normalized=_URL,
            validators=Validators(None, None),
            source_id=None,
            fetch_id=None,
        )


async def test_the_schema_refuses_the_same_row_written_past_the_repository(
    session: AsyncSession,
):
    """ВТОРАЯ, независимая линия — `ck_http_validator_not_empty`. Проверяется
    вставкой в обход репозитория: инвариант схемы обязан держаться и против
    ремонтного скрипта, и против ручного ввода, а не только против нашего кода.

    Без этой сцены отказ репозитория выше был бы единственной защитой, и её
    снятие не заметил бы никто."""
    with pytest.raises(IntegrityError):
        await session.execute(
            sa.text(
                "INSERT INTO http_validator (url_normalized, etag, last_modified) "
                "VALUES (:url, NULL, NULL)"
            ),
            {"url": _URL},
        )
    await session.rollback()


async def test_one_validator_is_enough(session: AsyncSession):
    """КОНТРОЛЬ НЕВАКУУМНОСТИ обоих отказов выше: строка с ОДНИМ валидатором
    проходит, то есть отказ вызван пустотой пары, а не тем, что запись сюда не
    работает вовсе."""
    repository = HttpValidatorRepository(session)
    await repository.store(
        url_normalized=_URL,
        validators=Validators(etag=None, last_modified="Sat, 01 Aug 2026 09:00:00 GMT"),
        source_id=None,
        fetch_id=None,
    )
    assert await repository.get(_URL) == Validators(
        etag=None, last_modified="Sat, 01 Aug 2026 09:00:00 GMT"
    )


async def test_a_second_write_replaces_the_first(session: AsyncSession):
    """Ключ — адрес, и строка на адрес одна: `ON CONFLICT DO UPDATE`, а не
    вторая строка рядом. Иначе `get()` пришлось бы выбирать между ними."""
    repository = HttpValidatorRepository(session)
    await repository.store(
        url_normalized=_URL,
        validators=Validators(etag='"v1"', last_modified=None),
        source_id=None,
        fetch_id=None,
    )
    await repository.store(
        url_normalized=_URL,
        validators=Validators(etag='"v2"', last_modified=None),
        source_id=None,
        fetch_id=None,
    )
    assert await repository.get(_URL) == Validators(etag='"v2"', last_modified=None)
    rows = await session.execute(sa.text("SELECT count(*) FROM http_validator"))
    assert rows.scalar_one() == 1


async def test_an_unknown_address_has_no_validators(session: AsyncSession):
    """`None` означает БЕЗУСЛОВНЫЙ запрос, и это не то же самое, что
    `Validators(None, None)`: последнего из хранилища не приедет никогда."""
    assert await HttpValidatorRepository(session).get("https://nobody.example/feed") is None
