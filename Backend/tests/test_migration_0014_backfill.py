"""Сторож шага ревизии 0014, работающего С ДАННЫМИ, — засыпки `fetch.stage`.

ЗАЧЕМ ОТДЕЛЬНЫЙ МОДУЛЬ. Фикстура `migrated_database` (`tests/conftest.py`)
создаёт ПУСТУЮ базу и сразу мигрирует её на head: засыпка выполняется над нулём
строк и потому не сторожится ничем. Проверено мутацией — см. отчёт задачи:
подмена условия засыпки на `false` (всё становится `fetch`) оставляет весь
остальной набор зелёным, потому что ни один его тест непустую `fetch` через
миграцию не проводит.

Цена молчания здесь та же, что у 0008, и та же по механике: строка, засыпанная
неверно, снаружи неотличима от правильной — стадия есть, она непустая, она
просто не та. Опрос точки входа, названный страницей, возвращает ровно ту
поломку, ради устранения которой колонка и заводится (числитель
`refetch_ratio`, растущий от расписания обхода).

ПРАВИЛО ЗАСЫПКИ ПРИБЛИЗИТЕЛЬНОЕ, И ЭТО ПРОВЕРЯЕТСЯ НАРАВНЕ С ОСТАЛЬНЫМ. Оно
верно ровно до первого переезда точки входа: после переезда старая строка
листинга опознаётся как страница. Случай стоит здесь отдельным тестом не потому,
что он желателен, а потому, что названное ограничение обязано быть измеримым —
иначе следующий читатель примет его за дефект и «починит» правило, которое
чинить нечем: адреса прежней точки входа в базе не осталось.

ТЕСТЫ СИНХРОННЫЕ, как и в `test_migration_0008_backfill.py`, и по той же
причине: `alembic.command.upgrade` внутри себя делает `asyncio.run`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator, Sequence
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from db_provisioning import (
    build_database_url,
    create_database,
    drop_database,
    generate_database_name,
    maintenance_url,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from orion_aggregator.config import get_settings

_INSERT_SOURCE = text(
    """
    INSERT INTO sources (id, name, home_url, home_url_normalized, type, entry_point_url,
                         crawl_interval_s, pagination_rules, exclusion_rules, request_options,
                         robots_override, parse_rules, parse_rules_version, state,
                         consecutive_failures, failure_ratio, next_crawl_at,
                         created_at, updated_at)
    VALUES (:id, :name, :home, :home_n, 'feed', :entry, 86400, '{}', '{}', '{}',
            false, '{}', 1, 'active', 0, 0.0, clock_timestamp(),
            clock_timestamp(), clock_timestamp())
    """
)

_INSERT_FETCH = text(
    """
    INSERT INTO "fetch" (id, source_id, url_normalized, final_url, status_code,
                         response_headers, outcome, fetched_at)
    VALUES (:id, :sid, :url, :url, 200, '{}', 'accepted', clock_timestamp())
    """
)

_A_FEED = "https://a.example/feed"
_A_PAGE = "https://a.example/blog/campaign-one"
_B_FEED = "https://b.example/feed"
_MOVED_FEED = "https://old.example/feed"


class _Seeded:
    """Идентификаторы посева: строки спрашиваются по id, а не угадываются по
    содержимому."""

    def __init__(self) -> None:
        self.plain_source = uuid.uuid4()
        self.shouting_source = uuid.uuid4()
        self.moved_source = uuid.uuid4()
        self.listing = uuid.uuid4()
        self.page = uuid.uuid4()
        self.shouting_listing = uuid.uuid4()
        self.moved_listing = uuid.uuid4()
        self.url: str = ""


async def _seed(url: str, ids: _Seeded) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                _INSERT_SOURCE,
                {
                    "id": ids.plain_source,
                    "name": "источник-a",
                    "home": "https://a.example/",
                    "home_n": "https://a.example",
                    # Завершающий слэш есть у точки входа и снят у
                    # `url_normalized` — так их и пишет система.
                    "entry": "https://a.example/feed/",
                },
            )
            await conn.execute(
                _INSERT_SOURCE,
                {
                    "id": ids.shouting_source,
                    "name": "источник-b",
                    "home": "https://b.example/",
                    "home_n": "https://b.example",
                    # Регистр и схема как их записал куратор: `normalize_url`
                    # приводит и то и другое, засыпка обязана делать то же.
                    "entry": "HTTP://B.Example/feed/",
                },
            )
            await conn.execute(
                _INSERT_SOURCE,
                {
                    "id": ids.moved_source,
                    "name": "источник-переехавший",
                    "home": "https://new.example/",
                    "home_n": "https://new.example",
                    "entry": "https://new.example/feed/",
                },
            )
            for fetch_id, source_id, address in (
                (ids.listing, ids.plain_source, _A_FEED),
                (ids.page, ids.plain_source, _A_PAGE),
                (ids.shouting_listing, ids.shouting_source, _B_FEED),
                (ids.moved_listing, ids.moved_source, _MOVED_FEED),
            ):
                await conn.execute(
                    _INSERT_FETCH, {"id": fetch_id, "sid": source_id, "url": address}
                )
    finally:
        await engine.dispose()


async def _rows(url: str, sql: str, params: dict[str, Any] | None = None) -> Sequence[Any]:
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            return (await conn.execute(text(sql), params or {})).all()
    finally:
        await engine.dispose()


@pytest.fixture(scope="module")
def seeded_at_0014() -> Iterator[_Seeded]:
    """Своя база, наполненная НА РЕВИЗИИ 0013 и доведённая до head.

    Наполнять надо именно до применения 0014: засыпка работает над строками,
    которые существуют В МОМЕНТ её применения, а обычная фикстура отдаёт базу
    уже на head.
    """
    base_url = str(get_settings().test_database_url)
    admin_url = maintenance_url(base_url)
    name = generate_database_name()
    asyncio.run(create_database(admin_url, name))
    url = build_database_url(base_url, name)
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", url)
    ids = _Seeded()
    ids.url = url
    try:
        command.upgrade(cfg, "0013")
        asyncio.run(_seed(url, ids))
        command.upgrade(cfg, "head")
        yield ids
    finally:
        asyncio.run(drop_database(admin_url, name))


def _stage(ids: _Seeded, fetch_id: uuid.UUID) -> str:
    rows = asyncio.run(_rows(ids.url, 'SELECT stage FROM "fetch" WHERE id = :id', {"id": fetch_id}))
    assert len(rows) == 1, f"строки {fetch_id} в слое загрузок нет"
    return str(rows[0][0])


def test_a_row_matching_an_entry_point_becomes_a_collect_row(seeded_at_0014: _Seeded) -> None:
    """Опрос точки входа — это стадия COLLECT. Без этой засыпки он остался бы
    страницей, а `refetch_ratio` продолжила бы считать расписание обхода
    повторными скачиваниями."""
    assert _stage(seeded_at_0014, seeded_at_0014.listing) == "collect"


def test_a_row_that_is_not_an_entry_point_becomes_a_fetch_row(seeded_at_0014: _Seeded) -> None:
    """Страница — стадия FETCH. Проверяется отдельно от предыдущего: засыпка,
    красящая ВСЁ в `collect`, прошла бы тот тест и обнулила бы метрику
    целиком."""
    assert _stage(seeded_at_0014, seeded_at_0014.page) == "fetch"


def test_the_backfill_compares_addresses_by_scheme_case_and_trailing_slash(
    seeded_at_0014: _Seeded,
) -> None:
    """Точка входа в реестре записана человеком (`HTTP://B.Example/feed/`), а
    `url_normalized` — машиной (`https://b.example/feed`). Сравнение «как есть»
    не нашло бы совпадения ни у одного источника, и засыпка выполнилась бы,
    ничего не покрасив, — то есть шаг молча не сработал бы вовсе."""
    assert _stage(seeded_at_0014, seeded_at_0014.shouting_listing) == "collect"


def test_a_listing_of_a_moved_entry_point_is_taken_for_a_page_and_this_is_named(
    seeded_at_0014: _Seeded,
) -> None:
    """НАЗВАННАЯ ГРАНИЦА ПРАВИЛА, а не дефект. Источник переехал, в реестре
    стоит новый адрес, и старую строку листинга опознать больше нечем: прежнего
    адреса точки входа в базе не осталось (ровно урок §3.5, из-за которого
    существует `fetch.final_url`).

    Направление ошибки выбрано в сторону СТРОЖАЙШЕГО прочтения: лишняя строка в
    числителе `refetch_ratio` даёт ложную тревогу, пропущенная — ложную
    приёмку. Данные до этапа 1 — данные разработки, приёмочных чисел на них
    никто не предъявлял.
    """
    assert _stage(seeded_at_0014, seeded_at_0014.moved_listing) == "fetch"


def test_no_row_survives_the_migration_without_a_stage(seeded_at_0014: _Seeded) -> None:
    """Колонка NOT NULL на НЕПУСТОЙ таблице — тот шаг, который падает, если
    засыпка отработала не полностью. Проверка дешёвая и закрывает весь порядок
    шагов разом."""
    rows = asyncio.run(
        _rows(
            seeded_at_0014.url,
            "SELECT count(*) FILTER (WHERE stage IS NULL), count(*), "
            "  (SELECT bool_and(a.attnotnull) FROM pg_attribute a "
            "   WHERE a.attrelid = 'fetch'::regclass AND a.attname = 'stage') "
            'FROM "fetch"',
        )
    )
    nulls, total, not_null = rows[0]
    assert (nulls, total) == (0, 4)
    assert not_null is True
