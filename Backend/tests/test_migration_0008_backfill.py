"""Сторож шагов ревизии 0008, работающих С ДАННЫМИ, а не со схемой.

ЗАЧЕМ ОТДЕЛЬНЫЙ МОДУЛЬ И ПОЧЕМУ ОБЫЧНАЯ ФИКСТУРА ЗДЕСЬ НЕ ГОДИТСЯ. Фикстура
`migrated_database` (см. `tests/conftest.py`) создаёт ПУСТУЮ базу и сразу
мигрирует её на head. Для схемы этого достаточно, а для миграции данных —
нет: три шага ревизии 0008 (обратная засыпка `task.url_raw`, адрес живым
задачам обхода, свёртка живых дублей) выполняются над нулём строк и потому не
сторожатся ничем. Проверено мутацией: подмена полного выражения засыпки на
`payload ->> 'url_raw'` оставляла всю сюиту зелёной.

Цена дефекта — не сегодняшняя, а завтрашняя, и она молчаливая: «уборка»
выражения проходит весь набор тестов, а на первой же непустой базе исходные
адреса старых строк уезжают по трём признакам сразу (порядок ключей, пустая
строка, значение не-строкового типа) — ровно по тем, на которых две копии
разбора уже однажды разъехались.

Отсюда форма: модуль поднимает СВОЮ базу (`tests/db_provisioning.py` — тот же
механизм, что и у сессионной фикстуры), мигрирует её до 0007, вставляет
строки ВСЕХ проверяемых форм и только потом накатывает 0008. Иначе шаги
миграции нечем накормить: строки обязаны существовать ДО того, как ревизия
применена, а фикстура отдаёт базу уже на head.

ТЕСТЫ ЗДЕСЬ СИНХРОННЫЕ, в отличие от всего остального набора. `alembic
.command.upgrade` — блокирующий вызов, который ВНУТРИ себя делает
`asyncio.run` (см. `migrations/env.py`), и из уже работающего цикла событий он
падает с `RuntimeError: asyncio.run() cannot be called from a running event
loop`. Тот же приём и по той же причине применён в фикстуре
`migrated_database`; запросы к базе идут через `asyncio.run` точечно.

Ожидаемые адреса заданы ЛИТЕРАЛАМИ — не пересчётом выражения из миграции и не
вызовом снятой Python-копии (её больше нет). Тест, сверяющий выражение с
самим собой, зеленеет и тогда, когда оно врёт.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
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

_SEAM = "https://seam.example/article"

_URL_RAW_CASES: list[tuple[str, dict[str, Any], str | None]] = [
    (
        "обход листинга",
        {"entry_point_url": "https://seam.example/feed/"},
        "https://seam.example/feed/",
    ),
    (
        "загрузка страницы",
        {"url_raw": "https://seam.example/article/?utm=1"},
        "https://seam.example/article/?utm=1",
    ),
    # Порядок ключей: `entry_point_url` предпочитается `url_raw`.
    (
        "оба ключа сразу",
        {
            "entry_point_url": "https://seam.example/feed/",
            "url_raw": "https://seam.example/article/",
        },
        "https://seam.example/feed/",
    ),
    # Пустая строка — НЕ адрес: `COALESCE` без `NULLIF` остановился бы на `''`.
    ("пустой url_raw", {"url_raw": ""}, None),
    (
        "пустой entry_point_url поверх непустого url_raw",
        {"entry_point_url": "", "url_raw": "https://seam.example/article/"},
        "https://seam.example/article/",
    ),
    ("пустой payload", {}, None),
    ("явный null", {"entry_point_url": None}, None),
    # Значение не-строкового типа — тоже не адрес: без `jsonb_typeof` оператор
    # `->>` стрингифицирует что угодно, и `0` превращается в текст `'0'`.
    ("нуль вместо адреса", {"url_raw": 0}, None),
    (
        "false вместо адреса поверх непустого url_raw",
        {"entry_point_url": False, "url_raw": "https://seam.example/article/"},
        "https://seam.example/article/",
    ),
    ("пустой список вместо адреса", {"url_raw": []}, None),
]
"""«payload -> ожидаемый исходный адрес» — те же десять случаев, которыми
задача 2 сводила две копии разбора. `None` в ожидании означает «берётся
собственный `url_normalized` строки» (последний член `COALESCE`)."""

_DUPLICATE_URL = "https://dup.example/x"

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

_INSERT_TASK = text(
    """
    INSERT INTO task (id, kind, status, source_id, url_normalized, host, payload,
                      priority, run_after, attempts, created_at, updated_at)
    VALUES (:id, :kind, :status, :sid, :url, NULL, CAST(:payload AS jsonb), 0,
            clock_timestamp(), 0, :created, clock_timestamp())
    """
)


class _Seeded:
    """Идентификаторы посева — чтобы тесты спрашивали строки по id, а не
    угадывали их по содержимому."""

    def __init__(self) -> None:
        self.source = uuid.uuid4()
        self.other_source = uuid.uuid4()
        self.url_raw_cases = [uuid.uuid4() for _ in _URL_RAW_CASES]
        self.duplicates = [uuid.uuid4() for _ in range(3)]
        self.done_duplicate = uuid.uuid4()
        self.addressless_crawls = [uuid.uuid4() for _ in range(2)]
        self.other_crawl = uuid.uuid4()
        self.url: str = ""


def _case_url(number: int) -> str:
    return f"{_SEAM}-{number}"


def _at(day: int) -> dt.datetime:
    return dt.datetime(2026, 8, day, tzinfo=dt.UTC)


async def _seed(url: str, ids: _Seeded) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as conn:
            for source_id, letter in ((ids.source, "a"), (ids.other_source, "b")):
                await conn.execute(
                    _INSERT_SOURCE,
                    {
                        "id": source_id,
                        "name": f"источник-{letter}",
                        "home": f"https://{letter}.example/",
                        "home_n": f"https://{letter}.example",
                        # Точка входа НЕнормализованная намеренно: миграция
                        # обязана положить в `url_normalized` её нормальную
                        # форму — ту же, что кладёт `Pipeline.enqueue_source`.
                        # Адрес «как есть» дал бы ключ, который с ключом
                        # конвейера не совпадёт никогда.
                        "entry": f"HTTP://{letter.upper()}.Example/feed/?utm_source=x",
                    },
                )

            for number, (_, payload, _) in enumerate(_URL_RAW_CASES):
                await conn.execute(
                    _INSERT_TASK,
                    {
                        "id": ids.url_raw_cases[number],
                        "kind": "fetch_page",
                        "status": "ready",
                        "sid": ids.source,
                        "url": _case_url(number),
                        "payload": json.dumps(payload),
                        "created": _at(1),
                    },
                )

            # Живые дубли одного адреса: выжить обязана РАБОТАЮЩАЯ, а не самая
            # ранняя — она позже по `created_at`, поэтому подмена порядка
            # сортировки в миграции этим и ловится.
            for task_id, status, created in zip(
                ids.duplicates, ("ready", "running", "ready"), (_at(1), _at(2), _at(3))
            ):
                await conn.execute(
                    _INSERT_TASK,
                    {
                        "id": task_id,
                        "kind": "fetch_page",
                        "status": status,
                        "sid": ids.source,
                        "url": _DUPLICATE_URL,
                        "payload": "{}",
                        "created": created,
                    },
                )
            # Завершённая задача того же адреса: свёртка её трогать не имеет
            # права — `done` не живой дубль.
            await conn.execute(
                _INSERT_TASK,
                {
                    "id": ids.done_duplicate,
                    "kind": "fetch_page",
                    "status": "done",
                    "sid": ids.source,
                    "url": _DUPLICATE_URL,
                    "payload": "{}",
                    "created": _at(1),
                },
            )

            # Две живые задачи обхода БЕЗ адреса у одного источника: шаг 2
            # миграции даст им ОДИН И ТОТ ЖЕ адрес, и шаг 3 обязан свернуть
            # одну — иначе `CREATE UNIQUE INDEX` шага 4 упадёт.
            for task_id, created in zip(ids.addressless_crawls, (_at(1), _at(2))):
                await conn.execute(
                    _INSERT_TASK,
                    {
                        "id": task_id,
                        "kind": "collect_list",
                        "status": "ready",
                        "sid": ids.source,
                        "url": None,
                        "payload": "{}",
                        "created": created,
                    },
                )
            await conn.execute(
                _INSERT_TASK,
                {
                    "id": ids.other_crawl,
                    "kind": "collect_list",
                    "status": "ready",
                    "sid": ids.other_source,
                    "url": None,
                    "payload": "{}",
                    "created": _at(1),
                },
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
def seeded_at_0008() -> Iterator[_Seeded]:
    """Своя база, наполненная НА РЕВИЗИИ 0007 и потом доведённая до head.

    Модульная область видимости, а не функциональная: посев одинаков для всех
    трёх проверок, а платить за восемь миграций трижды незачем. Уборка — в
    `finally`, как и у сессионной фикстуры: упавший тест не должен оставлять
    за собой базу.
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
        command.upgrade(cfg, "0007")
        asyncio.run(_seed(url, ids))
        command.upgrade(cfg, "head")
        yield ids
    finally:
        asyncio.run(drop_database(admin_url, name))


@pytest.mark.parametrize(
    ("number", "name_of_case"),
    [(number, case[0]) for number, case in enumerate(_URL_RAW_CASES)],
    ids=[case[0] for case in _URL_RAW_CASES],
)
def test_the_backfill_reads_the_raw_address_exactly_as_the_removed_copy_did(
    seeded_at_0008: _Seeded, number: int, name_of_case: str
) -> None:
    """Обратная засыпка `task.url_raw` обязана дать ровно то же, что давала
    снятая копия разбора, — включая трактовку пустой строки и не-строковых
    значений.

    Это не теория: расхождение по этим трём признакам уже было найдено
    прогоном, и цена его — исходные адреса всех строк, доставшихся от этапа 0.
    Строка, засыпанная неверно, снаружи неотличима от правильной: она есть, она
    непустая, она просто не тот адрес.
    """
    _, _, expected = _URL_RAW_CASES[number]
    want = expected if expected is not None else _case_url(number)
    rows = asyncio.run(
        _rows(
            seeded_at_0008.url,
            "SELECT url_raw FROM task WHERE id = :id",
            {"id": seeded_at_0008.url_raw_cases[number]},
        )
    )
    assert [r[0] for r in rows] == [want], (
        f"обратная засыпка на случае «{name_of_case}» прочитала не тот адрес"
    )


def test_the_migration_collapses_live_duplicates_and_leaves_the_settled_ones_alone(
    seeded_at_0008: _Seeded,
) -> None:
    """Свёртка живых дублей — до создания индексов, иначе `CREATE UNIQUE
    INDEX` упал бы на первой же непустой базе.

    Выживает РАБОТАЮЩАЯ задача (а при её отсутствии — самая ранняя): у неё
    может быть запрос в полёте, и хоронить её ради более ранней означало бы
    потерять уже сделанную работу. Остальные уходят в `dead` с названной
    причиной — видимый отказ, а не тихое удаление; адрес при этом не потерян,
    `dead` постановку не блокирует.
    """
    rows = asyncio.run(
        _rows(
            seeded_at_0008.url,
            "SELECT id, status, last_error FROM task WHERE url_normalized = :url",
            {"url": _DUPLICATE_URL},
        )
    )
    by_id = {row[0]: (row[1], row[2]) for row in rows}
    live = sorted(str(i) for i, (status, _) in by_id.items() if status in ("ready", "running"))
    assert live == [str(seeded_at_0008.duplicates[1])], (
        "свёртка живых дублей оставила не работающую задачу"
    )
    assert by_id[seeded_at_0008.done_duplicate][0] == "done", (
        "свёртка тронула завершённую задачу: `done` живым дублем не является"
    )
    collapsed = [by_id[i] for i in seeded_at_0008.duplicates if by_id[i][0] == "dead"]
    assert len(collapsed) == 2
    assert all("Р4" in (error or "") for _, error in collapsed), (
        f"причина свёртки не записана в строку: {collapsed}"
    )


def test_the_migration_gives_live_crawls_the_normalized_address_of_their_entry_point(
    seeded_at_0008: _Seeded,
) -> None:
    """Живая задача обхода без адреса не накрывается уникальностью вовсе (NULL
    в PostgreSQL различны, частичный индекс её не видит), и первая же новая
    задача того же источника встала бы рядом с ней.

    Адрес обязан быть НОРМАЛИЗОВАННЫМ: `Pipeline.enqueue_source` кладёт именно
    его, и адрес «как есть» дал бы ключ, который с ключом конвейера не совпадёт
    никогда — то есть шаг миграции выполнился бы, ничего не починив.
    """
    rows = asyncio.run(
        _rows(
            seeded_at_0008.url,
            "SELECT id, url_normalized, status FROM task WHERE kind = 'collect_list'",
        )
    )
    by_id = {row[0]: (row[1], row[2]) for row in rows}

    for task_id in seeded_at_0008.addressless_crawls:
        assert by_id[task_id][0] == "https://a.example/feed", (
            f"задача обхода {task_id} осталась без нормализованной точки входа: {by_id[task_id]}"
        )
    live = sorted(
        str(i) for i in seeded_at_0008.addressless_crawls if by_id[i][1] in ("ready", "running")
    )
    assert live == [str(seeded_at_0008.addressless_crawls[0])], (
        "две задачи обхода одного источника получили один адрес и обе остались живыми"
    )
    assert by_id[seeded_at_0008.other_crawl] == ("https://b.example/feed", "ready"), (
        "обход другого источника пострадал от свёртки чужих дублей"
    )


def test_both_unique_indexes_exist_after_the_migration_ran_on_a_non_empty_table(
    seeded_at_0008: _Seeded,
) -> None:
    """`CREATE UNIQUE INDEX` на непустой таблице — тот шаг, который падает,
    если предыдущие три отработали не полностью. Проверка дешёвая и закрывает
    весь порядок шагов разом: индексы есть, значит живых дублей не осталось.
    """
    rows = asyncio.run(
        _rows(
            seeded_at_0008.url,
            "SELECT indexname FROM pg_indexes WHERE tablename = 'task' "
            "AND indexname IN ('uq_task_live_collect', 'uq_task_live_fetch') "
            "ORDER BY indexname",
        )
    )
    assert [r[0] for r in rows] == ["uq_task_live_collect", "uq_task_live_fetch"]
