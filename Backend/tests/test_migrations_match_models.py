"""Сторож против расхождения моделей и миграций.

`alembic revision --autogenerate` на базе, мигрированной на head, обязан
порождать ПУСТУЮ миграцию. Пока это так, две вещи верны одновременно: ни одна
модель не ушла вперёд миграций (или назад), и фильтр
`db/autogenerate.include_object` не отсеивает больше, чем должен.

Тест ставится именно здесь, а не в докстринге фильтра, потому что фильтр
верен ровно до следующего изменения модели: любой, кто добавит колонку и
забудет миграцию, узнает об этом отсюда, а не из прода. Сравнение идёт теми
же опциями, что и настоящая автогенерация (`AUTOGENERATE_OPTIONS`), — тест,
сравнивающий схему по другим правилам, стерёг бы не то.

`compare_metadata` требует синхронное соединение, поэтому вызывается через
`connection.run_sync` поверх обычного async-движка.
"""

import re
from typing import Any

import pytest
import sqlalchemy as sa
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Connection

# Импорт ради побочного эффекта: он регистрирует таблицы КАЖДОЙ модели в
# Base.metadata (см. models/__init__.py). Без него metadata содержала бы
# только то, что успели импортировать соседние тесты, и сравнение оказалось
# бы либо пустым, либо, наоборот, полным ложных «removed table».
import orion_aggregator.models  # noqa: F401
from orion_aggregator.db.autogenerate import AUTOGENERATE_OPTIONS
from orion_aggregator.db.base import Base
from orion_aggregator.db.session import make_engine
from orion_aggregator.domain.outcomes import Outcome

pytestmark = pytest.mark.asyncio


def _schema_diff(connection: Connection) -> list[Any]:
    context = MigrationContext.configure(connection=connection, opts=dict(AUTOGENERATE_OPTIONS))
    return list(compare_metadata(context, Base.metadata))


async def test_autogenerate_at_head_produces_an_empty_migration(migrated_database: str):
    """Пустой diff — единственный допустимый результат на голове миграций."""
    engine = make_engine(migrated_database)
    try:
        async with engine.connect() as connection:
            diff = await connection.run_sync(_schema_diff)
    finally:
        await engine.dispose()

    assert diff == [], (
        "модели и миграции разошлись: `alembic revision --autogenerate` на head "
        f"породил бы непустую миграцию.\nРазличия: {diff}"
    )


_OUTCOME_CHECKS_SQL = sa.text(
    """
    SELECT c.conrelid::regclass::text AS table_name,
           c.conname AS constraint_name,
           pg_get_constraintdef(c.oid) AS definition
    FROM pg_constraint c
    WHERE c.contype = 'c' AND pg_get_constraintdef(c.oid) LIKE '%''unknown_failure''%'
    """
)
"""Все CHECK базы, перечисляющие СЛОВАРЬ ИСХОДОВ. Опознаются по значению,
которое есть в каждом таком списке и не встречается ни в одном другом
(`outcome_group` перечисляет `taken`/`not_material`/…), — то есть по данным, а
не по списку имён, который пришлось бы дописывать руками при каждой новой
колонке и который молчал бы ровно тогда, когда колонку забыли."""

_QUOTED_LITERAL = re.compile(r"'([^']*)'::")
"""Строковые литералы определения CHECK, как их печатает
`pg_get_constraintdef`: `ARRAY['accepted'::character varying, ...]`. Приведение
типа в шаблоне обязательно — без него в улов попадал бы и текст самого
выражения, и сравнение множеств стало бы сравнением с шумом."""


async def test_every_outcome_check_in_the_database_accepts_every_outcome(migrated_database: str):
    """СТОРОЖ НА ВТОРУЮ КОПИЮ СЛОВАРЯ ИСХОДОВ — ту, что живёт в схеме, В ОБЕ
    СТОРОНЫ.

    Автогенерация здесь слепа по построению (`db/autogenerate.py`, следствие
    пункта 2): CHECK, порождённые `sa.Enum(create_constraint=True)`, alembic со
    стороны метаданных не видит вовсе, поэтому «изменено» для них не существует
    как категория, и новый исход не обнаруживается ничем. Миграцию под него
    пишут руками — а руками пишут не всё.

    Измерено этой самой задачей: бриф называл ЧЕТЫРЕ ограничения (`task`,
    `decision`, `fetch`, `publication`), а их ПЯТЬ — пятое, на
    `source_observation.outcome`, завела ревизия 0011 внутри `create_table`, и
    отдельной строкой оно нигде не названо. Пропусти его — и первый же обход,
    закончившийся новым исходом, падал бы `IntegrityError` на записи наблюдения,
    то есть ровно на пути, ради которого исход и заводится.

    ВТОРАЯ СТОРОНА ДОБАВЛЕНА ПОТОМУ, ЧТО ПЕРВОЙ МАЛО. Сверка «каждый исход кода
    принят схемой» ловит код, ушедший вперёд миграций, и молчит на обратном:
    значение, которое схема принимает, а словарь не знает, проходило при зелёной
    сюите — воспроизведено подсаженной опечаткой в списке миграции. Оба
    состояния, которые это означает, одинаково молчаливы. Опечатка (`'timout'`
    рядом с `'timeout'`) не мешает НИЧЕМУ: CHECK, принимающий лишнее, ничего не
    отвергает, и обнаружится она в тот день, когда кто-то станет искать по этому
    значению и не найдёт ни строки. Миграция, ушедшая вперёд кода, — то же самое
    с другой причиной: схема готова к исходу, которого в словаре ещё нет, и до
    появления кода это ровно та же незамеченная разница между двумя копиями
    словаря.

    Сравниваются МНОЖЕСТВА в обе стороны, а не вхождение подстроки: только
    равенство означает «две копии словаря совпадают».
    """
    engine = make_engine(migrated_database)
    try:
        async with engine.connect() as connection:
            rows = (await connection.execute(_OUTCOME_CHECKS_SQL)).all()
    finally:
        await engine.dispose()

    assert rows, "в схеме не нашлось ни одного CHECK со словарём исходов — сторож стережёт пустоту"
    missing = {
        f"{row.table_name}.{row.constraint_name}": sorted(
            outcome.value for outcome in Outcome if f"'{outcome.value}'" not in row.definition
        )
        for row in rows
    }
    assert {key: value for key, value in missing.items() if value} == {}, (
        "схема не принимает исход, который словарь `domain.outcomes.Outcome` уже знает: "
        "запись с ним упадёт IntegrityError на живом пути"
    )
    # ВТОРАЯ СТОРОНА ТОГО ЖЕ РАВЕНСТВА — см. докстринг: значение, которого
    # словарь не знает.
    known = {outcome.value for outcome in Outcome}
    stray = {
        f"{row.table_name}.{row.constraint_name}": sorted(
            set(_QUOTED_LITERAL.findall(row.definition)) - known
        )
        for row in rows
    }
    assert {key: value for key, value in stray.items() if value} == {}, (
        "схема принимает исход, которого нет в словаре `domain.outcomes.Outcome`: "
        "миграция ушла вперёд кода либо в её списке опечатка, и оба состояния "
        "одинаково молчаливы — CHECK, принимающий лишнее, ничего не отвергает"
    )
