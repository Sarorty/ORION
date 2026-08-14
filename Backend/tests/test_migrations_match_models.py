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


def _flatten(diff: list[Any]) -> list[Any]:
    """Операции одним списком: `compare_metadata` кладёт часть из них
    поодиночке, часть — группой на таблицу."""
    return [
        operation for group in diff for operation in (group if isinstance(group, list) else [group])
    ]


def _probe_metadata() -> sa.MetaData:
    """Заведомо РАСХОДЯЩАЯСЯ со схемой копия одной колонки: `task.run_after` с
    умолчанием `now()` вместо боевого `clock_timestamp()`.

    Ровно та мутация, которая пережила всю сюиту до включения сверки
    (`db/autogenerate.py`), — и здесь она не мутация, а ПРОБА: боевые модели
    не трогаются, расхождение живёт в отдельной `MetaData`, существующей ровно
    на время этого теста.
    """
    probe = sa.MetaData()
    sa.Table(
        "task",
        probe,
        sa.Column(
            "run_after",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    return probe


def _defaults_reported_with(options: dict[str, Any]) -> Any:
    """Какие расхождения УМОЛЧАНИЙ докладывает автогенерация на пробе, если
    сравнивать названными опциями."""

    def run(connection: Connection) -> set[tuple[Any, Any]]:
        context = MigrationContext.configure(connection=connection, opts=options)
        diff = list(compare_metadata(context, _probe_metadata()))
        return {
            (operation[2], operation[3])
            for operation in _flatten(diff)
            if operation[0] == "modify_default"
        }

    return run


async def test_the_schema_check_is_configured_to_compare_server_defaults(
    migrated_database: str,
) -> None:
    """СТОРОЖ НА ТО, ЧТО СТОРОЖ ВКЛЮЧЁН.

    `compare_server_default` в `AUTOGENERATE_OPTIONS` — ЕДИНСТВЕННОЕ, что
    замечает подмену источника времени: с ним снятым мутация
    `task.run_after` `clock_timestamp()` -> `now()` не ловится НИЧЕМ во всей
    сюите (проверено полной сюитой: `1142 passed` при снятом флаге ПЛЮС
    мутации). Без этого теста флаг снимался одной строкой при `2 passed` в
    этом файле — то есть починку можно было молча откатить, вернув слепоту
    целиком и бесшумно.

    ЧТО ИМЕННО ЗДЕСЬ ПРОВЕРЯЕТСЯ — СЛЕДСТВИЕ, А НЕ ФЛАГ, и разница
    существенна. Утверждение вида
    `AUTOGENERATE_OPTIONS["compare_server_default"] is True` сверяло бы
    объявление с объявлением: оно осталось бы зелёным, если бы alembic
    перестал эту опцию читать, если бы её переименовали в новой версии или
    если бы `include_object` выводил колонку из сравнения раньше, чем до
    умолчаний доходит дело. Поэтому берётся НАСТОЯЩЕЕ сравнение настоящими
    опциями против заведомо расходящейся пробы, и утверждается, что
    расхождение ДОЛОЖЕНО.

    Вторая половина — контроль невакуумности, и она обязательна. Проба, не
    умеющая давать пустой ответ, доказывала бы не работу флага, а собственную
    несломанность: сравнение теми же опциями, но с `compare_server_default`
    снятым, обязано не заметить ничего. Две половины вместе и означают «это
    видно ИМЕННО БЛАГОДАРЯ флагу».

    Боевые модели проба не трогает: расхождение живёт в своей `MetaData`
    (`_probe_metadata`), поэтому тест не может ни отравить `Base.metadata`
    соседям, ни увидеть настоящий дрейф вместо своего.
    """
    engine = make_engine(migrated_database)
    try:
        async with engine.connect() as connection:
            with_flag = await connection.run_sync(
                _defaults_reported_with(dict(AUTOGENERATE_OPTIONS))
            )
            without_flag = await connection.run_sync(
                _defaults_reported_with(
                    {
                        key: value
                        for key, value in AUTOGENERATE_OPTIONS.items()
                        if key != "compare_server_default"
                    }
                )
            )
    finally:
        await engine.dispose()

    assert ("task", "run_after") in with_flag, (
        "сверка схемы не сравнивает серверные умолчания: подмена источника времени "
        "(`clock_timestamp()` -> `now()`) проходит молча, а её не ловит ничто другое "
        "во всей сюите. Проверьте `compare_server_default` в `AUTOGENERATE_OPTIONS`"
    )
    assert without_flag == set(), (
        "контроль невакуумности не сработал: проба докладывает расхождение умолчаний "
        f"и БЕЗ флага ({without_flag}), значит зелёная половина выше доказывает не работу "
        "флага, а что-то другое"
    )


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
