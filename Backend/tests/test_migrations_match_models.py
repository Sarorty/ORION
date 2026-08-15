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
from sqlalchemy.dialects import postgresql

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


_CHECKS_SQL = sa.text(
    """
    SELECT c.conrelid::regclass::text AS table_name,
           c.conname AS constraint_name,
           pg_get_constraintdef(c.oid) AS definition
    FROM pg_constraint c
    JOIN pg_class t ON t.oid = c.conrelid
    JOIN pg_namespace n ON n.oid = t.relnamespace
    WHERE c.contype = 'c'
      AND n.nspname = 'public'
      AND NOT t.relispartition
    """
)
"""ВСЕ CHECK схемы, а не только словарь исходов.

Отбор по `LIKE '%''unknown_failure''%'` видел ШЕСТЬ ограничений из девятнадцати
словарных (замер запросом к `pg_constraint`: всего CHECK в схеме 21, из них не
словарных два — `ck_http_validator_not_empty` и
`ck_sources_robots_override_is_signed`). Тринадцать оставшихся — словари стадий
конвейера, групп исходов, видов сырья, состояний и типов источника, статусов и
видов задачи, происхождения даты публикации, видов недоступности `robots.txt` —
не стерёг никто, при том что все они той же природы: вторая копия словаря,
живущая в схеме, которую автогенерация alembic не видит по построению.

Отбор словарных ограничений среди этих строк идёт по ФОРМЕ определения
(`_dictionary_of`), а не по списку имён: список пришлось бы дописывать руками
при каждой новой колонке, и молчал бы он ровно тогда, когда колонку забыли.

Партиции журнала исключены (`NOT t.relispartition`): они несут копии
родительских CHECK, и счёт по ним зависел бы от того, сколько месяцев прожила
база."""

_QUOTED_LITERAL = re.compile(r"'([^']*)'::")
"""Строковые литералы определения CHECK, как их печатает
`pg_get_constraintdef`: `ARRAY['accepted'::character varying, ...]`. Приведение
типа в шаблоне обязательно — без него в улов попадал бы и текст самого
выражения, и сравнение множеств стало бы сравнением с шумом."""

_METADATA_LITERAL = re.compile(r"'([^']*)'")
"""Те же литералы, но как их печатает SQLAlchemy со стороны моделей:
`decision.stage IN ('queue', 'collect', ...)` — без приведения типа. Два
шаблона, а не один, потому что печатают их два разных компилятора; попытка
обойтись одним молча читала бы половину определений как «литералов нет»."""


def _dictionary_of(definition: str, literals: re.Pattern[str]) -> frozenset[str] | None:
    """Множество значений, которые перечисляет ограничение, либо `None` — «это
    не словарное ограничение».

    СЛОВАРНОЕ ОГРАНИЧЕНИЕ ОПОЗНАЁТСЯ ПО ФОРМЕ: перечисление (`IN (...)` со
    стороны моделей, `= ANY (ARRAY[...])` со стороны базы) плюс хотя бы один
    строковый литерал в нём. Два не словарных CHECK схемы
    (`ck_http_validator_not_empty`, `ck_sources_robots_override_is_signed`)
    отсекаются этим сами: перечисления в них нет вовсе.
    """
    if " IN (" not in definition and " = ANY (" not in definition:
        return None
    found = frozenset(literals.findall(definition))
    return found or None


def _dictionaries_declared_by_the_models() -> dict[str, frozenset[str]]:
    """Словари так, как их объявляют МОДЕЛИ, — ключ `таблица.имя_ограничения`.

    Источник здесь `Base.metadata`, а не рукописная таблица «имя ограничения ->
    класс перечисления»: `sa.Enum(..., create_constraint=True)` строит CHECK из
    самого перечисления, поэтому множество значений в метаданных и есть словарь
    кода, а два ограничения вида недоступности собираются из кортежа
    `models.robots_txt.UNAVAILABLE_KINDS` тем же способом. Новая словарная
    колонка попадает сюда сама, без правки этого теста.
    """
    declared: dict[str, frozenset[str]] = {}
    for table in Base.metadata.tables.values():
        for constraint in table.constraints:
            if not isinstance(constraint, sa.CheckConstraint):
                continue
            definition = str(
                constraint.sqltext.compile(
                    dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
                )
            )
            values = _dictionary_of(definition, _METADATA_LITERAL)
            if values is not None:
                declared[f"{table.name}.{constraint.name}"] = values
    return declared


async def test_every_dictionary_check_in_the_database_matches_the_dictionary_in_the_code(
    migrated_database: str,
):
    """СТОРОЖ НА ВТОРУЮ КОПИЮ КАЖДОГО СЛОВАРЯ, а не только словаря исходов.

    Автогенерация здесь слепа по построению (`db/autogenerate.py`): CHECK,
    порождённые `sa.Enum(create_constraint=True)`, alembic со стороны метаданных
    не видит вовсе, поэтому расхождение схемы со словарём не обнаруживается ни
    пустым диффом соседнего теста, ни чем-либо ещё во всей сюите. Миграцию под
    новое значение пишут руками — а руками пишут не всё.

    ЗАМЕР, ИЗ-ЗА КОТОРОГО СЦЕНА ЗАВЕДЕНА (запросом к `pg_constraint`, ревизия
    0017): словарных CHECK в схеме девятнадцать, сосед снизу отбирал шесть из
    них по `'unknown_failure'`, тринадцать не стерёг никто. Цена у всех
    тринадцати та же, что у шести, и она двусторонняя. Схема, отставшая от кода:
    первая же запись с новым значением падает `IntegrityError` на живом пути —
    например, новый вид сырья ложит разбор всего источника этого типа. Схема,
    ушедшая вперёд кода (или опечатка в списке миграции): CHECK, принимающий
    лишнее, не отвергает ничего и обнаруживается в тот день, когда кто-то станет
    искать по этому значению и не найдёт ни строки.

    ПОЧЕМУ СРАВНЕНИЕ ИДЁТ С МЕТАДАННЫМИ, А НЕ СО СПИСКОМ ПЕРЕЧИСЛЕНИЙ. Словарь
    кода — это не набор классов, который пришлось бы здесь перечислить (и
    забыть при добавлении двенадцатого), а то, что модель объявляет колонке.
    Метаданные строят своё ограничение ИЗ перечисления, поэтому сравнение с ними
    и есть сравнение со словарём кода — но, в отличие от списка имён, оно
    полное: ограничение, которого нет ни с одной стороны, роняет первое же
    утверждение.

    ТРИ УТВЕРЖДЕНИЯ, И КАЖДОЕ ЗАКРЫВАЕТ СВОЮ ДЫРУ: состав ограничений совпадает
    (никто не завёл и не потерял CHECK в одиночку), множества значений совпадают
    В ОБЕ СТОРОНЫ, и каждая словарная колонка моделей действительно накрыта
    ограничением — последнее не даёт обеим сторонам согласованно замолчать,
    если `create_constraint` однажды выключат.
    """
    engine = make_engine(migrated_database)
    try:
        async with engine.connect() as connection:
            rows = (await connection.execute(_CHECKS_SQL)).all()
    finally:
        await engine.dispose()

    in_database: dict[str, frozenset[str]] = {}
    for row in rows:
        values = _dictionary_of(row.definition, _QUOTED_LITERAL)
        if values is not None:
            # `regclass` печатает зарезервированное имя в кавычках (`"fetch"`) —
            # со стороны метаданных таблица зовётся без них.
            table_name = row.table_name.strip('"')
            in_database[f"{table_name}.{row.constraint_name}"] = values

    declared = _dictionaries_declared_by_the_models()
    assert declared, "модели не объявили ни одного словарного CHECK — сторож стережёт пустоту"

    assert set(in_database) == set(declared), (
        "состав словарных ограничений в схеме и в моделях разошёлся.\n"
        f"есть в схеме, нет в моделях: {sorted(set(in_database) - set(declared))}\n"
        f"есть в моделях, нет в схеме: {sorted(set(declared) - set(in_database))}"
    )

    mismatched = {
        name: {
            "схема не принимает": sorted(declared[name] - in_database[name]),
            "словаря не знает": sorted(in_database[name] - declared[name]),
        }
        for name in sorted(set(in_database) & set(declared))
        if in_database[name] != declared[name]
    }
    assert mismatched == {}, (
        "две копии словаря разошлись: схема принимает не то множество значений, которое "
        f"объявляет модель.\n{mismatched}"
    )

    dictionaries_by_table: dict[str, set[frozenset[str]]] = {}
    for name, values in in_database.items():
        dictionaries_by_table.setdefault(name.split(".", 1)[0], set()).add(values)
    uncovered = sorted(
        f"{table.name}.{column.name}"
        for table in Base.metadata.tables.values()
        for column in table.columns
        if isinstance(column.type, sa.Enum)
        and frozenset(column.type.enums) not in dictionaries_by_table.get(table.name, set())
    )
    assert uncovered == [], (
        "словарная колонка модели не накрыта ни одним CHECK схемы: обе копии словаря "
        f"замолчали согласованно, и расхождение станет невидимым.\n{uncovered}"
    )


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

    СЦЕНА ОСТАВЛЕНА РЯДОМ С ОБОБЩЁННОЙ ВЫШЕ, а не свёрнута в неё: там словарь
    кода читается из метаданных, здесь — прямо из `domain.outcomes.Outcome`, то
    есть у двух сторожей разные якоря. Отбор ограничений при этом теперь общий
    (`_CHECKS_SQL`), а «те, что перечисляют исходы» опознаются по тому же
    признаку, что и раньше: значение, которое есть в каждом таком списке и не
    встречается ни в одном другом словаре.
    """
    engine = make_engine(migrated_database)
    try:
        async with engine.connect() as connection:
            everything = (await connection.execute(_CHECKS_SQL)).all()
    finally:
        await engine.dispose()

    rows = [row for row in everything if "'unknown_failure'" in row.definition]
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


_PARTIAL_INDEXES_SQL = sa.text(
    """
    SELECT c.relname AS index_name,
           t.relname AS table_name,
           pg_get_expr(i.indpred, i.indrelid) AS predicate
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    JOIN pg_class t ON t.oid = i.indrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE i.indpred IS NOT NULL
      AND n.nspname = 'public'
      AND NOT t.relispartition
    """
)
"""ВСЕ частичные индексы схемы — по `pg_index.indpred`, а не по списку имён:
список пришлось бы дописывать руками при каждом новом индексе, и молчал бы он
ровно тогда, когда индекс забыли. Партиции журнала исключены (`NOT
t.relispartition`) по той же причине, что и у сторожа словарей: они несут копии
родительских индексов, и счёт по ним зависел бы от того, сколько месяцев
прожила база."""


def _partial_indexes_declared_by_the_models() -> dict[str, tuple[str, str, str]]:
    """Частичные индексы так, как их объявляют МОДЕЛИ: имя -> (таблица,
    предикат, любая колонка этой таблицы).

    Предикат берётся из `Index.dialect_options["postgresql"]["where"]` — из
    того самого места, откуда его берёт `CREATE INDEX`, а не из повторённого в
    тесте текста. Колонка нужна пробе ниже: индекс не бывает бесколоночным, а
    какая именно колонка проиндексирована, на предикат не влияет.
    """
    declared: dict[str, tuple[str, str, str]] = {}
    for table in Base.metadata.tables.values():
        for index in table.indexes:
            where = index.dialect_options["postgresql"].get("where")
            if where is None:
                continue
            assert index.name is not None, f"частичный индекс без имени в таблице {table.name}"
            predicate = str(
                where.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
            )
            declared[index.name] = (table.name, predicate, next(iter(table.columns)).name)
    return declared


async def test_every_partial_index_predicate_in_the_database_matches_the_models(
    migrated_database: str,
):
    """СТОРОЖ НА ПРЕДИКАТ ЧАСТИЧНОГО ИНДЕКСА — ту часть схемы, которую сверка
    моделей с миграциями не сравнивает вовсе.

    ПОДМЕНА ПРЕДМЕТА НАЗВАНА ЗДЕСЬ, А НЕ ОСТАВЛЕНА НА ДОГАДКУ. Настоящая
    автогенерация alembic расхождения по предикату НЕ УВИДИТ и после этой
    сцены: `compare_type` и `compare_server_default` — про колонки,
    `include_object` только отбирает объекты, а компаратора предиката у alembic
    нет ни одного, поэтому `test_autogenerate_at_head_produces_an_empty_migration`
    останется зелёным при разошедшемся условии уникальности. Сторожем
    становится ЭТОТ ТЕСТ, а не настройка автогенерации: решено не писать свой
    компаратор (это работа с проектированием, а не строка в словаре опций), а
    сверять схему с метаданными на стороне сцены — тем же приёмом, что и сосед
    сверху про словарные CHECK. Цена решения названа прямо: сверка живёт в
    сюите, и `alembic revision --autogenerate`, запущенный человеком руками,
    по-прежнему молчит.

    ЧТО ИМЕННО МОЛЧАЛО. Предикат `status IN ('ready','running') AND kind = …` —
    несущая часть Р4: без `kind` строка попадает под ОБА уникальных индекса
    задачи, а назвать в арбитре `ON CONFLICT` можно только один — второй
    сработает исключением и разорвёт транзакцию вызывающего (разбор — в
    докстринге `models/task.py`). Миграция, разошедшаяся с моделью по этому
    условию, до сих пор проходила молча.

    ПОЧЕМУ СРАВНЕНИЕ ИДЁТ ЧЕРЕЗ ПРОБНЫЙ ИНДЕКС, А НЕ ПО ТЕКСТУ. Две стороны
    печатают предикат двумя разными компиляторами: модель говорит `status IN
    ('ready', 'running')`, а `pg_get_expr` — `((status)::text = ANY
    ((ARRAY['ready'::character varying, …])::text[]))`. Сравнение строк
    сравнивало бы принтеры, а не смысл, и «починка» свелась бы к подгонке
    текста. Поэтому предикат модели прогоняется через ТОТ ЖЕ принтер:
    создаётся временная копия таблицы (`WITH NO DATA` — только колонки и типы),
    на ней строится индекс с этим предикатом, и обратно читается тот же
    `pg_get_expr`. Всё это внутри транзакции, которая откатывается: боевых
    таблиц проба не касается.
    """
    engine = make_engine(migrated_database)
    declared = _partial_indexes_declared_by_the_models()
    normalized: dict[str, str] = {}
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                in_database = {
                    row.index_name: row.predicate
                    for row in (await connection.execute(_PARTIAL_INDEXES_SQL)).all()
                }
                for number, name in enumerate(sorted(declared)):
                    table, predicate, column = declared[name]
                    probe = f"probe_partial_{number}"
                    await connection.execute(
                        sa.text(
                            f'CREATE TEMP TABLE {probe} AS SELECT * FROM "{table}" WITH NO DATA'
                        )
                    )
                    await connection.execute(
                        sa.text(
                            f'CREATE INDEX {probe}_ix ON {probe} ("{column}") WHERE {predicate}'
                        )
                    )
                    normalized[name] = (
                        await connection.execute(
                            sa.text(
                                "SELECT pg_get_expr(indpred, indrelid) FROM pg_index "
                                f"WHERE indexrelid = '{probe}_ix'::regclass"
                            )
                        )
                    ).scalar_one()
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()

    assert declared, "модели не объявили ни одного частичного индекса — сторож стережёт пустоту"
    assert set(in_database) == set(declared), (
        "состав частичных индексов в схеме и в моделях разошёлся — и автогенерация этого "
        "не покажет.\n"
        f"есть в схеме, нет в моделях: {sorted(set(in_database) - set(declared))}\n"
        f"есть в моделях, нет в схеме: {sorted(set(declared) - set(in_database))}"
    )

    mismatched = {
        name: {"схема": in_database[name], "модель": normalized[name]}
        for name in sorted(declared)
        if in_database[name] != normalized[name]
    }
    assert mismatched == {}, (
        "предикат частичного индекса в схеме не совпадает с предикатом модели: миграция и "
        f"модель разошлись по условию, которого автогенерация не сравнивает.\n{mismatched}"
    )

    # НЕВАКУУМНОСТЬ ИМЕННО ПО Р4, а не по любому предикату: сцена обязана
    # краснеть от снятого `kind`, и убедиться, что оба индекса вообще попали в
    # сверку, дешевле, чем однажды узнать, что они из неё выпали.
    for name in ("uq_task_live_collect", "uq_task_live_fetch"):
        assert "kind" in in_database.get(name, ""), (
            f"в предикате {name} нет `kind`: строка попадёт под оба уникальных индекса задачи, "
            "и второй разорвёт транзакцию вызывающего на `ON CONFLICT`"
        )
