"""Что `alembic revision --autogenerate` обязан не замечать при сравнении
`Base.metadata` с реальной схемой — и почему без этого фильтра автогенерация
на голове миграций предлагала УДАЛИТЬ журнал решений.

Проверено на чистой базе, мигрированной на head (alembic 1.19.1,
PostgreSQL 17): без фильтра `alembic revision --autogenerate` порождал
миграцию, удаляющую две партиции журнала решений (`decision_2026_08` и
`decision_2026_09`) вместе с шестью их индексами и тринадцать
CHECK-ограничений. Причин две, они независимы:

1. **Партиции журнала решений.** `decision_YYYY_MM` создаются миграцией 0004
   и `journal.ensure_decision_partition` по календарю, а не по коду, поэтому
   в `Base.metadata` их нет и быть не может: множество партиций зависит от
   того, сколько месяцев система прожила. Автогенерация видит их как
   «таблицы, которых нет в моделях» и предлагает их удалить — то есть стереть
   сам журнал.
2. **CHECK, порождённые `sa.Enum(create_constraint=True)`.** Все тринадцать
   присутствуют И в БД, И в `Base.metadata` — но сравнение асимметрично.
   Со стороны метаданных alembic сам ИСКЛЮЧАЕТ type-bound ограничения
   (`util.sqla_compat.all_table_check_constraints`: `... if isinstance(ck,
   CheckConstraint) and not _is_type_bound(ck)`), а со стороны БД принимает
   всё, что вернул инспектор. Разность множеств и даёт тринадцать ложных
   «Detected removed check constraint».

Следствие пункта 2, которое стоит знать заранее: изменение НАБОРА значений
enum (новый исход в `domain.outcomes.Outcome`) автогенерацией не
обнаруживается — и не обнаруживалось никогда, ещё до этого фильтра. Alembic
не сравнивает такие ограничения по содержимому: со своей стороны он их не
видит вовсе, поэтому в его глазах существует только «удалено», но никогда
«изменено». Миграцию под новое значение enum по-прежнему пишут руками
(так сделана 0006), а сторожем от рассинхронизации служит отдельная проверка
по `pg_constraint` — она отнесена к этапу 1.

Фильтр живёт в пакете, а не в `migrations/`, потому что у него два
потребителя: `migrations/env.py` (обе ветки, offline и online) и тест-сторож
`tests/test_migrations_match_models.py`, который падает, как только модели и
миграции разошлись. Импортировать `env.py` из теста нельзя — он запускает
миграции прямо на уровне модуля.
"""

from __future__ import annotations

import re
from typing import Any

import sqlalchemy as sa
from sqlalchemy.schema import SchemaItem

from orion_aggregator.db.base import Base

_PARTITION_TABLE = re.compile(r"^decision_\d{4}_\d{2}$")
"""Имена партиций журнала решений — ровно тот шаблон, который порождают
миграция 0004 и `journal.ensure_decision_partition` (`decision_{:%Y_%m}`).
Шаблон, а не список: партиции создаются во время работы системы, и список
устарел бы в первый же новый месяц."""


def _type_bound_check_names() -> frozenset[str]:
    """Имена CHECK-ограничений, которые SQLAlchemy порождает из `sa.Enum`.

    Признак — `_type_bound`, тот же самый, по которому alembic исключает их
    со стороны метаданных (`sqla_compat._is_type_bound`); фильтр повторяет
    ЕГО правило, а не заводит собственный список имён, который пришлось бы
    руками поддерживать при каждой новой enum-колонке. Ограничения,
    написанные руками (`_type_bound` = False), фильтр не трогает: их alembic
    сравнивает корректно, и настоящий дрейф по ним обязан быть виден.

    Считается на каждый вызов, а не кешируется на уровне модуля: набор
    таблиц в `Base.metadata` полон только после того, как импортированы все
    модули моделей (см. `models/__init__.py`), и кеш, снятый до этого
    момента, был бы неполон незаметно.
    """
    return frozenset(
        constraint.name
        for table in Base.metadata.tables.values()
        for constraint in table.constraints
        if isinstance(constraint, sa.CheckConstraint)
        and getattr(constraint, "_type_bound", False)
        # isinstance, а не `is not None`: у безымянного ограничения `name` —
        # не None, а сентинел `_NoneName.NONE_NAME`, и он не строка.
        and isinstance(constraint.name, str)
    )


def include_object(
    obj: SchemaItem,
    name: str | None,
    type_: str,
    reflected: bool,
    compare_to: SchemaItem | None,
) -> bool:
    """Хук `EnvironmentContext.configure.include_object`: False — объект
    исключается из сравнения целиком.

    Дискриминаторы проверены по установленному alembic 1.19.1, а не приняты
    на веру: `autogenerate/compare/tables.py` вызывает фильтр с `type_ ==
    "table"` и отражённым именем таблицы (и оборачивает этим вызовом не
    только `DropTableOp`, но и весь блок сравнения её индексов — поэтому
    отфильтрованная партиция не порождает и `drop_index`), а
    `autogenerate/compare/check_constraints.py` — с `type_ ==
    "check_constraint"` и именем ограничения. Имена в `Base.metadata` уже
    приведены соглашением об именовании (`db/base.py`) к тому же виду, что и
    в БД (`ck_sources_sourcestate`, а не `sourcestate`) — проверено, — так
    что сравнения по имени достаточно.
    """
    is_decision_partition = (
        type_ == "table" and name is not None and _PARTITION_TABLE.match(name) is not None
    )
    is_enum_check = type_ == "check_constraint" and name in _type_bound_check_names()
    return not (is_decision_partition or is_enum_check)


AUTOGENERATE_OPTIONS: dict[str, Any] = {
    "compare_type": True,
    "render_as_batch": False,
    "include_object": include_object,
}
"""Опции сравнения схемы, общие для `migrations/env.py` и теста-сторожа.
Одним словарём, а не повторённые в трёх местах: тест, сравнивающий схему по
другим правилам, чем настоящая автогенерация, стерёг бы не то."""
