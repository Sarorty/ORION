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
    "compare_server_default": True,
    "render_as_batch": False,
    "include_object": include_object,
}
"""Опции сравнения схемы, общие для `migrations/env.py` и теста-сторожа.
Одним словарём, а не повторённые в трёх местах: тест, сравнивающий схему по
другим правилам, чем настоящая автогенерация, стерёг бы не то.

`compare_server_default` — ЛОГИЧЕСКОЕ `True`, А НЕ СВОЯ ФУНКЦИЯ, и это не
предпочтение стиля. Форма с функцией в alembic 1.19.1 на этой схеме ПАДАЕТ:
`autogenerate/compare/server_defaults.py:207` в ветке пользовательской функции
берёт `conn_col_default.arg.text` без проверки типа, а у отражённой колонки
`GENERATED ... AS IDENTITY` умолчание — объект `Identity`, у которого атрибута
`arg` нет вовсе (`AttributeError: 'Identity' object has no attribute 'arg'`).
Соседняя ветка, диалектная, ту же проверку типа делает
(`isinstance(..., (DefaultClause, NoneType))`) — то есть охранник в alembic
есть, просто не на всех путях. Воспроизведено на этом дереве; наших колонок с
`sa.Identity()` шесть, так что путь этот не экзотический.

ЗАЧЕМ СВЕРКА ВКЛЮЧЕНА. Без неё сверка моделей со схемой слепа к ИСТОЧНИКУ
ВРЕМЕНИ: мутация `models/task.py` `server_default=clock_timestamp()` ->
`now()` оставляла сюиту зелёной на 1124 passed (воспроизведено). Колонка не
случайная — `task.run_after`, тот самый источник времени, из-за которого трижды
за ветку отказы списывали на нагрузку, пока не выяснилось, что часы клиента и
сервера расходятся. Разница между двумя функциями ровно та: `now()` —
`transaction_timestamp()`, неподвижный на всю транзакцию, `clock_timestamp()`
идёт внутри неё. Подмена не даёт ни ошибки, ни отказа — она даёт пачку задач,
назначенных на один и тот же момент.

ЧТО ВЫЛЕЗЛО ПРИ ВКЛЮЧЕНИИ И КУДА ДЕЛОСЬ. Ровно два давних расхождения, оба в
`decision` и оба из ревизии 0004: `source_rules_version` и `details` созданы с
серверным умолчанием (`DEFAULT 1`, `DEFAULT '{}'::jsonb`), а модель объявляла
только Python-умолчание `default=`. Списка исключений для них НЕТ, и он не
понадобился: расхождение не спрятано, а УСТРАНЕНО — модель теперь объявляет
`server_default`, которое в схеме и так есть (разбор — у самих колонок в
`models/decision.py`). Миграции для этого не нужно, поведение вставок не
меняется. Это строго лучше именованного списка исключений: список пришлось бы
сторожить от превращения в свалку, а устранённого расхождения не существует.

Расширять `include_object` ради умолчаний нельзя было в любом случае: он
убирает объект из сравнения ЦЕЛИКОМ — вместе с типом, NOT NULL, каскадами и
индексами, — и на этот соблазн написан отдельный сторож
(`tests/test_autogenerate_filter.py`)."""
