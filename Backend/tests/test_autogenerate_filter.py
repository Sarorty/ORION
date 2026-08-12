"""Сторож для сторожа: что `db/autogenerate.include_object` обязан ПРОПУСКАТЬ.

`tests/test_migrations_match_models.py` — единственная проверка, замечающая
расхождение моделей и миграций: каскады удаления, NOT NULL, уникальность,
индексы. Вся её чувствительность проходит через `include_object`: объект,
который фильтр отсеял, из сравнения исчезает целиком и никакого дрейфа по
нему увидеть уже нельзя.

Отсюда дыра, которую и закрывает этот модуль. Расширь фильтр — и сторож
станет вечно зелёным, не переставая при этом выглядеть работающим:
`include_object`, возвращающий False на всё, оставляет `compare_metadata`
пустой diff при ЛЮБОЙ схеме, и `test_autogenerate_at_head_produces_an_empty_
migration` проходит. Тот же эффект, но точечный, даёт расширение шаблона
партиций до `^decision`: из-под контроля выходит сам журнал решений — ровно
то, что этот фильтр писался защищать.

Проверять здесь надо поэтому не «что фильтр прячет» (это видно по зелёному
diff'у), а «что он ПОКАЗЫВАЕТ»: сторож, неотличимый от заглушки, — не сторож.
Тесты ниже утверждают обе стороны разделения.

Фильтр — чистая функция от `name`/`type_`, без обращения к БД, поэтому тесты
синхронные и не требуют ни соединения, ни мигрированной базы.
"""

import sqlalchemy as sa
from sqlalchemy.schema import SchemaItem

# Импорт ради побочного эффекта: `_type_bound_check_names` считает имена по
# `Base.metadata`, а та полна только после импорта всех модулей моделей.
import orion_aggregator.models  # noqa: F401
from orion_aggregator.db.autogenerate import _type_bound_check_names, include_object


def _visible(name: str, type_: str) -> bool:
    """Виден ли объект автогенерации. `include_object` смотрит только на имя и
    тип, но сам объект передаётся настоящий — таким его отдаёт alembic."""
    obj: SchemaItem = (
        sa.Table(name, sa.MetaData()) if type_ == "table" else sa.CheckConstraint("true", name=name)
    )
    return include_object(obj, name, type_, reflected=True, compare_to=None)


def test_the_filter_hides_decision_partitions():
    """Партиции создаются по календарю, а не по коду: в `Base.metadata` их нет
    и быть не может, поэтому автогенерация без фильтра предлагает их удалить —
    то есть стереть журнал."""
    assert _visible("decision_2026_08", "table") is False
    assert _visible("decision_2027_01", "table") is False


def test_the_filter_shows_the_journal_itself_and_every_other_table():
    """Ни одна настоящая таблица не должна выпасть из сравнения — и в первую
    очередь сам `decision`: шаблон партиций отличается от имени журнала ровно
    суффиксом `_YYYY_MM`, и достаточно расширить его до `^decision`, чтобы
    журнал решений молча вышел из-под контроля вместе со всеми своими
    каскадами."""
    for table in ("decision", "publication", "publication_features", "sources", "fetch"):
        assert _visible(table, "table") is True, table


def test_the_filter_hides_exactly_the_check_constraints_born_of_enums():
    """CHECK, порождённые `sa.Enum(create_constraint=True)`, alembic сравнивает
    асимметрично и репортует как удалённые, хотя они на месте; их — и только
    их — фильтр гасит. Написанный руками CHECK обязан остаться видимым: его
    alembic сравнивает корректно, и настоящий дрейф по нему — настоящий."""
    enum_checks = _type_bound_check_names()
    assert enum_checks, (
        "ни одного type-bound CHECK не нашлось — утверждения ниже стали бы "
        "пустыми; проверь, что модели импортированы и sa.Enum строится с "
        "create_constraint=True"
    )
    for name in sorted(enum_checks):
        assert _visible(name, "check_constraint") is False, name

    assert _visible("ck_publication_manual", "check_constraint") is True
    assert _visible("ck_decision_pipelinestage_handwritten", "check_constraint") is True
