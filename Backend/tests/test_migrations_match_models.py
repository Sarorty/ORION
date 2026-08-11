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

from typing import Any

import pytest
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
