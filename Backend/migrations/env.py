import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

# Импорт нужен исключительно ради побочного эффекта: он подтягивает КАЖДЫЙ
# модуль моделей (см. models/__init__.py), регистрируя их таблицы в
# Base.metadata. Без этой строки `target_metadata` видит только то, что уже
# было импортировано откуда-то ещё к моменту запуска env.py, и
# `alembic revision --autogenerate` слеп к любой модели, которую никто не
# импортировал первым, — задаче 6 пришлось писать миграцию вручную именно
# из-за этого. НЕ удалять как "неиспользуемый импорт".
import orion_aggregator.models  # noqa: F401
from orion_aggregator.config import get_settings
from orion_aggregator.db.autogenerate import AUTOGENERATE_OPTIONS
from orion_aggregator.db.base import Base

# this is the Alembic Config object, which provides
# access to the values within the .ini file in use.
config = context.config

# Interpret the config file for Python logging.
# This line sets up loggers basically.
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# add your model's MetaData object here
# for 'autogenerate' support
target_metadata = Base.metadata

# The URL is not hardcoded in alembic.ini. Use whatever the caller already set
# programmatically (tests/conftest.py sets it to the test database) and only
# fall back to Settings otherwise.
if not config.get_main_option("sqlalchemy.url"):
    config.set_main_option("sqlalchemy.url", str(get_settings().database_url))


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode.

    This configures the context with just a URL
    and not an Engine, though an Engine is acceptable
    here as well.  By skipping the Engine creation
    we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.

    """
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        # Правила сравнения схемы — одним общим набором на обе ветки, offline
        # и online, и на тест-сторож (см. db/autogenerate.py). Без
        # include_object внутри него автогенерация на голове миграций
        # предлагает удалить партиции журнала решений и тринадцать
        # CHECK-ограничений, которые на самом деле на месте.
        **AUTOGENERATE_OPTIONS,
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        **AUTOGENERATE_OPTIONS,
    )

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """In this scenario we need to create an Engine
    and associate a connection with the context.

    """

    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode."""

    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
