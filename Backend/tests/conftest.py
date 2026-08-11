from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine

pytest_plugins = ("pytest_asyncio",)


@pytest.fixture(scope="session")
def migrated_database() -> str:
    url = str(get_settings().test_database_url)
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", url)
    command.downgrade(cfg, "base")
    command.upgrade(cfg, "head")
    return url


@pytest_asyncio.fixture
async def session(migrated_database: str) -> AsyncIterator[AsyncSession]:
    engine = make_engine(migrated_database)
    connection = await engine.connect()
    transaction = await connection.begin()
    maker = async_sessionmaker(
        bind=connection,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    )
    async with maker() as s:
        yield s
    await transaction.rollback()
    await connection.close()
    await engine.dispose()
