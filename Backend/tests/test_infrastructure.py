import pytest
from sqlalchemy import text

pytestmark = pytest.mark.asyncio


async def test_database_is_reachable(session):
    result = await session.execute(text("select 1"))
    assert result.scalar_one() == 1


async def test_alembic_head_is_applied(session):
    result = await session.execute(text("select version_num from alembic_version"))
    assert result.scalar_one()
