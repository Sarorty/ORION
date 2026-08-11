import pytest
from sqlalchemy import text

pytestmark = pytest.mark.asyncio


async def test_database_is_reachable(session):
    result = await session.execute(text("select 1"))
    assert result.scalar_one() == 1


async def test_alembic_head_is_applied(session):
    result = await session.execute(text("select version_num from alembic_version"))
    assert result.scalar_one()


async def test_a_rollback_inside_a_test_does_not_break_isolation(session):
    """Регрессия: session.rollback() propagates a real ROLLBACK to the connection's
    externally-managed transaction unless the sessionmaker joins it via a savepoint
    (join_transaction_mode="create_savepoint" in conftest.py). Once that real
    transaction is gone, the *next* statement makes the connection auto-begin a
    brand-new real transaction that a later session.commit() actually commits for
    real — and that data survives the fixture's teardown rollback, because the
    fixture is still holding a reference to the now-defunct original transaction.
    Triggering this requires prior activity on the session before rollback() is
    called (a rollback on an untouched session is a no-op that doesn't detach the
    connection's transaction) — reproduced and confirmed against the installed
    SQLAlchemy 2.0.51 before writing this assertion. This test and the one below it
    must run in this order (pytest runs a module's tests top to bottom; no
    randomization plugin is installed)."""
    await session.execute(text("CREATE TABLE leak_probe (id integer)"))
    await session.execute(text("INSERT INTO leak_probe (id) VALUES (1)"))
    await session.rollback()

    await session.execute(text("CREATE TABLE IF NOT EXISTS leak_probe (id integer)"))
    await session.execute(text("INSERT INTO leak_probe (id) VALUES (2)"))
    await session.commit()

    result = await session.execute(text("SELECT count(*) FROM leak_probe"))
    assert result.scalar_one() == 1


async def test_b_a_prior_tests_rollback_then_commit_did_not_leak(session):
    """If test_a's write above escaped the fixture's teardown, leak_probe would
    still exist here, on a fresh connection to the same test database."""
    result = await session.execute(text("SELECT to_regclass('leak_probe')"))
    assert result.scalar_one() is None
