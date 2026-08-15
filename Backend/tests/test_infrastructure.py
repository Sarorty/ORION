import pytest
from sqlalchemy import text

from orion_aggregator.db.session import make_engine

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


async def test_pooled_connection_killed_by_the_server_is_replaced_silently(migrated_database):
    """Соединение, закрытое СО СТОРОНЫ СЕРВЕРА, пул обязан заменить молча.

    Что воспроизводится. Движок из `make_engine` держит настоящий пул
    (`AsyncAdaptedQueuePool`, пять соединений), поэтому соединение переживает
    круг воркера и берётся снова через часы. Всё это время сервер вправе его
    закрыть: перезапуск базы, `docker compose restart`, засыпание хоста,
    обрыв простоявшего соединения фаерволом. Здесь роль всех этих причин
    играет `pg_terminate_backend` — единственный способ оборвать соединение
    ИМЕННО так, как это делает сервер, а не имитацией на стороне клиента.

    Без `pool_pre_ping=True` эта сцена падает `InterfaceError` на первом же
    запросе после убийства — тем самым, который в бою не ловит ни `Worker.run`,
    ни `drain_queue` приёмочного прогона.

    ДВЕ ПРОВЕРКИ, БЕЗ КОТОРЫХ СЦЕНА ЗЕЛЕНА ВАКУУМНО, и обе стоят до главной:

    1. Соединение обязано ВЕРНУТЬСЯ В ПУЛ до убийства (`checkedin() == 1`).
       Убить занятое соединение — проверить обработку ошибки посреди работы,
       а речь совсем о другом: о том, что пул выдаёт уже мёртвое соединение
       следующему желающему.
    2. Убийство обязано СОСТОЯТЬСЯ. Двухаргументный `pg_terminate_backend`
       (PostgreSQL 14+) с ненулевым таймаутом возвращает true, только если
       процесс действительно завершился, а не «сигнал отправлен»; на промахе
       по pid он вернул бы false, и сцена без этой проверки радостно прошла
       бы, ничего не оборвав.

    Смена pid в конце — доказательство того, что соединение именно
    переустановлено, а не выжило каким-то образом.
    """
    engine = make_engine(migrated_database)
    executioner = make_engine(migrated_database)
    try:
        async with engine.connect() as connection:
            victim_pid = (await connection.execute(text("select pg_backend_pid()"))).scalar_one()

        assert engine.pool.checkedin() == 1, (
            "соединение не вернулось в пул до убийства — сцена проверила бы "
            "обрыв посреди работы, а не выдачу мёртвого соединения из пула"
        )

        async with executioner.connect() as killer:
            killed = (
                await killer.execute(
                    text("select pg_terminate_backend(:pid, 5000)"), {"pid": victim_pid}
                )
            ).scalar_one()
        assert killed is True, (
            f"серверный процесс {victim_pid} не завершился за 5 с — рвать было "
            "нечего, и дальше сцена ничего не проверяет"
        )

        async with engine.connect() as connection:
            assert (await connection.execute(text("select 1"))).scalar_one() == 1
            revived_pid = (await connection.execute(text("select pg_backend_pid()"))).scalar_one()
        assert revived_pid != victim_pid, (
            "pid не изменился: пул отдал то же соединение, значит убийство не "
            "дошло до него и переподключения не было"
        )
    finally:
        await engine.dispose()
        await executioner.dispose()
