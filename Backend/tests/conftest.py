import asyncio
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from db_provisioning import (
    build_database_url,
    collect_garbage,
    create_database,
    drop_database,
    generate_database_name,
    maintenance_url,
)
from process_alarm import keeping_the_process_alarm
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine

pytest_plugins = ("pytest_asyncio",)


@pytest.fixture(autouse=True)
def the_process_alarm_outlives_every_test() -> Iterator[None]:
    """Потолок времени сюиты переживает ЛЮБОЙ тест, а не только соседей по
    файлу.

    Опасность здесь процессная, а не файловая: `SIGALRM` один на процесс, и
    любой код, который его перехватит или снимет таймер (`acceptance_run.main`
    делает и то, и другое — разбор в `tests/process_alarm.py`), оставляет
    остаток теста и весь его teardown без потолка. Это ровно та дыра, из-за
    которой 12.08.2026 повисший pytest дорос до 122 ГиБ и уронил машину.

    Защита стояла в одном файле сцен — там, где сегодня единственное место
    вызова `main`. Сцена, заведённая завтра в другом файле, вернула бы дыру
    молча и тем же способом, каким та пришла: снятый потолок виден только по
    времени ЧУЖОГО теста. Здесь она накрывает всю сюиту ПО ПОСТРОЕНИЮ, а не по
    тому, вспомнил ли автор новой сцены вписать фикстуру в сигнатуру.

    Цена — два системных вызова на тест. Возврат ВНУТРИ самих сцен (вокруг
    самого вызова `main`) этой фикстурой не заменяется, а дополняется: там
    потолок обязан ожить СРАЗУ после `main`, потому что утверждения сцены идут
    уже после него и тоже должны идти под потолком. Здесь подбирается то, что
    утекло мимо.
    """
    with keeping_the_process_alarm():
        yield


@pytest.fixture(scope="session")
def migrated_database() -> Iterator[str]:
    """Своя база на КАЖДУЮ сессию pytest, а не одна общая на машину.

    Раньше здесь стояли `downgrade(base)` + `upgrade(head)` на общей базе
    `get_settings().test_database_url` (сервис `postgres-test`, порт 55433) —
    они сносили схему целиком при СТАРТЕ каждого прогона. Два одновременных
    `pytest` рвали схему друг у друга посреди работы: отпечаток — массовый
    отказ пакета `tests/queue` разом, без `FATAL` в логе PostgreSQL, час
    расследования.

    Теперь: подобрать мусор от упавших прогонов (`collect_garbage`), создать
    свежую базу со случайным именем (`generate_database_name`), мигрировать
    её на head (`downgrade` больше не нужен — база и так пустая), отдать URL,
    и УДАЛИТЬ её в конце ВСЕГДА, даже если сюита упала, — через `try/finally`
    вокруг `yield`.

    `command.upgrade` — блокирующий вызов alembic (внутри он сам вызывает
    `asyncio.run` на асинхронный движок, см. `migrations/env.py`), поэтому эта
    фикстура остаётся синхронной; сетевые операции над базами — асинхронные
    (`db_provisioning.py`), мост к ним — `asyncio.run`, тем же приёмом, что
    уже использует сам alembic внутри `command.upgrade`.
    """
    base_url = str(get_settings().test_database_url)
    admin_url = maintenance_url(base_url)
    name = generate_database_name()

    asyncio.run(collect_garbage(admin_url))
    asyncio.run(create_database(admin_url, name))

    url = build_database_url(base_url, name)
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", url)
    try:
        command.upgrade(cfg, "head")
        yield url
    finally:
        asyncio.run(drop_database(admin_url, name))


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
