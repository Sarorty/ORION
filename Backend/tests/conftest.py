import asyncio
from collections.abc import AsyncIterator, Iterable, Iterator
from typing import Any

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
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine

pytest_plugins = ("pytest_asyncio",)

# ЗДЕСЬ НАМЕРЕННО НЕТ АВТОИСПОЛЬЗУЕМОЙ ФИКСТУРЫ, ВОЗВРАЩАЮЩЕЙ ПОТОЛОК ВРЕМЕНИ.
# Она здесь была и снята по зонду: `finally` такой фикстуры не выполняется, пока
# тело теста не вернуло управление, а по LIFO он идёт ПОСЛЕ teardown обычных
# фикстур (`session`, `migrated_database`) — то есть не спасает ни от зависшего
# тела, ни от зависшего teardown, ровно от того, ради чего заводился. Разбор и
# числа зонда — в `tests/process_alarm.py`; настоящая защита местная, вокруг
# самого разоружающего вызова, а её ПОЛНОТУ по всему дереву сторожит
# `tests/test_process_alarm.py`.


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


# ---------------------------------------------------------------------------
# Пропущенные тесты объявляются ГРОМКО, а не растворяются в точках прогона.
# ---------------------------------------------------------------------------

SKIPS_DECLARED: dict[str, str] = {}
"""Файлы, тестам которых РАЗРЕШЕНО пропускаться, и что именно остаётся
непроверенным, когда они пропускаются. Пуст: до 17.08.2026 здесь была строка
про `tests/bootstrap/test_import_registry.py` — тесты на состав реестра
пропускались, потому что реестр предшественника (`sources.json`, 116 записей)
лежал ВНЕ репозитория, и в CI файла не было. С переносом реестра в
репозиторий (`registry/sources.json`, теперь 372 записи) файл есть всегда, и
пропуск по его отсутствию стал невозможен сам по себе — словарь опустел не
потому, что кто-то разрешил молчать, а потому что причина пропуска исчезла.

ЗАЧЕМ ЭТО ЗАВЕДЕНО. `pytest.skip` — самая тихая форма отказа от проверки:
в `-q` он рисуется точкой, неотличимой от пройденного теста, и итог `1136
passed, 5 skipped` человек читает как «всё зелено». Именно так раньше и
обстояло дело в CI с реестром предшественника: файла там не было, переменной
`ORION_REGISTRY_FILE` в workflow не было, и тесты, стерегущие состав
подмножества, не выполнялись НИ РАЗУ, при этом ни одна строка лога об этом не
говорила.

Пропуск, оправданный чужими данными вне репозитория, был вторая половина
выбора — сделать его невозможным было нельзя честно, пока файл был чужим.
Теперь, когда причина исчезла, лучший выбор — не оставлять пустую строку в
этом словаре «на всякий случай», а убрать её: пустая декларация читается как
факт («сегодня разрешённых пропусков нет»), а не как обещание, которое можно
не глядя продлевать из ревизии в ревизию.

ПРОПУСК, НЕ ОБЪЯВЛЕННЫЙ ЗДЕСЬ, РОНЯЕТ ПРОГОН. Это и есть сторож: `skipif`,
добавленный завтра «временно», не растворится в зелёном итоге, а потребует
строки в этом словаре — то есть названной причины и названной цены."""

_skipped_nodes: list[str] = []


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    if report.skipped:
        _skipped_nodes.append(report.nodeid)


def _undeclared(nodes: Iterable[str]) -> list[str]:
    return sorted({node for node in nodes if node.split("::")[0] not in SKIPS_DECLARED})


def pytest_terminal_summary(terminalreporter: Any) -> None:
    """Блок «что НЕ проверено» — печатается и в `-q`, потому что в `-q` он и
    нужен: там пропуск неотличим от прохода."""
    if not _skipped_nodes:
        return
    terminalreporter.write_sep("=", "ПРОПУЩЕНО — И ВОТ ЧТО ОСТАЛОСЬ НЕПРОВЕРЕННЫМ", red=True)
    by_file: dict[str, int] = {}
    for node in _skipped_nodes:
        by_file[node.split("::")[0]] = by_file.get(node.split("::")[0], 0) + 1
    for path, count in sorted(by_file.items()):
        reason = SKIPS_DECLARED.get(path, "ПРИЧИНА НЕ ОБЪЯВЛЕНА — см. tests/conftest.py")
        terminalreporter.write_line(f"  {path}: пропущено {count} — {reason}")


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Необъявленный пропуск — отказ прогона, а не примечание к нему."""
    undeclared = _undeclared(_skipped_nodes)
    if undeclared:
        print(
            "\nПропуск без объявленной причины: "
            + ", ".join(undeclared)
            + "\nДобавьте файл в `SKIPS_DECLARED` (tests/conftest.py) вместе с тем, "
            "что именно остаётся непроверенным."
        )
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
