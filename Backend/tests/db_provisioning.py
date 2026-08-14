"""Провижининг эфемерных тестовых баз данных: своя база на каждую сессию pytest.

Раньше все прогоны `pytest` делили одну базу на машину
(`get_settings().test_database_url`, сервис `postgres-test` в
`docker-compose.yml`), и фикстура `migrated_database` сносила её схему
(`downgrade(base)` + `upgrade(head)`) при СТАРТЕ каждого прогона. Два
одновременных прогона рвали схему друг у друга посреди работы — отпечаток
был массовый отказ пакета `tests/queue` разом, без `FATAL` в логе PostgreSQL.

Починка: каждая сессия pytest создаёт СВОЮ базу с именем, несущим метку
времени и случайный хвост (`generate_database_name`), мигрирует её на head и
удаляет по завершении (см. `tests/conftest.py`, фикстура `migrated_database`).
При старте сессии заодно подбирается мусор от упавших прогонов
(`collect_garbage`) — по трём условиям сразу, все обязательны вместе.

Функции здесь разбиты на два рода:
  * чистые — построение имени, разбор метки времени, порог «старше шести
    часов», подмена имени базы в DSN. Покрыты `tests/test_db_provisioning.py`;
  * сетевые — создание/удаление базы, подбор мусора. Их поведение доказано не
    юнит-тестом (фикстуру, которая сама создаёт окружение для тестов, обычным
    тестом внутри этого же pytest не проверить), а прогоном: см. отчёт
    `.superpowers/sdd/2026-08-12-этап-1-машинные-источники-и-загрузчик/
    infra-test-db-report.md`.
"""

from __future__ import annotations

import re
import secrets
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit, urlunsplit

import asyncpg

#: Префикс имени эфемерной базы; SQL-шаблон грубого отбора кандидатов в
#: `collect_garbage` — `f"{DATABASE_PREFIX}%"`.
DATABASE_PREFIX = "orion_test_"

#: Порог «старше шести часов» из пункта 3: база, чья метка времени в имени
#: старше этого возраста, — кандидат на удаление (при выполнении ДВУХ других
#: условий, см. `collect_garbage`).
DEFAULT_MAX_AGE = timedelta(hours=6)

_TIMESTAMP_FORMAT = "%Y%m%dt%H%M%S"
_TAIL_BYTES = 4  # secrets.token_hex(4) -> 8 hex-символов случайного хвоста

# Строже, чем SQL-шаблон `orion_test_%` (тем в `collect_garbage` отбираются
# кандидаты дешёвым запросом к pg_database): здесь ещё разбирается метка
# времени, и имя, не совпавшее с этим видом, — не наша эфемерная база, и
# разбирать его как таковую бессмысленно и небезопасно.
_NAME_RE = re.compile(r"^orion_test_(?P<timestamp>\d{8}t\d{6})_(?P<tail>[0-9a-f]{8})$")


def _as_utc(moment: datetime) -> datetime:
    """Приводит `moment` к UTC. Наивный `datetime` считается уже UTC (а не
    локальным временем хоста) — иначе поведение чистой функции зависело бы от
    часового пояса машины, на которой её вызвали."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def generate_database_name(now: datetime | None = None) -> str:
    """Имя новой эфемерной базы: `orion_test_<UTC-метка>_<случайный хвост>`,
    например `orion_test_20260812t173000_ab12cd34`.

    Метка времени — не для человека: по ней `collect_garbage` отличает базу,
    брошенную упавшим прогоном час назад, от базы прогона, который работает
    прямо сейчас. Случайный хвост нужен, чтобы два прогона, стартовавшие в ту
    же секунду, не претендовали на одно и то же имя.
    """
    moment = _as_utc(now if now is not None else datetime.now(UTC))
    stamp = moment.strftime(_TIMESTAMP_FORMAT)
    tail = secrets.token_hex(_TAIL_BYTES)
    return f"{DATABASE_PREFIX}{stamp}_{tail}"


def matches_test_database_pattern(name: str) -> bool:
    """True, если `name` — имя вида, который строит `generate_database_name`."""
    return _NAME_RE.match(name) is not None


def parse_created_at(name: str) -> datetime | None:
    """Метка времени создания (UTC) из имени базы; `None`, если имя не
    подходит под шаблон — в том числе имя чужой базы, заведённой не этим
    механизмом."""
    match = _NAME_RE.match(name)
    if match is None:
        return None
    return datetime.strptime(match.group("timestamp"), _TIMESTAMP_FORMAT).replace(tzinfo=UTC)


def is_stale(name: str, *, now: datetime, max_age: timedelta = DEFAULT_MAX_AGE) -> bool:
    """База — мусор ПО ВОЗРАСТУ ИМЕНИ (строго старше `max_age`; ровно `max_age`
    мусором не считается).

    Это ОДНО из трёх условий подбора мусора (пункт 3 задачи), а не всё
    условие целиком. Перед фактическим `DROP DATABASE` вызывающая сторона
    (`collect_garbage`) обязана ТАКЖЕ проверить, что к базе нет активных
    подключений (`pg_stat_activity`) — это сетевой запрос, чистая функция его
    сделать не может. Оба условия обязательны ВМЕСТЕ: одного возраста имени
    недостаточно, потому что прогон может законно работать дольше шести
    часов (тяжёлая мутационная кампания, отладка с точками останова), и тогда
    его база всё ещё используется, хотя её имя уже "старое". Удалять по
    одному только возрасту — значит рано или поздно снести базу ЖИВОГО
    прогона, то есть заменить исходный дефект (общая база рвёт параллельные
    прогоны) тем же самым дефектом под новой личиной. НЕ упрощай это условие,
    убрав проверку подключений.
    """
    created_at = parse_created_at(name)
    if created_at is None:
        return False
    return (_as_utc(now) - created_at) > max_age


def _replace_database(url: str, database: str) -> str:
    """Меняет имя базы в DSN; схема, хост, порт, пользователь и пароль —
    остаются как есть."""
    parts = urlsplit(url)
    return urlunsplit(parts._replace(path=f"/{database}"))


def build_database_url(base_url: str, database: str) -> str:
    """URL той же схемы, что и `base_url` (`postgresql+asyncpg://` и т.п.), но
    с именем базы `database` — то, что видят SQLAlchemy и alembic."""
    return _replace_database(base_url, database)


def maintenance_url(base_url: str) -> str:
    """URL служебного подключения: тот же сервер, база `postgres`, ГОЛАЯ схема
    `postgresql://` без суффикса `+asyncpg` — `asyncpg.connect` понимает
    только её, суффикс нужен исключительно SQLAlchemy для выбора драйвера.

    Подключение идёт к `postgres`, а не к создаваемой/удаляемой базе, потому
    что `CREATE DATABASE` не исполняется внутри транзакции над самой собой
    (пункт 4 задачи) — нужна СОСЕДНЯЯ, уже существующая база того же сервера.
    """
    parts = urlsplit(_replace_database(base_url, "postgres"))
    bare_scheme = parts.scheme.split("+", 1)[0]
    return urlunsplit(parts._replace(scheme=bare_scheme))


async def create_database(admin_url: str, name: str) -> None:
    """Создаёт базу `name` через служебное подключение к `postgres`.

    `asyncpg`-соединение по умолчанию исполняет каждую команду вне
    обёртывающей транзакции (autocommit), если explicitly не открыть
    `conn.transaction()` — а `CREATE DATABASE` именно этого и требует
    (пункт 4 задачи).
    """
    if not matches_test_database_pattern(name):
        raise ValueError(f"отказ создавать базу с именем вне шаблона эфемерных баз: {name!r}")
    conn = await asyncpg.connect(dsn=admin_url)
    try:
        await conn.execute(f'CREATE DATABASE "{name}"')
    finally:
        await conn.close()


async def drop_database(admin_url: str, name: str) -> None:
    """Удаляет базу `name` c `WITH (FORCE)`: обрывает оставшиеся подключения
    вместо того, чтобы упасть на них (поддерживается с PostgreSQL 13; в
    проекте — 17)."""
    if not matches_test_database_pattern(name):
        raise ValueError(f"отказ удалять базу с именем вне шаблона эфемерных баз: {name!r}")
    conn = await asyncpg.connect(dsn=admin_url)
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await conn.close()


async def collect_garbage(
    admin_url: str,
    *,
    now: datetime | None = None,
    max_age: timedelta = DEFAULT_MAX_AGE,
) -> list[str]:
    """Удаляет базы-мусор от упавших прогонов и возвращает их имена.

    База удаляется, если ВСЕ ТРИ условия верны ОДНОВРЕМЕННО:
      1. имя подходит под шаблон `orion_test_%` (грубый SQL-отбор кандидатов
         ниже) и, строже, под точный вид `generate_database_name`
         (`is_stale`/`parse_created_at` иначе отвечают `False`/`None`);
      2. метка времени в имени старше `max_age` (по умолчанию — шести часов);
      3. к базе нет активных подключений (`pg_stat_activity`).

    Все три условия обязательны ВМЕСТЕ, ни одно по отдельности не
    достаточно. Без метки времени в имени — нельзя отличить чужую базу от
    брошенной. Без проверки подключений — можно снести базу параллельно
    ИДУЩЕГО прогона, который просто работает дольше шести часов: то есть
    заменить исходный дефект (общая база рвёт параллельные прогоны) тем же
    самым дефектом под новой личиной. НЕ упрощай это условие.
    """
    moment = now if now is not None else datetime.now(UTC)
    conn = await asyncpg.connect(dsn=admin_url)
    try:
        rows = await conn.fetch(
            "SELECT datname FROM pg_database WHERE datname LIKE $1", f"{DATABASE_PREFIX}%"
        )
        removed: list[str] = []
        for row in rows:
            name: str = row["datname"]
            if not is_stale(name, now=moment, max_age=max_age):
                continue
            active = await conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = $1", name
            )
            if active:
                continue
            await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            removed.append(name)
        return removed
    finally:
        await conn.close()
