"""Фикстуры здоровья источника и базовой линии обхода.

ЧТО ЗДЕСЬ ЗАВОДИТСЯ СВОЁ, А ЧТО БЕРЁТСЯ У КОНВЕЙЕРА. Маршруты HTTP, хранилище,
загрузчик, слепок конфигурации, сам `Pipeline` и источник переиспользуются
ИМПОРТОМ из `tests/pipeline/conftest.py` — тем же приёмом и по той же причине,
что в `tests/worker/conftest.py`: две копии одного набора маршрутов разъедутся
молча, и разъедутся именно тогда, когда фикстуру поправят в одном месте из двух.

СВОИМИ здесь остаются четыре вещи, и каждая вынужденная.

1. **Ворота хоста выключены** (`default_host_interval_ms=0`). Круг выдаёт по
   ОДНОЙ задаче на хост (`DISTINCT ON (t.host)` в `_CLAIM_SQL`), а тесты
   базовой линии считают круги руками — шесть кругов теста
   `test_pages_of_one_crawl_are_findable_by_crawl_id` при боевом интервале
   (2000 мс) обработали бы РОВНО ОДНУ задачу, и «три страницы одного обхода»
   он проверял бы на нуле страниц. Ворота хоста здесь не предмет проверки:
   их держит `tests/pipeline`, где интервал остаётся боевым.
2. **Свой HTTP-клиент**: к общим маршрутам добавлены лента, которую мы
   понимаем наполовину, и хост, до которого не доходит соединение
   (`SOURCE_UNREACHABLE` рождается из `httpx.ConnectError`, а не из кода
   ответа, — маршрутом его не выразить).
3. **Проба смотрит ТОЙ ЖЕ сессией**, что и конвейер, в отличие от пробы
   воркера: сессия тестов savepoint-изолирована и наружу ничего не коммитит,
   поэтому независимое соединение не увидело бы ни одной строки.
4. **Обход ставится ПЛАНИРОВЩИКОМ** (`scheduler.CrawlScheduler`), а не своей
   вставкой в очередь: `crawl_id`, `overdue_s` и адрес точки входа кладёт в
   payload именно он, и вторая копия этого знания в фикстуре разъехалась бы с
   прод-путём молча — то есть наблюдение сверялось бы с самим тестом.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import pytest_asyncio
import sqlalchemy as sa
from pipeline.conftest import (  # noqa: F401 — общие фикстуры конвейера, а не их копия
    _CrashingBlobStore,
    _make_handler,
    _Route,
    _TrackingByteStream,
    advance_clock_to,
    blob_store,
    config_snapshot_id,
    downloader,
    drain,
    http_routes,
    huge_body_stream,
    pipeline,
    pipeline_session_factory,
    queue,
    recorded_requests,
    robots_factory,
    source,
)
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.health import CrawlObservation, SourceHealth
from orion_aggregator.journal import (
    DecisionJournal,
    PipelineStage,
    drop_decision_partitions_older_than,
    ensure_decision_partition,
)
from orion_aggregator.models.source import Source
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.scheduler import CrawlScheduler, ScheduledCrawl

pytestmark = pytest.mark.asyncio

_ATOM = "application/atom+xml; charset=utf-8"

HALF_BROKEN_FEED_URL = "https://a.example/half-broken-feed/"
UNREACHABLE_FEED_URL = "https://unreachable.example/feed/"
_UNREACHABLE_HOST = "unreachable.example"

_STALE_MONTHS = 19
"""На сколько месяцев в прошлое уводятся решения фикстуры возраста. Больше
горизонта хранения журнала (18 месяцев) — иначе ретенции нечего было бы
отцеплять и тест зеленел бы, ничего не проверив. Одно число на партицию и на
метки строк: два литерала разъехались бы молча, и строка не нашла бы себе
партиции."""

MISSING_PAGES_FEED_URL = "https://a.example/missing-pages-feed/"

_MISSING_PAGES_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Листинг цел, страницы исчезли</title>
  <id>https://a.example/missing-pages-feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Первая исчезнувшая</title>
    <link href="https://a.example/blog/gone-one/" rel="alternate"/>
    <id>tag:a.example,2026:gone-one</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
  <entry>
    <title>Вторая исчезнувшая</title>
    <link href="https://a.example/blog/gone-two/" rel="alternate"/>
    <id>tag:a.example,2026:gone-two</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
  <entry>
    <title>Третья исчезнувшая</title>
    <link href="https://a.example/blog/gone-three/" rel="alternate"/>
    <id>tag:a.example,2026:gone-three</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
</feed>
""".encode()
"""Лента, у которой всё в порядке, а все три её страницы отвечают 404 —
маршрутов у них в фикстуре нет, и обработчик отдаёт 404 сам. Это состояние
«источник жив, материал исчез»: обход удался, три СТРАНИЧНЫЕ задачи — нет, и
здоровье обязано это увидеть."""

_HALF_BROKEN_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Лента, которую мы понимаем наполовину</title>
  <id>https://a.example/half-broken-feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Неподдерживаемая схема</title>
    <link href="ftp://a.example/archive.zip" rel="alternate"/>
    <id>tag:a.example,2026:ftp</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
  <entry>
    <title>Первая запись без даты</title>
    <link href="https://a.example/blog/campaign-one/" rel="alternate"/>
    <id>tag:a.example,2026:one</id>
  </entry>
  <entry>
    <title>Вторая запись без даты</title>
    <link href="https://a.example/blog/campaign-two/" rel="alternate"/>
    <id>tag:a.example,2026:two</id>
  </entry>
</feed>
""".encode()
"""Три записи, три разных состояния разбора: ссылка на неподдерживаемой схеме
(`link_not_normalized`) и две записи, у которых даты нет вовсе (`no_date`).
Записи без даты при этом НЕ отбрасываются — счётчик отражает качество разбора,
а не потерю материала."""


# ---------------------------------------------------------------------------
# Настройки и HTTP: общие маршруты плюс два состояния, которых у конвейера нет.
# ---------------------------------------------------------------------------


@pytest.fixture
def settings() -> Settings:
    """Боевые умолчания, кроме ворот хоста — см. пункт 1 докстринга модуля.

    Значения берутся из умолчаний самого `Settings`, а не литералами (тот же
    приём, что в `tests/pipeline/conftest.py`): иначе `.env` разработчика молча
    менял бы смысл всех проверок пакета.
    """
    return get_settings().model_copy(
        update={
            "default_host_interval_ms": 0,
            "max_response_bytes": 4096,
        }
    )


@pytest.fixture
def health_routes(http_routes: dict[str, _Route]) -> dict[str, _Route]:  # noqa: F811
    return {
        **http_routes,
        HALF_BROKEN_FEED_URL: _Route(200, _ATOM, body=_HALF_BROKEN_FEED),
        MISSING_PAGES_FEED_URL: _Route(200, _ATOM, body=_MISSING_PAGES_FEED),
    }


@pytest_asyncio.fixture
async def http_client(
    health_routes: dict[str, _Route],
    recorded_requests: list[httpx.Request],  # noqa: F811
    settings: Settings,
) -> AsyncIterator[httpx.AsyncClient]:
    """Тот же обработчик маршрутов, что у конвейера, плюс хост, до которого не
    доходит соединение.

    `SOURCE_UNREACHABLE` `Downloader` выдаёт по `httpx.ConnectError`, а не по
    коду ответа: маршрутом его выразить нельзя вовсе, а базовая линия обязана
    писаться и по такому обходу — иначе она состоит из одних удачных, то есть
    по построению не может показать деградацию, ради которой заведена.

    `/robots.txt` этого хоста при этом ОТВЕЧАЕТ, и это не поблажка сцене, а
    условие её существования (задача 8). С воротами вежливости в конвейере
    недостижимый `/robots.txt` означает «правил мы не знаем» и вердикт
    `robots_disallowed` ДО запроса — то есть хост, недоступный ЦЕЛИКОМ, до
    загрузчика больше не доходит и исхода `source_unreachable` не даёт вовсе.
    Чтобы сцена по-прежнему проверяла то, ради чего написана — наблюдение
    пишется и по НЕУДАЧНОЙ ЗАГРУЗКЕ, — недоступной остаётся сама лента, а не
    весь хост. Случай «недоступен весь хост» проверяется отдельно, в
    `tests/pipeline/test_robots_gate.py`.
    """
    inner = _make_handler(health_routes, recorded_requests)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == _UNREACHABLE_HOST:
            if request.url.path == "/robots.txt":
                return httpx.Response(
                    200,
                    content=b"User-agent: *\nDisallow:\n",
                    headers={"content-type": "text/plain"},
                )
            raise httpx.ConnectError("симулированный отказ соединения", request=request)
        return inner(request)

    async with make_http_client(settings, transport=httpx.MockTransport(handler)) as client:
        yield client


# ---------------------------------------------------------------------------
# Здоровье само по себе и наблюдения пачкой.
# ---------------------------------------------------------------------------


@pytest.fixture
def health(session: AsyncSession, settings: Settings) -> SourceHealth:
    return SourceHealth(session, settings)


@pytest.fixture
def make_observations(
    health: SourceHealth,
) -> Callable[..., Awaitable[None]]:
    """Пачка наблюдений ПРОД-ПУТЁМ (`SourceHealth.after_crawl`), а не своей
    вставкой: доля неудач пересчитывается внутри него, и фикстура, кладущая
    строки мимо, проверяла бы SQL, которого в проде нет.

    Неудачи идут ПЕРЕД успехами: окно считается по `observed_at DESC, id DESC`,
    а `observed_at` внутри одной транзакции у всех строк одинаков (`now()`
    неподвижен), поэтому порядок в окне задаёт именно `id` — и вытеснение
    старых наблюдений новыми проверяется по-настоящему.
    """

    async def make(observed: Source, *, failures: int, successes: int) -> None:
        for outcome, count in (
            (Outcome.SOURCE_UNREACHABLE, failures),
            (Outcome.ACCEPTED, successes),
        ):
            for _ in range(count):
                await health.after_crawl(
                    CrawlObservation(
                        crawl_id=uuid.uuid4(),
                        source_id=observed.id,
                        task_id=None,
                        outcome=outcome,
                        status_code=None,
                        content_size=None,
                        content_sha256=None,
                        elapsed_ms=None,
                        links_found=None,
                        links_skipped=None,
                        links_passed_gate=None,
                        links_enqueued=None,
                        schedule_lag_s=None,
                        parse_rules_version=observed.parse_rules_version,
                    )
                )

    return make


@pytest.fixture
def make_crawls(health: SourceHealth) -> Callable[..., Awaitable[None]]:
    """Наблюдения ОБХОДАМИ, а не строками: у каждого обхода свой `crawl_id`, и
    неудачный обход оставляет столько строк, сколько было попыток.

    Это и есть форма, которую даёт прод: задача обхода повторяется до
    исчерпания попыток с ТЕМ ЖЕ payload, то есть с тем же `crawl_id`. Фикстура,
    кладущая по строке на обход, проверяла бы данные, которых конвейер не
    производит.
    """

    async def observe(observed: Source, crawl_id: uuid.UUID, outcome: Outcome) -> None:
        await health.after_crawl(
            CrawlObservation(
                crawl_id=crawl_id,
                source_id=observed.id,
                task_id=None,
                outcome=outcome,
                status_code=None,
                content_size=None,
                content_sha256=None,
                elapsed_ms=None,
                links_found=None,
                links_skipped=None,
                links_passed_gate=None,
                links_enqueued=None,
                schedule_lag_s=None,
                parse_rules_version=observed.parse_rules_version,
            )
        )

    async def make(
        observed: Source,
        *,
        successes: int = 0,
        failures: int = 0,
        attempts_per_failure: int = 1,
        retried_successes: int = 0,
    ) -> None:
        for _ in range(successes):
            await observe(observed, uuid.uuid4(), Outcome.ACCEPTED)
        for _ in range(failures):
            crawl_id = uuid.uuid4()
            for _ in range(attempts_per_failure):
                await observe(observed, crawl_id, Outcome.SOURCE_UNREACHABLE)
        for _ in range(retried_successes):
            # Обход, удавшийся с третьего раза: две неудачные попытки и одна
            # удачная — все три под ОДНИМ `crawl_id`, как их пишет конвейер.
            crawl_id = uuid.uuid4()
            await observe(observed, crawl_id, Outcome.TIMEOUT)
            await observe(observed, crawl_id, Outcome.TIMEOUT)
            await observe(observed, crawl_id, Outcome.ACCEPTED)

    return make


# ---------------------------------------------------------------------------
# Обход ставит планировщик — тот же, что в проде.
# ---------------------------------------------------------------------------


@pytest.fixture
def schedule_crawl(
    session: AsyncSession,
    source: Source,  # noqa: F811
    settings: Settings,
    config_snapshot_id: int,  # noqa: F811
) -> Callable[..., Awaitable[ScheduledCrawl]]:
    """Один тик планировщика над единственным источником теста.

    `overdue_s` — на сколько секунд срок обхода отматывается в прошлое ПЕРЕД
    тиком. Момент берётся от часов, а не литералом даты: тест, прибитый к
    календарю, краснеет на исправном коде в первое же следующее число.
    """
    scheduler = CrawlScheduler(
        lambda s: PostgresTaskQueue(s, settings),
        lambda s: DecisionJournal(s, config_snapshot_id),
        settings,
    )

    async def run(*, overdue_s: float = 1.0) -> ScheduledCrawl:
        source.next_crawl_at = datetime.now(UTC) - timedelta(seconds=overdue_s)
        await session.flush()
        crawls = await scheduler.schedule_due(session, now=datetime.now(UTC), limit=16)
        assert len(crawls) == 1, f"планировщик отобрал не один источник, а {len(crawls)}"
        assert crawls[0].task_id is not None, "обход не поставлен: живая задача уже стоит"
        return crawls[0]

    return run


@pytest_asyncio.fixture
async def seeded_crawl(schedule_crawl: Callable[..., Awaitable[ScheduledCrawl]]) -> ScheduledCrawl:
    """Обход штатного источника: лента из трёх записей, все три — новые."""
    return await schedule_crawl()


@pytest_asyncio.fixture
async def half_broken_crawl(
    session: AsyncSession,
    source: Source,  # noqa: F811
    schedule_crawl: Callable[..., Awaitable[ScheduledCrawl]],
) -> ScheduledCrawl:
    """Обход источника, чью ленту мы понимаем наполовину."""
    source.entry_point_url = HALF_BROKEN_FEED_URL
    await session.flush()
    return await schedule_crawl()


@pytest_asyncio.fixture
async def missing_pages_crawl(
    session: AsyncSession,
    source: Source,  # noqa: F811
    schedule_crawl: Callable[..., Awaitable[ScheduledCrawl]],
) -> ScheduledCrawl:
    """Обход источника, чей листинг цел, а страницы отвечают 404."""
    source.entry_point_url = MISSING_PAGES_FEED_URL
    await session.flush()
    return await schedule_crawl()


@pytest_asyncio.fixture
async def unreachable_crawl(
    session: AsyncSession,
    source: Source,  # noqa: F811
    schedule_crawl: Callable[..., Awaitable[ScheduledCrawl]],
) -> ScheduledCrawl:
    """Обход источника, до которого не доходит соединение."""
    source.entry_point_url = UNREACHABLE_FEED_URL
    await session.flush()
    return await schedule_crawl()


@pytest_asyncio.fixture
async def overdue_crawl(
    schedule_crawl: Callable[..., Awaitable[ScheduledCrawl]],
) -> ScheduledCrawl:
    """Обход, опоздавший на два часа: отставание считает СЕРВЕР
    (`EXTRACT(EPOCH FROM (clock_timestamp() - was_due_at))`), и оно обязано
    доехать до наблюдения через payload задачи."""
    return await schedule_crawl(overdue_s=7200)


# ---------------------------------------------------------------------------
# Проба: та же сессия, что у конвейера (см. пункт 3 докстринга модуля).
# ---------------------------------------------------------------------------


_OBSERVATION_COLUMNS = (
    "crawl_id, task_id, outcome, outcome_group, counts_as_failure, status_code, "
    "content_size, content_sha256, elapsed_ms, links_found, links_skipped, "
    "links_passed_gate, links_enqueued, schedule_lag_s, parse_rules_version, observed_at"
)


class _DbProbe:
    """Прямые вопросы к базе — своим SQL, а не через модели и репозитории:
    проба, спрашивающая тем же кодом, которым писали, совпала бы с ним и в
    ошибке."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        result = await self._session.execute(sa.text(sql), params or {})
        return result.scalar_one()

    async def observations(self, source_id: uuid.UUID) -> list[Any]:
        result = await self._session.execute(
            sa.text(
                f"SELECT {_OBSERVATION_COLUMNS} FROM source_observation "
                "WHERE source_id = :source_id ORDER BY id"
            ),
            {"source_id": source_id},
        )
        return list(result.all())

    async def single_observation(self, source_id: uuid.UUID) -> Any:
        rows = await self.observations(source_id)
        assert len(rows) == 1, f"наблюдений не одно, а {len(rows)}"
        return rows[0]

    async def count_observations(self, source_id: uuid.UUID) -> int:
        return int(
            await self._scalar(
                "SELECT count(*) FROM source_observation WHERE source_id = :source_id",
                {"source_id": source_id},
            )
        )

    async def count_fetches(
        self, *, source_id: uuid.UUID | None = None, crawl_id: uuid.UUID | None = None
    ) -> int:
        conditions: list[str] = []
        params: dict[str, Any] = {}
        if source_id is not None:
            conditions.append("source_id = :source_id")
            params["source_id"] = source_id
        if crawl_id is not None:
            conditions.append("crawl_id = :crawl_id")
            params["crawl_id"] = crawl_id
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        return int(await self._scalar(f'SELECT count(*) FROM "fetch"{where}', params))

    async def count_accepted(self, *, crawl_id: uuid.UUID) -> int:
        """Принятые публикации ОДНОГО обхода — через `fetch.crawl_id`, то есть
        через ту самую связь, ради которой колонка и заведена."""
        return int(
            await self._scalar(
                'SELECT count(*) FROM publication p JOIN "fetch" f ON f.id = p.fetch_id '
                "WHERE f.crawl_id = :crawl_id AND p.outcome = 'accepted'",
                {"crawl_id": crawl_id},
            )
        )

    async def count_decisions(self, source_id: uuid.UUID) -> int:
        return int(
            await self._scalar(
                "SELECT count(*) FROM decision WHERE source_id = :source_id",
                {"source_id": source_id},
            )
        )

    async def table_is_not_partitioned(self, name: str) -> bool:
        """Обе половины сразу: таблица существует И она обычная (`relkind='r'`),
        а не партиционированная (`'p'`). Проверка одного лишь отсутствия в
        `pg_partitioned_table` была бы зелёной и для таблицы, которой нет."""
        return bool(
            await self._scalar(
                "SELECT c.relkind = 'r' FROM pg_class c "
                "WHERE c.relname = :name AND c.relnamespace = 'public'::regnamespace",
                {"name": name},
            )
        )

    async def run_decision_retention(self, *, months: int) -> tuple[str, ...]:
        return await drop_decision_partitions_older_than(self._session, months)

    async def month_shifted_by(self, months: int) -> Any:
        """Первое число месяца, отстоящего от текущего на `months`, ПО ЧАСАМ
        БАЗЫ. Календарных литералов в тестах нет намеренно: прибитый к дате
        тест краснеет на исправном коде в следующем месяце."""
        return await self._scalar(
            "SELECT (date_trunc('month', now()) + make_interval(months => :n))::date",
            {"n": months},
        )


@pytest.fixture
def db_probe(session: AsyncSession) -> _DbProbe:
    return _DbProbe(session)


@pytest_asyncio.fixture
async def aged_observations_and_decisions(
    session: AsyncSession,
    source: Source,  # noqa: F811
    health: SourceHealth,
    config_snapshot_id: int,  # noqa: F811
    db_probe: _DbProbe,
) -> None:
    """Наблюдения и решения ОДНОГО ВОЗРАСТА — старше горизонта ретенции
    журнала.

    Решения кладутся в партицию позапрошлогоднего месяца (её приходится
    создать: миграция 0004 завела только две), наблюдения — в свою
    непартиционированную таблицу. Дальше ретенция отцепляет партицию, и разница
    в судьбе двух наборов и есть предмет проверки.
    """
    stale_month = await db_probe.month_shifted_by(-_STALE_MONTHS)
    await ensure_decision_partition(session, stale_month)
    journal = DecisionJournal(session, config_snapshot_id)
    for number in range(3):
        await health.after_crawl(
            CrawlObservation(
                crawl_id=uuid.uuid4(),
                source_id=source.id,
                task_id=None,
                outcome=Outcome.ACCEPTED,
                status_code=200,
                content_size=1024,
                content_sha256="0" * 64,
                elapsed_ms=10,
                links_found=3,
                links_skipped={},
                links_passed_gate=3,
                links_enqueued=3,
                schedule_lag_s=0.0,
                parse_rules_version=source.parse_rules_version,
            )
        )
        await journal.record(
            stage=PipelineStage.COLLECT,
            outcome=Outcome.ACCEPTED,
            reason=f"решение {number} возрастом старше горизонта хранения журнала",
            source_id=source.id,
            url_normalized=f"https://a.example/aged/{number}",
            source_rules_version=1,
        )
    # Метки решений переставляются в старую партицию отдельным оператором:
    # `DecisionJournal.record` — единственная точка записи в журнал, и заводить
    # в ней параметр «а положи-ка в прошлый год» ради теста значило бы завести
    # в прод-коде ход, которым в проде никто не пользуется.
    await session.execute(
        sa.text(
            "WITH moved AS (DELETE FROM decision WHERE source_id = :source_id RETURNING *) "
            "INSERT INTO decision (decided_at, source_id, stage, outcome, outcome_group, "
            "reason, url_raw, url_normalized, config_snapshot_id, source_rules_version, details) "
            # Момент считает БАЗА и берёт его СЕРЕДИНУ месяца, а не границу:
            # граница диапазона партиции чувствительна к часовому поясу сессии
            # (`'2025-01-01'` в DDL и `date` из Python приводятся к timestamptz
            # по-разному), и строка, попавшая ровно в неё, отказывалась
            # размещаться — проверено прогоном.
            "SELECT date_trunc('month', now()) - make_interval(months => :months) "
            "+ interval '10 days', "
            "source_id, stage, outcome, outcome_group, reason, "
            "url_raw, url_normalized, config_snapshot_id, source_rules_version, details "
            "FROM moved"
        ),
        {"source_id": source.id, "months": _STALE_MONTHS},
    )
