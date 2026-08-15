"""Выбор сборщика ТАБЛИЦЕЙ по типу источника — на прод-пути конвейера.

До этой задачи `Pipeline` звал `collect_feed` напрямую, то есть любой источник,
чем бы он ни был, разбирался как лента: карта сайта давала ноль записей и
выглядела пустой, а программный интерфейс — тем же нулём. Ни одной записи в
журнале при этом не появлялось, и «источник замолчал» было неотличимо от «мы
никогда не умели его читать» — ровно та слепота, из-за которой у
предшественника полнота сбора была 21,4%.

Сцены этого модуля идут ПО ПРОД-ПУТИ целиком: обход ставит планировщик (без
него у задачи нет `crawl_id`, и наблюдение за источником не пишется вовсе), а
задачи выполняет `Pipeline.run_once`. Ни один тест не ходит в сеть — транспорт
замощён `httpx.MockTransport` поверх файлов из `tests/fixtures/http/`.
"""

from __future__ import annotations

import gzip
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.journal import DecisionJournal, PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.raw_item import RawItem
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import Pipeline
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskKind
from orion_aggregator.scheduler import CrawlScheduler

from .conftest import _DbProbe, _make_handler, _Route, drain

pytestmark = pytest.mark.asyncio

_XML = "application/xml"
_JSON = "application/json"
_ATOM = "application/atom+xml; charset=utf-8"
_HTML = "text/html; charset=utf-8"

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"

SITEMAP_URL = "https://a.example/sitemap.xml"
SITEMAP_INDEX_URL = "https://a.example/sitemap-index.xml"
NESTED_ONE = "https://a.example/sitemap-posts-1.xml"
NESTED_TWO = "https://a.example/sitemap-posts-2.xml"
LOOP_A = "https://a.example/sitemap-loop-a.xml"
LOOP_B = "https://a.example/sitemap-loop-b.xml"
SELF_MAP = "https://a.example/sitemap-self.xml"
"""Карта, чей единственный элемент — она сама. До потолка глубины дело не
доходит: родительская задача в этот момент ещё `running`, и постановку
отвергает уникальность живой задачи по паре «источник + адрес» (Р4)."""
HUGE_SITEMAP_URL = "https://a.example/sitemap-huge.xml"
API_URL = "https://a.example/v1/articles"
API_ALL_SKIP_URL = "https://a.example/v1/without-links"
LISTING_URL = "https://a.example/listing/"
SKIPPY_FEED_URL = "https://a.example/skippy-feed/"
MISSING_MAP = "https://a.example/sitemap-gone.xml"
"""Вложенная карта, которой НЕТ: маршрута под неё не заведено, и обработчик
отдаёт 404 сам. Задача по ней — окончательно провалившаяся подзадача обхода
(`page_not_found` закрывает задачу с первой попытки), то есть ровно тот случай,
который базовая линия обязана увидеть."""
INDEX_BROKEN_FIRST = "https://a.example/sitemap-index-broken-first.xml"
INDEX_BROKEN_LAST = "https://a.example/sitemap-index-broken-last.xml"
FLAKY_SITEMAP_URL = "https://a.example/sitemap-flaky.xml"
GZIPPED_SITEMAP_URL = "https://a.example/sitemap-gzipped.xml.gz"

URL_CAP = 5
"""Потолок числа адресов за проход В ЭТИХ СЦЕНАХ, а не боевые 50 000.

Боевое значение потребовало бы карты сайта на 60 000 адресов и 50 000 вставок
в очередь на один тест — при потолке 30 секунд на тест из `pyproject.toml` это
не сцена, а зависание. Проверяемое свойство от величины не зависит: остаток,
не ставший задачами, обязан быть ПОСЧИТАН И ЗАПИСАН, а не срезан молча.
Значение при этом не берётся с потолка и здесь: карта ниже несёт ровно
`URL_CAP + 10` адресов, и число 10 в утверждении — разность, а не константа.
"""

HUGE_SITEMAP_URLS = URL_CAP + 10

DECOMPRESSED_CAP = 64
"""Потолок распакованного тела В ЭТИХ СЦЕНАХ. Уменьшен намеренно и до
неправдоподобно малого числа: сцена проверяет не сам потолок (он проверен
юнит-тестом сборщика), а то, что настройки, отданные КОНВЕЙЕРУ, доходят до
сборщика. До починки не доходили — сборщик читал глобальные настройки
процесса, и уменьшенный потолок не действовал вовсе."""

_SKIPPY_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Лента, которую мы понимаем наполовину</title>
  <id>https://a.example/skippy-feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Запись без ссылки вовсе</title>
  </entry>
  <entry>
    <title>Дата словами</title>
    <link href="https://a.example/blog/campaign-one/" rel="alternate"/>
    <id>tag:a.example,2026:worded-date</id>
    <published>вчера вечером</published>
  </entry>
</feed>
""".encode()
"""У первой записи нет НИ `<link>`, НИ `<id>`: feedparser подставляет в
`entry.link` атомный `<id>`, и с ним ветка «ссылки нет вовсе» не исполнялась бы
ни разу (см. `tests/collectors/test_feed.py`). Вторая запись даёт вторую
причину — `date_not_parsed`; двух РАЗНЫХ причин достаточно, чтобы сверка
наблюдения с журналом не сошлась на словаре из одного ключа."""

_API_WITHOUT_LINKS = (
    b'{"data": {"articles": ['
    b'{"attributes": {"title": "\\u041f\\u0435\\u0440\\u0432\\u0430\\u044f"}},'
    b'{"attributes": {"title": "\\u0412\\u0442\\u043e\\u0440\\u0430\\u044f"}}'
    b"]}}"
)
"""Массив НЕПУСТ, но ни у одной записи нет адреса: правила указывают на
`links.self`, которого в ответе нет. Пустой массив и массив, из которого ничего
не извлеклось, — разные состояния, и различает их эта фикстура."""

_API_RULES: dict[str, Any] = {
    "api": {
        "items": "data.articles",
        "url": "links.self",
        "title": "attributes.title",
        "published_at": "attributes.published",
    }
}


def _urlset(locs: list[str]) -> bytes:
    urls = "".join(
        f"<url><loc>{loc}</loc><lastmod>2026-08-01T09:00:00Z</lastmod></url>" for loc in locs
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"{urls}</urlset>"
    ).encode()


def _sitemap_index(locs: list[str]) -> bytes:
    sitemaps = "".join(f"<sitemap><loc>{loc}</loc></sitemap>" for loc in locs)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"{sitemaps}</sitemapindex>"
    ).encode()


# ---------------------------------------------------------------------------
# Настройки и маршруты сцен.
# ---------------------------------------------------------------------------


@pytest.fixture
def settings(settings: Settings) -> Settings:
    """Настройки пакета с уменьшенным потолком числа адресов — см. `URL_CAP`.
    Всё остальное (в том числе боевой интервал ворот хоста и потолок глубины
    вложенных карт) остаётся ровно тем, что стоит у конвейера в проде."""
    return settings.model_copy(
        update={"sitemap_max_urls": URL_CAP, "max_decompressed_bytes": DECOMPRESSED_CAP}
    )


@pytest.fixture
def http_routes(http_routes: dict[str, _Route]) -> dict[str, _Route]:
    """Маршруты пакета плюс карты сайта, программный интерфейс и лента с двумя
    разными пропусками.

    Вложенные карты замощены НАМЕРЕННО, хотя часть сцен до них не доходит:
    незамощённый адрес отдаёт 404, и «мы поставили по нему задачу» стало бы
    неотличимо от «задача была и умерла».
    """
    return {
        **http_routes,
        SITEMAP_URL: _Route(200, _XML, body=(_FIXTURES_DIR / "sitemap_urlset.xml").read_bytes()),
        SITEMAP_INDEX_URL: _Route(200, _XML, body=_sitemap_index([NESTED_ONE, NESTED_TWO])),
        NESTED_ONE: _Route(200, _XML, body=_urlset(["https://a.example/blog/nested-one"])),
        NESTED_TWO: _Route(200, _XML, body=_urlset(["https://a.example/blog/nested-two"])),
        # Две карты, ссылающиеся друг на друга. Буквальную ссылку на саму себя
        # останавливает не потолок глубины, а уникальность живой задачи по паре
        # «источник + адрес» (Р4): родительская задача в этот момент ещё
        # `running`, и `enqueue` возвращает `None`, не дойдя до потолка вовсе.
        # Цикл из двух карт проходит мимо этой защиты — и упирается ровно в
        # потолок, ради которого сцена написана.
        LOOP_A: _Route(200, _XML, body=_sitemap_index([LOOP_B])),
        LOOP_B: _Route(200, _XML, body=_sitemap_index([LOOP_A])),
        # Карта, ссылающаяся БУКВАЛЬНО на саму себя, — единственная сцена, где
        # `enqueue` вложенной карты возвращает `None` на прод-пути.
        SELF_MAP: _Route(200, _XML, body=_sitemap_index([SELF_MAP])),
        HUGE_SITEMAP_URL: _Route(
            200,
            _XML,
            body=_urlset([f"https://a.example/huge/{n}" for n in range(HUGE_SITEMAP_URLS)]),
        ),
        API_URL: _Route(200, _JSON, body=(_FIXTURES_DIR / "api_articles.json").read_bytes()),
        API_ALL_SKIP_URL: _Route(200, _JSON, body=_API_WITHOUT_LINKS),
        LISTING_URL: _Route(200, _HTML, body=b"<html><body>listing</body></html>"),
        SKIPPY_FEED_URL: _Route(200, _ATOM, body=_SKIPPY_FEED),
        # Два индекса из одних и тех же двух карт, различающиеся ТОЛЬКО
        # порядком элементов: приёмочная величина не имеет права от него
        # зависеть, а до починки зависела (см. сцены базовой линии ниже).
        INDEX_BROKEN_FIRST: _Route(200, _XML, body=_sitemap_index([MISSING_MAP, NESTED_ONE])),
        INDEX_BROKEN_LAST: _Route(200, _XML, body=_sitemap_index([NESTED_ONE, MISSING_MAP])),
        # Тело СЖАТО, а тип объявлен `application/xml`: это не выдумка сцены, а
        # частая настройка сервера — и ровно тот случай, ради которого сжатие
        # узнаётся по магии в начале тела, а не по заголовку. Объявленный
        # `application/gzip` до сборщика не доходит вовсе: приёмка содержимого
        # (`fetching.classify`) считает такой тип положительным «это не статья»
        # и закрывает адрес терминальным `not_an_article` ещё до разбора — см.
        # раздел «Круг починки 1» отчёта, находка вынесена отдельно.
        GZIPPED_SITEMAP_URL: _Route(
            200, _XML, body=gzip.compress(_urlset(["https://a.example/blog/gz"]))
        ),
    }


@dataclass
class _FlakySitemap:
    """Карта, отвечающая 503 первые `failures_left` раз и лишь потом отдающая
    тело. Нужна СОСТОЯНИЕМ, которого у `_Route` нет по определению: сцена про
    ПОВТОРЫ ОДНОЙ задачи, а повтор возникает только от разных ответов на
    одинаковые запросы."""

    failures_left: int = 2
    body: bytes = b""

    def respond(self) -> httpx.Response:
        if self.failures_left > 0:
            self.failures_left -= 1
            return httpx.Response(
                503, content=b"unavailable", headers={"content-type": "text/plain"}
            )
        return httpx.Response(200, content=self.body, headers={"content-type": _XML})


@pytest.fixture
def flaky_sitemap() -> _FlakySitemap:
    return _FlakySitemap(body=_urlset(["https://a.example/blog/flaky-one"]))


@pytest_asyncio.fixture
async def http_client(
    flaky_sitemap: _FlakySitemap,
    http_routes: dict[str, _Route],
    recorded_requests: list[httpx.Request],
    settings: Settings,
) -> AsyncIterator[httpx.AsyncClient]:
    """Маршруты пакета плюс один адрес, ответ которого зависит от номера
    запроса. Подменяется клиент, а не маршрут: `_Route` — фиксированная пара
    «код + тело», и повтор задачи на ней не выразить."""
    others = _make_handler(http_routes, [])

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_requests.append(request)
        if str(request.url) == FLAKY_SITEMAP_URL:
            return flaky_sitemap.respond()
        return others(request)

    async with make_http_client(settings, transport=httpx.MockTransport(handler)) as client:
        yield client


# ---------------------------------------------------------------------------
# Источники сцен и запуск обхода прод-путём.
# ---------------------------------------------------------------------------


@pytest.fixture
def make_source(session: AsyncSession) -> Callable[..., Awaitable[Source]]:
    """Источник произвольного типа. `next_crawl_at` — в БУДУЩЕМ: обход
    начинает `start_crawl`, отматывая срок ровно тому источнику, о котором
    сцена, — иначе тик планировщика прихватил бы заодно всех соседей."""

    async def make(
        *,
        name: str,
        source_type: SourceType,
        entry_point_url: str,
        parse_rules: dict[str, Any] | None = None,
        parse_rules_version: int = 1,
    ) -> Source:
        created = Source(
            name=name,
            home_url=f"https://{name}.example/",
            type=source_type,
            entry_point_url=entry_point_url,
            parse_rules=parse_rules if parse_rules is not None else {},
            parse_rules_version=parse_rules_version,
            next_crawl_at=datetime.now(UTC) + timedelta(days=1),
        )
        session.add(created)
        await session.flush()
        return created

    return make


@pytest.fixture
def start_crawl(
    session: AsyncSession, settings: Settings, config_snapshot_id: int
) -> Callable[[Source], Awaitable[uuid.UUID]]:
    """Тик планировщика над одним источником — тот же путь, что в проде.

    Обход ставит ПЛАНИРОВЩИК, а не `Pipeline.enqueue_source`: `crawl_id` кладёт
    в payload именно он, а без `crawl_id` конвейер не пишет строки наблюдения
    вовсе — то есть половина сцен этого модуля проверяла бы данные, которых на
    прод-пути не возникает.
    """
    scheduler = CrawlScheduler(
        lambda s: PostgresTaskQueue(s, settings),
        lambda s: DecisionJournal(s, config_snapshot_id),
    )

    async def run(target: Source) -> uuid.UUID:
        target.next_crawl_at = datetime.now(UTC) - timedelta(seconds=1)
        await session.flush()
        crawls = await scheduler.schedule_due(session, now=datetime.now(UTC), limit=16)
        assert len(crawls) == 1, f"планировщик отобрал не один источник, а {len(crawls)}"
        assert crawls[0].task_id is not None, "обход не поставлен: живая задача уже стоит"
        return crawls[0].crawl_id

    return run


@pytest.fixture
def crawl_once(
    pipeline: Pipeline, start_crawl: Callable[[Source], Awaitable[uuid.UUID]]
) -> Callable[[Source], Awaitable[None]]:
    """Обход источника РОВНО ОДНИМ кругом: задача обхода обработана, а
    порождённые ею страничные задачи — ещё нет.

    Один круг, а не `drain`, там, где сцена смотрит на ПОСЛЕДНЕЕ решение:
    полный слив довёл бы задачу с исходом группы 3-4 до смерти по исчерпании
    попыток, и последней записью в журнале оказалась бы запись о смерти
    (стадия QUEUE, причина «попытки исчерпаны») — то есть утверждение о
    названном отказе сборщика проверяло бы текст очереди.
    """

    async def run(target: Source) -> None:
        await start_crawl(target)
        await pipeline.run_once("w1")

    return run


@pytest_asyncio.fixture
async def sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="sitemap-source", source_type=SourceType.SITEMAP, entry_point_url=SITEMAP_URL
    )


@pytest_asyncio.fixture
async def sitemap_index_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="sitemap-index-source",
        source_type=SourceType.SITEMAP,
        entry_point_url=SITEMAP_INDEX_URL,
    )


@pytest_asyncio.fixture
async def self_referencing_sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="looping-sitemap-source", source_type=SourceType.SITEMAP, entry_point_url=LOOP_A
    )


@pytest_asyncio.fixture
async def self_map_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="self-map-source", source_type=SourceType.SITEMAP, entry_point_url=SELF_MAP
    )


@pytest_asyncio.fixture
async def huge_sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="huge-sitemap-source", source_type=SourceType.SITEMAP, entry_point_url=HUGE_SITEMAP_URL
    )


@pytest_asyncio.fixture
async def listing_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="listing-source", source_type=SourceType.LISTING, entry_point_url=LISTING_URL
    )


@pytest_asyncio.fixture
async def api_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    """Версия правил разбора — СЕМЬ, а не единица: до этой задачи в журнал
    писалась константа 1, и подпись решения версией правил была бы зелёной при
    любой поломке."""
    return await make_source(
        name="api-source",
        source_type=SourceType.API,
        entry_point_url=API_URL,
        parse_rules=_API_RULES,
        parse_rules_version=7,
    )


@pytest_asyncio.fixture
async def api_source_with_broken_rules(make_source: Callable[..., Awaitable[Source]]) -> Source:
    """Правил для типа нет вовсе — самая частая поломка реестра: строку завели,
    правила не заполнили."""
    return await make_source(
        name="broken-api-source", source_type=SourceType.API, entry_point_url=API_URL
    )


@pytest_asyncio.fixture
async def api_source_whose_records_all_skip(
    make_source: Callable[..., Awaitable[Source]],
) -> Source:
    return await make_source(
        name="linkless-api-source",
        source_type=SourceType.API,
        entry_point_url=API_ALL_SKIP_URL,
        parse_rules=_API_RULES,
    )


@pytest_asyncio.fixture
async def flaky_sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="flaky-sitemap-source",
        source_type=SourceType.SITEMAP,
        entry_point_url=FLAKY_SITEMAP_URL,
    )


@pytest_asyncio.fixture
async def gzipped_sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="gzipped-sitemap-source",
        source_type=SourceType.SITEMAP,
        entry_point_url=GZIPPED_SITEMAP_URL,
    )


@pytest_asyncio.fixture
async def half_understood_feed_source(session: AsyncSession, source: Source) -> Source:
    """Тот же источник пакета, переставленный на ленту с двумя РАЗНЫМИ
    пропусками: запись без ссылки и запись с неразбираемой датой."""
    source.entry_point_url = SKIPPY_FEED_URL
    await session.flush()
    return source


# ---------------------------------------------------------------------------
# Пробы.
# ---------------------------------------------------------------------------


async def _decisions(session: AsyncSession) -> list[Decision]:
    found = await session.execute(select(Decision).order_by(Decision.id))
    return list(found.scalars().all())


async def _decisions_at_stage(session: AsyncSession, stage: PipelineStage) -> list[Decision]:
    found = await session.execute(
        select(Decision).where(Decision.stage == stage).order_by(Decision.id)
    )
    return list(found.scalars().all())


async def _tasks_of_kind(session: AsyncSession, kind: TaskKind) -> list[Task]:
    found = await session.execute(
        select(Task)
        .where(Task.kind == kind)
        .order_by(Task.created_at, Task.id)
        .execution_options(populate_existing=True)
    )
    return list(found.scalars().all())


async def _nested_sitemap_tasks(session: AsyncSession, source_id: uuid.UUID) -> list[Task]:
    """Задачи обхода, ПОРОЖДЁННЫЕ разбором карты сайта, — по наличию глубины в
    payload. Задача, поставленная планировщиком, глубины не несёт вовсе, и
    отличать её по статусу было бы неверно: к концу слива она тоже `done`."""
    tasks = await _tasks_of_kind(session, TaskKind.COLLECT_LIST)
    return [t for t in tasks if t.source_id == source_id and "sitemap_depth" in t.payload]


async def _raw_items(session: AsyncSession) -> list[RawItem]:
    found = await session.execute(select(RawItem).order_by(RawItem.id))
    return list(found.scalars().all())


# ---------------------------------------------------------------------------
# Сцены.
# ---------------------------------------------------------------------------


async def test_the_collector_is_chosen_by_source_type_without_conditions_in_the_pipeline(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    sitemap_source: Source,
) -> None:
    """Источник типа SITEMAP собирает адреса картой, а не feedparser'ом.

    Утверждение о ЧИСЛЕ и СОСТАВЕ адресов, а не о том, что их «не ноль»: ноль —
    ровно то, что даёт `feedparser` на карте сайта, и сцена, довольствующаяся
    «не пусто», зеленела бы на любом сборщике, кроме верного.
    """
    await crawl_once(sitemap_source)

    pages = await _tasks_of_kind(session, TaskKind.FETCH_PAGE)
    # Сортировка, а не порядок вставки: `created_at` у строк одной транзакции
    # одинаков (`now()` внутри неё неподвижен), а `id` — случайный UUID, то
    # есть порядок выдачи задач ничего не значит и утверждение о нём было бы
    # утверждением о случайности.
    assert sorted(t.url_normalized or "" for t in pages) == [
        "https://a.example/blog/one",
        "https://a.example/blog/two",
    ]
    # Сырьё помечается видом ПО ТИПУ ИСТОЧНИКА: до этой задачи любая запись
    # ложилась в сырой слой как `feed_entry`, то есть слой сырья врал бы о
    # происхождении каждой записи карты сайта.
    assert {item.kind.value for item in await _raw_items(session)} == {"sitemap_entry"}


async def test_a_source_type_without_a_collector_is_a_named_refusal(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    listing_source: Source,
) -> None:
    await crawl_once(listing_source)

    decisions = await _decisions(session)
    assert decisions[-1].outcome == Outcome.SOURCE_RULES_FAILED
    assert "listing" in decisions[-1].reason


async def test_a_source_type_without_a_collector_does_not_touch_the_network(
    crawl_once: Callable[[Source], Awaitable[None]],
    listing_source: Source,
    recorded_requests: list[Any],
) -> None:
    """Вторая половина того же решения: раз читать нечем, ходить незачем.

    Отказ, записанный ПОСЛЕ загрузки, выглядел бы в журнале так же, а стоил бы
    чужому хосту запроса на каждом обходе каждого нереализованного типа — и
    этого не было бы видно ниоткуда, кроме его логов.
    """
    await crawl_once(listing_source)

    assert [str(r.url) for r in recorded_requests if str(r.url) == LISTING_URL] == []


async def test_a_collection_failure_is_recorded_by_its_own_outcome_not_as_unknown(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    api_source_with_broken_rules: Source,
) -> None:
    """CollectionFailed несёт исход с собой — иначе сломанные правила тратили бы
    бюджет метрики обобщённых исходов."""
    await crawl_once(api_source_with_broken_rules)

    decisions = await _decisions(session)
    assert decisions[-1].outcome == Outcome.SOURCE_RULES_FAILED
    assert all(d.outcome != Outcome.UNKNOWN_FAILURE for d in decisions)


async def test_a_sitemap_index_entry_becomes_a_new_collect_list_task(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    sitemap_index_source: Source,
) -> None:
    """Сторож на стык с задачей 3. Пока уникальность задач держится на одном
    источнике, а не на паре «источник + адрес», родительская задача занимает
    слот источника всё время разбора индекса, и `enqueue` вложенных карт
    возвращает `None` — молча, потому что `None` по контракту очереди значит
    «такая задача уже стоит», а не «ошибка». Индекс карт выглядит как пустой:
    ни задач, ни отказа, ни записи. Утверждение о ЧИСЛЕ задач, а не о том, что
    их «не ноль», — потому что ноль здесь и был бы тем самым молчанием."""
    await crawl_once(sitemap_index_source)

    tasks = await _nested_sitemap_tasks(session, sitemap_index_source.id)
    assert len(tasks) == 2
    assert {t.payload["sitemap_depth"] for t in tasks} == {1}
    assert sorted(t.url_normalized or "" for t in tasks) == [NESTED_ONE, NESTED_TWO]
    # Вложенная карта — не материал: страницей она не становится и в сырой слой
    # не ложится. Иначе индекс карт дал бы столько же «статей», сколько в нём
    # ссылок, и каждая была бы скачана как публикация.
    assert await _tasks_of_kind(session, TaskKind.FETCH_PAGE) == []
    assert await _raw_items(session) == []


async def test_a_nested_map_that_is_already_queued_is_journalled_not_dropped_silently(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    self_map_source: Source,
) -> None:
    """Сторож, заведённый сплошной сверкой этапа 1: у страничного пути запись
    журнала на `enqueue → None` сторожилась, у сестринского пути вложенных карт
    — нет. Мутация «снять запись» оставляла зелёными `tests/pipeline`,
    `tests/collectors` и `tests/bootstrap` разом — 355 и 145 тестов.

    Цена молчания названа в самом `_enqueue_nested_sitemap`: `None` по контракту
    очереди значит «такая задача уже стоит», а не «ошибка», поэтому индекс,
    ссылающийся на уже поставленную карту, выглядел бы в данных как карта БЕЗ
    вложенных карт — то есть как исправно обойдённый источник. Журнал ведётся
    по УВИДЕННЫМ адресам, а не по поставленным задачам.

    Сцена буквальная: карта ссылается сама на себя, родительская задача в этот
    момент ещё `running`, и постановку отвергает уникальность живой задачи по
    паре «источник + адрес» (Р4) — до потолка глубины дело не доходит вовсе.
    """
    await crawl_once(self_map_source)

    # Ни одной порождённой задачи: постановку отверг индекс уникальности.
    assert await _nested_sitemap_tasks(session, self_map_source.id) == []

    gate = [
        decision
        for decision in await _decisions_at_stage(session, PipelineStage.GATE)
        if decision.url_normalized == SELF_MAP
    ]
    assert len(gate) == 1, "отказ постановки вложенной карты не попал в журнал"
    assert gate[0].outcome == Outcome.DUPLICATE_BY_URL
    assert "карт" in gate[0].reason, (
        "причина обязана называть КАРТУ, а не адрес вообще: у страничного пути "
        f"текст свой, и слить их значило бы потерять различение; здесь {gate[0].reason!r}"
    )


async def test_nested_sitemaps_stop_at_the_depth_cap(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    self_referencing_sitemap_source: Source,
    settings: Settings,
) -> None:
    """Карта, ссылающаяся сама на себя, упирается в потолок глубины, а не крутится."""
    await start_crawl(self_referencing_sitemap_source)
    await drain(pipeline, session)

    tasks = await _nested_sitemap_tasks(session, self_referencing_sitemap_source.id)
    assert len(tasks) == settings.sitemap_max_depth
    assert {t.payload["sitemap_depth"] for t in tasks} == set(
        range(1, settings.sitemap_max_depth + 1)
    )
    last = (await _decisions_at_stage(session, PipelineStage.COLLECT))[-1]
    assert str(settings.sitemap_max_depth) in last.reason
    assert "глубин" in last.reason


async def test_the_url_cap_is_applied_by_the_pipeline_and_recorded(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    huge_sitemap_source: Source,
    db_probe: _DbProbe,
) -> None:
    """Поломкой предшественника был не срез [:200], а его невидимость."""
    await crawl_once(huge_sitemap_source)

    assert len(await _tasks_of_kind(session, TaskKind.FETCH_PAGE)) == URL_CAP
    decision = (await _decisions_at_stage(session, PipelineStage.COLLECT))[-1]
    assert decision.details["skipped_by_reason"]["over_url_cap"] == HUGE_SITEMAP_URLS - URL_CAP
    # Остаток виден и в базовой линии источника: этап 8 сравнивает обходы по
    # СОСТАВУ причин, и потолок обязан быть среди них, а не только в журнале.
    observation = await db_probe.single_observation(huge_sitemap_source.id)
    assert observation.links_skipped["over_url_cap"] == HUGE_SITEMAP_URLS - URL_CAP
    assert observation.links_found == HUGE_SITEMAP_URLS


async def test_the_observation_and_the_journal_carry_the_same_reasons(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    half_understood_feed_source: Source,
    db_probe: _DbProbe,
) -> None:
    """Стык с задачей 7: колонка `links_skipped` — `jsonb` со словарём причин,
    и журнал получает ТОТ ЖЕ разбор. Тест сверяет двух потребителей одного
    словаря между собой: расхождение здесь означало бы, что «почему источник
    просел» и «чем этот обход отличается от базовой линии» отвечают по разным
    данным, а какие из них верные — выяснять было бы нечем."""
    await crawl_once(half_understood_feed_source)

    observation = await db_probe.single_observation(half_understood_feed_source.id)
    assert observation.links_skipped == {"no_link": 1, "date_not_parsed": 1}
    decision = (await _decisions_at_stage(session, PipelineStage.COLLECT))[-1]
    assert decision.details["skipped_by_reason"] == observation.links_skipped


async def test_no_skips_gives_an_empty_dict_in_the_observation_not_null(
    crawl_once: Callable[[Source], Awaitable[None]], source: Source, db_probe: _DbProbe
) -> None:
    """`{}` значит «считали, пропусков нет», `None` — «до подсчёта не дошли»
    (исход не дошёл до сборки списка). Пустой словарь обязан доехать пустым
    словарём: подмена его на `None` стёрла бы это различие ровно в тех данных,
    по которым этап 8 судит о деградации."""
    await crawl_once(source)

    observation = await db_probe.single_observation(source.id)
    assert observation.links_skipped == {}
    assert observation.links_found == 3


async def test_an_array_that_yielded_nothing_is_a_failure_not_a_quiet_day(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    api_source_whose_records_all_skip: Source,
) -> None:
    """Пустой массив — законное «сегодня не публиковали». Непустой массив, из
    которого не извлеклось ничего, — сломанные правила: у предшественника оба
    выглядели одинаково, и полнота сбора была 21,4%."""
    await crawl_once(api_source_whose_records_all_skip)

    assert (await _decisions(session))[-1].outcome == Outcome.SOURCE_RULES_FAILED


async def test_the_decision_carries_the_parse_rules_version_of_the_source(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    api_source: Source,
) -> None:
    """Р3 этапа 0 завёл это поле, чтобы поломку правил источника не искали в
    модели; до сих пор туда писалась константа 1."""
    await crawl_once(api_source)

    assert (await _decisions(session))[-1].source_rules_version == 7


async def test_the_observation_carries_the_parse_rules_version_too(
    crawl_once: Callable[[Source], Awaitable[None]], api_source: Source, db_probe: _DbProbe
) -> None:
    """Вторая половина той же подписи: наблюдение подписывается версией правил
    независимо от журнала (`_record_crawl` читает её сам), и сторож на один
    журнал был бы зелен при потерянной подписи базовой линии."""
    await crawl_once(api_source)

    assert (await db_probe.single_observation(api_source.id)).parse_rules_version == 7


# ---------------------------------------------------------------------------
# Базовая линия обхода, СОСТОЯЩЕГО ИЗ НЕСКОЛЬКИХ ПОДЗАДАЧ.
#
# Сцены живут здесь, а не в `tests/health/`, по одной причине: обход из
# нескольких задач порождает только карта сайта, и все её маршруты, источники и
# правила заведены в этом модуле. Предмет у них при этом чужой — доля неудач
# источника (`sources.failure_ratio`), приёмочная величина этапа 8.
#
# ЧТО СЛОМАЛОСЬ И КОГДА. Задача 7 свела строки наблюдения по `crawl_id`, чтобы
# повторы одной задачи не считались за разные обходы, и за обход стала отвечать
# ПОСЛЕДНЯЯ ЕГО СТРОКА. Пока обход был одной задачей, «последняя строка» и
# «последняя попытка» совпадали. С вложенными картами строк у обхода стало два
# рода — повторы ОДНОЙ задачи и РАЗНЫЕ подзадачи, — и «последняя строка»
# превратилась в «та подзадача, что доделала последней»: провал вложенной карты
# скрывался успехом соседней, а решал это порядок элементов в чужом XML.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "entry_point",
    [INDEX_BROKEN_FIRST, INDEX_BROKEN_LAST],
    ids=["битая карта первой в XML", "битая карта последней в XML"],
)
async def test_a_crawl_whose_nested_map_finally_failed_is_a_failed_crawl(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _DbProbe,
    entry_point: str,
) -> None:
    """Обход, у которого одна из вложенных карт окончательно провалилась, —
    НЕУДАЧНЫЙ обход, и это не зависит от того, какая подзадача доделала
    последней.

    Параметризация по ПОРЯДКУ ЭЛЕМЕНТОВ в чужом файле — и есть предмет сцены:
    оба индекса перечисляют одни и те же две карты, различаясь только их
    порядком, и обязаны дать ОДНО число. До починки они давали 0.0 и 1.0 —
    то есть приёмочную величину решал порядок строк в чужом XML.
    """
    source = await make_source(
        name=f"broken-index-{'first' if entry_point == INDEX_BROKEN_FIRST else 'last'}",
        source_type=SourceType.SITEMAP,
        entry_point_url=entry_point,
    )
    await start_crawl(source)
    await drain(pipeline, session)

    # Контроль невакуумности: обход действительно состоял из трёх подзадач —
    # индекса и двух вложенных карт, — и одна из них провалилась.
    observations = await db_probe.observations(source.id)
    assert len(observations) == 3
    assert sum(1 for o in observations if o.counts_as_failure) == 1

    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(1.0)
    assert source.failure_ratio_window_n == 1


async def test_a_crawl_that_succeeded_on_a_retry_of_one_task_is_still_a_success(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    flaky_sitemap_source: Source,
    db_probe: _DbProbe,
) -> None:
    """Свойство задачи 7, которое починка не имеет права потерять: обход,
    удавшийся с третьей попытки ОДНОЙ И ТОЙ ЖЕ задачи, — успех, а не 0.667.

    Отличие от соседней сцены — в роде строк: там три строки от ТРЁХ РАЗНЫХ
    подзадач (учитываются все), здесь три строки от ОДНОЙ задачи, дважды
    ответившей 503 (побеждает последняя). Обе сцены нужны рядом: починка,
    сводящая обход к «любая строка неудачна — значит обход неудачен», зеленит
    первую и краснит эту.
    """
    await start_crawl(flaky_sitemap_source)
    await drain(pipeline, session)

    observations = await db_probe.observations(flaky_sitemap_source.id)
    assert [o.counts_as_failure for o in observations] == [True, True, False]
    assert len({o.task_id for o in observations}) == 1, "сцена перестала быть про ОДНУ задачу"

    await session.refresh(flaky_sitemap_source)
    assert flaky_sitemap_source.failure_ratio == pytest.approx(0.0)
    assert flaky_sitemap_source.failure_ratio_window_n == 1


async def test_repeated_crawls_that_lose_a_nested_map_are_all_counted_as_failures(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    make_source: Callable[..., Awaitable[Source]],
) -> None:
    """Три плановых обхода подряд, и в каждом половина карт исчезла.

    Сцена про НАКОПЛЕНИЕ: одиночный провал ещё можно списать на случайность, а
    доля 0.0 при трёх обходах подряд, каждый из которых потерял половину
    материала, — это не завышение и не занижение, это полное сокрытие
    деградации ровно в той величине, по которой этап 8 будет судить о
    источнике.
    """
    source = await make_source(
        name="repeatedly-broken-index",
        source_type=SourceType.SITEMAP,
        entry_point_url=INDEX_BROKEN_FIRST,
    )
    for _ in range(3):
        await start_crawl(source)
        await drain(pipeline, session)

    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(1.0)
    assert source.failure_ratio_window_n == 3


async def test_the_decompression_cap_of_the_pipeline_reaches_the_collector(
    session: AsyncSession,
    crawl_once: Callable[[Source], Awaitable[None]],
    gzipped_sitemap_source: Source,
) -> None:
    """Потолок распаковки берётся у настроек КОНВЕЙЕРА, а не у глобальных.

    Измерено ревью: до починки `max_decompressed_bytes = 10` у конвейера не
    действовал вовсе — сборщик читал настройки процесса, карта разбиралась, и
    задача ставилась. Сцена идёт прод-путём целиком и требует ИМЕННО
    `response_too_large`: отказ по любой другой причине (тело не разобралось
    как XML, корень не тот) означал бы, что сработал не потолок.
    """
    await crawl_once(gzipped_sitemap_source)

    decisions = await _decisions_at_stage(session, PipelineStage.COLLECT)
    assert decisions[-1].outcome == Outcome.RESPONSE_TOO_LARGE
    assert await _tasks_of_kind(session, TaskKind.FETCH_PAGE) == []


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        # Ни одного адреса у КАЖДОЙ карты сайта при полностью исправном разборе.
        ("sitemap_max_urls", 0),
        ("sitemap_max_urls", -1),
        # Отрицательная глубина отвергает даже саму карту (`depth > cap` истинно
        # уже на нулевом уровне): источник типа «карта сайта» выключается весь.
        ("sitemap_max_depth", -1),
        # Нулевой потолок распаковки — `response_too_large` на любом `.xml.gz`,
        # то есть тот же выключенный источник, только другой причиной.
        ("max_decompressed_bytes", 0),
        ("max_decompressed_bytes", -1),
    ],
)
async def test_the_sitemap_settings_refuse_the_values_that_switch_the_mechanism_off(
    setting: str, value: int
) -> None:
    """Отказ на старте вместо молча снятой защиты — то же правило и тот же
    приём, что у настроек здоровья (`tests/health/test_source_health.py::
    test_the_health_settings_refuse_the_values_that_switch_the_mechanism_off`) и
    у горизонта хранения журнала.

    ТРИ ОГРАНИЧЕНИЯ `Settings` СНИМАЛИСЬ БЕССЛЕДНО, тогда как четыре соседних
    роняли именные тесты. Все три читаются из окружения (`ORION_SITEMAP_MAX_URLS`
    и соседи), то есть достижимы опечаткой, и все три при вырожденном значении
    не ломают ничего видимого: воркер стартует, обход идёт, журнал пишется — и
    каждый источник с картой сайта отдаёт ноль адресов. Цена названа прямо:
    `ORION_SITEMAP_MAX_URLS=0` в окружении стенда — это ноль страниц у КАЖДОГО
    такого источника без единой жалобы, то есть потеря знаменателя приёмочной
    метрики при зелёном здоровье.

    Потолки проверяются на границе, а не на заведомой дичи: `0` и `-1` — ровно
    то, что даёт опечатка, а не выдуманное значение.
    """
    with pytest.raises(ValidationError):
        Settings(**{setting: value})
