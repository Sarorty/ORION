"""Приёмка содержимого знает, ЧЕГО ОТ НЕЁ ХОТЯТ, — сцены прод-путём.

Карта сайта в штатной форме `.xml.gz` приходит телом типа `application/gzip`:
это не транспортное сжатие (`Content-Encoding`), которое снимает загрузчик сам
(`fetching.downloader.read_body_with_cap`; у `httpx` распаковка отобрана
починкой потолка тела), а ТИП САМОГО ТЕЛА, и распаковывает его сборщик по магии
`\\x1f\\x8b`. До починки
такое тело до сборщика не доходило вовсе: приёмка (`fetching.classify`)
спрашивала у ЛЮБОГО тела «а статья ли это?», по названному типу отвечала «нет» и
возвращала терминальный `not_an_article` — обход заканчивался, не поставив ни
одной задачи. Три плановых обхода подряд давали один и тот же исход и ноль новых
задач; `consecutive_failures` и `failure_ratio` источника при этом оставались
нулями, потому что исход лежит в группе «материал оказался не тем», а она не
считается неудачей для здоровья. Источник молча давал ноль и выглядел здоровым.

ПРЕДМЕТ ДВУСТОРОННИЙ, И ОБЕ СТОРОНЫ ЗДЕСЬ РЯДОМ: одно и то же тело с одним и тем
же заголовком принимается ТОЧКОЙ ВХОДА и отвергается СТРАНИЦЕЙ. Сторож на одну
сторону зеленел бы на приёмке, которая перестала спрашивать про статью вообще, —
то есть на архиве, уехавшем на полку как принятая статья, а это самое дорогое
направление ошибки (`upsert` умеет только `DO NOTHING`, адрес закрыт навсегда).

Сцены идут ПРОД-ПУТЁМ целиком: обход ставит планировщик (без него у задачи нет
`crawl_id`, и наблюдение за источником не пишется), задачи выполняет
`Pipeline.run_once`, тип содержимого объявляет смоделированный сервер. Ни один
тест не ходит в сеть — транспорт замощён `httpx.MockTransport`.
"""

from __future__ import annotations

import gzip
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import DecisionJournal
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import Pipeline
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskKind
from orion_aggregator.scheduler import CrawlScheduler

from .conftest import _DbProbe, _Route, drain

pytestmark = pytest.mark.asyncio

_GZIP = "application/gzip"
_XML = "application/xml"
_ATOM = "application/atom+xml; charset=utf-8"

GZIPPED_SITEMAP_URL = "https://a.example/sitemap.xml.gz"
"""Точка входа источника типа SITEMAP: сжатая карта, объявленная сервером
`application/gzip`. Адрес с расширением `.xml.gz` — как в реестре; решает при
этом не он, а заголовок: тип содержимого читается из ответа."""

GZ_FEED_URL = "https://a.example/gz-feed/"
GZ_PAGE_URL = "https://a.example/blog/report.xml.gz"
"""СТРАНИЦА, отданная тем же телом и с тем же заголовком, что и карта выше.
Существует ради второй половины предмета: у страницы «сервер назвал тип, и он
заведомо не статья» остаётся положительным определением и терминальным
исходом."""

EMPTY_SITEMAP_URL = "https://a.example/sitemap-empty.xml"

SITEMAP_PAGES = ("https://a.example/blog/gz-one", "https://a.example/blog/gz-two")


def _urlset(locs: tuple[str, ...]) -> bytes:
    urls = "".join(
        f"<url><loc>{loc}</loc><lastmod>2026-08-01T09:00:00Z</lastmod></url>" for loc in locs
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"{urls}</urlset>"
    ).encode()


def _atom_feed(link: str) -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента с архивом вместо статьи</title>"
        "<id>https://a.example/gz-feed/</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        "<entry>"
        "<title>Отчёт архивом</title>"
        f'<link href="{link}" rel="alternate"/>'
        f"<id>{link}#1</id>"
        "<published>2026-08-01T09:00:00Z</published>"
        "</entry>"
        "</feed>"
    ).encode()


COMPRESSED_SITEMAP = gzip.compress(_urlset(SITEMAP_PAGES))


@pytest.fixture
def http_routes(http_routes: dict[str, _Route]) -> dict[str, _Route]:
    """Маршруты пакета плюс сжатая карта, лента со ссылкой на тот же архив и
    пустая карта.

    Тело сжатой карты и тело страницы — ОДИН И ТОТ ЖЕ объект байтов, и заголовок
    у них тоже один: различаются сцены только ролью адреса. Две отдельные
    константы разъехались бы первой же правкой, и утверждение «решает роль, а не
    тело» перестало бы что-либо значить.
    """
    return {
        **http_routes,
        GZIPPED_SITEMAP_URL: _Route(200, _GZIP, body=COMPRESSED_SITEMAP),
        GZ_FEED_URL: _Route(200, _ATOM, body=_atom_feed(GZ_PAGE_URL)),
        GZ_PAGE_URL: _Route(200, _GZIP, body=COMPRESSED_SITEMAP),
        # Карта СИНТАКСИЧЕСКИ ЦЕЛА и адресов не содержит: законное «сегодня не
        # публиковали», исход `accepted`, ноль ссылок. Не путать с непустой
        # картой, из которой ничего не извлеклось, — то сломанные правила
        # (`_record_barren_listing`).
        EMPTY_SITEMAP_URL: _Route(200, _XML, body=_urlset(())),
    }


@pytest.fixture
def make_source(session: AsyncSession) -> Callable[..., Awaitable[Source]]:
    """Источник произвольного типа. `next_crawl_at` — в БУДУЩЕМ: срок отматывает
    `start_crawl` ровно тому источнику, о котором сцена, иначе тик планировщика
    прихватил бы соседей."""

    async def make(*, name: str, source_type: SourceType, entry_point_url: str) -> Source:
        created = Source(
            name=name,
            home_url=f"https://{name}.example/",
            type=source_type,
            entry_point_url=entry_point_url,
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
    """Тик планировщика над одним источником — тот же путь, что в проде: `crawl_id`
    кладёт в payload именно он, а без `crawl_id` конвейер не пишет наблюдения."""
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


@pytest_asyncio.fixture
async def gzipped_sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="gzip-sitemap",
        source_type=SourceType.SITEMAP,
        entry_point_url=GZIPPED_SITEMAP_URL,
    )


@pytest_asyncio.fixture
async def gz_page_feed_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="gzip-page-feed", source_type=SourceType.FEED, entry_point_url=GZ_FEED_URL
    )


@pytest_asyncio.fixture
async def empty_sitemap_source(make_source: Callable[..., Awaitable[Source]]) -> Source:
    return await make_source(
        name="empty-sitemap", source_type=SourceType.SITEMAP, entry_point_url=EMPTY_SITEMAP_URL
    )


async def _decisions(session: AsyncSession, source: Source) -> list[Decision]:
    found = await session.execute(
        select(Decision).where(Decision.source_id == source.id).order_by(Decision.id)
    )
    return list(found.scalars().all())


async def _page_tasks(session: AsyncSession, source: Source) -> list[Task]:
    found = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE, Task.source_id == source.id)
        .execution_options(populate_existing=True)
    )
    return list(found.scalars().all())


async def _publication(session: AsyncSession, url_normalized: str) -> Publication | None:
    found = await session.execute(
        select(Publication).where(Publication.url_normalized == url_normalized)
    )
    return found.scalar_one_or_none()


# ---------------------------------------------------------------------------
# Сцены.
# ---------------------------------------------------------------------------


async def test_a_sitemap_served_as_application_gzip_reaches_the_collector(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    gzipped_sitemap_source: Source,
) -> None:
    """Штатная форма `.xml.gz`: сервер объявил тело `application/gzip`, и обход
    обязан поставить задачи по адресам из карты.

    Утверждение о СОСТАВЕ адресов, а не о том, что задач «не ноль»: ноль — это и
    есть поведение до починки, а любое ненулевое число, взятое не из карты,
    означало бы, что сработало что-то другое.
    """
    await start_crawl(gzipped_sitemap_source)
    await pipeline.run_once("w1")

    tasks = await _page_tasks(session, gzipped_sitemap_source)
    assert sorted(t.url_normalized or "" for t in tasks) == sorted(SITEMAP_PAGES)
    outcomes = [d.outcome for d in await _decisions(session, gzipped_sitemap_source)]
    assert Outcome.NOT_AN_ARTICLE not in outcomes, (
        "точке входа задан вопрос «а статья ли это?», которого к ней не задают"
    )
    assert Outcome.ACCEPTED in outcomes


async def test_the_same_body_with_the_same_header_is_refused_for_a_page(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    gz_page_feed_source: Source,
) -> None:
    """Вторая половина того же предмета, и тело здесь ТО ЖЕ САМОЕ
    (`COMPRESSED_SITEMAP`) с тем же заголовком `application/gzip`. Различается
    только роль адреса: у страницы названный сервером тип решает, у листинга
    не решает ничего.

    Без этой сцены починка «приёмка перестала спрашивать про роль» была бы
    зелёной: архив уехал бы на полку как принятая статья, а `upsert` со своим
    `DO NOTHING` переписать её не может — адрес закрыт навсегда и молча.

    ОТКАЗ ПРИ ЭТОМ БОЛЬШЕ НЕ ТЕРМИНАЛЬНЫЙ, и это правка финального ревью: тип
    содержимого говорит о том, умеем ли МЫ прочитать тело, а не о том, чем тело
    является, поэтому публикации он не создаёт и адрес не закрывает (разбор и
    цена — `fetching/classify.py`, `_UNREADABLE_CONTENT_TYPES`; сцена на живом
    конвейере — `test_gate_and_request_address.py::
    test_a_bulletin_published_only_as_pdf_is_not_destroyed_by_its_content_type`).
    """
    await start_crawl(gz_page_feed_source)
    await drain(pipeline, session)

    assert await _publication(session, GZ_PAGE_URL) is None, (
        "адрес закрыт публикацией по одному лишь заголовку типа содержимого"
    )
    decisions = [
        d.outcome
        for d in await _decisions(session, gz_page_feed_source)
        if d.url_normalized == GZ_PAGE_URL and d.stage == "fetch"
    ]
    assert decisions and set(decisions) == {Outcome.TEXT_NOT_EXTRACTED}
    await session.refresh(gz_page_feed_source)
    assert gz_page_feed_source.consecutive_failures > 0, "отказ не виден здоровью источника"


async def test_a_crawl_that_brought_no_links_is_a_zero_the_health_does_not_see(
    session: AsyncSession,
    pipeline: Pipeline,
    start_crawl: Callable[[Source], Awaitable[uuid.UUID]],
    empty_sitemap_source: Source,
    db_probe: _DbProbe,
) -> None:
    """НАЗВАННАЯ ГРАНИЦА, а не проверка починки: обход, не давший ни одной
    ссылки, здоровью источника не виден — и не станет виден от этой задачи.

    Здоровье пишется ИСХОДОМ ЗАДАЧИ по таблице влияния (`health.HEALTH_EFFECT`),
    а исход здесь честный `accepted`: листинг получен, разобран и не содержал
    адресов — это законное «сегодня не публиковали». Чтобы такой обход растил
    счётчик неудач, пришлось бы либо завести новый исход, либо переписать
    таблицу влияния, то есть объявить неудачей и тихий день источника. Ни то ни
    другое не входит в эту задачу.

    Что от неё зависит и потому проверяется — ДАННЫЕ, по которым тревогу подаст
    этап 8: базовая линия обязана нести `links_found = 0`, а не `NULL`. Ноль
    значит «считали, ссылок нет», `NULL` — «до подсчёта не дошли», и различить их
    потом будет нечем. Три обхода подряд, а не один: предмет — именно
    ПОВТОРЯЮЩИЙСЯ ноль, который сегодня не отличим от здоровья.
    """
    for _ in range(3):
        await start_crawl(empty_sitemap_source)
        await drain(pipeline, session)

    observations = await db_probe.observations(empty_sitemap_source.id)
    assert [o.links_found for o in observations] == [0, 0, 0]
    assert [o.links_skipped for o in observations] == [{}, {}, {}]
    assert [o.outcome for o in observations] == [Outcome.ACCEPTED] * 3
    assert not any(o.counts_as_failure for o in observations)

    await session.refresh(empty_sitemap_source)
    assert empty_sitemap_source.consecutive_failures == 0
    assert empty_sitemap_source.failure_ratio == pytest.approx(0.0)
