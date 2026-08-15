"""Фикстуры ворот вежливости (`robots.txt`) и условных запросов (задача 9),
отданные `httpx.MockTransport`.

Ни один тест этого пакета не ходит в сеть — тела берутся из
`tests/fixtures/http/` и из строк, собранных здесь же. Клиент собирается ТОЙ ЖЕ
фабрикой, что и в проде (`fetching.client.make_http_client`): иначе тесты
проверяли бы объект, который никогда не уйдёт в сеть, — ровно то, чем стали
находки 6.3 и 6.4 аудита этапа 0.

Ворота строятся ФАБРИКОЙ, а не набором почти одинаковых фикстур с копиями
транспорта: каждая сцена отличается ровно одним — тем, что отдаёт
`/robots.txt`, — и это отличие обязано быть видно в одной строке вызова.
Загрузчики условных запросов собраны тем же приёмом и той же фабрикой: сцена —
это ответ сервера, а не своя копия обвязки.
"""

from __future__ import annotations

import asyncio
import ssl
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.fetching.robots import RobotsGate
from orion_aggregator.models.source import Source
from orion_aggregator.storage.filesystem import FilesystemBlobStore

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"

TEST_ROBOTS_CAP = 4096
"""Потолок чтения `/robots.txt` в тестах. Настоящие 512 КиБ (RFC 9309 §2.5)
заставили бы каждую сцену обрезки таскать по полмегабайта на диске и в памяти;
проверяемое свойство от величины потолка не зависит, а вот время прогона
зависит. Всё остальное берётся из настоящих настроек, а не подменяется:
`default_host_interval_ms` тесты сравнивают с `get_settings()`, и разойтись эти
два значения не имеют права."""

DISALLOW_SECTION = b"User-agent: *\nDisallow: /private/\nAllow: /blog/\n"
"""Простейший запрещающий файл: раздел закрыт, блог открыт."""

WILDCARDS_SECTION = b"User-agent: *\nDisallow: /*.pdf$\nDisallow: /blog/*/private\n"

DIRTY_SECTION = (
    b"User-agent: *\n"
    b"Disallow /private/without-a-colon\n"  # строка без двоеточия — не разбирается
    b"[section]\n"  # и вовсе не директива
    b"Disallow: /private/\n"
    b"Allow: /blog/\n"
    b"Crawl-delay: not-a-number\n"  # значение не число
)

SMALL_CRAWL_DELAY_SECTION = b"User-agent: *\nCrawl-delay: 1\nDisallow: /private/\n"
"""`Crawl-delay: 1` — настоящее значение Bleeping Computer из разведки."""

CRAWL_DELAY_SECTION = b"User-agent: *\nCrawl-delay: 5\nDisallow: /private/\n"

_CUT_HEAD = b"User-agent: *\nDisallow: /\n"
_CUT_KEPT_HALF = b"Allow: /pub"
"""Ровно тот обрезок, который потолок оставил бы от `Allow: /public-data`.
Он разрешает шире написанного: `/pub` под `Disallow: /` запрещён, а под этим
обрезком — разрешён. Тем и проверяется, что обрезок отброшен."""


def load_fixture(name: str) -> bytes:
    return (_FIXTURES_DIR / name).read_bytes()


Serve = Callable[..., Coroutine[Any, Any, int]]


@pytest_asyncio.fixture
async def serve() -> AsyncIterator[Serve]:
    """Локальный HTTP/1.1 сервер на настоящем сокете; отдаёт номер порта.

    Своими руками, а не `http.server`: нужен контроль над тем, ЧТО именно уходит
    в сокет (`Content-Encoding` без всякой самодеятельности библиотеки) и
    гарантия, что ответ пишется одним куском — дальше его режет ядро и httpx,
    и именно этот раздел на куски проверяют сцены сжатых тел.

    ЖИВЁТ В `conftest`, А НЕ В СВОЁМ МОДУЛЕ, с тех пор как настоящий сокет
    понадобился ВТОРОЙ теме: сцены сжатых тел меряют по нему память
    (`test_compressed_bodies.py`), сцены сторожа адреса — то, что петля без
    разрешения не открывается вовсе (`test_address_guard.py`). Вторая копия
    сервера разошлась бы с первой ровно в том, что обе проверяют, — в том, как
    ответ ложится в сокет.
    """
    servers: list[asyncio.Server] = []

    async def start(payload: bytes, **headers: str) -> int:
        head = (
            "HTTP/1.1 200 OK\r\n"
            + "".join(f"{name}: {value}\r\n" for name, value in headers.items())
            + f"Content-Length: {len(payload)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode()

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                while True:
                    line = await reader.readline()
                    if line in (b"\r\n", b"\n", b""):
                        break
                writer.write(head)
                writer.write(payload)
                await writer.drain()
            except (BrokenPipeError, ConnectionResetError):
                # Загрузчик обрывает чтение посреди потока — это и есть
                # проверяемое поведение, а не сбой сцены.
                pass
            finally:
                writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        servers.append(server)
        return int(server.sockets[0].getsockname()[1])

    yield start

    for server in servers:
        server.close()
        await server.wait_closed()


def cut_line_body() -> bytes:
    """Тело, у которого потолок чтения приходится ТОЧНО на середину последней
    строки: первые `TEST_ROBOTS_CAP` байт заканчиваются на `Allow: /pub`."""
    filler = TEST_ROBOTS_CAP - len(_CUT_HEAD) - len(_CUT_KEPT_HALF) - 1
    return _CUT_HEAD + b"#" * filler + b"\n" + b"Allow: /public-data\n"


def huge_body() -> bytes:
    """`robots.txt` в мегабайт: правило стоит в начале, дальше — наполнитель."""
    filler = b"# filler line to make this robots.txt genuinely huge\n"
    return b"User-agent: *\nDisallow: /private/\n" + filler * (1_048_576 // len(filler) + 1)


@pytest.fixture
def robots_settings() -> Settings:
    return get_settings().model_copy(update={"robots_max_bytes": TEST_ROBOTS_CAP})


@pytest.fixture
def robots_requests() -> list[httpx.Request]:
    """Список РЕАЛЬНО ушедших запросов. Кэш проверяется по нему, а не по
    времени ответа: «не ходили второй раз» — утверждение о запросах."""
    return []


def _failure(kind: str) -> Exception:
    """Сетевой отказ того вида, каким его отдал бы настоящий httpx.

    TLS-отказ приходит именно `ConnectError`-ом с `ssl.SSLCertVerificationError`
    в причине — так он и записан в разведке (PT Swarm, `error_class`
    `httpx.ConnectError`, `cause_class` `ssl.SSLCertVerificationError`).
    Придумывать здесь отдельный класс исключения значило бы проверять ветку,
    в которую живой httpx не приводит.
    """
    if kind == "connect_error":
        return httpx.ConnectError("[Errno 61] Connection refused")
    if kind == "timeout":
        return httpx.ReadTimeout("timed out")
    if kind == "tls_error":
        error = httpx.ConnectError("[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed")
        error.__cause__ = ssl.SSLCertVerificationError("unable to get local issuer certificate")
        return error
    raise AssertionError(f"неизвестный вид сетевого отказа: {kind}")


GateFactory = Callable[..., RobotsGate]


@pytest_asyncio.fixture
async def gate_factory(
    session: AsyncSession, robots_settings: Settings, robots_requests: list[httpx.Request]
) -> AsyncIterator[GateFactory]:
    """Ворота, у которых `/robots.txt` отвечает названным образом.

    `routes` — точечные маршруты по полному адресу (нужны сцене редиректа, где
    файл отдаёт ДРУГОЙ хост); всё остальное отвечает `robots_status`/
    `robots_body`, чтобы сцена описывалась одной строкой.
    """
    clients: list[httpx.AsyncClient] = []

    @asynccontextmanager
    async def session_factory() -> AsyncIterator[AsyncSession]:
        """Ворота открывают СВОЮ сессию под запись кэша (докстринг `RobotsGate`).
        Здесь ею остаётся одна savepoint-сессия теста, ничего не закрывающая на
        выходе, — тем же приёмом, что `pipeline_session_factory`: `commit()`
        освобождает savepoint шага, поэтому кэш переживает откат задачи, а
        наружу теста не уезжает ничего."""
        yield session

    def factory(
        *,
        robots_body: bytes = DISALLOW_SECTION,
        robots_status: int = 200,
        robots_failure: str | None = None,
        routes: dict[str, tuple[int, bytes, dict[str, str]]] | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> RobotsGate:
        """`client` — подмена ВСЕГО клиента, а не ответа, и нужна она сценам
        сжатого `/robots.txt` (`test_compressed_bodies.py`): одни ходят на
        настоящий сокет (`MockTransport` не воспроизводит ни распаковку по
        сетевым кускам, ни сам размер куска), другой смотрит, чей
        `Accept-Encoding` уезжает — наш или клиентский. Умолчание — прежний
        клиент с `MockTransport`, и остальные сцены о параметре не знают."""

        def handler(request: httpx.Request) -> httpx.Response:
            robots_requests.append(request)
            if robots_failure is not None:
                raise _failure(robots_failure)
            route = (routes or {}).get(str(request.url))
            if route is not None:
                status, body, headers = route
                return httpx.Response(status, content=body, headers=headers)
            return httpx.Response(
                robots_status, content=robots_body, headers={"content-type": "text/plain"}
            )

        gate_client = client or make_http_client(
            robots_settings, transport=httpx.MockTransport(handler)
        )
        clients.append(gate_client)
        return RobotsGate(session_factory, gate_client, robots_settings)

    yield factory

    for client in clients:
        await client.aclose()


@pytest.fixture
def gate(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory()


@pytest.fixture
def second_worker_gate(gate_factory: GateFactory) -> RobotsGate:
    """ВТОРОЙ экземпляр ворот — другой воркер. Кэш у него общий не потому, что
    объект тот же, а потому, что кэш лежит в БД."""
    return gate_factory()


@pytest.fixture
def gate_kaspersky(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=load_fixture("robots_kaspersky_feed_disallow.txt"))


@pytest.fixture
def gate_wildcards(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=WILDCARDS_SECTION)


@pytest.fixture
def gate_404(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_status=404, robots_body=b"not found")


@pytest.fixture
def gate_503(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_status=503, robots_body=b"service unavailable")


@pytest.fixture
def gate_garbage(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=load_fixture("robots_binary_garbage.bin"))


@pytest.fixture
def gate_dirty(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=DIRTY_SECTION)


@pytest.fixture
def gate_krebs_crawl_delay(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=load_fixture("robots_krebs_crawl_delay.txt"))


@pytest.fixture
def gate_small_crawl_delay(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=SMALL_CRAWL_DELAY_SECTION)


@pytest.fixture
def gate_crawl_delay(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=CRAWL_DELAY_SECTION)


@pytest.fixture
def gate_fractional_delay(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=load_fixture("robots_fractional_delay.txt"))


@pytest.fixture
def gate_sitemaps(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=load_fixture("robots_sitemaps.txt"))


@pytest.fixture
def gate_redirecting(gate_factory: GateFactory) -> RobotsGate:
    """`/robots.txt` уводит редиректом на ДРУГОЙ хост — для страницы это
    `REDIRECT_OFFSITE`, для `robots.txt` норма (RFC 9309 §2.3.1.2)."""
    return gate_factory(
        routes={
            "https://a.example/robots.txt": (
                301,
                b"",
                {"location": "https://b.example/robots.txt"},
            ),
            "https://b.example/robots.txt": (
                200,
                DISALLOW_SECTION,
                {"content-type": "text/plain"},
            ),
        }
    )


@pytest.fixture
def gate_huge(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=huge_body())


@pytest.fixture
def gate_cut_line(gate_factory: GateFactory) -> RobotsGate:
    return gate_factory(robots_body=cut_line_body())


# ---------------------------------------------------------------------------
# Условные запросы (задача 9): загрузчики, чьи сцены различаются ОТВЕТОМ.
# ---------------------------------------------------------------------------

CONDITIONAL_FEED_URL = "https://a.example/feed/"

RESPONSE_ETAG = '"v2"'
RESPONSE_LAST_MODIFIED = "Sat, 02 Aug 2026 09:00:00 GMT"
"""Валидаторы, которые отдаёт сервер сцены. Дата — НЕПРОЗРАЧНАЯ СТРОКА, а не
момент времени: она пересылается обратно дословно и ни с какими часами не
сравнивается, поэтому «календарным литералом», который краснеет сам собой в
следующем месяце, не является. Ровно в этом и смысл — переформатирование даты
рискует не совпасть с тем, что сервер сравнивает."""


@pytest.fixture
def recorded_requests() -> list[httpx.Request]:
    """РЕАЛЬНО ушедшие запросы. Утверждения об исходящих заголовках — это
    утверждения о запросах, и проверять их по чему-либо иному нечем."""
    return []


DownloaderFactory = Callable[[Callable[[httpx.Request], httpx.Response]], Downloader]


@pytest_asyncio.fixture
async def make_conditional_downloader(
    tmp_path: Path, recorded_requests: list[httpx.Request]
) -> AsyncIterator[DownloaderFactory]:
    """Фабрика: обработчик `MockTransport` -> готовый `Downloader`.

    Хранилище копий у всех загрузчиков ОДНОГО ТЕСТА — общее и лежит в его
    `tmp_path`. Между тестами каталог свой: `tmp_path` — фикстура функционального
    объёма, и `test_a_normal_200_fills_the_very_directory_a_304_left_empty`
    смотрит В СВОЙ каталог, а не в каталог сцены с 304. Контроль невакуумности
    от этого не пропадает, но
    доказывает он не «этот самый каталог наполняется», а более слабое и всё ещё
    достаточное: обвязка сцен устроена так, что 200 кладёт в свой `tmp_path`
    ровно один файл, — значит пустота в сцене 304 означает «тело не качалось», а
    не «класть некому».

    Запись запросов делается ЗДЕСЬ, а не в каждом обработчике: список один на
    сцену, и сцена, забывшая записать свой запрос, проверяла бы чужие
    заголовки.
    """
    clients: list[httpx.AsyncClient] = []

    def factory(handler: Callable[[httpx.Request], httpx.Response]) -> Downloader:
        def recording(request: httpx.Request) -> httpx.Response:
            recorded_requests.append(request)
            return handler(request)

        settings = get_settings()
        client = make_http_client(settings, transport=httpx.MockTransport(recording))
        clients.append(client)
        return Downloader(client, settings, FilesystemBlobStore(tmp_path))

    yield factory

    for client in clients:
        await client.aclose()


def _feed_response(**headers: str) -> httpx.Response:
    """Ответ 200 с НАСТОЯЩЕЙ лентой: приёмка по содержанию его принимает, то
    есть тело действительно доезжает до хранилища копий. Заглушка, отвергаемая
    приёмкой, сделала бы проверку «блоба нет» истинной при любом коде."""
    return httpx.Response(
        200,
        content=load_fixture("unit42_feed.xml"),
        headers={"content-type": "application/atom+xml; charset=utf-8", **headers},
    )


@pytest.fixture
def downloader(make_conditional_downloader: DownloaderFactory) -> Downloader:
    """Сервер, который отвечает 200 и НАЗЫВАЕТ оба своих валидатора."""
    return make_conditional_downloader(
        lambda _request: _feed_response(
            etag=RESPONSE_ETAG, **{"last-modified": RESPONSE_LAST_MODIFIED}
        )
    )


@pytest.fixture
def downloader_bare(make_conditional_downloader: DownloaderFactory) -> Downloader:
    """Сервер БЕЗ единого валидатора — законное поведение (20 из 60 источников
    подмножества не отдают ни `ETag`, ни `Last-Modified`)."""
    return make_conditional_downloader(lambda _request: _feed_response())


@pytest.fixture
def downloader_304(make_conditional_downloader: DownloaderFactory) -> Downloader:
    """Сервер, отвечающий 304 ВСЕГДА — в том числе на безусловный запрос.

    Безусловность ответа существенна: сцена
    `test_a_304_without_validators_we_sent_is_an_unknown_failure` проверяет
    именно нарушение протокола, а сервер, отвечающий 304 только на условный
    запрос, до этой ветки не довёл бы никогда.
    """
    return make_conditional_downloader(
        lambda _request: httpx.Response(304, headers={"etag": '"v1"'})
    )


@pytest.fixture
def downloader_304_with_new_etag(make_conditional_downloader: DownloaderFactory) -> Downloader:
    """RFC 9110 §15.4.5: сервер вправе прислать в 304-ответе НОВЫЙ `ETag`."""
    return make_conditional_downloader(
        lambda _request: httpx.Response(304, headers={"etag": RESPONSE_ETAG})
    )


@pytest_asyncio.fixture
async def source(session: AsyncSession) -> Source:
    src = Source(
        name="ORION Test Feed",
        home_url="https://a.example/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


@pytest_asyncio.fixture
async def source_with_override(session: AsyncSession) -> Source:
    src = Source(
        name="ORION Test Feed с переопределением",
        home_url="https://a.example/overridden/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/feed/",
        next_crawl_at=datetime.now(UTC),
        robots_override=True,
        robots_override_reason="куратор: раздел ценен, владелец уведомлён",
        robots_override_by="Куратор Иванов",
        robots_override_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


@pytest.fixture
def source_with_anonymous_override() -> Source:
    """Переопределение БЕЗ подписи. В базу не кладётся намеренно: схема такую
    строку не принимает (`ck_sources_robots_override_is_signed`), и это вторая
    линия обороны. Проверяется здесь ПЕРВАЯ — та, что в коде ворот: даже если
    такой объект возник в памяти (правка в обход ORM, старая строка, ручной
    ввод), решение принимается по `robots.txt`."""
    return Source(
        id=uuid.uuid4(),
        name="Анонимное переопределение",
        home_url="https://a.example/anonymous/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/feed/",
        next_crawl_at=datetime.now(UTC),
        robots_override=True,
    )


@pytest_asyncio.fixture
async def other_source_on_the_same_host(session: AsyncSession) -> Source:
    src = Source(
        name="Соседний источник того же хоста",
        home_url="https://a.example/neighbour/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/neighbour/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src
