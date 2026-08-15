"""Транспортное сжатие: потолок тела обязан держаться и на сжатом ответе.

ПОЧЕМУ ЭТИ СЦЕНЫ ХОДЯТ НА НАСТОЯЩИЙ СОКЕТ, А НЕ НА `MockTransport`, — единственный
такой каталог в сюите, и причина замерена, а не выведена. `MockTransport`
декодирование ВОСПРОИЗВОДИТ (`httpx.Response(..., content=<байты>)` разжимает
тело прямо в конструкторе, `Response.read()` через `iter_bytes`), но
воспроизводит его НЕ ТАК, как сеть:

* тело-байты разжимается ЦЕЛИКОМ до входа в наш код, то есть та самая распаковка
  «весь кусок до сравнения с потолком», которую сцена и должна ловить, случается
  вне измеряемого участка;
* поток такого ответа уже вычитан, и `aiter_raw()` на нём бросает
  `StreamConsumed` (замерено) — то есть починенный путь на нём вообще не
  проверить;
* размер сетевого куска задаёт сцена, а не транспорт, — а именно от него зависит
  пик: на настоящем сокете кусок 65 536 Б, и при коэффициенте сжатия 1028,8 он
  один разворачивается в 67 300 592 Б.

Числа выше — замер на этом самом стенде (`httpx` 0.28.1, Python 3.13,
контейнер с `mem_limit 2g`), а не оценка. Пик `tracemalloc` до починки на БОЕВЫХ
потолках: 142,3 МиБ у загрузчика при потолке 10 МиБ и 193,8 МиБ у ворот
`robots.txt` при потолке 512 КиБ (у ворот к разжатому куску добавляется ещё
копия в `bytes(body)`).

ЧЕГО ЭТИ СЦЕНЫ НЕ ЛОВЯТ. Пик меряется `tracemalloc`, то есть ТОЛЬКО
питоновскими аллокациями измеряемого процесса; RSS, память самого zlib вне
питоновского аллокатора и пик внутри чужого потока сюда не входят. Порог
сознательно грубый (`_PEAK_CAP`): он отделяет «потолок держится» от «в памяти
десятки мегабайт», а не сторожит точное значение — точное значение зависит от
стратегии роста `bytearray` и от версии `httpx`, и тест, закреплявший бы его,
краснел бы на чужих правках. Сцена, которая ловит регресс ТОЧНО и без памяти
вовсе, — `test_a_gzip_bomb_never_inflates_past_the_cap`: она утверждает, что
разжато ровно `потолок + 1` байт.
"""

from __future__ import annotations

import gzip
import tracemalloc
import zlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import (
    _INFLATED,
    ACCEPT_ENCODING,
    Downloader,
    read_body_with_cap,
)
from orion_aggregator.storage.filesystem import FilesystemBlobStore

from .conftest import Serve, load_fixture

MIB = 1024 * 1024

_BOMB_PLAIN_BYTES = 64 * MIB
"""СКОЛЬКО НУЛЕЙ В БОМБЕ. 64 МиБ выбраны не «побольше», а по замеру: коэффициент
gzip на нулях — 1028,8, значит сжатое тело чуть больше 64 КиБ, то есть ровно
одного сетевого куска httpx. Это МИНИМАЛЬНАЯ бомба, разворачивающая полный кусок:
всё, что нужно недоброму серверу, — 65 КиБ на проводе."""

_PEAK_CAP = 16 * MIB
"""Порог пика питоновской памяти в сценах ниже, и он ЗАМЕРЕН с обеих сторон, а
не выбран на глаз. Те же две сцены на сегодняшнем коде: 2,3 МиБ (страница,
потолок 1 МиБ) и 0,4 МиБ (`/robots.txt`, потолок 4 КиБ); они же с возвращённым
`aiter_bytes()`: 141,5 и 141,6 МиБ. Порог стоит между замерами с запасом
примерно в семь раз в обе стороны и НЕ является утверждением о точной
величине — точная зависит от стратегии роста `bytearray` и от версии `httpx`
(см. докстринг модуля)."""


def gzip_of_zeros(size: int) -> bytes:
    """gzip огромного нулевого тела, не материализуя его целиком.

    `gzip.compress(bytes(size))` держал бы в памяти сцены ровно ту бомбу, от
    которой сцена защищает код, — и мерить пик стало бы нечем."""
    compressor = zlib.compressobj(9, zlib.DEFLATED, zlib.MAX_WBITS | 16)
    out = bytearray()
    block = bytes(MIB)
    left = size
    while left > 0:
        piece = block if left >= len(block) else bytes(left)
        left -= len(piece)
        out.extend(compressor.compress(piece))
    out.extend(compressor.flush())
    return bytes(out)


def local_socket_settings(**update: object) -> Settings:
    """Настройки для сцен, ходящих на НАСТОЯЩИЙ локальный сокет.

    Отличие от `get_settings()` ровно одно и оно обязательное:
    `allow_private_addresses`. Сторож адреса назначения
    (`fetching.client.PrivateAddressGuard`) иначе отвергает `127.0.0.1` ДО
    подключения — ровно то, ради чего он написан, — и ни одна сцена этого
    модуля не дошла бы до сокета. Обе стороны этого выключателя сторожит
    `test_address_guard.py`; здесь он включён, потому что петля тут — стенд, а
    не чужая сеть.
    """
    return get_settings().model_copy(update={"allow_private_addresses": True, **update})


class RewritingTransport(httpx.AsyncHTTPTransport):
    """Настоящий сетевой транспорт, уводящий любой адрес на локальный сервер.

    Нужен только воротам: `RobotsGate._read` собирает адрес сам и всегда
    `https://`, а поднимать TLS ради проверки потолка нечем и незачем — ни на
    разбор ответа, ни на распаковку, ни на размер сетевого куска схема не
    влияет. Всё остальное здесь настоящее: сокет, h11, разбор ответа httpx.
    """

    def __init__(self, port: int) -> None:
        super().__init__()
        self._port = port

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        request.url = httpx.URL(
            f"http://127.0.0.1:{self._port}{request.url.raw_path.decode('ascii')}"
        )
        return await super().handle_async_request(request)


@pytest.fixture
def small_cap_settings() -> Settings:
    """Потолок тела 1 МиБ. Боевые 10 МиБ проверяются отдельной сценой ниже; для
    сцен про ПАМЯТЬ маленький потолок честнее — он оставляет между «держится» и
    «не держится» два порядка, а не один."""
    return local_socket_settings(max_response_bytes=MIB)


@pytest_asyncio.fixture
async def make_network_downloader(tmp_path: Path) -> AsyncIterator[Callable[..., Downloader]]:
    """Загрузчик с НАСТОЯЩИМ транспортом httpx — без подмены адреса.

    Подмена нужна только воротам (`RewritingTransport`): загрузчику адрес
    передаётся снаружи, и локальный `http://127.0.0.1:<порт>/…` он берёт как
    есть. Подменить адрес транспортом здесь нельзя вовсе — `final_url` тогда
    разошёлся бы с запрошенным хостом и каждая сцена получала бы
    `REDIRECT_OFFSITE` вместо проверяемого исхода (воспроизведено).
    """
    clients: list[httpx.AsyncClient] = []

    def factory(settings: Settings) -> Downloader:
        client = make_http_client(settings)
        clients.append(client)
        return Downloader(client, settings, FilesystemBlobStore(tmp_path))

    yield factory

    for client in clients:
        await client.aclose()


async def test_a_gzip_bomb_never_inflates_past_the_cap(serve: Serve) -> None:
    """ГЛАВНАЯ СЦЕНА, И ОНА БЕЗ ПАМЯТИ ВОВСЕ: разжато ровно `потолок + 1` байт.

    Утверждение о размере, а не об исходе: исход `RESPONSE_TOO_LARGE` был зелен
    и до починки (тело-то действительно больше потолка) — краснеет именно
    число. Замер до починки на этой же бомбе: 67 300 592 разжатых байта при
    потолке в 1 МиБ, то есть шестьдесят четыре потолка в памяти одним куском.

    `потолок + 1`, а не `потолок`: потолок превышается СТРОГО (сторож границы —
    `test_a_body_of_exactly_the_size_cap_is_accepted`), поэтому распаковщику
    заказывается ровно один байт сверх — тот, которым превышение и доказывается.
    """
    cap = MIB
    port = await serve(
        gzip_of_zeros(_BOMB_PLAIN_BYTES),
        **{"Content-Type": "text/html", "Content-Encoding": "gzip"},
    )
    async with (
        make_http_client(local_socket_settings()) as client,
        client.stream("GET", f"http://127.0.0.1:{port}/bomb") as response,
    ):
        body, exceeded = await read_body_with_cap(response, cap)

    assert exceeded is True
    assert len(body) == cap + 1, (
        "распаковано больше потолка: распаковщику не передан потолок на выход "
        "(`decompress(data, max_length)`), и один сетевой кусок развернулся целиком"
    )


async def test_a_gzip_bomb_on_a_page_is_a_named_outcome_and_not_memory(
    serve: Serve, make_network_downloader, small_cap_settings: Settings
) -> None:
    """Обещание плана дословно: «ответ больше `max_response_bytes` даёт исход, а
    не память под завязку». Здесь проверяются ОБЕ половины обещания разом, и
    вторая — на настоящем сокете со сжатым телом, где до починки она не
    выполнялась.

    Пик меряется `tracemalloc` вокруг одного вызова `fetch`; сервер сцены живёт
    в том же процессе, но держит лишь 65 КиБ сжатого тела, так что его вклад в
    пик пренебрежим. Чего замер не видит — сказано в докстринге модуля.
    """
    port = await serve(
        gzip_of_zeros(_BOMB_PLAIN_BYTES),
        **{"Content-Type": "text/html", "Content-Encoding": "gzip"},
    )
    downloader = make_network_downloader(small_cap_settings)

    tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        result = await downloader.fetch(f"http://127.0.0.1:{port}/bomb")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert result.outcome is Outcome.RESPONSE_TOO_LARGE
    assert result.blob is None, "тело, превысившее потолок, не имеет права попасть в хранилище"
    assert peak < _PEAK_CAP, (
        f"пик питоновской памяти {peak / MIB:.1f} МиБ при потолке тела "
        f"{small_cap_settings.max_response_bytes / MIB:.0f} МиБ — сжатый ответ снова "
        "разворачивается в память целым сетевым куском"
    )
    assert result.body_size == small_cap_settings.max_response_bytes + 1


async def test_the_production_cap_holds_on_a_compressed_body_too(
    serve: Serve, make_network_downloader
) -> None:
    """БОЕВОЙ потолок (10 МиБ) на сжатом ответе, без подстановки настроек.

    Пара к `test_the_production_size_cap_is_ten_mebibytes_and_it_stops_a_body_of_
    that_size`, которая берёт тот же потолок на НЕсжатом теле: та сцена
    оставалась зелёной, пока сжатый ответ проносил в память 64 МиБ, — потому и
    нужна вторая.
    """
    settings = local_socket_settings()
    port = await serve(
        gzip_of_zeros(_BOMB_PLAIN_BYTES),
        **{"Content-Type": "text/html", "Content-Encoding": "gzip"},
    )
    downloader = make_network_downloader(settings)
    result = await downloader.fetch(f"http://127.0.0.1:{port}/bomb")

    assert result.outcome is Outcome.RESPONSE_TOO_LARGE
    assert result.body_size == settings.max_response_bytes + 1


async def test_a_gzipped_page_within_the_cap_arrives_byte_for_byte(
    serve: Serve, make_network_downloader, tmp_path: Path
) -> None:
    """ОБРАТНАЯ СТОРОНА: свой распаковщик обязан отдавать РОВНО то же, что отдал
    бы `httpx`, иначе ценой потолка стала бы порча каждой сжатой страницы.

    Сверяется содержимое хранилища копий с исходным файлом побайтно, а не длина:
    именно побайтное равенство закрывает вопрос о неполном разборе gzip-потока —
    `flush()` у распаковщика мы не вызываем (почему — в докстринге
    `read_body_with_cap`), и эта сцена проверяет, что терять при этом нечего.
    """
    page = load_fixture("unit42_feed.xml")
    port = await serve(
        gzip.compress(page, 9),
        **{"Content-Type": "application/atom+xml; charset=utf-8", "Content-Encoding": "gzip"},
    )
    downloader = make_network_downloader(local_socket_settings())
    result = await downloader.fetch(f"http://127.0.0.1:{port}/feed/")

    assert result.outcome is Outcome.ACCEPTED
    assert result.blob is not None
    assert await FilesystemBlobStore(tmp_path).get(result.blob.sha256) == page
    assert result.body_size == len(page)


async def test_a_deflate_page_within_the_cap_arrives_byte_for_byte(
    serve: Serve, make_network_downloader, tmp_path: Path
) -> None:
    """Вторая объявленная кодировка — не украшение списка: она объявлена, значит
    сервер вправе её прислать, и распаковать её обязаны мы сами."""
    page = load_fixture("unit42_feed.xml")
    port = await serve(
        zlib.compress(page, 9),
        **{"Content-Type": "application/atom+xml; charset=utf-8", "Content-Encoding": "deflate"},
    )
    downloader = make_network_downloader(local_socket_settings())
    result = await downloader.fetch(f"http://127.0.0.1:{port}/feed/")

    assert result.outcome is Outcome.ACCEPTED
    assert result.blob is not None
    assert await FilesystemBlobStore(tmp_path).get(result.blob.sha256) == page


async def test_a_broken_gzip_stream_is_a_named_refusal_and_not_an_exception(
    serve: Serve, make_network_downloader
) -> None:
    """Битое сжатое тело обязано остаться ТЕМ ЖЕ отказом, что и до починки.

    До неё исключение бросал декодер `httpx` — `httpx.DecodingError`, подкласс
    `RequestError`, который загрузчик уже превращает в `source_unreachable`.
    Свой распаковщик обязан бросать то же самое: собственный тип исключения
    завёл бы второй, никем не пойманный путь наружу — ровно та поломка, которой
    была находка 4.1 аудита этапа 0.
    """
    port = await serve(
        b"\x1f\x8b" + b"\xff" * 4096,
        **{"Content-Type": "text/html", "Content-Encoding": "gzip"},
    )
    downloader = make_network_downloader(local_socket_settings())
    result = await downloader.fetch(f"http://127.0.0.1:{port}/broken")

    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.status_code is None


async def test_a_chain_of_codings_is_not_inflated_at_all(serve: Serve) -> None:
    """ЦЕПОЧКА кодировок не распаковывается — названное расхождение с `httpx`.

    `httpx` разжал бы её обеими ступенями (и обеими без потолка); мы отдаём
    сырые байты, а приёмка содержимого их отвергнет. Двойное транспортное
    сжатие в дикой природе не встречается, а распаковщик о двух ступенях —
    вторая поверхность, на которой потолок пришлось бы доказывать заново. Сцена
    закрепляет именно ВЫБОР: тело равно сырому, то есть в память не попало
    ничего сверх присланного.
    """
    raw = zlib.compress(gzip_of_zeros(_BOMB_PLAIN_BYTES), 9)
    port = await serve(raw, **{"Content-Type": "text/html", "Content-Encoding": "gzip, deflate"})
    async with (
        make_http_client(local_socket_settings()) as client,
        client.stream("GET", f"http://127.0.0.1:{port}/chained") as response,
    ):
        body, exceeded = await read_body_with_cap(response, 10 * MIB)

    assert exceeded is False
    assert bytes(body) == raw


async def test_a_gzip_bomb_on_robots_txt_is_bounded_too(
    serve: Serve, gate_factory, source, robots_settings: Settings
) -> None:
    """У ворот СВОЙ потолок (512 КиБ в бою, 4 КиБ в сценах) и та же дыра: до
    починки сжатый `/robots.txt` разворачивался в 64,2 МиБ при пике 193,8 МиБ.

    Через публичный `verdict`, а не через `_read`: обещание ворот — вердикт, и
    сцена обязана доказывать, что он тот же самый. Наблюдаемая часть отказа
    здесь совпадает до и после починки (обрезанное тело из нулей директив не
    содержит в обоих случаях), поэтому регресс ловит именно пик памяти — это и
    есть тот случай, о котором докстринг модуля говорит «сцена сторожит то, что
    может».

    Клиент собирается с разрешённым походом на непубличный адрес, хотя сторож
    увидел бы здесь `a.example` (петля прячется ЗА транспортом, `RewritingTransport`
    подменяет адрес уже внутри). Разрешение стоит затем, чтобы сцена не зависела
    от того, во что чужой резолвер превращает несуществующее имя: пойти на
    настоящий сокет она обязана при любом его ответе.
    """
    port = await serve(
        gzip_of_zeros(_BOMB_PLAIN_BYTES),
        **{"Content-Type": "text/plain", "Content-Encoding": "gzip"},
    )
    gate = gate_factory(
        client=make_http_client(
            robots_settings.model_copy(update={"allow_private_addresses": True}),
            transport=RewritingTransport(port),
        )
    )

    tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        verdict = await gate.verdict("https://a.example/blog/post", source)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert verdict.unavailable_kind == "unparsable_body"
    assert verdict.allowed is True
    assert peak < _PEAK_CAP, (
        f"пик питоновской памяти {peak / MIB:.1f} МиБ при потолке "
        f"{robots_settings.robots_max_bytes} Б — сжатый `/robots.txt` снова "
        "разворачивается в память целым сетевым куском"
    )


async def test_we_declare_exactly_the_codings_we_can_inflate() -> None:
    """Объявленное и распаковываемое обязаны совпадать, и совпадение проверяется
    ЗДЕСЬ, а не подразумевается.

    Набор `httpx` собирается из УСТАНОВЛЕННЫХ пакетов: `pip install brotli`
    молча добавил бы `br` в исходящий заголовок, а распаковщика у нас на него
    нет — тело такого ответа ушло бы в приёмку сырым. Поэтому заголовок наш, и
    он сверяется с таблицей `_INFLATED`.
    """
    declared = sorted(value.strip() for value in ACCEPT_ENCODING.split(","))
    assert declared == sorted(_INFLATED), (
        "объявленный `Accept-Encoding` разошёлся с таблицей распаковщиков: "
        f"объявлено {declared}, распаковываем {sorted(_INFLATED)}"
    )


async def test_both_the_page_and_robots_txt_declare_the_encoding_themselves(
    tmp_path: Path, gate_factory, source, robots_settings: Settings
) -> None:
    """Заголовок уходит ОБОИМИ путями И ставим его МЫ, а не клиент.

    Вторая половина утверждения — не придирка, и без неё сцена не стоит ничего:
    сегодняшний дефолт `httpx` — та же строка `gzip, deflate`, поэтому сверка
    ушедшего заголовка с `ACCEPT_ENCODING` зелена и при полностью удалённой
    строке из наших заголовков (воспроизведено мутацией: обе точки, 10 passed).
    Поэтому клиент здесь сперва объявляет СВОЁ и другое: если наша строка
    исчезнет, наружу уедет `identity` — то есть сжатие мы принимать перестанем
    и заметим это здесь, а не по трафику.
    """
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(
            200,
            content=load_fixture("unit42_feed.xml"),
            headers={"content-type": "application/atom+xml; charset=utf-8"},
        )

    settings = get_settings()
    page_client = make_http_client(settings, transport=httpx.MockTransport(handler))
    page_client.headers["Accept-Encoding"] = "identity"
    robots_client = make_http_client(robots_settings, transport=httpx.MockTransport(handler))
    robots_client.headers["Accept-Encoding"] = "identity"

    async with page_client:
        downloader = Downloader(page_client, settings, FilesystemBlobStore(tmp_path))
        await downloader.fetch("https://a.example/feed/")
        await gate_factory(client=robots_client).verdict("https://a.example/blog/post", source)

    assert [request.headers["accept-encoding"] for request in sent] == [
        ACCEPT_ENCODING,
        ACCEPT_ENCODING,
    ]
