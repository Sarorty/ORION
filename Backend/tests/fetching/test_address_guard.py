"""Сторож адреса назначения: куда мы НЕ пойдём и как это доказывается.

Ревизия этапа 1, §1.3. Клиент собран с `follow_redirects=True`, значит httpx
проходит всю цепочку внутри одного вызова, а сравнение хостов в `downloader.py`
читает `str(response.url)` — уже полученный ответ. Источник, ответивший
`302 Location: http://169.254.169.254/latest/meta-data/…`, получал настоящий GET
из доверенной сети; исход `redirect_offsite` при этом был бы отрицательным и
сцена на исходе сторожила бы НЕ ТО.

ПОЭТОМУ ГЛАВНОЕ УТВЕРЖДЕНИЕ ЗДЕСЬ — «ЗАПРОСА НЕ БЫЛО», а не «исход плохой».
Проверяется оно списком запросов, дошедших до транспорта ПОД сторожем:
`MockTransport` записывает каждый вызов, и на непубличном адресе список обязан
остаться коротким ровно на этот прыжок. Исход при этом тоже назван
(`SOURCE_UNREACHABLE`), но он вторичен и сам по себе ничего не доказал бы.

ЧТО ЗДЕСЬ ХОДИТ НА НАСТОЯЩИЙ СОКЕТ И ЗАЧЕМ. Одна пара сцен — про выключатель
`allow_private_addresses`: с умолчанием петля закрыта, с разрешением по ней
приезжает настоящий ответ настоящего сервера. Пара нужна целиком: сцена только
на запрет доказывала бы, что мы умеем отказывать, но не что после разрешения
осталось чему работать.

ЧЕГО ЭТИ СЦЕНЫ НЕ ПРОВЕРЯЮТ И НЕ МОГУТ: окно перепривязки DNS между нашей
проверкой и подключением пула. Граница защиты названа в докстринге
`fetching/client.py`; сцены проверяют то, что она обещает, и ни строкой больше.
"""

from __future__ import annotations

import ipaddress
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
import sqlalchemy as sa

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.client import (
    BlockedAddressError,
    PrivateAddressGuard,
    _forbidden_kind,
    make_http_client,
)
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.models.robots_txt import RobotsTxt
from orion_aggregator.storage.filesystem import FilesystemBlobStore

from .conftest import Serve

_ARTICLE = (
    "<html><head><title>Разбор атаки на цепочку поставок</title></head>"
    "<body><h1>Разбор атаки на цепочку поставок</h1><p>Полноценный текст "
    "статьи: он заведомо длиннее порога пустоты и не содержит ни одного "
    "маркера заглушки, поэтому приёмку по содержанию проходит.</p></body></html>"
).encode()
"""Тело, которое приёмка ПРИНИМАЕТ. Нужно обеим сторонам: на разрешённом адресе
сцена обязана получить `ACCEPTED`, иначе «прошло» и «не прошло» различались бы
не сторожем, а качеством заглушки."""

_PUBLIC_IP = "93.184.216.34"
"""Публичный адрес ЛИТЕРАЛОМ, а не именем, и это не придирка: имя пришлось бы
разрешать, то есть сцена «обычный адрес проходит» зависела бы от чужого
резолвера и была бы зелёной даже у сторожа, который пропускает всё подряд из-за
сбоя DNS. Литерал проходит проверку по существу — `is_global`."""

_METADATA_URL = "http://169.254.169.254/latest/meta-data/iam/security-credentials/"
"""Адрес службы метаданных облака — тот самый, что назван в §1.3 ревизии."""


@pytest_asyncio.fixture
async def make_guarded_downloader(
    tmp_path: Path,
) -> AsyncIterator[Callable[..., tuple[Downloader, list[httpx.Request]]]]:
    """Загрузчик прод-фабрикой плюс СПИСОК запросов, дошедших до транспорта.

    Транспорт записывает вызовы и стоит ПОД сторожем (`make_http_client`
    оборачивает и подставленный транспорт тоже — см. `PrivateAddressGuard`).
    Только так и можно доказать «запроса не было»: снаружи клиента отказ
    сторожа и отказ сети выглядят одинаково.
    """
    clients: list[httpx.AsyncClient] = []

    def factory(
        handler: Callable[[httpx.Request], httpx.Response],
        *,
        settings: Settings | None = None,
    ) -> tuple[Downloader, list[httpx.Request]]:
        seen: list[httpx.Request] = []

        def recording(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return handler(request)

        resolved = settings if settings is not None else get_settings()
        client = make_http_client(resolved, transport=httpx.MockTransport(recording))
        clients.append(client)
        return Downloader(client, resolved, FilesystemBlobStore(tmp_path)), seen

    yield factory

    for client in clients:
        await client.aclose()


def _redirect_to(target: str) -> Callable[[httpx.Request], httpx.Response]:
    """Источник, уводящий редиректом на `target`; по любому другому адресу
    отдаёт годную статью — чтобы «не дошли» отличалось от «дошли и не приняли»."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/blog/post":
            return httpx.Response(302, headers={"location": target})
        return httpx.Response(200, content=_ARTICLE, headers={"content-type": "text/html"})

    return handler


async def test_a_redirect_to_the_cloud_metadata_address_never_reaches_the_transport(
    make_guarded_downloader,
) -> None:
    """ГЛАВНАЯ СЦЕНА §1.3: второго запроса НЕ БЫЛО.

    Утверждается именно список запросов. Исход `redirect_offsite` эта сцена
    давала бы и до починки — сравнение хостов увидело бы `169.254.169.254`
    чужим хостом, — то есть сторожила бы не то: запрос к службе метаданных к
    тому моменту уже состоялся бы, и её ответ уже лежал бы в
    `fetch.response_headers`.

    Сторож ловит ВТОРОЙ прыжок, а не первый, и в этом всё дело: httpx входит в
    транспорт заново на каждом шаге цепочки, поэтому обёртка транспорта видит
    адрес, которого в запросе загрузчика не было вовсе.
    """
    downloader, seen = make_guarded_downloader(_redirect_to(_METADATA_URL))
    result = await downloader.fetch("https://a.example/blog/post")

    assert [str(request.url) for request in seen] == ["https://a.example/blog/post"], (
        "запрос к службе метаданных облака состоялся: сторож не сработал на прыжке редиректа"
    )
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.status_code is None, "статус внутреннего сервиса попал в строку загрузки"
    assert result.headers == {}, "заголовки внутреннего сервиса попали в строку загрузки"
    assert result.blob is None


async def test_a_redirect_to_a_private_address_never_reaches_the_transport(
    make_guarded_downloader,
) -> None:
    """Вторая половина §1.3 — «внутренний адрес контура», а не только облако.

    `10.0.0.7` не link-local и не петля: он закрывается общим `is_private`,
    и без него сторож защищал бы ровно от одного знаменитого адреса.
    """
    downloader, seen = make_guarded_downloader(_redirect_to("http://10.0.0.7/admin/status"))
    result = await downloader.fetch("https://a.example/blog/post")

    assert [str(request.url) for request in seen] == ["https://a.example/blog/post"]
    assert result.outcome is Outcome.SOURCE_UNREACHABLE


async def test_a_name_that_resolves_to_the_loopback_is_refused_as_well(
    make_guarded_downloader,
) -> None:
    """ИМЯ, А НЕ ЛИТЕРАЛ: сторож разрешает имя сам, иначе `http://localhost/…`
    и `http://metadata.google.internal/…` проходили бы насквозь.

    `localhost` выбран потому, что разрешается файлом `/etc/hosts`, а не чужим
    сервером: сцена проверяет ветку разрешения имени и при этом ни от какой
    сети не зависит.
    """
    downloader, seen = make_guarded_downloader(_redirect_to("http://localhost/admin"))
    result = await downloader.fetch("https://a.example/blog/post")

    assert [str(request.url) for request in seen] == ["https://a.example/blog/post"]
    assert result.outcome is Outcome.SOURCE_UNREACHABLE


async def test_an_ordinary_public_address_goes_through_untouched(
    make_guarded_downloader,
) -> None:
    """ОБРАТНАЯ СТОРОНА, без которой сторож стоил бы отрицательно: обычный
    внешний адрес доходит до транспорта и его тело принимается.

    Проверяются обе половины — и что запрос состоялся, и что исход прежний:
    сторож, отвергающий всё подряд, дал бы `source_unreachable` на каждом
    источнике реестра и был бы неотличим от «сеть отключили».
    """
    downloader, seen = make_guarded_downloader(
        lambda _request: httpx.Response(
            200, content=_ARTICLE, headers={"content-type": "text/html"}
        )
    )
    result = await downloader.fetch(f"http://{_PUBLIC_IP}/blog/post")

    assert [str(request.url) for request in seen] == [f"http://{_PUBLIC_IP}/blog/post"]
    assert result.outcome is Outcome.ACCEPTED
    assert result.blob is not None


async def test_the_robots_gate_stands_behind_the_very_same_guard(
    gate_factory, robots_requests: list[httpx.Request], source, session
) -> None:
    """ВОРОТА ЗАЩИЩЕНЫ ТЕМ ЖЕ И БЕЗ ЕДИНОЙ СВОЕЙ СТРОКИ.

    Ворота ходят по тому же чужому хосту (`https://<host>/robots.txt`), спрашивая
    его ДО загрузчика и не проходя через `Downloader` вовсе. Сторож, надетый
    только на страницы, оставил бы эту дверь открытой; надетый на КЛИЕНТА — он
    один на обоих (`worker.py` собирает клиент один раз и отдаёт и загрузчику, и
    воротам).

    Направление вердикта проверяется вместе с фактом отказа: `unreachable`
    означает `allowed=False` — правил мы не знаем, значит по хосту не ходим
    (RFC 9309 §2.3.1.4). Обратное («не достучались — значит можно») открыло бы
    внутренний адрес и второй раз, уже по своей воле.
    """
    gate = gate_factory()
    verdict = await gate.verdict("http://127.0.0.1/blog/post", source)

    assert robots_requests == [], "запрос `/robots.txt` ушёл на петлевой адрес"
    assert verdict.unavailable_kind == "unreachable"
    assert verdict.allowed is False

    stored = await session.execute(
        sa.select(RobotsTxt.unavailable_reason).where(RobotsTxt.host == "127.0.0.1")
    )
    assert "BlockedAddressError" in stored.scalar_one(), (
        "причина отказа не названа: в кэше ворот отказ сторожа неотличим от "
        "обычного отказа в соединении"
    )


async def test_a_scheme_that_is_not_http_never_reaches_the_transport() -> None:
    """Не-`http(s)` схема отбивается тем же сторожем и до транспорта не доходит.

    Проверяется на самом стороже, а не через `Downloader`: httpx до транспорта
    такой запрос и сам не донесёт, поэтому сцена через загрузчик была бы зелёной
    при полностью снятой проверке схемы — она сторожила бы поведение httpx.
    """
    seen: list[httpx.Request] = []

    def recording(request: httpx.Request) -> httpx.Response:  # pragma: no cover - не зовётся
        seen.append(request)
        return httpx.Response(200)

    guard = PrivateAddressGuard(httpx.MockTransport(recording), get_settings())
    with pytest.raises(BlockedAddressError):
        await guard.handle_async_request(httpx.Request("GET", "ftp://a.example/x"))

    assert seen == []


@pytest.mark.parametrize(
    ("address", "kind"),
    [
        ("127.0.0.1", "is_loopback"),
        ("::1", "is_loopback"),
        ("169.254.169.254", "is_link_local"),
        ("fe80::1", "is_link_local"),
        ("10.0.0.7", "is_private"),
        ("172.16.0.1", "is_private"),
        ("192.168.1.1", "is_private"),
        ("fc00::1", "is_private"),
        ("224.0.0.1", "is_multicast"),
        ("240.0.0.1", "is_reserved"),
        ("0.0.0.0", "is_unspecified"),
        ("100.64.0.1", "not_global"),
        ("93.184.216.34", None),
        ("1.1.1.1", None),
        ("2606:4700::1111", None),
    ],
)
def test_each_class_of_address_is_named_by_its_own_reason(address: str, kind: str | None) -> None:
    """ТАБЛИЦА КЛАССОВ АДРЕСОВ — поимённо, и с ИМЕНЕМ причины, а не с `bool`.

    Имя уезжает в текст отказа и оттуда в `robots_txt.unavailable_reason`,
    поэтому оно часть поведения, а не украшение: `169.254.169.254
    (is_link_local)` разбирается человеком, `169.254.169.254 (is_private)` —
    хуже, а «отказано» — никак.

    Две последние строки таблицы держат порядок свойств: у `169.254.169.254` и
    у `127.0.0.1` истинно ещё и `is_private`, и перестановка списка в
    `fetching/client.py` подменила бы узкую причину общей молча. `100.64.0.1`
    (RFC 6598) не подпадает ни под одно из шести свойств вовсе — его закрывает
    второе условие, `not is_global`; убери его, и общее адресное пространство
    операторов стало бы для нас публичным.
    """
    assert _forbidden_kind(ipaddress.ip_address(address)) == kind


async def test_the_loopback_is_closed_by_default_and_opens_only_by_the_setting(
    serve: Serve, tmp_path: Path
) -> None:
    """ОБЕ СТОРОНЫ ВЫКЛЮЧАТЕЛЯ НА ОДНОМ И ТОМ ЖЕ АДРЕСЕ и на настоящем сокете.

    Сервер поднят и готов ответить в обоих случаях, адрес один, отличаются
    только настройки. С умолчанием (`allow_private_addresses = False`) до сокета
    дело не доходит — исход `source_unreachable`, тела нет; с разрешением
    приезжает настоящий ответ и приёмка его принимает.

    Настоящий сокет здесь обязателен: на `MockTransport` «дошли» и «не дошли»
    различал бы только наш же список запросов, а тут различает сервер, которого
    мы не писали внутрь сцены.
    """
    port = await serve(_ARTICLE, **{"Content-Type": "text/html"})
    url = f"http://127.0.0.1:{port}/blog/post"
    guarded = get_settings()
    permitted = guarded.model_copy(update={"allow_private_addresses": True})

    async with make_http_client(guarded) as client:
        refused = await Downloader(client, guarded, FilesystemBlobStore(tmp_path)).fetch(url)
    async with make_http_client(permitted) as client:
        allowed = await Downloader(client, permitted, FilesystemBlobStore(tmp_path)).fetch(url)

    assert refused.outcome is Outcome.SOURCE_UNREACHABLE
    assert refused.status_code is None
    assert refused.blob is None
    assert allowed.outcome is Outcome.ACCEPTED, (
        "с разрешённым походом на непубличный адрес настоящий локальный сервер "
        "перестал отвечать — сторож отвергает и то, что ему разрешили"
    )
    assert allowed.status_code == 200
    assert allowed.blob is not None
