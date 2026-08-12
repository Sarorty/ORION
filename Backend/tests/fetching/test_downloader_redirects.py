"""Юнит-тесты `Downloader`, не входящие в шесть обязательных тестов брифа:
финальный адрес после редиректа, редирект на чужой хост, и порядок
перехвата исключений httpx (`ConnectTimeout` — подкласс `TimeoutException`,
см. докстринг `downloader.py`)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from orion_aggregator.config import get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.storage.filesystem import FilesystemBlobStore

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def make_downloader(
    tmp_path: Path,
) -> AsyncIterator[Callable[[Callable[[httpx.Request], httpx.Response]], Downloader]]:
    """Возвращает фабрику: обработчик MockTransport -> готовый `Downloader`.
    Закрывает ВСЕ созданные за тест клиенты по завершении, не заставляя
    каждый тест делать это вручную."""
    clients: list[httpx.AsyncClient] = []

    def factory(handler: Callable[[httpx.Request], httpx.Response]) -> Downloader:
        transport = httpx.MockTransport(handler)
        # Через прод-фабрику, а не своим конструктором: параметры клиента —
        # часть проверяемого поведения (см. tests/fetching/test_client.py).
        client = make_http_client(get_settings(), transport=transport)
        clients.append(client)
        return Downloader(client, get_settings(), FilesystemBlobStore(tmp_path))

    yield factory

    for client in clients:
        await client.aclose()


async def test_final_url_reflects_a_same_host_redirect(make_downloader) -> None:
    """`final_url` — адрес ПОСЛЕ редиректа, не адрес запроса. Это поле, ради
    которого существует вся задача (см. докстринг downloader.py, п.3)."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/old-path":
            return httpx.Response(302, headers={"location": "https://a.example/new-path"})
        return httpx.Response(
            200,
            content=(
                "<html><head><title>ok</title></head><body>"
                "<p>содержимое достаточно длинное, чтобы не быть пустым</p></body></html>"
            ).encode(),
            headers={"content-type": "text/html"},
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/old-path")
    assert result.final_url == "https://a.example/new-path"
    assert result.outcome is Outcome.ACCEPTED


async def test_a_redirect_to_a_different_host_is_flagged_offsite(make_downloader) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/moved":
            return httpx.Response(302, headers={"location": "https://parked-domain.example/"})
        return httpx.Response(200, content=b"whatever", headers={"content-type": "text/html"})

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/moved")
    assert result.outcome is Outcome.REDIRECT_OFFSITE
    assert result.blob is None
    assert result.final_url == "https://parked-domain.example/"


async def test_connect_error_maps_to_source_unreachable(make_downloader) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/down")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.blob is None
    assert result.status_code is None


async def test_connect_timeout_maps_to_source_unreachable_not_timeout(make_downloader) -> None:
    """`httpx.ConnectTimeout` — ПОДКЛАСС `httpx.TimeoutException`. Если бы
    ветка `except httpx.TimeoutException` в `Downloader.fetch` стояла раньше
    `except (httpx.ConnectError, httpx.ConnectTimeout)`, этот тест поймал бы
    исход TIMEOUT вместо правильного SOURCE_UNREACHABLE."""

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("connect timed out", request=request)

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/slow-to-connect")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE


async def test_read_timeout_maps_to_timeout(make_downloader) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("read timed out", request=request)

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/slow-to-respond")
    assert result.outcome is Outcome.TIMEOUT


async def test_an_unparsable_port_does_not_escape_as_an_exception(make_downloader) -> None:
    """Аудит этапа 0, находка 4.1 (перепроверено прогоном — заявленной в
    аудите таблицы адресов не существует, реальная поверхность узкая).

    `httpx.InvalidURL` — НЕ подкласс `httpx.RequestError`, поэтому ни одна из
    веток перехвата `Downloader.fetch` его не видела, и исключение уходило
    наружу — в `Pipeline.run_once`, где до правки убивало всю пачку задач.
    Из шестнадцати проверенных кривых адресов наружу уходят ровно два: с
    нечитаемым портом (здесь) и с незакрытой скобкой IPv6 (тест ниже);
    остальные (`'не адрес вовсе'`, `'http://exa mple.com/x'`, `'ftp://…'`,
    пустая строка) уже давали корректный `source_unreachable`.

    Исход — группа «взять не удалось», а не «извлечь не удалось»: адрес,
    который не является адресом, — это ровно то, при чём мы до источника не
    дошли, и остальные шесть кривых адресов дают тот же самый исход. Ошибка
    при этом остаётся ВИДИМОЙ (правило `fetching/classify.py`): публикация не
    создаётся, адрес берётся на следующем обходе, отказ записан в журнал.
    """

    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover - не вызывается
        raise AssertionError("до транспорта дело не доходит: адрес не разбирается")

    downloader = make_downloader(handler)
    result = await downloader.fetch("http://example.com:notaport/x")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.blob is None
    assert result.status_code is None


async def test_an_unclosed_ipv6_bracket_does_not_escape_as_an_exception(make_downloader) -> None:
    """Второй из двух реально роняющих адресов: `httpx` разбирает остаток
    `::1/x` как порт и бросает тот же `httpx.InvalidURL: Invalid port`."""

    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover - не вызывается
        raise AssertionError("до транспорта дело не доходит: адрес не разбирается")

    downloader = make_downloader(handler)
    result = await downloader.fetch("http://[::1/x")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.blob is None
