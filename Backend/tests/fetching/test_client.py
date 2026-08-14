"""Тесты `make_http_client` — единственного места, где для прода собирается
`httpx.AsyncClient` (аудит этапа 0, находки 6.3 и 6.4).

Смысл этих тестов не в проверке конструктора httpx, а в том, что урок §3.5
(финальный адрес после редиректа) и урок §3.4 (таймаут, из-за которого в 27,6%
случаев результат не возвращался) держатся НА КОДЕ, а не на договорённости в
докстринге: до появления фабрики `follow_redirects=True` не конструировался
нигде в `src/`, а `Settings.http_timeout_s` не читала ни одна строка `src/`.
"""

from __future__ import annotations

import httpx
import pytest

from orion_aggregator.config import get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.classify import BodyExpectation
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.storage.filesystem import FilesystemBlobStore

pytestmark = pytest.mark.asyncio


_MOVED_FROM = "https://a.example/old-path"
_MOVED_TO = "https://a.example/new-path"
_PAGE = (
    "<html><head><title>годная статья</title></head><body>"
    "<p>содержимое достаточно длинное, чтобы не быть пустым</p></body></html>"
).encode()


def _redirecting_transport() -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == _MOVED_FROM:
            return httpx.Response(301, headers={"location": _MOVED_TO})
        return httpx.Response(200, content=_PAGE, headers={"content-type": "text/html"})

    return httpx.MockTransport(handler)


async def test_client_is_built_with_the_parameters_the_downloader_depends_on() -> None:
    """Оба параметра проверяются на самом объекте клиента, а не на поведении:
    поведение проверяет тест ниже, а здесь фиксируется, что фабрика не может
    молча отдать клиент с дефолтами httpx (`follow_redirects=False`, таймаут
    5 секунд — ровно то число, которым предшественник терял 27,6% загрузок)."""
    settings = get_settings().model_copy(update={"http_timeout_s": 33.0})
    async with make_http_client(settings) as client:
        assert client.follow_redirects is True
        assert client.timeout == httpx.Timeout(33.0)


async def test_a_permanent_redirect_is_followed_and_yields_the_final_url(tmp_path) -> None:
    """Урок §3.5 на поведении: с клиентом фабрики 301 доводит до тела, и
    `final_url` — адрес ПОСЛЕ редиректа, от которого достраиваются ссылки.

    СПРАШИВАЕТСЯ ДВАЖДЫ, и это не дублирование. У страницы редирект в пределах
    хоста означает «адрес переехал» (`ADDRESS_MOVED`, см.
    `test_downloader_redirects.py`), поэтому тело под запрошенным адресом не
    принимается и по одному исходу не видно, доехало ли оно вообще. Второй
    вопрос — тот же ответ, но о ЛИСТИНГЕ, которому вопрос об адресе не
    задаётся: `ACCEPTED` здесь и означает «редирект пройден, тело получено и
    приёмку прошло». Без флага фабрики оба вопроса дают
    `SOURCE_UNREACHABLE` — см. тест ниже."""
    settings = get_settings()
    async with make_http_client(settings, transport=_redirecting_transport()) as client:
        downloader = Downloader(client, settings, FilesystemBlobStore(tmp_path))
        as_page = await downloader.fetch(_MOVED_FROM)
        as_listing = await downloader.fetch(_MOVED_FROM, expecting=BodyExpectation.LISTING)

    assert as_page.outcome is Outcome.ADDRESS_MOVED
    assert as_page.final_url == _MOVED_TO
    assert as_listing.outcome is Outcome.ACCEPTED, "редирект не довёл до тела вовсе"
    assert as_listing.final_url == _MOVED_TO


async def test_without_the_flag_the_same_redirect_becomes_source_unreachable(tmp_path) -> None:
    """Цена отсутствия флага, измеренная, а не заявленная (находка 6.4): для
    `classify_body` код 301 — просто не-2xx, то есть источник объявляется
    недостижимым, хотя он жив и переехал. Этот тест — сторож фабрики: пока он
    красен при `follow_redirects=False`, «собрать клиент руками» остаётся
    видимой ошибкой, а не тихой потерей источника."""
    settings = get_settings()
    async with httpx.AsyncClient(transport=_redirecting_transport()) as client:
        downloader = Downloader(client, settings, FilesystemBlobStore(tmp_path))
        result = await downloader.fetch(_MOVED_FROM)

    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.final_url == _MOVED_FROM
