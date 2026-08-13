"""Чего `Downloader` ждёт от тела, если его об этом не спросили.

`Downloader.fetch` — ТОТ САМЫЙ слой, который зовут оба места конвейера, и
единственное, чего он не может узнать из ответа, — роль адреса: кандидат в
статьи или листинг, из которого собираются адреса (`BodyExpectation`). У
параметра есть умолчание, и оно существует не ради краткости вызова, а ради
направления ошибки: забытый аргумент обязан давать БОЛЕЕ СТРОГИЙ вопрос —
вопрос страницы. Листингу лишний отказ стоит видимого исхода на один обход,
странице лишняя снисходительность — двоичного файла на полке навсегда
(`PublicationRepository.upsert` умеет только `DO NOTHING`, адрес закрыт
насовсем).

ЗАЧЕМ ОТДЕЛЬНАЯ СЦЕНА, ЕСЛИ УМОЛЧАНИЕ `classify_body` УЖЕ СТОРОЖИТСЯ. Ревью
померило: подмена умолчания в сигнатуре `Downloader.fetch` на
`BodyExpectation.LISTING` не роняла НИ ОДНОГО теста из 806 — ни один из
тридцати вызовов `downloader.fetch(url)` в сюите не подавал тела, тип которого
что-то решает (все они — HTML-страницы и настоящие ленты). Сторож на умолчание
стоял этажом ниже, у чистой функции, а голым оставалось умолчание того слоя,
через который идёт прод. Это ровно тот случай, ради которого прод-путь
сторожится отдельно от юнита.

Сеть не трогается: транспорт замощён `httpx.MockTransport`.
"""

from __future__ import annotations

import gzip
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from orion_aggregator.config import get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.classify import BodyExpectation
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.storage.filesystem import FilesystemBlobStore

pytestmark = pytest.mark.asyncio

_URL = "https://a.example/sitemap.xml.gz"

_SITEMAP_XML = (
    b'<?xml version="1.0" encoding="UTF-8"?>'
    b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
    b"<url><loc>https://a.example/blog/one</loc></url>"
    b"</urlset>"
)

COMPRESSED_SITEMAP = gzip.compress(_SITEMAP_XML)
"""Карта сайта В ТОМ ВИДЕ, В КАКОМ ЕЁ ОТДАЁТ СЕРВЕР. Тело, тип которого
РЕШАЕТ: `application/gzip` стоит в `_NOT_ARTICLE_CONTENT_TYPES`, то есть у
страницы даёт терминальный `not_an_article`, а у листинга — не даёт ничего.
Именно такого тела не было ни в одном вызове `fetch` без явного ожидания, и
потому умолчание загрузчика ничем не проверялось."""


@pytest_asyncio.fixture
async def gzip_downloader(tmp_path: Path) -> AsyncIterator[Downloader]:
    """Загрузчик поверх сервера, который на любой запрос отдаёт сжатую карту с
    заголовком `application/gzip`. Клиент собирается ПРОД-ФАБРИКОЙ
    (`make_http_client`) — параметры клиента часть проверяемого поведения."""

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, content=COMPRESSED_SITEMAP, headers={"content-type": "application/gzip"}
        )

    settings = get_settings()
    client = make_http_client(settings, transport=httpx.MockTransport(handler))
    try:
        yield Downloader(client, settings, FilesystemBlobStore(tmp_path))
    finally:
        await client.aclose()


async def test_a_fetch_that_did_not_name_its_expectation_gets_the_page_question(
    gzip_downloader: Downloader,
) -> None:
    """Умолчание `Downloader.fetch` — вопрос СТРАНИЦЫ, и проверяется он на теле,
    для которого вопрос что-то решает.

    Мутация умолчания на `BodyExpectation.LISTING` обязана ронять эту сцену:
    без неё она не роняла ни одного теста из 806, то есть умолчание слоя, через
    который идёт весь прод, не держалось ничем.
    """
    result = await gzip_downloader.fetch(_URL)

    assert result.outcome is Outcome.NOT_AN_ARTICLE
    # Тело не принято приёмкой — значит и в хранилище копий не попало: строгий
    # вопрос обязан быть строгим до конца, а не только в исходе.
    assert result.blob is None


async def test_the_same_fetch_asked_as_a_listing_reaches_the_store(
    gzip_downloader: Downloader,
) -> None:
    """Вторая половина того же предмета: ТО ЖЕ тело, ТОТ ЖЕ заголовок, тот же
    загрузчик — и приёмка листинга его принимает, а тело доезжает до хранилища
    копий, откуда его и читает сборщик (`Pipeline._collect_from_entry_point`).

    Сцена сторожит ПРОВОДКУ параметра через загрузчик: приёмка, вызванная с
    жёстко зашитым `ARTICLE` вместо переданного ожидания, роняет её здесь, а не
    только на прод-пути.
    """
    result = await gzip_downloader.fetch(_URL, expecting=BodyExpectation.LISTING)

    assert result.outcome is Outcome.ACCEPTED
    assert result.blob is not None
    assert result.blob.size == len(COMPRESSED_SITEMAP)
