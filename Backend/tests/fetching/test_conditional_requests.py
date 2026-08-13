"""У предшественника не было ни ETag, ни If-Modified-Since — ноль совпадений по
коду, — а в заголовках стоял `Cache-Control: max-age=0`: кэш отключался
намеренно. Цена в его же логах: 10 635 ответов «такая статья уже есть» против
405 новых, то есть около 96% работы и трафика впустую."""

from __future__ import annotations

import pytest

from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup, group_of
from orion_aggregator.fetching.downloader import Downloader, Validators

from .conftest import RESPONSE_ETAG, RESPONSE_LAST_MODIFIED

pytestmark = pytest.mark.asyncio

_URL = "https://a.example/feed/"

_SENT_LAST_MODIFIED = "Sat, 01 Aug 2026 09:00:00 GMT"
"""Значение, которое сервер выдал НАМ в прошлый раз и которое мы обязаны
переслать обратно дословно. Со `RESPONSE_LAST_MODIFIED` (тем, что сервер
отдаёт в этой сцене) не совпадает намеренно: совпади они, тест «отправлено то,
что хранится» проходил бы и на реализации, которая шлёт что-то своё."""


async def test_stored_validators_are_sent_as_conditional_headers(
    downloader: Downloader, recorded_requests
) -> None:
    await downloader.fetch(_URL, Validators(etag='"v1"', last_modified=_SENT_LAST_MODIFIED))
    sent = recorded_requests[-1].headers
    assert sent["if-none-match"] == '"v1"'
    assert sent["if-modified-since"] == _SENT_LAST_MODIFIED


async def test_a_weak_etag_is_sent_back_verbatim(downloader: Downloader, recorded_requests) -> None:
    """Кавычки и префикс W/ не снимаются: сервер сравнивает то, что выдал."""
    await downloader.fetch(_URL, Validators(etag='W/"v1"', last_modified=None))
    assert recorded_requests[-1].headers["if-none-match"] == 'W/"v1"'


async def test_no_validators_means_no_conditional_headers(
    downloader: Downloader, recorded_requests
) -> None:
    await downloader.fetch(_URL)
    assert "if-none-match" not in recorded_requests[-1].headers
    assert "if-modified-since" not in recorded_requests[-1].headers


async def test_cache_control_max_age_zero_is_never_sent(
    downloader: Downloader, recorded_requests
) -> None:
    """Сторож на главную поломку предшественника: он ставил этот заголовок сам."""
    await downloader.fetch(_URL, Validators(etag='"v1"', last_modified=None))
    assert "cache-control" not in recorded_requests[-1].headers


async def test_a_304_yields_the_new_outcome(downloader_304: Downloader) -> None:
    result = await downloader_304.fetch(_URL, Validators('"v1"', None))
    assert result.outcome is Outcome.NOT_MODIFIED
    assert group_of(result.outcome) is OutcomeGroup.NOT_MATERIAL


async def test_a_304_downloads_no_body_and_stores_no_blob(
    downloader_304: Downloader, tmp_path
) -> None:
    """«Тело при этом не скачивается вовсе» (Р8) — проверяется по хранилищу копий,
    а не по полю результата."""
    result = await downloader_304.fetch(_URL, Validators('"v1"', None))
    assert result.blob is None
    assert list(tmp_path.rglob("*.gz")) == []


async def test_a_normal_200_fills_the_very_directory_a_304_left_empty(
    downloader_304: Downloader, downloader: Downloader, tmp_path
) -> None:
    """КОНТРОЛЬ НЕВАКУУМНОСТИ соседнего утверждения, а не отдельное свойство.

    «Файлов .gz нет» истинно и в том случае, когда класть их некому вовсе —
    например, хранилище смотрит не в тот каталог или сцена вообще не доходит до
    записи. Поэтому обе половины проверяются в ОДНОМ И ТОМ ЖЕ каталоге и в
    одном тесте: `tmp_path` — фикстура функционального объёма, у каждого теста
    он свой, и «тот же каталог» между двумя разными тестами было бы неправдой.
    """
    assert list(tmp_path.rglob("*.gz")) == []
    assert (await downloader_304.fetch(_URL, Validators('"v1"', None))).blob is None
    assert list(tmp_path.rglob("*.gz")) == [], "ответ 304 всё-таки положил тело в хранилище"

    result = await downloader.fetch(_URL)

    assert result.outcome is Outcome.ACCEPTED
    assert len(list(tmp_path.rglob("*.gz"))) == 1, (
        "в этот каталог не кладётся ничто и при обычном 200 — проверка пустоты "
        "выше ничего не значит"
    )


async def test_a_304_without_validators_we_sent_is_an_unknown_failure(
    downloader_304: Downloader,
) -> None:
    """304 бывает только ответом на условный запрос. Закрывать задачу терминально
    по ответу, которого мы не просили, — принять мусор."""
    result = await downloader_304.fetch(_URL)
    assert result.outcome is Outcome.UNKNOWN_FAILURE


async def test_a_304_answering_a_pair_of_empty_validators_is_an_unknown_failure_too(
    downloader_304: Downloader,
) -> None:
    """ВТОРАЯ ПОЛОВИНА того же предмета, и через репозиторий она недостижима.

    Условие ветки 304 спрашивает про ФАКТИЧЕСКИ ОТПРАВЛЕННЫЕ заголовки, а не
    про `validators is None`, и разница видна ровно здесь: `Validators(None,
    None)` — объект есть, а запрос всё равно безусловный. Строку с двумя `NULL`
    не пропустит ни CHECK схемы, ни `store()`, поэтому из хранилища такой
    объект не приедет никогда — но `Downloader` принимает его от кого угодно, а
    подмена условия на `validators is None` молча объявила бы мусорный 304
    законным «нового нет» и закрыла бы задачу терминально.
    """
    result = await downloader_304.fetch(_URL, Validators(None, None))
    assert result.outcome is Outcome.UNKNOWN_FAILURE


async def test_the_response_validators_come_back_in_the_fetch_result(
    downloader: Downloader,
) -> None:
    result = await downloader.fetch(_URL)
    assert result.etag == RESPONSE_ETAG
    assert result.last_modified == RESPONSE_LAST_MODIFIED


async def test_an_etag_refreshed_by_a_304_is_returned_too(
    downloader_304_with_new_etag: Downloader,
) -> None:
    """RFC 9110 §15.4.5: сервер вправе прислать новый ETag в 304-ответе."""
    result = await downloader_304_with_new_etag.fetch(_URL, Validators('"v1"', None))
    assert (result.outcome, result.etag) == (Outcome.NOT_MODIFIED, RESPONSE_ETAG)


async def test_a_response_without_validators_reports_none_not_empty_strings(
    downloader_bare: Downloader,
) -> None:
    result = await downloader_bare.fetch(_URL)
    assert (result.etag, result.last_modified) == (None, None)
