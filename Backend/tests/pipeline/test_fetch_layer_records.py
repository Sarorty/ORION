"""Слой загрузок обязан помнить КАЖДУЮ попытку — включая загрузку точки
входа источника (находки аудита 5.1 и 7.5).

* **5.1** — при успешной загрузке ленты тело клалось в хранилище копий, но
  ни одна строка БД на этот блоб не ссылалась: `final_url`, `status_code`,
  `response_headers`, `elapsed_ms`, `fetched_at`, `cascade_step` — всё, что
  решение Р4 требует хранить рядом с телом, — для лент не сохранялось
  нигде. Единственным следом оставалась строка журнала стадии COLLECT, в
  которой стоит адрес ИЗ РЕЕСТРА, а не тот, куда запрос реально ушёл, —
  то есть переезд точки входа (урок §3.5, ради которого `final_url` и
  заведён) по данным не восстанавливался. Дефект безусловен: он возникал
  при ЛЮБОЙ успешной загрузке ленты, редирект для него не нужен.
* **7.5** — содержательную часть строки `fetch` не проверял ни один из 248
  тестов: `response_headers`, `elapsed_ms` и `cascade_step` можно было
  перестать заполнять целиком, и набор оставался зелёным (схема мутацию не
  ловит: `response_headers` имеет `default=dict` и молча становится `{}`,
  остальные nullable). Цена молчания: `response_headers` — единственное
  место, где живут `etag`/`last-modified`/`content-type` ответа, а на них
  строится условный GET этапа 1, которым держится приёмочный порог
  `refetch_ratio`; `cascade_step` — единственный признак, каким шагом
  каскада получено тело; `elapsed_ms` — единственный источник для здоровья
  источника. Эти данные не переснять: страницы меняются.

Ни один тест здесь не ходит в сеть — весь HTTP замощен `httpx.MockTransport`
поверх фикстур `tests/fixtures/http/` (см. `conftest.py` этого пакета).
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.source import Source

from .conftest import _load_fixture, _Route, drain

pytestmark = pytest.mark.asyncio

_ATOM = "application/atom+xml; charset=utf-8"

_FEED_NORMALIZED = "https://a.example/feed"
"""Нормализованная форма точки входа фикстуры `source` (её
`entry_point_url` — `https://a.example/feed/`): `normalize_url` снимает
завершающий слэш. Ключ строки `fetch` — именно нормализованный адрес, как и
на стадии FETCH_PAGE."""

_ARTICLE_NORMALIZED = "https://a.example/blog/campaign-one"


async def _crawl(pipeline, session, source: Source) -> None:
    """Полный обход источника: цикл воркера в форме, которую предписывает Р1
    (круг, сон до названного им `next_ready_at`, остановка по `None`).

    Прежний `while await pipeline.run_once("w1"): pass` при боевом интервале
    ворот заканчивался после первого круга — до стадии FETCH_PAGE дело не
    доходило вовсе, потому что статья живёт на одном хосте с лентой.
    """
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)


async def _fetches(session, url_normalized: str) -> list[Fetch]:
    rows = await session.execute(select(Fetch).where(Fetch.url_normalized == url_normalized))
    return list(rows.scalars().all())


async def test_the_entry_point_download_leaves_a_fetch_row(session, pipeline, source, blob_store):
    """Находка 5.1: у тела ленты, лежащего в хранилище копий, обязан быть
    владелец в БД. Проверяется не только существование строки, но и то, что
    её `content_sha256` реально разрешается в хранилище: строка `fetch` без
    этого — не ссылка на тело, а обещание."""
    await _crawl(pipeline, session, source)

    rows = await _fetches(session, _FEED_NORMALIZED)
    assert len(rows) == 1
    row = rows[0]
    assert row.source_id == source.id
    assert row.outcome == Outcome.ACCEPTED
    assert row.status_code == 200
    assert row.content_sha256 is not None
    assert row.content_size
    assert await blob_store.get(row.content_sha256)
    assert row.fetched_at is not None


async def test_the_entry_point_fetch_row_records_where_the_request_really_went(
    session, pipeline, http_routes
):
    """Тот же урок §3.5, ради которого `final_url` вообще существует, но для
    ЛЕНТЫ: точка входа переехала (301 на другой адрес того же хоста), и
    единственное место, откуда потом можно узнать НОВЫЙ адрес, — строка
    `fetch`. В реестре и в журнале стоит старый: журнал стадии COLLECT
    пишет адрес из `payload` задачи.

    Хост при редиректе намеренно тот же: смену хоста `Downloader` считает
    подозрительной и отвечает `REDIRECT_OFFSITE` — здесь проверяется не
    она, а сохранение факта переезда.
    """
    moved = "https://a.example/moved-feed/"
    settled = "https://a.example/settled-feed/"
    http_routes[moved] = _Route(301, _ATOM, body=b"", extra_headers={"location": settled})
    http_routes[settled] = _Route(200, _ATOM, body=_load_fixture("unit42_feed.xml"))
    source = Source(
        name="Moved Entry Point",
        home_url="https://a.example/moved/",
        type=SourceType.FEED,
        entry_point_url=moved,
        next_crawl_at=datetime.now(UTC),
    )
    session.add(source)
    await session.flush()

    await _crawl(pipeline, session, source)

    rows = await _fetches(session, "https://a.example/moved-feed")
    assert len(rows) == 1
    # Ключ — адрес из реестра, значение — адрес, куда запрос реально пришёл.
    assert rows[0].final_url == settled
    assert rows[0].outcome == Outcome.ACCEPTED


async def test_a_failed_entry_point_download_also_leaves_a_fetch_row(
    session, pipeline, settings: Settings
):
    """Строка слоя загрузок пишется ВСЕГДА — до и независимо от исхода,
    ровно как на стадии FETCH_PAGE. Слой загрузок хранит попытки, а не
    успехи: `elapsed_ms` и заголовки неудавшейся загрузки ленты для здоровья
    источника значат не меньше удавшейся, а «писать только при успехе»
    вернуло бы слепоту ровно там, где отказ и надо видеть.

    Строк здесь СТОЛЬКО ЖЕ, СКОЛЬКО ПОПЫТОК, и это следствие задачи 4: исход
    группы «взять не удалось» больше не закрывает задачу через `complete()`, а
    возвращает её в очередь с растущей задержкой, пока не исчерпаются попытки.
    До той правки строка была ровно одна — не потому, что слой загрузок так
    устроен, а потому, что повтора не случалось вовсе. Число названо через
    `settings.task_max_attempts`, а не константой: «сколько попыток» — вопрос к
    настройке, а «каждая попытка оставила строку» — к слою загрузок.

    Содержательные поля проверяются У КАЖДОЙ строки, а не у первой из пяти, и
    это выбор, а не инерция: находка 7.5 в том и состояла, что содержимое
    строки `fetch` не проверял никто, — а полупроверенный набор строк, где
    сторожится только первая, воспроизводит ту же слепоту на всех остальных
    попытках. Каждая попытка — полноценная запись, и требовать от неё меньшего
    не за что.
    """
    protected = "https://a.example/bot-protected"
    source = Source(
        name="Protected Entry Point",
        home_url="https://a.example/protected-entry/",
        type=SourceType.FEED,
        entry_point_url=protected,
        next_crawl_at=datetime.now(UTC),
    )
    session.add(source)
    await session.flush()

    await _crawl(pipeline, session, source)

    rows = await _fetches(session, protected)
    assert [row.outcome for row in rows] == [Outcome.BOT_PROTECTION] * settings.task_max_attempts
    # Тело не принято ни на одной попытке — в хранилище ничего нет.
    assert all(row.content_sha256 is None for row in rows)
    assert [row.status_code for row in rows] == [403] * settings.task_max_attempts
    assert all(row.response_headers for row in rows)
    assert all(row.elapsed_ms is not None for row in rows)
    assert {row.cascade_step for row in rows} == {"plain"}


async def test_a_publication_points_at_the_fetch_that_produced_it(session, pipeline, source):
    """`Publication.fetch_id` — единственная связь публикации с её
    происхождением: каким запросом, с каким кодом ответа и какими заголовками
    получено то, что лежит на полке.

    Колонка и FK заведены, а в рабочем конвейере ссылка не проверялась нигде —
    ровно та же болезнь, что была у `raw_item_id` (аудит этапа 0, находка 6.2),
    и с тем же следствием: связь можно перестать проставлять, и набор остаётся
    зелёным. Восстановить её постфактум по совпадению `url_normalized` нельзя —
    строк `fetch` на один адрес со временем становится несколько (повторные
    обходы, неудачные попытки, условный GET этапа 1), и «та самая» среди них не
    определяется ничем.

    Проверяется не только сам факт ссылки, но и её содержательность: сумма тела
    в строке загрузки и на полке — одна и та же, то есть публикация ссылается на
    ТУ загрузку, из которой выросла, а не на любую строку подходящего типа.
    """
    await _crawl(pipeline, session, source)

    publications = list((await session.execute(select(Publication))).scalars().all())
    assert publications  # непусто — иначе цикл ниже проходит вакуумно
    for publication in publications:
        assert publication.fetch_id is not None
        fetch = await session.get(Fetch, publication.fetch_id)
        assert fetch is not None
        assert fetch.url_normalized == publication.url_normalized
        assert fetch.content_sha256 == publication.content_sha256
        assert fetch.outcome == publication.outcome


async def test_both_stages_keep_the_headers_elapsed_and_cascade_step(session, pipeline, source):
    """Находка 7.5, обе стадии сразу: COLLECT (после починки 5.1) и
    FETCH_PAGE. Проверяются ровно те три поля, отключение которых оставляло
    248 тестов зелёными.

    `elapsed_ms` проверяется на `is not None`, а не на «больше нуля»:
    транспорт здесь смоделирован и отвечает быстрее миллисекунды, так что
    честное значение — ноль. Мутацию это ловит всё равно: незаполненное
    поле остаётся NULL, а не нулём.
    """
    await _crawl(pipeline, session, source)

    rows = list((await session.execute(select(Fetch))).scalars().all())
    by_url = {row.url_normalized: row for row in rows}
    # Обе стадии обязаны быть представлены — иначе цикл ниже проверяет
    # только половину конвейера и проходит вакуумно.
    assert _FEED_NORMALIZED in by_url
    assert _ARTICLE_NORMALIZED in by_url

    for url_normalized, row in by_url.items():
        assert row.response_headers, f"пустые response_headers у {url_normalized}"
        # Заголовки ответа нужны целиком (etag/last-modified для условного
        # GET этапа 1), но проверяемо-обязательный среди них здесь один —
        # тот, по которому приёмка судит о типе тела.
        assert "content-type" in {name.lower() for name in row.response_headers}
        assert row.elapsed_ms is not None, f"пустой elapsed_ms у {url_normalized}"
        assert row.elapsed_ms >= 0
        assert row.cascade_step == "plain", f"пустой cascade_step у {url_normalized}"
