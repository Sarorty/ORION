"""Текст отказа в `task.last_error` — НА ПУТИ МАРШРУТИЗАЦИИ ИСХОДОВ.

Колонку завела правка находки 6.1 аудита этапа 0 ровно затем, чтобы мёртвая
задача не была неотличима от соседней мёртвой задачи с тем же исходом. Правку
закрыл тест `tests/queue/test_postgres_queue.py::test_fail_records_the_error_
text_passed_to_it` — он зовёт `q.fail(..., error=...)` НАПРЯМУЮ и доказывает,
что очередь умеет записать переданный текст. Чем пользуется этой возможностью
конвейер, он не проверяет ничем, и приёмочный прогон этапа 1 показал, чего
такой сторож стоит: `last_error IS NOT NULL` дало 0 строк из 4495 задач при 132
мёртвых четырёх разных исходов. Текст доезжал до очереди только с пути
перехвата исключения; главный путь — маршрутизация по таблице исходов — звал
`fail(task.id, worker_id, outcome, None)`, где четвёртый ПОЗИЦИОННЫЙ аргумент
это `retry_after`.

Поэтому НИ ОДИН сторож этого модуля не зовёт `fail()` сам. Каждый гоняет
конвейер по сцене (`drain`) и смотрит в колонку `task` — то есть туда же, куда
смотрит человек, разбирающий мёртвую очередь. Второй тест интерфейса очереди
здесь не нужен: он уже есть и уже пропустил этот дефект.

В сеть не ходит ничего: маршруты замощены `httpx.MockTransport` из
`conftest.py`.
"""

from __future__ import annotations

import ast
import collections
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select

from orion_aggregator import pipeline as pipeline_module
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, closes_the_task
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.classify import BodyExpectation
from orion_aggregator.fetching.downloader import FetchResult, Validators
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

from .conftest import _Route, advance_clock_to, drain

pytestmark = pytest.mark.asyncio

_ATOM = "application/atom+xml; charset=utf-8"
_HTML = "text/html; charset=utf-8"

_FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "http"

_VERDICT_TYPES = frozenset({"_TaskOutcome", "_EntryPointRun"})
"""Типы, которыми конвейер отвечает «вот исход и вот его причина». Оба —
приватные для `pipeline`, и тест лезет в них намеренно: сторож за составом
мест обязан смотреть на устройство модуля, иначе ему нечего сторожить.

СТОРОЖ ИЩЕТ ПО ИМЕНИ В УЗЛЕ ВЫЗОВА, и это его ГРАНИЦА, а не деталь
реализации: `_mk = _TaskOutcome` одной строкой присваивания выводит новое
место из-под наблюдения. Разбор границы — в докстринге `_VERDICT_SITES`; здесь
она названа затем, чтобы слово «полнота» ниже читалось с ней, а не вместо
неё."""

_ENTRY_POINT = "https://a.example/feed/"
"""Точка входа фикстуры `source` (см. `conftest.py`)."""

_PAGE = "https://a.example/page/"
"""Единственная запись подменённой ленты — адрес КАК ЕСТЬ, со слэшем: запрос
уходит по исходному адресу, а не по нормализованному."""

_PAYWALLED = (
    b"<html><head><title>401</title></head><body><p>Only for subscribers.</p></body></html>"
)
"""Тело ответа 401. Без маркеров «не найдено» и без маркеров защиты от роботов:
исход обязан определиться КОДОМ ответа, а не содержимым."""


def _feed_pointing_at(url: str) -> bytes:
    """Лента с ЕДИНСТВЕННОЙ записью на `url` — чтобы круг ставил ровно одну
    задачу `FETCH_PAGE` и её судьба не путалась с судьбой соседей."""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента сторожа текста отказа</title>"
        f"<id>{_ENTRY_POINT}</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        "<entry>"
        "<title>Единственная запись</title>"
        f'<link href="{url}" rel="alternate"/>'
        f"<id>{url}</id>"
        "<published>2026-08-01T09:00:00Z</published>"
        "</entry>"
        "</feed>"
    ).encode()


def _one_entry_feed_answering(
    http_routes: dict[str, _Route], page: _Route, *, url: str = _PAGE
) -> None:
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(url))
    http_routes[url] = page


@pytest.fixture
def make_sitemap_source(session):
    """Источник типа SITEMAP на своём хосте: ворота хоста в сценах этого файла
    не должны пересекаться с `a.example` фикстуры `source`."""

    async def make() -> Source:
        created = Source(
            name="Карта сайта, которая не карта",
            home_url="https://d.example/",
            type=SourceType.SITEMAP,
            entry_point_url="https://d.example/sitemap.xml",
            next_crawl_at=datetime.now(UTC),
        )
        session.add(created)
        await session.flush()
        return created

    return make


async def _task_of_kind(session, kind: TaskKind) -> Task:
    rows = await session.execute(
        select(Task).where(Task.kind == kind).execution_options(populate_existing=True)
    )
    return rows.scalar_one()


async def _dead_page_task(
    session, pipeline, http_routes, page: _Route, *, url: str = _PAGE
) -> Task:
    """Сцена, доведённая до конца: лента из одной записи, страница отвечает
    заданным ответом, задача исчерпывает попытки и умирает."""
    _one_entry_feed_answering(http_routes, page, url=url)
    await drain(pipeline, session)
    return await _task_of_kind(session, TaskKind.FETCH_PAGE)


@pytest.mark.parametrize("outcome", [o for o in Outcome if not closes_the_task(o)])
async def test_every_outcome_that_sends_the_task_back_writes_a_reason_to_the_queue(
    session, pipeline, source, downloader, monkeypatch, outcome
):
    """ТОТАЛЬНОСТЬ, привязанная к ТАБЛИЦЕ МАРШРУТИЗАЦИИ, а не к списку исходов:
    через `fail()` идут все исходы с `closes_the_task = False`, и параметризация
    накрывает их поимённо из самой таблицы. Исход, заведённый более поздней
    задачей и попавший в ту же ветку, окажется здесь автоматически — молча
    вернуть отказ без причины он не сможет.

    Утверждается не «текст непуст», а ЧТО ИМЕННО в тексте. Проверяются обе
    половины требования: причина несёт факты ответа (код, размер тела, тип, шаг
    каскада) И не повторяет имени исхода — оно уже стоит в соседней колонке
    `last_outcome`, и строка «unknown_failure» на его месте не отличила бы одну
    мёртвую задачу от другой ничем.
    """

    async def fetch_with_that_outcome(
        url: str,
        validators: Validators | None = None,
        *,
        expecting: BodyExpectation = BodyExpectation.ARTICLE,
    ) -> FetchResult:
        # Подпись двойника — КОПИЯ настоящей, включая `expecting`, которого он
        # не использует (тот же приём, что в `test_outcome_routing.py`). Исход
        # назначается прямо: таблица маршрутизации шире того, что умеет назвать
        # приёмка, а сторож обязан накрывать её целиком.
        return FetchResult(
            outcome=outcome,
            final_url=url,
            status_code=503,
            headers={"content-type": "text/html"},
            blob=None,
            elapsed_ms=7,
            cascade_step="plain",
            body_size=1234,
        )

    monkeypatch.setattr(downloader, "fetch", fetch_with_that_outcome)
    await pipeline.enqueue_source(source)

    await drain(pipeline, session)

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == outcome
    assert task.last_error == "HTTP 503, тело 1234 байт, тип text/html, шаг каскада plain", (
        f"исход {outcome.value} ушёл в fail() без причины или с бесполезной причиной: "
        f"{task.last_error!r}"
    )
    assert outcome.value not in task.last_error, (
        "причина повторяет имя исхода, которое и так стоит в соседней колонке"
    )


async def test_a_dead_page_says_what_the_server_answered(session, pipeline, source, http_routes):
    """Настоящая сцена целиком, без подмены загрузчика: страница отвечает 401
    (так в приёмочном прогоне отвечали 120 мёртвых задач SecurityLab.ru), и в
    очереди виден ОТВЕТ СЕРВЕРА, а не пересказ исхода.

    Строка утверждается ЦЕЛИКОМ, а не по вхождению подстроки: причина читается
    человеком в одну строку, и «в ней где-то есть 401» не то же самое, что «она
    отвечает на вопрос».
    """
    await pipeline.enqueue_source(source)
    task = await _dead_page_task(session, pipeline, http_routes, _Route(401, _HTML, _PAYWALLED))

    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == Outcome.PAYWALL
    assert task.last_error == (
        f"HTTP 401, тело {len(_PAYWALLED)} байт, тип {_HTML}, шаг каскада plain"
    )


async def test_a_redirect_that_left_the_site_names_where_it_landed(
    session, pipeline, source, http_routes
):
    """Конечный адрес — ЕДИНСТВЕННЫЙ факт, которого нет больше нигде в очереди,
    и ровно он объясняет четыре мёртвые задачи прогона: точка входа
    `secureworks.com/feed` приводила на `sophos.com/en-us`, а страницы Snyk — на
    чужой поддомен. Без него `redirect_offsite` в очереди означает «куда-то
    увело», и куда — надо идти искать в таблицу `fetch`.

    Обратная половина утверждения — в тесте выше: у ответа БЕЗ переезда
    конечного адреса в причине нет вовсе, иначе строка несла бы его всегда и
    перестала бы что-либо значить.
    """
    landing = "https://b.example/landing"
    http_routes[landing] = _Route(200, _HTML, body=b"<html><body>" + b"x" * 400 + b"</body></html>")
    await pipeline.enqueue_source(source)
    task = await _dead_page_task(
        session, pipeline, http_routes, _Route(301, _HTML, extra_headers={"location": landing})
    )

    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == Outcome.REDIRECT_OFFSITE
    assert task.last_error is not None
    assert task.last_error.endswith(f"конечный адрес {landing}"), task.last_error


@pytest.mark.parametrize(
    ("requested", "landed", "rule"),
    [
        ("https://a.example/report", "https://a.example/report/", "завершающий слэш"),
        ("http://a.example/report", "https://a.example/report", "подъём схемы http -> https"),
    ],
)
async def test_a_redirect_the_normalizer_calls_the_same_address_is_not_a_move(
    session, pipeline, source, http_routes, requested, landed, rule
):
    """Вторая половина предыдущего сторожа: конечный адрес называется только
    тогда, когда он ДРУГОЙ, и «другой» считается по нормализованным формам.

    ДВА ПРАВИЛА, А НЕ ОДНО, и оба взяты пересчётом базы прогона, а не из
    головы. Из 4495 задач 4334 имеют `requested` и `final_url`, совпадающие
    побайтно; различаются строкой, но не нормализацией, ровно шесть — пять
    точек входа лент с завершающим слэшем и одна страница с подъёмом схемы
    `http` -> `https`. Обе формы и параметризованы здесь поимённо.

    ЧЕСТНАЯ ГРАНИЦА, потому что раньше на её месте стояло неверное утверждение:
    в самом прогоне нормализация не спасла ни одной строки — все шесть
    пограничных задач завершились успешно и до `fail()` не дошли. Сторож держит
    не уже понесённую потерю, а форму, которая в корпусе ЕСТЬ и которая
    попадает в `fail()` штатно (точками входа лент в прогоне умерли secureworks
    и sekoia). Вторая половина основания — в докстринге `_response_facts`: тот
    же вопрос уже решает `Downloader` (ветка `moved`) и решает нормализацией.

    Ответ конечного адреса — интерстишиал AWS WAF из прогона: 202,
    `text/html`, `content-length: 0`. Заодно видны обе половины того, зачем
    причине факты сверх кода: без размера тела «HTTP 202» неотличимо от 202 с
    настоящим телом, а без имени заголовка защиты не видно, КТО не пустил, —
    Cloudflare и AWS WAF дают один исход, а говорить с ними человеку
    по-разному.
    """
    http_routes[landed] = _Route(
        202,
        "text/html; charset=UTF-8",
        body=b"",
        extra_headers={"x-amzn-waf-action": "challenge", "content-length": "0"},
    )
    await pipeline.enqueue_source(source)
    task = await _dead_page_task(
        session,
        pipeline,
        http_routes,
        _Route(301, _HTML, extra_headers={"location": landed}),
        url=requested,
    )

    assert task.status == TaskStatus.DEAD
    assert task.last_error == (
        "HTTP 202, тело 0 байт, тип text/html; charset=UTF-8, "
        "защита x-amzn-waf-action: challenge, шаг каскада plain"
    ), f"переезд объявлен там, где сменился только {rule}: {task.last_error!r}"


async def test_a_task_that_never_got_an_answer_says_so_instead_of_inventing_a_code(
    session, pipeline, source, http_routes
):
    """Ответа могло не быть вовсе (хост не отвечает, таймаут). Ноль в размере
    тела и код `HTTP None` были бы выдуманным замером — пустой ответ и
    отсутствие ответа это разные состояния источника."""
    await pipeline.enqueue_source(source)
    task = await _dead_page_task(
        session, pipeline, http_routes, _Route(200, _HTML, unreachable=True)
    )

    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == Outcome.SOURCE_UNREACHABLE
    assert task.last_error is not None
    assert task.last_error.startswith("ответа не было вовсе"), task.last_error
    assert "HTTP" not in task.last_error, task.last_error
    assert "тело" not in task.last_error, task.last_error


async def test_a_source_whose_type_has_no_collector_says_so_in_the_queue(
    session, pipeline, http_routes
):
    """Отказ, у которого ответа сервера нет и быть не может: к источнику не
    ходили вовсе — сборщика для его типа нет, и тело мы всё равно выбросили бы.

    Проверяется, что причина называет ТИП источника: по нему видно, какого
    сборщика не хватает, без похода в реестр.

    Соседние ветки той же природы разошлись по трём разным судьбам, и это
    названо здесь, чтобы список сторожей не выглядел произвольным:
    `_record_barren_listing` сторожится следующим тестом; запрет `robots.txt`
    не сторожится ничем и не может — он закрывает задачу через `complete()` и
    в `fail()` не попадает вовсе; `_record_missing_source` сценой недостижим —
    удалить источник, пока его задача жива, не даёт внешний ключ
    (`ondelete=RESTRICT`), поэтому его причина держится только типом
    `_TaskOutcome`, требующим `str`.
    """
    listing = Source(
        name="Источник без сборщика",
        home_url="https://c.example/",
        type=SourceType.LISTING,
        entry_point_url="https://c.example/blog/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(listing)
    await session.flush()
    await pipeline.enqueue_source(listing)

    await drain(pipeline, session)

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == Outcome.SOURCE_RULES_FAILED
    assert task.last_error == (
        "сборщика для типа источника listing нет: разбирать листинг нечем, к источнику не ходили"
    )


async def test_a_listing_that_yielded_nothing_says_what_it_lost_and_why(
    session, pipeline, source, http_routes
):
    """Отказ, у которого ответ сервера был и был ПРИНЯТ: лента пришла целой, а
    записей из неё не извлеклось ни одной. Факты ответа («HTTP 200, тело столько
    -то») здесь ничего не объясняют — они верны и у всех успешных обходов, —
    поэтому причиной идут СЛОВА РАЗБОРА: сколько записей потеряно и по каким
    причинам. Тот же разбор уезжает в журнал ОДНИМ выражением, разъехаться им
    нечем.

    Отличие от «сегодня не публиковали» — то самое, из-за которого у
    предшественника полнота сбора была 21,4%: пустая лента остаётся законным
    `accepted`, а непустая, из которой ничего не извлеклось, это сломанные
    правила разбора.
    """
    entry_without_link = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента без ссылок</title>"
        f"<id>{_ENTRY_POINT}</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        "<entry><title>Запись без ссылки</title>"
        "<published>2026-08-01T09:00:00Z</published></entry>"
        "</feed>"
    ).encode()
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=entry_without_link)
    await pipeline.enqueue_source(source)

    await drain(pipeline, session)

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == Outcome.SOURCE_RULES_FAILED
    assert task.last_error == (
        "листинг непуст, но не дал ни одной записи: записей ленты пропущено при разборе: 1; "
        "по причинам: ссылки нет вовсе: 1"
    )


async def test_a_listing_that_did_not_parse_carries_the_collectors_own_words(
    session, pipeline, make_sitemap_source, http_routes
):
    """Ветка `CollectionFailed`: ответ пришёл и был ПРИНЯТ приёмкой, а сборщик
    его не разобрал. Причина — слова сборщика, а не факты ответа: «HTTP 200,
    тело столько-то» верно и у всех успешных обходов и не объясняет ничего.

    Ветка достижима производственно из одиннадцати мест в сборщиках карты
    сайта и программного интерфейса, и до этого круга починки не была накрыта
    ничем: параметризованный сторож выше держит ВЫЗОВ `fail()` тотально (по
    таблице маршрутизации), но подменяет загрузчик и потому ни одной ветки,
    СОЧИНЯЮЩЕЙ ТЕКСТ, не проходит. Тотальность по таблице маршрутизации не
    даёт тотальности по источникам причины — вторую держит
    `test_every_place_that_makes_a_verdict_is_named_and_guarded`, и держит НЕ
    ПОЛНОСТЬЮ: место, собранное через псевдоним типа, он не видит (граница
    названа в докстринге `_VERDICT_SITES`).

    Сцена — карта сайта с чужим корнем документа: текст причины у неё
    детерминированный, без подставленного сообщения чужой библиотеки.
    """
    sitemap_source = await make_sitemap_source()
    http_routes["https://d.example/sitemap.xml"] = _Route(
        200,
        "application/xml",
        # Тело заведомо длиннее порога «почти пустого» (64 байта): иначе приёмка
        # отвергнет его раньше сборщика, и сцена проверит не ту ветку.
        body=b"<html><body>" + b"not a sitemap " * 20 + b"</body></html>",
    )
    await pipeline.enqueue_source(sitemap_source)

    await drain(pipeline, session)

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.DEAD
    assert task.last_outcome == Outcome.SOURCE_RULES_FAILED
    assert task.last_error == (
        "листинг не разобран: корень документа — 'html', а карта сайта обязана быть "
        "sitemapindex или urlset: это не карта сайта"
    )


async def test_a_robots_ban_leaves_no_trace_in_the_queue_at_all(
    session, pipeline, source, http_routes
):
    """ЕДИНСТВЕННЫЙ ИСТОЧНИК ПРИЧИНЫ, У КОТОРОГО ЧИТАТЕЛЯ НЕТ, — и это
    утверждение проверяется, а не рассказывается.

    Три докстринга (`_robots_allows`, врезка в `_process_fetch_page`, оговорка
    в `_VERDICT_SITES`) говорят, что текст отказа ворот никуда не уезжает:
    `robots_disallowed` закрывает задачу через `complete()`
    (`TERMINAL_DESPITE_GROUP`), а `complete()` ни `last_outcome`, ни
    `last_error` не пишет. Пока это утверждали только слова, оно было ровно
    того же сорта, что и снятое отсюда неверное обоснование про завершающий
    слэш. Теперь его держит прогон.

    Заодно названо состояние, неприятное само по себе: источник, целиком
    запрещённый своим `robots.txt`, в очереди неотличим от успешно обойдённого
    — `done` и две пустые колонки. Основание при этом не потеряно, оно в
    журнале решений стадии GATE; но человек, начинающий с очереди, его там не
    найдёт. Менять это здесь нельзя: судьбу исхода решает таблица
    маршрутизации, а не текст отказа.
    """
    http_routes["https://a.example/robots.txt"] = _Route(
        200, "text/plain", body=b"User-agent: *\nDisallow: /\n"
    )
    await pipeline.enqueue_source(source)

    drained = await drain(pipeline, session)
    assert drained.settled == 1, "задача, запрещённая воротами, не покинула очередь"

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.DONE, (
        "запрет robots.txt перестал закрывать задачу — текст отказа ворот теперь читаем, "
        "и у него должна появиться сцена"
    )
    assert task.last_outcome is None
    assert task.last_error is None


_VERDICT_SITES: dict[str, int] = {
    # Функция -> СКОЛЬКО РАЗ она собирает вердикт задачи (`_TaskOutcome` или
    # `_EntryPointRun`). Ключ — МЕСТО ВЫЗОВА, а не текст выражения, и это
    # исправление, а не стиль: первая редакция ключевалась текстом второго
    # аргумента, и новый источник причины, назвавший переменную `reason` (имя
    # уже занято тремя существующими), проходил мимо сторожа при зелёной сюите.
    # Тот же класс слепоты, что нашёлся в задаче 12: структурная проверка
    # обходится ИМЕНОВАНИЕМ, а не смыслом. Счёт мест именем не обходится:
    # переименовать переменную можно как угодно, а появиться из ниоткуда
    # шестнадцатому месту нельзя.
    #
    # Рядом с каждым числом — чем накрыты эти места.
    "_process_collect_list": 1,
    # Проброс наверх итога `_collect_from_entry_point`, своей причины не имеет.
    "_record_missing_source": 1,
    # Сцены нет: удалить источник у живой задачи не даёт `ondelete=RESTRICT`.
    # Причина держится обязательностью `str` в `_TaskOutcome`.
    "_record_missing_collector": 1,
    # test_a_source_whose_type_has_no_collector_says_so_in_the_queue
    "_record_barren_listing": 1,
    # test_a_listing_that_yielded_nothing_says_what_it_lost_and_why
    "_collect_from_entry_point": 8,
    # Восемь мест: два проброса (нет источника, нет сборщика), запрет ворот
    # (сцены нет и быть не может — test_a_robots_ban_leaves_no_trace_in_the_
    # queue_at_all показывает, почему), три с фактами ответа (304, неудачная
    # загрузка, успешный обход), `CollectionFailed`
    # (test_a_listing_that_did_not_parse_carries_the_collectors_own_words) и
    # проброс бесплодного листинга.
    "_process_fetch_page": 3,
    # Запрет ворот плюс два места с фактами ответа: сторожи 401, увода на чужой
    # сайт, нормализации адреса и отсутствия ответа.
}
"""Полный перечень мест, где рождается вердикт задачи, — по числу на функцию.

ЧТО ЭТОТ СТОРОЖ ЛОВИТ: появление нового места, собирающего `_TaskOutcome` или
`_EntryPointRun`, и исчезновение существующего — независимо от того, как
названы переменные внутри и как переставлены строки.

ЧЕГО ОН НЕ ЛОВИТ В ПРИНЦИПЕ, и это сказано затем, чтобы не обещать больше, чем
делается:

* ПОДМЕНУ причины в существующем месте: заменить `response_facts` на другое
  выражение можно, не меняя числа. Держит это не он, а сцены — каждая
  утверждает ТОЧНУЮ строку своей ветки, поэтому подмена краснеет там. Не
  краснеет она ровно у двух мест без сцен (нет источника, запрет ворот), и оба
  названы выше поимённо.
* причину, СОБРАННУЮ В ДРУГОМ МОДУЛЕ и приехавшую сюда готовой строкой:
  читается только `pipeline.py`.
* конструктор, ВЫЗВАННЫЙ ЧЕРЕЗ ПСЕВДОНИМ (`X = _TaskOutcome; X(...)`) или
  через `getattr`: разбор идёт по имени в узле вызова.

ТРЕТЬЕ ОГРАНИЧЕНИЕ — НЕ ТЕОРЕТИЧЕСКОЕ, И ЗДЕСЬ ОНО ПЕРЕСТАЁТ ТАК
НАЗЫВАТЬСЯ. Прежняя редакция объявляла псевдоним теоретическим на том
основании, что «сегодня в `pipeline.py` нет ни одного». Основание неверное:
оно говорит о сегодняшнем состоянии модуля, а сторож пишется против
завтрашней правки. Обход воспроизведён и стоит ОДНОЙ строки присваивания:
`_mk = _TaskOutcome` плюс новое место `return _mk(Outcome.UNKNOWN_FAILURE, '')`
— НОВЫЙ источник вердикта с ПУСТОЙ причиной — прошёл всю сюиту (1143 passed).
Пройдены при этом все три слоя защиты разом: параметризованный сторож
маршрутизации подменяет загрузчик и до ветки не доходит, своей сцены у нового
места нет по определению, а счёт мест его не видит. Контроль снят тем же
прогоном: то же место, написанное прямым именем, сторож убивает — то есть
дырка ровно в имени, и ни в чём другом.

ПОЧЕМУ ДЫРКА ОСТАВЛЕНА, А НЕ ЗАКРЫТА РАСШИРЕНИЕМ РАЗБОРА. Закрыть её значит
пойти за псевдонимами, то есть завести анализ потока данных — новый механизм
со своими слепыми зонами, которые придётся открывать той же ценой (мутациями),
и с соблазном объявить его полным, потому что он сложнее. Эта ветка дважды
выбирала «снять, а не доделать», и оба раза цена была та же: сторож, который
выглядит работающим. Здесь выбрано третье — граница НАЗВАНА и проверяема
чтением: `_VERDICT_TYPES` не должны получать псевдонимов, и появление
псевдонима видно в диффе одной строкой. Обещание сторожа от этого не растёт,
но и не врёт.

Первое ограничение (подмена причины в существующем месте) существенно и
закрыто сценами; второе (причина, собранная в другом модуле) остаётся
теоретическим по построению: вердикт задачи принадлежит конвейеру."""


async def test_every_place_that_makes_a_verdict_is_named_and_guarded():
    """ГРАНИЦА ТОТАЛЬНОСТИ, названная честно и проверяемая машиной.

    Параметризация по таблице маршрутизации доказывает, что причина доезжает
    до `fail()` при ЛЮБОМ исходе, отправляющем задачу назад. Она НЕ доказывает,
    что причину есть кому сочинить: загрузчик в ней подменён, и все двенадцать
    прогонов идут по одной и той же ветке текста. Ровно так уцелела ветка
    `CollectionFailed` — сторожа у неё не было, а сюита оставалась зелёной при
    пустом тексте.

    Поэтому места, рождающие вердикт, перечислены поимённо, а состав списка
    проверяется разбором самого модуля. КЛЮЧ — ФУНКЦИЯ И ЧИСЛО МЕСТ В НЕЙ, а не
    текст выражения: по тексту сторож обходился именованием — новый источник,
    назвавший переменную уже занятым именем `reason`, сливался с соседями и
    проходил молча (воспроизведено ревью заплатой в четыре строки при зелёной
    сюите из 1081). Что ловится и что не ловится этим ключом — в докстринге
    `_VERDICT_SITES`; там же для каждого числа назван его сторож.

    СЛОВО «ПОЛНОТА» ЗДЕСЬ НЕ УПОТРЕБЛЯЕТСЯ, и это правка, а не стиль. Сторож
    видит вызовы ПО ИМЕНИ в узле вызова, поэтому место, собранное через
    псевдоним (`_mk = _TaskOutcome`), проходит мимо него — воспроизведено, одна
    строка присваивания, 1143 passed при новом месте с ПУСТОЙ причиной. Ограда
    у этого сторожа поэтому не полная, а названная: разбор границы и разбор
    того, почему она не двигается расширением анализа, — в докстринге
    `_VERDICT_SITES`.

    Числа сравниваются СЛОВАРЯМИ целиком, а не суммой: пятнадцать мест,
    переехавшие из одной функции в другую, суммой неотличимы от пятнадцати на
    своих местах.
    """
    module = ast.parse(Path(pipeline_module.__file__).read_text(encoding="utf-8"))
    found: collections.Counter[str] = collections.Counter()
    enclosing: list[str] = []

    def walk(node: ast.AST) -> None:
        for child in ast.iter_child_nodes(node):
            named = isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef)
            if named:
                enclosing.append(child.name)
            if isinstance(child, ast.Call):
                where = enclosing[-1] if enclosing else "<модуль>"
                function = child.func
                if isinstance(function, ast.Name) and function.id in _VERDICT_TYPES:
                    # Причина — ВТОРОЕ поле обоих типов; позиционный разбор
                    # уместен именно потому, что тест обязан упасть, если поля
                    # переставят местами.
                    assert len(child.args) >= 2, (
                        f"{function.id} собран без причины, строка {child.lineno}"
                    )
                    found[where] += 1
                elif isinstance(function, ast.Attribute) and function.attr == "_replace":
                    # `verdict._replace(reason=...)` — второй законный способ
                    # родить вердикт с новой причиной, и он не проходит через
                    # конструктор. Считается наравне; сегодня таких мест нет.
                    found[where] += 1
            walk(child)
            if named:
                enclosing.pop()

    walk(module)

    assert dict(found) == _VERDICT_SITES, (
        "перечень мест, рождающих вердикт задачи, разошёлся с кодом. "
        f"Найдено: {dict(sorted(found.items()))}; объявлено: {_VERDICT_SITES}. "
        "У нового места обязан быть назван сторож — либо причина, почему его "
        "нет и быть не может"
    )
    assert closes_the_task(Outcome.ROBOTS_DISALLOWED), (
        "запрет robots.txt перестал закрывать задачу — значит его причина теперь уезжает в "
        "`task.last_error`, и у неё впервые появился читатель. Заведите сцену и снимите "
        "оговорку в `_VERDICT_SITES`"
    )


async def test_a_task_that_succeeded_after_failures_keeps_the_failed_attempt(
    session, pipeline, source, http_routes, settings: Settings
):
    """`last_outcome` и `last_error` описывают ПОСЛЕДНЮЮ ПОПЫТКУ, а не итог
    задачи, и успешное завершение их не чистит — решение, а не забывчивость
    (разбор — в докстринге `PostgresTaskQueue.fail`).

    Сторож заведён потому, что состояние читается неочевидно и уже сбило разбор
    приёмочного прогона: восемь задач Check Point стоят `status = done` при
    `last_outcome = unknown_failure`, то есть выглядят как «успешно завершена с
    отказом». Утверждается обе половины разом — статус говорит «прошла», пара
    колонок говорит «вот чего это стоило», — так что попытка «дочистить» поле
    при успехе уронит именно этот тест и прочитает, почему так не делают.

    Заодно проверяется, что при успехе `fail()` не зовётся вовсе: число попыток
    меньше предела, то есть задача закрылась `complete()`, а не исчерпала их.
    """
    _one_entry_feed_answering(http_routes, _Route(503, _HTML, body=_PAYWALLED))
    await pipeline.enqueue_source(source)

    first = await pipeline.run_once("w1")
    assert first.claimed == 1, "круг не взял задачу обхода ленты"
    assert first.next_ready_at is not None
    await advance_clock_to(session, first.next_ready_at)

    failing = await pipeline.run_once("w1")
    assert failing.claimed == 1, "круг не взял задачу страницы"
    task = await _task_of_kind(session, TaskKind.FETCH_PAGE)
    assert task.status == TaskStatus.READY, "сцена не построена: задача не ушла в повтор"
    failed_attempt_error = task.last_error
    assert failed_attempt_error is not None

    # Та же страница отвечает по-настоящему — задача проходит со второй попытки.
    http_routes[_PAGE] = _Route(200, _HTML, body=(_FIXTURES / "unit42_article_1.html").read_bytes())
    assert failing.next_ready_at is not None
    await advance_clock_to(session, failing.next_ready_at)
    succeeded = await pipeline.run_once("w1")
    assert succeeded.settled == 1, "задача не завершилась со второй попытки"

    task = await _task_of_kind(session, TaskKind.FETCH_PAGE)
    assert task.status == TaskStatus.DONE
    assert task.attempts < settings.task_max_attempts, (
        "задача исчерпала попытки, а не прошла: сцена проверяет не то, ради чего заведена"
    )
    assert task.last_outcome == Outcome.SOURCE_UNREACHABLE, (
        "исход неудавшейся попытки стёрт успехом: чем задача обошлась, больше не видно нигде"
    )
    assert task.last_error == failed_attempt_error, (
        "текст неудавшейся попытки стёрт успехом — вместе с ним пропал ранний признак "
        "деградации источника, ради которого поля и хранятся"
    )
