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

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select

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


async def test_a_redirect_that_only_added_a_trailing_slash_is_not_called_a_move(
    session, pipeline, source, http_routes
):
    """Вторая половина предыдущего сторожа, и сцена снята с настоящих данных:
    все семь мёртвых задач Check Point в приёмочном прогоне ходили на
    `.../report` и получали ответ с `.../report/` — сервер добавлял завершающий
    слэш редиректом. Сравнение строк приписало бы каждой из них переезд,
    которого не было, и «конечный адрес» стоял бы почти в каждой причине,
    перестав что-либо значить. Конечный адрес сравнивается по НОРМАЛИЗОВАННЫМ
    формам — тем же способом, каким тот же вопрос решает `Downloader`.

    Ответ — тот самый интерстишиал AWS WAF из прогона: 202, `text/html`,
    `content-length: 0`. Заодно видно вторую половину того, зачем в причине
    размер тела: без него «HTTP 202» неотличимо от 202 с настоящим телом.
    """
    requested = "https://a.example/report"
    with_slash = requested + "/"
    http_routes[with_slash] = _Route(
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
        _Route(301, _HTML, extra_headers={"location": with_slash}),
        url=requested,
    )

    assert task.status == TaskStatus.DEAD
    assert (
        task.last_error == "HTTP 202, тело 0 байт, тип text/html; charset=UTF-8, шаг каскада plain"
    ), f"переезд объявлен там, где сменился только завершающий слэш: {task.last_error!r}"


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
