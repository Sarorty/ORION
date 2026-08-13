"""Переехавший адрес на живом конвейере: тело чужого адреса не попадает на
полку, а конечный адрес берётся отдельной задачей.

ЧТО ЗДЕСЬ ЗАКРЫВАЕТСЯ — главный дефект приёмочного прогона этапа 1 (разбор
коротких тел, раздел 4). Загрузчик сравнивал только ХОСТ, поэтому редирект
`/blog/<статья>` -> `/blog/` проходил молча, `classify_body` про адрес не знает
вовсе, и 148 адресов из 4300 получили тело чужого адреса. Сто один адрес Cato
Networks получил один и тот же пятимегабайтный индекс блога — одна сумма sha256
на девяносто шесть адресов, — и все они закрыты публикациями НАВСЕГДА
(`upsert` умеет только `DO NOTHING`).

Ни один тест не ходит в сеть: маршруты замощены `httpx.MockTransport` из
`conftest.py`.
"""

from __future__ import annotations

import pytest
from sqlalchemy import select

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

from .conftest import _load_fixture, _Route, advance_clock_to, drain

pytestmark = pytest.mark.asyncio

_ATOM = "application/atom+xml; charset=utf-8"
_HTML = "text/html; charset=utf-8"

_ENTRY_POINT = "https://a.example/feed/"
_MOVED_FROM = "https://a.example/blog/an-article/"
_MOVED_FROM_TOO = "https://a.example/blog/another-article/"
_INDEX = "https://a.example/blog/"

_ARTICLE = (
    "<html><head><title>Разбор атаки на цепочку поставок</title></head><body>"
    "<h1>Разбор атаки на цепочку поставок</h1><p>Полноценный текст статьи: он "
    "заведомо длиннее порога пустоты и не содержит ни одного маркера "
    "заглушки, поэтому приёмку по содержанию проходит.</p></body></html>"
).encode()
"""Тело, которое `classify_body` ПРИНИМАЕТ, — и в этом весь смысл сцены: под
запрошенным адресом его не должно принять НИЧТО, хотя само по себе оно годное.
Заглушка на его месте отвергалась бы приёмкой при любом состоянии проверки
адреса и не сторожила бы ничего."""


def _feed_pointing_at(*urls: str) -> bytes:
    entries = "".join(
        "<entry>"
        f"<title>Запись {number}</title>"
        f'<link href="{url}" rel="alternate"/>'
        f"<id>{url}</id>"
        "<published>2026-08-01T09:00:00Z</published>"
        "</entry>"
        for number, url in enumerate(urls, start=1)
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента переехавших адресов</title>"
        f"<id>{_ENTRY_POINT}</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        f"{entries}"
        "</feed>"
    ).encode()


def _redirect_to(url: str) -> _Route:
    return _Route(302, _HTML, extra_headers={"location": url})


async def _crawl_the_feed(session, pipeline) -> None:
    first = await pipeline.run_once("w1")
    assert first.claimed == 1, "круг не взял задачу обхода ленты"
    assert first.next_ready_at is not None
    await advance_clock_to(session, first.next_ready_at)


async def _fetch_tasks(session) -> list[Task]:
    rows = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE)
        .order_by(Task.created_at, Task.id)
        .execution_options(populate_existing=True)
    )
    return list(rows.scalars().all())


async def _publications(session) -> list[Publication]:
    rows = await session.execute(select(Publication))
    return list(rows.scalars().all())


async def _gate_decisions(session) -> list[Decision]:
    rows = await session.execute(select(Decision).where(Decision.stage == PipelineStage.GATE))
    return list(rows.scalars().all())


async def test_the_body_of_another_address_never_reaches_the_shelf(
    session, pipeline, source, http_routes
):
    """Дорогая половина дефекта: тело, полученное по ДРУГОМУ адресу, не имеет
    права лечь на полку под запрошенным. Строка публикации закрывает адрес
    навсегда, и переписать её нельзя."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    http_routes[_MOVED_FROM] = _redirect_to(_INDEX)
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await pipeline.run_once("w1")

    published = {row.url_normalized for row in await _publications(session)}
    assert "https://a.example/blog/an-article" not in published, (
        "тело индекса записано публикацией запрошенного адреса — адрес закрыт навсегда"
    )
    moved = await session.execute(
        select(Fetch).where(Fetch.url_normalized == "https://a.example/blog/an-article")
    )
    row = moved.scalar_one()
    assert row.outcome is Outcome.ADDRESS_MOVED
    assert row.final_url == _INDEX, "куда именно увело, не записано — разбирать будет нечем"
    assert row.content_sha256 is None, "тело чужого адреса легло в хранилище"


async def test_the_task_closes_at_once_instead_of_five_trips_for_the_same_redirect(
    session, pipeline, source, http_routes
):
    """Вторая половина маршрутизации: задача закрыта с ПЕРВОЙ попытки. Повтор
    дал бы тот же самый редирект — пять походов к чужому хосту за ничем, — а
    материал в это время уже берётся задачей на конечный адрес."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    http_routes[_MOVED_FROM] = _redirect_to(_INDEX)
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    round_result = await pipeline.run_once("w1")

    assert round_result.settled == 1
    tasks = {task.url_normalized: task for task in await _fetch_tasks(session)}
    moved = tasks["https://a.example/blog/an-article"]
    assert moved.status is TaskStatus.DONE, (
        "по переезду назначен повтор: пять попыток дадут пять раз тот же редирект"
    )
    assert moved.attempts == 1
    # `last_outcome` у закрытой задачи пуст, и это не пропуск: колонку пишет
    # `fail()`, а закрытие идёт через `complete()` — ровно как у 404. Сам исход
    # при этом не потерян: он записан строкой `fetch` и решением журнала.
    decisions = await session.execute(
        select(Decision).where(
            Decision.stage == PipelineStage.FETCH,
            Decision.url_normalized == "https://a.example/blog/an-article",
        )
    )
    reasons = [decision.reason for decision in decisions.scalars().all()]
    assert reasons == [f"страница не принят(а): адрес переехал на {_INDEX}"]


async def test_the_address_it_moved_to_is_taken_as_a_task_of_its_own(
    session, pipeline, source, http_routes
):
    """Ради чего вся правка: переехавшая статья не теряется — она берётся ПОД
    СВОИМ адресом. 13 из 148 редиректов приёмочного прогона вели на настоящую
    переехавшую статью, и отказ без продолжения потерял бы их все."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    http_routes[_MOVED_FROM] = _redirect_to("https://a.example/blog/an-article-2026/")
    http_routes["https://a.example/blog/an-article-2026/"] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await drain(pipeline, session)

    published = {row.url_normalized: row for row in await _publications(session)}
    assert set(published) == {"https://a.example/blog/an-article-2026"}, (
        "материал переехавшей статьи потерян либо записан под запрошенным адресом"
    )
    assert published["https://a.example/blog/an-article-2026"].outcome is Outcome.ACCEPTED
    assert published["https://a.example/blog/an-article-2026"].content_sha256 is not None


async def test_many_addresses_moving_to_one_place_become_one_task_not_ninety_six(
    session, pipeline, source, http_routes
):
    """Сцена Cato Networks в миниатюре: два адреса уводят на один и тот же
    индекс. Задача на индекс обязана быть ОДНА — её схлопывает уникальность
    живой задачи на адрес (Р4), — а второй отсев обязан быть виден в журнале:
    журнал ведётся по увиденным адресам, а не по поставленным задачам."""
    http_routes[_ENTRY_POINT] = _Route(
        200, _ATOM, body=_feed_pointing_at(_MOVED_FROM, _MOVED_FROM_TOO)
    )
    http_routes[_MOVED_FROM] = _redirect_to(_INDEX)
    http_routes[_MOVED_FROM_TOO] = _redirect_to(_INDEX)
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await drain(pipeline, session)

    for_index = [
        task
        for task in await _fetch_tasks(session)
        if task.url_normalized == "https://a.example/blog"
    ]
    assert len(for_index) == 1, f"на один индекс поставлено задач: {len(for_index)}"
    collapsed = [
        decision
        for decision in await _gate_decisions(session)
        if decision.outcome is Outcome.DUPLICATE_BY_URL
        and decision.url_normalized == "https://a.example/blog"
    ]
    assert len(collapsed) == 1, "второй переезд на тот же адрес отсеян молча"
    assert await _publications(session) != [], "индекс не взят вовсе — сцена не доиграна"


async def test_an_address_that_moves_a_second_time_does_not_grow_the_queue(
    session, pipeline, source, http_routes
):
    """Потолок цепочки переездов (`_MAX_REDIRECT_HOPS`).

    СЦЕНА НАМЕРЕННО НЕДЕТЕРМИНИРОВАННАЯ, и иначе её не поставить: настоящую
    цепочку редиректов httpx проходит сам и отдаёт нам конечную точку, у
    которой редиректа уже нет. Второй переезд подряд бывает ровно тогда, когда
    сайт отвечает на ОДИН И ТОТ ЖЕ адрес по-разному — так отвечал Cato Networks
    (то интерстишиал Incapsula, то редирект на индекс блога). Здесь это
    выражено сменой маршрута между кругами: первый запрос индекса вернул бы
    статью, второй возвращает редирект на главную.

    Без потолка такой сайт растил бы очередь ровно столько, сколько отвечает."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    http_routes[_MOVED_FROM] = _redirect_to(_INDEX)
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await pipeline.run_once("w1")
    http_routes[_INDEX] = _redirect_to("https://a.example/")
    http_routes["https://a.example/"] = _Route(200, _HTML, body=_ARTICLE)

    await drain(pipeline, session)

    addresses = {task.url_normalized for task in await _fetch_tasks(session)}
    assert addresses == {"https://a.example/blog/an-article", "https://a.example/blog"}, (
        f"цепочка переездов не оборвана на потолке: {sorted(addresses)}"
    )
    assert await _publications(session) == []
    capped = [
        decision
        for decision in await _gate_decisions(session)
        if decision.outcome is Outcome.SOURCE_RULES_FAILED
    ]
    assert len(capped) == 1, "обрыв цепочки не назван в журнале"
    assert "потолке" in capped[0].reason or "потолок" in capped[0].reason.lower()


async def test_a_body_that_is_only_a_markup_redirect_never_enqueues_itself(
    session, pipeline, source, http_routes
):
    """РЕДИРЕКТ РАЗМЕТКОЙ приходит тем же исходом, но конечный адрес у него
    равен запрошенному: HTTP никуда не уводил, увести пытается тело.

    Тело — настоящая фикстура Arctic Wolf с полки прогона (122 байта, один
    `<meta http-equiv="refresh">`). Задача на конечный адрес здесь означала бы
    задачу на себя саму.

    ЖУРНАЛ ПРОВЕРЯЕТСЯ НЕ ДЛЯ ПОЛНОТЫ, а потому, что второй задачи не будет и
    без этой защиты: постановку отвергла бы уникальность живой задачи на адрес
    (Р4) — задача в этот момент ещё жива. Отвергла бы МОЛЧА и с ложной записью
    «живая задача на адрес переезда уже стоит», то есть объявила бы задачу
    дублем самой себя. Проверено мутацией: без строки `moved_to.value ==
    requested` утверждение о числе задач остаётся зелёным, а утверждение о
    журнале — нет."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    http_routes[_MOVED_FROM] = _Route(
        200, _HTML, body=_load_fixture("arctic_wolf_meta_refresh.html")
    )
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await drain(pipeline, session)

    tasks = await _fetch_tasks(session)
    assert [task.url_normalized for task in tasks] == ["https://a.example/blog/an-article"], (
        "разметочный редирект поставил задачу на самого себя"
    )
    assert tasks[0].status is TaskStatus.DONE
    assert await _publications(session) == [], "заглушка-редирект легла на полку как статья"
    assert await _gate_decisions(session) == [], (
        "адрес объявлен дублем самого себя: решение ворот о собственном адресе задачи"
    )
    fetched = await session.execute(
        select(Fetch).where(Fetch.url_normalized == "https://a.example/blog/an-article")
    )
    assert [row.outcome for row in fetched.scalars().all()] == [Outcome.ADDRESS_MOVED]


async def test_an_address_that_is_already_settled_is_not_fetched_again(
    session, pipeline, source, http_routes
):
    """Ворота адреса — те же, что у ссылок листинга: адрес, по которому на
    полке уже есть публикация с терминальным исходом, второй раз не берётся.
    Здесь это сцена второго обхода: индекс взят первым проходом, а на втором
    на него уводит ещё один адрес."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    http_routes[_MOVED_FROM] = _redirect_to(_INDEX)
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)
    await drain(pipeline, session)
    assert {row.url_normalized for row in await _publications(session)} == {
        "https://a.example/blog"
    }

    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM_TOO))
    http_routes[_MOVED_FROM_TOO] = _redirect_to(_INDEX)
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    for_index = [
        task
        for task in await _fetch_tasks(session)
        if task.url_normalized == "https://a.example/blog"
    ]
    assert len(for_index) == 1, "разобранный адрес поставлен в очередь снова"
    settled_gate = [
        decision
        for decision in await _gate_decisions(session)
        if decision.outcome is Outcome.DUPLICATE_BY_URL
        and decision.url_normalized == "https://a.example/blog"
        and "разобран" in decision.reason
    ]
    assert len(settled_gate) == 1, "отказ ворот адреса не записан в журнал"


async def test_a_forbidden_destination_never_enters_the_queue(
    session, pipeline, source, http_routes
):
    """Ворота вежливости спрашиваются ДО постановки, как и для ссылок
    листинга: запрещённый владельцем сайта адрес не имеет права занимать
    очередь — разрешённым от лежания в ней он не станет."""
    http_routes["https://a.example/robots.txt"] = _Route(
        200, "text/plain; charset=utf-8", body=b"User-agent: *\nDisallow: /blog/\n"
    )
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_MOVED_FROM))
    # Запрошенный адрес лежит вне запрета, конечный — внутри него.
    http_routes["https://a.example/news/an-article/"] = _redirect_to(_INDEX)
    http_routes[_ENTRY_POINT] = _Route(
        200, _ATOM, body=_feed_pointing_at("https://a.example/news/an-article/")
    )
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await drain(pipeline, session)

    addresses = {task.url_normalized for task in await _fetch_tasks(session)}
    assert addresses == {"https://a.example/news/an-article"}, (
        f"запрещённый адрес переезда занял очередь: {sorted(addresses)}"
    )
    refusals = [
        decision
        for decision in await _gate_decisions(session)
        if decision.outcome is Outcome.ROBOTS_DISALLOWED
    ]
    assert refusals, "отказ ворот вежливости не записан в журнал"
