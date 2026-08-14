"""Переехавший адрес на живом конвейере: тело чужого адреса не попадает на
полку, задача закрывается с первой попытки, а за конечным адресом конвейер НЕ
ИДЁТ.

ЧТО ЗДЕСЬ ЗАКРЫВАЕТСЯ — главный дефект ПЕРВОГО прогона этапа 1, до починок
(разбор коротких тел, раздел 4). Выгрузок две, поэтому корпус назван: числа
ниже принадлежат первой. Загрузчик сравнивал только ХОСТ, поэтому редирект
`/blog/<статья>` -> `/blog/` проходил молча, `classify_body` про адрес не знает
вовсе, и 148 адресов из 4300 принятых на стадии загрузки получили тело чужого
адреса и легли публикациями. Сто сорок три из них — Cato Networks, и все они
получили один и тот же пятимегабайтный индекс блога (одна сумма sha256 на
девяносто шесть адресов); закрыты публикациями НАВСЕГДА (`upsert` умеет только
`DO NOTHING`). Во ВТОРОМ прогоне таких публикаций уже нет ни одной.

Ни один тест не ходит в сеть: маршруты замощены `httpx.MockTransport` из
`conftest.py`.
"""

from __future__ import annotations

import uuid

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


async def _all_tasks(session) -> list[Task]:
    """ВСЕ задачи, любого вида. Сторож отсутствия обязан смотреть именно так:
    ревью показало мутацией, что фильтр по `FETCH_PAGE` оставлял дыру —
    возвращённый механизм, ставящий задачу видом `COLLECT_LIST`, оставлял пакет
    зелёным при докстринге «ни одной задачи на индекс»."""
    rows = await session.execute(
        select(Task).order_by(Task.created_at, Task.id).execution_options(populate_existing=True)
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
    дал бы тот же самый редирект — пять походов к чужому хосту за ничем.

    Закрыта ЗАДАЧА, но не АДРЕС: публикации нет, поэтому на следующем обходе
    адрес возьмётся снова. Цена этого названа прямо у `Outcome.ADDRESS_MOVED`:
    во ВТОРОМ (приёмочном) прогоне 154 адреса будут запрашиваться каждый обход,
    пока источник так отвечает. Корпус назван, потому что выгрузок две, и число
    у этой цены — из второй: 148 из докстринга модуля выше принадлежит первой и
    считает другое (адреса, которые тогда ЛЕГЛИ публикациями)."""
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


async def test_the_address_it_moved_to_never_becomes_a_task_of_its_own(
    session, pipeline, source, http_routes, recorded_requests
):
    """СТОРОЖ НА ОТСУТСТВУЮЩИЙ МЕХАНИЗМ, и он здесь важнее любого из соседних.

    Первая редакция починки ставила по переезду задачу на КОНЕЧНЫЙ адрес.
    Ревью пересчитало это на настоящем корпусе: из 33 адресов назначения 11 уже
    лежали на полке, 22 стали бы новыми задачами, и 21 из них — НЕ СТАТЬЯ
    (индекс блога Cato, главная Snyk, рубрика Qualys, 18 продуктовых страниц).
    Каждая — валидный HTML без единого маркера, то есть приёмка принимает её
    безоговорочно и закрывает её адрес НАВСЕГДА. Механизм не убирал ложную
    приёмку, а переносил её: было 96 ложных приёмок одного тела под чужими
    адресами, стала бы одна — под адресом, который больше не возьмётся никогда.

    Сцена: ДВА статейных адреса, оба уводят на индекс блога, индекс — валидный
    HTML без маркеров. Требуется: ни одной задачи на индекс — ЛЮБОГО вида, не
    только страничного (ревью показало мутацией, что фильтр по виду оставлял
    дыру: механизм, ставящий задачу видом `COLLECT_LIST`, проходил молча), — ни
    одной публикации и ни одного запроса к индексу сверх тех двух, что сделал
    сам редирект.

    Цена решения названа и принята: переехавшая статья (одна на корпус, Elastic)
    вернётся только тогда, когда источник упомянет её в ленте. Пропуск обратим,
    ложная приёмка — нет."""
    http_routes[_ENTRY_POINT] = _Route(
        200, _ATOM, body=_feed_pointing_at(_MOVED_FROM, _MOVED_FROM_TOO)
    )
    http_routes[_MOVED_FROM] = _redirect_to(_INDEX)
    http_routes[_MOVED_FROM_TOO] = _redirect_to(_INDEX)
    http_routes[_INDEX] = _Route(200, _HTML, body=_ARTICLE)
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await drain(pipeline, session)

    addresses = sorted(
        f"{task.kind.value}:{task.url_normalized}" for task in await _all_tasks(session)
    )
    assert addresses == [
        "collect_list:https://a.example/feed",
        "fetch_page:https://a.example/blog/an-article",
        "fetch_page:https://a.example/blog/another-article",
    ], f"конвейер поставил задачу на адрес назначения: {addresses}"
    assert await _publications(session) == [], (
        "тело индекса блога легло на полку под своим адресом — адрес закрыт навсегда"
    )
    followed = [request for request in recorded_requests if str(request.url) == _INDEX]
    assert len(followed) == 2, (
        f"к адресу назначения ушло {len(followed)} запросов вместо двух — то есть "
        "конвейер сходил за ним отдельно, а не только следуя редиректу"
    )


async def test_an_entry_point_whose_body_is_a_markup_redirect_is_a_visible_refusal(
    session, pipeline, source, http_routes, db_probe
):
    """ТОЧКА ВХОДА, ОТДАВШАЯ РЕДИРЕКТ РАЗМЕТКОЙ, — НЕ ПУСТОЙ ЛИСТИНГ.

    Круг починки 1 обусловил эту ветку ожиданием, объяснив это тем, что
    листингу такое тело даст `ACCEPTED`, а сборщик скажет «названный отказ —
    видимый и нетерминальный». Повторное ревью прогнало сцену и показало
    обратное: пустой листинг без пропусков — законный `accepted`, задача
    закрывается `done` с первой попытки, счётчик неудач ОБНУЛЯЕТСЯ, а
    `last_accepted_at` двигается. То есть точка входа уходила из видимого
    отказа в молчаливый успех — направление, противоположное правилу этапа.

    Обусловливание снято: чтение ТЕЛА задаётся обеим ролям, и это не
    исключение, а правило модуля — подпись «страница не найдена» и маркеры
    защиты от роботов листингу задаются ровно так же. Обратное («вердикт о теле
    выносит сборщик») сказано про ЗАГОЛОВОК `Content-Type`, который ставит
    инфраструктура источника; здесь же мы читаем разметку, и она говорит прямо:
    материала тут нет, иди на другой адрес.

    Сцена проверяет ровно то, что теперь происходит: названное решение,
    неудачу в здоровье источника и неудачу в наблюдении за обходом.

    ОДНО ИЗ УТВЕРЖДЕНИЙ О ЗДОРОВЬЕ ЗДЕСЬ — УКРАШЕНИЕ, И ЭТО НАЗВАНО, А НЕ
    ЗАМОЛЧАНО. `last_accepted_at is None` в сцене ТОЧКИ ВХОДА не может упасть
    никогда: наблюдению стадии сбора `health.py` ставит `accepted=False`
    безусловно, каким бы ни был исход обхода, — то есть ни один исход точки
    входа эту метку не двигает в принципе. Замер: мутация, снимающая
    безусловность (`replace(effect, accepted=False)` → `effect`), оставляет эту
    сцену ЗЕЛЁНОЙ и роняет ровно один тест — и не одноимённый
    `test_last_accepted_at_moves_only_on_an_accepted_publication` (он зовёт
    здоровье напрямую и стадии сбора не видит), а
    `test_a_failing_page_task_through_the_pipeline_grows_the_failure_counter`.

    Утверждение оставлено, потому что читается как условие сцены, а цена его —
    строка, которая не сторожит. Различающая сила у сцены есть и лежит рядом:
    `last_response_at is not None` держит настоящее (мутация «`ADDRESS_MOVED`
    перестаёт считаться ответом» роняет эту сцену), а вместе с ним — названный
    исход решения, выросший счётчик неудач и `counts_as_failure` наблюдения.
    """
    crawl_id = uuid.uuid4()
    http_routes[_ENTRY_POINT] = _Route(
        200, _HTML, body=_load_fixture("arctic_wolf_meta_refresh.html")
    )
    await pipeline.enqueue_source(source, crawl_id=crawl_id)

    await drain(pipeline, session)

    collect = await session.execute(select(Decision).where(Decision.stage == PipelineStage.COLLECT))
    assert [decision.outcome for decision in collect.scalars().all()] == [Outcome.ADDRESS_MOVED], (
        "обход точки входа записан приёмкой: молчаливый успех вместо видимого отказа"
    )
    await session.refresh(source)
    assert source.consecutive_failures == 1, "счётчик неудач источника не вырос"
    assert source.last_accepted_at is None, (
        "источник, отдавший заглушку-редирект вместо ленты, помечен давшим материал"
    )
    assert source.last_response_at is not None, "ответ был — источник не молчал"
    observation = await db_probe.single_observation(source.id)
    assert observation.outcome == Outcome.ADDRESS_MOVED
    assert observation.counts_as_failure is True, "обход не засчитан неудачей в базовой линии"


async def test_a_body_that_is_only_a_markup_redirect_leaves_nothing_behind(
    session, pipeline, source, http_routes
):
    """РЕДИРЕКТ РАЗМЕТКОЙ приходит тем же исходом, но конечный адрес у него
    равен запрошенному: HTTP никуда не уводил, увести пытается тело.

    Тело — настоящая фикстура Arctic Wolf с полки прогона (122 байта, один
    `<meta http-equiv="refresh">`). Проверяется то же, что и у HTTP-переезда:
    задача закрыта, полка пуста, решений ворот нет вовсе — адрес не объявляется
    ни дублем, ни разобранным."""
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
        "адрес объявлен дублем или разобранным: решений ворот о нём быть не должно"
    )
    fetched = await session.execute(
        select(Fetch).where(Fetch.url_normalized == "https://a.example/blog/an-article")
    )
    assert [row.outcome for row in fetched.scalars().all()] == [Outcome.ADDRESS_MOVED]
