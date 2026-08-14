"""Задача 4 этапа 1 (Р5): судьбу задачи решает ТАБЛИЦА исходов, а смерть
задачи пишется в журнал отдельной стадией.

Измеренный долг этапа 0, который здесь закрывается, состоит из двух половин:

1. Исход ЛЮБОЙ группы закрывал задачу через `complete()`, а `queue.fail()`
   вызывался единственный раз — из перехвата исключения. Механизм повторов
   был мёртв: одна временная сетевая ошибка стоила адреса навсегда, потому
   что задача уходила в `done`, а публикации на полке не появлялось.
2. Переход задачи в `dead` не оставлял следа нигде, кроме `task.status`,
   который не читает ни одна строка рабочего кода вне `queue/postgres.py`.

Ни один тест этого модуля не ходит в сеть: маршруты замощены
`httpx.MockTransport` из `conftest.py`, и тесты подменяют в них только те
адреса, чей ответ им нужен.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup, group_of
from orion_aggregator.fetching.classify import BodyExpectation
from orion_aggregator.fetching.downloader import FetchResult, Validators
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

from .conftest import _Route, advance_clock_to, drain

pytestmark = pytest.mark.asyncio

_ATOM = "application/atom+xml; charset=utf-8"
_HTML = "text/html; charset=utf-8"

_ENTRY_POINT = "https://a.example/feed/"
"""Точка входа фикстуры `source` (см. `conftest.py`). Тесты подменяют её
маршрут, когда им нужна лента с одной известной ссылкой или отказ самой
ленты."""

_PAGE = "https://a.example/page/"
"""Единственная запись подменённой ленты. Адрес КАК ЕСТЬ, со слэшем: запрос
уходит по исходному адресу, а не по нормализованному (сверка 3.2, ответ 2)."""

_UNAVAILABLE = (
    b"<html><head><title>Service Unavailable</title></head>"
    b"<body><p>The service is temporarily unavailable.</p></body></html>"
)
"""Тело ответа 503. Подпись намеренно без маркеров «не найдено» и без
маркеров защиты от роботов: исход обязан определиться КОДОМ ответа
(`SOURCE_UNREACHABLE`), а не содержимым."""

_NOT_FOUND = (
    b"<html><head><title>404 Not Found</title></head><body><h1>404 Not Found</h1></body></html>"
)


def _feed_pointing_at(url: str) -> bytes:
    """Лента с ЕДИНСТВЕННОЙ записью на `url` — чтобы круг ставил ровно одну
    задачу `FETCH_PAGE` и её судьба не путалась с судьбой соседей."""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента маршрутизации исходов</title>"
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


async def _one_entry_feed_answering(http_routes, page: _Route) -> None:
    """Лента из одной записи на `_PAGE` плюс заданный ответ самой страницы."""
    http_routes[_ENTRY_POINT] = _Route(200, _ATOM, body=_feed_pointing_at(_PAGE))
    http_routes[_PAGE] = page


async def _task_of_kind(session, kind: TaskKind) -> Task:
    rows = await session.execute(
        select(Task).where(Task.kind == kind).execution_options(populate_existing=True)
    )
    return rows.scalar_one()


async def _publications(session) -> list[Publication]:
    rows = await session.execute(select(Publication))
    return list(rows.scalars().all())


async def _decisions(session) -> list[Decision]:
    rows = await session.execute(select(Decision))
    return list(rows.scalars().all())


async def _decisions_at(session, stage: PipelineStage) -> list[Decision]:
    return [decision for decision in await _decisions(session) if decision.stage == stage]


async def _crawl_the_feed(session, pipeline) -> None:
    """Первый круг: обход ленты. Ворота хоста после него закрыты, поэтому
    сразу же отматывается названный самим кругом срок — иначе следующий круг
    не взял бы поставленную задачу `FETCH_PAGE`."""
    first = await pipeline.run_once("w1")
    assert first.claimed == 1, "круг не взял задачу обхода ленты"
    assert first.next_ready_at is not None, "круг не отчитался о поставленной им задаче"
    await advance_clock_to(session, first.next_ready_at)


async def test_a_failed_fetch_sends_the_task_back_to_the_queue(
    session, pipeline, source, http_routes
):
    """Долг этапа 0: «`queue.fail()` вызывается из одного места, механизм
    повторов мёртв». Временная сетевая ошибка обязана дать повтор с растущей
    задержкой, а не `complete()`, после которого адрес не берётся никогда."""
    await _one_entry_feed_answering(http_routes, _Route(503, _HTML, body=_UNAVAILABLE))
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    before = datetime.now(UTC)
    round_result = await pipeline.run_once("w1")

    assert round_result.claimed == 1
    assert round_result.settled == 0, "задача, ушедшая в повтор, посчитана покинувшей очередь"

    task = await _task_of_kind(session, TaskKind.FETCH_PAGE)
    assert task.status == TaskStatus.READY, (
        "страница, ответившая 503, закрыта как разобранная: повтора не будет никогда"
    )
    assert task.attempts == 1
    assert task.last_outcome == Outcome.SOURCE_UNREACHABLE
    assert task.run_after > before, "повтор назначен без растущей задержки"
    assert await _publications(session) == [], "неудачная загрузка положила строку на полку"


async def test_a_not_found_page_closes_the_task_without_five_attempts(
    session, pipeline, source, http_routes
):
    """Исключение Р5 на живом конвейере, а не только в таблице: 404 закрывает
    задачу с первой попытки."""
    await _one_entry_feed_answering(http_routes, _Route(404, _HTML, body=_NOT_FOUND))
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    round_result = await pipeline.run_once("w1")

    assert round_result.claimed == 1
    assert round_result.settled == 1

    task = await _task_of_kind(session, TaskKind.FETCH_PAGE)
    assert task.status == TaskStatus.DONE, (
        "по 404 назначен повтор: пять попыток — это пять походов к чужому хосту за ничем"
    )
    assert task.attempts == 1


async def test_a_not_found_page_does_not_put_a_stub_on_the_shelf(
    session, pipeline, source, http_routes
):
    """Вторая половина того же: задача закрыта, но АДРЕС не закрыт. Строки
    публикации не появляется — иначе полка получила бы пустышку с чужим
    исходом и пустым `content_sha256`, которую нельзя переписать."""
    await _one_entry_feed_answering(http_routes, _Route(404, _HTML, body=_NOT_FOUND))
    await pipeline.enqueue_source(source)
    await _crawl_the_feed(session, pipeline)

    await pipeline.run_once("w1")

    assert await _publications(session) == [], (
        "на полке пустышка с исходом page_not_found: `upsert` умеет только "
        "`DO NOTHING`, и адрес закрыт навсегда"
    )
    # След попытки при этом сохранён целиком: потери материала нет, есть
    # отсутствие вердикта об адресе.
    fetches = await session.execute(select(Fetch).where(Fetch.url_normalized.like("%/page")))
    assert [row.outcome for row in fetches.scalars().all()] == [Outcome.PAGE_NOT_FOUND]


@pytest.mark.parametrize(
    "outcome", [o for o in Outcome if group_of(o) is OutcomeGroup.NOT_MATERIAL]
)
async def test_no_outcome_at_all_closes_the_address_of_an_entry_point(
    session, pipeline, source, downloader, monkeypatch, outcome
):
    """СТОРОЖ, который обязан пережить задачу 9. Исход «нового нет» (25-й)
    ляжет в группу «материал оказался не тем», и по формуле
    `closes_the_address` он закроет АДРЕС ТОЧКИ ВХОДА — источник, успешно
    ответивший «изменений нет», перестанет обходиться навсегда, отработав
    ровно один раз. Сегодня от этого спасает только то, что обработка
    COLLECT_LIST не создаёт публикаций; сторож проверяет это свойство прямо,
    а не полагается на дисциплину соседней задачи.

    Параметризация идёт ПО ГРУППЕ, а не по списку исходов: 25-й исход попадёт
    под неё автоматически в тот день, когда его заведут, и задача 9 не сможет
    сломать эту границу молча.
    """

    async def fetch_with_that_outcome(
        url: str,
        validators: Validators | None = None,
        *,
        expecting: BodyExpectation = BodyExpectation.ARTICLE,
    ) -> FetchResult:
        # Подпись двойника — КОПИЯ настоящей, включая `expecting`, которого он
        # не использует: конвейер называет свой вопрос приёмке явно
        # (`expecting=LISTING` у точки входа), и двойник, не принимающий этого
        # аргумента, упал бы с `TypeError` вместо того, чтобы проверять
        # маршрутизацию исходов. Сам вопрос здесь ни на что не влияет — тело не
        # разбирается вовсе, исход назначается прямо.
        #
        # Исход назначается прямо, а не подбором тела: словарь исходов группы
        # «материал оказался не тем» шире того, что умеет назвать приёмка
        # этапа 0 (`reprint`, `translation`, `future_date` она не выдаёт
        # вовсе), а сторож обязан накрывать ГРУППУ целиком.
        return FetchResult(
            outcome=outcome,
            final_url=url,
            status_code=200,
            headers={},
            blob=None,
            elapsed_ms=1,
            cascade_step="plain",
        )

    monkeypatch.setattr(downloader, "fetch", fetch_with_that_outcome)

    await pipeline.enqueue_source(source)
    first = await pipeline.run_once("w1")
    assert first.claimed == 1
    assert first.settled == 1, "исход группы «материал оказался не тем» не закрыл задачу обхода"

    assert await _publications(session) == [], (
        f"обход точки входа с исходом {outcome.value} положил строку на полку: "
        "адрес источника закрыт навсегда, и второго обхода не будет"
    )

    # Источник обходится СНОВА — вот вторая половина того же свойства.
    assert await pipeline.enqueue_source(source) is not None
    again = await drain(pipeline, session)
    assert again.claimed == 1, "источник, ответивший «не тот материал», больше не обходится"


async def test_a_failing_entry_point_is_retried_instead_of_being_forgotten(
    session, pipeline, source, http_routes
):
    """Маршрутизация касается и COLLECT_LIST, а не только страниц: до правки
    источник, чья лента ответила 503, закрывался через `complete()` и не
    опрашивался до следующего планового обхода — то есть одна сетевая ошибка
    стоила источнику целого цикла."""
    http_routes[_ENTRY_POINT] = _Route(503, _ATOM, body=_UNAVAILABLE)
    await pipeline.enqueue_source(source)

    before = datetime.now(UTC)
    round_result = await pipeline.run_once("w1")

    assert round_result.claimed == 1
    assert round_result.settled == 0, "задача обхода, ушедшая в повтор, посчитана закрытой"

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.READY, "одна сетевая ошибка стоила источнику целого цикла"
    assert task.attempts == 1
    assert task.last_outcome == Outcome.SOURCE_UNREACHABLE
    assert task.run_after > before


async def test_a_task_that_exhausted_its_attempts_writes_its_decision(
    session, pipeline, source, http_routes, settings: Settings
):
    """Р5: «после чего помечается недоставимой И ПИШЕТ РЕШЕНИЕ В ЖУРНАЛ с
    причиной». Смерть задачи была событием, не оставлявшим следа нигде, кроме
    `task.status`, который не читает ни одна строка рабочего кода вне
    `queue/postgres.py`.
    """
    assert settings.task_max_attempts > 0, (
        "тест о смерти задачи по исчерпании попыток вакуумен при нулевом пределе попыток"
    )
    http_routes[_ENTRY_POINT] = _Route(503, _ATOM, body=_UNAVAILABLE)
    await pipeline.enqueue_source(source)

    drained = await drain(pipeline, session)

    assert drained.rounds == settings.task_max_attempts, (
        "задача умерла не по исчерпании попыток, а раньше или позже"
    )
    assert drained.settled == 1, "смерть задачи, записанная самим кругом, не засчитана"

    task = await _task_of_kind(session, TaskKind.COLLECT_LIST)
    assert task.status == TaskStatus.DEAD
    assert task.attempts == settings.task_max_attempts

    deaths = await _decisions_at(session, PipelineStage.QUEUE)
    assert len(deaths) == 1, "смерть задачи записана не одним решением стадии QUEUE"
    death = deaths[0]
    assert death.outcome == Outcome.SOURCE_UNREACHABLE, (
        "в записи о смерти выдуманный исход вместо последнего известного: задача, "
        "пять раз получившая «источник не отвечает», так и записывается"
    )
    assert death.details["attempts"] == settings.task_max_attempts
    assert death.details["task_status"] == "dead"
    assert death.details["task_id"] == str(task.id)
    assert death.details["task_kind"] == TaskKind.COLLECT_LIST.value
    assert death.reason.strip()
    assert death.url_raw == source.entry_point_url, (
        f"в записи о смерти нет исходного адреса задачи: {death.url_raw!r}"
    )


async def test_the_death_of_a_task_is_recorded_at_the_queue_stage_not_at_fetch(
    session, pipeline, source, http_routes, settings: Settings
):
    """Р9 публикует рядом с долей успешных скачиваний вторую величину —
    «попыток на страницу», — и считается она ПО РЕШЕНИЯМ стадии загрузки.
    Запись о смерти задачи, поставленная на стадию FETCH, добавила бы в этот
    счёт вторую строку о той же самой попытке, которую `_process_fetch_page`
    уже записал: число попыток на страницу росло бы от того, что мы стали
    лучше отчитываться. Долю успешных скачиваний это, наоборот, не тронуло бы
    — её знаменатель считается по АДРЕСАМ, и вторая строка о том же адресе его
    не удваивает и вердикт адреса не меняет; но вторая величина на то и
    введена, чтобы рост числа попыток был виден, и портить её нельзя. Стадия
    `QUEUE` разделяет «исход попытки» и «судьбу задачи»."""
    assert settings.task_max_attempts > 0, (
        "тест о смерти задачи по исчерпании попыток вакуумен при нулевом пределе попыток"
    )
    await _one_entry_feed_answering(http_routes, _Route(503, _HTML, body=_UNAVAILABLE))
    await pipeline.enqueue_source(source)

    await drain(pipeline, session)

    task = await _task_of_kind(session, TaskKind.FETCH_PAGE)
    assert task.status == TaskStatus.DEAD

    attempts_recorded = await _decisions_at(session, PipelineStage.FETCH)
    assert len(attempts_recorded) == settings.task_max_attempts, (
        "решений стадии загрузки не столько, сколько было попыток: величина "
        "«попыток на страницу» считается именно по ним"
    )
    assert len(await _decisions_at(session, PipelineStage.QUEUE)) == 1
