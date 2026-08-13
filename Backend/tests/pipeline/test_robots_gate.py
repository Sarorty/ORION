"""Запрет — решение ВОРОТ, а не загрузки (Р7). Стадия существенна: посчитав
запрещённые адреса решениями стадии загрузки, мы получили бы метрику, которая
падает ровно оттого, что мы стали вежливее."""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import select

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskSpec, TaskStatus

from .conftest import _Route, drain

pytestmark = pytest.mark.asyncio

_ROBOTS_ALLOW_ALL = b"User-agent: *\nDisallow: /private/\n"
"""Тот `robots.txt`, который отдаёт хост в большинстве сцен этого файла:
раздел `/private/` закрыт, остальное открыто."""

_ROBOTS_DISALLOW_THE_FEED = b"User-agent: *\nDisallow: /feed\n"

_PRIVATE_PAGE = "https://a.example/private/secret/"

_FEED_WITH_A_PRIVATE_LINK = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<feed xmlns="http://www.w3.org/2005/Atom">'
    "<title>Лента с записью в закрытый раздел</title>"
    "<id>https://a.example/feed/</id>"
    "<updated>2026-08-01T12:00:00Z</updated>"
    "<entry>"
    "<title>Открытая запись</title>"
    '<link href="https://a.example/blog/campaign-one/" rel="alternate"/>'
    "<id>https://a.example/blog/campaign-one/</id>"
    "<published>2026-08-01T09:00:00Z</published>"
    "</entry>"
    "<entry>"
    "<title>Запись в закрытом разделе</title>"
    f'<link href="{_PRIVATE_PAGE}" rel="alternate"/>'
    f"<id>{_PRIVATE_PAGE}</id>"
    "<published>2026-08-01T08:00:00Z</published>"
    "</entry>"
    "</feed>"
).encode()
"""Лента источника подменена НА ТОМ ЖЕ адресе точки входа (`/feed/`), а не
заведена на новом: тест «к точке входа не ходили» проверяет отсутствие запроса
по подстроке `/feed/`, и лента на другом адресе сделала бы это утверждение
вакуумным."""


@pytest.fixture
def http_routes(http_routes: dict[str, _Route]) -> dict[str, _Route]:
    """Маршруты пакета плюс `/robots.txt`, лента с запрещённой записью и сама
    запрещённая страница.

    Страница `/private/secret/` замощена НАМЕРЕННО, хотя мы к ней не ходим:
    незамощённый адрес отдаёт 404, и «мы туда не пошли» стало бы неотличимо от
    «сходили и получили 404». Отсутствие запроса обязано быть следствием ворот,
    а не отсутствия маршрута."""
    html = "text/html; charset=utf-8"
    http_routes["https://a.example/robots.txt"] = _Route(200, "text/plain", body=_ROBOTS_ALLOW_ALL)
    http_routes["https://a.example/feed/"] = _Route(
        200, "application/atom+xml; charset=utf-8", body=_FEED_WITH_A_PRIVATE_LINK
    )
    http_routes[_PRIVATE_PAGE] = _Route(200, html, body=_load_article())
    return http_routes


def _load_article() -> bytes:
    return (
        Path(__file__).resolve().parent.parent / "fixtures" / "http" / "unit42_article_1.html"
    ).read_bytes()


async def _decisions(session) -> list[Decision]:
    found = await session.execute(select(Decision).order_by(Decision.id))
    return list(found.scalars().all())


async def _decisions_with_outcome(session, outcome: Outcome) -> list[Decision]:
    found = await session.execute(
        select(Decision).where(Decision.outcome == outcome).order_by(Decision.id)
    )
    return list(found.scalars().all())


async def _decisions_at_stages(session, stages: tuple[PipelineStage, ...]) -> list[Decision]:
    found = await session.execute(
        select(Decision).where(Decision.stage.in_(stages)).order_by(Decision.id)
    )
    return list(found.scalars().all())


async def test_a_disallowed_page_is_never_requested(session, pipeline, source, recorded_requests):
    """«Мы туда не идём» — проверяется по списку реально ушедших запросов, а не
    по исходу: исход можно поставить и после похода.

    Два утверждения, а не одно: `all(...)` по пустому списку истинно, поэтому
    конвейер, не сходивший НИКУДА (например, упавший на первой же задаче),
    прошёл бы проверку «в запрещённый раздел не ходили». Положительное
    утверждение про разрешённые адреса и есть то, что делает отрицательное
    небессмысленным."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)
    requested = [str(r.url) for r in recorded_requests]
    assert [u for u in requested if "/blog/" in u] != []
    assert [u for u in requested if "/private/" in u] == []


async def test_the_refusal_is_recorded_at_stage_gate_not_stage_fetch(session, pipeline, source):
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)
    decisions = await _decisions_with_outcome(session, Outcome.ROBOTS_DISALLOWED)
    assert [d.stage for d in decisions] == [PipelineStage.GATE]


async def test_robots_disallowed_is_terminal_and_the_task_is_closed(
    session, pipeline, queue, source, recorded_requests
):
    """Р5: повторять запрет бессмысленно — он не снимется от повтора. Задача
    закрывается через complete(), а не уходит в пять попыток.

    Задача ставится ПРЯМО, минуя обход листинга: отсев при постановке иначе не
    дал бы ей возникнуть вовсе, и тест проверял бы не ту врезку. Здесь проверяется
    именно вторая — та, что стоит перед запросом страницы.

    «Статус DONE и одна попытка» САМИ ПО СЕБЕ ворот не сторожат, и это измерено:
    снять врезку из `_process_fetch_page` — страница скачается (маршрут отдаёт
    настоящую статью), исход станет `accepted`, задача закроется тем же
    `complete()` с тем же `attempts == 1`, и утверждение о статусе останется
    зелёным. Поэтому рядом стоят три других: запроса в запрещённый раздел не
    было, решение записано с исходом `robots_disallowed`, и здоровье источника
    по этому исходу записано (Р6 требует его от КАЖДОЙ задачи)."""
    await queue.enqueue(
        TaskSpec(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://a.example/private/secret",
            host="a.example",
            url_raw=_PRIVATE_PAGE,
            payload={"url_raw": _PRIVATE_PAGE},
        )
    )
    result = await pipeline.run_once("w1")
    assert result.claimed == 1

    tasks = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE)
        .execution_options(populate_existing=True)
    )
    task = tasks.scalar_one()
    assert (task.status, task.attempts) == (TaskStatus.DONE, 1)

    requested = [str(r.url) for r in recorded_requests]
    assert [u for u in requested if u.endswith("/robots.txt")] != []
    assert [u for u in requested if "/private/" in u] == []
    assert [d.outcome for d in await _decisions(session)] == [Outcome.ROBOTS_DISALLOWED]

    # Здоровье пишется по исходу КАЖДОЙ задачи, включая ту, которую мы решили не
    # исполнять. `refresh` обязателен: счётчик двигает SQL-оператор, а объект
    # теста держит значение, прочитанное до круга.
    await session.refresh(source)
    assert source.consecutive_failures == 1


async def test_a_disallowed_entry_point_closes_the_collect_task(
    session, pipeline, source, http_routes, recorded_requests
):
    """`/feed/` запрещён: решение GATE, задача COLLECT_LIST закрыта, сети не было."""
    http_routes["https://a.example/robots.txt"] = _Route(
        200, "text/plain", body=_ROBOTS_DISALLOW_THE_FEED
    )
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")

    decisions = await _decisions_with_outcome(session, Outcome.ROBOTS_DISALLOWED)
    assert [d.stage for d in decisions] == [PipelineStage.GATE]

    tasks = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .execution_options(populate_existing=True)
    )
    assert tasks.scalar_one().status == TaskStatus.DONE

    requested = [str(r.url) for r in recorded_requests]
    assert [u for u in requested if u.endswith("/robots.txt")] != []
    assert [u for u in requested if "/feed/" in u] == []


async def test_a_disallowed_link_is_never_enqueued(session, pipeline, source):
    """Отсев при постановке — запрещённый адрес не занимает очередь."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)
    tasks = await session.execute(select(Task).where(Task.kind == TaskKind.FETCH_PAGE))
    urls = [t.url_raw for t in tasks.scalars().all()]
    assert urls != []  # разрешённая запись задачу породила — иначе проверка ниже вакуумна
    assert [u for u in urls if "/private/" in str(u)] == []


async def test_the_refusal_is_recorded_exactly_once(session, pipeline, source):
    """Мест вызова ворот два, запись — одна: отсеянный при постановке адрес
    задачи не порождает, поэтому второй записи неоткуда взяться."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)
    decisions = await _decisions_with_outcome(session, Outcome.ROBOTS_DISALLOWED)
    assert len(decisions) == 1


async def test_an_undefined_robots_txt_stops_the_source_at_the_gate(
    session, pipeline, source, http_routes, recorded_requests
):
    """Случай ThreatPost целиком: /robots.txt ответил 503, значит правил мы не
    знаем, значит к точке входа не идём (RFC 9309 §2.3.1.4). Проверяется по
    списку ушедших запросов, а не по исходу.

    Первое утверждение — положительное и обязательное: за `/robots.txt` мы
    сходили. Без него тест зеленел бы и в случае, когда конвейер не сделал
    вообще ничего, — а это совсем другое поведение с тем же следом."""
    http_routes["https://a.example/robots.txt"] = _Route(503, "text/plain", body=b"unavailable")
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")
    requested = [str(r.url) for r in recorded_requests]
    assert [u for u in requested if u.endswith("/robots.txt")] != []
    assert [u for u in requested if "/feed/" in u] == []
    assert (await _decisions(session))[-1].outcome == Outcome.ROBOTS_DISALLOWED


async def test_the_refusal_says_it_came_from_undefined_rules_not_from_a_ban(
    session, pipeline, source, http_routes
):
    """Отказ по 5xx и отказ по правилу — разные вещи для того, кто читает журнал:
    первый снимется сам, когда сервер оживёт, второй не снимется никогда без
    подписи куратора. Один исход, но причина различима."""
    http_routes["https://a.example/robots.txt"] = _Route(503, "text/plain", body=b"unavailable")
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")

    decision = (await _decisions_with_outcome(session, Outcome.ROBOTS_DISALLOWED))[-1]
    assert decision.details["robots_source"] == "unavailable"
    assert decision.details["unavailable_kind"] == "undefined_5xx"
    assert decision.details["undefined_since"] is not None


async def test_every_decision_carries_the_source_of_the_robots_verdict(
    session, pipeline, source, http_routes
):
    """`unavailable` надо ВИДЕТЬ (раздел «Интерфейсы»), а отдельной записи
    «разрешено» журнал не ведёт: он про решения об адресах. Берётся 404 —
    разрешающая недоступность: при 5xx решений стадий COLLECT и FETCH не
    возникает вовсе, потому что мы туда не идём.

    `decisions` берётся запросом, а не появляется из воздуха, и список
    проверяется на непустоту: `all(...)` по пустому списку истинно, то есть
    конвейер, не записавший НИ ОДНОГО решения, прошёл бы проверку «каждое
    решение несёт основание»."""
    http_routes["https://a.example/robots.txt"] = _Route(404, "text/plain", body=b"not found")
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    decisions = await _decisions_at_stages(session, (PipelineStage.COLLECT, PipelineStage.FETCH))
    assert decisions != []
    assert all(d.details["robots_source"] == "unavailable" for d in decisions)
