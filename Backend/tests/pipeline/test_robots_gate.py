"""Запрет — решение ВОРОТ, а не загрузки (Р7). Стадия существенна: посчитав
запрещённые адреса решениями стадии загрузки, мы получили бы метрику, которая
падает ровно оттого, что мы стали вежливее."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select, text

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.source import Source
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


# ---------------------------------------------------------------------------
# Круг починки 1: инвариант частоты, недостижимый хост, отклонённая подпись.
# ---------------------------------------------------------------------------

_POISON_MARKER = b"OTRAVLENNAYA-LENTA"
"""Маркер, на котором хранилище копий бросает `OSError` (см. `_CrashingBlobStore`
в `conftest.py`). Стоит в заголовке ленты — то есть падение случается ПОСЛЕ
вердикта ворот и до конца обработки задачи, ровно там, где откат транзакции
задачи и стирал бы запись кэша."""

_POISONED_FEED = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<feed xmlns="http://www.w3.org/2005/Atom">'
    f"<title>{_POISON_MARKER.decode()}</title>"
    "<id>https://a.example/feed/</id>"
    "<updated>2026-08-01T12:00:00Z</updated>"
    "</feed>"
).encode()

_DOWN_HOST_FEED = "https://down.example/feed/"


async def test_a_dying_task_asks_for_robots_txt_once_not_once_per_attempt(
    session, pipeline, source, http_routes, blob_store, recorded_requests, settings: Settings
):
    """Инвариант частоты: один запрос на хост за срок жизни кэша — и он держится
    даже тогда, когда задача умирает, исчерпав попытки.

    Пока запись кэша лежала в транзакции задачи, она откатывалась вместе с
    упавшей задачей: умирающая задача ходила за `/robots.txt` на КАЖДОЙ из пяти
    попыток. Измерено на продовых сессиях (пачка из пяти источников, отравлен
    второй): `{p1: 1, p2: 5, p3: 1, p4: 1, p5: 1}`. Материала это не теряет, но
    вежливость к чужому хосту — ровно то, ради чего написана вся задача, — от
    этого зависела: пять обращений вместо одного.

    Сцена держится на ДВУХ утверждениях. Первое — про число обращений; второе —
    предпосылка, без которой первое вакуумно: попыток действительно было пять, а
    не одна. Задача, закрывшаяся с первого раза, дала бы «одно обращение» и при
    полностью сломанном кэше."""
    http_routes["https://a.example/feed/"] = _Route(
        200, "application/atom+xml; charset=utf-8", body=_POISONED_FEED
    )
    blob_store.poison_marker = _POISON_MARKER

    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    tasks = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .execution_options(populate_existing=True)
    )
    task = tasks.scalar_one()
    assert (task.status, task.attempts) == (TaskStatus.DEAD, settings.task_max_attempts)

    requested = [str(r.url) for r in recorded_requests]
    assert [u for u in requested if u.endswith("/robots.txt")] == ["https://a.example/robots.txt"]


async def test_a_host_that_answers_nothing_at_all_is_stopped_at_the_gate(
    session, pipeline, http_routes, recorded_requests
):
    """Ветка «до хоста не доходит соединение» — целиком, конвейером.

    В сюите до сих пор был закреплён только 503; сетевой отказ отличается от него
    тем, что рождается исключением транспорта, а не кодом ответа, и по RFC 9309
    §2.3.1.4 значит то же самое: правил мы не знаем, значит не идём.

    Здесь же видно измеренное следствие, названное в отчёте: решений СТАДИИ
    ЗАГРУЗКИ у такого обхода НОЛЬ — то есть недоступность источника уходит из
    знаменателя метрики успешных скачиваний в наблюдения и в журнал стадии ворот.
    Утверждение про ноль строк слоя загрузок и есть это измерение, закреплённое
    прогоном, а не оставленное на память."""
    http_routes["https://down.example/robots.txt"] = _Route(0, "text/plain", unreachable=True)
    http_routes[_DOWN_HOST_FEED] = _Route(0, "text/plain", unreachable=True)
    down = Source(
        name="Источник, до которого не доходит соединение",
        home_url="https://down.example/",
        type=SourceType.FEED,
        entry_point_url=_DOWN_HOST_FEED,
        next_crawl_at=datetime.now(UTC),
    )
    session.add(down)
    await session.flush()

    await pipeline.enqueue_source(down)
    await pipeline.run_once("w1")

    decisions = await _decisions_with_outcome(session, Outcome.ROBOTS_DISALLOWED)
    assert [d.stage for d in decisions] == [PipelineStage.GATE]
    assert decisions[0].details["unavailable_kind"] == "unreachable"
    assert decisions[0].details["robots_source"] == "unavailable"
    assert decisions[0].details["undefined_since"] is not None
    assert decisions[0].reason.strip()

    fetches = await session.execute(select(Fetch).where(Fetch.source_id == down.id))
    assert list(fetches.scalars().all()) == []

    tasks = await session.execute(
        select(Task).where(Task.source_id == down.id).execution_options(populate_existing=True)
    )
    task = tasks.scalar_one()
    assert (task.status, task.attempts) == (TaskStatus.DONE, 1)

    await session.refresh(down)
    assert down.consecutive_failures == 1
    assert down.last_response_at is None  # он нам не отвечал — мы к нему не ходили

    requested = [str(r.url) for r in recorded_requests]
    assert [u for u in requested if u.endswith("/robots.txt")] != []
    assert [u for u in requested if "/feed/" in u] == []


async def test_an_unsigned_override_is_recorded_as_rejected_in_the_decision(
    session, pipeline, source, http_routes
):
    """Анонимное переопределение не действует — и ФАКТ его отклонения виден в
    журнале. Куратор, поставивший галочку и не назвавший ни причины, ни имени,
    обязан узнать, почему она не подействовала, из журнала, а не из чтения кода.

    Состояние строится В ОБХОД ORM и в обход схемы: CHECK
    `ck_sources_robots_override_is_signed` такую строку не принимает, поэтому
    ограничение снимается внутри транзакции теста (откат вернёт его на место).
    Ветка оборонительная и в проде недостижима — ровно поэтому её и нужно
    проверить прогоном: недостижимое сегодня становится достижимым от одной
    забытой миграции или ручной правки."""
    await session.execute(
        text("ALTER TABLE sources DROP CONSTRAINT ck_sources_robots_override_is_signed")
    )
    await session.execute(
        text("UPDATE sources SET robots_override = true WHERE id = :id"), {"id": source.id}
    )
    await session.refresh(source)
    http_routes["https://a.example/robots.txt"] = _Route(
        200, "text/plain", body=_ROBOTS_DISALLOW_THE_FEED
    )

    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")

    decision = (await _decisions_with_outcome(session, Outcome.ROBOTS_DISALLOWED))[-1]
    assert decision.details["robots_override_rejected"] is True
    assert decision.details["robots_source"] == "robots"


async def test_a_task_whose_source_vanished_says_so_instead_of_going_silent(
    session, pipeline, source, http_routes
):
    """Строки реестра нет, а задача есть. Ветка оборонительная: внешний ключ
    `fk_task_source_id_sources` в проде такого состояния не допускает — поэтому
    здесь он снимается внутри транзакции теста, и строка удаляется в обход схемы.

    Проверяется ровно то, ради чего ветка написана: молчания нет — есть решение с
    названным исходом, а судьбу задачи решает ТАБЛИЦА исходов (`source_rules_
    failed` возвращает задачу в очередь), а не эта ветка своим `complete()`.

    Исход спрашивается ДВАЖДЫ и в двух разных местах — в журнале и в строке
    очереди (`task.last_outcome`), — и это не дубль. Измерено: подмена
    ВОЗВРАЩАЕМОГО исхода на `unknown_failure` не меняет в журнале ничего (там
    исход пишется отдельным аргументом) и не меняет судьбы задачи (обе строки
    таблицы маршрутизации одинаковы), то есть при одной проверке проходит
    незамеченной. Цена подмены при этом настоящая: обобщённый исход тратит бюджет
    метрики `generic_outcome_share` на состояние, которое мы прекрасно называем."""
    await pipeline.enqueue_source(source)
    await session.execute(text("ALTER TABLE task DROP CONSTRAINT fk_task_source_id_sources"))
    await session.execute(text("DELETE FROM sources WHERE id = :id"), {"id": source.id})

    await pipeline.run_once("w1")

    decisions = await _decisions_with_outcome(session, Outcome.SOURCE_RULES_FAILED)
    assert len(decisions) == 1
    assert decisions[0].stage == PipelineStage.COLLECT
    assert decisions[0].source_id is None  # внешний ключ журнала указывает в пустоту
    assert decisions[0].reason.strip()

    tasks = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .execution_options(populate_existing=True)
    )
    task = tasks.scalar_one()
    assert (task.status, task.attempts) == (TaskStatus.READY, 1)
    assert task.last_outcome == Outcome.SOURCE_RULES_FAILED
