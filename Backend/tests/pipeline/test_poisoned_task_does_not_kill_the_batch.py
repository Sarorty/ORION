"""Аудит этапа 0, находка 4.2: одна упавшая задача убивала хвост пачки.

`run_once` захватывает пачку (`_CLAIM_BATCH_SIZE = 8`) и обрабатывает задачи
одну за другой. При исключении внутри обработки он делал `rollback` и
`raise`: задачи, стоявшие в пачке ДО отравленной, уже закоммичены и не
страдают, а задачи ПОСЛЕ не обрабатываются вовсе — хотя `claim()` уже сжёг
им попытку.

Прогон до правки (5 задач на 5 хостах, отравлена вторая):

    после одного run_once:  t1 done, t2..t5 running attempts=1,
                            строк fetch = 1, decision = 1, публикаций = 1
    после 7 раундов:        t2..t5 status=dead attempts=5 last_outcome=None,
                            строк fetch по-прежнему 1

`run_after` при этом не сдвигался ни разу (`fail()` не вызывался вообще),
поэтому порядок выдачи от раунда к раунду один и тот же и отравленная задача
каждый раз оказывается впереди — хвост стареет детерминированно.

ПОЧЕМУ ЭТО ДОРОГО. У хвоста не остаётся ни строки `fetch`, ни записи в
журнале решений, ни публикации: четыре страницы теряются, не оставив следа
нигде, кроме `task.status`, который не читает ни одна строка рабочего кода
вне `queue/postgres.py`. Значит потерянное не входит НИ В ЧИСЛИТЕЛЬ, НИ В
ЗНАМЕНАТЕЛЬ приёмочных метрик: выборка, на которой считается вердикт
приёмки, становится выжившей, и метрика улучшается ровно тем, что мы
потеряли материал. Это та же по устройству молчаливая потеря, против которой
написано правило `fetching/classify.py` («при сомнении выбирай видимый
отказ») — отказ обязан быть виден в журнале и метриках, а не только в
статусе строки очереди.

Отравление здесь настоящее и ПОВТОРЯЕМОЕ: `blob_store.poison_marker`
заставляет хранилище бросать `OSError` на каждой попытке записать тело
отравленной ленты (см. `_CrashingBlobStore` в `conftest.py`). Сетевые отказы
триггером быть не могут — `Downloader` превращает их в типизированные
исходы, а не в исключения.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import select, update

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import RoundResult
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

from .conftest import _load_fixture, _Route, advance_clock_to, drain

pytestmark = pytest.mark.asyncio

_HTML = "text/html; charset=utf-8"
_ATOM = "application/atom+xml; charset=utf-8"

_POISON_MARKER = b"OTRAVLENNAYA-LENTA"
"""Маркер, по которому хранилище отказывает. Стоит в `<title>` ленты
отравленного источника и больше нигде — ленты остальных источников
записываются как обычно."""


def _feed(host: str, *, poisoned: bool = False) -> bytes:
    title = _POISON_MARKER.decode() if poisoned else f"Лента {host}"
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        f"<title>{title}</title>"
        f"<id>https://{host}/feed/</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        "<entry>"
        f"<title>Статья {host}</title>"
        f'<link href="https://{host}/article/" rel="alternate"/>'
        f"<id>https://{host}/article/</id>"
        "<published>2026-08-01T09:00:00Z</published>"
        "</entry>"
        "</feed>"
    ).encode()


async def _host_source(session, host: str) -> Source:
    """Источник на СВОЁМ хосте: `claim()` выдаёт не больше одной задачи на
    хост за вызов (`DISTINCT ON (host)`), поэтому пачка из пяти задач
    возможна только на пяти разных хостах."""
    source = Source(
        name=f"Источник {host}",
        home_url=f"https://{host}/",
        type=SourceType.FEED,
        entry_point_url=f"https://{host}/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(source)
    await session.flush()
    return source


async def _batch_of_five(session, http_routes, blob_store, poisoned_index: int) -> list[Source]:
    """Пять источников на пяти хостах; у источника с номером `poisoned_index`
    (считая с нуля) лента отравлена. Возвращает источники в том порядке, в
    котором они поставлены в очередь."""
    sources: list[Source] = []
    for number in range(5):
        host = f"h{number + 1}.example"
        poisoned = number == poisoned_index
        http_routes[f"https://{host}/feed/"] = _Route(
            200, _ATOM, body=_feed(host, poisoned=poisoned)
        )
        http_routes[f"https://{host}/article/"] = _Route(
            200, _HTML, body=_load_fixture("unit42_article_1.html")
        )
        sources.append(await _host_source(session, host))
    blob_store.poison_marker = _POISON_MARKER
    return sources


async def _refreshed(session, *sources: Source) -> None:
    """Перечитать строки источников ЯВНО — после круга, в котором задача упала.

    Откат транзакции упавшей задачи (`run_once`, докстринг `pipeline.py`, п.2)
    ГАСИТ атрибуты всех объектов сессии. Раньше это ничего не значило: до задачи
    8 отравленное хранилище бросало исключение раньше, чем круг успевал
    обратиться к базе, транзакции не было вовсе, и `rollback()` был холостым.
    Теперь круг читает строку реестра ДО похода в сеть — ворота вежливости
    спрашивают у неё переопределение куратора, — поэтому откат стал настоящим.

    Это свойство САВЕПОЙНТНОЙ сессии тестов, где конвейер и тест делят одну
    сессию (см. `pipeline_session_factory` в `conftest.py`); в проде у них разные
    соединения, и погасить объекты теста конвейеру нечем. Обращение к погашенному
    атрибуту в асинхронном коде — не ленивая подгрузка, а `MissingGreenlet`,
    поэтому перечитывание здесь явное.
    """
    for source in sources:
        await session.refresh(source)


async def _collect_task(session, source: Source) -> Task:
    await _refreshed(session, source)
    row = await session.execute(
        select(Task)
        .where(Task.source_id == source.id, Task.kind == TaskKind.COLLECT_LIST)
        .execution_options(populate_existing=True)
    )
    return row.scalar_one()


async def _decisions_of(session, source: Source) -> list[Decision]:
    await _refreshed(session, source)
    rows = await session.execute(select(Decision).where(Decision.source_id == source.id))
    return list(rows.scalars().all())


async def test_a_poisoned_task_does_not_kill_the_rest_of_the_batch(
    session, pipeline, http_routes, blob_store
):
    """Хвост пачки обязан быть обработан, а не потерян молча."""
    sources = await _batch_of_five(session, http_routes, blob_store, poisoned_index=1)
    poisoned = sources[1]
    healthy = [s for s in sources if s is not poisoned]

    for source in sources:
        await pipeline.enqueue_source(source)

    # Одна пачка — все пять задач: пять хостов, `_CLAIM_BATCH_SIZE = 8`.
    # До правки этот вызов бросал OSError отравленной задачи наружу.
    processed = await pipeline.run_once("w1")
    assert processed.claimed == 5
    # Четыре здоровых задачи очередь покинули, отравленная ушла в повтор —
    # ровно та разница между `claimed` и `settled`, ради которой заведён
    # второй счётчик (Р1).
    assert processed.settled == 4

    await drain(pipeline, session)
    await _refreshed(session, *sources)

    # Хвост дошёл до полки: четыре здоровых источника дали по публикации.
    publications = await session.execute(select(Publication))
    assert {p.source_id for p in publications.scalars().all()} == {s.id for s in healthy}

    # У каждого здорового источника есть строки слоя загрузок (лента и
    # статья) и записи в журнале — то, чего у хвоста не было вовсе.
    for source in healthy:
        fetches = await session.execute(select(Fetch).where(Fetch.source_id == source.id))
        assert len(list(fetches.scalars().all())) == 2
        assert await _decisions_of(session, source)

    # У отравленного источника — ни строки загрузки (исключение случилось
    # раньше, чем она пишется), ни публикации.
    poisoned_fetches = await session.execute(select(Fetch).where(Fetch.source_id == poisoned.id))
    assert list(poisoned_fetches.scalars().all()) == []


async def test_a_failed_task_records_its_outcome_and_returns_to_the_queue(
    session, pipeline, http_routes, blob_store
):
    """Аудит, находка 7.4: `fail()` можно было заставить не писать
    `last_outcome`, и ни один тест этого не замечал (grep по `tests/` давал
    ноль вхождений). После правки 4.2 у `fail()` появился рабочий
    вызывающий, и `last_outcome` стал местом, где хранится ИСХОД отказа.

    Находка 6.1 добавила к нему вторую половину: `task.last_error` — текст
    отказа. Раньше колонка была недостижима через интерфейс очереди
    (`fail()` текста не принимал вовсе) и оставалась NULL всегда, поэтому
    `SELECT status, last_outcome, last_error FROM task WHERE status = 'dead'`
    — первое, что делает человек, разбирающий мёртвую очередь, — отвечал
    «unknown_failure» и ничего больше.

    Заодно проверяется вторая половина: задача не остаётся висеть в
    `running` до истечения аренды, а возвращается в очередь с отложенным
    `run_after` (экспоненциальный бэкофф), пока не исчерпаны попытки.
    """
    sources = await _batch_of_five(session, http_routes, blob_store, poisoned_index=1)
    for source in sources:
        await pipeline.enqueue_source(source)

    before = datetime.now(UTC)
    await pipeline.run_once("w1")

    task = await _collect_task(session, sources[1])
    assert task.status == TaskStatus.READY
    assert task.attempts == 1
    assert task.last_outcome == Outcome.UNKNOWN_FAILURE
    assert task.run_after > before  # бэкофф, а не немедленный повтор
    # Тип исключения и его сообщение — то, чем отказ отличается от соседнего
    # отказа с тем же обобщённым исходом.
    assert task.last_error is not None
    assert "OSError" in task.last_error
    assert "симулированный отказ файловой системы" in task.last_error


async def test_a_task_that_dies_writes_the_reason_to_the_journal(
    session, pipeline, http_routes, blob_store, settings: Settings
):
    """Вторая половина находки 4.2: переход в `dead` не писал решения нигде.

    Задача, исчерпавшая попытки, исчезала из обработки навсегда, и причина
    её смерти не оставалась ни в журнале решений, ни в метриках — только в
    `task.status`, который не читает ни одна строка рабочего кода вне
    `queue/postgres.py`. Здесь проверяется, что смерть задачи — событие
    ВИДИМОЕ: типизированный исход, непустая причина и признак смерти в
    `details`.
    """
    sources = await _batch_of_five(session, http_routes, blob_store, poisoned_index=0)
    poisoned = sources[0]
    await pipeline.enqueue_source(poisoned)

    # Предпосылка теста, а не украшение: при нулевом пределе попыток цикл ниже
    # не выполнится ни разу, и тест упал бы `NameError` на `last_round` вместо
    # отказа по существу — `.env` разработчика превратил бы осмысленное
    # падение в невнятное (та же болезнь, от которой стоит сторож на фикстуру
    # `settings` в `test_round_result.py`).
    assert settings.task_max_attempts > 0, (
        "тест о смерти задачи по исчерпании попыток вакуумен при нулевом пределе попыток"
    )
    last_round: RoundResult | None = None
    for attempt in range(1, settings.task_max_attempts + 1):
        last_round = await pipeline.run_once("w1")
        assert last_round.claimed == 1
        assert last_round.settled == (1 if attempt == settings.task_max_attempts else 0), (
            "очередь покидает только умершая задача, а не каждая упавшая"
        )
        if attempt == settings.task_max_attempts:
            break
        # Время идёт: бэкофф, выставленный `fail()`, отодвигает `run_after` на
        # минуту вперёд, и следующий `claim()` иначе не нашёл бы задачу
        # готовой. Двигаем именно срок, а не системные часы, — и ровно тот,
        # который круг САМ назвал (прежний ручной `UPDATE` двигал все готовые
        # задачи без разбора).
        assert last_round.next_ready_at is not None
        await advance_clock_to(session, last_round.next_ready_at)
        await session.commit()

    # Задача умерла — будить больше некого, и это тоже часть контракта:
    # `None` означает «готовых задач нет вовсе».
    assert last_round is not None
    assert last_round.next_ready_at is None

    task = await _collect_task(session, poisoned)
    assert task.status == TaskStatus.DEAD
    assert task.attempts == settings.task_max_attempts

    decisions = await _decisions_of(session, poisoned)
    # Записи о ПОПЫТКАХ остаются на стадии задачи и в прежнем числе: это
    # единственный след каждой из них, и вынести их из знаменателя Р9 значило
    # бы улучшать метрику потерей материала (задача 4, шаг 6).
    attempts_recorded = [d for d in decisions if d.stage == "collect"]
    assert len(attempts_recorded) == settings.task_max_attempts

    # Признак смерти по-прежнему `details["task_status"]`, а не текст причины
    # (он для человека), — но с задачи 4 смерть пишется ОТДЕЛЬНОЙ записью
    # стадии `queue`, и последняя попытка сообщает тот же фактический статус
    # из `FailResult`. Стадия в фильтре разделяет эти две строки: «исход
    # попытки» и «судьба задачи» — разные высказывания.
    deaths = [d for d in decisions if d.details.get("task_status") == "dead" and d.stage == "queue"]
    assert len(deaths) == 1
    death = deaths[0]
    assert death.outcome == Outcome.UNKNOWN_FAILURE
    assert death.outcome_group == OutcomeGroup.EXTRACT_FAILED
    assert death.reason.strip()
    assert death.details["attempts"] == settings.task_max_attempts
    assert str(task.id) == death.details["task_id"]
    # Адрес в записи о смерти берётся из колонки `task.url_raw` (Р4) — это
    # ВТОРАЯ голова записи о смерти, путь `fail()`; первую (сторож аренды)
    # сторожит `tests/queue`. Без этой строки задача, поставленная без
    # `url_raw`, уезжала бы в журнал с `NULL` и молча выпадала из метрики
    # повторных скачиваний, которая считается по журналу.
    assert death.url_raw == poisoned.entry_point_url, (
        f"в записи о смерти нет исходного адреса задачи: {death.url_raw!r}"
    )


async def test_a_failure_recorded_after_the_task_changed_hands_says_so(
    session, pipeline, http_routes, blob_store, queue, monkeypatch
):
    """`_record_task_failure` пишет в журнал СУДЬБУ задачи. Когда `fail()`
    отвечает `recorded is False`, написать «возвращена в очередь» значит
    соврать журналу, по которому считаются метрики, — та самая болезнь
    предшественника, ради которой журнал и заведён."""
    sources = await _batch_of_five(session, http_routes, blob_store, poisoned_index=0)
    poisoned = sources[0]
    await pipeline.enqueue_source(poisoned)

    # Перехват задачи другим воркером — между `claim()` и записью отказа.
    # Точка врезки именно здесь, а не в хранилище: `run_once` откатывает
    # транзакцию упавшей задачи целиком (докстринг `pipeline.py`, п.2), и
    # смена владельца, сделанная ДО отката, откатилась бы вместе с записями
    # задачи, то есть сцена бы не состоялась. Подмена делегирует настоящему
    # `fail()` — сверка владельца исполняется по-настоящему, а не имитируется.
    real_fail = queue.fail

    async def hand_over_then_fail(task_id, worker_id, outcome, retry_after, *, error):
        await session.execute(update(Task).where(Task.id == task_id).values(worker_id="w2"))
        return await real_fail(task_id, worker_id, outcome, retry_after, error=error)

    monkeypatch.setattr(queue, "fail", hand_over_then_fail)

    round_result = await pipeline.run_once("w1")

    assert round_result.claimed == 1
    assert round_result.settled == 0, "отказ, который очередь не приняла, засчитан за уход из неё"

    task = await _collect_task(session, poisoned)
    assert task.status == TaskStatus.RUNNING, "чужая задача сброшена нашим отказом"
    assert task.worker_id == "w2"
    assert task.last_outcome is None, "исход нашего падения записан в чужую задачу"

    decisions = await _decisions_of(session, poisoned)
    assert len(decisions) == 1
    recorded = decisions[0]
    assert recorded.details["task_status"] == TaskStatus.RUNNING.value, (
        "в журнале стоит не тот статус, который вернул FailResult"
    )
    assert "возвращена в очередь" not in recorded.reason, (
        "журнал сообщает о возврате задачи в очередь, которого не было"
    )
