"""Задача 9: вертикальный срез — один источник насквозь.

Критерий готовности этапа 0 (план построения агрегатора, §0): один источник
проходит конвейер насквозь и переживает перезапуск. Ни один тест здесь не
обращается к сети — весь HTTP замощен фикстурами из `tests/fixtures/http/`
(см. `conftest.py` этого пакета).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.raw_item import RawItem
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

from .conftest import advance_clock_to, drain

pytestmark = pytest.mark.asyncio


async def _all_publications(session) -> list[Publication]:
    result = await session.execute(select(Publication))
    return list(result.scalars().all())


async def _all_decisions(session) -> list[Decision]:
    result = await session.execute(select(Decision))
    return list(result.scalars().all())


async def test_one_source_goes_through_the_whole_pipeline(session, queue, pipeline, source):
    """Критерий готовности этапа 0, в честной форме цикла (Р1): круг, сон до
    названного им `next_ready_at`, остановка только по `None`. Прежний
    `while n := await run_once(...)` при боевом интервале ворот обрабатывал
    одну задачу и останавливался, оставив полку пустой."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)
    publications = await _all_publications(session)
    assert len(publications) == 3
    assert all(p.content_sha256 for p in publications)

    # Аудит этапа 0, находка 7.3: `complete()` можно было заставить писать
    # `status='dead'` или `'failed'` вместо `'done'`, и весь набор оставался
    # зелёным — ни один тест не читал статус задачи после `run_once`. Статус
    # задачи — это ровно то, чем очередь отчитывается о проделанной работе:
    # `dead` вместо `done` означал бы, что успешно обработанные задачи
    # считаются мёртвыми, а цикл `while n := await run_once(...)` этого не
    # видит, потому что задача из очереди в любом случае уходит.
    tasks = await session.execute(select(Task.status))
    statuses = list(tasks.scalars().all())
    assert len(statuses) == 4  # одна COLLECT_LIST плюс три FETCH_PAGE
    assert set(statuses) == {TaskStatus.DONE}


async def test_a_publication_points_at_the_raw_item_it_came_from(session, pipeline, source):
    """Аудит этапа 0, находка 6.2: `Publication.raw_item_id` в рабочем
    конвейере всегда оставался NULL — FK, каскад `SET NULL` и параметр
    `upsert` были заведены, а связь не подключена, хотя `RawItem` создаёт тот
    же конвейер строками выше.

    Без этой связи ответ на вопрос «из какой именно записи ленты выросла эта
    публикация» приходится угадывать по совпадению адреса, а совпадение адреса
    — не тождество: одна и та же ссылка приходит из разных источников и из
    разных обходов, и `RawItem` на один `url_normalized` бывает несколько (см.
    `test_two_feed_entries_with_one_normalized_address_queue_a_single_task`).
    Именно `payload` сырья — вход для переизвлечения на этапах 1-2, поэтому
    ссылка нужна точная."""
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    publications = await _all_publications(session)
    assert publications
    raw_items = {item.id: item for item in (await session.execute(select(RawItem))).scalars().all()}
    for publication in publications:
        assert publication.raw_item_id is not None
        assert raw_items[publication.raw_item_id].url_normalized == publication.url_normalized


async def test_the_raw_item_keeps_the_payload_of_the_feed_entry_it_came_from(
    session, pipeline, source
):
    """`RawItem.payload` — вход для переизвлечения на этапах 1-2, и другого
    источника этих данных не будет: лента отдаёт запись один раз, а сама
    страница заголовка, аннотации и даты ленты не содержит.

    Схема этому не мешает: `payload` объявлен с `default=dict`, поэтому пустой
    словарь проходит молча и остаётся пустым навсегда. `tests/models` проверяет
    ORM-round-trip словаря, который тест сам и составил; сюда payload попадает
    из настоящего разбора ленты — то есть проверяется, что конвейер вообще
    доносит его от `collect_feed` до строки сырья.
    """
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    raw_items = list((await session.execute(select(RawItem))).scalars().all())
    assert raw_items  # непусто — иначе цикл ниже проходит вакуумно
    for item in raw_items:
        assert item.payload, f"пустой payload у записи сырья {item.url_normalized}"
        # `link` и `title` есть у КАЖДОЙ записи фикстуры `unit42_feed.xml` —
        # именно те поля, ради которых сырьё и хранится.
        assert {"link", "title"} <= set(item.payload)
        assert item.payload["title"].strip()


async def test_every_step_writes_a_typed_outcome_to_the_journal(session, pipeline, source):
    """Урок предшественника (журнал §Context, п.1): единственное сообщение
    «не удалось определить дату» встретилось 3165 раз и скрывало под собой
    четыре разных состояния. Проверяем, что журнал решений здесь реально
    типизирован — а не сваливается в один и тот же общий исход.

    Источник обходится ДВАЖДЫ: в первом обходе все три записи ленты новые
    (типизированные исходы стадий collect/fetch), во втором — уже известны
    по `url_normalized`, и минимальные ворота этапа 0 обязаны отклонить их
    отдельным типизированным исходом (стадия gate). Без второго обхода
    стадия "gate" никогда не попала бы в журнал вовсе, а проверка
    `{d.stage for d in decisions} >= {"collect", "gate", "fetch"}` не имела
    бы смысла ни при каком исходе.
    """
    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    decisions = await _all_decisions(session)
    assert decisions  # непусто — иначе проверка ниже проходит вакуумно
    assert {d.stage for d in decisions} >= {"collect", "gate", "fetch"}
    assert not any(d.outcome == "unknown_failure" for d in decisions)

    # Проверка непустоты причины была бы вакуумной: `DecisionJournal.record`
    # бросает `ValueError` на пустой и пробельной строке, поэтому непустая
    # причина гарантирована по построению, а не типизацией. Урок
    # предшественника был другой: ОДНА И ТА ЖЕ фраза стояла у четырёх разных
    # состояний. Значит и сторожить надо это — одна причина не имеет права
    # покрывать две разные пары (стадия, исход).
    states_by_reason: dict[str, set[tuple[str, str]]] = {}
    for decision in decisions:
        states_by_reason.setdefault(decision.reason, set()).add((decision.stage, decision.outcome))
    ambiguous = {reason: states for reason, states in states_by_reason.items() if len(states) > 1}
    assert ambiguous == {}, f"одна причина скрывает несколько состояний: {ambiguous}"


async def test_downloader_rejects_a_not_found_page_served_with_status_200(downloader):
    """Уроки §3.7: два архива из одиннадцати оказались страницами «не найдено»."""
    result = await downloader.fetch("https://a.example/gone")
    assert result.outcome is Outcome.PAGE_NOT_FOUND
    assert result.blob is None


async def test_downloader_sends_the_configured_user_agent(recorded_requests, downloader):
    await downloader.fetch("https://a.example/x")
    assert "ORION-Aggregator" in recorded_requests[-1].headers["user-agent"]


async def test_downloader_stops_at_the_response_size_cap(downloader, huge_body_stream):
    """Ответ больше max_response_bytes даёт типизированный исход, а не
    память под завязку.

    Доказательство того, что проверка потоковая, а не «прочитать всё, потом
    сравнить с потолком»: `huge_body_stream` отдаёт тело двадцатью чанками
    по 1 КиБ, и после `fetch()` часть из них обязана остаться
    непотреблённой — если бы реализация читала тело через
    `await response.aread()` до сравнения с потолком, транспорт бы отдал
    (а `_TrackingByteStream.__aiter__` бы засчитал) ВСЕ двадцать чанков.
    """
    result = await downloader.fetch("https://a.example/huge")
    assert result.blob is None
    # Конкретный, именуемый исход — не UNKNOWN_FAILURE (ревью задачи 9,
    # Finding 1): превышение потолка размера — известное условие, а не
    # "не смогли классифицировать".
    assert result.outcome is Outcome.RESPONSE_TOO_LARGE
    assert huge_body_stream.consumed_chunks < huge_body_stream.total_chunks


async def test_an_oversized_entry_point_is_journalled_with_the_specific_outcome(session, pipeline):
    """Ревью задачи 9 (Finding 1): изолированного теста `Downloader` было
    недостаточно — нарушение жило в том, как `Pipeline._process_collect_list`
    прокидывает `result.outcome` в `journal.record(...)` без проверки на
    обобщённость. Точка входа источника САМА превышает потолок размера."""
    oversized_source = Source(
        name="Oversized Entry Point",
        home_url="https://a.example/oversized-source/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/huge",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(oversized_source)
    await session.flush()

    await pipeline.enqueue_source(oversized_source)
    processed = await pipeline.run_once("w1")
    assert processed.claimed == 1

    decisions = await session.execute(
        select(Decision).where(Decision.source_id == oversized_source.id)
    )
    rows = list(decisions.scalars().all())
    assert rows  # непусто — иначе проверки ниже вакуумны
    assert any(d.outcome == "response_too_large" for d in rows)
    assert not any(d.outcome == "unknown_failure" for d in rows)


async def test_an_oversized_article_produces_a_fetch_row_with_the_specific_outcome(
    session, pipeline, settings: Settings
):
    """Тот же дефект (Finding 1), но на пути `FETCH_PAGE`:
    `Pipeline._process_fetch_page` пишет `result.outcome` не только в
    журнал, но и в постоянную строку `fetch` — её и проверяем напрямую, а
    не только `Decision`.

    Строки `publication` здесь БОЛЬШЕ НЕТ, и это часть той же правки, что
    закрывает сверку 3.1 (ответ 1, пункт 2): `response_too_large` — группа
    «взять не удалось», а неудачная загрузка публикацию не создаёт. Раньше
    тест требовал обратного — и требовал ровно ту строку-пустышку с чужим
    исходом и пустым `content_sha256`, которую нельзя переписать
    (`upsert` умеет только `DO NOTHING`) и которая навсегда закрывала адрес
    для ворот. Проверка исхода никуда не делась, она переехала в `fetch` и
    в журнал, где ей и место: полка хранит материал, а не следы неудач.

    ЧИСЛО СТРОК УТВЕРЖДАЕТСЯ, а не подразумевается. До задачи 4 здесь стоял
    `scalar_one()` — «ровно одна строка», — и ослабление его до «хотя бы одна»
    стоило теста: мутация `RESPONSE_TOO_LARGE: OutcomeRouting(False, False)` →
    `(True, False)` теряет повторы ровно для того исхода, которым этот тест и
    занят, и с «хотя бы одной» остаётся зелёной (измерено). Число названо через
    `settings.task_max_attempts`: «сколько попыток» — вопрос к настройке,
    «каждая попытка оставила строку своего исхода» — к слою загрузок."""
    source = Source(
        name="Oversized Article Source",
        home_url="https://a.example/oversized-article-source/",
        type=SourceType.FEED,
        entry_point_url="https://a.example/oversized-feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(source)
    await session.flush()

    await pipeline.enqueue_source(source)
    await drain(pipeline, session)

    # Строк ровно столько, сколько было попыток: с задачи 4 `response_too_large`
    # (группа «взять не удалось») не закрывает задачу, а возвращает её в очередь
    # до исчерпания попыток. Список, а не множество: множество исходов зелено и
    # при одной строке, а потеря повторов — ровно та поломка, от которой стоит
    # эта проверка.
    fetch_rows = await session.execute(
        select(Fetch).where(Fetch.url_normalized == "https://a.example/huge")
    )
    fetches = list(fetch_rows.scalars().all())
    assert [f.outcome for f in fetches] == ["response_too_large"] * settings.task_max_attempts
    assert all(f.content_sha256 is None for f in fetches)  # ничего не сохранено в хранилище

    publication_row = await session.execute(
        select(Publication).where(Publication.url_normalized == "https://a.example/huge")
    )
    assert publication_row.scalar_one_or_none() is None

    decisions = await session.execute(select(Decision).where(Decision.source_id == source.id))
    rows = list(decisions.scalars().all())
    assert any(d.outcome == "response_too_large" for d in rows)
    assert not any(d.outcome == "unknown_failure" for d in rows)


async def test_a_crash_between_fetch_and_commit_does_not_duplicate_the_download(
    session, pipeline, source, queue, blob_store, settings
):
    """Метрика «повторных скачиваний одной страницы ≤ 1,05» ломается
    очередью, а не воротами (пункт D1 брифа задачи): воркер падает МЕЖДУ
    записью в хранилище и коммитом строк БД.

    Падение здесь настоящее: `blob_store.armed=True` заставляет обёртку
    хранилища (`_CrashingBlobStore`, см. `conftest.py`) реально записать
    содержимое на диск и ТОЛЬКО ПОСЛЕ ЭТОГО бросить `RuntimeError` — само
    исключение рождается внутри `Downloader.fetch`, вызванного из
    `Pipeline._process_fetch_page`, а не подменяется отключённым no-op'ом.

    Обработка исключения изменилась вместе с правкой находки 4.2 аудита:
    `run_once` больше не выпускает его наружу и не бросает пачку, а
    возвращает упавшую задачу в очередь через `fail()`. Проверяемое
    свойство при этом то же самое и проверяется тем же способом — строка
    `fetch` на один адрес обязана остаться ровно одна.

    «Одна задача за вызов, потому что ворота» больше не стоит комментарием, а
    проверяется прямо — `RoundResult.claimed` плюс непустой `next_ready_at`
    (Р1): круг взял одну задачу И знает, что остались другие, которых он не
    взял. Комментарий этого различить не мог.
    """
    await pipeline.enqueue_source(source)
    # COLLECT_LIST: пишет 3 RawItem, ставит 3 FETCH_PAGE. Хранилище пока не
    # вооружено — загрузка ленты обязана пройти как обычно.
    first = await pipeline.run_once("w1")
    assert first.claimed == 1
    assert first.next_ready_at is not None
    await advance_clock_to(session, first.next_ready_at)

    blob_store.armed = True
    crashed_round = await pipeline.run_once("w1")
    # Ровно одна задача за вызов: все три статьи на одном хосте, а claim()
    # выдаёт не больше одной задачи на хост (`DISTINCT ON (host)`).
    assert crashed_round.claimed == 1
    assert crashed_round.settled == 0, "упавшая задача очередь не покинула"
    assert crashed_round.next_ready_at is not None, (
        "две невзятые задачи того же хоста ждут ворот, а круг отчитался о пустой очереди"
    )
    # Обёртка срабатывает один раз и сама себя разоружает — следующая
    # попытка записи того же (или любого другого) содержимого обязана
    # пройти без исключения.
    assert blob_store.armed is False

    # Аренда, выданная claim() внутри упавшего run_once(), закоммичена
    # НЕЗАВИСИМО от обработки (см. докстринг pipeline.py): откат обработки
    # НЕ откатывает сам факт выдачи, поэтому сожжённая попытка остаётся
    # сожжённой (attempts=1), а не обнуляется вместе с записями задачи.
    crashed = await session.execute(
        # Единственная задача статьи, которую вообще выдавали: две остальные
        # ещё ни разу не захватывались (attempts=0) — ворота хоста отдают не
        # больше одной задачи на хост за вызов.
        select(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE, Task.attempts > 0)
        .execution_options(populate_existing=True)
    )
    crashed_task = crashed.scalar_one()
    assert crashed_task.attempts == 1
    assert crashed_task.last_outcome == Outcome.UNKNOWN_FAILURE
    # В RUNNING задача больше не висит: до правки 4.2 её оттуда доставал
    # только `reap_expired` по истечении аренды, и до тех пор она была
    # неотличима от задачи по-настоящему умершего воркера. Реанимация по
    # истёкшей аренде осталась ровно для этого случая — настоящей смерти
    # процесса (`tests/queue/test_postgres_queue.py`), а не для исключения
    # внутри обработки.
    assert crashed_task.status == TaskStatus.READY
    far_future = datetime.now(UTC) + timedelta(seconds=settings.task_lease_s + 3600)
    reaped = await queue.reap_expired(far_future)
    assert (reaped.requeued, reaped.dead) == (0, [])

    # Ждать реального времени незачем — тест про повторное скачивание, а не
    # про длительность паузы. Отматывается ровно тот срок, который круг САМ
    # назвал (`advance_clock_to`): прежний ручной `UPDATE task SET run_after`
    # двигал ВСЕ готовые задачи без разбора, в том числе отложенную бэкоффом
    # упавшую, — то есть открывал её раньше, чем очередь разрешила.
    await advance_clock_to(session, crashed_round.next_ready_at)
    result = await drain(pipeline, session, "w2")
    assert (result.claimed, result.settled) == (3, 3)

    # Число строк fetch НА ОДИН url_normalized остаётся 1 — для ВСЕХ
    # адресов, не только для того, что попал под падение (порядок захвата
    # задач воротами по хосту гарантированно не фиксирован по номеру
    # заголовка). Адресов четыре, а не три: точка входа тоже оставляет
    # строку слоя загрузок (аудит этапа 0, находка 5.1), и она тоже обязана
    # быть ровно одна — обход был один.
    counts = await session.execute(
        select(Fetch.url_normalized, func.count()).group_by(Fetch.url_normalized)
    )
    by_url = dict(counts.all())
    assert len(by_url) == 4
    assert set(by_url.values()) == {1}

    publications = await _all_publications(session)
    assert len(publications) == 3
