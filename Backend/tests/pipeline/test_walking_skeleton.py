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

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio


async def _all_publications(session) -> list[Publication]:
    result = await session.execute(select(Publication))
    return list(result.scalars().all())


async def _all_decisions(session) -> list[Decision]:
    result = await session.execute(select(Decision))
    return list(result.scalars().all())


async def test_one_source_goes_through_the_whole_pipeline(session, queue, pipeline, source):
    """Критерий готовности этапа 0."""
    await pipeline.enqueue_source(source)
    processed = 0
    while n := await pipeline.run_once("w1"):
        processed += n
    publications = await _all_publications(session)
    assert len(publications) == 3
    assert all(p.content_sha256 for p in publications)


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
    while await pipeline.run_once("w1"):
        pass

    await pipeline.enqueue_source(source)
    while await pipeline.run_once("w1"):
        pass

    decisions = await _all_decisions(session)
    assert decisions  # непусто — иначе проверка ниже проходит вакуумно
    assert {d.stage for d in decisions} >= {"collect", "gate", "fetch"}
    assert all(d.reason for d in decisions)
    assert not any(d.outcome == "unknown_failure" for d in decisions)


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
    assert processed == 1

    decisions = await session.execute(
        select(Decision).where(Decision.source_id == oversized_source.id)
    )
    rows = list(decisions.scalars().all())
    assert rows  # непусто — иначе проверки ниже вакуумны
    assert any(d.outcome == "response_too_large" for d in rows)
    assert not any(d.outcome == "unknown_failure" for d in rows)


async def test_an_oversized_article_produces_a_fetch_row_with_the_specific_outcome(
    session, pipeline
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
    в журнал, где ей и место: полка хранит материал, а не следы неудач."""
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
    while await pipeline.run_once("w1"):
        pass

    fetch_row = await session.execute(
        select(Fetch).where(Fetch.url_normalized == "https://a.example/huge")
    )
    fetch = fetch_row.scalar_one()
    assert fetch.outcome == "response_too_large"
    assert fetch.content_sha256 is None  # ничего не сохранено в хранилище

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
    хранилища (`_CrashOnceBlobStore`, см. `conftest.py`) реально записать
    содержимое на диск и ТОЛЬКО ПОСЛЕ ЭТОГО бросить `RuntimeError` — само
    исключение рождается внутри `Downloader.fetch`, вызванного из
    `Pipeline._process_fetch_page`, а не подменяется отключённым no-op'ом.
    """
    await pipeline.enqueue_source(source)
    # COLLECT_LIST: пишет 3 RawItem, ставит 3 FETCH_PAGE. Хранилище пока не
    # вооружено — загрузка ленты обязана пройти как обычно.
    first = await pipeline.run_once("w1")
    assert first == 1

    blob_store.armed = True
    with pytest.raises(RuntimeError, match="симулированное падение"):
        await pipeline.run_once("w1")
    # Обёртка срабатывает один раз и сама себя разоружает — следующая
    # попытка записи того же (или любого другого) содержимого обязана
    # пройти без исключения.
    assert blob_store.armed is False

    # Аренда, выданная claim() внутри упавшего run_once(), закоммичена
    # НЕЗАВИСИМО от обработки (см. докстринг pipeline.py) — задача реально
    # висит в RUNNING, а не тихо вернулась в READY через откат целиком.
    # `now` — заведомо в будущем относительно аренды, чтобы не зависеть от
    # реального хода часов теста.
    far_future = datetime.now(UTC) + timedelta(seconds=settings.task_lease_s + 3600)
    reaped = await queue.reap_expired(far_future)
    assert reaped == 1  # именно упавшая задача, и только она

    processed = 0
    while n := await pipeline.run_once("w2"):
        processed += n
    assert processed >= 1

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
