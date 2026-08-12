from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy.exc

from orion_aggregator.domain.source_state import SourceState, SourceType
from orion_aggregator.models.source import Source, SourceRepository

pytestmark = pytest.mark.asyncio


async def make_source(session, **kw):
    defaults = {
        "name": "Unit 42",
        "home_url": "https://unit42.paloaltonetworks.com/",
        "type": SourceType.FEED,
        "language": "en",
        "entry_point_url": "https://unit42.paloaltonetworks.com/feed/",
        "next_crawl_at": datetime.now(UTC) - timedelta(minutes=1),
    }
    source = Source(**{**defaults, **kw})
    session.add(source)
    await session.flush()
    return source


async def test_home_url_is_normalized_on_insert(session):
    source = await make_source(
        session, home_url="https://WWW.Unit42.PaloAltoNetworks.com/?utm_source=x"
    )
    assert source.home_url_normalized == "https://unit42.paloaltonetworks.com/"


async def test_two_sources_with_the_same_normalized_home_url_conflict(session):
    await make_source(session, home_url="https://example.com/")
    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await make_source(session, home_url="https://www.example.com")


async def test_retired_sources_are_never_scheduled(session):
    await make_source(session, home_url="https://a.example/", state=SourceState.RETIRED)
    due = await SourceRepository(session).due_for_crawl(datetime.now(UTC), limit=10)
    assert due == []


async def test_every_schedulable_state_is_actually_scheduled(session):
    """Планируются ВСЕ три рабочих состояния, включая DORMANT.

    `test_retired_sources_are_never_scheduled` сторожит исключение состояний —
    включение не сторожил никто, и выпадение DORMANT из списка не роняло
    ничего. Цена ровно та, что уже была измерена у предшественника: дремлющий
    источник (публикует редко — тот самый класс, который он терял) перестаёт
    обходиться навсегда и не даёт при этом ни одной ошибки. Он просто
    исчезает из потока, и заметить это можно только по отсутствию того, чего
    никто не ждал.
    """
    now = datetime.now(UTC)
    schedulable = (SourceState.ACTIVE, SourceState.DEGRADED, SourceState.DORMANT)
    for minutes, state in enumerate(schedulable, start=1):
        await make_source(
            session,
            home_url=f"https://{state.value}.example/",
            state=state,
            next_crawl_at=now - timedelta(minutes=minutes),
        )

    due = await SourceRepository(session).due_for_crawl(now, limit=10)

    assert {s.state for s in due} == set(schedulable)


async def test_the_most_overdue_sources_are_taken_first(session):
    """При `limit`, меньшем числа готовых источников, берутся САМЫЕ
    просроченные.

    Существующие тесты зовут `due_for_crawl` с запасом по `limit`, поэтому
    порядок в них ни на что не влияет и развёрнутая сортировка их не роняет.
    В проде `limit` меньше очереди — это норма, и при обратном порядке самые
    просроченные систематически оказываются в хвосте и не обходятся
    неопределённо долго. Голодание тихое: источник числится активным, ошибок
    нет, материал не приходит.
    """
    now = datetime.now(UTC)
    for hours in (1, 2, 3):
        await make_source(
            session,
            home_url=f"https://overdue-{hours}h.example/",
            next_crawl_at=now - timedelta(hours=hours),
        )

    due = await SourceRepository(session).due_for_crawl(now, limit=2)

    assert [s.home_url_normalized for s in due] == [
        "https://overdue-3h.example/",
        "https://overdue-2h.example/",
    ]


async def test_only_sources_past_next_crawl_at_are_scheduled(session):
    now = datetime.now(UTC)
    await make_source(
        session, home_url="https://due.example/", next_crawl_at=now - timedelta(seconds=1)
    )
    await make_source(
        session, home_url="https://later.example/", next_crawl_at=now + timedelta(hours=1)
    )
    due = await SourceRepository(session).due_for_crawl(now, limit=10)
    assert [s.home_url_normalized for s in due] == ["https://due.example/"]


async def test_health_fields_have_safe_defaults(session):
    """Полей last_success и failure_count у предшественника не было вообще (источники §1)."""
    source = await make_source(session, home_url="https://fresh.example/")
    assert source.state is SourceState.ACTIVE
    assert source.consecutive_failures == 0
    assert source.last_accepted_at is None
    assert source.parse_rules_version == 1


async def test_trust_prior_defaults_to_none_for_a_fresh_source(session):
    """Отсутствие истории — не низкое доверие, а выключенный уровень 0 классификатора
    (решение 3 бэклога задачи): default обязан быть None, а не 0.0."""
    source = await make_source(session, home_url="https://no-history.example/")
    assert source.trust_prior is None


async def test_updated_at_advances_on_update(session):
    """onupdate использует clock_timestamp(), а не now(): now()
    (=transaction_timestamp()) фиксирован на момент начала транзакции и не
    продвигается между операторами внутри неё, а фикстура session держит
    INSERT и UPDATE этого теста в одной и той же реальной транзакции
    (savepoint-режим join_transaction_mode). Будь onupdate завязан на now(),
    это утверждение было бы тавтологией, которая не может упасть —
    created_at и оба чтения updated_at совпали бы. clock_timestamp() берёт
    настоящее время исполнения UPDATE вне зависимости от границ транзакции,
    поэтому здесь сравнение действительно может провалиться, если onupdate
    не задан."""
    source = await make_source(session, home_url="https://update-me.example/")
    original_updated_at = source.updated_at

    source.consecutive_failures += 1
    await session.flush()
    await session.refresh(source)

    assert source.updated_at > original_updated_at


async def test_unnormalizable_home_url_raises_value_error(session):
    with pytest.raises(ValueError, match="not-a-url"):
        Source(
            name="Broken",
            home_url="not-a-url",
            type=SourceType.FEED,
            entry_point_url="https://example.com/feed/",
            next_crawl_at=datetime.now(UTC),
        )


async def test_unnormalizable_entry_point_url_raises_value_error(session):
    """Аудит этапа 0, находка 4.1: валидацию имел только `home_url`, хотя
    запрос уходит по `entry_point_url`. Куратор заводил источник с адресом,
    который не является адресом, реестр его молча принимал, а падало это
    позже и в другом месте — в `Downloader.fetch` посреди обработки пачки
    задач. Проверка на том же месте, что и у `home_url`: ненормализуемый
    адрес — баг, а не состояние, которое можно сохранить."""
    with pytest.raises(ValueError, match="notaport"):
        Source(
            name="Broken Entry Point",
            home_url="https://broken-entry-point.example/",
            type=SourceType.FEED,
            entry_point_url="http://example.com:notaport/x",
            next_crawl_at=datetime.now(UTC),
        )


async def test_entry_point_url_is_stored_as_given(session):
    """Нормализация — функция сравнения, а не адрес запроса (сверка 3.2):
    валидация обязана ОТКЛОНЯТЬ ненормализуемое, но не переписывать то, что
    прошло, — в сеть уходит именно исходная форма."""
    source = await make_source(session, entry_point_url="https://unit42.example/feed/?ref=rss")
    assert source.entry_point_url == "https://unit42.example/feed/?ref=rss"
