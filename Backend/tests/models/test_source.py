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
