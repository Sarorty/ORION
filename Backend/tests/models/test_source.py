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


async def test_unnormalizable_home_url_raises_value_error(session):
    with pytest.raises(ValueError, match="not-a-url"):
        Source(
            name="Broken",
            home_url="not-a-url",
            type=SourceType.FEED,
            entry_point_url="https://example.com/feed/",
            next_crawl_at=datetime.now(UTC),
        )
