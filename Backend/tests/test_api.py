"""Тесты служебного API (`orion_aggregator.api.app`) — Task 10.

Запросы идут через `httpx.ASGITransport` прямо к объекту приложения — без
поднятия реального сервера (решение 8 задачи). `lifespan` в тестах поэтому
не запускается: `ASGITransport` пересылает только HTTP-запросы и не шлёт
lifespan-события, а обе зависимости приложения, `get_session` и
`get_app_settings`, подменены через `app.dependency_overrides`. `get_session`
переопределён на ту же savepoint-изолированную сессию, что и у остальных
тестов пакета (`session` из `conftest.py`), — поэтому проба БД в `/health` и
запросы `/metrics/acceptance` бьют в настоящую тестовую базу, а не в
заглушку, и любые строки, записанные тестом через эту сессию, видны
приложению в том же самом, ещё не закоммиченном, соединении.

Сам `lifespan` — со всем, что он делает на старте, — покрыт отдельно, в
`tests/test_app_lifespan.py`: он поднимает `app.router.lifespan_context` и
ходит в `/health` через неподменённый `get_session`.
"""

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.api.app import app, get_app_settings, get_session
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import ConfigSnapshotRegistry, DecisionJournal, PipelineStage
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio


def _override_settings(settings: Settings):
    def _get() -> Settings:
        return settings

    return _get


def _override_session(session: AsyncSession):
    async def _get() -> AsyncIterator[AsyncSession]:
        yield session

    return _get


@pytest_asyncio.fixture
async def client(session: AsyncSession, tmp_path: Path) -> AsyncIterator[httpx.AsyncClient]:
    """`httpx.AsyncClient` поверх `ASGITransport(app=app)`. Переопределения
    снимаются по завершении теста (`finally`), чтобы одно переопределение не
    утекло в соседний тест этого модуля — все они используют общий объект
    `app`."""
    app.dependency_overrides[get_session] = _override_session(session)
    app.dependency_overrides[get_app_settings] = _override_settings(Settings(blob_root=tmp_path))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac
    finally:
        app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def source(session: AsyncSession) -> Source:
    src = Source(
        name="Unit 42",
        home_url="https://unit42.paloaltonetworks.com/",
        type=SourceType.FEED,
        entry_point_url="https://unit42.paloaltonetworks.com/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


async def test_health_endpoint_reports_database_and_blob_store(client):
    response = await client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["database"] == "ok"
    assert body["blob_store"] == "ok"
    assert body["status"] == "ok"


async def test_health_endpoint_returns_503_when_blob_store_is_not_writable(
    session: AsyncSession, tmp_path: Path
):
    """`"ok"` безусловно — хуже отсутствующего health-check'а: если каталог
    `blob_root` недоступен для записи, `/health` обязан отразить это статусом
    503 и полем `blob_store`, а не молча вернуть `"ok"`."""
    unwritable = tmp_path / "unwritable"
    unwritable.mkdir()
    unwritable.chmod(0o500)  # можно читать и заходить, нельзя писать

    app.dependency_overrides[get_session] = _override_session(session)
    app.dependency_overrides[get_app_settings] = _override_settings(Settings(blob_root=unwritable))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            response = await ac.get("/health")
    finally:
        app.dependency_overrides.clear()
        unwritable.chmod(0o700)  # иначе pytest не сможет удалить tmp_path

    assert response.status_code == 503
    body = response.json()
    assert body["blob_store"] == "error"
    assert body["status"] == "error"


async def test_acceptance_metrics_endpoint_returns_values_and_thresholds(
    client, session: AsyncSession, source: Source
):
    """Форма ответа несёт не только число, но и порог с вердиктом — читатель
    не обязан помнить пороги приёмки наизусть (Task 10 brief, §Decisions 6)."""
    journal = DecisionJournal(
        session, config_snapshot_id=await ConfigSnapshotRegistry(session).ensure({"v": 1})
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="классификатор не смог присвоить типизированный исход",
        source_id=source.id,
        url_normalized="https://a.example/generic",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/specific",
        source_rules_version=1,
    )

    response = await client.get(
        "/metrics/acceptance",
        params={"since": "2000-01-01T00:00:00Z", "until": "2100-01-01T00:00:00Z"},
    )

    assert response.status_code == 200
    body = response.json()
    # Знаменатель — решения групп FETCH_FAILED/EXTRACT_FAILED, а не все
    # решения окна (решение Р6, ответ 4 сверки): ACCEPTED — группа TAKEN, в
    # знаменатель не входит, поэтому доля считается от единственного решения
    # знаменателя (UNKNOWN_FAILURE) — 1.0, а не 0.5.
    assert body["generic_outcome_share"]["value"] == pytest.approx(1.0)
    assert body["generic_outcome_share"]["threshold"] == 0.01
    assert body["generic_outcome_share"]["meets_threshold"] is False
    assert body["refetch_ratio"]["threshold"] == 1.05
    assert body["outcome_breakdown"]["taken"]["accepted"] == 1
    assert body["outcome_breakdown"]["extract_failed"]["unknown_failure"] == 1


async def test_acceptance_metrics_endpoint_reports_zero_refetch_ratio_for_an_empty_window(client):
    """Окно без единой загрузки — валидный ответ 200 с `refetch_ratio.value
    == 0.0`, а не 500 от деления на ноль внутри `metrics.refetch_ratio`."""
    response = await client.get(
        "/metrics/acceptance",
        params={"since": "1999-01-01T00:00:00Z", "until": "1999-01-02T00:00:00Z"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["refetch_ratio"]["value"] == 0.0
    assert body["refetch_ratio"]["meets_threshold"] is True
    assert body["outcome_breakdown"] == {}
