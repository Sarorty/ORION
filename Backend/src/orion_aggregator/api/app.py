"""Служебный HTTP API: проверка живости и приёмочные метрики (Task 10 brief).

Ровно два маршрута, оба только для чтения:

- `GET /health` — реальные пробы: `SELECT 1` к базе и фактическая запись
  временного файла в `Settings.blob_root`, а не безусловное `"ok"`.
  Health-check, всегда отвечающий `"ok"`, хуже отсутствующего health-check'а —
  он даёт ложную уверенность именно тогда, когда она наиболее опасна.
  Любая упавшая проба — HTTP 503.
- `GET /metrics/acceptance` — три приёмочных метрики (`metrics.py`) за окно
  `[since, until)` вместе с порогами, по которым они судятся (Task 10 brief,
  §Decisions 2, 3), чтобы читатель ответа видел вердикт, а не голое число.

Наблюдаемость (Prometheus, OpenTelemetry), аутентификация, CORS и rate
limiting — явно вне области этапа 0 (план ещё не относит их ни к одному
этапу) и здесь не реализуются.

Движок и sessionmaker создаются один раз в `lifespan`, а не по одному на
запрос (решение 7 задачи) — `get_session` лишь открывает сессию поверх уже
существующего sessionmaker'а.

`lifespan` при этом не только DI-обвязка: там же создаются партиции журнала
решений на текущий и следующий месяц (решение Р2 этапа 0 — «вызывается при
старте приложения»). Поэтому он покрыт настоящим тестом, поднимающим
`app.router.lifespan_context` (`tests/test_app_lifespan.py`): `ASGITransport`
lifespan-события не шлёт, и без такого теста единственный
корректностно-значимый вызов на старте не исполнялся бы ни разу за прогон.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

import sqlalchemy as sa
import sqlalchemy.exc
from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.journal import ensure_decision_partitions_for_current_and_next_month
from orion_aggregator.metrics import generic_outcome_share, outcome_breakdown, refetch_ratio

# Пороги приёмки — Task 10 brief, §Decisions 2 и 3.
_REFETCH_RATIO_THRESHOLD = 1.05
_GENERIC_OUTCOME_SHARE_THRESHOLD = 0.01


def get_app_settings() -> Settings:
    """FastAPI-зависимость поверх `config.get_settings()`.

    Выделена отдельной функцией ради `app.dependency_overrides` в тестах:
    тесту нужен `Settings` с `blob_root`, указывающим на временный, заведомо
    существующий и доступный для записи каталог (`tmp_path`), а не на
    продовый путь по умолчанию (`var/blobs`), которого в окружении тестов
    может не быть."""
    return get_settings()


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Одна сессия на запрос из sessionmaker'а, созданного один раз в
    `lifespan` — не по движку на запрос."""
    sessionmaker: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    async with sessionmaker() as session:
        yield session


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_app_settings()
    engine = make_engine(str(settings.database_url))
    sessionmaker = make_sessionmaker(engine)
    app.state.sessionmaker = sessionmaker
    try:
        # Партиции журнала решений на текущий и следующий месяц — решение Р2
        # этапа 0 прямо требует этот вызов «при старте приложения». До него
        # партиции существовали ровно те две, что создала миграция 0004, и с
        # первого дня после них ЛЮБАЯ запись в журнал падала бы с «no
        # partition of relation decision found for row» — а журналирует
        # каждая стадия конвейера, так что вставал бы весь конвейер, а не
        # только журнал. Падение здесь намеренно не проглатывается: без
        # партиции приложение всё равно неработоспособно, и отказ на старте
        # честнее, чем отказ на первой же задаче.
        async with sessionmaker() as session:
            await ensure_decision_partitions_for_current_and_next_month(session)
            await session.commit()
        yield
    finally:
        await engine.dispose()


app = FastAPI(lifespan=_lifespan)


async def _probe_database(session: AsyncSession) -> str:
    """`SELECT 1` до конца — а не просто "сессию удалось открыть"."""
    try:
        result = await session.execute(sa.text("SELECT 1"))
        return "ok" if result.scalar_one() == 1 else "error"
    except sqlalchemy.exc.SQLAlchemyError:
        return "error"


def _probe_blob_store_sync(root: Path) -> str:
    """Настоящая проба записи, а не проверка битов доступа (`os.access`):
    только фактическая запись и удаление временного файла отличают
    действительно доступный для записи каталог от, например, каталога,
    смонтированного только для чтения, где биты доступа могут лгать.
    Синхронная реализация — вызывается через `asyncio.to_thread`, тот же
    приём, что и в `storage.filesystem.FilesystemBlobStore`."""
    try:
        if not root.is_dir():
            return "error"
        probe_path = root / f".health-probe-{uuid.uuid4().hex}"
        probe_path.write_bytes(b"")
        probe_path.unlink()
        return "ok"
    except OSError:
        return "error"


@app.get("/health")
async def health(
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> JSONResponse:
    database_status = await _probe_database(session)
    blob_store_status = await asyncio.to_thread(_probe_blob_store_sync, settings.blob_root)
    healthy = database_status == "ok" and blob_store_status == "ok"
    payload = {
        "status": "ok" if healthy else "error",
        "database": database_status,
        "blob_store": blob_store_status,
    }
    return JSONResponse(payload, status_code=200 if healthy else 503)


@app.get("/metrics/acceptance")
async def acceptance_metrics(
    since: datetime,
    until: datetime,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Три приёмочных метрики за окно `[since, until)` вместе с порогами
    приёмки — вердикт, а не голое число (Task 10 brief, §Decisions 6)."""
    refetch = await refetch_ratio(session, since=since, until=until)
    generic_share = await generic_outcome_share(session, since=since, until=until)
    breakdown = await outcome_breakdown(session, since=since, until=until)
    return {
        "window": {"since": since.isoformat(), "until": until.isoformat()},
        "refetch_ratio": {
            "value": refetch,
            "threshold": _REFETCH_RATIO_THRESHOLD,
            "meets_threshold": refetch <= _REFETCH_RATIO_THRESHOLD,
        },
        "generic_outcome_share": {
            "value": generic_share,
            "threshold": _GENERIC_OUTCOME_SHARE_THRESHOLD,
            "meets_threshold": generic_share <= _GENERIC_OUTCOME_SHARE_THRESHOLD,
        },
        "outcome_breakdown": {
            group.value: {outcome.value: count for outcome, count in outcomes.items()}
            for group, outcomes in breakdown.items()
        },
    }
