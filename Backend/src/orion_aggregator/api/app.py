"""Служебный HTTP API: проверка живости и приёмочные метрики (Task 10 brief).

Ровно два маршрута, оба только для чтения:

- `GET /health` — реальные пробы: `SELECT 1` к базе и фактическая запись
  временного файла в `Settings.blob_root`, а не безусловное `"ok"`.
  Health-check, всегда отвечающий `"ok"`, хуже отсутствующего health-check'а —
  он даёт ложную уверенность именно тогда, когда она наиболее опасна.
  Любая упавшая проба — HTTP 503, ЧЕМ БЫ она ни упала (см. `_probe_database`:
  до правки находки 4.3 отказ базы уходил наружу голым 500 без тела).
- `GET /metrics/acceptance` — три приёмочных метрики (`metrics.py`) за окно
  `[since, until)` вместе с порогами, по которым они судятся (Task 10 brief,
  §Decisions 2, 3), чтобы читатель ответа видел вердикт, а не голое число.
  Обе границы окна обязаны нести часовой пояс (метка без него — 422) и
  возвращаются в ответе приведёнными к UTC; почему именно так, а не молчаливым
  доведением наивной метки, — см. докстринг `acceptance_metrics`.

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
from datetime import UTC
from pathlib import Path
from typing import Annotated, Any

import sqlalchemy as sa
from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime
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
        #
        # ТА ЖЕ функция, что и у такта обслуживания воркера (обе сходятся в
        # `journal.ensure_decision_partitions_around`), а не своя копия: две
        # копии этой логики разъедутся молча — и разъедутся именно на границе
        # месяца, когда проверить будет уже нечем. `Maintenance` при этом
        # HTTP-процессу не нужен целиком: возврат зависших задач, планировщик
        # обхода и ретенция — работа воркера, а не API.
        async with sessionmaker() as session:
            await ensure_decision_partitions_for_current_and_next_month(session)
            await session.commit()
        yield
    finally:
        await engine.dispose()


app = FastAPI(lifespan=_lifespan)


async def _probe_database(session: AsyncSession) -> str:
    """`SELECT 1` до конца — а не просто "сессию удалось открыть".

    Перехват НАМЕРЕННО слепой (аудит этапа 0, находка 4.3). Соединение
    открывается лениво, на первом `execute`, поэтому отказ на фазе
    установления связи приходит сюда не обёрнутым в `SQLAlchemyError`, а тем,
    чем его бросил драйвер. Прогон на настоящем uvicorn, база убита ПОСРЕДИ
    работы (по одному типу отказа: код ответа, `SQLAlchemyError`, `OSError`):

        ConnectionRefusedError  -> 500, False, True
        socket.gaierror         -> 500, False, True
        InvalidCatalogNameError -> 500, False, False
        InvalidPasswordError    -> 500, False, False

    Отсюда `except Exception`, а не предложенное аудитом
    `except (SQLAlchemyError, OSError)`: последнее закрывает только две
    верхние строки, две нижние продолжили бы отдавать 500 без тела. Работа
    пробы здоровья — НЕ ПРОПУСТИТЬ НАРУЖУ НИЧЕГО: единственный её ответ на
    любую поломку — `"error"` плюс 503, потому что 500 без тела не отличает
    отказ базы от отказа хранилища и стирает ровно тот сигнал, ради которого
    пробы делались настоящими. Перечислять заранее, чем именно упадёт чужой
    драйвер на чужой сети, нельзя — а «упало неизвестно чем» для health-check
    и значит «нездоров».

    `BaseException` при этом НЕ ловится (`Exception` его не включает):
    `asyncio.CancelledError` — не отказ базы, а снятие запроса, и проглотить
    его значило бы соврать «база в порядке» отменённому запросу.

    Область этого случая ровно одна — база, умершая ПОСЛЕ старта. База,
    мёртвая НА СТАРТЕ, до `/health` не доводит вовсе: `_lifespan` создаёт
    партиции журнала своим соединением и падает, приложение не поднимается
    (проверено прогоном: `lifespan упал: OSError`). Искать здесь ветку
    «не поднялись из-за базы» бессмысленно — её нет и быть не может.
    """
    try:
        result = await session.execute(sa.text("SELECT 1"))
        return "ok" if result.scalar_one() == 1 else "error"
    except Exception:  # noqa: BLE001 — см. докстринг: проба обязана не пропустить наружу ничего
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


_WINDOW_BOUND_DESCRIPTION = (
    "Граница окна с ОБЯЗАТЕЛЬНЫМ часовым поясом (например, 2026-05-10T12:00:00Z). "
    "Метка без пояса отвергается с кодом 422. Ответ приводит обе границы к UTC."
)
"""Требование пояса не видно в самой схеме OpenAPI — `AwareDatetime`
сериализуется в тот же `format: date-time`, что и голый `datetime`, — поэтому
оно проговаривается описанием параметра. Иначе единственным способом узнать
о нём остаётся получить 422 в ответ на запрос, который по опубликованной
схеме выглядит совершенно законным."""


@app.get("/metrics/acceptance")
async def acceptance_metrics(
    since: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    until: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Три приёмочных метрики за окно `[since, until)` вместе с порогами
    приёмки — вердикт, а не голое число (Task 10 brief, §Decisions 6).

    Границы окна — `AwareDatetime`, то есть метка БЕЗ часового пояса
    отвергается кодом 422 (аудит этапа 0, находка 2). Раньше обе были
    объявлены голым `datetime`: FastAPI принимал наивное значение с кодом
    200, asyncpg кодировал его в `timestamptz` по ЛОКАЛЬНОЙ зоне процесса, и
    окно всех трёх метрик молча съезжало на смещение сервера, а поле
    `window` возвращало ту же наивную строку эхом. Global Constraint плана
    этапа 0 требует обратного: «в коде datetime только с tzinfo=UTC, наивных
    datetime в схеме нет».

    Из двух починок — отвергать наивную метку или молча доводить её до UTC —
    выбрана первая, по главному правилу проекта (`fetching/classify.py`,
    докстринг): цена ошибки несимметрична, и при сомнении выбирается видимый
    отказ.

    * Молчаливое доведение наивной метки до UTC — это ДОГАДКА о намерении
      вызывающего: наивная строка ровно тем и определяется, что зоны в ней
      нет, и «UTC» здесь не прочитано из запроса, а додумано за него. Если
      вызывающий имел в виду свои часы, он получит не то окно, которое
      просил, и отличить это от правильного ответа по ответу нельзя —
      поломка остаётся ровно той же, только теперь узаконенной.
    * Перекос съехавшего окна ВСЕГДА в сторону приёмки: обе пороговые
      метрики — «чем меньше, тем лучше» и обе дают `0.0` на пустом окне,
      поэтому отрезанная кромка может произвести только ложное «этап сдан» и
      не может произвести ложную тревогу. Это ровно та молчаливая и
      безвозвратная потеря, ради которой правило и написано.
    * 422 же виден немедленно и стоит вызывающему одной правки запроса.

    Уже однозначная (aware) метка приводится к UTC — `astimezone`, а не
    `replace`: `replace(tzinfo=UTC)` сохранил бы цифры настенных часов и сам
    сдвинул бы окно на смещение вызывающего, то есть починка стала бы новым
    изданием той же поломки. В `window` возвращается уже приведённое
    значение: два вызывающих в разных поясах, спросившие одно и то же окно,
    обязаны получить не только одинаковые числа, но и одинаково выглядящий
    ответ — иначе сохранённый результат приёмки нечитаем без знания того, из
    какого пояса его получали.
    """
    window_since = since.astimezone(UTC)
    window_until = until.astimezone(UTC)
    refetch = await refetch_ratio(session, since=window_since, until=window_until)
    generic_share = await generic_outcome_share(session, since=window_since, until=window_until)
    breakdown = await outcome_breakdown(session, since=window_since, until=window_until)
    return {
        "window": {"since": window_since.isoformat(), "until": window_until.isoformat()},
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
