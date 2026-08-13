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
import datetime as dt
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from pathlib import Path
from typing import Annotated, Any

import sqlalchemy as sa
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.journal import ensure_decision_partitions_for_current_and_next_month
from orion_aggregator.metrics import (
    DownloadSuccessRate,
    UnknownSubsetError,
    download_success_rate,
    download_success_rate_by_source,
    generic_outcome_counts,
    generic_outcome_share,
    generic_outcome_share_by_source,
    outcome_breakdown,
    refetch_ratio,
)
from orion_aggregator.models.reachable_subset import (
    ReachableSubsetMember,
    ReachableSubsetRepository,
)
from orion_aggregator.models.source import Source

# Пороги приёмки — Task 10 brief, §Decisions 2 и 3; Р9 — этап 1.
_REFETCH_RATIO_THRESHOLD = 1.05
_GENERIC_OUTCOME_SHARE_THRESHOLD = 0.01
_DOWNLOAD_SUCCESS_RATE_THRESHOLD = 0.9

_REFETCH_RATIO_ENFORCED_FROM_STAGE = 3
"""Порог 1,05 на этапе 1 НЕ ПРЕДЪЯВЛЯЕТСЯ и предъявляться начнёт с этапа 3.

Повторы задачи ожили в задаче 4: постоянно недоступная страница даёт до пяти
строк слоя загрузок на один адрес, и порог недостижим до отрицательного кэша
этапа 3. Значение при этом печатается честным — прятать его значило бы прятать
цену настойчивости, — но помечено, чтобы красную строку в отчёте о приёмке не
приходилось объяснять устно и чтобы её нельзя было предъявить как невзятый
порог."""

_SUBSET_NOT_NAMED = (
    "подмножество не названо: приёмочная метрика Р9 считается только по НАЗВАННОМУ "
    "снимку достижимых источников — величина по неизвестно какому составу непроверяема"
)
_EMPTY_DENOMINATOR = (
    "знаменатель пуст: в окне нет ни одного решения стадии загрузки по источникам "
    "подмножества — считать не из чего"
)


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


_SUBSET_DESCRIPTION = (
    "Метка снимка достижимого подмножества, по которому считается доля успешных "
    "скачиваний (Р9). Без неё метрика не считается и вердикта не получает; "
    "неизвестная метка отвергается кодом 422."
)


def _coverage_payload(rate: DownloadSuccessRate) -> dict[str, int]:
    """Покрытие подмножества в ответе: числа, которые сходятся прямо здесь —
    считанные плюс молчащие равны размеру, четыре причины в сумме равны
    молчащим."""
    coverage = rate.coverage
    return {
        "subset_size": coverage.subset_size,
        "sources_settled": coverage.sources_settled,
        "sources_silent": coverage.sources_silent,
        "robots_forbidden": coverage.robots_forbidden,
        "unreachable": coverage.unreachable,
        "not_crawled": coverage.not_crawled,
        "crawled_without_pages": coverage.crawled_without_pages,
    }


def _download_success_payload(rate: DownloadSuccessRate | None) -> dict[str, Any]:
    """Первая величина Р9 с порогом и вердиктом.

    ВЕРДИКТ НИКОГДА НЕ ЗЕЛЁНЫЙ БЕЗ ЧИСЛА. `None` приходит двумя разными
    путями — подмножество не названо и знаменатель пуст, — и оба дают
    `meets_threshold: false` с НАЗВАННОЙ причиной. Непосчитанная метрика не
    считается взятой: молчаливое «сдано» на непроведённом прогоне — ровно та
    ошибка в сторону приёмки, против которой написано правило проекта.
    """
    if rate is None:
        return {
            "value": None,
            "threshold": _DOWNLOAD_SUCCESS_RATE_THRESHOLD,
            "meets_threshold": False,
            "reason": _SUBSET_NOT_NAMED,
        }
    payload: dict[str, Any] = {
        "value": rate.value,
        "threshold": _DOWNLOAD_SUCCESS_RATE_THRESHOLD,
        "meets_threshold": rate.value is not None
        and rate.value >= _DOWNLOAD_SUCCESS_RATE_THRESHOLD,
        "pages_taken": rate.pages_taken,
        "pages_settled": rate.pages_settled,
        "subset": {"label": rate.subset_label, "size": rate.subset_size},
        "coverage": _coverage_payload(rate),
    }
    if rate.value is None:
        payload["reason"] = _EMPTY_DENOMINATOR
    return payload


def _attempts_per_page_payload(rate: DownloadSuccessRate | None) -> dict[str, Any]:
    """Вторая величина Р9 — БЕЗ ВЕРДИКТА и с порогом, равным явному `null`.

    Два разных решения, и оба намеренные. Порог присутствует явным `null`,
    потому что потребитель обязан отличать «порога нет» от «поле забыли»:
    отсутствующий ключ читается как недоделка ответа и ломает всякого, кто
    ходит по ключу, а `null` читается как решение. Вердикта (`meets_threshold`)
    нет ВОВСЕ, потому что выносить его не по чему: на этапе 1 порог назначить
    не на чем, назначенный наугад хуже отсутствующего, а `meets_threshold:
    false` рядом с непосчитанным порогом прочитался бы как провал.
    """
    return {"value": rate.attempts_per_page if rate is not None else None, "threshold": None}


async def _rate_for_subset(
    session: AsyncSession,
    *,
    subset: str | None,
    settings: Settings,
    since: dt.datetime,
    until: dt.datetime,
) -> DownloadSuccessRate | None:
    """Метка из запроса, иначе из настройки, иначе метрика не считается вовсе.

    Неизвестная метка — 422, а не нули: опечатка в запросе не должна выглядеть
    как факт о системе, и уж тем более как «ничего не скачали».
    """
    label = subset if subset is not None else settings.reachable_subset_label
    if label is None:
        return None
    try:
        return await download_success_rate(session, since=since, until=until, subset=label)
    except UnknownSubsetError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


@app.get("/metrics/acceptance")
async def acceptance_metrics(
    since: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    until: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_app_settings)],
    subset: Annotated[str | None, Query(description=_SUBSET_DESCRIPTION)] = None,
) -> dict[str, Any]:
    """Приёмочные метрики за окно `[since, until)` вместе с порогами приёмки —
    вердикт, а не голое число (Task 10 brief, §Decisions 6).

    Метрик здесь четыре, и приёмочный порог предъявляется двум из них. Порог
    `refetch_ratio` на этапе 1 не предъявляется (`enforced: false`, см.
    `_REFETCH_RATIO_ENFORCED_FROM_STAGE`), а у второй величины Р9 порога нет
    вовсе.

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
    rate = await _rate_for_subset(
        session, subset=subset, settings=settings, since=window_since, until=window_until
    )
    return {
        "window": {"since": window_since.isoformat(), "until": window_until.isoformat()},
        "refetch_ratio": {
            "value": refetch,
            "threshold": _REFETCH_RATIO_THRESHOLD,
            "meets_threshold": refetch <= _REFETCH_RATIO_THRESHOLD,
            "enforced": False,
            "enforced_from_stage": _REFETCH_RATIO_ENFORCED_FROM_STAGE,
        },
        "generic_outcome_share": {
            "value": generic_share,
            "threshold": _GENERIC_OUTCOME_SHARE_THRESHOLD,
            "meets_threshold": generic_share <= _GENERIC_OUTCOME_SHARE_THRESHOLD,
        },
        "download_success_rate": _download_success_payload(rate),
        "attempts_per_page": _attempts_per_page_payload(rate),
        "outcome_breakdown": {
            group.value: {outcome.value: count for outcome, count in outcomes.items()}
            for group, outcomes in breakdown.items()
        },
    }


@app.get("/metrics/generic-outcome-share/by-source")
async def generic_outcome_share_breakdown(
    since: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    until: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: Annotated[int | None, Query(ge=1)] = None,
) -> dict[str, Any]:
    """Доля обобщённых исходов по источникам плюс `overall` — общая метрика на
    том же окне.

    Оба блока в одном ответе намеренно: два числа, которые обязаны сходиться,
    должны сходиться ПРЯМО В ОТВЕТЕ, а не после того, как читатель сложит
    столбец и сходит за общей цифрой во второй эндпоинт. Именно расхождение
    двух опубликованных чисел стоило этапу 0 переписывания критерия приёмки.

    ЗАПРОСОВ К БАЗЕ РОВНО ДВА, И ПРИ `limit` ТОЖЕ ДВА. `overall` берётся у
    `generic_outcome_counts`, который отдаёт числитель и знаменатель вместе с
    отношением: раньше здесь стояли три прохода по одному окну — разбивка,
    отношение и ВТОРАЯ, неурезанная разбивка ради счётчиков. Считать `overall`
    по урезанной выдаче нельзя: он описывал бы верхушку списка и не сходился бы
    с общей метрикой, то есть ровно тот дефект, ради устранения которого блок и
    стоит рядом.
    """
    window_since = since.astimezone(UTC)
    window_until = until.astimezone(UTC)
    rows = await generic_outcome_share_by_source(
        session, since=window_since, until=window_until, limit=limit
    )
    overall = await generic_outcome_counts(session, since=window_since, until=window_until)
    return {
        "window": {"since": window_since.isoformat(), "until": window_until.isoformat()},
        "sources": [
            {
                "source_id": str(row.source_id) if row.source_id is not None else None,
                "source_name": row.source_name,
                "generic": row.generic,
                "total": row.total,
                "share": row.share,
            }
            for row in rows
        ],
        "overall": {
            "share": overall.share,
            "threshold": _GENERIC_OUTCOME_SHARE_THRESHOLD,
            "meets_threshold": overall.share <= _GENERIC_OUTCOME_SHARE_THRESHOLD,
            "generic": overall.generic,
            "total": overall.total,
        },
    }


@app.get("/metrics/download-success/by-source")
async def download_success_breakdown(
    since: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    until: Annotated[AwareDatetime, Query(description=_WINDOW_BOUND_DESCRIPTION)],
    subset: Annotated[str, Query(description=_SUBSET_DESCRIPTION)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Доля успешных скачиваний по источникам плюс `overall` с покрытием.

    Отдельный маршрут, а не поле в `/metrics/acceptance`: разбивка нужна и сама
    по себе, а ответ приёмки и без того несёт четыре метрики. `subset` здесь
    ОБЯЗАТЕЛЕН — у разбивки нет осмысленного поведения «без знаменателя».
    """
    window_since = since.astimezone(UTC)
    window_until = until.astimezone(UTC)
    try:
        rows = await download_success_rate_by_source(
            session, since=window_since, until=window_until, subset=subset
        )
        overall = await download_success_rate(
            session, since=window_since, until=window_until, subset=subset
        )
    except UnknownSubsetError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {
        "window": {"since": window_since.isoformat(), "until": window_until.isoformat()},
        "subset": {"label": overall.subset_label, "size": overall.subset_size},
        "sources": [
            {
                "source_id": str(row.source_id),
                "source_name": row.source_name,
                "pages_taken": row.pages_taken,
                "pages_settled": row.pages_settled,
                "value": row.value,
                "attempts": row.attempts,
                "share_of_denominator": row.share_of_denominator,
            }
            for row in rows
        ],
        "overall": {
            "pages_taken": overall.pages_taken,
            "pages_settled": overall.pages_settled,
            "value": overall.value,
            "attempts": overall.attempts,
            "attempts_per_page": overall.attempts_per_page,
            "coverage": _coverage_payload(overall),
        },
    }


@app.get("/sources/reachable-subset/{label}")
async def reachable_subset(
    label: str, session: Annotated[AsyncSession, Depends(get_session)]
) -> dict[str, Any]:
    """Снимок достижимого подмножества целиком: метаданные замера и ВСЕ его
    члены — и принятые, и отвергнутые, каждый со своим вердиктом и причиной.

    Знаменатель проверяем только тогда, когда его можно прочитать: Р9 требует,
    чтобы двое, считая независимо, получили одно число. Отвергнутые стоят рядом
    с принятыми потому, что иначе на вопрос «почему источника нет в
    знаменателе» отвечает только выписка в `.md`, а она к моменту вопроса уже
    разойдётся с базой.

    Неизвестная метка — 404, а не пустой снимок: пустой читался бы как «замер
    сделан, достижимых нет».
    """
    repo = ReachableSubsetRepository(session)
    subset = await repo.get(label)
    if subset is None:
        raise HTTPException(status_code=404, detail=f"снимка с меткой {label!r} в базе нет")
    # Порядок ТОТ ЖЕ, что у `ReachableSubsetRepository.members`, и полный:
    # достижимые первыми, затем по имени источника, затем по его
    # идентификатору (имена не уникальны). Два чтения одного снимка,
    # расходящиеся порядком, делают сверку носителей (Р10, задача 13) либо
    # ложноположительной, либо ложноотрицательной — разбор в докстринге
    # `members`, сторож совпадения — `test_both_readings_of_a_snapshot_agree_on_the_order`.
    members = (
        await session.execute(
            sa.select(
                ReachableSubsetMember.source_id,
                Source.name,
                ReachableSubsetMember.entry_point_url,
                ReachableSubsetMember.reachable,
                ReachableSubsetMember.probe_outcome,
                ReachableSubsetMember.probe_reason,
            )
            .join(Source, Source.id == ReachableSubsetMember.source_id)
            .where(ReachableSubsetMember.subset_id == subset.id)
            .order_by(
                ReachableSubsetMember.reachable.desc(),
                Source.name,
                ReachableSubsetMember.source_id,
            )
        )
    ).all()
    return {
        "label": subset.label,
        "probed_at": subset.probed_at.astimezone(UTC).isoformat(),
        "network": subset.network,
        "probe_params": subset.probe_params,
        "document_path": subset.document_path,
        "created_at": subset.created_at.astimezone(UTC).isoformat(),
        "members": [
            {
                "source_id": str(row.source_id),
                "name": row.name,
                "entry_point_url": row.entry_point_url,
                "reachable": row.reachable,
                "probe_outcome": row.probe_outcome.value,
                "probe_reason": row.probe_reason,
            }
            for row in members
        ],
    }
