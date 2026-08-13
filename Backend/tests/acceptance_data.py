"""Размеченные данные приёмочных метрик Р9 — ОДНОЙ копией на всех потребителей.

Потребителя два: `tests/test_metrics.py` (сами величины) и `tests/test_api.py`
(их публикация). Копия этих помощников в каждом из двух файлов разъехалась бы
молча — и разъехалась бы ровно в том, чем считается «последнее решение»: тогда
метрика и эндпоинт проверялись бы на разных данных под одними именами.

Лежит рядом с `db_provisioning.py` и импортируется так же (`tests/` на
`sys.path` у pytest, см. `tests/health/conftest.py`, берущий фикстуры у
`pipeline.conftest`).

ПОЧЕМУ РЕШЕНИЯ КЛАДУТСЯ ПРЯМОЙ ВСТАВКОЙ, А НЕ ЧЕРЕЗ `DecisionJournal.record`.
Журнал намеренно не принимает `decided_at`: он всегда `server_default now()`, а
`now()` в PostgreSQL — `transaction_timestamp()`, неподвижный внутри
транзакции. Сессия тестов живёт в ОДНОЙ транзакции целиком, поэтому все решения
прогона получили бы одну метку, и первый ключ порядка (`decided_at DESC`) не
сторожил бы никто: метрика опиралась бы только на второй. Метки берутся у
`clock_timestamp()` — часов, идущих ВНУТРИ транзакции, — то есть у базы, а не
у литерала календаря. `outcome_group` заполняется тем же `group_of`, которым
его заполняет журнал: денормализация, на которой стоят запросы `metrics.py`,
остаётся согласованной с `outcome`.

Решения НЕ стадии загрузки и наблюдения за источником пишутся, наоборот,
прод-путём (`DecisionJournal.record`, `SourceHealth.after_crawl`): метки
времени им безразличны, а вот пересчёт доли неудач внутри `after_crawl` —
нет.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Iterable, Sequence

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import get_settings
from orion_aggregator.domain.outcomes import Outcome, group_of
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.fetching.robots import UnavailableKind
from orion_aggregator.health import CrawlObservation, SourceHealth
from orion_aggregator.journal import (
    ConfigSnapshotRegistry,
    DecisionJournal,
    PipelineStage,
    ensure_decision_partition,
)
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.reachable_subset import ReachableSubset, ReachableSubsetRepository
from orion_aggregator.models.source import Source

WIDE_SINCE = dt.datetime(2000, 1, 1, tzinfo=dt.UTC)
WIDE_UNTIL = dt.datetime(2100, 1, 1, tzinfo=dt.UTC)
"""Окно шире любого «сейчас» прогона: метки решений приходят от часов базы, и
привязать к ним границы тесту нечем."""

SUBSET_NETWORK = "одна сеть, один адрес, один заход (meta.vantage отчёта разведки)"
SUBSET_PROBE_PARAMS = {"request_timeout_s": 20.0, "retries": 0, "host_delay_ms": 2000}
SUBSET_DOCUMENT = "Backend/docs/достижимое-подмножество.md"


async def make_source(session: AsyncSession, home_url: str, *, name: str | None = None) -> Source:
    """Источник реестра. `home_url` служит и адресом, и умолчанием имени —
    сцены различают источники именно по нему."""
    source = Source(
        name=name if name is not None else home_url,
        home_url=home_url,
        type=SourceType.FEED,
        entry_point_url=f"{home_url}feed/",
        next_crawl_at=dt.datetime.now(dt.UTC),
    )
    session.add(source)
    await session.flush()
    return source


async def _snapshot(session: AsyncSession) -> int:
    return await ConfigSnapshotRegistry(session).ensure({"acceptance_data": 1})


async def _clock(session: AsyncSession) -> dt.datetime:
    """`clock_timestamp()` — часы, идущие ВНУТРИ транзакции. `now()` здесь не
    годится: он фиксирован на транзакцию, а сессия тестов и есть одна
    транзакция."""
    moment = (await session.execute(sa.select(sa.func.clock_timestamp()))).scalar_one()
    assert isinstance(moment, dt.datetime)
    return moment


def _decision(
    *,
    decided_at: dt.datetime,
    stage: PipelineStage,
    outcome: Outcome,
    reason: str,
    source: Source | None,
    url_normalized: str | None,
    config_snapshot_id: int,
) -> Decision:
    return Decision(
        decided_at=decided_at,
        stage=stage,
        outcome=outcome,
        outcome_group=group_of(outcome),
        reason=reason,
        source_id=source.id if source is not None else None,
        url_normalized=url_normalized,
        config_snapshot_id=config_snapshot_id,
        source_rules_version=1,
    )


async def attempts(
    session: AsyncSession,
    source: Source | None,
    url: str,
    outcomes: Sequence[Outcome],
) -> None:
    """Последовательность попыток ОДНОГО адреса: по решению стадии FETCH на
    каждый исход, в порядке списка, с РАЗЛИЧАЮЩИМИСЯ и возрастающими метками
    времени. Последним решением адреса становится последний элемент списка.

    `source=None` — законная строка журнала: `Decision.source_id` объявлен
    nullable намеренно (решение 8 задачи 7), решение об адресе может быть
    принято раньше, чем известен источник.
    """
    base = await _clock(session)
    config_snapshot_id = await _snapshot(session)
    for step, outcome in enumerate(outcomes):
        session.add(
            _decision(
                decided_at=base + dt.timedelta(milliseconds=step),
                stage=PipelineStage.FETCH,
                outcome=outcome,
                reason=f"попытка #{step} по адресу {url}: {outcome.value}",
                source=source,
                url_normalized=url,
                config_snapshot_id=config_snapshot_id,
            )
        )
    await session.flush()


async def attempts_at(
    session: AsyncSession,
    source: Source | None,
    url: str,
    pairs: Sequence[tuple[dt.datetime, Outcome]],
) -> None:
    """То же с ЗАДАННЫМИ метками — для проверки границ окна. Партиция-дом под
    выбранный тестом месяц создаётся здесь же: миграция 0004 заводит только две
    (текущий месяц и следующий), и вставка в чужой месяц падала бы «no
    partition of relation "decision" found for row»."""
    config_snapshot_id = await _snapshot(session)
    for moment, outcome in pairs:
        await ensure_decision_partition(session, moment.date().replace(day=1))
        session.add(
            _decision(
                decided_at=moment,
                stage=PipelineStage.FETCH,
                outcome=outcome,
                reason=f"решение на заданной метке по адресу {url}: {outcome.value}",
                source=source,
                url_normalized=url,
                config_snapshot_id=config_snapshot_id,
            )
        )
    await session.flush()


async def same_instant_attempts(
    session: AsyncSession,
    source: Source | None,
    url: str,
    outcomes: Sequence[Outcome],
) -> None:
    """Решения стадии FETCH с ОДНОЙ И ТОЙ ЖЕ меткой времени — так их пишет
    задача 4, записывая решение об исчерпании попыток той же транзакцией, что и
    последнюю неудачу. Порядок между ними задаёт только `id`."""
    moment = await _clock(session)
    config_snapshot_id = await _snapshot(session)
    for step, outcome in enumerate(outcomes):
        session.add(
            _decision(
                decided_at=moment,
                stage=PipelineStage.FETCH,
                outcome=outcome,
                reason=f"решение #{step} одной транзакции по адресу {url}: {outcome.value}",
                source=source,
                url_normalized=url,
                config_snapshot_id=config_snapshot_id,
            )
        )
        # По строке за flush: `id` — bigserial, и порядок его значений обязан
        # совпасть с порядком списка, иначе сцена проверяла бы не то.
        await session.flush()


async def decisions_at_stage(
    session: AsyncSession,
    source: Source | None,
    stage: PipelineStage,
    outcomes: Sequence[Outcome],
) -> None:
    """Решения НЕ стадии загрузки — прод-путём через журнал, каждое по своему
    адресу: слитые на один адрес, они не отличали бы фильтр по стадии от
    свёртки по адресу."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    for step, outcome in enumerate(outcomes):
        await journal.record(
            stage=stage,
            outcome=outcome,
            reason=f"решение стадии {stage.value} #{step}: {outcome.value}",
            source_id=source.id if source is not None else None,
            url_normalized=f"https://staged.example/{stage.value}/{step}",
            source_rules_version=1,
        )


async def failed_group_decisions(
    session: AsyncSession, source: Source | None, *, generic: int, specific: int
) -> None:
    """Решения групп «взять не удалось»/«извлечь не удалось» — знаменатель доли
    обобщённых исходов: `generic` штук с обобщённым исходом и `specific` с
    названным."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    marker = source.id if source is not None else "без источника"
    for step in range(generic):
        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=Outcome.UNKNOWN_FAILURE,
            reason=f"исход назвать не удалось #{step}",
            source_id=source.id if source is not None else None,
            url_normalized=f"https://generic.example/{marker}/{step}",
            source_rules_version=1,
        )
    for step in range(specific):
        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=Outcome.TIMEOUT,
            reason=f"таймаут при скачивании #{step}",
            source_id=source.id if source is not None else None,
            url_normalized=f"https://specific.example/{marker}/{step}",
            source_rules_version=1,
        )


async def observe(
    session: AsyncSession,
    source: Source,
    outcome: Outcome,
    *,
    unavailable_kind: UnavailableKind | None = None,
) -> None:
    """Наблюдение за обходом — ПРОД-ПУТЁМ (`SourceHealth.after_crawl`), а не
    своей вставкой: внутри него пересчитывается доля неудач, и фикстура,
    кладущая строку мимо, проверяла бы SQL, которого в проде нет."""
    await SourceHealth(session, get_settings()).after_crawl(
        CrawlObservation(
            crawl_id=uuid.uuid4(),
            source_id=source.id,
            task_id=None,
            outcome=outcome,
            status_code=None,
            content_size=None,
            content_sha256=None,
            elapsed_ms=None,
            links_found=None,
            links_skipped=None,
            links_passed_gate=None,
            links_enqueued=None,
            schedule_lag_s=None,
            parse_rules_version=source.parse_rules_version,
            unavailable_kind=unavailable_kind,
        )
    )


async def create_subset(
    session: AsyncSession,
    label: str,
    *,
    reachable: Iterable[Source] = (),
    unreachable: Iterable[Source] = (),
) -> ReachableSubset:
    """Снимок достижимого подмножества с вердиктом на КАЖДЫЙ опрошенный
    источник — и на принятые, и на отвергнутые."""
    members: list[tuple[Source, bool, Outcome, str]] = [
        (source, True, Outcome.ACCEPTED, "точка входа ответила 200") for source in reachable
    ]
    members += [
        (source, False, Outcome.BOT_PROTECTION, "точка входа не пустила замер")
        for source in unreachable
    ]
    return await ReachableSubsetRepository(session).create(
        label=label,
        probed_at=dt.datetime.now(dt.UTC),
        network=SUBSET_NETWORK,
        probe_params=SUBSET_PROBE_PARAMS,
        document_path=SUBSET_DOCUMENT,
        members=members,
    )


async def last_counted_fetch_outcome(session: AsyncSession) -> Outcome:
    """Исход решения, которое метрика обязана счесть ПОСЛЕДНИМ по своему
    порядку сравнения.

    ВТОРАЯ ФОРМУЛИРОВКА того же правила, и она сходится с первой не обещанием:
    сцена, которая её зовёт, тем же прогоном утверждает и численный результат
    метрики. Разойдись эти два выражения — падает одно из двух утверждений.
    """
    row = (
        await session.execute(
            sa.select(Decision.outcome)
            .where(Decision.stage == PipelineStage.FETCH)
            .order_by(Decision.decided_at.desc(), Decision.id.desc())
            .limit(1)
        )
    ).scalar_one()
    return Outcome(row)
