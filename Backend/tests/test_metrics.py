"""Тесты приёмочных метрик (`orion_aggregator.metrics`) — Task 10.

Каждый тест проверяет один SQL-агрегат на размеченных данных, записанных тем
же путём, что и в проде: `Fetch` — прямой вставкой строки в слой загрузок,
`Decision` — через `journal.DecisionJournal.record`, чтобы упражнялась та же
денормализация `outcome_group`, от которой зависят запросы `metrics.py`.
"""

from datetime import UTC, date, datetime, timedelta

import pytest
import pytest_asyncio

from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup, group_of
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import (
    ConfigSnapshotRegistry,
    DecisionJournal,
    PipelineStage,
    ensure_decision_partition,
)
from orion_aggregator.metrics import generic_outcome_share, outcome_breakdown, refetch_ratio
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio

# Окно, заведомо шире любого мыслимого "сейчас" в момент прогона тестов:
# DecisionJournal.record не принимает decided_at (он всегда server-side
# now()), так что тестам, которые пишут решения через журнал, нужен диапазон,
# гарантированно охватывающий текущий момент, а не привязка к часам БД.
_WIDE_SINCE = datetime(2000, 1, 1, tzinfo=UTC)
_WIDE_UNTIL = datetime(2100, 1, 1, tzinfo=UTC)


@pytest_asyncio.fixture
async def source(session) -> Source:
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


async def _snapshot(session) -> int:
    return await ConfigSnapshotRegistry(session).ensure({"v": 1})


def _decision_at(
    decided_at: datetime, outcome: Outcome, *, config_snapshot_id: int, source: Source
) -> Decision:
    """Решение с ЗАДАННЫМ `decided_at` — прямой вставкой строки, а не через
    `DecisionJournal.record`: журнал намеренно не принимает `decided_at`
    (он всегда server-side `now()`), а проверить границу окна можно только на
    метках, выбранных тестом. `outcome_group` заполняется тем же `group_of`,
    которым его заполняет журнал, — денормализация, на которой стоят запросы
    `metrics.py`, остаётся согласованной с `outcome`."""
    return Decision(
        decided_at=decided_at,
        stage=PipelineStage.CLASSIFY,
        outcome=outcome,
        outcome_group=group_of(outcome),
        reason=f"решение на границе окна: {outcome.value}",
        source_id=source.id,
        url_normalized=f"https://a.example/boundary/{outcome.value}",
        config_snapshot_id=config_snapshot_id,
        source_rules_version=1,
    )


# --- refetch_ratio ---------------------------------------------------------


async def test_refetch_ratio_counts_downloads_per_unique_url(session, source):
    """Три загрузки двух адресов → 1.5: два обращения к одному и тому же
    адресу (первое — TIMEOUT, повторное — ACCEPTED, ровно та ситуация, ради
    которой введена метрика) и одно обращение к другому адресу."""
    since = datetime(2026, 4, 1, tzinfo=UTC)
    until = datetime(2026, 5, 1, tzinfo=UTC)
    session.add_all(
        [
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/dup",
                final_url="https://a.example/dup",
                outcome=Outcome.TIMEOUT,
                fetched_at=since + timedelta(days=1),
            ),
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/dup",
                final_url="https://a.example/dup",
                outcome=Outcome.ACCEPTED,
                fetched_at=since + timedelta(days=2),
            ),
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/single",
                final_url="https://a.example/single",
                outcome=Outcome.ACCEPTED,
                fetched_at=since + timedelta(days=3),
            ),
        ]
    )
    await session.flush()

    ratio = await refetch_ratio(session, since=since, until=until)
    assert ratio == 1.5


async def test_refetch_ratio_returns_zero_for_an_empty_window(session):
    """Пустое окно (тихий час, ни одной загрузки) — законный результат
    запроса: `0.0`, а не ZeroDivisionError и не None."""
    since = datetime(2020, 1, 1, tzinfo=UTC)
    until = datetime(2020, 1, 2, tzinfo=UTC)

    ratio = await refetch_ratio(session, since=since, until=until)
    assert ratio == 0.0


async def test_refetch_ratio_window_is_half_open(session, source):
    """Строка ровно в `since` входит в окно, строка ровно в `until` — нет.

    Обе строки используют один и тот же `url_normalized`, поэтому результат
    численно различает три возможных исхода: если обе строки посчитаны —
    2 загрузки / 1 адрес = 2.0; если ни одна — пустое окно = 0.0; и только
    если верна половинчатая граница (`since` включена, `until` — нет) —
    1 загрузка / 1 адрес = 1.0."""
    since = datetime(2026, 3, 1, tzinfo=UTC)
    until = datetime(2026, 3, 2, tzinfo=UTC)
    session.add_all(
        [
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/boundary",
                final_url="https://a.example/boundary",
                outcome=Outcome.ACCEPTED,
                fetched_at=since,
            ),
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/boundary",
                final_url="https://a.example/boundary",
                outcome=Outcome.ACCEPTED,
                fetched_at=until,
            ),
        ]
    )
    await session.flush()

    ratio = await refetch_ratio(session, since=since, until=until)
    assert ratio == 1.0


# --- generic_outcome_share ---------------------------------------------------


async def test_generic_outcome_share_is_zero_when_every_outcome_is_specific(session, source):
    """Ни одно решение окна не несёт обобщённого исхода → доля равна нулю."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.OFF_TOPIC,
        reason="не по теме источника",
        source_id=source.id,
        url_normalized="https://a.example/1",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.FETCH,
        outcome=Outcome.TIMEOUT,
        reason="таймаут при скачивании",
        source_id=source.id,
        url_normalized="https://a.example/2",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/3",
        source_rules_version=1,
    )

    share = await generic_outcome_share(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert share == 0.0


async def test_generic_outcome_share_catches_unknown_failure(session, source):
    """Одна строка ошибки, скрывавшая четыре состояния, — главная поломка
    предшественника: одно решение из десяти решений групп FETCH_FAILED/
    EXTRACT_FAILED с UNKNOWN_FAILURE → доля 0.1.

    Главный тест правки (решение Р6, ответ 4 сверки): знаменатель — решения
    групп «взять не удалось» и «извлечь не удалось», а НЕ все решения окна.
    Девять специфичных исходов здесь намеренно взяты из этих же групп
    (TIMEOUT — FETCH_FAILED), а не из группы NOT_MATERIAL/TAKEN, — иначе тест
    не отличал бы новый знаменатель от старого. Отличие проверяется ниже:
    добавление успешных решений (TAKEN, NOT_MATERIAL) в то же окно при
    старом знаменателе (все решения окна) уменьшило бы долю — здесь она
    обязана остаться той же, потому что новый знаменатель эти решения не
    видит вовсе."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.FETCH,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="классификатор не смог присвоить типизированный исход",
        source_id=source.id,
        url_normalized="https://a.example/generic",
        source_rules_version=1,
    )
    for i in range(9):
        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=Outcome.TIMEOUT,
            reason=f"таймаут при скачивании #{i}",
            source_id=source.id,
            url_normalized=f"https://a.example/specific-{i}",
            source_rules_version=1,
        )

    share = await generic_outcome_share(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert share == pytest.approx(0.1)

    # Добавляем в то же окно решения успешных групп — TAKEN и NOT_MATERIAL.
    # При старом знаменателе (все решения окна) метрика упала бы до 1/25
    # вместо 1/10: знаменатель вырос бы на 15 решений, которые к «взять/
    # извлечь не удалось» отношения не имеют. Новый знаменатель их не видит,
    # и доля обязана остаться прежней.
    for i in range(10):
        await journal.record(
            stage=PipelineStage.CLASSIFY,
            outcome=Outcome.ACCEPTED,
            reason=f"прошёл классификацию #{i}",
            source_id=source.id,
            url_normalized=f"https://a.example/accepted-{i}",
            source_rules_version=1,
        )
    for i in range(5):
        await journal.record(
            stage=PipelineStage.CLASSIFY,
            outcome=Outcome.OFF_TOPIC,
            reason=f"не по теме источника #{i}",
            source_id=source.id,
            url_normalized=f"https://a.example/off-topic-{i}",
            source_rules_version=1,
        )

    share_after_successes = await generic_outcome_share(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL
    )
    assert share_after_successes == pytest.approx(0.1)


async def test_generic_outcome_share_denominator_empty_when_only_successful_groups(session, source):
    """Окно содержит решения только успешных групп (TAKEN, NOT_MATERIAL) — ни
    одного решения FETCH_FAILED/EXTRACT_FAILED. Знаменатель пуст → `0.0`, а не
    исключение (то же правило полуоткрытого окна, что и в `refetch_ratio`)."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/1",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.OFF_TOPIC,
        reason="не по теме источника",
        source_id=source.id,
        url_normalized="https://a.example/2",
        source_rules_version=1,
    )

    share = await generic_outcome_share(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert share == 0.0


async def test_generic_outcome_share_excludes_decisions_outside_window(session, source):
    """Решение группы EXTRACT_FAILED, которое существует в базе, но не
    попадает в запрошенное окно, не считается ни в числителе, ни в
    знаменателе."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.FETCH,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="исход не удалось определить",
        source_id=source.id,
        url_normalized="https://a.example/outside",
        source_rules_version=1,
    )

    # Решение действительно записано и видно широкому окну.
    wide_share = await generic_outcome_share(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert wide_share == 1.0

    future_since = datetime.now(UTC) + timedelta(days=365)
    future_until = future_since + timedelta(days=1)
    share = await generic_outcome_share(session, since=future_since, until=future_until)
    assert share == 0.0


async def test_generic_outcome_share_returns_zero_for_an_empty_window(session):
    """Пустое окно — `0.0`, а не деление на ноль."""
    since = datetime(2020, 1, 1, tzinfo=UTC)
    until = datetime(2020, 1, 2, tzinfo=UTC)

    share = await generic_outcome_share(session, since=since, until=until)
    assert share == 0.0


# --- outcome_breakdown -------------------------------------------------------


async def test_outcome_breakdown_counts_decisions_by_group_and_outcome(session, source):
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/1",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/2",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.OFF_TOPIC,
        reason="не по теме источника",
        source_id=source.id,
        url_normalized="https://a.example/3",
        source_rules_version=1,
    )

    breakdown = await outcome_breakdown(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)

    assert breakdown[OutcomeGroup.TAKEN][Outcome.ACCEPTED] == 2
    assert breakdown[OutcomeGroup.NOT_MATERIAL][Outcome.OFF_TOPIC] == 1


async def test_outcome_breakdown_omits_groups_with_no_rows(session, source):
    """Группа без единой строки в окне отсутствует в словаре целиком — а не
    присутствует в нём с пустым вложенным словарём, по которому вызывающий
    код мог бы вслепую проиндексировать."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/only",
        source_rules_version=1,
    )

    breakdown = await outcome_breakdown(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)

    assert set(breakdown.keys()) == {OutcomeGroup.TAKEN}
    assert OutcomeGroup.NOT_MATERIAL not in breakdown
    assert OutcomeGroup.FETCH_FAILED not in breakdown
    assert OutcomeGroup.EXTRACT_FAILED not in breakdown


async def test_outcome_breakdown_window_is_half_open(session, source):
    """Решение ровно в `since` входит в окно, решение ровно в `until` — нет.

    По образцу `test_refetch_ratio_window_is_half_open` — у двух соседних
    метрик оконный тест был, у этой не было ни одного: оба её теста звали
    метрику столетним окном (2000-01-01 … 2100-01-01), а третий утверждал
    `== {}` на пустой базе. Фильтр окна поэтому не сторожил никто — удаление
    `.where(decided_at >= since, decided_at < until)` оставляло прогон
    зелёным целиком.

    Два решения взяты из РАЗНЫХ групп, поэтому результат численно различает
    три возможных исхода: если посчитаны обе строки — в словаре два ключа,
    TAKEN и NOT_MATERIAL; если ни одной — пустой словарь; и только при верной
    полуоткрытой границе (`since` включена, `until` — нет) остаётся ровно
    один ключ TAKEN с одним `accepted`.
    """
    since = datetime(2026, 3, 1, tzinfo=UTC)
    until = datetime(2026, 3, 2, tzinfo=UTC)
    # `decision` партиционирована помесячно, а миграция 0004 создаёт партиции
    # только на текущий и следующий месяц — под выбранные тестом метки
    # партиция-дом нужна своя, иначе вставка падает с «no partition of
    # relation "decision" found for row».
    await ensure_decision_partition(session, date(2026, 3, 1))
    config_snapshot_id = await _snapshot(session)
    session.add_all(
        [
            _decision_at(
                since, Outcome.ACCEPTED, config_snapshot_id=config_snapshot_id, source=source
            ),
            _decision_at(
                until, Outcome.OFF_TOPIC, config_snapshot_id=config_snapshot_id, source=source
            ),
        ]
    )
    await session.flush()

    breakdown = await outcome_breakdown(session, since=since, until=until)

    assert breakdown == {OutcomeGroup.TAKEN: {Outcome.ACCEPTED: 1}}
