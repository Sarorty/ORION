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


async def test_refetch_ratio_ignores_downloads_made_before_the_window(session, source):
    """Загрузки СТАРШЕ `since` не считаются — ни в числителе, ни в знаменателе.

    `test_refetch_ratio_window_is_half_open` проверяет обе границы строками,
    стоящими РОВНО на них, и потому ловит сдвиг границы на такт (`>` вместо
    `>=`), но не ловит полное отсутствие нижнего фильтра: строк левее `since`
    у него нет вовсе. Разница между этими двумя поломками не косметическая —
    метрика без нижнего края считается по всей истории, длинный хвост
    уникальных адресов тянет отношение к 1.0, и окно, в котором страницы
    качались по три раза, проходит порог 1,05 молча.

    Здесь два скачивания одного адреса лежат ДО окна и одно — внутри, все три
    по ОДНОМУ адресу, поэтому результат численно различает три исхода:
    посчитаны все три — 3.0, ни одной — 0.0, и только при верном нижнем крае
    окна — 1.0.
    """
    since = datetime(2026, 4, 1, tzinfo=UTC)
    until = datetime(2026, 5, 1, tzinfo=UTC)
    session.add_all(
        [
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/long-tail",
                final_url="https://a.example/long-tail",
                outcome=outcome,
                fetched_at=moment,
            )
            for moment, outcome in (
                (since - timedelta(days=2), Outcome.TIMEOUT),
                (since - timedelta(days=1), Outcome.ACCEPTED),
                (since + timedelta(days=1), Outcome.ACCEPTED),
            )
        ]
    )
    await session.flush()

    ratio = await refetch_ratio(session, since=since, until=until)
    assert ratio == 1.0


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


async def test_generic_outcome_share_counts_every_generic_decision(session, source):
    """Числитель — СКОЛЬКО обобщённых решений, а не «встречались ли они».

    Все существующие тесты числителя кладут в окно ровно одно обобщённое
    решение, а на одной строке `count(...)` и `count(distinct ...)` дают
    одинаковый ответ — то есть схлопывание числителя в «1» ими не различимо.
    Цена схлопывания максимальная и молчаливая: тысяча `unknown_failure` из
    тысячи решений дала бы долю 1/1000 = 0.001 ≤ 1% и объявила бы этап
    сданным ровно на той болезни, ради измерения которой метрика написана
    (единственная фраза предшественника, встретившаяся 3165 раз).

    Два обобщённых решения из четырёх → 0.5. Схлопнутый числитель дал бы
    0.25, и тест это видит.
    """
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    for i in range(2):
        await journal.record(
            stage=PipelineStage.CLASSIFY,
            outcome=Outcome.UNKNOWN_FAILURE,
            reason=f"классификатор не смог присвоить типизированный исход #{i}",
            source_id=source.id,
            url_normalized=f"https://a.example/generic-{i}",
            source_rules_version=1,
        )
    for i in range(2):
        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=Outcome.TIMEOUT,
            reason=f"таймаут при скачивании #{i}",
            source_id=source.id,
            url_normalized=f"https://a.example/specific-{i}",
            source_rules_version=1,
        )

    share = await generic_outcome_share(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert share == pytest.approx(0.5)


async def test_generic_outcome_share_window_is_half_open(session, source):
    """Решение ровно в `since` входит в окно, решение ровно в `until` — нет.

    У двух соседних метрик такой тест есть, у этой не было ни одного: два её
    теста зовут метрику столетним окном, третий — окном в будущем, где тот же
    ответ даёт один только фильтр `>= since`. Обе границы поэтому не сторожил
    никто, а направление обеих ошибок — вниз по доле, то есть В СТОРОНУ
    ПРИЁМКИ: окно без верхнего края вбирает здоровый хвост и разбавляет им
    долю, а сдвинутый на такт нижний край теряет решение целиком (у соседнего
    окна `< until`, так что оно не попадает и туда).

    Оба решения принадлежат группам знаменателя (EXTRACT_FAILED и
    FETCH_FAILED), но обобщённое из них только первое, поэтому результат
    численно различает три исхода: посчитаны оба — 0.5, ни одного — 0.0, и
    только при верной полуоткрытой границе — 1.0.
    """
    since = datetime(2026, 3, 1, tzinfo=UTC)
    until = datetime(2026, 3, 2, tzinfo=UTC)
    # Партиция-дом под выбранные тестом метки — та же причина, что и в
    # `test_outcome_breakdown_window_is_half_open`.
    await ensure_decision_partition(session, date(2026, 3, 1))
    config_snapshot_id = await _snapshot(session)
    session.add_all(
        [
            _decision_at(
                since,
                Outcome.UNKNOWN_FAILURE,
                config_snapshot_id=config_snapshot_id,
                source=source,
            ),
            _decision_at(
                until, Outcome.TIMEOUT, config_snapshot_id=config_snapshot_id, source=source
            ),
        ]
    )
    await session.flush()

    share = await generic_outcome_share(session, since=since, until=until)
    assert share == 1.0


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


async def test_the_death_of_a_task_is_counted_by_the_same_yardstick_as_any_decision(
    session, source
):
    """Стадия `QUEUE` входит в метрику НАРАВНЕ со всеми: фильтра по стадии в
    `generic_outcome_share` нет, и это решение, а не упущение.

    Запись о смерти задачи — решение о материале, и судится оно той же меркой.
    Метрика спрашивает ровно одно: назвала ли система, что произошло. Спрятать
    от неё именно ту стадию, где записывается честное «не знаем», значит
    ослепить её на том единственном случае, ради которого она заведена: задача,
    пять раз упавшая неназванным исключением, и умирает неназванной.

    Опасение двойного счёта, из-за которого стадия `QUEUE` вообще появилась,
    относится к ДРУГОЙ величине Р9 — «попыток на страницу», — она считается по
    решениям стадии загрузки, и наличие отдельной стадии её и защищает (сторож
    — `tests/pipeline/test_outcome_routing.py::
    test_the_death_of_a_task_is_recorded_at_the_queue_stage_not_at_fetch`).
    Прятать стадию `queue` от ВСЕХ метрик разом ради этого не нужно и нельзя.

    Различать два пути смерти (свой `fail()` и сторож аренды) метрике не
    требуется, и третьей стадии ради этого не заводится: арифметика честна в обе
    стороны, что и проверяется двумя шагами ниже численно.

    Числа подобраны так, чтобы отличать все четыре реализации фильтра. После
    шага «названная смерть»: без фильтра 1/4, с фильтром в обоих концах 1/3, с
    фильтром только в знаменателе 1/3. После шага «неназванная смерть»: без
    фильтра 2/5, в обоих концах 1/3, только в знаменателе 2/3, только в
    числителе 1/5. Возврат фильтра краснит уже на первом из двух утверждений.
    """
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    # Попытки: три решения стадии загрузки, из них одно обобщённое.
    await journal.record(
        stage=PipelineStage.FETCH,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="исход попытки назвать не удалось",
        source_id=source.id,
        url_normalized="https://a.example/generic",
        source_rules_version=1,
    )
    for i in range(2):
        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=Outcome.SOURCE_UNREACHABLE,
            reason=f"источник не отвечает #{i}",
            source_id=source.id,
            url_normalized=f"https://a.example/specific-{i}",
            source_rules_version=1,
        )

    assert await generic_outcome_share(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL
    ) == pytest.approx(1 / 3)

    # Задача, умершая с НАЗВАННЫМ исходом: одна строка в знаменатель, доля
    # падает. Так и должно быть — про эту задачу нам всё известно.
    await journal.record(
        stage=PipelineStage.QUEUE,
        outcome=Outcome.SOURCE_UNREACHABLE,
        reason="попытки исчерпаны (5 из 5), задача больше не будет выполнена",
        source_id=source.id,
        url_normalized="https://a.example/dead-named",
        source_rules_version=1,
    )

    assert await generic_outcome_share(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL
    ) == pytest.approx(0.25), (
        "смерть с названным исходом не попала в знаменатель: фильтр по стадии "
        "вернулся, и метрика больше не видит целую стадию решений"
    )

    # Задача, умершая НЕНАЗВАННОЙ (пять падений с исключением либо смерть по
    # истечении аренды, где исхода не сообщили ни разу): единица в оба конца.
    # Это правда, а не искажение: мы действительно не смогли назвать, что
    # произошло, — и метрика заведена ровно для этого случая.
    await journal.record(
        stage=PipelineStage.QUEUE,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="попытки исчерпаны (5 из 5), задача больше не будет выполнена",
        source_id=source.id,
        url_normalized="https://a.example/dead-unnamed",
        source_rules_version=1,
    )

    assert await generic_outcome_share(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL
    ) == pytest.approx(0.4), (
        "смерть с обобщённым исходом не подняла долю: метрика ослеплена на том "
        "единственном случае, ради которого она заведена"
    )


# Здесь стоял `test_generic_outcome_share_returns_zero_for_an_empty_window`:
# вызов метрики на окне, в котором нет ни одной строки вообще. Единственная
# ветка, которую он исполнял, — защита пустого знаменателя (`total == 0 ->
# 0.0`), и её же исполняет стоящий ВЫШЕ
# `test_generic_outcome_share_denominator_empty_when_only_successful_groups` —
# строго сильнее: у него в окне решения есть, и пустой знаменатель получается
# ФИЛЬТРОМ ПО ГРУППЕ, а не отсутствием данных. Проверено снятием защиты
# (`return generic / total` без ветки): заместитель падает
# `ZeroDivisionError` на той же мутации. Границ окна удалённый тест поймать не
# мог по построению — строк в его окне нет, поэтому знаменатель нулевой при
# любом фильтре.
# Соседний `test_refetch_ratio_returns_zero_for_an_empty_window` НЕ удалён: он
# единственный юнит-уровневый сторож той же ветки в `refetch_ratio`.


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


async def test_outcome_breakdown_keeps_every_outcome_within_one_group(session, source):
    """В группе остаются ВСЕ её исходы, а не последний пришедший из БД.

    Оба существующих теста разбивки кладут в каждую группу ровно по одному
    исходу, поэтому не отличают накопление от перезаписи. Если вложенный
    словарь группы пересоздаётся на каждой строке, читатель приёмки видит «в
    not_material только too_old», не видит off_topic и не догадывается, что
    чего-то не видит: таблица выглядит целой. Именно по этой таблице ловится
    «одна строка на все случаи жизни», ради которой журнал и заведён.
    """
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.OFF_TOPIC,
        reason="не по теме источника",
        source_id=source.id,
        url_normalized="https://a.example/off-topic",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.TOO_OLD,
        reason="публикация старше горизонта интереса",
        source_id=source.id,
        url_normalized="https://a.example/too-old",
        source_rules_version=1,
    )

    breakdown = await outcome_breakdown(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)

    assert breakdown[OutcomeGroup.NOT_MATERIAL] == {Outcome.OFF_TOPIC: 1, Outcome.TOO_OLD: 1}


async def test_outcome_breakdown_counts_decisions_not_distinct_addresses(session, source):
    """Считаются РЕШЕНИЯ, а не различные адреса, по которым они приняты.

    Существующий тест счёта берёт два `ACCEPTED` по РАЗНЫМ адресам — при счёте
    различных адресов он дал бы ту же двойку и потому эту подмену не видит.
    Здесь оба решения по ОДНОМУ адресу: шторм повторов по одной странице
    обязан выглядеть в разбивке штормом, а не единственным событием (а
    решения, у которых `url_normalized` вообще нет, при счёте адресов дали бы
    группе ноль при непустых строках).
    """
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    for i in range(2):
        await journal.record(
            stage=PipelineStage.CLASSIFY,
            outcome=Outcome.ACCEPTED,
            reason=f"прошёл классификацию, попытка #{i}",
            source_id=source.id,
            url_normalized="https://a.example/one-and-the-same",
            source_rules_version=1,
        )

    breakdown = await outcome_breakdown(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)

    assert breakdown[OutcomeGroup.TAKEN][Outcome.ACCEPTED] == 2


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
