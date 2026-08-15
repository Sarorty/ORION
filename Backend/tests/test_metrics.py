"""Тесты приёмочных метрик (`orion_aggregator.metrics`) — Task 10.

Каждый тест проверяет один SQL-агрегат на размеченных данных, записанных тем
же путём, что и в проде: `Fetch` — прямой вставкой строки в слой загрузок,
`Decision` — через `journal.DecisionJournal.record`, чтобы упражнялась та же
денормализация `outcome_group`, от которой зависят запросы `metrics.py`.
"""

from datetime import UTC, date, datetime, timedelta

import pytest
import pytest_asyncio
from acceptance_data import (
    attempts as _attempts,
)
from acceptance_data import (
    attempts_at as _attempts_at,
)
from acceptance_data import (
    attempts_without_an_address as _attempts_without_address,
)
from acceptance_data import (
    create_subset as _create_subset,
)
from acceptance_data import (
    decisions_at_stage as _decisions_at_stage,
)
from acceptance_data import (
    decisions_at_stage_at as _decisions_at_stage_at,
)
from acceptance_data import (
    failed_group_decisions as _failed_group_decisions,
)
from acceptance_data import (
    last_counted_fetch_outcome as _last_counted_outcome,
)
from acceptance_data import (
    make_source as _source,
)
from acceptance_data import (
    observe as _observe,
)
from acceptance_data import (
    observe_at as _observe_at,
)
from acceptance_data import (
    same_instant_attempts as _same_instant_attempts,
)

from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup, group_of
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import (
    ConfigSnapshotRegistry,
    DecisionJournal,
    PipelineStage,
    ensure_decision_partition,
)
from orion_aggregator.metrics import (
    UnknownSubsetError,
    download_success_rate,
    download_success_rate_by_source,
    generic_outcome_share,
    generic_outcome_share_by_source,
    outcome_breakdown,
    refetch_ratio,
)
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


def _fetch(
    source: Source,
    url_normalized: str,
    *,
    stage: PipelineStage,
    outcome: Outcome = Outcome.ACCEPTED,
    fetched_at: datetime | None = None,
) -> Fetch:
    """Строка слоя загрузок. `stage` — ИМЕНОВАННЫЙ и обязательный, как и у
    `pipeline._fetch_row`: умолчание здесь означало бы, что забывший вызывающий
    молча припишет опрос точки входа к страницам — ровно та поломка, ради
    которой колонка заведена."""
    row = Fetch(
        source_id=source.id,
        url_normalized=url_normalized,
        final_url=url_normalized,
        outcome=outcome,
        stage=stage,
    )
    if fetched_at is not None:
        row.fetched_at = fetched_at
    return row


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
            _fetch(
                source,
                "https://a.example/dup",
                stage=PipelineStage.FETCH,
                outcome=Outcome.TIMEOUT,
                fetched_at=since + timedelta(days=1),
            ),
            _fetch(
                source,
                "https://a.example/dup",
                stage=PipelineStage.FETCH,
                fetched_at=since + timedelta(days=2),
            ),
            _fetch(
                source,
                "https://a.example/single",
                stage=PipelineStage.FETCH,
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
            _fetch(
                source,
                "https://a.example/long-tail",
                stage=PipelineStage.FETCH,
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
            _fetch(
                source, "https://a.example/boundary", stage=PipelineStage.FETCH, fetched_at=since
            ),
            _fetch(
                source, "https://a.example/boundary", stage=PipelineStage.FETCH, fetched_at=until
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


# --- download_success_rate (Р9) --------------------------------------------
#
# Формула Р9 в редакции от 12.08.2026: успешных скачиваний = адреса, чьё
# ПОСЛЕДНЕЕ решение стадии загрузки в окне принадлежит группе «материал взят»,
# делить на все адреса, по которым в окне было хотя бы одно решение стадии
# загрузки. Единица наблюдения — пара «источник и адрес». Из знаменателя не
# вычитается ничего.


@pytest.fixture
def subset_of(session):
    """Снимок достижимого подмножества с указанными вердиктами.

    Отвергнутые кладутся рядом с принятыми: иначе на вопрос «почему источника
    нет в знаменателе» отвечает только документ, а он к моменту вопроса уже
    разойдётся с базой.
    """

    async def make(label, *, reachable=(), unreachable=()):
        return await _create_subset(session, label, reachable=reachable, unreachable=unreachable)

    return make


async def test_download_success_rate_is_pages_taken_over_pages_settled(session, subset_of):
    """Формула Р9 (редакция 12.08.2026) дословно: числитель — адреса, чьё
    ПОСЛЕДНЕЕ решение стадии FETCH в окне принадлежит группе «материал взят»;
    знаменатель — все адреса, по которым в окне было хотя бы одно решение
    стадии FETCH. По парам «источник и адрес»."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    for n in range(9):
        await _attempts(session, inside, f"https://in.example/{n}", [Outcome.ACCEPTED])
    await _attempts(session, inside, "https://in.example/paid", [Outcome.PAYWALL])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (9, 10, 0.9)


async def test_download_success_rate_counts_pages_not_attempts(session, subset_of):
    """Адрес, взятый с третьей попытки, — это ОДНА взятая страница из одной, а
    не одна треть. Счёт по попыткам давал бы 1/3 и делал бы приёмку функцией
    `task_max_attempts`; на этом решении этап и переписал формулу."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(
        session,
        inside,
        "https://in.example/x",
        [Outcome.TIMEOUT, Outcome.TIMEOUT, Outcome.ACCEPTED],
    )

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (1, 1, 1.0)
    assert (rate.attempts, rate.attempts_per_page) == (3, 3.0)


async def test_download_success_rate_does_not_move_when_the_retry_limit_changes(session, subset_of):
    """СТОРОЖ ПРИНЯТОГО РЕШЕНИЯ. Один и тот же ход событий, записанный при
    пределе повторов 3 и при пределе 8, обязан дать ОДНО число: метрика мерит
    страницы, а предел повторов — настройка, и приёмка, которую можно взять
    правкой конфигурации, не приёмка. Если этот тест когда-нибудь начнёт
    падать — значит формулу откатили к счёту по попыткам, и падать он должен
    громко."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(session, inside, "https://in.example/ok", [Outcome.ACCEPTED])
    await _attempts(session, inside, "https://in.example/dead", [Outcome.TIMEOUT] * 3)

    at_three = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    await _attempts(session, inside, "https://in.example/dead", [Outcome.TIMEOUT] * 5)
    at_eight = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )

    assert at_three.value == at_eight.value == 0.5
    # Цена настойчивости видна во ВТОРОЙ величине, а не в первой.
    assert at_three.attempts_per_page < at_eight.attempts_per_page


async def test_an_address_still_retrying_at_the_window_edge_counts_as_a_failure(session, subset_of):
    """Финальность — по последнему решению В ОКНЕ (Р9). Адрес, который на
    границе ещё повторяется, засчитывается неудачей. Из трёх правил выбрано
    единственное, ошибающееся в сторону отказа: исключать неразрешённые
    значило бы сдвигать вердикт в сторону приёмки, а ждать разрешения — делать
    метрику не функцией своих аргументов."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts_at(
        session,
        inside,
        "https://in.example/x",
        [(datetime(2026, 8, 20, 11, 59, tzinfo=UTC), Outcome.TIMEOUT)],
    )
    await _attempts_at(  # успех уже ЗА границей окна — в это окно он не входит
        session,
        inside,
        "https://in.example/x",
        [(datetime(2026, 8, 20, 12, 30, tzinfo=UTC), Outcome.ACCEPTED)],
    )

    rate = await download_success_rate(
        session,
        since=datetime(2026, 8, 20, 11, 0, tzinfo=UTC),
        until=datetime(2026, 8, 20, 12, 0, tzinfo=UTC),
        subset="этап-1",
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (0, 1, 0.0)


async def test_the_last_decision_of_an_address_is_deterministic_within_one_transaction(
    session, subset_of
):
    """`decided_at` берётся из `now()`, а `now()` в PostgreSQL фиксирован на
    всю транзакцию. Задача 4 пишет решение об исчерпании попыток В ТОЙ ЖЕ
    транзакции, что и последнюю неудачу, — две строки с одинаковой меткой
    времени. Порядок задаётся полностью (`decided_at DESC, id DESC`), иначе
    два независимых подсчёта дают разные числа на одних и тех же данных.

    Исходы двух строк намеренно взяты ИЗ РАЗНЫХ ГРУПП: возьми обе из группы
    «взять не удалось», как они и приходят от задачи 4, — и порядок между ними
    на результат не влиял бы вовсе, то есть сцена зеленела бы при любом
    порядке. Здесь верный порядок даёт 0 взятых страниц, обратный — 1.
    """
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    # Две строки с ОДНИМ decided_at: ACCEPTED (меньший id) и SOURCE_UNREACHABLE
    # (больший id) — последней обязана считаться вторая.
    await _same_instant_attempts(
        session,
        inside,
        "https://in.example/x",
        [Outcome.ACCEPTED, Outcome.SOURCE_UNREACHABLE],
    )

    first = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    second = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert first == second
    assert (first.pages_taken, first.pages_settled) == (0, 1)
    assert await _last_counted_outcome(session) is Outcome.SOURCE_UNREACHABLE


async def test_the_same_address_from_two_sources_is_two_pairs(session, subset_of):
    """Единица наблюдения — пара «источник и адрес» (Р9). Иначе перепечатка
    одного материала двумя источниками схлопывала бы две единицы в одну, и
    разбивка по источникам перестала бы сходиться с общей величиной."""
    one = await _source(session, "https://one.example/")
    two = await _source(session, "https://two.example/")
    await subset_of("этап-1", reachable=[one, two])
    await _attempts(session, one, "https://shared.example/a", [Outcome.ACCEPTED])
    await _attempts(session, two, "https://shared.example/a", [Outcome.BOT_PROTECTION])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (1, 2, 0.5)


async def test_attempts_per_page_connects_the_two_denominators(session, subset_of):
    """Вторая величина считается по ТОМУ ЖЕ знаменателю, что и первая, поэтому
    старую долю «по попыткам» из двух опубликованных чисел можно получить
    делением, а не отдельным запросом. Свойство не косметическое: оно не даёт
    появиться третьему, ни с чем не сходящемуся числу."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(session, inside, "https://in.example/ok", [Outcome.ACCEPTED])
    await _attempts(session, inside, "https://in.example/slow", [Outcome.TIMEOUT] * 3)

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.value, rate.attempts, rate.attempts_per_page) == (0.5, 4, 2.0)
    assert rate.value / rate.attempts_per_page == 0.25  # столько же дал бы счёт по попыткам


async def test_download_success_rate_counts_the_whole_taken_group_not_only_accepted(
    session, subset_of
):
    """Числитель берётся по ГРУППЕ: на этапе 4 в неё войдёт «отправлено
    аналитику как спорное», и формула не должна ломаться от пополнения."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(session, inside, "https://in.example/a", [Outcome.ACCEPTED])
    await _attempts(session, inside, "https://in.example/b", [Outcome.DISPUTED_TO_ANALYST])
    await _attempts(session, inside, "https://in.example/c", [Outcome.TIMEOUT])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled) == (2, 3)


async def test_download_success_rate_subtracts_nothing_from_the_denominator(session, subset_of):
    """«Из знаменателя не вычитается ничего» (Р9): ни «не найдено», ни платный
    доступ, ни защита от роботов, ни «не статья». Обращение состоялось,
    материала мы не получили — значит не скачали."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    for path, outcome in (
        ("a", Outcome.ACCEPTED),
        ("b", Outcome.PAGE_NOT_FOUND),
        ("c", Outcome.PAYWALL),
        ("d", Outcome.BOT_PROTECTION),
        ("e", Outcome.NOT_AN_ARTICLE),
    ):
        await _attempts(session, inside, f"https://in.example/{path}", [outcome])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (1, 5, 0.2)


async def test_download_success_rate_ignores_sources_outside_the_subset(session, subset_of):
    """Вне знаменателя — те, кто не пустил НАС при замере 12.08.2026 (запрет в
    `robots.txt` или ответ не 2xx на точке входа), а не те, кто не пускал
    предшественника. Разница проверена данными: из восемнадцати его
    отказников машинных девять, и семь ответили нашему прогону 200 — они
    лежат в подмножестве и в знаменателе (Р12, оговорка)."""
    inside = await _source(session, "https://in.example/")
    outside = await _source(session, "https://out.example/")
    await subset_of("этап-1", reachable=[inside], unreachable=[outside])
    await _attempts(session, inside, "https://in.example/a", [Outcome.ACCEPTED])
    for n in range(40):
        await _attempts(session, outside, f"https://out.example/{n}", [Outcome.BOT_PROTECTION])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.subset_size) == (1, 1, 1)


async def test_download_success_rate_ignores_stages_other_than_fetch(session, subset_of):
    """`robots_disallowed` приходит стадией GATE (Р7), «нового нет» — стадией
    COLLECT (Р8). Оба остаются вне знаменателя ПО СТАДИИ, а не списком
    исключений: списка в формуле нет и расширить его в свою пользу нечем."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(session, inside, "https://in.example/a", [Outcome.ACCEPTED])
    await _decisions_at_stage(session, inside, PipelineStage.GATE, [Outcome.ROBOTS_DISALLOWED] * 12)
    await _decisions_at_stage(session, inside, PipelineStage.COLLECT, [Outcome.NOT_MODIFIED] * 24)

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value, rate.attempts) == (1, 1, 1.0, 1)


async def test_download_success_rate_ignores_decisions_without_a_source(session, subset_of):
    """`Decision.source_id` nullable по построению. Такую строку нельзя
    отнести к подмножеству — она не входит НИ В ЧИСЛИТЕЛЬ, НИ В ЗНАМЕНАТЕЛЬ,
    и это записано тестом, а не подразумевается."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(session, inside, "https://in.example/a", [Outcome.ACCEPTED])
    await _attempts(session, None, "https://orphan.example/x", [Outcome.SOURCE_UNREACHABLE] * 5)

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.attempts) == (1, 1, 1)


async def test_download_success_rate_ignores_decisions_without_an_address(session, subset_of):
    """ЧЕТВЁРТОЕ НЕСУЩЕЕ УСЛОВИЕ `_last_fetch_decisions`, и до этой сцены оно
    снималось бесследно, при том что докстринг подзапроса называет его среди
    четырёх вещей, на которых держится формула.

    Единица наблюдения Р9 — ПАРА «источник и адрес». Решение без адреса пары не
    образует, и путь, который его пишет, в конвейере есть: отказ задачи,
    прерванной исключением, журналируется стадией самой задачи
    (`pipeline._TASK_STAGES` — у страничной это `FETCH`) и несёт
    `task.url_normalized`, а он nullable.

    ЧТО ИМЕННО ЕДЕТ БЕЗ УСЛОВИЯ, названо числом, а не «портится». `PARTITION BY
    source_id, url_normalized` считает NULL ОДНИМ значением, поэтому все
    безадресные решения источника схлопываются в одну лишнюю единицу
    знаменателя — единицу, за которой не стоит ни одной страницы. Здесь это
    одна взятая страница из одной (1.0) против одной из двух (0.5): приёмочная
    метрика проседает вдвое от строк, которые в неё входить не должны, и
    объяснить просадку по разбивке будет нечем — источник у этих строк тот же.
    """
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    await _attempts(session, inside, "https://in.example/a", [Outcome.ACCEPTED])
    await _attempts_without_address(session, inside, [Outcome.UNKNOWN_FAILURE] * 3)

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (1, 1, 1.0), (
        "решение без адреса вошло в знаменатель приёмочной метрики: единица наблюдения "
        "Р9 — пара «источник и адрес», а пары здесь нет"
    )
    # Вторая величина считается по тому же знаменателю и потому едет вместе с
    # первой: без условия число попыток на страницу стало бы (1+3)/2 = 2.0.
    assert (rate.attempts, rate.attempts_per_page) == (1, 1.0)
    # Разбивка по источникам идёт тем же подзапросом — сумма обязана сойтись.
    by_source = await download_success_rate_by_source(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert [(row.pages_taken, row.pages_settled) for row in by_source] == [(1, 1)]


async def test_download_success_rate_of_an_empty_denominator_is_none_not_one(session, subset_of):
    """Пустой знаменатель у метрики «чем больше, тем лучше»: 1.0 — молчаливая
    приёмка непроведённого прогона, 0.0 — вердикт по данным там, где данных
    нет. Обе цифры лгут, поэтому value = None, а счётчики отдаются рядом."""
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert (rate.value, rate.pages_taken, rate.pages_settled) == (None, 0, 0)
    assert rate.attempts_per_page is None  # у второй величины тот же знаменатель


async def test_download_success_rate_rejects_an_unknown_subset(session):
    """Опечатка в метке — не факт о системе. Неизвестное подмножество даёт
    отказ, а не пустой результат, который читается как «ничего не скачали»."""
    with pytest.raises(UnknownSubsetError):
        await download_success_rate(
            session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1-опечатка"
        )


async def test_download_success_rate_window_is_half_open(session, subset_of):
    """`since <= decided_at < until`, как у остальных метрик: два соседних
    окна не считают одну строку дважды.

    Оба решения — по ОДНОМУ адресу и из разных групп, поэтому результат
    численно различает три исхода: посчитаны оба (последним стал бы TIMEOUT) —
    (0, 1); ни одного — (0, 0) и `value is None`; и только при верной
    полуоткрытой границе — (1, 1).
    """
    inside = await _source(session, "https://in.example/")
    await subset_of("этап-1", reachable=[inside])
    since = datetime(2026, 3, 1, tzinfo=UTC)
    until = datetime(2026, 3, 2, tzinfo=UTC)
    await _attempts_at(
        session,
        inside,
        "https://in.example/boundary",
        [(since, Outcome.ACCEPTED), (until, Outcome.TIMEOUT)],
    )

    rate = await download_success_rate(session, since=since, until=until, subset="этап-1")
    assert (rate.pages_taken, rate.pages_settled, rate.value) == (1, 1, 1.0)


async def test_download_success_rate_by_source_sums_to_the_overall_value(session, subset_of):
    """Сумма числителей и знаменателей разбивки равна общей величине. Пары
    «источник и адрес» выбраны единицей наблюдения именно ради этого: при
    группировке по одному адресу перепечатка попадала бы к одному источнику и
    сумма не сходилась бы."""
    big = await _source(session, "https://big.example/", name="крупный")
    small = await _source(session, "https://small.example/", name="мелкий")
    await subset_of("этап-1", reachable=[big, small])
    # У крупного 8 адресов (7 взято), у мелкого 2 (1 взят).
    for n in range(7):
        await _attempts(session, big, f"https://big.example/{n}", [Outcome.ACCEPTED])
    await _attempts(session, big, "https://big.example/failed", [Outcome.TIMEOUT])
    await _attempts(session, small, "https://small.example/ok", [Outcome.ACCEPTED])
    await _attempts(session, small, "https://small.example/failed", [Outcome.PAYWALL])

    overall = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    rows = await download_success_rate_by_source(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert sum(r.pages_taken for r in rows) == overall.pages_taken == 8
    assert sum(r.pages_settled for r in rows) == overall.pages_settled == 10
    assert sum(r.attempts for r in rows) == overall.attempts


async def test_download_success_rate_by_source_shows_the_share_of_the_denominator(
    session, subset_of
):
    """Условие читаемости итога, а не украшение: по фактическим данным разведки
    один источник (Snyk, 1662 записи из 4132) даёт 40% знаменателя, вместе с
    Intel 471 — 54%, а у двенадцати источников подмножества лента пуста. Общее
    число без этой доли читается не тем, чем является, поэтому доля считается
    метрикой, а не прикидывается глазами по отчёту."""
    dominant = await _source(session, "https://dominant.example/", name="доминирующий")
    modest = await _source(session, "https://modest.example/", name="скромный")
    await subset_of("этап-1", reachable=[dominant, modest])
    for n in range(8):
        await _attempts(session, dominant, f"https://dominant.example/{n}", [Outcome.ACCEPTED])
    for n in range(2):
        await _attempts(session, modest, f"https://modest.example/{n}", [Outcome.ACCEPTED])

    rows = await download_success_rate_by_source(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert [(r.source_name, r.share_of_denominator) for r in rows] == [
        ("доминирующий", 0.8),
        ("скромный", 0.2),
    ]


async def test_download_success_rate_by_source_omits_sources_that_yielded_no_pages(
    session, subset_of
):
    """Источник с пустой лентой не создаёт ни одной задачи на загрузку, значит
    его нет ни в числителе, ни в знаменателе (Р9, «свойство формулы»). В
    разбивке он ОТСУТСТВУЕТ, а не стоит с нулевой долей: ноль здесь читался бы
    как «загрузчик у него не работает», тогда как загрузчик к нему не ходил.
    Живость источника меряет здоровье источника (Р6), а не эта метрика."""
    silent = await _source(session, "https://silent.example/", name="молчащий")
    await subset_of("этап-1", reachable=[silent])

    rows = await download_success_rate_by_source(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    assert rows == []


async def test_download_success_rate_by_source_rejects_an_unknown_subset(session):
    """Тот же отказ, что и у общей величины: разбивка неизвестного
    подмножества — не пустой список, а опечатка."""
    with pytest.raises(UnknownSubsetError):
        await download_success_rate_by_source(
            session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1-опечатка"
        )


# --- покрытие подмножества: третье число рядом с числителем и знаменателем ---
#
# ЗАЧЕМ ОНО. Метрика фильтрует по стадии загрузки, поэтому адреса, не дошедшие
# до загрузки, в знаменатель не попадают вовсе — и метрика ОТ ПАДЕНИЯ ХОСТА
# УЛУЧШАЕТСЯ. Измерено A/B на страничной задаче: при живом `robots.txt` и
# лежащей странице — 5 решений стадии загрузки; при лежащем целиком хосте — 0,
# потому что решение уходит на стадию ворот. Пять единиц знаменателя
# превращаются в ноль.
#
# КАК СЧИТАЕТСЯ. Ключом, а не эвристикой по окну времени: источник подмножества,
# не давший ни одного решения стадии загрузки, относится к причине по
# ПОСЛЕДНЕМУ СВОЕМУ НАБЛЮДЕНИЮ в окне (`observed_at DESC, id DESC` — тот же
# полный порядок, что у `health._FAILURE_RATIO_SQL`, и по той же причине), а
# вид недоступности читается из типизированной колонки наблюдения, а не из
# `details` решения.


async def test_coverage_counts_the_subset_sources_that_produced_no_download_decisions(
    session, subset_of
):
    """Третье число: сколько источников подмножества дали в окне НОЛЬ решений
    стадии загрузки. Без него знаменатель, схлопнувшийся до одного источника,
    и знаменатель по всему подмножеству выглядят в отчёте одинаково."""
    alive = await _source(session, "https://alive.example/", name="живой")
    silent = await _source(session, "https://silent.example/", name="молчащий")
    await subset_of("этап-1", reachable=[alive, silent])
    await _attempts(session, alive, "https://alive.example/a", [Outcome.ACCEPTED])

    rate = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1"
    )
    coverage = rate.coverage
    assert (coverage.subset_size, coverage.sources_settled, coverage.sources_silent) == (2, 1, 1)
    assert coverage.not_crawled == 1  # наблюдений в окне у него нет вовсе


async def test_coverage_tells_a_forbidding_rule_from_a_silent_host(session, subset_of):
    """ГЛАВНОЕ РАЗЛИЧЕНИЕ, ради которого в наблюдение заведён вид
    недоступности. Оба источника дают исход `robots_disallowed` и оба молчат в
    знаменателе — но «владелец сайта запретил» и «хост не отвечал» это разные
    вещи: первое законное исключение, второе потерянный материал.

    До появления типизированной колонки различить их можно было только разбором
    `details` решения, то есть свободного JSON, — и обе причины сливались в
    одну."""
    forbidden = await _source(session, "https://forbidden.example/", name="запрещённый")
    fallen = await _source(session, "https://fallen.example/", name="упавший")
    await subset_of("этап-1", reachable=[forbidden, fallen])
    # Правило владельца: `robots.txt` прочитан, вида недоступности нет.
    await _observe(session, forbidden, Outcome.ROBOTS_DISALLOWED)
    # Хост не отвечает вовсе: `robots.txt` недостижим, значит правил мы не
    # знаем и по RFC 9309 §2.3.1.4 не идём — тот же исход, другая причина.
    await _observe(session, fallen, Outcome.ROBOTS_DISALLOWED, unavailable_kind="unreachable")

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert (coverage.robots_forbidden, coverage.unreachable) == (1, 1)


async def test_a_fallen_host_improves_the_rate_and_only_coverage_says_so(session, subset_of):
    """A/B из ревью задачи 8, воспроизведённое численно: доля УЛУЧШАЕТСЯ от
    того, что мы потеряли материал, и по двум опубликованным числам этого не
    видно.

    Живой хост, отвечающий отказом, даёт пять единиц знаменателя и долю 0.4.
    Тот же хост, лёгший целиком, не даёт ни одной — доля становится 0.8. Третье
    число (покрытие) — единственное, что отличает эти два состояния.
    """
    good_live = await _source(session, "https://good-live.example/", name="исправный при живом")
    bad_live = await _source(session, "https://bad-live.example/", name="отвечающий отказом")
    await subset_of("живой-хост", reachable=[good_live, bad_live])
    good_fallen = await _source(
        session, "https://good-fallen.example/", name="исправный при мёртвом"
    )
    fallen = await _source(session, "https://fallen.example/", name="лежащий целиком")
    await subset_of("упавший-хост", reachable=[good_fallen, fallen])

    for good in (good_live, good_fallen):
        host = good.home_url
        for n in range(4):
            await _attempts(session, good, f"{host}{n}", [Outcome.ACCEPTED])
        await _attempts(session, good, f"{host}failed", [Outcome.TIMEOUT])
    for n in range(5):
        await _attempts(session, bad_live, f"https://bad-live.example/{n}", [Outcome.TIMEOUT])
    # Лежащий целиком до загрузки не доходит: решение приняли ворота.
    await _observe(session, fallen, Outcome.ROBOTS_DISALLOWED, unavailable_kind="unreachable")

    live = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="живой-хост"
    )
    lost = await download_success_rate(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="упавший-хост"
    )

    assert (live.value, live.pages_settled) == (0.4, 10)
    assert (lost.value, lost.pages_settled) == (0.8, 5), (
        "метрика обязана улучшиться от потери хоста — именно поэтому рядом с ней "
        "публикуется покрытие"
    )
    assert live.coverage.sources_silent == 0
    assert (lost.coverage.sources_silent, lost.coverage.unreachable) == (1, 1)


async def test_coverage_counts_a_source_whose_every_page_was_forbidden_as_forbidden(
    session, subset_of
):
    """Запрет бывает не только на точке входа: листинг разобран, а каждая его
    страница отвергнута воротами. Источник даёт ноль решений стадии загрузки, и
    причина у этого нуля — правило, а не недоступность."""
    polite = await _source(session, "https://polite.example/", name="вежливо отвергнутый")
    await subset_of("этап-1", reachable=[polite])
    await _observe(session, polite, Outcome.ACCEPTED)
    await _decisions_at_stage(session, polite, PipelineStage.GATE, [Outcome.ROBOTS_DISALLOWED] * 3)

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert (coverage.robots_forbidden, coverage.crawled_without_pages) == (1, 0)


async def test_coverage_keeps_a_crawled_source_without_new_addresses_apart(session, subset_of):
    """ЧЕТВЁРТАЯ причина, названная явно, а не подшитая к одной из трёх.
    Источник обойдён, доступен, ничего не запрещал — и просто не дал новых
    адресов (пустая лента, «нового нет», всё уже разобрано). Записать это
    «недоступностью» значило бы объявить потерей то, что потерей не является;
    записать «запретом правилом» — приписать источнику запрет, которого он не
    объявлял. Обе подмены названы поимённо, потому что обе выглядят
    безобидно."""
    quiet = await _source(session, "https://quiet.example/", name="тихий")
    await subset_of("этап-1", reachable=[quiet])
    await _observe(session, quiet, Outcome.ACCEPTED)

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert coverage.crawled_without_pages == 1
    assert (coverage.robots_forbidden, coverage.unreachable, coverage.not_crawled) == (0, 0, 0)


async def test_coverage_classifies_by_the_last_observation_of_the_window(session, subset_of):
    """МОДЕЛЬ СЧЁТА НАЗВАНА: причина берётся по ПОСЛЕДНЕМУ наблюдению окна, тем
    же полным порядком (`observed_at DESC, id DESC`), что и «последнее решение»
    в самой метрике. Иначе источник, полдня лежавший и к вечеру поднявшийся,
    вечно числился бы недоступным.

    МЕТКИ РАЗВЕДЕНЫ ВО ВРЕМЕНИ, и это исправление, а не украшение. Прежняя
    редакция ставила оба наблюдения обычным `observe`, то есть в одну и ту же
    метку: `observed_at` получает умолчание `now()` = `transaction_timestamp()`,
    неподвижное внутри транзакции, а сессия теста и есть одна транзакция.
    Порядок тогда задавал только `id`, и мутация `observed_at.desc()` ->
    `.asc()` — то есть «первое наблюдение вместо последнего» — оставляла сюиту
    зелёной (воспроизведено, 1124 passed). Теперь недоступность записана утром,
    подъём — вечером, и первый ключ порядка что-то значит."""
    recovered = await _source(session, "https://recovered.example/", name="поднявшийся")
    await subset_of("этап-1", reachable=[recovered])
    morning = datetime(2026, 3, 1, 9, tzinfo=UTC)
    evening = datetime(2026, 3, 1, 21, tzinfo=UTC)
    await _observe_at(
        session,
        recovered,
        Outcome.ROBOTS_DISALLOWED,
        observed_at=morning,
        unavailable_kind="unreachable",
    )
    await _observe_at(session, recovered, Outcome.ACCEPTED, observed_at=evening)

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert (coverage.unreachable, coverage.crawled_without_pages) == (0, 1)


async def test_coverage_does_not_classify_a_source_by_an_observation_outside_the_window(
    session, subset_of
):
    """ОКНО У ПОСЛЕДНЕГО НАБЛЮДЕНИЯ ЕСТЬ, и оно значит ровно то, что говорит:
    наблюдение, сделанное ДО окна, о поведении источника В ОКНЕ не говорит
    ничего. Источник, обойдённый в прошлом месяце и не обойдённый в этом, —
    «не обходился», а не «недоступен».

    Снятие условия `since <= observed_at < until` у `last_observation`
    оставляло сюиту зелёной (воспроизведено, 1124 passed): во всех прежних
    сценах наблюдения ставились «сейчас», а окна брались заведомо широкими
    (2000-2100), поэтому наблюдение лежало внутри окна ВСЕГДА, и отличить
    «внутри» от «где угодно» было нечем.

    ОБЛАСТЬ ЭТОЙ ОШИБКИ У́ЖЕ, ЧЕМ КАЖЕТСЯ, и это стоит назвать, а не
    промолчать: `last_observation` классифицирует ТОЛЬКО МОЛЧАВШИЕ источники —
    те, у кого в окне нет ни одного решения стадии загрузки. Знаменатель
    приёмочной метрики от него не зависит вовсе; едет РАЗБИВКА ПРИЧИН
    МОЛЧАНИЯ, то есть третье публикуемое число. Оно и стережётся здесь.
    """
    stale = await _source(session, "https://stale.example/", name="обойдённый в прошлом месяце")
    await subset_of("этап-1", reachable=[stale])
    await _observe_at(
        session, stale, Outcome.SOURCE_UNREACHABLE, observed_at=datetime(2026, 2, 1, tzinfo=UTC)
    )

    coverage = (
        await download_success_rate(
            session,
            since=datetime(2026, 3, 1, tzinfo=UTC),
            until=datetime(2026, 3, 2, tzinfo=UTC),
            subset="этап-1",
        )
    ).coverage
    assert (coverage.not_crawled, coverage.unreachable) == (1, 0), (
        "источник отнесён к недоступным по наблюдению ЗА пределами окна: разбивка "
        "причин молчания стала описывать не тот период, о котором её спросили"
    )


async def test_coverage_does_not_count_page_refusals_made_outside_the_window(session, subset_of):
    """У ОТКАЗОВ ВОРОТ НА СТРАНИЦАХ СВОЁ ОКНО, и оно не декоративно. Снятие
    условия `since <= decided_at < until` у `page_refusals` оставляло сюиту
    зелёной (воспроизведено, 1124 passed) ровно по той же причине, что и у
    соседа: все решения прогона лежали внутри любого окна, каким его брали
    сцены.

    Сцена: источник обойдён В окне и новых адресов не дал, а запреты его
    страниц относятся к прошлому месяцу — тогда он был закрыт правилом, сейчас
    уже нет. Правильный ответ — «обойдён, адресов не дал»; ответ без окна —
    «запрещён правилом», то есть система объявила бы законным исключением
    источник, который сегодня ничего не запрещает.
    """
    reopened = await _source(session, "https://reopened.example/", name="переставший запрещать")
    await subset_of("этап-1", reachable=[reopened])
    since = datetime(2026, 3, 1, tzinfo=UTC)
    until = datetime(2026, 3, 2, tzinfo=UTC)
    await _observe_at(
        session, reopened, Outcome.ACCEPTED, observed_at=datetime(2026, 3, 1, 12, tzinfo=UTC)
    )
    await _decisions_at_stage_at(
        session,
        reopened,
        PipelineStage.GATE,
        [(datetime(2026, 2, 10, tzinfo=UTC), Outcome.ROBOTS_DISALLOWED)] * 3,
    )

    coverage = (
        await download_success_rate(session, since=since, until=until, subset="этап-1")
    ).coverage
    assert (coverage.crawled_without_pages, coverage.robots_forbidden) == (1, 0), (
        "прошлогодние отказы ворот объявили источник запрещённым сегодня"
    )


async def test_coverage_does_not_classify_a_source_by_an_observation_after_the_window(
    session, subset_of
):
    """ВЕРХНЯЯ ГРАНИЦА ОКНА У ПОСЛЕДНЕГО НАБЛЮДЕНИЯ, и до этой сцены её не
    держало ничто.

    Сосед выше (`..._by_an_observation_outside_the_window`) ставит наблюдение ДО
    окна, то есть роняет только `observed_at >= since`; условие `observed_at <
    until` снималось при зелёной сюите. Разница не формальная: отчёт за
    прошедший период обязан отвечать о ТОМ периоде. Источник, не обойдённый в
    окне и обойдённый уже ПОСЛЕ него, — «не обходился», и приписать ему
    доступность по наблюдению из будущего значит задним числом переписать
    закрытый отчёт: та же величина, посчитанная завтра, дала бы другое число на
    тех же данных — ровно то, что Р9 запрещает своей последней фразой.

    Как и у соседа, область ошибки у́же, чем кажется: `last_observation`
    классифицирует только МОЛЧАВШИЕ источники, то есть едет разбивка причин
    молчания — третье публикуемое число.
    """
    late = await _source(session, "https://late.example/", name="обойдённый после окна")
    await subset_of("этап-1", reachable=[late])
    await _observe_at(session, late, Outcome.ACCEPTED, observed_at=datetime(2026, 3, 5, tzinfo=UTC))

    coverage = (
        await download_success_rate(
            session,
            since=datetime(2026, 3, 1, tzinfo=UTC),
            until=datetime(2026, 3, 2, tzinfo=UTC),
            subset="этап-1",
        )
    ).coverage
    assert (coverage.not_crawled, coverage.crawled_without_pages) == (1, 0), (
        "источник объявлен обойдённым по наблюдению ЗА верхней границей окна: разбивка "
        "причин молчания описывает не тот период, о котором её спросили"
    )


async def test_coverage_does_not_count_page_refusals_made_after_the_window(session, subset_of):
    """Та же верхняя граница у ВТОРОГО окна покрытия — у отказов ворот на
    страницах, и она снималась так же бесследно.

    Сцена зеркальна соседней (`..._made_outside_the_window`), и зеркальность
    здесь и есть предмет: там запреты в прошлом, здесь — в будущем. Источник
    обойдён В окне и новых адресов не дал; запрещать свои страницы он начал
    ПОСЛЕ окна. Правильный ответ — «обойдён, адресов не дал»: в том периоде, о
    котором спрашивают, он ничего не запрещал. Ответ без верхней границы —
    «запрещён правилом», то есть система задним числом объявляет законным
    исключением потерю, случившуюся в отчёте, который уже закрыт.
    """
    closing = await _source(session, "https://closing.example/", name="запретивший позже")
    await subset_of("этап-1", reachable=[closing])
    since = datetime(2026, 3, 1, tzinfo=UTC)
    until = datetime(2026, 3, 2, tzinfo=UTC)
    await _observe_at(
        session, closing, Outcome.ACCEPTED, observed_at=datetime(2026, 3, 1, 12, tzinfo=UTC)
    )
    await _decisions_at_stage_at(
        session,
        closing,
        PipelineStage.GATE,
        [(datetime(2026, 4, 10, tzinfo=UTC), Outcome.ROBOTS_DISALLOWED)] * 3,
    )

    coverage = (
        await download_success_rate(session, since=since, until=until, subset="этап-1")
    ).coverage
    assert (coverage.crawled_without_pages, coverage.robots_forbidden) == (1, 0), (
        "отказы ворот из БУДУЩЕГО объявили источник запрещённым в уже закрытом окне"
    )


async def test_a_source_that_fell_after_its_pages_were_refused_is_unreachable_not_forbidden(
    session, subset_of
):
    """ПОРЯДОК ВЕТВЕЙ РАЗБОРА ПРИЧИН МОЛЧАНИЯ СУЩЕСТВЕН, и до этой сцены его не
    держало ничто: подъём ветки «отказы ворот на страницах» выше ветки
    «недоступен» оставлял сюиту зелёной (воспроизведено, 1124 passed).

    Различить их можно только на источнике, у которого истинны ОБА условия
    сразу, а такого источника в сюите не было: сцена отказов ворот брала
    источник с успешным обходом, сцена недоступности — источник вовсе без
    отказов. Здесь источник сначала обходился и его страницы отвергались
    воротами, а потом хост лёг.

    ПОЧЕМУ ПОРЯДОК ИМЕННО ТАКОЙ. Причина берётся по ПОСЛЕДНЕМУ наблюдению —
    то есть по тому, в каком состоянии источник находится СЕЙЧАС. Лежащий хост
    это потерянный материал, и он обязан попасть в `unreachable`, где его
    увидят; `robots_forbidden` означает «законное исключение, потери нет», и
    источник, спрятанный туда, перестал бы требовать разбирательства. Отказы
    ворот — свойство ПРОШЛЫХ страниц, недоступность — свойство источника
    сейчас, и второе главнее.
    """
    fallen = await _source(session, "https://fallen.example/", name="упал после отказов")
    await subset_of("этап-1", reachable=[fallen])
    await _decisions_at_stage(session, fallen, PipelineStage.GATE, [Outcome.ROBOTS_DISALLOWED] * 2)
    await _observe(session, fallen, Outcome.SOURCE_UNREACHABLE)

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert (coverage.unreachable, coverage.robots_forbidden) == (1, 0), (
        "лежащий хост записан в «запрещён правилом»: потерянный материал спрятан "
        "под ярлык законного исключения и разбирательства больше не требует"
    )


async def test_coverage_reasons_add_up_to_the_silent_sources(session, subset_of):
    """Числа покрытия сходятся ПРЯМО В ОТВЕТЕ: четыре причины в сумме дают
    число молчащих источников, а молчащие вместе со считанными — размер
    подмножества. Два опубликованных числа, которые не сходятся, — ровно тот
    дефект, что стоил этапу 0 переписывания критерия приёмки."""
    settled = await _source(session, "https://settled.example/", name="считанный")
    forbidden = await _source(session, "https://forbidden.example/", name="запрещённый")
    fallen = await _source(session, "https://fallen.example/", name="упавший")
    never = await _source(session, "https://never.example/", name="необойдённый")
    quiet = await _source(session, "https://quiet.example/", name="тихий")
    await subset_of("этап-1", reachable=[settled, forbidden, fallen, never, quiet])

    await _attempts(session, settled, "https://settled.example/a", [Outcome.ACCEPTED])
    await _observe(session, forbidden, Outcome.ROBOTS_DISALLOWED)
    await _observe(session, fallen, Outcome.SOURCE_UNREACHABLE)
    await _observe(session, quiet, Outcome.ACCEPTED)

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert coverage.subset_size == coverage.sources_settled + coverage.sources_silent == 5
    assert (
        coverage.robots_forbidden
        + coverage.unreachable
        + coverage.not_crawled
        + coverage.crawled_without_pages
        == coverage.sources_silent
        == 4
    )
    assert (coverage.robots_forbidden, coverage.unreachable) == (1, 1)
    assert (coverage.not_crawled, coverage.crawled_without_pages) == (1, 1)


async def test_coverage_does_not_count_sources_outside_the_subset(session, subset_of):
    """Покрытие меряется по ТОМУ ЖЕ составу, что и знаменатель. Иначе два числа
    одного ответа говорили бы о разных множествах источников."""
    inside = await _source(session, "https://in.example/", name="внутри")
    outside = await _source(session, "https://out.example/", name="снаружи")
    await subset_of("этап-1", reachable=[inside], unreachable=[outside])

    coverage = (
        await download_success_rate(session, since=_WIDE_SINCE, until=_WIDE_UNTIL, subset="этап-1")
    ).coverage
    assert (coverage.subset_size, coverage.sources_silent, coverage.not_crawled) == (1, 1, 1)


# --- generic_outcome_share_by_source (§7 плана построения) -----------------


async def test_generic_outcome_share_by_source_splits_one_bad_source_from_the_rest(session):
    """Один систематически кривой источник держит общую цифру зажжённой и
    делает её нечитаемой: по ней не понять, порог не взят из-за загрузчика или
    из-за одного сайта. Разбивка обязана отвечать на этот вопрос."""
    broken = await _source(session, "https://broken.example/", name="кривой")
    healthy = await _source(session, "https://healthy.example/", name="здоровый")
    await _failed_group_decisions(session, broken, generic=8, specific=2)
    await _failed_group_decisions(session, healthy, generic=0, specific=40)

    rows = await generic_outcome_share_by_source(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert [(r.source_name, r.generic, r.total) for r in rows] == [
        ("кривой", 8, 10),
        ("здоровый", 0, 40),
    ]


async def test_generic_outcome_share_by_source_sums_to_the_overall_metric(session):
    """Сумма разбивки равна общей метрике на том же окне. Два опубликованных
    числа, которые не сходятся, — ровно тот дефект, что на этапе 0 стоил
    переписывания критерия приёмки."""
    broken = await _source(session, "https://broken.example/")
    healthy = await _source(session, "https://healthy.example/")
    await _failed_group_decisions(session, broken, generic=3, specific=7)
    await _failed_group_decisions(session, healthy, generic=1, specific=89)

    overall = await generic_outcome_share(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    rows = await generic_outcome_share_by_source(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert sum(r.generic for r in rows) / sum(r.total for r in rows) == overall


async def test_generic_outcome_share_by_source_keeps_decisions_without_a_source(session):
    """Решение без источника не выбрасывается, а собирается в строку с
    source_id=None: выброшенное сломало бы сходимость с общей метрикой."""
    await _failed_group_decisions(session, None, generic=2, specific=3)

    rows = await generic_outcome_share_by_source(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert [(r.source_id, r.generic, r.total) for r in rows] == [(None, 2, 5)]


async def test_generic_outcome_share_by_source_orders_by_generic_count_then_total(session):
    """Порядок детерминирован и назван: generic DESC, total DESC, source_id.
    Сортировка по ДОЛЕ подняла бы наверх источник с одним обобщённым исходом
    из одного (доля 1.0) и утопила бы тот, что даёт восемь из десяти."""
    loud = await _source(session, "https://loud.example/", name="восемь из десяти")
    tiny = await _source(session, "https://tiny.example/", name="один из одного")
    await _failed_group_decisions(session, loud, generic=8, specific=2)
    await _failed_group_decisions(session, tiny, generic=1, specific=0)

    rows = await generic_outcome_share_by_source(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert [r.source_name for r in rows] == ["восемь из десяти", "один из одного"]


async def test_generic_outcome_share_by_source_does_not_hide_small_denominators(session):
    """Порог отсечения по объёму — это скрытие, а разбивка заводилась ради
    видимости. Источник с одним решением остаётся в выдаче со своим total=1,
    и читатель сам видит, что доля 1.0 стоит на одном наблюдении."""
    tiny = await _source(session, "https://tiny.example/")
    await _failed_group_decisions(session, tiny, generic=1, specific=0)

    rows = await generic_outcome_share_by_source(session, since=_WIDE_SINCE, until=_WIDE_UNTIL)
    assert [(r.total, r.share) for r in rows] == [(1, 1.0)]


async def test_generic_outcome_share_by_source_limit_cuts_the_tail_not_the_head(session):
    """`limit` отрезает ХВОСТ уже упорядоченной выдачи, а не произвольные
    строки: порядок задан вкладом, и первым обязан остаться самый вредный."""
    loud = await _source(session, "https://loud.example/", name="восемь из десяти")
    tiny = await _source(session, "https://tiny.example/", name="один из одного")
    await _failed_group_decisions(session, loud, generic=8, specific=2)
    await _failed_group_decisions(session, tiny, generic=1, specific=0)

    rows = await generic_outcome_share_by_source(
        session, since=_WIDE_SINCE, until=_WIDE_UNTIL, limit=1
    )
    assert [r.source_name for r in rows] == ["восемь из десяти"]


# --- refetch_ratio: опросы точки входа больше не считаются страницами ------


async def test_refetch_ratio_ignores_entry_point_polls(session, source):
    """Долг этапа 0: источник, обойдённый 24 раза за сутки, давал +24 в
    числитель и +1 в знаменатель — метрика показывала 24 повторных скачивания
    там, где ни одна СТРАНИЦА не скачивалась дважды."""
    for _ in range(24):
        session.add(_fetch(source, "https://a.example/feed/", stage=PipelineStage.COLLECT))
    session.add(_fetch(source, "https://a.example/x", stage=PipelineStage.FETCH))
    session.add(_fetch(source, "https://a.example/y", stage=PipelineStage.FETCH))
    await session.flush()

    assert await refetch_ratio(session, since=_WIDE_SINCE, until=_WIDE_UNTIL) == 1.0


async def test_refetch_ratio_still_counts_repeated_page_downloads(session, source):
    """Починка не должна погасить саму метрику: три загрузки СТРАНИЦ по двум
    адресам по-прежнему дают 1.5."""
    session.add(_fetch(source, "https://a.example/x", stage=PipelineStage.FETCH))
    session.add(_fetch(source, "https://a.example/x", stage=PipelineStage.FETCH))
    session.add(_fetch(source, "https://a.example/y", stage=PipelineStage.FETCH))
    await session.flush()

    assert await refetch_ratio(session, since=_WIDE_SINCE, until=_WIDE_UNTIL) == 1.5
