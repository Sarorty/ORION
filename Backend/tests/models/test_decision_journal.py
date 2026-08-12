from datetime import UTC, date, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
import sqlalchemy.exc
from sqlalchemy import text

from orion_aggregator.domain.outcomes import Outcome, group_of
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import (
    ConfigSnapshotRegistry,
    DecisionJournal,
    PipelineStage,
    ensure_decision_partition,
)
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio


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


async def _snapshot(session, payload: dict | None = None) -> int:
    registry = ConfigSnapshotRegistry(session)
    return await registry.ensure(payload if payload is not None else {"v": 1})


async def _only_decision(session):
    """Единственная строка `decision`, вставленная в текущем тесте (savepoint
    гарантирует, что каждый тест видит пустую таблицу в начале)."""
    result = await session.execute(text("SELECT * FROM decision"))
    rows = result.all()
    assert len(rows) == 1, f"ожидалась ровно одна строка decision, найдено {len(rows)}"
    return rows[0]


async def test_identical_configurations_share_one_snapshot(session):
    registry = ConfigSnapshotRegistry(session)
    a = await registry.ensure({"dictionary": "v3", "thresholds": [0.4, 0.8]})
    b = await registry.ensure({"thresholds": [0.4, 0.8], "dictionary": "v3"})
    assert a == b  # порядок ключей не создаёт новой версии


async def test_different_configurations_get_different_snapshots(session):
    registry = ConfigSnapshotRegistry(session)
    a = await registry.ensure({"dictionary": "v3"})
    b = await registry.ensure({"dictionary": "v4"})
    assert a != b


async def test_a_decision_without_a_reason_is_rejected_by_the_schema(session, source):
    """reason NOT NULL — инвариант схемы, а не метрика (решение Р6). Прямая
    вставка NULL в reason в обход DecisionJournal падает с IntegrityError —
    NOT NULL из миграции 0004. Слой Python (DecisionJournal.record) — отдельный
    тест ниже, `test_decision_journal_record_rejects_a_blank_reason`: два
    независимых слоя обороны разделены на два теста, чтобы падение любого из
    них по имени теста сразу говорило, какой слой сломан."""
    snapshot_id = await _snapshot(session)

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await session.execute(
            text(
                """
                INSERT INTO decision (stage, outcome, outcome_group, reason, config_snapshot_id)
                VALUES (:stage, :outcome, :outcome_group, NULL, :config_snapshot_id)
                """
            ),
            {
                "stage": PipelineStage.CLASSIFY.value,
                "outcome": Outcome.OFF_TOPIC.value,
                "outcome_group": group_of(Outcome.OFF_TOPIC).value,
                "config_snapshot_id": snapshot_id,
            },
        )
    # Сессия/транзакция после IntegrityError в состоянии "aborted" —
    # откатываем до savepoint'а фикстуры session, чтобы ей можно было
    # продолжать пользоваться дальше в этом же тесте (для следующей проверки
    # ниже понадобится тот же snapshot_id).
    await session.rollback()


async def test_decision_journal_record_rejects_a_blank_reason(session, source):
    """DecisionJournal.record отклоняет пустую/пробельную причину ДО того,
    как она вообще доходит до БД (решение 5 задачи) — вторая, независимая от
    схемы линия обороны против пустой причины (см. также
    `test_a_decision_without_a_reason_is_rejected_by_the_schema` для слоя
    схемы). Пробельная строка, а не просто пустая, — проверяет именно
    `.strip()`, а не только `if not reason`."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    with pytest.raises(ValueError):
        await journal.record(
            stage=PipelineStage.CLASSIFY,
            outcome=Outcome.OFF_TOPIC,
            reason="   ",
            source_id=source.id,
            url_normalized="https://a.example/blank-reason",
            source_rules_version=1,
        )


async def test_every_pipeline_stage_is_accepted_by_the_decision_table(session, source):
    """Каждая стадия `PipelineStage` реально записывается в `decision`.

    Барьер против рассинхронизации «список стадий в Python ↔ список стадий в
    БД» — и сверяться он обязан именно с БД. Прежняя редакция сравнивала
    `Decision.__table__.c.stage.type.enums` с `{s.value for s in
    PipelineStage}`, а колонка строится `_enum_column(PipelineStage)` из той же
    самой константы: обе стороны равенства вычислялись из одного источника, и
    тест оставался зелёным при ЛЮБОМ содержимом `PipelineStage`.

    Расхождение, ради которого он написан, при этом в репозитории физически
    возможно: `migrations/versions/0004_журнал_решений.py` несёт
    `CONSTRAINT ck_decision_pipelinestage CHECK (stage IN (...))` — жёстко
    зашитый список, который не сверяет ни этот тест, ни автогенерация alembic
    (она CHECK-ограничения не сравнивает вовсе). Добавленная в Python стадия
    без правки миграции падает `CheckViolationError` на первой же записи в
    журнал — то есть в проде, на живом конвейере, а не здесь.

    Отсюда форма: по одному решению на КАЖДУЮ стадию через настоящий
    `DecisionJournal.record`. Проверяемое — сам факт того, что запись прошла;
    сравнение множеств ниже лишь подтверждает, что прошли все и ни одна не
    потерялась по дороге.
    """
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    for stage in PipelineStage:
        await journal.record(
            stage=stage,
            outcome=Outcome.OFF_TOPIC,
            reason=f"проба стадии {stage.value}",
            source_id=source.id,
            url_normalized=f"https://a.example/stage/{stage.value}",
            source_rules_version=1,
        )

    stored = await session.execute(text("SELECT stage FROM decision"))
    assert {row[0] for row in stored} == {stage.value for stage in PipelineStage}


async def test_decision_carries_the_source_rules_version_separately(session, source):
    """Классификатор §7: без этого поля поломку правил разбора ищут в модели."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.OFF_TOPIC,
        reason="ниже нижнего порога",
        source_id=source.id,
        url_normalized="https://a.example/x",
        source_rules_version=7,
    )
    row = await _only_decision(session)
    assert row.source_rules_version == 7
    assert row.config_snapshot_id is not None


async def test_decisions_land_in_the_partition_of_their_month(session, source):
    """Запись за текущий месяц лежит в decision_YYYY_MM, проверка через
    tableoid::regclass."""
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.GATE,
        outcome=Outcome.ROBOTS_DISALLOWED,
        reason="robots.txt запрещает раздел",
        source_id=source.id,
        url_normalized="https://a.example/y",
        source_rules_version=1,
    )
    row = await _only_decision(session)

    partition = await session.execute(
        text("SELECT tableoid::regclass::text FROM decision WHERE id = :id"),
        {"id": row.id},
    )
    partition_name = partition.scalar_one()

    # "Текущий месяц" берём из часов БД, а не процесса pytest, — та же
    # причина, что заставляет ensure_decision_partition/миграцию 0004 делать
    # то же самое.
    db_month = await session.execute(sa.text("SELECT to_char(now(), 'YYYY_MM')"))
    assert partition_name == f"decision_{db_month.scalar_one()}"


def _add_months(base: date, months: int) -> date:
    month_index = base.month - 1 + months
    year = base.year + month_index // 12
    month = month_index % 12 + 1
    return date(year, month, 1)


async def test_partition_for_a_new_month_can_be_created_on_demand(session):
    """ensure_decision_partition для следующего месяца идемпотентна."""
    # +6 месяцев от текущего гарантированно выходит за пределы партиций,
    # уже созданных миграцией 0004 (текущий и следующий месяц).
    today = await session.execute(sa.text("SELECT date_trunc('month', now())::date"))
    target = _add_months(today.scalar_one(), 6)
    partition_name = f"decision_{target:%Y_%m}"

    await ensure_decision_partition(session, target)
    await ensure_decision_partition(session, target)  # идемпотентность: не падает

    result = await session.execute(
        text(
            """
            SELECT count(*)
            FROM pg_inherits
            JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
            JOIN pg_class child ON pg_inherits.inhrelid = child.oid
            WHERE parent.relname = 'decision' AND child.relname = :name
            """
        ),
        {"name": partition_name},
    )
    assert result.scalar_one() == 1


# Здесь стоял `test_a_generic_outcome_stores_an_outcome_group_consistent_with_group_of`.
# Он сверял `row.outcome_group` с `group_of(Outcome.UNKNOWN_FAILURE)` — то есть
# ожидаемое вычислялось той же функцией, что и проверяемое, и дрейф таблицы
# групп он пропускал целиком (прогон: сдвиг `UNKNOWN_FAILURE` в группу `taken`
# ронял шесть чужих тестов, а этот оставался зелёным). Единственная мутация,
# которую он всё-таки ловил — жёстко зашитая группа в `DecisionJournal.record`, —
# ловится поимённо и с литералами вместо вычисленных ожиданий:
#   tests/pipeline/test_gate_and_request_address.py::
#       test_links_that_did_not_normalize_are_journaled_as_our_own_failure
#   tests/test_metrics.py::test_generic_outcome_share_catches_unknown_failure
# оба проверены на обеих мутациях и краснеют на каждой. Ассерт
# `UNKNOWN_FAILURE in GENERIC_OUTCOMES` сторожит
# tests/domain/test_outcomes.py::test_only_one_generic_outcome_exists.
