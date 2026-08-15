from datetime import UTC, date, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
import sqlalchemy.exc
from acceptance_run import ACCEPTANCE_RUN_LABEL
from sqlalchemy import text

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome, group_of
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import (
    CONFIG_SNAPSHOT_ABSENT_FIELDS,
    CONFIG_SNAPSHOT_FIELDS,
    ConfigSnapshotRegistry,
    DecisionJournal,
    PipelineStage,
    config_snapshot_payload,
    ensure_decision_partition,
)
from orion_aggregator.models.decision import Decision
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


def _other_value(value: object) -> object:
    """Другое значение того же типа — «настройку поменяли», без разбора того,
    какая это настройка. `bool` проверяется ДО `int` (в Python `bool` —
    подкласс `int`, и `True + 1` дало бы `2`, то есть уже не булево)."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, str):
        return value + "-другое"
    if isinstance(value, int):
        return value + 1
    if isinstance(value, float):
        return value + 1.0
    raise AssertionError(f"неизвестный тип настройки: {type(value).__name__}")


async def test_every_setting_is_either_in_the_config_snapshot_or_named_as_absent():
    """РАЗБИЕНИЕ ВСЕХ НАСТРОЕК НА ДВЕ ЧАСТИ ПОЛНО, и полноту проверяет машина.

    Слепок конфигурации несёт семь полей `Settings` из тридцати одного. До этого
    сторожа перечень жил двумя копиями (воркер и приёмочный прогон) и не
    сторожился ничем: удаление ключа `"user_agent"` из воркерской оставляло
    сюиту зелёной на 1124 passed — воспроизведено. Теперь перечень один
    (`journal.CONFIG_SNAPSHOT_FIELDS`), а настройка, заведённая завтра,
    обязана попасть либо в него, либо в `CONFIG_SNAPSHOT_ABSENT_FIELDS` с
    названной причиной. Молча не попасть никуда она больше не может.

    Это сторож ПОЛНОТЫ, а не правильности разбиения: он не судит, верно ли
    настройка отнесена к отсутствующим. Часть причин в
    `CONFIG_SNAPSHOT_ABSENT_FIELDS` названа прописными и означает ДОЛГ, а не
    решение (потолки карты сайта, сроки кэша ворот, параметры штрафа
    расписания — всё это влияет на исход решения). Расширение состава слепка
    меняет содержимое хеша и делает уже снятые приёмочные корпуса
    несопоставимыми с будущими, поэтому здесь оно не делается; но и умолчано
    не будет.

    ЧИСЛА ОБЕИХ ЧАСТЕЙ ЗАКРЕПЛЕНЫ ЛИТЕРАЛАМИ, и это не дублирование, а ЯКОРЬ —
    тем же приёмом, что `assert len(Outcome) == 26` у соседей. Без него
    соседний сторож (`test_each_field_of_the_config_snapshot_earns_its_own_row`)
    защищён только от падения, но не от ИСЧЕЗНОВЕНИЯ: он параметризован по
    `CONFIG_SNAPSHOT_FIELDS`, поэтому поле, ПЕРЕЕХАВШЕЕ из одного списка в
    другой, уносит с собой и свой прогон. Воспроизведено: переезд `user_agent`
    в список отсутствующих даёт `20 passed` -> `19 passed`, обе половины
    защиты при этом ЗЕЛЕНЫ, а разницу видно только в числе собранного.

    Сторож, ПРОПАВШИЙ из сбора, хуже упавшего: упавший кричит, пропавший
    молчит, а итог прогона выглядит почти прежним — на единицу меньше в
    строке, которую никто не сверяет. Литералы делают такой переезд красным:
    у него нет способа изменить один список, не изменив другой.

    Числа обязаны меняться ОСОЗНАННО — вместе со строкой в одном из списков и
    вместе с ответом на вопрос, входит ли новая настройка в подпись под
    решениями.
    """
    assert (len(CONFIG_SNAPSHOT_FIELDS), len(CONFIG_SNAPSHOT_ABSENT_FIELDS)) == (7, 25), (
        "состав списков изменился. Если настройка ПЕРЕЕХАЛА между ними, соседний "
        "параметризованный сторож молча потерял или приобрёл прогон; если настройка "
        "новая — решите, входит ли она в подпись под решениями, и поправьте числа здесь"
    )
    covered = set(CONFIG_SNAPSHOT_FIELDS) | set(CONFIG_SNAPSHOT_ABSENT_FIELDS)
    declared = set(Settings.model_fields)
    assert covered == declared, (
        "разбиение настроек на «в слепке» и «сознательно вне слепка» неполно. "
        f"Ни в одном списке: {sorted(declared - covered)}; "
        f"в списках, но не в Settings: {sorted(covered - declared)}"
    )
    assert not (set(CONFIG_SNAPSHOT_FIELDS) & set(CONFIG_SNAPSHOT_ABSENT_FIELDS)), (
        "настройка объявлена одновременно и входящей в слепок, и отсутствующей в нём"
    )
    assert all(reason.strip() for reason in CONFIG_SNAPSHOT_ABSENT_FIELDS.values()), (
        "у отсутствия настройки в слепке обязана быть НАЗВАННАЯ причина, а не пустая строка"
    )


@pytest.mark.parametrize("field", CONFIG_SNAPSHOT_FIELDS)
async def test_each_field_of_the_config_snapshot_earns_its_own_row(session, field: str):
    """КАЖДЫЙ ключ слепка НЕСЁТ ВЕС: две конфигурации, различающиеся ровно
    этим полем, обязаны получить РАЗНЫЕ строки слепка.

    Это вторая половина сторожа, и без неё первая была бы сверкой перечня с
    перечнем. Здесь проверяется само СВОЙСТВО, ради которого слепок
    существует, и проверяется настоящим реестром, а не пересчётом хеша своими
    руками.

    ЧЕМ ОПАСЕН ВЫПАВШИЙ КЛЮЧ — не дыркой в отчёте, а СКЛЕЙКОЙ: слепки
    дедуплицируются по SHA-256 содержимого, поэтому конфигурация без ключа не
    выглядит неполной — она выглядит СОВПАДАЮЩЕЙ с другой, от которой на самом
    деле отличается. Монитор дрейфа после этого отвечает «конфигурация не
    менялась» на вопрос, поставленный ровно затем, чтобы отличить изменение
    системы от изменения входного потока. Этот тест и краснеет именно этим
    равенством.
    """
    registry = ConfigSnapshotRegistry(session)
    settings = get_settings()
    changed = settings.model_copy(update={field: _other_value(getattr(settings, field))})
    assert getattr(changed, field) != getattr(settings, field), "сцена не поменяла настройку"

    before = await registry.ensure(config_snapshot_payload(settings))
    after = await registry.ensure(config_snapshot_payload(changed))

    assert before != after, (
        f"настройка {field!r} не входит в слепок конфигурации: две РАЗНЫЕ конфигурации "
        "получили одну строку на двоих, и монитор дрейфа ответит «не менялось»"
    )


async def test_the_acceptance_snapshot_differs_from_the_workers_by_the_run_label_alone():
    """Слепок приёмочного прогона отличается от воркерского РОВНО одним ключом.

    Обе половины утверждения существенны и обе проверяются. Отличие ДОЛЖНО
    быть: без него решения приёмочного прогона неотличимы от решений обычного
    воркера, шедшего с теми же настройками, и на вопрос «какой конфигурацией
    получено это число» слепок отвечает «такой же, как у всего остального».
    Отличие должно быть ЕДИНСТВЕННЫМ: копий сборки было две, и разъехаться
    любым другим ключом они могли молча — теперь сборка одна, и этот тест
    закрепляет, что параметр `run` ничего, кроме себя, не добавляет и не
    отнимает.

    `run=None` не кладёт ключ ВОВСЕ, а не кладёт `None`: `{"run": None}` — это
    другое содержимое и другой хеш, то есть воркер получил бы новый слепок от
    одного лишь появления параметра.
    """
    settings = get_settings()
    worker = config_snapshot_payload(settings)
    acceptance = config_snapshot_payload(settings, run=ACCEPTANCE_RUN_LABEL)

    assert "run" not in worker
    assert set(acceptance) - set(worker) == {"run"}
    assert not set(worker) - set(acceptance)
    assert {k: v for k, v in acceptance.items() if k != "run"} == worker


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


async def test_the_journal_stores_the_raw_and_the_normalized_address_separately(session, source):
    """`url_raw` и `url_normalized` — два разных поля с разными значениями.

    Одно из четырёх состояний, которые предшественник свалил в одну фразу, —
    «мы сами испортили адрес при нормализации» против «источник дал битую
    ссылку». Отличить их можно ровно тогда, когда рядом с нормализованной
    формой лежит исходная; если `url_raw` перестаёт записываться, решение
    остаётся адресуемым (`url_normalized` на месте) и потеря не видна ничем.
    Значения здесь намеренно РАЗНЫЕ: на совпадающих запись одного вместо
    другого была бы неразличима.
    """
    journal = DecisionJournal(session, config_snapshot_id=await _snapshot(session))
    await journal.record(
        stage=PipelineStage.COLLECT,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="адрес записи не нормализуется",
        source_id=source.id,
        url_raw="https://A.Example/путь с пробелом?utm_source=rss",
        url_normalized="https://a.example/%D0%BF%D1%83%D1%82%D1%8C%20%D1%81",
        source_rules_version=1,
    )
    row = await _only_decision(session)
    assert row.url_raw == "https://A.Example/путь с пробелом?utm_source=rss"
    assert row.url_normalized == "https://a.example/%D0%BF%D1%83%D1%82%D1%8C%20%D1%81"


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


def _decision_at(decided_at: datetime, *, config_snapshot_id: int, source: Source) -> Decision:
    """Решение с ЗАДАННЫМ `decided_at` — прямой вставкой строки: `decided_at`
    и есть ключ партиционирования, а `DecisionJournal.record` его намеренно не
    принимает (всегда server-side `now()`), так что попасть в конкретный месяц
    можно только так."""
    return Decision(
        decided_at=decided_at,
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.OFF_TOPIC,
        outcome_group=group_of(Outcome.OFF_TOPIC),
        reason=f"решение, датированное {decided_at.isoformat()}",
        source_id=source.id,
        url_normalized=f"https://a.example/partition/{decided_at.isoformat()}",
        config_snapshot_id=config_snapshot_id,
        source_rules_version=1,
    )


async def _partition_of(session, decision: Decision) -> str:
    result = await session.execute(
        text("SELECT tableoid::regclass::text FROM decision WHERE id = :id"),
        {"id": decision.id},
    )
    return str(result.scalar_one())


async def test_a_partition_asked_for_a_mid_month_date_still_covers_the_whole_month(session, source):
    """`ensure_decision_partition` — публичная функция, и месяц она обязана
    брать из переданной даты, а не начинать партицию с самого этого дня.

    Оба существующих её теста передают первое число, поэтому «начало месяца»
    и «переданный день» у них совпадают и подмены не различают. Первым же
    вызовом не с первого числа (а ретенция этапа 1 будет звать её именно так)
    партиция покроет не весь месяц, и записи за его первые дни упадут с «no
    partition of relation decision found for row» — то есть встанет весь
    конвейер, потому что журналирует каждая стадия.

    Проверяется поведением, а не текстом `relpartbound`: решение первого числа
    обязано найти дом, и это ровно тот дом, что и решение последнего числа.
    """
    await ensure_decision_partition(session, date(2026, 3, 17))
    config_snapshot_id = await _snapshot(session)

    first_day = _decision_at(
        datetime(2026, 3, 1, 0, 0, tzinfo=UTC),
        config_snapshot_id=config_snapshot_id,
        source=source,
    )
    last_day = _decision_at(
        datetime(2026, 3, 31, 23, 59, 59, tzinfo=UTC),
        config_snapshot_id=config_snapshot_id,
        source=source,
    )
    session.add_all([first_day, last_day])
    await session.flush()

    assert await _partition_of(session, first_day) == "decision_2026_03"
    assert await _partition_of(session, last_day) == "decision_2026_03"


async def test_the_december_partition_ends_at_the_new_year(session, source):
    """Переход года в `_first_of_next_month` — арифметика, которая ломается
    ровно один раз в году и валит конвейер целиком.

    Все партиционные тесты датированы «текущим месяцем плюс сколько-то», и в
    декабрьскую границу ни один из них не попадает иначе как случайно, раз в
    двенадцать прогонов календаря. Ошибка в вычислении первого числа
    следующего месяца в декабре либо роняет `CREATE TABLE` (диапазон
    пересекается с соседней партицией), либо оставляет январь без дома — и
    обнаруживается 1 января первой же вставкой в журнал.

    Декабрь и январь проверяются вместе: важно не только что декабрьская
    партиция кончается, но и что кончается она ровно там, где начинается
    январская.
    """
    await ensure_decision_partition(session, date(2026, 12, 1))
    await ensure_decision_partition(session, date(2027, 1, 1))
    config_snapshot_id = await _snapshot(session)

    last_second_of_december = _decision_at(
        datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC),
        config_snapshot_id=config_snapshot_id,
        source=source,
    )
    first_second_of_january = _decision_at(
        datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC),
        config_snapshot_id=config_snapshot_id,
        source=source,
    )
    session.add_all([last_second_of_december, first_second_of_january])
    await session.flush()

    assert await _partition_of(session, last_second_of_december) == "decision_2026_12"
    assert await _partition_of(session, first_second_of_january) == "decision_2027_01"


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
