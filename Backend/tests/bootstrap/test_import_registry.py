"""Сторожа импорта реестра предшественника (`scripts/import_registry.py`).

Импорт реестра — прод-путь приёмки: по нему в базе появляются те самые 72
машинных источника, на которых считается приёмочная метрика. Значит, его
правила отбора и отображения обязаны сторожиться сюитой, а не проверяться
глазами на боевом прогоне: ошибка отбора здесь не падает, а тихо меняет
состав подмножества, и расхождение со снимком обнаружилось бы уже метрикой.

Здесь два рода тестов, и они не заменяют друг друга:

* на СИНТЕТИЧЕСКИХ записях — правило отбора, порядок точки входа и
  отображение полей. Синтетика умеет то, чего боевой файл не умеет: в нём
  нет ни записи с пустой строкой в `rss`, ни записи со всеми шестью ключами
  разбора сразу, ни битого адреса;
* на НАСТОЯЩЕМ файле предшественника — счёт. Он лежит вне репозитория, в CI
  его нет, поэтому такой тест пропускается по отсутствию файла, а не падает.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import sqlalchemy as sa
from import_registry import (
    DEFAULT_EXPECT_MACHINE,
    DROPPED_FIELD_REASONS,
    MachineCountMismatch,
    RegistryDefects,
    dropped_fields_of,
    entry_point_of,
    import_registry,
    is_machine_source,
    load_records,
    parse_rules_of,
    plan_import,
    source_type_of,
)
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.source_state import SourceState, SourceType
from orion_aggregator.models.source import Source

_NOW = datetime(2026, 8, 13, 12, 0, tzinfo=UTC)
"""Момент импорта. Задан явно, а не `datetime.now`: `next_crawl_at` проверяется
на равенство, а плавающее «сейчас» превратило бы проверку в приблизительную."""

_REGISTRY_PATH = Path(
    os.environ.get("ORION_REGISTRY_FILE", "~/Desktop/ORION-данные/реестр/sources.json")
).expanduser()
"""Файл предшественника. Путь переопределяется переменной окружения — сам файл
лежит ВНЕ репозитория (данные предшественника не наши и в git не едут), и
прибивать его гвоздями к одной машине нельзя."""


def _feed_record(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "name": "лента",
        "url": "https://feed.example/blog",
        "rss": "https://feed.example/blog/rss.xml",
        "type": "rss",
        "lang": "en",
    }
    record.update(overrides)
    return record


async def _count_sources(session: AsyncSession) -> int:
    return await session.scalar(sa.select(sa.func.count()).select_from(Source)) or 0


async def _all_sources(session: AsyncSession) -> list[Source]:
    rows = await session.execute(sa.select(Source).execution_options(populate_existing=True))
    return list(rows.scalars().all())


# --- 1. Правило отбора ------------------------------------------------------


def test_a_declared_feed_makes_a_record_machine_readable() -> None:
    record = _feed_record()
    assert is_machine_source(record)
    assert entry_point_of(record) == ("https://feed.example/blog/rss.xml", "rss")
    assert source_type_of("rss") is SourceType.FEED


def test_a_declared_api_makes_a_record_machine_readable() -> None:
    record = {
        "name": "интерфейс",
        "url": "https://api.example/blog",
        "api": "https://api.example/wp-json/wp/v2/posts",
        "type": "api",
    }
    assert is_machine_source(record)
    assert entry_point_of(record) == ("https://api.example/wp-json/wp/v2/posts", "api")
    assert source_type_of("api") is SourceType.API


def test_a_sitemap_type_makes_a_record_machine_readable_without_feed_or_api() -> None:
    """Единственный случай, когда точкой входа становится домашний адрес."""
    record = {"name": "карта", "url": "https://map.example/sitemap.xml", "type": "sitemap"}
    assert is_machine_source(record)
    assert entry_point_of(record) == ("https://map.example/sitemap.xml", "url")
    assert source_type_of("url") is SourceType.SITEMAP


def test_a_listing_without_feed_or_api_is_not_machine_readable() -> None:
    """Листинг (`type == "html"`) — не источник, а обещание: обходить его нечем
    до этапа 5. Его `url` НЕ вправе стать точкой входа: молча записанный как
    карта сайта, он дал бы источник, которого мы не умеем читать, но который
    исправно занимает место в подмножестве."""
    record = {"name": "листинг", "url": "https://html.example/blog", "type": "html"}
    assert not is_machine_source(record)
    with pytest.raises(ValueError, match="не машинная"):
        entry_point_of(record)


def test_a_record_declaring_both_a_feed_and_an_api_enters_the_registry_once() -> None:
    """«ReversingLabs» и «Fox-IT Blog» объявляют и `rss`, и `api`, а `type` у них
    — `api`. Источник обязан войти в реестр ОДИН раз, точкой входа обязана
    стать лента, а типом — FEED, а не то, что написано в `type`: поле `type`
    описывает намерение предшественника, а не то, что заберём мы."""
    record = {
        "name": "ReversingLabs",
        "url": "https://www.reversinglabs.com/blog",
        "rss": "https://www.reversinglabs.com/blog/rss.xml",
        "api": "https://www.reversinglabs.com/api/posts",
        "type": "api",
        "lang": "en",
    }

    plan = plan_import([record])

    assert len(plan.machine) == 1, "источник с двумя адресами попал в реестр дважды"
    only = plan.machine[0]
    assert only.entry_point_url == "https://www.reversinglabs.com/blog/rss.xml"
    assert only.entry_point_field == "rss"
    assert only.type is SourceType.FEED
    assert plan.entry_point_overrides_declared_type == ("ReversingLabs: заявлен api, взят feed",), (
        "расхождение заявленного типа с типом по точке входа не названо в протоколе"
    )


# --- 2. Порядок точки входа -------------------------------------------------


def test_an_empty_feed_field_is_not_a_declared_feed() -> None:
    """Пустая строка в `rss` — не «лента объявлена и она пустая», а «ленты нет».
    Иначе точкой входа стал бы пустой адрес: источник числился бы лентой и
    падал бы на каждом обходе."""
    record = {
        "name": "пустая лента",
        "url": "https://x.example/blog",
        "rss": "",
        "api": "https://x.example/api/posts",
        "type": "api",
    }

    assert is_machine_source(record)
    assert entry_point_of(record) == ("https://x.example/api/posts", "api")
    assert source_type_of("api") is SourceType.API


def test_a_feed_wins_over_an_api_and_an_api_wins_over_the_home_page() -> None:
    both = _feed_record(api="https://feed.example/api")
    assert entry_point_of(both)[1] == "rss"
    api_only = {
        "name": "и",
        "url": "https://y.example/",
        "api": "https://y.example/api",
        "type": "api",
    }
    assert entry_point_of(api_only)[1] == "api"
    sitemap = {"name": "к", "url": "https://z.example/sitemap.xml", "type": "sitemap"}
    assert entry_point_of(sitemap)[1] == "url"


# --- 3. Отображение полей ---------------------------------------------------


def test_parse_rules_take_exactly_the_six_parsing_keys() -> None:
    record = _feed_record(
        date_source="published",
        date_format="iso",
        date_pattern=r"\d{4}-\d{2}-\d{2}",
        date_class="dEogG",
        filter_url="/blog/",
        exclude_patterns=["/vulnerability/"],
        # Поля, которые в правила разбора не входят ни при каких условиях.
        enabled=True,
        priority=1,
        note="No connection(VPN)",
        category="government",
        timeout=90,
        quality_score=45,
        avg_score=54.0,
    )

    assert parse_rules_of(record) == {
        "date_source": "published",
        "date_format": "iso",
        "date_pattern": r"\d{4}-\d{2}-\d{2}",
        "date_class": "dEogG",
        "filter_url": "/blog/",
        "exclude_patterns": ["/vulnerability/"],
    }


def test_parse_rules_take_only_the_keys_that_are_really_there() -> None:
    """Пустое значение не переносится как пустое: `date_pattern: ""` в JSONB —
    это утверждение «шаблон задан и он пуст», а в файле это значит «шаблона
    нет». Разбор потом читает первое как правило и не находит ни одной даты."""
    record = _feed_record(date_source="published", date_format="iso", date_pattern="")

    assert parse_rules_of(record) == {"date_source": "published", "date_format": "iso"}


def test_a_record_without_a_language_gets_none_not_a_guess() -> None:
    """Языка нет у десяти записей файла. Вывести его из зоны домена значило бы
    записать наше предположение в реестр как факт источника."""
    plan = plan_import(
        [_feed_record(lang=""), _feed_record(name="без языка", url="https://b.example/", lang=None)]
    )

    assert [item.language for item in plan.machine] == [None, None]


async def test_fields_we_refuse_to_carry_reach_no_column_but_reach_the_protocol(
    session: AsyncSession,
) -> None:
    """Отброшенные поля не теряются молча: ни одно из них не попадает ни в
    колонку, ни в `parse_rules`, и каждое названо в протоколе."""
    record = _feed_record(
        date_source="published",
        enabled=True,
        priority=1,
        note="No connection(VPN)",
        category="government",
        timeout=90,
    )

    report = await import_registry(session, [record], now=_NOW)

    assert dropped_fields_of(record) == {
        "enabled": True,
        "priority": 1,
        "note": "No connection(VPN)",
        "category": "government",
        "timeout": 90,
    }
    for field_name in ("enabled", "priority", "note", "category", "timeout"):
        assert report.dropped_fields[field_name] == 1, f"поле {field_name} пропало из протокола"
        assert DROPPED_FIELD_REASONS[field_name], f"у поля {field_name} нет причины отказа"

    (row,) = await _all_sources(session)
    assert row.name == "лента"
    assert row.home_url == "https://feed.example/blog"
    assert row.home_url_normalized == "https://feed.example/blog"
    assert row.entry_point_url == "https://feed.example/blog/rss.xml"
    assert row.type is SourceType.FEED
    assert row.language == "en"
    assert row.parse_rules == {"date_source": "published"}
    # `category` из файла не перенесена: значения government в нашем словаре нет.
    assert row.category is None
    # `enabled: true` НЕ означает «источник в строю» — это описание поломки
    # предшественника; состояние у всех импортированных одно и то же.
    assert row.state is SourceState.ACTIVE
    assert row.next_crawl_at == _NOW
    assert row.crawl_interval_s == 86400
    # `priority`, `note`, `timeout` не имеют колонок вовсе — сторожим то, что
    # они не просочились в свободные JSONB-поля.
    assert row.request_options == {}
    assert row.pagination_rules == {}
    assert row.exclusion_rules == {}


# --- 4. Идемпотентность -----------------------------------------------------


async def test_a_repeated_import_creates_no_duplicates_and_touches_no_health(
    session: AsyncSession,
) -> None:
    """Главный сторож задачи. Повторный запуск обязан быть НИЧЕМ для уже
    существующей строки: здоровье измерено нами, а файл предшественника про
    здоровье не знает — импорт «как в файле» обнулял бы историю наблюдений
    при каждом запуске.

    `updated_at` проверяется наравне с полями здоровья намеренно: он меняется
    на ЛЮБОМ UPDATE строки (`onupdate=clock_timestamp()`), поэтому его
    неизменность доказывает, что оператора обновления не было вовсе, а не
    что он записал те же значения."""
    records = [_feed_record(), _feed_record(name="вторая", url="https://second.example/blog")]

    first = await import_registry(session, records, now=_NOW)
    assert first.imported == 2
    assert first.skipped_existing == 0

    # Здоровье, которого в файле нет и быть не может.
    responded_at = _NOW - timedelta(hours=3)
    moved_next_crawl = _NOW + timedelta(days=10)
    rows = await _all_sources(session)
    for row in rows:
        row.consecutive_failures = 7
        row.failure_ratio = 0.5
        row.failure_ratio_window_n = 14
        row.last_response_at = responded_at
        row.next_crawl_at = moved_next_crawl
        row.parse_rules = {"date_source": "поправлено куратором"}
    await session.flush()
    before = {
        row.name: (
            row.consecutive_failures,
            row.failure_ratio,
            row.failure_ratio_window_n,
            row.last_response_at,
            row.next_crawl_at,
            row.parse_rules,
            row.updated_at,
        )
        for row in await _all_sources(session)
    }

    second = await import_registry(session, records, now=_NOW + timedelta(days=1))

    assert second.imported == 0, "повторный импорт завёл дубли"
    assert second.skipped_existing == 2
    assert set(second.skipped_existing_names) == {"лента", "вторая"}
    assert await _count_sources(session) == 2
    after = {
        row.name: (
            row.consecutive_failures,
            row.failure_ratio,
            row.failure_ratio_window_n,
            row.last_response_at,
            row.next_crawl_at,
            row.parse_rules,
            row.updated_at,
        )
        for row in await _all_sources(session)
    }
    assert after == before, "повторный импорт переписал существующую строку"


# --- 5. Отказ по ненормализуемому адресу ------------------------------------


async def test_one_unnormalizable_entry_point_refuses_the_whole_import(
    session: AsyncSession,
) -> None:
    """Отказ ВИДИМЫЙ И ПОЛНЫЙ. Проверяется не сообщение, а база: после отказа в
    ней нет НИ ОДНОЙ строки, включая хорошие записи, шедшие до битой. Частично
    импортированный реестр — худший из исходов: он выглядит успешным и молча
    меняет состав подмножества."""
    records = [
        _feed_record(name="хорошая, идёт первой"),
        _feed_record(
            name="битая", url="https://broken.example/blog", rss="ftp://broken.example/feed"
        ),
        _feed_record(name="хорошая, идёт последней", url="https://last.example/blog"),
    ]

    with pytest.raises(RegistryDefects) as caught:
        await import_registry(session, records, now=_NOW)

    assert [defect.name for defect in caught.value.defects] == ["битая"]
    assert caught.value.defects[0].field == "rss"
    assert await _count_sources(session) == 0, (
        "импорт остановился на битой записи, но хорошие строки до неё уже записаны"
    )


async def test_an_unnormalizable_home_url_refuses_the_whole_import(
    session: AsyncSession,
) -> None:
    records = [_feed_record(), _feed_record(name="битый дом", url="не адрес вовсе")]

    with pytest.raises(RegistryDefects) as caught:
        await import_registry(session, records, now=_NOW)

    assert [defect.field for defect in caught.value.defects] == ["url"]
    assert await _count_sources(session) == 0


async def test_two_records_collapsing_into_one_normalized_address_refuse_the_import(
    session: AsyncSession,
) -> None:
    """`home_url_normalized` уникален. Две записи, схлопывающиеся в один ключ,
    — дефект реестра, а не повод молча оставить одну: без этой проверки импорт
    падал бы нарушением уникальности посреди вставки, то есть отказ был бы тем
    же, но непонятным."""
    records = [
        _feed_record(url="https://feed.example/blog"),
        _feed_record(name="она же с www и слэшем", url="https://www.feed.example/blog/"),
    ]

    with pytest.raises(RegistryDefects):
        await import_registry(session, records, now=_NOW)

    assert await _count_sources(session) == 0


# --- 6. Расхождение с --expect-machine --------------------------------------


async def test_a_machine_count_mismatch_writes_nothing(session: AsyncSession) -> None:
    """Расхождение возможно только от правки входных данных, а тогда снимок
    достижимого подмножества перестаёт соответствовать реестру. Импортировать
    «сколько получилось» значит потерять это несоответствие."""
    records = [_feed_record(), _feed_record(name="вторая", url="https://second.example/blog")]

    with pytest.raises(MachineCountMismatch) as caught:
        await import_registry(session, records, now=_NOW, expect_machine=72)

    assert (caught.value.expected, caught.value.actual) == (72, 2)
    assert await _count_sources(session) == 0


async def test_a_broken_address_is_reported_as_a_defect_not_as_a_changed_count(
    session: AsyncSession,
) -> None:
    """Найдено ПРОГОНОМ на порченом файле, не чтением диффа. Счёт машинных
    считался по числу успешно отображённых записей, поэтому один битый адрес
    выбивал запись из отбора и отказ приходил в виде «машинных 71, ожидалось
    72» — диагноз «состав реестра изменился» вместо «адрес не разбирается».
    Правится не там, куда указывает такое сообщение.

    Отбор — это `is_machine_source`, и битый адрес его проходит: запись
    ОБЪЯВИЛА ленту, просто адрес в ней не адрес."""
    records = [
        _feed_record(),
        _feed_record(name="битая", url="https://broken.example/", rss="ftp://broken.example/feed"),
    ]

    with pytest.raises(RegistryDefects) as caught:
        await import_registry(session, records, now=_NOW, expect_machine=2)

    assert [defect.name for defect in caught.value.defects] == ["битая"]
    assert plan_import(records).machine_total == 2, (
        "битый адрес выбил запись из счёта машинных: отказ придёт с чужим диагнозом"
    )
    assert await _count_sources(session) == 0


async def test_a_dry_run_counts_without_writing(session: AsyncSession) -> None:
    records = [_feed_record()]

    report = await import_registry(session, records, now=_NOW, dry_run=True)

    assert report.dry_run
    assert report.imported == 1, "пробный прогон обязан сказать, что БЫЛО БЫ импортировано"
    assert await _count_sources(session) == 0


# --- 7. Настоящий файл предшественника --------------------------------------


async def test_the_real_registry_file_imports_seventy_two_machine_sources(
    session: AsyncSession,
) -> None:
    """Счёт на боевых данных. Числа зафиксированы: 116 записей на входе, 72
    машинных (58 лент, 13 программных интерфейсов, 1 карта сайта), 44
    листинга, ноль дефектов адресов. Это те самые 72 источника, на которых
    считается приёмочная метрика, и любое их изменение обязано быть замечено
    здесь, а не в метрике."""
    if not _REGISTRY_PATH.exists():
        pytest.skip(
            f"нет файла реестра предшественника ({_REGISTRY_PATH}). Он лежит ВНЕ "
            "репозитория (чужие данные, в git не едут), поэтому в CI этот тест "
            "пропускается. Путь переопределяется переменной ORION_REGISTRY_FILE"
        )

    records = load_records(_REGISTRY_PATH)
    plan = plan_import(records)
    assert plan.defects == (), f"адреса реестра не нормализуются: {plan.defects}"

    report = await import_registry(
        session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE
    )

    assert report.records_total == 116
    assert report.machine_total == 72
    assert report.imported == 72
    assert report.skipped_existing == 0
    assert report.skipped_listing == 44
    assert report.by_entry_point == {"feed": 58, "api": 13, "sitemap": 1}
    assert await _count_sources(session) == 72
    # Шесть пометок, машинная среди них ровно одна.
    assert len(report.notes) == 6
    assert [note.name for note in report.notes if note.machine] == ["Recorded Future"]


async def test_the_real_registry_file_is_idempotent(session: AsyncSession) -> None:
    """Тот же файл дважды: второй заход не пишет ничего."""
    if not _REGISTRY_PATH.exists():
        pytest.skip(f"нет файла реестра предшественника ({_REGISTRY_PATH})")

    records = load_records(_REGISTRY_PATH)
    await import_registry(session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE)

    again = await import_registry(session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE)

    assert (again.imported, again.skipped_existing) == (0, 72)
    assert await _count_sources(session) == 72


def test_two_parse_rule_branches_are_dead_on_the_real_data() -> None:
    """НЕ проверка кода, а фиксация факта о данных, чтобы он не потерялся:
    `date_class` и `exclude_patterns` объявлены ровно по одной записи, и обе
    эти записи — ЛИСТИНГИ. То есть на боевом файле обе ветки отображения не
    исполняются ни разу, и живыми их держат только синтетические тесты выше.
    Если файл когда-нибудь изменится, этот тест скажет об этом вслух — а
    молчаливо ожившая ветка означала бы, что правило разбора впервые поехало
    в базу непроверенным."""
    if not _REGISTRY_PATH.exists():
        pytest.skip(f"нет файла реестра предшественника ({_REGISTRY_PATH})")

    plan = plan_import(load_records(_REGISTRY_PATH))

    assert plan.parse_rule_fields["date_class"] == 0
    assert plan.parse_rule_fields["exclude_patterns"] == 0
    assert plan.parse_rule_fields["filter_url"] == 1
