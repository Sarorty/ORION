"""Сторожа импорта реестра источников (`scripts/import_registry.py`).

Импорт реестра — прод-путь приёмки: по нему в базе появляются машинные
источники, на которых считается приёмочная метрика. Значит, его правила
отбора и отображения обязаны сторожиться сюитой, а не проверяться глазами на
боевом прогоне: ошибка отбора здесь не падает, а тихо меняет состав
подмножества, и расхождение со снимком обнаружилось бы уже метрикой.

Здесь два рода тестов, и они не заменяют друг друга:

* на СИНТЕТИЧЕСКИХ записях — правило отбора, порядок точки входа и
  отображение полей. Синтетика умеет то, чего боевой файл не умеет: в нём
  нет ни записи с пустой строкой в `rss`, ни записи со всеми шестью ключами
  разбора сразу, ни битого адреса;
* на НАСТОЯЩЕМ файле реестра (`registry/sources.json`) — счёт. До 17.08.2026
  этот файл (тогда — реестр предшественника на 116 записей) лежал ВНЕ
  репозитория, и тесты на нём пропускались по отсутствию файла (в CI его не
  было). С переносом реестра в репозиторий (372 записи: 116 предшественника +
  256 из выгрузки BD) файл есть всегда, поэтому пропуска здесь больше нет:
  отсутствие файла или порча его состава роняют тест, а не молчат точкой в
  выводе `-q`. Зависимость от внешнего каталога сторожится отдельно, кодом, а
  не отсутствием файла, — раздел 12.

ТРЕТИЙ РОД — СЦЕНЫ НА `main(argv)` (раздел 9), И ОН НЕ ИЗБЫТОЧЕН. Оба сторожа
(`--expect-machine` и дефекты реестра) записаны в скрипте ДВАЖДЫ: внутри
`import_registry`, которую зовут тесты выше, и ещё раз в `main`, до соединения
с базой. Вторая копия — та, что работает на боевом запуске, и сторожа функции
её не видят вовсе: обе проверки можно было обезвредить в `main`, оставив сюиту
целиком зелёной. Поэтому раздел 9 бьёт по проводке — что `main` спрашивает
план, сверяет счёт, смотрит дефекты, и что коды возврата именно те, по которым
приёмочный прогон решает, продолжать ли.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

# Модуль скрипта нужен ЦЕЛИКОМ — сцены раздела 9 подменяют в нём `get_settings`
# по имени модуля, чтобы `main` открыл свою эфемерную базу. Псевдоним обязателен:
# в модуле есть функция `import_registry`, и она уже занимает это имя ниже.
import import_registry as registry_tool
import pytest
import pytest_asyncio
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from db_provisioning import (
    build_database_url,
    create_database,
    drop_database,
    generate_database_name,
    maintenance_url,
)
from import_registry import (
    DEFAULT_EXPECT_MACHINE,
    DROPPED_FIELD_REASONS,
    SOURCE_STOPLIST,
    WORDPRESS_REST_PARSE_RULES,
    MachineCountMismatch,
    RegistryDefects,
    StoplistEntry,
    dropped_fields_of,
    entry_point_of,
    import_registry,
    is_machine_source,
    is_wordpress_rest_endpoint,
    load_records,
    parse_rules_of,
    plan_import,
    report_as_json,
    source_type_of,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from orion_aggregator.collectors.protocol import CollectionFailed, Collector
from orion_aggregator.collectors.registry import collector_for
from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceState, SourceType
from orion_aggregator.models.source import Source

_NOW = datetime(2026, 8, 13, 12, 0, tzinfo=UTC)
"""Момент импорта. Задан явно, а не `datetime.now`: `next_crawl_at` проверяется
на равенство, а плавающее «сейчас» превратило бы проверку в приблизительную."""

_REGISTRY_PATH = registry_tool.DEFAULT_REGISTRY_PATH
"""Тот же файл, что `import_registry.py` читает по умолчанию, — единый
источник истины о пути, а не вторая копия константы, которая могла бы
разъехаться со скриптом. Файл лежит В РЕПОЗИТОРИИ (`registry/sources.json`) и
обязан существовать всегда: тесты ниже, до 17.08.2026 пропускавшиеся при его
отсутствии, теперь падают — отсутствующий файл значит порванный прод-путь
приёмки, а не повод молчать."""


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


def _api_record(**overrides: Any) -> dict[str, Any]:
    """Запись с программным интерфейсом штатной формы WordPress.

    `date_source: "date"` стоит здесь не для красоты: ровно так объявлены
    тринадцать из четырнадцати таких записей в файле предшественника, и тесты
    ниже проверяют в том числе то, что это объявление НЕ выигрывает у раздела
    `api` (выигрывает раздел `api` — его читает сборщик).
    """
    record: dict[str, Any] = {
        "name": "интерфейс",
        "url": "https://wp.example/blog",
        "api": "https://wp.example/wp-json/wp/v2/posts",
        "type": "api",
        "date_source": "date",
        "date_format": "iso",
        "lang": "en",
    }
    record.update(overrides)
    return record


_WP_BASE = "https://wp.example/wp-json/wp/v2/posts"
"""Финальный адрес загрузки: относительные ссылки достраиваются от него."""


def _wordpress_body(*, date_gmt: str) -> bytes:
    """Ответ WordPress REST в той форме, которую записала разведка: массив из
    ДЕСЯТИ объектов В КОРНЕ ответа (`top_level == "array"`, `count == 10` у
    восьми из девяти интерфейсов достижимого подмножества).

    Поля `date` и `date_gmt` описывают ОДИН момент и намеренно расходятся по
    значению: если правила когда-нибудь начнут читать `date`, тесты часового
    пояса обязаны увидеть не «другое поле», а другой момент времени — то есть
    сам сдвиг, ради предотвращения которого выбрано `date_gmt`.
    """
    return json.dumps(
        [
            {
                "id": index,
                "date": "2026-08-12T14:00:00",
                "date_gmt": date_gmt,
                "link": f"https://wp.example/posts/{index}",
                "title": {"rendered": f"Запись {index}"},
                "content": {"rendered": "<p>тело</p>"},
                "status": "publish",
                "type": "post",
            }
            for index in range(10)
        ]
    ).encode()


def _imported_parse_rules(record: Any) -> dict[str, Any]:
    """Правила разбора РОВНО в том виде, в каком их построил импорт.

    Через `plan_import`, а не переписанные в тест руками: набор, продублированный
    в сторожа, сторожил бы свою же копию, и правка литерала в скрипте прошла бы
    мимо всех проверок ниже.
    """
    plan = plan_import([record])
    assert plan.defects == (), f"запись оказалась дефектной: {plan.defects}"
    (planned,) = plan.machine
    return dict(planned.parse_rules)


def _api_collector() -> Collector:
    """Сборщик берётся из таблицы выбора, а не строится классом: правила проверяются
    на том же пути, каким пойдёт конвейер."""
    collector = collector_for(SourceType.API, get_settings())
    assert collector is not None, "в таблице выбора нет сборщика для типа api"
    return collector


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


# --- 7. Настоящий файл реестра (`registry/sources.json`) --------------------


async def test_the_real_registry_file_imports_every_machine_source_but_the_stoplisted_one(
    session: AsyncSession,
) -> None:
    """Счёт на боевых данных. Числа зафиксированы: 372 записи на входе (116 —
    реестр предшественника, 256 — добавлены 17.08.2026 из выгрузки BD), 328
    машинных (303 ленты, 24 программных интерфейса, 1 карта сайта), 44
    листинга (все — из предшественника, новые записи — все машинные), ноль
    дефектов адресов. `machine_total` — это счёт ПО ФАЙЛУ, и именно он
    сторожит `--expect-machine`; из этих 328 в базу едет 327: одна запись,
    SecurityLab.ru, стоп-листа (см. раздел 11), а `--expect-machine` остаётся
    328, потому что он про то, изменился ли файл, а не про нашу политику
    отказа от источника."""
    records = load_records(_REGISTRY_PATH)
    plan = plan_import(records)
    assert plan.defects == (), f"адреса реестра не нормализуются: {plan.defects}"

    report = await import_registry(
        session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE
    )

    assert report.records_total == 372
    assert report.machine_total == 328
    assert report.imported == 327
    assert report.skipped_existing == 0
    assert report.skipped_listing == 44
    assert report.by_entry_point == {"feed": 302, "api": 24, "sitemap": 1}
    assert await _count_sources(session) == 327
    # Шесть пометок предшественника, машинная среди них ровно одна; новые 256
    # записей поле note не объявляют вовсе (см. отчёт конвертации BD → формат
    # предшественника), поэтому счёт не меняется расширением реестра.
    assert len(report.notes) == 6
    assert [note.name for note in report.notes if note.machine] == ["Recorded Future"]
    # SecurityLab.ru — за Qrator, приёмка этапа 1 дала 120/120 PAYWALL; заказчик
    # решил не ввозить источник вовсе (16.08.2026). Не импортирован и не молча
    # пропущен: назван в протоколе стоп-листа поимённо.
    assert [item.name for item in report.stoplisted] == ["SecurityLab.ru"]
    assert "SecurityLab.ru" not in report.imported_names


async def test_the_real_registry_file_is_idempotent(session: AsyncSession) -> None:
    """Тот же файл дважды: второй заход не пишет ничего."""
    records = load_records(_REGISTRY_PATH)
    await import_registry(session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE)

    again = await import_registry(session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE)

    assert (again.imported, again.skipped_existing) == (0, 327)
    assert await _count_sources(session) == 327
    assert [item.name for item in again.stoplisted] == ["SecurityLab.ru"]


def test_two_parse_rule_branches_are_dead_on_the_real_data() -> None:
    """НЕ проверка кода, а фиксация факта о данных, чтобы он не потерялся:
    `date_class` и `exclude_patterns` объявлены ровно по одной записи, и обе
    эти записи — ЛИСТИНГИ. То есть на боевом файле обе ветки отображения не
    исполняются ни разу, и живыми их держат только синтетические тесты выше.
    Оба ключа объявлены только в реестре предшественника: 256 записей,
    добавленных из выгрузки BD, ни одного из шести ключей разбора не несут
    вовсе (см. отчёт конвертации), поэтому расширение реестра число не
    меняет. Если файл когда-нибудь изменится, этот тест скажет об этом вслух
    — а молчаливо ожившая ветка означала бы, что правило разбора впервые
    поехало в базу непроверенным."""
    plan = plan_import(load_records(_REGISTRY_PATH))

    assert plan.parse_rule_fields["date_class"] == 0
    assert plan.parse_rule_fields["exclude_patterns"] == 0
    assert plan.parse_rule_fields["filter_url"] == 1


# --- 8. Разделяемый набор правил WordPress REST ------------------------------
#
# Без раздела `api` в правилах КАЖДЫЙ источник типа «программный интерфейс»
# отдаёт `SOURCE_RULES_FAILED` и ноль страниц. Здесь сторожится и то, что набор
# выдан, и то, кому он НЕ выдан, и — главное — какое поле даты он называет.


def test_a_naive_date_gmt_is_read_as_the_declared_utc() -> None:
    """Первая половина свойства часового пояса.

    WordPress отдаёт `date_gmt` СТРОКОЙ БЕЗ СМЕЩЕНИЯ, а наш разбор наивную метку
    молча не приводит (`_parse_declared` без объявленной зоны возвращает `None`).
    Значит, зона обязана быть объявлена в правилах, и объявлена она может быть
    честно только рядом с гринвичским полем: `2026-08-12T09:00:00` в `date_gmt`
    — это 09:00 UTC по контракту поля, а не догадка о поясе сайта.
    """
    rules = _imported_parse_rules(_api_record())

    result = _api_collector().collect(
        _wordpress_body(date_gmt="2026-08-12T09:00:00"), _WP_BASE, rules
    )

    assert len(result.entries) == 10, "массив из десяти записей разобран не целиком"
    assert result.skipped == {}, f"записи пропущены: {result.skipped}"
    assert {entry.published_at for entry in result.entries} == {
        datetime(2026, 8, 12, 9, 0, tzinfo=UTC)
    }
    # Заодно — остальные пути набора: без них «дата разобралась» ничего не стоит.
    assert result.entries[0].url_normalized == "https://wp.example/posts/0"
    assert result.entries[0].title == "Запись 0"


def test_a_date_that_already_carries_an_offset_is_not_shifted_a_second_time() -> None:
    """Вторая половина того же свойства, и без неё сторож слеп: код, безусловно
    подставляющий UTC любой метке, прошёл бы предыдущий тест и сдвинул бы здесь
    время на три часа.

    Метка со смещением приводится к UTC ПЕРЕСЧЁТОМ (09:00+03:00 — это 06:00 UTC),
    а объявленная зона к ней не применяется вовсе: зона объявлена на случай
    отсутствия смещения, а не поверх него.
    """
    rules = _imported_parse_rules(_api_record())

    result = _api_collector().collect(
        _wordpress_body(date_gmt="2026-08-12T09:00:00+03:00"), _WP_BASE, rules
    )

    assert {entry.published_at for entry in result.entries} == {
        datetime(2026, 8, 12, 6, 0, tzinfo=UTC)
    }
    assert result.entries[0].payload["published_at_raw"] == "2026-08-12T09:00:00+03:00"


def test_the_endpoint_shape_is_recognised_narrowly_and_by_name() -> None:
    """Признак — путь, оканчивающийся на `/wp-json/wp/v2/posts`, и ничего шире.
    Строка запроса формы ответа не меняет, подкаталог движка — законная
    установка, а `/api/posts` про форму ответа не говорит ничего."""
    assert is_wordpress_rest_endpoint("https://wp.example/wp-json/wp/v2/posts")
    assert is_wordpress_rest_endpoint("https://wp.example/wp-json/wp/v2/posts/")
    assert is_wordpress_rest_endpoint("https://wp.example/wp-json/wp/v2/posts?per_page=100")
    assert is_wordpress_rest_endpoint("https://wp.example/blog/wp-json/wp/v2/posts")
    assert not is_wordpress_rest_endpoint("https://wp.example/api/posts")
    assert not is_wordpress_rest_endpoint("https://wp.example/wp-json/wp/v2/pages")
    assert not is_wordpress_rest_endpoint("https://wp.example/posts?url=/wp-json/wp/v2/posts")
    assert not is_wordpress_rest_endpoint("https://wp.example/blog/rss.xml")


def test_the_shared_rules_reach_wordpress_endpoints_and_nothing_else() -> None:
    """Набор выдаётся ПО ФОРМЕ АДРЕСА. Интерфейс незнакомой формы правил не
    получает: угаданный набор дал бы разбор, похожий на работающий, — записи с
    чужими путями просто не находились бы, а источник выглядел бы молчащим."""
    plan = plan_import(
        [
            _api_record(),
            _api_record(
                name="чужой интерфейс",
                url="https://other.example/blog",
                api="https://other.example/api/posts",
            ),
            _feed_record(),
        ]
    )
    rules_by_name = {item.name: item.parse_rules for item in plan.machine}

    assert rules_by_name["интерфейс"]["api"] == WORDPRESS_REST_PARSE_RULES["api"]
    assert "api" not in rules_by_name["чужой интерфейс"], (
        "интерфейс незнакомой формы получил угаданный набор правил"
    )
    assert "api" not in rules_by_name["лента"]
    assert plan.wordpress_rest_granted == ("интерфейс",)
    assert plan.api_without_parse_rules == ("чужой интерфейс",), (
        "интерфейс без правил не назван в протоколе, то есть ноль его страниц "
        "выяснится только приёмочной метрикой"
    )
    # Сырые поля предшественника остались лежать рядом, и это не спор: раздел
    # `api` читает сборщик, ключ `date_source` не читает никто.
    assert rules_by_name["интерфейс"]["date_source"] == "date"
    assert rules_by_name["интерфейс"]["api"]["published_at"] == "date_gmt"


def test_a_record_collected_by_its_feed_still_records_its_wordpress_endpoint() -> None:
    """Случай «Fox-IT Blog»: объявлены и лента, и интерфейс WordPress. Точка
    входа — лента (тип FEED), поэтому раздел `api` у такой строки верен, но
    непрочитан: `FeedCollector` его не смотрит. Протокол считает такие записи
    отдельно, чтобы «выдан 14» нельзя было прочитать как «интерфейсов 14»."""
    plan = plan_import(
        [
            _api_record(
                name="и лента, и интерфейс",
                rss="https://wp.example/blog/rss.xml",
            )
        ]
    )
    (only,) = plan.machine

    assert only.type is SourceType.FEED
    assert only.entry_point_field == "rss"
    assert "api" in only.parse_rules
    assert plan.wordpress_rest_granted == ("и лента, и интерфейс",)
    assert plan.wordpress_rest_granted_unread == ("и лента, и интерфейс",)
    assert plan.api_without_parse_rules == ()


def test_a_source_whose_rules_have_no_api_section_fails_visibly() -> None:
    """Смещение в сторону видимого отказа. Интерфейс, которому импорт правил не
    дал, обязан упасть НАЗВАННЫМ исходом на стадии сбора, а не выглядеть
    источником, который сегодня ничего не опубликовал: у предшественника все три
    отсутствия выглядели одинаково при полноте сбора 21,4%."""
    rules = _imported_parse_rules(
        _api_record(
            name="чужой интерфейс",
            url="https://other.example/blog",
            api="https://other.example/api/posts",
        )
    )
    assert "api" not in rules

    with pytest.raises(CollectionFailed) as caught:
        _api_collector().collect(
            _wordpress_body(date_gmt="2026-08-12T09:00:00"),
            "https://other.example/api/posts",
            rules,
        )

    assert caught.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_the_real_registry_file_grants_the_shared_rules_to_twenty_five_records() -> None:
    """Счёт на боевых данных. В файле двадцать шесть записей с ключом `api`
    (пятнадцать — реестр предшественника, одиннадцать — добавлены 17.08.2026
    из выгрузки BD); двадцать пять из двадцати шести — штатный WordPress REST,
    и ровно они получают набор. «ReversingLabs» (`/api/posts`) — единственная,
    что не получает ничего, и это ничем не грозит: в реестр она входит ЛЕНТОЙ.
    Все одиннадцать новых записей типа api оказались тем же путём
    `/wp-json/wp/v2/posts`, что и у предшественника, — совпадение состава
    данных, а не особое правило для них.

    Про «ни одна лента набора не получила» — с оговоркой, и оговорка эта про
    данные, а не про код: одна получила. У «Fox-IT Blog» объявлены и лента, и
    интерфейс WordPress; собираем мы ленту, поэтому раздел `api` у неё верен и
    непрочитан. Тест называет её поимённо, чтобы вторая такая запись не
    появилась молча."""
    plan = plan_import(load_records(_REGISTRY_PATH))
    granted = set(plan.wordpress_rest_granted)
    api_sources = {item.name for item in plan.machine if item.type is SourceType.API}
    feeds = {item.name for item in plan.machine if item.type is SourceType.FEED}

    assert len(plan.wordpress_rest_granted) == 25
    assert len(api_sources) == 24
    assert api_sources <= granted, (
        f"интерфейсы остались без правил разбора: {sorted(api_sources - granted)} — "
        "каждый из них не даст ни одной страницы"
    )
    assert plan.api_without_parse_rules == ()
    assert granted - api_sources == {"Fox-IT Blog"}
    assert plan.wordpress_rest_granted_unread == ("Fox-IT Blog",)
    assert granted & feeds == {"Fox-IT Blog"}, (
        "набор достался ленте, у которой интерфейса WordPress не объявлено вовсе"
    )
    assert "ReversingLabs" not in granted
    for item in plan.machine:
        if item.name in granted:
            assert item.parse_rules["api"] == WORDPRESS_REST_PARSE_RULES["api"]
        else:
            assert "api" not in item.parse_rules


async def test_the_real_registry_file_carries_the_shared_rules_into_the_column(
    session: AsyncSession,
) -> None:
    """То же самое, но в базе: набор обязан доехать до колонки `parse_rules`
    целиком и вместе с сырыми полями предшественника, а не остаться в плане."""
    records = load_records(_REGISTRY_PATH)
    report = await import_registry(
        session, records, now=_NOW, expect_machine=DEFAULT_EXPECT_MACHINE
    )

    assert len(report.wordpress_rest_granted) == 25
    assert report.api_without_parse_rules == ()
    rows = {row.name: row for row in await _all_sources(session)}
    with_section = [name for name, row in rows.items() if "api" in (row.parse_rules or {})]
    assert sorted(with_section) == sorted(report.wordpress_rest_granted)
    # Здесь набор выписан значениями намеренно — в отличие от тестов часового
    # пояса, которые берут правила у импорта. Контракт полей взят из документации
    # WordPress REST API, а не выведен нами, и правка литерала в скрипте обязана
    # упереться в тест, а не проехать «сравнением набора с самим собой».
    for name in report.wordpress_rest_granted:
        assert rows[name].parse_rules["api"] == {
            "url": "link",
            "title": "title.rendered",
            "published_at": "date_gmt",
            "published_at_format": "iso8601",
            "published_at_timezone": "UTC",
        }
    # Сырое поле предшественника лежит в той же строке и никем не читается.
    assert rows["The DFIR Report"].parse_rules["date_source"] == "date"


# --- 9. `main(argv)` целиком: своя эфемерная база ----------------------------
#
# ПОЧЕМУ БАЗА СВОЯ, А НЕ ОБЩАЯ ФИКСТУРА `session`. Та сессия savepoint-
# изолирована и откатывается в конце теста — то есть держит внутри себя всё,
# что тест написал. `main` открывает СВОЙ движок по `settings.database_url` и
# коммитит по-настоящему; его строки не откатились бы вместе с сессией и
# достались бы соседним тестам сюиты. Поэтому у сцен этого раздела своя
# эфемерная база, поднимаемая тем же провижинингом, что и общая
# (`tests/db_provisioning.py`), и чистая перед каждой сценой.
#
# ЧТО ИМЕННО ЗДЕСЬ СТОРОЖИТСЯ. Не расчёт (он проверен разделами 1–8 на чистых
# функциях), а РЕШЕНИЯ `main`: сверить счёт, посмотреть дефекты, вернуть тот
# код, по которому приёмочный прогон решает, продолжать ли. Нулевой код на
# несостоявшемся импорте означает «реестр залит», и следующим шагом пойдёт
# импорт снимка на пустой базе — поэтому проверяется РОВНО код, а не «не ноль».
#
# У каждой сцены отказа есть обратная половина: сторож, отказывающий всегда,
# прошёл бы проверку «отказал» и остановил бы каждый импорт.


@pytest.fixture(scope="module")
def import_database() -> Iterator[str]:
    """Эфемерная база под сцены `main`, мигрированная на head и удаляемая после
    раздела. Отдельная от общей `migrated_database` по причине, записанной над
    этим разделом."""
    base_url = str(get_settings().test_database_url)
    admin_url = maintenance_url(base_url)
    name = generate_database_name()

    asyncio.run(create_database(admin_url, name))
    url = build_database_url(base_url, name)
    config = Config("alembic.ini")
    config.set_main_option("sqlalchemy.url", url)
    try:
        command.upgrade(config, "head")
        yield url
    finally:
        asyncio.run(drop_database(admin_url, name))


_FROZEN_TABLES = ("reachable_subset", "reachable_subset_member")
"""Таблицы замороженного снимка достижимого подмножества.

Их защищают четыре триггера (`UPDATE`/`DELETE` — ревизии 0014 и 0016,
`TRUNCATE` — 0017), и `_wipe` обязана снять их с себя ЯВНО. См. её докстринг:
вычислять этот список из `pg_trigger` было бы честнее на вид, но означало бы,
что уборка снимает любую защиту, какая заведётся впредь, — а обход обязан быть
поимённым."""


async def _wipe(engine: AsyncEngine) -> None:
    """Чистая база перед сценой — не гигиена, а предмет: половина сцен раздела
    как раз про то, что в базе НЕ появилось ни одной строки.

    ОБХОД ЗАМОРОЗКИ СНИМКА НАЗВАН ВСЛУХ, И ЭТО НЕ УХУДШЕНИЕ. Снимок
    достижимого подмножества неизменяем схемой: `UPDATE` и `DELETE` по
    `reachable_subset` и `reachable_subset_member` отбивает триггер (ревизии
    0014 и 0016). Значит уборка не могла чистить их `DELETE`'ом и чистила
    `TRUNCATE`'ом — то есть держалась на том, что построчные триггеры
    `TRUNCATE` не видят вовсе. Ревизия 0017 эту дыру закрыла, и правильно
    закрыла: ровно ею состав снимка стирался одним оператором без ошибки, а
    под сохранной меткой — тем самым ключом, по которому метрика выбирает
    знаменатель, — вписывался другой состав.

    Уборке пустая база нужна по-настоящему, поэтому обход остаётся; меняется
    то, что он ПЕРЕСТАЁТ БЫТЬ МОЛЧАЛИВЫМ. `DISABLE TRIGGER USER` на две
    названные таблицы вокруг одного оператора — это сказанное вслух «здесь я
    снимаю заморозку», тогда как прежний `TRUNCATE` выглядел уборкой, а
    работал подменой состава, и об этом не знал никто.

    ПОЧЕМУ `USER`, А НЕ `ALL`: `ALL` снял бы заодно системные триггеры внешних
    ключей, то есть уборка перестала бы спотыкаться о нарушенные связи — а
    это уже настоящее ослабление, и не то, о котором просили.

    ПОЧЕМУ БЕЗ `try/finally`: `DISABLE`, `TRUNCATE` и `ENABLE` идут в ОДНОЙ
    транзакции (`engine.begin()`), а `ALTER TABLE` в PostgreSQL
    транзакционен. Упавшая уборка откатывает вместе с собой и снятие
    триггеров, так что оставить базу без защиты она не может; `finally` же
    попытался бы вернуть их в уже отравленной транзакции и подменил бы
    настоящую причину отказа вторичной ошибкой.
    """
    async with engine.begin() as connection:
        names = (
            (
                await connection.execute(
                    sa.text(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                        "AND tablename <> 'alembic_version'"
                    )
                )
            )
            .scalars()
            .all()
        )
        if names:
            listed = ", ".join(f'"{name}"' for name in names)
            # Пересечение, а не весь список: на базе, где снимка ещё нет,
            # `ALTER TABLE` по несуществующей таблице уронил бы уборку.
            frozen = [table for table in _FROZEN_TABLES if table in names]
            for table in frozen:
                await connection.execute(sa.text(f'ALTER TABLE "{table}" DISABLE TRIGGER USER'))
            await connection.execute(sa.text(f"TRUNCATE {listed} RESTART IDENTITY CASCADE"))
            for table in frozen:
                await connection.execute(sa.text(f'ALTER TABLE "{table}" ENABLE TRIGGER USER'))


@pytest_asyncio.fixture
async def import_engine(import_database: str) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(import_database)
    await _wipe(engine)
    yield engine
    await engine.dispose()


async def _source_names(engine: AsyncEngine) -> tuple[str, ...]:
    """Что лежит в реестре — вопросом К БАЗЕ, а не по тексту протокола. Отказ,
    напечатавший «в базу не записано ничего», и отказ, действительно ничего не
    записавший, — разные события, и по печати их не различить."""
    async with engine.connect() as connection:
        rows = await connection.execute(sa.text("SELECT name FROM sources"))
        return tuple(sorted(rows.scalars().all()))


def _collapsed(text: str) -> str:
    """Текст с схлопнутыми пробелами внутри строк: протокол выравнивает числа по
    колонке, и сцена не вправе падать от смены ширины поля."""
    return re.sub(r"[ \t]+", " ", text)


@dataclass(frozen=True)
class _MainRun:
    code: int
    printed: str
    """Всё напечатанное разом: протокол идёт в stdout, отказы — в stderr, а
    читателю прогона это один поток на экране."""
    rows: tuple[str, ...]


@dataclass(frozen=True)
class _MainScene:
    """Всё, что нужно сцене, чтобы позвать настоящий `main(argv)`: своя база,
    каталог под входной файл и перехват печати."""

    engine: AsyncEngine
    database_url: str
    tmp_path: Path
    monkeypatch: pytest.MonkeyPatch
    capsys: pytest.CaptureFixture[str]

    async def run(self, records: list[dict[str, Any]], *extra: str) -> _MainRun:
        """Пишет реестр на диск и зовёт `main(argv)` с подменёнными по имени
        модуля настройками — то есть с адресом своей эфемерной базы.

        Подменяются именно настройки, а не движок: `main` открывает соединение
        сам, и сцена, подсовывающая ему готовый движок, проверяла бы не тот
        путь, каким скрипт пойдёт на боевом запуске.
        """
        source_file = self.tmp_path / "реестр.json"
        source_file.write_text(
            json.dumps({"sources": records}, ensure_ascii=False), encoding="utf-8"
        )
        settings = get_settings().model_copy(update={"database_url": self.database_url})
        self.monkeypatch.setattr(registry_tool, "get_settings", lambda: settings)

        code = await registry_tool.main(["--input", str(source_file), *extra])

        captured = self.capsys.readouterr()
        return _MainRun(
            code=code,
            printed=captured.out + captured.err,
            rows=await _source_names(self.engine),
        )


@pytest_asyncio.fixture
async def main_scene(
    import_engine: AsyncEngine,
    import_database: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> _MainScene:
    return _MainScene(
        engine=import_engine,
        database_url=import_database,
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        capsys=capsys,
    )


def _two_good_records() -> list[dict[str, Any]]:
    return [_feed_record(), _feed_record(name="вторая", url="https://second.example/blog")]


async def test_main_refuses_the_whole_import_when_the_machine_count_disagrees(
    main_scene: _MainScene,
) -> None:
    """`--expect-machine` — единственная защита от подменённых входных данных:
    разойтись счёт может только от правки файла, а тогда снимок достижимого
    подмножества перестаёт соответствовать реестру и знаменатель приёмочной
    метрики меняется незаметно.

    Проверяется не текст отказа, а два факта: код возврата 2 и пустая таблица —
    вопросом к базе, потому что «в базу не записано ничего» скрипт печатает сам.
    """
    run = await main_scene.run(_two_good_records(), "--expect-machine", "72")

    assert run.code == 2, (
        f"расхождение счёта машинных не остановило импорт: код {run.code}. "
        "Нулевой код здесь означает «реестр залит», и следующим шагом пойдёт "
        "импорт снимка на пустой базе"
    )
    assert run.rows == (), f"после отказа по счёту в реестре есть строки: {run.rows}"


async def test_main_imports_everything_when_the_machine_count_agrees(
    main_scene: _MainScene,
) -> None:
    """Обратная половина предыдущей сцены. Без неё сторож, отказывающий ВСЕГДА,
    прошёл бы проверку «отказал» и остановил бы каждый импорт."""
    run = await main_scene.run(_two_good_records(), "--expect-machine", "2")

    assert run.code == 0, f"верный счёт машинных не пропустил импорт: код {run.code}"
    assert set(run.rows) == {"лента", "вторая"}


def _records_with_one_broken_entry_point() -> list[dict[str, Any]]:
    """Три машинных записи, у средней точка входа не нормализуется. Хорошие
    записи стоят и ДО битой, и после — иначе «в базу не попало ничего» доказывало
    бы только то, что до вставки дело не дошло по порядку."""
    return [
        _feed_record(name="хорошая, идёт первой"),
        _feed_record(
            name="битая", url="https://broken.example/blog", rss="ftp://broken.example/feed"
        ),
        _feed_record(name="хорошая, идёт последней", url="https://last.example/blog"),
    ]


async def test_main_refuses_the_whole_import_on_a_registry_defect(
    main_scene: _MainScene,
) -> None:
    """Дефект реестра валит импорт ЦЕЛИКОМ, а не пропускает строку: частично
    залитый реестр выглядит успешным и молча меняет состав подмножества.

    `--expect-machine` здесь верный намеренно — иначе сцена уткнулась бы в
    предыдущего сторожа и про дефекты не сказала бы ничего.
    """
    run = await main_scene.run(_records_with_one_broken_entry_point(), "--expect-machine", "3")

    assert run.code == 3, f"дефект реестра не остановил импорт: код {run.code}"
    assert run.rows == (), f"импорт остановился на битой записи, но что-то уже записано: {run.rows}"


async def test_main_imports_the_same_input_once_the_defect_is_repaired(
    main_scene: _MainScene,
) -> None:
    """Обратная половина: тот же вход без битого адреса проходит целиком. Без
    неё сцена выше была бы зелёной и у скрипта, отказывающего на любом входе."""
    records = _records_with_one_broken_entry_point()
    records[1]["rss"] = "https://broken.example/blog/rss.xml"

    run = await main_scene.run(records, "--expect-machine", "3")

    assert run.code == 0, f"исправный вход отвергнут: код {run.code}"
    assert set(run.rows) == {"хорошая, идёт первой", "битая", "хорошая, идёт последней"}


@pytest.mark.parametrize(
    ("expect_machine", "broken", "expected_code"),
    [
        pytest.param("72", False, 2, id="machine-count-mismatch"),
        pytest.param("2", True, 3, id="registry-defect"),
        pytest.param("2", False, 0, id="clean-input"),
    ],
)
async def test_the_exit_codes_of_main_are_the_documented_ones_and_differ(
    main_scene: _MainScene, expect_machine: str, broken: bool, expected_code: int
) -> None:
    """Разбор кодов — в докстринге модуля: 0 — импорт прошёл, 2 — счёт машинных
    разошёлся, 3 — дефект реестра. Сверяется РОВНО код, а не «не ноль»: подмена
    2 на 3 — тоже расхождение с документированным поведением, а по нему
    приёмочный прогон отличает «данные подменили» от «реестр битый»."""
    second = _feed_record(
        name="вторая",
        url="https://second.example/blog",
        rss="ftp://second.example/feed" if broken else "https://second.example/rss.xml",
    )

    run = await main_scene.run([_feed_record(), second], "--expect-machine", expect_machine)

    assert run.code == expected_code, (
        f"ожидался код {expected_code}, получен {run.code} — коды возврата "
        "разъехались с докстрингом модуля"
    )
    if expected_code == 0:
        assert len(run.rows) == 2
    else:
        assert run.rows == (), f"импорт отказал кодом {run.code}, но строки записаны: {run.rows}"


async def test_a_second_run_of_main_on_the_same_input_returns_zero_and_adds_nothing(
    main_scene: _MainScene,
) -> None:
    """Идемпотентность на уровне функций уже проверена (раздел 4); здесь нужна
    проводка через `main` — что второй прогон действительно КОММИТИТ пустое
    изменение и объявляет себя состоявшимся, а не падает на уникальности
    `home_url_normalized`."""
    records = _two_good_records()

    first = await main_scene.run(records, "--expect-machine", "2")
    assert first.code == 0
    assert len(first.rows) == 2

    second = await main_scene.run(records, "--expect-machine", "2")

    assert second.code == 0, f"повторный запуск отказал: код {second.code}"
    assert second.rows == first.rows, "повторный запуск завёл дубли"
    assert "импортировано: 0" in _collapsed(second.printed)


def _wordpress_api_record(name: str, host: str) -> dict[str, Any]:
    return _api_record(
        name=name, url=f"https://{host}/blog", api=f"https://{host}/wp-json/wp/v2/posts"
    )


async def test_main_warns_by_name_about_an_api_source_without_parse_rules(
    main_scene: _MainScene,
) -> None:
    """Ради этого предупреждения куратор узнаёт ДО прогона, что источник не даст
    ни одной страницы: интерфейс, чья точка входа не опознана, отдаст
    `SOURCE_RULES_FAILED` на первом же сборе. Сам видимый отказ на стадии сбора
    сторожится разделом 8; здесь — что о нём предупреждают заранее.

    Имя источника обязательно: «интерфейсов без правил: 1» не говорит, какой
    именно строке куратор должен заполнить `parse_rules`. В протоколе это имя
    больше нигде не печатается, поэтому сцена краснеет на снятии блока целиком.
    """
    records = [
        _wordpress_api_record("опознанный интерфейс", "wp.example"),
        _api_record(
            name="чужой интерфейс",
            url="https://other.example/blog",
            api="https://other.example/api/posts",
        ),
    ]

    run = await main_scene.run(records, "--expect-machine", "2")

    assert run.code == 0
    assert "ПРЕДУПРЕЖДЕНИЕ" in run.printed, (
        "интерфейс без правил разбора прошёл молча: куратор узнает о нуле его "
        "страниц только из приёмочной метрики"
    )
    assert "чужой интерфейс" in run.printed, "предупреждение не называет виновный источник"


async def test_main_reports_no_warning_when_every_api_endpoint_is_recognised(
    main_scene: _MainScene,
) -> None:
    """Обратная половина: предупреждение, печатаемое всегда, — это шум, который
    перестают читать. На входе без единого неопознанного интерфейса протокол
    обязан сказать ровно «интерфейсов без правил разбора: 0»."""
    records = [
        _wordpress_api_record("опознанный интерфейс", "wp.example"),
        _wordpress_api_record("и второй такой же", "wp2.example"),
    ]

    run = await main_scene.run(records, "--expect-machine", "2")

    assert run.code == 0
    assert "ПРЕДУПРЕЖДЕНИЕ" not in run.printed, (
        "предупреждение напечатано там, где предупреждать не о чем"
    )


# --- 10. Машинно-читаемый протокол (`--json-out`) ----------------------------
#
# Протокол импорта — то, по чему разбирают, ЧТО именно залито в реестр перед
# приёмочным прогоном. На саму метрику он не влияет, поэтому его молчаливое
# отсутствие не роняет ничего: команда шага 1 выглядит успешной, а разбирать
# после неё нечего. Значит, сторожить его обязана сюита.
#
# Сцены сверяют СОДЕРЖИМОЕ файла, а не факт его существования: пустой файл и
# файл с чужим отчётом обязаны их ронять. У сцены с флагом есть обратная
# половина без флага — код, пишущий файл ВСЕГДА (в том числе в неожиданное
# место), прошёл бы проверку «файл появился».


async def _protocol_of_a_clean_rerun(
    scene: _MainScene,
    records: list[dict[str, Any]],
    *,
    now: datetime,
    expect_machine: int,
) -> dict[str, Any]:
    """Тот же протокол, посчитанный сценой самостоятельно, — эталон для сверки.

    База чистится ПЕРЕД пересчётом: после прогона `main` в ней уже лежат его
    строки, и повторный `import_registry` на них насчитал бы «пропущено как уже
    существующие» вместо «импортировано». Сессия не коммитится — эталон не
    вправе оставить в базе ни строки, иначе он подменил бы собой предмет
    следующих проверок.

    `now` берётся из написанного файла: момент импорта `main` выбирает сам, и
    навязать его снаружи нечем. Само значение сторожится отдельно — сцена
    зажимает его между двумя снятиями часов вокруг прогона.
    """
    await _wipe(scene.engine)
    async with AsyncSession(scene.engine) as session:
        report = await import_registry(session, records, now=now, expect_machine=expect_machine)
        await session.rollback()
    return report_as_json(report)


async def test_main_writes_the_machine_readable_protocol_where_the_flag_points(
    main_scene: _MainScene,
) -> None:
    """С `--json-out` файл появляется, разбирается как JSON и равен протоколу
    ЭТОГО прогона — целиком, ключ в ключ.

    Сверять факт существования было бы нельзя: пустой файл, заготовка или отчёт
    соседнего прогона такую проверку прошли бы, а разбирают потом именно
    содержимое. Каталог у файла намеренно несуществующий — скрипт обязан
    создать его сам, иначе команда методики упала бы на первом же запуске.
    """
    records = _two_good_records()
    json_path = main_scene.tmp_path / "протокол" / "импорт.json"

    before = datetime.now(UTC)
    run = await main_scene.run(records, "--expect-machine", "2", "--json-out", str(json_path))
    after = datetime.now(UTC)

    assert run.code == 0, f"импорт с --json-out отказал: код {run.code}"
    assert json_path.is_file(), (
        f"машинно-читаемый протокол не записан по указанному пути {json_path}: "
        "шаг 1 приёмки объявлен состоявшимся, а разбирать его нечем"
    )

    written: dict[str, Any] = json.loads(json_path.read_text(encoding="utf-8"))
    stamp = datetime.fromisoformat(str(written["now"]))
    assert before <= stamp <= after, (
        f"момент импорта в протоколе ({stamp}) не попал между снятиями часов "
        f"вокруг прогона ({before} … {after}) — в файле не время этого прогона"
    )

    expected = await _protocol_of_a_clean_rerun(main_scene, records, now=stamp, expect_machine=2)
    assert written == expected, (
        "содержимое машинно-читаемого протокола разошлось с протоколом этого "
        f"прогона.\nв файле: {written}\nожидалось: {expected}"
    )

    assert f"машинно-читаемый протокол: {json_path}" in run.printed, (
        "о записанном файле не сказано ни слова: куратор не узнает ни что "
        "протокол есть, ни где он лежит"
    )


async def test_main_writes_no_protocol_file_when_the_flag_is_absent(
    main_scene: _MainScene,
) -> None:
    """Обратная половина: без `--json-out` не создаётся НИЧЕГО, а импорт всё
    равно состоялся.

    Без неё код, пишущий файл всегда — в том числе в неожиданное место, вроде
    рабочего каталога прогона, — прошёл бы проверку выше. Поэтому смотрится не
    один ожидаемый путь, а весь временный каталог целиком.
    """
    run = await main_scene.run(_two_good_records(), "--expect-machine", "2")

    assert run.code == 0, f"импорт без --json-out отказал: код {run.code}"
    assert len(run.rows) == 2, f"импорт без --json-out не залил реестр: {run.rows}"

    left_behind = sorted(item.name for item in main_scene.tmp_path.rglob("*"))
    assert left_behind == ["реестр.json"], (
        f"без --json-out во временном каталоге появилось лишнее: {left_behind}"
    )
    assert "машинно-читаемый протокол" not in run.printed, (
        "скрипт объявил о машинно-читаемом протоколе, которого не просили"
    )


def _three_machine_records_and_one_listing() -> list[dict[str, Any]]:
    """Вход, у которого все три числа протокола РАЗНЫЕ: записей 4, машинных 3,
    импортировано 3 из 3. Одинаковые числа не отличили бы отчёт этого прогона от
    заготовки, в которой поля перепутаны местами."""
    return [
        _feed_record(),
        _feed_record(
            name="вторая лента",
            url="https://second.example/blog",
            rss="https://second.example/rss.xml",
        ),
        _wordpress_api_record("интерфейс", "wp.example"),
        {"name": "листинг", "url": "https://html.example/blog", "type": "html"},
    ]


async def test_the_key_counts_of_the_written_protocol_match_the_registry_in_the_database(
    main_scene: _MainScene,
) -> None:
    """Числа протокола — настоящие: столько записей было на входе, столько из
    них машинных, столько строк реально лежит в базе после прогона.

    Сторожится не сериализация (её сторожит сцена сверки целиком), а то, что в
    файл уехал отчёт ИМЕННО этого прогона. Состав реестра спрашивается у базы
    запросом: «импортировано: 3» скрипт печатает сам и в файл пишет сам.
    """
    records = _three_machine_records_and_one_listing()
    json_path = main_scene.tmp_path / "протокол.json"

    run = await main_scene.run(records, "--expect-machine", "3", "--json-out", str(json_path))

    assert run.code == 0, f"импорт отказал: код {run.code}"
    assert json_path.is_file(), f"машинно-читаемый протокол не записан: {json_path}"
    written: dict[str, Any] = json.loads(json_path.read_text(encoding="utf-8"))

    assert written["records_total"] == len(records) == 4, (
        f"записей на входе в протоколе: {written['records_total']}, подано: {len(records)}"
    )
    assert written["machine_total"] == 3, (
        f"машинных в протоколе: {written['machine_total']}, машинных на входе: 3"
    )
    assert written["imported"] == len(run.rows), (
        f"импортировано по протоколу {written['imported']}, а в базе строк {len(run.rows)}"
    )
    assert tuple(sorted(written["imported_names"])) == run.rows, (
        f"имена импортированных в протоколе {sorted(written['imported_names'])} "
        f"не те, что в базе: {list(run.rows)}"
    )
    assert written["skipped_listing"] == 1, (
        f"листинг не отмечен пропущенным: skipped_listing={written['skipped_listing']}"
    )
    assert "интерфейсов без правил разбора: 0" in _collapsed(run.printed)


# --- 11. Стоп-лист источников -------------------------------------------------
#
# Удаление строки из файла реестра ничего не гарантирует: `import_registry.py`
# читает файл заново на КАЖДОМ запуске, а рабочая база пуста, поэтому источник,
# просто вычеркнутый из данных, вернётся сам собой при следующей заливке.
# Единственный отказ, переживающий это, — код, сторожимый сюитой. Здесь
# проверяется, что запись стоп-листа (`SOURCE_STOPLIST`) НИКОГДА не попадает в
# `plan.machine`, какой бы записью файла реестра её ни объявили.
#
# Тесты параметризованы ПО ВСЕМУ СПИСКУ, а не по одному домену: добавление
# новой записи в `SOURCE_STOPLIST` подпадает под эту проверку само, без правки
# теста (см. требование в задаче на удаление SecurityLab.ru).


def _stoplisted_record(domain: str, **overrides: Any) -> dict[str, Any]:
    """Синтетическая машинная запись (лента) на заданный домен — не боевые
    данные, а форма, которая обязана попадать под стоп-лист сама по себе,
    независимо от содержимого настоящего sources.json."""
    return _feed_record(
        name=f"стоп-лист {domain}",
        url=f"https://{domain}/blog",
        rss=f"https://{domain}/blog/rss.xml",
        **overrides,
    )


@pytest.mark.parametrize("entry", SOURCE_STOPLIST, ids=lambda entry: entry.domain)
def test_a_stoplisted_domain_never_enters_the_import_plan(entry: StoplistEntry) -> None:
    """Главный сторож задачи. Запись объявляет ленту — `is_machine_source`
    пропускает её как обычный машинный источник, — и без исключения по
    стоп-листу она попала бы прямиком в `plan.machine`."""
    record = _stoplisted_record(entry.domain)
    assert is_machine_source(record), "синтетическая запись обязана быть машинной сама по себе"

    plan = plan_import([record])

    assert plan.machine == (), (
        f"домен {entry.domain!r} из стоп-листа попал в план импорта: {plan.machine}"
    )
    assert [item.domain for item in plan.stoplisted] == [entry.domain]
    assert plan.stoplisted[0].reason == entry.reason
    assert plan.stoplisted[0].name == f"стоп-лист {entry.domain}"


@pytest.mark.parametrize("entry", SOURCE_STOPLIST, ids=lambda entry: entry.domain)
def test_a_stoplisted_domain_is_matched_after_url_normalization(entry: StoplistEntry) -> None:
    """Совпадение идёт по хосту ПОСЛЕ `normalize_url`, а не по сырой строке
    файла: 'www.' и регистр не вправе спасти источник от стоп-листа — иначе
    следующая редакция файла с чуть другим написанием домена вернула бы его."""
    record = _stoplisted_record(f"WWW.{entry.domain.upper()}")

    plan = plan_import([record])

    assert plan.machine == ()
    assert [item.domain for item in plan.stoplisted] == [entry.domain]


def test_stoplisted_records_do_not_change_the_machine_count_or_refuse_the_import() -> None:
    """Стоп-лист — не дефект реестра и не смена входных данных. Остальные
    записи ввозятся как обычно, а `machine_total` (то самое число, которое
    сторожит `--expect-machine`) остаётся счётом ПО ФАЙЛУ: если бы развёртывание
    стоп-листа меняло его, включение стоп-листа само стало бы неотличимо от
    правки sources.json."""
    stoplisted = SOURCE_STOPLIST[0]
    records = [_feed_record(), _stoplisted_record(stoplisted.domain)]

    plan = plan_import(records)

    assert plan.defects == ()
    assert plan.machine_total == 2
    assert len(plan.machine) == 1
    assert plan.machine[0].name == "лента"
    assert [item.domain for item in plan.stoplisted] == [stoplisted.domain]


async def test_a_stoplisted_record_never_reaches_the_sources_table(
    session: AsyncSession,
) -> None:
    """То же самое, но через полный `import_registry`: строка не появляется в
    базе, остальные записи заходят как обычно, и протокол называет отказ
    поимённо — не «пропущено 1», а «SecurityLab.ru: <причина>»."""
    stoplisted = SOURCE_STOPLIST[0]
    records = [_feed_record(), _stoplisted_record(stoplisted.domain)]

    report = await import_registry(session, records, now=_NOW)

    assert report.imported == 1
    assert report.imported_names == ("лента",)
    assert report.skipped_stoplisted == 1
    assert [item.domain for item in report.stoplisted] == [stoplisted.domain]
    assert report.stoplisted[0].reason == stoplisted.reason
    (row,) = await _all_sources(session)
    assert row.name == "лента", "запись стоп-листа всё же попала в таблицу sources"


async def test_main_reports_a_stoplisted_source_by_name_and_writes_it_to_no_row(
    main_scene: _MainScene,
) -> None:
    """Проводка через `main(argv)`: код 0 (импорт состоялся — стоп-лист не
    повод отказать целиком), в реестре нет строки на стоп-листный домен, а
    протокол называет её поимённо, чтобы куратор видел причину, а не только
    недостачу счёта."""
    stoplisted = SOURCE_STOPLIST[0]
    records = [_feed_record(), _stoplisted_record(stoplisted.domain)]

    run = await main_scene.run(records, "--expect-machine", "2")

    assert run.code == 0, f"стоп-лист не должен останавливать импорт целиком: код {run.code}"
    assert run.rows == ("лента",), f"запись стоп-листа попала в базу: {run.rows}"
    assert stoplisted.domain in run.printed, (
        "протокол не называет стоп-листный источник — куратор не узнает причину недостачи счёта"
    )


# --- 12. Реестр — часть репозитория, а не внешний каталог --------------------
#
# До 17.08.2026 реестр источников (`registry/sources.json`, тогда — 116
# записей предшественника) жил ВНЕ репозитория
# (`~/Desktop/ORION-данные/реестр/sources.json`): `--input` был `required=True`
# именно потому, что умолчания у внешнего файла быть не могло, и импорт был
# невозможен без ручного похода в каталог куратора — а значит, невозможен в
# CI и на чужой машине без переменной `ORION_REGISTRY_FILE`. Раздел 7 выше
# сторожит СОСТАВ файла; здесь — что путь к нему больше нигде не завязан на
# конкретную машину.


_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
"""Корень пакета (`Backend/`) — вычислен от расположения ЭТОГО файла
(`tests/bootstrap/test_import_registry.py`), а не абсолютным путём одной
машины: сторож обязан работать на любом клоне репозитория."""

_FORBIDDEN_PATH_MARKERS: tuple[str, ...] = ("ORION-данные", "Desktop")
"""Однозначные признаки жёстко зашитого пути к ВНЕШНЕМУ каталогу, а не слова
вообще: до 17.08.2026 оба жили ровно в двух местах кода — примере команды в
докстринге `import_registry.py` и умолчании `_REGISTRY_PATH` в этом файле.
Историческим документам (`docs/`) эти слова разрешены — там протокол
состоявшихся прогонов (например, `docs/приёмочный-прогон-этапа-1.md`,
`docs/plans/...`), переписывать который значило бы исказить историю; здесь
сторожатся КОД И ТЕСТЫ (`src/`, `scripts/`, `tests/`), которым доступ к
внешнему каталогу отныне не нужен вовсе."""


def test_the_default_input_path_points_inside_the_repository_registry() -> None:
    """Главный сторож переноса реестра в репозиторий. Без `--input` скрипт
    обязан читать файл ИЗ РЕПОЗИТОРИЯ, а не требовать похода во внешний
    каталог: до этой правки `--input` был `required=True` именно потому, что
    умолчания у внешнего файла быть не могло."""
    args = registry_tool.parse_args([])

    assert args.sources == _REPOSITORY_ROOT / "registry" / "sources.json"
    assert args.sources.is_relative_to(_REPOSITORY_ROOT), (
        f"путь реестра по умолчанию ({args.sources}) указывает вне репозитория"
    )


def test_no_python_source_or_test_hardcodes_a_path_to_the_external_catalog() -> None:
    """Сторож всей задачи о переносе реестра, а не одного файла или одной
    строки: ищет ПО ВСЕМУ дереву `src/`, `scripts/`, `tests/` буквальные
    признаки внешнего каталога предшественника. Попадание — регресс независимо
    от того, в каком именно файле он случился, а не только в `import_registry.py`
    и в этом файле, где маркеры жили исторически.

    СВОЙ ФАЙЛ ИСКЛЮЧЁН ИЗ ОБХОДА НАМЕРЕННО. Маркеры (`_FORBIDDEN_PATH_MARKERS`)
    обязаны существовать здесь буквально, чтобы было что искать в остальных
    файлах, — иначе сторож искал бы пустую строку. Их присутствие в СВОЁМ
    тексте — инструмент находки, а не находка."""
    self_path = Path(__file__).resolve()
    hits: list[str] = []
    for directory in ("src", "scripts", "tests"):
        for path in (_REPOSITORY_ROOT / directory).rglob("*.py"):
            if path.resolve() == self_path or "__pycache__" in path.parts:
                continue
            text = path.read_text(encoding="utf-8")
            for marker in _FORBIDDEN_PATH_MARKERS:
                if marker in text:
                    hits.append(f"{path.relative_to(_REPOSITORY_ROOT)}: содержит {marker!r}")

    assert hits == [], (
        "код или тесты жёстко ссылаются на путь вне репозитория:\n" + "\n".join(hits)
    )
