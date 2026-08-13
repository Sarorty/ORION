"""Импорт реестра источников предшественника в таблицу `sources`.

Это ИНСТРУМЕНТ ПРИЁМКИ, а не часть конвейера: он читает один файл
(`sources.json` предшественника, 116 записей) и заводит в базе строки для тех
источников, которые вообще можно обходить машинно, — 72 записи. Запускается
руками, повторный запуск безопасен.

ЧТО ТАКОЕ МАШИННЫЙ ИСТОЧНИК. Запись, у которой объявлена лента (`rss`) или
программный интерфейс (`api`), либо тип которой — карта сайта
(`type == "sitemap"`). Правило записано ровно так же, как в разведочном
прогоне (`scripts/probe_sources.py`), и это существенно: снимок достижимого
подмножества снят по ТОМУ ЖЕ отбору, и если реестр в базе соберётся по
другому правилу, снимок перестанет описывать реестр. Остальные 44 записи —
листинги (`type == "html"`): страницы-разделы, обход которых появится на
этапе 5. Они не отбрасываются молча, а перечисляются в протоколе как
пропущенные с причиной.

ТОЧКА ВХОДА И ТИП. Точка входа берётся в порядке `rss` → `api` → `url`, и тип
источника определяется ПОЛЕМ, давшим точку входа, а не полем `type` записи:
`rss` → FEED, `api` → API, `url` → SITEMAP. Две записи («ReversingLabs»,
«Fox-IT Blog») объявляют СРАЗУ и `rss`, и `api`, а `type` у них — `api`;
собирать мы будем ленту, поэтому тип у них FEED. Каждый источник входит в
реестр РОВНО ОДИН раз: два адреса одного сайта — это не два источника.
Расхождение между заявленным `type` и типом по точке входа не прячется, а
называется в протоколе отдельной строкой.

ЧТО НЕ ПЕРЕНОСИТСЯ И ПОЧЕМУ (полный разбор — в `DROPPED_FIELD_REASONS`).
Короткая версия: `enabled` у всех 116 записей стоит `true`, включая шесть
помеченных «нет связи» и восемнадцать, стабильно отдававших отказ, — это
описание поломки, а не факт о источнике; `priority`, `quality_score`,
`avg_score` — непроверенные нами оценки; `note` — справка; `category` у
единственной записи имеет значение, которого нет в нашем словаре; `timeout`
переносить некуда, таймаут у нас общий. Ни одно из этих полей не теряется
молча: каждое названо в протоколе вместе с причиной.

ОТКАЗ ВМЕСТО ДОГАДКИ. Адрес (домашний или точки входа), который не проходит
`normalize_url`, — отказ импорта ЦЕЛИКОМ: не «запись как есть», не «пропустим
одну строку». То же для двух записей, чьи домашние адреса нормализуются в
одно и то же значение: `home_url_normalized` уникален, и такая пара — дефект
реестра, а не повод молча оставить одну из них. Проверка идёт ДО первой
вставки, поэтому в базу при отказе не попадает ничего, включая хорошие
записи, шедшие до битой.

`--expect-machine` (по умолчанию 72) — сторож на сами входные данные. Скрипт
печатает свой счёт машинных записей и падает при расхождении ДО всякой
записи в базу: разойтись он может только от правки `sources.json`, а тогда
снимок достижимого подмножества перестаёт соответствовать реестру, и молча
импортировать «сколько получилось» значит потерять это несоответствие.

ИДЕМПОТЕНТНОСТЬ. Ключ — `home_url_normalized` (он `unique`). У уже
существующей строки НЕ ТРОГАЕТСЯ НИЧЕГО: ни `consecutive_failures`, ни
`failure_ratio`, ни `last_response_at`, ни `next_crawl_at`, ни `parse_rules`.
Причина не в осторожности вообще, а в том, что здоровье — измеренное, а
файл предшественника про здоровье не знает ничего: повторный импорт,
переписывающий строку «как в файле», обнулял бы историю наблюдений при
каждом запуске. Поэтому существующая строка считается пропущенной, и
протокол называет, сколько таких и почему.

Коды возврата: 0 — импорт прошёл; 2 — счёт машинных разошёлся с
`--expect-machine`; 3 — дефект реестра (адрес не нормализуется, либо два
адреса схлопываются в один).

Пример:

    ORION_DATABASE_URL=postgresql+asyncpg://orion:orion@localhost:55432/orion \\
    uv run python scripts/import_registry.py \\
        --input ~/Desktop/ORION-данные/реестр/sources.json \\
        --json-out var/import-registry.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.source_state import SourceState, SourceType
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.models.source import Source

DEFAULT_EXPECT_MACHINE = 72
"""Сколько машинных записей в реестре предшественника. Не «примерно столько»,
а измеренное число: 58 лент + 13 программных интерфейсов + 1 карта сайта."""

CRAWL_INTERVAL_S = 86400
"""Интервал обхода у всех импортированных источников. Одинаковый намеренно:
частота обхода — измеряемая величина (по `median_publish_interval_s`), а из
файла предшественника её взять неоткуда, и `priority` ею не является."""

ENTRY_POINT_FIELDS: tuple[str, ...] = ("rss", "api", "url")
"""Порядок предпочтения точки входа. Лента выигрывает у интерфейса, интерфейс
— у домашнего адреса; именно этот порядок даёт 72 источника вместо 74."""

PARSE_RULE_FIELDS: tuple[str, ...] = (
    "date_source",
    "date_format",
    "date_pattern",
    "date_class",
    "filter_url",
    "exclude_patterns",
)
"""Поля файла, уезжающие в `Source.parse_rules` как есть. Все шесть — про то,
КАК разбирать страницу источника, то есть ровно та специфика, которая у
предшественника жила в коде (вплоть до обфусцированного CSS-класса для даты,
см. докстринг `models/source.py`), и ради которой `parse_rules` — данные."""

LISTING_SKIP_REASON = "страницы-разделы, этап 5"
"""Почему листинги (`type == "html"`) не импортируются: обхода страниц-разделов
у нас пока нет вовсе, и строка реестра без способа её обойти — это не
источник, а обещание."""

DROPPED_FIELD_REASONS: Mapping[str, str] = {
    "enabled": (
        # Формулировка называет ИСТОЧНИК ФАКТА («в реестре предшественника»), а
        # не просто число: тот же протокол печатается и на модельном реестре из
        # восемнадцати записей, и безадресное «у всех 116 записей» читалось бы
        # там как утверждение о входе, которого никто не делал.
        "в реестре предшественника у всех 116 записей стоит true, включая шесть помеченных «нет связи» и "
        "восемнадцать, стабильно отдававших отказ в каждом из 127 циклов "
        "предшественника, — это описание поломки, а не факт о источнике; "
        "достижимость живёт в снимке подмножества и в полях здоровья"
    ),
    "priority": "оценка предшественника, нами не проверенная",
    "quality_score": "оценка предшественника, нами не проверенная",
    "avg_score": "оценка предшественника, нами не проверенная",
    "note": "справка человека о поломке; переносится в протокол, но не в реестр как факт",
    "category": (
        "у единственной записи значение government, которого нет в словаре "
        "SourceCategory (research_blog, vendor_bulletin, regulator_registry, "
        "news_outlet, community); подобрать «похожее» значит выдумать факт"
    ),
    "timeout": (
        "у единственной записи 90; в модели такого поля нет — таймаут общий "
        "(Settings.http_timeout_s), переносить некуда"
    ),
    "added_from_discovery": "происхождение записи у предшественника; наш автопоиск ведёт свой учёт",
    "added_at": "когда запись завёл предшественник; к нашей строке отношения не имеет",
}
"""Поля файла, которые НЕ переносятся, и причина по каждому. Словарь — не
украшение докстринга: по нему строится раздел протокола, поэтому забыть
причину, добавив поле, физически нельзя."""

_TYPE_BY_ENTRY_POINT_FIELD: Mapping[str, SourceType] = {
    "rss": SourceType.FEED,
    "api": SourceType.API,
    "url": SourceType.SITEMAP,
}

_TYPE_BY_DECLARED: Mapping[str, SourceType] = {
    "rss": SourceType.FEED,
    "api": SourceType.API,
    "sitemap": SourceType.SITEMAP,
    "html": SourceType.LISTING,
}
"""Как поле `type` файла соотносится с нашими типами. Нужно ровно для одного:
показать в протоколе записи, у которых заявленный тип разошёлся с типом по
точке входа. Для отбора и для колонки `Source.type` этот словарь не
используется — там решает поле, давшее точку входа."""


class ImportRefused(RuntimeError):
    """Импорт не состоялся целиком. Общий предок для причин отказа: вызывающему
    важно отличить «ничего не записано» от «записано частично», а частичной
    записи у нас не бывает."""


class MachineCountMismatch(ImportRefused):
    """Счёт машинных записей разошёлся с ожидаемым."""

    def __init__(self, *, expected: int, actual: int) -> None:
        super().__init__(
            f"машинных записей {actual}, ожидалось {expected}: входные данные изменились, "
            "и снимок достижимого подмножества им больше не соответствует"
        )
        self.expected = expected
        self.actual = actual


class RegistryDefects(ImportRefused):
    """В реестре есть записи, которые нельзя импортировать, не выдумав факт."""

    def __init__(self, defects: Sequence[RegistryDefect]) -> None:
        super().__init__(f"дефектных записей реестра: {len(defects)}")
        self.defects = tuple(defects)


@dataclass(frozen=True, slots=True)
class RegistryDefect:
    """Одна виновная запись: кто, какое поле, какое значение и что не так."""

    name: str
    field: str
    value: str
    reason: str


@dataclass(frozen=True, slots=True)
class PlannedSource:
    """Машинная запись, приведённая к колонкам `Source`. Чистый результат
    отображения: базы здесь ещё нет."""

    name: str
    home_url: str
    home_url_normalized: str
    entry_point_url: str
    entry_point_field: str
    type: SourceType
    language: str | None
    parse_rules: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class NoteEntry:
    """Пометка предшественника: справка, а не факт. Машинный флаг рядом —
    потому что смысл пометки зависит от него: из шести помеченных записей
    машинная ровно одна."""

    name: str
    note: str
    machine: bool


@dataclass(frozen=True, slots=True)
class ImportPlan:
    """Что мы собираемся сделать, посчитанное без базы."""

    records_total: int
    machine_total: int
    """Сколько записей ПРОШЛО ОТБОР, включая дефектные. Считается отдельно от
    `len(machine)` намеренно (найдено прогоном на порченом файле): дефектная
    запись выпадает из `machine`, и если сторож `--expect-machine` смотрит на
    длину списка, то один битый адрес превращается в сообщение «машинных 71,
    ожидалось 72» — то есть в диагноз «состав реестра изменился» вместо
    «адрес не разбирается». Два разных дефекта входа обязаны давать два
    разных сообщения, иначе чинят не то."""
    machine: tuple[PlannedSource, ...]
    listings: tuple[str, ...]
    defects: tuple[RegistryDefect, ...]
    dropped_fields: Mapping[str, int]
    parse_rule_fields: Mapping[str, int]
    notes: tuple[NoteEntry, ...]
    entry_point_overrides_declared_type: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ImportReport:
    """Протокол импорта: то же самое, что печатается человеку, но числами."""

    records_total: int
    machine_total: int
    imported: int
    imported_names: tuple[str, ...]
    skipped_existing: int
    skipped_existing_names: tuple[str, ...]
    skipped_listing: int
    skipped_listing_names: tuple[str, ...]
    by_entry_point: Mapping[str, int]
    dropped_fields: Mapping[str, int]
    parse_rule_fields: Mapping[str, int]
    notes: tuple[NoteEntry, ...]
    entry_point_overrides_declared_type: tuple[str, ...]
    dry_run: bool
    now: datetime


# --- Чистые функции отбора и отображения -----------------------------------
#
# Их и сторожат тесты: база сюда не заходит, поэтому правило отбора можно
# проверить на синтетических записях, а не только боевым прогоном.


def is_machine_source(record: Mapping[str, Any]) -> bool:
    """Можно ли обходить источник машинно.

    Записано ОДНИМ выражением намеренно: это то же правило, по которому снят
    снимок достижимого подмножества, и любая его перезапись «для читаемости»
    — повод для расхождения между реестром и снимком.
    """
    return bool(record.get("rss")) or bool(record.get("api")) or record.get("type") == "sitemap"


def entry_point_of(record: Mapping[str, Any]) -> tuple[str, str]:
    """Адрес точки входа и ИМЯ ПОЛЯ, из которого он взят.

    Имя поля возвращается вместе с адресом, а не выводится потом: тип
    источника определяется именно им (см. `source_type_of`), и восстановить
    его по адресу задним числом нельзя — `.../feed` в пути ничего не
    гарантирует.

    Не машинная запись — ошибка вызова, а не пустой результат: у листинга
    `url` тоже есть, и вернуть его как точку входа значило бы завести листинг
    в реестр под видом карты сайта.
    """
    if not is_machine_source(record):
        raise ValueError(f"запись {record.get('name')!r} не машинная: точки входа у неё нет")
    for field_name in ENTRY_POINT_FIELDS:
        value = record.get(field_name)
        if value:
            return str(value), field_name
    raise ValueError(f"у записи {record.get('name')!r} нет ни одного адреса")


def source_type_of(entry_point_field: str) -> SourceType:
    """Тип источника по ПОЛЮ, давшему точку входа, а не по полю `type` записи.

    Поле `type` описывает намерение предшественника, а не то, что мы будем
    забирать: у «ReversingLabs» и «Fox-IT Blog» стоит `api`, но объявлены и
    лента, и интерфейс, и собирать мы будем ленту.
    """
    source_type = _TYPE_BY_ENTRY_POINT_FIELD.get(entry_point_field)
    if source_type is None:
        raise ValueError(f"неизвестное поле точки входа: {entry_point_field!r}")
    return source_type


def parse_rules_of(record: Mapping[str, Any]) -> dict[str, Any]:
    """Правила разбора: только реально присутствующие непустые ключи.

    Пустое значение не переносится как пустое: `date_pattern: ""` в JSONB —
    это утверждение «шаблон задан и он пустой», а в файле это означает ровно
    «шаблона нет».
    """
    return {
        field_name: record[field_name] for field_name in PARSE_RULE_FIELDS if record.get(field_name)
    }


def dropped_fields_of(record: Mapping[str, Any]) -> dict[str, Any]:
    """Поля записи, которые мы сознательно не переносим, со значениями.

    Проверка `in`, а не истинность: `enabled: false` — тоже объявленное поле,
    и в протоколе оно обязано быть названо, а не исчезнуть за ложностью.
    """
    return {
        field_name: record[field_name]
        for field_name in DROPPED_FIELD_REASONS
        if field_name in record
    }


def language_of(record: Mapping[str, Any]) -> str | None:
    """Язык источника или `None`. Пусто — это `None`, а не догадка по домену:
    десять записей языка не объявляют вовсе, и вывести его из зоны значило бы
    записать в реестр наше предположение как факт источника."""
    value = record.get("lang")
    if not value:
        return None
    return str(value)


def _plan_one(record: Mapping[str, Any]) -> PlannedSource | RegistryDefect:
    """Одна машинная запись → строка будущего реестра либо дефект."""
    name = str(record.get("name", ""))
    home_url = str(record.get("url") or "")
    normalized = normalize_url(home_url) if home_url else None
    if normalized is None:
        return RegistryDefect(
            name=name,
            field="url",
            value=home_url,
            reason="домашний адрес не нормализуется",
        )
    entry_point, entry_point_field = entry_point_of(record)
    if normalize_url(entry_point) is None:
        return RegistryDefect(
            name=name,
            field=entry_point_field,
            value=entry_point,
            reason="адрес точки входа не нормализуется",
        )
    return PlannedSource(
        name=name,
        home_url=home_url,
        home_url_normalized=normalized.value,
        entry_point_url=entry_point,
        entry_point_field=entry_point_field,
        type=source_type_of(entry_point_field),
        language=language_of(record),
        parse_rules=parse_rules_of(record),
    )


def plan_import(records: Sequence[Mapping[str, Any]]) -> ImportPlan:
    """Весь разбор входного файла без единого обращения к базе.

    Считает и то, что в базу не поедет: листинги, отброшенные поля, пометки.
    Протокол обязан рассказывать про весь вход, а не только про записанное, —
    иначе «пропало 44 записи» приходится выяснять вычитанием.
    """
    machine: list[PlannedSource] = []
    listings: list[str] = []
    defects: list[RegistryDefect] = []
    notes: list[NoteEntry] = []
    overridden: list[str] = []
    dropped: dict[str, int] = {field_name: 0 for field_name in DROPPED_FIELD_REASONS}
    parse_rule_hits: dict[str, int] = {field_name: 0 for field_name in PARSE_RULE_FIELDS}
    seen_normalized: dict[str, str] = {}
    machine_total = 0

    for record in records:
        name = str(record.get("name", ""))
        for field_name in dropped_fields_of(record):
            dropped[field_name] += 1
        note = record.get("note")
        if note:
            notes.append(NoteEntry(name=name, note=str(note), machine=is_machine_source(record)))
        if not is_machine_source(record):
            listings.append(name)
            continue
        machine_total += 1
        planned = _plan_one(record)
        if isinstance(planned, RegistryDefect):
            defects.append(planned)
            continue
        first_owner = seen_normalized.get(planned.home_url_normalized)
        if first_owner is not None:
            defects.append(
                RegistryDefect(
                    name=name,
                    field="url",
                    value=planned.home_url_normalized,
                    reason=(
                        f"домашний адрес схлопывается с адресом записи {first_owner!r}; "
                        "home_url_normalized уникален, две такие строки в реестре не живут"
                    ),
                )
            )
            continue
        seen_normalized[planned.home_url_normalized] = name
        for field_name in planned.parse_rules:
            parse_rule_hits[field_name] += 1
        declared = _TYPE_BY_DECLARED.get(str(record.get("type", "")))
        if declared is not None and declared is not planned.type:
            overridden.append(f"{name}: заявлен {declared.value}, взят {planned.type.value}")
        machine.append(planned)

    return ImportPlan(
        records_total=len(records),
        machine_total=machine_total,
        machine=tuple(machine),
        listings=tuple(listings),
        defects=tuple(defects),
        dropped_fields=dropped,
        parse_rule_fields=parse_rule_hits,
        notes=tuple(notes),
        entry_point_overrides_declared_type=tuple(overridden),
    )


def by_entry_point_of(planned: Sequence[PlannedSource]) -> dict[str, int]:
    """Разбивка машинных записей по типу, полученному из точки входа."""
    counts = {source_type.value: 0 for source_type in _TYPE_BY_ENTRY_POINT_FIELD.values()}
    for item in planned:
        counts[item.type.value] += 1
    return counts


# --- Работа с базой ---------------------------------------------------------


async def _existing_normalized(session: AsyncSession, wanted: Sequence[str]) -> set[str]:
    """Какие из интересующих нас адресов в реестре уже есть.

    Спрашиваем ровно про свои адреса, а не читаем таблицу целиком: реестр
    будет расти автопоиском, и «прочитать всё» превратилось бы в вычитку
    таблицы ради 72 сравнений.
    """
    if not wanted:
        return set()
    rows = await session.execute(
        sa.select(Source.home_url_normalized).where(Source.home_url_normalized.in_(wanted))
    )
    return set(rows.scalars().all())


async def import_registry(
    session: AsyncSession,
    records: Sequence[Mapping[str, Any]],
    *,
    now: datetime,
    dry_run: bool = False,
    expect_machine: int | None = None,
) -> ImportReport:
    """Заводит в реестре недостающие машинные источники и возвращает протокол.

    НЕ коммитит: коммит — за вызывающим. Импорт реестра и то, ради чего он
    делается (снимок подмножества, приёмочный прогон), должны иметь право
    стать фактом одной транзакцией.

    Существующая строка не трогается ВООБЩЕ — ни одной колонкой. Разбор
    причины — в докстринге модуля.
    """
    if now.tzinfo is None:
        raise ValueError("момент импорта обязан быть с часовым поясом")

    plan = plan_import(records)
    # Оба сторожа — ДО первого `session.add`. Отказ обязан быть полным: строка,
    # успевшая попасть в базу до обнаружения дефекта, — это ровно тот частичный
    # импорт, которого не бывает.
    if expect_machine is not None and plan.machine_total != expect_machine:
        raise MachineCountMismatch(expected=expect_machine, actual=plan.machine_total)
    if plan.defects:
        raise RegistryDefects(plan.defects)

    existing = await _existing_normalized(
        session, [item.home_url_normalized for item in plan.machine]
    )

    imported: list[str] = []
    skipped_existing: list[str] = []
    try:
        for item in plan.machine:
            if item.home_url_normalized in existing:
                skipped_existing.append(item.name)
                continue
            imported.append(item.name)
            if dry_run:
                continue
            session.add(
                Source(
                    name=item.name,
                    home_url=item.home_url,
                    entry_point_url=item.entry_point_url,
                    type=item.type,
                    language=item.language,
                    parse_rules=dict(item.parse_rules),
                    # Состояние у всех ACTIVE: достижимость измерена и живёт в
                    # снимке подмножества, а не в реестре. Пометить источник
                    # DORMANT по чужой записи «нет связи» значило бы завести
                    # непроверенное суждение как наше состояние.
                    state=SourceState.ACTIVE,
                    crawl_interval_s=CRAWL_INTERVAL_S,
                    next_crawl_at=now,
                )
            )
        if not dry_run:
            # Flush, а не commit: строки становятся видимыми в этой транзакции
            # (и ограничение уникальности срабатывает здесь, а не в чужом
            # коммите), но фактом их делает вызывающий.
            await session.flush()
    except Exception:
        await session.rollback()
        raise

    return ImportReport(
        records_total=plan.records_total,
        # Дефектов здесь уже быть не может (проверено выше), поэтому
        # `machine_total` и длина `machine` совпадают — берём первое как то,
        # что описывает ВХОД, а не результат отбора.
        machine_total=plan.machine_total,
        imported=len(imported),
        imported_names=tuple(imported),
        skipped_existing=len(skipped_existing),
        skipped_existing_names=tuple(skipped_existing),
        skipped_listing=len(plan.listings),
        skipped_listing_names=plan.listings,
        by_entry_point=by_entry_point_of(plan.machine),
        dropped_fields=plan.dropped_fields,
        parse_rule_fields=plan.parse_rule_fields,
        notes=plan.notes,
        entry_point_overrides_declared_type=plan.entry_point_overrides_declared_type,
        dry_run=dry_run,
        now=now,
    )


# --- Протокол ---------------------------------------------------------------


def format_report(report: ImportReport) -> str:
    """Человекочитаемый протокол импорта."""
    lines: list[str] = []
    if report.dry_run:
        lines.append("ПРОБНЫЙ ПРОГОН (--dry-run): ничего не записано")
    lines.append(f"Импорт реестра источников, момент импорта {report.now.isoformat()}")
    lines.append(f"  записей на входе:                {report.records_total:>4}")
    lines.append(f"  машинных:                        {report.machine_total:>4}")
    lines.append(f"  импортировано:                   {report.imported:>4}")
    lines.append(
        f"  пропущено (уже в реестре):       {report.skipped_existing:>4}"
        "   причина: строка уже есть, здоровье и правила разбора не трогаем"
    )
    lines.append(
        f"  пропущено (листинги):            {report.skipped_listing:>4}"
        f"   причина: {LISTING_SKIP_REASON}"
    )

    lines.append("")
    lines.append("Разбивка МАШИННЫХ записей по точке входа (описывает вход, а не запись):")
    titles = {
        "feed": "лент (rss)",
        "api": "программных интерфейсов (api)",
        "sitemap": "карт сайта (url)",
    }
    for key, count in report.by_entry_point.items():
        lines.append(f"  {titles.get(key, key):<32} {count:>4}")

    if report.entry_point_overrides_declared_type:
        lines.append("")
        lines.append(
            "Заявленный в файле type разошёлся с типом по точке входа (взята точка входа):"
        )
        for item in report.entry_point_overrides_declared_type:
            lines.append(f"  {item}")

    lines.append("")
    lines.append("Правила разбора: сколько МАШИННЫХ записей объявили ключ:")
    for field_name, count in report.parse_rule_fields.items():
        tail = "   (на этих данных ветка мертва)" if count == 0 else ""
        lines.append(f"  {field_name:<20} {count:>4}{tail}")

    lines.append("")
    lines.append("Отброшенные поля (в скобках — сколько записей входа их объявили):")
    for field_name, reason in DROPPED_FIELD_REASONS.items():
        lines.append(f"  {field_name} ({report.dropped_fields.get(field_name, 0)}): {reason}")

    lines.append("")
    lines.append(f"Пометки предшественника (note) — справка, не факт; их {len(report.notes)}:")
    for note in report.notes:
        mark = "машинный" if note.machine else "листинг"
        lines.append(f"  [{mark}] {note.name}: {note.note}")

    return "\n".join(lines)


def report_as_json(report: ImportReport) -> dict[str, Any]:
    """Тот же протокол машинно-читаемо."""
    return {
        "now": report.now.isoformat(),
        "dry_run": report.dry_run,
        "records_total": report.records_total,
        "machine_total": report.machine_total,
        "imported": report.imported,
        "imported_names": list(report.imported_names),
        "skipped_existing": report.skipped_existing,
        "skipped_existing_names": list(report.skipped_existing_names),
        "skipped_listing": report.skipped_listing,
        "skipped_listing_reason": LISTING_SKIP_REASON,
        "skipped_listing_names": list(report.skipped_listing_names),
        "by_entry_point": dict(report.by_entry_point),
        "entry_point_overrides_declared_type": list(report.entry_point_overrides_declared_type),
        "parse_rule_fields": dict(report.parse_rule_fields),
        "dropped_fields": [
            {
                "field": field_name,
                "declared_by_records": report.dropped_fields.get(field_name, 0),
                "reason": reason,
            }
            for field_name, reason in DROPPED_FIELD_REASONS.items()
        ],
        "notes": [
            {"name": note.name, "note": note.note, "machine": note.machine} for note in report.notes
        ],
    }


# --- Точка входа скрипта ----------------------------------------------------


def load_records(path: Path) -> list[dict[str, Any]]:
    """Читает файл реестра. Форма — `{"sources": [...]}`.

    Проверки формы явные: файл лежит ВНЕ репозитория и в CI его нет, поэтому
    единственный способ узнать, что подсунули не тот файл, — сказать об этом
    вслух при чтении.
    """
    with path.open(encoding="utf-8") as handle:
        payload: object = json.load(handle)
    if not isinstance(payload, dict):
        raise TypeError(
            f"{path}: ожидался объект с ключом sources, получен {type(payload).__name__}"
        )
    if "sources" not in payload:
        raise ValueError(f"{path}: в файле нет ключа sources — это не реестр источников")
    raw = payload["sources"]
    if not isinstance(raw, list):
        raise TypeError(f"{path}: sources — {type(raw).__name__}, а должен быть список записей")
    records: list[dict[str, Any]] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise TypeError(
                f"{path}: запись №{index} — {type(item).__name__}, а должна быть объектом"
            )
        records.append(item)
    return records


@dataclass(frozen=True, slots=True)
class ImportArgs:
    sources: Path
    expect_machine: int
    json_out: Path | None
    dry_run: bool


def parse_args(argv: Sequence[str] | None = None) -> ImportArgs:
    parser = argparse.ArgumentParser(
        description=(
            "Импорт реестра источников предшественника в таблицу sources. "
            "Идемпотентен: повторный запуск не создаёт дублей и не трогает здоровье."
        ),
    )
    parser.add_argument(
        # `--input` — имя из методики приёмки, и оно главное: в документе
        # прогона стоит именно эта команда. `--sources` оставлен вторым именем,
        # потому что описывает содержимое точнее, и потому что расхождение имён
        # флага между методикой и кодом обнаруживается ровно один раз — когда
        # по методике пробуют запустить прогон.
        "--input",
        "--sources",
        dest="sources",
        type=Path,
        required=True,
        help=(
            "путь к реестру предшественника (sources.json). Обязателен намеренно: "
            "файл лежит вне репозитория, и значения по умолчанию у него быть не может"
        ),
    )
    parser.add_argument(
        "--expect-machine",
        type=int,
        default=DEFAULT_EXPECT_MACHINE,
        help=(
            "сколько машинных записей ожидается (по умолчанию 72). При расхождении "
            "скрипт печатает свой счёт и падает ДО всякой записи в базу: разойтись "
            "он может только от правки входных данных, а тогда снимок достижимого "
            "подмножества перестаёт соответствовать реестру"
        ),
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="куда записать тот же протокол машинно-читаемо (необязательно)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "посчитать и напечатать протокол, ничего не записав. База всё равно "
            "опрашивается — иначе «пропущено как уже существующие» было бы догадкой"
        ),
    )
    ns = parser.parse_args(argv)
    return ImportArgs(
        sources=ns.sources,
        expect_machine=ns.expect_machine,
        json_out=ns.json_out,
        dry_run=ns.dry_run,
    )


async def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    records = load_records(args.sources)
    plan = plan_import(records)

    # Оба сторожа проверяются здесь ЕЩЁ РАЗ, до соединения с базой: сломанный
    # реестр не повод будить PostgreSQL, а сообщение об отказе не должно
    # зависеть от того, поднята ли база. Внутри `import_registry` те же
    # проверки повторены — она вызывается и из тестов напрямую.
    print(f"записей на входе: {plan.records_total}, машинных по нашему счёту: {plan.machine_total}")
    if plan.machine_total != args.expect_machine:
        print(
            f"ОТКАЗ: машинных {plan.machine_total}, ожидалось {args.expect_machine}. "
            "Входные данные изменились — снимок достижимого подмножества им больше "
            "не соответствует. В базу не записано ничего.",
            file=sys.stderr,
        )
        return 2
    if plan.defects:
        print("ОТКАЗ: дефекты реестра, в базу не записано ничего:", file=sys.stderr)
        for defect in plan.defects:
            print(
                f"  {defect.name}: {defect.field}={defect.value!r} — {defect.reason}",
                file=sys.stderr,
            )
        return 3

    now = datetime.now(UTC)
    engine = make_engine(str(get_settings().database_url))
    try:
        maker = make_sessionmaker(engine)
        async with maker() as session:
            report = await import_registry(
                session,
                records,
                now=now,
                dry_run=args.dry_run,
                expect_machine=args.expect_machine,
            )
            if not args.dry_run:
                await session.commit()
    finally:
        await engine.dispose()

    print(format_report(report))
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        with args.json_out.open("w", encoding="utf-8") as handle:
            json.dump(report_as_json(report), handle, ensure_ascii=False, indent=2)
            handle.write("\n")
        print(f"\nмашинно-читаемый протокол: {args.json_out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
