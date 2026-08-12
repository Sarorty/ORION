"""Сборка списка страниц из ленты (Atom/RSS): `collect_feed`.

Урок предшественника (`domain/url.py`, §3.5): источник был потерян целиком,
потому что относительные ссылки со страницы листинга достраивались от
ИСХОДНОГО адреса конфигурации, а не от адреса, на который в итоге привёл
редирект. Это выражено буквально в сигнатуре ниже: `collect_feed` принимает
`base_final_url`, а не адрес из реестра источников, — и вызывающий код
(`pipeline.Pipeline`) обязан передавать сюда `FetchResult.final_url` именно
ЭТОЙ загрузки ленты.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import feedparser

from orion_aggregator.domain.url import resolve_link

_ENTRY_PAYLOAD_STRING_FIELDS: tuple[str, ...] = (
    "id",
    "title",
    "link",
    "summary",
    "published",
    "updated",
    "author",
)
"""Только строковые поля записи ленты, которые кладутся в `payload` как
есть. `feedparser` возвращает и объекты вроде `time.struct_time`
(`published_parsed`), которые не сериализуются напрямую в JSONB
(`RawItem.payload`) — такие поля здесь осознанно не сохраняются: типизированное
значение (`FeedEntry.published_at`) уже посчитано отдельно в
`_published_at`."""


@dataclass(frozen=True, slots=True)
class FeedEntry:
    """Одна запись ленты, приведённая к общему виду."""

    url_normalized: str
    url_raw: str
    title: str | None
    published_at: datetime | None
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class FeedCollectionResult:
    """Итог разбора ленты. Именованный dataclass, а не голый кортеж
    (ревью задачи 9, минорное замечание) — тот же приём, что и у
    `FetchResult`/`TaskSpec`/`ClaimedTask`/`NormalizedUrl` в этом же
    кодовом стиле."""

    entries: list[FeedEntry]
    skipped: int


_DATE_FIELDS_IN_PREFERENCE_ORDER: tuple[str, ...] = ("published_parsed", "updated_parsed")
"""Порядок предпочтения дат записи (аудит этапа 0, находка 4.6).

`<updated>` — момент ПРАВКИ, `<published>` — момент выхода, поэтому первый
берётся только за неимением второго: взяв `updated` при наличии `published`,
мы сообщили бы более поздним этапам, что статья вышла в день последней
опечатки в ней.

Обратный порядок в самом feedparser и создал дефект: он подставляет
`published_parsed` вместо отсутствующего `updated_parsed`, но НЕ наоборот, —
а в Atom обязателен как раз `<updated>`, тогда как `<published>`
необязателен (так устроены, например, ленты релизов GitHub). Запись такой
ленты теряла дату целиком, хотя дата в ленте есть."""


def _published_at(entry: Any) -> datetime | None:
    """`*_parsed` — 9-элементный `struct_time`, который feedparser
    уже приводит к UTC при разборе (см. docs/date-parsing.md проекта
    feedparser: «Universal Feed Parser automatically detects and parses
    various date formats ... into a standard Python 9-tuple in UTC»).
    Отсюда — прямое построение `datetime` с `tzinfo=UTC`, а не через
    `time.mktime`/`calendar.timegm`: `time.mktime` интерпретировал бы поля
    в ЛОКАЛЬНОЙ зоне процесса и сдвинул бы момент публикации, а результат
    обязан быть timezone-aware UTC или `None` — никогда наивным (решение 4
    задачи).

    Оба поля проверяются через `key in entry`, а не через `getattr`/`.get()`
    — по той же причине, что и в `_entry_payload` (см. его докстринг):
    `FeedParserDict.__getitem__` сам подставляет одно поле вместо другого и
    кидает при этом `DeprecationWarning`. Здесь это не просто шум: подстановка
    сделала бы обе ветки ниже неразличимыми, и порядок предпочтения
    (`_DATE_FIELDS_IN_PREFERENCE_ORDER`) перестал бы что-либо значить."""
    struct = None
    for field in _DATE_FIELDS_IN_PREFERENCE_ORDER:
        if field in entry:
            struct = entry.get(field)
            if struct is not None:
                break
    if struct is None:
        return None
    # Индексация по отдельности, а не распаковка `*struct[:6]`: срез
    # неизвестной статически длины (feedparser не имеет типовых заглушек —
    # `struct` типизирован как `Any`) не позволяет mypy убедиться, что
    # позиционных значений ровно шесть и они не конфликтуют с
    # именованным `tzinfo` ниже.
    return datetime(struct[0], struct[1], struct[2], struct[3], struct[4], struct[5], tzinfo=UTC)


def _entry_payload(entry: Any) -> dict[str, Any]:
    """Проверка `key in entry` ПЕРЕД доступом — не оптимизация, а
    обязательный шаг: `feedparser.FeedParserDict.__getitem__` (через
    который проходит и `getattr`, и `.get()`) при отсутствии `updated`/
    `updated_parsed`, но наличии `published`/`published_parsed`, тихо
    подставляет их и попутно кидает `DeprecationWarning` (issue 310
    feedparser) — что при `-W error`/строгих настройках pytest ломало бы
    сборку записей, у которых просто нет поля `updated`, а не что-то
    настоящее пошло не так. Проверка через `in` этот путь не затрагивает."""
    payload: dict[str, Any] = {}
    for key in _ENTRY_PAYLOAD_STRING_FIELDS:
        if key not in entry:
            continue
        value = entry.get(key)
        if isinstance(value, str):
            payload[key] = value
    return payload


def collect_feed(content: bytes, base_final_url: str) -> FeedCollectionResult:
    """Разбирает Atom/RSS-содержимое в список записей.

    `skipped` — число записей, чья ссылка не нормализовалась (решение 4 из
    брифа задачи): пустая, битая или ведущая на неподдерживаемую схему. Эта
    функция не пишет в БД и не журналирует ничего сама — `skipped`
    существует именно для того, чтобы вызывающий код (`pipeline.Pipeline`)
    мог записать typed-исход в журнал решений, а не молча потерять эти
    записи, как это происходило с ошибками разбора у предшественника.

    Каждая ссылка достраивается через `resolve_link(base_final_url, ...)`
    — от ФИНАЛЬНОГО адреса загрузки ленты, а не от адреса её конфигурации
    (см. докстринг модуля).
    """
    parsed = feedparser.parse(content)
    entries: list[FeedEntry] = []
    skipped = 0
    for entry in parsed.entries:
        link = getattr(entry, "link", None)
        if not link:
            skipped += 1
            continue
        resolved = resolve_link(base_final_url, link)
        if resolved is None:
            skipped += 1
            continue
        title = getattr(entry, "title", None)
        entries.append(
            FeedEntry(
                url_normalized=resolved,
                url_raw=link,
                title=title if isinstance(title, str) else None,
                published_at=_published_at(entry),
                payload=_entry_payload(entry),
            )
        )
    return FeedCollectionResult(entries=entries, skipped=skipped)
