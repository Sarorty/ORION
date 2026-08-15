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

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import feedparser

from orion_aggregator.collectors.protocol import CollectedEntry, CollectionResult, SkipReason
from orion_aggregator.config import Settings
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
значение (`CollectedEntry.published_at`) уже посчитано отдельно в
`_published_at`."""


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


_RAW_DATE_FIELDS: tuple[str, ...] = ("published", "updated")
"""Те же две метки в СЫРОМ, ещё не разобранном виде. Нужны ровно для того,
чтобы отличить «даты нет вовсе» от «дата есть, и разобрать её мы не смогли»:
у первого действие — идти к источнику, у второго — чинить разбор, и под одним
именем они и слились у предшественника в 3 165 одинаковых сообщений. Проверено
прогоном на feedparser 6: у записи с неразбираемой датой ключ
`published_parsed` в словаре ПРИСУТСТВУЕТ со значением `None`, а сырой
`published` несёт исходную строку; у записи без даты нет ни одного из
четырёх."""


def _published_at(entry: Any) -> tuple[datetime | None, SkipReason | None]:
    """Дата записи и, если её нет, ПРИЧИНА — по которой её нет.

    `*_parsed` — 9-элементный `struct_time`, который feedparser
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
        has_raw_date = any(
            field in entry and isinstance(entry.get(field), str) and entry.get(field).strip()
            for field in _RAW_DATE_FIELDS
        )
        return None, (SkipReason.DATE_NOT_PARSED if has_raw_date else SkipReason.NO_DATE)
    # Индексация по отдельности, а не распаковка `*struct[:6]`: срез
    # неизвестной статически длины (feedparser не имеет типовых заглушек —
    # `struct` типизирован как `Any`) не позволяет mypy убедиться, что
    # позиционных значений ровно шесть и они не конфликтуют с
    # именованным `tzinfo` ниже.
    moment = datetime(struct[0], struct[1], struct[2], struct[3], struct[4], struct[5], tzinfo=UTC)
    return moment, None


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


def _link(entry: Any) -> str:
    """Ссылка записи, ОБРЕЗАННАЯ по краям, — или пустая строка.

    Обрезка та же, что у карты сайта (`sitemap._text`), и по той же причине:
    отступы генератора попадают в значение (`<link href="\\n  /blog/a\\n"/>` —
    законная запись Atom, перевод строки в атрибуте XML нормализуется в
    пробел), а окружающий пробел адресом не является. Без неё он становится
    частью пути: `_encode_path` кодирует его в `%20` — намеренно, но для
    ВНУТРЕННИХ пробелов, — и уезжает разом в `url_normalized` (ключ
    дедупликации) и в `url_raw`, по которому конвейер и делает запрос
    (`pipeline.py`, `urljoin(final_url, entry.url_raw)`). Сервер отвечает 404,
    исход `page_not_found` адрес не закрывает, и тот же адрес качается заново
    на каждом обходе — а в данных это выглядит как «источник отдаёт битые
    ссылки», то есть наша поломка разбора записывается в деградацию источника.

    Обрезается всё, что `str.strip()` считает пробельным (`str.isspace()`):
    кроме пробела это таб, перевод строки, вертикальная табуляция, перевод
    страницы и НЕРАЗРЫВНЫЙ пробел с прочими юникодными разделителями. Список
    не сужается до ASCII намеренно: `\\t` и `\\n` `urlsplit` снимает и сам
    (WHATWG), а `\\xa0` — нет, и он вреднее всех: ссылка `"\\xa0/blog/a"`
    перестаёт быть абсолютным путём и достраивается от КАТАЛОГА ленты. Символы
    нулевой ширины (`\\u200b`, `\\ufeff`) пробельными не считаются и остаются:
    они видимого края не образуют, а `strip()` их и не трогает — граница
    ровно та же, что у карты сайта, а не третья своя.

    Обрезанное значение едет и в `url_raw`, а не только в нормализацию: запрос
    уходит именно по нему, и оставив край в `url_raw`, мы оставили бы 404 на
    месте. Присланное источником буквально при этом не теряется — оно лежит
    в `payload["link"]`, сыром свидетельстве записи.

    Не-строка даёт пустую строку, а не падение: `link` приходит из
    `FeedParserDict`, где на его месте законно может оказаться что угодно, и
    «ссылки нет» — единственный честный ответ про такое значение.
    """
    link = getattr(entry, "link", None)
    return link.strip() if isinstance(link, str) else ""


def collect_feed(content: bytes, base_final_url: str) -> CollectionResult:
    """Разбирает Atom/RSS-содержимое в список записей.

    `skipped` — пропуски ПО ПРИЧИНАМ (`SkipReason`), а не одно число: запись
    без ссылки, ссылка, не прошедшая нормализацию, запись без даты и запись с
    неразобранной датой суть четыре разных состояния, и под одним числом они
    сливаются ровно так же, как слились у предшественника под одним сообщением
    об ошибке. Эта функция не пишет в БД и не журналирует ничего сама —
    `skipped` существует именно для того, чтобы вызывающий код
    (`pipeline.Pipeline`) записал их в журнал решений и в наблюдение за
    источником, а не молча потерял.

    ПО ДАТЕ ЗАПИСЬ НЕ ОТБРАСЫВАЕТСЯ: она остаётся в `entries` с
    `published_at=None`, а счётчик отражает КАЧЕСТВО РАЗБОРА, а не потерю
    материала. Отбрасывается только запись без пригодной ссылки — по ней
    некуда идти.

    Каждая ссылка достраивается через `resolve_link(base_final_url, ...)`
    — от ФИНАЛЬНОГО адреса загрузки ленты, а не от адреса её конфигурации
    (см. докстринг модуля).
    """
    parsed = feedparser.parse(content)
    entries: list[CollectedEntry] = []
    skipped: dict[str, int] = {}
    for entry in parsed.entries:
        link = _link(entry)
        if not link:
            _count(skipped, SkipReason.NO_LINK)
            continue
        resolved = resolve_link(base_final_url, link)
        if resolved is None:
            _count(skipped, SkipReason.LINK_NOT_NORMALIZED)
            continue
        title = getattr(entry, "title", None)
        published_at, no_date_because = _published_at(entry)
        if no_date_because is not None:
            _count(skipped, no_date_because)
        entries.append(
            CollectedEntry(
                url_raw=link,
                url_normalized=resolved,
                title=title if isinstance(title, str) else None,
                published_at=published_at,
                payload=_entry_payload(entry),
            )
        )
    return CollectionResult(entries=entries, skipped=skipped)


def _count(skipped: dict[str, int], reason: SkipReason) -> None:
    """Плюс один к причине. Ключи с нулевым значением не заводятся вовсе:
    пустой словарь значит «пропусков не было», а `{"no_date": 0}` значило бы
    «мы считали и не нашли» — разница видна тому, кто по этим числам судит о
    деградации источника."""
    skipped[reason] = skipped.get(reason, 0) + 1


class FeedCollector:
    """Лента (Atom/RSS) в общем контракте сборщиков.

    `rules` игнорируются, и это не заглушка: у ленты формат задан стандартом,
    специфичных для источника правил разбора у неё нет. Параметр есть в
    контракте ради тех сборщиков, у которых они будут, а обёртка существует,
    чтобы таблица выбора по типу источника не знала, что один из её сборщиков
    — функция, а остальные классы.

    `settings` лента тоже не использует, и конструктор берёт их по той же
    причине, по которой `collect` берёт `rules`: сборщики СТРОЯТСЯ ОДИНАКОВО,
    и таблица выбора (`collectors.registry`) не должна знать, кому из них
    настройки нужны. Знай она это — выбор перестал бы быть таблицей и стал бы
    условием по типу источника, то есть ровно тем, от чего таблица заводилась.
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def collect(
        self, content: bytes, base_final_url: str, rules: Mapping[str, Any]
    ) -> CollectionResult:
        return collect_feed(content, base_final_url)
