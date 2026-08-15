"""Окружающий пробел частью адреса не является — ни в ключе, ни в запросе.

Сцена ОДНА НА ОБЕ реализации и параметризована по ним, потому что правило
общее, а разъехались его копии: у ленты обрезки не было вовсе (`if not link:`),
у программного интерфейса `strip()` стоял, но работал ПРЕДИКАТОМ ПУСТОТЫ — в
`resolve_link` уходило необрезанное значение. Два разных механизма с одной
ценой; сцена, знающая только одну реализацию, зелена и тогда, когда вторая
чинит не то.

Карта сайта в параметризацию не входит: она обрезает текст `<loc>` с самого
начала (`sitemap._text`), и две другие приведены К ЕЁ виду, а не к третьему
своему — обрезается ровно то, что `str.strip()` считает пробельным.

ПРОВЕРЯЕТСЯ РАВЕНСТВО КЛЮЧЕЙ, А НЕ ОТСУТСТВИЕ `%20`, и это существенно:
`%20` — законный вид ВНУТРЕННЕГО пробела (`domain/url._encode_path`, сторож
`test_space_in_path_collapses_with_its_percent_form`), и утверждение «в ключе
нет `%20`» запретило бы заодно и его. Требуется ровно то, что нужно на самом
деле: адрес в отступах и он же без них дают ОДИН ключ дедупликации.
"""

from __future__ import annotations

import json
from collections.abc import Callable

import pytest

from orion_aggregator.collectors.api import ApiCollector
from orion_aggregator.collectors.feed import collect_feed
from orion_aggregator.collectors.protocol import CollectionResult, SkipReason
from orion_aggregator.config import get_settings

_BASE = "https://a.example/feed/"
_LINK = "/blog/a"

_FEED_TEMPLATE = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Лента, чей генератор оставил отступы в адресе</title>
  <id>https://a.example/feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Единственная запись</title>
    <link href="{href}" rel="alternate"/>
    <id>tag:a.example,2026:only</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
</feed>
"""
"""`href` подставляется без экранирования намеренно: все значения ниже —
пробельные символы и путь, в которых нет ни `&`, ни кавычки. Экранирование
здесь только скрыло бы, что именно приходит в разбор."""


def _from_feed(href: str) -> CollectionResult:
    return collect_feed(_FEED_TEMPLATE.format(href=href).encode(), _BASE)


def _from_api(href: str) -> CollectionResult:
    body = json.dumps({"items": [{"url": href}]}).encode()
    rules = {"api": {"items": "items", "url": "url"}}
    return ApiCollector(get_settings()).collect(body, _BASE, rules)


_COLLECTORS: tuple[tuple[str, Callable[[str], CollectionResult]], ...] = (
    ("feed", _from_feed),
    ("api", _from_api),
)

_by_collector = pytest.mark.parametrize(
    "collect", [c for _, c in _COLLECTORS], ids=[name for name, _ in _COLLECTORS]
)

_PADDINGS: tuple[tuple[str, str], ...] = (
    ("space", " "),
    ("tab", "\t"),
    ("newline", "\n"),
    ("nbsp", "\xa0"),
    ("mixed", " \t\n\xa0"),
)
"""Обрезается ВСЯ пробельная граница, а не один пробел.

`\\t` и `\\n` в значении атрибута XML нормализуются разборщиком в пробел, а до
`resolve_link` их снял бы и сам `urlsplit` (WHATWG удаляет `\\t\\r\\n` и
слева — всё до 0x20 включительно), поэтому в одиночку они ничего бы не
доказали и стоят здесь как сторож на это поведение Python. Дело решает
`\\xa0`: его `urlsplit` не трогает, и `"\\xa0/blog/a"` перестаёт быть
абсолютным путём — он достраивается от КАТАЛОГА ленты и уводит запрос в
несуществующий адрес целиком, а не на один символ."""

_by_padding = pytest.mark.parametrize(
    "padding", [p for _, p in _PADDINGS], ids=[name for name, _ in _PADDINGS]
)


@_by_padding
@_by_collector
def test_whitespace_around_the_link_yields_the_same_deduplication_key(
    collect: Callable[[str], CollectionResult], padding: str
) -> None:
    """Ключ дедупликации у адреса в отступах — ТОТ ЖЕ, что у него без них.

    Без обрезки окружающий пробел становится частью пути и уезжает в
    `url_normalized` (`…/a%20`), то есть одна и та же страница получает два
    разных ключа — а с `\\xa0` ключ уходит ещё и не на ту страницу.
    """
    clean = collect(_LINK)
    padded = collect(f"{padding}{_LINK}{padding}")
    assert clean.skipped == {} and padded.skipped == {}
    assert len(clean.entries) == 1 and len(padded.entries) == 1
    assert padded.entries[0].url_normalized == clean.entries[0].url_normalized


@_by_padding
@_by_collector
def test_whitespace_around_the_link_is_trimmed_off_the_request_address_too(
    collect: Callable[[str], CollectionResult], padding: str
) -> None:
    """Обрезка обязана дойти и до `url_raw`, а не только до ключа.

    Запрос уходит ИМЕННО по `url_raw` (`pipeline`: `urljoin(final_url,
    entry.url_raw)`), поэтому край, оставленный в нём, — это 404 на каждом
    обходе. Исход `page_not_found` адрес не закрывает, значит тот же адрес
    качается заново и снова получает 404; правильный адрес не появляется
    никогда, а пропуск не попадает ни в один ключ `SkipReason` — в данных это
    выглядит как «источник отдаёт битые ссылки», то есть НАША поломка разбора
    записывается в деградацию источника, в те самые данные, по которым этап 8
    будет отличать «источник замолчал» от «мы перестали его понимать».

    Присланное источником буквально при этом не теряется: у ленты оно лежит в
    `payload["link"]` — сыром свидетельстве записи.
    """
    clean = collect(_LINK)
    padded = collect(f"{padding}{_LINK}{padding}")
    assert padded.entries[0].url_raw == clean.entries[0].url_raw


@_by_padding
@_by_collector
def test_a_link_of_nothing_but_whitespace_is_no_link_not_the_listing_itself(
    collect: Callable[[str], CollectionResult], padding: str
) -> None:
    """Значение из одних пробелов — «ссылки нет», а не пустой адрес.

    Это та же поломка, которую уже сторожит
    `test_an_entry_with_an_empty_link_href_is_skipped_not_resolved_to_the_feed_itself`,
    только пробельная: `resolve_link(base, " ")` возвращает САМ базовый адрес,
    то есть страницу листинга. Она встаёт в очередь как «статья», качается,
    получает терминальный исход — и после него `_is_settled` закрывает адрес
    листинга НАВСЕГДА, а `upsert` (`on_conflict_do_nothing`) больше не пустит
    его обратно. Пропуск при этом не считается вовсе, то есть потеря ещё и
    беззвучна.
    """
    result = collect(padding)
    assert result.entries == []
    assert result.skipped == {SkipReason.NO_LINK: 1}
