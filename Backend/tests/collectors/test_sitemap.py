"""Карта сайта у предшественника разбиралась регуляркой `<loc>([^<]+)</loc>` с
жёстким срезом [:200], без индексов, без gz и без lastmod — при 3 162 отказах
«не удалось определить дату», хотя lastmod лежал рядом."""

from __future__ import annotations

import gzip
from datetime import UTC, datetime

import pytest

from orion_aggregator.collectors.protocol import CollectionFailed, SkipReason
from orion_aggregator.collectors.sitemap import SitemapCollector
from orion_aggregator.domain.outcomes import Outcome

_BASE = "https://a.example/sitemap.xml"


def test_a_urlset_is_parsed_by_a_real_xml_parser(urlset_bytes: bytes) -> None:
    result = SitemapCollector().collect(urlset_bytes, _BASE, {})
    assert [e.url_normalized for e in result.entries] == [
        "https://a.example/blog/one",
        "https://a.example/blog/two",
    ]


def test_a_loc_split_across_lines_is_read_whole() -> None:
    """Регулярка `<loc>([^<]+)</loc>` ломалась на переносе внутри тега — настоящий
    парсер его не замечает."""
    body = b"<urlset><url><loc>\n  https://a.example/blog/one\n</loc></url></urlset>"
    result = SitemapCollector().collect(body, _BASE, {})
    assert [e.url_normalized for e in result.entries] == ["https://a.example/blog/one"]


def test_lastmod_becomes_the_publication_date(urlset_bytes: bytes) -> None:
    result = SitemapCollector().collect(urlset_bytes, _BASE, {})
    assert result.entries[0].published_at == datetime(2026, 8, 1, 9, 0, tzinfo=UTC)


def test_a_date_only_lastmod_is_read_as_midnight_utc() -> None:
    """`2026-08-01` — «полная дата» W3C Datetime; это интерпретация чужого формата
    по его спецификации, а не молчаливое приведение наивной метки."""
    body = (
        b"<urlset><url><loc>https://a.example/x</loc><lastmod>2026-08-01</lastmod></url></urlset>"
    )
    result = SitemapCollector().collect(body, _BASE, {})
    assert result.entries[0].published_at == datetime(2026, 8, 1, tzinfo=UTC)


def test_a_naive_lastmod_with_a_time_is_not_guessed() -> None:
    """Вторая половина того же правила: «полная дата» читается по спецификации,
    а метка СО ВРЕМЕНЕМ и без зоны — не читается вовсе.

    W3C Datetime требует у формы со временем обязательный TZD, поэтому такая
    метка не «почти правильная», а нарушающая формат: угадав ей зону, мы
    сдвинули бы момент публикации на неизвестную величину и записали бы догадку
    как факт. Без этой половины сторож на дату закрывал бы только тот случай,
    где угадывать нечего."""
    body = (
        b"<urlset><url><loc>https://a.example/x</loc>"
        b"<lastmod>2026-08-01T12:00:00</lastmod></url></urlset>"
    )
    result = SitemapCollector().collect(body, _BASE, {})
    assert result.entries[0].published_at is None
    assert result.entries[0].payload["lastmod_raw"] == "2026-08-01T12:00:00"
    assert result.skipped == {SkipReason.DATE_NOT_PARSED: 1}


def test_an_unreadable_lastmod_leaves_the_date_empty_and_keeps_the_raw_value() -> None:
    # `.encode()`, а не литерал `b"…"`: байтовый литерал с кириллицей —
    # SyntaxError («bytes can only contain ASCII literal characters»), и файл
    # тестов не собрался бы вовсе.
    body = "<urlset><url><loc>https://a.example/x</loc><lastmod>вчера</lastmod></url></urlset>".encode()
    entry = SitemapCollector().collect(body, _BASE, {}).entries[0]
    assert entry.published_at is None
    assert entry.payload["lastmod_raw"] == "вчера"


def test_a_sitemap_index_yields_pointers_not_articles(index_bytes: bytes) -> None:
    """Рекурсии в сборщике нет вовсе: вложенная карта становится задачей очереди."""
    result = SitemapCollector().collect(index_bytes, _BASE, {})
    assert [e.payload["kind"] for e in result.entries] == ["sitemap", "sitemap"]


def test_a_urlset_entry_is_marked_as_a_url(urlset_bytes: bytes) -> None:
    result = SitemapCollector().collect(urlset_bytes, _BASE, {})
    assert {e.payload["kind"] for e in result.entries} == {"url"}


def test_a_gzipped_sitemap_is_decompressed(urlset_bytes: bytes) -> None:
    """`.xml.gz` приходит телом типа application/gzip — httpx распаковывает только
    транспортное Content-Encoding. Сжатие узнаётся по магии, а не по адресу."""
    result = SitemapCollector().collect(gzip.compress(urlset_bytes), _BASE, {})
    assert len(result.entries) == 2


def test_a_gzip_bomb_is_refused_by_the_decompression_cap() -> None:
    bomb = gzip.compress(b"\0" * (64 * 1024 * 1024))
    with pytest.raises(CollectionFailed) as excinfo:
        SitemapCollector().collect(bomb, _BASE, {})
    assert excinfo.value.outcome is Outcome.RESPONSE_TOO_LARGE


_SHALLOW_LAUGHS = b"""<?xml version="1.0"?>
<!DOCTYPE urlset [
  <!ENTITY lol "lol">
  <!ENTITY lol1 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">
  <!ENTITY lol2 "&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;&lol1;">
]>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>&lol2;</loc></url>
</urlset>
"""
"""Та же бомба, но ПОЛОГАЯ: коэффициент размножения ниже встроенного порога
libxml2, поэтому документ разбирается, и работу делает уже наш собственный флаг
`resolve_entities=False`. Без этой половины сцена проверяла бы только чужую
защиту (см. соседний тест), а свою — ни разу."""


def test_billion_laughs_does_not_expand() -> None:
    """resolve_entities=False. Тест обязан завершиться, а не съесть память."""
    result = SitemapCollector().collect(_SHALLOW_LAUGHS, _BASE, {})
    assert result.entries == []


def test_a_steep_billion_laughs_is_a_named_refusal(billion_laughs_bytes: bytes) -> None:
    """Девять уровней по десять ссылок libxml2 отвергает сам — своим порогом
    размножения сущностей, ДО того как до тела доберётся наш разбор.

    Записано отказом, а не пустым разбором, и это решение: «карта не
    разобралась» и «в карте нет адресов» — разные состояния источника, а
    выглядели бы одинаково. Проверяется здесь именно потому, что поведение
    чужой библиотеки менялось: на этой сцене видно, если следующая её версия
    начнёт такие тела молча пропускать."""
    with pytest.raises(CollectionFailed) as excinfo:
        SitemapCollector().collect(billion_laughs_bytes, _BASE, {})
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_an_external_entity_is_not_resolved(external_entity_bytes: bytes) -> None:
    """XXE: `<!ENTITY xxe SYSTEM "file:///etc/passwd">` не должен попасть в адрес.

    Фикстура содержит ДВА `<url>`: один с подстановкой сущности, другой
    обычный. Контрольный нужен потому, что `all(...)` по пустому списку
    истинно: сборщик, вернувший ноль записей по любой посторонней причине,
    прошёл бы проверку «утечки нет», ничего не доказав. Утечка ищется по всей
    записи, а не только по `url_raw`: подставленное содержимое файла с тем же
    успехом могло бы осесть в заголовке или в `payload`."""
    result = SitemapCollector().collect(external_entity_bytes, _BASE, {})
    assert [e.url_normalized for e in result.entries] == ["https://a.example/control"]
    assert "root:" not in repr(result)


def test_relative_locations_resolve_against_the_final_url() -> None:
    """Урок §3.5: достройка от адреса конфигурации теряла поддомен."""
    body = b"<urlset><url><loc>/blog/one</loc></url></urlset>"
    result = SitemapCollector().collect(body, "https://research.a.example/sitemap.xml", {})
    assert result.entries[0].url_normalized == "https://research.a.example/blog/one"


def test_a_namespaced_sitemap_is_parsed_like_a_bare_one(
    urlset_bytes: bytes, bare_urlset_bytes: bytes
) -> None:
    """Пространство имён sitemaps.org объявлено не у всех; разбор не должен
    зависеть от того, объявил ли его генератор."""
    assert SitemapCollector().collect(urlset_bytes, _BASE, {}).entries[0].url_normalized == (
        SitemapCollector().collect(bare_urlset_bytes, _BASE, {}).entries[0].url_normalized
    )


def test_a_body_that_is_not_a_sitemap_is_a_named_refusal() -> None:
    with pytest.raises(CollectionFailed) as excinfo:
        SitemapCollector().collect(b"<html><body>hi</body></html>", _BASE, {})
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_a_body_that_is_not_xml_at_all_is_a_named_refusal() -> None:
    """Вторая половина: у «не карта сайта» два вида — разобравшийся XML с чужим
    корнем (выше) и тело, которое XML не является вовсе. Первый закрывается
    проверкой корня, второй — перехватом ошибки разбора, и это два разных
    места в коде: сторож на одно из них зелен и при снятом втором."""
    with pytest.raises(CollectionFailed) as excinfo:
        SitemapCollector().collect(b"<<< not xml at all", _BASE, {})
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_a_location_that_does_not_normalize_is_counted_by_its_own_reason() -> None:
    """У годной записи здесь `lastmod` ЕСТЬ, и это не украшение фикстуры:
    словарь причин сверяется целиком, а запись без даты добавила бы в него
    `no_date` — то есть тест про ссылку падал бы из-за даты и его пришлось бы
    «чинить», ослабляя сверку до одного ключа."""
    body = (
        b"<urlset><url><loc>mailto:a@b.c</loc></url>"
        b"<url><loc>https://a.example/x</loc><lastmod>2026-08-01</lastmod></url></urlset>"
    )
    result = SitemapCollector().collect(body, _BASE, {})
    assert len(result.entries) == 1
    assert result.skipped == {SkipReason.LINK_NOT_NORMALIZED: 1}


def test_a_missing_lastmod_and_an_unreadable_one_are_counted_apart() -> None:
    """Их слияние и дало предшественнику 3 162 отказа «не удалось определить
    дату» под одной фразой: «дат не публикуют» — свойство источника, «дата
    лежит и мы её не поняли» — наша поломка разбора."""
    body = (
        "<urlset>"
        "<url><loc>https://a.example/a</loc></url>"
        "<url><loc>https://a.example/b</loc><lastmod>вчера</lastmod></url>"
        "</urlset>"
    ).encode()
    result = SitemapCollector().collect(body, _BASE, {})
    assert len(result.entries) == 2  # запись по дате НЕ отбрасывается
    assert result.skipped == {SkipReason.NO_DATE: 1, SkipReason.DATE_NOT_PARSED: 1}


def test_reasons_with_a_zero_count_are_not_written_down(urlset_bytes: bytes) -> None:
    """`{}` значит «пропусков не было», а не «мы не считали»; нули в словаре
    сделали бы эти два состояния неразличимыми в метриках."""
    result = SitemapCollector().collect(urlset_bytes, _BASE, {})
    assert 0 not in result.skipped.values()
