"""Юнит-тесты `collect_feed` — чистая функция без сети и без БД."""

from __future__ import annotations

from datetime import UTC
from pathlib import Path

from orion_aggregator.collectors.feed import collect_feed

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"

_RELATIVE_LINKS_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Лента с относительными ссылками</title>
  <id>https://a.example/feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Относительная ссылка</title>
    <link href="/blog/relative-entry/" rel="alternate"/>
    <id>tag:a.example,2026:relative-entry</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
</feed>
""".encode()

_BROKEN_LINK_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Лента с битой ссылкой</title>
  <id>https://a.example/feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Без ссылки вовсе</title>
    <id>tag:a.example,2026:no-link</id>
  </entry>
  <entry>
    <title>Неподдерживаемая схема</title>
    <link href="ftp://a.example/file.bin" rel="alternate"/>
    <id>tag:a.example,2026:ftp-link</id>
  </entry>
  <entry>
    <title>Годная ссылка</title>
    <link href="https://a.example/blog/valid/" rel="alternate"/>
    <id>tag:a.example,2026:valid</id>
  </entry>
</feed>
""".encode()


def test_three_entries_are_parsed_with_links_resolved_against_the_same_host() -> None:
    content = (_FIXTURES_DIR / "unit42_feed.xml").read_bytes()
    result = collect_feed(content, "https://a.example/feed/")
    assert result.skipped == 0
    # normalize_url снимает завершающий "/" (см. domain/url.py,
    # _normalize_path) — url_normalized НЕ совпадает с исходной ссылкой
    # из ленты побайтово, это ожидаемо и проверяется отдельно в domain/url.
    assert [e.url_normalized for e in result.entries] == [
        "https://a.example/blog/campaign-one",
        "https://a.example/blog/campaign-two",
        "https://a.example/blog/campaign-three",
    ]
    assert all(e.title for e in result.entries)


def test_published_at_is_timezone_aware_utc() -> None:
    content = (_FIXTURES_DIR / "unit42_feed.xml").read_bytes()
    result = collect_feed(content, "https://a.example/feed/")
    for entry in result.entries:
        assert entry.published_at is not None
        assert entry.published_at.tzinfo is not None
        assert entry.published_at.utcoffset() == UTC.utcoffset(None)


def test_a_relative_link_is_resolved_against_the_final_url_not_the_feed_id() -> None:
    """Урок предшественника (`domain/url.py`, §3.5): относительные ссылки
    достраиваются от ФИНАЛЬНОГО адреса загрузки, а не от адреса, которым
    лента сконфигурирована. Здесь финальный адрес (после гипотетического
    редиректа на поддомен) явно ДРУГОЙ, чем `<id>` внутри самой ленты —
    и именно он обязан победить."""
    result = collect_feed(_RELATIVE_LINKS_FEED, "https://redirected.a.example/feed/")
    assert result.skipped == 0
    assert len(result.entries) == 1
    assert result.entries[0].url_normalized == "https://redirected.a.example/blog/relative-entry"


def test_entries_whose_link_does_not_normalize_are_skipped_and_counted() -> None:
    """Решение 4 задачи: вызывающий код узнаёт число пропущенных записей,
    чтобы зажурналировать их, а не потерять молча."""
    result = collect_feed(_BROKEN_LINK_FEED, "https://a.example/feed/")
    assert result.skipped == 2  # без ссылки вовсе + неподдерживаемая схема (ftp)
    assert len(result.entries) == 1
    assert result.entries[0].url_normalized == "https://a.example/blog/valid"
