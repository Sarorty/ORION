"""Юнит-тесты `collect_feed` — чистая функция без сети и без БД."""

from __future__ import annotations

from datetime import UTC, datetime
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


_ATOM_UPDATED_ONLY_FEED = b"""<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Releases</title>
  <id>tag:github.com,2008:https://github.com/o/r/releases</id>
  <updated>2026-05-10T12:00:00Z</updated>
  <entry>
    <title>v1.2.3</title>
    <link href="https://github.com/o/r/releases/tag/v1.2.3" rel="alternate"/>
    <id>tag:github.com,2008:Repository/1/v1.2.3</id>
    <updated>2026-05-10T12:00:00Z</updated>
  </entry>
</feed>
"""
"""В Atom обязателен `<updated>`, а `<published>` необязателен — так устроены,
например, ленты релизов GitHub, откуда и снята форма этой фикстуры."""

_BOTH_DATES_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Обе метки</title>
  <id>https://a.example/feed/</id>
  <updated>2026-05-10T12:00:00Z</updated>
  <entry>
    <title>Статья, отредактированная позже публикации</title>
    <link href="https://a.example/blog/edited/" rel="alternate"/>
    <id>tag:a.example,2026:edited</id>
    <published>2026-05-01T08:00:00Z</published>
    <updated>2026-05-10T12:00:00Z</updated>
  </entry>
</feed>
""".encode()

_RSS_PUBDATE_ONLY_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>RSS без updated</title>
    <link>https://a.example/</link>
    <description>лента</description>
    <item>
      <title>Запись RSS</title>
      <link>https://a.example/blog/rss-entry/</link>
      <pubDate>Sat, 10 May 2026 12:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>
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


def test_atom_entry_with_only_updated_keeps_its_date() -> None:
    """Аудит этапа 0, находка 4.6: читался только `published_parsed`.
    feedparser подставляет его вместо отсутствующего `updated_parsed`, но НЕ
    наоборот, — а в Atom обязателен как раз `<updated>`, и запись такой ленты
    молча теряла дату (`published_at is None`) при том, что дата в ленте
    есть."""
    result = collect_feed(_ATOM_UPDATED_ONLY_FEED, "https://github.com/o/r/releases.atom")
    assert len(result.entries) == 1
    entry = result.entries[0]
    assert entry.published_at is not None
    assert entry.published_at == datetime(2026, 5, 10, 12, 0, tzinfo=UTC)


def test_published_wins_over_updated_when_the_entry_carries_both() -> None:
    """Порядок предпочтения, а не «любая из двух меток»: `<updated>` — это
    момент ПРАВКИ. Взяв его при наличии `<published>`, мы сообщили бы более
    поздним этапам, что статья вышла в день последней опечатки."""
    result = collect_feed(_BOTH_DATES_FEED, "https://a.example/feed/")
    assert result.entries[0].published_at == datetime(2026, 5, 1, 8, 0, tzinfo=UTC)


def test_rss_entry_with_only_pubdate_keeps_its_date() -> None:
    """Обратная сторона той же правки: RSS 2.0 знает только `<pubDate>` и
    `<updated>` не несёт вовсе — ветка `updated_parsed` не должна была
    отобрать дату у того, у кого она и раньше читалась."""
    result = collect_feed(_RSS_PUBDATE_ONLY_FEED, "https://a.example/feed/")
    assert result.entries[0].published_at == datetime(2026, 5, 10, 12, 0, tzinfo=UTC)


def test_entries_whose_link_does_not_normalize_are_skipped_and_counted() -> None:
    """Решение 4 задачи: вызывающий код узнаёт число пропущенных записей,
    чтобы зажурналировать их, а не потерять молча."""
    result = collect_feed(_BROKEN_LINK_FEED, "https://a.example/feed/")
    assert result.skipped == 2  # без ссылки вовсе + неподдерживаемая схема (ftp)
    assert len(result.entries) == 1
    assert result.entries[0].url_normalized == "https://a.example/blog/valid"
