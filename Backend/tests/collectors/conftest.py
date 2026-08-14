"""Тела и правила разбора для сборщиков: ни сети, ни базы в этом пакете нет.

Фикстуры-файлы лежат рядом с остальными телами ответов
(`tests/fixtures/http/`), а не строками в этом модуле, ровно по той причине,
по которой там лежит лента: карта сайта и ответ программного интерфейса —
ЧУЖОЙ формат, и держать его образец файлом честнее, чем экранированной
строкой, которую правит автор теста заодно с кодом.

`minimal_body_for`/`minimal_rules_for` — минимальное РАБОЧЕЕ тело и
минимальные РАБОЧИЕ правила на каждый тип источника. Именно рабочие, а не
пустые: пустой словарь правил для программного интерфейса — это законный
отказ («правил для типа нет вовсе»), и контрактный тест на нём падал бы
исключением, не дойдя ни до одного утверждения (см. его докстринг).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

from orion_aggregator.domain.source_state import SourceType

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"


def _fixture(name: str) -> bytes:
    return (_FIXTURES_DIR / name).read_bytes()


_MINIMAL_FEED = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Минимальная лента</title>
  <id>https://a.example/feed/</id>
  <updated>2026-08-01T12:00:00Z</updated>
  <entry>
    <title>Единственная запись</title>
    <link href="https://a.example/blog/only/" rel="alternate"/>
    <id>tag:a.example,2026:only</id>
    <published>2026-08-01T09:00:00Z</published>
  </entry>
</feed>
""".encode()

_MINIMAL_SITEMAP = (
    b'<?xml version="1.0" encoding="UTF-8"?>'
    b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
    b"<url><loc>https://a.example/blog/only</loc>"
    b"<lastmod>2026-08-01T09:00:00Z</lastmod></url>"
    b"</urlset>"
)

_MINIMAL_API = json.dumps(
    [{"url": "https://a.example/blog/only/", "title": "Единственная запись"}]
).encode()

_MINIMAL_BODIES: Mapping[SourceType, bytes] = {
    SourceType.FEED: _MINIMAL_FEED,
    SourceType.SITEMAP: _MINIMAL_SITEMAP,
    SourceType.API: _MINIMAL_API,
}

_MINIMAL_RULES: Mapping[SourceType, dict[str, Any]] = {
    # У ленты формат задан стандартом, у карты сайта — протоколом sitemaps.org:
    # правил, специфичных для источника, у них нет вовсе, и пустой словарь для
    # них — не «правил не завели», а «их и не бывает».
    SourceType.FEED: {},
    SourceType.SITEMAP: {},
    # Обязательный ключ у программного интерфейса ровно один — путь к адресу.
    SourceType.API: {"api": {"url": "url"}},
}


@pytest.fixture
def minimal_body_for() -> Callable[[SourceType], bytes]:
    """Минимальное тело, которое сборщик этого типа обязан разобрать без
    отказа. Тип без реализации — `KeyError`: молчаливое «ну и ладно» здесь
    означало бы контрактный тест, зеленеющий на несуществующем сборщике."""
    return lambda source_type: _MINIMAL_BODIES[source_type]


@pytest.fixture
def minimal_rules_for() -> Callable[[SourceType], dict[str, Any]]:
    """Минимальные РАБОЧИЕ правила для этого типа источника. Копия, а не общий
    объект: тест, дописавший ключ в правила, не должен менять их соседям."""
    return lambda source_type: json.loads(json.dumps(_MINIMAL_RULES[source_type]))


@pytest.fixture
def feed_bytes() -> bytes:
    return _fixture("unit42_feed.xml")


@pytest.fixture
def urlset_bytes() -> bytes:
    return _fixture("sitemap_urlset.xml")


@pytest.fixture
def bare_urlset_bytes() -> bytes:
    """Та же карта, но БЕЗ объявленного пространства имён sitemaps.org.

    Существует отдельной фикстурой, а не вариацией внутри одного теста:
    пространство имён объявляют не все генераторы, и разбор, умеющий только
    объявленное, теряет источник целиком — молча и без единой записи в
    журнале."""
    return (
        b"<urlset>"
        b"<url><loc>https://a.example/blog/one</loc>"
        b"<lastmod>2026-08-01T09:00:00Z</lastmod></url>"
        b"<url><loc>https://a.example/blog/two</loc></url>"
        b"</urlset>"
    )


@pytest.fixture
def index_bytes() -> bytes:
    return _fixture("sitemap_index.xml")


@pytest.fixture
def billion_laughs_bytes() -> bytes:
    return _fixture("sitemap_billion_laughs.xml")


@pytest.fixture
def external_entity_bytes() -> bytes:
    return _fixture("sitemap_external_entity.xml")


@pytest.fixture
def api_bytes() -> bytes:
    return _fixture("api_articles.json")
