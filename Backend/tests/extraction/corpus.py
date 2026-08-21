"""Доступ к телам канонического корпуса, положенным в фикстуры.

Тела взяты из тома `orion4_blobs` (прогон-4 — приёмочный корпус этапа 2 с
19.08.2026, 13 325 принятых публикаций, база `orion_acceptance_4` на порту
55436) и скопированы ПОБАЙТОВО, без перепаковки: в томе они лежат как
`<sha[0:2]>/<sha[2:4]>/<sha>.gz`, здесь — как `<кличка>-<sha[:12]>.html.gz`.
Полный sha256, адрес, источник и момент загрузки тела лежат рядом, в
`тела.json`, — по ним фикстура находится в корпусе одним запросом, названным
в том же файле.

Момент загрузки нужен не для украшения: проверка «дата в будущем» §4.1
сравнивается ИМЕННО с ним, а не с календарной полуночью, и без настоящего
`fetch.fetched_at` сцена мерила бы не то правило (на прогоне-4 граница по
моменту загрузки даёт 7 отказов, по полуночи дня замера — 142; §10.3)."""

from __future__ import annotations

import gzip
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Final

FIXTURES_DIR: Final[Path] = Path(__file__).resolve().parent.parent / "fixtures" / "extraction"
MANIFEST_PATH: Final[Path] = FIXTURES_DIR / "тела.json"

_MANIFEST: Final[dict[str, Any]] = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
_BODIES: Final[dict[str, dict[str, Any]]] = _MANIFEST["тела"]


def entry(slug: str) -> dict[str, Any]:
    """Запись манифеста целиком — для сцен, которым нужен не только текст."""
    return _BODIES[slug]


def body(slug: str) -> bytes:
    """Тело как байты, ровно как оно пришло по сети.

    Именно байты, а не строка: кодировку страницы объявляет она сама
    (`biz.cnews.ru` — не UTF-8), и раскодировать её обязан разбиратель дерева,
    а не фикстура."""
    path = FIXTURES_DIR / _BODIES[slug]["файл"]
    return gzip.decompress(path.read_bytes())


def fetched_at(slug: str) -> datetime:
    """Момент загрузки тела из `fetch.fetched_at` прогона-4."""
    return datetime.fromisoformat(_BODIES[slug]["загружено"])


def sha256(slug: str) -> str:
    """Полный sha256 тела — адрес файла в томе `orion4_blobs`."""
    value: str = _BODIES[slug]["sha256"]
    return value


def url(slug: str) -> str:
    """Адрес публикации в корпусе."""
    value: str = _BODIES[slug]["url"]
    return value


def slugs() -> tuple[str, ...]:
    """Все клички фикстур — для сторожа целостности."""
    return tuple(sorted(_BODIES))


PUBLICATIONS_MANIFEST_PATH: Final[Path] = FIXTURES_DIR / "публикации.json"

_PUBLICATIONS_MANIFEST: Final[dict[str, Any]] = json.loads(
    PUBLICATIONS_MANIFEST_PATH.read_text(encoding="utf-8")
)


def publications_manifest() -> dict[str, Any]:
    """Паспорт перечня публикаций: корпус, дамп, запрос, счётчики, граница
    замера. Числа сцен об отборе ссылаются сюда, а не переписывают их руками."""
    return _PUBLICATIONS_MANIFEST


def publications_bytes() -> bytes:
    """Распакованный перечень как байты — для сторожа целостности фикстуры."""
    path = FIXTURES_DIR / _PUBLICATIONS_MANIFEST["файл"]
    return gzip.decompress(path.read_bytes())


def publications() -> tuple[tuple[str, str, str], ...]:
    """Все принятые публикации канонического корпуса тройками
    `(источник, адрес, sha256 тела)` — вход отбора пилотной выборки.

    Перечень лежит в фикстурах, а не берётся из базы, НАМЕРЕННО: отбор обязан
    проверяться сюитой на любой машине, а база прогона-4 живёт в контейнере,
    которого на чужом клоне нет. Тот же перечень есть в дампе корпуса, но
    достать его оттуда без работающего PostgreSQL нельзя."""
    rows: list[tuple[str, str, str]] = []
    for line in publications_bytes().decode("utf-8").splitlines():
        if not line:
            continue
        source, url_normalized, content_sha256 = line.split("\t")
        rows.append((source, url_normalized, content_sha256))
    return tuple(rows)


PUBLICATIONS_PATH: Final[Path] = FIXTURES_DIR / _PUBLICATIONS_MANIFEST["файл"]
"""Файл перечня целиком — для сцен, которые кормят корпусом сам инструмент."""
