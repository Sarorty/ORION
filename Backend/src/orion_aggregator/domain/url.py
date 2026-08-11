"""Нормализация адреса источника и достройка относительных ссылок.

Урок предшественника (§3.6): дедупликация сравнивала "сырые" строки URL — из
семи вариантов одного и того же адреса дублем опознавался только исходный.
Все прочие варианты становились повторной загрузкой уже известной страницы.
``normalize_url`` приводит адрес к каноническому виду, чтобы такие варианты
схлопывались в одну запись.

Урок предшественника (§3.5): источник был потерян целиком, потому что
относительные ссылки со страницы достраивались от ИСХОДНОГО адреса, а не от
адреса, на который в итоге привёл редирект, — из-за чего терялся поддомен и
все ссылки превращались в 404. ``resolve_link`` принимает именно финальный
адрес (после редиректов) в качестве базы.
"""

import posixpath
import re
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

TRACKING_PARAM_PREFIXES: frozenset[str] = frozenset({"utm_", "mc_", "pk_", "stm_"})
TRACKING_PARAMS: frozenset[str] = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "yclid",
        "msclkid",
        "igshid",
        "_openstat",
        "ref",
        "ref_src",
        "spm",
    }
)

_DEFAULT_PORTS: dict[str, int] = {"http": 80, "https": 443}

_UNRESERVED = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
_PERCENT_ENCODED = re.compile(r"%[0-9A-Fa-f]{2}")


@dataclass(frozen=True)
class NormalizedUrl:
    """Канонический адрес: то, что реально сравнивается при дедупликации."""

    value: str
    host: str
    scheme: str
    original: str


def _decode_unreserved(path: str) -> str:
    """Раскодирует %XX-последовательности, если байт — unreserved-символ
    (RFC 3986: ALPHA / DIGIT / "-" / "." / "_" / "~"). Прочие последовательности
    (в т.ч. кодирующие "/", которые меняют границы сегментов пути) не трогаем —
    только приводим шестнадцатеричные цифры к верхнему регистру, как того
    требует каноническая форма из того же RFC."""

    def _replace(match: re.Match[str]) -> str:
        char = chr(int(match.group(0)[1:], 16))
        return char if char in _UNRESERVED else match.group(0).upper()

    return _PERCENT_ENCODED.sub(_replace, path)


def _normalize_host(hostname: str) -> str | None:
    host = hostname.lower().removeprefix("www.")
    if not host:
        return None
    if host.isascii():
        return host
    try:
        return host.encode("idna").decode("ascii")
    except UnicodeError:
        return None


def _normalize_path(path: str) -> str:
    if not path:
        return "/"
    # Путь регистрозависим (RFC 3986) — сохраняем регистр как есть.
    # Приведение к нижнему регистру склеило бы разные страницы (см. тест
    # test_path_case_is_preserved). Здесь снимаем только точечные сегменты
    # и завершающий "/" (кроме корня).
    return posixpath.normpath(_decode_unreserved(path))


def _is_tracking_param(name: str) -> bool:
    lowered = name.lower()
    if lowered in TRACKING_PARAMS:
        return True
    return any(lowered.startswith(prefix) for prefix in TRACKING_PARAM_PREFIXES)


def _normalize_query(query: str) -> str:
    pairs = parse_qsl(query, keep_blank_values=True)
    kept = [(name, value) for name, value in pairs if not _is_tracking_param(name)]
    kept.sort(key=lambda pair: (pair[0], pair[1]))
    return urlencode(kept)


def normalize_url(raw: str) -> NormalizedUrl | None:
    """Приводит адрес к каноническому виду или возвращает None.

    Никогда не бросает исключение: функция вызывается для каждой ссылки,
    собранной со страницы листинга, и падение здесь оборвало бы обработку
    всей страницы из-за одной кривой ссылки.
    """
    try:
        parts = urlsplit(raw)
    except ValueError:
        return None

    scheme = parts.scheme.lower()
    if scheme not in ("http", "https"):
        return None

    try:
        hostname = parts.hostname
        port = parts.port
    except ValueError:
        return None

    if not hostname:
        return None

    host = _normalize_host(hostname)
    if host is None:
        return None

    netloc = host if port is None or port == _DEFAULT_PORTS[scheme] else f"{host}:{port}"
    path = _normalize_path(parts.path)
    query = _normalize_query(parts.query)

    value = urlunsplit(("https", netloc, path, query, ""))
    return NormalizedUrl(value=value, host=host, scheme="https", original=raw)


def resolve_link(base_final_url: str, href: str) -> str | None:
    """Достраивает href от base_final_url — ФИНАЛЬНОГО адреса источника
    (после редиректов), а не исходного, которым он был сконфигурирован."""
    try:
        joined = urljoin(base_final_url, href)
    except ValueError:
        return None
    normalized = normalize_url(joined)
    return normalized.value if normalized is not None else None
