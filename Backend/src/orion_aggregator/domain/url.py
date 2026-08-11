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

Известные ограничения (сверка §3.7, ревью правки; сознательно оставлены как
есть — риска для дедупликации не несут):

- **Асимметрия канонической формы.** В пути не-ASCII раскрывается в
  литеральные символы (``/статья``), в query — остаётся процентной формой
  (``?q=%D0%B0``, так кодирует ``urlencode``). Обе стороны по отдельности
  идемпотентны, дедупликация не страдает — но при следующей сверке это не
  новый дефект, а известный факт.
- **``%2E%2E`` в пути схлопывается как ``..``.** ``%2E`` — unreserved
  (RFC 3986), раскрывается в "." так же, как любой другой unreserved-байт, а
  дальше точечные сегменты снимает ``posixpath.normpath`` — это соответствует
  RFC и не открывает обхода: итоговое ``value`` больше не адрес запроса
  (запрос уходит на ``url_raw``), а только ключ дедупликации.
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
# Прогон подряд идущих %XX — многобайтовая UTF-8-последовательность кодируется
# именно так (каждый байт своей триадой без разделителей между ними).
_PERCENT_RUN = re.compile(r"(?:%[0-9A-Fa-f]{2})+")
_HEX_BYTE = re.compile(r"%([0-9A-Fa-f]{2})")
_REPEATED_SLASHES = re.compile(r"/{2,}")


@dataclass(frozen=True)
class NormalizedUrl:
    """Канонический адрес: то, что реально сравнивается при дедупликации."""

    value: str
    host: str
    scheme: str
    original: str


def _decode_unreserved(path: str) -> str:
    """Раскодирует %XX-последовательности двух видов:

    1. Байт — unreserved-символ (RFC 3986: ALPHA / DIGIT / "-" / "." / "_" /
       "~") — раскрывается всегда, как и раньше.
    2. Максимальный прогон байт со старшим битом (0x80-0xFF), если он в
       совокупности образует валидную UTF-8-последовательность непроблемных
       (печатных) символов, — раскрывается в эти символы. Направление выбрано
       намеренно раскрывающим (а не кодирующим): так процентная и буквенная
       форма одного и того же кириллического адреса схлопываются в буквенную,
       которая уже используется как каноническая для unreserved ASCII-набора
       (см. пункт 1) — обе формы приводятся к одному стилю.

    Зарезервированные символы (в т.ч. "/", "?", "#", "&", "=" — их коды все
    ASCII, младше 0x80) в это раскрытие никогда не попадают, потому что
    рассматриваются побайтово, а не в составе прогона: раскрытие меняло бы
    смысл адреса. Невалидная UTF-8-последовательность (в т.ч. оборванная,
    например прогон с валидным префиксом и мусорным хвостом) оставляется как
    есть — decode здесь никогда не бросает наружу исключение.

    Во всех случаях, где раскрытие не происходит, шестнадцатеричные цифры
    приводятся к верхнему регистру — так того требует каноническая форма RFC
    3986.

    Известное ограничение: проверка ``isprintable()`` — на весь прогон
    целиком, не посимвольно. Один непечатный символ (NBSP, ZWSP,
    bidi-управляющий и т.п.) внутри декодированного блока оставляет
    закодированным весь блок, а не только этот символ — например,
    ``/%D0%B0%C2%A0%D0%B1`` (буква, NBSP, буква) целиком остаётся в
    процентной форме, хотя буквы сами по себе раскрывались бы. Случай редкий,
    посимвольная логика заметно сложнее, а последствие — не два разных ключа
    на одну страницу (как в исходном дефекте), а лишь то, что часть валидных
    непроблемных символов в редком смешанном прогоне не раскрывается. Оставлено
    как есть."""

    def _replace_run(match: re.Match[str]) -> str:
        byte_hexes = _HEX_BYTE.findall(match.group(0))
        out: list[str] = []
        index = 0
        total = len(byte_hexes)
        while index < total:
            value = int(byte_hexes[index], 16)
            if value < 0x80:
                char = chr(value)
                out.append(char if char in _UNRESERVED else f"%{byte_hexes[index].upper()}")
                index += 1
                continue
            end = index
            while end < total and int(byte_hexes[end], 16) >= 0x80:
                end += 1
            chunk = bytes(int(h, 16) for h in byte_hexes[index:end])
            try:
                decoded: str | None = chunk.decode("utf-8")
            except UnicodeDecodeError:
                decoded = None
            if decoded is not None and decoded.isprintable():
                out.append(decoded)
            else:
                out.extend(f"%{h.upper()}" for h in byte_hexes[index:end])
            index = end
        return "".join(out)

    return _PERCENT_RUN.sub(_replace_run, path)


def _normalize_host(hostname: str) -> str | None:
    host = hostname.lower()
    # "www." снимаем, только если в остатке есть точка — то есть остаток сам
    # похож на доменное имя (например, "www.example.com" -> "example.com").
    # Без этой проверки "www.com" (существующий, разрешимый домен) портится
    # до "com" — снимается не поддомен, а часть имени самого домена.
    #
    # Снимаем в цикле, а не один раз: "www.www.example.com" при снятии
    # только одного уровня схлопывается в "www.example.com", а повторная
    # нормализация (значение используется как ключ дедупликации) схлопывает
    # его ещё раз — в "example.com". Два ключа на одну страницу, та же
    # проблема, ради которой всё это писалось. Цикл снимает все ведущие
    # "www." подряд, проверяя условие про точку на каждом шаге.
    #
    # Пустой остаток (например, весь хост — буквально "www.") не может
    # пройти проверку "есть точка" и раньше не отфильтровывался бы отдельно,
    # поэтому отбраковываем его явно: "www." — не адрес, а мусор, и он обязан
    # остаться отклонённым, как отклонялся до появления условия про точку.
    while host.startswith("www."):
        remainder = host[len("www.") :]
        if not remainder:
            return None
        if "." not in remainder:
            break
        host = remainder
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
    #
    # Повторяющиеся слэши схлопываем ДО posixpath.normpath: normpath — это
    # POSIX-нормализация, а POSIX намеренно сохраняет ведущий "//" (это
    # зарезервированный особый случай, реализация вправе трактовать его
    # по-своему) — "//a" так и остаётся "//a", не схлопываясь с "/a". Наш
    # путь — не файловая система, а компонент URL, где "//" и "/" всегда один
    # и тот же адрес, поэтому схлопываем сами перед вызовом normpath.
    collapsed = _REPEATED_SLASHES.sub("/", _decode_unreserved(path))
    return posixpath.normpath(collapsed)


def _is_tracking_param(name: str) -> bool:
    lowered = name.lower()
    if lowered in TRACKING_PARAMS:
        return True
    return any(lowered.startswith(prefix) for prefix in TRACKING_PARAM_PREFIXES)


def _normalize_query(query: str) -> str:
    pairs = parse_qsl(query, keep_blank_values=True)
    kept = [(name, value) for name, value in pairs if not _is_tracking_param(name)]
    kept.sort()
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

    # Порт отбрасываем, если он дефолтный для схемы, с которой пришёл запрос,
    # ИЛИ для итоговой схемы (всегда https). Одного только сравнения с https
    # (443) недостаточно: "http://example.com:80/a" не был бы схлопнут с
    # "https://example.com/a", хотя ровно это гарантирует тест на дефолтные
    # порты. Одного только сравнения со схемой запроса тоже недостаточно:
    # "http://example.com:443/a" (порт не дефолтный для http) сохранил бы
    # ":443", а его же повторная нормализация (схема в строке уже https)
    # отбросила бы порт как дефолтный для https — результат отличался бы
    # от результата первого прохода, что ломает идемпотентность (значение
    # используется как ключ дедупликации, повторная нормализация которого
    # обязана давать то же самое значение). Проверка "или" даёт устойчивую
    # точку: после первого прохода схема в строке уже https, и оба условия
    # совпадают, поэтому дальнейшие проходы ничего не меняют.
    is_default_port = (
        port is None or port == _DEFAULT_PORTS[scheme] or port == _DEFAULT_PORTS["https"]
    )
    # IPv6-литерал содержит ":" — в netloc его нужно обрамлять скобками,
    # иначе результат не распарсится обратно (потерян источник §3.5 — тот
    # же класс проблемы, что и с относительными ссылками: сгенерировали
    # адрес, по которому нельзя вернуться). В host скобки не нужны — это
    # поле используется как ключ хоста (например, для rate limiting), а не
    # как часть URL.
    bracketed_host = f"[{host}]" if ":" in host else host
    netloc = bracketed_host if is_default_port else f"{bracketed_host}:{port}"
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
