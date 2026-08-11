"""Приёмка тела ответа ПО СОДЕРЖАНИЮ, а не по факту записи файла на диск.

Урок предшественника (Task 9 brief, §Context): в контролируемом прогоне два
архива из одиннадцати «успешных» загрузок на деле оказались страницами
«не найдено», сохранёнными как успех, — приёмка проверяла только то, что
файл записался, ни разу не заглянув внутрь него. `classify_body` — чистая
функция без сети и без побочных эффектов именно для того, чтобы эти
эвристики можно было проверить юнит-тестами без единого HTTP-запроса и без
подмены `Downloader`.
"""

from __future__ import annotations

from collections.abc import Mapping

import lxml.etree
import lxml.html

from orion_aggregator.domain.outcomes import Outcome

_HTML_CONTENT_TYPES: tuple[str, ...] = ("text/html", "application/xhtml+xml")
"""Типы содержимого, в которых имеет смысл искать <title>/<h1> (см.
`_matches_not_found_pattern`)."""

_FEED_CONTENT_TYPES: tuple[str, ...] = (
    "application/atom+xml",
    "application/rss+xml",
    "application/xml",
    "text/xml",
    "application/json",
)
"""`Downloader` — общая ступень и для точки входа источника (лента), и для
отдельных страниц (`pipeline.Pipeline` вызывает один и тот же `fetch` для
обеих задач). Если бы `classify_body` требовала HTML-подобный `Content-Type`
безусловно, загрузка каждой ленты сама отвергалась бы как `NOT_AN_ARTICLE`
раньше, чем до её разбора вообще доходило бы дело. Эти типы — не проверка
«это статья», а проверка «это не мусор» (см. `_content_kind`)."""

_MIN_BODY_BYTES = 64
"""Тело короче этого — пустая или почти пустая страница, а не статья."""

_BOT_PROTECTION_HEADER = "cf-mitigated"
_BOT_PROTECTION_MARKERS: tuple[str, ...] = (
    "just a moment",
    "checking your browser",
    "attention required",
)

_NOT_FOUND_MARKERS: tuple[str, ...] = (
    # английские
    "404",
    "not found",
    "page not found",
    "content not found",
    # русские
    "страница не найдена",
    "страница не существует",
    "страница недоступна",
    "не найдено",
)


def _lowered_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """`FetchResult.headers` — обычный `dict`, а не `httpx.Headers`, поэтому
    регистронезависимый поиск здесь ручной, а не бесплатный."""
    return {key.lower(): value for key, value in headers.items()}


def _looks_like_bot_protection(headers: Mapping[str, str], body: bytes) -> bool:
    """`cf-mitigated` — заголовок Cloudflare, присутствующий независимо от
    статуса и от того, распозналось ли тело как HTML; текстовые маркеры —
    запасной путь для интерстишиалов без характерного заголовка."""
    if _BOT_PROTECTION_HEADER in _lowered_headers(headers):
        return True
    text = body.decode("utf-8", errors="replace").lower()
    return any(marker in text for marker in _BOT_PROTECTION_MARKERS)


def _content_kind(headers: Mapping[str, str]) -> str:
    """Возвращает `"html"`, `"feed"` или `"other"` — см. докстринг
    `_FEED_CONTENT_TYPES` о том, зачем feed-типы вообще нужны здесь."""
    content_type = _lowered_headers(headers).get("content-type", "")
    if any(marker in content_type for marker in _HTML_CONTENT_TYPES):
        return "html"
    if any(marker in content_type for marker in _FEED_CONTENT_TYPES):
        return "feed"
    return "other"


def _is_empty_or_near_empty(body: bytes) -> bool:
    return len(body.strip()) < _MIN_BODY_BYTES


def _extract_title_and_heading(body: bytes) -> str:
    """Текст `<title>` и первого `<h1>`, в нижнем регистре, склеенные через
    пробел.

    Тело декодируется как UTF-8 ЗАРАНЕЕ, а не отдаётся в `lxml.html.fromstring`
    байтами напрямую: без явной декларации кодировки в самой разметке (а у
    тестового тела её может не быть) `lxml` угадывает кодировку по
    эвристике и на кириллице угадывает неверно — заголовок превращается в
    нечитаемую кашу байт, ни один маркер не совпадает, и «страница не
    найдена» с кодом 200 проходит приёмку как обычная статья. Если строка
    уже декодирована Python'ом, `lxml` использует её как есть, без
    собственного угадывания.

    `lxml` разбирает HTML снисходительно и почти никогда не роняет
    исключение даже на кривой разметке — но на пустом теле роняет, и здесь
    это осознанно проглатывается: `classify_body`, как и
    `domain.url.normalize_url`, не имеет права упасть на одном кривом теле
    и оборвать обработку всей задачи."""
    text_body = body.decode("utf-8", errors="replace")
    try:
        tree = lxml.html.fromstring(text_body)
    except (lxml.etree.ParserError, ValueError):
        return ""
    parts: list[str] = []
    title = tree.find(".//title")
    if title is not None and title.text:
        parts.append(title.text)
    # `.find(".//h1")`, а не `.xpath(".//h1")`: `xpath()` в заглушках lxml
    # типизирован широким объединением (`_XPathObject` — может быть узлом,
    # строкой, числом...), на котором дальнейшая работа с текстом статически
    # не разрешается. `find()` даёт однозначно `_Element | None`.
    # `"".join(heading.itertext())`, а не `.text_content()` — последний
    # существует только у `lxml.html.HtmlElement` в рантайме, а заглушки
    # типизируют `.find()` базовым `_Element` (lxml.etree), где его нет.
    # `itertext()` — часть базового `_Element` и даёт тот же текст узла и
    # потомков.
    heading = tree.find(".//h1")
    if heading is not None:
        # Заглушки типизируют `itertext()` как `Iterator[str | bytes]` —
        # на практике для распарсенного `lxml.html.fromstring(str)` всегда
        # `str`, но статически это не гарантировано.
        heading_text = "".join(
            part if isinstance(part, str) else part.decode("utf-8", errors="replace")
            for part in heading.itertext()
        )
        if heading_text:
            parts.append(heading_text)
    return " ".join(parts).lower()


def _matches_not_found_pattern(body: bytes) -> bool:
    haystack = _extract_title_and_heading(body)
    return any(marker in haystack for marker in _NOT_FOUND_MARKERS)


def classify_body(status_code: int, headers: Mapping[str, str], body: bytes) -> Outcome:
    """Определяет типизированный исход попытки загрузки по коду ответа,
    заголовкам и содержимому тела — никогда по одному лишь факту того,
    что тело вообще пришло (см. докстринг модуля)."""
    if status_code in (404, 410):
        return Outcome.PAGE_NOT_FOUND
    if status_code == 429:
        return Outcome.RATE_LIMITED
    if _looks_like_bot_protection(headers, body):
        return Outcome.BOT_PROTECTION
    if status_code in (401, 402, 403):
        # Словарь исходов не различает «платный доступ» и «доступ запрещён
        # по иной причине» — PAYWALL присваивается ЛЮБОМУ 401/402/403, не
        # только при найденных маркерах подписки в теле: их отсутствие не
        # делает исход неклассифицируемым, а более специфичного
        # типизированного исхода для «голого» отказа в доступе в словаре
        # нет (см. отчёт по задаче).
        return Outcome.PAYWALL
    if not (200 <= status_code < 300):
        # Необработанный явно код (5xx и редкие 4xx вроде 400/405) —
        # ближайший по смыслу типизированный исход: источник сейчас не
        # отдаёт годного ответа, а не то, что мы не смогли его разобрать.
        return Outcome.SOURCE_UNREACHABLE
    kind = _content_kind(headers)
    if kind == "other":
        return Outcome.NOT_AN_ARTICLE
    if _is_empty_or_near_empty(body):
        return Outcome.NOT_AN_ARTICLE
    if kind == "html" and _matches_not_found_pattern(body):
        # Ровно случай предшественника (§3.7): код 200, а заголовок и
        # содержимое — «страница не найдена».
        return Outcome.PAGE_NOT_FOUND
    return Outcome.ACCEPTED
