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

_TEXT_CONTENT_TYPES: tuple[str, ...] = ("text/plain",)
"""Ответ 6, п.6 («Отдельно про text/plain»): текст без HTML-обёртки — не
основание отбрасывать материал терминально как `NOT_AN_ARTICLE`. По одному
заголовку `Content-Type`, который ставит инфраструктура источника, а не
автор материала, нельзя надёжно отличить «это не статья» от «источник
отдаёт текст статьи без HTML» — а у этапа 2 для этого есть инструмент
(классификатор уровня 1 работает по разметке `schema.org`, см.
`_content_kind`). Поэтому такое тело сохраняется как `ACCEPTED`, а не
выбрасывается здесь. Бинарный мусор (`image/png`, `application/octet-stream`
и т.п.) сюда сознательно не входит — там нет текста, который стоило бы
передавать дальше, и решать на этапе 2 нечего."""

_MIN_BODY_BYTES = 64
"""Тело короче этого — пустая или почти пустая страница, а не статья."""

_BOT_PROTECTION_HEADER = "cf-mitigated"
_BOT_PROTECTION_MARKERS: tuple[str, ...] = (
    "just a moment",
    "checking your browser",
    "attention required",
)

_BOT_PROTECTION_MAX_BODY_BYTES = 2048
"""Порог «короткое тело» для текстовых маркеров защиты от роботов (сверка
3.3, ответ 6, п.2). Настоящий интерстишиал — статичная заглушка почти без
содержимого: реальная фикстура `tests/fixtures/http/bot_protection.html`
весит 444 байта. Статья, разбирающая обход такой защиты (ровно случай
дефекта: заголовок статьи буквально содержит фразу «Just a moment»),
несёт настоящий текст и разметку и легко достигает нескольких килобайт —
в примере из сверки 3.3 таким телом было четыре килобайта. 2 КиБ — это
с запасом выше типичного интерстишиала и с запасом ниже типичной статьи,
поэтому короткое тело остаётся надёжным различающим признаком само по
себе, без обращения к статусу ответа (403/429/503 отдаются и интерстишиалом,
и обычной статьёй под нагрузкой, поэтому не используются здесь ни как
условие, ни как усиление — они уже покрыты отдельными ветками
`classify_body` для соответствующих кодов)."""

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
    статуса, от того, распозналось ли тело как HTML, и от длины тела:
    заголовок ставит инфраструктура источника, подделать его содержимым
    статьи нельзя (сверка 3.3, ответ 6, п.1).

    Текстовые маркеры — запасной путь для интерстишиалов без характерного
    заголовка, и он ограничен вдвойне (п.2): маркер ищется только в
    `<title>` — той же дисциплиной, что и у `_matches_not_found_pattern` —
    а не по всему телу, и только пока тело короткое
    (`_BOT_PROTECTION_MAX_BODY_BYTES`). Раньше маркер искался по всему
    декодированному телу без ограничения длины — из-за этого статья,
    заголовок которой цитирует фразу интерстишиала («Bypassing Cloudflare
    Just a moment interstitial»), или статья, ЦИТИРУЮЩАЯ «checking your
    browser» в тексте, сама браковалась как защита от роботов (сверка
    3.3) — ровно на профильной для агрегатора теме обходов защиты от
    роботов.

    Смещение при сомнении здесь — в сторону приёмки, и оно нарочно
    противоположно смещению `_matches_not_found_pattern` (там оно в
    сторону браковки). Причина в несимметричной цене ошибок: ложный
    `BOT_PROTECTION` теряет статью безвозвратно (группа 3, «взять не
    удалось» — терминальный исход) и портит сигнал здоровья источника,
    ради которого группы исходов и разделялись, а ложный `ACCEPTED`
    ничего не портит — материал просто пройдёт дальше и будет отсеян
    этапом 4, если окажется непригоден. Поэтому оба условия (маркер
    только в `<title>`, тело только короткое) выбраны с запасом в
    консервативную сторону, а не впритык."""
    if _BOT_PROTECTION_HEADER in _lowered_headers(headers):
        return True
    if len(body) > _BOT_PROTECTION_MAX_BODY_BYTES:
        return False
    title = _extract_title(body)
    return any(marker in title for marker in _BOT_PROTECTION_MARKERS)


def _content_kind(headers: Mapping[str, str]) -> str:
    """Возвращает `"html"`, `"feed"`, `"text"` или `"other"` — см. докстринг
    `_FEED_CONTENT_TYPES` о том, зачем feed-типы вообще нужны здесь, и
    докстринг `_TEXT_CONTENT_TYPES` о том, чем `"text"` отличается от
    `"other"` в `classify_body`."""
    content_type = _lowered_headers(headers).get("content-type", "")
    if any(marker in content_type for marker in _HTML_CONTENT_TYPES):
        return "html"
    if any(marker in content_type for marker in _FEED_CONTENT_TYPES):
        return "feed"
    if any(marker in content_type for marker in _TEXT_CONTENT_TYPES):
        return "text"
    return "other"


def _is_empty_or_near_empty(body: bytes) -> bool:
    return len(body.strip()) < _MIN_BODY_BYTES


def _parse_html(body: bytes) -> lxml.etree._Element | None:
    """Разбирает тело как HTML и возвращает корневой узел либо `None`, если
    разбор не удался. Общая часть для `_extract_title` (маркеры защиты от
    роботов) и `_extract_title_and_heading` (маркеры «не найдено»).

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
        return lxml.html.fromstring(text_body)
    except (lxml.etree.ParserError, ValueError):
        return None


def _extract_title(body: bytes) -> str:
    """Текст `<title>`, в нижнем регистре — и только `<title>`, без
    `<h1>` и без остального тела. Маркеры защиты от роботов ищутся
    исключительно здесь (см. `_looks_like_bot_protection`): в отличие от
    маркеров «не найдено», для них `<h1>` сознательно не проверяется —
    решение сверки 3.3 сужает область поиска до минимально достаточной,
    чтобы не задевать статьи, где сама тема — обход такой защиты."""
    tree = _parse_html(body)
    if tree is None:
        return ""
    title = tree.find(".//title")
    if title is not None and title.text:
        return title.text.lower()
    return ""


def _extract_title_and_heading(body: bytes) -> str:
    """Текст `<title>` и первого `<h1>`, в нижнем регистре, склеенные через
    пробел. Используется только маркерами «не найдено» — см. `_extract_title`
    о том, почему у маркеров защиты от роботов область поиска уже."""
    tree = _parse_html(body)
    if tree is None:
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
