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

_TITLE_STRIP_CHARS = ".…!?:; \t\n\r"
"""Символы, отбрасываемые с обоих краёв заголовка перед сравнением с
маркером защиты от роботов (см. `_title_is_bot_protection_marker`) —
многоточие в конце `<title>Just a moment...</title>` (три точки или один
символ `…`), восклицательный/вопросительный знак, двоеточие и пробельные
символы — типографский довесок, а не часть содержания."""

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


def _normalize_title_for_marker_match(title: str) -> str:
    """Схлопывает внутренние пробелы и обрезает хвостовую/головную
    пунктуацию (`_TITLE_STRIP_CHARS`) — подготовка перед сравнением
    заголовка с маркером защиты от роботов НА РАВЕНСТВО, а не на
    вхождение (см. `_title_is_bot_protection_marker`)."""
    return " ".join(title.split()).strip(_TITLE_STRIP_CHARS)


def _title_is_bot_protection_marker(title: str) -> bool:
    """`True`, если маркер защиты от роботов занимает заголовок целиком
    или почти целиком — после нормализации заголовок РАВЕН одному из
    `_BOT_PROTECTION_MARKERS`, а не просто содержит его где-то внутри.

    Ревью round 2, находка 1: длина тела не разделяет короткий
    интерстишиал и короткую статью ПРО интерстишиалы — порог длины,
    низкий или высокий, либо теряет реальные ложные срабатывания (пример
    из сверки 3.3 — статья на 4 КБ), либо отбрасывает настоящие крупные
    интерстишиалы с инлайн-скриптом и стилями (десятки килобайт).
    Разделяющий признак — не длина, а форма заголовка: у интерстишиала
    маркер И ЕСТЬ весь заголовок (`<title>Just a moment...</title>`), у
    статьи про интерстишиал маркер — часть более длинного заголовка
    (`<title>Bypassing Cloudflare Just a moment interstitial</title>`).
    Подстрочное вхождение в длинный заголовок больше не засчитывается."""
    return _normalize_title_for_marker_match(title) in _BOT_PROTECTION_MARKERS


def _looks_like_bot_protection(headers: Mapping[str, str], body: bytes) -> bool:
    """`cf-mitigated` — заголовок Cloudflare, присутствующий независимо от
    статуса, от того, распозналось ли тело как HTML, и от длины тела:
    заголовок ставит инфраструктура источника, подделать его содержимым
    статьи нельзя (сверка 3.3, ответ 6, п.1).

    Текстовые маркеры — запасной путь для интерстишиалов без характерного
    заголовка. Раньше (до этого раунда правок) маркер искался как
    подстрока в `<title>` при коротком теле — из-за этого статья, чей
    заголовок лишь ЦИТИРУЕТ фразу маркера как часть более длинной фразы
    («Bypassing Cloudflare Just a moment interstitial»), при достаточно
    коротком теле всё равно ложно засчитывалась (ревью round 2, находка
    1). Теперь маркер должен занимать заголовок целиком или почти целиком
    (`_title_is_bot_protection_marker`) — длина тела в этом решении
    участия не принимает вовсе, ни как условие, ни как усиление: она не
    разделяет то, что должна (см. докстринг `_title_is_bot_protection_marker`),
    а точное совпадение заголовка уже само по себе даёт нужную строгость.

    Смещение при сомнении здесь исторически было заявлено как «в сторону
    приёмки, потому что ложный accepted ничего не портит» — это больше не
    так на этой ветке (ревью round 2, находка 2): `pipeline._is_settled`
    закрывает адрес НАВСЕГДА, как только по нему есть публикация с
    терминальным исходом, а `ACCEPTED` — исход именно такой группы
    (`TAKEN`). Значит ложный `ACCEPTED` на теле, которое на самом деле
    интерстишиал, тоже теряет адрес безвозвратно — молча, одним попаданием
    в полку, без единой повторной попытки. Асимметрия не исчезла, но она
    меньше, чем считалось: у ложного `BOT_PROTECTION` есть ДОПОЛНИТЕЛЬНАЯ
    цена — он ещё и отравляет сигнал здоровья источника (материал при
    этом не создаёт публикацию и в принципе может быть переклассифицирован
    при повторной попытке, пока не исчерпан лимит попыток), тогда как
    ложный `ACCEPTED` закрывает адрес тем же одним движением, но без следа
    в здоровье источника — тише, но не менее окончательно. Поэтому вместо
    попытки лишний раз сдвинуть эвристику в сторону приёмки (как раньше —
    длиной тела) решение здесь — ужесточить сам признак (точное совпадение
    вместо подстроки), снижая ОБА направления ошибки одновременно, а не
    выбирать одно в ущерб другому."""
    if _BOT_PROTECTION_HEADER in _lowered_headers(headers):
        return True
    return _title_is_bot_protection_marker(_extract_title(body))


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
    чтобы не задевать статьи, где сама тема — обход такой защиты.

    `"".join(title.itertext())`, а не `title.text`: последний отдаёт текст
    только ДО первого вложенного узла (на практике для `<title>` вложенных
    узлов не бывает — HTML5 разбирает его содержимое как текст, а не как
    разметку, — но `itertext()` не полагается на это молча и даёт то же
    поведение, что и извлечение `<h1>` в `_extract_title_and_heading`)."""
    tree = _parse_html(body)
    if tree is None:
        return ""
    title = tree.find(".//title")
    if title is None:
        return ""
    # См. комментарий в `_extract_title_and_heading` про `itertext()` и
    # типизацию заглушек lxml — тот же приём и то же обоснование.
    title_text = "".join(
        part if isinstance(part, str) else part.decode("utf-8", errors="replace")
        for part in title.itertext()
    )
    return title_text.lower()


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


def _matches_not_found_pattern_in_plain_text(body: bytes) -> bool:
    """Проверка «не найдено» для `content-type: text/plain` — своя, а не
    `_matches_not_found_pattern`: у простого текста нет ни `<title>`, ни
    `<h1>`, чтобы так же сузить область поиска, поэтому маркер ищется по
    всему декодированному телу (ревью round 2, находка 3).

    Ровно урок предшественника из докстринга модуля, но через дверь,
    которую открыл п.5 (`text/plain` больше не браковался сразу как
    `NOT_AN_ARTICLE`): без этой проверки страница «не найдена», отданная
    как обычный текст, проходила бы приёмку как `ACCEPTED`.

    Смещение здесь СОЗНАТЕЛЬНО в сторону БРАКОВКИ — по всему телу, а не
    по узкому «заголовку», как у `_looks_like_bot_protection` (там —
    в сторону приёмки). Это не противоречие, а разная цена направления
    ошибки для разной пары исходов: ложный `PAGE_NOT_FOUND` — группа
    `FETCH_FAILED`, публикацию не создаёт, адрес остаётся открытым для
    повторной попытки, а неудача видна в журнале решений и в здоровье
    источника. Ложный `ACCEPTED` на теле, которое на самом деле «страница
    не найдена», — исход группы `TAKEN`, создаёт публикацию немедленно,
    и `pipeline._is_settled` закрывает адрес НАВСЕГДА, без единой попытки
    и без всякого следа. Между заметной обратимой задержкой и тихой
    необратимой потерей выбор здесь — в пользу первой."""
    text = body.decode("utf-8", errors="replace").lower()
    return any(marker in text for marker in _NOT_FOUND_MARKERS)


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
    if kind == "text" and _matches_not_found_pattern_in_plain_text(body):
        # Тот же случай предшественника, но для text/plain — см. докстринг
        # `_matches_not_found_pattern_in_plain_text` о том, почему проверка
        # своя, а не общая с `kind == "html"` (ревью round 2, находка 3).
        return Outcome.PAGE_NOT_FOUND
    return Outcome.ACCEPTED
