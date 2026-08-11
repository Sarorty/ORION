"""Приёмка тела ответа ПО СОДЕРЖАНИЮ, а не по факту записи файла на диск.

Урок предшественника (Task 9 brief, §Context): в контролируемом прогоне два
архива из одиннадцати «успешных» загрузок на деле оказались страницами
«не найдено», сохранёнными как успех, — приёмка проверяла только то, что
файл записался, ни разу не заглянув внутрь него. `classify_body` — чистая
функция без сети и без побочных эффектов именно для того, чтобы эти
эвристики можно было проверить юнит-тестами без единого HTTP-запроса и без
подмены `Downloader`.

НАПРАВЛЕНИЕ СОМНЕНИЯ. Публикацию создают только исходы групп 1 (`TAKEN`) и
2 (`NOT_MATERIAL`) — ровно они перечислены в `pipeline._TERMINAL_GROUPS`, и
`pipeline._is_settled` закрывает адрес НАВСЕГДА, как только по нему есть
публикация с таким исходом (`upsert` умеет только `DO NOTHING`, переписать
строку нельзя никогда). Исходы групп 3-4 публикацию не создают вовсе, и
адрес берётся на следующем обходе. Отсюда асимметрия цены ошибки:

* ложная приёмка (`ACCEPTED`, `NOT_AN_ARTICLE`) — молчаливая безвозвратная
  потеря: ни повторной попытки, ни следа в здоровье источника;
* ложный отказ (группы 3-4) — виден в здоровье источника и в метриках,
  и повторяется на каждом обходе, пока человек не посмотрит.

**Правило: при сомнении выбирай видимый отказ.**

Честная оговорка: детерминированный ложный отказ не бесплатен.
`classify_body` — чистая функция, вердикт воспроизводится на каждом обходе,
поэтому материал не попадёт на полку никогда, а попытки будут жечься каждый
обход. Разница не в том, что отказ безвреден, а в том, что он ВИДЕН.

Предыдущие четыре раунда правок исходили из обратной модели цен («ложная
приёмка ничего не портит, а ложный отказ отравляет здоровье источника»),
записанной в докстрингах этого файла. Модель устарела после правки ворот в
`pipeline.py`: отравленное здоровье — это СИГНАЛ, по которому человек
находит проблему, а молча закрытый адрес не даёт сигнала вообще. Каждый из
раундов оптимизировал не то направление ошибки и потому перелетал.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Literal, NamedTuple

import lxml.etree
import lxml.html

from orion_aggregator.domain.outcomes import Outcome

_ContentKind = Literal["html", "feed", "text", "not_article", "unknown"]
"""Что известно о содержимом по заголовку `Content-Type` — см.
`_content_kind`. Важна не столько сама пятёрка значений, сколько граница
между `"not_article"` («тип назван, и он заведомо не статья» — знание) и
`"unknown"` («тип не назван или назван нейтральной заглушкой» — незнание):
первое даёт право на терминальный исход, второе — нет."""

_HTML_CONTENT_TYPES: tuple[str, ...] = ("text/html", "application/xhtml+xml")
"""Типы содержимого, в которых имеет смысл искать `<title>`/`<h1>` (см.
`_html_captions`) — и единственные, тело которых вообще отдаётся lxml."""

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
безусловно, загрузка каждой ленты сама отвергалась бы раньше, чем до её
разбора вообще доходило бы дело. Эти типы — не проверка «это статья», а
проверка «это не мусор» (см. `_content_kind`)."""

_TEXT_CONTENT_TYPES: tuple[str, ...] = ("text/plain",)
"""Ответ 6, п.6 («Отдельно про text/plain»): текст без HTML-обёртки — не
основание отбрасывать материал терминально как `NOT_AN_ARTICLE`. По одному
заголовку `Content-Type`, который ставит инфраструктура источника, а не
автор материала, нельзя надёжно отличить «это не статья» от «источник
отдаёт текст статьи без HTML» — а у этапа 2 для этого есть инструмент
(классификатор уровня 1 работает по разметке `schema.org`)."""

_NOT_ARTICLE_CONTENT_TYPES: tuple[str, ...] = (
    "image/",
    "video/",
    "audio/",
    "font/",
    "application/pdf",
    "application/zip",
    "application/gzip",
    "application/x-tar",
    "application/x-7z-compressed",
    "application/x-rar-compressed",
)
"""Типы, про которые сервер СКАЗАЛ, что это не статья. Только они дают
право на терминальный `NOT_AN_ARTICLE`: это положительное определение, а
не бессилие приёмки. Всё остальное, что не опознано как html/feed/text —
отсутствующий заголовок, `application/octet-stream` (типичная ленивая
заглушка сервера для чего угодно, включая HTML), незнакомый тип — это
«не смогли определить», исход группы 4 (см. `classify_body`).

Список сознательно короткий: расширять его — значит раздавать право
закрывать адрес навсегда, а нераспознанный тип и так обрабатывается
безопасно (видимый отказ) и виден в метрике `generic_outcome_share`."""

_MIN_BODY_BYTES = 64
"""Тело короче этого — пустая или почти пустая загрузка. Это НЕ суждение о
материале (`NOT_AN_ARTICLE`), а признак того, что загружать было нечего:
обрыв, пустой ответ CDN, заглушка балансировщика."""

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


def _token_patterns(markers: Iterable[str]) -> tuple[re.Pattern[str], ...]:
    """Маркеры, скомпилированные для поиска ОТДЕЛЬНЫМ ТОКЕНОМ (`\\b...\\b`),
    а не подстрокой. Подстрочный поиск — источник обоих известных ложных
    срабатываний сразу: `"404"` совпадает внутри любого числа («12404» —
    порт, цена, ID), а фраза-маркер совпадает внутри содержательной фразы
    («not found» в «not founder»). Граница токена снимает оба случая
    одинаково для всех маркеров, поэтому отдельного списка «маркеры,
    которые ищутся токеном» больше нет."""
    return tuple(re.compile(rf"\b{re.escape(marker)}\b") for marker in markers)


class _MarkerFamily(NamedTuple):
    """Семейство маркеров: словарь + одно свойство самих формулировок.

    `continues_its_own_phrase` — продолжает ли заглушка фразу маркера
    собственным текстом. У защиты от роботов — да: канонический заголовок
    Cloudflare это незаконченная фраза, которую достраивает адрес самого
    источника («Checking your browser before accessing <хост>»), и длина
    этого продолжения принципиально не ограничена — она равна длине
    домена. У «не найдено» — нет: там маркеры самодостаточны («404 Not
    Found», «Страница не найдена»), а текст после них — уже другое
    высказывание («Not found in VirusTotal: hash 8f3c…» — заметка
    аналитика, а не заглушка), и его длину ограничивать правильно.

    Это единственное различие между семействами: правило распознавания
    (`_marker_constitutes_fragment`), область поиска и способ измерения
    остатка у них общие."""

    patterns: tuple[re.Pattern[str], ...]
    continues_its_own_phrase: bool


_BOT_PROTECTION_FAMILY = _MarkerFamily(
    _token_patterns(_BOT_PROTECTION_MARKERS), continues_its_own_phrase=True
)
_NOT_FOUND_FAMILY = _MarkerFamily(
    _token_patterns(_NOT_FOUND_MARKERS), continues_its_own_phrase=False
)

_TITLE_STRIP_CHARS = ".…!?:; \t\n\r"
"""Символы, отбрасываемые С ОБОИХ КРАЁВ заголовка, его фрагмента и его
сегмента — многоточие (три точки или один символ `…`),
восклицательный/вопросительный знак, двоеточие и пробельные символы:
типографский довесок, а не часть содержания (`Just a moment...`,
`Attention Required!`). Отсечение работает с обеих сторон и не создаёт
риска — маркеры не начинаются с пунктуации."""

_TITLE_SEGMENT_SEPARATORS: tuple[str, ...] = ("::", "|", "—", "–", "-", "·")
"""Разделители, которыми шаблоны CMS отделяют имя сайта от заголовка
страницы: `Attention Required! | Cloudflare`, `Just a moment... :: Example
CDN`. `"::"` стоит ПЕРВЫМ, до одиночных `-`/`|`: при переборе альтернатив
`re` берёт первую подошедшую, поэтому двойное двоеточие не должно успеть
распасться на что-то другое раньше, чем до него дойдёт очередь.

Разделители задают только МЕСТА, где маркер имеет право начинаться или
заканчиваться (см. `_marker_constitutes_fragment`). Остаток от дробления
не выигрывает: он считается по всему фрагменту целиком, а разделители
внутри остатка остаются его символами (снимаются только с краёв, как
пунктуационная склейка). Раньше проверка была поштучной («каждый прочий
сегмент короче порога»), и одного дефиса внутри слова хватало, чтобы
содержательный хвост распался на короткие куски и защита от ложных
срабатываний обнулилась — для русскоязычных заголовков, где дефис и тире
норма, она фактически не работала."""

_TITLE_SEGMENT_SEPARATOR_PATTERN = re.compile(
    "|".join(re.escape(separator) for separator in _TITLE_SEGMENT_SEPARATORS)
)

_REMAINDER_STRIP_CHARS = _TITLE_STRIP_CHARS + "".join(_TITLE_SEGMENT_SEPARATORS)
"""Что снимается с КРАЁВ остатка (`_marker_remainder`): типографский шум
плюс разделитель, которым остаток был приклеен к маркеру. Именно эта
склейка не должна мешать увидеть, что остался ровно один токен: у
`Attention Required! | Cloudflare` остаток — `cloudflare`, а не
`! | cloudflare`."""

_SENTENCE_BOUNDARY_PATTERN = re.compile(r"(?<=[.…])\s+")
"""Конец предложения — точка (или многоточие) с пробелом после неё. По
этим границам заголовок-кандидат режется на фрагменты, и остаток меряется
внутри фрагмента, а не через всю строку: у простого текста «шапка» вполне
может состоять из двух фраз («Ошибка. Страница не найдена на этом
сервере.»), и требовать, чтобы маркер составлял её ЦЕЛИКОМ, значило бы
пропускать настоящие страницы ошибок в дорогом направлении.

`!` и `?` границей сознательно НЕ считаются: в заголовке они почти всегда
часть самой подписи (`Attention Required!`), а не конец предложения."""

_MARKER_REMAINDER_MAX_CHARS = 28
"""Порог длины МНОГОСЛОВНОГО остатка — см. `_remainder_is_a_site_name`,
где сказано, почему длина применима только к нему. Ориентир снизу —
известные настоящие заглушки: `404 Page Not Found` (остаток 3),
`Checking your browser :: Example CDN` (11), `Ошибка. Страница не найдена
на этом сервере.` (15), `404 – Not Found | example.com` (23 при маркере
`404`). Многословные имена изданий, которые обязаны проходить, из того же
диапазона: `The Hacker News` (15), `Palo Alto Networks Unit 42` (26).
Ориентир сверху — известные статьи, которые обязаны приниматься:
`Checking your browser — разбор JS-челленджа Cloudflare` (30), `Just a
moment — почему проверки Cloudflare ломают сборщики` (42), `Not found in
VirusTotal: hash 8f3c…` (84).

Взято ВЕРХНЕЕ значение допустимого окна (28 при ближайшей статье в 30), а
не середина: при сомнении правило смещено к видимому отказу, поэтому
порог поднят настолько, насколько позволяют известные статьи."""

_NOT_FOUND_TEXT_LEAD_BYTES = 200
"""Сколько байт первой строки `text/plain` вообще участвует в сравнении.
У простого текста нет `<title>`, чтобы сузить область поиска структурно,
но есть содержательный аналог — открывающая строка: сообщение «страницы
не найдено», отданное текстом, почти всегда умещается в неё целиком
(«404 Not Found», «The requested URL was not found on this server.»).
200 байт дают запас на длинное вступительное предложение (или два), но не
дотягиваются до середины статьи, где то же упоминание — цитата кода
ответа, а не диагноз самой страницы.

Порога по ОБЩЕЙ длине тела здесь больше нет: он был добавлен, чтобы убрать
ложный отказ (дешёвое направление ошибки) ценой ложной приёмки (дорогое),
и настоящая страница ошибки длиннее 1 КиБ принималась как статья."""


def _lowered_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """`FetchResult.headers` — обычный `dict`, а не `httpx.Headers`, поэтому
    регистронезависимый поиск здесь ручной, а не бесплатный."""
    return {key.lower(): value for key, value in headers.items()}


def _content_kind(headers: Mapping[str, str]) -> _ContentKind:
    """Что известно о содержимом по одному лишь заголовку — чтение словаря,
    без разбора тела. Вычисляется РАНЬШЕ всех проверок тела: только по нему
    видно, стоит ли вообще отдавать тело в lxml (см. `classify_body`)."""
    content_type = _lowered_headers(headers).get("content-type", "")
    if any(marker in content_type for marker in _HTML_CONTENT_TYPES):
        return "html"
    if any(marker in content_type for marker in _FEED_CONTENT_TYPES):
        return "feed"
    if any(marker in content_type for marker in _TEXT_CONTENT_TYPES):
        return "text"
    if any(marker in content_type for marker in _NOT_ARTICLE_CONTENT_TYPES):
        return "not_article"
    return "unknown"


def _is_empty_or_near_empty(body: bytes) -> bool:
    return len(body.strip()) < _MIN_BODY_BYTES


def _parse_html(body: bytes) -> lxml.etree._Element | None:
    """Разбирает тело как HTML и возвращает корневой узел либо `None`, если
    разбор не удался. Вызывается ТОЛЬКО при `kind == "html"` (см.
    `classify_body`): иначе lxml разбирал бы как разметку вообще любое тело
    — ленты, простой текст, бинарные ответы вплоть до `max_response_bytes`.

    Тело декодируется как UTF-8 ЗАРАНЕЕ, а не отдаётся в
    `lxml.html.fromstring` байтами напрямую: без явной декларации кодировки
    в самой разметке `lxml` угадывает кодировку по эвристике и на кириллице
    угадывает неверно — заголовок превращается в нечитаемую кашу байт, ни
    один маркер не совпадает, и «страница не найдена» с кодом 200 проходит
    приёмку как обычная статья. Если строка уже декодирована Python'ом,
    `lxml` использует её как есть.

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


def _element_text(tree: lxml.etree._Element, path: str) -> str:
    """Текст первого узла по пути, в нижнем регистре.

    `.find(path)`, а не `.xpath(path)`: `xpath()` в заглушках lxml
    типизирован широким объединением (`_XPathObject` — может быть узлом,
    строкой, числом...), на котором дальнейшая работа с текстом статически
    не разрешается. `find()` даёт однозначно `_Element | None`.

    `"".join(element.itertext())`, а не `.text` и не `.text_content()`:
    первый отдаёт текст только ДО первого вложенного узла, второй
    существует лишь у `lxml.html.HtmlElement` в рантайме, тогда как
    `.find()` типизирован базовым `_Element` (lxml.etree). Заглушки
    типизируют `itertext()` как `Iterator[str | bytes]` — на практике для
    `lxml.html.fromstring(str)` всегда `str`, но статически это не
    гарантировано."""
    element = tree.find(path)
    if element is None:
        return ""
    return "".join(
        part if isinstance(part, str) else part.decode("utf-8", errors="replace")
        for part in element.itertext()
    ).lower()


def _html_captions(body: bytes) -> tuple[str, ...]:
    """Подписи страницы — `<title>` и первый `<h1>`, каждая отдельной
    строкой. ОДНА область поиска для ОБОИХ семейств маркеров: раньше
    защита от роботов искалась строго в `<title>`, а «не найдено» — в
    `<title>` и `<h1>`, хотя цена пропуска у защиты выше (интерстишиал,
    принятый как статья, закрывает адрес навсегда). Заглушка с именем
    сайта в `<title>` и маркером в `<h1>` проходила приёмку тривиально.

    Подписи не склеиваются в одну строку: остаток меряется в пределах
    одной подписи, а склейка `<title>` и `<h1>` делала бы остаток каждой
    из них равным длине другой."""
    tree = _parse_html(body)
    if tree is None:
        return ()
    captions = (_element_text(tree, ".//title"), _element_text(tree, ".//h1"))
    return tuple(caption for caption in captions if caption)


def _plain_text_captions(body: bytes) -> tuple[str, ...]:
    """Аналог подписи для `text/plain` — первая строка тела, обрезанная по
    `_NOT_FOUND_TEXT_LEAD_BYTES`, то есть меньшее из «первая строка» и
    «первые N байт»: длинный текст в одну строку (обычное дело для
    машинно-сгенерированных сообщений) ограничивается байтовым порогом, а
    текст с короткими строками не затягивает в подпись лишний абзац только
    потому, что он уместился в N байт."""
    prefix = body[:_NOT_FOUND_TEXT_LEAD_BYTES]
    newline_index = prefix.find(b"\n")
    if newline_index != -1:
        prefix = prefix[:newline_index]
    return (prefix.decode("utf-8", errors="replace").lower(),)


def _normalized(text: str) -> str:
    """Схлопывает внутренние пробелы и обрезает краевую пунктуацию
    (`_TITLE_STRIP_CHARS`)."""
    return " ".join(text.split()).strip(_TITLE_STRIP_CHARS)


def _caption_fragments(caption: str) -> list[str]:
    """Подпись, разрезанная по концам предложений
    (`_SENTENCE_BOUNDARY_PATTERN`) и нормализованная."""
    collapsed = " ".join(caption.split())
    fragments = (_normalized(part) for part in _SENTENCE_BOUNDARY_PATTERN.split(collapsed))
    return [fragment for fragment in fragments if fragment]


def _trimmed_bounds(fragment: str, start: int, end: int) -> tuple[int, int]:
    """Границы куска без краевого типографского шума — чтобы `Attention
    Required!` считался началом сегмента, а ` Cloudflare` — его концом."""
    while start < end and fragment[start] in _TITLE_STRIP_CHARS:
        start += 1
    while end > start and fragment[end - 1] in _TITLE_STRIP_CHARS:
        end -= 1
    return start, end


def _segment_bounds(fragment: str) -> list[tuple[int, int]]:
    """Границы сегментов фрагмента — кусков между разделителями имени сайта
    (`_TITLE_SEGMENT_SEPARATORS`)."""
    bounds: list[tuple[int, int]] = []
    start = 0
    for separator in _TITLE_SEGMENT_SEPARATOR_PATTERN.finditer(fragment):
        bounds.append(_trimmed_bounds(fragment, start, separator.start()))
        start = separator.end()
    bounds.append(_trimmed_bounds(fragment, start, len(fragment)))
    return bounds


def _marker_remainder(fragment: str, start: int, end: int) -> str:
    """ВСЁ, что осталось во фрагменте помимо найденного маркера: пробелы
    схлопнуты, пунктуация и разделители сняты с краёв как склейка (внутри
    остатка они остаются его символами, иначе дробление хвоста сокращало
    бы остаток)."""
    rest = f"{fragment[:start]} {fragment[end:]}"
    return " ".join(rest.split()).strip(_REMAINDER_STRIP_CHARS)


def _remainder_is_a_site_name(remainder: str) -> bool:
    """Похож ли остаток на имя сайта, а не на продолжение заголовка статьи.

    Длина разделяет эти два случая только наполовину, и вторую половину
    разделяет наличие ПРОБЕЛОВ:

    * остаток без пробелов — это одно имя: домен (`cloudflare`,
      `почта.пример.рф`, `very-long-subdomain-name.security-research.
      example.org`) или однословный бренд. Длина у него любая — доменное
      имя бывает какое угодно, и мерить его бессмысленно: иначе
      распознавание заглушки зависело бы от длины и письменности домена
      источника, а промах уходил бы в дорогое направление (интерстишиал,
      принятый как статья, закрывает адрес навсегда);
    * остаток с пробелами — либо многословное имя издания (`The Hacker
      News`, `Palo Alto Networks Unit 42`), либо связный текст заголовка
      статьи (`почему проверки Cloudflare ломают сборщики`). Вот их и
      разделяет длина (`_MARKER_REMAINDER_MAX_CHARS`)."""
    if " " not in remainder:
        return True
    return len(remainder) <= _MARKER_REMAINDER_MAX_CHARS


def _marker_constitutes_fragment(fragment: str, family: _MarkerFamily) -> bool:
    """ОБЩЕЕ ПРАВИЛО для обоих семейств маркеров: маркер засчитывается,
    когда он СОСТАВЛЯЕТ подпись, а не просто встречается в ней.

    Первое условие общее: маркер найден отдельным токеном
    (`_token_patterns`) и стоит на КРАЮ одного из сегментов фрагмента
    (`_segment_bounds`). У заглушки диагноз всегда на краю подписи
    (`404 Not Found`, `Attention Required! | Cloudflare`, `Example CDN |
    404 Not Found`), у статьи маркер сидит внутри фразы (`Abusing HTTP 404
    responses for command and control`, `Bypassing Cloudflare Just a
    moment interstitial` — эти принимаются, не доходя до второго условия).

    Дальше разделяет СТРУКТУРА, а не длина, и случая ровно два:

    1. маркер — НАЧАЛО сегмента, и сегмент продолжается тем же куском без
       разделителей: `checking your browser before accessing
       почта.пример.рф`. Продолжение принадлежит фразе самого маркера
       (заглушка достраивает её адресом источника), поэтому засчитывается
       независимо от длины — но только для семейства, у которого это
       свойство заявлено (`_MarkerFamily.continues_its_own_phrase`);
    2. маркер составляет сегмент целиком (или заканчивает его), а текст
       лежит в ДРУГОМ сегменте: `attention required | cloudflare`,
       `checking your browser — разбор JS-челленджа Cloudflare`. Тогда
       остаток должен быть похож на имя сайта — см.
       `_remainder_is_a_site_name`.

    Остаток во втором случае берётся по фрагменту ЦЕЛИКОМ, а не по
    каждому сегменту отдельно: поштучная проверка «каждый прочий сегмент
    короткий» обнулялась одним дефисом внутри слова.

    Раньше правил было два разных: у защиты от роботов — точное равенство
    сегмента маркеру при коротких соседях, у «не найдено» — поиск
    подстроки по всей подписи. Асимметрия ничем не обоснована: семейства
    различаются словарём маркеров, возвращаемым исходом и одним свойством
    самих формулировок (см. `_MarkerFamily`), но не тем, как узнаётся
    подпись."""
    bounds = _segment_bounds(fragment)
    for pattern in family.patterns:
        for match in pattern.finditer(fragment):
            for start, end in bounds:
                starts_segment = match.start() == start
                ends_segment = match.end() == end
                if not (starts_segment or ends_segment):
                    # Маркер внутри сегмента — цитата, а не подпись.
                    continue
                if starts_segment and not ends_segment and family.continues_its_own_phrase:
                    # Сегмент продолжается тем же куском: это продолжение
                    # фразы самого маркера, его длина ничего не решает.
                    return True
                if _remainder_is_a_site_name(
                    _marker_remainder(fragment, match.start(), match.end())
                ):
                    return True
    return False


def _marker_is_the_caption(captions: Iterable[str], family: _MarkerFamily) -> bool:
    """Применяет общее правило (`_marker_constitutes_fragment`) к каждому
    фрагменту каждой подписи."""
    return any(
        _marker_constitutes_fragment(fragment, family)
        for caption in captions
        for fragment in _caption_fragments(caption)
    )


def _looks_like_bot_protection(headers: Mapping[str, str], captions: Iterable[str]) -> bool:
    """`cf-mitigated` — заголовок Cloudflare, присутствующий независимо от
    статуса, от того, распозналось ли тело как HTML, и от длины тела:
    заголовок ставит инфраструктура источника, подделать его содержимым
    статьи нельзя (сверка 3.3, ответ 6, п.1). Поэтому проверка по нему
    безусловна — она к тому же бесплатная, это чтение словаря.

    Текстовые маркеры — запасной путь для интерстишиалов без характерного
    заголовка; они ищутся в подписях страницы (`_html_captions`) по общему
    правилу `_marker_constitutes_fragment`, то есть ровно так же и ровно
    там же, где маркеры «не найдено». Длина ТЕЛА в решении не участвует:
    она не разделяет короткий интерстишиал и короткую статью ПРО
    интерстишиалы — разделяет форма подписи."""
    if _BOT_PROTECTION_HEADER in _lowered_headers(headers):
        return True
    return _marker_is_the_caption(captions, _BOT_PROTECTION_FAMILY)


def classify_body(status_code: int, headers: Mapping[str, str], body: bytes) -> Outcome:
    """Определяет типизированный исход попытки загрузки по коду ответа,
    заголовкам и содержимому тела — никогда по одному лишь факту того,
    что тело вообще пришло (см. докстринг модуля).

    Порядок ветвей существен: проверка защиты от роботов стоит ДО ветки
    401/402/403, иначе интерстишиал с кодом 403 стал бы `PAYWALL`. Разбор
    тела при этом делается один раз и только для `kind == "html"`."""
    if status_code in (404, 410):
        return Outcome.PAGE_NOT_FOUND
    if status_code == 429:
        return Outcome.RATE_LIMITED
    kind = _content_kind(headers)
    captions = _html_captions(body) if kind == "html" else ()
    if _looks_like_bot_protection(headers, captions):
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
    if kind == "not_article":
        # Единственный путь к терминальному исходу здесь: сервер НАЗВАЛ
        # тип, и он заведомо не статья. Проверка стоит до проверки на
        # пустоту — короткий бинарный ответ это всё равно не статья.
        return Outcome.NOT_AN_ARTICLE
    if _is_empty_or_near_empty(body):
        # Пустая загрузка при коде 200 — не суждение о материале, а
        # временный сбой; закрывать по нему адрес навсегда нельзя.
        return Outcome.UNKNOWN_FAILURE
    if kind == "unknown":
        # Тип не назван вовсе или назван нейтральной заглушкой — мы не
        # смогли определить, что это. Метрика `generic_outcome_share`
        # обязана загораться, когда таких ответов становится много: это
        # рабочая конструкция вызова человека, а не проблема, которую надо
        # обойти терминальным исходом.
        return Outcome.UNKNOWN_FAILURE
    if kind == "html" and _marker_is_the_caption(captions, _NOT_FOUND_FAMILY):
        # Ровно случай предшественника (§3.7): код 200, а подпись
        # страницы — «страница не найдена».
        return Outcome.PAGE_NOT_FOUND
    if kind == "text" and _marker_is_the_caption(_plain_text_captions(body), _NOT_FOUND_FAMILY):
        # Тот же случай, но для text/plain: у него нет `<title>`, поэтому
        # подпись — открывающая строка (`_plain_text_captions`). Правило
        # сравнения — общее.
        return Outcome.PAGE_NOT_FOUND
    return Outcome.ACCEPTED
