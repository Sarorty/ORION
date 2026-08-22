"""Прототип извлекателя пилота (задача 1 плана этапа 2): каскад даты (§4.1),
извлечение текста (§4.2, §4.2.1), определение языка (§4.3) и отбор пилотной
выборки (шаг 1).

Отбор — единственная часть, у которой есть командная строка, потому что его
результат уезжает из процесса файлом:

    uv run python scripts/pilot_extract.py --select 100 \
        --seed pilot-2026-08-16 --out <путь к файлу выборки>

Перечень публикаций по умолчанию берётся из базы ПРИЁМОЧНОГО корпуса — прогона-4
(`orion_acceptance_4`, порт 55436), а не из рабочей базы разработки; ключ
`--corpus` подменяет базу файлом, когда её нет под рукой. Пути приходят только
ключами: умолчания у `--out` нет вовсе.

ЭТО ПРОТОТИП, А НЕ ПРОДУКТ. Его назначение — снять числа, из которых
выводятся пороги §2 спецификации; доводка извлекателя начинается после.
Отсюда три свойства, которые здесь являются требованиями, а не стилем:

* **чистая функция от тела к результату** — ни базы, ни миграций, ни записи,
  ни сети;
* **никаких зависимостей от пакета `orion_aggregator`** — пилот считает числа
  в одноразовом контейнере `python:3.13-slim`, куда смонтирован только
  каталог `scripts/`, а установлены только `trafilatura` и `py3langid`
  (задача 1, шаг 3). Импорт пакета там не разрешится;
* **пути приходят аргументом** — литералов внешних каталогов здесь нет
  (сторож `tests/bootstrap/test_import_registry.py`).

Разбор дерева — `lxml`, он приезжает вместе с `trafilatura`.
"""

from __future__ import annotations

import argparse
import asyncio
import copy
import gzip
import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, date, datetime, tzinfo
from email.utils import parsedate_to_datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Final

import lxml.html
import py3langid
import trafilatura
from trafilatura.utils import load_html


class CascadeStep(StrEnum):
    """Шаг каскада, давший значение. Возвращается вместе со значением, потому
    что вопрос 1 пилота — «что вернее: разметка, лента или текст» — на
    безымянном значении не отвечается вовсе."""

    JSON_LD = "json_ld"
    META_ARTICLE_PUBLISHED_TIME = "meta_article_published_time"
    ITEMPROP = "itemprop"
    FEED = "feed"
    RESPONSE_HEADER = "response_header"


class PublishedAtOrigin(StrEnum):
    """Происхождение даты. Значения — ДОСЛОВНО шесть значений перечисления,
    объявленного этапом 1 (`orion_aggregator.models.publication`), повторённые
    здесь потому, что пилот считает числа в контейнере без пакета проекта.

    `URL_PATH` и `HEURISTIC` этап 2 НЕ ПРОИЗВОДИТ ВОВСЕ — оба означают догадку.
    Значения не удаляются (их держит схема этапа 1), но каскад не возвращает их
    ни на одном входе, и это сторожится сюитой (§4.1)."""

    FEED = "feed"
    SCHEMA_ORG = "schema_org"
    META = "meta"
    HTTP_HEADER = "http_header"
    URL_PATH = "url_path"
    HEURISTIC = "heuristic"


ORIGIN_BY_STEP: Final[dict[CascadeStep, PublishedAtOrigin]] = {
    CascadeStep.JSON_LD: PublishedAtOrigin.SCHEMA_ORG,
    CascadeStep.META_ARTICLE_PUBLISHED_TIME: PublishedAtOrigin.META,
    CascadeStep.ITEMPROP: PublishedAtOrigin.SCHEMA_ORG,
    CascadeStep.FEED: PublishedAtOrigin.FEED,
    CascadeStep.RESPONSE_HEADER: PublishedAtOrigin.HTTP_HEADER,
}
"""Шаг каскада → происхождение перечисления этапа 1. Шаг `itemprop` относится
к `SCHEMA_ORG`, а НЕ к `META`: это та же разметка schema.org, только в
микроданных (§4.1)."""


class NaiveLaterThanFetch(StrEnum):
    """Как поступать с НАИВНЫМ значением (без часового пояса), которое,
    прочтённое как UTC, оказывается позже момента загрузки тела.

    ЭТО ЗАМЕРЕННЫЙ КОНФЛИКТ ДВУХ ПРАВИЛ ДОКУМЕНТА, а не свободный выбор: §4.4
    велит принимать наивные значения как есть, §4.1 — отвергать дату позже
    загрузки. На прогоне-4 правила расходятся на ПЯТИ страницах из семи, где
    проверка вообще срабатывает (`biz.cnews.ru` 3, `anti-malware.ru` 2;
    знаменатель 13 325, единица счёта — страница, замер 19.08.2026, §10.3).

    **Правило разрешения — вопрос 10 пилота, и код его не выбирает.** Обе
    ветви существуют, чтобы пилот замерил обе; умолчание — `ACCEPT`, и оно
    ВРЕМЕННОЕ: у пяти московских наивных значений календарная дата UTC
    совпадает с настоящей, а метрика §2.1 сравнивает именно календарные даты,
    так что `ACCEPT` стоит нуля правильности и спасает пять страниц полноты, а
    `REJECT` — наоборот. Довод про цену ошибки ответом на вопрос 10 не
    является: ответ даёт разметка эталона, а не рассуждение."""

    ACCEPT = "accept"
    REJECT = "reject"


class Rejection(StrEnum):
    """Причина, по которой найденное значение не стало датой публикации.
    Причина хранится ВМЕСТЕ со значением: пилот отвечает на вопрос «что вернее
    — разметка, лента или текст», и молча выброшенное значение из ответа
    выпадает."""

    BEFORE_2000 = "before_2000"
    LATER_THAN_FETCH = "later_than_fetch"


class Refusal(StrEnum):
    """Исход каскада, когда даты нет. Значение одно, и формулировка у него
    СТРОГАЯ: у прочтения «`dateModified` без `datePublished`» три вида и три
    разных числа на одном материале (0 / 30 / 87 на прогоне-4, §10.3), поэтому
    в код идёт то, которое описывает умение, а не наблюдение."""

    NOT_FOUND_IN_ANY_STEP = "date_published_not_found_in_any_cascade_step"


@dataclass(frozen=True)
class RejectedValue:
    """Отвергнутое значение: что было написано, на каком шаге и почему не
    подошло."""

    raw_value: str
    step: CascadeStep
    reason: Rejection
    parsed: datetime | None


@dataclass(frozen=True)
class DateCascadeResult:
    """Что каскад увидел на странице, а не только что он выбрал."""

    published_at: datetime | None
    step: CascadeStep | None
    raw_value: str | None
    """Строка ДОСЛОВНО как она стоит в разметке. Хранится рядом со значением
    намеренно: по исходному смещению и только по нему видно перепутанный пояс
    (§2.1)."""

    rejected: tuple[RejectedValue, ...] = ()
    """Все значения, отвергнутые проверкой правдоподобия, с причиной и шагом."""

    refusal: Refusal | None = None
    self_contradictory: bool = False
    """Наблюдение, а не отказ. Единица счёта — РАЗНЫЕ КАЛЕНДАРНЫЕ ДНИ UTC среди
    значений JSON-LD в развёртке §4.1: это то самое прочтение, которым сняты
    опубликованные 105 страниц прогона-4 (по строкам их 162, по моментам 135)."""

    distinct_days: tuple[date, ...] = ()
    date_modified_seen: bool = False
    """Наблюдение §2.4, а НЕ вход каскада: в развёртке JSON-LD встретился
    непустой `dateModified`. Датой публикации он не становится никогда."""

    @property
    def origin(self) -> PublishedAtOrigin | None:
        """Происхождение по шагу каскада. `None` ровно тогда, когда шага нет.
        `URL_PATH` и `HEURISTIC` не производятся ни на одном входе."""
        return None if self.step is None else ORIGIN_BY_STEP[self.step]


def _ld_json_blocks(tree: lxml.html.HtmlElement) -> list[str]:
    return [
        element.text_content()
        for element in tree.iter("script")
        if (element.get("type") or "").strip().lower().startswith("application/ld+json")
    ]


def _unrolled_objects(document: Any) -> list[dict[str, Any]]:
    """ЗАФИКСИРОВАННАЯ КАЛИБРОВКОЙ развёртка §4.1: объекты верхнего уровня,
    развёрнутые списки верхнего уровня и `@graph`. Рекурсивного поиска на
    произвольной глубине здесь НЕТ и быть не должно — довод при сторожах
    `test_a_date_published_deeper_than_the_calibrated_unrolling_is_not_taken`."""
    nodes = document if isinstance(document, list) else [document]
    objects: list[dict[str, Any]] = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        objects.append(node)
        graph = node.get("@graph")
        if isinstance(graph, list):
            objects.extend(item for item in graph if isinstance(item, dict))
        elif isinstance(graph, dict):
            objects.append(graph)
    return objects


def _json_ld_values(tree: lxml.html.HtmlElement, key: str = "datePublished") -> list[str]:
    values: list[str] = []
    for block in _ld_json_blocks(tree):
        try:
            # МЯГКОЕ прочтение: `strict=False` допускает сырые переводы строк
            # внутри строковых значений. Строгое на прогоне-4 занижает JSON-LD
            # до 10 405 вместо 10 409 (§10.3) — четыре страницы, которые иначе
            # молча пропадут.
            document = json.loads(block, strict=False)
        except ValueError:
            continue
        for node in _unrolled_objects(document):
            value = node.get(key)
            if isinstance(value, str) and value.strip():
                values.append(value.strip())
    return values


_MONTHS: Final[dict[str, int]] = {
    name.lower()[:length]: number
    for number, name in enumerate(
        (
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ),
        start=1,
    )
    for length in (3, len(name))
}

_WORDED = re.compile(
    r"^(?P<month>[A-Za-z]{3,9})\.?\s+(?P<day>\d{1,2})(?:st|nd|rd|th)?,?\s+(?P<year>\d{4})"
    r"(?:[T\s]+(?P<hour>\d{1,2}):(?P<minute>\d{2})(?::(?P<second>\d{2}))?)?"
    r"\s*(?P<offset>Z|[+-]\d{2}:?\d{2})?$"
)
"""Словесная дата. Хвост времени и смещения — НЕ украшение: `dexpose.io`
объявляет искорёженный литерал `August 19, 2026T14:00:00+00:00`, и без хвоста
он прочтётся как полночь, то есть уедет на четырнадцать часов в прошлое и
перестанет быть замеченным дефектом."""


def _offset(literal: str) -> tzinfo | None:
    if literal == "Z":
        return UTC
    normalized = literal if ":" in literal else f"{literal[:3]}:{literal[3:]}"
    try:
        return datetime.fromisoformat(f"2000-01-01T00:00:00{normalized}").tzinfo
    except ValueError:
        return None


def _parse_worded(value: str) -> datetime | None:
    match = _WORDED.match(value)
    if match is None:
        return None
    month = _MONTHS.get(match["month"].lower())
    if month is None:
        return None
    offset = match["offset"]
    try:
        return datetime(
            int(match["year"]),
            month,
            int(match["day"]),
            int(match["hour"] or 0),
            int(match["minute"] or 0),
            int(match["second"] or 0),
            tzinfo=_offset(offset) if offset else None,
        )
    except ValueError:
        return None


def _parse(value: str) -> datetime | None:
    """Строка значения → момент. `None` означает «прочесть не удалось».

    Разбор свой, а не библиотечный, ровно по доводу §4.1: `htmldate` полезна
    теми же структурными шагами, что и здесь, а остальное у неё — гадание по
    адресу и тексту, которое пилоту запрещено."""
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        pass
    with suppress(ValueError, TypeError):
        # RFC 2822 — формат дат лент (`Thu, 06 Aug 2026 13:29:36 +0000`).
        return parsedate_to_datetime(value)
    return _parse_worded(value)


def _as_utc(moment: datetime) -> datetime:
    """Наивное значение читается КАК UTC (§4.4: «наивные принимаются как есть»)."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def _latest(candidates: list[tuple[str, datetime]]) -> tuple[str, datetime] | None:
    """Из нескольких значений одного шага берётся ПОЗДНЕЕ (§2.1)."""
    if not candidates:
        return None
    return max(candidates, key=lambda pair: _as_utc(pair[1]))


def _meta_values(tree: lxml.html.HtmlElement) -> list[str]:
    return [
        content.strip()
        for element in tree.iter("meta")
        if (element.get("property") or "").strip().lower() == "article:published_time"
        and (content := element.get("content") or "").strip()
    ]


def _itemprop_values(tree: lxml.html.HtmlElement) -> list[str]:
    """Микроданные. Значение живёт в `content`, в `datetime` или в тексте
    элемента — все три формы встречаются в корпусе, поэтому перебираются все."""
    values: list[str] = []
    for element in tree.iter():
        if (element.get("itemprop") or "").strip().lower() != "datepublished":
            continue
        for candidate in (
            element.get("content"),
            element.get("datetime"),
            element.text_content(),
        ):
            if candidate and candidate.strip():
                values.append(candidate.strip())
                break
    return values


EARLIEST_PLAUSIBLE_YEAR: Final[int] = 2000
"""Литерал `0001-01-01T00:00:00Z` — нулевое время Go, то есть незаполненное
поле генератора сайта. Проверка ловит поломку генератора, а не архивную
статью, и лечится отбрасыванием значения."""


def _implausible(
    moment: datetime, fetched_at: datetime, naive_later_than_fetch: NaiveLaterThanFetch
) -> Rejection | None:
    """Проверка правдоподобия §4.1, применяемая к ЛЮБОМУ найденному значению.

    ГРАНИЦА «В БУДУЩЕМ» — МОМЕНТ ЗАГРУЗКИ ТЕЛА, И ЭТО НЕ ПЕДАНТИЗМ. На
    прогоне-4 сравнение с моментом загрузки даёт **7** отказов (0,053%), а
    сравнение с календарной полуночью дня замера (2026-08-19T00:00:00Z) —
    **142** (1,07%). Разница в **135 страниц** — нормальные статьи,
    опубликованные в день загрузки позже полуночи; на прогоне-3 та же разница
    была 72 страницы, то есть цена неверной границы выросла почти вдвое
    (§10.3).

    *Прочтение у этой пары названо, потому что чисел два.* 7 и 142 — прочтение
    «ЛЮБОЕ найденное значение трёх структурных признаков». По ТОМУ
    ЕДИНСТВЕННОМУ значению, которое возвращает каскад, отказов **5** (0,038%),
    и именно это число воспроизводит здешний код (прогон повторным разбором
    всех 13 325 тел `orion4_blobs`, 21.08.2026)."""
    if moment.year < EARLIEST_PLAUSIBLE_YEAR:
        return Rejection.BEFORE_2000
    if _as_utc(moment) > _as_utc(fetched_at):
        if moment.tzinfo is None and naive_later_than_fetch is NaiveLaterThanFetch.ACCEPT:
            return None
        return Rejection.LATER_THAN_FETCH
    return None


LISTING_DATE_KEYS: Final[tuple[str, ...]] = ("published", "published_at_raw")
"""ЕДИНОГО КЛЮЧА У ЛЕНТЫ НЕТ, и код обязан это учитывать (§4.4): частоты
ключей на замороженном корпусе — `published` 4067, `published_at_raw` 76 при
4138 записях, а у записей программного интерфейса ключа `title` нет вовсе.
`updated` (90 записей) в список НЕ входит намеренно: это дата изменения, и в
каскад она не входит по тому же доводу, по какому туда не входит
`dateModified`. `lastmod` карт сайта — тоже не дата публикации: этап 1 объявил
обратное, и §4.4 это решение ОТМЕНЯЕТ."""


def _listing_values(listing_payload: Mapping[str, Any] | None) -> list[str]:
    if listing_payload is None:
        return []
    return [
        value.strip()
        for key in LISTING_DATE_KEYS
        if isinstance(value := listing_payload.get(key), str) and value.strip()
    ]


RESPONSE_DATE_HEADER: Final[str] = "last-modified"
"""Заголовок ответа — ПОСЛЕДНИЙ шаг перед отказом. Имя сравнивается в нижнем
регистре: заголовки HTTP регистронезависимы, а в `fetch.response_headers`
прогона-4 они записаны как пришли."""


def _response_header_values(response_headers: Mapping[str, str] | None) -> list[str]:
    if response_headers is None:
        return []
    return [
        value.strip()
        for name, value in response_headers.items()
        if name.strip().lower() == RESPONSE_DATE_HEADER and value.strip()
    ]


def extract_published_at(
    body: bytes,
    *,
    fetched_at: datetime,
    listing_payload: Mapping[str, Any] | None = None,
    response_headers: Mapping[str, str] | None = None,
    naive_later_than_fetch: NaiveLaterThanFetch = NaiveLaterThanFetch.ACCEPT,
) -> DateCascadeResult:
    """Каскад даты для одного тела. `fetched_at` — момент загрузки тела.

    ПОРЯДОК ВНУТРИ ШАГА НАЗВАН, ПОТОМУ ЧТО ОН МЕНЯЕТ ЧИСЛО. Сначала из значений
    шага берётся ПОЗДНЕЕ (§2.1), и уже к нему применяется проверка
    правдоподобия; отвергнутое значение не заменяется более ранним значением
    ТОГО ЖЕ шага, а уводит каскад на СЛЕДУЮЩИЙ шаг.

    Порядок проверен прогоном, а не выбран: повторный разбор всех 13 325 тел
    тома `orion4_blobs` (21.08.2026) даёт при нём ровно **5** страниц, где
    значение каскада отвергнуто как «позже загрузки» — то самое число, которое
    §10.3 называет для прочтения «единственное значение, которое вернул бы
    каскад §4.1» (`biz.cnews.ru` 3, `xakep.ru` 1, `dexpose.io` 1). Обратный
    порядок воскресил бы на `dexpose.io` соседнее значение
    `2026-08-19T09:01:32+00:00`, и страница перестала бы числиться дефектной —
    то есть выбор порядка меняет публикуемое число, а не только внутренность."""
    tree = lxml.html.fromstring(body)
    json_ld_dates = _json_ld_values(tree)
    steps: list[tuple[CascadeStep, list[str]]] = [
        (CascadeStep.JSON_LD, json_ld_dates),
        (CascadeStep.META_ARTICLE_PUBLISHED_TIME, _meta_values(tree)),
        (CascadeStep.ITEMPROP, _itemprop_values(tree)),
        (CascadeStep.FEED, _listing_values(listing_payload)),
        (CascadeStep.RESPONSE_HEADER, _response_header_values(response_headers)),
    ]
    rejected: list[RejectedValue] = []
    date_modified_seen = bool(_json_ld_values(tree, key="dateModified"))
    distinct_days = tuple(
        sorted({_as_utc(moment).date() for raw in json_ld_dates if (moment := _parse(raw))})
    )
    # ЕДИНИЦА СЧЁТА — КАЛЕНДАРНЫЙ ДЕНЬ UTC, а не строка и не момент. На
    # прогоне-4 одна и та же величина равна 162 по строкам, 135 по моментам и
    # 105 по дням (§10.3): подмена единицы выглядит уточнением, а меняет
    # публикуемое число в полтора раза.
    self_contradictory = len(distinct_days) > 1
    for step, raw_values in steps:
        candidates = [(raw, moment) for raw in raw_values if (moment := _parse(raw))]
        chosen = _latest(candidates)
        if chosen is None:
            continue
        raw_value, moment = chosen
        reason = _implausible(moment, fetched_at, naive_later_than_fetch)
        if reason is not None:
            rejected.append(
                RejectedValue(raw_value=raw_value, step=step, reason=reason, parsed=moment)
            )
            continue
        return DateCascadeResult(
            published_at=moment,
            step=step,
            raw_value=raw_value,
            rejected=tuple(rejected),
            self_contradictory=self_contradictory,
            distinct_days=distinct_days,
            date_modified_seen=date_modified_seen,
        )
    return DateCascadeResult(
        published_at=None,
        step=None,
        raw_value=None,
        rejected=tuple(rejected),
        refusal=Refusal.NOT_FOUND_IN_ANY_STEP,
        self_contradictory=self_contradictory,
        distinct_days=distinct_days,
        date_modified_seen=date_modified_seen,
    )


class TrafilaturaMode(StrEnum):
    """Режим извлечения — ПАРАМЕТР, а не решение кода.

    `LIBRARY_DEFAULT` — умолчание библиотеки (`favor_precision=False`),
    `FAVOR_PRECISION` — режим точности. Что из двух брать, решает **вопрос 7
    пилота** (§14.2) на разметке эталона; в качестве режимы не мерялись ни разу.
    Известны ровно две величины, и они тянут в разные стороны: точность дешевле
    в 3,3 раза (43,29 против 143,48 мс медианы — прогон-4, выборка 200
    публикаций, §10.1) и она же дала 2 пустых вывода против нуля у умолчания
    (замер 17.08.2026), то есть купленное время оплачено отказами по `НЕПУСТО`.

    Умолчания у аргумента `mode` НЕТ намеренно: умолчание в сигнатуре — это
    ответ на вопрос 7, записанный там, где его никто не прочтёт."""

    LIBRARY_DEFAULT = "library_default"
    FAVOR_PRECISION = "favor_precision"


class MainBlock(StrEnum):
    """Чем оказался ОСНОВНОЙ БЛОК страницы — тот, внутри которого метрика
    границ ищет отрезок (§2.2).

    Значения — классы кандидатов каскада-Р плюс запасной `body`. Запасной
    назван отдельным значением, а не «`body` как все прочие», по прямому
    требованию §2.2: любая метрика «внутри основного блока» на такой странице
    считает страницу целиком — вместе с меню, подвалом и блоком «читайте
    также», — и обязана объявить, что она делает."""

    ARTICLE = "article"
    MAIN = "main"
    ROLE_MAIN = "role_main"
    FALLBACK_BODY = "fallback_body"


@dataclass(frozen=True)
class TextExtractionResult:
    """Что извлекатель увидел на странице, а не только что он вернул."""

    text: str
    """Извлечённый текст — плоский `txt`, без комментариев. Пустая строка
    означает пустой вывод библиотеки, то есть отказ по метрике `НЕПУСТО`."""

    mode: TrafilaturaMode
    main_block: MainBlock

    first_paragraph: str | None
    """Первый `<p>` основного блока — начало отрезка СЕМЕЙСТВА А, то есть прокси,
    которым снят БАЗОВЫЙ УРОВЕНЬ метрики `ГРАНИЦЫ`, а не отрезок самой метрики.

    Разница названа, потому что подмена молчалива: §2.2 определяет `ГРАНИЦЫ` как
    «текст начался первым и кончился последним РАЗМЕЧЕННЫМ предложением», то есть
    по эталону разметчика. Разметки пока нет, и базовый уровень снят по `<p>`;
    когда она появится, метрика пойдёт по разметчику, а это поле останется тем,
    чем было, — входом прокси-замера."""

    last_paragraph: str | None
    """Последний `<p>` основного блока — конец того же прокси-отрезка."""

    @property
    def boundary_segment_missing(self) -> bool:
        """Нет ли на странице прокси-отрезка семейства А — ни первого, ни
        последнего `<p>`.

        Истина означает НЕУДАЧУ метрики, а не отсутствие данных: страница без
        отрезка из знаменателя не выводится (§2.2). Признак возвращается
        отдельно от `main_block_recognized`, потому что это разные отказы —
        блок может быть опознан, а `<p>` в нём не оказаться (7,62% страниц
        прогона-4; 6,76%, если считать без запасного `body`)."""
        return self.first_paragraph is None or self.last_paragraph is None

    @property
    def paragraph_count(self) -> int:
        """Число абзацев — НЕПУСТЫЕ СТРОКИ хранимого текста.

        Единица счёта названа потому, что естественных прочтений у абзаца
        несколько и они расходятся почти на каждой странице (97,76% страниц
        прогона-4, медиана отношения ×2,49, p90 ×9,00 — §2.2). Здесь считается
        НАШ вывод, а не теги `<p>` страницы: это разные числа на одном и том же
        теле.

        Вердикта у величины нет: метрика по числу абзацев убрана из §2.2 —
        она обходится текстом «первое предложение + строки из одного символа +
        последнее» (218 знаков вместо 6523 при всех порогах, равных единице), а
        эталонное определение абзаца несогласуемо. Величина остаётся
        наблюдением для диагностики."""
        return len([line for line in self.text.splitlines() if line.strip()])

    @property
    def word_count(self) -> int:
        """Число видимых слов ХРАНИМОГО текста — числитель метрики `ОБЪЁМ`.

        Единица счёта — слово: последовательность непробельных знаков. Над
        нашим выводом операции очищения нет вовсе (§4.2.1), поэтому «видимые
        слова» и «слова извлечённого текста» здесь одно и то же: невидимого в
        плоском `txt` не бывает.

        ЗНАМЕНАТЕЛЬ `ОБЪЁМ` ЭТИМ ЧИСЛОМ НЕ СЧИТАЕТСЯ. Он — слова видимого текста
        МЕЖДУ ГРАНИЦАМИ размеченной страницы (§2.2), то есть требует эталона, а
        операциональное определение видимого текста пилот обязан зафиксировать
        отдельно (§14.3): разные определения дают от 0,842 до 0,896."""
        return len(self.text.split())

    @property
    def main_block_recognized(self) -> bool:
        """Опознан ли основной блок хоть одним классом каскада-Р.

        Ложь означает «основного блока на странице НЕТ», а не «он оказался
        `body`»: метрика, считающая что-либо «внутри основного блока», на такой
        странице считает страницу целиком (§2.2). Признак возвращается наружу
        затем, чтобы замер мог назвать эти страницы, а не усреднить их с
        остальными."""
        return self.main_block is not MainBlock.FALLBACK_BODY


def _document_tree(body: bytes) -> lxml.html.HtmlElement:
    """Дерево документа для КАСКАДА-Р И ОТРЕЗКА — то самое, из которого
    `trafilatura` берёт текст.

    ПОЧЕМУ НЕ `lxml.html.fromstring`, КОТОРЫМ СТРОИТ ДЕРЕВО КАСКАД ДАТЫ.
    Короткий тег кодировки HTML5 (`<meta charset="utf-8">`) libxml2 не читает —
    он знает только длинную форму `http-equiv="Content-Type"`, — и на таких
    страницах текст узлов выходит крокозябрами. Каскаду даты это безразлично
    (даты в ASCII), а отрезку `ГРАНИЦ` — нет: наш текст и текст `<p>` оказались
    бы в разных кодировках, и сравнение по 10 словам не совпало бы НИКОГДА.
    Цена замерена: текст первого `<p>` у двух деревьев расходится на **325
    страницах прогона-4 (2,44%)** — повторный разбор всех 13 325 тел
    `orion4_blobs`, единица счёта — страница, замер 21.08.2026.

    ЗА КАСКАД-Р ПЛАТИТЬ НЕ ПРИХОДИТСЯ, И ЭТО ЗАМЕРЕНО, А НЕ ОБЕЩАНО. Тем же
    прогоном опознание основного блока у двух деревьев совпало на ВСЕХ 13 325
    страницах: `article` 8975 (67,35%), `main` 2297, `*[role=main]` 86,
    запасной `body` 1967 (14,76%), расхождений ноль. То есть замена дерева
    меняет кодировку отрезка и НЕ меняет ни одного числа §10.5.

    `None` означает «тело не разметка» — отдельный исход этапа (§7), и он
    ОТКАЗ, а не пустая страница: `lxml.html.fromstring` на `{"items": []}`
    возвращает дерево из одного `<span>`, то есть без отказа такое тело
    неотличимо от статьи без разметки."""
    tree = load_html(body)
    if tree is None:
        raise ValueError("тело не разбирается в дерево документа (исход «тело не разметка», §7)")
    return tree


NON_TEXT_TAGS: Final[frozenset[str]] = frozenset({"script", "style"})
"""Узлы, чей текст видимым не является. Набор — ДОСЛОВНО производственный
`_NON_TEXT_TAGS` этапа 1 (`orion_aggregator.fetching.classify`)."""


def _visible_text_length(tree: lxml.html.HtmlElement) -> int:
    """Длина видимого текста поддерева — ПРОИЗВОДСТВЕННОЕ правило этапа 1,
    повторённое здесь потому, что пилот считает числа в контейнере без пакета
    проекта (сторож равенства — сцена
    `test_the_visible_text_rule_is_the_one_the_cascade_numbers_were_measured_with`).

    ЭТО НЕ «ВИДИМЫЙ ТЕКСТ» §2.2, И ПОДМЕНА ЗДЕСЬ МОЛЧАЛИВА. §2.2 определяет
    видимый текст иначе — минус `script`, `style`, `noscript`, `nav`, `aside`,
    `footer`, `header`, `form` и узлы с `hidden`/`aria-hidden` — и служит то
    определение ЗНАМЕНАТЕЛЮ `ОБЪЁМ`, а не отбору кандидатов. Каскад-Р
    восстановлен на прогоне-3 и переснят на прогоне-4 именно с этой меркой
    (§10.5), и заменить её «более правильной» — значит перестать воспроизводить
    67,35% / 14,76% / 68,36%, не уронив при этом ни одной проверки, кроме
    названной.

    `.tail` берётся у всех узлов, включая вычитаемые: текст ПОСЛЕ `</script>`
    принадлежит родителю. `element.tag` бывает не строкой (комментарий,
    инструкция обработки) — отсюда проверка типа."""
    return len(_visible_text(tree, NON_TEXT_TAGS))


def _visible_text(tree: lxml.html.HtmlElement, excluded: frozenset[str]) -> str:
    """Видимый текст поддерева со схлопнутыми пробелами — тело правила выше.

    Вынесено из `_visible_text_length` ради определителя письменности: ему
    нужен сам текст, а не его длина, и вычитаемый набор у него другой (§10.4
    перебирает три определения текста). Правило при этом ОДНО, и это важнее
    удобства: разойдись они — доля `article` 67,35% считалась бы одной меркой,
    а письменность другой, и обе назывались бы «видимым текстом»."""
    chunks: list[str] = []
    for element in tree.iter():
        tag = element.tag
        visible = not (isinstance(tag, str) and tag.lower() in excluded)
        if visible and element.text:
            chunks.append(element.text)
        if element.tail:
            chunks.append(element.tail)
    return " ".join("".join(chunks).split())


def _candidates(tree: lxml.html.HtmlElement, block: MainBlock) -> list[lxml.html.HtmlElement]:
    """Кандидаты одного класса, в порядке документа.

    Классов ТРИ, и четвёртого в наборе нет: `*[itemprop~=articleBody]`
    добавить соблазнительно, но каскад-Р восстановлен перебором 16 сочетаний
    именно в этом составе, и добавка перестала бы воспроизводить два
    опубликованных числа прогона-3 до второго знака (§10.5)."""
    if block is MainBlock.ARTICLE:
        return list(tree.iter("article"))
    if block is MainBlock.MAIN:
        return list(tree.iter("main"))
    return list(tree.xpath("//*[@role='main']"))


def _main_block(tree: lxml.html.HtmlElement) -> tuple[MainBlock, lxml.html.HtmlElement]:
    """КАСКАД-Р, ВЫПИСАННЫЙ ДОСЛОВНО: кандидаты `article` → `main` →
    `*[role=main]`, берётся ПЕРВЫЙ кандидат класса, у которого длина видимого
    текста поддерева больше нуля; иначе запасной `body`.

    Правило записано в код дословно потому, что доля «основной блок опознан как
    `<article>`» без названного правила значения не имеет: на одном и том же
    прогоне-4 прочтение «`article` берётся всегда» даёт **68,36%**, «кандидат
    обязан нести `<p>`» — 62,27%, «`article` берётся, только если он на
    странице один» — 47,44%, «самый объёмный кандидат по видимому тексту» —
    16,12%, а каскад-Р — **67,35%** (§10.2, §10.5). Четыре прочтения одной
    фразы расходятся вчетверо.

    Что даёт каскад-Р на прогоне-4 (13 325 публикаций, единица счёта —
    страница, замер 19.08.2026, §10.5): `article` — 67,35% (8975), запасной
    `body` — 14,76% (1967), ни одного `<p>` в блоке — 7,62% (1015), то же без
    запасного `body` — 6,76% (901). Все четыре числа воспроизведены здешним
    кодом повторным разбором всех 13 325 тел `orion4_blobs` 21.08.2026.

    ЗАПАСНОЙ `body` — НЕ «ТОТ ЖЕ БЛОК, ТОЛЬКО ШИРЕ»: на каждой седьмой странице
    «внутри основного блока» означает «на всей странице», и результат обязан
    это назвать (`main_block_recognized`, §2.2)."""
    for block in (MainBlock.ARTICLE, MainBlock.MAIN, MainBlock.ROLE_MAIN):
        for element in _candidates(tree, block):
            if _visible_text_length(element) > 0:
                return block, element
    body = tree.xpath("//body")
    return MainBlock.FALLBACK_BODY, (body[0] if body else tree)


def _extracted(body: bytes, mode: TrafilaturaMode) -> str:
    """ВЫЗОВ БИБЛИОТЕКИ, ВЫПИСАННЫЙ §4.2.1 ДОСЛОВНО.

    ПЕРЕОПРЕДЕЛЕНИЕ УМОЛЧАНИЯ ЗДЕСЬ РОВНО ОДНО — `include_comments`, и поимённо
    передаётся только оно. Четыре умолчания оставлены ОСОЗНАННО и потому названы
    комментарием в самом вызове: осознанно оставленное умолчание и невыбранное
    выглядят в коде одинаково, а разницу между ними восстанавливает только
    комментарий (§4.2.1).

    `favor_precision` переопределением НЕ является — это параметр пилота
    (вопрос 7, §14.2): при `LIBRARY_DEFAULT` он равен умолчанию библиотеки, и
    выбор между режимами делает разметка эталона, а не эта строка.

    `output_format` не передаётся вовсе, и это решение заказчика от 18.08.2026,
    а не умолчание: markdown был выбран утром того же дня и отменён вечером
    (§4.2.1). Формат в задание пилота не входит (§14.3)."""
    text = trafilatura.extract(
        body,
        include_comments=False,  # ПЕРЕОПРЕДЕЛЕНИЕ: умолчание библиотеки True
        favor_precision=mode is TrafilaturaMode.FAVOR_PRECISION,
        # output_format не передаётся: умолчание "txt" и есть наш выбор
        # include_links=False, include_tables=True, include_images=False —
        # умолчания, оставлены осознанно
    )
    return text or ""


def _boundary_paragraphs(block: lxml.html.HtmlElement) -> tuple[str | None, str | None]:
    """Первый и последний `<p>` основного блока — отрезок семейства А (§10.5).

    СЕМЕЙСТВО А ВЫБРАНО РЕШЕНИЕМ ЗАКАЗЧИКА 22.08.2026 базовым уровнем `ГРАНИЦЫ`
    (§2.2, §14.3): 0,0867 [0,0819; 0,0915] против 0,0451 у семейства С. То есть
    эта функция считает не «одно из перебранных прочтений», а выбранное правило
    этапа; менять его исполнитель не вправе. Семейство С (отрезок — предложения
    блока не короче десяти слов) осталось контролем и в коде не реализовано.

    Правило записано дословно и без добавок: берутся ПЕРВЫЙ и ПОСЛЕДНИЙ теги
    `<p>`, а не «первый содержательный» — порог содержательности принадлежит
    семейству С, и §10.5 перебирал прочтения отдельно (3 порога × 2 источника
    отрезка × 5 способов сравнения). Текст отдаётся со схлопнутыми пробелами:
    сравнение по 10 словам делает замер — четвёртая развилка правила А, и в
    коде её пока нет вовсе, потому что метрику `ГРАНИЦЫ` ещё никто не считает
    (задача 9 плана).

    `(None, None)` означает «отрезка нет» — страница без него считается
    НЕУДАЧЕЙ и из знаменателя не выводится (прямое требование §2.2)."""
    paragraphs = block.xpath(".//p")
    if not paragraphs:
        return None, None
    return (
        " ".join(paragraphs[0].text_content().split()),
        " ".join(paragraphs[-1].text_content().split()),
    )


def extract_text(body: bytes, *, mode: TrafilaturaMode) -> TextExtractionResult:
    """Извлечение текста для одного тела. `mode` — без умолчания (вопрос 7)."""
    tree = _document_tree(body)
    block, element = _main_block(tree)
    first_paragraph, last_paragraph = _boundary_paragraphs(element)
    return TextExtractionResult(
        text=_extracted(body, mode),
        mode=mode,
        main_block=block,
        first_paragraph=first_paragraph,
        last_paragraph=last_paragraph,
    )


INVISIBLE_TAGS: Final[tuple[str, ...]] = (
    "script",
    "style",
    "noscript",
    "nav",
    "aside",
    "footer",
    "header",
    "form",
)
"""Узлы, снимаемые перед счётом видимого текста — набор §2.2 ДОСЛОВНО.

ЭТО НЕ `NON_TEXT_TAGS`, И ПОДМЕНА ЗДЕСЬ МОЛЧАЛИВА. `NON_TEXT_TAGS` — правило
ЭТАПА 1 (`script`, `style`), повторённое в этом файле для каскада-Р. §2.2
определяет видимый текст иначе и шире, и знаменатель объёма считается именно им.
Сцены каскада-Р и сцены потери структурных узлов опираются на РАЗНЫЕ наборы, и
это намеренно."""


STRUCTURAL_TAGS: Final[tuple[str, ...]] = (
    "pre",
    "code",
    "figcaption",
    "td",
    "th",
    "li",
    "blockquote",
    "dt",
    "dd",
)
"""Узлы, чья потеря разобрана 22.08.2026 (отчёт пилота §10.5).

Набор не «все теги подряд»: сюда входит то, что `trafilatura` теряет ЗАМЕТНО
чаще прочего, и то, что для агрегатора киберугроз является содержанием —
блоки кода, подписи, ячейки таблиц, пункты списков. `p` сюда НЕ входит: его
потери на 42,15% объёма объясняются не выпадением, а тем, что в основной блок
попала навигация (см. развилку «знаменатель врёт / потеряно содержание»)."""

LOST_COVERAGE_THRESHOLD: Final[float] = 0.5
"""Узел считается потерянным, если в выводе нашлось МЕНЬШЕ этой доли его троек.

Тройки, а не отдельные слова: по словам совпадение случайно (слово «the» есть
везде), по целому тексту — слишком строго, потому что `trafilatura` схлопывает
пробелы и переносы внутри узла. Порог 0,5 проверен на ложные потери: из 159
недоехавших кусков выборки лишь 16 (10,06%) имеют покрытие по отдельным словам
≥0,80 — то есть правило выдумывает потери не более чем на десятую часть."""

MIN_NODE_WORDS: Final[int] = 3
"""Узлы короче трёх слов не рассматриваются: тройку слов из них не составить."""

INDICATOR_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"\b(?:\d{1,3}\.){3}\d{1,3}\b"  # IPv4
    r"|\b[a-fA-F0-9]{32,64}\b"  # MD5 / SHA-1 / SHA-256
    r"|\bCVE-\d{4}-\d{4,7}\b"
    r"|https?://\S+",
)
"""Признак индикатора компрометации в тексте узла.

Прочтение НАЗВАНО и заведомо грубое: адрес IPv4, хеш длиной 32–64 знака,
идентификатор CVE или адрес http(s). Оно ловит и безобидную ссылку в тексте —
это ПЕРЕОЦЕНКА, а не недооценка, и для решения «что нельзя терять» ошибаться в
эту сторону дешевле. Точный разбор индикаторов — предмет отдельного этапа, не
этого замера."""


@dataclass(frozen=True)
class LostNode:
    """Структурный узел основного блока, не доехавший до извлечённого текста."""

    kind: str
    """Тег узла — один из `STRUCTURAL_TAGS`."""

    text: str
    """Текст узла со схлопнутыми пробелами."""

    words: int
    """Слов в узле."""

    link_density: float
    """Слова внутри `<a>` к словам узла — то, чем содержание отличается от меню.

    Число нужно не для красоты: у потерянных `li` корпуса 33,8% слов сидят в
    узлах с плотностью ≥0,8, и удержание без этого признака вернуло бы в текст
    навигацию, сменив недобор на перебор (замер 22.08.2026)."""

    carries_indicator: bool
    """Несёт ли узел признак индикатора компрометации (`INDICATOR_PATTERN`)."""


def _word_trigrams(text: str) -> set[tuple[str, ...]]:
    """Тройки подряд идущих слов в нижнем регистре."""
    words = [match.group(0).lower() for match in re.finditer(r"\w+", text, re.UNICODE)]
    if len(words) < 3:
        return set()
    return {tuple(words[index : index + 3]) for index in range(len(words) - 2)}


def _visible_clone(block: lxml.html.HtmlElement) -> lxml.html.HtmlElement:
    """Копия блока без узлов, невидимых по §2.2.

    Копия, а не сам блок: удаление шло бы по дереву, которым пользуются
    соседние замеры, и портило бы их молча."""
    clone = copy.deepcopy(block)
    for tag in INVISIBLE_TAGS:
        for node in clone.xpath(f".//{tag}"):
            parent = node.getparent()
            if parent is not None:
                parent.remove(node)
    for node in clone.xpath(".//*[@hidden] | .//*[@aria-hidden='true']"):
        parent = node.getparent()
        if parent is not None:
            parent.remove(node)
    return clone


def _outermost(nodes: list[lxml.html.HtmlElement]) -> list[lxml.html.HtmlElement]:
    """Из набора узлов оставить только внешние, сняв вложенные.

    `<pre><code>…</code></pre>` — ОДИН узел, а не два. Без этого слова
    считались бы дважды, и отдача правила удержания вышла бы завышенной вдвое;
    дефект найден осмотром живого тела 22.08.2026, до прогона по корпусу."""
    known = {id(node) for node in nodes}
    outer: list[lxml.html.HtmlElement] = []
    for node in nodes:
        parent = node.getparent()
        nested = False
        while parent is not None:
            if id(parent) in known:
                nested = True
                break
            parent = parent.getparent()
        if not nested:
            outer.append(node)
    return outer


RETAINED_KINDS: Final[tuple[str, ...]] = ("pre", "code", "figcaption", "td", "th")
"""Роды узлов, возвращаемых в текст БЕЗУСЛОВНО — правило H, выбранное замером.

Отбор не по вкусу: перебраны девять правил на всех 13 280 страницах корпуса с
отношением (замер 22.08.2026). У этих родов «знаменатель врёт» недоступно как
объяснение — среди потерянных слов `pre`/`code` на узлы с плотностью ссылок ≥0,8
приходится 24 из 197 536 (0,0%), у `figcaption` 459 из 107 891 (0,4%)."""

MAX_LINK_DENSITY: Final[float] = 0.3
"""Порог плотности ссылок, ниже которого пункт списка считается содержанием.

`li` в набор безусловных не входит: треть его потерянных слов корпуса сидит в
узлах с плотностью ≥0,8, то есть в навигации, и ковровый возврат сменил бы
недобор на перебор. Порог 0,3 — часть выбранного правила, а не круглое число из
головы: при нём правило H даёт 331 страницу в коридор против 19 испорченных."""


def _retained(node: LostNode) -> bool:
    """ПРАВИЛО H целиком: узел содержательного рода ИЛИ узел с индикатором.

    Ветка «или индикатор» стоит первой не для скорости, а потому что она —
    предмет проекта: она добирает 8 страниц, которых не берёт остальное правило,
    и доводит спасение страниц с индикаторами с 304 до **312 из 312**."""
    if node.carries_indicator:
        return True
    if node.kind in RETAINED_KINDS:
        return True
    return node.kind == "li" and node.link_density < MAX_LINK_DENSITY


def _lost_from(block: lxml.html.HtmlElement, text: str) -> tuple[LostNode, ...]:
    """Потерянные узлы блока при уже извлечённом тексте.

    Отдельно от `lost_structural_nodes`, чтобы удержание не извлекало текст
    ВТОРОЙ раз: круг по корпусу стоит ≈44 минуты (§10.1), и второе извлечение
    удвоило бы его молча."""
    extracted = _word_trigrams(text)
    clone = _visible_clone(block)
    candidates: list[lxml.html.HtmlElement] = []
    for tag in STRUCTURAL_TAGS:
        candidates.extend(clone.xpath(f".//{tag}"))

    lost: list[LostNode] = []
    for node in _outermost(candidates):
        node_text = " ".join(node.text_content().split())
        words = node_text.split()
        if len(words) < MIN_NODE_WORDS:
            continue
        trigrams = _word_trigrams(node_text)
        if not trigrams:
            continue
        if len(trigrams & extracted) / len(trigrams) >= LOST_COVERAGE_THRESHOLD:
            continue
        link_words = sum(len(anchor.text_content().split()) for anchor in node.xpath(".//a"))
        tag_name = node.tag if isinstance(node.tag, str) else "?"
        lost.append(
            LostNode(
                kind=tag_name,
                text=node_text,
                words=len(words),
                link_density=link_words / len(words),
                carries_indicator=bool(INDICATOR_PATTERN.search(node_text)),
            )
        )
    return tuple(lost)


def retained_structural_nodes(body: bytes, *, mode: TrafilaturaMode) -> tuple[LostNode, ...]:
    """Потерянные узлы, которые правило H велит вернуть. Порядок — документный."""
    return tuple(node for node in lost_structural_nodes(body, mode=mode) if _retained(node))


def retained_text(body: bytes, *, mode: TrafilaturaMode) -> str:
    """Извлечённый текст, дополненный удержанными узлами.

    МЕСТО ВСТАВКИ — НАЗВАННЫЙ ВЫБОР, А НЕ УМОЛЧАНИЕ. Узлы дописываются В КОНЕЦ,
    в документном порядке между собой; исходный текст не трогается вовсе. Выбор
    дешёвый и обратимый, но не бесплатный: последний абзац вывода меняется, а по
    нему считается «конец» метрики `ГРАНИЦЫ` (§10.5). **Цена этого не замерена**
    — вопрос записан задаче 9, а не умолчан.

    Вставка в документном ПОРЯДКЕ вместо дописывания в конец потребовала бы
    знать, куда в плоском тексте попадает узел, а этого знания у нас нет: связь
    между узлом дерева и местом в выводе `trafilatura` не отдаёт."""
    tree = _document_tree(body)
    _, block = _main_block(tree)
    text = extract_text(body, mode=mode).text
    nodes = [node for node in _lost_from(block, text) if _retained(node)]
    if not nodes:
        return text
    return "\n".join([text, *(node.text for node in nodes)])


def lost_structural_nodes(body: bytes, *, mode: TrafilaturaMode) -> tuple[LostNode, ...]:
    """Структурные узлы основного блока, не доехавшие до извлечённого текста.

    ОБНАРУЖЕНИЕ, А НЕ УДЕРЖАНИЕ. Функция отвечает на вопрос «что потерялось и
    какое оно», и ничего не возвращает в текст. Решение «что из потерянного
    удерживать» — выбор с ценой, он опирается на признаки этих узлов и живёт
    отдельно; смешать их значило бы спрятать выбор внутри замера.

    Порядок узлов — документный."""
    tree = _document_tree(body)
    _, block = _main_block(tree)
    return _lost_from(block, extract_text(body, mode=mode).text)


def extract_text_in_both_modes(body: bytes) -> dict[TrafilaturaMode, TextExtractionResult]:
    """Оба режима на одном теле — вход замера, отвечающего на вопрос 7 (§14.2).

    Возвращаются ОБА вывода, а не «лучший»: сравнение режимов идёт по разметке
    эталона, и код, выбравший один из них, отнял бы у пилота его вопрос. Цена
    пары названа: полный круг по корпусу ≈44 минуты (13 325 × 198,81 мс, §10.1),
    так что снимать второй режим «когда-нибудь потом» — это второй круг, а не
    уточнение."""
    return {mode: extract_text(body, mode=mode) for mode in TrafilaturaMode}


class Script(StrEnum):
    """Письменность — одна из ШЕСТИ, которыми §10.4 считает языковой состав.

    Седьмой в наборе нет намеренно: разбивка §10.4 (латиница 95,73%, кириллица
    2,01%, хангыль 1,02%, кана 0,65%, ханьцзы 0,51%, армянская 0,08%; прогон-4,
    13 325 страниц, замер 19.08.2026) даёт в сумме 100,00% при «не опознано 0»,
    и добавка класса переписала бы все шесть долей.

    ЗДЕШНИМ ПРАВИЛОМ, ПРИ УМОЛЧАНИИ, ТА ЖЕ РАЗБИВКА ВЫХОДИТ ДРУГОЙ, И ЭТО
    НАЗВАНО, А НЕ СГЛАЖЕНО: латиница **12 710** у 273 источников, кириллица
    **268** у 9, хангыль **181** у 5, кана **88** у 6, ханьцзы **68** у 4,
    армянская **10** у 1; сумма 13 325, «не опознано» 0 (повторный разбор всех
    13 325 тел `orion4_blobs`, единица счёта — страница, замер 21.08.2026).
    Строение §10.4 воспроизводится — шесть письменностей покрывают корпус
    целиком, — а три строки из шести совпадают с ним ДОСЛОВНО: кириллица
    268 у 9, ханьцзы 68 у 4, армянская 10 у 1. Разбор расхождения — в
    `SCRIPT_RULE_OF_10_4`."""

    LATIN = "latin"
    CYRILLIC = "cyrillic"
    HANGUL = "hangul"
    KANA = "kana"
    HAN = "han"
    ARMENIAN = "armenian"


SCRIPT_RANGES: Final[Mapping[Script, tuple[tuple[int, int], ...]]] = {
    Script.LATIN: ((0x41, 0x5A), (0x61, 0x7A), (0xC0, 0x24F), (0x1E00, 0x1EFF)),
    Script.CYRILLIC: ((0x400, 0x52F),),
    Script.HANGUL: ((0x1100, 0x11FF), (0x3130, 0x318F), (0xAC00, 0xD7AF)),
    Script.KANA: ((0x3040, 0x30FF), (0x31F0, 0x31FF), (0xFF66, 0xFF9D)),
    Script.HAN: ((0x3400, 0x4DBF), (0x4E00, 0x9FFF), (0xF900, 0xFAFF)),
    Script.ARMENIAN: ((0x530, 0x58F),),
}
"""Кодовые диапазоны Unicode, по которым §10.4 разносит буквы. Границы
включительные с обеих сторон."""


def _script_of(character: str) -> Script | None:
    """Письменность одной буквы — или `None`, если она вне шести диапазонов."""
    code = ord(character)
    for script, ranges in SCRIPT_RANGES.items():
        for low, high in ranges:
            if low <= code <= high:
                return script
    return None


def _letters(text: str) -> dict[Script, int]:
    """Буквы текста, разнесённые по письменностям.

    Буквой считается знак, для которого истинно `str.isalpha()`: цифры,
    пунктуация и пробелы в знаменатель доли не входят. Буквы вне шести
    диапазонов §10.4 не считаются вовсе, и это ГРАНИЦА ЗАМЕРА, а не недосмотр:
    страница, написанная целиком, скажем, греческим или арабским, вышла бы
    отсюда с исходом «письменность не опознана». На прогоне-4 таких страниц
    нет — шесть письменностей покрывают все 13 325 (замер 21.08.2026), — но
    расширение реестра эту границу подвинет."""
    counted: dict[Script, int] = {}
    for character in text:
        if not character.isalpha():
            continue
        script = _script_of(character)
        if script is not None:
            counted[script] = counted.get(script, 0) + 1
    return counted


LATIN_WRITTEN_CODES: Final[frozenset[str]] = frozenset(
    {
        "af",
        "an",
        "br",
        "bs",
        "ca",
        "cs",
        "cy",
        "da",
        "de",
        "en",
        "eo",
        "es",
        "et",
        "eu",
        "fi",
        "fo",
        "fr",
        "ga",
        "gl",
        "hr",
        "ht",
        "hu",
        "id",
        "is",
        "it",
        "jv",
        "la",
        "lb",
        "lt",
        "lv",
        "mg",
        "ms",
        "mt",
        "nb",
        "nl",
        "nn",
        "no",
        "oc",
        "pl",
        "pt",
        "qu",
        "ro",
        "rw",
        "se",
        "sk",
        "sl",
        "sq",
        "sv",
        "sw",
        "tl",
        "tr",
        "vi",
        "vo",
        "wa",
        "xh",
        "zu",
    }
)
"""Коды языков, которые пишутся латиницей. Набор — латинописьменное
подмножество девяноста семи кодов `py3langid`; §10.4 называет своё «~45 кодов»,
здесь их 56, и разойтись на корпусе они не могут: все ДВЕНАДЦАТЬ первичных
субтегов, встреченные в атрибутах прогона-4 (`en`, `ru`, `ko`, `ja`, `pl`,
`fr`, `id`, `it`, `zh`, `hy`, `pt`, `de` — замер 21.08.2026, 11 739 страниц с
непустым атрибутом), лежат в обоих. Спорные `az` и `ku`, у которых письменность
зависит от страны, в таблицу НЕ внесены намеренно: у них исход
`CODE_OUTSIDE_THE_TABLE`, а не тихая латиница."""

LANGUAGE_SCRIPTS: Final[Mapping[str, frozenset[Script]]] = {
    **{code: frozenset({Script.LATIN}) for code in LATIN_WRITTEN_CODES},
    **{
        code: frozenset({Script.CYRILLIC})
        for code in ("ru", "uk", "bg", "sr", "be", "mk", "kk", "mn")
    },
    "ko": frozenset({Script.HANGUL}),
    "ja": frozenset({Script.KANA, Script.HAN}),
    "zh": frozenset({Script.HAN}),
    "hy": frozenset({Script.ARMENIAN}),
}
"""Какую письменность ОЖИДАЕТ код языка. Таблица выписана §10.4 дословно,
включая её оговорку: японский засчитан совпавшим и при ханьцзы, потому что
японский текст без каны — обычное дело, а без иероглифов — нет."""


class ScriptVerdict(StrEnum):
    """Чем кончилось опознание письменности — ИМЕНОВАННЫЙ исход.

    Имя нужно затем же, зачем §2.2 требует называть запасной `body` отдельным
    значением: «письменностей две» и «письменности нет» — разные вещи, и
    вычислять их из длины кортежа каждый читатель будет по-своему. Смешанная
    письменность — долг §11 (один вызов определителя даёт один код языка на всю
    страницу), и посчитать долг можно только по имени."""

    SINGLE = "single"
    MIXED = "mixed"
    NOT_RECOGNIZED = "not_recognized"


def _verdict(scripts: tuple[Script, ...]) -> ScriptVerdict:
    """Исход опознания по набору прошедших правило письменностей."""
    if not scripts:
        return ScriptVerdict.NOT_RECOGNIZED
    return ScriptVerdict.MIXED if len(scripts) > 1 else ScriptVerdict.SINGLE


class HtmlLangAgreement(StrEnum):
    """Сошлась ли подсказка `<html lang>` с письменностью текста.

    Пять исходов, а не два, потому что §10.4 считает расхождение по ДВУМ
    знаменателям и путать их нельзя: «страницы, где атрибут непуст» — 11 739, и
    «где атрибут непуст И письменность опознана». Слить `NO_ATTRIBUTE` и
    `SCRIPT_NOT_RECOGNIZED` с `DISAGREES` значило бы объявить расхождением
    1586 страниц без атрибута — вдесятеро больше, чем расхождений есть."""

    AGREES = "agrees"
    DISAGREES = "disagrees"
    NO_ATTRIBUTE = "no_attribute"
    SCRIPT_NOT_RECOGNIZED = "script_not_recognized"
    CODE_OUTSIDE_THE_TABLE = "code_outside_the_table"


def _language_code(html_lang: str | None) -> str | None:
    """Первичный субтег атрибута в нижнем регистре — `ru-RU` → `ru`.

    Разделителем считается И дефис, И подчёркивание. Подчёркивание по BCP 47
    недопустимо, но `cert.ssi.gouv.fr` пишет `fr_FR` на 40 страницах прогона-4,
    и молча потерять их значит потерять источник целиком."""
    if html_lang is None:
        return None
    return re.split(r"[-_]", html_lang.strip(), maxsplit=1)[0].lower() or None


def _agreement(code: str | None, scripts: tuple[Script, ...]) -> HtmlLangAgreement:
    """Наблюдение «подсказка против письменности» — и только наблюдение.

    Ни один исход не является отказом: §4.3 велит расхождению идти в
    наблюдения, а не в отклонение страницы."""
    if code is None:
        return HtmlLangAgreement.NO_ATTRIBUTE
    if not scripts:
        return HtmlLangAgreement.SCRIPT_NOT_RECOGNIZED
    expected = LANGUAGE_SCRIPTS.get(code)
    if expected is None:
        return HtmlLangAgreement.CODE_OUTSIDE_THE_TABLE
    if expected & set(scripts):
        return HtmlLangAgreement.AGREES
    return HtmlLangAgreement.DISAGREES


class TextForScript(StrEnum):
    """По какому тексту считается письменность. Прочтения §10.4, каждое со
    своим числом; каноническим §10.4 не объявляет ни одно.

    ЧИСЛА НИЖЕ — ЗДЕШНЕГО КОДА, а рядом в скобках то, что публикует §10.4;
    расходятся они там, где расходится правило, и разбор расхождения лежит в
    `SCRIPT_RULE_OF_10_4`. Прогон-4, 13 325 страниц, замер 21.08.2026.

    `PRODUCTION_VISIBLE` — видимый текст всей страницы производственным
    правилом этапа 1 (минус `script`/`style`): латиница **12 710** (§10.4 —
    12 756), расхождение атрибута **117 из 11 739** у 9 источников (§10.4 —
    163 у 11). `SPEC_2_2` — видимый текст §2.2 (минус ещё `noscript`, `nav`,
    `aside`, `footer`, `header`, `form` и скрытое): латиница **12 698** (§10.4
    — 12 746), расхождение **127 из 11 739** у 9 (§10.4 — 175 у 12).

    `MAIN_BLOCK` — текст основного блока **каскада-Р**: латиница **12 683**,
    расхождение **116 из 11 739** страниц с непустым атрибутом — или **116 из
    11 714** по узкому знаменателю «атрибут непуст И письменность опознана»,
    потому что здесь у **25 страниц** она не опознана. Обе породы знаменателя
    названы намеренно: §10.4 сам пишет, что документ их однажды спутал. Числа §10.4 для его третьего прочтения (12 624, 140 из
    11 581, 158 страниц) СЮДА НЕ ОТНОСЯТСЯ и подставлять их нельзя: §10.4
    берёт основной блок **каскада-1**, а прототип — каскад-Р, восстановленный
    §10.5 перебором 16 сочетаний. Это разные блоки, и разница видна сразу:
    «ни одной буквы в блоке» у каскада-1 случается на 158 страницах, у
    каскада-Р — на 25.

    `STORED` — хранимый `txt` прототипа, и **числа по нему не снимались ни
    разу**. Прочтения у §10.4 три, а не четыре, по единственной причине: мерить
    было нечем — производственного разбора этапа 2 в образе нет,
    `publication_text` пуста. Прототип препятствие снял, а §4.3 своими словами
    обозначает сегодня именно этот текст, — поэтому прочтение добавлено
    кандидатом к вопросу 8, и это ДОБАВКА, а не запись §10.4."""

    PRODUCTION_VISIBLE = "production_visible"
    SPEC_2_2 = "spec_2_2"
    MAIN_BLOCK = "main_block"
    STORED = "stored"


@dataclass(frozen=True)
class ScriptRule:
    """ПРАВИЛО ПИСЬМЕННОСТИ — ВОПРОС 8 ПИЛОТА, А НЕ РЕШЕНИЕ КОДА.

    §10.4 разводил смешанную письменность допущением «страница получает ту,
    где букв больше», и сам называет это допущением замера, а не решением
    документа. Пилот обязан записать правило алгоритмом: на каком объёме текста
    письменность считается опознанной, что делать со смешанной и что означает
    «не опознана» (задача 1, вопрос 8).

    Поэтому здесь ПАРАМЕТРЫ с названным умолчанием, а не выбор. Умолчание
    временное: оно воспроизводит прочтение, в котором сняты числа §10.4, чтобы
    смена правила была видна как смена числа, а не как смена природы материала.
    Цена выбора замерена: перебор порогов доли 0,05…0,5 по трём определениям
    текста дал от **41 до 190** расхождений атрибута с письменностью у **5…13**
    источников — разница в разы."""

    text: TextForScript = TextForScript.PRODUCTION_VISIBLE
    """Какой текст считать. Умолчание — прочтение, в котором даны ВСЕ числа
    §10.4 («Все числа выше даны в первом»)."""

    minimum_letters: int = 1
    """Сколько букв нужно, чтобы письменность считалась опознанной; сравнение
    нестрогое. Умолчание — одна буква: §10.4 читает «не опознана» как «в блоке
    ни одной буквы». При других минимумах это число не мерил никто."""

    share_threshold: float | None = None
    """Доля букв, с которой письменность попадает в ответ; `None` — правило
    замера §10.4 «та, где букв больше» (argmax).

    Порог и argmax — РАЗНЫЕ правила, а не одно с параметром: при пороге
    страница может получить НЕСКОЛЬКО письменностей сразу, и именно этим
    объясняется, почему §10.4 при пороге 0,20 насчитал хангыля 180 страниц
    против 136 при argmax."""


SCRIPT_RULE_OF_10_4: Final[ScriptRule] = ScriptRule()
"""Правило §10.4, ЗАПИСАННОЕ СЛОВАМИ ДОКУМЕНТА, — и умолчание
`detect_language`.

Умолчание тут есть, хотя у режима `trafilatura` (вопрос 7) его нет намеренно, и
разница названа: у вопроса 7 два кандидата и ни одного замера в качестве, так
что умолчание в сигнатуре стало бы ответом. Здесь умолчание ответом не
является — оно воспроизводит прочтение УЖЕ ОПУБЛИКОВАННЫХ чисел, и без него
замер сравнивал бы новые числа со старыми, не зная, чем они сняты.

**ЭТО НЕ ТОТ ЖЕ САМЫЙ СКРИПТ, КОТОРЫМ СНЯТ §10.4, И ЧАСТЬ ЕГО ЧИСЕЛ ЗДЕШНИМ
ПРАВИЛОМ НЕ ВОСПРОИЗВОДИТСЯ.** Скрипта §10.4 в репозитории нет — таблица «код
языка → письменность» и кодовые диапазоны, по его собственным словам, «зашиты в
скрипте», — то есть повторить можно только словесное описание. Повторный разбор
всех 13 325 тел `orion4_blobs` этим кодом (единица счёта — страница, замер
21.08.2026) даёт:

* **воспроизводится дословно**: знаменатель наблюдения — 11 739 страниц с
  непустым атрибутом (88,10%) и 1586 без него; кириллица 268 у 9 источников;
  ханьцзы 68 у 4; армянская 10 у 1; «кодов вне таблицы не встретилось» — 0
  страниц; два крупнейших расхождения поимённо — `buaq.net` **40** и
  `disconinja.hatenablog.com` **30**;
* **не воспроизводится**: латиница **12 710** против 12 756, хангыль **181**
  против 136, кана **88** против 87, расхождение атрибута **117** против 163 и
  **9** источников против 11.

**Разрыв объясняется целиком, и объяснение стоит того, чтобы его прочли.**
Разница по латинице ровно **46** страниц, по хангылю **45**, по кане **1** — то
есть 46 страниц, которые §10.4 отдаёт латинице, здешнее правило отдаёт местной
письменности, и ровно на этих же 46 страницах §10.4 видит расхождение с
атрибутом (`ko`, `ja`), а здешнее правило — согласие: 163 − 117 = 46. Все они
лежат в зоне равенства: у **54 страниц** корпуса ведущая письменность обгоняет
латиницу меньше чем на 0,20 доли (корейские и японские страницы наполовину
состоят из команд, кода и имён латиницей). Иными словами, два правила
расходятся не в существе, а на страницах, где письменностей поровну, — и это
ещё один довод в пользу того, что правило письменности обязан выбрать пилот
(вопрос 8), а не унаследовать код."""


NON_TEXT_TAGS_OF_2_2: Final[frozenset[str]] = NON_TEXT_TAGS | {
    "noscript",
    "nav",
    "aside",
    "footer",
    "header",
    "form",
}
"""Узлы, чей текст §2.2 видимым НЕ считает. Набор шире производственного
`NON_TEXT_TAGS` этапа 1, и §10.4 держит эти два определения врозь именно
потому, что оба зовутся «видимым текстом»."""


def _hidden(element: lxml.html.HtmlElement) -> bool:
    """Скрыт ли узел по §2.2: атрибут `hidden` либо `aria-hidden="true"`."""
    if element.get("hidden") is not None:
        return True
    aria = element.get("aria-hidden")
    return aria is not None and aria.strip().lower() == "true"


def _visible_text_of_2_2(tree: lxml.html.HtmlElement) -> str:
    """Видимый текст §2.2 — вычитаются ПОДДЕРЕВЬЯ, а не отдельные узлы.

    Разница с `_visible_text` не в наборе тегов, а в обходе: скрытый `<div>`
    прячет и всё, что внутри него, тогда как производственное правило этапа 1
    вычитает `script` и `style` поштучно (их содержимое — текстовый узел, и
    прятать там нечего). `.tail` вычтенного узла остаётся: текст ПОСЛЕ
    `</nav>` принадлежит родителю, ровно как в производственном правиле."""
    chunks: list[str] = []

    def walk(element: lxml.html.HtmlElement, dropped: bool) -> None:
        tag = element.tag
        skip = (
            dropped
            or (isinstance(tag, str) and tag.lower() in NON_TEXT_TAGS_OF_2_2)
            or _hidden(element)
        )
        if not skip and element.text:
            chunks.append(element.text)
        for child in element:
            walk(child, skip)
        if element.tail and not dropped:
            chunks.append(element.tail)

    walk(tree, False)
    return " ".join("".join(chunks).split())


def _text_for_script(tree: lxml.html.HtmlElement, stored_text: str, rule: ScriptRule) -> str:
    """Текст, по которому считается письменность, — по выбранному прочтению."""
    if rule.text is TextForScript.STORED:
        return stored_text
    if rule.text is TextForScript.MAIN_BLOCK:
        return _visible_text(_main_block(tree)[1], NON_TEXT_TAGS)
    if rule.text is TextForScript.SPEC_2_2:
        return _visible_text_of_2_2(tree)
    return _visible_text(tree, NON_TEXT_TAGS)


def _scripts(letters: Mapping[Script, int], rule: ScriptRule) -> tuple[Script, ...]:
    """Письменности страницы по правилу, в порядке убывания числа букв."""
    if sum(letters.values()) < rule.minimum_letters:
        return ()
    ordered = tuple(sorted(letters, key=lambda script: -letters[script]))
    if rule.share_threshold is None:
        return ordered[:1]
    total = sum(letters.values())
    return tuple(script for script in ordered if letters[script] / total >= rule.share_threshold)


@dataclass(frozen=True)
class LanguageResult:
    """Что определитель языка увидел на странице."""

    language: str | None
    """Код языка, который вернул `py3langid` по ХРАНИМОМУ тексту (§4.3)."""

    html_lang: str | None
    """Атрибут `<html lang>` как он есть — ПОДСКАЗКА, а не ответ (§4.3)."""

    html_lang_code: str | None
    """Первичный субтег подсказки в нижнем регистре: `ru-RU` → `ru`."""

    letters: Mapping[Script, int]
    """Буквы текста, разнесённые по шести письменностям §10.4."""

    scripts: tuple[Script, ...]
    """Письменности, прошедшие правило, по убыванию числа букв."""

    verdict: ScriptVerdict
    """Чем кончилось опознание: одна письменность, смесь или ничего."""

    rule: ScriptRule
    """Правило, которым письменность получена. Возвращается наружу потому, что
    число без названного правила здесь не значит ничего (вопрос 8)."""

    agreement: HtmlLangAgreement
    """Сошлась ли подсказка `<html lang>` с письменностью — НАБЛЮДЕНИЕ."""


def _html_lang(tree: lxml.html.HtmlElement) -> str | None:
    """Атрибут `<html lang>` первого элемента `<html>`, без правки значения."""
    for element in tree.iter("html"):
        value = element.get("lang")
        return value.strip() or None if value is not None else None
    return None


def _determined(stored_text: str) -> str | None:
    """Вердикт `py3langid` — или `None`, если хранимого текста нет вовсе."""
    if not stored_text:
        return None
    code, _ = py3langid.classify(stored_text)
    return str(code)


def detect_language(
    body: bytes,
    *,
    stored_text: str,
    rule: ScriptRule = SCRIPT_RULE_OF_10_4,
) -> LanguageResult:
    """Язык одной страницы. `stored_text` — плоский `txt` предыдущего шага."""
    tree = _document_tree(body)
    html_lang = _html_lang(tree)
    code = _language_code(html_lang)
    letters = _letters(_text_for_script(tree, stored_text, rule))
    scripts = _scripts(letters, rule)
    return LanguageResult(
        language=_determined(stored_text),
        html_lang=html_lang,
        html_lang_code=code,
        letters=letters,
        scripts=scripts,
        verdict=_verdict(scripts),
        rule=rule,
        agreement=_agreement(code, scripts),
    )


# ============================================================================
# ОТБОР ПИЛОТНОЙ ВЫБОРКИ (задача 1, шаг 1 плана этапа 2)
# ============================================================================


PILOT_SOURCE_CAP: Final[int] = 10
"""Потолок страниц одного источника в пилотной выборке (шаг 1 задачи 1).

ЭТО НЕ ТОТ ПОТОЛОК, КОТОРЫЙ СНЯТ 18.08.2026, и путать их нельзя. Снято правило
нарезки ЭТАЛОНА — «не более 10% эталона на один источник» (§3.1): эталон выносит
вердикт приёмки, и его состав обязан быть точной пропорцией корпуса, иначе
вердикт считается не о том корпусе. Пилотная выборка вердикта не выносит, долей
корпуса по ней никто не считает, а §14.1 прямо отделяет её от эталона; здешний
потолок держит РАЗНООБРАЗИЕ материала, который читают размечающие агенты, и
решения заказчика снимать его не было. Совпадение чисел (10 страниц из 100 — те
же 10%) двух правил в одно не превращает: без этой оговорки снятие одного
читается как снятие обоих.

Цена потолка названа замером, а не оговоркой: на прогоне-4 в него упирается
ровно один источник — Snyk, 1658 принятых публикаций, доля 12,44 страницы
пилота (единица счёта — публикация, знаменатель 13 325, граница замера
21.08.2026)."""


@dataclass(frozen=True)
class CorpusPage:
    """Страница корпуса так, как её видит отбор: источник, адрес, sha256 тела.

    Тела здесь нет намеренно. Отбор решает, ЧТО размечать, и от содержимого
    страницы не зависит вовсе; sha256 — адрес тела в томе (`<sha[0:2]>/
    <sha[2:4]>/<sha>.gz`), по нему тело достаётся, когда до него дойдёт дело."""

    source: str
    url: str
    content_sha256: str


def _page_key(seed: str, page: CorpusPage) -> str:
    """Ключ, по которому страницы источника выстраиваются в очередь на отбор.

    Именно `hashlib`, а не `hash()` и не `random`: встроенный `hash()` строк
    солится при каждом запуске интерпретатора (`PYTHONHASHSEED`), и выборка,
    построенная на нём, менялась бы от запуска к запуску при том же зерне —
    то есть повторимость отказала бы молча, а сцена на неё в одном процессе
    этого бы не увидела."""
    material = f"{seed}\x00{page.source}\x00{page.url}".encode()
    return hashlib.blake2b(material, digest_size=16).hexdigest()


@dataclass(frozen=True)
class SourceShare:
    """Доля одного источника: сколько у него страниц в корпусе и сколько в
    пилоте. Ноль во втором поле — не пропуск, а ОТВЕТ, и потому источники с
    нулём из перечня не выбрасываются."""

    source: str
    pages_in_corpus: int
    pages_in_pilot: int


@dataclass(frozen=True)
class PilotSample:
    """Пилотная выборка: страницы, зерно и доли ВСЕХ источников корпуса.

    ВЫБОРКА НЕ ВХОДИТ В ЭТАЛОН ИЗ 300 (§14.1). Это разные вещи и по назначению,
    и по правилам: пилотные страницы видит разработчик, эталонные он видеть не
    должен; по эталону считаются доли корпуса и выносится вердикт приёмки, по
    пилоту — ни то, ни другое. Утверждение это едет вместе с выборкой (см.
    `NOT_THE_REFERENCE_SET`), а не остаётся в плане: файл выборки переживёт и
    план, и того, кто помнит разницу."""

    seed: str
    requested: int
    cap: int
    pages: tuple[CorpusPage, ...]
    shares: tuple[SourceShare, ...]

    @property
    def sources_left_out(self) -> tuple[SourceShare, ...]:
        """Источники, не получившие НИ ОДНОЙ страницы, с их вкладом в корпус.

        На этом перечне стоит решение о довеске к выборке (шаг 1 задачи 1): без
        него оно принимается вслепую. Прикидка «13 325 / 100 = 133,25» называет
        порядок величины, но не имена — остаток раздаётся по дробным частям, и
        какая именно часть мелких источников страницу всё-таки получила,
        делением не узнаётся."""
        return tuple(share for share in self.shares if share.pages_in_pilot == 0)


def _source_key(seed: str, source: str) -> str:
    """Ключ, которым разводятся РАВНЫЕ остатки при дележе страниц.

    Равные остатки здесь не редкость, а норма: на прогоне-4 у 112 источников
    ровно по 10 принятых публикаций, у 20 — ровно по 100, то есть остаток у них
    совпадает до последнего знака (единица счёта — источник, граница замера
    21.08.2026). Разводить их порядком перечисления нельзя — он пришёл бы из
    `ORDER BY` базы и сменился бы вместе с ним; разводит зерно."""
    return hashlib.blake2b(f"{seed}\x00{source}".encode(), digest_size=16).hexdigest()


def _allocate(counts: Mapping[str, int], *, size: int, seed: str, cap: int) -> dict[str, int]:
    """Сколько страниц пилота достаётся каждому источнику.

    Способ — наибольший остаток (квота Хэйра): каждому целая часть его доли,
    остаток страниц раздаётся по убыванию дробных частей. Он выбран не за
    красоту, а за проверяемое свойство: отклонение доли источника от его вклада
    строго меньше страницы, и сцена проверяет именно это, а не «в среднем
    похоже». У равномерного случайного отбора такого свойства нет вовсе.

    ПОТОЛОК СРЕЗАЕТ, НО НЕ ТЕРЯЕТ. Источник, упёршийся в `cap`, выбывает из
    дележа, а его страницы уходят следующим по остатку — иначе выборка вышла бы
    короче заказанной, и знаменатель у всех чисел пилота стал бы неправдой
    молча. Дележ идёт кругами, потому что после выбывания упёршихся свободных
    страниц может остаться больше, чем источников, готовых взять по одной.

    Второй потолок — сам корпус: источнику нельзя дать больше страниц, чем у
    него есть, и `ceiling` берёт минимум из двух."""
    if size < 1:
        raise ValueError(f"заказано страниц: {size}; размечать в пустой выборке нечего")
    total = sum(counts.values())
    quota = {source: count * size / total for source, count in counts.items()}
    ceiling = {source: min(cap, count) for source, count in counts.items()}
    capacity = sum(ceiling.values())
    if size > capacity:
        raise ValueError(
            f"заказано страниц: {size}; корпус при потолке {cap} на источник даёт "
            f"не больше {capacity} ({len(counts)} источников)"
        )
    allocated = {source: min(int(quota[source]), ceiling[source]) for source in counts}
    remaining = size - sum(allocated.values())
    queue = sorted(
        counts,
        key=lambda source: (-(quota[source] - int(quota[source])), _source_key(seed, source)),
    )
    while remaining > 0:
        progressed = False
        for source in queue:
            if remaining == 0:
                break
            if allocated[source] < ceiling[source]:
                allocated[source] += 1
                remaining -= 1
                progressed = True
        if not progressed:
            # Недостижимо: проверка вместимости выше уже отказала бы. Выход
            # оставлен потому, что цена ошибки в рассуждении здесь — вечный
            # цикл, а не неверная выборка.
            break
    return allocated


def select_pilot_pages(
    corpus_pages: Iterable[CorpusPage],
    *,
    size: int,
    seed: str,
    cap: int = PILOT_SOURCE_CAP,
) -> PilotSample:
    """Отобрать `size` страниц корпуса зерном `seed`, не больше `cap` с одного
    источника.

    ЧИСТАЯ ФУНКЦИЯ ОТ СПИСКА ТРОЕК — это требование, а не стиль. Правило отбора
    решает, о каком материале будут числа пилота, и обязано проверяться сюитой
    на любой машине; база прогона-4 живёт в контейнере, которого на чужом клоне
    нет. Всё, что связано с базой, вынесено в `read_corpus_from_database`.

    Три свойства, за которые отвечает эта функция и каждое из которых способно
    отказать молча:

    * **пропорция** — доля источника в выборке отличается от его доли в корпусе
      меньше чем на страницу (наибольший остаток, см. `_allocate`);
    * **потолок** — не больше `cap` страниц с источника, и срезанные потолком
      страницы переходят другим, а не теряются;
    * **повторимость** — то же зерно и тот же корпус дают тот же список
      побайтово, а порядок строк на входе на результат не влияет вовсе.

    ВЫБОРКА НЕ ЯВЛЯЕТСЯ ЭТАЛОНОМ ИЗ 300 (§14.1) — см. `NOT_THE_REFERENCE_SET`."""
    pages = tuple(corpus_pages)
    by_source: dict[str, list[CorpusPage]] = {}
    for page in pages:
        by_source.setdefault(page.source, []).append(page)
    counts = {source: len(group) for source, group in by_source.items()}
    allocated = _allocate(counts, size=size, seed=seed, cap=cap)

    chosen: list[CorpusPage] = []
    for source in sorted(by_source):
        group = sorted(by_source[source], key=lambda page: (_page_key(seed, page), page.url))
        chosen.extend(group[: allocated[source]])
    shares = tuple(
        SourceShare(
            source=source,
            pages_in_corpus=counts[source],
            pages_in_pilot=allocated[source],
        )
        for source in sorted(counts, key=lambda name: (-counts[name], name))
    )
    return PilotSample(
        seed=seed,
        requested=size,
        cap=cap,
        pages=tuple(sorted(chosen, key=lambda page: (page.source, page.url))),
        shares=shares,
    )


def _corpus_lines(text: str) -> Iterable[CorpusPage]:
    for line in text.splitlines():
        if not line:
            continue
        source, url, content_sha256 = line.split("\t")
        yield CorpusPage(source=source, url=url, content_sha256=content_sha256)


def read_corpus_file(path: Path) -> tuple[CorpusPage, ...]:
    """Перечень публикаций из файла: TSV в три колонки (источник, адрес,
    sha256 тела), при расширении `.gz` — сжатый.

    Файл, а не только база, потому что отбор обязан быть повторим там, где базы
    прогона-4 нет: на чужом клоне, в сюите, в одноразовом контейнере пилота."""
    raw = path.read_bytes()
    text = (gzip.decompress(raw) if path.suffix == ".gz" else raw).decode("utf-8")
    return tuple(_corpus_lines(text))


NOT_THE_REFERENCE_SET: Final[str] = (
    "Пилотная выборка НЕ входит в эталон из 300 страниц (§14.1) и эталоном не "
    "является. Пилотные страницы видит разработчик, эталонные он видеть не должен; "
    "по эталону считаются доли корпуса и выносится вердикт приёмки этапа, по пилоту "
    "— ни то, ни другое. Потолок 10 страниц на источник здесь — правило пилота, а не "
    "снятое 18.08.2026 правило нарезки эталона «не более 10% эталона на источник»: "
    "совпадение чисел двух правил в одно не превращает."
)
"""Утверждение, которое едет ВМЕСТЕ с файлом выборки, а не остаётся в плане.

Файл переживёт план: он уедет к размечающим агентам, ляжет рядом с чужими
файлами и будет прочитан тем, кто плана не читал. Смешать пилот с эталоном —
самая дорогая ошибка, возможная в этом шаге, и заметить её потом будет уже
нечем."""


RUN_FOUR_DSN: Final[str] = "postgresql://orion:orion@127.0.0.1:55436/orion_acceptance_4"
"""База ПРИЁМОЧНОГО корпуса этапа 2 — прогона-4, порт 55436.

Порт назван здесь, а не взят из настроек проекта, намеренно: настройки ведут в
рабочую базу разработки (`orion`, порт 55432), а она отвечает на тот же запрос
той же схемой и другим материалом. Подмена корпуса рабочей базой не
самообнаруживается ничем — выборка выйдет связной, просто не о том корпусе."""

ACCEPTED_PUBLICATIONS_QUERY: Final[str] = (
    "select s.name, p.url_normalized, p.content_sha256 "
    "from publication p join sources s on s.id = p.source_id "
    "where p.outcome = 'accepted' "
    "order by s.name, p.url_normalized"
)
"""Перечень принятых публикаций прогона-4 — вход отбора.

Колонка исхода зовётся `outcome`; переименование в `fetch_outcome` — задача 2
плана этапа 2, ещё не сделанная, и до неё запрос обязан спрашивать старое имя.

Ключ источника — `sources.name`, а не `sources.id`: перечень читают люди, а uuid
прогона-4 вне его базы не значит ничего. Имя годится в ключи, потому что на этом
корпусе оно взаимно однозначно с id (замер 21.08.2026: 288 различных имён на 288
различных id). `ORDER BY` здесь для читаемости выгрузки, а не для отбора: отбор
от порядка строк не зависит вовсе, и это сторожится отдельной сценой."""


async def _fetch_corpus(dsn: str) -> tuple[CorpusPage, ...]:
    """`asyncpg` ввозится ВНУТРИ функции, а не наверху модуля.

    Прототип считает числа в одноразовом контейнере `python:3.13-slim`, где
    установлены только `trafilatura` и `py3langid` (шаг 3 задачи 1). Импорт
    наверху модуля уронил бы там ВЕСЬ прототип — при том, что база в контейнере
    не нужна вовсе: перечень туда приезжает файлом (`--corpus`)."""
    import asyncpg

    connection = await asyncpg.connect(dsn)
    try:
        rows: list[Any] = await connection.fetch(ACCEPTED_PUBLICATIONS_QUERY)
    finally:
        await connection.close()
    return tuple(
        CorpusPage(source=str(row[0]), url=str(row[1]), content_sha256=str(row[2])) for row in rows
    )


def read_corpus_from_database(dsn: str) -> tuple[CorpusPage, ...]:
    """Тонкая оболочка над базой: достать перечень и уйти.

    Тонкая — это требование, а не стиль. Правило отбора обязано проверяться
    сюитой на любой машине, а база прогона-4 живёт в контейнере, которого на
    чужом клоне нет; поэтому вся арифметика отбора лежит в чистой функции от
    списка троек, а здесь остаётся только запрос."""
    return asyncio.run(_fetch_corpus(dsn))


def sample_as_json(sample: PilotSample) -> str:
    """Выборка текстом — ровно то, что ложится в `--out`."""
    document = {
        "не_эталон": NOT_THE_REFERENCE_SET,
        "зерно": sample.seed,
        "запрошено_страниц": sample.requested,
        "отобрано_страниц": len(sample.pages),
        "потолок_на_источник": sample.cap,
        "источников_в_корпусе": len(sample.shares),
        "источников_без_единой_страницы": len(sample.sources_left_out),
        "страницы": [
            {"источник": page.source, "url": page.url, "sha256": page.content_sha256}
            for page in sample.pages
        ],
        "доли_источников": [
            {
                "источник": share.source,
                "страниц_в_корпусе": share.pages_in_corpus,
                "страниц_в_пилоте": share.pages_in_pilot,
            }
            for share in sample.shares
        ],
    }
    return json.dumps(document, ensure_ascii=False, indent=2) + "\n"


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Отбор пилотной выборки этапа 2 (задача 1, шаг 1).",
    )
    parser.add_argument("--select", type=int, required=True, help="сколько страниц отобрать")
    parser.add_argument("--seed", required=True, help="зерно отбора")
    parser.add_argument(
        "--corpus",
        type=Path,
        default=None,
        help="перечень публикаций файлом (TSV, можно .gz) вместо обращения к базе",
    )
    parser.add_argument(
        "--dsn",
        default=RUN_FOUR_DSN,
        help="база, откуда брать перечень, когда --corpus не дан; "
        "умолчание — приёмочный корпус этапа 2 (прогон-4, порт 55436)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        required=True,
        help="куда положить выборку; умолчания нет намеренно — путь, зашитый в код, "
        "привязывает инструмент к одной машине",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    corpus_pages = (
        read_corpus_file(args.corpus)
        if args.corpus is not None
        else read_corpus_from_database(args.dsn)
    )
    sample = select_pilot_pages(corpus_pages, size=args.select, seed=args.seed)
    args.out.write_text(sample_as_json(sample), encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
