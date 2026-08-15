"""Сборка списка страниц из ответа программного интерфейса источника.

ВСЁ СПЕЦИФИЧНОЕ ДЛЯ ИСТОЧНИКА — ДАННЫЕ, А НЕ КОД. Пути к массиву, адресу,
заголовку и дате приходят из `Source.parse_rules` (Р11). У предшественника
восемь источников имели зашитые в код условия, а разбор даты одного опирался на
обфусцированное имя css-класса: правка «одного источника» требовала выкладки, а
поломка правил выглядела как отсутствие новостей.

ЯЗЫК ПРАВИЛ — ПУТИ, А НЕ ВЫРАЖЕНИЯ, и это решение о безопасности, а не о
синтаксисе. Правила правит куратор в реестре, то есть строка в базе становится
входом разбора; язык, который можно «выполнить» (`eval`, импорт по имени,
JSONPath с функциями), превратил бы правку реестра в удалённое исполнение кода.
Здесь путь — точечная нотация (`data.articles`, `links.0.href`), числовой
сегмент означает индекс списка, и ничего сверх этого разобрать нельзя в
принципе.

ФОРМА ПРАВИЛ::

    {"api": {"items": "data.articles",
             "url": ["links.self", "url"],
             "title": "attributes.title",
             "published_at": "attributes.published",
             "published_at_format": "iso8601",
             "published_at_timezone": "UTC"}}

Значение любого поля может быть СПИСКОМ путей — выигрывает первый, который
разрешился в непустое значение ПРИГОДНОГО ТИПА: так покрывается вариативность
одного API без единой строки кода на источник. Про тип сказано отдельно,
потому что без него механизм не работал вовсе — см. `_first_resolved`.

ТРИ ОТСУТСТВИЯ РАЗЛИЧАЮТСЯ, потому что у предшественника все три выглядели
одинаково («сегодня новостей нет») при полноте сбора 21,4%:

1. правил для типа нет вовсе или нет обязательного ключа `url` — отказ
   `CollectionFailed(SOURCE_RULES_FAILED)`, «сломались мы»;
2. путь есть, но в конкретной записи не разрешается: у обязательного поля
   запись пропускается и считается в `skipped`, у необязательных — `None`;
3. массив нашёлся и пуст — законное «сегодня не публиковали»: `entries=[]`,
   `skipped={}`. Массив непуст, но не дал ни одной записи — поломка правил, и
   пишет её ВЫЗЫВАЮЩИЙ (`pipeline.Pipeline`): здесь она видна как пустой
   `entries` при непустом `skipped`.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, tzinfo
from email.utils import parsedate_to_datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from orion_aggregator.collectors.protocol import (
    CollectedEntry,
    CollectionFailed,
    CollectionResult,
    SkipReason,
)
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.url import resolve_link

_RULES_KEY = "api"
_URL_KEY = "url"
_ITEMS_KEY = "items"
_TITLE_KEY = "title"
_PUBLISHED_AT_KEY = "published_at"
_FORMAT_KEY = "published_at_format"
_TIMEZONE_KEY = "published_at_timezone"

_ISO8601 = "iso8601"
_RFC2822 = "rfc2822"
_EPOCH_S = "epoch_s"
_EPOCH_MS = "epoch_ms"


def resolve_path(node: Any, path: str) -> Any:
    """Значение по точечному пути или `None`.

    Числовой сегмент — индекс списка (`data.items.0.href`); пустой путь
    означает сам узел (массив лежит в корне). Любая осечка обхода
    (`KeyError`, `IndexError`, `TypeError`, нечисловой индекс) даёт `None`, а не
    исключение: путь, не разрешившийся в ОДНОЙ записи, — это свойство записи, и
    ронять из-за неё разбор всего ответа значило бы терять остальные.

    ИНДЕКС БЫВАЕТ ОТРИЦАТЕЛЬНЫМ (`links.-1.href` — последний элемент), и это
    названная возможность языка, а не побочный эффект `int()`: у ответов с
    хвостовой ссылкой «на себя» это единственный способ добраться до неё, не
    зная длины списка. Куратор вправе им пользоваться; молча оставлять такую
    возможность нельзя — язык правил читается по докстрингу.

    Отличать «ключа нет» от «значение равно `null`» здесь незачем и нечем:
    вызывающий в обоих случаях делает одно и то же — считает пропуск или
    оставляет `None`.
    """
    if not path:
        return node
    current = node
    for segment in path.split("."):
        if isinstance(current, Mapping):
            if segment not in current:
                return None
            current = current[segment]
            continue
        # `str`/`bytes` — тоже Sequence, и `"abcd".0` дало бы букву вместо
        # честного `None`: индексируются списки и кортежи, а не строки.
        if isinstance(current, Sequence) and not isinstance(current, str | bytes):
            if not segment.lstrip("-").isdigit():
                return None
            index = int(segment)
            if not -len(current) <= index < len(current):
                return None
            current = current[index]
            continue
        return None
    return current


def _first_resolved(node: Any, paths: object, *, accepts: type | tuple[type, ...] = object) -> Any:
    """Первый путь, разрешившийся в НЕПУСТОЕ значение ПРИГОДНОГО ТИПА.

    Непустое, а не «не `None`»: источник, отдающий `""` вместо отсутствующего
    адреса, иначе выигрывал бы у следующего пути списка, и запасной путь,
    заведённый ровно на этот случай, не срабатывал бы никогда. Ноль и `False`
    при этом непустыми значениями считаются — они законные значения даты
    (`epoch_s`) и флага, а не «поля нет».

    ТИП СПРАШИВАЕТ ВЫЗЫВАЮЩИЙ, и до этой правки не спрашивал никто: побеждало
    первое непустое значение ЛЮБОГО типа, поэтому объект или число на первом
    пути обгоняли годную строку на втором. Цена — не «поле пустое», а потеря
    записи ЦЕЛИКОМ: у адреса непригодное значение превращается в `no_link`, и
    запись не берётся. Ровно та форма, ради которой список путей и заведён
    (`"url": ["links.self", "url"]` у источника, где `links.self` — объект
    `{"href": …}`), механизма не получала: он молчал и терял материал.

    `accepts` — то, что вызывающий УМЕЕТ прочитать, а не «правильный тип
    вообще»: у адреса и заголовка это строка, у даты — строка либо число
    (`epoch_s`/`epoch_ms`). Пригодное значение выигрывает у непригодного,
    сколько бы путей их ни разделяло.

    НЕПРИГОДНОЕ ЗНАЧЕНИЕ ВСЁ РАВНО ВОЗВРАЩАЕТСЯ, если пригодного не нашлось ни
    по одному пути, и это не поблажка, а сохранение ПРИЧИНЫ. Вызывающий по
    непригодному значению называет пропуск: дата-объект по единственному пути —
    `date_not_parsed` («значение есть, прочитать не смогли мы»), а молчаливое
    `None` на его месте превратило бы её в `no_date` («источник дат не даёт»),
    то есть приписало бы источнику наше непонимание. Отбор по типу обязан
    менять ПОРЯДОК предпочтения, а не глушить то, что источник прислал.
    """
    unusable: Any = None
    for path in _as_paths(paths):
        value = resolve_path(node, path)
        if value is None:
            continue
        if isinstance(value, str | bytes | list | tuple | dict) and len(value) == 0:
            continue
        if isinstance(value, accepts):
            return value
        if unusable is None:
            unusable = value
    return unusable


def _as_paths(paths: object) -> list[str]:
    """Путь или список путей — к одной форме. Не-строки отбрасываются: правила
    приходят из `jsonb`, где на месте пути законно может оказаться что угодно,
    и число вместо пути обязано стоить одного нерезультативного пути, а не
    падения обхода."""
    if isinstance(paths, str):
        return [paths]
    if isinstance(paths, list):
        return [item for item in paths if isinstance(item, str)]
    return []


def _link(record: Any, url_paths: list[str]) -> str:
    """Адрес записи, ОБРЕЗАННЫЙ по краям, — или пустая строка.

    До этой функции `strip()` здесь стоял, но работал ПРЕДИКАТОМ ПУСТОТЫ: в
    `resolve_link` уходило необрезанное значение. Половина ленты выглядела
    иначе (там `strip()` не было вовсе), но цена у обеих одна — окружающий
    пробел становится частью пути: `_encode_path` кодирует его в `%20`
    (намеренно, но для ВНУТРЕННИХ пробелов), и он уезжает разом в
    `url_normalized` (ключ дедупликации) и в `url_raw`, по которому конвейер
    делает запрос. Сервер отвечает 404, исход `page_not_found` адрес не
    закрывает, тот же адрес качается заново на каждом обходе, и ни один ключ
    `SkipReason` этого не видит — в данных наша поломка разбора выглядит как
    «источник отдаёт битые ссылки».

    Обрезается ровно то, что `str.strip()` считает пробельным, — та же
    граница, что у карты сайта (`sitemap._text`) и у ленты (`feed._link`), а
    не третья своя; полный разбор, почему список не сужается до ASCII и почему
    символы нулевой ширины остаются, — в докстринге `feed._link`.

    Обрезанное значение едет и в `url_raw`: запрос уходит именно по нему.
    """
    found = _first_resolved(record, url_paths, accepts=str)
    return found.strip() if isinstance(found, str) else ""


_NAMED_FORMATS = (_ISO8601, _RFC2822, _EPOCH_S, _EPOCH_MS)
"""Четыре имени формата, которые разбирает `_parse_by_format` сам. Всё
остальное обязано быть форматом `strptime` — и обязано им БЫТЬ, а не
выглядеть."""


def _format_refusal(declared: str) -> str | None:
    """Почему объявленный формат читать нечем — или `None`, если он годен.

    ТРИ СОСТОЯНИЯ РАЗЛИЧАЮТСЯ, и различать их приходится потому, что
    `strptime` принимает формат БЕЗ единой директивы: строка `'iso-8601'`
    (опечатка в имени `iso8601`) для него — законный формат из одних литералов,
    который просто не совпадёт ни с одной датой. Отсюда две проверки, а не
    одна: имя из четырёх наших либо формат `strptime`, в котором есть хотя бы
    одна директива И все директивы ему известны.

    Директивы не перечисляются здесь СВОИМ СПИСКОМ: копия таблицы CPython
    разошлась бы с ней молча при первой же новой директиве. Вместо неё —
    проба самим `strptime` заведомо непригодной строкой: формат, который он
    сумел скомпилировать, жалуется на ДАННЫЕ (`does not match format`), а
    формат, который он не понял, — на себя (`bad directive`, `stray %%`).
    Различение по тексту сообщения названо здесь прямо, потому что это
    зависимость от чужой формулировки; сломается она ГРОМКО (годный формат
    станет названным отказом, а не молчаливым `date_not_parsed`), и сторожит
    её сцена
    `test_a_custom_strptime_format_is_accepted_and_a_bad_directive_is_not`.
    """
    if declared in _NAMED_FORMATS:
        return None
    if "%" not in declared:
        return (
            "это ни одно из имён " + ", ".join(repr(name) for name in _NAMED_FORMATS) + ", "
            "ни формат strptime (в нём нет ни одной директивы `%`)"
        )
    try:
        datetime.strptime("", declared)  # noqa: DTZ007 — проба формата, а не разбор даты
    except ValueError as error:
        if "does not match format" not in str(error):
            return f"strptime не понимает такой формат: {error}"
    return None


@dataclass(frozen=True, slots=True)
class _DateSpec:
    """Как читать дату записи: объявленный формат и объявленная зона.

    Формат и зона проверяются ОДИН РАЗ при разборе правил, а не на каждой
    записи: опечатка в имени — поломка ПРАВИЛ, и молчаливый `None` на каждой
    записи превратил бы её в «источник дат не публикует», то есть отправил бы
    куратора чинить не то.

    До этой правки так проверялась только зона, а формат не проверялся ничем:
    любое неизвестное имя уходило в `strptime` и давало `date_not_parsed` на
    КАЖДОЙ записи источника — то есть опечатка в реестре выглядела как «мы
    перестали понимать даты этого источника».
    """

    paths: list[str]
    format: str
    timezone: tzinfo | None


class ApiCollector:
    """Ответ программного интерфейса в общем контракте сборщиков.

    `settings` этому сборщику не нужны (потолки касаются карты сайта), и берёт
    он их затем же, зачем лента: сборщики строятся одинаково, и таблица выбора
    не должна знать, кому настройки нужны, — см. `FeedCollector`.
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def collect(
        self, content: bytes, base_final_url: str, rules: Mapping[str, Any]
    ) -> CollectionResult:
        """Разбирает JSON-ответ по правилам реестра.

        `base_final_url` — ФИНАЛЬНЫЙ адрес этой загрузки (после редиректов), а
        не адрес из реестра: относительные ссылки достраиваются от него (урок
        §3.5, из-за которого источник был потерян целиком).
        """
        api_rules = self._rules(rules)
        url_paths = _as_paths(api_rules.get(_URL_KEY))
        if not url_paths:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"в правилах разбора нет пути к адресу записи (ключ {_RULES_KEY}.{_URL_KEY}): "
                "без него ни одна запись не может быть взята",
            )
        date_spec = self._date_spec(api_rules)
        records = self._records(content, api_rules)

        entries: list[CollectedEntry] = []
        skipped: dict[str, int] = {}
        for record in records:
            entry = self._entry(record, base_final_url, url_paths, api_rules, date_spec, skipped)
            if entry is not None:
                entries.append(entry)
        return CollectionResult(entries=entries, skipped=skipped)

    def _rules(self, rules: Mapping[str, Any]) -> Mapping[str, Any]:
        """Раздел `api` правил источника. Его отсутствие — ОТКАЗ, а не пустой
        разбор: строка реестра, у которой правила не заполнили, обязана быть
        видна как поломка, а не как источник, который сегодня ничего не
        опубликовал."""
        section = rules.get(_RULES_KEY)
        if not isinstance(section, Mapping) or not section:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"в правилах разбора источника нет раздела {_RULES_KEY!r}: "
                "разбирать ответ программного интерфейса нечем",
            )
        return section

    def _date_spec(self, api_rules: Mapping[str, Any]) -> _DateSpec:
        declared = api_rules.get(_TIMEZONE_KEY)
        zone: tzinfo | None = None
        if isinstance(declared, str) and declared:
            try:
                zone = ZoneInfo(declared)
            except (ZoneInfoNotFoundError, ValueError) as error:
                raise CollectionFailed(
                    Outcome.SOURCE_RULES_FAILED,
                    f"в правилах разбора объявлена неизвестная зона {declared!r}: {error}",
                ) from error
        declared_format = api_rules.get(_FORMAT_KEY)
        # Не-строка и пустая строка означают «формат не объявлен» — ровно как у
        # зоны строкой выше, и по той же причине: правила приходят из `jsonb`,
        # где на месте имени законно может оказаться что угодно.
        chosen = (
            declared_format if isinstance(declared_format, str) and declared_format else _ISO8601
        )
        refusal = _format_refusal(chosen)
        if refusal is not None:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"в правилах разбора объявлен неизвестный формат даты {chosen!r}: {refusal}",
            )
        return _DateSpec(
            paths=_as_paths(api_rules.get(_PUBLISHED_AT_KEY)),
            format=chosen,
            timezone=zone,
        )

    def _records(self, content: bytes, api_rules: Mapping[str, Any]) -> Sequence[Any]:
        """Массив записей: по пути `items` либо сам корень ответа.

        `items` НЕОБЯЗАТЕЛЕН намеренно: его отсутствие или пустой путь означают
        «массив лежит в корне», и требовать его значило бы объявлять отказом
        штатную форму ответа. А вот путь, который ЕСТЬ и не привёл к массиву, —
        именно отказ: это либо опечатка куратора, либо переехавший ответ
        источника, и оба случая чинятся правкой реестра, а не молчанием.

        Победителем среди нескольких путей здесь считается первый, приведший к
        МАССИВУ, а не первый непустой (`_first_resolved`): пустой массив —
        законное «сегодня не публиковали», и правило «непустое побеждает»
        объявило бы тихий день ненайденным путём, то есть поломкой правил.

        `RecursionError` ПЕРЕХВАТЫВАЕТСЯ НАРАВНЕ С `ValueError`, и это не
        перестраховка «на всякий случай»: разборщик JSON идёт по вложенности
        рекурсией, и тело вида `[[[[…]]]]` глубиной в двадцать тысяч уровней
        роняет его именно этим исключением, а `RecursionError` — потомок
        `RuntimeError`, а не `ValueError`, то есть мимо перехвата он уходил из
        `collect` НЕ названным отказом. Цена входа при этом смехотворна: сорок
        килобайт тела — на два порядка меньше боевого `max_response_bytes`, то
        есть до потолка загрузчика такое тело не доходит и близко.
        """
        try:
            body = json.loads(content)
        except (ValueError, UnicodeDecodeError, RecursionError) as error:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"ответ источника не разбирается как JSON: {error}",
            ) from error
        paths = _as_paths(api_rules.get(_ITEMS_KEY))
        if not paths:
            if isinstance(body, list):
                return body
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"пути к массиву записей ({_RULES_KEY}.{_ITEMS_KEY}) в правилах нет, то есть "
                "массив обязан лежать в корне ответа, а в корне — "
                f"{type(body).__name__}",
            )
        for path in paths:
            node = resolve_path(body, path)
            if isinstance(node, list):
                return node
        raise CollectionFailed(
            Outcome.SOURCE_RULES_FAILED,
            f"путь к массиву записей ({_RULES_KEY}.{_ITEMS_KEY}={api_rules.get(_ITEMS_KEY)!r}) "
            "не привёл к массиву ни по одному из объявленных путей",
        )

    def _entry(
        self,
        record: Any,
        base_final_url: str,
        url_paths: list[str],
        api_rules: Mapping[str, Any],
        date_spec: _DateSpec,
        skipped: dict[str, int],
    ) -> CollectedEntry | None:
        """Одна запись ответа — или `None`, если по ней некуда идти.

        ПО ДАТЕ ЗАПИСЬ НЕ ОТБРАСЫВАЕТСЯ: у пятнадцати источников реестра с
        программным интерфейсом отсутствующая дата — норма, и выбросив такую
        запись, мы потеряли бы материал из-за отсутствующей метки времени.
        Отбрасывается только запись без пригодного адреса — по ней некуда идти.
        """
        raw_url = _link(record, url_paths)
        if not raw_url:
            _count(skipped, SkipReason.NO_LINK)
            return None
        resolved = resolve_link(base_final_url, raw_url)
        if resolved is None:
            _count(skipped, SkipReason.LINK_NOT_NORMALIZED)
            return None
        published_at, raw_date, reason = self._published_at(record, date_spec)
        if reason is not None:
            _count(skipped, reason)
        title = _first_resolved(record, _as_paths(api_rules.get(_TITLE_KEY)), accepts=str)
        return CollectedEntry(
            url_raw=raw_url,
            url_normalized=resolved,
            title=title if isinstance(title, str) else None,
            published_at=published_at,
            # Сырое значение даты — рядом с разобранным: по нему куратор чинит
            # правила, не открывая источник заново. Ключ появляется только
            # тогда, когда значение было: пустой `published_at_raw` означал бы
            # «источник прислал пустую дату», то есть ответ на незаданный
            # вопрос.
            payload={"published_at_raw": raw_date} if raw_date is not None else {},
        )

    def _published_at(
        self, record: Any, spec: _DateSpec
    ) -> tuple[datetime | None, str | None, SkipReason | None]:
        """Дата записи, её сырое значение и причина, по которой даты нет.

        Причина считается ТОЛЬКО когда путь к дате объявлен: правила без
        `published_at` означают «дату мы у этого источника не читаем», и
        считать по такой записи `no_date` значило бы отчитываться о пропуске
        того, чего мы не искали.
        """
        if not spec.paths:
            return None, None, None
        # Число здесь пригодно наравне со строкой: `epoch_s`/`epoch_ms` — это
        # именно число, а `strptime`-формат — строка.
        value = _first_resolved(record, spec.paths, accepts=(str, int, float))
        if value is None:
            return None, None, SkipReason.NO_DATE
        raw = value if isinstance(value, str) else repr(value)
        moment = _parse_declared(value, spec)
        if moment is None:
            return None, raw, SkipReason.DATE_NOT_PARSED
        return moment, raw, None


def _parse_declared(value: Any, spec: _DateSpec) -> datetime | None:
    """Значение даты по ОБЪЯВЛЕННОМУ формату. `None` — прочитать не удалось.

    Наивный результат получает объявленную зону, а без объявления не
    угадывается вовсе (Global Constraints): метка `2026-08-01T12:00:00`
    означает разное в разных часовых поясах, и подстановка UTC записала бы
    догадку как факт — со сдвигом до суток в ленте, отсортированной по дате.
    """
    moment = _parse_by_format(value, spec.format)
    if moment is None:
        return None
    if moment.tzinfo is not None:
        return moment.astimezone(UTC)
    if spec.timezone is None:
        return None
    return moment.replace(tzinfo=spec.timezone).astimezone(UTC)


def _parse_by_format(value: Any, declared: str) -> datetime | None:
    """Разбор ровно по названному формату, без перебора вариантов.

    Перебор («попробуем ISO, потом RFC, потом ещё десять») выглядит удобнее и
    ровно поэтому опасен: он ПОЧТИ ВСЕГДА что-нибудь возвращает, и день с
    месяцем меняются местами молча. Формат называет куратор, а не догадка.
    """
    if declared in (_EPOCH_S, _EPOCH_MS):
        if isinstance(value, bool) or not isinstance(value, int | float | str):
            return None
        try:
            seconds = float(value) / (1000.0 if declared == _EPOCH_MS else 1.0)
            return datetime.fromtimestamp(seconds, UTC)
        except (ValueError, OverflowError, OSError):
            return None
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if declared == _ISO8601:
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            return None
    if declared == _RFC2822:
        try:
            return parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return None
    try:
        # DTZ007 («strptime без %z») здесь подавлен осознанно: формат называет
        # КУРАТОР в реестре, дописать в чужой формат `%z` мы не можем, а
        # наивный результат не приводится молча — зону ему даёт объявленная
        # `published_at_timezone`, и без объявления `_parse_declared` возвращает
        # `None` вместо догадки (см. его докстринг).
        return datetime.strptime(text, declared)  # noqa: DTZ007
    except (ValueError, TypeError):
        return None


def _count(skipped: dict[str, int], reason: SkipReason) -> None:
    """Плюс один к причине. Ключи с нулевым значением не заводятся вовсе:
    пустой словарь значит «пропусков не было», а `{"no_date": 0}` значило бы
    «мы считали и не нашли»."""
    skipped[reason] = skipped.get(reason, 0) + 1
