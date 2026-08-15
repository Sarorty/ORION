"""Сборка списка страниц из карты сайта (sitemaps.org): `SitemapCollector`.

У предшественника карта сайта разбиралась регуляркой `<loc>([^<]+)</loc>` с
жёстким срезом `[:200]`: перенос строки внутри тега ломал разбор, индексы карт
не понимались вовсе, `.xml.gz` не распаковывался, а `lastmod` не читался — при
3 165 отказах «не удалось определить дату», хотя дата лежала в соседнем теге.

РАЗБОР ЧУЖОГО XML — ЭТО ТРИ РАЗНЫХ КЛАССА БОМБ, И ЗАКРЫВАЮТСЯ ОНИ ТРЕМЯ РАЗНЫМИ
МЕХАНИЗМАМИ. Один не заменяет другого, поэтому названы все три:

1. *Расширение сущностей* («billion laughs»: девять уровней по десять ссылок —
   гигабайт памяти из килобайта текста) и *внешние сущности* (XXE:
   `<!ENTITY xxe SYSTEM "file:///etc/passwd">` подставляет содержимое файла
   прямо в адрес). Закрываются флагами разбора: `resolve_entities=False` —
   сущности не подставляются ВООБЩЕ, `no_network=True` — за внешним ресурсом
   парсер не идёт, `load_dtd=False`/`dtd_validation=False` — внешний DTD не
   загружается, `huge_tree=False` — сняты послабления libxml2 на глубину и
   размер узлов. `no_network=True` не выставляется в `False` никогда и ни для
   какого источника.

   ЧТО ИЗ ЭТИХ ПЯТИ ФЛАГОВ СТОРОЖИТСЯ ПРОГОНОМ, А ЧТО НЕТ — сказано прямо,
   потому что молчание здесь и есть та защита, исчезновение которой
   незаметно. Сторожатся два: `resolve_entities` (сцена
   `test_an_external_entity_is_not_resolved` — снятие флага подставляет чужой
   файл в адрес, и сцена краснеет) и `huge_tree`
   (`test_a_document_deeper_than_the_parser_limit_is_a_named_refusal` — на
   документе глубиной 300 уровней снятие флага меняет названный отказ на
   успешный разбор). `no_network`, `load_dtd` и `dtd_validation` СЮИТОЙ НЕ
   СТОРОЖАТСЯ: измерено на lxml 6.1.1 / libxml2 2.14.6 — снятие каждого по
   отдельности не роняет ни одного прогона, потому что библиотека сама
   перестала ходить в сеть за внешним DTD (встроенный HTTP-клиент из libxml2
   удалён), а локальный `file://`-DTD без разрешения сущностей ничего в
   документ не подставляет. То есть сегодня их держит ПОВЕДЕНИЕ ЧУЖОЙ
   БИБЛИОТЕКИ, а не наш прогон: следующая её версия вправе это изменить, и
   изменение будет молчаливым. Флаги остаются выставленными именно поэтому —
   и поэтому же здесь стоит версия, на которой сделан замер.
2. *gz-бомба*: 64 КиБ архива из нулей разворачиваются в 64 МиБ. Распаковка
   ПОТОКОВАЯ — `GzipFile.read(cap + 1)` с потолком
   `Settings.max_decompressed_bytes`; `gzip.decompress()` не вызывается
   нигде, потому что она разворачивает всё в память ДО всякой проверки.
   Превышение — `CollectionFailed(RESPONSE_TOO_LARGE)`, то есть названный
   отказ, а не падение воркера по памяти.
3. *Вложенные индексы карт*, в том числе ссылающиеся друг на друга.
   РЕКУРСИИ ЗДЕСЬ НЕТ ВОВСЕ: контракт `collect` синхронный и без сети, поэтому
   вложенная карта возвращается записью с `payload={"kind": "sitemap"}`, а
   новую задачу обхода по ней ставит конвейер — он же считает глубину и
   упирается в `Settings.sitemap_max_depth`.

СЖАТИЕ ОПРЕДЕЛЯЕТСЯ ПО МАГИИ `\\x1f\\x8b` В НАЧАЛЕ ТЕЛА, а не по расширению
адреса и не по `Content-Type`: `httpx` сам распаковывает только транспортное
`Content-Encoding`, а `.xml.gz` приходит телом типа `application/gzip` — то
есть уже распакованным быть не может, как бы ни назывался адрес.
"""

from __future__ import annotations

import gzip
import io
import re
import zlib
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from lxml import etree

from orion_aggregator.collectors.protocol import (
    CollectedEntry,
    CollectionFailed,
    CollectionResult,
    SkipReason,
)
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.url import resolve_link

_GZIP_MAGIC = b"\x1f\x8b"

_ROOTS: Mapping[str, tuple[str, str]] = {
    # корень карты -> (тег записи, вид записи в payload)
    "urlset": ("url", "url"),
    "sitemapindex": ("sitemap", "sitemap"),
}
"""Два законных корня протокола и ничего больше. Тело с любым другим корнем —
названный отказ: страница-заглушка вместо карты, HTML-«ничего не найдено» с
кодом 200 и панель хостера — всё это приходит с кодом 200 и разбирается как
валидный XML, и молчаливый пустой разбор превратил бы их в «источник сегодня
ничего не опубликовал»."""

_DATE_ONLY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
"""«Полная дата» W3C Datetime — единственная наивная форма `lastmod`, которую
мы читаем: спецификация sitemaps.org объявляет её датой без времени, и полночь
UTC здесь — ИНТЕРПРЕТАЦИЯ ЧУЖОГО ФОРМАТА ПО ЕГО СПЕЦИФИКАЦИИ, а не молчаливое
приведение наивной метки. Форма СО ВРЕМЕНЕМ обязана нести зону (TZD) по тому же
W3C Datetime, поэтому наивная метка со временем — нарушение формата, и зона ей
не угадывается."""


class SitemapCollector:
    """Карта сайта и индекс карт в общем контракте сборщиков.

    `settings` ОБЯЗАТЕЛЬНЫ и умолчания не имеют. Раньше здесь стоял
    необязательный аргумент с запасным `get_settings()`, и запасной путь был
    единственным, которым пользовался прод: настройки, отданные конвейеру, до
    сборщика не доходили вовсе — потолок распаковки, уменьшенный в
    конфигурации, не действовал, и проверить его на прод-пути было нечем
    (измерено ревью: `max_decompressed_bytes = 10` у конвейера, карта всё равно
    разобрана). Теперь настройки ведёт таблица выбора (`collectors.registry`), и
    другого пути к сборщику нет.
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    @property
    def _max_decompressed_bytes(self) -> int:
        return self._settings.max_decompressed_bytes

    def collect(
        self, content: bytes, base_final_url: str, rules: Mapping[str, Any]
    ) -> CollectionResult:
        """Разбирает карту сайта или индекс карт.

        `rules` игнорируются, и это не заглушка: формат задан протоколом
        sitemaps.org целиком, специфичных для источника правил разбора у карты
        нет — параметр есть в контракте ради программного интерфейса, у
        которого они есть.

        Все адреса достраиваются через `resolve_link(base_final_url, ...)` — от
        ФИНАЛЬНОГО адреса этой загрузки, а не от адреса из реестра (урок §3.5:
        достройка от адреса конфигурации теряла поддомен и превращала все
        ссылки в 404).
        """
        root = self._root(self._decompressed(content))
        entry_tag, kind = _ROOTS[_local_name(root)]

        entries: list[CollectedEntry] = []
        skipped: dict[str, int] = {}
        for element in root:
            if _local_name(element) != entry_tag:
                # ПРОПУСК С ИМЕНЕМ, а не голый `continue`. Раньше «не тот» тег
                # отбрасывался молча, и карта, у которой такими оказались ВСЕ
                # дети (чужой формат под нашим корнем, `<url>`, переехавший в
                # обёртку, генератор, перепутавший `urlset` с `sitemapindex`),
                # давала `entries=[] skipped={}` — сочетание, по которому
                # конвейер пишет `accepted`, то есть «источник сегодня ничего не
                # опубликовал». Разрыв «найдено минус прошло ворота» при этом
                # неатрибутируем: считать нечего.
                #
                # КОММЕНТАРИЙ И ИНСТРУКЦИЯ ОБРАБОТКИ ПРОПУСКОМ НЕ СЧИТАЮТСЯ, и
                # это не мелочь: `<!-- generated by … -->` между записями кладёт
                # каждый второй генератор, и счёт по ним превратил бы имя
                # причины в шум на здоровых картах. У таких узлов `tag` — не
                # строка (см. `_local_name`), и утраченной записью они не
                # являются ни в каком смысле.
                if isinstance(element.tag, str):
                    _count(skipped, SkipReason.NOT_AN_ENTRY)
                continue
            entry = self._entry(element, base_final_url, kind, skipped)
            if entry is not None:
                entries.append(entry)
        return CollectionResult(entries=entries, skipped=skipped)

    def _decompressed(self, content: bytes) -> bytes:
        """Тело как есть либо распакованное — по магии в его начале.

        Читается `cap + 1` байт: ровно `cap` не отличил бы «поместилось впритык»
        от «оборвали на потолке», а превышение обязано быть ОТКАЗОМ, а не молча
        обрезанной картой — обрезанный XML не разберётся вовсе, и причина
        («тело кончилось») не имела бы ничего общего с настоящей.
        """
        if not content.startswith(_GZIP_MAGIC):
            return content
        cap = self._max_decompressed_bytes
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(content)) as archive:
                data = archive.read(cap + 1)
        except (OSError, EOFError, zlib.error) as error:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"тело помечено магией gzip, но не распаковывается: {error}",
            ) from error
        if len(data) > cap:
            raise CollectionFailed(
                Outcome.RESPONSE_TOO_LARGE,
                f"распакованная карта сайта больше потолка в {cap} байт: "
                "разбор прекращён на потолке, тело в память целиком не разворачивалось",
            )
        return data

    def _root(self, content: bytes) -> etree._Element:
        """Корень документа, разобранного БЕЗОПАСНЫМ парсером.

        Парсер создаётся на каждый разбор: `XMLParser` держит состояние
        (сообщения об ошибках, словарь имён) и общим между вызовами быть не
        обязан — цена конструктора несопоставима с ценой перепутанного
        состояния при разборе карт двух разных источников.
        """
        parser = etree.XMLParser(
            resolve_entities=False,
            no_network=True,
            load_dtd=False,
            dtd_validation=False,
            huge_tree=False,
        )
        try:
            root = etree.fromstring(content, parser=parser)
        except etree.XMLSyntaxError as error:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED, f"тело не разбирается как XML: {error}"
            ) from error
        if _local_name(root) not in _ROOTS:
            raise CollectionFailed(
                Outcome.SOURCE_RULES_FAILED,
                f"корень документа — {_local_name(root)!r}, а карта сайта обязана быть "
                f"{' или '.join(sorted(_ROOTS))}: это не карта сайта",
            )
        return root

    def _entry(
        self, element: etree._Element, base_final_url: str, kind: str, skipped: dict[str, int]
    ) -> CollectedEntry | None:
        """Одна запись карты — или `None`, если по ней некуда идти.

        ПО ДАТЕ ЗАПИСЬ НЕ ОТБРАСЫВАЕТСЯ: `lastmod` необязателен по протоколу,
        и выбросив запись без него, мы потеряли бы страницу из-за
        отсутствующей метки времени. Счётчик при этом отражает КАЧЕСТВО
        РАЗБОРА, а не потерю материала.
        """
        raw_url = _text(_child(element, "loc"))
        if not raw_url:
            _count(skipped, SkipReason.NO_LINK)
            return None
        resolved = resolve_link(base_final_url, raw_url)
        if resolved is None:
            _count(skipped, SkipReason.LINK_NOT_NORMALIZED)
            return None
        raw_lastmod = _text(_child(element, "lastmod"))
        published_at = _lastmod(raw_lastmod) if raw_lastmod else None
        if not raw_lastmod:
            _count(skipped, SkipReason.NO_DATE)
        elif published_at is None:
            _count(skipped, SkipReason.DATE_NOT_PARSED)
        payload: dict[str, Any] = {"kind": kind}
        if raw_lastmod:
            # Сырое значение рядом с разобранным — по нему видно, ЧТО именно мы
            # не поняли: «дату не разобрали» чинится правкой разбора, и без
            # исходной строки чинить нечего.
            payload["lastmod_raw"] = raw_lastmod
        return CollectedEntry(
            url_raw=raw_url,
            url_normalized=resolved,
            title=None,
            published_at=published_at,
            payload=payload,
        )


def _lastmod(raw: str) -> datetime | None:
    """`lastmod` в момент времени UTC или `None`, если прочитать не удалось.

    ЧЕЙ ЭТО ПРОВАЛ, КОГДА `lastmod` НАИВЕН СО ВРЕМЕНЕМ (`2026-08-01T12:00:00` —
    частая форма у генераторов). Такой пропуск считается `date_not_parsed`, то
    есть исходом группы «сломались мы», и это СОЗНАТЕЛЬНЫЙ ВЫБОР, а не
    недосмотр: у карты сайта правил разбора, которые куратор мог бы поправить,
    не существует вовсе, поэтому мы записываем на свой счёт чужое нарушение
    спецификации (W3C Datetime требует у формы со временем обязательный TZD).
    Цена измерена и мала: здоровье источника от журнальной строки не зависит
    (оно пишется исходом ЗАДАЧИ), бюджет метрики обобщённых исходов не тратится
    (исход названный), а материал не теряется — запись едет дальше с
    `published_at=None` и сырой строкой в `payload`. Альтернатива — угадать
    зону — записала бы догадку как факт со сдвигом до суток.

    ЭТАП 2 ОБЯЗАН ЭТО ПЕРЕСМОТРЕТЬ: разбор дат принадлежит ему, и там же
    появится место, где «источник пишет дату не по спецификации» станет
    свойством ИСТОЧНИКА, а не нашей поломкой. Расширять разбор здесь — не
    работа этой задачи.
    """
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if moment.tzinfo is not None:
        return moment.astimezone(UTC)
    if _DATE_ONLY.match(raw):
        return moment.replace(tzinfo=UTC)
    return None


def _local_name(element: etree._Element) -> str:
    """Имя тега БЕЗ пространства имён.

    Пространство имён sitemaps.org объявляют не все генераторы, а поиск,
    умеющий только объявленное, теряет такой источник целиком — молча и без
    единой записи в журнале. Отсюда сравнение по локальному имени, а не по
    полному тегу.
    """
    tag = element.tag
    if not isinstance(tag, str):
        # Комментарий, инструкция обработки, узел неразрешённой сущности: у них
        # `tag` — функция, а не строка. Ни одним тегом карты они не являются.
        return ""
    return tag.rpartition("}")[2]


def _child(element: etree._Element, name: str) -> etree._Element | None:
    for child in element:
        if _local_name(child) == name:
            return child
    return None


def _text(element: etree._Element | None) -> str:
    """Текст узла, обрезанный по краям, — или пустая строка.

    Берётся ИМЕННО `.text`, а не `itertext()`: при `resolve_entities=False`
    неподставленная сущность становится дочерним узлом, чей текст выглядит как
    `&xxe;`, и `itertext()` втащил бы её в адрес. Заодно это и есть ответ на
    перенос строки внутри `<loc>`, на котором ломалась регулярка
    предшественника: настоящему парсеру он безразличен, а `strip()` снимает
    отступы генератора.
    """
    if element is None:
        return ""
    text = element.text
    return text.strip() if isinstance(text, str) else ""


def _count(skipped: dict[str, int], reason: SkipReason) -> None:
    """Плюс один к причине. Ключи с нулевым значением не заводятся вовсе:
    пустой словарь значит «пропусков не было», а `{"no_date": 0}` значило бы
    «мы считали и не нашли»."""
    skipped[reason] = skipped.get(reason, 0) + 1
