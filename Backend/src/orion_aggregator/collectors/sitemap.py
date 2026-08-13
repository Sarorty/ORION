"""Сборка списка страниц из карты сайта (sitemaps.org): `SitemapCollector`.

У предшественника карта сайта разбиралась регуляркой `<loc>([^<]+)</loc>` с
жёстким срезом `[:200]`: перенос строки внутри тега ломал разбор, индексы карт
не понимались вовсе, `.xml.gz` не распаковывался, а `lastmod` не читался — при
3 162 отказах «не удалось определить дату», хотя дата лежала в соседнем теге.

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
from orion_aggregator.config import Settings, get_settings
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

    `settings` — необязательный аргумент, и разрешается он ЛЕНИВО (при разборе,
    а не при сборке таблицы `COLLECTORS`): таблица строится на импорте модуля,
    и чтение настроек в ней означало бы, что окружение процесса
    зафиксировано порядком импортов. Тот же приём, что у
    `queue.postgres.PostgresTaskQueue`.
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings

    @property
    def _max_decompressed_bytes(self) -> int:
        settings = self._settings if self._settings is not None else get_settings()
        return settings.max_decompressed_bytes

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
    """`lastmod` в момент времени UTC или `None`, если прочитать не удалось."""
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
