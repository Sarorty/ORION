"""Таблица выбора сборщика по типу источника.

ТАБЛИЦА, А НЕ ВЕТВЛЕНИЕ ПО КОДУ (Р11) — тот же приём и по той же причине, что
у маршрутизации исходов (`domain.outcomes.OUTCOME_ROUTING`) и у арбитра очереди
(`queue.postgres._ARBITER`): новый тип источника обязан НАЗВАТЬ свой сборщик, а
не унаследовать чужой молча. У предшественника специфика восьми источников жила
условиями в коде, и «добавить источник» означало выкладку.

НИ ОДИН СБОРЩИК НЕ ЗНАЕТ ИМЁН ИСТОЧНИКОВ. Всё, чем один источник отличается от
другого, приходит ДАННЫМИ из реестра (`Source.parse_rules`), и это не
пожелание, а тест-сторож `test_no_source_name_appears_in_collector_code`.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from orion_aggregator.collectors.api import ApiCollector
from orion_aggregator.collectors.feed import FeedCollector
from orion_aggregator.collectors.protocol import Collector
from orion_aggregator.collectors.sitemap import SitemapCollector
from orion_aggregator.domain.source_state import SourceType

COLLECTORS: Mapping[SourceType, Collector] = MappingProxyType(
    {
        SourceType.FEED: FeedCollector(),
        SourceType.API: ApiCollector(),
        SourceType.SITEMAP: SitemapCollector(),
    }
)
"""Реализованные типы источников и ничего сверх. `LISTING` и `TELEGRAM` здесь
намеренно отсутствуют: заглушка, возвращающая пустой список, означала бы
источник, который «сегодня ничего не опубликовал», — то есть ровно ту
невидимость, из-за которой у предшественника полнота сбора была 21,4%.

Сборщики — ОДИН экземпляр на процесс: состояния между вызовами они не держат
(разбор — чистая функция от тела, адреса и правил), и второй экземпляр
отличался бы от первого только адресом в памяти."""


def collector_for(source_type: SourceType) -> Collector | None:
    """Сборщик для типа источника или `None`, если реализации нет.

    Именно `None`, а не `KeyError`: тип без реализации — состояние, которое мы
    прекрасно называем («сборщика для listing нет»), и вызывающий пишет по нему
    названный отказ `source_rules_failed`. Исключение доехало бы до общего
    перехвата в `Pipeline.run_once` и стало бы `unknown_failure`, то есть
    потратило бы бюджет метрики обобщённых исходов (порог 1%) на то, что
    названо в этой же строке кода.
    """
    return COLLECTORS.get(source_type)
