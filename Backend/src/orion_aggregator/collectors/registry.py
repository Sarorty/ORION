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

from collections.abc import Callable, Mapping
from types import MappingProxyType

from orion_aggregator.collectors.api import ApiCollector
from orion_aggregator.collectors.feed import FeedCollector
from orion_aggregator.collectors.protocol import Collector
from orion_aggregator.collectors.sitemap import SitemapCollector
from orion_aggregator.config import Settings
from orion_aggregator.domain.source_state import SourceType

COLLECTORS: Mapping[SourceType, Callable[[Settings], Collector]] = MappingProxyType(
    {
        SourceType.FEED: FeedCollector,
        SourceType.API: ApiCollector,
        SourceType.SITEMAP: SitemapCollector,
    }
)
"""Реализованные типы источников и ничего сверх. `LISTING` и `TELEGRAM` здесь
намеренно отсутствуют: заглушка, возвращающая пустой список, означала бы
источник, который «сегодня ничего не опубликовал», — то есть ровно ту
невидимость, из-за которой у предшественника полнота сбора была 21,4%.

В таблице стоят КЛАССЫ, а не готовые экземпляры, и это исправление, а не стиль.
Экземпляр, собранный на импорте модуля, настроек конвейера не видит вовсе:
сборщик карты сайта брал потолок распаковки у глобальных `get_settings()`, и
значение, уменьшенное в конфигурации того конвейера, который его зовёт, не
действовало (измерено ревью). Теперь настройки приходят от вызывающего, и
конструкторы у всех трёх сборщиков ОДИНАКОВЫ — таблица не знает и не должна
знать, кому из них настройки нужны, иначе выбор перестанет быть таблицей."""


def collector_for(source_type: SourceType, settings: Settings) -> Collector | None:
    """Сборщик для типа источника или `None`, если реализации нет.

    Именно `None`, а не `KeyError`: тип без реализации — состояние, которое мы
    прекрасно называем («сборщика для listing нет»), и вызывающий пишет по нему
    названный отказ `source_rules_failed`. Исключение доехало бы до общего
    перехвата в `Pipeline.run_once` и стало бы `unknown_failure`, то есть
    потратило бы бюджет метрики обобщённых исходов (порог 1%) на то, что
    названо в этой же строке кода.

    Экземпляр строится НА КАЖДЫЙ ВЫЗОВ: состояния между разборами сборщики не
    держат (разбор — чистая функция от тела, адреса и правил), а общий
    экземпляр пришлось бы либо собирать на импорте — и тогда настройки в него
    не попадут, — либо кэшировать по настройкам, то есть заводить кэш ради
    объекта из одного поля.
    """
    factory = COLLECTORS.get(source_type)
    return factory(settings) if factory is not None else None
