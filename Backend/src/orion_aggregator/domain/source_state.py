"""Перечисления источника: что это, зачем и в каком он состоянии.

Урок предшественника (Task 4 brief, §2): у предшественника не было полей
здоровья вообще — все 116 источников были помечены enabled, включая шесть
без связи и семнадцать, отдававших ошибки. `SourceState` — часть реестра
с первого дня, даже несмотря на то, что сами правила перехода между
состояниями появятся много позже (этапы 7-8).

Значения хранятся в БД как VARCHAR с CHECK-ограничением, а не как нативный
PostgreSQL enum: нативный enum нельзя расширить внутри транзакции на старых
версиях PG, и миграции с ним мучительны (см. models/source.py).
"""

from enum import StrEnum


class SourceState(StrEnum):
    """Состояние источника в цикле обхода."""

    ACTIVE = "active"
    DEGRADED = "degraded"
    DORMANT = "dormant"
    RETIRED = "retired"
    QUARANTINED = "quarantined"


class SourceType(StrEnum):
    """Механизм обхода источника."""

    FEED = "feed"
    API = "api"
    SITEMAP = "sitemap"
    LISTING = "listing"
    TELEGRAM = "telegram"


class SourceCategory(StrEnum):
    """Смысловая категория источника."""

    RESEARCH_BLOG = "research_blog"
    VENDOR_BULLETIN = "vendor_bulletin"
    REGULATOR_REGISTRY = "regulator_registry"
    NEWS_OUTLET = "news_outlet"
    COMMUNITY = "community"
