"""ORM-модели персистентного состояния агрегатора.

Реэкспорт моделей здесь — единая точка сборки: чтобы модель попала в
``Base.metadata`` (а значит стала видна ``alembic revision --autogenerate``),
её модуль должен быть импортирован хоть откуда-то. Один
``import orion_aggregator.models`` обязан дотягиваться до каждой модели.
"""

from orion_aggregator.models.config_snapshot import ConfigSnapshot
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.http_validator import HttpValidator, HttpValidatorRepository
from orion_aggregator.models.publication import (
    Publication,
    PublicationFeatures,
    PublicationRepository,
    PublicationText,
    PublishedAtOrigin,
)
from orion_aggregator.models.raw_item import RawItem, RawItemKind
from orion_aggregator.models.reachable_subset import (
    ReachableSubset,
    ReachableSubsetMember,
    ReachableSubsetRepository,
)
from orion_aggregator.models.robots_txt import RobotsTxt
from orion_aggregator.models.source import Source, SourceRepository
from orion_aggregator.models.source_observation import SourceObservation
from orion_aggregator.models.task import Task

__all__ = [
    "ConfigSnapshot",
    "Decision",
    "Fetch",
    "HostGate",
    "HttpValidator",
    "HttpValidatorRepository",
    "Publication",
    "PublicationFeatures",
    "PublicationRepository",
    "PublicationText",
    "PublishedAtOrigin",
    "RawItem",
    "RawItemKind",
    "ReachableSubset",
    "ReachableSubsetMember",
    "ReachableSubsetRepository",
    "RobotsTxt",
    "Source",
    "SourceObservation",
    "SourceRepository",
    "Task",
]
