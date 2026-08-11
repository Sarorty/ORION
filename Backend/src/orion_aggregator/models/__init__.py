"""ORM-модели персистентного состояния агрегатора.

Реэкспорт моделей здесь — единая точка сборки: чтобы модель попала в
``Base.metadata`` (а значит стала видна ``alembic revision --autogenerate``),
её модуль должен быть импортирован хоть откуда-то. Один
``import orion_aggregator.models`` обязан дотягиваться до каждой модели.
"""

from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.source import Source, SourceRepository
from orion_aggregator.models.task import Task

__all__ = ["HostGate", "Source", "SourceRepository", "Task"]
