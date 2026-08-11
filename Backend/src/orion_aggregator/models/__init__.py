"""ORM-модели персистентного состояния агрегатора.

Реэкспорт моделей здесь — единая точка сборки: чтобы модель попала в
``Base.metadata`` (а значит стала видна ``alembic revision --autogenerate``),
её модуль должен быть импортирован хоть откуда-то. Один
``import orion_aggregator.models`` обязан дотягиваться до каждой модели.
"""

from orion_aggregator.models.source import Source, SourceRepository

__all__ = ["Source", "SourceRepository"]
