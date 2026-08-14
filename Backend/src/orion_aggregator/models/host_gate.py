"""Таблица `host_gate`: ограничение частоты обращений по хосту, а не по источнику.

Предшественник выдерживал «паузу между источниками» — а не лимит на хост.
Несколько источников могут жить на одном домене, и обход одного листинга
рождает десятки запросов подряд к одному хосту (Task 6 brief, §Context, §3).
Лимит хранится строкой на хост (не на источник и не в памяти воркера) и
применяется внутри той же транзакции, что и `claim`
(`queue.postgres.PostgresTaskQueue.claim`), — поэтому воркерам не нужна
общая память между собой, только общая БД.
"""

from __future__ import annotations

import datetime as dt

import sqlalchemy as sa
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.config import get_settings
from orion_aggregator.db.base import Base


class HostGate(Base):
    """Строка ворот хоста: раньше `next_allowed_at` для этого хоста задачи не выдаются."""

    __tablename__ = "host_gate"

    host: Mapped[str] = mapped_column(primary_key=True)
    next_allowed_at: Mapped[dt.datetime] = mapped_column(sa.DateTime(timezone=True), nullable=False)
    # default — вызываемый объект, а не значение settings на момент импорта
    # модуля: Settings кэшируются lru_cache, но привязка к моменту вставки
    # строки, а не к моменту импорта, надёжнее и не создаёт побочный эффект
    # импорта.
    min_interval_ms: Mapped[int] = mapped_column(
        nullable=False, default=lambda: get_settings().default_host_interval_ms
    )
    # `Crawl-delay`, ОБЪЯВЛЕННЫЙ хостом, — отдельно от действующего интервала, и
    # это не дубль. Наивное `min_interval_ms = GREATEST(min_interval_ms, delay)`
    # превратило бы интервал в храповик: убранный сайтом `Crawl-delay: 35`
    # запирал бы хост на 35 секунд навсегда, потому что прежнее значение уже
    # неотличимо от нашего умолчания. Объявленное хранится здесь, а действующее
    # ПЕРЕСЧИТЫВАЕТСЯ от него и от умолчания при каждом чтении `robots.txt`
    # (`fetching.robots.RobotsGate`): `GREATEST(:default_ms, COALESCE(:delay, 0))`.
    # NULL — хост задержки не объявлял (или файл недоступен), а не «объявил
    # ноль»: `Crawl-delay: 0` — законное значение, и различить их потом нечем.
    #
    # SQL `claim()` эту колонку НЕ читает и читать не должен: он берёт
    # `min_interval_ms`, и стык с задачами 1-4 остаётся нетронутым.
    robots_crawl_delay_ms: Mapped[int | None] = mapped_column(nullable=True)
    updated_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
