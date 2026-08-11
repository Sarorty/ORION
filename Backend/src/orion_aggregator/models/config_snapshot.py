"""Таблица `config_snapshot`: слепок конфигурации, породившей решения журнала.

Без записи о том, какая именно конфигурация (пороги классификатора, версия
словаря, feature-флаги) действовала в момент решения, монитор дрейфа не может
отличить изменение входного потока от собственного изменения системы (Task 7
brief, §Context). Дедупликация по SHA-256 канонизированного JSON
(`journal.ConfigSnapshotRegistry.ensure`) гарантирует, что тысячи решений,
принятых при одной и той же конфигурации, ссылаются на одну и ту же строку
здесь, а не плодят копии payload.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base


class ConfigSnapshot(Base):
    """Строка слепка конфигурации: канонизированный payload и его SHA-256."""

    __tablename__ = "config_snapshot"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), primary_key=True)
    content_hash: Mapped[str] = mapped_column(sa.CHAR(64), nullable=False, unique=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
