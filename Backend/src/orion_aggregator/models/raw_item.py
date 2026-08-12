"""Таблица `raw_item`: сырой слой конвейера — то, что источник отдал как есть.

Набор полей у RSS-записи, элемента API, строки sitemap, ссылки с листинга и
сообщения телеграм-канала не имеет ничего общего и меняется чаще, чем
что-либо ещё в системе (Task 8 brief, §Context). Заводить под каждый тип
источника отдельную таблицу или отдельную колонку под каждое встречавшееся
поле значило бы переписывать схему при каждом новом источнике. Отсюда —
`payload` в `jsonb`: приходящее принимается как есть, без потерь и без
предположений о форме, а разбор во что-то типизированное происходит уже на
следующем слое (`Fetch`/`Publication`), не здесь.

Причина, по которой сырьё и разобранные данные живут в ОДНОЙ базе, а не в
двух: граница между двумя разными СУБД — это распределённая операция без
транзакции, на которой документы теряются или дублируются. `raw_item`,
`fetch` и `publication` — три слоя одной и той же базы, связанные обычными
FK, а не интеграцией поверх сети.
"""

from __future__ import annotations

import datetime as dt
import uuid
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Uuid
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base

_ENUM_LENGTH = 32
"""Тот же запас, что в models/source.py, models/task.py, models/decision.py:
не привязан к конкретному значению, оставлен с запасом."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь, чтобы не создавать импортную
    зависимость `models.raw_item` -> `models.source` ради приватного хелпера.

    ``create_constraint`` по умолчанию False начиная с SQLAlchemy 1.4 — без
    явного True для нативного ``native_enum=False`` никакого CHECK-ограничения
    создано не будет.
    """
    return sa.Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda e: [m.value for m in e],
        length=length,
        create_constraint=True,
    )


class RawItemKind(StrEnum):
    """Откуда взялась строка сырья — определяет, какая форма payload ожидаема
    (но не проверяется схемой: см. докстринг модуля)."""

    FEED_ENTRY = "feed_entry"
    API_ITEM = "api_item"
    SITEMAP_ENTRY = "sitemap_entry"
    LISTING_LINK = "listing_link"
    TELEGRAM_MESSAGE = "telegram_message"


class RawItem(Base):
    """Строка сырого слоя: один обнаруженный элемент источника до какой-либо
    обработки."""

    __tablename__ = "raw_item"
    __table_args__ = (
        # Дедупликация и поиск по адресу происходят на этом слое раньше, чем
        # на слое публикаций — до попытки скачивания уже известно, видели ли
        # этот адрес.
        sa.Index("ix_raw_item_url_normalized", "url_normalized"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    # ON DELETE RESTRICT, а не CASCADE (аудит этапа 0, находка 5.7; общее
    # правило — в докстринге models/publication.py): сырьё — тот же корпус,
    # из него переизвлекают публикацию, когда правила разбора исправлены, и
    # пережить источник оно не может (source_id NOT NULL). Значит, удаление
    # источника с сохранённым сырьём обязано отказать, а не уносить сырьё.
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="RESTRICT"), nullable=False
    )
    kind: Mapped[RawItemKind] = mapped_column(_enum_column(RawItemKind), nullable=False)
    url_raw: Mapped[str] = mapped_column(sa.Text, nullable=False)
    url_normalized: Mapped[str] = mapped_column(sa.Text, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    discovered_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
