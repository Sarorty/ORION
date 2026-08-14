"""Таблица `fetch`: слой загрузок — что реально произошло при попытке
скачать нормализованный адрес.

Урок предшественника (Task 8 brief, §Context; `domain/url.py`, §3.5):
источник был сконфигурирован адресом, который редиректил на поддомен;
страница скачивалась с финального адреса, но относительные ссылки на ней
достраивались от ИСХОДНОГО адреса конфигурации — из-за чего терялся
поддомен, каждая ссылка превращалась в 404, а источник был потерян целиком
и навсегда. `final_url` хранится РЯДОМ с телом ответа (точнее — рядом со
всем, что относится к попытке загрузки) именно для того, чтобы код,
достраивающий относительные ссылки со страницы (`domain.url.resolve_link`),
имел доступ к финальному адресу, а не только к тому, которым источник был
изначально сконфигурирован.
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
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.journal import PipelineStage

_ENUM_LENGTH = 32
"""Тот же запас, что в models/source.py, models/task.py, models/decision.py:
не привязан к конкретному значению, оставлен с запасом."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь, чтобы не создавать импортную
    зависимость `models.fetch` -> `models.source` ради приватного хелпера.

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


class Fetch(Base):
    """Строка слоя загрузок: одна попытка получить содержимое по
    нормализованному адресу — независимо от того, чем она закончилась."""

    __tablename__ = "fetch"
    __table_args__ = (
        sa.Index("ix_fetch_url_normalized", "url_normalized"),
        sa.Index("ix_fetch_crawl_id", "crawl_id"),
        # Горячий запрос `metrics.refetch_ratio`: строки одной стадии за окно.
        sa.Index("ix_fetch_stage_fetched_at", "stage", "fetched_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    # NULL допустим и означает то же, что и в decision.source_id
    # (models/decision.py): к моменту загрузки источник мог быть ещё не
    # определён, а удаление источника не должно стирать историю уже
    # выполненных загрузок — отсюда ON DELETE SET NULL, а не CASCADE.
    source_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="SET NULL"), nullable=True
    )
    url_normalized: Mapped[str] = mapped_column(sa.Text, nullable=False)
    # Обход, СТРАНИЦЕЙ которого является эта загрузка. Не внешний ключ:
    # собственной таблицы обходов в системе нет (обход — событие, а не
    # сущность). NULL законен и означает три разных вещи разом: загрузка не
    # принадлежит обходу (ручной прогон), задача поставлена до появления
    # `crawl_id` в payload — очередь переживает выкатку, — либо это загрузка
    # САМОЙ ТОЧКИ ВХОДА. Последнее намеренно: точка входа уже описана строкой
    # наблюдения (`source_observation`: код ответа, объём, хэш, длительность),
    # и пометив её ещё и здесь, мы удвоили бы знаменатель величины «доля
    # принятых публикаций от числа скачанных за обход» — она про СТРАНИЦЫ.
    crawl_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    # См. докстринг модуля: финальный адрес ПОСЛЕ всех редиректов, а не тот,
    # с которого загрузка была начата. Без этого поля относительные ссылки
    # на скачанной странице достраиваются от неверной базы и целый источник
    # можно потерять безвозвратно — ровно так, как это произошло у
    # предшественника.
    final_url: Mapped[str] = mapped_column(sa.Text, nullable=False)
    # NULL — запрос не получил ответа вообще (таймаут, обрыв соединения,
    # DNS-ошибка), а не то, что ответ пришёл с пустым статусом.
    status_code: Mapped[int | None] = mapped_column(nullable=True)
    response_headers: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    # NULL — тело ответа не сохранялось (например, исход не требовал этого:
    # см. Outcome). Не пустая строка хэша, а именно отсутствие значения.
    content_sha256: Mapped[str | None] = mapped_column(sa.String(64), nullable=True)
    content_size: Mapped[int | None] = mapped_column(nullable=True)
    elapsed_ms: Mapped[int | None] = mapped_column(nullable=True)
    # Какая ступень эскалации (простой GET, GET с другим UA, headless-браузер
    # и т.д.) в итоге сработала — данные, а не код; сама эскалация — предмет
    # более поздней задачи.
    cascade_step: Mapped[str | None] = mapped_column(sa.String(32), nullable=True)
    outcome: Mapped[Outcome] = mapped_column(_enum_column(Outcome), nullable=False)
    stage: Mapped[PipelineStage] = mapped_column(_enum_column(PipelineStage), nullable=False)
    """КАКАЯ СТАДИЯ ПОРОДИЛА ЭТУ СТРОКУ — проставляется в момент записи, а не
    выводится потом.

    Область допустимых значений уже перечисления: в `fetch` осмысленны только
    `COLLECT` (опрос точки входа) и `FETCH` (скачивание страницы) — остальные
    стадии строк слоя загрузок не порождают вовсе. Перечисление при этом взято
    ОБЩЕЕ (`journal.PipelineStage`), чтобы не заводить второй словарь стадий,
    который разойдётся с первым: `models/decision.py` уже импортирует его же и
    по той же причине.

    БЕЗ ЭТОЙ КОЛОНКИ МЕТРИКА ПОВТОРНЫХ СКАЧИВАНИЙ ЛОЖНА. Обе точки записи слоя
    загрузок зовут один `pipeline._fetch_row`, поэтому источник, опрошенный 24
    раза за сутки, давал +24 в числитель `refetch_ratio` и +1 в знаменатель:
    метрика показывала 24 повторных скачивания там, где ни одна СТРАНИЦА не
    скачивалась дважды.

    Вычислять принадлежность на лету — соединять `fetch` с `sources` по
    нормализованной точке входа — отвергнуто: точка входа переезжает (урок
    §3.5, из-за него же существует `final_url`), и после переезда старые строки
    молча меняли бы смысл.
    """
    fetched_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
