"""Таблица `decision`: журнал решений конвейера, партиционированный по месяцу.

Три измеримых факта задают форму этой таблицы (Task 7 brief, §Context):

1. Единственное сообщение об ошибке предшественника «не удалось определить
   дату» встретилось 3165 раз и скрывало под собой четыре совершенно разных
   состояния — не статья, не по теме, слишком старая публикация и
   самостоятельно испорченный URL; реальных ошибок разбора даты среди них не
   было ни одной. Отсюда — типизированный `outcome` и НЕПУСТАЯ `reason` у
   каждой строки: NOT NULL здесь — вторая линия обороны, схема останавливает
   null, а не ложь; первая линия — `ValueError` в
   `journal.DecisionJournal.record`, отклоняющий пустую и пробельную строку
   раньше, чем она вообще доходит до БД.
2. Эти 3165 строк пришли всего с 79 уникальных адресов (медиана повторов —
   37, максимум — 72): неудача никогда не запоминалась. Объём здесь
   определяется числом УВИДЕННЫХ адресов (один листинг — десятки ссылок, из
   которых публикацией становится единицы), а не числом скачанных страниц —
   отсюда `PARTITION BY RANGE (decided_at)` помесячно и удаление целыми
   партициями (DETACH + DROP), а не построчным DELETE, начиная с
   18-месячного возраста (см. `journal.ensure_decision_partition` —
   партиционирование готово к такому удалению, сама ретенция — предмет более
   поздней задачи).
3. Без `config_snapshot_id` монитор дрейфа не отличит изменение входного
   потока от собственного изменения системы. Без `source_rules_version`
   поломка правил разбора конкретного источника (текст извлёкся наполовину,
   классификатор отверг хороший материал) будет искаться в модели, хотя
   неисправность — в источнике.

`(id, decided_at)` — композитный первичный ключ: PostgreSQL требует, чтобы
ключ партиционирования входил в любое уникальное ограничение
партиционированной таблицы.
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
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup
from orion_aggregator.journal import PipelineStage

_ENUM_LENGTH = 32
"""Тот же запас, что в models/source.py и models/task.py: не привязан к
конкретному значению, оставлен с запасом."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь по той же причине, что и в
    models/task.py: не создавать импортную зависимость ради приватного
    хелпера.

    ``create_constraint`` по умолчанию False начиная с SQLAlchemy 1.4 — без
    явного True для нативного ``native_enum=False`` никакого
    CHECK-ограничения создано не будет.
    """
    return sa.Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda e: [m.value for m in e],
        length=length,
        create_constraint=True,
    )


# `stage` использует _enum_column(PipelineStage, ...) точно так же, как
# outcome/outcome_group ниже. PipelineStage объявлен в journal.py (решение 6
# задачи); journal.py, в свою очередь, НЕ импортирует Decision/ConfigSnapshot
# на уровне модуля (импорты отложены внутрь тел методов
# ConfigSnapshotRegistry.ensure и DecisionJournal.record) именно для того,
# чтобы этот импорт здесь, в обратную сторону, не замкнул цикл
# models.decision -> journal -> models.decision. Раньше здесь был отдельный,
# вручную поддерживаемый список значений stage (обнаружено ревью: он не был
# связан с journal.PipelineStage и мог рассинхронизироваться незаметно для
# тестов) — теперь единственный источник истины один, как и для outcome/
# outcome_group.


class Decision(Base):
    """Строка журнала решений: один переход конвейера, один типизированный
    исход, одна непустая причина."""

    __tablename__ = "decision"
    __table_args__ = (
        # Горячие запросы будущих метрик (Task 7 brief, decisions 5, 9):
        # доля исходов по группам/типам во времени, история по источнику,
        # поиск решения по нормализованному URL.
        sa.Index("ix_decision_outcome_decided_at", "outcome", "decided_at"),
        sa.Index("ix_decision_source_decided_at", "source_id", "decided_at"),
        sa.Index("ix_decision_url_normalized", "url_normalized"),
        {"postgresql_partition_by": "RANGE (decided_at)"},
    )

    # id — bigserial в БД (см. миграцию 0004): autoincrement=True и
    # server_default, указывающий на ТУ ЖЕ последовательность, которую
    # создаёт bigserial (decision_id_seq по умолчанию для колонки id таблицы
    # decision), а не Identity(). Identity() породил бы у PostgreSQL колонку
    # GENERATED ... AS IDENTITY — структурно отличную от bigserial
    # (bigserial — это обычная bigint-колонка с DEFAULT nextval(...),
    # Identity — колонка со встроенным генератором) — и создавал бы
    # устойчивый (не ложноположительный, в отличие от CHECK-ограничений)
    # дрейф при каждом будущем `alembic revision --autogenerate`, задевающем
    # эту таблицу. autoincrement=True указан явно, а не оставлен на
    # усмотрение эвристики SQLAlchemy: эта эвристика включает неявный
    # autoincrement только для ЕДИНСТВЕННОЙ целочисленной колонки первичного
    # ключа, а здесь первичный ключ композитный (id, decided_at).
    id: Mapped[int] = mapped_column(
        sa.BigInteger,
        primary_key=True,
        autoincrement=True,
        server_default=sa.text("nextval('decision_id_seq'::regclass)"),
    )
    # Часть композитного PK (id, decided_at) — PostgreSQL требует, чтобы ключ
    # партиционирования входил в любое уникальное ограничение
    # партиционированной таблицы (решение 1 задачи).
    decided_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True),
        primary_key=True,
        nullable=False,
        server_default=sa.func.now(),
    )
    # NULL допустим: решение о URL может быть принято раньше, чем стало
    # известно, какому источнику он принадлежит (решение 8 задачи). Удаление
    # источника не должно стирать историю уже принятых по нему решений —
    # отсюда ON DELETE SET NULL, а не CASCADE.
    source_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="SET NULL"), nullable=True
    )
    stage: Mapped[PipelineStage] = mapped_column(_enum_column(PipelineStage), nullable=False)
    outcome: Mapped[Outcome] = mapped_column(_enum_column(Outcome), nullable=False)
    # Денормализовано умышленно (решение 5 задачи): group_of(outcome) легко
    # вычислить в Python, но тогда метрика «доля обобщённых исходов» и любой
    # другой запрос по группам исходов требовал бы JOIN или CASE-выражение,
    # дублирующее domain.outcomes._GROUPS прямо в SQL. outcome_group хранится
    # рядом с outcome, а заполняет её исключительно
    # journal.DecisionJournal.record через group_of — вызывающий код это поле
    # не передаёт, так что рассинхронизация с outcome невозможна на уровне
    # API.
    outcome_group: Mapped[OutcomeGroup] = mapped_column(_enum_column(OutcomeGroup), nullable=False)
    reason: Mapped[str] = mapped_column(sa.Text, nullable=False)
    url_raw: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    url_normalized: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    config_snapshot_id: Mapped[int] = mapped_column(
        sa.BigInteger, sa.ForeignKey("config_snapshot.id"), nullable=False
    )
    # У ОБЕИХ колонок умолчание СЕРВЕРНОЕ, и модель теперь это ГОВОРИТ. Ревизия
    # 0004 создала их как `NOT NULL DEFAULT 1` и `NOT NULL DEFAULT '{}'::jsonb`,
    # а модель объявляла только `default=` — умолчание SQLAlchemy, живущее на
    # ORM-пути и ничего не знающее про прямой `INSERT` из psql или из миграции.
    # Значения совпадали, поэтому расхождение ничего не ломало; невидимым его
    # делало другое — сверка схемы шла без `compare_server_default`. Как только
    # сверку включили (`db/autogenerate.py`), расхождение стало видно, и оно
    # ровно двойное, ровно здесь. Убрано не исключением из сверки, а тем, что
    # модель перестала умалчивать: `server_default` в схеме уже есть, миграции
    # для этого не нужно, поведение вставок не меняется (Python-умолчание
    # по-прежнему выигрывает на ORM-пути).
    source_rules_version: Mapped[int] = mapped_column(
        nullable=False, default=1, server_default=sa.text("1")
    )
    details: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=sa.text("'{}'::jsonb")
    )
