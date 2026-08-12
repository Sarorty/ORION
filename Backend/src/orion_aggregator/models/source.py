"""Реестр источников: модель `Source` и `SourceRepository`.

Три измеримых провала предшественника определяют форму этой таблицы (Task 4
brief, §Context):

1. Реестр жил в конфиг-файле, читаемом один раз при старте: автоматически
   обнаруженный источник не мог войти в строй без перезапуска контейнера,
   а параллельная запись из нескольких процессов теряла 87% изменений.
   Отсюда — таблица БД, а не файл.
2. Полей здоровья не было вовсе — ни `last_success`, ни `failure_count`. Все
   116 источников были помечены `enabled`, включая шесть без связи и
   семнадцать, отдававших ошибки. Молчащий источник получал полную эскалацию
   с запуском браузера на каждом цикле — 57 таких штурмов за проход. Отсюда —
   состояние и здоровье присутствуют с первого дня, даже притом что сами
   правила перехода между состояниями — предмет куда более поздних этапов.
3. Специфика конкретного источника (вплоть до обфусцированного CSS-класса
   для извлечения даты) жила в коде. Отсюда — всё специфичное для источника
   является данными в строке, а не кодом (`pagination_rules`,
   `exclusion_rules`, `request_options`, `parse_rules`).
"""

from __future__ import annotations

import datetime as dt
import uuid
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Uuid, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column, validates

from orion_aggregator.db.base import Base
from orion_aggregator.domain.source_state import SourceCategory, SourceState, SourceType
from orion_aggregator.domain.url import normalize_url

# RETIRED и QUARANTINED никогда не планируются: первое — источник выведен из
# обращения осознанно, второе — приостановлен до разбора человеком. Оба
# состояния и правила перехода в них — предмет этапов 7-8; здесь важно только,
# что due_for_crawl их не выдаёт.
_SCHEDULABLE_STATES = (SourceState.ACTIVE, SourceState.DEGRADED, SourceState.DORMANT)

_ENUM_LENGTH = 32
"""Наибольшее значение среди SourceState/SourceType/SourceCategory — 19
символов (``regulator_registry``); 32 оставляет запас без прицела на что-то
конкретное."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum (решение 2 задачи):
    нативный enum нельзя расширить внутри транзакции на старых версиях PG,
    и миграции с ним мучительны.

    ``create_constraint`` по умолчанию False начиная с SQLAlchemy 1.4 —
    без явного True для нативного ``native_enum=False`` никакого
    CHECK-ограничения создано не будет.

    Предупреждение будущему мейнтейнеру: ``alembic revision --autogenerate``
    сам по себе не отличает эти CHECK от исчезнувших. Alembic 1.19 сравнивать
    CHECK-ограничения умеет (плагин ``checkconstraint_byname``), но со стороны
    МЕТАДАННЫХ он намеренно исключает порождённые типом (``_type_bound``), а
    со стороны БД принимает всё, что вернул инспектор, — сравнение
    асимметрично, и все такие CHECK репортуются как "Detected removed check
    constraint". Это ложное срабатывание, а не дрейф: проверено напрямую
    через pg_constraint после upgrade head — все три CHECK этой таблицы на
    месте с правильными определениями. Поэтому они, вместе с партициями
    журнала решений, отсеиваются фильтром ``db/autogenerate.include_object``
    (там же — разбор обеих причин и цена этого решения), а пустоту
    автогенерации на голове миграций стережёт
    ``tests/test_migrations_match_models.py``."""
    return sa.Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda e: [m.value for m in e],
        length=length,
        create_constraint=True,
    )


class Source(Base):
    """Строка реестра источников. Четыре группы полей: кто это, как обходить,
    как разбирать, как себя ведёт."""

    __tablename__ = "sources"
    __table_args__ = (
        # Горячий запрос планировщика (решение 9 задачи): due_for_crawl
        # фильтрует по state и сортирует по next_crawl_at.
        sa.Index("ix_sources_state_next_crawl_at", "state", "next_crawl_at"),
    )

    # --- Группа 1: кто это ---
    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(nullable=False)
    home_url: Mapped[str] = mapped_column(nullable=False)
    home_url_normalized: Mapped[str] = mapped_column(nullable=False, unique=True)
    type: Mapped[SourceType] = mapped_column(_enum_column(SourceType), nullable=False)
    language: Mapped[str | None] = mapped_column(sa.String(8), nullable=True)
    owner_org: Mapped[str | None] = mapped_column(nullable=True)
    category: Mapped[SourceCategory | None] = mapped_column(
        _enum_column(SourceCategory), nullable=True
    )

    # --- Группа 2: как обходить ---
    entry_point_url: Mapped[str] = mapped_column(nullable=False)
    crawl_interval_s: Mapped[int] = mapped_column(nullable=False, default=86400)
    pagination_rules: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    exclusion_rules: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    request_options: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    # Если robots.txt запрещает раздел ценного источника, правильное действие —
    # позвать куратора, а не молча уронить источник (решение 6 задачи).
    # robots_override_reason/by несут имя человека и причину, чтобы решение
    # никогда не было анонимным.
    robots_override: Mapped[bool] = mapped_column(nullable=False, default=False)
    robots_override_reason: Mapped[str | None] = mapped_column(nullable=True)
    robots_override_by: Mapped[str | None] = mapped_column(nullable=True)
    robots_override_at: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )

    # --- Группа 3: как разбирать ---
    parse_rules: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    parse_rules_version: Mapped[int] = mapped_column(nullable=False, default=1)

    # --- Группа 4: как себя ведёт ---
    state: Mapped[SourceState] = mapped_column(
        _enum_column(SourceState), nullable=False, default=SourceState.ACTIVE
    )
    last_response_at: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    last_accepted_at: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    consecutive_failures: Mapped[int] = mapped_column(nullable=False, default=0)
    failure_ratio: Mapped[float] = mapped_column(nullable=False, default=0.0)
    median_publish_interval_s: Mapped[int | None] = mapped_column(nullable=True)
    # trust_prior — не «доверие по умолчанию низкое», а выключенный уровень 0
    # классификатора (решение 3 задачи). Классификатор сдвигает порог на
    # основе накопленного доверия; для источника без истории этот сдвиг
    # должен быть ВЫКЛЮЧЕН, а не применён как штраф. Трактовка отсутствия
    # доверия как низкого доверия систематически работала бы против именно
    # тех источников, ради обнаружения которых существует discovery — такая
    # же по структуре ошибка убила 47% кандидатов предшественника. Поэтому
    # default — None, а не 0.0.
    trust_prior: Mapped[float | None] = mapped_column(nullable=True, default=None)
    next_crawl_at: Mapped[dt.datetime] = mapped_column(sa.DateTime(timezone=True), nullable=False)

    created_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
    # onupdate — не server_default: server_default срабатывает только на
    # INSERT, поэтому без onupdate updated_at был бы навсегда заморожен на
    # моменте создания строки, а этапы 7-8 читают его именно как "когда
    # источник в последний раз реально менялся" при решении, замолчал ли
    # он или мы перестали его понимать. Здесь нужен именно clock_timestamp(),
    # а не now(): now()/transaction_timestamp() фиксировано на момент начала
    # транзакции и не продвигается между операторами внутри неё (в т.ч.
    # внутри одной тестовой транзакции с savepoint'ами), поэтому UPDATE в
    # той же транзакции, что и INSERT, получил бы то же самое значение —
    # updated_at так и не отличался бы от created_at. clock_timestamp()
    # берёт реальное время исполнения оператора вне зависимости от границ
    # транзакции.
    updated_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
        onupdate=sa.func.clock_timestamp(),
    )

    @validates("home_url")
    def _validate_home_url(self, key: str, value: str) -> str:
        """Заполняет home_url_normalized через normalize_url. Ненормализуемый
        адрес — баг, а не состояние, которое можно сохранить (решение 7 задачи)."""
        normalized = normalize_url(value)
        if normalized is None:
            raise ValueError(f"адрес источника не нормализуется: {value!r}")
        self.home_url_normalized = normalized.value
        return value

    @validates("entry_point_url")
    def _validate_entry_point_url(self, key: str, value: str) -> str:
        """Та же проверка, что у `home_url` (аудит этапа 0, находка 4.1).
        Валидацию имел только `home_url`, хотя запрос уходит по
        `entry_point_url`: реестр молча принимал адрес, который не является
        адресом, а падало это позже и в другом месте — исключением из
        `Downloader.fetch` посреди обработки пачки задач.

        Нормализованная форма здесь никуда не сохраняется и адрес не
        переписывается: нормализация — функция сравнения (сверка 3.2), а в
        сеть уходит исходная форма. Проверяется только сам факт, что адрес
        разбирается.

        Проверка не заменяет перехвата в `Downloader.fetch`, а дополняет его:
        строка с кривым адресом могла быть записана до появления этой
        проверки или в обход ORM, а `normalize_url` пропускает адреса,
        которые `httpx` разбирать отказывается (пробел в имени хоста), —
        поэтому загрузчик обязан оставаться устойчивым сам по себе.
        """
        if normalize_url(value) is None:
            raise ValueError(f"адрес точки входа источника не нормализуется: {value!r}")
        return value


class SourceRepository:
    """Запросы к реестру источников."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def due_for_crawl(self, now: dt.datetime, limit: int) -> list[Source]:
        """Источники, готовые к обходу: state планируемый и next_crawl_at
        уже наступил, ближайшие — первыми."""
        stmt = (
            select(Source)
            .where(Source.state.in_(_SCHEDULABLE_STATES))
            .where(Source.next_crawl_at <= now)
            .order_by(Source.next_crawl_at.asc())
            .limit(limit)
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())
