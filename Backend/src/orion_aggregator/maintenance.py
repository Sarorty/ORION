"""Такт обслуживания воркера: партиции журнала, сторож аренды, планировщик
обхода и ретенция журнала — четыре дела, у каждого свой дроссель.

ПОЧЕМУ ЭТО ЖИВЁТ У ВОРКЕРА, А НЕ У API. Партиции журнала решений этап 0
создавал ТОЛЬКО в `lifespan` FastAPI-приложения. Воркер и API — разные
процессы, и штатный режим — воркер без API: первое же решение уходило бы в
таблицу без партиции, падало с `no partition of relation "decision" found for
row`, и вставал бы весь конвейер, а не журнал (журналирует каждая стадия).
Возврат зависших задач и планировщик обхода — тем более работа воркера: HTTP-
процесс о них не знает и знать не должен.

ПОЧЕМУ ДРОССЕЛЬ ЗДЕСЬ, А НЕ В SQL. Шестнадцать воркеров, зовущих
`reap_expired` каждым кругом, дают шестнадцать полных проходов по индексу
`lease_until` в секунду при полностью простаивающей очереди. Дросселирование в
SQL (`WHERE last_reap_at < now() - interval`) потребовало бы общей строки
состояния и блокировки на ней — то есть заменило бы дешёвую лишнюю работу
дорогой точкой сериализации. Счётчик — `time.monotonic()`, а не часы БД: он
про НАШУ нагрузку, а не про данные, и не прыгает от подводки времени.

ПОЧЕМУ РЕТЕНЦИЯ — ОТДЕЛЬНОЙ ТРАНЗАКЦИЕЙ. `ALTER TABLE ... DETACH PARTITION`
берёт на родительской таблице `ACCESS EXCLUSIVE`. Удерживать его в одной
транзакции с возвратом зависших задач значило бы останавливать выдачу задач
всем воркерам разом на время DDL — то есть платить простоем всего парка за
уборку, которая нужна раз в час.

ПОЧЕМУ СМЕРТЬ ЗАДАЧИ ПИШЕТ ЧУЖАЯ ФУНКЦИЯ. `pipeline.record_task_death` —
общая запись для обоих путей смерти (явный `fail()` и сторож аренды).
Собственной копии здесь нет намеренно: два места, пишущие о смерти задачи,
разъедутся молча — и разъедутся в журнале, по которому считаются приёмочные
метрики. Стадия (`QUEUE`) и выбор исхода (`DeadTask.last_outcome`, а
`UNKNOWN_FAILURE` только при `None`) принадлежат ей, а не обслуживанию.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.journal import (
    DecisionJournal,
    current_month_of_database,
    drop_decision_partitions_older_than,
    ensure_decision_partitions_around,
)
from orion_aggregator.pipeline import SessionContext, record_task_death
from orion_aggregator.queue.protocol import TaskQueue

logger = logging.getLogger(__name__)


class CrawlScheduler(Protocol):
    """Планировщик обхода — задача 6. Здесь объявлена ровно та его часть,
    которой пользуется такт обслуживания; до задачи 6 `Maintenance`
    конструируется с `scheduler=None`, и шаг пропускается целиком."""

    async def schedule_due(
        self, session: AsyncSession, now: datetime, limit: int
    ) -> Sequence[object]: ...


@dataclass(frozen=True, slots=True)
class MaintenanceReport:
    """Что такт обслуживания сделал ИМЕННО В ЭТОТ РАЗ.

    `None` и нули означают «не делалось» — либо дроссель не пустил, либо
    делать было нечего. Отчёт нужен не для красоты: возврат зависших задач и
    их смерть отчитываются ЗДЕСЬ и только здесь. Круг конвейера считает в
    `RoundResult.settled` лишь то, что закрыл он сам, — задача, похороненная
    сторожем аренды, уехала в `ReapResult.dead`, и засчитать её ещё и кругу
    значило бы посчитать одну смерть дважды на двух поверхностях отчётности.
    """

    partitions_ensured_for: date | None
    partitions_dropped: tuple[str, ...]
    requeued: int
    dead: int
    scheduled: int


class Maintenance:
    """Четыре периодических дела воркера, каждое под своим дросселем."""

    def __init__(
        self,
        session_factory: Callable[[], SessionContext],
        queue_factory: Callable[[AsyncSession], TaskQueue],
        scheduler: CrawlScheduler | None,
        config_snapshot_id: int,
        settings: Settings,
        monotonic: Callable[[], float] = time.monotonic,
        month_source: Callable[[AsyncSession], Awaitable[date]] = current_month_of_database,
    ) -> None:
        self._session_factory = session_factory
        self._queue_factory = queue_factory
        self._scheduler = scheduler
        self._config_snapshot_id = config_snapshot_id
        # Публичное поле: воркер спрашивает у обслуживания его же настройки, а
        # тест дросселя — интервал, по которому дроссель судит.
        self.settings = settings
        # Часы и источник месяца — параметры, а не вызовы внутри тела, ровно по
        # одной причине: проверить дроссель настоящим ожиданием (30 с) и смену
        # месяца настоящим календарём нельзя. Подменяется при этом ИСТОЧНИК, а
        # не интервал: интервал — предмет проверки.
        self._monotonic = monotonic
        self._month_source = month_source
        self._ensured_month: date | None = None
        self._partitions_at: float | None = None
        self._reap_at: float | None = None
        self._scheduler_at: float | None = None
        self._retention_at: float | None = None

    async def run_due(self, *, force: bool = False) -> MaintenanceReport:
        """Делает то из четырёх дел, чей дроссель созрел. `force=True` — все
        четыре немедленно (старт воркера: партиции обязаны существовать ДО
        первого круга).

        Первые три идут ОДНОЙ транзакцией с одним `commit()` в конце; порядок
        внутри неё существенен: партиции создаются ПЕРВЫМИ, потому что сторож
        аренды пишет в журнал записи о смерти похороненных задач, а писать их
        некуда, если партиции текущего месяца нет. Ретенция — отдельной
        транзакцией после (см. докстринг модуля).

        Исключение ЛЮБОГО из четырёх логируется и НЕ роняет воркера:
        обслуживание не должно быть способом убить обработку. Транзакция при
        этом откатывается — упавший оператор отравляет её целиком, и следующее
        дело в ней уже не выполнится.
        """
        now = self._monotonic()
        ensured_for: date | None = None
        dropped: tuple[str, ...] = ()
        requeued = 0
        dead = 0
        scheduled = 0

        do_partitions = force or self._is_due(
            self._partitions_at, now, self.settings.maintenance_interval_s
        )
        do_reap = force or self._is_due(self._reap_at, now, self.settings.reap_interval_s)
        do_schedule = self._scheduler is not None and (
            force or self._is_due(self._scheduler_at, now, self.settings.maintenance_interval_s)
        )
        do_retention = force or self._is_due(
            self._retention_at, now, self.settings.retention_interval_s
        )

        if do_partitions or do_reap or do_schedule:
            async with self._session_factory() as session:
                if do_partitions:
                    self._partitions_at = now
                    try:
                        ensured_for = await self._ensure_partitions(session)
                    except Exception:  # обслуживание не роняет обработку — см. докстринг
                        logger.exception("обслуживание: партиции журнала обеспечить не удалось")
                        await session.rollback()
                if do_reap:
                    self._reap_at = now
                    try:
                        requeued, dead = await self._reap(session)
                    except Exception:  # см. выше
                        logger.exception("обслуживание: сторож аренды не отработал")
                        await session.rollback()
                if do_schedule:
                    self._scheduler_at = now
                    try:
                        scheduled = await self._schedule(session)
                    except Exception:  # см. выше
                        logger.exception("обслуживание: планировщик обхода не отработал")
                        await session.rollback()
                await session.commit()

        if do_retention:
            self._retention_at = now
            async with self._session_factory() as session:
                try:
                    dropped = await drop_decision_partitions_older_than(
                        session, self.settings.decision_retention_months
                    )
                    await session.commit()
                except Exception:  # см. выше
                    logger.exception("обслуживание: ретенция журнала не отработала")
                    await session.rollback()

        return MaintenanceReport(
            partitions_ensured_for=ensured_for,
            partitions_dropped=dropped,
            requeued=requeued,
            dead=dead,
            scheduled=scheduled,
        )

    @staticmethod
    def _is_due(last_at: float | None, now: float, interval_s: float) -> bool:
        """Ни разу не делалось — созрело. Иначе — по монотонным часам."""
        return last_at is None or now - last_at >= interval_s

    async def _ensure_partitions(self, session: AsyncSession) -> date | None:
        """Партиции журнала на текущий и следующий месяц — если месяц
        СМЕНИЛСЯ с прошлого раза.

        «Граница месяца» определяется сравнением, а не таймером: месяц
        спрашивается у БД (`date_trunc('month', now())`), и расхождение с
        запомненным и есть та граница. Таймер здесь был бы гаданием о
        календаре, а сравнение стоит одного тика обслуживания в минуту.
        Возвращает месяц, для которого партиции обеспечены сейчас, либо
        `None` — «месяц тот же, делать было нечего».
        """
        month = await self._month_source(session)
        if month == self._ensured_month:
            return None
        await ensure_decision_partitions_around(session, month)
        # Запоминается ПОСЛЕ успешного создания: иначе одна неудача выключила
        # бы создание партиций до самой смены месяца.
        self._ensured_month = month
        return month

    async def _reap(self, session: AsyncSession) -> tuple[int, int]:
        """Возврат зависших задач и запись о смерти тех, у кого кончились
        попытки. Смерть пишет `pipeline.record_task_death` — см. докстринг
        модуля."""
        result = await self._queue_factory(session).reap_expired(datetime.now(UTC))
        if result.dead:
            journal = DecisionJournal(session, self._config_snapshot_id)
            for dead_task in result.dead:
                await record_task_death(
                    session,
                    journal,
                    dead_task,
                    max_attempts=self.settings.task_max_attempts,
                )
        return result.requeued, len(result.dead)

    async def _schedule(self, session: AsyncSession) -> int:
        """Постановка задач обхода по расписанию — задача 6. До неё
        `self._scheduler` всегда `None`, и сюда управление не доходит."""
        assert self._scheduler is not None
        scheduled = await self._scheduler.schedule_due(
            session, datetime.now(UTC), self.settings.worker_batch_size
        )
        return len(scheduled)
