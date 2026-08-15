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
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Protocol, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.journal import (
    DecisionJournal,
    current_month_of_database,
    decision_partitions_exist_around,
    drop_decision_partitions_older_than,
    ensure_decision_partitions_around,
)
from orion_aggregator.pipeline import SessionContext, record_task_death
from orion_aggregator.queue.protocol import TaskQueue

logger = logging.getLogger(__name__)

_Done = TypeVar("_Done")
"""Что возвращает одно дело такта обслуживания: у каждого свой ответ, а
обёртка, дающая ему собственную транзакцию, одна на всех."""


class ScheduledCrawl(Protocol):
    """Ровно та часть `scheduler.ScheduledCrawl`, которой пользуется такт
    обслуживания: БЫЛ ЛИ ОБХОД ПОСТАВЛЕН.

    Раньше здесь стоял `object`, и `MaintenanceReport.scheduled` считал длину
    списка — то есть отчитывался о поставленных обходах числом ОТОБРАННЫХ
    источников. Числа расходятся ровно там, где это важнее всего: второй такт
    по источнику с уже живой задачей обхода отбирает его снова (срок
    продвигается всегда — иначе источник с зависшим обходом крутился бы в
    выдаче каждый тик), но НЕ ставит ничего, и отчёт называл это единицей.
    Отчёт обслуживания не имеет права называть работу, которой нет, — по нему
    судят, идёт ли обход реестра.

    Читается ОДНО поле, а не весь `ScheduledCrawl`: `crawl_id` и `overdue_s` —
    знание планировщика, такту обслуживания оно не принадлежит."""

    @property
    def task_id(self) -> uuid.UUID | None: ...


class CrawlScheduler(Protocol):
    """Планировщик обхода (`scheduler.CrawlScheduler`). Здесь объявлена ровно
    та его часть, которой пользуется такт обслуживания, — протоколом, а не
    импортом: обслуживанию нужен один метод, и знать про очередь, журнал и
    реестр источников, из которых планировщик собран, оно не обязано.

    `scheduler=None` остаётся законным значением: тесты такта, которым
    планирование мешает, конструируют обслуживание без него, и шаг
    пропускается целиком."""

    async def schedule_due(
        self, session: AsyncSession, *, now: datetime, limit: int
    ) -> Sequence[ScheduledCrawl]: ...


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
    """Сколько задач обхода такт ПОСТАВИЛ — не сколько источников отобрал.
    Отобранный источник, чья постановка пропущена по Р4 (живая задача обхода
    уже стоит), сюда не входит: его срок продвинут, но новой работы в очереди
    не появилось. См. протокол `ScheduledCrawl` выше."""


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
        self._partitions_at: float | None = None
        self._reap_at: float | None = None
        self._scheduler_at: float | None = None
        self._retention_at: float | None = None

    async def run_due(self, *, force: bool = False) -> MaintenanceReport:
        """Делает то из четырёх дел, чей дроссель созрел. `force=True` — все
        четыре немедленно (старт воркера: партиции обязаны существовать ДО
        первого круга).

        У КАЖДОГО дела своя транзакция, и это не стилистика. DDL в PostgreSQL
        транзакционен: `rollback()`, которым такт отвечает на упавшего сторожа
        аренды (а падает он штатно — две одновременные уборки берут строки в
        разном порядке и получают взаимоблокировку), откатил бы вместе с ним и
        созданную этим же тактом партицию. Отчёт при этом продолжал бы
        утверждать, что партиции обеспечены. Дальше журналирует КАЖДАЯ стадия
        конвейера, и встаёт весь конвейер — при одной строке в логе. Общая
        транзакция связывала бы судьбу дел, у которых нет ничего общего, кроме
        того, что их делает один и тот же процесс.

        Порядок между тем существен: партиции идут ПЕРВЫМИ и коммитятся до
        того, как сторож аренды начнёт писать в журнал записи о смерти
        похороненных задач, — писать их некуда, если партиции текущего месяца
        нет.

        ЦЕНА ПЕРЕСТАНОВКИ ИЗМЕРЕНА, а не выведена: сторож аренды, поставленный
        выше партиций, на сцене «партиции текущего месяца нет + задача с
        исчерпанными попытками» даёт три следствия сразу, и ни одно не видно
        снаружи как отказ. `DecisionJournal.record` делает `flush()` сразу за
        `add`, поэтому `IntegrityError` поднимается ВНУТРИ `_reap`, а
        `_in_own_transaction` его перехватывает: отчёт называет `dead = 0` при
        умершей задаче, записи о смерти в журнале нет, и задача остаётся в
        `running` — откат снял вместе с записью и `UPDATE`, которым очередь её
        уже похоронила. Потеря при этом НЕ вечная: следующий такт идёт по
        созданной партиции и хоронит задачу как положено, то есть цена —
        интервал сторожа аренды молчания и один совравший отчёт. Сторож —
        `tests/worker/test_maintenance.py::
        test_the_death_of_a_task_is_recorded_even_when_the_month_has_no_partition_yet`.

        Исключение ЛЮБОГО из четырёх логируется и НЕ роняет воркера:
        обслуживание не должно быть способом убить обработку. Коммит при этом
        входит В ДЕЛО, а не следует за ним: обрыв соединения между работой и её
        фиксацией — тот же отказ дела, и в отчёт такое дело попасть не имеет
        права.

        ОТМЕТКА ДРОССЕЛЯ СТАВИТСЯ ПОСЛЕ ДЕЛА И ТОЛЬКО ЗА СДЕЛАННОЕ. Раньше она
        стояла перед вызовом и при отказе не откатывалась, то есть дело, которое
        НЕ отработало, повторялось не следующим кругом, а через полный свой
        интервал: 60 с у партиций журнала, 30 с у сторожа аренды и планировщика,
        час у ретенции. Цена названа не в общем виде: партиции текущего месяца
        нет, такт падает переходящей ошибкой — и следующие ~60 секунд КАЖДАЯ
        запись в журнал падает `IntegrityError`, а журналирует каждая стадия
        конвейера. Дроссель заведён против лишней РАБОТЫ, а несделанная работа
        лишней не бывает.
        """
        now = self._monotonic()
        ensured_for: date | None = None
        dropped: tuple[str, ...] = ()
        requeued = 0
        dead = 0
        scheduled = 0

        if force or self._is_due(self._partitions_at, now, self.settings.maintenance_interval_s):
            ensured_for, done = await self._in_own_transaction(
                "партиции журнала", self._ensure_partitions, None
            )
            if done:
                self._partitions_at = now
        if force or self._is_due(self._reap_at, now, self.settings.reap_interval_s):
            (requeued, dead), done = await self._in_own_transaction(
                "сторож аренды", self._reap, (0, 0)
            )
            if done:
                self._reap_at = now
        if self._scheduler is not None and (
            force or self._is_due(self._scheduler_at, now, self.settings.scheduler_interval_s)
        ):
            scheduled, done = await self._in_own_transaction(
                "планировщик обхода", self._schedule, 0
            )
            if done:
                self._scheduler_at = now
        if force or self._is_due(self._retention_at, now, self.settings.retention_interval_s):
            # Аннотация обязательна: голый `()` выводится как `tuple[()]` и не
            # сходится с `tuple[str, ...]`, который возвращает само дело.
            nothing_dropped: tuple[str, ...] = ()
            dropped, done = await self._in_own_transaction(
                "ретенция журнала", self._retention, nothing_dropped
            )
            if done:
                self._retention_at = now

        return MaintenanceReport(
            partitions_ensured_for=ensured_for,
            partitions_dropped=dropped,
            requeued=requeued,
            dead=dead,
            scheduled=scheduled,
        )

    async def _in_own_transaction(
        self,
        name: str,
        deed: Callable[[AsyncSession], Awaitable[_Done]],
        if_it_failed: _Done,
    ) -> tuple[_Done, bool]:
        """Одно дело такта: своя сессия, свой коммит ВНУТРИ перехвата, и
        `if_it_failed` в отчёт, если что-то из этого не удалось.

        Значение возвращается только после успешного коммита — отчёт
        обслуживания не имеет права назвать работу, которой в базе нет: по
        нему судят, обеспечены ли партиции и сколько задач вернулось в очередь.

        ОТВЕТОВ ДВА, И ВТОРОЙ НЕ ВЫВОДИТСЯ ИЗ ПЕРВОГО: по значению отличить
        отказ от успеха нельзя ни у одного из четырёх дел. `None` у партиций
        значит «обе на месте, делать было нечего», `(0, 0)` у сторожа аренды —
        «протухших не было», `()` у ретенции — «отцеплять нечего»; ровно эти же
        значения стоят в `if_it_failed`. Поэтому «дело отработало» —
        ОТДЕЛЬНЫЙ флаг, и по нему двигается дроссель (см. `run_due`), а не по
        догадке о содержимом отчёта.
        """
        async with self._session_factory() as session:
            try:
                done = await deed(session)
                await session.commit()
            except Exception:  # обслуживание не роняет обработку — см. докстринг run_due
                logger.exception("обслуживание: %s — дело не отработало", name)
                await session.rollback()
                return if_it_failed, False
            return done, True

    @staticmethod
    def _is_due(last_at: float | None, now: float, interval_s: float) -> bool:
        """Ни разу не делалось — созрело. Иначе — по монотонным часам."""
        return last_at is None or now - last_at >= interval_s

    async def _ensure_partitions(self, session: AsyncSession) -> date | None:
        """Партиции журнала на текущий и следующий месяц — если их нет.

        Спрашивается КАТАЛОГ, а не память процесса. Запомненный месяц («в этом
        месяце уже сделано») имеет право соврать: партицию сносит не только
        календарь, но и ручная уборка, восстановление из дампа, чужой скрипт, —
        и такт, поверивший себе, не пересоздал бы её до первого числа
        следующего месяца. Цена вопроса — два обращения к `to_regclass` раз в
        минуту.

        «Граница месяца» при этом определяется сравнением, а не таймером: месяц
        берётся из часов БД (`date_trunc('month', now())`), и его смена сама
        приводит к тому, что партиции следующего месяца ещё нет.

        Возвращает месяц, для которого партиции обеспечены ЭТИМ вызовом, либо
        `None` — «обе на месте, делать было нечего».
        """
        month = await self._month_source(session)
        if await decision_partitions_exist_around(session, month):
            return None
        await ensure_decision_partitions_around(session, month)
        return month

    async def _retention(self, session: AsyncSession) -> tuple[str, ...]:
        """Ретенция журнала. Отдельная транзакция ей нужна не только по общему
        правилу такта: `DETACH PARTITION` берёт на родителе `ACCESS EXCLUSIVE`,
        и держать его вместе с возвратом зависших задач значило бы остановить
        выдачу задач всем воркерам разом на время DDL."""
        return await drop_decision_partitions_older_than(
            session, self.settings.decision_retention_months
        )

    async def _reap(self, session: AsyncSession) -> tuple[int, int]:
        """Возврат зависших задач и запись о смерти тех, у кого кончились
        попытки. Смерть пишет `pipeline.record_task_death` — см. докстринг
        модуля.

        Момент истечения аренды НЕ передаётся: `lease_until` назначил сервер, и
        сравнивать его с `datetime.now(UTC)` этого процесса значило бы мерить
        двумя часами (см. `queue.postgres.PostgresTaskQueue.reap_expired`).
        Процесс, чьи часы ушли вперёд, забирал бы у живого воркера задачу с
        ещё не истёкшей арендой."""
        result = await self._queue_factory(session).reap_expired()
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
        """Постановка задач обхода по расписанию (`scheduler.CrawlScheduler`).

        Своя транзакция и свой перехват — по общему правилу такта, и здесь оно
        особенно существенно: отбор источников и постановка их задач обязаны
        стать фактом ВМЕСТЕ (продвинутый срок без задачи теряет обход на целый
        интервал), а упавшая постановка обязана откатить продвижение срока, но
        не должна ни ронять воркера, ни отменять работу соседних дел такта.

        Возвращается число ПОСТАВЛЕННЫХ задач обхода, а не отобранных
        источников: источник, чью постановку пропустил Р4 (живая задача обхода
        уже стоит), отобран и его срок продвинут, но работы в очереди от этого
        не прибавилось, и называть это поставленным обходом значит врать
        отчёту, по которому судят, идёт ли обход реестра. Разбор — в докстринге
        протокола `ScheduledCrawl`.

        `now` ЗДЕСЬ ОСТАЁТСЯ ЧАСАМИ ПРОЦЕССА, и это названный, а не
        просмотренный путь. Он той же природы, что вылеченный дефект срока
        задачи: `sources.next_crawl_at` назначает сервер (`clock_timestamp() +
        interval` в `SourceRepository._CLAIM_DUE_SQL`), а сравнивается он
        здесь с меткой процесса. Разница в цене. У задачи срок измеряется
        миллисекундами от постановки до захвата, и рассинхронизация в 40 мс
        задерживала КАЖДУЮ задачу либо выдавала повтор раньше его задержки; у
        источника срок измеряется часами (`crawl_interval_s`), и та же
        рассинхронизация сдвигает обход на свою величину, ничего не ломая:
        рано взятый источник всё равно упирается в ворота хоста (часы
        сервера), поздно взятый берётся следующим тактом, а само отставание
        измеримо — оно уезжает в `overdue_s`, который считает сервер. Второе:
        `now` тут не только предикат, но и `scheduled_at` в payload задачи, —
        сделать его серверным значит либо развести две метки, либо ходить за
        временем в базу отдельным запросом.
        """
        assert self._scheduler is not None
        scheduled = await self._scheduler.schedule_due(
            session, now=datetime.now(UTC), limit=self.settings.scheduler_batch_size
        )
        return sum(1 for crawl in scheduled if crawl.task_id is not None)
