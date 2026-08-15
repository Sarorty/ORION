"""Постоянный воркер: круг конвейера, сон до `next_ready_at`, обслуживание,
продление аренды и мягкая остановка. Точка входа —
`python -m orion_aggregator.worker`.

ЭТО ТО, ЧЕГО ЭТАПУ 0 НЕ ХВАТАЛО. Конвейер там проходил путь «реестр → очередь
→ загрузка → полка» ровно один раз и только когда его звали из теста. Цикл,
который документы этапа 0 приводили как критерий готовности, —
`while (n := await run_once(...))` — НЕВЕРЕН: ноль захваченных задач не
означает пустую очередь, потому что готовые задачи отсеиваются воротами хоста,
и при боевом интервале (2000 мс) такой цикл обрабатывает одну задачу и встаёт,
оставив полку пустой. Отсюда `sleep_for` ниже: спать до срока, который назвал
сам круг, а останавливаться — только по сигналу.

СЕССИИ. У круга своя, у обслуживания своя, у продления аренды своя, и это не
экономия, а требование. Продление аренды, сделанное на сессии задачи, было бы
невидимо `reap_expired` ровно до коммита этой задачи — то есть ровно до того
момента, ради которого оно написано. Собственной сессии на весь цикл воркер
поэтому не держит вовсе: он держит `async_sessionmaker`, а очередь строится из
той сессии, которую открыл тот, кому она нужна (`queue_factory`).

ИДЕНТИФИКАТОР УНИКАЛЕН НА КАЖДЫЙ ЗАПУСК. Сверка владельца задачи (Р2)
бессмысленна, если перезапущенный процесс носит тот же идентификатор, что и
его зависший предшественник: опоздавший `complete()` зависшего воркера прошёл
бы проверку и закрыл чужую работу.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import socket
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.fetching.robots import RobotsGate
from orion_aggregator.journal import (
    ConfigSnapshotRegistry,
    DecisionJournal,
    config_snapshot_payload,
)
from orion_aggregator.maintenance import Maintenance
from orion_aggregator.pipeline import LeaseHolder, Pipeline, RoundResult, SessionContext
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskQueue
from orion_aggregator.scheduler import CrawlScheduler
from orion_aggregator.storage.filesystem import FilesystemBlobStore

logger = logging.getLogger(__name__)

_STOP_SIGNALS: tuple[signal.Signals, ...] = (signal.SIGTERM, signal.SIGINT)


def make_worker_id(prefix: str) -> str:
    """`«{prefix}-{хост}-{pid}-{8 hex}»` — уникален НА КАЖДЫЙ ЗАПУСК процесса.

    Случайный хвост здесь не украшение и не «на всякий случай»: хост и pid
    переиспользуются операционной системой, и перезапущенный на том же хосте
    воркер вполне может получить pid своего зависшего предшественника. Тогда
    сверка владельца (Р2) перестаёт различать их: опоздавший `complete()`
    зависшего процесса пройдёт проверку и закроет работу, которую сейчас
    держит живой. Хост и pid при этом оставлены — по ним воркера находят в
    логах и в `SELECT worker_id FROM task`.
    """
    return f"{prefix}-{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


def sleep_for(result: RoundResult, now: datetime, settings: Settings) -> float:
    """Сколько секунд спать после круга с таким исходом.

    Четыре случая, и каждый закреплён прогоном
    (`tests/worker/test_worker_policy.py`):

    * круг ВЗЯЛ работу — ноль: пропускная способность воркера должна упираться
      в скорость сети, а не в длину сна;
    * `next_ready_at` назван — спать до него, но НЕ ДОЛЬШЕ
      `worker_idle_sleep_s`: круг воркера — единственное место, где вызываются
      обслуживание и планировщик обхода, и ворота хоста, поднятые
      `Crawl-delay`'ом до часа, не имеют права выключить их на час;
    * `next_ready_at is None` — готовых задач нет вовсе, спать тот же потолок:
      «до внешнего события» спать нельзя, разбудить воркера некому — зависшие
      задачи возвращает он сам;
    * `next_ready_at` уже в прошлом — `worker_min_sleep_s`: срок берётся в
      КОНЦЕ круга, а между концом круга и пробуждением проходит время, и
      ворота за него могли открыться. Нулевой сон превратил бы цикл в
      непрерывный опрос базы.

    `now` — часы ПРОЦЕССА, и здесь это допустимо, в отличие от срока задачи
    (`models/task.run_after`). Разность `next_ready_at - now` меряет двумя
    часами не ПРЕДИКАТ, а ДЛИТЕЛЬНОСТЬ, и ошибка в ней ровно равна
    рассинхронизации, а не накапливается: проснуться на неё раньше значит
    сходить в базу и уйти спать снова, позже — прождать её же. Обе стороны
    к тому же зажаты `worker_min_sleep_s` и `worker_idle_sleep_s`, так что
    рассинхронизация не может ни превратить цикл в непрерывный опрос, ни
    усыпить воркера дольше потолка. Спрашивать у базы её «сейчас» отдельным
    запросом ради этого — лишний круговорот на каждом холостом круге.
    """
    if result.claimed:
        return 0.0
    if result.next_ready_at is None:
        return settings.worker_idle_sleep_s
    until_ready = (result.next_ready_at - now).total_seconds()
    return min(max(until_ready, settings.worker_min_sleep_s), settings.worker_idle_sleep_s)


class LeaseKeeper:
    """Продлевает аренду задачи, пока та обрабатывается, — НА СВОЁМ
    СОЕДИНЕНИИ.

    Единственное, что отличает долгую задачу от повисшей. Без продления
    медленный источник выглядит как упавший воркер: сторож аренды возвращает
    его задачу в очередь, второй воркер качает ту же страницу, а первый
    доводит свою до конца — ровно та тройная загрузка одной страницы, которой
    болел предшественник.

    Своя сессия — не оптимизация, а условие работоспособности: продление,
    сделанное на сессии задачи, не видно другим соединениям до её коммита, то
    есть бесполезно ровно в том случае, ради которого написано (задача идёт
    дольше аренды и ещё не коммитилась).
    """

    def __init__(
        self,
        session_factory: Callable[[], SessionContext],
        queue_factory: Callable[[AsyncSession], TaskQueue],
        worker_id: str,
        lease: timedelta,
        interval_s: float,
    ) -> None:
        self._session_factory = session_factory
        self._queue_factory = queue_factory
        self._worker_id = worker_id
        self._lease = lease
        self._interval_s = interval_s
        self.lost = False
        """Задача, которую держим СЕЙЧАС, больше не наша: `extend_lease`
        ответил `False` (её забрал сторож аренды или ведёт другой воркер —
        Р2). Сбрасывается на входе в `hold`: флаг про текущую задачу, а не про
        историю воркера."""

    @asynccontextmanager
    async def hold(self, task_id: uuid.UUID) -> AsyncIterator[None]:
        """Пока тело блока выполняется, аренда задачи продлевается каждые
        `interval_s`.

        Выход из блока снимает фоновую задачу и ДОЖИДАЕТСЯ её: брошенная
        `asyncio.Task` продолжала бы продлевать аренду уже завершённой задачи,
        а незакрытая сессия — держать соединение. `CancelledError` глотается
        только здесь и только своя.
        """
        self.lost = False
        renewal = asyncio.create_task(self._renew_until_cancelled(task_id))
        try:
            yield
        finally:
            renewal.cancel()
            with suppress(asyncio.CancelledError):
                await renewal

    async def _renew_until_cancelled(self, task_id: uuid.UUID) -> None:
        """Сон, потом продление, — а не наоборот: аренда только что выдана
        `claim()`, и продлевать её в ту же миллисекунду незачем."""
        while True:
            await asyncio.sleep(self._interval_s)
            try:
                async with self._session_factory() as session:
                    still_ours = await self._queue_factory(session).extend_lease(
                        task_id, self._worker_id, self._lease
                    )
                    # Коммит — здесь же: незакоммиченное продление невидимо
                    # сторожу аренды, то есть его как будто нет.
                    await session.commit()
            except Exception:  # отказ продления не должен ронять задачу
                # Продление — страховка, а не работа. Уронив здесь обработку,
                # мы обменяли бы «задачу, возможно, реанимируют» на «задача
                # точно потеряна вместе с уже скачанным».
                logger.exception("продление аренды задачи %s не удалось", task_id)
                # И по той же причине не выключаем страховку насовсем:
                # `continue`, а не `return`. Одна неудача — обрыв соединения,
                # таймаут пула, отказ коммита — не означает, что аренда
                # потеряна; она означает ровно то, что ЭТА попытка не доехала.
                # Следующая через `interval_s` (60 с) ещё успеет: аренда живёт
                # `task_lease_s` (300 с), то есть у страховки четыре запаса
                # подряд, и задача уходит сторожу аренды только если не доедет
                # ни одна из четырёх. Выход из цикла тратил бы все четыре на
                # первом же переходящем сбое — и молча: `lost` на этом пути не
                # поднимается (и не должен, он про смену владельца, а не про
                # недоступность базы), так что ни код, ни журнал не узнали бы,
                # что страховки больше нет.
                #
                # Цена: если база недоступна долго, продление не поможет всё
                # равно — задачу заберёт сторож аренды, — зато и не навредит.
                # Круг продления стоит одного запроса раз в `interval_s`, и
                # неудачный обходится тем же, чем удачный.
                continue
            if not still_ours:
                logger.warning("задача %s больше не наша, продление прекращено", task_id)
                self.lost = True
                return


@dataclass(frozen=True, slots=True)
class WorkerReport:
    """Итог прогона воркера. `stopped_by_signal` отличает мягкую остановку от
    исчерпания `max_rounds`: первое — штатная выкатка, второе — ручной или
    тестовый прогон."""

    rounds: int
    claimed: int
    settled: int
    stopped_by_signal: bool


class Worker:
    """Цикл: обслуживание, круг конвейера, сон до названного круга срока."""

    def __init__(
        self,
        worker_id: str,
        pipeline: Pipeline,
        maintenance: Maintenance,
        settings: Settings,
        stop: asyncio.Event | None = None,
    ) -> None:
        self._worker_id = worker_id
        self._pipeline = pipeline
        self._maintenance = maintenance
        self._settings = settings
        self._stop = stop if stop is not None else asyncio.Event()

    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def stop(self) -> asyncio.Event:
        return self._stop

    @property
    def lease_keeper(self) -> LeaseHolder:
        """Сторож аренды этого воркера — тот же, что у его конвейера. Второго
        быть не может: аренду продлевает тот, кто держит задачу."""
        return self._pipeline.lease_keeper

    async def run(self, max_rounds: int | None = None) -> WorkerReport:
        """Крутит круги до сигнала (или до `max_rounds` — в тестах и при
        `--once`).

        Обслуживание вызывается ПЕРЕД первым кругом принудительно: партиции
        журнала обязаны существовать до того, как первая же стадия конвейера
        попытается записать решение.

        Сигнал проверяется МЕЖДУ кругами, а не внутри. Внутрь он не проникает
        намеренно: прерванная посередине пачка оставила бы задачи в `running`
        до истечения аренды, то есть обменяла бы секунды остановки на минуты
        простоя.
        """
        await self._maintenance.run_due(force=True)
        rounds = claimed = settled = 0
        while not self._stop.is_set() and (max_rounds is None or rounds < max_rounds):
            await self._maintenance.run_due()
            result = await self._pipeline.run_once(self._worker_id)
            rounds += 1
            claimed += result.claimed
            settled += result.settled
            if self._stop.is_set():
                break
            if max_rounds is not None and rounds >= max_rounds:
                # Спать после ПОСЛЕДНЕГО круга незачем: спим ради следующего
                # круга, а следующего не будет. Без этой проверки прогон на
                # `--once` платил бы полным `worker_idle_sleep_s` ни за что.
                break
            delay = sleep_for(result, datetime.now(UTC), self._settings)
            if delay:
                await self._sleep_interruptibly(delay)
        return WorkerReport(
            rounds=rounds,
            claimed=claimed,
            settled=settled,
            stopped_by_signal=self._stop.is_set(),
        )

    async def _sleep_interruptibly(self, delay: float) -> None:
        """Сон, который сигнал прерывает немедленно: `asyncio.sleep` заставил
        бы остановку ждать конца сна — до пяти секунд на пустой очереди."""
        with suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=delay)


def install_stop_handlers(
    loop: asyncio.AbstractEventLoop, stop: asyncio.Event
) -> Callable[[], None]:
    """Ставит обработчики SIGTERM/SIGINT, возвращает функцию их снятия.

    ПЕРВЫЙ сигнал ставит событие — воркер дорабатывает круг и выходит.
    ВТОРОЙ снимает обработчик, возвращает штатное поведение сигнала и шлёт его
    себе снова: процесс умирает немедленно. Задачи при этом остаются в
    `running`, но это известный путь, а не потеря — их вернёт сторож аренды.
    Тот, кто жмёт Ctrl-C дважды, просит именно этого, и отказывать ему,
    дожидаясь конца пачки, значило бы вынуждать его слать SIGKILL.

    Функция снятия нужна не только тестам: обработчик держит ссылку на цикл
    событий, и оставленный после его закрытия он превращает следующий сигнал в
    исключение внутри чужого цикла.
    """

    def on_signal(received: signal.Signals) -> None:
        if stop.is_set():
            _restore_default_handler(loop, received)
            os.kill(os.getpid(), received)
            return
        logger.warning("получен %s: воркер остановится после текущего круга", received.name)
        stop.set()

    for stop_signal in _STOP_SIGNALS:
        loop.add_signal_handler(stop_signal, on_signal, stop_signal)

    def uninstall() -> None:
        for stop_signal in _STOP_SIGNALS:
            loop.remove_signal_handler(stop_signal)

    return uninstall


def _restore_default_handler(loop: asyncio.AbstractEventLoop, received: signal.Signals) -> None:
    loop.remove_signal_handler(received)
    signal.signal(
        received,
        signal.default_int_handler if received is signal.SIGINT else signal.SIG_DFL,
    )


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m orion_aggregator.worker",
        description="Постоянный воркер ORION: круг конвейера, обслуживание, мягкая остановка.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="один круг и выход (проверка развёртывания, ручной прогон)",
    )
    parser.add_argument(
        "--rounds",
        type=int,
        default=None,
        help="сделать ровно N кругов и выйти; без флага — крутиться до сигнала",
    )
    return parser.parse_args(argv)


async def main(argv: Sequence[str] | None = None) -> int:
    """Прод-сборка воркера: движок → `make_sessionmaker` → фабрика очереди ОТ
    СЕССИИ → конвейер, сторож аренды и обслуживание поверх одной и той же
    фабрики сессий.

    Сборка «одна сессия на весь цикл, очередь на ней же» здесь невозможна
    именно по построению — очередь строит тот, кто открыл сессию. Ровно эта
    поломка (аренда, не попадающая в ту же транзакцию, что и `commit()`)
    делала конструкцию этапа 0 несобираемой в проде.
    """
    args = _parse_args(argv)
    max_rounds = 1 if args.once else args.rounds
    settings = get_settings()
    worker_id = make_worker_id(settings.worker_id_prefix)
    engine = make_engine(str(settings.database_url))
    try:
        session_factory = make_sessionmaker(engine)

        def queue_factory(session: AsyncSession) -> TaskQueue:
            return PostgresTaskQueue(session, settings)

        async with session_factory() as session:
            config_snapshot_id = await ConfigSnapshotRegistry(session).ensure(
                config_snapshot_payload(settings)
            )
            await session.commit()

        blobs = FilesystemBlobStore(settings.blob_root)
        async with make_http_client(settings) as client:
            # Ворота вежливости получают ТУ ЖЕ фабрику сессий, что и всё
            # остальное, и тот же клиент, что загрузчик: `/robots.txt` уходит с
            # тем же `User-Agent` и таймаутом. Сессию под запись кэша ворота
            # открывают СВОЮ (см. докстринг `RobotsGate`) — кэш хоста не
            # результат работы задачи и вместе с ней откатываться не должен.
            robots = RobotsGate(session_factory, client, settings)

            lease_keeper = LeaseKeeper(
                session_factory,
                queue_factory,
                worker_id,
                timedelta(seconds=settings.task_lease_s),
                settings.worker_lease_renew_interval_s,
            )
            pipeline = Pipeline(
                session_factory,
                queue_factory,
                robots,
                blobs,
                Downloader(client, settings, blobs),
                config_snapshot_id,
                settings,
                lease_keeper=lease_keeper,
            )
            # Планировщик обхода собирается ЗДЕСЬ и передаётся обслуживанию:
            # пока на его месте стоял `None`, задачи в очередь ставили только
            # тест и `Pipeline.enqueue_source` — то есть в проде обход по
            # расписанию не начинался никогда. Фабрики те же, что у конвейера:
            # очередь и журнал строятся из сессии, которую откроет такт
            # обслуживания, и попадают в ту же транзакцию, что и продвижение
            # `next_crawl_at`.
            scheduler = CrawlScheduler(
                queue_factory,
                lambda session: DecisionJournal(session, config_snapshot_id),
            )
            maintenance = Maintenance(
                session_factory, queue_factory, scheduler, config_snapshot_id, settings
            )
            stop = asyncio.Event()
            uninstall = install_stop_handlers(asyncio.get_running_loop(), stop)
            logger.info("воркер %s запущен", worker_id)
            try:
                report = await Worker(worker_id, pipeline, maintenance, settings, stop).run(
                    max_rounds
                )
            finally:
                uninstall()
        logger.info(
            "воркер %s остановлен: кругов %d, взято %d, закрыто %d, по сигналу %s",
            worker_id,
            report.rounds,
            report.claimed,
            report.settled,
            report.stopped_by_signal,
        )
        return 0
    finally:
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    raise SystemExit(asyncio.run(main()))
