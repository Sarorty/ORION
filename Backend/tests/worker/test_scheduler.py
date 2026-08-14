"""Планировщик обхода: кто ставит, что при отставании, что при гонке.

ПОЧЕМУ ФИКСТУРЫ ЗДЕСЬ, А НЕ В `conftest.py` ПАКЕТА. Тестам планировщика нужны
две вещи, которых у соседей нет: сессия, В КОТОРОЙ идёт планирование (у
`schedule_due` коммит за вызывающим, и половина проверок смотрит на
НЕЗАКОММИЧЕННОЕ состояние), и вторая, независимая сессия для гонки. Обе
строятся из той же `session_factory`, что и у соседей, — то есть на той же
эфемерной базе пакета, пустой перед каждым тестом.

ПОЧЕМУ `db_probe` ЗДЕСЬ СВОЙ. Проба пакета (`conftest._DbProbe`) смотрит на
базу НЕЗАВИСИМЫМ соединением — ей так и надо: она проверяет то, что видно
другому процессу. Здесь это не годится вовсе: `schedule_due` ничего не
коммитит (коммит — за `Maintenance`), и независимое соединение увидело бы
пустую очередь при полностью исправном планировщике. Поэтому местная проба
задаёт вопросы ТОЙ ЖЕ сессии, в которой шло планирование. В тесте гонки, где
обе стороны коммитят по-настоящему, она видит их результат по общему правилу
READ COMMITTED: каждый новый оператор берёт свежий снимок.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
import sqlalchemy as sa
from pydantic import PostgresDsn
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orion_aggregator import worker
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.source_state import SourceState, SourceType
from orion_aggregator.journal import DecisionJournal
from orion_aggregator.maintenance import Maintenance
from orion_aggregator.models.source import Source
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskKind, TaskSpec, TaskStatus
from orion_aggregator.scheduler import CrawlScheduler

pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------------
# Сессии: одна для планирования, две для гонки.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def session(session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    """Сессия, в которой идёт планирование, — НАСТОЯЩАЯ, из прод-фабрики.

    Savepoint-изолированная сессия из `tests/conftest.py` здесь не годится:
    тест гонки коммитит по-настоящему и требует двух РАЗНЫХ соединений, иначе
    `SKIP LOCKED` нечего пропускать — своя же блокировка внутри одной
    транзакции не видна как чужая.
    """
    async with session_factory() as opened:
        yield opened
        await opened.rollback()


@pytest_asyncio.fixture
async def two_sessions(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[tuple[AsyncSession, AsyncSession]]:
    """Два планировщика — это два РАЗНЫХ соединения, а не два объекта на одном:
    право на постановку разыгрывается блокировкой строки в базе, и внутри одной
    транзакции разыгрывать нечего."""
    async with session_factory() as left, session_factory() as right:
        yield left, right
        await left.rollback()
        await right.rollback()


# ---------------------------------------------------------------------------
# Источники: закоммиченные, с моментами от часов процесса, а не из календаря.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def make_source(session: AsyncSession) -> Callable[..., Awaitable[Source]]:
    """Источник в реестре, ЗАКОММИЧЕННЫЙ сразу.

    Коммит нужен обеим сторонам: второму планировщику в тесте гонки (он смотрит
    на базу своим соединением, и незакоммиченной строки для него не существует)
    и тесту отката (`before` обязан пережить `rollback`, которым тест отвечает
    на упавшую постановку, — иначе тест сверял бы откат с откатом).

    Сроки — от часов процесса и параметров, без единого календарного литерала:
    тест, прибитый к конкретной дате, краснеет на исправном коде в первый же
    день следующего месяца.
    """
    counter = itertools.count(1)

    async def factory(
        *,
        home_url: str | None = None,
        entry_point_url: str | None = None,
        state: SourceState = SourceState.ACTIVE,
        next_crawl_at: datetime | None = None,
        crawl_interval_s: int = 3600,
        parse_rules_version: int = 1,
    ) -> Source:
        number = next(counter)
        home = home_url if home_url is not None else f"https://source-{number}.example/"
        source = Source(
            name=f"источник {number}",
            home_url=home,
            type=SourceType.FEED,
            entry_point_url=entry_point_url if entry_point_url is not None else f"{home}feed",
            crawl_interval_s=crawl_interval_s,
            parse_rules_version=parse_rules_version,
            state=state,
            next_crawl_at=(
                next_crawl_at
                if next_crawl_at is not None
                else datetime.now(UTC) - timedelta(seconds=1)
            ),
        )
        session.add(source)
        await session.commit()
        return source

    return factory


# ---------------------------------------------------------------------------
# Сам планировщик: настоящий, с падающей очередью, считающий вызовы.
# ---------------------------------------------------------------------------


@pytest.fixture
def scheduler_settings(worker_settings: Settings) -> Settings:
    """Умолчания САМОГО `Settings` для двух настроек планировщика — тем же
    приёмом, что и боевые интервалы у соседей: значения читаются из полей
    модели, а не пишутся литералами, иначе `.env` разработчика молча менял бы
    смысл проверок дросселя и размера пачки."""
    return worker_settings.model_copy(
        update={
            name: Settings.model_fields[name].default
            for name in ("scheduler_interval_s", "scheduler_batch_size")
        }
    )


@pytest.fixture
def scheduler_factory(
    scheduler_settings: Settings, config_snapshot_id: int
) -> Callable[..., CrawlScheduler]:
    """Планировщик собирается ровно как в проде: фабрика очереди ОТ СЕССИИ и
    фабрика журнала ОТ СЕССИИ.

    Сессия принимается параметром и телом не используется — намеренно: она
    называет ту сессию, с которой планировщик будет позван, а очередь и журнал
    он строит из неё сам в момент вызова. Другой сессии в этом месте взять
    негде, и подсунуть её мимо `schedule_due` нельзя.
    """

    def factory(_session: AsyncSession | None = None) -> CrawlScheduler:
        return CrawlScheduler(
            lambda bound: PostgresTaskQueue(bound, scheduler_settings),
            lambda bound: DecisionJournal(bound, config_snapshot_id),
            scheduler_settings,
        )

    return factory


@pytest.fixture
def scheduler(
    scheduler_factory: Callable[..., CrawlScheduler], session: AsyncSession
) -> CrawlScheduler:
    return scheduler_factory(session)


class _BrokenQueue:
    """Очередь, у которой падает постановка. Отказ здесь не гипотеза: обрыв
    соединения посреди пачки источников выглядит ровно так."""

    async def enqueue(self, spec: TaskSpec) -> uuid.UUID | None:
        raise RuntimeError("симулированный отказ постановки задачи обхода")


@pytest.fixture
def scheduler_with_broken_queue(
    scheduler_settings: Settings, config_snapshot_id: int
) -> CrawlScheduler:
    def broken(_session: AsyncSession) -> Any:
        return _BrokenQueue()

    return CrawlScheduler(
        broken,
        lambda bound: DecisionJournal(bound, config_snapshot_id),
        scheduler_settings,
    )


class _CountingScheduler:
    """Планировщик, считающий, КОГДА и С КАКОЙ пачкой его позвал такт
    обслуживания. Дроссель проверяется отсутствием вызова, а не дешевизной
    вызова, поэтому нужен счётчик; размер пачки — тем же счётчиком, потому что
    иначе его подмена соседней настройкой снаружи неразличима."""

    def __init__(self) -> None:
        self.batches: list[int] = []

    async def schedule_due(
        self, session: AsyncSession, *, now: datetime, limit: int
    ) -> list[object]:
        self.batches.append(limit)
        return []


# ---------------------------------------------------------------------------
# Проба: те же вопросы, но ТОЙ ЖЕ сессии (см. докстринг модуля).
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Task:
    url_normalized: str | None
    url_raw: str | None
    host: str | None
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class _Decision:
    stage: str
    outcome: str
    reason: str
    source_rules_version: int


class _SchedulerProbe:
    def __init__(self, session: AsyncSession, independent: Any) -> None:
        self._session = session
        self.independent = independent
        """Проба ПАКЕТА, на своём соединении. Берётся отсюда, а не пишется
        заново: у неё уже есть вопросы про партиции журнала и про статусы
        задач, а третья копия арифметики имени партиции разъехалась бы с
        обеими. Ею спрашивают ровно то, что обязано быть ЗАКОММИЧЕНО чужой
        транзакцией, — местная проба на такой вопрос отвечать не умеет и не
        должна."""

    async def count_tasks(self, *, kind: TaskKind) -> int:
        result = await self._session.execute(
            sa.text("SELECT count(*) FROM task WHERE kind = :kind"), {"kind": kind.value}
        )
        return int(result.scalar_one())

    async def count_decisions(self) -> int:
        result = await self._session.execute(sa.text("SELECT count(*) FROM decision"))
        return int(result.scalar_one())

    async def single_task(self, *, kind: TaskKind) -> _Task:
        """Ровно ОДНА задача этого вида — строгость намеренна: вторая задача
        обхода того же источника и есть та поломка, которую сторожит Р4."""
        result = await self._session.execute(
            sa.text(
                "SELECT url_normalized, url_raw, host, payload::text AS payload "
                "FROM task WHERE kind = :kind"
            ),
            {"kind": kind.value},
        )
        row = result.one()
        return _Task(
            url_normalized=row.url_normalized,
            url_raw=row.url_raw,
            host=row.host,
            payload=json.loads(row.payload),
        )

    async def single_task_payload(self, *, kind: TaskKind) -> dict[str, Any]:
        return (await self.single_task(kind=kind)).payload

    async def single_decision_for(self, url_raw: str) -> _Decision:
        """Записи ищутся по ИСХОДНОМУ адресу: тест называет точку входа так,
        как она стоит в реестре, а не так, как её видит дедупликация."""
        result = await self._session.execute(
            sa.text(
                "SELECT stage, outcome, reason, source_rules_version "
                "FROM decision WHERE url_raw = :url"
            ),
            {"url": url_raw},
        )
        row = result.one()
        return _Decision(
            stage=row.stage,
            outcome=row.outcome,
            reason=row.reason,
            source_rules_version=row.source_rules_version,
        )


@pytest.fixture
def db_probe(session: AsyncSession, db_probe: Any) -> _SchedulerProbe:
    """Местная проба поверх пробы пакета: второй аргумент — та самая
    `conftest._DbProbe`, которую это имя закрывает собой (переопределение
    фикстуры вправе попросить закрытую им же фикстуру уровнем выше)."""
    return _SchedulerProbe(session, independent=db_probe)


_LOCK_WAIT_CEILING_S = 2
"""Потолок ОЖИДАНИЯ БЛОКИРОВКИ в тесте гонки, серверный.

Исправный планировщик не ждёт никогда: `SKIP LOCKED` уводит второго без
источника, а не ставит его в очередь за первым. Поэтому любое ожидание здесь
есть сам предмет проверки — и оно обязано КОНЧАТЬСЯ. Без потолка сцена не
имела ни одной формы отказа, кроме зависания: три разные поломки атомарности
краснели только по потолку в 30 секунд, а сниматься приходилось teardown'у на
подвисшем соединении — прогон файла однажды не уложился и в десять минут.
Секунды хватает с запасом, две взяты на загруженную машину."""


async def _schedule_without_waiting(
    scheduler: CrawlScheduler, session: AsyncSession, now: datetime
) -> list[Any]:
    """Планирование, которому запрещено ЖДАТЬ чужую блокировку.

    `lock_timeout` — серверный, и это существенно: `asyncio.wait_for` снаружи
    оборвал бы ожидание в Python, оставив запрос висеть в базе, а соединение —
    непригодным для отката; потолок на стороне сервера снимает сам запрос, и
    сессия остаётся живой для teardown.

    Ожидание превращается в ВНЯТНОЕ утверждение, а не в чужую ошибку драйвера:
    «планировщик ждал» и есть диагноз, ради которого сцена существует.
    """
    await session.execute(sa.text(f"SET LOCAL lock_timeout = '{_LOCK_WAIT_CEILING_S}s'"))
    try:
        return await scheduler.schedule_due(session, now=now, limit=10)
    except DBAPIError as waited:
        pytest.fail(
            f"планировщик ЖДАЛ чужой блокировки дольше {_LOCK_WAIT_CEILING_S} с вместо того, "
            "чтобы уйти без источника: право на постановку разыгрывается не одним оператором "
            f"под FOR UPDATE SKIP LOCKED ({type(waited.orig).__name__})"
        )


# ---------------------------------------------------------------------------
# Тесты.
# ---------------------------------------------------------------------------


async def test_a_due_source_is_enqueued_and_its_next_crawl_at_moves_forward(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Базовый круг планирования. До этой задачи `due_for_crawl` существовал,
    но его не звала ни одна строка рабочего кода: конвейер запускался только
    руками из теста."""
    source = await make_source(
        next_crawl_at=datetime.now(UTC) - timedelta(seconds=1), crawl_interval_s=3600
    )
    scheduled = await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)
    assert [s.source_id for s in scheduled] == [source.id]
    assert scheduled[0].task_id is not None
    await session.refresh(source)
    assert source.next_crawl_at > datetime.now(UTC) + timedelta(minutes=55)
    # Вторая половина того же утверждения: поставленный обход НЕ пишет решений
    # в журнал. «Обойдён с опозданием» — не решение о материале, места в
    # словаре исходов ему нет, и записанное обобщённым исходом оно отравило бы
    # долю обобщённых исходов, у которой порог 1%. Отставание измеряется
    # наблюдением за источником (задача 7), а не журналом решений.
    assert await db_probe.count_decisions() == 0


async def test_next_crawl_at_is_advanced_from_now_not_from_the_missed_deadline(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
) -> None:
    """Отставание не навёрстывается. Источник с часовым интервалом,
    просроченный на сутки, обязан получить один обход и срок «сейчас + час»,
    а не двадцать четыре постановки подряд и не срок, оставшийся в прошлом
    (иначе он навсегда первый в выдаче, отсортированной по `next_crawl_at`, и
    вытесняет остальные источники)."""
    now = datetime.now(UTC)
    source = await make_source(next_crawl_at=now - timedelta(days=1), crawl_interval_s=3600)
    scheduled = await scheduler.schedule_due(session, now=now, limit=10)
    assert len(scheduled) == 1
    await session.refresh(source)
    assert source.next_crawl_at > now


async def test_the_overdue_lag_is_carried_into_the_task_payload(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Пропущенный обход не восстанавливается, но факт отставания обязан
    остаться измеримым: `overdue_s` едет в payload и станет `schedule_lag_s`
    наблюдения (задача 7). Иначе «мы не успеваем обходить реестр» отличается
    от «источник замолчал» только на глаз."""
    now = datetime.now(UTC)
    await make_source(next_crawl_at=now - timedelta(hours=2), crawl_interval_s=3600)
    scheduled = await scheduler.schedule_due(session, now=now, limit=10)
    assert scheduled[0].overdue_s == pytest.approx(7200, abs=60)
    payload = await db_probe.single_task_payload(kind=TaskKind.COLLECT_LIST)
    assert payload["overdue_s"] == pytest.approx(7200, abs=60)
    assert payload["crawl_id"] == str(scheduled[0].crawl_id)


async def test_two_schedulers_do_not_enqueue_the_same_source_twice(
    two_sessions: tuple[AsyncSession, AsyncSession],
    scheduler_factory: Callable[..., CrawlScheduler],
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Гонка постановки — главный вопрос задачи: планирует КАЖДЫЙ воркер.
    Отбор и продвижение `next_crawl_at` идут одним оператором под `FOR UPDATE
    SKIP LOCKED`; два параллельных планировщика обязаны дать ровно одну
    задачу. Раздельные SELECT и UPDATE оставили бы то же окно, на котором
    нагрузочный прогон этапа 0 поймал до 75% повторных выдач в `claim()`."""
    left_session, right_session = two_sessions
    await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    now = datetime.now(UTC)
    results = await asyncio.gather(
        _schedule_without_waiting(scheduler_factory(left_session), left_session, now),
        _schedule_without_waiting(scheduler_factory(right_session), right_session, now),
    )
    await left_session.commit()
    await right_session.commit()
    assert sum(len(r) for r in results) == 1
    assert await db_probe.count_tasks(kind=TaskKind.COLLECT_LIST) == 1


async def test_a_source_with_a_live_crawl_task_is_not_enqueued_again(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Р4: живая задача на адрес — одна. Постановка возвращает `None`, это не
    ошибка. `next_crawl_at` продвигается всё равно — иначе источник с
    зависшим обходом крутился бы в выдаче планировщика каждый тик.

    Но и не молчание («Интерфейсы», докстринг `enqueue`): пропуск записывается
    решением стадии `QUEUE` с исходом `duplicate_by_url`. В знаменатель метрики
    Р9 стадия `QUEUE` не входит, а «обход не поставлен» перестаёт быть
    невидимым."""
    source = await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)
    await session.execute(
        sa.update(Source).where(Source.id == source.id).values(next_crawl_at=datetime.now(UTC))
    )
    again = await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)
    assert again[0].task_id is None
    assert await db_probe.count_tasks(kind=TaskKind.COLLECT_LIST) == 1
    await session.refresh(source)
    assert source.next_crawl_at > datetime.now(UTC)
    decision = await db_probe.single_decision_for(source.entry_point_url)
    assert (decision.stage, decision.outcome) == ("queue", "duplicate_by_url")


async def test_the_crawl_task_carries_the_normalized_entry_point(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Без `url_normalized` частичный уникальный индекс Р4 задачу обхода не
    накрывает: NULL'ы в уникальном индексе PostgreSQL считает различными, и
    защита от двойной постановки молча не работает именно для тех задач,
    которые ставит автоматика.

    Стык с задачей 3: колонка `task.url_raw` заведена ради записи о смерти
    задачи, и планировщик обязан её заполнять наравне с `url_normalized`.
    Пустая колонка здесь означала бы, что запись о смерти задачи обхода не
    сможет назвать адрес — ровно то же расхождение путей, которое задача 3
    закрывает у `ClaimedTask.url_raw`."""
    await make_source(entry_point_url="https://a.example/feed/")
    await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)
    task = await db_probe.single_task(kind=TaskKind.COLLECT_LIST)
    assert task.url_normalized == "https://a.example/feed"
    assert task.url_raw == "https://a.example/feed/"
    assert task.host == "a.example"


async def test_retired_and_quarantined_sources_are_never_scheduled(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
) -> None:
    """У предшественника все 116 источников были помечены `enabled`, включая
    шесть без связи. Состояние источника — единственный рычаг, и он обязан
    выключать обход, а не только окраску в отчёте.

    Рядом стоит просроченный ACTIVE-источник: без него пустой список
    выполняется и при полностью сломанной выборке, то есть тест был бы зелёным
    ровно тогда, когда обход не работает вовсе."""
    overdue = datetime.now(UTC) - timedelta(days=1)
    await make_source(
        home_url="https://retired.example/", state=SourceState.RETIRED, next_crawl_at=overdue
    )
    await make_source(
        home_url="https://quarantined.example/",
        state=SourceState.QUARANTINED,
        next_crawl_at=overdue,
    )
    alive = await make_source(
        home_url="https://active.example/", state=SourceState.ACTIVE, next_crawl_at=overdue
    )
    scheduled = await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)
    assert [s.source_id for s in scheduled] == [alive.id]


async def test_the_batch_takes_the_most_overdue_first_across_all_schedulable_states(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
) -> None:
    """ПАЧКА ОТБИРАЕТСЯ ПО СРОКУ ЦЕЛИКОМ, а не по сроку ВНУТРИ СОСТОЯНИЯ.
    `ORDER BY next_crawl_at` в CTE `due` оператора `_CLAIM_DUE_SQL` —
    единственное, что это обеспечивает, и до этого теста его снятие оставляло
    сюиту зелёной (воспроизведено, 1123 passed).

    МЕХАНИЗМ ИЗМЕРЕН, А НЕ ВЫВЕДЕН, и измерение исправило две ошибки в
    рассуждении — обе стоит назвать, потому что обе выглядели убедительно.

    ОШИБКА ПЕРВАЯ: «без сортировки читается физический порядок». Неверно.
    `EXPLAIN` на этой самой сцене показывает `Index Scan using
    ix_sources_state_next_crawl_at` даже на пяти строках, то есть выдача и без
    `ORDER BY` идёт в порядке ИНДЕКСА. Сцена, построенная на обратном порядке
    строк в куче, проходила при снятом `ORDER BY` — то есть была бы сторожем,
    который не сторожит. Индекс покрывает `(state, next_crawl_at)`, а
    `ORDER BY` добавляет в план узел `Sort` — вот его настоящая работа.

    ОШИБКА ВТОРАЯ: «при `scheduler_batch_size = 64` против 72 машинных
    источников оставшиеся восемь могут не попасть в следующий тик». Тоже
    неверно: взятые источники тем же оператором получают `next_crawl_at` в
    будущем и просроченными быть перестают, так что при одном воркере ровно те
    восемь и составят всё просроченное множество следующего тика — с
    сортировкой и без неё.

    ЧТО НА САМОМ ДЕЛЕ ПОКУПАЕТСЯ. Индекс ведёт по `state` ПЕРВЫМ, а состояния
    сравниваются как текст: `active` < `degraded` < `dormant`. Значит без
    `ORDER BY` выдача — это «сначала ВСЕ активные по сроку, потом деградировавшие,
    потом спящие», и просроченный на двадцать минут DORMANT стоит позади
    активного, просроченного на одну. Пока просроченных не больше пачки, это
    незаметно; как только больше — а это реестр после простоя или источники с
    интервалом короче периода тика — деградировавшие и спящие голодают за
    активными СИСТЕМАТИЧЕСКИ, а не по случайности. Голодают ровно те, кто уже
    сбоил: DEGRADED и DORMANT — состояния лестницы деградации (этапы 7-8), и
    отставание, по которому о них будут судить, накапливалось бы у них от
    самого механизма отбора. Это тот же класс поломки, за который
    предшественник платил 57 штурмами одного молчащего источника за проход,
    только с обратным знаком.

    Отсюда и форма сцены: самые просроченные — НЕ активные.
    """
    now = datetime.now(UTC)
    lag_of_state = {
        SourceState.ACTIVE: 1,
        SourceState.DEGRADED: 10,
        SourceState.DORMANT: 20,
    }
    sources = {
        state: await make_source(
            home_url=f"https://{state.value}.example/",
            state=state,
            next_crawl_at=now - timedelta(minutes=lag),
        )
        for state, lag in lag_of_state.items()
    }
    # Ещё два активных, чтобы «первые два по индексу» были именно активными:
    # без них пачка из двух захватила бы деградировавший и по ошибке прошла бы.
    for extra in (2, 3):
        await make_source(
            home_url=f"https://active-{extra}.example/",
            next_crawl_at=now - timedelta(minutes=extra),
        )

    taken = await scheduler.schedule_due(session, now=now, limit=2)

    assert [crawl.source_id for crawl in taken] == [
        sources[SourceState.DORMANT].id,
        sources[SourceState.DEGRADED].id,
    ], (
        "пачка взята по сроку ВНУТРИ состояния, а не по сроку целиком: "
        "деградировавшие и спящие источники голодают за активными"
    )
    # То же утверждение числом, которое уезжает в payload задачи и в
    # наблюдение за источником: отставание убывает вдоль пачки.
    assert [round(crawl.overdue_s) for crawl in taken] == [20 * 60, 10 * 60]


async def test_a_failed_enqueue_rolls_back_the_advanced_deadline(
    session: AsyncSession,
    scheduler_with_broken_queue: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
) -> None:
    """Продвижение срока и постановка — одна транзакция. Если бы срок
    продвигался отдельно, упавшая постановка стоила бы источнику целого
    интервала молчания, а следов не осталось бы нигде."""
    source = await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    before = source.next_crawl_at
    with pytest.raises(RuntimeError):
        await scheduler_with_broken_queue.schedule_due(session, now=datetime.now(UTC), limit=10)
    await session.rollback()
    await session.refresh(source)
    assert source.next_crawl_at == before


# ---------------------------------------------------------------------------
# Врезка в такт обслуживания: без неё планировщик не зовёт никто.
# ---------------------------------------------------------------------------


async def test_the_maintenance_tick_schedules_the_crawl_and_reports_it(
    session_factory: async_sessionmaker[AsyncSession],
    scheduler_factory: Callable[..., CrawlScheduler],
    scheduler_settings: Settings,
    config_snapshot_id: int,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Планировщик, которого не зовёт такт обслуживания, не планирует ничего:
    ровно так этап 0 и жил — очередь наполнялась руками из теста. Здесь
    проверяется врезка целиком, вместе с коммитом такта: `Maintenance` открывает
    СВОЮ сессию, и увиденное третьим соединением означает, что работа
    зафиксирована, а не просто выполнена."""
    await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    maintenance = Maintenance(
        session_factory,
        lambda bound: PostgresTaskQueue(bound, scheduler_settings),
        scheduler_factory(),
        config_snapshot_id,
        scheduler_settings,
    )
    report = await maintenance.run_due(force=True)
    assert report.scheduled == 1
    assert await db_probe.count_tasks(kind=TaskKind.COLLECT_LIST) == 1


async def test_the_maintenance_tick_reports_the_crawls_it_placed_not_the_sources_it_took(
    session: AsyncSession,
    session_factory: async_sessionmaker[AsyncSession],
    scheduler_factory: Callable[..., CrawlScheduler],
    scheduler_settings: Settings,
    config_snapshot_id: int,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Отчёт обслуживания не имеет права называть работу, которой нет.

    Источник с уже живой задачей обхода отбирается КАЖДЫМ тактом (срок
    продвигается всегда — иначе источник с зависшим обходом крутился бы в
    выдаче), но задачи от этого не прибавляется: Р4 постановку пропускает. Пока
    `scheduled` считал длину списка, второй такт отчитывался единицей при нуле
    новых задач — то есть по отчёту обход реестра шёл бы и тогда, когда он
    стоит."""
    source = await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    maintenance = Maintenance(
        session_factory,
        lambda bound: PostgresTaskQueue(bound, scheduler_settings),
        scheduler_factory(),
        config_snapshot_id,
        scheduler_settings,
    )
    assert (await maintenance.run_due(force=True)).scheduled == 1

    # Срок возвращается в прошлое — так выглядит источник, чей обход завис:
    # такт снова обязан его отобрать, а поставить — нечего.
    await session.execute(
        sa.update(Source).where(Source.id == source.id).values(next_crawl_at=datetime.now(UTC))
    )
    await session.commit()
    assert (await maintenance.run_due(force=True)).scheduled == 0
    assert await db_probe.count_tasks(kind=TaskKind.COLLECT_LIST) == 1


async def test_a_failed_scheduler_tick_neither_kills_the_worker_nor_erases_its_neighbours(
    session: AsyncSession,
    session_factory: async_sessionmaker[AsyncSession],
    scheduler_with_broken_queue: CrawlScheduler,
    scheduler_settings: Settings,
    config_snapshot_id: int,
    make_source: Callable[..., Awaitable[Source]],
    expired_tasks: list[Any],
    db_probe: _SchedulerProbe,
) -> None:
    """У планировщика СВОЯ транзакция и СВОЙ перехват — как у трёх соседей по
    такту.

    Сцена ставит все четыре утверждения разом, потому что порознь они ничего не
    стоят: партиция журнала снесена (её обязан создать этот же такт), две
    аренды истекли (их обязан вернуть этот же такт), постановка обхода падает.

    Обслуживание не должно быть способом убить обработку — воркер жив. Дела
    такта не должны быть связаны судьбой — партиция создана и аренды возвращены
    ЗАКОММИЧЕННО, при том что соседнее дело откатилось. И собственный откат
    обязан быть полным: продвинутый срок обхода не пережил упавшую постановку
    ни на микросекунду, иначе источник замолчал бы на целый интервал.
    """
    source = await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    before = source.next_crawl_at
    await db_probe.independent.drop_partition()

    maintenance = Maintenance(
        session_factory,
        lambda bound: PostgresTaskQueue(bound, scheduler_settings),
        scheduler_with_broken_queue,
        config_snapshot_id,
        scheduler_settings,
    )
    report = await maintenance.run_due(force=True)

    assert report.scheduled == 0
    assert report.partitions_ensured_for is not None
    assert report.requeued == len(expired_tasks) == 2
    assert await db_probe.independent.partition_exists()
    assert await db_probe.independent.count_tasks(status=TaskStatus.READY) == 2
    await session.refresh(source)
    assert source.next_crawl_at == before
    assert await db_probe.count_tasks(kind=TaskKind.COLLECT_LIST) == 0


async def test_the_production_worker_crawls_a_due_source_without_a_single_manual_enqueue(
    monkeypatch: pytest.MonkeyPatch,
    database_url: str,
    tmp_path: Path,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Воркер собирается ПРОД-ПУТЁМ — через `worker.main`, а не тестовой
    фабрикой, повторяющей ту же сборку рядом.

    Сборка и есть предмет проверки: `Maintenance` принимает планировщика
    параметром, и `None` на его месте — законное значение, от которого всё
    остальное продолжает работать. Ровно так этап 0 и жил: отбор просроченных
    источников не звала ни одна строка рабочего кода, и заметили это только при
    разборе аудита. Тестовая фабрика воркера здесь бесполезна по построению —
    она повторяет сборку, а не берёт её, и `None` в проде оставила бы
    незамеченным.

    Подменяются РОВНО настройки (адрес базы и каталог копий); ни один объект
    сборки не подставляется. Кругов ноль: такт обслуживания делается ПЕРЕД
    первым кругом и принудительно, а проверяется здесь именно он — задача
    обхода, появившаяся из расписания, а не из чужой постановки. В сеть при
    этом никто не ходит: круг, который её выполнил бы, не начинается.
    """
    await make_source(next_crawl_at=datetime.now(UTC) - timedelta(seconds=1))
    settings = get_settings().model_copy(
        update={"database_url": PostgresDsn(database_url), "blob_root": tmp_path}
    )
    monkeypatch.setattr(worker, "get_settings", lambda: settings)

    assert await worker.main(["--rounds", "0"]) == 0
    assert await db_probe.count_tasks(kind=TaskKind.COLLECT_LIST) == 1


async def test_the_scheduler_stamps_the_parse_rules_version_of_the_source(
    session: AsyncSession,
    scheduler: CrawlScheduler,
    make_source: Callable[..., Awaitable[Source]],
    db_probe: _SchedulerProbe,
) -> None:
    """Версию правил разбора называет СТРОКА РЕЕСТРА, а не константа модуля.

    Раньше здесь стояла сверка двух констант — своей у планировщика и своей у
    конвейера, — обе равнялись единице, и тест закреплял их равенство прогоном.
    С задачи 10 копий нет вовсе: конвейер берёт версию у прочитанной строки
    источника, планировщик — у того же оператора, который отобрал источник к
    обходу (`SourceRepository.claim_due_for_crawl`). Сверять стало нечего, а
    проверять есть что: подпись обязана быть версией ИСТОЧНИКА, иначе поломку
    его правил снова будут искать в модели (Р3 этапа 0).

    Семёрка, а не двойка: единица — умолчание колонки, и на ней тест был бы
    зелен при полностью потерянной подписи."""
    source = await make_source(
        next_crawl_at=datetime.now(UTC) - timedelta(seconds=1), parse_rules_version=7
    )
    # Первый тик ставит задачу обхода; журнал планировщик ведёт только там, где
    # постановка ПРОПУЩЕНА, — отсюда второй тик по тому же источнику.
    await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)
    await session.execute(
        sa.update(Source).where(Source.id == source.id).values(next_crawl_at=datetime.now(UTC))
    )
    await scheduler.schedule_due(session, now=datetime.now(UTC), limit=10)

    decision = await db_probe.single_decision_for(source.entry_point_url)
    assert decision.source_rules_version == 7


async def test_the_scheduler_tick_has_its_own_throttle_and_its_own_batch_size(
    session_factory: async_sessionmaker[AsyncSession],
    scheduler_settings: Settings,
    config_snapshot_id: int,
) -> None:
    """У планировщика СВОЙ дроссель и СВОЯ пачка, а не соседские.

    Обе половины проверяются: до истечения `scheduler_interval_s` такт
    планировщика не делается вовсе, а по его истечении — делается. Дроссель,
    взятый от обслуживания партиций (60 с), прошёл бы первую половину и упал
    бы на второй; размер пачки, взятый от круга конвейера (8 вместо 64),
    снаружи неотличим ничем, кроме этого счётчика.
    """
    clock = [0.0]
    counting = _CountingScheduler()
    maintenance = Maintenance(
        session_factory,
        lambda bound: PostgresTaskQueue(bound, scheduler_settings),
        counting,
        config_snapshot_id,
        scheduler_settings,
        monotonic=lambda: clock[0],
    )
    await maintenance.run_due(force=True)
    assert counting.batches == [scheduler_settings.scheduler_batch_size]

    clock[0] = scheduler_settings.scheduler_interval_s - 0.001
    await maintenance.run_due()
    assert counting.batches == [scheduler_settings.scheduler_batch_size]

    clock[0] = scheduler_settings.scheduler_interval_s
    await maintenance.run_due()
    assert counting.batches == [scheduler_settings.scheduler_batch_size] * 2
