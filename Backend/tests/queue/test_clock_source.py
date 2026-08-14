"""Сторож на ИСТОЧНИК ВРЕМЕНИ для меток, которые база потом сверяет сама.

Дефект, ради которого написан этот файл. `task.run_after` сверяется предикатом
выдачи по часам СЕРВЕРА (`run_after <= clock_timestamp()` в `_CLAIM_SQL`, там
же в `locked`, и `GREATEST(run_after, ...)` в `_NEXT_READY_SQL`), а умолчание
ему считал ПРОЦЕСС — Python-лямбдой в `models/task.py` и `datetime.now(UTC)` в
`PostgresTaskQueue.enqueue`. Часы процесса и часы базы не совпадают: измерено
прямым соединением с поправкой на круговорот — хост опережает контейнер
PostgreSQL на +0.76 ± 0.21 мс, то есть на величину, сравнимую со временем между
постановкой задачи и её захватом. Поэтому задача, поставленная «сейчас», не
готова СЕЙЧАС. То же и с арендой: `lease_until` назначает сервер, а сторож
аренды сравнивал его с `datetime.now(UTC)` своего процесса.

ПОЧЕМУ ОБЫЧНЫЙ ТЕСТ ЭТОГО НЕ ЛОВИТ. Расхождение возникает МЕЖДУ процессом и
контейнером, оно порядка миллисекунды и гуляет само по себе: в один час прогон
зелен целиком, в другой — нет. Отпечаток дефекта — мигание ровно двух тестов,
ставящих ДВЕ задачи и захватывающих их одним вызовом
(`test_different_hosts_are_claimed_together`,
`test_null_host_tasks_are_not_limited_to_one_per_claim`): первая к моменту
захвата созревала, вторая — нет, `assert 1 == 2`. Трижды за ветку это списали
на нагрузку. Порядок величины подтверждён калибровкой на пред-исправленном
дереве: искусственный сдвиг часов процесса на +3 мс не роняет ничего, +4 мс
роняет первый из этих двух тестов, +5 мс — оба, +6 мс — уже 21 тест пакета
очереди.

ЧТО ДЕЛАЕТ ЭТОТ ФАЙЛ. Двигает часы ПРОЦЕССА относительно часов базы на час —
величину, которую невозможно списать ни на нагрузку, ни на дрожание, — и
требует, чтобы поведение очереди не изменилось вовсе. Час вперёд: задача,
поставленная «сейчас», обязана захватываться немедленно. Час назад: аренда,
истёкшая по часам базы, обязана быть убрана. Пока метки назначает база, часы
процесса не значат ничего; как только умолчание вернётся в Python, эти тесты
покраснеют — проверено мутацией.

Часы двигаются подменой имени `datetime`/`dt` в ПРОСТРАНСТВЕ ИМЁН МОДУЛЯ,
который метку считает, а не глобальной подменой стандартной библиотеки:
подменить `datetime.datetime` в самом модуле `datetime` нельзя (тип
неизменяем), а если бы было можно — сдвиг накрыл бы и сам тест, и драйвер, и
сравнивать стало бы нечего.
"""

import datetime as dt
import uuid
from datetime import timedelta

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models import task as models_task
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.queue import postgres as queue_postgres
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskKind, TaskSpec

pytestmark = pytest.mark.asyncio

_SHIFT = timedelta(hours=1)
"""Насколько уводятся часы процесса. Час, а не миллисекунды: расхождение
обязано быть заведомо больше любого дрожания, чтобы падение теста нельзя было
списать на нагрузку — ровно та ошибка, которой стоил этот дефект."""


def _clock_shifted_by(shift: timedelta) -> type[dt.datetime]:
    """Класс-двойник `datetime`, чей `now()` врёт на `shift`.

    Наследник, а не самодельный объект: подменяемое имя используется в коде и
    как тип, и как источник времени, и наследник остаётся годным в обеих
    ролях.
    """

    class _Shifted(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> dt.datetime:
            return dt.datetime.now(tz) + shift

    return _Shifted


@pytest.fixture
def process_clock_ahead(monkeypatch: pytest.MonkeyPatch) -> None:
    """Часы процесса ушли на час ВПЕРЁД часов базы.

    Ровно та сторона расхождения, что измерена на машине разработки (контейнер
    отставал от хоста), и та, что задерживает выдачу: срок, посчитанный
    процессом, для базы лежит в будущем.
    """
    _shift_process_clock(monkeypatch, _SHIFT)


@pytest.fixture
def process_clock_behind(monkeypatch: pytest.MonkeyPatch) -> None:
    """Часы процесса отстали от часов базы на час — обратная сторона того же
    расхождения. Именно она заставляет сторож аренды ЖДАТЬ лишнего, а не
    забирать чужое, и на ней проверяется умолчание `reap_expired`."""
    _shift_process_clock(monkeypatch, -_SHIFT)


def _shift_process_clock(monkeypatch: pytest.MonkeyPatch, shift: timedelta) -> None:
    """Сдвигает часы обоих модулей, которые имели право считать метку сами.

    `configure_mappers()` вызывается ДО подмены намеренно: имя `dt` в
    `models/task.py` участвует не только в умолчании, но и в аннотациях
    (`Mapped[dt.datetime]`), которые SQLAlchemy разбирает лениво — при первой
    настройке маппера. Настроенные заранее, они разбираются по настоящему
    `datetime`, и подмена достаётся только тому, ради чего ставится.
    """
    sa.orm.configure_mappers()
    shifted = _clock_shifted_by(shift)
    monkeypatch.setattr(queue_postgres, "datetime", shifted, raising=True)
    monkeypatch.setattr(
        models_task, "dt", type("_ShiftedDatetimeModule", (), {"datetime": shifted, "UTC": dt.UTC})
    )


@pytest_asyncio.fixture
async def source(session: AsyncSession) -> Source:
    """Источник в savepoint-транзакции теста — задаче нужен живой `source_id`,
    а не что-то ещё."""
    src = Source(
        name="Clock Source",
        home_url="https://clock-source.example/",
        type=SourceType.FEED,
        entry_point_url="https://clock-source.example/feed/",
        next_crawl_at=dt.datetime.now(dt.UTC),
    )
    session.add(src)
    await session.flush()
    return src


def _spec(source_id: uuid.UUID, url: str) -> TaskSpec:
    return TaskSpec(
        kind=TaskKind.FETCH_PAGE,
        source_id=source_id,
        url_normalized=url,
        host=None,
        payload={},
    )


async def _claim(queue: PostgresTaskQueue, lease: timedelta = timedelta(seconds=60)) -> int:
    result = await queue.claim("w1", [TaskKind.FETCH_PAGE], limit=10, lease=lease)
    return len(result.tasks)


async def test_enqueue_dates_a_task_by_the_database_clock_not_the_process_clock(
    session, source, process_clock_ahead
):
    """Час расхождения часов не отодвигает выдачу ни на миллисекунду.

    `enqueue` без явного `run_after` обязан отдать срок базе
    (`clock_timestamp()`). Пока это так, ушедшие вперёд часы процесса не
    значат ничего. Как только срок снова начнёт считать процесс, задача
    окажется для базы на час в будущем и не захватится вовсе.
    """
    queue = PostgresTaskQueue(session)
    assert await queue.enqueue(_spec(source.id, "https://clock.example/enqueued")) is not None

    assert await _claim(queue) == 1


async def test_the_column_default_dates_a_task_by_the_database_clock(
    session, source, process_clock_ahead
):
    """То же самое для вставки МИМО `enqueue`.

    Умолчание колонки — второй, независимый источник той же метки: ORM-вставка
    (`session.add(Task(...))`), `INSERT` из миграции, ручной `INSERT` из psql.
    Починка одного `enqueue` оставила бы дефект ровно там, где его никто не
    ищет, поэтому умолчание живёт в DDL (`server_default=clock_timestamp()`), а
    не в Python.
    """
    session.add(
        Task(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://clock.example/orm",
            host=None,
            payload={},
        )
    )
    await session.flush()

    assert await _claim(PostgresTaskQueue(session)) == 1


async def test_an_explicit_run_after_still_comes_from_the_caller(session, source):
    """Обратная сторона: заданный вызывающим срок по-прежнему его собственный.

    Это не дыра, а разделение ролей. «Сейчас» знает база; «через час»,
    «в момент, назначенный планировщиком» и «после Retry-After» знает только
    тот, кто назначил, и отобрать у него это значило бы отобрать отложенную
    постановку целиком.
    """
    queue = PostgresTaskQueue(session)
    spec = _spec(source.id, "https://clock.example/deferred")
    deferred = TaskSpec(
        kind=spec.kind,
        source_id=spec.source_id,
        url_normalized=spec.url_normalized,
        host=spec.host,
        payload=spec.payload,
        run_after=dt.datetime.now(dt.UTC) + _SHIFT,
    )
    assert await queue.enqueue(deferred) is not None

    assert await _claim(queue) == 0


async def test_the_reaper_measures_the_lease_by_the_database_clock(
    session, source, process_clock_behind
):
    """Аренду назначил сервер — ему же и решать, истекла ли она.

    `reap_expired()` без аргумента обязан сравнивать `lease_until` с
    `clock_timestamp()`. Отставшие на час часы процесса не должны заставить
    сторож ждать этот час: аренда истекла по тем часам, которые её ставили.
    """
    queue = PostgresTaskQueue(session)
    assert await queue.enqueue(_spec(source.id, "https://clock.example/leased")) is not None
    assert await _claim(queue, lease=timedelta(0)) == 1

    assert (await queue.reap_expired()).requeued == 1


async def test_an_explicit_moment_still_decides_what_counts_as_expired(
    session, source, process_clock_behind
):
    """Обратная сторона и здесь: переданный момент остаётся переданным
    моментом. `reap_expired(момент)` спрашивает «что истекло на ЭТОТ момент», и
    отстающие часы процесса — законный ответ, если их назвали явно."""
    queue = PostgresTaskQueue(session)
    assert (
        await queue.enqueue(_spec(source.id, "https://clock.example/leased-explicit")) is not None
    )
    assert await _claim(queue, lease=timedelta(0)) == 1

    assert (await queue.reap_expired(dt.datetime.now(dt.UTC) - _SHIFT)).requeued == 0
