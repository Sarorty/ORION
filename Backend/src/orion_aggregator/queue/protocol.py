"""Контракт очереди работ: перечисления, DTO задачи и структурный протокол.

Три измеримых провала предшественника определяют этот контракт (Task 6
brief, §Context):

1. Очередь жила в памяти без ограничения размера и терялась целиком при
   каждом перезапуске — а перезапуск был раз в шесть часов. Отсюда —
   `enqueue`/`claim` персистентны (реализация в `queue.postgres`), а не
   просто DTO в памяти процесса.
2. Одна страница скачивалась до трёх раз: воркер падал между скачиванием и
   коммитом, задача повторно захватывалась и переделывалась. Отсюда —
   `claim` возвращает `lease_until` (аренда, а не безусловная выдача), и
   есть `extend_lease`/`reap_expired` для явного управления арендой.
3. Вежливость была «паузой между источниками», а не лимитом на хост.
   Отсюда — `claim` принимает `limit`, но обязан учитывать хост при выдаче
   (реализация — задача `queue.postgres`, здесь только контракт).

`TaskQueue` — `typing.Protocol`, а не ABC (тот же приём, что у
`storage.protocol.BlobStore`): это структурный контракт, которому сможет
удовлетворить будущая реализация (например, полностью in-memory очередь для
юнит-тестов планировщика), не наследуясь от пакета `queue` и не создавая на
него импортную зависимость.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

from orion_aggregator.domain.outcomes import Outcome


class TaskKind(StrEnum):
    """Что нужно сделать."""

    COLLECT_LIST = "collect_list"
    FETCH_PAGE = "fetch_page"


class TaskStatus(StrEnum):
    """Состояние задачи в очереди.

    `FAILED` зарезервирован для более поздних этапов (неповторяемый исход,
    не зависящий от счётчика попыток) — этой задаче достаточно перехода
    RUNNING -> READY (повтор) или RUNNING -> DEAD (исчерпан лимит попыток),
    которые реализуют `fail()` и `reap_expired()`.
    """

    READY = "ready"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    DEAD = "dead"


@dataclass(frozen=True, slots=True)
class TaskSpec:
    """Данные для постановки новой задачи в очередь.

    `run_after` — срок, РАНЬШЕ которого задачу не выдавать; `None` означает
    «можно сейчас». На этапе 0 его не задаёт ни один вызывающий (аудит этапа
    0, находка 6.5), и это не забытая связь, а разделение ролей: отложенный
    ПОВТОР уже работает — его ставит `fail(retry_after=...)`, двигая ту же
    колонку `task.run_after`; отложенная ПОСТАНОВКА нужна планировщику обхода
    (`source.next_crawl_at` -> `run_after`), а планировщик — этап 1, этап 0
    ставит задачи вручную из теста и из `Pipeline.enqueue_source`.

    Поле оставлено, а не удалено, ровно по одной причине: колонка в схеме и
    предикат `run_after <= clock_timestamp()` в `claim()` существуют
    независимо от этого dataclass'а, и без `run_after` здесь этап 1 не смог бы
    поставить отложенную задачу вовсе, не трогая очередь. Чтобы «заведено
    впрок» не значило «не проверено», путь закрыт тестом
    `test_a_task_with_run_after_in_the_future_is_not_claimed_until_it_comes_due`.
    """

    kind: TaskKind
    source_id: uuid.UUID
    url_normalized: str | None
    host: str | None
    payload: dict[str, Any]
    priority: int = 0
    run_after: datetime | None = None


@dataclass(frozen=True, slots=True)
class ClaimedTask:
    """Задача, выданная воркеру вызовом `claim`."""

    id: uuid.UUID
    kind: TaskKind
    source_id: uuid.UUID
    url_normalized: str | None
    host: str | None
    payload: dict[str, Any]
    attempts: int
    lease_until: datetime


@dataclass(frozen=True, slots=True)
class ClaimResult:
    """Результат захвата. Пустой `tasks` НЕ означает пустую очередь:
    готовые задачи могут быть отсеяны воротами хоста. Различает эти два
    случая `next_ready_at` (Р1)."""

    tasks: list[ClaimedTask]


@dataclass(frozen=True, slots=True)
class FailResult:
    """Ответ `fail()`: записан ли отказ и в каком статусе задача оказалась.

    Два поля, а не одно, и это не удобство. `recorded is False` означает
    «задача не наша» — её перехватил другой воркер, вернул сторож аренды или
    она уже завершена; `status` при этом обязан назвать ФАКТИЧЕСКИЙ статус
    строки, потому что его пишет в журнал решений
    `Pipeline._record_task_failure`, а по журналу считаются приёмочные
    метрики. Схлопнув отказ в записи с одним лишь `None`, вызывающий не
    отличил бы «не наша» от «возвращена в очередь» и уехал бы в журнал с
    выдуманной судьбой задачи (Р2).
    """

    recorded: bool
    status: TaskStatus


@dataclass(frozen=True, slots=True)
class DeadTask:
    """Задача, ушедшая в `dead`. Одних `id` мало: журналу решений нужна
    строка целиком, а очередь журнала не ведёт и вести не должна (Р5)."""

    id: uuid.UUID
    kind: TaskKind
    source_id: uuid.UUID
    url_raw: str | None
    url_normalized: str | None
    attempts: int
    last_outcome: Outcome | None
    """`None` — задача умерла по истечении аренды, ни разу не сообщив об
    исходе. Это и есть честное «не знаем, что произошло»."""


@dataclass(frozen=True, slots=True)
class ReapResult:
    """Итог одного прохода сторожа аренды: сколько задач возвращено в очередь
    и какие умерли по исчерпании попыток.

    Мёртвые возвращаются СТРОКАМИ, а не числом: записать их смерть в журнал
    обязан вызывающий (задачи 4 и 5), и после `UPDATE` восстановить, какие
    именно строки только что перешли в `dead`, уже нечем — их статус ничем
    не отличается от статуса задач, умерших раньше.
    """

    requeued: int
    dead: list[DeadTask]


@runtime_checkable
class TaskQueue(Protocol):
    """Персистентная очередь работ: захват по аренде, ограничение частоты по хосту."""

    async def enqueue(self, spec: TaskSpec) -> uuid.UUID: ...

    async def claim(
        self, worker_id: str, kinds: list[TaskKind], limit: int, lease: timedelta
    ) -> ClaimResult: ...

    async def next_ready_at(self, kinds: list[TaskKind]) -> datetime | None:
        """Ближайший момент, когда появится задача, пригодная к выдаче:
        минимум по задачам от `GREATEST(run_after, host_gate.next_allowed_at)`,
        среди видов `kinds`. `None` — готовых задач нет вовсе.

        ОТДЕЛЬНЫМ методом, а не полем `ClaimResult`, и это не стилистика.
        Во-первых, соседний CTE не видит эффектов `UPDATE`-CTE того же
        оператора — посчитать это внутри `_CLAIM_SQL` нельзя технически.
        Во-вторых и главное: круг сам порождает задачи. Первый обход источника
        ставит десятки `FETCH_PAGE` уже ПОСЛЕ того, как захват посчитал бы
        время пробуждения, — и воркер уснул бы при полной очереди. Значение
        берётся в конце круга, а не в начале.

        Минимум берётся по задачам, а не как минимум двух минимумов
        отдельно по `run_after` и по воротам: задача с ранним `run_after` на
        закрытом хосте и задача с поздним `run_after` на открытом дали бы
        момент, в который не готова ни одна.

        `None` НЕ означает «спать до внешнего события»: этот метод не знает про
        задачи, которые прямо сейчас выполняются и чья аренда вот-вот истечёт.
        Воркер, уснувший по `None`, некому будет разбудить — возвращать
        зависшие задачи должен он сам. Поэтому такт обслуживания (задача 5)
        живёт на собственном дросселе и от `next_ready_at` не зависит; сон по
        нему ограничен сверху этим тактом."""
        ...

    async def complete(self, task_id: uuid.UUID, worker_id: str) -> bool:
        """`False` — задача принадлежит другому воркеру или уже закрыта (Р2)."""
        ...

    # Возвращает `FailResult`: записан ли отказ и в каком статусе задача
    # оказалась — READY (будет повторена) или DEAD (попытки исчерпаны). Блок
    # Interfaces задачи 6 объявлял `fail(task_id, outcome, retry_after)`; ответ
    # добавлен правкой находки 4.2 — без него вызывающий не может отличить
    # отложенный повтор от смерти задачи и записать причину смерти в журнал
    # решений, — а `worker_id` пришёл решением Р2 этапа 1.
    #
    # `error` — необязательный текст отказа (аудит этапа 0, находка 6.1).
    # Колонка `task.last_error` существовала с самого начала и была НЕДОСТИЖИМА
    # через этот интерфейс: писать в неё было нечем, поэтому она оставалась
    # NULL всегда.
    async def fail(
        self,
        task_id: uuid.UUID,
        worker_id: str,
        outcome: Outcome,
        retry_after: timedelta | None,
        error: str | None = None,
    ) -> FailResult:
        """`FailResult(recorded: bool, status: TaskStatus)` различает «записали,
        задача ушла в такой-то статус» и «задача не наша». Одного `None` мало:
        фактический статус пишется в журнал решений, и схлопывать его с отказом
        в записи нельзя."""
        ...

    async def extend_lease(self, task_id: uuid.UUID, worker_id: str, lease: timedelta) -> bool:
        """`False` — аренды, которую просят продлить, у нас уже нет: задачу
        забрал сторож аренды или её ведёт другой воркер (Р2). Самая тихая из
        трёх сверок: продление чужой аренды не меняет ни статуса, ни
        счётчиков и не видно нигде, кроме растущего времени до реанимации."""
        ...

    async def reap_expired(self, now: datetime) -> ReapResult: ...
