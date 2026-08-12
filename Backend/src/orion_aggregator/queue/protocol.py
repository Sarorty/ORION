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
    """Данные для постановки новой задачи в очередь."""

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


@runtime_checkable
class TaskQueue(Protocol):
    """Персистентная очередь работ: захват по аренде, ограничение частоты по хосту."""

    async def enqueue(self, spec: TaskSpec) -> uuid.UUID: ...

    async def claim(
        self, worker_id: str, kinds: list[TaskKind], limit: int, lease: timedelta
    ) -> list[ClaimedTask]: ...

    async def complete(self, task_id: uuid.UUID) -> None: ...

    # Возвращает статус, в котором задача оказалась: READY (будет повторена)
    # или DEAD (попытки исчерпаны). Блок Interfaces задачи 6 объявляет
    # `fail(task_id, outcome, retry_after)` — набор параметров не изменился;
    # добавлен только ответ, без которого вызывающий не может отличить
    # отложенный повтор от смерти задачи и записать причину смерти в журнал
    # решений (аудит этапа 0, находка 4.2).
    async def fail(
        self, task_id: uuid.UUID, outcome: Outcome, retry_after: timedelta | None
    ) -> TaskStatus: ...

    async def extend_lease(self, task_id: uuid.UUID, lease: timedelta) -> None: ...

    async def reap_expired(self, now: datetime) -> int: ...
