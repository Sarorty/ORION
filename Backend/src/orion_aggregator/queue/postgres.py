"""PostgreSQL-реализация `TaskQueue`: `SELECT ... FOR UPDATE SKIP LOCKED` плюс
ограничение частоты по хосту в той же транзакции.

Ключевые решения задачи 6 (см. task-6-brief.md):

Р5 — «одна задача на хост за один `claim()`». Без этого один
`claim(limit=32)` мог бы выдать одному воркеру все 32 задачи одного и того
же хоста, и лимит по хосту ничего бы не значил (обход листинга рождает
десятки запросов подряд к одному хосту — §3 контекста). Реализовано через
`DISTINCT ON (host)` во ВНУТРЕННЕМ выборе кандидатов — не там, где стоит
`FOR UPDATE`: PostgreSQL прямо запрещает `SELECT ... FOR UPDATE` вместе с
`DISTINCT`/`DISTINCT ON` («FOR UPDATE is not allowed with DISTINCT clause»,
проверено эмпирически на реальном движке при подготовке этой задачи).
Поэтому кандидаты выбираются БЕЗ блокировки (обычный `SELECT DISTINCT ON`),
а блокировка и пропуск занятых строк (`FOR UPDATE SKIP LOCKED`) происходят
ВТОРЫМ, отдельным шагом — уже по конкретным id кандидатов, без DISTINCT.
Побочный эффект: если лучшая по приоритету задача хоста только что заняла
блокировку, `claim()` в этом раунде просто пропустит весь хост (не упадёт
на вторую по приоритету задачу того же хоста) — это слабее, чем в лучшем
случае, но не нарушает ни одного из требуемых свойств (задача не выдаётся
дважды; на хост — не больше одной; хост станет кандидатом на следующем
вызове).

Р-reap — «упавший воркер не должен платить хосту за запрос, которого,
возможно, не было». `claim()` продвигает `host_gate.next_allowed_at` в
момент выдачи, как обещание «сейчас будет запрос к хосту». Если воркер
падает ДО `complete`/`fail` и аренда истекает, это обещание не подтверждено
— неизвестно, ушёл ли реальный HTTP-запрос. `reap_expired` поэтому
откатывает `next_allowed_at` не позже текущего момента (`LEAST`, никогда не
сдвигает вперёд) для хостов реанимированных задач. Без этого повторный
`claim()` того же самого перезапущенного воркера был бы заблокирован
воротами хоста, которые сам же и поставил, — на весь `min_interval_ms`,
хотя реального запроса к хосту не было вовсе.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import ClaimedTask, TaskKind, TaskSpec, TaskStatus

_BACKOFF_BASE_S = 60
_BACKOFF_CAP_S = 3600


def backoff_for_attempt(attempts: int) -> timedelta:
    """Экспоненциальная задержка перед повтором: 60с, 120с, 240с, ... до часа
    (решение 6 задачи). `attempts` — число попыток задачи НА МОМЕНТ вызова:
    инкремент попыток происходит в `claim()`, а не здесь, поэтому первый
    провал видит `attempts == 1`, а не `0`."""
    exponent = max(attempts - 1, 0)
    seconds = _BACKOFF_BASE_S * (2**exponent)
    return timedelta(seconds=min(seconds, _BACKOFF_CAP_S))


def _attempts_exhausted(attempts: int, max_attempts: int) -> bool:
    """Один и тот же порог решает судьбу задачи и в `fail()`, и в
    `reap_expired()` (решение 7 задачи: «уважать предел попыток так же, как
    fail») — вынесен в функцию, чтобы эти два места не разошлись."""
    return attempts >= max_attempts


# Кандидаты — без FOR UPDATE (DISTINCT ON несовместим с FOR UPDATE в PostgreSQL).
# Блокировка — вторым шагом, уже по конкретным id, без DISTINCT (см. докстринг
# модуля, Р5).
_CLAIM_SQL = sa.text(
    """
    WITH candidates AS (
        SELECT DISTINCT ON (t.host) t.id
        FROM task t
        LEFT JOIN host_gate hg ON hg.host = t.host
        WHERE t.status = 'ready'
          AND t.run_after <= clock_timestamp()
          AND t.kind IN :kinds
          AND t.host IS NOT NULL
          AND (hg.next_allowed_at IS NULL OR hg.next_allowed_at <= clock_timestamp())
        ORDER BY t.host, t.priority DESC, t.run_after ASC
    ),
    null_host_candidates AS (
        SELECT t.id
        FROM task t
        WHERE t.status = 'ready'
          AND t.run_after <= clock_timestamp()
          AND t.kind IN :kinds
          AND t.host IS NULL
    ),
    all_candidates AS (
        SELECT id FROM candidates
        UNION ALL
        SELECT id FROM null_host_candidates
    ),
    locked AS (
        SELECT t.id
        FROM task t
        JOIN all_candidates c ON c.id = t.id
        ORDER BY t.priority DESC, t.run_after ASC
        LIMIT :limit
        FOR UPDATE SKIP LOCKED
    ),
    updated AS (
        UPDATE task
        SET status = 'running',
            worker_id = :worker_id,
            claimed_at = clock_timestamp(),
            lease_until = clock_timestamp() + :lease,
            attempts = task.attempts + 1
        FROM locked
        WHERE task.id = locked.id
        RETURNING task.id, task.kind, task.source_id, task.url_normalized, task.host,
                  task.payload, task.attempts, task.lease_until, task.priority, task.run_after
    ),
    gate_upsert AS (
        INSERT INTO host_gate (host, next_allowed_at, min_interval_ms)
        SELECT DISTINCT host, clock_timestamp() + (:default_interval_ms * interval '1 millisecond'),
               :default_interval_ms
        FROM updated
        WHERE host IS NOT NULL
        ON CONFLICT (host) DO UPDATE
        SET next_allowed_at = GREATEST(host_gate.next_allowed_at, clock_timestamp())
                               + (host_gate.min_interval_ms * interval '1 millisecond'),
            updated_at = clock_timestamp()
        RETURNING host
    )
    SELECT id, kind, source_id, url_normalized, host, payload, attempts, lease_until
    FROM updated
    ORDER BY priority DESC, run_after ASC
    """
).bindparams(sa.bindparam("kinds", expanding=True))

_REAP_SQL = sa.text(
    """
    WITH reaped AS (
        UPDATE task
        SET status = CASE WHEN attempts >= :max_attempts THEN 'dead' ELSE 'ready' END,
            worker_id = NULL,
            claimed_at = NULL,
            lease_until = NULL
        WHERE status = 'running' AND lease_until < :now
        RETURNING id, host
    ),
    gate_release AS (
        UPDATE host_gate
        SET next_allowed_at = LEAST(next_allowed_at, :now)
        WHERE host IN (SELECT DISTINCT host FROM reaped WHERE host IS NOT NULL)
    )
    SELECT id FROM reaped
    """
)

_FAIL_READ_ATTEMPTS_SQL = sa.text("SELECT attempts FROM task WHERE id = :id FOR UPDATE")

_FAIL_UPDATE_SQL = sa.text(
    """
    UPDATE task
    SET status = :status,
        run_after = CASE WHEN :dead THEN run_after ELSE clock_timestamp() + :delay END,
        last_outcome = :outcome,
        worker_id = NULL,
        claimed_at = NULL,
        lease_until = NULL
    WHERE id = :id
    """
)

_EXTEND_LEASE_SQL = sa.text(
    "UPDATE task SET lease_until = clock_timestamp() + :lease WHERE id = :id AND status = 'running'"
)

_COMPLETE_SQL = sa.text("UPDATE task SET status = 'done', lease_until = NULL WHERE id = :id")


class PostgresTaskQueue:
    """`TaskQueue` поверх PostgreSQL. `claim` — одна атомарная операция: захват
    задач и продвижение ворот хоста происходят в одном SQL-выражении внутри
    транзакции текущей сессии (решение 5 задачи)."""

    def __init__(self, session: AsyncSession, settings: Settings | None = None) -> None:
        self._session = session
        self._settings = settings if settings is not None else get_settings()

    async def enqueue(self, spec: TaskSpec) -> uuid.UUID:
        task = Task(
            kind=spec.kind,
            source_id=spec.source_id,
            url_normalized=spec.url_normalized,
            host=spec.host,
            payload=spec.payload,
            priority=spec.priority,
        )
        if spec.run_after is not None:
            task.run_after = spec.run_after
        self._session.add(task)
        await self._session.flush()
        return task.id

    async def claim(
        self, worker_id: str, kinds: list[TaskKind], limit: int, lease: timedelta
    ) -> list[ClaimedTask]:
        result = await self._session.execute(
            _CLAIM_SQL,
            {
                "worker_id": worker_id,
                "kinds": [k.value for k in kinds],
                "limit": limit,
                "lease": lease,
                "default_interval_ms": self._settings.default_host_interval_ms,
            },
        )
        claimed: list[ClaimedTask] = []
        for row in result.mappings():
            claimed.append(
                ClaimedTask(
                    id=row["id"],
                    kind=TaskKind(row["kind"]),
                    source_id=row["source_id"],
                    url_normalized=row["url_normalized"],
                    host=row["host"],
                    payload=row["payload"],
                    attempts=row["attempts"],
                    lease_until=row["lease_until"],
                )
            )
        return claimed

    async def complete(self, task_id: uuid.UUID) -> None:
        await self._session.execute(_COMPLETE_SQL, {"id": task_id})

    async def fail(
        self, task_id: uuid.UUID, outcome: Outcome, retry_after: timedelta | None
    ) -> None:
        current = await self._session.execute(_FAIL_READ_ATTEMPTS_SQL, {"id": task_id})
        attempts: int = current.scalar_one()
        dead = _attempts_exhausted(attempts, self._settings.task_max_attempts)
        delay = retry_after if retry_after is not None else backoff_for_attempt(attempts)
        await self._session.execute(
            _FAIL_UPDATE_SQL,
            {
                "status": TaskStatus.DEAD.value if dead else TaskStatus.READY.value,
                "dead": dead,
                "delay": delay,
                "outcome": outcome.value,
                "id": task_id,
            },
        )

    async def extend_lease(self, task_id: uuid.UUID, lease: timedelta) -> None:
        await self._session.execute(_EXTEND_LEASE_SQL, {"id": task_id, "lease": lease})

    async def reap_expired(self, now: datetime) -> int:
        result = await self._session.execute(
            _REAP_SQL,
            {"now": now, "max_attempts": self._settings.task_max_attempts},
        )
        return len(result.fetchall())
