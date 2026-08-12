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

ВАЖНО (нагрузочный прогон задачи 11 поймал это как Critical, юнит-тесты и
два ревью — нет): промежуток между двумя шагами — классическое
time-of-check-to-time-of-use окно. Кандидаты выбираются БЕЗ лока; если этот
шаг замедляется (что и происходит с ростом объёма готовых задач — см. ниже
про `DISTINCT ON`, спиллящий на диск), окно расширяется, и два воркера
успевают увидеть одну и ту же задачу как `ready`, оба берут её в шаг
блокировки, и `SKIP LOCKED` тут не спасает: если конкурент к моменту нашей
блокировки уже закоммитил свой `UPDATE`, строка физически СВОБОДНА — мы её
благополучно заблокируем заново и обновим повторно (задача выдана дважды,
`attempts` натикивает 2 за один раунд). Эмпирически на `orion_load`:
100–300 повторных выдач на 500–600 задач при 16 конкурентных воркерах —
до 75% дублей на некоторых прогонах. Поэтому шаг блокировки (`locked`)
обязан ПЕРЕПРОВЕРИТЬ `status = 'ready'` в своём `WHERE` — тогда
PostgreSQL (EvalPlanQual) при повторной проверке строки, изменённой и
закоммиченной конкурентом с момента нашего снапшота, увидит `status`
уже НЕ `'ready'` и исключит строку из `locked`, а не заблокирует её
заново. Финальный `UPDATE` дублирует ту же проверку (`AND status =
'ready'`) — не для дополнительной защиты внутри этого же запроса (лок уже
держит строку неизменной), а потому что именно `UPDATE` — канонический
владелец инварианта «задача покидает `ready` ровно один раз»: если этот
шаг когда-нибудь отделится от `locked` при рефакторинге, инвариант не
должен зависеть от того, что где-то раньше стояла проверка. Проигравший
гонку воркер теперь просто получает на одну задачу меньше в этом раунде —
не задокументированное ранее «слабее в лучшем случае» (то была неверная
формулировка, относившаяся к другому свойству — к одной задаче на хост,
которое здесь не нарушено), а корректное поведение конкурентной очереди.

Дополнение к тому же окну (аудит этапа 0, находка 4.4): статуса мало.
Перепроверять в `locked` нужно ВЕСЬ предикат допуска, который может
измениться под ногами, а не только `status`. Второй такой предикат —
`run_after`: воркер, получивший 429, вызывает `fail(RATE_LIMITED,
retry_after=...)`, задача снова `ready`, но её срок сдвинут вперёд; конкурент
со старым снапшотом видел её готовой, доходит до блокировки — и до правки
забирал задачу немедленно, обходя и экспоненциальную задержку, и
`Retry-After` самого источника. Поэтому в `WHERE` шага `locked` теперь стоит
и `AND t.run_after <= clock_timestamp()`: EvalPlanQual перепроверяет его по
НОВОЙ версии строки и исключает её. Воспроизведено и закреплено тестом
`test_claim_does_not_hand_out_a_task_whose_run_after_moved_into_the_future`.

ЧЕГО ЭТА ПРАВКА НЕ ЗАКРЫВАЕТ И НЕ МОЖЕТ ЗАКРЫТЬ — ворота хоста. Третий
предикат допуска, `hg.next_allowed_at <= clock_timestamp()`, остаётся
перепроверенным ТОЛЬКО в `candidates`, то есть по снапшоту: если конкурент
закрыл ворота хоста, пока наш оператор считал кандидатов, мы всё равно
выдадим задачу этого хоста и сходим к нему раньше срока. Путь открыт,
и он назван здесь именно поэтому.

Дублировать предикат ворот так же, как продублирован `run_after`, — НЕ
лечение, и это проверено прогоном, а не выведено из общих соображений (гонка
на 8000 задач, конкурент двигает `host_gate.next_allowed_at` на час вперёд
внутри окна):

    locked без ворот,   конкурент двигает ворота  -> задача выдана
    locked с воротами,  конкурент двигает ворота  -> задача выдана
    locked с run_after, конкурент двигает run_after -> задача НЕ выдана

Причина в том, как устроен EvalPlanQual: он перезапускает проверку для НОВОЙ
версии ЗАБЛОКИРОВАННОЙ строки (`task`), а строка `host_gate` в этой проверке
не заблокирована и берётся из снапшота — её свежую версию перепроверка не
видит вовсе. Побочно: наивная форма дубля (`LEFT JOIN host_gate` + `FOR
UPDATE`) даже не компилируется — PostgreSQL отвечает «FOR UPDATE cannot be
applied to the nullable side of an outer join», и требуется `FOR UPDATE OF
t`, что делает бесполезность дубля ещё нагляднее: блокируется по-прежнему
только задача.

У этапа 1 есть два честных варианта, оба дороже одной строки:
1. продвигать ворота ПОД блокировкой строки `host_gate` уже на шаге выбора
   кандидатов — но это возвращает тот самый дедлок, который вылечен ниже
   (Р-host_gate-deadlock) тотальным порядком блокировок, и порядок пришлось
   бы задавать заново уже для кандидатов;
2. перепроверить ворота ПОСЛЕ блокировки задач ОТДЕЛЬНЫМ оператором в той же
   транзакции и вернуть в `ready` те задачи, чьи ворота успели закрыться.
Ни один не делается здесь: цена ошибки на этом пути — лишний запрос к чужому
хосту раньше срока (видимый, ограниченный, исправимый), а не молчаливая
потеря материала, и она не оправдывает возврат дедлока в горячий путь.

Р-host_gate-deadlock — тот же нагрузочный прогон поймал `SQLSTATE 40P01`
(deadlock detected) до 14.5% вызовов на глубине 10⁶ при 16 воркерах.
Причина классическая: `gate_upsert` апсертит НЕСКОЛЬКО строк `host_gate` за
один `claim()` (по одной на хост из выданных задач) в том порядке, в
котором их вернул `updated`, а этот порядок не гарантирован и различается
между воркерами — воркер 1 держит лок хоста A и ждёт хост B, воркер 2
держит B и ждёт A, циклическое ожидание. Лечится наложением тотального
порядка: `SELECT DISTINCT host, ... ORDER BY host` — теперь ВСЕ
транзакции берут блокировки строк `host_gate` в одном и том же
(алфавитном) порядке, а циклическое ожидание при таком порядке
структурно невозможно. Использована именно эта форма (сортировка
существующего источника строк), а не `unnest()` по внешнему
отсортированному массиву: `gate_upsert` и так строит список хостов из
`updated`, а не из значения, переданного вызывающим, — сортировать то,
что уже есть, проще, чем вводить промежуточный массив.

Р-gate-distinct (аудит этапа 0, находка 6.6 — проверка признала её ЧАСТИЧНОЙ,
и правка здесь именно поэтому не та, к которой находка подталкивает). Факт
верен: `SELECT DISTINCT` в `gate_upsert` сегодня не отбрасывает ни одной
строки — источник (`updated`) по построению содержит не более одной строки на
хост, это обеспечивает `DISTINCT ON (host)` в CTE `candidates`. Вывод «значит,
его можно снять» — неверен, и цена ошибки здесь не «лишняя работа», а падение
всего `claim()`. `INSERT ... ON CONFLICT DO UPDATE` не переживает двух строк с
одним ключом в ОДНОМ операторе; проверено прогоном на живом PG 17:

    без DISTINCT, источник ('a'),('a'),('b') -> CardinalityViolationError
                                                «ON CONFLICT DO UPDATE command
                                                cannot affect row a second time»
    с DISTINCT,   тот же источник            -> ок, две строки

То есть DISTINCT здесь — не оптимизация, а СТРАХОВКА инварианта, который
объявлен в другом месте запроса и в любой момент может там измениться:
«одна задача на хост за claim()» (Р5) — свойство политики выдачи, а не
физический закон, и этап 1 вполне может захотеть выдавать по несколько задач
на хост сразу. В тот день без DISTINCT `claim()` начнёт падать целиком —
воркер перестанет получать работу вообще, а не станет чуть менее вежливым.
Стоимость страховки при этом нулевая: `updated` — не более `:limit` строк.
Заодно на нём держится и `ORDER BY host` (Р-host_gate-deadlock): без DISTINCT
эта сортировка выглядит бессмысленной, и снявший одно легко снимет и второе,
вернув дедлок.

Р-reap — `reap_expired` НЕ трогает `host_gate`. Соблазн был обратный:
воркер, чья аренда истекла, мог упасть ДО реального запроса к хосту — мы
не знаем, ушёл ли он. Ранняя версия на этом основании откатывала
`next_allowed_at` реанимированных хостов назад (`LEAST(..., now)`), считая
невыполненное обещание отменённым. Это неверно, и вот почему: ничто не
связывает переданный вызывающим `lease` с `host_gate.min_interval_ms`, а
схема нарочно допускает, что `min_interval_ms` конкретного хоста разойдётся
с дефолтом (`gate_upsert` в `_CLAIM_SQL` читает именно
`host_gate.min_interval_ms`, а не настройку — это ровно тот рычаг, которым
более поздняя задача будет поднимать интервал в ответ на `RATE_LIMITED`/
`BOT_PROTECTION`). Хост, которому подняли интервал до пяти минут после
реального рейт-лимита, получает воркера с более короткой арендой, воркер
падает по-настоящему — и `reap_expired` при каждом таком таймауте сбрасывает
ворота обратно в «сейчас можно», обнуляя именно ту защиту, которая нужнее
всего именно этому хосту. К тому же откат срабатывал и для задач, ушедших в
DEAD при реанимации, — ослабляя ворота ради задачи, которая больше никогда
не выполнится. Неотличимый от повисшего запроса упавший воркер обязан
трактоваться так же, как явный `fail()`: без скидки по воротам хоста. Мы не
можем отличить упавшего воркера от запроса, который действительно ушёл и
завис, поэтому считаем, что он ушёл.

Р-владелец-задачи (аудит этапа 0, находка 4.5). `complete()` и `fail()`
адресовали строку ОДНИМ `id`, без оглядки на её состояние: `complete()`
штамповал `done` поверх `ready` и `dead`, `fail()` воскрешал терминальную
`done` обратно в `ready`. Половины неравны по цене. Ложный `complete()` —
молчаливая потеря адреса: задача, помеченная `done`, из очереди больше не
выйдет, а публикации по ней нет и не будет (правило `fetching/classify.py`:
дорогая ошибка — та, что не оставляет следа). Ложный `fail()` — всего лишь
повторная работа по уже обработанному адресу, которую съедает идемпотентный
`upsert` публикации. Оба оператора теперь требуют `status = 'running'`.

ЭТА ПРОВЕРКА НЕ ЗАКРЫВАЕТ ПЕРЕХВАТ ЗАДАЧИ НОВЫМ ВЛАДЕЛЬЦЕМ, и выдавать её за
полную защиту нельзя. Открытым остаётся вот что: аренда воркера A истекла,
`reap_expired` вернул задачу в `ready`, воркер B захватил её — она СНОВА
`running`. Опоздавший `complete()` от A предикат проходит (статус-то
подходящий) и закрывает задачу, которую сейчас держит B. Честно закрывает
этот случай только сверка `worker_id`, а его нет в контракте `TaskQueue`:
блок Interfaces задачи 6 объявляет `complete(task_id)` и `fail(task_id,
outcome, retry_after)` — код соответствует спецификации, а не расходится с
ней. Добавление `worker_id` меняет контракт и все его реализации, поэтому
это решение ЭТАПА 1, а не правка задним числом здесь. Пока цена низкая:
терминальный статус не читает ни одна строка рабочего кода вне этого модуля;
она вырастет вместе с настоящим воркером этапа 1.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import (
    ClaimedTask,
    ClaimResult,
    TaskKind,
    TaskSpec,
    TaskStatus,
)

_BACKOFF_BASE_S = 60
_BACKOFF_CAP_S = 3600


def backoff_for_attempt(attempts: int) -> timedelta:
    """Экспоненциальная задержка перед повтором: 60с, 120с, 240с, ... до часа.
    `attempts` — число попыток задачи НА МОМЕНТ вызова:
    инкремент попыток происходит в `claim()`, а не здесь, поэтому первый
    провал видит `attempts == 1`, а не `0`."""
    exponent = max(attempts - 1, 0)
    seconds = _BACKOFF_BASE_S * (2**exponent)
    return timedelta(seconds=min(seconds, _BACKOFF_CAP_S))


def _attempts_exhausted(attempts: int, max_attempts: int) -> bool:
    """Порог, которым `fail()` решает READY или DEAD — читает одну строку,
    поэтому решение принимается в Python и передаётся в SQL готовым булем.

    `reap_expired()` уважает тот же порог (решение 7 задачи: «так же, как
    fail»), но обрабатывает пакет строк ОДНИМ `UPDATE` — вызвать эту функцию
    на каждую строку до применения апдейта означало бы читать их по одной
    отдельным круговоротом, что противоречит идее пакетной операции.
    Сравнение `attempts >= max_attempts` поэтому продублировано в SQL как
    `_ATTEMPTS_EXHAUSTED_SQL` ниже — единая именованная константа вместо
    инлайна, чтобы при изменении оператора было понятно, что менять оба
    места."""
    return attempts >= max_attempts


# Общий с _attempts_exhausted() порог (settings.task_max_attempts передаётся
# как :max_attempts в обоих случаях), но не общий код: reap_expired не может
# вызвать Python-функцию построчно внутри одного пакетного UPDATE. Меняя
# оператор здесь, поменяйте и в _attempts_exhausted().
_ATTEMPTS_EXHAUSTED_SQL = "attempts >= :max_attempts"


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
          -- Без этой строки задачи без хоста попадают в `all_candidates`
          -- ДВАЖДЫ: `DISTINCT ON (host)` считает NULL одним значением и
          -- добавляет одну из них поверх `null_host_candidates`. Сегодня это
          -- ничего не ломает — планировщик схлопывает дубль на `UPDATE ...
          -- FROM locked`, и `claim()` возвращает те же задачи (проверено
          -- прогоном на PG 17: дубль виден прямым запросом к CTE, но на
          -- результат claim() не влияет ни при какой форме пачки). Именно
          -- поэтому строку нельзя снимать: она держит инвариант «в
          -- `all_candidates` каждая задача ровно один раз», а его сохранность
          -- сейчас обеспечивает не она, а форма плана, которая не обязана
          -- остаться прежней. Юнит-теста на это нет и быть не может по той же
          -- причине: снаружи разницы не видно.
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
        -- Оба предиката перепроверяются по НОВОЙ версии строки (EvalPlanQual)
        -- — см. докстринг модуля, находка 4.4. Ворота хоста сюда не
        -- добавляются намеренно: дублирование их не лечит (там же, прогон).
        WHERE t.status = 'ready'
          AND t.run_after <= clock_timestamp()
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
            attempts = task.attempts + 1,
            updated_at = clock_timestamp()
        FROM locked
        WHERE task.id = locked.id AND task.status = 'ready'
        RETURNING task.id, task.kind, task.source_id, task.url_normalized, task.host,
                  task.payload, task.attempts, task.lease_until, task.priority, task.run_after
    ),
    gate_upsert AS (
        -- DISTINCT здесь НЕ вхолостую, хотя `updated` по построению и так даёт
        -- не более одной строки на хост (аудит этапа 0, находка 6.6, и
        -- Р-gate-distinct в докстринге модуля): единственный, что держит эту
        -- гарантию, — DISTINCT ON (host) в ДРУГОМ CTE, а без неё оператор не
        -- выдаёт лишнюю строку, а падает целиком (CardinalityViolationError).
        -- ORDER BY host — тотальный порядок блокировок против дедлока
        -- (Р-host_gate-deadlock), он держится на том же DISTINCT.
        INSERT INTO host_gate (host, next_allowed_at, min_interval_ms)
        SELECT DISTINCT host, clock_timestamp() + (:default_interval_ms * interval '1 millisecond'),
               :default_interval_ms
        FROM updated
        WHERE host IS NOT NULL
        ORDER BY host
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

# Ближайший момент, когда появится пригодная к выдаче задача (Р1). Три вещи
# здесь существенны:
#
# 1. ОТДЕЛЬНЫЙ оператор, а не CTE внутри `_CLAIM_SQL`. Соседние CTE одного
#    оператора видят один снапшот и не видят эффектов друг друга (измерено на
#    PG 17: расчёт рядом с `updated` видит 3 готовых задачи там, где после
#    оператора их 2). Внутри `_CLAIM_SQL` он вернул бы старое время ворот и
#    посчитал бы только что захваченные задачи готовыми.
# 2. `GREATEST` ПО ЗАДАЧЕ, а не минимум двух минимумов отдельно по срокам и
#    отдельно по воротам: задача с ранним `run_after` на закрытом хосте и
#    задача с поздним `run_after` на открытом дали бы момент, в который не
#    готова ни одна.
# 3. `COALESCE(hg.next_allowed_at, t.run_after)`, а не `COALESCE(…, now())`:
#    задача без хоста воротам не подчиняется вовсе (`null_host_candidates` в
#    `_CLAIM_SQL`), и `LEFT JOIN` не имеет права ни занулить, ни ускорить её
#    срок.
#
# Предиката `t.run_after <= clock_timestamp()` здесь нет и быть не должно:
# оператор спрашивает про будущее, а не про то, что готово сейчас.
_NEXT_READY_SQL = sa.text(
    """
    SELECT min(GREATEST(t.run_after, COALESCE(hg.next_allowed_at, t.run_after)))
    FROM task t
    LEFT JOIN host_gate hg ON hg.host = t.host
    WHERE t.status = 'ready' AND t.kind IN :kinds
    """
).bindparams(sa.bindparam("kinds", expanding=True))

_REAP_SQL = sa.text(
    f"""
    UPDATE task
    SET status = CASE WHEN {_ATTEMPTS_EXHAUSTED_SQL} THEN 'dead' ELSE 'ready' END,
        worker_id = NULL,
        claimed_at = NULL,
        lease_until = NULL,
        updated_at = clock_timestamp()
    WHERE status = 'running' AND lease_until < :now
    RETURNING id
    """
)

# Статус читается тем же оператором, что и попытки, и под той же блокировкой:
# два отдельных чтения дали бы окно, в котором статус успевает измениться
# между ними.
_FAIL_READ_SQL = sa.text("SELECT attempts, status FROM task WHERE id = :id FOR UPDATE")

_FAIL_UPDATE_SQL = sa.text(
    """
    UPDATE task
    SET status = :status,
        run_after = CASE WHEN :dead THEN run_after ELSE clock_timestamp() + :delay END,
        last_outcome = :outcome,
        -- Рядом с исходом, одним оператором и под той же блокировкой: две
        -- записи о ЧТО и ПОЧЕМУ в разных местах разъезжаются (находка 6.1).
        last_error = :error,
        worker_id = NULL,
        claimed_at = NULL,
        lease_until = NULL,
        updated_at = clock_timestamp()
    WHERE id = :id AND status = 'running'
    RETURNING status
    """
)

_EXTEND_LEASE_SQL = sa.text(
    "UPDATE task SET lease_until = clock_timestamp() + :lease, updated_at = clock_timestamp() "
    "WHERE id = :id AND status = 'running'"
)

_COMPLETE_SQL = sa.text(
    "UPDATE task SET status = 'done', lease_until = NULL, updated_at = clock_timestamp() "
    "WHERE id = :id AND status = 'running'"
)


class PostgresTaskQueue:
    """`TaskQueue` поверх PostgreSQL. `claim` — одна атомарная операция: захват
    задач и продвижение ворот хоста происходят в одном SQL-выражении внутри
    транзакции текущей сессии."""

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
    ) -> ClaimResult:
        """Захватывает до `limit` задач под аренду `lease`.

        Пустой `ClaimResult.tasks` НЕ означает пустую очередь: готовые задачи
        могли быть отсеяны воротами хоста (`hg.next_allowed_at <=
        clock_timestamp()` в CTE `candidates`). Различает эти два случая
        только `next_ready_at` — см. его докстринг и Р1.
        """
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
        return ClaimResult(tasks=claimed)

    async def next_ready_at(self, kinds: list[TaskKind]) -> datetime | None:
        """Ближайший момент, когда появится задача, пригодная к выдаче, —
        контракт целиком в `queue/protocol.py`.

        Одна SQL-константа на обе двери (прямой вызов и вызов из конца круга
        конвейера), чтобы формула не разъехалась между копиями, как уже
        раздваивался `_ATTEMPTS_EXHAUSTED_SQL`. Цена — ещё один проход по
        готовым задачам, того же порядка, что уже делает `DISTINCT ON (host)`
        в `_CLAIM_SQL`.

        `min()` по пустой выборке в PostgreSQL — NULL, и это ровно тот ответ,
        который нужен: готовых задач нет вовсе.
        """
        result = await self._session.execute(_NEXT_READY_SQL, {"kinds": [k.value for k in kinds]})
        moment: datetime | None = result.scalar_one()
        return moment

    async def complete(self, task_id: uuid.UUID) -> None:
        """Переводит в `done` задачу, которая СЕЙЧАС в работе.

        Задача в любом другом состоянии не трогается: `ready` никем не
        выполнялась, `dead` обязана остаться видимым отказом, а не стать тихим
        успехом (см. докстринг модуля, Р-владелец-задачи). Проверка НЕ
        отличает нас от нового владельца задачи, перехватившего её после
        истечения нашей аренды: для этого нужен `worker_id` в контракте
        `TaskQueue` — решение этапа 1.

        Пропущенный `complete()` не теряет работу: задача остаётся в очереди и
        будет обработана заново, а повторная обработка того же адреса не
        создаёт второй публикации (`PublicationRepository.upsert`).
        """
        await self._session.execute(_COMPLETE_SQL, {"id": task_id})

    async def fail(
        self,
        task_id: uuid.UUID,
        outcome: Outcome,
        retry_after: timedelta | None,
        error: str | None = None,
    ) -> TaskStatus:
        """Возвращает статус, В КОТОРОМ задача оказалась: READY (будет
        повторена) или DEAD (попытки исчерпаны).

        Возврат статуса добавлен вместе с правкой находки 4.2 аудита и нужен
        ровно одному вызывающему — `Pipeline.run_once`, который обязан
        записать в журнал решений ПРИЧИНУ СМЕРТИ задачи. Иначе переход в
        `dead` не оставляет следа нигде, кроме `task.status`, который не
        читает ни одна строка рабочего кода вне этого модуля: задача
        исчезает из обработки навсегда и молча. Порог попыток при этом
        остаётся здесь, в очереди, — вызывающий не пересчитывает его сам
        (иначе `task_max_attempts` сравнивался бы в двух местах и мог бы
        разъехаться), а узнаёт ответ у того, кто его применил.

        Статус читается из `RETURNING`, а не берётся из локальной переменной
        `dead`: возвращается то, что реально записано в строку, а не то, что
        мы собирались записать.

        Задача, которая СЕЙЧАС не `running`, не трогается вовсе — возвращается
        её фактический статус (см. докстринг модуля, Р-владелец-задачи): до
        правки `fail()` воскрешал терминальную `done` обратно в `ready`.
        Проверка НЕ отличает нас от нового владельца, перехватившего задачу
        после истечения нашей аренды: для этого нужен `worker_id` в контракте
        `TaskQueue` — решение этапа 1.

        `error` — текст отказа в `task.last_error` (аудит этапа 0, находка
        6.1). Пишется ВСЕГДА, в том числе `NULL`, когда текста не передали:
        колонка описывает ПОСЛЕДНИЙ отказ, ровно как соседняя `last_outcome`,
        и оставить в ней текст позапрошлого отказа значило бы приписать
        нынешнему чужую причину. Успешное завершение (`complete()`) поле не
        чистит — тоже как `last_outcome`: «последний отказ» и «текущее
        состояние» отвечают на разные вопросы, а история отказов задачи,
        которая в итоге прошла, стоит дороже симметрии.

        Дублирования с журналом решений тут нет, хотя текст тот же:
        `Pipeline._record_task_failure` пишет причину в журнал, по которому
        считаются приёмочные метрики, а `last_error` живёт в самой строке
        очереди — там, куда смотрит человек, разбирающий очередь
        (`SELECT status, last_outcome, last_error FROM task WHERE status =
        'dead'`), и где ему не нужно знать про JSONB-поле `details` чужой
        таблицы, чтобы узнать, чем именно упала задача.
        """
        current = await self._session.execute(_FAIL_READ_SQL, {"id": task_id})
        attempts, status = current.one()
        current_status = TaskStatus(status)
        if current_status is not TaskStatus.RUNNING:
            return current_status
        dead = _attempts_exhausted(attempts, self._settings.task_max_attempts)
        delay = retry_after if retry_after is not None else backoff_for_attempt(attempts)
        updated = await self._session.execute(
            _FAIL_UPDATE_SQL,
            {
                "status": TaskStatus.DEAD.value if dead else TaskStatus.READY.value,
                "dead": dead,
                "delay": delay,
                "outcome": outcome.value,
                "error": error,
                "id": task_id,
            },
        )
        return TaskStatus(updated.scalar_one())

    async def extend_lease(self, task_id: uuid.UUID, lease: timedelta) -> None:
        await self._session.execute(_EXTEND_LEASE_SQL, {"id": task_id, "lease": lease})

    async def reap_expired(self, now: datetime) -> int:
        result = await self._session.execute(
            _REAP_SQL,
            {"now": now, "max_attempts": self._settings.task_max_attempts},
        )
        return len(result.fetchall())
