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

ДО РЕВИЗИИ ЭТАПА 1 ВТОРАЯ СТРОКА ЭТОЙ ТАБЛИЧКИ БЫЛА НЕВЕРНА для того DISTINCT,
который здесь на самом деле стоял. Замер выше делался на источнике без
волатильных выражений, а в самом операторе рядом с хостом стоит
`clock_timestamp()`: `SELECT DISTINCT` сравнивает КОРТЕЖ, волатильное выражение
считается ПОСТРОЧНО до дедупликации, две строки одного хоста расходятся на
микросекунду и обе доезжают до `ON CONFLICT`. То есть страховка не работала
ровно в том случае, ради которого заведена. Проверено на живом PG 17: `SELECT
DISTINCT host, clock_timestamp() FROM (VALUES ('a'),('a'),('b'))` — ТРИ строки.
Починен механизм, а не утверждение о нём: в операторе теперь `DISTINCT ON
(host)`, который сравнивает только хост, и он же даёт `ORDER BY host`
обязательный, а не декоративный. Сторож — `tests/queue/test_postgres_queue.py::
test_the_gate_upsert_survives_two_rows_of_the_same_host`, и он берёт SQL из
самого `_CLAIM_SQL`, а не из своей копии.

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

Р3 (этап 1) — возврат по истечении аренды получает ТУ ЖЕ растущую задержку,
что и явный `fail()`. До правки `_REAP_SQL` возвращал задачу в `ready`, не
трогая `run_after`: задача становилась доступной к захвату немедленно. Для
зависшего обработчика это худший случай из возможных — задача, которая ВЕШАЕТ
воркера, мгновенно достаётся следующему и вешает его тоже. Формула задержки
при этом раздваивается на Python (`backoff_for_attempt`, построчный путь
`fail`) и SQL (`_BACKOFF_SQL`, пакетный путь reap) — по той же причине, по
которой уже раздвоен `_ATTEMPTS_EXHAUSTED_SQL`, и парность копий закреплена
тестом `test_the_reaper_and_fail_apply_the_same_backoff`, а не комментарием.
Мёртвой задаче срок не двигается вовсе (`CASE WHEN ... THEN run_after`) —
ровно как в `_FAIL_UPDATE_SQL`: обещать повтор задаче, которая больше никогда
не выполнится, значит писать в строку неправду.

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

ОДНОГО СТАТУСА МАЛО, и на этапе 0 это было названо, но не закрыто: аренда
воркера A истекает, `reap_expired` возвращает задачу в `ready`, воркер B её
захватывает — она СНОВА `running`. Опоздавший `complete()` от A предикат
проходит (статус-то подходящий) и закрывает задачу, которую сейчас держит B.
Честно закрывает этот случай только сверка `worker_id`, а его не было в
контракте `TaskQueue`: блок Interfaces задачи 6 объявлял `complete(task_id)` и
`fail(task_id, outcome, retry_after)` — код соответствовал спецификации, а не
расходился с ней. Р2 этапа 1 меняет контракт: `complete`, `fail` и
`extend_lease` принимают `worker_id` и сверяют его со строкой задачи.

Сверка владельца добавлена К проверке статуса, а не ВМЕСТО неё: `running` у
другого воркера и `done` у нас — разные случаи, и оба обязаны быть отклонены.
`fail()` сверяет владельца под ТОЙ ЖЕ блокировкой, что и читает статус
(`_FAIL_READ_SQL` с `FOR UPDATE`, тот же предикат в `_FAIL_UPDATE_SQL`):
проверка в одном операторе и запись в другом оставили бы между собой окно,
ровно то же по устройству, что уже разбиралось выше про `claim()`.

Р4 (этап 1) — живая задача на адрес одна, и постановка идемпотентна.
`enqueue` перестал быть безусловной вставкой: у предшественника повторный
обход того же листинга ставил те же адреса вторично, и страница качалась
дважды. Уникальность держится ДВУМЯ частичными индексами (`models/task.py`),
а не проверкой «сначала SELECT, потом INSERT»: два воркера с
пересекающимися листингами читают «адреса нет» одновременно и оба
вставляют. Измерено на PG 17 двумя соединениями, в том числе на составном
арбитре: второй INSERT ЖДЁТ коммита первого (спекулятивная блокировка
вставки) и возвращает ноль строк — исключения нет, транзакцию вызывающего
рвать не приходится. Отсюда `None` вместо `id` как ШТАТНЫЙ ответ, а не
ошибка; записать увиденный адрес в журнал обязан вызывающий (см.
`queue/protocol.py`, `enqueue`).

Р4, вторая половина — исходный адрес переехал из `payload` в колонку
`task.url_raw`. До этого его доставали здесь SQL-выражением по ключам
`payload`, а в конвейере — Python-двойником того же выражения; копии успели
разъехаться тремя способами (порядок ключей, трактовка пустой строки,
не-строковые значения) и были сведены задачей 2 как ЯВНО ВРЕМЕННЫЙ шов. Шов
кончился здесь: обе копии сняты, `_REAP_SQL` и `_CLAIM_SQL` читают колонку
напрямую. Смысл правки не в удобстве, а в границе: пока адрес доставался
выражением по `payload`, ОЧЕРЕДЬ ДЕРЖАЛА У СЕБЯ СОГЛАШЕНИЕ КОНВЕЙЕРА О
КЛЮЧАХ `payload` — знание, которое ей не принадлежит и которое разъехалось бы
с конвейером молча при первом же новом виде задачи.

Р-часы (этап 1, задача 3) — ЧАСЫ, КОТОРЫЕ НАЗНАЧАЮТ МЕТКУ, И ЧАСЫ, КОТОРЫЕ ЕЁ
СВЕРЯЮТ, ОДНИ И ТЕ ЖЕ. Весь этот модуль сверяет метки часами сервера:
`run_after <= clock_timestamp()` в `candidates`, в `null_host_candidates` и в
`locked`, `GREATEST(run_after, ...)` в `_NEXT_READY_SQL`, `lease_until <` в
`_REAP_SQL`. Назначались же две из них до этой ревизии часами ПРОЦЕССА:
`run_after` — Python-умолчанием (`enqueue` и колонка в `models/task.py`),
момент истечения аренды — аргументом `reap_expired(datetime.now(UTC))` из
такта обслуживания. Часы процесса и часы базы не совпадают — это данность, а
не настройка: измерено прямым соединением с поправкой на круговорот, хост
опережает контейнер PostgreSQL на +0.76 ± 0.21 мс. Меньше миллисекунды — и
этого хватает, потому что сравнивать приходится с временем между постановкой
и захватом, которое той же величины. Отпечаток — мигание ровно двух тестов,
ставящих ДВЕ задачи и захватывающих их одним вызовом
(`test_different_hosts_are_claimed_together`,
`test_null_host_tasks_are_not_limited_to_one_per_claim`): первая к моменту
захвата созревала, вторая — нет, `assert 1 == 2`. Трижды за ветку это списали
на нагрузку.

Величина расхождения измерена, а не принята на веру, и порядок её важен:
калибровка на пред-исправленном дереве (часы процесса сдвигаются искусственно,
гоняется пакет `tests/queue`) даёт +3 мс — всё зелено, +4 мс — падает
`test_null_host_tasks_are_not_limited_to_one_per_claim`, +5 мс — к нему
добавляется `test_different_hosts_are_claimed_together`, +6 мс — падает уже 21
тест, +50 мс — 65 тестов всей сюиты. То есть наблюдавшееся «1–2 падения,
всегда те же два» — окрестность нескольких миллисекунд, и никак не десятки:
десятки миллисекунд валят пакет очереди целиком. Мерить это `docker exec`'ом
нельзя — запуск процесса в контейнере стоит около сотни миллисекунд и съедает
измеряемое вместе со знаком.

Разбор выбора `clock_timestamp()` против `now()` — в `models/task.py`; чем это
опаснее в проде, где воркер и база заведомо разные машины, — там же.

Прежние имена снятых копий здесь НЕ названы намеренно: их отсутствие
сторожится буквальным поиском по тексту этого файла
(`test_the_queue_takes_the_raw_address_from_its_own_column_not_from_payload`),
и упоминание в прозе было бы от возвращённого кода неотличимо. История с
именами сохранена там, где ей и место, — в докстринге ревизии 0008.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import (
    ClaimedTask,
    ClaimResult,
    DeadTask,
    FailResult,
    ReapResult,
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

# SQL-двойник `backoff_for_attempt` — по той же причине и с той же оговоркой,
# что и `_ATTEMPTS_EXHAUSTED_SQL` выше: пакетный `UPDATE` сторожа аренды не
# может вызвать Python-функцию на каждую строку. ЧИСЛА при этом не
# дублируются — `:backoff_base_s` и `:backoff_cap_s` приходят из тех же
# констант модуля, что и Python-копия; дублируется только ФОРМА выражения, и
# её парность закреплена прогоном (`test_the_reaper_and_fail_apply_the_same_
# backoff`, попытки 0–8), а не обещанием в комментарии.
_BACKOFF_SQL = """
    LEAST(:backoff_cap_s, :backoff_base_s * power(2, GREATEST(attempts - 1, 0)))::int
        * interval '1 second'
"""

# Арбитр `ON CONFLICT` по виду работы (Р4): колонки уникальности и предикат
# частичного индекса, который эти колонки накрывает.
#
# ТАБЛИЦЕЙ, А НЕ ВЕТВЛЕНИЕМ ПО КОДУ — тот же приём, что у маршрутизации
# исходов: новый вид задачи обязан НАЗВАТЬ свой арбитр, а не унаследовать
# чужой молча. Вид, которого здесь нет, получает видимый отказ на постановке,
# а не тихую вставку мимо уникальности.
#
# Предикат повторяет предикат индекса ДОСЛОВНО, и это условие
# работоспособности, а не аккуратность: PostgreSQL берёт индекс в арбитры,
# только если предикат индекса следует из предиката, названного в `ON
# CONFLICT`. Сами индексы объявлены в `models/task.py` — там же и о том,
# почему `kind` обязан стоять в предикате обоих.
_ARBITER: dict[TaskKind, tuple[list[InstrumentedAttribute[Any]], str]] = {
    TaskKind.COLLECT_LIST: (
        [Task.source_id, Task.url_normalized],
        "status IN ('ready','running') AND kind = 'collect_list'",
    ),
    TaskKind.FETCH_PAGE: (
        [Task.url_normalized],
        "status IN ('ready','running') AND kind = 'fetch_page'",
    ),
}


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
        -- `url_raw` отдаётся ПРЯМЫМ чтением колонки, без разбора `payload`, —
        -- тем же чтением, что и в `_REAP_SQL`. Оба пути записи о смерти
        -- задачи (сторож аренды и `fail()`) обязаны брать адрес из одного
        -- места, иначе колонка создаёт видимость, что адрес живёт в схеме,
        -- тогда как половина записей по-прежнему читает JSON-мешок.
        RETURNING task.id, task.kind, task.source_id, task.url_normalized, task.url_raw,
                  task.host, task.payload, task.attempts, task.lease_until,
                  task.priority, task.run_after
    ),
    gate_upsert AS (
        -- DISTINCT здесь НЕ вхолостую, хотя `updated` по построению и так даёт
        -- не более одной строки на хост (аудит этапа 0, находка 6.6, и
        -- Р-gate-distinct в докстринге модуля): единственный, что держит эту
        -- гарантию, — DISTINCT ON (host) в ДРУГОМ CTE, а без неё оператор не
        -- выдаёт лишнюю строку, а падает целиком (CardinalityViolationError).
        -- ORDER BY host — тотальный порядок блокировок против дедлока
        -- (Р-host_gate-deadlock), он держится на том же DISTINCT.
        --
        -- ИМЕННО `DISTINCT ON (host)`, А НЕ `SELECT DISTINCT`: второй сравнивает
        -- КОРТЕЖ целиком, а `clock_timestamp()` в кортеже волатилен и считается
        -- ПОСТРОЧНО до дедупликации. Две строки одного хоста расходились по
        -- второму полю на микросекунду и обе доезжали до `ON CONFLICT DO
        -- UPDATE` — то есть страховка, ради которой здесь стоит DISTINCT, не
        -- срабатывала ровно в том единственном случае, ради которого она
        -- заведена. Замер на живом PG 17: `SELECT DISTINCT host,
        -- clock_timestamp() FROM (VALUES ('a'),('a'),('b'))` даёт ТРИ строки,
        -- `SELECT DISTINCT ON (host) …` — две. Сторож —
        -- `test_the_gate_upsert_survives_two_rows_of_the_same_host`.
        INSERT INTO host_gate (host, next_allowed_at, min_interval_ms)
        SELECT DISTINCT ON (host)
               host, clock_timestamp() + (:default_interval_ms * interval '1 millisecond'),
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
    SELECT id, kind, source_id, url_normalized, url_raw, host, payload, attempts, lease_until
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

# `host_gate` здесь по-прежнему не упоминается (Р-reap): упавший воркер
# трактуется так же, как явный `fail()`, — без скидки по воротам хоста.
#
# `COALESCE(CAST(:now AS timestamptz), clock_timestamp())` — тот же выбор
# часов, что и у `run_after` (см. `models/task.py`): `lease_until` назначает
# сервер (`clock_timestamp() + :lease` в `_CLAIM_SQL`), значит и сверять
# истечение аренды обязан он. Переданный вызывающим момент остаётся
# ОСОЗНАННЫМ входом — «убрать по состоянию на такой-то момент», им пользуются
# тесты, форсирующие истечение аренды, — но умолчание больше не приходит с
# чужих часов. Цена прежнего умолчания: процесс, чьи часы ушли ВПЕРЁД
# сервера, забирал у живого воркера задачу, аренда которой ещё не истекла, —
# та самая тройная загрузка одной страницы, ради которой аренда и заведена.
#
# `CAST(:now AS timestamptz)`, а не `:now::timestamptz`: `text()` не считает
# `:now` подстановкой, если следом идёт двоеточие (в его разборе стоит
# `(?!:)`), и параметр молча превратился бы в кусок текста.
# `RETURNING` отдаёт строку целиком, а не один `id`: записать смерть задачи в
# журнал обязан вызывающий (задачи 4 и 5), а после `UPDATE` отличить только
# что умершие строки от умерших раньше уже нечем. `status` в `RETURNING` —
# НОВОЕ значение колонки (семантика `UPDATE ... RETURNING` в PostgreSQL),
# поэтому по нему же и делятся возвращённые в очередь и похороненные.
_REAP_SQL = sa.text(
    f"""
    UPDATE task
    SET status = CASE WHEN {_ATTEMPTS_EXHAUSTED_SQL} THEN 'dead' ELSE 'ready' END,
        run_after = CASE WHEN {_ATTEMPTS_EXHAUSTED_SQL} THEN run_after
                         ELSE clock_timestamp() + {_BACKOFF_SQL} END,
        worker_id = NULL,
        claimed_at = NULL,
        lease_until = NULL,
        updated_at = clock_timestamp()
    WHERE status = 'running'
      AND lease_until < COALESCE(CAST(:now AS timestamptz), clock_timestamp())
    RETURNING id, kind, source_id, url_normalized, url_raw, attempts, last_outcome, status
    """
).bindparams(sa.bindparam("now", type_=sa.DateTime(timezone=True)))

# Статус, попытки И ВЛАДЕЛЕЦ читаются одним оператором и под одной
# блокировкой: два отдельных чтения дали бы окно, в котором прочитанное
# успевает измениться между ними. Тот же предикат по владельцу стоит и в
# `_FAIL_UPDATE_SQL` — сверка обязана быть под той же блокировкой, что и
# чтение (Р2).
_FAIL_READ_SQL = sa.text("SELECT attempts, status, worker_id FROM task WHERE id = :id FOR UPDATE")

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
    -- Предикат по владельцу здесь ДУБЛИРУЕТ проверку, уже сделанную в Python
    -- по результату `_FAIL_READ_SQL`, и мутационным прогоном НЕ ловится: под
    -- `FOR UPDATE` строка между чтением и этим оператором измениться не может,
    -- поэтому до сюда случай «владелец другой» просто не доходит. Оставлен по
    -- той же причине, по которой в `_CLAIM_SQL` продублирован `status =
    -- 'ready'` (см. докстринг модуля): канонический владелец инварианта
    -- «отказ пишется только в СВОЮ задачу» — сам `UPDATE`, и если он
    -- когда-нибудь отделится от чтения под общей блокировкой, инвариант не
    -- должен зависеть от того, что где-то раньше стояла проверка.
    WHERE id = :id AND status = 'running' AND worker_id = :worker_id
    RETURNING status
    """
)

_EXTEND_LEASE_SQL = sa.text(
    "UPDATE task SET lease_until = clock_timestamp() + :lease, updated_at = clock_timestamp() "
    "WHERE id = :id AND status = 'running' AND worker_id = :worker_id RETURNING id"
)

_COMPLETE_SQL = sa.text(
    "UPDATE task SET status = 'done', lease_until = NULL, updated_at = clock_timestamp() "
    "WHERE id = :id AND status = 'running' AND worker_id = :worker_id RETURNING id"
)


class PostgresTaskQueue:
    """`TaskQueue` поверх PostgreSQL. `claim` — одна атомарная операция: захват
    задач и продвижение ворот хоста происходят в одном SQL-выражении внутри
    транзакции текущей сессии."""

    def __init__(self, session: AsyncSession, settings: Settings | None = None) -> None:
        self._session = session
        self._settings = settings if settings is not None else get_settings()

    async def enqueue(self, spec: TaskSpec) -> uuid.UUID | None:
        """Ставит задачу и возвращает её `id` — либо `None`, если живая задача
        того же вида на этот адрес уже стоит (Р4). Контракт целиком — в
        `queue/protocol.py`.

        Постановка — Core-вставка, а не `session.add(Task(...))`: ORM-путь не
        умеет `ON CONFLICT`, а идемпотентность обязана держаться на индексе, а
        не на проверке «сначала SELECT, потом INSERT». Разница не
        теоретическая: два воркера, обходящие пересекающиеся листинги,
        читают «адреса нет» одновременно и оба вставляют. На индексе второй
        INSERT ЖДЁТ коммита первого (спекулятивная блокировка вставки) и
        возвращает ноль строк — без исключения и без разрыва транзакции
        вызывающего.

        `id`, `status`, `run_after`, `payload` и `priority` выставляются здесь
        ЯВНО — но НЕ потому, что колоночные умолчания до Core-вставки не
        доезжают. Доезжают: проверено компиляцией этого самого оператора —
        `attempts` попадает в список колонок INSERT, не будучи названным в
        `.values()` (Python-умолчание применяет сам Core), а `created_at` и
        `updated_at` приходят из `server_default` уже на стороне PostgreSQL.
        Причина другая и простая: `enqueue` — точка, где решается, ЧТО именно
        ляжет в очередь, и значения, входящие в этот ответ, читаются здесь, а
        не в `models/task.py`. Умолчания, оставленные неявными (`attempts`,
        метки времени), в ответ `enqueue` не входят — они одинаковы у любой
        новой строки.

        `run_after` при этом не значение, а ВЫРАЖЕНИЕ на стороне базы
        (`clock_timestamp()`), и это не украшение дубля: срок сверяется часами
        сервера (`run_after <= clock_timestamp()` в `claim()`), значит и
        назначаться обязан ими же — разбор целиком в `models/task.py`.
        Заданный вызывающим `spec.run_after` приходит от вызывающего, как и
        раньше: это ОТЛОЖЕННАЯ постановка (планировщик обхода, повтор с
        задержкой), у неё срок — не «сейчас», а названный момент, и взять его
        неоткуда, кроме как у того, кто его назначил.

        Задача без `url_normalized` отклоняется `ValueError`-ом ДО похода в
        базу: адрес — ключ обоих индексов уникальности, и задача без него не
        накрывается Р4 вовсе (NULL в PostgreSQL различны, частичный индекс её
        попросту не видит). Раньше такая задача молча ложилась в очередь и
        уносила адрес с собой в `dead`.
        """
        if spec.url_normalized is None:
            raise ValueError(
                f"задача {spec.kind.value} без url_normalized: адрес — ключ уникальности "
                "живых задач, и без него постановка не накрывается Р4"
            )
        index_elements, index_where = _ARBITER[spec.kind]
        statement = (
            pg_insert(Task)
            .values(
                id=uuid.uuid4(),
                kind=spec.kind.value,
                status=TaskStatus.READY.value,
                source_id=spec.source_id,
                url_normalized=spec.url_normalized,
                url_raw=spec.url_raw,
                host=spec.host,
                payload=spec.payload,
                priority=spec.priority,
                # Умолчание повторяет колоночное (`models/task.py`) БУКВАЛЬНО,
                # включая часы, по которым оно берётся, — и часы эти СЕРВЕРНЫЕ.
                # Прежняя редакция и этого комментария, и кода утверждала
                # обратное («подмена Python-часов на `clock_timestamp()`
                # сместила бы срок»); утверждение было неверным ровно наоборот
                # — разбор в `models/task.py`, там же почему
                # `clock_timestamp()`, а не `now()`.
                run_after=(
                    spec.run_after if spec.run_after is not None else sa.func.clock_timestamp()
                ),
            )
            .on_conflict_do_nothing(
                index_elements=index_elements,
                index_where=sa.text(index_where),
            )
            .returning(Task.id)
        )
        result = await self._session.execute(statement)
        # Ноль строк в `RETURNING` — конфликт: живая задача уже стоит.
        # Отличить это от «не вставилось по другой причине» нечем и не нужно:
        # `DO NOTHING` молчит только на конфликте, всё остальное — исключение.
        inserted: uuid.UUID | None = result.scalar_one_or_none()
        return inserted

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
                    url_raw=row["url_raw"],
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

    async def complete(self, task_id: uuid.UUID, worker_id: str) -> bool:
        """Переводит в `done` задачу, которая СЕЙЧАС в работе И ЧИСЛИТСЯ ЗА
        НАМИ. `False` — не наша: другой воркер, другой статус.

        Задача в любом другом состоянии не трогается: `ready` никем не
        выполнялась, `dead` обязана остаться видимым отказом, а не стать тихим
        успехом (см. докстринг модуля, Р-владелец-задачи). Сверка владельца —
        В ДОБАВОК к статусу, а не вместо него: перехваченная задача как раз
        `running`, и по статусу от нашей она неотличима (Р2).

        Пропущенный `complete()` не теряет работу: задача остаётся в очереди и
        будет обработана заново, а повторная обработка того же адреса не
        создаёт второй публикации (`PublicationRepository.upsert`).
        """
        result = await self._session.execute(_COMPLETE_SQL, {"id": task_id, "worker_id": worker_id})
        return result.scalar_one_or_none() is not None

    async def fail(
        self,
        task_id: uuid.UUID,
        worker_id: str,
        outcome: Outcome,
        retry_after: timedelta | None,
        *,
        error: str | None,
    ) -> FailResult:
        """Возвращает `FailResult`: записан ли отказ и в каком статусе задача
        оказалась — READY (будет повторена) или DEAD (попытки исчерпаны).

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

        Задача, которая СЕЙЧАС не `running` ИЛИ числится за другим воркером,
        не трогается вовсе: `FailResult(recorded=False, status=…)` с
        ФАКТИЧЕСКИМ статусом строки (см. докстринг модуля, Р-владелец-задачи).
        До правки `fail()` воскрешал терминальную `done` обратно в `ready`, а
        опоздавший отказ сбрасывал в `ready` задачу нового владельца вместе с
        его арендой — тот продолжал бы работу над задачей, уже выданной
        третьему. Именно поэтому `recorded` — отдельное поле: «задача не наша»
        и «задача возвращена в очередь» это разные записи в журнале решений, а
        не одна.

        `error` — текст отказа в `task.last_error` (аудит этапа 0, находка
        6.1), аргумент ИМЕНОВАННЫЙ И ОБЯЗАТЕЛЬНЫЙ: почему у него нет умолчания,
        разобрано в `queue.protocol.TaskQueue.fail`. Пишется ВСЕГДА, в том числе
        `NULL`, когда текста не передали: колонка описывает ПОСЛЕДНИЙ отказ,
        ровно как соседняя `last_outcome`, и оставить в ней текст позапрошлого
        отказа значило бы приписать нынешнему чужую причину.

        ОБЕ КОЛОНКИ ОПИСЫВАЮТ ПОСЛЕДНЮЮ ПОПЫТКУ, А НЕ ИТОГ ЗАДАЧИ, и успешное
        завершение (`complete()`) их не чистит — намеренно, а не по забывчивости.
        Следствие названо прямо, потому что читается оно неочевидно: задача,
        прошедшая с пятой попытки, стоит `status = done` и одновременно
        `last_outcome = unknown_failure` с текстом отказа четвёртой попытки, и
        строка выглядит как «успешно завершена с отказом». Ровно так выглядят
        восемь задач Check Point в приёмочном прогоне этапа 1.

        Чистить их при успехе было бы дешевле для глаза и дороже по существу:
        `status` уже отвечает на вопрос «чем всё кончилось», а вопрос «чего это
        стоило» больше не отвечает никто — история отказов задачи, которая в
        итоге прошла, и есть ранний признак деградации источника (источник,
        отдающий страницу с пятой попытки, сегодня работает, а завтра нет).
        Поэтому правило одно и оно про запрос: `last_outcome`/`last_error`
        читаются ТОЛЬКО вместе со `status`, а не вместо него — как в сценарии
        ниже. Сторож —
        `test_a_task_that_succeeded_after_failures_keeps_the_failed_attempt`.

        Дублирования с журналом решений тут нет, хотя текст тот же:
        `Pipeline._record_task_failure` пишет причину в журнал, по которому
        считаются приёмочные метрики, а `last_error` живёт в самой строке
        очереди — там, куда смотрит человек, разбирающий очередь
        (`SELECT status, last_outcome, last_error FROM task WHERE status =
        'dead'`), и где ему не нужно знать про JSONB-поле `details` чужой
        таблицы, чтобы узнать, чем именно упала задача.
        """
        current = await self._session.execute(_FAIL_READ_SQL, {"id": task_id})
        attempts, status, owner = current.one()
        current_status = TaskStatus(status)
        if current_status is not TaskStatus.RUNNING or owner != worker_id:
            return FailResult(recorded=False, status=current_status)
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
                "worker_id": worker_id,
            },
        )
        return FailResult(recorded=True, status=TaskStatus(updated.scalar_one()))

    async def extend_lease(self, task_id: uuid.UUID, worker_id: str, lease: timedelta) -> bool:
        """Продлевает аренду задачи, которая в работе И ЧИСЛИТСЯ ЗА НАМИ.
        `False` — аренды у нас уже нет (Р2): задачу забрал сторож аренды или
        её ведёт другой воркер."""
        result = await self._session.execute(
            _EXTEND_LEASE_SQL, {"id": task_id, "worker_id": worker_id, "lease": lease}
        )
        return result.scalar_one_or_none() is not None

    async def reap_expired(self, now: datetime | None = None) -> ReapResult:
        """Возвращает в очередь задачи с истёкшей арендой и хоронит те, у
        которых кончились попытки.

        `now` — момент, ПО СОСТОЯНИЮ НА который убирают; `None` (умолчание)
        значит «по часам базы», и это единственный ответ, который вправе
        давать рабочий код: `lease_until` назначил сервер, ему же и решать,
        истекла ли аренда (см. комментарий над `_REAP_SQL`). Явный момент
        оставлен для того, кому нужно именно «убрать по состоянию на такой-то
        момент», — в первую очередь для тестов, форсирующих истечение аренды
        без ожидания.

        Возвращённые получают ТУ ЖЕ растущую задержку, что и явный `fail()`
        (Р3, `_BACKOFF_SQL`): без неё задача, повесившая воркера, немедленно
        доставалась следующему. Похороненным `run_after` не двигается вовсе.

        Мёртвые отдаются строками (`DeadTask`), а не числом: записать их
        смерть в журнал решений обязан вызывающий — очередь журнала не ведёт
        и вести не должна (Р5). `host_gate` не трогается (Р-reap).
        """
        result = await self._session.execute(
            _REAP_SQL,
            {
                "now": now,
                "max_attempts": self._settings.task_max_attempts,
                "backoff_base_s": _BACKOFF_BASE_S,
                "backoff_cap_s": _BACKOFF_CAP_S,
            },
        )
        requeued = 0
        dead: list[DeadTask] = []
        for row in result.mappings():
            if TaskStatus(row["status"]) is not TaskStatus.DEAD:
                requeued += 1
                continue
            last_outcome = row["last_outcome"]
            dead.append(
                DeadTask(
                    id=row["id"],
                    kind=TaskKind(row["kind"]),
                    source_id=row["source_id"],
                    url_raw=row["url_raw"],
                    url_normalized=row["url_normalized"],
                    attempts=row["attempts"],
                    last_outcome=Outcome(last_outcome) if last_outcome is not None else None,
                )
            )
        return ReapResult(requeued=requeued, dead=dead)
