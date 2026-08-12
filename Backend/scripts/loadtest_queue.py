"""Пробный нагрузочный прогон очереди задач (Task 11, «Пробный нагрузочный
прогон очереди»).

Это СКРИПТ, а не тест: он не подключён к pytest и не должен запускаться в
CI (он пишет и удаляет сотни тысяч — миллионы строк в реальной базе данных,
занимает от секунд до минут и не проверяет никакого утверждения кодом —
он печатает числа для человека).

Вопрос, на который отвечает прогон (план §4, «условия пересмотра» —
«очередь в базе данных»): держит ли `PostgresTaskQueue` целевой горизонт
около тысячи источников (~100 000 решений в сутки, ~1,2 задачи в секунду),
и деградирует ли `claim()` по мере роста глубины очереди — потому что
очередь, быстрая на 10³ строках и медленная на 10⁶, ломается в проде молча
и никогда не ловится в тестах на маленьких данных.

Метод:

1. Засеять в `task` заданное число строк со статусом `ready`, распределённых
   по многим синтетическим хостам, и обнулить `host_gate.min_interval_ms`
   для этих хостов (см. докстринг `seed_hosts_and_tasks` — почему это
   обязательно, а не факультативно).
2. Снять план `EXPLAIN (ANALYZE, BUFFERS)` РОВНО того SQL, который исполняет
   `claim()` (импортирован из `queue.postgres`, а не переписан вручную —
   иначе план мог бы разойтись с тем, что реально исполняется в проде).
   Выполняется в транзакции, которая затем откатывается: `EXPLAIN ANALYZE`
   у изменяющего данные запроса реально выполняет его эффекты, и без
   отката снятие плана само исказило бы измеряемую глубину.
3. Если не передан `--explain-only` — поднять `--workers` воркеров
   (`asyncio`-задачи поверх одного пула соединений) и дать им вычерпать
   `--drain` (по умолчанию — все `--tasks`) РАЗЛИЧНЫХ задач циклом
   `claim(limit=--batch)` → `complete()` на каждую выданную задачу, как это
   делает `Pipeline.run_once` (см. `pipeline.py`): аренда коммитится
   отдельно и немедленно, `complete()` каждой задачи — отдельным коммитом.
   Задержка каждого вызова `claim()`/`complete()` измеряется отдельно — это
   то, что показывает деградацию, а не средняя пропускная способность,
   которая деградацию прячет за хвостом. Измеренная задержка НЕ копится
   списком, а сразу учитывается в гистограмме с логарифмическими корзинами
   (`LatencyHistogram`): скрипт написан ради больших глубин, и накопитель,
   растущий пропорционально числу обработанных задач, упирал бы его в память
   раньше, чем он успел бы измерить заявленное.
4. Убрать за собой (`DELETE` по задачам посева, затем сам источник — см.
   `cleanup`), если не передан `--keep`.

Две находки при подготовке этой задачи заставили метод усложниться сверх
исходного плана (см. отчёт задачи для полного разбора):

- Под конкурентной нагрузкой `claim()` иногда возвращает ОДИН И ТОТ ЖЕ
  `task.id` двум разным вызовам (воспроизведено и подтверждено через
  `task.attempts`, растущий до 2 у затронутых строк). Критерий остановки
  воркеров поэтому — МНОЖЕСТВО различных полученных `id`
  (`claimed_ids`/`claimed_distinct_total`), а не сумма длин ответов
  `claim()` — иначе задвоение заставляло бы прогон останавливаться раньше,
  чем реально засеянные строки оказывались бы разобраны.
- Под 16 воркерами, каждый из которых захватывает пачку задач НА РАЗНЫХ
  хостах за один `claim()`, часть `_CLAIM_SQL`, продвигающая `host_gate`
  (`INSERT ... ON CONFLICT (host) DO UPDATE`), время от времени заводит
  конкурентные транзакции в противоположный порядок ожидания друг друга —
  взаимную блокировку, которую PostgreSQL обнаруживает и обрывает
  (`DeadlockDetectedError`, `SQLSTATE 40P01`) — и, что весомее самой
  блокировки, создаёт тяжёлую конкуренцию за строки `host_gate` даже там,
  где до формальной блокировки не доходит: 16 воркеров, вычерпывающих
  общий пул из `--hosts` хостов, ощутимо проседают в пропускной
  способности просто от ожидания чужих незакоммиченных транзакций.
  `_retry_on_deadlock` откатывает и повторяет — стандартный, ожидаемый
  ответ на этот класс ошибок в PostgreSQL, — а не прячет находку: частота
  видна в отчёте (`claim_deadlocks`/`complete_deadlocks`). Именно из-за
  этой конкуренции полное вычерпывание 10⁶ строк 16 воркерами практически
  неосуществимо по времени на этой машине — отсюда `--drain`.

Запуск (по умолчанию — на выделенной нагрузочной базе `orion_load`):

    uv run python scripts/loadtest_queue.py --tasks 100000
    uv run python scripts/loadtest_queue.py --tasks 1000000 --drain 50000

Точная команда для воспроизведения — в отчёте задачи и в
`docs/нагрузочный-прогон-очереди.md`.
"""

from __future__ import annotations

import argparse
import asyncio
import math
import random
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_sessionmaker
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.source import Source
from orion_aggregator.queue.postgres import _CLAIM_SQL, PostgresTaskQueue
from orion_aggregator.queue.protocol import ClaimedTask, TaskKind

Sessionmaker = async_sessionmaker[AsyncSession]
"""Общий псевдоним типа: sessionmaker вокруг ОДНОГО пула соединений,
разделяемого всеми воркерами (см. `_async_main`)."""


class LoadTestAborted(RuntimeError):
    """Сторож простоя прервал прогон (см. `_idle_watchdog`).

    Отдельный класс, а не голый `SystemExit`, — исключение поднимается
    внутри `asyncio.Task`; `SystemExit`/`BaseException` там ведёт себя не
    так, как обычный `Exception` (asyncio explicitly re-raises
    `SystemExit`/`KeyboardInterrupt` из шага задачи вместо того, чтобы
    сохранить их как результат таска), поэтому наружу поднимается обычное
    исключение, а `main()` уже сам решает, что с ним делать."""


DEFAULT_LOAD_DATABASE_URL = "postgresql+asyncpg://orion:orion@localhost:55433/orion_load"
"""Выделенная нагрузочная база — единственная, которую этот скрипт вправе
трогать по умолчанию (см. task-11-brief.md, §«Use the dedicated load
database»). Смена через `--database-url` возможна, но `_require_load_database`
ниже откажется работать с базой, в имени которой нет "load", — защита от
случайного запуска по dev- или общей тестовой базе."""

HOST_PREFIX = "loadtest-host-"
"""Общий префикс синтетических хостов — по нему же скрипт находит и удаляет
свои `host_gate`-строки при уборке (`--keep` не передан)."""

_IDLE_ABORT_S = 30.0
"""Если ни один воркер не продвинул общий счётчик дольше этого времени —
что-то не так (например, часть задач не засеялась), а не «очередь просто
глубокая»: прервать прогон явной ошибкой вместо тихого зависания."""

_EMPTY_CLAIM_BACKOFF_S = 0.02
"""Пауза перед повторной попыткой claim(), когда он вернул пустой список.
Без паузы воркер, конкурирующий за последние строки очереди, крутит цикл
почти без задержки и захлёстывает пул соединений холостыми запросами —
искажая как раз тот хвост задержки, который мы хотим измерить честно."""


# --- Гистограмма задержки ---

_LATENCY_BUCKET_EPS = 0.01
"""Относительная ширина одной корзины гистограммы задержки: корзина `k`
покрывает `[MIN*(1+EPS)^k, MIN*(1+EPS)^(k+1))`.

Отсюда — жёсткая, не зависящая от распределения данных ГАРАНТИЯ точности.
Представителем корзины берётся её геометрическая середина
`MIN*(1+EPS)^(k+0.5)` (см. `_bucket_value_s`), поэтому любое попавшее в
корзину значение отличается от своего представителя не более чем в
`sqrt(1+EPS)` раз в любую сторону, то есть на **±0.499%** при EPS = 0.01.
Перцентиль считается той же линейной интерполяцией между двумя соседними
порядковыми статистиками, что и раньше (см. `LatencyHistogram.percentile`),
а интерполяция — выпуклая комбинация: если каждый её конец лежит в пределах
множителя `sqrt(1+EPS)` от истинного, то и результат лежит там же. Значит
граница ±0.499% переносится с отдельного значения на перцентиль целиком, и
это верхняя оценка на ХУДШИЙ случай, а не наблюдение на удачных данных.

Почему 0.01, а не мельче или крупнее. Мельче — незачем: задержка меряется
`time.perf_counter()` вокруг сетевого round trip'а к PostgreSQL, и её
собственный разброс между двумя прогонами одной конфигурации (см.
docs/нагрузочный-прогон-очереди.md, три прогона на 10⁶: p50 9099/9226/9361 мс,
то есть ±1.4%) на порядок больше 0.5% ошибки округления в корзину — точность
хранения давно перестала быть узким местом. Крупнее — начали бы теряться
различия, которые прогон обязан показывать: между p95 и p99 на 10⁵ разница
всего 10% (1097.9 против 1210.2 мс), и корзина шириной, скажем, 5% съела бы
заметную её часть."""

_LATENCY_MIN_S = 1e-6
"""Нижняя граница нулевой корзины — одна микросекунда.

Значения ниже неё (а также ноль, на котором логарифм не определён)
складываются в корзину 0 — там их представитель уже не даёт гарантии выше.
Это осознанно не считается проблемой: измеряется задержка вызова, каждый из
которых — сетевой round trip к PostgreSQL и разбор ответа; на всех
проведённых прогонах минимум был порядка сотен микросекунд, то есть на два
порядка выше этой границы. Граница выбрана не «примерно там, где данные», а
заведомо ниже физически возможного для измеряемой операции, чтобы
клампование не срабатывало вообще никогда."""

_LATENCY_LOG_STEP = math.log1p(_LATENCY_BUCKET_EPS)
"""`log(1+EPS)`, посчитанный один раз: на него делится логарифм каждого
наблюдения, а наблюдений — по числу вызовов `claim()`/`complete()` за
прогон."""


def _bucket_index(value_s: float) -> int:
    """Номер логарифмической корзины для значения в секундах."""
    if value_s <= _LATENCY_MIN_S:
        return 0
    # int() усекает к нулю, а логарифм здесь строго положителен — значит это
    # ровно floor(), как в формуле корзины, без лишнего вызова math.floor.
    return int(math.log(value_s / _LATENCY_MIN_S) / _LATENCY_LOG_STEP)


def _bucket_value_s(index: int) -> float:
    """Значение-представитель корзины: её ГЕОМЕТРИЧЕСКАЯ середина.

    Не нижняя граница и не арифметическая середина: корзины растут
    геометрически, поэтому именно геометрическая середина равноудалена от
    обоих концов корзины ПО ОТНОШЕНИЮ (в `sqrt(1+EPS)` раз до каждого), и
    только с ней относительная ошибка симметрична и вдвое меньше ширины
    корзины. С нижней границей ошибка была бы односторонней и вдвое больше
    (до -1%), то есть все перцентили систематически занижались бы.

    Считается через `exp(log(1+EPS) * (k+0.5))`, а не через оператор `**`:
    это то же самое число, но `float ** float` в typeshed объявлен
    возвращающим `Any` (у отрицательного основания дробная степень
    комплексна), и под `mypy --strict` результат протёк бы как `Any` дальше
    по всем перцентилям."""
    return _LATENCY_MIN_S * math.exp(_LATENCY_LOG_STEP * (index + 0.5))


@dataclass(slots=True)
class LatencyHistogram:
    """Распределение задержки, хранимое корзинами, а не списком наблюдений.

    Зачем так. Раньше здесь лежал `list[float]` — по числу с плавающей точкой
    на КАЖДЫЙ вызов `claim()`/`complete()` за прогон. Такой список растёт
    пропорционально числу обработанных задач и живёт до самого конца прогона
    (перцентили считаются в конце), а скрипт написан ровно для того, чтобы
    мерить очередь на большой глубине: при `--tasks 10⁷` накопители съедали
    бы гигабайты и скрипт упирался бы в память РАНЬШЕ, чем измерил бы то,
    ради чего запущен. У гистограммы память зависит от РАЗБРОСА значений, а
    не от их числа: сколько бы наблюдений ни пришло, корзин будет ровно
    столько, сколько различных порядков величины (умноженных на 1/EPS) в
    данных встретилось — на реальных прогонах это несколько сотен записей
    словаря, то есть десятки килобайт, и дальше не растёт.

    Почему гистограмма, а не резервуарная выборка. Докстринг `format_table`
    прямо требует ДЕТЕРМИНИРОВАННОГО вывода: два прогона одной конфигурации
    должны построчно сравниваться через `diff`. Резервуарная выборка тянет за
    собой генератор случайных чисел, и одни и те же входные данные давали бы
    в двух прогонах разные перцентили — то самое свойство, которое здесь
    специально оберегается, было бы потеряно ради экономии памяти, которую
    гистограмма даёт и без него. Гистограмма от порядка и от ГСЧ не зависит
    вовсе.

    Что осталось ТОЧНЫМ, а не оценённым:

    * `count` — обычный целый счётчик, увеличиваемый на каждом наблюдении.
      Не выводится из числа корзин и не оценивается: строки отчёта
      `claim_calls_*` и `completed_total` — это подсчёт событий, а не
      статистика, и приблизительное их значение было бы просто ошибкой.
    * `max_s` — running-max по сырым значениям, ДО округления в корзину.
      Максимум специально не берётся из гистограммы: он ровно один на всё
      распределение, памяти не стоит, и это единственная строка отчёта, по
      которой судят о худшем наблюдённом случае — округлять её на полпроцента
      незачем.
    """

    count: int = 0
    """Точное число наблюдений."""

    max_s: float = math.nan
    """Точный максимум наблюдений; `nan`, пока их ни одного (так же, как
    возвращал прежний `max(..., default=math.nan)`)."""

    buckets: dict[int, int] = field(default_factory=dict)
    """`номер корзины -> сколько наблюдений в неё попало`. Словарь, а не
    список: занятые корзины идут не подряд (между «типичной» задержкой и
    хвостом бывают пустые порядки величины), и платить за пустой промежуток
    незачем."""

    def add(self, value_s: float) -> None:
        """Учитывает одно наблюдение. Постоянная память при уже виденной
        корзине, одна новая запись словаря при невиданной."""
        if self.count == 0 or value_s > self.max_s:
            self.max_s = value_s
        self.count += 1
        index = _bucket_index(value_s)
        self.buckets[index] = self.buckets.get(index, 0) + 1

    def merged_with(self, other: LatencyHistogram) -> LatencyHistogram:
        """Объединённое распределение — СЛОЖЕНИЕМ корзин, без копии данных.

        Нужно ровно для строки отчёта `claim_all_*`: она печатает `claim()`
        целиком, чистые вызовы вместе с повторными. Раньше это делалось
        конкатенацией двух списков (`clean + retried`) — то есть третьей
        полной копией всех наблюдений разом, пиком памяти вдвое выше и без
        того немалого. Здесь складываются счётчики нескольких сотен корзин, и
        размер результата не зависит от числа наблюдений вообще."""
        merged = LatencyHistogram(count=self.count + other.count, buckets=dict(self.buckets))
        for index, hits in other.buckets.items():
            merged.buckets[index] = merged.buckets.get(index, 0) + hits
        # Максимум объединения — максимум максимумов, но `nan` пустой
        # гистограммы через `max()` пропускать нельзя: он бы «выиграл» или
        # проиграл в зависимости от порядка аргументов.
        if self.count == 0:
            merged.max_s = other.max_s
        elif other.count == 0:
            merged.max_s = self.max_s
        else:
            merged.max_s = max(self.max_s, other.max_s)
        return merged

    def percentile(self, p: float) -> float:
        """Перцентиль ТЕМ ЖЕ методом, что считался раньше по списку: линейная
        интерполяция между соседними отсчётами отсортированного ряда (метод по
        умолчанию у `numpy.percentile`) — с единственной заменой: вместо
        точного `k`-го отсчёта берётся представитель корзины, в которую этот
        отсчёт попал (`_order_statistic`).

        Формула ниже намеренно повторяет прежнюю строка в строку, чтобы
        расхождение между старыми и новыми числами объяснялось ровно одной
        причиной — округлением в корзину, границы которого известны и
        доказаны (см. `_LATENCY_BUCKET_EPS`), — а не заодно и сменой
        соглашения о том, что такое p95."""
        if self.count == 0:
            return math.nan
        ordered_keys = sorted(self.buckets)
        k = (self.count - 1) * p
        f, c = math.floor(k), math.ceil(k)
        lower = self._order_statistic(ordered_keys, f)
        if f == c:
            return lower
        upper = self._order_statistic(ordered_keys, c)
        return lower * (c - k) + upper * (k - f)

    def _order_statistic(self, ordered_keys: list[int], index: int) -> float:
        """Значение `index`-го (считая с нуля) отсчёта возрастающего ряда.

        Корзины уже упорядочены по величине — номер корзины монотонен по
        значению по построению, — поэтому «отсортировать ряд» здесь означает
        просто идти по корзинам от младшей к старшей, накапливая их счётчики,
        пока накопленное не перевалит за искомый номер. Проход линеен по числу
        КОРЗИН (сотни), а не наблюдений (миллионы)."""
        seen = 0
        for key in ordered_keys:
            seen += self.buckets[key]
            if index < seen:
                return _bucket_value_s(key)
        # Недостижимо: вызывающий передаёт index < count, а сумма счётчиков
        # корзин равна count. Ветка есть только чтобы у функции был возврат
        # на всех путях.
        return _bucket_value_s(ordered_keys[-1])


def _require_load_database(url: str) -> None:
    """Отказывает, если целевая база не похожа на выделенную нагрузочную.

    Скрипт массово вставляет и массово удаляет строки — по ошибке
    направленный на dev- или общую тестовую базу, он их разрушит. Другие
    агенты в этом репозитории уже теряли из-за этого общую базу один раз
    (см. контекст задачи) — проверка здесь дешева, а цена ошибки высока.
    """
    database = (make_url(url).database or "").lower()
    if "load" not in database:
        print(
            f"отказ: имя базы данных {database!r} не содержит 'load'. "
            "Этот скрипт делает массовые вставки/удаления и рассчитан ровно "
            "на выделенную нагрузочную базу (по умолчанию orion_load). "
            "Передайте --database-url на неё явно, если имя другое, но "
            "содержит 'load'.",
            file=sys.stderr,
        )
        raise SystemExit(2)


@dataclass(slots=True)
class LoadTestArgs:
    """Разобранные аргументы командной строки."""

    tasks: int
    workers: int
    batch: int
    hosts: int
    database_url: str
    explain_only: bool
    keep: bool
    drain: int | None


def parse_args(argv: Sequence[str] | None = None) -> LoadTestArgs:
    parser = argparse.ArgumentParser(
        description="Пробный нагрузочный прогон очереди задач (Task 11).",
    )
    parser.add_argument(
        "--tasks",
        type=int,
        default=100_000,
        help="сколько строк ready засеять в task перед прогоном (по умолчанию 100000)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=16,
        help="сколько конкурентных asyncio-воркеров claim()/complete() (по умолчанию 16)",
    )
    parser.add_argument(
        "--batch",
        type=int,
        default=32,
        help="limit одного вызова claim() (по умолчанию 32)",
    )
    parser.add_argument(
        "--hosts",
        type=int,
        default=1000,
        help=(
            "сколько синтетических хостов засеять (по умолчанию 1000 — "
            "целевой горизонт плана; см. докстринг seed_hosts_and_tasks про "
            "то, почему их не может быть мало)"
        ),
    )
    parser.add_argument(
        "--database-url",
        type=str,
        default=DEFAULT_LOAD_DATABASE_URL,
        help="строка подключения к выделенной нагрузочной базе",
    )
    parser.add_argument(
        "--explain-only",
        action="store_true",
        help="засеять глубину, снять EXPLAIN (ANALYZE, BUFFERS) claim() и выйти без прогона воркеров",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="не удалять засеянные данные после прогона (для последующего осмотра)",
    )
    parser.add_argument(
        "--drain",
        type=int,
        default=None,
        help=(
            "сколько РАЗЛИЧНЫХ задач воркеры должны реально забрать и завершить, "
            "прежде чем прогон остановится (по умолчанию — все --tasks, то есть "
            "полное вычерпывание). Меньшее значение полезно на большой глубине: "
            "заявка на claim()/complete() из --workers конкурентных воркеров при "
            "не менее чем --tasks строк в очереди почти не меняет глубину за "
            "время выборки в несколько десятков тысяч задач, а значит задержка "
            "измеряется НА этой глубине без многочасового полного вычерпывания "
            "1e6 строк. Отставшиеся в 'ready' строки убираются как обычно "
            "(каскадно через Source), если не передан --keep."
        ),
    )
    ns = parser.parse_args(argv)
    return LoadTestArgs(
        tasks=ns.tasks,
        workers=ns.workers,
        batch=ns.batch,
        hosts=ns.hosts,
        drain=ns.drain,
        database_url=ns.database_url,
        explain_only=ns.explain_only,
        keep=ns.keep,
    )


# --- Заполнение ---

_INSERT_HOST_GATE_SQL = sa.text(
    """
    INSERT INTO host_gate (host, next_allowed_at, min_interval_ms)
    SELECT :prefix || lpad(gs::text, :digits, '0') || '.example', now(), 0
    FROM generate_series(0, :hosts - 1) AS gs
    ON CONFLICT (host) DO NOTHING
    """
)
"""`min_interval_ms = 0` для КАЖДОГО синтетического хоста, заведённого
заранее. Решение 1 брифа: с дефолтным `default_host_interval_ms = 2000` и
«не больше одной задачи на хост за claim()» лимит по хосту начинает
доминировать над измерением на любой глубине — воркеры упираются не в
очередь, а в вежливость. Ветка `ON CONFLICT ... DO UPDATE` в `_CLAIM_SQL`
(см. queue/postgres.py) не трогает `min_interval_ms` при конфликте — только
`next_allowed_at`, — поэтому предзаполненный здесь ноль держится весь
прогон: политика вежливости полностью выключена, и то, что измеряется
дальше, — чистая стоимость самой очереди, а не взаимодействие с воротами
хоста. Это записано явно, а не тихо: числа в отчёте — про очередь, не про
типичную пропускную способность прод-конфигурации с интервалом 2000мс."""

_INSERT_TASKS_SQL_TEMPLATE = """
    INSERT INTO task (id, kind, status, source_id, url_normalized, host, payload, priority, run_after, attempts)
    SELECT
        gen_random_uuid(),
        'fetch_page',
        'ready',
        :source_id,
        'https://loadtest.example/page/' || gs::text,
        :prefix || lpad(((gs - 1) % :hosts)::text, {digits}, '0') || '.example',
        '{{}}'::jsonb,
        0,
        now(),
        0
    FROM generate_series(1, :n) AS gs
    -- Ревизия 0008 (Р4) завела частичный уникальный индекс «живая задача
    -- загрузки на адрес — одна». Адреса внутри одного посева различны, но
    -- ВТОРОЙ прогон с `--keep` (задачи предыдущего остались `ready`) без этой
    -- строки умирал бы необработанным IntegrityError до всякого замера:
    -- посев — один атомарный оператор, `_retry_on_deadlock` в этот путь не
    -- входит. Пропуск уже стоящих адресов — ровно то, чего `--keep` и просит.
    ON CONFLICT DO NOTHING
"""
"""Одна `INSERT ... SELECT generate_series(...)` вместо `--tasks` отдельных
круговых поездок (решение 3 брифа: `COPY` или один многострочный
`INSERT ... SELECT` вместо миллиона round trip'ов). Выбран `INSERT ...
SELECT generate_series` — он проще `COPY` в реализации через asyncpg/SQLAlchemy
(не нужен отдельный протокол копирования) и на локальном прогоне (см. отчёт)
укладывает миллион строк в единицы секунд, чего достаточно."""


@dataclass(slots=True)
class SeedResult:
    """То, что нужно знать остальному скрипту про засеянные данные: ровно
    `source_id` — им считаются контрольные суммы по базе и по нему же убирает
    за собой `cleanup`.

    `host_digits` отсюда удалён (аудит этапа 0, находка 6.8): ширина номера
    хоста нужна только внутри `seed_hosts_and_tasks`, где ею форматируются два
    оператора вставки, и ни один вызывающий её не читал. Хосты при этом
    убираются не по ней, а по префиксу (`cleanup`: `host LIKE 'loadtest-host-%'`),
    так что и уборке она не нужна. Возвращать наружу вычисление, которое
    никому наружу не нужно, — значит обещать связь, которой нет: следующий
    читатель начнёт искать, кто на неё опирается."""

    source_id: uuid.UUID


async def seed_hosts_and_tasks(
    sessionmaker: Sessionmaker,
    tasks: int,
    hosts: int,
) -> SeedResult:
    """Засевает один синтетический `Source` (FK нужен, а его id ни в одном
    предикате/индексе `_CLAIM_SQL` не участвует — источник задачи для
    заявленного измерения не важен, важен только `host`), `hosts` строк
    `host_gate` с обнулённым лимитом и `tasks` строк `task` в статусе
    `ready`, распределённых по этим хостам циклически.

    Решение 1 брифа, вторая половина: хостов должно быть не меньше, чем
    произведение `--workers * --batch` (16*32=512 по умолчанию), иначе
    `DISTINCT ON (host)` во внутреннем CTE `_CLAIM_SQL` не даст набрать
    полный батч даже при полностью открытых воротах — не потому что задач
    не хватает, а потому что кандидатов-хостов физически меньше лимита.
    Дефолт `--hosts 1000` совпадает с целевым горизонтом плана и с запасом
    перекрывает это условие.
    """
    host_digits = len(str(max(hosts - 1, 0)))
    async with sessionmaker() as session:
        source = Source(
            name="loadtest-synthetic-source",
            home_url="https://loadtest.example/",
            type=SourceType.FEED,
            entry_point_url="https://loadtest.example/",
            next_crawl_at=datetime.now(UTC),
        )
        session.add(source)
        await session.flush()
        source_id = source.id

        await session.execute(
            _INSERT_HOST_GATE_SQL,
            {"prefix": HOST_PREFIX, "digits": host_digits, "hosts": hosts},
        )

        insert_tasks_sql = sa.text(_INSERT_TASKS_SQL_TEMPLATE.format(digits=host_digits))
        await session.execute(
            insert_tasks_sql,
            {"source_id": source_id, "prefix": HOST_PREFIX, "hosts": hosts, "n": tasks},
        )
        await session.commit()

    # ANALYZE — не факультативный шаг: сразу после массовой вставки
    # статистика планировщика для новой таблицы устарела (или пуста), и
    # план может уйти в последовательное сканирование не из-за глубины
    # очереди, а просто потому что планировщик не в курсе объёма данных.
    # В проде строки очереди накапливаются постепенно, и autovacuum держит
    # статистику свежей естественным образом; ANALYZE здесь воспроизводит
    # именно это установившееся состояние, а не искусственно наказывает
    # план за особенности разового массового посева.
    async with sessionmaker() as session:
        await session.execute(sa.text("ANALYZE task"))
        await session.commit()

    return SeedResult(source_id=source_id)


async def cleanup(
    sessionmaker: Sessionmaker,
    source_id: uuid.UUID,
) -> None:
    """Убирает за собой ТРЕМЯ операторами, а не обходом строк: задачи посева —
    одним `DELETE ... WHERE source_id`, затем сам `Source`, затем `host_gate`
    по общему префиксу хоста.

    Порядок существенен и задан схемой: `task.source_id` объявлен
    `ON DELETE RESTRICT` (аудит этапа 0, находка 5.7 — удаление источника не
    имеет права молча уносить строки других слоёв), поэтому источник с
    непустой очередью не удаляется. Раньше здесь стоял один `DELETE FROM
    sources`, и задачи уносил каскад."""
    async with sessionmaker() as session:
        await session.execute(sa.text("DELETE FROM task WHERE source_id = :id"), {"id": source_id})
        await session.execute(sa.text("DELETE FROM sources WHERE id = :id"), {"id": source_id})
        await session.execute(
            sa.text("DELETE FROM host_gate WHERE host LIKE :pattern"),
            {"pattern": f"{HOST_PREFIX}%"},
        )
        await session.commit()


# --- EXPLAIN ---

_EXPLAIN_CLAIM_SQL = sa.text(f"EXPLAIN (ANALYZE, BUFFERS) {_CLAIM_SQL.text}").bindparams(
    sa.bindparam("kinds", expanding=True)
)
"""Ровно тот SQL, что исполняет `PostgresTaskQueue.claim()` (импортирован
из `queue.postgres`, не переписан вручную) с префиксом `EXPLAIN (ANALYZE,
BUFFERS)`. Импорт приватного `_CLAIM_SQL` — намеренный выбор: скопированный
вручную текст рано или поздно разойдётся с тем, что реально исполняется в
проде, и план перестанет отвечать на заявленный вопрос («использует ли
claim() частичный индекс»)."""


async def explain_claim(
    sessionmaker: Sessionmaker,
    settings: Settings,
    batch: int,
) -> str:
    """Снимает план `claim()` В ОТКАЧИВАЕМОЙ транзакции.

    `EXPLAIN ANALYZE` у изменяющего данные запроса (а `_CLAIM_SQL` —
    именно такой: внутри него `UPDATE ... RETURNING` и `INSERT ... ON
    CONFLICT`) реально его исполняет — без отката это была бы настоящая
    выдача `batch` задач и продвижение ворот их хостов, тихо меняющая
    глубину очереди перед основным прогоном. Поэтому сессия здесь
    коммитится только не она сама, а её эффекты — не коммитятся никогда, и
    транзакция закрывается явным `rollback()`.
    """
    async with sessionmaker() as session:
        result = await session.execute(
            _EXPLAIN_CLAIM_SQL,
            {
                "worker_id": "explain-probe",
                "kinds": [TaskKind.FETCH_PAGE.value],
                "limit": batch,
                "lease": timedelta(seconds=settings.task_lease_s),
                "default_interval_ms": settings.default_host_interval_ms,
            },
        )
        plan_lines = [str(row[0]) for row in result.fetchall()]
        await session.rollback()
    return "\n".join(plan_lines)


# --- Прогон воркеров ---


@dataclass(slots=True)
class RunResult:
    """Сырые измерения одного прогона — таблица строится из них отдельно.

    `claimed_returned_total` и `claimed_distinct_total` — РАЗНЫЕ числа не по
    ошибке (см. докстринг `_worker` про то, почему это важно): если
    `claim()` под конкурентной нагрузкой возвращает один и тот же `task.id`
    в ДВУХ разных вызовах (см. отчёт задачи — обнаружено эмпирически,
    воспроизведено через `task.attempts`), сумма длин ответов превысит
    число реально различных выданных задач. Это не опечатка и не баг
    подсчёта в этом скрипте — это то, что скрипт обязан честно показать,
    раз уж он это заметил.

    `claim_deadlocks`/`complete_deadlocks` — то же самое про находку номер
    два (см. `_retry_on_deadlock`): под 16 конкурентными воркерами `claim()`
    иногда падает `asyncpg.exceptions.DeadlockDetectedError`. Счётчик — не
    просто диагностика, а измеряемая величина само по себе (задача просит
    «мерить деградацию, а не только пропускную способность»).

    `claim_latency_clean`/`claim_latency_retried` — РАЗДЕЛЬНЫЕ
    распределения задержки `claim()`, а не одно общее (код-ревью отчёта
    задачи, «Finding 1»). Таймер вокруг `_retry_on_deadlock` неизбежно
    включает ВСЮ работу повтора — неудачную попытку, откат, ожидание
    детектора взаимных блокировок PostgreSQL (`deadlock_timeout`, по
    умолчанию 1с), случайную паузу и полную повторную попытку, — если
    вызову потребовался хотя бы один откат по находке 2 (конкуренция за
    `host_gate`). Смешивать такие вызовы с чистыми означало бы приписывать
    хвост задержки исключительно находке 1 (рост стоимости `Sort` внутри
    `DISTINCT ON (host)` с глубиной, см. `EXPLAIN` в отчёте) — хотя часть
    хвоста на самом деле принадлежит совсем другому, локальному и
    исправимому механизму (находка 2). Обе гистограммы ведутся ДЛЯ `claim()`;
    `complete_latency` остаётся одним распределением — на `complete()`
    взаимные блокировки ни разу не наблюдались ни на одном прогоне
    (`complete_deadlocks` неизменно 0), разделять там нечего.

    Все три распределения — `LatencyHistogram`, а не `list[float]` (см.
    докстринг этого класса про то, почему): скрипт мерит очередь на большой
    глубине, и накопитель, растущий пропорционально числу обработанных задач,
    упирал бы его в память раньше, чем он успевал бы измерить заявленное.
    Смысл ни одной строки отчёта при этом не изменился: те же имена, тот же
    порядок, перцентили тем же методом — изменилась только точность
    перцентилей, теперь ±0.499% в худшем случае (`_LATENCY_BUCKET_EPS`).

    `completed_total` — ОТДЕЛЬНЫЙ целый счётчик, увеличиваемый воркером на
    каждом успешном `complete()`. Раньше он выводился из длины списка
    задержек (`len(complete_latencies_s)`), то есть подсчёт завершённых задач
    молча опирался на то, что накопитель измерений хранит по элементу на
    событие. Гистограмма такого обещания не даёт (в том и смысл), да и само
    обещание было лишним: сколько задач завершено — величина отчёта сама по
    себе, и считать её надо счётчиком, а не побочным свойством структуры для
    статистики."""

    claimed_returned_total: int
    claimed_distinct_total: int
    completed_total: int
    elapsed_s: float
    claim_deadlocks: int = 0
    complete_deadlocks: int = 0
    claim_latency_clean: LatencyHistogram = field(default_factory=LatencyHistogram)
    claim_latency_retried: LatencyHistogram = field(default_factory=LatencyHistogram)
    complete_latency: LatencyHistogram = field(default_factory=LatencyHistogram)


_DEADLOCK_SQLSTATE = "40P01"
"""Код ошибки PostgreSQL «deadlock_detected» (Appendix A таблицы кодов
ошибок PostgreSQL) — стандартный, не специфичный для asyncpg признак:
проверяется через `exc.orig.sqlstate`, а не через
`isinstance(exc.orig, asyncpg.exceptions.DeadlockDetectedError)`, чтобы не
тянуть `asyncpg` в импорты скрипта ради одного класса исключения (`asyncpg`
не публикует py.typed/стабы — под `mypy --strict` это отдельная возня ради
непубличной детали, а не только ради типа ошибки)."""


async def _retry_on_deadlock[T](
    session: AsyncSession, op: Callable[[], Awaitable[T]], on_deadlock: Callable[[], None]
) -> T:
    """Повторяет `op()` после отката, если PostgreSQL сообщил взаимную
    блокировку (`SQLSTATE 40P01`).

    Находка при подготовке этой задачи: под 16 конкурентными воркерами,
    каждый из которых захватывает пачку из `--batch` задач НА РАЗНЫХ хостах
    за один `claim()`, `gate_upsert`-часть `_CLAIM_SQL` (`INSERT INTO
    host_gate ... ON CONFLICT (host) DO UPDATE`) время от времени
    выстраивает у двух конкурентных транзакций противоположный порядок
    ожидания друг друга по разным хостам — классический цикл взаимной
    блокировки, который PostgreSQL обнаруживает и обрывает сам, откатывая
    ОДНУ из двух транзакций с `DeadlockDetectedError`. Это не повод чинить
    `queue/postgres.py` (не в этой задаче — см. docstring модуля) и не повод
    ронять весь прогон: повтор транзакции после отката — стандартный,
    ожидаемый ответ на этот класс ошибок в PostgreSQL. Отдельный подсчёт
    (`on_deadlock`) делает частоту этого события видимой в отчёте, а не
    прячет её внутри тихого повтора."""
    while True:
        try:
            return await op()
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) != _DEADLOCK_SQLSTATE:
                raise
            await session.rollback()
            on_deadlock()
            await asyncio.sleep(random.uniform(0.005, 0.02))


async def _worker(
    worker_id: str,
    sessionmaker: Sessionmaker,
    settings: Settings,
    batch: int,
    target: int,
    claimed_ids: set[int],
    last_progress_at: list[float],
    result: RunResult,
) -> None:
    """Один воркер: `claim(limit=batch)` → `complete()` на каждую выданную
    задачу, как это делает `Pipeline.run_once` (см. pipeline.py) — аренда
    коммитится отдельно и немедленно, `complete()` каждой задачи отдельным
    коммитом. Задержка меряется вокруг САМОГО вызова `claim()`/`complete()`
    (метода `TaskQueue`), а не вокруг последующего `commit()` — это то, что
    контракт `TaskQueue` называет «вызовом claim»/«вызовом complete».

    Критерий остановки — МНОЖЕСТВО различных `id`, реально выданных
    claim()'ом (`claimed_ids`), а не сумма длин ответов. Расследование при
    подготовке этой задачи показало, что под конкурентной нагрузкой один и
    тот же `task.id` иногда возвращается ДВУМЯ разными вызовами claim()
    (см. отчёт задачи, раздел про эту находку) — если бы критерий остановки
    был построен на сумме длин ответов, такое задвоение заставило бы
    воркеров остановиться РАНЬШЕ, чем реально засеянные `--tasks` строк
    оказались бы разобраны, и часть строк осталась бы в `ready` непойманной.
    Множество `id` от задвоения не растёт (повторный `id` не добавляет
    нового элемента), поэтому критерий остановки остаётся верным
    независимо от того, чинит кто-то эту находку или нет — этот скрипт её
    не чинит (см. docstring модуля).

    В множестве лежит `task.id.int` — то же самое значение UUID, только
    Python-числом, а не объектом `uuid.UUID`. Это ВЗАИМНО ОДНОЗНАЧНОЕ
    представление (`uuid.UUID(int=x).int == x` для любого UUID), а не хеш и
    не усечение: два разных `task.id` дают два разных числа, один и тот же —
    одно и то же, так что критерий остановки «сколько РАЗЛИЧНЫХ задач
    выдано» остаётся ровно тем же с точностью до последнего бита. Выигрыш —
    только в постоянном множителе и только по памяти: замерено на 300 000
    элементов, 135.9 Б на элемент у `set[uuid.UUID]` против 71.9 Б у
    `set[int]`, то есть в 1.89 раза. Множество при этом ОСТАЁТСЯ
    пропорциональным `target` — иначе и быть не может, оно и есть критерий
    остановки, — и заменять его счётчиком нельзя: абзац выше объясняет,
    почему счётчик вернул бы ровно тот баг, ради которого множество заведено.

    Задержка `claim()` записывается в `claim_latency_clean` ИЛИ
    `claim_latency_retried` — НЕ в обе и не в третью общую (см.
    докстринг `RunResult` про то, почему смешивать их некорректно).
    Различение — по тому, вырос ли `result.claim_deadlocks` за время ЭТОГО
    конкретного вызова `_retry_on_deadlock`, а не по признаку внутри самого
    вызова: `_retry_on_deadlock` не возвращает историю попыток, поэтому
    сравнение счётчика до/после — самый прямой способ узнать, потребовался
    ли повтор, не меняя сигнатуру этой функции ради одного вызывающего."""
    lease = timedelta(seconds=settings.task_lease_s)
    kinds = [TaskKind.FETCH_PAGE]

    def _count_claim_deadlock() -> None:
        result.claim_deadlocks += 1

    def _count_complete_deadlock() -> None:
        result.complete_deadlocks += 1

    while len(claimed_ids) < target:
        async with sessionmaker() as session:
            queue = PostgresTaskQueue(session, settings)

            async def _do_claim(q: PostgresTaskQueue = queue) -> list[ClaimedTask]:
                # `claim()` возвращает `ClaimResult` (задача 1 этапа 1, Р1):
                # прогон меряет пропускную способность выдачи, поэтому берёт
                # из него список задач и не спрашивает `next_ready_at` —
                # холостой цикл здесь и так закрыт `_EMPTY_CLAIM_BACKOFF_S`.
                claimed_inner = await q.claim(worker_id, kinds, limit=batch, lease=lease)
                await session.commit()
                return claimed_inner.tasks

            deadlocks_before_this_call = result.claim_deadlocks
            t0 = time.perf_counter()
            claimed = await _retry_on_deadlock(session, _do_claim, _count_claim_deadlock)
            t1 = time.perf_counter()
            if result.claim_deadlocks > deadlocks_before_this_call:
                result.claim_latency_retried.add(t1 - t0)
            else:
                result.claim_latency_clean.add(t1 - t0)

            if not claimed:
                await asyncio.sleep(_EMPTY_CLAIM_BACKOFF_S)
                continue

            for claimed_task in claimed:

                async def _do_complete(
                    q: PostgresTaskQueue = queue, task_id: uuid.UUID = claimed_task.id
                ) -> None:
                    # `complete()` сверяет владельца задачи (задача 2 этапа 1,
                    # Р2) и возвращает `False`, если задача уже не наша.
                    # Прогон меряет пропускную способность, а не поведение
                    # очереди при перехвате: воркеры здесь захватывают задачи
                    # под честную аренду и падений не симулируют, так что
                    # `False` означал бы поломку самой очереди, а не сценарий.
                    if not await q.complete(task_id, worker_id):
                        raise AssertionError(
                            f"complete() отказался закрыть задачу {task_id}: "
                            f"воркер {worker_id} перестал быть её владельцем"
                        )
                    await session.commit()

                tc0 = time.perf_counter()
                await _retry_on_deadlock(session, _do_complete, _count_complete_deadlock)
                tc1 = time.perf_counter()
                result.complete_latency.add(tc1 - tc0)
                result.completed_total += 1

            result.claimed_returned_total += len(claimed)
            claimed_ids.update(c.id.int for c in claimed)
            last_progress_at[0] = time.monotonic()


async def _idle_watchdog(claimed_ids: set[int], target: int, last_progress_at: list[float]) -> None:
    """Прерывает прогон, если счётчик не двигался дольше `_IDLE_ABORT_S`.

    Отличает настоящую проблему (например, задач засеялось меньше, чем
    указано, из-за расхождения в арифметике) от «очередь просто глубокая
    и медленно вычерпывается» — второе не бывает тихим зависанием без
    прогресса, только медленным прогрессом."""
    while len(claimed_ids) < target:
        await asyncio.sleep(1.0)
        if time.monotonic() - last_progress_at[0] > _IDLE_ABORT_S:
            raise LoadTestAborted(
                f"прогресс не менялся {_IDLE_ABORT_S:.0f}с "
                f"({len(claimed_ids)}/{target} различных задач захвачено). "
                "Похоже, засеяно меньше задач, чем указано в --tasks, либо "
                "все хосты чем-то заблокированы."
            )


async def run_load(
    sessionmaker: Sessionmaker,
    settings: Settings,
    target: int,
    workers: int,
    batch: int,
) -> RunResult:
    """Поднимает `workers` конкурентных `asyncio`-воркеров над ОДНИМ пулом
    соединений и даёт им забрать `target` РАЗЛИЧНЫХ задач (не обязательно
    равно числу засеянных строк — см. `--drain` в `parse_args`: на большой
    глубине полное вычерпывание непрактично по времени, а для измерения
    задержки достаточно образца, взятого, пока глубина ещё велика)."""
    result = RunResult(
        claimed_returned_total=0, claimed_distinct_total=0, completed_total=0, elapsed_s=0.0
    )
    # Целыми числами, а не объектами `uuid.UUID` — представление
    # взаимно однозначное, критерий остановки от этого не меняется ни на бит,
    # а памяти на элемент уходит в 1.89 раза меньше (см. докстринг `_worker`).
    claimed_ids: set[int] = set()
    now = time.monotonic()
    last_progress_at = [now]

    start = time.perf_counter()
    worker_tasks = [
        asyncio.create_task(
            _worker(
                f"loadtest-worker-{i}",
                sessionmaker,
                settings,
                batch,
                target,
                claimed_ids,
                last_progress_at,
                result,
            )
        )
        for i in range(workers)
    ]
    watchdog = asyncio.create_task(_idle_watchdog(claimed_ids, target, last_progress_at))
    try:
        done, _pending = await asyncio.wait(
            [*worker_tasks, watchdog], return_when=asyncio.FIRST_EXCEPTION
        )
        for t in done:
            t.result()  # выбросит исключение воркера/сторожа, если оно было
    finally:
        for t in worker_tasks:
            if not t.done():
                t.cancel()
        if not watchdog.done():
            watchdog.cancel()
        await asyncio.gather(*worker_tasks, watchdog, return_exceptions=True)
    elapsed = time.perf_counter() - start

    result.claimed_distinct_total = len(claimed_ids)
    # `completed_total` здесь больше не пересчитывается: воркеры ведут его
    # собственным целым счётчиком по факту каждого `complete()` (см.
    # докстринг `RunResult`), а не выводят из длины накопителя измерений.
    result.elapsed_s = elapsed
    return result


# --- Статистика и печать ---


def _ms(seconds: float) -> float:
    return seconds * 1000.0


def _latency_rows(prefix: str, latency: LatencyHistogram) -> list[tuple[str, str]]:
    """Четыре строки таблицы (p50/p95/p99/максимум) для одного распределения
    задержки, в миллисекундах. Вынесено в функцию, потому что `claim()`
    печатается ТРЕМЯ такими распределениями (чистое, с повтором, общее —
    см. `RunResult`), а `complete()` одним — дублировать формулу три раза
    подряд было бы источником рассинхронизации при правке.

    Первые три строки — оценки из корзин (±0.499% в худшем случае, см.
    `_LATENCY_BUCKET_EPS`), четвёртая — точный running-max по сырым
    значениям, а не самая старшая занятая корзина."""
    return [
        (f"{prefix}_p50_ms", f"{_ms(latency.percentile(0.50)):.3f}"),
        (f"{prefix}_p95_ms", f"{_ms(latency.percentile(0.95)):.3f}"),
        (f"{prefix}_p99_ms", f"{_ms(latency.percentile(0.99)):.3f}"),
        (f"{prefix}_max_ms", f"{_ms(latency.max_s):.3f}"),
    ]


def format_table(args: LoadTestArgs, run: RunResult) -> str:
    """Печатает детерминированную таблицу: без меток времени — только
    параметры прогона и измеренные величины, чтобы два прогона можно было
    построчно сравнить (`diff`).

    Задержка `claim()` печатается ТРЕМЯ распределениями, не одним (код-ревью
    отчёта задачи, «Finding 1»): `claim_clean_*` — вызовы, успешные с первой
    попытки, без единой взаимной блокировки на пути; `claim_retried_*` —
    вызовы, которым потребовался хотя бы один откат по `SQLSTATE 40P01`
    (таймер включает всю работу повтора — см. докстринг `RunResult`);
    `claim_all_*` — то же самое, что было в первой версии отчёта этой
    задачи, оставлено для прямой сравнимости с уже опубликованными числами,
    но НЕ то распределение, на которое стоит ссылаться как на стоимость
    `DISTINCT ON (host)` — она видна в `claim_clean_*`.

    Набор строк и их порядок — часть формата отчёта, по которому прогоны
    сравнивают между собой; переход на гистограммы (см. `LatencyHistogram`)
    их не тронул, изменился только способ вычисления трёх перцентилей в
    каждом распределении из четырёх строк. Побитовой сравнимости с числами,
    опубликованными до перехода, у перцентилей больше нет — они теперь
    оценки с границей ±0.499%; строки-счётчики и `*_max_ms` остались
    точными."""
    claimed_per_s = run.claimed_distinct_total / run.elapsed_s if run.elapsed_s > 0 else math.nan
    duplicate_claims = run.claimed_returned_total - run.claimed_distinct_total
    drain_target = args.drain if args.drain is not None else args.tasks
    claim_all = run.claim_latency_clean.merged_with(run.claim_latency_retried)
    rows: list[tuple[str, str]] = [
        ("tasks", str(args.tasks)),
        ("drain_target", str(drain_target)),
        ("workers", str(args.workers)),
        ("batch", str(args.batch)),
        ("hosts", str(args.hosts)),
        ("elapsed_s", f"{run.elapsed_s:.3f}"),
        ("claimed_distinct_total", str(run.claimed_distinct_total)),
        ("claimed_returned_total", str(run.claimed_returned_total)),
        ("duplicate_claims", str(duplicate_claims)),
        ("completed_total", str(run.completed_total)),
        # `count` гистограммы — точный целый счётчик наблюдений (см. её
        # докстринг), а не оценка по корзинам: это подсчёт вызовов, и
        # приблизительным он быть не вправе.
        ("claim_calls_total", str(claim_all.count)),
        ("claim_calls_clean", str(run.claim_latency_clean.count)),
        ("claim_calls_retried", str(run.claim_latency_retried.count)),
        ("claim_deadlocks", str(run.claim_deadlocks)),
        ("complete_deadlocks", str(run.complete_deadlocks)),
        ("claimed_per_s", f"{claimed_per_s:.2f}"),
        *_latency_rows("claim_clean", run.claim_latency_clean),
        *_latency_rows("claim_retried", run.claim_latency_retried),
        *_latency_rows("claim_all", claim_all),
        ("complete_p50_ms", f"{_ms(run.complete_latency.percentile(0.50)):.3f}"),
        ("complete_p95_ms", f"{_ms(run.complete_latency.percentile(0.95)):.3f}"),
        ("complete_p99_ms", f"{_ms(run.complete_latency.percentile(0.99)):.3f}"),
        ("complete_max_ms", f"{_ms(run.complete_latency.max_s):.3f}"),
    ]
    width = max(len(name) for name, _ in rows)
    lines = [f"{name.ljust(width)}  {value}" for name, value in rows]
    return "\n".join(lines)


async def db_status_counts(sessionmaker: Sessionmaker, source_id: uuid.UUID) -> dict[str, int]:
    """Достаёт РЕАЛЬНОЕ распределение `task.status` из базы после прогона —
    контрольная сумма, независимая от подсчётов внутри Python-процесса.
    Нужна ровно потому, что подсчёт внутри воркеров (`claimed_ids`,
    `result.*_total`) сам оказался под вопросом при подготовке этой задачи
    (см. отчёт): показания самого скрипта стоит сверять с тем, что
    действительно лежит в таблице, а не доверять им на слово."""
    async with sessionmaker() as session:
        result = await session.execute(
            sa.text("SELECT status, count(*) FROM task WHERE source_id = :sid GROUP BY status"),
            {"sid": source_id},
        )
        return {str(status): int(count) for status, count in result.fetchall()}


async def _async_main(args: LoadTestArgs) -> None:
    _require_load_database(args.database_url)
    settings = get_settings()

    # Пул соединений намеренно шире, чем --workers: дефолтный пул
    # SQLAlchemy/asyncpg (5 + 10 overflow = 15 соединений) на 16 воркерах
    # по умолчанию сам стал бы узким местом — время ожидания свободного
    # соединения подмешалось бы в измеренную задержку claim()/complete(),
    # выдавая конкуренцию за пул за деградацию самой очереди.
    engine: AsyncEngine = create_async_engine(
        args.database_url,
        pool_size=max(args.workers * 2, 5),
        max_overflow=max(args.workers * 2, 10),
    )
    sessionmaker = make_sessionmaker(engine)

    seeded: SeedResult | None = None
    try:
        seeded = await seed_hosts_and_tasks(sessionmaker, args.tasks, args.hosts)
        plan = await explain_claim(sessionmaker, settings, args.batch)

        print("=== EXPLAIN (ANALYZE, BUFFERS) claim() ===")
        print(plan)
        print()

        if not args.explain_only:
            drain_target = args.drain if args.drain is not None else args.tasks
            run = await run_load(sessionmaker, settings, drain_target, args.workers, args.batch)
            print("=== Результаты прогона ===")
            print(format_table(args, run))
            db_counts = await db_status_counts(sessionmaker, seeded.source_id)
            print()
            print("=== Контрольная сумма по базе (после прогона, до уборки) ===")
            for status in sorted(db_counts):
                print(f"db_status_{status}".ljust(24) + f"  {db_counts[status]}")
    finally:
        # seeded может остаться None, если сам посев не доехал до конца
        # (например, упал на вставке task) — тогда убирать нечего.
        if seeded is not None and not args.keep:
            await cleanup(sessionmaker, seeded.source_id)
        await engine.dispose()


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    try:
        asyncio.run(_async_main(args))
    except LoadTestAborted as exc:
        print(f"отказ: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
