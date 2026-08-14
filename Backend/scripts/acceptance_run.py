"""Приёмочный прогон этапа 1: один обход достижимого подмножества и снятие
метрики Р9 по его журналу.

ЧТО ЭТОТ СКРИПТ ЕСТЬ И ЧЕМ ОН НЕ ЯВЛЯЕТСЯ. Это не «ещё один запуск воркера».
Воркер (`python -m orion_aggregator.worker`) крутится до сигнала и обходит
реестр по расписанию; приёмочный прогон делает РОВНО ОДИН обход РОВНО тех
источников, что лежат в снимке подмножества с пометкой «достижим», и
останавливается сам, когда очередь опустела. Разница не в удобстве: второй
круг по тем же лентам дал бы повторные опросы точек входа и ни одной новой
страницы — знаменатель метрики вырос бы, числитель нет.

ПОЧЕМУ ПЛАНИРОВЩИК ОБХОДА ВЫКЛЮЧЕН (`scheduler=None` у обслуживания). После
импорта у всех 72 машинных источников `next_crawl_at` равен моменту импорта,
то есть просрочены все. Первый же такт обслуживания с живым планировщиком
поставил бы задачу обхода каждому из них — включая двенадцать НЕДОСТИЖИМЫХ,
которых замер отверг. Это дало бы двенадцать заведомо ненужных обращений к
чужим сайтам (в том числе к восьми, чей `robots.txt` нас туда не пускает) и
строки в журнале, которых в приёмочном прогоне быть не должно. Обслуживание
допускает `scheduler=None` по своему протоколу, и здесь это не заглушка, а
предмет: задачи ставит сам прогон, поимённо по членам снимка.

ОСТАЛЬНОЕ ОБСЛУЖИВАНИЕ ОСТАЁТСЯ ЖИВЫМ. Партиции журнала решений обязаны
существовать до первого решения, иначе конвейер встанет на первой же вставке;
сторож аренды обязан возвращать зависшие задачи. Выключен ровно один шаг из
четырёх.

ПОЧЕМУ КРИТЕРИЙ ОСТАНОВКИ ИМЕННО ТАКОЙ. `claimed == 0` сам по себе означает и
«очередь пуста», и «все готовые задачи отсеяны воротами хоста»: при боевом
интервале 2000 мс цикл `while claimed` обработал бы одну задачу и объявил этап
сданным по одной странице. Поэтому останов — `claimed == 0` И
`next_ready_at is None`, выдержанные подряд `--quiet-rounds` раз. Задача,
ушедшая в повтор с растущей задержкой, держит `next_ready_at` в будущем, а не
в `None`, — прогон её ДОСИЖИВАЕТ. Это не педантизм: метрика Р9 считает
финальность по последнему решению адреса в окне, значит адрес, оставшийся в
повторе, засчитывается неудачей.

ПОЧЕМУ ОБОРВАННЫЙ ПРОГОН НЕ ПРИЁМОЧНЫЙ. По той же причине. Раньше обрыв по
потолку означал просто меньше строк; при счёте по адресам он означает
систематическое занижение — все недоделанные адреса становятся неудачами.
Поэтому при срабатывании любого потолка скрипт печатает «результат не
приёмочный» и выходит кодом 2, а числа не предъявляет вовсе.

СВЕЖЕСТЬ БАЗЫ ПРОВЕРЯЕТСЯ, А НЕ ПРЕДПОЛАГАЕТСЯ. §5 методики называет второй
проход по той же базе самым дорогим нарушением порядка: ворота стадии GATE
отсеивают уже разобранные адреса своим решением, в знаменатель Р9 не входящим,
и знаменатель второго прогона составили бы одни прошлые неудачи — «почти ноль
по исправному коду». Том `pgdata_acceptance` именованный и переживает прогон
намеренно, то есть база по умолчанию НЕ свежая на втором запуске. Поэтому
перед постановкой задач прогон спрашивает базу о решениях и публикациях и при
непустом ответе отказывается работать (`--allow-dirty-database` продолжает, но
не молча).

ПОТОЛКИ — ТРИ, И КАЖДЫЙ ЗАКАНЧИВАЕТ ПРОГОН, А НЕ ЗАМЕДЛЯЕТ ЕГО. Время
(`--max-duration`), число кругов (`--max-rounds`) и рост памяти
(`--rss-growth-mb` / `--max-rss-mb`). Потолок времени продублирован сигналом
`SIGALRM`: проверка между кругами не спасает от круга, повисшего внутри, а
правило ветки — «вечный цикл падает, а не вешает прогон».
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import datetime as dt
import itertools
import json
import logging
import os
import re
import signal
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from import_reachable_subset import (
    SubsetImportError,
    print_carrier_verification,
    verify_carriers,
)
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.fetching.robots import RobotsGate
from orion_aggregator.journal import ConfigSnapshotRegistry, PipelineStage
from orion_aggregator.maintenance import Maintenance
from orion_aggregator.metrics import (
    DownloadSuccessRate,
    SourceDownloadRate,
    SourceGenericShare,
    UnknownSubsetError,
    download_success_rate,
    download_success_rate_by_source,
    generic_outcome_counts,
    generic_outcome_share_by_source,
    refetch_ratio,
)
from orion_aggregator.models.reachable_subset import ReachableSubset, ReachableSubsetMember
from orion_aggregator.models.source import Source
from orion_aggregator.pipeline import Pipeline, RoundResult
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskQueue
from orion_aggregator.storage.filesystem import FilesystemBlobStore
from orion_aggregator.worker import LeaseKeeper, make_worker_id, sleep_for

logger = logging.getLogger("acceptance_run")

EXIT_OK = 0
"""Прогон сошёлся сам, порог по доле успешных скачиваний взят."""
EXIT_SETUP_FAILED = 1
"""Прогон НЕ НАЧИНАЛСЯ и база осталась свежей: сверка носителей не сошлась,
подмножество пусто, база несвежая (§5 методики). Ключевое здесь — вторая
половина: код 1 говорит вызывающему, что базу можно переиспользовать."""
EXIT_NOT_ACCEPTANCE = 2
"""Обход СОСТОЯЛСЯ, но числа предъявлять нельзя: сработал потолок либо метка
подмножества исчезла между сверкой и снятием метрики. Числа были бы занижены,
а база больше не свежая — повтор только на новой."""
EXIT_THRESHOLD_MISSED = 3
"""Прогон сошёлся, отчёт полон, порог НЕ взят. Это факт, а не сбой, — но и не
успех, и молчаливым нулём выхода он притворяться не должен."""

DOWNLOAD_SUCCESS_THRESHOLD = 0.9
"""То же значение, что публикует `api/app.py`. Скопировано, а не импортировано:
там оно приватная константа модуля HTTP-выдачи. Расхождение сторожит
`tests/bootstrap/test_acceptance_run.py`."""

GENERIC_OUTCOME_SHARE_THRESHOLD = 0.01
"""Порог доли обобщённых исходов — вторая копия по тем же правилам, что и
порог выше, и заведена она сплошной сверкой этапа 1: до неё это число стояло в
строке отчёта ЛИТЕРАЛОМ, в двадцати строках от комментария, объясняющего,
почему литералу здесь не место. Проверено мутацией: правка литерала на «≤ 0,05»
не роняла ни одного теста из 72, то есть отчёт заказчику мог назвать чужой
порог рядом с верным числом. Расхождение с `api/app.py` сторожит
`tests/bootstrap/test_acceptance_run.py`."""

_DURATION_RE = re.compile(r"^(?P<value>\d+(?:\.\d+)?)(?P<unit>[smhd]?)$")
_DURATION_UNITS = {"": 1.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def parse_duration(text: str) -> float:
    """`4h`, `90m`, `3600s`, `3600` — в секунды.

    Формат разбирается своим кодом, а не `int(...)`, потому что потолок
    задаётся в брифе как `4h`, и молча прочитанное «четыре секунды» выглядело
    бы обычным быстрым прогоном.
    """
    matched = _DURATION_RE.match(text.strip())
    if matched is None:
        raise argparse.ArgumentTypeError(
            f"длительность {text!r} не разбирается: ожидается число с суффиксом s/m/h/d"
        )
    seconds = float(matched["value"]) * _DURATION_UNITS[matched["unit"]]
    if seconds <= 0:
        raise argparse.ArgumentTypeError("длительность должна быть положительной")
    return seconds


def read_rss_bytes() -> int | None:
    """Текущий размер резидентной памяти процесса, байты. `None` — измерить
    нечем.

    Читается `/proc/self/statm` (Linux, то есть контейнер, где прогон и идёт).
    `resource.getrusage` здесь не годится подменой: он отдаёт ПИКОВОЕ значение,
    которое никогда не убывает, — по нему «рост без плато» неотличим от
    «выросли один раз и стоим».
    """
    try:
        fields = Path("/proc/self/statm").read_text(encoding="ascii").split()
    except OSError:
        return None
    if len(fields) < 2:
        return None
    try:
        pages = int(fields[1])
    except ValueError:
        return None
    return pages * os.sysconf("SC_PAGE_SIZE")


CGROUP_LIMIT_PATHS = (
    Path("/sys/fs/cgroup/memory.max"),
    Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
)
"""Где лежит действующий лимит памяти: cgroup v2, затем v1. Порядок значим —
в системе с обоими интерфейсами действует v2."""


def container_memory_limit_bytes(paths: Sequence[Path] | None = None) -> int | None:
    """Лимит памяти, ФАКТИЧЕСКИ наложенный на контейнер (cgroup v2, затем v1).

    Прогон обязан печатать лимит, под которым шёл, а не тот, что написан в
    `docker-compose.yml`: написанный и действующий лимит различаются только
    проверкой, и отчёт о прогоне — последнее место, где эту разницу ещё можно
    заметить.

    `paths` — не настройка, а ШОВ ДЛЯ ПРОВЕРКИ. Разбор здесь нетривиален
    (`max` словом, огромное число вместо слова у v1, отсутствие файлов вне
    Linux), а вся функция существует ради ОДНОЙ строки отчёта; проверить её
    можно только подсунув ей файлы, и без этого параметра «НЕ НАЛОЖЕН» под
    действующим лимитом ничем не отличалось бы от правды. Прод-путь параметр
    не передаёт и работает по умолчанию.

    Умолчание разрешается ВНУТРИ, а не в сигнатуре: значение умолчания
    вычисляется один раз при определении функции, и `CGROUP_LIMIT_PATHS`,
    подставленный туда, был бы копией, которую уже ничем не подменить — то
    есть сами пути (единственное, что отличает эту функцию от разбора строки)
    остались бы вне проверки.
    """
    for path in CGROUP_LIMIT_PATHS if paths is None else paths:
        try:
            raw = path.read_text(encoding="ascii").strip()
        except OSError:
            continue
        if raw == "max":
            return None
        try:
            value = int(raw)
        except ValueError:
            continue
        # cgroup v1 без лимита отдаёт заведомо огромное число, а не слово.
        return None if value > (1 << 62) else value
    return None


class MemoryWatchdog:
    """Сторож памяти: замер раз в `interval_s`, печать каждого замера и
    остановка прогона при росте без плато.

    ДВА ПРАВИЛА, А НЕ ОДНО. Потолок (`max_rss_bytes`) ловит быстрый выброс;
    правило роста ловит медленную течь, которая до потолка контейнера дойдёт
    через час и убьёт процесс без единой строки в логе. Течь объявляется, когда
    подряд идут `growth_samples` СТРОГО возрастающих замеров и суммарный прирост
    по ним не меньше `growth_limit_bytes`: одиночный скачок при разборе большой
    ленты — это не течь, а работа.

    Сторож не заменяет `mem_limit` контейнера и не притворяется им. Контейнер
    убивает; сторож объясняет, за что.
    """

    def __init__(
        self,
        *,
        interval_s: float,
        max_rss_bytes: int | None,
        growth_limit_bytes: int,
        growth_samples: int,
        stop: asyncio.Event,
    ) -> None:
        self._interval_s = interval_s
        self._max_rss_bytes = max_rss_bytes
        self._growth_limit_bytes = growth_limit_bytes
        self._growth_samples = growth_samples
        self._stop = stop
        self.samples: list[tuple[float, int]] = []
        self.tripped_reason: str | None = None
        self.available = read_rss_bytes() is not None

    async def watch(self) -> None:
        started = time.monotonic()
        while not self._stop.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self._interval_s)
            if self._stop.is_set():
                return
            rss = read_rss_bytes()
            if rss is None:
                return
            elapsed = time.monotonic() - started
            self.samples.append((elapsed, rss))
            logger.info("RSS %6.1f МиБ на %5.0f с прогона", rss / 1048576, elapsed)
            reason = self._violation(rss)
            if reason is not None:
                self.tripped_reason = reason
                logger.error("сторож памяти: %s", reason)
                self._stop.set()
                return

    def _violation(self, rss: int) -> str | None:
        if self._max_rss_bytes is not None and rss > self._max_rss_bytes:
            return (
                f"RSS {rss / 1048576:.0f} МиБ превысил потолок "
                f"{self._max_rss_bytes / 1048576:.0f} МиБ"
            )
        window = [value for _, value in self.samples[-self._growth_samples :]]
        if len(window) < self._growth_samples:
            return None
        if any(later <= earlier for earlier, later in itertools.pairwise(window)):
            return None
        growth = window[-1] - window[0]
        if growth < self._growth_limit_bytes:
            return None
        return (
            f"рост RSS без плато: {self._growth_samples} замеров подряд вверх, "
            f"+{growth / 1048576:.0f} МиБ за {self._growth_samples * self._interval_s:.0f} с"
        )


@dataclass(frozen=True, slots=True)
class DrainResult:
    """Итог обхода: сколько кругов, что взято, и ЧЕМ он закончился."""

    rounds: int
    claimed: int
    settled: int
    quiet_rounds: int
    converged: bool
    ceiling: str | None
    """Название сработавшего потолка или `None`. Непустое значение делает
    прогон неприёмочным целиком — см. докстринг модуля."""


@dataclass(slots=True)
class RunOutcome:
    """Всё, что прогон намерил, в одном месте — чтобы печать отчёта не лазила
    в базу и не могла напечатать не то, что посчитала."""

    label: str
    started_at: dt.datetime
    finished_at: dt.datetime
    since: dt.datetime | None
    until: dt.datetime | None
    drain: DrainResult
    decisions_by_stage: dict[str, int] = field(default_factory=dict)
    fetch_outcomes: dict[str, int] = field(default_factory=dict)
    rate: DownloadSuccessRate | None = None
    by_source: list[SourceDownloadRate] = field(default_factory=list)
    generic_share: float | None = None
    generic_counts: tuple[int, int] = (0, 0)
    generic_by_source: list[SourceGenericShare] = field(default_factory=list)
    """Обобщённые исходы В РАЗБИВКЕ ПО ИСТОЧНИКАМ. Шаг 6 методики отвечает
    именно ею на вопрос «чья это поломка»: размазано ровным слоем — наш
    загрузчик, сосредоточено в двух-трёх источниках — эти сайты. Строка с
    `source_id=None` (решения без источника) законна и не выбрасывается: сумма
    разбивки обязана сходиться с общей цифрой."""
    refetch: float | None = None
    memory_limit_bytes: int | None = None
    rss_samples: list[tuple[float, int]] = field(default_factory=list)
    memory_watchdog_available: bool = True
    """Умел ли прогон вообще мерить RSS. Отдельно от пустого списка
    замеров: пустой список означает и «мерить нечем», и «прогон короче
    периода замера», а это два разных сообщения читателю отчёта — во
    втором случае защита работала."""


async def reachable_sources(session: AsyncSession, label: str) -> list[Source]:
    """Достижимые члены снимка, как строки реестра, в порядке эндпоинта снимка.

    Порядок тот же, что у `ReachableSubsetRepository.members`, и это не вкус:
    задачи ставятся в этом порядке, и два прогона по одному снимку обязаны
    ставить их одинаково — иначе сравнивать прогоны между собой (шаг 6
    методики) пришлось бы с оговоркой про порядок.
    """
    found = await session.execute(
        sa.select(Source)
        .join(ReachableSubsetMember, ReachableSubsetMember.source_id == Source.id)
        .join(ReachableSubset, ReachableSubset.id == ReachableSubsetMember.subset_id)
        .where(ReachableSubset.label == label)
        .where(ReachableSubsetMember.reachable.is_(True))
        .order_by(Source.name, Source.id)
    )
    return list(found.scalars().all())


async def database_now(session: AsyncSession) -> dt.datetime:
    """Часы БАЗЫ, а не процесса. Метки решений ставит база (`clock_timestamp()`
    в `server_default`), и граница «решения этого прогона» обязана быть взята
    теми же часами: рассинхронизация процесса с базой в полсекунды иначе
    вырезала бы из окна первые решения или втягивала чужие."""
    moment = (await session.execute(sa.select(sa.func.clock_timestamp()))).scalar_one()
    assert isinstance(moment, dt.datetime)
    return moment


async def decision_bounds(
    session: AsyncSession, *, not_before: dt.datetime
) -> tuple[dt.datetime, dt.datetime] | None:
    """Первое и последнее решение прогона. `None` — решений не было вовсе.

    Окно метрики выводится ИЗ ДАННЫХ, а не с настенных часов: при счёте по
    адресам граница перестала быть безобидной — `until`, отрезавший последний
    успех адреса, превращает этот адрес в неудачу.
    """
    row = (
        (
            await session.execute(
                sa.text(
                    "SELECT min(decided_at) AS first, max(decided_at) AS last "
                    "FROM decision WHERE decided_at >= :not_before"
                ),
                {"not_before": not_before},
            )
        )
        .mappings()
        .one()
    )
    first, last = row["first"], row["last"]
    if first is None or last is None:
        return None
    assert isinstance(first, dt.datetime) and isinstance(last, dt.datetime)
    return first, last


async def decisions_by_stage(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime
) -> dict[str, int]:
    rows = await session.execute(
        sa.text(
            "SELECT stage, count(*) AS n FROM decision "
            "WHERE decided_at >= :since AND decided_at < :until GROUP BY stage ORDER BY stage"
        ),
        {"since": since, "until": until},
    )
    return {str(row["stage"]): int(row["n"]) for row in rows.mappings()}


async def fetch_stage_outcomes(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime
) -> dict[str, int]:
    """Разбивка исходов СТАДИИ ЗАГРУЗКИ.

    Считается здесь, а не берётся у `metrics.outcome_breakdown`: та функция
    намеренно не фильтрует по стадии (её предмет — весь журнал), а отчёт о
    приёмке спрашивает именно про загрузку. Менять метрику ради отчёта нельзя —
    задача 11 закрыта, и её числа не должны меняться от того, кто их читает.
    """
    rows = await session.execute(
        sa.text(
            "SELECT outcome, count(*) AS n FROM decision "
            "WHERE decided_at >= :since AND decided_at < :until AND stage = :stage "
            "GROUP BY outcome ORDER BY n DESC, outcome"
        ),
        {"since": since, "until": until, "stage": PipelineStage.FETCH.value},
    )
    return {str(row["outcome"]): int(row["n"]) for row in rows.mappings()}


async def previous_run_traces(session: AsyncSession) -> dict[str, int]:
    """Следы прошлых прогонов в базе: решения журнала и публикации.

    Спрашивается ИМЕННО ЭТО, а не «есть ли задачи» или «есть ли источники»:
    реестр и снимок подмножества в базе к началу прогона обязаны быть (их
    кладут шаги 1 и 2 методики), а вот решение и публикация появляются только
    от прогона — своего или чужого. Публикация спрашивается наравне с решением
    потому, что именно она отсеивает адрес на воротах стадии GATE второго
    прохода (§5 методики): база, из которой журнал вычистили, а полку оставили,
    испортит число ровно так же.
    """
    row = (
        (
            await session.execute(
                sa.text(
                    "SELECT (SELECT count(*) FROM decision) AS decisions, "
                    "(SELECT count(*) FROM publication) AS publications"
                )
            )
        )
        .mappings()
        .one()
    )
    return {"решений": int(row["decisions"]), "публикаций": int(row["publications"])}


async def drain_queue(
    *,
    pipeline: Pipeline,
    maintenance: Maintenance,
    worker_id: str,
    settings: Settings,
    stop: asyncio.Event,
    deadline_monotonic: float,
    max_rounds: int | None,
    quiet_rounds_required: int,
) -> DrainResult:
    """Крутит круги конвейера, пока очередь не опустеет ОКОНЧАТЕЛЬНО.

    «Окончательно» — это `claimed == 0` и `next_ready_at is None`, выдержанные
    `quiet_rounds_required` кругов подряд. Первое условие без второго
    останавливает прогон на первом же интервале вежливости; второе без первого
    не бывает.

    Одиночного тихого круга мало: `next_ready_at` берётся В КОНЦЕ круга, и
    между двумя кругами задача может вернуться в очередь по действию сторожа
    аренды. Три круга подряд — три независимых подтверждения, разнесённых
    сном воркера.
    """
    rounds = claimed = settled = quiet = 0
    while True:
        if stop.is_set():
            return DrainResult(rounds, claimed, settled, quiet, False, "память")
        if time.monotonic() >= deadline_monotonic:
            return DrainResult(rounds, claimed, settled, quiet, False, "время")
        if max_rounds is not None and rounds >= max_rounds:
            return DrainResult(rounds, claimed, settled, quiet, False, "круги")

        await maintenance.run_due()
        result: RoundResult = await pipeline.run_once(worker_id)
        rounds += 1
        claimed += result.claimed
        settled += result.settled

        if result.claimed == 0 and result.next_ready_at is None:
            quiet += 1
            if quiet >= quiet_rounds_required:
                return DrainResult(rounds, claimed, settled, quiet, True, None)
        else:
            quiet = 0

        delay = sleep_for(result, dt.datetime.now(UTC), settings)
        remaining = deadline_monotonic - time.monotonic()
        if remaining <= 0:
            return DrainResult(rounds, claimed, settled, quiet, False, "время")
        if delay > 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=min(delay, remaining))


TIME_BOMB_GRACE_S = 300.0
"""Насколько жёсткий потолок отстаёт от мягкого.

Отсчёт бомбы идёт от СТАРТА ПРОЦЕССА, а мягкий потолок `--max-duration` — от
начала обхода: между ними лежат сверка носителей, чтение снимка и постановка
задач. Запас покрывает эту разницу с большим избытком (постановка шестидесяти
задач — доли секунды) и при этом не превращает бомбу в декорацию: пять минут
против четырёх часов — это 2% сверху, а не «когда-нибудь потом».
"""


def install_time_bomb(seconds: float) -> None:
    """Жёсткий потолок времени, не зависящий от цикла событий.

    Проверка между кругами не спасает от круга, повисшего ВНУТРИ, — а
    подвисший прогон хуже упавшего: он занимает машину и молчит. `SIGALRM`
    доходит до главного потока между байт-кодами, и обработчик выходит из
    процесса немедленно, не пытаясь ничего доубрать: доубирать в этот момент
    уже нечего, а попытка — это ещё один шанс повиснуть.
    """

    def detonate(_signum: int, _frame: object) -> None:
        sys.stderr.write(
            f"\nЖЁСТКИЙ ПОТОЛОК ВРЕМЕНИ ({seconds:.0f} с) СРАБОТАЛ: прогон убит сигналом.\n"
            "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ.\n"
        )
        sys.stderr.flush()
        os._exit(EXIT_NOT_ACCEPTANCE)

    signal.signal(signal.SIGALRM, detonate)
    signal.setitimer(signal.ITIMER_REAL, seconds)


def _percent(value: float | None) -> str:
    return "нет данных" if value is None else f"{value:.4f} ({value * 100:.2f}%)"


def format_report(outcome: RunOutcome) -> str:
    """Отчёт о прогоне. ТРИ ЧИСЛА, и ни одно из них не публикуется в одиночку.

    Доля успешных скачиваний идёт вместе с разбивкой по источникам, потому что
    знаменатель распределён крайне неровно (по замеру разведки один источник
    даёт около 40% страниц подмножества, два — больше половины): порог,
    посчитанный по такому знаменателю, измеряет в первую очередь два сайта.
    Попытки на страницу идут БЕЗ ВЕРДИКТА — порога у них нет. Покрытие
    подмножества идёт с разбивкой по четырём причинам молчания, потому что без
    него метрика УЛУЧШАЕТСЯ от падения хоста: измеренное A/B дало долю 0,4
    против 0,8 при знаменателе 10 против 5, и различает эти два состояния
    только покрытие.
    """
    lines: list[str] = []
    add = lines.append
    add("=" * 78)
    add("ПРИЁМОЧНЫЙ ПРОГОН ЭТАПА 1")
    add("=" * 78)
    add(f"Подмножество (метка):      {outcome.label}")
    add(f"Начат:                     {outcome.started_at.isoformat()}")
    add(f"Завершён:                  {outcome.finished_at.isoformat()}")
    duration = (outcome.finished_at - outcome.started_at).total_seconds()
    add(f"Длительность:              {duration:.1f} с ({duration / 60:.1f} мин)")
    limit = outcome.memory_limit_bytes
    add(
        "Лимит памяти контейнера:   "
        + (f"{limit / 1073741824:.2f} ГиБ (прочитан из cgroup)" if limit else "НЕ НАЛОЖЕН")
    )
    if outcome.rss_samples:
        peak = max(value for _, value in outcome.rss_samples)
        add(
            f"Пик RSS за прогон:         {peak / 1048576:.1f} МиБ ({len(outcome.rss_samples)} замеров)"
        )
    elif not outcome.memory_watchdog_available:
        # ОТСУТСТВИЕ СТОРОЖА НАЗЫВАЕТСЯ ВСЛУХ. `/proc/self/statm` есть только в
        # Linux; вне его сторож памяти молча ничего не делает, и в отчёте это
        # выглядит просто как пропавшая строка «Пик RSS» — то есть как мелочь
        # оформления, а не как выключённая защита. Строка ниже превращает
        # молчание в заявление.
        add("Сторож памяти:             НЕ РАБОТАЛ — RSS на этой системе не читается")
    else:
        add("Пик RSS за прогон:         замеров не набралось (прогон короче периода замера)")
    add("")
    add(
        f"Кругов: {outcome.drain.rounds}, взято задач: {outcome.drain.claimed}, "
        f"закрыто: {outcome.drain.settled}, тихих кругов подряд: {outcome.drain.quiet_rounds}"
    )
    if outcome.drain.ceiling is not None:
        add(f"СРАБОТАЛ ПОТОЛОК: {outcome.drain.ceiling}. РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ.")
        add("=" * 78)
        return "\n".join(lines)

    if outcome.since is None or outcome.until is None or outcome.rate is None:
        add("Решений в журнале нет: считать нечего.")
        add("=" * 78)
        return "\n".join(lines)

    add(f"Окно метрики (из данных):  [{outcome.since.isoformat()}, {outcome.until.isoformat()})")
    add("")
    add("Решений по стадиям:")
    for stage, count in sorted(outcome.decisions_by_stage.items()):
        add(f"    {stage:<10} {count}")
    add("")

    rate = outcome.rate
    add("-" * 78)
    # Порог в заголовке — ИЗ КОНСТАНТЫ, а не литералом. Литерал был бы третьей
    # копией одного числа (первая — здесь, вторая — в `api/app.py`), и её не
    # сторожил бы никто: вердикт строкой ниже считается по константе, так что
    # разъехавшийся заголовок печатал бы «порог ≥ 0,9 — взят: False» при
    # фактическом пороге 0,8, и читалось бы это как ошибка счёта.
    threshold_text = f"{DOWNLOAD_SUCCESS_THRESHOLD:.2f}".replace(".", ",")
    add(f"ЧИСЛО 1. ДОЛЯ УСПЕШНЫХ СКАЧИВАНИЙ (порог ≥ {threshold_text})")
    add("-" * 78)
    add(f"    download_success_rate = {_percent(rate.value)}")
    # «да»/«нет», а не `True`/`False`. Отчёт целиком переносится в документ
    # приёмки и читается заказчиком: питоновский литерал в русской строке
    # читается как след отладки, а строкой ниже стоят «страниц взято» и
    # «размер подмножества» — то есть вердикт обязан быть того же языка, что
    # и всё вокруг него.
    taken = rate.value is not None and rate.value >= DOWNLOAD_SUCCESS_THRESHOLD
    add(f"    порог взят:             {'да' if taken else 'нет'}")
    add(f"    страниц взято:          {rate.pages_taken}")
    add(f"    страниц с исходом:      {rate.pages_settled}")
    add(f"    размер подмножества:    {rate.subset_size} достижимых источников")
    add("")
    add("-" * 78)
    add("ЧИСЛО 2. ПОПЫТОК НА СТРАНИЦУ (порога нет, вердикт не выносится)")
    add("-" * 78)
    add(
        "    attempts_per_page     = "
        + ("нет данных" if rate.attempts_per_page is None else f"{rate.attempts_per_page:.4f}")
        + f"   (попыток всего: {rate.attempts})"
    )
    add("")
    add("-" * 78)
    add("ЧИСЛО 3. ПОКРЫТИЕ ПОДМНОЖЕСТВА")
    add("-" * 78)
    coverage = rate.coverage
    add(
        f"    ЗНАМЕНАТЕЛЬ СОСТАВЛЕН {coverage.sources_settled} ИСТОЧНИКАМИ "
        f"ИЗ {coverage.subset_size}"
    )
    add(f"    молчавших источников:   {coverage.sources_silent}, из них:")
    add(f"        запрещены robots.txt:      {coverage.robots_forbidden}")
    add(f"        недостижимы:               {coverage.unreachable}")
    add(f"        не обойдены вовсе:         {coverage.not_crawled}")
    add(f"        обойдены, но без страниц:  {coverage.crawled_without_pages}")
    add("")
    add("Почему это число обязано стоять рядом с долей: метрика УЛУЧШАЕТСЯ от")
    add("падения хоста — упавший источник не создаёт задач на загрузку и просто")
    add("уходит из знаменателя. Доля и покрытие вместе различают «мы всё скачали»")
    add("и «нам почти нечего было качать».")
    add("")

    add("-" * 78)
    add("РАЗБИВКА ПО ИСТОЧНИКАМ (общее число без неё не читается)")
    add("-" * 78)
    if not outcome.by_source:
        add("    ни один источник не дал ни одной пары «источник + адрес»")
    else:
        add(f"    {'источник':<38} {'взято':>7} {'исход':>7} {'доля':>7} {'вклад':>7}")
        for row in outcome.by_source:
            name = row.source_name if len(row.source_name) <= 38 else row.source_name[:35] + "..."
            add(
                f"    {name:<38} {row.pages_taken:>7} {row.pages_settled:>7} "
                f"{row.value:>7.3f} {row.share_of_denominator * 100:>6.1f}%"
            )
        top = outcome.by_source[0]
        add("")
        add(
            f"    Наибольший вклад в знаменатель: {top.source_name} — "
            f"{top.share_of_denominator * 100:.1f}%"
        )
        if len(outcome.by_source) > 1:
            two = sum(row.share_of_denominator for row in outcome.by_source[:2])
            add(f"    Два первых источника вместе:    {two * 100:.1f}% знаменателя")
    add("")

    add("-" * 78)
    add("СОПУТСТВУЮЩЕЕ")
    add("-" * 78)
    add("    Исходы стадии загрузки (FETCH):")
    if not outcome.fetch_outcomes:
        add("        решений стадии загрузки нет")
    for name, count in outcome.fetch_outcomes.items():
        add(f"        {name:<26} {count}")
    generic, total = outcome.generic_counts
    # Порог — ИЗ КОНСТАНТЫ по той же причине, что и порог первого числа:
    # литерал был бы третьей копией одного значения, и его не сторожил бы никто.
    generic_threshold_text = f"{GENERIC_OUTCOME_SHARE_THRESHOLD:.2f}".replace(".", ",")
    add(
        "    generic_outcome_share = "
        + ("нет данных" if outcome.generic_share is None else f"{outcome.generic_share:.4f}")
        + f"   ({generic} из {total}, порог ≤ {generic_threshold_text})"
    )
    # РАЗБИВКА СТОИТ ВПЛОТНУЮ К ОБЩЕЙ ЦИФРЕ, а не в отдельном разделе: одна
    # без другой не читается. Общая доля отвечает «сколько исходов мы не
    # смогли назвать», разбивка — «чья это поломка»: размазанное ровным слоем
    # значение указывает на наш загрузчик, сосредоточенное в двух-трёх
    # источниках — на эти сайты (шаг 6 методики). Сумма разбивки обязана
    # сходиться с числами строкой выше, поэтому строка «без источника»
    # печатается наравне с остальными, а не отбрасывается как безымянная.
    add("    generic_outcome_share по источникам (сумма сходится с цифрой выше):")
    if not outcome.generic_by_source:
        add("        решений групп «взять/извлечь не удалось» в окне нет")
    for share in outcome.generic_by_source:
        culprit = share.source_name if share.source_name is not None else "БЕЗ ИСТОЧНИКА"
        if len(culprit) > 30:
            culprit = culprit[:27] + "..."
        add(f"        {culprit:<30} {share.generic:>5} из {share.total:>5}   {share.share:.4f}")
    add(
        "    refetch_ratio         = "
        + ("нет данных" if outcome.refetch is None else f"{outcome.refetch:.4f}")
        + "   — НА ЭТАПЕ 1 НЕ ПРЕДЪЯВЛЯЕТСЯ (условные запросы судятся с этапа 3)"
    )
    add("=" * 78)
    return "\n".join(lines)


def report_as_json(outcome: RunOutcome) -> dict[str, Any]:
    """Тот же отчёт машинно-читаемо: сравнивать два прогона глазами по
    восьмидесяти строкам текста — это способ не заметить разницу.

    ПРАВИЛО «ОБОРВАННЫЙ ПРОГОН ЧИСЕЛ НЕ ПРЕДЪЯВЛЯЕТ» ДЕЙСТВУЕТ И ЗДЕСЬ, своим
    ветвлением, а не порядком вызовов у вызывающего. `main` сегодня считает
    метрику только при несработавшем потолке, то есть `rate` при обрыве и так
    `None`, — но это свойство ОДНОГО вызывающего, а не представления. Второй
    вызывающий (сравнение двух прогонов из шага 6 методики) получил бы JSON с
    числами по оборванному прогону, и они выглядели бы обычными.
    """
    rate = None if outcome.drain.ceiling is not None else outcome.rate
    payload: dict[str, Any] = {
        "subset": outcome.label,
        "started_at": outcome.started_at.isoformat(),
        "finished_at": outcome.finished_at.isoformat(),
        "duration_s": (outcome.finished_at - outcome.started_at).total_seconds(),
        "memory_limit_bytes": outcome.memory_limit_bytes,
        "rss_samples": [{"elapsed_s": e, "rss_bytes": v} for e, v in outcome.rss_samples],
        "memory_watchdog_available": outcome.memory_watchdog_available,
        "rounds": outcome.drain.rounds,
        "claimed": outcome.drain.claimed,
        "settled": outcome.drain.settled,
        # Число тихих кругов печатает текстовый отчёт, и машинному оно нужнее:
        # именно оно отвечает на вопрос «прогон досидел или у него кончились
        # круги», а сравнение двух прогонов делается по JSON.
        "quiet_rounds": outcome.drain.quiet_rounds,
        "converged": outcome.drain.converged,
        "ceiling": outcome.drain.ceiling,
        "window": {
            "since": outcome.since.isoformat() if outcome.since else None,
            "until": outcome.until.isoformat() if outcome.until else None,
        },
        "decisions_by_stage": outcome.decisions_by_stage,
        "fetch_outcomes": outcome.fetch_outcomes,
        "generic_outcome_share": outcome.generic_share,
        "generic_outcome_share_by_source": [
            {
                "source_id": None if row.source_id is None else str(row.source_id),
                "source_name": row.source_name,
                "generic": row.generic,
                "total": row.total,
                "share": row.share,
            }
            for row in outcome.generic_by_source
        ],
        "refetch_ratio": outcome.refetch,
    }
    if rate is not None:
        payload["download_success_rate"] = {
            "value": rate.value,
            "threshold": DOWNLOAD_SUCCESS_THRESHOLD,
            "pages_taken": rate.pages_taken,
            "pages_settled": rate.pages_settled,
            "attempts": rate.attempts,
            "attempts_per_page": rate.attempts_per_page,
            "subset_size": rate.subset_size,
            "coverage": {
                "subset_size": rate.coverage.subset_size,
                "sources_settled": rate.coverage.sources_settled,
                "sources_silent": rate.coverage.sources_silent,
                "robots_forbidden": rate.coverage.robots_forbidden,
                "unreachable": rate.coverage.unreachable,
                "not_crawled": rate.coverage.not_crawled,
                "crawled_without_pages": rate.coverage.crawled_without_pages,
            },
        }
        payload["by_source"] = [
            {
                "source_id": str(row.source_id),
                "source_name": row.source_name,
                "pages_taken": row.pages_taken,
                "pages_settled": row.pages_settled,
                "value": row.value,
                "attempts": row.attempts,
                "share_of_denominator": row.share_of_denominator,
            }
            for row in outcome.by_source
        ]
    return payload


def _config_snapshot_payload(settings: Settings) -> dict[str, Any]:
    """Слепок конфигурации приёмочного прогона.

    Отличается от воркерского ОДНИМ ключом (`run`), и намеренно: слепки
    дедуплицируются по содержимому, и решения приёмочного прогона обязаны быть
    отличимы от решений обычного воркера, шедшего с теми же настройками. Иначе
    на вопрос «какой конфигурацией получено это число» слепок отвечал бы
    «такой же, как у всего остального».
    """
    return {
        "run": "acceptance",
        "user_agent": settings.user_agent,
        "http_timeout_s": settings.http_timeout_s,
        "max_response_bytes": settings.max_response_bytes,
        "default_host_interval_ms": settings.default_host_interval_ms,
        "task_lease_s": settings.task_lease_s,
        "task_max_attempts": settings.task_max_attempts,
        "worker_batch_size": settings.worker_batch_size,
    }


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python scripts/acceptance_run.py",
        description=(
            "Приёмочный прогон этапа 1: один обход достижимого подмножества и метрика Р9. "
            "Идёт по базе, указанной ORION_DATABASE_URL, и требует СВЕЖЕЙ базы — "
            "спрашивает её об этом сам и при следах прошлого прогона отказывается "
            "работать: на второй проход по той же базе ворота отсеют уже разобранные "
            "адреса, и знаменатель составят одни прошлые неудачи."
        ),
    )
    parser.add_argument("--subset", required=True, help="метка снимка достижимого подмножества")
    parser.add_argument(
        "--document",
        type=Path,
        default=Path("docs/достижимое-подмножество.md"),
        help="выписка для человека; сверяется со снимком в базе ДО прогона",
    )
    parser.add_argument(
        "--max-duration",
        type=parse_duration,
        default="4h",
        help="потолок времени (4h, 90m, 3600s); при срабатывании результат не приёмочный",
    )
    parser.add_argument("--max-rounds", type=int, default=None, help="потолок числа кругов")
    parser.add_argument(
        "--quiet-rounds",
        type=int,
        default=3,
        help="сколько кругов подряд очередь обязана быть пуста, чтобы прогон счёлся сошедшимся",
    )
    parser.add_argument("--rss-interval-s", type=float, default=60.0, help="период замера RSS")
    parser.add_argument(
        "--rss-growth-mb",
        type=int,
        default=256,
        help="прирост RSS за окно строго возрастающих замеров, признаваемый течью",
    )
    parser.add_argument("--rss-growth-samples", type=int, default=5)
    parser.add_argument("--max-rss-mb", type=int, default=None, help="жёсткий потолок RSS")
    parser.add_argument(
        "--allow-dirty-database",
        action="store_true",
        help=(
            "продолжить на базе со следами прошлого прогона; число такого прогона занижено "
            "по §5 методики и приёмочным не является"
        ),
    )
    parser.add_argument("--json-out", type=Path, default=None, help="куда положить отчёт в JSON")
    return parser.parse_args(argv)


async def measure(
    session: AsyncSession, outcome: RunOutcome, *, since: dt.datetime, until: dt.datetime
) -> None:
    """Снимает все числа отчёта ОДНИМ окном. Окно передаётся, а не берётся у
    часов повторно: два запроса, взявшие «сейчас» по отдельности, посчитали бы
    два разных знаменателя."""
    outcome.since, outcome.until = since, until
    outcome.decisions_by_stage = await decisions_by_stage(session, since=since, until=until)
    outcome.fetch_outcomes = await fetch_stage_outcomes(session, since=since, until=until)
    outcome.rate = await download_success_rate(
        session, since=since, until=until, subset=outcome.label
    )
    outcome.by_source = await download_success_rate_by_source(
        session, since=since, until=until, subset=outcome.label
    )
    counts = await generic_outcome_counts(session, since=since, until=until)
    outcome.generic_share, outcome.generic_counts = counts.share, (counts.generic, counts.total)
    # Разбивка снимается ТЕМ ЖЕ окном, что и общая цифра, и без `limit`:
    # отрезанный хвост не сошёлся бы с числами строкой выше, а сходимость —
    # единственное, чем разбивка доказывает, что она про то же самое.
    outcome.generic_by_source = await generic_outcome_share_by_source(
        session, since=since, until=until
    )
    outcome.refetch = await refetch_ratio(session, since=since, until=until)


async def main(argv: Sequence[str] | None = None) -> int:
    """Порядок шагов жёсткий: сверка носителей → постановка задач → обход →
    окно из данных → метрика. Снимок, сверенный после прогона, ничем не
    отличается от подогнанного."""
    args = _parse_args(argv)
    settings = get_settings()
    install_time_bomb(args.max_duration + TIME_BOMB_GRACE_S)

    engine = make_engine(str(settings.database_url))
    try:
        session_factory = make_sessionmaker(engine)

        async with session_factory() as session:
            try:
                verification = await verify_carriers(
                    session, label=args.subset, document=args.document
                )
            except (OSError, SubsetImportError) as error:
                print(f"Сверка носителей не состоялась: {error}", file=sys.stderr)
                return EXIT_SETUP_FAILED
            print_carrier_verification(verification)
            if not verification.agrees:
                return EXIT_SETUP_FAILED
            sources = await reachable_sources(session, args.subset)

        if not sources:
            print(f"В снимке «{args.subset}» нет достижимых источников.", file=sys.stderr)
            return EXIT_SETUP_FAILED
        print(f"Достижимых источников в снимке: {len(sources)}")

        # СВЕЖЕСТЬ БАЗЫ — ВОПРОС, А НЕ ПОЖЕЛАНИЕ В ДОКУМЕНТЕ. §5 методики
        # называет второй проход по той же базе самым дорогим нарушением
        # порядка: ворота стадии GATE отсеют уже разобранные адреса своим
        # решением, которое в знаменатель Р9 не входит, до загрузчика доедут
        # одни прошлые неудачи, и метрика покажет почти ноль ПО ИСПРАВНОМУ
        # КОДУ. При этом том `pgdata_acceptance` именованный и переживает
        # прогон намеренно — то есть база по умолчанию НЕ свежая на втором
        # запуске, и вопрос ей задать некому, кроме этих строк.
        #
        # Спрашивается ДО постановки задач и до записи слепка конфигурации:
        # отказ обязан оставить базу ровно такой, какой её застали, — иначе
        # код 1 («прогон не начался, база осталась свежей») врал бы уже сам.
        async with session_factory() as session:
            traces = await previous_run_traces(session)
        if any(traces.values()):
            found = ", ".join(f"{what} {count}" for what, count in traces.items())
            if not args.allow_dirty_database:
                print(
                    f"База НЕ СВЕЖАЯ: в ней уже есть следы прогона ({found}).\n"
                    "§5 методики: на втором проходе по той же базе ворота стадии GATE "
                    "отсеют уже разобранные адреса своим решением, в знаменатель Р9 не "
                    "входящим, и знаменатель составят одни прошлые неудачи — метрика "
                    "покажет почти ноль по исправному коду.\n"
                    "Повтор прогона делается на НОВОЙ базе (реестр и снимок импортируются "
                    "заново). Осознанное продолжение — флагом --allow-dirty-database.",
                    file=sys.stderr,
                )
                return EXIT_SETUP_FAILED
            print(
                f"ПРЕДУПРЕЖДЕНИЕ: база не свежая ({found}), прогон продолжен по флагу "
                "--allow-dirty-database. Его число занижено по §5 методики и приёмочным "
                "НЕ является.",
                file=sys.stderr,
            )

        worker_id = make_worker_id(settings.worker_id_prefix)

        def queue_factory(session: AsyncSession) -> TaskQueue:
            return PostgresTaskQueue(session, settings)

        async with session_factory() as session:
            config_snapshot_id = await ConfigSnapshotRegistry(session).ensure(
                _config_snapshot_payload(settings)
            )
            await session.commit()

        blobs = FilesystemBlobStore(settings.blob_root)
        stop = asyncio.Event()
        watchdog = MemoryWatchdog(
            interval_s=args.rss_interval_s,
            max_rss_bytes=None if args.max_rss_mb is None else args.max_rss_mb * 1048576,
            growth_limit_bytes=args.rss_growth_mb * 1048576,
            growth_samples=args.rss_growth_samples,
            stop=stop,
        )
        started_at = dt.datetime.now(UTC)

        async with make_http_client(settings) as client:
            robots = RobotsGate(session_factory, client, settings)
            lease_keeper = LeaseKeeper(
                session_factory,
                queue_factory,
                worker_id,
                dt.timedelta(seconds=settings.task_lease_s),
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
            # Планировщик обхода ВЫКЛЮЧЕН — разбор в докстринге модуля.
            maintenance = Maintenance(
                session_factory, queue_factory, None, config_snapshot_id, settings
            )

            async with session_factory() as session:
                run_started_at = await database_now(session)

            enqueued = 0
            for source in sources:
                # СВОЙ `crawl_id` НА КАЖДЫЙ ИСТОЧНИК — не украшение отчётности.
                # Строка наблюдения (`source_observation`) пишется ТОЛЬКО у
                # задачи, принадлежащей обходу, а покрытие подмножества —
                # третье число приёмки — раскладывает молчавшие источники по
                # четырём причинам именно по наблюдениям. Без обхода все они
                # попадают в первую ветку («не обойдены вовсе»), и отчёт
                # утверждает про обойденный трижды источник, что до него не
                # дошли. Померено модельным прогоном: ноль наблюдений на
                # пятнадцать источников.
                if await pipeline.enqueue_source(source, crawl_id=uuid.uuid4()) is not None:
                    enqueued += 1
            print(f"Поставлено задач обхода: {enqueued} из {len(sources)}")

            watch = asyncio.create_task(watchdog.watch())
            try:
                drain = await drain_queue(
                    pipeline=pipeline,
                    maintenance=maintenance,
                    worker_id=worker_id,
                    settings=settings,
                    stop=stop,
                    deadline_monotonic=time.monotonic() + args.max_duration,
                    max_rounds=args.max_rounds,
                    quiet_rounds_required=args.quiet_rounds,
                )
            finally:
                stop.set()
                watch.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await watch

        finished_at = dt.datetime.now(UTC)
        outcome = RunOutcome(
            label=args.subset,
            started_at=started_at,
            finished_at=finished_at,
            since=None,
            until=None,
            drain=drain,
            memory_limit_bytes=container_memory_limit_bytes(),
            rss_samples=watchdog.samples,
            memory_watchdog_available=watchdog.available,
        )

        if drain.ceiling is None:
            async with session_factory() as session:
                bounds = await decision_bounds(session, not_before=run_started_at)
                if bounds is not None:
                    first, last = bounds
                    try:
                        await measure(
                            session,
                            outcome,
                            since=first - dt.timedelta(minutes=1),
                            until=last + dt.timedelta(minutes=1),
                        )
                    except UnknownSubsetError as error:
                        # КОД 2, А НЕ 1, И РАЗНИЦА НЕ В ОТТЕНКЕ. Сюда попадают
                        # только тогда, когда метка исчезла из базы МЕЖДУ
                        # сверкой носителей и снятием метрики, то есть после
                        # состоявшегося обхода: задачи поставлены, решения в
                        # журнале, база больше не свежая. Код 1 означает
                        # «прогон не начался, базу можно переиспользовать» —
                        # прочитав его здесь, оператор запустил бы повтор на
                        # грязной базе и получил бы «почти ноль по исправному
                        # коду» (§5 методики), то есть самую дорогую ошибку
                        # порядка из всех описанных.
                        print(
                            f"\nМетка подмножества исчезла из базы между сверкой и снятием "
                            f"метрики: {error}\n"
                            "ОБХОД ПРИ ЭТОМ СОСТОЯЛСЯ: задачи поставлены, решения в журнале, "
                            "база больше НЕ СВЕЖАЯ. Считать по этому прогону нечего, "
                            "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ; повтор — только на новой базе (§5).",
                            file=sys.stderr,
                        )
                        return EXIT_NOT_ACCEPTANCE

        print()
        print(format_report(outcome))
        if args.json_out is not None:
            args.json_out.write_text(
                json.dumps(report_as_json(outcome), ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            print(f"Отчёт в JSON: {args.json_out}")

        if drain.ceiling is not None:
            print(
                f"\nПОТОЛОК «{drain.ceiling}» СРАБОТАЛ. РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ: "
                "все недоделанные адреса засчитались бы неудачами.",
                file=sys.stderr,
            )
            return EXIT_NOT_ACCEPTANCE
        if outcome.rate is None or outcome.rate.value is None:
            print("\nМетрика не посчитана: считать было нечего.", file=sys.stderr)
            return EXIT_THRESHOLD_MISSED
        if outcome.rate.value < DOWNLOAD_SUCCESS_THRESHOLD:
            print(
                f"\nПорог не взят: {outcome.rate.value:.4f} < {DOWNLOAD_SUCCESS_THRESHOLD}. "
                "Число записано как факт; что делать дальше — шаг 6 методики.",
                file=sys.stderr,
            )
            return EXIT_THRESHOLD_MISSED
        return EXIT_OK
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    raise SystemExit(asyncio.run(main()))
