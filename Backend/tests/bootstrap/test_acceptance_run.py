"""Сторожа механики приёмочного прогона этапа 1 (`scripts/acceptance_run.py`).

ПРЕДМЕТ ЗДЕСЬ — НЕ ОТЧЁТ, А ТЕ РЕШЕНИЯ, ПО КОТОРЫМ ПРОГОН ОБЪЯВЛЯЕТ СЕБЯ
СОСТОЯВШИМСЯ. Приёмочный прогон запускают один раз, глазами на него смотрит
один человек, и все три его числа выглядят одинаково правдоподобно и когда
обход дошёл до полки, и когда он остановился на первой странице. Поэтому
проверяется не «скрипт что-то напечатал», а каждая развилка, на которой он
может соврать убедительно:

* порог, скопированный из HTTP-выдачи, — копия обязана оставаться копией;
* разбор `4h`, потому что молча прочитанные «четыре секунды» выглядят просто
  быстрым прогоном, а потолок при этом выключен;
* сторож памяти — ОБЕИМИ половинами: сторож, который срабатывает всегда,
  проходит любую проверку «срабатывает» и не ловит ничего;
* критерий остановки обхода — тоже обеими: и что сходимость наступает, и что
  она НЕ наступает там, где очередь только выглядит пустой (ворота хоста);
* жёсткий потолок времени — отдельным процессом, потому что внутри pytest его
  обработчик проверить нельзя: он выходит из процесса;
* отчёт при оборванном прогоне — что он не предъявляет чисел вовсе, и что два
  его представления (текст и JSON) берут числа из одного места.

Ни один тест здесь в сеть не ходит и базу не трогает: предмет — арифметика и
ветвления, а не SQL.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import os
import re
import subprocess
import sys
import textwrap
import time
from datetime import UTC
from pathlib import Path

import acceptance_run
import pytest
from acceptance_run import (
    DOWNLOAD_SUCCESS_THRESHOLD,
    EXIT_NOT_ACCEPTANCE,
    DrainResult,
    MemoryWatchdog,
    RunOutcome,
    drain_queue,
    format_report,
    parse_duration,
    report_as_json,
)

from orion_aggregator.api import app as api_app
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.metrics import DownloadSuccessRate, SubsetCoverage
from orion_aggregator.pipeline import RoundResult

MIB = 1048576

NOW = dt.datetime(2026, 8, 12, 10, 0, tzinfo=UTC)
SOON = NOW + dt.timedelta(seconds=2)


# --------------------------------------------------------------------------
# 1. Порог не разъезжается с публикуемым
# --------------------------------------------------------------------------


def test_the_acceptance_threshold_equals_the_one_the_http_surface_publishes():
    """Порог живёт в ДВУХ местах: приватной константой модуля HTTP-выдачи и
    копией в приёмочном прогоне (импортировать приватное имя чужого модуля
    прогон не вправе). Разъехавшись, две копии вынесут по одним и тем же данным
    разные вердикты — и оба будут выглядеть обоснованными. Сверять их глазами
    некому: файлы правятся в разное время и по разным поводам."""
    assert DOWNLOAD_SUCCESS_THRESHOLD == api_app._DOWNLOAD_SUCCESS_RATE_THRESHOLD


# --------------------------------------------------------------------------
# 2. Разбор длительности
# --------------------------------------------------------------------------


def test_four_hours_are_not_four_seconds():
    """ГЛАВНАЯ сцена разбора. Потолок задаётся в брифе как `4h`; прочитанный
    как «4», он даёт прогон с потолком в четыре секунды — а такой прогон не
    падает и не жалуется, он просто заканчивается быстро и выглядит обычным.
    Выключенный потолок обнаруживается только тогда, когда он был нужен."""
    assert parse_duration("4h") == 14400.0
    assert parse_duration("4h") != 4.0


@pytest.mark.parametrize(
    ("text", "seconds"),
    [
        ("4h", 14400.0),
        ("90m", 5400.0),
        ("3600s", 3600.0),
        ("3600", 3600.0),
        ("1d", 86400.0),
        ("1.5h", 5400.0),
    ],
)
def test_a_duration_is_read_with_its_suffix(text: str, seconds: float):
    """Голое число — секунды (так его понимает и `sleep`), суффикс умножает.
    Дробное значение законно: `1.5h` короче, чем `90m`, и обе записи обязаны
    давать одно и то же число."""
    assert parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["пять", "", "-1", "0", "4x"])
def test_a_duration_that_does_not_parse_is_refused_not_guessed(text: str):
    """Мусор обязан ронять разбор аргументов, а не превращаться в какое-нибудь
    значение по умолчанию. Ноль и отрицательное — тоже мусор: потолок «ноль
    секунд» и потолок «минус секунда» не бывают, а прогон с таким потолком
    оборвался бы немедленно и объявил результат неприёмочным по своей же
    опечатке."""
    with pytest.raises(argparse.ArgumentTypeError):
        parse_duration(text)


# --------------------------------------------------------------------------
# 3. Сторож памяти — обе половины
# --------------------------------------------------------------------------


def _watchdog(
    *,
    max_rss_bytes: int | None = None,
    growth_limit_bytes: int = 256 * MIB,
    growth_samples: int = 5,
) -> MemoryWatchdog:
    """Сторож без цикла замеров: предмет тестов — его правило, а не таймер."""
    return MemoryWatchdog(
        interval_s=60.0,
        max_rss_bytes=max_rss_bytes,
        growth_limit_bytes=growth_limit_bytes,
        growth_samples=growth_samples,
        stop=asyncio.Event(),
    )


def _feed(watchdog: MemoryWatchdog, values: list[int]) -> str | None:
    """Прогоняет ряд замеров через сторожа ровно так, как это делает `watch`:
    замер кладётся в `samples`, и только потом судится. Правило смотрит на
    ОКНО, а не на одно значение, поэтому подать значение мимо накопителя
    значило бы проверить не то правило."""
    reason: str | None = None
    for index, value in enumerate(values):
        watchdog.samples.append((float(index) * 60.0, value))
        reason = watchdog._violation(value)
        if reason is not None:
            return reason
    return reason


def test_a_flat_series_is_not_a_leak():
    """Плато — нормальная жизнь процесса: разобрали ленту, память вернулась в
    пул аллокатора и стоит. Сторож, объявляющий течью это, останавливает
    четырёхчасовой прогон на первом же часе и требует расследования там, где
    расследовать нечего."""
    assert _feed(_watchdog(), [400 * MIB] * 8) is None


def test_an_oscillating_series_is_not_a_leak():
    """Ряд «вверх-вниз» — это работа с пиками, а не рост без плато. Условие
    сторожа — СТРОГО возрастающие подряд; любое снижение внутри окна разрывает
    цепочку, и это существенно: без строгости течью объявляется всякий
    достаточно широкий размах."""
    values = [300 * MIB, 900 * MIB, 300 * MIB, 900 * MIB, 300 * MIB, 900 * MIB, 300 * MIB]
    assert _feed(_watchdog(), values) is None


def test_a_single_jump_smaller_than_the_limit_is_work_not_a_leak():
    """Ряд строго возрастает, но суммарно вырос МЕНЬШЕ порога. Разбор большой
    ленты выглядит именно так, и объявлять течью каждый такой подъём — значит
    сделать сторожа неотличимым от помехи: его отключат целиком, и настоящая
    течь пройдёт молча."""
    values = [100 * MIB + step * 32 * MIB for step in range(5)]
    assert _feed(_watchdog(growth_limit_bytes=256 * MIB, growth_samples=5), values) is None


def test_a_window_of_strictly_growing_samples_over_the_limit_is_a_leak():
    """Вторая половина: сторож обязан СРАБАТЫВАТЬ. Пять строго возрастающих
    замеров подряд с приростом ровно в порог — это и есть медленная течь,
    которая до потолка контейнера дойдёт через час.

    Причина проверяется по тексту, а не только по факту: строка сторожа —
    единственное, что человек увидит в логе оборванного прогона, и она обязана
    назвать ОБА числа, по которым принято решение (сколько замеров и на сколько
    выросло). «Сторож памяти сработал» без чисел неотличим от ложной тревоги.
    """
    values = [100 * MIB + step * 64 * MIB for step in range(5)]
    reason = _feed(_watchdog(growth_limit_bytes=256 * MIB, growth_samples=5), values)
    assert reason is not None
    assert "5" in reason, f"причина не называет числа замеров: {reason!r}"
    assert "256" in reason, f"причина не называет прирост: {reason!r}"


def test_the_hard_ceiling_trips_regardless_of_the_shape_of_the_series():
    """Потолок и правило роста ловят РАЗНОЕ. Быстрый выброс приходит одним
    замером и никакого «окна возрастающих» не образует — правило роста его не
    видит вовсе. Поэтому потолок судит одно значение и форму ряда не
    спрашивает."""
    watchdog = _watchdog(max_rss_bytes=1024 * MIB)
    reason = _feed(watchdog, [4096 * MIB])
    assert reason is not None
    assert "потолок" in reason

    # И тот же потолок на убывающем ряде: направление ряда его не касается.
    falling = _watchdog(max_rss_bytes=1024 * MIB)
    assert _feed(falling, [4096 * MIB - step * 16 * MIB for step in range(4)]) is not None


def test_an_incomplete_window_is_not_judged_at_all():
    """Пока замеров меньше `growth_samples`, судить не по чему. Без этого
    правила первый же всплеск на старте прогона (прогрев соединений, чтение
    снимка) даёт «рост подряд» на двух замерах и убивает прогон в первую
    минуту."""
    values = [100 * MIB + step * 512 * MIB for step in range(4)]
    assert _feed(_watchdog(growth_limit_bytes=256 * MIB, growth_samples=5), values) is None


def test_no_ceiling_means_no_ceiling_not_a_ceiling_of_zero():
    """`--max-rss-mb` не задан — значит потолка нет. Прочитанный как ноль, он
    делал бы неприёмочным ЛЮБОЙ прогон: RSS процесса всегда больше нуля, и
    первый же замер обрывал бы обход."""
    watchdog = _watchdog(max_rss_bytes=None)
    assert _feed(watchdog, [16384 * MIB] * 3) is None


# --------------------------------------------------------------------------
# 4. Критерий остановки обхода — обе половины
# --------------------------------------------------------------------------


class _ScriptedPipeline:
    """Конвейер, отдающий заранее написанные круги.

    Лишний круг — не «ещё один пустой ответ», а ошибка сцены: обход, попросивший
    круг сверх сценария, проверяет не то, что написано в имени теста.
    """

    def __init__(self, rounds: list[RoundResult]) -> None:
        self._rounds = list(rounds)
        self.calls = 0

    async def run_once(self, worker_id: str) -> RoundResult:
        assert self._rounds, "обход попросил круг сверх сценария"
        self.calls += 1
        return self._rounds.pop(0)


class _SilentMaintenance:
    """Обслуживание, которое ничего не делает: его такты предметом этих сцен
    не являются, но обход обязан их вызывать — партиции журнала создаёт оно."""

    def __init__(self) -> None:
        self.calls = 0

    async def run_due(self) -> None:
        self.calls += 1


@pytest.fixture
def brisk_settings() -> Settings:
    """Настройки прогона с обнулённым сном.

    Боевые пять секунд простоя на тихий круг превратили бы сцену из трёх тихих
    кругов в пятнадцатисекундный тест — то есть в тест, который первым же
    попадёт под нож. Подменяется РОВНО сон: всё остальное остаётся боевым,
    потому что предмет сцен — критерий остановки, а он от длины сна не зависит.
    """
    return get_settings().model_copy(
        update={"worker_idle_sleep_s": 0.001, "worker_min_sleep_s": 0.001}
    )


async def _drain(
    pipeline: _ScriptedPipeline,
    settings: Settings,
    *,
    stop: asyncio.Event | None = None,
    deadline_monotonic: float | None = None,
    max_rounds: int | None = None,
    quiet_rounds_required: int = 3,
) -> DrainResult:
    return await drain_queue(
        pipeline=pipeline,  # type: ignore[arg-type]
        maintenance=_SilentMaintenance(),  # type: ignore[arg-type]
        worker_id="acceptance-test",
        settings=settings,
        stop=asyncio.Event() if stop is None else stop,
        deadline_monotonic=(
            time.monotonic() + 60.0 if deadline_monotonic is None else deadline_monotonic
        ),
        max_rounds=max_rounds,
        quiet_rounds_required=quiet_rounds_required,
    )


async def test_three_consecutive_quiet_rounds_end_the_run_by_convergence(
    brisk_settings: Settings,
):
    """Сошедшийся прогон — единственный, чьи числа предъявляются. «Тихий» —
    это `claimed == 0` И `next_ready_at is None`; три подряд означают три
    независимых подтверждения, разнесённых сном воркера, а не одно."""
    pipeline = _ScriptedPipeline([RoundResult(claimed=0, settled=0, next_ready_at=None)] * 3)

    result = await _drain(pipeline, brisk_settings)

    assert result.converged is True
    assert result.ceiling is None
    assert result.quiet_rounds == 3
    assert (result.rounds, result.claimed, result.settled) == (3, 0, 0)


async def test_an_empty_round_that_names_a_wake_up_time_is_not_a_quiet_round(
    brisk_settings: Settings,
):
    """ГЛАВНАЯ сцена критерия остановки, и ломался на ней этап 0. `claimed == 0`
    означает и «очередь пуста», и «все готовые задачи отсеяны воротами хоста»;
    различает эти два состояния только `next_ready_at`. Цикл `while claimed`
    при боевом интервале 2000 мс останавливался на первом же интервале
    вежливости и объявлял этап сданным по одной обойдённой странице.

    Череда таких кругов ЛЮБОЙ длины сходимостью не является: прогон досиживает
    её до конца и, не досидев, честно упирается в потолок.
    """
    gated = RoundResult(claimed=0, settled=0, next_ready_at=SOON)
    pipeline = _ScriptedPipeline([gated] * 6)

    result = await _drain(pipeline, brisk_settings, max_rounds=6)

    assert result.converged is False, (
        "обход счёл сошедшимся прогон, у которого все круги знали, когда "
        "просыпаться: это ворота хоста, а не пустая очередь"
    )
    assert result.ceiling == "круги"
    assert result.quiet_rounds == 0
    assert result.rounds == 6


async def test_the_quiet_round_counter_resets_on_any_round_that_did_work(
    brisk_settings: Settings,
):
    """Требуется три тихих круга ПОДРЯД, а не три штуки за прогон. Круг,
    взявший задачу, доказывает, что очередь была не пуста, — и обнуляет все
    накопленные подтверждения: между двумя тихими кругами задача может
    вернуться в очередь по действию сторожа аренды, и накопленное «подряд»
    после этого ничего не значит."""
    quiet = RoundResult(claimed=0, settled=0, next_ready_at=None)
    working = RoundResult(claimed=1, settled=1, next_ready_at=SOON)
    pipeline = _ScriptedPipeline([quiet, quiet, working, quiet, quiet])

    result = await _drain(pipeline, brisk_settings, max_rounds=5)

    assert result.converged is False, (
        "счётчик тихих кругов не обнулился на круге, взявшем задачу: три тихих "
        "круга ВСЕГО засчитаны за три ПОДРЯД"
    )
    assert result.ceiling == "круги"
    assert result.quiet_rounds == 2
    assert (result.rounds, result.claimed, result.settled) == (5, 1, 1)


async def test_the_round_ceiling_ends_the_run_without_convergence(brisk_settings: Settings):
    """Потолок кругов заканчивает прогон, а не замедляет его, и сошедшимся его
    не делает: `converged` и `ceiling` — два разных факта, и оборванный прогон
    обязан называть себя оборванным."""
    working = RoundResult(claimed=1, settled=1, next_ready_at=SOON)
    pipeline = _ScriptedPipeline([working] * 2)

    result = await _drain(pipeline, brisk_settings, max_rounds=2)

    assert result.converged is False
    assert result.ceiling == "круги"
    assert result.rounds == 2


async def test_a_deadline_already_in_the_past_stops_the_run_before_the_first_round(
    brisk_settings: Settings,
):
    """Потолок времени проверяется ДО круга, а не после. Круг приёмочного
    прогона — это обращения к чужим сайтам; начатый за просроченным сроком, он
    и время потратит, и решения в журнал допишет, а прогон всё равно окажется
    неприёмочным."""
    pipeline = _ScriptedPipeline([RoundResult(claimed=0, settled=0, next_ready_at=None)])

    result = await _drain(pipeline, brisk_settings, deadline_monotonic=time.monotonic() - 1.0)

    assert result.ceiling == "время"
    assert result.converged is False
    assert result.rounds == 0
    assert pipeline.calls == 0, "обход сделал круг за уже просроченным сроком"


async def test_a_watchdog_that_already_tripped_stops_the_run_by_memory(
    brisk_settings: Settings,
):
    """Сторож памяти останавливает обход тем же способом, что и остальные
    потолки, — через `stop`, и обход обязан назвать этот потолок по имени.
    Безымянный обрыв в отчёте («прогон закончился») не отличим от сошедшегося
    прогона с пустым журналом."""
    pipeline = _ScriptedPipeline([RoundResult(claimed=0, settled=0, next_ready_at=None)])
    stop = asyncio.Event()
    stop.set()

    result = await _drain(pipeline, brisk_settings, stop=stop)

    assert result.ceiling == "память"
    assert result.converged is False
    assert result.rounds == 0
    assert pipeline.calls == 0


# --------------------------------------------------------------------------
# 5. Жёсткий потолок времени — прогоном, а не чтением
# --------------------------------------------------------------------------

_TIME_BOMB_CHILD = textwrap.dedent(
    """
    import acceptance_run

    acceptance_run.install_time_bomb(1.0)
    while True:
        pass
    """
)


def test_a_hung_run_is_killed_by_the_time_bomb_instead_of_hanging_forever():
    """Правило ветки — «вечный цикл падает, а не вешает прогон», и проверить
    его чтением нельзя: обработчик `SIGALRM` выходит из процесса через
    `os._exit`, то есть внутри pytest он унёс бы с собой всю сюиту. Поэтому
    сцена целиком живёт в ОТДЕЛЬНОМ процессе.

    Предмет — не «сигнал ставится», а «сигнал ДОХОДИТ». Проверка потолка между
    кругами не спасает от круга, повисшего внутри; `signal.setitimer` доходит
    до главного потока между байт-кодами, и чистый Python-цикл его не
    пропускает. Ребёнок уходит именно в такой цикл — то есть проверяется ровно
    тот случай, ради которого бомба и заведена.

    Проверяются оба следа: код выхода (по нему судит вызывающий, будь то CI или
    человек) и строка в stderr — она единственное, что объяснит человеку, почему
    прогон убит.
    """
    scripts_dir = Path(acceptance_run.__file__).parent
    completed = subprocess.run(
        [sys.executable, "-c", _TIME_BOMB_CHILD],
        capture_output=True,
        text=True,
        timeout=15,
        env={**os.environ, "PYTHONPATH": str(scripts_dir)},
        check=False,
    )

    assert completed.returncode == EXIT_NOT_ACCEPTANCE, (
        f"процесс с повисшим кругом завершился кодом {completed.returncode}, "
        f"а не {EXIT_NOT_ACCEPTANCE}; stderr: {completed.stderr!r}"
    )
    assert EXIT_NOT_ACCEPTANCE == 2
    assert "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ" in completed.stderr


# --------------------------------------------------------------------------
# 6-7. Отчёт: чего он не печатает и откуда берёт числа
# --------------------------------------------------------------------------

STARTED = dt.datetime(2026, 8, 12, 9, 0, tzinfo=UTC)
FINISHED = dt.datetime(2026, 8, 12, 11, 30, tzinfo=UTC)

CONVERGED = DrainResult(
    rounds=118, claimed=240, settled=240, quiet_rounds=3, converged=True, ceiling=None
)

COVERAGE = SubsetCoverage(
    subset_size=60,
    sources_settled=48,
    sources_silent=12,
    robots_forbidden=8,
    unreachable=1,
    not_crawled=2,
    crawled_without_pages=1,
)

RATE = DownloadSuccessRate(
    pages_taken=120,
    pages_settled=112,
    value=112 / 120,
    attempts=140,
    attempts_per_page=140 / 120,
    subset_label="этап-1",
    subset_size=60,
    coverage=COVERAGE,
)

_RATE_IN_TEXT = re.compile(r"download_success_rate = (?P<value>[0-9.]+) \((?P<percent>[0-9.]+)%\)")
_ATTEMPTS_IN_TEXT = re.compile(r"attempts_per_page\s+= (?P<value>[0-9.]+)")


def _outcome(**overrides: object) -> RunOutcome:
    """Итог прогона с полями по умолчанию сошедшегося прогона без метрики."""
    outcome = RunOutcome(
        label="этап-1",
        started_at=STARTED,
        finished_at=FINISHED,
        since=None,
        until=None,
        drain=CONVERGED,
    )
    for name, value in overrides.items():
        setattr(outcome, name, value)
    return outcome


def _measured_outcome() -> RunOutcome:
    """Итог с полной метрикой: окно, доля, покрытие."""
    return _outcome(
        since=STARTED + dt.timedelta(minutes=1),
        until=FINISHED - dt.timedelta(minutes=1),
        decisions_by_stage={"fetch": 140, "collect": 60},
        fetch_outcomes={"OK": 112, "HTTP_5XX": 28},
        rate=RATE,
    )


def test_a_run_stopped_by_a_ceiling_publishes_no_numbers_at_all():
    """Оборванный прогон не предъявляет чисел ВОВСЕ, а не «предъявляет с
    оговоркой». При счёте по адресам обрыв означает не «меньше строк», а
    систематическое занижение: каждый недоделанный адрес засчитывается
    неудачей. Число с припиской «прогон оборван» всё равно попадёт в отчёт
    заказчику как число — приписку не цитируют."""
    stopped = _outcome(
        drain=DrainResult(
            rounds=42, claimed=90, settled=88, quiet_rounds=0, converged=False, ceiling="время"
        ),
        since=STARTED,
        until=FINISHED,
        rate=RATE,
    )

    text = format_report(stopped)

    assert "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ" in text
    assert "время" in text
    for forbidden in ("download_success_rate", "attempts_per_page", "ЗНАМЕНАТЕЛЬ СОСТАВЛЕН"):
        assert forbidden not in text, (
            f"оборванный прогон предъявил {forbidden!r}: занижённое число, "
            "напечатанное рядом со словом «потолок», всё равно останется числом"
        )


def test_an_empty_journal_is_said_out_loud_instead_of_printed_as_zeros():
    """Пустое окно — это «считать нечего», а не «доля равна нулю». Нули на
    пустых данных читаются как измеренный провал там, где измерения не
    было."""
    text = format_report(_outcome())

    assert "Решений в журнале нет" in text
    assert "download_success_rate" not in text
    assert "ЗНАМЕНАТЕЛЬ СОСТАВЛЕН" not in text


def test_a_measured_run_publishes_all_three_numbers_together():
    """Три числа публикуются вместе и порознь не читаются: доля без покрытия
    УЛУЧШАЕТСЯ от падения хоста (упавший источник уходит из знаменателя), а
    покрытие без доли ничего не говорит о качестве скачивания."""
    text = format_report(_measured_outcome())

    assert "download_success_rate" in text
    assert "attempts_per_page" in text
    assert (
        f"ЗНАМЕНАТЕЛЬ СОСТАВЛЕН {COVERAGE.sources_settled} ИСТОЧНИКАМИ "
        f"ИЗ {COVERAGE.subset_size}" in text
    )
    assert "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ" not in text


def test_attempts_per_page_is_printed_without_a_verdict():
    """У второй величины порога нет, и назначить его на этапе 1 не на чем.
    Вердикт, приписанный к числу без порога, — это порог, назначенный наугад:
    он немедленно начнёт жить своей жизнью и попадёт в критерий приёмки."""
    text = format_report(_measured_outcome())
    second, _, rest = text.partition("ЧИСЛО 3.")
    _, _, section = second.partition("ЧИСЛО 2.")

    assert "attempts_per_page" in section, "сцена промахнулась мимо раздела второй величины"
    assert "порог взят" not in section, (
        "рядом с попытками на страницу вынесен вердикт, хотя порога у них нет"
    )
    assert "порог взят" in text, (
        "вердикт исчез и у ПЕРВОГО числа — сцена перестала различать два раздела"
    )
    assert rest, "в отчёте нет третьего числа"


def test_the_json_report_and_the_text_report_carry_the_same_numbers():
    """Два представления одного отчёта, разошедшиеся числами, — худший из
    возможных исходов: оба выглядят правдоподобно, и выбирать между ними
    придётся тому, кто их читает, а не тому, кто их считал. JSON существует
    ровно затем, чтобы сравнивать прогоны машинно, — то есть именно он и уедет
    в сравнение, тогда как вердикт человек вынесет по тексту."""
    outcome = _measured_outcome()

    text = format_report(outcome)
    payload = report_as_json(outcome)

    in_text = _RATE_IN_TEXT.search(text)
    assert in_text is not None, "в тексте отчёта нет доли успешных скачиваний"
    in_json = payload["download_success_rate"]["value"]
    assert in_text["value"] == f"{in_json:.4f}"
    assert in_text["percent"] == f"{in_json * 100:.2f}"

    attempts_in_text = _ATTEMPTS_IN_TEXT.search(text)
    assert attempts_in_text is not None, "в тексте отчёта нет попыток на страницу"
    attempts_in_json = payload["download_success_rate"]["attempts_per_page"]
    assert attempts_in_text["value"] == f"{attempts_in_json:.4f}"

    assert payload["download_success_rate"]["threshold"] == DOWNLOAD_SUCCESS_THRESHOLD
    assert payload["download_success_rate"]["coverage"]["sources_settled"] == (
        COVERAGE.sources_settled
    )
