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

ЧАСТЬ СЦЕН БЬЁТ ПО `main(argv)`, А НЕ ПО ЕГО ЧАСТЯМ, И ЭТО НЕ ИЗБЫТОЧНОСТЬ.
Оба дефекта, случившиеся в этой задаче на самом деле, — обезвреженная бомба
(строка `setitimer` не попала в коммит) и потерянный `crawl_id` — жили ИМЕННО
в `main`, при исправных `install_time_bomb` и `Pipeline.enqueue_source`.
Сторож функции такой дефект не видит: функция исправна, её просто не позвали
или позвали не так. Поэтому проверяется факт и форма ВЫЗОВА, а прогон идёт по
настоящей базе — своей, эфемерной (`run_database`), потому что `main` коммитит
по-настоящему и savepoint-изоляция обычной тестовой сессии его не удержит.

СЦЕНЫ `main` НЕ ИМЕЮТ ПРАВА СНИМАТЬ ПОТОЛОК ВРЕМЕНИ САМОЙ СЮИТЫ. `main` в
своём `finally` обнуляет `ITIMER_REAL` — в бою это верно, а внутри pytest тем
же таймером сторожится потолок теста (`timeout_method = "signal"`), и каждый
вызов `main` снимал его на хвост теста вместе с teardown. Раздел 0 снимает и
возвращает оба состояния сигнала вокруг вызова, и возврат сам сторожится
сценой: молча снятая защита не оставляет следов вовсе — она видна только тем,
что зависший хвост этого же теста некому прервать.

В СЕТЬ НЕ ХОДИТ НИ ОДИН ТЕСТ. Прод-путь `main` собирает клиент сам через
`make_http_client(settings)`; сцены подменяют по имени модуля ЭТУ ФАБРИКУ, а не
правят прод-путь ради теста, и отдают ей `httpx.MockTransport` поверх
маршрутов, написанных прямо здесь (тем же приёмом, что `tests/pipeline/
conftest.py`). Каждый запрос записывается, и сцена сквозного прогона отдельно
утверждает, что ни один из них не ушёл за пределы вымышленных хостов.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime as dt
import json
import os
import re
import signal
import subprocess
import sys
import textwrap
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC
from pathlib import Path
from typing import Any

import acceptance_data
import acceptance_run
import httpx
import pytest
import pytest_asyncio
import sqlalchemy as sa
from acceptance_run import (
    DOWNLOAD_SUCCESS_THRESHOLD,
    EXIT_NOT_ACCEPTANCE,
    EXIT_OK,
    EXIT_SETUP_FAILED,
    EXIT_THRESHOLD_MISSED,
    GENERIC_OUTCOME_SHARE_THRESHOLD,
    TIME_BOMB_GRACE_S,
    DrainResult,
    MemoryWatchdog,
    RunOutcome,
    container_memory_limit_bytes,
    drain_queue,
    format_report,
    measure,
    parse_duration,
    report_as_json,
)
from alembic import command
from alembic.config import Config
from db_provisioning import (
    build_database_url,
    create_database,
    drop_database,
    generate_database_name,
    maintenance_url,
)
from process_alarm import keeping_the_process_alarm
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from orion_aggregator.api import app as api_app
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.metrics import (
    DownloadSuccessRate,
    SourceDownloadRate,
    SourceGenericShare,
    SubsetCoverage,
    UnknownSubsetError,
)
from orion_aggregator.models.source import Source
from orion_aggregator.pipeline import RoundResult

MIB = 1048576

NOW = dt.datetime(2026, 8, 12, 10, 0, tzinfo=UTC)
SOON = NOW + dt.timedelta(seconds=2)


# --------------------------------------------------------------------------
# 0. Потолок времени САМОЙ СЮИТЫ переживает вызов `main`
# --------------------------------------------------------------------------
#
# ЧЕМ ЭТОТ РАЗДЕЛ ВЫЗВАН. `pyproject.toml` задаёт `timeout = 30` с
# `timeout_method = "signal"`: pytest-timeout на каждый тест ставит свой
# обработчик `SIGALRM` и взводит `ITIMER_REAL`. А `acceptance_run.main` в своём
# `finally` делает `signal.setitimer(signal.ITIMER_REAL, 0.0)` — и правильно
# делает: в бою `main` верхний уровень процесса, и уходить, оставив за собой
# взведённую бомбу, ему незачем. Но ВНУТРИ pytest тот же вызов снимает потолок
# сюиты: на хвост ТЕКУЩЕГО теста и на весь его teardown (pytest-timeout взводит
# таймер один раз на всю тройку setup/call/teardown и заново — только на
# следующем тесте, проверено зондом). Соседний тест поэтому НЕ страдает, и по
# его времени дыру не увидеть: страдает то, что идёт после снятия внутри этого
# же теста.
#
# Цена ровно та, ради которой потолок и заведён: 12.08.2026 повисший под
# мутацией pytest дорос до 122 ГиБ на машине с 32 ГБ и уронил её в kernel
# panic. Правило ветки — «вечный цикл падает, а не вешает прогон» (коммит
# ea1bc78). Молча снятый потолок возвращает ту самую дыру.
#
# ПОЧЕМУ ЧИНИТСЯ ВЫЗЫВАЮЩАЯ СТОРОНА, А НЕ `main`. Обнуление таймера на выходе —
# верное поведение прод-пути; тест, ради своего удобства правящий прод-путь,
# проверял бы после этого не тот код, который поедет в приёмку. Поэтому
# сохранение и возврат делает сюита — обёрткой вокруг САМОГО вызова, а не
# фикстурой: разбор, почему сюитная фикстура здесь не работает, и полнота
# применения обёртки по всему дереву — в `tests/test_process_alarm.py`.


def _sentinel_alarm(_signum: int, _frame: object) -> None:
    """Обработчик-метка: по нему сцены узнают СВОЙ `SIGALRM` среди чужих.

    Сработать не должен ни разу — сцены взводят его на минуты вперёд и снимают
    в `finally`, — а сработав, обязан сказать об этом громко, а не молча
    вернуться."""
    raise AssertionError("сторожевой таймер сцены сработал: сцена шла дольше, чем задумано")


SENTINEL_ALARM_S = 120.0
"""Остаток сторожевого таймера сцен раздела 8: заведомо больше их длительности
(самая долгая сцена файла — 1,6 с) и заведомо отличим от нуля, который остаётся
после `main` без возврата."""


# --------------------------------------------------------------------------
# 1. Порог не разъезжается с публикуемым
# --------------------------------------------------------------------------


def test_the_acceptance_threshold_equals_the_one_the_http_surface_publishes() -> None:
    """Порог живёт в ДВУХ местах: приватной константой модуля HTTP-выдачи и
    копией в приёмочном прогоне (импортировать приватное имя чужого модуля
    прогон не вправе). Разъехавшись, две копии вынесут по одним и тем же данным
    разные вердикты — и оба будут выглядеть обоснованными. Сверять их глазами
    некому: файлы правятся в разное время и по разным поводам."""
    assert DOWNLOAD_SUCCESS_THRESHOLD == api_app._DOWNLOAD_SUCCESS_RATE_THRESHOLD


def test_the_generic_outcome_threshold_equals_the_one_the_http_surface_publishes() -> None:
    """Тот же сторож для второго порога, и заведён он сплошной сверкой этапа 1:
    до неё порог доли обобщённых исходов стоял в заголовке отчёта литералом, и
    мутация «≤ 0,05» оставляла все 72 теста файла зелёными. Вердикта по этому
    числу прогон не выносит, поэтому цена дефекта была не в коде выхода, а в
    отчёте заказчику: верное число под чужим порогом читается как взятый порог
    там, где он не взят."""
    assert GENERIC_OUTCOME_SHARE_THRESHOLD == api_app._GENERIC_OUTCOME_SHARE_THRESHOLD


def test_the_generic_outcome_threshold_in_the_report_is_the_constant_not_a_literal() -> None:
    """Строка `generic_outcome_share` печатает порог ИЗ КОНСТАНТЫ, а не
    литералом — по той же причине, по которой это уже сделано у порога первого
    числа. Мутация «≤ 0,05» до заведения этой сцены оставляла файл зелёным
    целиком.

    Напечатанное читается ОБРАТНО в число, а не сравнивается со строкой:
    сравнение с готовым `f"{…:.2f}"` было бы второй копией того же выражения и
    разъехалось бы вместе с ним."""
    text = format_report(_measured_outcome())

    printed = re.search(r"generic_outcome_share = .+порог ≤ (?P<threshold>[0-9,]+)\)", text)
    assert printed is not None, "в строке доли обобщённых исходов нет порога"
    assert float(printed["threshold"].replace(",", ".")) == GENERIC_OUTCOME_SHARE_THRESHOLD, (
        f"напечатан порог {printed['threshold']!r}, а прогон считает по "
        f"{GENERIC_OUTCOME_SHARE_THRESHOLD}"
    )


# --------------------------------------------------------------------------
# 2. Разбор длительности
# --------------------------------------------------------------------------


def test_four_hours_are_not_four_seconds() -> None:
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
def test_a_duration_is_read_with_its_suffix(text: str, seconds: float) -> None:
    """Голое число — секунды (так его понимает и `sleep`), суффикс умножает.
    Дробное значение законно: `1.5h` короче, чем `90m`, и обе записи обязаны
    давать одно и то же число."""
    assert parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["пять", "", "-1", "0", "4x"])
def test_a_duration_that_does_not_parse_is_refused_not_guessed(text: str) -> None:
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


def test_a_flat_series_is_not_a_leak() -> None:
    """Плато — нормальная жизнь процесса: разобрали ленту, память вернулась в
    пул аллокатора и стоит. Сторож, объявляющий течью это, останавливает
    четырёхчасовой прогон на первом же часе и требует расследования там, где
    расследовать нечего."""
    assert _feed(_watchdog(), [400 * MIB] * 8) is None


def test_an_oscillating_series_is_not_a_leak() -> None:
    """Ряд «вверх-вниз» — это работа с пиками, а не рост без плато. Условие
    сторожа — СТРОГО возрастающие подряд; любое снижение внутри окна разрывает
    цепочку, и это существенно: без строгости течью объявляется всякий
    достаточно широкий размах."""
    values = [300 * MIB, 900 * MIB, 300 * MIB, 900 * MIB, 300 * MIB, 900 * MIB, 300 * MIB]
    assert _feed(_watchdog(), values) is None


def test_a_single_jump_smaller_than_the_limit_is_work_not_a_leak() -> None:
    """Ряд строго возрастает, но суммарно вырос МЕНЬШЕ порога. Разбор большой
    ленты выглядит именно так, и объявлять течью каждый такой подъём — значит
    сделать сторожа неотличимым от помехи: его отключат целиком, и настоящая
    течь пройдёт молча."""
    values = [100 * MIB + step * 32 * MIB for step in range(5)]
    assert _feed(_watchdog(growth_limit_bytes=256 * MIB, growth_samples=5), values) is None


def test_a_window_of_strictly_growing_samples_over_the_limit_is_a_leak() -> None:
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


def test_the_hard_ceiling_trips_regardless_of_the_shape_of_the_series() -> None:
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


def test_an_incomplete_window_is_not_judged_at_all() -> None:
    """Пока замеров меньше `growth_samples`, судить не по чему. Без этого
    правила первый же всплеск на старте прогона (прогрев соединений, чтение
    снимка) даёт «рост подряд» на двух замерах и убивает прогон в первую
    минуту."""
    values = [100 * MIB + step * 512 * MIB for step in range(4)]
    assert _feed(_watchdog(growth_limit_bytes=256 * MIB, growth_samples=5), values) is None


def test_no_ceiling_means_no_ceiling_not_a_ceiling_of_zero() -> None:
    """`--max-rss-mb` не задан — значит потолка нет. Прочитанный как ноль, он
    делал бы неприёмочным ЛЮБОЙ прогон: RSS процесса всегда больше нуля, и
    первый же замер обрывал бы обход."""
    watchdog = _watchdog(max_rss_bytes=None)
    assert _feed(watchdog, [16384 * MIB] * 3) is None


# --------------------------------------------------------------------------
# 3a. Сам цикл замеров: правило применяется ровно в одном месте, и это оно
# --------------------------------------------------------------------------


class _ScriptedRss:
    """Замеры RSS по написанному ряду; `None` после его исчерпания.

    `None` — не заглушка ради удобства, а штатный выход из цикла: `watch()`
    возвращается, когда мерить нечем (`/proc/self/statm` вне Linux). Сцена
    пользуется тем же выходом, чтобы не гонять цикл вечно и не останавливать
    его тем самым `stop`, который она же и проверяет.
    """

    def __init__(self, values: list[int]) -> None:
        self.values = values
        self.taken = 0

    def __call__(self) -> int | None:
        if self.taken >= len(self.values):
            return None
        value = self.values[self.taken]
        self.taken += 1
        return value


def _watching(
    monkeypatch: pytest.MonkeyPatch,
    values: list[int],
    *,
    growth_limit_bytes: int = 256 * MIB,
    growth_samples: int = 5,
) -> MemoryWatchdog:
    """Сторож с подменённым замерщиком и коротким периодом — тот, у которого
    сцена зовёт НАСТОЯЩИЙ `watch()`.

    Ряд отматывается назад после сборки сторожа намеренно: конструктор берёт
    один замер, чтобы узнать, умеет ли система мерить RSS вообще
    (`available`), и без отмотки сцена задавала бы циклу не тот ряд, который
    написала.
    """
    monkeypatch.setattr(acceptance_run, "read_rss_bytes", _ScriptedRss(values))
    watchdog = MemoryWatchdog(
        interval_s=0.001,
        max_rss_bytes=None,
        growth_limit_bytes=growth_limit_bytes,
        growth_samples=growth_samples,
        stop=asyncio.Event(),
    )
    acceptance_run.read_rss_bytes.taken = 0  # type: ignore[attr-defined]
    return watchdog


async def test_the_watch_loop_accumulates_the_samples_it_takes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ПЕРВАЯ половина тела цикла: замер обязан попадать в накопитель.

    Правило роста судит ОКНО последних замеров, то есть читает ровно этот
    накопитель. Выключенный накопитель не ломает ничего видимого: сторож
    продолжает крутиться, печатать строки в лог и никогда ничего не находить —
    течь просто перестаёт останавливать прогон. Сцены, заполняющие `samples`
    руками, этого не видят по построению: они проверяют правило в обход
    единственного места, где оно применяется.
    """
    values = [400 * MIB, 401 * MIB, 402 * MIB]
    watchdog = _watching(monkeypatch, values)

    await watchdog.watch()

    assert [rss for _, rss in watchdog.samples] == values
    assert all(elapsed >= 0.0 for elapsed, _ in watchdog.samples)
    assert watchdog.tripped_reason is None
    assert not watchdog._stop.is_set(), "плоский ряд остановил прогон"


async def test_the_watch_loop_stops_the_run_on_a_growing_series(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ВТОРАЯ половина тела цикла: приговор обязан выноситься и доходить до
    `stop`.

    Замена приговора на `None` — самая тихая из возможных поломок сторожа:
    замеры накапливаются, лог полон строк «RSS … МиБ», прогон идёт до конца, и
    единственное, чего больше не происходит, — остановки по течи. Проверяется
    оба следа сразу: названная причина (её человек прочитает в логе) и
    выставленный `stop` (по нему обход возвращает потолок «память»).
    """
    values = [100 * MIB + step * 64 * MIB for step in range(5)]
    watchdog = _watching(monkeypatch, values, growth_limit_bytes=256 * MIB, growth_samples=5)

    await watchdog.watch()

    assert watchdog.tripped_reason is not None
    assert "рост RSS без плато" in watchdog.tripped_reason
    assert watchdog._stop.is_set(), "течь названа, но обход о ней не узнал"
    assert len(watchdog.samples) == 5


# --------------------------------------------------------------------------
# 3b. Лимит памяти контейнера: единственная строка отчёта, ради которой
# функция написана, — и четыре способа напечатать в ней неправду
# --------------------------------------------------------------------------


def _cgroup_file(tmp_path: Path, name: str, content: str) -> Path:
    path = tmp_path / name
    path.write_text(content, encoding="ascii")
    return path


def test_the_container_limit_is_read_from_the_first_file_that_carries_one(
    tmp_path: Path,
) -> None:
    """Обычный случай: v2 нет, лимит лежит в v1 — читается он, а не «лимита
    нет». Отсутствие файла — это «спроси следующий», а не ответ."""
    absent = tmp_path / "memory.max"
    v1 = _cgroup_file(tmp_path, "memory.limit_in_bytes", "2147483648\n")

    assert container_memory_limit_bytes([absent, v1]) == 2147483648


def test_the_word_max_means_the_container_has_no_limit(tmp_path: Path) -> None:
    """cgroup v2 без лимита пишет слово `max`. Прочитанное как число, оно
    уронило бы разбор; прочитанное как «лимит есть», превратило бы отчёт в
    ложь противоположного знака."""
    v2 = _cgroup_file(tmp_path, "memory.max", "max\n")

    assert container_memory_limit_bytes([v2]) is None


def test_a_cgroup_v1_sentinel_is_not_a_limit_of_eight_exabytes(tmp_path: Path) -> None:
    """cgroup v1 без лимита отдаёт заведомо огромное число, а не слово. Взятое
    за чистую монету, оно напечатало бы «Лимит памяти контейнера: 8388608.00
    ГиБ» — строку, которая выглядит осмысленной и означает ровно обратное."""
    v1 = _cgroup_file(tmp_path, "memory.limit_in_bytes", "9223372036854771712\n")

    assert container_memory_limit_bytes([v1]) is None


def test_no_cgroup_files_at_all_means_no_limit(tmp_path: Path) -> None:
    """Вне Linux (разработка идёт на macOS) файлов нет вовсе. Это законный
    `None`, и он же — единственный случай, в котором строка «НЕ НАЛОЖЕН»
    правдива."""
    assert container_memory_limit_bytes([tmp_path / "нет-такого", tmp_path / "и-такого"]) is None


def test_the_limit_is_read_by_the_default_paths_when_none_are_given(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Умолчание — не украшение сигнатуры: прод-путь зовёт функцию БЕЗ
    аргумента, и сцены выше проверяли бы разбор, оставив пути непроверенными.
    Здесь подменяются сами умолчания — то, чем функция пользуется в бою."""
    limit = _cgroup_file(tmp_path, "memory.max", "1073741824\n")
    monkeypatch.setattr(acceptance_run, "CGROUP_LIMIT_PATHS", (limit,))

    assert acceptance_run.container_memory_limit_bytes() == 1073741824


def test_the_default_paths_ask_cgroup_v2_before_v1() -> None:
    """Сами умолчания — то единственное, чего сцена выше не проверяет: она их
    подменяет.

    Проверяемо здесь ровно два утверждения, и оба — правила, а не буквы:
    спрашиваются файлы cgroup (абсолютные пути внутри `/sys/fs/cgroup`, а не
    что-нибудь по соседству), и v2 спрашивается ПЕРВЫМ — в системе с обоими
    интерфейсами действует он, и порядок наоборот напечатал бы в отчёте
    недействующий лимит v1.

    ИМЯ ФАЙЛА СЦЕНА ЛОВИТ, и это стоит сказать прямо: раньше здесь стояло
    обратное («опечатку в имени поймать нечем»), и утверждение это опровергалось
    тремя строками ниже — `memory.max` в `paths[0].name` падает от
    `memory.maxx` ровно так, как и должно. Неверный комментарий тут дороже
    отсутствующего: он приглашает следующего снять работающее утверждение как
    ничего не проверяющее.

    Аргумент «вторая копия той же строки» верен для ПОЛНОГО пути и неверен для
    ИМЕНИ: имя переживает и вложенный срез cgroup, и иной корень в другом
    рантайме, а опечатку в нём — нет. Поэтому сверяется имя, а не путь целиком.

    Чего сцена действительно не ловит: промежуточный сегмент пути. Строка
    `/sys/fs/cgroup/memory/memory.max` прошла бы все утверждения здесь, а на
    cgroup v2 такого файла нет. Разработка идёт на macOS, где `/sys/fs/cgroup`
    нет вовсе, и различить эти два пути можно только на Linux. Действующий путь
    подтверждён прогоном в контейнере (`memory.max = 2147483648`,
    `memory.swap.max = 0`), то есть замером, а не сюитой.
    """
    paths = acceptance_run.CGROUP_LIMIT_PATHS

    assert len(paths) == 2
    for path in paths:
        assert path.is_absolute(), f"путь к лимиту cgroup не абсолютный: {path}"
        assert str(path).startswith("/sys/fs/cgroup/"), f"это не файл cgroup: {path}"
    assert paths[0].name == "memory.max", (
        f"первым спрашивается {paths[0]}: в системе с обоими интерфейсами "
        "действует лимит cgroup v2, и прочитанный первым v1 напечатал бы в "
        "отчёте недействующее число"
    )
    assert paths[1].name == "memory.limit_in_bytes"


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
) -> None:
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
) -> None:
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
) -> None:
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


async def test_the_round_ceiling_ends_the_run_without_convergence(brisk_settings: Settings) -> None:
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
) -> None:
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
) -> None:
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


def test_a_hung_run_is_killed_by_the_time_bomb_instead_of_hanging_forever() -> None:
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


def test_a_run_stopped_by_a_ceiling_publishes_no_numbers_at_all() -> None:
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


def test_an_empty_journal_is_said_out_loud_instead_of_printed_as_zeros() -> None:
    """Пустое окно — это «считать нечего», а не «доля равна нулю». Нули на
    пустых данных читаются как измеренный провал там, где измерения не
    было."""
    text = format_report(_outcome())

    assert "Решений в журнале нет" in text
    assert "download_success_rate" not in text
    assert "ЗНАМЕНАТЕЛЬ СОСТАВЛЕН" not in text


def test_a_measured_run_publishes_all_three_numbers_together() -> None:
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


def test_attempts_per_page_is_printed_without_a_verdict() -> None:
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


def test_the_json_report_and_the_text_report_carry_the_same_numbers() -> None:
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


def test_a_run_stopped_by_a_ceiling_publishes_no_numbers_in_json_either() -> None:
    """ДВОЙНИК текстовой сцены, и он нужен отдельно. Правило «оборванный прогон
    чисел не предъявляет» действует в JSON СВОИМ ветвлением, а не порядком
    вызовов у `main`: сегодня `main` считает метрику только при несработавшем
    потолке, то есть `rate` при обрыве и так пуст, — но это свойство ОДНОГО
    вызывающего. Второй (сравнение двух прогонов, шаг 6 методики) получил бы
    JSON с числами по оборванному прогону, и они выглядели бы обычными, потому
    что в JSON слова «потолок» никто глазами не читает."""
    stopped = _outcome(
        drain=DrainResult(
            rounds=42, claimed=90, settled=88, quiet_rounds=0, converged=False, ceiling="время"
        ),
        since=STARTED,
        until=FINISHED,
        rate=RATE,
        by_source=[
            SourceDownloadRate(
                source_id=uuid.UUID(int=7),
                source_name="Источник оборванного прогона",
                pages_taken=10,
                pages_settled=4,
                value=0.4,
                attempts=12,
                share_of_denominator=1.0,
            )
        ],
    )

    payload = report_as_json(stopped)

    assert payload["ceiling"] == "время"
    assert "download_success_rate" not in payload, (
        "оборванный прогон предъявил долю в JSON: занижённое число, "
        "положенное рядом с ключом ceiling, всё равно останется числом"
    )
    assert "by_source" not in payload, (
        "разбивка по источникам оборванного прогона занижена ровно так же, "
        "как и общая доля, — и печатать её порознь тем более нельзя"
    )


def test_the_threshold_in_the_header_is_the_constant_not_a_literal() -> None:
    """Порог печатается в заголовке первого числа и ОТДЕЛЬНО считается для
    вердикта строкой ниже. Литерал в заголовке разъезжается с константой молча:
    отчёт напечатал бы «порог ≥ 0,80» и следом «порог взят: нет» при доле 0,85,
    и читалось бы это как ошибка счёта, а не как ошибка печати.

    Сцена читает напечатанное число ОБРАТНО в float, а не сравнивает строку со
    строкой: сравнение с `f"{DOWNLOAD_SUCCESS_THRESHOLD:.2f}"` было бы второй
    копией того же выражения и разъехалось бы вместе с ним."""
    text = format_report(_measured_outcome())

    printed = re.search(r"ДОЛЯ УСПЕШНЫХ СКАЧИВАНИЙ \(порог ≥ (?P<threshold>[0-9,]+)\)", text)
    assert printed is not None, "в заголовке первого числа нет порога"
    assert float(printed["threshold"].replace(",", ".")) == DOWNLOAD_SUCCESS_THRESHOLD, (
        f"в заголовке напечатан порог {printed['threshold']!r}, а вердикт выносится "
        f"по {DOWNLOAD_SUCCESS_THRESHOLD}"
    )


@pytest.mark.parametrize(
    ("value", "verdict"),
    [(0.95, "да"), (0.85, "нет")],
)
def test_the_verdict_on_the_threshold_is_said_in_russian_not_in_python(
    value: float, verdict: str
) -> None:
    """`True`/`False` — питоновский литерал в русском отчёте. Отчёт читает
    заказчик, и он целиком переносится в документ приёмки: строка «порог взят:
    True» посреди «страниц взято» и «размер подмножества» читается как след
    отладки, а не как вердикт. Обе стороны проверяются одной сценой — вердикт,
    у которого одно значение по-русски, а второе `False`, ничем не лучше."""
    outcome = _measured_outcome()
    outcome.rate = dataclasses.replace(RATE, value=value)

    text = format_report(outcome)

    assert f"порог взят:             {verdict}" in text
    verdict_line = next(line for line in text.splitlines() if "порог взят" in line)
    assert "True" not in verdict_line and "False" not in verdict_line, (
        f"вердикт напечатан питоновским литералом: {verdict_line!r}"
    )


GENERIC_BY_SOURCE = [
    SourceGenericShare(
        source_id=uuid.UUID(int=1), source_name="Шумный источник", generic=5, total=8, share=5 / 8
    ),
    SourceGenericShare(
        source_id=uuid.UUID(int=2), source_name="Тихий источник", generic=1, total=9, share=1 / 9
    ),
    SourceGenericShare(source_id=None, source_name=None, generic=1, total=3, share=1 / 3),
]
"""Разбивка обобщённых исходов: два названных источника и строка решений БЕЗ
источника. Сумма — 7 из 20, ровно то, что стоит в `generic_counts` ниже."""

_BREAKDOWN_ROW = re.compile(
    r"^ {8}(?P<name>.+?)\s+(?P<generic>\d+) из\s+(?P<total>\d+)\s+(?P<share>[0-9.]+)$",
    re.MULTILINE,
)


def _outcome_with_generic_breakdown() -> RunOutcome:
    outcome = _measured_outcome()
    outcome.generic_share = 7 / 20
    outcome.generic_counts = (7, 20)
    outcome.generic_by_source = GENERIC_BY_SOURCE
    return outcome


def test_the_generic_outcome_breakdown_is_printed_and_sums_to_the_total() -> None:
    """Бриф требовал разбивку обобщённых исходов по источникам дважды, и вопрос,
    на который она отвечает, — «ЧЬЯ ЭТО ПОЛОМКА» (шаг 6 методики): размазанная
    ровным слоем доля указывает на наш загрузчик, сосредоточенная в двух-трёх
    источниках — на эти сайты. Общая цифра этого не различает вовсе.

    Сходимость проверяется по НАПЕЧАТАННОМУ, а не по полям объекта: разбивка,
    не сходящаяся с цифрой над ней, — это два опубликованных числа, которые
    противоречат друг другу, и выбирать между ними будет читатель отчёта.
    Строка решений без источника входит в сумму наравне с остальными: именно
    её отбрасывание и было бы самым естественным способом сумму развалить."""
    text = format_report(_outcome_with_generic_breakdown())

    rows = _BREAKDOWN_ROW.findall(text)
    assert len(rows) == len(GENERIC_BY_SOURCE), f"разбивка напечатана не целиком: {rows}"
    assert sum(int(row[1]) for row in rows) == 7
    assert sum(int(row[2]) for row in rows) == 20
    assert "generic_outcome_share = 0.3500   (7 из 20" in text
    assert "БЕЗ ИСТОЧНИКА" in text, (
        "строка решений без источника не напечатана: сумма разбивки перестала "
        "сходиться с общей цифрой, а отчёт этого не показывает"
    )
    assert "Шумный источник" in text and "Тихий источник" in text


def test_the_generic_outcome_breakdown_travels_in_the_json_report_too() -> None:
    """Сравнение двух прогонов (шаг 6 методики) делается по JSON, и вопрос
    «чья это поломка» задают именно ему: глазами по восьмидесяти строкам
    текста два прогона не сравнивают. Строка без источника несёт `null`, а не
    выдуманный идентификатор."""
    payload = report_as_json(_outcome_with_generic_breakdown())

    rows = payload["generic_outcome_share_by_source"]
    assert [row["generic"] for row in rows] == [5, 1, 1]
    assert [row["total"] for row in rows] == [8, 9, 3]
    assert sum(row["generic"] for row in rows) == 7
    assert sum(row["total"] for row in rows) == 20
    assert rows[-1]["source_id"] is None and rows[-1]["source_name"] is None
    assert rows[0]["source_id"] == str(uuid.UUID(int=1))


# --------------------------------------------------------------------------
# 8. `main(argv)` целиком: своя эфемерная база, замощённая сеть
# --------------------------------------------------------------------------
#
# ПОЧЕМУ БАЗА СВОЯ, А НЕ ОБЩАЯ ФИКСТУРА `session`. Та сессия savepoint-
# изолирована и в конце теста откатывается — то есть держит внутри себя всё,
# что тест написал. `main` открывает СВОЙ движок по `settings.database_url` и
# коммитит по-настоящему; его строки не откатились бы вместе с сессией и
# достались бы соседним тестам сюиты. Поэтому у сцен этого раздела своя
# эфемерная база, поднимаемая тем же провижинингом, что и общая
# (`tests/db_provisioning.py`), и чистая перед каждой сценой.

LABEL = "приёмка-сцены"
REACHABLE_HOSTS = ("alpha.example", "beta.example")
REJECTED_HOST = "gamma.example"

SCENE_DOCUMENT = textwrap.dedent(
    """\
    # Достижимое подмножество: выписка сцены

    Из 3 записей реестра пригодны к машинному сбору **3 машинных источника**.

    **Достижимое подмножество — 2 источника:** 2 ленты и 0 программных
    интерфейсов, на **2** различных хостах.

    ## Кто не вошёл и почему

    | Источник | Причина |
    |---|---|
    | https://gamma.example/ | точка входа ответила 403 — защита от роботов |
    """
)
"""Выписка для человека той же формы, что настоящая, но о трёх источниках.

Числа здесь не декоративны: сверка носителей (`verify_carriers`) сравнивает с
ними состав снимка ПОИМЁННО и по типам, и сцена испорченного документа портит
ровно одно из них."""


def _feed_of(host: str) -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        f"<title>Лента {host}</title>"
        f"<id>https://{host}/feed/</id>"
        "<updated>2026-08-12T00:00:00Z</updated>"
        "<entry>"
        "<title>Единственная статья</title>"
        f'<link href="https://{host}/article" rel="alternate"/>'
        f"<id>https://{host}/article</id>"
        "<published>2026-08-12T00:00:00Z</published>"
        "</entry>"
        "</feed>"
    ).encode()


def _article_of(host: str) -> bytes:
    return (
        "<!doctype html><html lang='ru'><head><title>Статья</title></head>"
        f"<body><article><h1>Статья {host}</h1>"
        "<p>Текст статьи, которого хватает на извлечение и на публикацию.</p>"
        "</article></body></html>"
    ).encode()


class _Network:
    """Замощённая сеть: маршруты по ТОЧНОМУ адресу и запись каждого запроса.

    Незамощённый адрес отдаёт 404, а не исключение, и это решение: сцене нужно
    отличать «сходил не туда» от «не сходил вовсе», а список `requests` хранит
    оба случая одинаково — по нему сцена и утверждает, что прогон не выходил за
    пределы вымышленных хостов.
    """

    def __init__(self) -> None:
        self.routes: dict[str, tuple[str, bytes]] = {}
        for host in REACHABLE_HOSTS:
            self.routes[f"https://{host}/robots.txt"] = ("text/plain", b"User-agent: *\nAllow: /\n")
            self.routes[f"https://{host}/feed/"] = (
                "application/atom+xml; charset=utf-8",
                _feed_of(host),
            )
            self.routes[f"https://{host}/article"] = ("text/html; charset=utf-8", _article_of(host))
        self.requests: list[str] = []

    def _handle(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requests.append(url)
        route = self.routes.get(url)
        if route is None:
            return httpx.Response(
                404,
                content="адрес не замощён сценой".encode(),
                headers={"content-type": "text/plain"},
            )
        content_type, body = route
        return httpx.Response(200, content=body, headers={"content-type": content_type})

    def client(self, settings: Settings) -> httpx.AsyncClient:
        """Замена `acceptance_run.make_http_client`. Клиент собирается ТОЙ ЖЕ
        прод-фабрикой, только поверх смоделированного транспорта: иначе сцена
        проверяла бы прогон с клиентом, у которого другие таймауты и другое
        отношение к редиректам, чем у боевого."""
        return make_http_client(settings, transport=httpx.MockTransport(self._handle))


@pytest.fixture(scope="module")
def run_database() -> Iterator[str]:
    """Эфемерная база под сцены `main`, мигрированная на head и удаляемая
    после раздела. Отдельная от общей `migrated_database` по причине,
    записанной над этим разделом."""
    base_url = str(get_settings().test_database_url)
    admin_url = maintenance_url(base_url)
    name = generate_database_name()

    asyncio.run(create_database(admin_url, name))
    url = build_database_url(base_url, name)
    config = Config("alembic.ini")
    config.set_main_option("sqlalchemy.url", url)
    try:
        command.upgrade(config, "head")
        yield url
    finally:
        asyncio.run(drop_database(admin_url, name))


_FROZEN_TABLES = ("reachable_subset", "reachable_subset_member")
"""Таблицы замороженного снимка достижимого подмножества — те самые, по
которым этот раздел считает знаменатель приёмочной метрики.

Их защищают четыре триггера (`UPDATE`/`DELETE` — ревизии 0014 и 0016,
`TRUNCATE` — 0017), и `_wipe` обязана снять их с себя ПОИМЁННО, а не
вычислением из `pg_trigger`: вычисленный список снимал бы и любую защиту,
какая заведётся впредь, ни разу об этом не сказав."""


async def _wipe(engine: AsyncEngine) -> None:
    """Чистая база перед сценой — не гигиена, а предмет: половина сцен этого
    раздела как раз про то, ЧТО прогон делает с непустой базой.

    ОБХОД ЗАМОРОЗКИ СНИМКА НАЗВАН ВСЛУХ, И ЭТО НЕ УХУДШЕНИЕ. Снимок
    достижимого подмножества неизменяем схемой: `UPDATE` и `DELETE` по
    `reachable_subset` и `reachable_subset_member` отбивает триггер (ревизии
    0014 и 0016). Значит уборка не могла чистить их `DELETE`'ом и чистила
    `TRUNCATE`'ом — то есть держалась на том, что построчные триггеры
    `TRUNCATE` не видят вовсе. Ревизия 0017 эту дыру закрыла, и закрыла по
    делу: именно ею состав снимка стирался одним оператором без ошибки, а под
    сохранной меткой — ключом, которым приёмочный прогон и выбирает
    знаменатель, — вписывался другой состав.

    Сценам этого раздела пустая база нужна по-настоящему, поэтому обход
    остаётся; меняется то, что он ПЕРЕСТАЁТ БЫТЬ МОЛЧАЛИВЫМ. `DISABLE TRIGGER
    USER` на две названные таблицы вокруг одного оператора — это сказанное
    вслух «здесь я снимаю заморозку», тогда как прежний `TRUNCATE` выглядел
    уборкой, а работал подменой состава.

    ПОЧЕМУ `USER`, А НЕ `ALL`: `ALL` снял бы заодно системные триггеры внешних
    ключей, и уборка перестала бы спотыкаться о нарушенные связи — вот это
    было бы настоящим ослаблением.

    ПОЧЕМУ БЕЗ `try/finally`: `DISABLE`, `TRUNCATE` и `ENABLE` идут в ОДНОЙ
    транзакции (`engine.begin()`), а `ALTER TABLE` в PostgreSQL
    транзакционен, — упавшая уборка откатывает вместе с собой и снятие
    триггеров, оставить базу без защиты она не может. `finally` же возвращал
    бы их в уже отравленной транзакции и подменил бы настоящую причину отказа
    вторичной ошибкой.
    """
    async with engine.begin() as connection:
        names = (
            (
                await connection.execute(
                    sa.text(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                        "AND tablename <> 'alembic_version'"
                    )
                )
            )
            .scalars()
            .all()
        )
        if names:
            listed = ", ".join(f'"{name}"' for name in names)
            # Пересечение, а не весь список: на базе, где снимка ещё нет,
            # `ALTER TABLE` по несуществующей таблице уронил бы уборку.
            frozen = [table for table in _FROZEN_TABLES if table in names]
            for table in frozen:
                await connection.execute(sa.text(f'ALTER TABLE "{table}" DISABLE TRIGGER USER'))
            await connection.execute(sa.text(f"TRUNCATE {listed} RESTART IDENTITY CASCADE"))
            for table in frozen:
                await connection.execute(sa.text(f'ALTER TABLE "{table}" ENABLE TRIGGER USER'))


@pytest_asyncio.fixture
async def run_engine(run_database: str) -> AsyncIterator[AsyncEngine]:
    engine = make_engine(run_database)
    await _wipe(engine)
    yield engine
    await engine.dispose()


@dataclasses.dataclass(frozen=True)
class _Scene:
    """Всё, что нужно сцене, чтобы позвать `main`: настройки с адресом своей
    базы, выписка на диске и сама база для вопросов после прогона."""

    settings: Settings
    document: Path
    engine: AsyncEngine
    network: _Network


@pytest_asyncio.fixture
async def scene(run_engine: AsyncEngine, run_database: str, tmp_path: Path) -> _Scene:
    """Реестр из трёх источников, снимок «приёмка-сцены» и согласованная с ним
    выписка. Два источника достижимы, один отвергнут — таблица невошедших не
    имеет права быть пустой, и это требование разбора выписки, а не сцены."""
    maker = async_sessionmaker(bind=run_engine, expire_on_commit=False)
    async with maker() as session:
        reachable = [
            await acceptance_data.make_source(session, f"https://{host}/")
            for host in REACHABLE_HOSTS
        ]
        rejected = await acceptance_data.make_source(session, f"https://{REJECTED_HOST}/")
        await acceptance_data.create_subset(
            session, LABEL, reachable=reachable, unreachable=[rejected]
        )
        await session.commit()

    document = tmp_path / "выписка.md"
    document.write_text(SCENE_DOCUMENT, encoding="utf-8")
    settings = get_settings().model_copy(
        update={
            "database_url": run_database,
            "blob_root": tmp_path / "blobs",
            # Подменяются ровно три величины времени: сон воркера (боевые пять
            # секунд на тихий круг превратили бы сцену в пятнадцатисекундный
            # тест) и интервал ворот хоста (боевые 2000 мс — это две секунды на
            # каждую страницу сцены). Предмет раздела — порядок шагов `main`, и
            # от длины пауз он не зависит.
            "worker_idle_sleep_s": 0.001,
            "worker_min_sleep_s": 0.001,
            "default_host_interval_ms": 1,
        }
    )
    return _Scene(settings=settings, document=document, engine=run_engine, network=_Network())


@dataclasses.dataclass(frozen=True)
class _Run:
    code: int
    bomb_seconds: list[float]
    out: str
    err: str
    alarm_left_by_main: float
    """Остаток `ITIMER_REAL`, ЗАМЕРЕННЫЙ СРАЗУ ПОСЛЕ возврата `main` и ДО того,
    как сюита вернула себе свой потолок. Единственное окно, в котором видно
    гигиену самого прод-пути: `main` обязан уходить, сняв свою бомбу."""

    @property
    def printed(self) -> str:
        """Всё напечатанное разом: отчёт идёт в stdout, отказы — в stderr, а
        читателю прогона это один поток на экране."""
        return self.out + self.err


async def _run_main(
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *extra: str,
    real_time_bomb: bool = False,
) -> _Run:
    """Зовёт настоящий `main(argv)` с подменёнными по имени модуля бомбой,
    настройками и фабрикой HTTP-клиента.

    Бомба подменяется ПО УМОЛЧАНИЮ, а не только там, где её проверяют: она
    ставит `SIGALRM`, а тем же сигналом pytest сторожит потолок времени на тест
    (`timeout_method = signal` в `pyproject.toml`). Настоящий обработчик бомбы
    выходит из процесса через `os._exit` — сработав внутри сюиты, он убил бы её
    целиком, без отчёта и без teardown. `real_time_bomb=True` берут ровно те
    сцены, чей предмет — сама работа с сигналом.

    ВЫЗОВ ОБЁРНУТ `keeping_the_process_alarm`, и это не гигиена, а предмет
    раздела 0: `main` в своём `finally` обнуляет `ITIMER_REAL`, то есть снимает
    потолок сюиты на хвост теста вместе с его teardown. Обёртка возвращает и
    таймер, и обработчик СРАЗУ после `main` — так что утверждения сцены идут уже
    под потолком, — а остаток, замеренный внутри обёртки, отдаётся сцене полем
    `alarm_left_by_main`. Обёртка здесь не по памяти автора: её наличие у КАЖДОГО
    такого вызова во всём дереве сторожит `tests/test_process_alarm.py`.

    Каждая сцена всё равно ограничивает прогон сама (`--max-rounds`,
    `--max-duration`): не сошедшийся обход обязан упасть утверждением, а не
    досидеть до потолка сюиты.
    """
    bomb_seconds: list[float] = []
    if not real_time_bomb:
        monkeypatch.setattr(acceptance_run, "install_time_bomb", bomb_seconds.append)
    monkeypatch.setattr(acceptance_run, "get_settings", lambda: scene.settings)
    monkeypatch.setattr(acceptance_run, "make_http_client", scene.network.client)

    argv = ["--subset", LABEL, "--document", str(scene.document), *extra]
    with keeping_the_process_alarm():
        code = await acceptance_run.main(argv)
        alarm_left_by_main, _ = signal.getitimer(signal.ITIMER_REAL)

    captured = capsys.readouterr()
    return _Run(
        code=code,
        bomb_seconds=bomb_seconds,
        out=captured.out,
        err=captured.err,
        alarm_left_by_main=alarm_left_by_main,
    )


async def _enqueued(engine: AsyncEngine) -> list[dict[str, object]]:
    """Поставленные задачи — вопросом К БАЗЕ, а не к строке отчёта. «Поставлено
    задач обхода: 2» печатает сам прогон, и сцена, читающая эту строку,
    проверяла бы печать, а не постановку."""
    async with engine.connect() as connection:
        rows = (
            await connection.execute(
                sa.text("SELECT kind, source_id, payload FROM task ORDER BY id")
            )
        ).mappings()
        return [dict(row) for row in rows]


async def test_a_scene_that_called_main_gives_the_suite_its_own_alarm_back(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """СТОРОЖ ВОЗВРАТА ПОТОЛКА (раздел 0), и без него возврат держался бы на
    дисциплине. Сцена, проверяющая «main отработал», зелена и с возвратом, и
    без него: снятый потолок сам по себе не виден ничем — ни кодом возврата, ни
    выводом, — а проявляется только тем, что зависший хвост ЭТОГО теста или его
    teardown некому прервать.

    Приём. Сцена ставит на `SIGALRM` СВОЙ обработчик и взводит СВОЙ таймер с
    заведомым остатком, зовёт `main` — и после возврата спрашивает оба
    состояния. Уберите возврат из `keeping_the_process_alarm` — остаток станет
    нулём (его обнулил `finally` самого `main`), а обработчиком окажется
    `detonate`, то есть `os._exit(2)` на месте потолка сюиты.

    Бомба здесь НАСТОЯЩАЯ (`real_time_bomb=True`) — иначе половина про
    обработчик была бы пустой: подменённая бомба `SIGALRM` не трогает вовсе, и
    сцена сторожила бы только таймер. Взводится она на четыре часа с запасом
    (умолчание `--max-duration`), а прогон обрывается на нулевом круге, так что
    сработать ей не на чем.
    """
    previous_handler = signal.signal(signal.SIGALRM, _sentinel_alarm)
    signal.setitimer(signal.ITIMER_REAL, SENTINEL_ALARM_S)
    try:
        run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0", real_time_bomb=True)
        left, _ = signal.getitimer(signal.ITIMER_REAL)
        handler = signal.getsignal(signal.SIGALRM)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        signal.signal(signal.SIGALRM, previous_handler)

    assert run.code == EXIT_NOT_ACCEPTANCE, f"сцена не дошла до конца main: {run.printed}"
    assert left > 0.0, (
        "после вызова main таймер снят: потолок времени сюиты выключен на "
        "хвост теста и на весь его teardown — ровно та дыра, из-за которой "
        "12.08.2026 зациклившийся pytest дорос до 122 ГиБ"
    )
    assert SENTINEL_ALARM_S - 30.0 < left <= SENTINEL_ALARM_S, (
        f"таймер взведён не тем остатком: {left} с вместо примерно "
        f"{SENTINEL_ALARM_S} с — потолок сюиты подменён чужим сроком"
    )
    assert handler is _sentinel_alarm, (
        f"на SIGALRM остался чужой обработчик ({handler!r}): сработав, "
        "detonate вышел бы из процесса через os._exit и унёс бы всю сюиту "
        "вместо одного красного теста"
    )


async def test_main_disarms_its_own_hard_ceiling_before_it_returns(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """ОБРАТНАЯ сторона раздела 0: возврат потолка сюитой не отменяет
    обязанности `main` убирать за собой.

    `main` взводит бомбу первым же действием и снимает её в `finally`. Не сними
    он её — всякий, кто позвал `main` не из `__main__` (сюита, будущий
    сравнительный прогон шага 6 методики), продолжил бы работу с чужим
    `SIGALRM`, взведённым на четыре часа: `detonate` вышел бы из ЕГО процесса
    кодом 2 в произвольный момент.

    Проверяется в единственном окне, где это ещё видно, — остатком, замеренным
    внутри `keeping_the_process_alarm` сразу после возврата `main` и до того,
    как сюита вернула себе своё. Сторожевой таймер взводится намеренно: без
    него сцена держалась бы на том, что потолок pytest вообще включён, и
    молчаливо проходила бы при запуске без `--timeout`.
    """
    previous_handler = signal.signal(signal.SIGALRM, _sentinel_alarm)
    signal.setitimer(signal.ITIMER_REAL, SENTINEL_ALARM_S)
    try:
        run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        signal.signal(signal.SIGALRM, previous_handler)

    assert run.code == EXIT_NOT_ACCEPTANCE, f"сцена не дошла до конца main: {run.printed}"
    assert run.alarm_left_by_main == 0.0, (
        f"main вернулся, оставив взведённым таймер с остатком "
        f"{run.alarm_left_by_main} с: жёсткий потолок пережил прогон, ради "
        "которого он ставился, и достался вызывающему"
    )


async def test_main_arms_the_time_bomb_with_the_ceiling_plus_the_grace_period(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """ГЛАВНАЯ сцена вызова, и она о случившемся дефекте, а не о гипотезе:
    строка `signal.setitimer` однажды не попала в коммит, и жёсткий потолок
    четырёхчасового прогона был обезврежен целиком. Сторож самой
    `install_time_bomb` тогда остался зелёным — функция была исправна, её
    просто перестали звать.

    Проверяется НЕ ТОЛЬКО факт вызова. Бомба, взведённая на секунду, тоже
    «вызвана»: она убила бы прогон немедленно, и это тот же класс поломки с
    противоположным знаком. Поэтому аргумент сверяется с арифметикой, которую
    он обязан нести, — потолок из командной строки плюс запас на постановку
    задач, — а не с числом, переписанным из кода.
    """
    run = await _run_main(scene, monkeypatch, capsys, "--max-duration", "90m", "--max-rounds", "0")

    assert run.bomb_seconds == [5400.0 + TIME_BOMB_GRACE_S], (
        f"жёсткий потолок времени не взведён либо взведён не тем числом: {run.bomb_seconds}"
    )
    assert parse_duration("90m") == 5400.0


# --------------------------------------------------------------------------
# 8a. ПРОВОДКА аргументов командной строки в тех, кто их исполняет
# --------------------------------------------------------------------------
#
# Сам `drain_queue` и сам `MemoryWatchdog` сторожатся разделами 3 и 4 в обе
# половины. Проверено там, однако, ПРАВИЛО, а не то, с какими числами его
# позвали, — и это ровно тот класс дефекта, который в этой задаче уже случился
# с бомбой, только этажом ниже: функция исправна, её просто позвали не так.
# Подмена `--quiet-rounds` единицей, `--max-duration` миллиардом секунд или
# порога роста RSS чужим числом не роняет ни одной сцены правил: сторож
# по-прежнему сторожит, обход по-прежнему сходится — просто не то и не тогда.
#
# Поэтому здесь подменяются оба потребителя запоминающими обёртками и
# сверяются ЗНАЧЕНИЯ, а не факт вызова. Обёртка зовёт настоящую функцию: сцена
# проверяет проводку, а не заменяет собой прогон.


@dataclasses.dataclass
class _Wiring:
    """Что `main` передал обходу и сторожу памяти, и когда."""

    drain: dict[str, Any] = dataclasses.field(default_factory=dict)
    watchdog: dict[str, Any] = dataclasses.field(default_factory=dict)
    drain_called_at: float = 0.0
    """Момент вызова обхода по тем же часам (`time.monotonic`), которыми
    считается его срок: дедлайн сравнивать с чем-то другим бессмысленно."""


def _intercept_wiring(monkeypatch: pytest.MonkeyPatch) -> _Wiring:
    wiring = _Wiring()
    real_drain = acceptance_run.drain_queue
    real_watchdog = acceptance_run.MemoryWatchdog

    async def recording_drain(**kwargs: Any) -> DrainResult:
        wiring.drain = dict(kwargs)
        wiring.drain_called_at = time.monotonic()
        return await real_drain(**kwargs)

    def recording_watchdog(**kwargs: Any) -> MemoryWatchdog:
        wiring.watchdog = dict(kwargs)
        return real_watchdog(**kwargs)

    monkeypatch.setattr(acceptance_run, "drain_queue", recording_drain)
    monkeypatch.setattr(acceptance_run, "MemoryWatchdog", recording_watchdog)
    return wiring


async def test_the_drain_gets_the_ceilings_that_were_given_on_the_command_line(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Три числа обхода приходят из `argv`, и подмена каждого из них тиха.

    `--quiet-rounds`, прочитанный как единица, объявляет очередь пустой по
    ОДНОМУ тихому кругу — а именно от этого критерий и защищает: между двумя
    кругами задача возвращается в очередь действием сторожа аренды, и одного
    подтверждения мало. `--max-duration`, подменённый миллиардом секунд, снимает
    мягкий потолок целиком: четырёхчасовой прогон превращается в бессрочный, и
    узнают об этом на пятом часу. `--max-rounds` — та же история со счётом.

    Числа берутся НЕумолчальные (7 кругов тишины, 90 минут), иначе сцена не
    отличила бы проводку от литерала, случайно совпавшего с умолчанием.
    """
    wiring = _intercept_wiring(monkeypatch)

    run = await _run_main(
        scene,
        monkeypatch,
        capsys,
        "--quiet-rounds",
        "7",
        "--max-rounds",
        "0",
        "--max-duration",
        "90m",
    )

    assert wiring.drain, "main не позвал drain_queue вовсе"
    assert wiring.drain["quiet_rounds_required"] == 7, (
        f"обходу задано {wiring.drain['quiet_rounds_required']} тихих кругов "
        "вместо семи из командной строки: прогон объявит очередь пустой не тогда"
    )
    assert wiring.drain["max_rounds"] == 0
    left = wiring.drain["deadline_monotonic"] - wiring.drain_called_at
    assert 5400.0 - 5.0 < left <= 5400.0, (
        f"срок обхода отстоит от «сейчас» на {left:.1f} с вместо 5400 с из "
        "--max-duration 90m: мягкий потолок времени собран не из аргумента"
    )
    assert wiring.drain["settings"] is scene.settings
    assert run.code == EXIT_NOT_ACCEPTANCE, f"напечатано: {run.printed}"


@pytest.mark.parametrize(
    ("extra", "ceiling_bytes"),
    [(("--max-rss-mb", "1500"), 1500 * MIB), ((), None)],
    ids=["потолок задан", "потолка нет"],
)
async def test_the_memory_watchdog_is_built_from_the_command_line_not_from_defaults(
    extra: tuple[str, ...],
    ceiling_bytes: int | None,
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Сторож памяти, собранный с чужим порогом, — сторож, который не сработает
    никогда, и молчит он ровно так же, как исправный на здоровом прогоне.
    Мегабайты обязаны превратиться в байты (`--rss-growth-mb 7` — это не «7
    байт» и не «7 гигабайт»), период — доехать без округления, а незаданный
    потолок остаться `None`: прочитанный нулём, он объявил бы неприёмочным
    любой прогон, потому что RSS процесса всегда больше нуля.

    Обе половины разом: с `--max-rss-mb` и без него. Проводка, дающая `None`
    всегда, проходит вторую половину и выключает первую.
    """
    wiring = _intercept_wiring(monkeypatch)

    await _run_main(
        scene,
        monkeypatch,
        capsys,
        "--max-rounds",
        "0",
        "--rss-interval-s",
        "30",
        "--rss-growth-mb",
        "7",
        "--rss-growth-samples",
        "9",
        *extra,
    )

    assert wiring.watchdog, "main не собрал сторожа памяти вовсе"
    assert wiring.watchdog["growth_limit_bytes"] == 7 * MIB, (
        f"порог роста собран как {wiring.watchdog['growth_limit_bytes']} байт "
        f"вместо {7 * MIB}: сторож памяти судит по чужому числу"
    )
    assert wiring.watchdog["growth_samples"] == 9
    assert wiring.watchdog["interval_s"] == 30.0
    assert wiring.watchdog["max_rss_bytes"] == ceiling_bytes


async def test_the_run_ends_with_the_one_stop_event_raised(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Событие остановки у прогона ОДНО, и уходит прогон, подняв его.

    Одно — потому что им сторож памяти останавливает обход: получи они разные
    события, сторож объявлял бы течь в пустоту, а обход досиживал бы прогон до
    конца. Ни одна сцена правил этого не видит — там событие передают руками.

    Поднятое на выходе — потому что `main` останавливает сторожа двумя
    независимыми способами (флаг и отмена задачи), и флаг из них первый: он
    работает и тогда, когда отменять уже нечего, и не зависит от того, в каком
    месте цикла событий сторож находится. Цена мутации, снимающей `stop.set()`,
    невелика (следом идёт `watch.cancel()`), но и цена сцены — одна строка.
    """
    wiring = _intercept_wiring(monkeypatch)

    await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")

    assert wiring.drain["stop"] is wiring.watchdog["stop"], (
        "обход и сторож памяти получили РАЗНЫЕ события остановки: сторож "
        "объявил бы течь, а обход продолжил бы круги"
    )
    assert wiring.watchdog["stop"].is_set(), (
        "прогон закончился, не подняв флаг остановки: сторож памяти остаётся "
        "в неведении о том, что сторожить больше нечего"
    )


async def test_every_enqueued_crawl_task_carries_its_own_crawl_id(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """ВТОРОЙ случившийся дефект: `enqueue_source(source)` без `crawl_id`.
    Задача, не принадлежащая обходу, не рождает строки наблюдения
    (`source_observation`), а третье число приёмки — покрытие подмножества —
    раскладывает молчавшие источники по четырём причинам именно по
    наблюдениям. Без них все они попадают в ветку «не обойдены вовсе», и отчёт
    утверждает про обойденный трижды источник, что до него не дошли. Отчёт при
    этом выглядит заполненным — потому дефект и дожил до прогона.

    Идентификаторы обязаны РАЗЛИЧАТЬСЯ: один общий на все источники — тоже
    мутация, и притом правдоподобная. Он собрал бы наблюдения всех
    шестидесяти источников в один обход, и разбивка покрытия снова считала бы
    не то, что называет.

    Задачи спрашиваются у базы, а не у строки «Поставлено задач обхода: 2».
    """
    await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")

    tasks = await _enqueued(scene.engine)
    assert len(tasks) == len(REACHABLE_HOSTS), (
        f"поставлено {len(tasks)} задач обхода вместо {len(REACHABLE_HOSTS)}"
    )
    crawl_ids = []
    for task in tasks:
        payload = task["payload"]
        assert isinstance(payload, dict)
        crawl_id = payload.get("crawl_id")
        assert crawl_id, f"задача поставлена без crawl_id: {payload}"
        crawl_ids.append(crawl_id)
    assert len(set(crawl_ids)) == len(crawl_ids), (
        f"на все источники поставлен ОДИН обход: {crawl_ids} — наблюдения "
        "шестидесяти источников слились бы в один crawl_id"
    )


async def test_a_ceiling_that_tripped_makes_main_return_code_two(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Потолок обязан доходить до КОДА ВОЗВРАТА, а не только до отчёта.
    Оборванный прогон, вышедший нулём, читается вызывающим (CI, человек,
    следующий шаг методики) как сошедшийся: числа в отчёте занижены
    систематически — каждый недоделанный адрес засчитан неудачей, — и слово
    «потолок» в тексте этого не отменяет.

    Потолок берётся детерминированный: `--max-rounds 0` срабатывает ДО первого
    круга, то есть сцена не зависит ни от скорости машины, ни от того, успел ли
    обход что-нибудь сделать.
    """
    run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")

    assert run.code == EXIT_NOT_ACCEPTANCE, (
        f"оборванный прогон вышел кодом {run.code}; напечатано: {run.printed}"
    )
    assert "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ" in run.printed
    assert "круги" in run.printed


async def test_a_document_that_disagrees_with_the_snapshot_stops_before_a_single_task(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Порядок шагов жёсткий: сверка носителей ДО постановки задач. Сверка,
    сделанная после обхода, ничем не отличается от подогнанной, а несошедшаяся
    сверка после обхода означала бы вдобавок испорченную базу — повторить
    прогон было бы уже негде (§5 методики).

    Поэтому проверяется не только код возврата, но и ПУСТАЯ ОЧЕРЕДЬ: отказ,
    успевший поставить хоть одну задачу, оставляет за собой обращения к чужим
    сайтам и строки журнала.
    """
    old, new = "подмножество — 2 источника:", "подмножество — 3 источника:"
    assert old in SCENE_DOCUMENT, "сцена промахнулась мимо текста выписки и портит пустоту"
    scene.document.write_text(SCENE_DOCUMENT.replace(old, new), encoding="utf-8")

    run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")

    assert run.code == EXIT_SETUP_FAILED, f"напечатано: {run.printed}"
    assert "достижимых источников" in run.printed, (
        "отказ не назвал расхождения — сверка отказала не по тому, что сцена испортила"
    )
    assert await _enqueued(scene.engine) == [], (
        "несошедшаяся сверка носителей успела поставить задачи: прогон начался "
        "там, где он не имел права начаться"
    )


EMPTY_LABEL = "приёмка-сцены-без-достижимых"

EMPTY_SUBSET_DOCUMENT = textwrap.dedent(
    """\
    # Достижимое подмножество: выписка сцены с пустым подмножеством

    Из 3 записей реестра пригодны к машинному сбору **3 машинных источника**.

    **Достижимое подмножество — 0 источников:** 0 лент и 0 программных
    интерфейсов, на **0** различных хостах.

    ## Кто не вошёл и почему

    | Источник | Причина |
    |---|---|
    | https://alpha.example/ | точка входа ответила 403 — защита от роботов |
    | https://beta.example/ | точка входа ответила 403 — защита от роботов |
    | https://gamma.example/ | точка входа ответила 403 — защита от роботов |
    """
)
"""Выписка, СОГЛАСОВАННАЯ с пустым подмножеством: замер отверг все три
источника. Сцена ниже нарочно проходит сверку носителей целиком — предмет у
неё следующий шаг, и подделать его отказом сверки значило бы проверить не то."""


async def test_a_snapshot_without_a_single_reachable_source_refuses_to_run(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Пустое подмножество — это НЕ прогон с нулевым результатом.

    Сняв отказ, прогон идёт дальше по нулю источников: ставит ноль задач,
    сходится на первых же тихих кругах (очередь и правда пуста), доходит до
    метрики — и печатает пустоту как результат приёмочного прогона. Отличить
    такой отчёт от честного «источники молчали» по бумаге нельзя: числа в нём
    отсутствуют одинаково.

    Отказ обязан быть кодом 1: прогон не начался, задач не поставлено, база
    осталась свежей — повторить можно на ней же, исправив снимок. Проверяется
    и то, и другое: код и пустая очередь.

    Обратная половина — `test_a_fresh_database_lets_the_run_start`: непустой
    снимок задачи ставит. Порознь эти две сцены ничего не стоят, вместе они
    описывают развилку целиком.
    """
    maker = async_sessionmaker(bind=scene.engine, expire_on_commit=False)
    async with maker() as session:
        sources = list((await session.execute(sa.select(Source).order_by(Source.name))).scalars())
        assert len(sources) == 3, "сцена промахнулась мимо реестра фикстуры"
        await acceptance_data.create_subset(session, EMPTY_LABEL, unreachable=sources)
        await session.commit()
    document = scene.document.parent / "выписка-пустого-подмножества.md"
    document.write_text(EMPTY_SUBSET_DOCUMENT, encoding="utf-8")

    run = await _run_main(
        scene,
        monkeypatch,
        capsys,
        "--subset",
        EMPTY_LABEL,
        "--document",
        str(document),
        "--max-rounds",
        "0",
    )

    assert "сошлись, расхождений нет" in run.printed, (
        f"сверка носителей не прошла — сцена отказала не тем шагом: {run.printed}"
    )
    assert run.code == EXIT_SETUP_FAILED, (
        f"прогон по пустому подмножеству вышел кодом {run.code} вместо "
        f"{EXIT_SETUP_FAILED}: он пошёл по нулю источников и напечатал "
        f"пустоту как результат. Напечатано: {run.printed}"
    )
    assert "нет достижимых источников" in run.printed
    assert EMPTY_LABEL in run.printed, "отказ не назвал снимок, в котором нечего обходить"
    assert await _enqueued(scene.engine) == [], "отказ по пустому снимку успел поставить задачи"


# --------------------------------------------------------------------------
# 8b. Свежесть базы (§5 методики) — вопрос, а не пожелание в документе
# --------------------------------------------------------------------------


async def _write_a_decision_of_a_previous_run(engine: AsyncEngine) -> None:
    """Одна строка решения — ровно то, чем отличается база после прогона от
    базы после миграций."""
    maker = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with maker() as session:
        await acceptance_data.attempts(
            session, None, "https://alpha.example/статья-прошлого-прогона", [Outcome.ACCEPTED]
        )
        await session.commit()


async def test_a_fresh_database_lets_the_run_start(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Обратная половина проверки свежести, и без неё остальные две ничего не
    стоят: сторож, отказывающий всегда, тоже «отказывает на грязной базе».
    Признак начала прогона — поставленные задачи, а не текст на экране."""
    run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")

    assert len(await _enqueued(scene.engine)) == len(REACHABLE_HOSTS)
    assert "НЕ СВЕЖАЯ" not in run.printed
    assert "ПРЕДУПРЕЖДЕНИЕ" not in run.printed


async def test_a_database_with_a_decision_from_a_previous_run_refuses_to_start(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """§5 методики называет второй проход по той же базе самым дорогим
    нарушением порядка: ворота стадии GATE отсеют уже разобранные адреса своим
    решением, в знаменатель Р9 не входящим, знаменатель составят одни прошлые
    неудачи, и метрика покажет почти ноль ПО ИСПРАВНОМУ КОДУ. Разбирать такое
    число будут как поломку загрузчика.

    Том `pgdata_acceptance` именованный и переживает прогон намеренно — то
    есть на втором запуске база НЕ свежая по умолчанию, и спросить её об этом
    некому, кроме самого прогона.

    Отказ обязан быть ДО постановки задач: код 1 означает «прогон не начался,
    базу можно переиспользовать», и отказ, успевший что-то записать, врал бы
    этим кодом.
    """
    await _write_a_decision_of_a_previous_run(scene.engine)

    run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0")

    assert run.code == EXIT_SETUP_FAILED, f"напечатано: {run.printed}"
    assert await _enqueued(scene.engine) == [], "прогон на грязной базе успел поставить задачи"
    assert "§5" in run.printed, "отказ не назвал раздел методики, по которому он отказывает"
    assert "знаменатель" in run.printed, (
        "отказ не сказал, ЧЕМ именно грязная база испортит число, — а без этого "
        "он читается как придирка, и его снимут флагом не глядя"
    )
    assert "--allow-dirty-database" in run.printed


async def test_the_dirty_database_flag_permits_the_run_but_says_so_out_loud(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Флаг для осознанного случая обязан ПРЕДУПРЕЖДАТЬ, а не молча разрешать.
    Молчаливое разрешение — это тот же прогон по грязной базе, только теперь
    ещё и с ощущением, что его кто-то проверил: число уедет в документ приёмки
    без единой пометки о том, что оно занижено."""
    await _write_a_decision_of_a_previous_run(scene.engine)

    run = await _run_main(scene, monkeypatch, capsys, "--max-rounds", "0", "--allow-dirty-database")

    assert len(await _enqueued(scene.engine)) == len(REACHABLE_HOSTS), (
        "флаг не пустил прогон дальше проверки свежести"
    )
    assert "ПРЕДУПРЕЖДЕНИЕ" in run.printed
    assert "НЕ является" in run.printed


# --------------------------------------------------------------------------
# 8c. Сквозной прогон: обход по замощённой сети и коды возврата ПОСЛЕ него
# --------------------------------------------------------------------------


async def test_a_label_that_vanished_after_the_crawl_is_not_a_run_that_never_started(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Разница между кодами 1 и 2 — не оттенок: код 1 означает, что базу можно
    переиспользовать, код 2 — что нельзя. Метка подмножества, исчезнувшая
    МЕЖДУ сверкой носителей и снятием метрики, попадается уже ПОСЛЕ обхода:
    задачи поставлены, решения в журнале, база больше не свежая. Оператор,
    прочитавший там «прогон не начался», запустит повтор на грязной базе и
    получит «почти ноль по исправному коду» (§5) — то есть неверный код
    возврата здесь ведёт прямиком в самую дорогую ошибку методики.

    Ветка недостижима штатно (сверка выше уже подтвердила снимок по этой же
    метке), поэтому она и вносится подменой: `download_success_rate`
    вызывается `measure` по имени модуля.

    Сцена заодно — единственная, где обход идёт НАСТОЯЩИМИ кругами по
    замощённой сети: до подменённой метрики прогон обязан дойти сам, сойтись и
    не выйти при этом за пределы вымышленных хостов.
    """

    async def vanished(*args: object, **kwargs: object) -> None:
        raise UnknownSubsetError(f"снимок {LABEL!r} базе неизвестен")

    monkeypatch.setattr(acceptance_run, "download_success_rate", vanished)

    run = await _run_main(
        scene,
        monkeypatch,
        capsys,
        "--quiet-rounds",
        "1",
        "--max-rounds",
        "32",
        "--max-duration",
        "20s",
    )

    assert run.code == EXIT_NOT_ACCEPTANCE, (
        f"прогон, дошедший до метрики, вышел кодом {run.code}: код 1 сказал бы "
        f"оператору, что базу можно переиспользовать. Напечатано: {run.printed}"
    )
    assert run.code != EXIT_SETUP_FAILED
    assert "НЕ СВЕЖАЯ" in run.printed, (
        "отказ не сказал главного — что база после обхода уже не свежая и "
        "повтор возможен только на новой"
    )
    assert scene.network.requests, "обход не сделал ни одного запроса — сцена проверяет не то"
    outsiders = [
        url
        for url in scene.network.requests
        if not any(url.startswith(f"https://{host}/") for host in REACHABLE_HOSTS)
    ]
    assert outsiders == [], f"прогон постучался мимо вымышленных хостов: {outsiders}"
    assert f"https://{REACHABLE_HOSTS[0]}/robots.txt" in scene.network.requests


CONVERGING = ("--quiet-rounds", "1", "--max-rounds", "32", "--max-duration", "20s")
"""Аргументы прогона, который обязан сойтись сам и уложиться в сцену. Потолки
здесь не предмет, а страховка: не сошедшийся обход обязан упасть утверждением
на своём же потолке, а не досиживать до потолка сюиты."""


def _measured_as(monkeypatch: pytest.MonkeyPatch, value: float | None) -> None:
    """Заставляет прогон намерить ЗАДАННУЮ долю.

    Настоящая доля сцены зависит от того, сколько страниц отдала замощённая
    сеть, и подогнать её под порог 0,9 с обеих сторон значило бы писать данные
    ради числа. Подменяется метрика — она сторожится своими сценами и своим
    файлом; предмет здесь — что `main` делает С НЕЙ дальше.
    """

    async def measured(*args: object, **kwargs: object) -> DownloadSuccessRate:
        return dataclasses.replace(RATE, value=value)

    monkeypatch.setattr(acceptance_run, "download_success_rate", measured)


@pytest.mark.parametrize(
    ("value", "code", "verdict"),
    [
        (DOWNLOAD_SUCCESS_THRESHOLD - 0.05, EXIT_THRESHOLD_MISSED, "нет"),
        (DOWNLOAD_SUCCESS_THRESHOLD, EXIT_OK, "да"),
    ],
    ids=["порог не взят", "порог взят ровно"],
)
async def test_a_converged_run_below_the_threshold_does_not_come_back_with_a_zero(
    value: float,
    code: int,
    verdict: str,
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """ХУДШАЯ из возможных подмен кода возврата: непройденный порог, вышедший
    нулём. Всё правило приёмки этапа смещено в сторону видимого отказа — прогон
    скорее назовёт себя неприёмочным, чем притворится успешным, — и код 0 на
    непройденном пороге ломает именно это. Оператор, вызывающий скрипт из CI
    или из следующего шага методики, прочитает «прошло» там, где не прошло, а
    отчёт с честным «порог взят: нет» останется лежать в логе, который никто не
    открывал.

    Код 3 отдельный, а не 2, и это тоже предмет: 2 означает «числа предъявлять
    нельзя», 3 — «числа предъявлены, порог не взят». Их слияние стёрло бы
    разницу между сорванным прогоном и состоявшимся отрицательным результатом.

    ОБЕ ПОЛОВИНЫ. Нижняя граница берётся РОВНО порогом: `<` вместо `<=` в
    сравнении — правдоподобная мутация, и без этой половины она прошла бы
    молча.
    """
    _measured_as(monkeypatch, value)

    run = await _run_main(scene, monkeypatch, capsys, *CONVERGING)

    assert f"порог взят:             {verdict}" in run.out, f"напечатано: {run.printed}"
    assert run.code == code, (
        f"прогон с долей {value} вышел кодом {run.code} вместо {code}. Напечатано: {run.printed}"
    )
    if code == EXIT_THRESHOLD_MISSED:
        assert run.code != EXIT_OK, "непройденный порог прочитается вызывающим как «прошло»"
        assert "Порог не взят" in run.printed
        assert f"{DOWNLOAD_SUCCESS_THRESHOLD}" in run.printed, (
            "отказ не назвал порога, по которому вынесен вердикт"
        )


@pytest.mark.parametrize(
    "nothing_to_count",
    ["решений в журнале нет", "доля без знаменателя"],
)
async def test_a_converged_run_that_measured_nothing_does_not_come_back_with_a_zero(
    nothing_to_count: str,
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Считать было нечего — это не успех.

    Прогон дошёл до конца, сошёлся, оборвавшего его потолка нет — и именно
    поэтому подмена здесь особенно тиха: код 0 у такого прогона выглядит
    совершенно обычным, а отчёт вместо чисел говорит «Решений в журнале нет».
    Оператор увидит нулевой код, положит отчёт в документ приёмки и не станет
    перечитывать восемьдесят строк.

    Двумя путями, потому что пустота приходит с двух сторон: журнал без единого
    решения (окна метрики не из чего вывести) и посчитанная доля с пустым
    знаменателем (`value is None` — решение метрики, а не отсутствие данных о
    ней). Ветка кода 3 закрывает оба, и обе половины `or` обязаны работать.

    Обратная половина — соседняя сцена порога: прогон, которому БЫЛО что
    считать, выходит нулём.
    """
    if nothing_to_count == "решений в журнале нет":

        async def no_bounds(*args: object, **kwargs: object) -> None:
            return None

        monkeypatch.setattr(acceptance_run, "decision_bounds", no_bounds)
    else:
        _measured_as(monkeypatch, None)

    run = await _run_main(scene, monkeypatch, capsys, *CONVERGING)

    assert "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ" not in run.printed, (
        f"прогон оборвался потолком — сцена проверяет не ту ветку: {run.printed}"
    )
    assert run.code == EXIT_THRESHOLD_MISSED, (
        f"прогон, которому нечего было считать, вышел кодом {run.code} вместо "
        f"{EXIT_THRESHOLD_MISSED}. Напечатано: {run.printed}"
    )
    assert "Метрика не посчитана" in run.printed


@pytest.mark.parametrize(
    ("extra", "measured"),
    [
        (("--max-rounds", "2", "--quiet-rounds", "1", "--max-duration", "20s"), False),
        (CONVERGING, True),
    ],
    ids=["потолок сработал", "прогон сошёлся"],
)
async def test_a_run_stopped_by_a_ceiling_does_not_go_to_the_database_for_numbers(
    extra: tuple[str, ...],
    measured: bool,
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Оборванный прогон не только не ПЕЧАТАЕТ чисел — он их и не СНИМАЕТ.

    Печать сторожат сцены отчёта, и они же делают мутацию тихой: сними метрику
    после сработавшего потолка — отчёт всё равно оборвётся на строке про
    потолок, JSON всё равно вычеркнет долю, код всё равно будет 2. Видимой
    разницы нет вовсе, есть лишь несколько тяжёлых запросов к базе по данным,
    которые предъявлять запрещено.

    Цена мутации потому и невелика — но правило «оборванный прогон чисел не
    предъявляет» дешевле сторожить целиком, чем объяснять, почему одна его
    половина проверяется, а вторая нет.

    Половина с потолком берёт `--max-rounds 2`, а не 0: нужен обрыв ПОСЛЕ того,
    как решения появились. При нулевом потолке решений нет вовсе, окно не из
    чего вывести, и метрику не сняли бы и без всякого правила — сцена
    проходила бы, ничего не проверив. Поэтому наличие решений утверждается
    отдельно.
    """
    asked: list[dt.datetime] = []
    real_bounds = acceptance_run.decision_bounds

    async def recording_bounds(
        session: AsyncSession, *, not_before: dt.datetime
    ) -> tuple[dt.datetime, dt.datetime] | None:
        asked.append(not_before)
        return await real_bounds(session, not_before=not_before)

    monkeypatch.setattr(acceptance_run, "decision_bounds", recording_bounds)

    run = await _run_main(scene, monkeypatch, capsys, *extra)

    async with scene.engine.connect() as connection:
        decisions = (
            await connection.execute(sa.text("SELECT count(*) FROM decision"))
        ).scalar_one()
    assert decisions > 0, (
        f"обход не оставил решений — сцене нечего было бы не считать: {run.printed}"
    )
    assert bool(asked) is measured, (
        f"прогон {'спросил' if asked else 'не спросил'} базу о числах, а ожидалось "
        f"обратное. Напечатано: {run.printed}"
    )
    if not measured:
        assert run.code == EXIT_NOT_ACCEPTANCE
        assert "СРАБОТАЛ ПОТОЛОК" in run.out


async def test_the_decisions_of_the_run_are_signed_by_the_configuration_it_ran_under(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Слепок конфигурации — единственный ответ на вопрос «какой настройкой
    получено это число».

    Подменённый слепок не роняет ничего: прогон идёт, решения пишутся, отчёт
    полон — и только подпись под всеми его решениями указывает на конфигурацию,
    которой прогон не шёл. Обнаруживается это на шаге 6 методики, при сравнении
    двух прогонов, то есть тогда, когда переснять первый уже нельзя (§5: база
    больше не свежая).

    Проверяются оба конца: что записано ТО, чем прогон шёл, и что решения
    журнала ссылаются именно на эту строку, а не на чью-то ещё. Ключ `run` и
    есть то единственное, чем слепок приёмочного прогона отличается от
    воркерского, и слепки дедуплицируются по содержимому.

    ОЖИДАЕМОЕ СОДЕРЖИМОЕ ВЫПИСАНО ЗДЕСЬ ПОИМЁННО, а не берётся у той же
    функции, которая его записала. Раньше строка в базе сверялась вызовом
    `acceptance_run._config_snapshot_payload(scene.settings)` — то есть сама с
    собой: выпавший ключ пропадал одновременно с обеих сторон равенства, и
    сюита оставалась зелёной. Состав слепка целиком (полнота перечня и вес
    каждого ключа) сторожится `tests/models/test_decision_journal.py`; здесь
    закреплено то, чего тот сторож не видит, — что боевой путь приёмочного
    прогона доносит этот состав до базы вместе с меткой `run`.
    """
    run = await _run_main(scene, monkeypatch, capsys, *CONVERGING)
    assert run.code == EXIT_OK, f"прогон не дошёл до конца: {run.printed}"

    async with scene.engine.connect() as connection:
        snapshots = (
            (await connection.execute(sa.text("SELECT id, payload FROM config_snapshot")))
            .mappings()
            .all()
        )
        signed_by = (
            (await connection.execute(sa.text("SELECT DISTINCT config_snapshot_id FROM decision")))
            .scalars()
            .all()
        )

    assert len(snapshots) == 1, f"слепков конфигурации записано {len(snapshots)}, а не один"
    assert snapshots[0]["payload"] == {
        "run": "acceptance",
        "user_agent": scene.settings.user_agent,
        "http_timeout_s": scene.settings.http_timeout_s,
        "max_response_bytes": scene.settings.max_response_bytes,
        "default_host_interval_ms": scene.settings.default_host_interval_ms,
        "task_lease_s": scene.settings.task_lease_s,
        "task_max_attempts": scene.settings.task_max_attempts,
        "worker_batch_size": scene.settings.worker_batch_size,
    }, (
        "решения прогона подписаны не той конфигурацией, которой он шёл: "
        f"в базе {snapshots[0]['payload']}"
    )
    assert list(signed_by) == [snapshots[0]["id"]], (
        f"решения журнала ссылаются на слепки {list(signed_by)}, а записан {snapshots[0]['id']}"
    )


@pytest.mark.parametrize(
    ("limit_bytes", "expected"),
    [
        (2 * 1024**3, "Лимит памяти контейнера:   2.00 ГиБ (прочитан из cgroup)"),
        (None, "НЕ НАЛОЖЕН"),
    ],
    ids=["лимит наложен", "лимита нет"],
)
async def test_the_report_names_the_container_limit_the_run_actually_ran_under(
    limit_bytes: int | None,
    expected: str,
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Лимит контейнера читается ПРОГОНОМ, а не переписывается из
    `docker-compose.yml`, и попадает в отчёт из того же чтения.

    Разбор самого лимита сторожит раздел 3b — четырьмя способами напечатать в
    этой строке неправду. Пятый способ живёт этажом выше и разбором не
    ловится: не позвать чтение вовсе. Прогон в контейнере с наложенным лимитом
    печатал бы тогда «НЕ НАЛОЖЕН» — то есть ровно ту строку, ради отличия от
    которой функция и написана, — а на машине разработчика (macOS, cgroup нет)
    подмена неотличима от правды по построению. Отсюда обе половины: чтение,
    вернувшее число, и чтение, вернувшее `None`.

    Проверяется и текст, и JSON: сравнение двух прогонов идёт по JSON, и лимит
    памяти — первое, чем прогоны различаются, если их гоняли на разных машинах.
    """
    monkeypatch.setattr(acceptance_run, "container_memory_limit_bytes", lambda: limit_bytes)
    report = tmp_path / "приёмка-лимит.json"

    run = await _run_main(
        scene, monkeypatch, capsys, "--max-rounds", "0", "--json-out", str(report)
    )

    assert expected in run.out, f"строка лимита памяти не та. Напечатано: {run.out}"
    payload = json.loads(report.read_text(encoding="utf-8"))
    assert payload["memory_limit_bytes"] == limit_bytes, (
        "в JSON-отчёте лимит памяти не тот, под которым шёл прогон: сравнение "
        "двух прогонов начнётся с ложного «машины одинаковые»"
    )


# --------------------------------------------------------------------------
# 9. `measure` снимает разбивку обобщённых исходов, а не только общую цифру
# --------------------------------------------------------------------------


async def test_measure_takes_the_generic_breakdown_and_it_sums_to_the_total(
    session: AsyncSession,
) -> None:
    """Функция задачи 11 существовала и не вызывалась, а бриф требовал эту
    разбивку дважды. Сцена печати (выше) сторожит форму отчёта; эта — что в
    отчёт вообще есть чему попасть.

    Сходимость проверяется на данных, где она может развалиться: решения БЕЗ
    источника лежат рядом с решениями двух названных, и именно их отбрасывание
    было бы самым естественным способом получить разбивку, не сходящуюся с
    общей цифрой.
    """
    noisy = await acceptance_data.make_source(session, "https://noisy.example/")
    quiet = await acceptance_data.make_source(session, "https://quiet.example/")
    await acceptance_data.create_subset(session, "этап-1", reachable=[noisy, quiet])
    await acceptance_data.failed_group_decisions(session, noisy, generic=3, specific=1)
    await acceptance_data.failed_group_decisions(session, quiet, generic=1, specific=2)
    await acceptance_data.failed_group_decisions(session, None, generic=1, specific=1)

    outcome = RunOutcome(
        label="этап-1",
        started_at=STARTED,
        finished_at=FINISHED,
        since=None,
        until=None,
        drain=CONVERGED,
    )
    await measure(
        session, outcome, since=acceptance_data.WIDE_SINCE, until=acceptance_data.WIDE_UNTIL
    )

    assert outcome.generic_counts == (5, 9)
    assert outcome.generic_by_source, "разбивка обобщённых исходов не снята вовсе"
    assert sum(row.generic for row in outcome.generic_by_source) == 5
    assert sum(row.total for row in outcome.generic_by_source) == 9
    assert [row.source_id for row in outcome.generic_by_source].count(None) == 1, (
        "строка решений без источника выброшена: сумма разбивки перестала сходиться с общей цифрой"
    )


async def test_a_converged_run_prints_a_full_report_and_keeps_watching_memory(
    scene: _Scene,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Сквозная сцена: `main` от начала до конца по замощённой сети.

    Здесь проверяется то, чего не видит ни один сторож отдельной функции, —
    ПРОВОДКА. Сторож памяти в `main` заводится отдельной задачей цикла
    событий; не создай её `main` вовсе, `MemoryWatchdog` остался бы исправным,
    его собственные сцены — зелёными, а прогон шёл бы четыре часа без единого
    замера RSS, то есть без защиты, ради которой сторож и написан. Признак
    того, что задача жила, — набравшиеся замеры: они попадают и в отчёт, и в
    JSON, и взяться им больше неоткуда.

    Заодно эта сцена — единственное место, где утверждается, что прогон вообще
    доходит до конца сам: сходится, печатает все три числа и выходит нулём.
    """
    monkeypatch.setattr(acceptance_run, "read_rss_bytes", lambda: 300 * MIB)
    report = tmp_path / "приёмка.json"

    run = await _run_main(
        scene,
        monkeypatch,
        capsys,
        "--quiet-rounds",
        "1",
        "--max-rounds",
        "32",
        "--max-duration",
        "20s",
        "--rss-interval-s",
        "0.001",
        "--json-out",
        str(report),
    )

    assert "ПРИЁМОЧНЫЙ ПРОГОН ЭТАПА 1" in run.out
    assert "РЕЗУЛЬТАТ НЕ ПРИЁМОЧНЫЙ" not in run.printed, f"прогон не сошёлся сам: {run.printed}"
    assert "Пик RSS за прогон" in run.out, (
        "замеров RSS нет ни одного: сторож памяти в прогоне не заводился, и "
        "четырёхчасовой обход шёл бы без единственной защиты от течи"
    )

    payload = json.loads(report.read_text(encoding="utf-8"))
    assert payload["converged"] is True and payload["ceiling"] is None
    assert payload["rss_samples"], "JSON-отчёт пуст замерами RSS"
    assert payload["download_success_rate"]["pages_taken"] >= len(REACHABLE_HOSTS)
    assert run.code == EXIT_OK, f"сошедшийся прогон вышел кодом {run.code}: {run.printed}"
    assert "порог взят:             да" in run.out
