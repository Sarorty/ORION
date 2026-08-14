"""Перенос УЖЕ ЗАФИКСИРОВАННОГО достижимого подмножества в снимок базы.

Это перенос, а не измерение. Замер сделан 12.08.2026 инструментом
`scripts/probe_sources.py`, его результат лежит в `docs/разведка-источников.json`,
выписка для человека — в `docs/достижимое-подмножество.md`. По Р10 состав
подмножества задним числом не пересматривается, поэтому здесь нет и не может
быть ни одного похода в сеть: скрипт читает отчёт, читает документ, сверяет их
с реестром в базе и записывает снимок. Любое расхождение — отказ, при котором
не записано НИЧЕГО.

ТРИ НОСИТЕЛЯ СОСТАВА, и они сверяются между собой, а не по очереди с истиной:

1. отчёт разведки (`docs/разведка-источников.json`) — машинный первоисточник;
2. выписка для человека (`docs/достижимое-подмножество.md`) — второй носитель
   по решению Р10, объявляет числа прозой и таблицей;
3. снимок в базе (`reachable_subset`) — то, по чему считает приёмочная метрика.

Сверка «снимок == документ» вынесена в отдельную функцию `verify_carriers`
(и режим `--verify-only`): её вызывает приёмочный прогон ПЕРЕД стартом, потому
что знаменатель, разошедшийся с выпиской, обнаруживается иначе только глазами
и только после прогона.

ФОРМУЛА ДОСТИЖИМОСТИ ЖИВЁТ В ОДНОМ ВЫРАЖЕНИИ (`is_reachable`) и переписана
дословно из Р10. Всякое иное прочтение меняет состав: по формулировке «ответил
и не запрещает» в подмножество попал бы Intezer, ответивший 404, и состав стал
бы 61 вместо 60. Ни одного места, где скрипт «решает сам», в ней нет.

НЕИЗВЕСТНЫЙ СТАТУС — ОТКАЗ, А НЕ `UNKNOWN_FAILURE` «НА ВСЯКИЙ СЛУЧАЙ».
Раскладка причин отказа по исходам перечислена поимённо (`verdict_of`), и
статус или код ответа, в неё не попавший, останавливает импорт с внятным
сообщением. Молчаливое сваливание неизвестного в общий исход — ровно та
поломка, ради измерения которой в проекте заведена метрика доли обобщённых
исходов; заводить её здесь своими руками было бы странно.

РАЗБОР ДОКУМЕНТА ОБЯЗАН ПАДАТЬ, А НЕ МОЛЧАТЬ. Каждый извлекаемый из выписки
факт обязателен: не нашлось числа или таблицы — `DocumentParseError`. Причина
прямая: утверждение «расхождений нет» выполняется и при документе, в котором
нечего сравнивать. Сверка, которая на испорченной выписке не находит ни одного
числа и потому не находит ни одного расхождения, зелёная и бесполезная.

ЧЕМ ЧЛЕН СНИМКА НАХОДИТ СВОЮ СТРОКУ РЕЕСТРА — ТОЧКОЙ ВХОДА, А НЕ `origin`.
План задачи 12 говорит «по нормализованному `home_url`, то есть по
`entry.origin` отчёта». На фактических данных это неверно, и молчаливое
следование этой фразе положило бы снимок не на те строки:

* `entry.origin` — это `scheme://host` ТОЧКИ ВХОДА (см. `probe_sources.py`,
  где `origin` собирается из `urlsplit(entry_point)` ради адреса
  `robots.txt`), а `home_url` реестра — адрес РАЗДЕЛА сайта. Совпадают они
  у 18 записей из 72; у остальных 54 отличаются (`Sophos News`:
  `home_url` — `news.sophos.com`, `origin` — `www.sophos.com`);
* `origin` вдобавок НЕ уникален: `bitdefender.com` и `zerodayinitiative.com`
  несут по два источника каждый, то есть по нему двое членов претендовали бы
  на одну строку реестра;
* самого поля `url` записи реестра в отчёте нет вовсе — переносить состав по
  нему физически нечем.

Ключ сверки — нормализованная ТОЧКА ВХОДА (`entry.entry_point` отчёта против
`Source.entry_point_url` реестра). Он выводится по одному и тому же правилу в
обоих местах (`rss`, иначе `api`, иначе `url` — правило Р10 и разведки
дословно), уникален на всех 72 записях и означает ровно то, что требуется:
член снимка описывает замер по ТОМУ адресу, по которому пойдёт загрузчик.

СКРИПТ НЕ ФИКСИРУЕТ ТРАНЗАКЦИЮ САМ. `import_subset` только пишет в сессию;
`commit` делает вызывающий — командная строка после успешной сверки носителей.
Так снимок, разошедшийся с выпиской, не остаётся в базе даже на секунду.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.models.reachable_subset import ReachableSubsetRepository
from orion_aggregator.models.source import Source


class SubsetImportError(RuntimeError):
    """Импорт отказан. Общий предок всех отказов: вызывающему нужно уметь
    поймать «не сошлось» одним `except`, а не перечислять причины."""


class ReportFormatError(SubsetImportError):
    """Отчёт разведки не той формы или несёт статус, не покрытый раскладкой."""


class DocumentParseError(SubsetImportError):
    """В выписке для человека не найден обязательный факт.

    Отдельный класс — не украшение: «документ испорчен» и «носители разошлись»
    требуют разных действий, и сверка обязана уметь отличать «сошлось» от
    «нечего сравнивать»."""


class CheckFailed(SubsetImportError):
    """Провалилась одна из пяти проверок импорта."""


class ReasonClass(StrEnum):
    """Класс причины вердикта — то, чем причина из базы сравнима с причиной из
    выписки.

    Тексты причин в двух носителях написаны разными людьми и совпадать
    буквально не обязаны; сравнимы они по смыслу, и минимальный смысл — это
    класс. Классов ровно столько, сколько различает выписка, и ни одного
    «прочего»: причина, не попавшая ни в один класс, — расхождение, а не
    строка «другое».
    """

    REACHABLE = "reachable"
    ROBOTS_DISALLOWED = "robots_disallowed"
    ROBOTS_UNAVAILABLE = "robots_unavailable"
    BOT_PROTECTION = "bot_protection"
    PAGE_NOT_FOUND = "page_not_found"
    UNREACHABLE = "unreachable"


_CLASS_TITLES: Mapping[ReasonClass, str] = {
    ReasonClass.REACHABLE: "точка входа ответила 2xx",
    ReasonClass.ROBOTS_DISALLOWED: "запрет robots.txt",
    ReasonClass.ROBOTS_UNAVAILABLE: "robots.txt ответил 5xx",
    ReasonClass.BOT_PROTECTION: "403, защита от роботов",
    ReasonClass.PAGE_NOT_FOUND: "404, адрес мёртв",
    ReasonClass.UNREACHABLE: "источник недостижим (TLS/сеть)",
}


# --------------------------------------------------------------------------
# Отчёт разведки
# --------------------------------------------------------------------------


def _require[T](payload: Mapping[str, Any], key: str, kind: type[T], *, where: str) -> T:
    """Обязательное поле нужного типа. Отсутствие — отказ с указанием места, а
    не `None`, растекающийся дальше по коду."""
    if key not in payload:
        raise ReportFormatError(f"{where}: нет обязательного поля {key!r}")
    value = payload[key]
    if not isinstance(value, kind):
        raise ReportFormatError(
            f"{where}: поле {key!r} имеет тип {type(value).__name__}, ожидался {kind.__name__}"
        )
    return value


@dataclass(frozen=True, slots=True)
class ProbeRecord:
    """Одна запись отчёта разведки — ровно те её поля, которыми пользуется
    перенос."""

    name: str
    entry_point: str
    entry_point_field: str
    host: str
    status: str
    response_status: int | None
    robots_status: int | None
    error_kind: str | None
    error_detail: str | None


@dataclass(frozen=True, slots=True)
class ProbeReport:
    """Отчёт целиком: поля снимка берутся ОТСЮДА, а не сочиняются."""

    path: Path
    probed_at: datetime
    network: str
    probe_params: dict[str, Any]
    registry_records_total: int
    machine_sources_selected: int
    records: tuple[ProbeRecord, ...]

    @property
    def probed_on(self) -> date:
        return self.probed_at.date()


_PROBE_PARAM_KEYS: tuple[str, ...] = (
    "request_timeout_s",
    "host_delay_ms",
    "concurrency",
    "retries",
    "user_agent",
    "tls_verification",
)
"""Что именно из `meta` едет внутрь снимка. Замер без повторов и замер с пятью
повторами дают разные множества, и по одному числу источников их не различить."""


def load_report(path: Path) -> ProbeReport:
    """Читает отчёт разведки. Всё, что попадёт в снимок, берётся из `meta`."""
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ReportFormatError(f"{path}: отчёт не объект JSON")
    meta = _require(payload, "meta", dict, where=str(path))
    raw_sources = _require(payload, "sources", list, where=str(path))

    started_at = _require(meta, "started_at_utc", str, where=f"{path}: meta")
    try:
        probed_at = datetime.fromisoformat(started_at)
    except ValueError as exc:
        raise ReportFormatError(f"{path}: meta.started_at_utc не разбирается: {exc}") from exc
    if probed_at.tzinfo is None:
        raise ReportFormatError(
            f"{path}: meta.started_at_utc без часового пояса — момент замера "
            "обязан быть однозначным"
        )

    probe_params: dict[str, Any] = {}
    for key in _PROBE_PARAM_KEYS:
        if key not in meta:
            raise ReportFormatError(f"{path}: meta не несёт параметра прогона {key!r}")
        probe_params[key] = meta[key]

    records = tuple(
        _parse_record(item, index=index, where=str(path)) for index, item in enumerate(raw_sources)
    )
    return ProbeReport(
        path=path,
        probed_at=probed_at,
        network=_require(meta, "vantage", str, where=f"{path}: meta"),
        probe_params=probe_params,
        registry_records_total=_require(meta, "registry_records_total", int, where=f"{path}: meta"),
        machine_sources_selected=_require(
            meta, "machine_sources_selected", int, where=f"{path}: meta"
        ),
        records=records,
    )


def _parse_record(item: object, *, index: int, where: str) -> ProbeRecord:
    place = f"{where}: sources[{index}]"
    if not isinstance(item, dict):
        raise ReportFormatError(f"{place}: запись не объект JSON")
    entry = _require(item, "entry", dict, where=place)
    name = _require(entry, "name", str, where=f"{place}.entry")
    status = _require(item, "status", str, where=place)

    response = item.get("response")
    response_status: int | None = None
    if isinstance(response, dict):
        response_status = _require(response, "status", int, where=f"{place}.response")
    elif response is not None:
        raise ReportFormatError(f"{place}.response: ни объект, ни null")

    robots = item.get("robots")
    robots_status: int | None = None
    if isinstance(robots, dict):
        raw_robots_status = robots.get("status")
        if isinstance(raw_robots_status, int):
            robots_status = raw_robots_status

    error = item.get("error")
    error_kind: str | None = None
    error_detail: str | None = None
    if isinstance(error, dict):
        error_kind = _require(error, "kind", str, where=f"{place}.error")
        # `detail` — как его пишет `probe_sources.py`; `message` — как его
        # называет постановка задачи. Принимаются оба: имя поля тут менее
        # существенно, чем требование НЕ ПОТЕРЯТЬ текст отказа.
        for key in ("detail", "message"):
            candidate = error.get(key)
            if isinstance(candidate, str) and candidate:
                error_detail = candidate
                break
    elif error is not None:
        raise ReportFormatError(f"{place}.error: ни объект, ни null")

    return ProbeRecord(
        name=name,
        entry_point=_require(entry, "entry_point", str, where=f"{place}.entry"),
        entry_point_field=_require(entry, "entry_point_field", str, where=f"{place}.entry"),
        host=_require(entry, "host", str, where=f"{place}.entry"),
        status=status,
        response_status=response_status,
        robots_status=robots_status,
        error_kind=error_kind,
        error_detail=error_detail,
    )


def is_reachable(record: ProbeRecord) -> bool:
    """Критерий Р10 ДОСЛОВНО, одним выражением и в одном месте:

        reachable = record["status"] == "ok" and 200 <= record["response"]["status"] < 300

    `status == "ok"` означает «`robots.txt` разрешил, запрос сделан, ответ
    получен» — это первая половина критерия; условие на код — вторая. На данных
    замера 12.08.2026 формула даёт ровно 60 достижимых и 12 отвергнутых.

    Проверка `response_status is not None` — не третье условие, а следствие
    формы отчёта: у записи со `status == "ok"` ответ есть всегда, а запись без
    ответа отвергается ещё в `verdict_of` отказом импорта, а не молчаливым
    `False`. Смысла выражения она не меняет.
    """
    return (
        record.status == "ok"
        and record.response_status is not None
        and 200 <= record.response_status < 300
    )


@dataclass(frozen=True, slots=True)
class Verdict:
    """Вердикт замера по одному источнику — ровно то, что ляжет в член снимка."""

    reachable: bool
    outcome: Outcome
    reason: str

    @property
    def reason_class(self) -> ReasonClass:
        return classify_stored_reason(self.outcome, self.reason)


_STATUS_ROBOTS_DISALLOWED = "skipped_by_robots"
_STATUS_ROBOTS_UNAVAILABLE = "skipped_robots_unavailable"
_STATUS_OK = "ok"
_UNREACHABLE_STATUSES = frozenset({"host_unreachable", "request_failed"})
_RFC_ROBOTS_UNAVAILABLE = "RFC 9309 §2.3.1.4"


def verdict_of(record: ProbeRecord, *, probed_on: date) -> Verdict:
    """Раскладка исходов ПОИМЁННО. Ни одной ветки «иначе UNKNOWN_FAILURE».

    Соответствие статусов и кодов исходам задано Р10 и выписано в
    `docs/достижимое-подмножество.md`:

    * `skipped_by_robots` (8 источников) → `ROBOTS_DISALLOWED`;
    * `skipped_robots_unavailable` (ThreatPost: `robots.txt` ответил 503;
      RFC 9309 §2.3.1.4 требует читать это как полный запрет) →
      `ROBOTS_DISALLOWED`;
    * `ok` + 403 (SOCRadar) → `BOT_PROTECTION`;
    * `ok` + 404 (Intezer) → `PAGE_NOT_FOUND`;
    * `host_unreachable` / `request_failed` (PT Swarm, отказ TLS) →
      `SOURCE_UNREACHABLE`, причина — текст отказа из отчёта;
    * достижимые → `ACCEPTED`: единственный исход группы TAKEN, подходящий по
      смыслу «точка входа отдала материал».

    Всё остальное — `ReportFormatError` с названием источника и статуса.
    `probe_reason` в каждой ветке называет причину и дату замера: вердикт без
    названной причины запрещён схемой (`probe_reason` — NOT NULL), а дата
    нужна потому, что снимок описывает конкретный заход, а не «вообще».
    """
    stamp = f"замер {probed_on:%d.%m.%Y}"
    if record.status == _STATUS_OK:
        if record.response_status is None:
            raise ReportFormatError(
                f"источник {record.name!r}: статус 'ok' без ответа — отчёт такой "
                "формы не переносится, потому что достижимость по нему не определена"
            )
        code = record.response_status
        if is_reachable(record):
            return Verdict(True, Outcome.ACCEPTED, f"точка входа ответила {code} ({stamp})")
        if code == 403:
            return Verdict(
                False,
                Outcome.BOT_PROTECTION,
                f"точка входа ответила 403 — защита от роботов ({stamp})",
            )
        if code == 404:
            return Verdict(
                False,
                Outcome.PAGE_NOT_FOUND,
                f"точка входа ответила 404 — адрес мёртв ({stamp})",
            )
        raise ReportFormatError(
            f"источник {record.name!r}: код ответа {code} не покрыт раскладкой "
            "причин. Импорт отказан намеренно: неизвестный код, свёрнутый в общий "
            "исход, — это молча изменённый состав знаменателя"
        )
    if record.status == _STATUS_ROBOTS_DISALLOWED:
        return Verdict(
            False,
            Outcome.ROBOTS_DISALLOWED,
            f"robots.txt запрещает точку входа нашему представлению ({stamp})",
        )
    if record.status == _STATUS_ROBOTS_UNAVAILABLE:
        code_text = str(record.robots_status) if record.robots_status is not None else "5xx"
        return Verdict(
            False,
            Outcome.ROBOTS_DISALLOWED,
            f"robots.txt ответил {code_text} — {_RFC_ROBOTS_UNAVAILABLE} требует "
            f"читать это как полный запрет ({stamp})",
        )
    if record.status in _UNREACHABLE_STATUSES:
        if record.error_kind is None:
            raise ReportFormatError(
                f"источник {record.name!r}: статус {record.status!r} без описания "
                "отказа — причина вердикта была бы выдумана здесь, а не взята из замера"
            )
        detail = f" — {record.error_detail}" if record.error_detail else ""
        return Verdict(
            False,
            Outcome.SOURCE_UNREACHABLE,
            f"источник недостижим: {record.error_kind}{detail} ({stamp})",
        )
    raise ReportFormatError(
        f"источник {record.name!r}: статус {record.status!r} не покрыт раскладкой "
        "причин. Импорт отказан намеренно: новый статус, свёрнутый в "
        "UNKNOWN_FAILURE «на всякий случай», — это и есть та поломка, ради "
        "измерения которой заведена метрика доли обобщённых исходов"
    )


def classify_stored_reason(outcome: Outcome, reason: str) -> ReasonClass:
    """Класс причины ПО ЗАПИСИ В БАЗЕ: исход — основа, текст причины различает
    единственный случай, который исход различить не может.

    Запрет `robots.txt` и `robots.txt`, ответивший 5xx, — один исход
    (`ROBOTS_DISALLOWED`, потому что следствие одно: ходить нельзя), но в
    выписке это две РАЗНЫЕ строки, и сверка обязана их различать. Различает по
    ссылке на RFC 9309 §2.3.1.4 в тексте причины — той самой, которую пишет
    `verdict_of`.
    """
    if outcome is Outcome.ACCEPTED:
        return ReasonClass.REACHABLE
    if outcome is Outcome.ROBOTS_DISALLOWED:
        if _RFC_ROBOTS_UNAVAILABLE in reason or "5xx" in reason:
            return ReasonClass.ROBOTS_UNAVAILABLE
        return ReasonClass.ROBOTS_DISALLOWED
    if outcome is Outcome.BOT_PROTECTION:
        return ReasonClass.BOT_PROTECTION
    if outcome is Outcome.PAGE_NOT_FOUND:
        return ReasonClass.PAGE_NOT_FOUND
    if outcome is Outcome.SOURCE_UNREACHABLE:
        return ReasonClass.UNREACHABLE
    raise CheckFailed(
        f"исход {outcome.value!r} не сопоставим ни с одной причиной выписки: "
        "снимок несёт вердикт, которого документ не описывает"
    )


# --------------------------------------------------------------------------
# Выписка для человека
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RejectedRow:
    """Строка таблицы «Кто не вошёл и почему»."""

    name: str
    reason: str

    @property
    def reason_class(self) -> ReasonClass | None:
        return classify_document_reason(self.reason)


@dataclass(frozen=True, slots=True)
class SubsetDocument:
    """Факты, объявленные выпиской. Все обязательны — необязательных здесь нет."""

    path: Path
    registry_records_total: int
    machine_sources: int
    subset_size: int
    feeds: int
    apis: int
    hosts: int
    rejected: tuple[RejectedRow, ...]

    @property
    def declared_unreachable(self) -> int:
        """Сколько недостижимых объявлено ЧИСЛАМИ (машинные минус подмножество).

        Отдельно от длины таблицы намеренно: расхождение прозы с собственной
        таблицей — тоже расхождение носителей, и увидеть его должна сверка, а
        не читатель."""
        return self.machine_sources - self.subset_size


# ШАБЛОНЫ ЦЕПЛЯЮТСЯ ЗА КОРЕНЬ СЛОВА, А НЕ ЗА СЛОВОФОРМУ, и жирные звёздочки в
# них необязательны. Причина не в аккуратности: тем же разбором читается
# МОДЕЛЬНЫЙ документ той же формы с другими числами (прогон всей машинерии на
# смоделированной сети), а русское числительное согласуется с существительным —
# «51 лента», «5 лент», «2 программных интерфейса». Шаблон, зацепленный за
# «лента», нашёл бы факт только в настоящем документе и падал бы на модельном,
# то есть проверял бы разбор ровно там, где он и так известен.
_TOTALS_RE = re.compile(
    r"Из\s+(\d+)\s+запис\w+\s+реестра[^*]{0,80}?\*{0,2}(\d+)\s+машинн\w+\*{0,2}",
)
_SUBSET_RE = re.compile(
    r"Достижимое\s+подмножество\s*[—–-]\s*\*{0,2}\s*(\d+)\s+источник\w*\s*\*{0,2}\s*:?\s*\*{0,2}"
    r"\s*(\d+)\s+лент\w*\s+и\s+(\d+)\s+программн\w+\s+интерфейс\w*\s*,?\s*"
    r"на\s+\*{0,2}(\d+)\*{0,2}\s+различн\w+\s+хост\w*",
)
_REJECTED_HEADING_RE = re.compile(r"^#{1,6}\s+Кто\s+не\s+вошёл", re.MULTILINE)
_TABLE_HEADER_RE = re.compile(r"^\|\s*Источник\s*\|\s*Причина\s*\|\s*$")
_TABLE_SEPARATOR_RE = re.compile(r"^\|[\s:|-]+\|$")


def parse_document(path: Path) -> SubsetDocument:
    """Разбирает выписку. КАЖДЫЙ факт обязателен: не нашлось — исключение.

    Это главный сторож всей сверки. Утверждение «расхождений нет» выполняется
    и при документе, из которого нечего извлечь, поэтому «ничего не нашлось»
    обязано быть отличимо от «всё сошлось» — то есть падением, а не пустым
    списком расхождений.

    Числа ищутся по тексту, склеенному по пробелам: врезка про подмножество
    занимает в файле две строки, и разбор построчно ловил бы её только до
    первого переноса.
    """
    text = path.read_text(encoding="utf-8")
    flat = re.sub(r"\s+", " ", text)

    totals = _TOTALS_RE.search(flat)
    if totals is None:
        raise DocumentParseError(
            f"{path}: не найдена строка «Из N записей реестра … **M машинных**». "
            "Разбор отказан: сверка без этого числа сравнивала бы состав "
            "неизвестно с чем и всегда сходилась бы"
        )
    subset = _SUBSET_RE.search(flat)
    if subset is None:
        raise DocumentParseError(
            f"{path}: не найдена строка «**Достижимое подмножество — N "
            "источников:** X лент и Y программных интерфейсов, на **Z** "
            "различных хостах». Разбор отказан по той же причине"
        )
    rejected = _parse_rejected_table(text, path=path)
    return SubsetDocument(
        path=path,
        registry_records_total=int(totals.group(1)),
        machine_sources=int(totals.group(2)),
        subset_size=int(subset.group(1)),
        feeds=int(subset.group(2)),
        apis=int(subset.group(3)),
        hosts=int(subset.group(4)),
        rejected=rejected,
    )


def _parse_rejected_table(text: str, *, path: Path) -> tuple[RejectedRow, ...]:
    """Таблица «Кто не вошёл и почему»: заголовок, шапка, разделитель, строки.

    Требуется всё перечисленное. Усечённый документ, потерявший таблицу,
    обязан уронить разбор, а не отдать пустой кортеж: пустая таблица читается
    как «невошедших нет», то есть как факт о составе там, где факта нет.
    """
    heading = _REJECTED_HEADING_RE.search(text)
    if heading is None:
        raise DocumentParseError(
            f"{path}: не найден раздел «Кто не вошёл и почему» — поимённого "
            "списка невошедших в документе нет, сверять не с чем"
        )
    lines = text[heading.end() :].splitlines()
    header_at: int | None = None
    for index, line in enumerate(lines):
        if _TABLE_HEADER_RE.match(line.strip()):
            header_at = index
            break
    if header_at is None:
        raise DocumentParseError(
            f"{path}: в разделе «Кто не вошёл и почему» нет таблицы «| Источник | Причина |»"
        )
    body = lines[header_at + 1 :]
    if not body or not _TABLE_SEPARATOR_RE.match(body[0].strip()):
        raise DocumentParseError(
            f"{path}: у таблицы невошедших нет строки-разделителя — это не таблица"
        )
    rows: list[RejectedRow] = []
    seen: set[str] = set()
    for line in body[1:]:
        stripped = line.strip()
        if not stripped.startswith("|"):
            break
        cells = [cell.strip() for cell in stripped.strip("|").split("|")]
        if len(cells) != 2:
            raise DocumentParseError(
                f"{path}: строка таблицы невошедших не о двух столбцах: {stripped!r}"
            )
        name, reason = cells
        if not name or not reason:
            raise DocumentParseError(
                f"{path}: строка таблицы невошедших с пустой ячейкой: {stripped!r}"
            )
        if name in seen:
            raise DocumentParseError(
                f"{path}: источник {name!r} назван таблицей невошедших дважды — "
                "по такой таблице счёт невошедших неоднозначен"
            )
        seen.add(name)
        rows.append(RejectedRow(name=name, reason=reason))
    if not rows:
        raise DocumentParseError(f"{path}: таблица невошедших пуста")
    return tuple(rows)


_403_RE = re.compile(r"\b403\b")
_404_RE = re.compile(r"\b404\b")


def classify_document_reason(reason: str) -> ReasonClass | None:
    """Класс причины ПО ТЕКСТУ ВЫПИСКИ. `None` — причина не опознана.

    `None` не «прочее», а расхождение: непонятая причина попадёт в список
    расхождений сверки под своим текстом. Опознание общих слов «отказ» или
    «ошибка» было бы хуже отсутствия опознания — оно сходилось бы с чем
    угодно.
    """
    text = reason.lower()
    mentions_robots = "robots" in text
    if mentions_robots and ("5xx" in text or "503" in text or "rfc 9309" in text):
        return ReasonClass.ROBOTS_UNAVAILABLE
    if mentions_robots and ("запрещ" in text or "запрет" in text or "disallow" in text):
        return ReasonClass.ROBOTS_DISALLOWED
    if _403_RE.search(text):
        return ReasonClass.BOT_PROTECTION
    if _404_RE.search(text):
        return ReasonClass.PAGE_NOT_FOUND
    if "сертификат" in text or "tls" in text or "недостижим" in text:
        return ReasonClass.UNREACHABLE
    return None


# --------------------------------------------------------------------------
# Сверка «снимок в базе == документ»
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CarrierMismatch:
    """Одно расхождение носителей: что именно, что в базе, что в документе."""

    what: str
    in_database: str
    in_document: str


@dataclass(frozen=True, slots=True)
class CarrierVerification:
    """Результат сверки. Пустой список расхождений — сверка сошлась."""

    label: str
    document_path: str
    mismatches: tuple[CarrierMismatch, ...]

    @property
    def agrees(self) -> bool:
        return not self.mismatches


async def verify_carriers(
    session: AsyncSession, *, label: str, document: Path
) -> CarrierVerification:
    """Сверяет снимок ИЗ БАЗЫ с выпиской для человека.

    Вызывается и после записи (командной строкой), и перед приёмочным прогоном
    (`acceptance_run.py`): знаменатель, разошедшийся с выпиской, обнаруживается
    иначе только глазами и только после прогона, когда число уже посчитано.

    Сверяются: общее число членов, число достижимых, поимённый список
    недостижимых с классом причины, состав достижимых по типу точки входа
    (лента / программный интерфейс) и число различных хостов точек входа.

    Отсутствие снимка — `CheckFailed`, а не «расхождений нет»: сверять нечего,
    и молчать об этом нельзя.
    """
    doc = parse_document(document)
    repository = ReachableSubsetRepository(session)
    subset = await repository.get(label)
    if subset is None:
        raise CheckFailed(f"снимок с меткой {label!r} в базе не найден — сверять выписку не с чем")
    members = await repository.members(label)
    sources = await _sources_by_id(session, [member.source_id for member in members])

    mismatches: list[CarrierMismatch] = []
    reachable = [member for member in members if member.reachable]
    unreachable = [member for member in members if not member.reachable]

    if len(members) != doc.machine_sources:
        mismatches.append(
            CarrierMismatch(
                what="всего членов снимка",
                in_database=str(len(members)),
                in_document=str(doc.machine_sources),
            )
        )
    if len(reachable) != doc.subset_size:
        mismatches.append(
            CarrierMismatch(
                what="достижимых источников",
                in_database=str(len(reachable)),
                in_document=str(doc.subset_size),
            )
        )
    if len(unreachable) != len(doc.rejected):
        mismatches.append(
            CarrierMismatch(
                what="недостижимых источников (строк таблицы «Кто не вошёл»)",
                in_database=str(len(unreachable)),
                in_document=str(len(doc.rejected)),
            )
        )
    if len(unreachable) != doc.declared_unreachable:
        mismatches.append(
            CarrierMismatch(
                what="недостижимых источников (по числам прозы: машинных минус подмножество)",
                in_database=str(len(unreachable)),
                in_document=f"{doc.machine_sources} − {doc.subset_size} = "
                f"{doc.declared_unreachable}",
            )
        )

    mismatches.extend(_compare_rejected(unreachable, sources, doc))

    feeds = sum(1 for member in reachable if sources[member.source_id].type is SourceType.FEED)
    apis = sum(1 for member in reachable if sources[member.source_id].type is SourceType.API)
    if feeds != doc.feeds:
        mismatches.append(
            CarrierMismatch(
                what="лент среди достижимых",
                in_database=str(feeds),
                in_document=str(doc.feeds),
            )
        )
    if apis != doc.apis:
        mismatches.append(
            CarrierMismatch(
                what="программных интерфейсов среди достижимых",
                in_database=str(apis),
                in_document=str(doc.apis),
            )
        )

    hosts: set[str] = set()
    for member in reachable:
        normalized = normalize_url(member.entry_point_url)
        if normalized is None:
            mismatches.append(
                CarrierMismatch(
                    what=f"адрес точки входа члена {sources[member.source_id].name!r}",
                    in_database=member.entry_point_url,
                    in_document="адрес обязан нормализоваться",
                )
            )
            continue
        hosts.add(normalized.host)
    if len(hosts) != doc.hosts:
        mismatches.append(
            CarrierMismatch(
                what="различных хостов точек входа среди достижимых",
                in_database=str(len(hosts)),
                in_document=str(doc.hosts),
            )
        )

    return CarrierVerification(
        label=label, document_path=str(document), mismatches=tuple(mismatches)
    )


def _compare_rejected(
    unreachable: Sequence[Any], sources: Mapping[Any, Source], doc: SubsetDocument
) -> list[CarrierMismatch]:
    """Поимённая сверка невошедших и классов их причин."""
    in_database = {sources[member.source_id].name: member for member in unreachable}
    in_document = {row.name: row for row in doc.rejected}
    mismatches: list[CarrierMismatch] = []
    for name in sorted(set(in_database) - set(in_document)):
        mismatches.append(
            CarrierMismatch(
                what=f"невошедший источник «{name}»",
                in_database="назван снимком недостижимым",
                in_document="в таблице «Кто не вошёл» отсутствует",
            )
        )
    for name in sorted(set(in_document) - set(in_database)):
        mismatches.append(
            CarrierMismatch(
                what=f"невошедший источник «{name}»",
                in_database="среди недостижимых членов снимка отсутствует",
                in_document="назван таблицей «Кто не вошёл»",
            )
        )
    for name in sorted(set(in_database) & set(in_document)):
        member = in_database[name]
        row = in_document[name]
        stored = classify_stored_reason(Outcome(member.probe_outcome), member.probe_reason)
        declared = row.reason_class
        if declared is None:
            mismatches.append(
                CarrierMismatch(
                    what=f"причина отказа «{name}»",
                    in_database=_CLASS_TITLES[stored],
                    in_document=f"причина не опознана: {row.reason}",
                )
            )
        elif declared is not stored:
            mismatches.append(
                CarrierMismatch(
                    what=f"причина отказа «{name}»",
                    in_database=_CLASS_TITLES[stored],
                    in_document=_CLASS_TITLES[declared],
                )
            )
    return mismatches


async def _sources_by_id(session: AsyncSession, ids: Sequence[Any]) -> dict[Any, Source]:
    if not ids:
        return {}
    found = await session.execute(sa.select(Source).where(Source.id.in_(list(ids))))
    return {source.id: source for source in found.scalars().all()}


# --------------------------------------------------------------------------
# Импорт
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ImportedSubset:
    """Что записано. Числа возвращаются, а не печатаются: вызывающему они
    нужны для протокола приёмки."""

    label: str
    subset_id: int
    total: int
    reachable: int
    unreachable: int


def _silent(line: str) -> None:
    """Протокол по умолчанию не печатается: функцией пользуется не только
    командная строка, но и приёмочный прогон, и тесты."""


async def import_subset(
    session: AsyncSession,
    *,
    label: str,
    report: Path,
    document: Path,
    log: Callable[[str], None] = _silent,
) -> ImportedSubset:
    """Переносит зафиксированный состав в снимок базы.

    Пять проверок, каждая при провале останавливает импорт, НИЧЕГО не записав.
    Порядок существен только в одном: вердикты считаются ДО проверок, поэтому
    неизвестный статус в отчёте роняет импорт раньше, чем счёт разойдётся с
    документом, — и сообщение называет источник и статус, а не число.

    Транзакция не фиксируется: `commit` делает вызывающий, и только после
    сверки носителей.
    """
    probe = load_report(report)
    log(
        f"отчёт: {report} — записей {len(probe.records)}, "
        f"meta.machine_sources_selected {probe.machine_sources_selected}, "
        f"meta.registry_records_total {probe.registry_records_total}, "
        f"замер {probe.probed_at.isoformat()}"
    )
    doc = parse_document(document)
    log(
        f"документ: {document} — реестр {doc.registry_records_total}, "
        f"машинных {doc.machine_sources}, подмножество {doc.subset_size} "
        f"(лент {doc.feeds}, программных интерфейсов {doc.apis}, "
        f"хостов {doc.hosts}), строк таблицы невошедших {len(doc.rejected)}"
    )

    verdicts = [verdict_of(record, probed_on=probe.probed_on) for record in probe.records]
    reachable = [
        record for record, verdict in zip(probe.records, verdicts, strict=True) if verdict.reachable
    ]
    unreachable = [
        record
        for record, verdict in zip(probe.records, verdicts, strict=True)
        if not verdict.reachable
    ]
    log(f"отчёт по формуле Р10: достижимых {len(reachable)}, недостижимых {len(unreachable)}")

    registry = list((await session.execute(sa.select(Source))).scalars().all())

    # --- проверка 1: счёт машинных ---
    if not (
        len(probe.records) == probe.machine_sources_selected == doc.machine_sources == len(registry)
    ):
        raise CheckFailed(
            "проверка 1 (счёт машинных источников) не сошлась: записей отчёта "
            f"{len(probe.records)}, meta.machine_sources_selected "
            f"{probe.machine_sources_selected}, объявлено документом "
            f"{doc.machine_sources}, строк реестра в базе {len(registry)}"
        )
    if probe.registry_records_total != doc.registry_records_total:
        raise CheckFailed(
            "проверка 1 (счёт записей реестра) не сошлась: отчёт объявляет "
            f"{probe.registry_records_total}, документ — {doc.registry_records_total}"
        )
    log(
        f"проверка 1 (счёт машинных): отчёт {len(probe.records)} = meta "
        f"{probe.machine_sources_selected} = документ {doc.machine_sources} = "
        f"реестр в базе {len(registry)} — сошлось"
    )

    # --- проверка 2: числа объявляет документ, а не константа в коде ---
    if len(reachable) != doc.subset_size or len(unreachable) != len(doc.rejected):
        raise CheckFailed(
            "проверка 2 (размер подмножества) не сошлась: по отчёту "
            f"{len(reachable)} достижимых и {len(unreachable)} недостижимых, "
            f"документ объявляет {doc.subset_size} и {len(doc.rejected)}"
        )
    if len(unreachable) != doc.declared_unreachable:
        raise CheckFailed(
            "проверка 2 (размер подмножества) не сошлась: по отчёту "
            f"{len(unreachable)} недостижимых, а числа документа дают "
            f"{doc.machine_sources} − {doc.subset_size} = {doc.declared_unreachable}"
        )
    log(
        f"проверка 2 (достижимых/недостижимых): {len(reachable)}/{len(unreachable)} "
        f"при объявленных документом {doc.subset_size}/{len(doc.rejected)} — сошлось"
    )

    # --- проверка 3: поимённый список невошедших ---
    from_report = sorted(record.name for record in unreachable)
    from_document = sorted(row.name for row in doc.rejected)
    if from_report != from_document:
        only_report = sorted(set(from_report) - set(from_document))
        only_document = sorted(set(from_document) - set(from_report))
        raise CheckFailed(
            "проверка 3 (поимённый список невошедших) не сошлась: только в "
            f"отчёте {only_report}, только в документе {only_document}"
        )
    log(
        f"проверка 3 (поимённый список невошедших): {len(from_report)} имён "
        "совпали с таблицей документа — сошлось"
    )

    # --- проверка 4: каждый член нашёл свою строку реестра ---
    matched = _match_registry(probe.records, registry)
    log(
        f"проверка 4 (члены нашли строки реестра): {len(matched)} из "
        f"{len(probe.records)} по нормализованной точке входа — сошлось"
    )

    # --- проверка 5: метка ещё не занята ---
    repository = ReachableSubsetRepository(session)
    if await repository.get(label) is not None:
        raise CheckFailed(
            f"проверка 5 (метка свободна) не сошлась: снимок {label!r} уже есть. "
            "Снимок неизменяем: повторный импорт — это не «обновить», а «нельзя». "
            "Другой состав вносится ТОЛЬКО новой меткой, и тогда в отчёте видно, "
            "по какой метке посчитано"
        )
    log(f"проверка 5 (метка свободна): {label!r} не занята — сошлось")

    members: list[tuple[Source, bool, Outcome, str]] = []
    for record, verdict in zip(probe.records, verdicts, strict=True):
        # Класс причины считается прямо здесь, чтобы текст, который сверка не
        # сумеет опознать, не доехал до базы: расхождение носителей, созданное
        # самим импортом, — худший вид расхождения.
        classify_stored_reason(verdict.outcome, verdict.reason)
        members.append((matched[record.name], verdict.reachable, verdict.outcome, verdict.reason))

    subset = await repository.create(
        label=label,
        probed_at=probe.probed_at,
        network=probe.network,
        probe_params=probe.probe_params,
        document_path=str(document),
        members=members,
    )
    log(
        f"записано: снимок {label!r} (id={subset.id}), членов {len(members)} "
        f"(достижимых {len(reachable)}, недостижимых {len(unreachable)}), "
        f"probed_at {subset.probed_at.isoformat()}, document_path {subset.document_path}"
    )
    return ImportedSubset(
        label=label,
        subset_id=subset.id,
        total=len(members),
        reachable=len(reachable),
        unreachable=len(unreachable),
    )


def _match_registry(
    records: Sequence[ProbeRecord], registry: Sequence[Source]
) -> dict[str, Source]:
    """Сопоставляет записи отчёта строкам реестра по НОРМАЛИЗОВАННОЙ точке
    входа. Почему не по `origin` — см. докстринг модуля."""
    by_entry_point: dict[str, Source] = {}
    duplicates: list[str] = []
    for source in registry:
        normalized = normalize_url(source.entry_point_url)
        if normalized is None:
            raise CheckFailed(
                f"проверка 4: точка входа источника {source.name!r} не "
                f"нормализуется: {source.entry_point_url!r}"
            )
        if normalized.value in by_entry_point:
            duplicates.append(normalized.value)
        by_entry_point[normalized.value] = source
    if duplicates:
        raise CheckFailed(
            "проверка 4: в реестре несколько строк с одной точкой входа "
            f"{duplicates} — член снимка лёг бы на произвольную из них"
        )

    matched: dict[str, Source] = {}
    missing: list[str] = []
    for record in records:
        normalized = normalize_url(record.entry_point)
        if normalized is None:
            raise CheckFailed(
                f"проверка 4: точка входа {record.entry_point!r} источника "
                f"{record.name!r} не нормализуется"
            )
        found = by_entry_point.get(normalized.value)
        if found is None:
            missing.append(f"{record.name} ({record.entry_point})")
            continue
        matched[record.name] = found
    if missing:
        raise CheckFailed(
            "проверка 4 (члены нашли строки реестра) не сошлась: строки реестра "
            f"нет у {len(missing)} источников — {missing[:10]}. Снимок лёг бы не "
            "на те источники, и знаменатель молча стал бы другим"
        )
    if len(matched) != len(records):
        raise CheckFailed(
            "проверка 4: имена источников в отчёте не уникальны — "
            f"{len(records)} записей дали {len(matched)} сопоставлений"
        )
    return matched


# --------------------------------------------------------------------------
# Командная строка
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Arguments:
    label: str
    report: Path | None
    document: Path
    verify_only: bool


def parse_args(argv: Sequence[str] | None = None) -> Arguments:
    parser = argparse.ArgumentParser(
        description=(
            "Перенос зафиксированного достижимого подмножества в снимок базы "
            "со сверкой трёх носителей. В сеть не ходит: замер сделан "
            "12.08.2026 и пересмотру задним числом не подлежит."
        ),
    )
    parser.add_argument("--label", required=True, help="метка снимка, например «этап-1»")
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="отчёт разведки (docs/разведка-источников.json); обязателен без --verify-only",
    )
    parser.add_argument(
        "--document",
        type=Path,
        required=True,
        help="выписка для человека (docs/достижимое-подмножество.md)",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="ничего не писать: только сверить снимок из базы с выпиской",
    )
    parsed = parser.parse_args(argv)
    label: str = parsed.label
    report: Path | None = parsed.report
    document: Path = parsed.document
    verify_only: bool = parsed.verify_only
    if verify_only and report is not None:
        parser.error("--report при --verify-only не нужен: сверяется снимок из базы")
    if not verify_only and report is None:
        parser.error("--report обязателен: состав переносится из отчёта разведки")
    return Arguments(label=label, report=report, document=document, verify_only=verify_only)


def print_carrier_verification(result: CarrierVerification) -> None:
    """Печать итога сверки носителей — ОДНА на всех, кто её печатает.

    Печатают двое: этот скрипт (после записи снимка и в режиме `--verify-only`)
    и приёмочный прогон (перед постановкой задач). Двух форматов у одного факта
    быть не должно: разошедшуюся сверку разбирают по выводу, и разбор пришлось
    бы вести по двум образцам — «Сверка носителей подмножества «…»» против
    «сверка носителей: снимок '…' и …». Хуже того, копии разъезжались и по
    потоку: одна писала расхождения в stderr, другая в stdout, то есть
    `2>/dev/null` у одного вызывающего прятал ровно то, ради чего сверка
    существует.

    Расхождения идут в stderr намеренно: сверка, которая не сошлась,
    останавливает и импорт, и прогон, и её причина обязана попасть в тот же
    поток, куда смотрят при разборе падения.
    """
    if result.agrees:
        print(
            f"сверка носителей: снимок {result.label!r} и {result.document_path} "
            "сошлись, расхождений нет"
        )
        return
    print(
        f"сверка носителей: снимок {result.label!r} и {result.document_path} "
        f"РАЗОШЛИСЬ, расхождений {len(result.mismatches)}:",
        file=sys.stderr,
    )
    for mismatch in result.mismatches:
        print(
            f"  · {mismatch.what}: в базе {mismatch.in_database}, "
            f"в документе {mismatch.in_document}",
            file=sys.stderr,
        )


async def _run(args: Arguments) -> int:
    engine = make_engine(str(get_settings().database_url))
    maker = make_sessionmaker(engine)
    try:
        async with maker() as session:
            try:
                if not args.verify_only:
                    assert args.report is not None  # обеспечено parse_args
                    await import_subset(
                        session,
                        label=args.label,
                        report=args.report,
                        document=args.document,
                        log=print,
                    )
                result = await verify_carriers(session, label=args.label, document=args.document)
            except SubsetImportError as exc:
                await session.rollback()
                print(f"ОТКАЗ: {exc}", file=sys.stderr)
                return 1
            print_carrier_verification(result)
            if not result.agrees:
                await session.rollback()
                if not args.verify_only:
                    print("снимок НЕ записан: носители разошлись", file=sys.stderr)
                return 1
            if not args.verify_only:
                await session.commit()
                print("транзакция зафиксирована")
            return 0
    finally:
        await engine.dispose()


def main(argv: Sequence[str] | None = None) -> int:
    return asyncio.run(_run(parse_args(argv)))


if __name__ == "__main__":
    raise SystemExit(main())
