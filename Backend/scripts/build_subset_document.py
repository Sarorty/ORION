"""Построение выписки достижимого подмножества по отчёту разведки.

Это ИНСТРУМЕНТ, а не тест: он читает один файл (отчёт `probe_sources.py`) и
пишет один файл (`docs/достижимое-подмножество-<метка>.md`). В сеть не ходит, в
базу не смотрит, ничего не решает сам.

ЗАЧЕМ ОН НУЖЕН. Выписка — один из трёх носителей состава подмножества (два
других: отчёт разведки и снимок в базе), и приёмка сверяет их между собой
(`import_reachable_subset.py`, `verify_carriers`). До этого файла выписка
писалась руками, и это работало ровно потому, что источников было 72, а
невошедших — 12. На 327 источниках ручная выписка — это перенос шести чисел и
нескольких десятков строк таблицы между документами, то есть ровно та работа,
на которой числа расходятся: ошибка рождается при переносе, а не при
рассуждении. Здесь переносит код, а сверка носителей продолжает сравнивать
ТРИ представления: документ строится по отчёту, снимок в базе кладётся другим
инструментом и по своим правилам, и сходятся они или нет — по-прежнему вопрос,
а не следствие.

ЧЕГО ЭТОТ СКРИПТ НЕ ДЕЛАЕТ. Он не выбирает состав подмножества и не может его
подправить: числа берутся из отчёта, а достижимость считает не своя формула, а
та же `is_reachable`/`verdict_of`, которой снимок ложится в базу. Ручки
«объявить другое число машинных» здесь намеренно нет: это и был бы способ
пройти проверку 1 подгонкой знаменателя вместо починки причины.

ЧТО ОН ПРОВЕРЯЕТ ЗА СОБОЙ (грамматика выписки — не наша, а `parse_document`,
и она строже, чем кажется):

* каждая написанная причина обязана опознаваться `classify_document_reason`
  ОБРАТНО в тот же класс, что дал вердикт замера. Иначе — отказ. Ловушка
  настоящая: разбор выписки смотрит на «403» и «404» раньше, чем на
  «недостижим», поэтому дословно скопированный текст отказа «источник
  недостижим: http_error — сервер вернул 403» опознался бы как защита от
  роботов, тогда как в базе та же запись лежит недостижимой. Разошлись бы
  носители на шаге 5 — уже после заливки снимка;
* готовый текст прогоняется через настоящий `parse_document`, и всё, что тот
  достал, сверяется с тем, из чего текст построен. Проверка через файл, а не
  «по памяти», потому что единственный авторитет по грамматике — код разбора,
  а он читает файлы.

Запуск (из каталога Backend):

    uv run python scripts/build_subset_document.py \
        --report docs/разведка-источников-этап-2.json \
        --out docs/достижимое-подмножество-этап-2.md

Без `--out` текст печатается в stdout — так его удобно посмотреть до записи.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import textwrap
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from import_reachable_subset import (
    ProbeRecord,
    ProbeReport,
    ReasonClass,
    SubsetImportError,
    Verdict,
    classify_document_reason,
    load_report,
    parse_document,
    verdict_of,
)

from orion_aggregator.domain.url import normalize_url


class DocumentBuildError(Exception):
    """Выписка не построена: отчёт не годится либо текст не сошёлся с разбором.

    Отказ, а не файл с оговоркой: документ, который не читается сверкой или
    читается не тем, чем построен, — это не «черновик», а будущее расхождение
    носителей на шаге приёмки, когда снимок уже залит."""


# --------------------------------------------------------------------------
# Причины невошедших
# --------------------------------------------------------------------------

REASON_TEXT_BY_CLASS: Mapping[ReasonClass, str] = {
    ReasonClass.ROBOTS_DISALLOWED: "`robots.txt` запрещает точку входа",
    ReasonClass.ROBOTS_UNAVAILABLE: (
        "`robots.txt` ответил {robots} — RFC 9309 §2.3.1.4 требует полного запрета"
    ),
    ReasonClass.BOT_PROTECTION: "точка входа ответила 403 — защита от роботов",
    ReasonClass.PAGE_NOT_FOUND: "точка входа ответила 404 — адрес мёртв",
    ReasonClass.UNREACHABLE: "источник недостижим: {kind}",
}
"""Канонический текст причины ПО КЛАССУ вердикта — не по тексту вердикта.

Текст `Verdict.reason` пишется для базы и несёт подробности замера (код ответа,
текст исключения, дату). В выписке те же подробности опасны: разбор документа
опознаёт класс по словам и числам в тексте, и число «403» внутри описания
сетевого отказа переопределяет смысл всей строки. Поэтому здесь ровно по одной
формулировке на класс, а подставляется только та подробность, которая класс не
меняет (код `robots.txt`, вид сетевого отказа) — и подставленный результат всё
равно проверяется обратным опознанием (`_reason_text`)."""


def _reason_text(record: ProbeRecord, verdict: Verdict) -> str:
    """Текст причины для таблицы: класс — из вердикта, подробность — из записи."""
    template = REASON_TEXT_BY_CLASS.get(verdict.reason_class)
    if template is None:
        raise DocumentBuildError(
            f"источник {record.name!r}: для класса причин {verdict.reason_class.value!r} "
            "нет формулировки выписки"
        )
    text = template.format(
        robots=record.robots_status if record.robots_status is not None else "5xx",
        kind=record.error_kind or "сеть или TLS",
    )
    recognized = classify_document_reason(text)
    if recognized is not verdict.reason_class:
        raise DocumentBuildError(
            f"источник {record.name!r}: причина {text!r} опознаётся разбором выписки как "
            f"{recognized.value if recognized else 'ничто'}, а замер дал "
            f"{verdict.reason_class.value!r}. Документ не записан: иначе расхождение "
            "носителей обнаружилось бы на сверке — после того, как снимок залит в базу"
        )
    return text


# --------------------------------------------------------------------------
# Русское числительное
# --------------------------------------------------------------------------


def _plural(count: int, one: str, few: str, many: str) -> str:
    """Форма существительного при числе.

    Своя, а не заимствованная из `model_acceptance_run.py`: тамошние словари
    заканчиваются на четырёх (модели больше не нужно), а здесь числа настоящие
    и любые. Шаблоны разбора цепляются за корень слова именно затем, чтобы
    согласование было возможно, — выписка с «1 лент» читается как машинный
    вывод, которому не доверяют."""
    tail = count % 100
    if 11 <= tail <= 14:
        return many
    match count % 10:
        case 1:
            return one
        case 2 | 3 | 4:
            return few
        case _:
            return many


def _phrase(count: int, one: str, few: str, many: str) -> str:
    return f"{count} {_plural(count, one, few, many)}"


def _feeds_phrase(count: int) -> str:
    return _phrase(count, "лента", "ленты", "лент")


def _apis_phrase(count: int) -> str:
    return _phrase(
        count, "программный интерфейс", "программных интерфейса", "программных интерфейсов"
    )


# --------------------------------------------------------------------------
# Факты выписки
# --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SubsetFacts:
    """Всё, что выписка утверждает, — посчитанное ОДИН раз.

    Один набор чисел на весь скрипт: и текст, и проверка текста читают его, а
    не считают каждый своё. Два независимых счёта здесь были бы не строгостью,
    а вторым местом для ошибки — сверку носителей делает приёмка, и делает её
    по другим носителям."""

    registry_records_total: int
    machine_sources: int
    """Взято к опросу — то самое число, которое проверка 1 сверяет со строками
    реестра в базе."""

    machine_in_file: int
    """Подпало под правило отбора В ФАЙЛЕ: с записями стоп-листа."""

    subset_size: int
    feeds: int
    apis: int
    hosts: int
    sitemaps: tuple[str, ...]
    """Достижимые источники, которые ни лента, ни интерфейс (карты сайта):
    врезка подмножества третьего слагаемого не знает."""

    rows: tuple[tuple[str, str, ReasonClass], ...]
    """Строки таблицы невошедших: имя, текст причины, класс ПО ЗАМЕРУ."""


def _load_meta(path: Path) -> Mapping[str, Any]:
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    meta = payload.get("meta") if isinstance(payload, dict) else None
    if not isinstance(meta, dict):
        raise DocumentBuildError(f"{path}: в отчёте нет объекта meta")
    return meta


def _hosts_of(records: Sequence[ProbeRecord]) -> int:
    """Различных хостов среди достижимых — по НОРМАЛИЗОВАННОЙ точке входа.

    Ключ тот же, каким считает сверка носителей (`verify_carriers`), а не поле
    `host` записи отчёта: там хост хранится сырым, вместе с `www.`, и на паре
    «example.com» + «www.example.com» два счёта разошлись бы."""
    hosts: set[str] = set()
    for record in records:
        normalized = normalize_url(record.entry_point)
        if normalized is None:
            raise DocumentBuildError(
                f"источник {record.name!r}: точка входа {record.entry_point!r} не "
                "нормализуется — по такому отчёту нельзя посчитать хосты подмножества"
            )
        hosts.add(normalized.host)
    return len(hosts)


def collect_facts(report: ProbeReport, meta: Mapping[str, Any]) -> SubsetFacts:
    """Считает по отчёту всё, что утверждает выписка. Ни одного числа со стороны."""
    if report.machine_sources_selected != len(report.records):
        raise DocumentBuildError(
            f"{report.path}: meta.machine_sources_selected = "
            f"{report.machine_sources_selected}, а записей в отчёте {len(report.records)}. "
            "Отчёт правлен руками: число из meta едет в выписку и оттуда в проверку 1"
        )

    verdicts = [verdict_of(record, probed_on=report.probed_on) for record in report.records]
    pairs = list(zip(report.records, verdicts, strict=True))
    reachable = [record for record, verdict in pairs if verdict.reachable]
    rejected = [(record, verdict) for record, verdict in pairs if not verdict.reachable]

    if not rejected:
        raise DocumentBuildError(
            f"{report.path}: недостижимых нет ни одного, а таблица невошедших в выписке "
            "обязательна — разбор приёмки пустую таблицу не принимает. Такой замер "
            "оформляется руками, с оговоркой, а не молча документом, который не читается"
        )
    names = [record.name for record, _ in rejected]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise DocumentBuildError(
            f"в отчёте несколько невошедших с одним именем: {duplicates}. Таблица выписки "
            "различает источники по имени, и разбор такую таблицу отвергает"
        )
    for record in report.records:
        if "|" in record.name:
            raise DocumentBuildError(
                f"имя источника {record.name!r} содержит «|»: строка таблицы перестанет "
                "быть строкой о двух столбцах"
            )

    machine_in_file = meta.get("machine_sources_in_file")
    if not isinstance(machine_in_file, int):
        # Отчёты, снятые до того, как разведка узнала о стоп-листе, этого поля
        # не несут: тогда «машинных в файле» и «взято к опросу» — одно число.
        machine_in_file = report.machine_sources_selected

    return SubsetFacts(
        registry_records_total=report.registry_records_total,
        machine_sources=report.machine_sources_selected,
        machine_in_file=machine_in_file,
        subset_size=len(reachable),
        feeds=sum(1 for record in reachable if record.entry_point_field == "rss"),
        apis=sum(1 for record in reachable if record.entry_point_field == "api"),
        hosts=_hosts_of(reachable),
        sitemaps=tuple(
            record.name for record in reachable if record.entry_point_field not in ("rss", "api")
        ),
        rows=tuple(
            (record.name, _reason_text(record, verdict), verdict.reason_class)
            for record, verdict in rejected
        ),
    )


# --------------------------------------------------------------------------
# Текст
# --------------------------------------------------------------------------


_WIDTH = 80
"""Ширина переноса прозы — как у остальных документов каталога `docs/`.

Перенос безопасен для сверки и не «на глаз»: разбор выписки схлопывает пробелы
(`re.sub(r"\\s+", " ", text)`) прежде, чем искать факты, поэтому перенос строки
внутри оборота ничего не меняет — в том числе для зазора в 80 символов у строки
итогов, который считается уже по схлопнутому тексту. А документ с трёхсотзнач-
ными строками нечитаем в редакторе и неразбираем в diff — то есть плохо
выполняет ровно ту работу, ради которой пишется человеку."""


def _paragraph(text: str, *, bullet: bool = False) -> str:
    return textwrap.fill(
        " ".join(text.split()),
        width=_WIDTH,
        subsequent_indent="  " if bullet else "",
        # Ни дефис, ни длинное слово не разрываются: перенос внутри
        # «страницы-разделы» или внутри `If-None-Match` — это опечатка на вид,
        # а внутри пути или адреса — ещё и неверная цитата.
        break_on_hyphens=False,
        break_long_words=False,
    )


def _totals_sentence(facts: SubsetFacts, *, stoplisted: int) -> str:
    """Строка итогов — тот самый слот, из которого проверка 1 берёт «N машинных».

    Число здесь — ОПРОШЕННЫЕ (после стоп-листа): именно с ним сверяются строки
    реестра в базе и размер снимка. Число машинных записей файла при этом не
    пропадает — оно названо рядом, но БЕЗ слова «машинных» и без
    markdown-выделения. Оба ограничения от шаблона разбора: зазор до искомого
    числа не должен содержать ни одной звёздочки и не длиннее 80 символов, а
    первое же «N машинных» после «записей реестра» и будет прочитано как
    ответ."""
    records = _plural(facts.registry_records_total, "записи", "записи", "записей")
    machines = _plural(facts.machine_sources, "машинный", "машинных", "машинных")
    if stoplisted:
        head = (
            f"Из {facts.registry_records_total} {records} реестра под правило отбора "
            f"подпадают {facts.machine_in_file}, к опросу взяты "
            f"**{facts.machine_sources} {machines}**"
        )
    else:
        head = (
            f"Из {facts.registry_records_total} {records} реестра "
            f"**{facts.machine_sources} {machines}**"
        )
    tail = " — те, у кого объявлена лента или программный интерфейс либо тип «карта сайта»."
    listings = facts.registry_records_total - facts.machine_in_file
    if listings > 0:
        tail += (
            f" Остальные {_phrase(listings, 'запись', 'записи', 'записей')} — "
            "страницы-разделы, их обход относится к этапу 5 и здесь не рассматривается."
        )
    return head + tail


def _stoplist_paragraph(stoplisted: Sequence[Mapping[str, Any]]) -> str:
    if not stoplisted:
        return ""
    lines = [
        _paragraph(
            "**Снято стоп-листом: "
            f"{_phrase(len(stoplisted), 'источник', 'источника', 'источников')}.** "
            "Это названное решение заказчика по конкретному источнику, а не результат "
            "замера: к таким источникам разведка не ходила вовсе, и в реестр базы они "
            "не попадают."
        ),
        "",
    ]
    lines.extend(
        _paragraph(
            f"* {item.get('name', '')} (`{item.get('domain', '')}`), "
            f"решение от {item.get('decided_on', '')} — {item.get('reason', '')}",
            bullet=True,
        )
        for item in stoplisted
    )
    return "\n".join(lines)


def _sitemap_paragraph(names: Sequence[str]) -> str:
    """Достижимые источники, которые не лента и не программный интерфейс.

    Врезка о подмножестве знает ровно два слагаемых, и сверка носителей
    сравнивает их ПОРОЗНЬ — то есть карту сайта в подмножестве она пропустит, а
    опубликованная фраза «N источников: X лент и Y интерфейсов» перестанет
    сходиться сама с собой. Молчать об этом нельзя, а менять грамматику врезки
    в одностороннем порядке тем более (её читает зафиксированный разбор),
    поэтому такие источники названы отдельной строкой."""
    if not names:
        return ""
    listed = ", ".join(names)
    counted = _phrase(
        len(names), "достижимый источник", "достижимых источника", "достижимых источников"
    )
    return _paragraph(
        f"Ещё {counted} — карты сайта ({listed}). Врезка выше их не называет: её читает "
        "сверка носителей (`scripts/import_reachable_subset.py`), а третьего слагаемого "
        "её грамматика не знает — поэтому сумма лент и интерфейсов меньше размера "
        f"подмножества на {len(names)}."
    )


def render(
    facts: SubsetFacts,
    *,
    report: ProbeReport,
    meta: Mapping[str, Any],
    stoplisted: Sequence[Mapping[str, Any]],
) -> str:
    """Текст выписки по посчитанным фактам."""
    blocks: list[str] = [
        "# Достижимое подмножество источников",
        _paragraph(
            f"**Замер:** {report.probed_on:%d.%m.%Y} · "
            "**Инструмент:** `scripts/probe_sources.py` · "
            f"**Данные:** `{report.path}` · **Выписка:** построена "
            "`scripts/build_subset_document.py` по этому отчёту, числа руками не правились."
        ),
    ]
    purpose = meta.get("purpose")
    if isinstance(purpose, str) and purpose:
        blocks.append("\n".join(f"> {line}" for line in _paragraph(purpose).splitlines()))

    blocks.append("## Результат")
    blocks.append(_paragraph(_totals_sentence(facts, stoplisted=len(stoplisted))))
    stoplist_block = _stoplist_paragraph(stoplisted)
    if stoplist_block:
        blocks.append(stoplist_block)
    blocks.append(
        _paragraph(
            "**Достижимое подмножество — "
            f"{_phrase(facts.subset_size, 'источник', 'источника', 'источников')}:** "
            f"{_feeds_phrase(facts.feeds)} и {_apis_phrase(facts.apis)}, на "
            f"**{facts.hosts}** "
            f"{_plural(facts.hosts, 'различном хосте', 'различных хостах', 'различных хостах')}."
        )
    )
    sitemap_block = _sitemap_paragraph(facts.sitemaps)
    if sitemap_block:
        blocks.append(sitemap_block)

    blocks.append("## Критерий")
    blocks.append(
        "Источник входит в подмножество, если выполнены оба условия:\n\n"
        "1. `robots.txt` хоста не запрещает нашему представлению его точку входа;\n"
        "2. точка входа ответила кодом 2xx.\n\n"
        "Критерий смотрит на доступ, а не на содержание: источник с пустой лентой в\n"
        "подмножество входит — то, что он ничего не публикует, факт о его здоровье, а не\n"
        "о нашей способности его скачать."
    )

    blocks.append("## Кто не вошёл и почему")
    table = ["| Источник | Причина |", "|---|---|"]
    table.extend(f"| {name} | {reason} |" for name, reason, _ in facts.rows)
    # Таблица склеивается БЕЗ пустых строк внутри: разбор обрывает тело на
    # первой же строке, не начинающейся с `|`, и делает это молча — хвост
    # таблицы просто не существовал бы для сверки.
    blocks.append("\n".join(table))

    boundaries = meta.get("boundaries")
    if isinstance(boundaries, list) and boundaries:
        blocks.append("## Что этот замер НЕ утверждает")
        blocks.append(
            _paragraph(
                "Границы перенесены из `meta.boundaries` отчёта: число «столько-то "
                "источников достижимо» без них читается как утверждение сильнее того, "
                "которое замер делает."
            )
            + "\n\n"
            + "\n".join(_paragraph(f"* {item}", bullet=True) for item in boundaries)
        )
    return "\n\n".join(blocks) + "\n"


def _verify(text: str, facts: SubsetFacts) -> None:
    """Прогоняет готовый текст через НАСТОЯЩИЙ разбор выписки и сверяет всё, что
    тот достал, с тем, из чего текст построен.

    Через временный файл, а не «по памяти»: единственный авторитет по
    грамматике — код разбора, а он читает файлы. Проверка ловит и опечатку в
    обороте, и потерянный хвост таблицы, и лишнюю звёздочку в зазоре строки
    итогов — то есть ровно те поломки, которые иначе обнаружились бы приёмочным
    прогоном, уже после заливки снимка."""
    with tempfile.TemporaryDirectory() as directory:
        probe = Path(directory) / "выписка.md"
        probe.write_text(text, encoding="utf-8")
        parsed = parse_document(probe)

    mismatches = [
        f"{what}: в тексте {built}, по отчёту {wanted}"
        for what, built, wanted in (
            ("записей реестра", parsed.registry_records_total, facts.registry_records_total),
            ("машинных источников", parsed.machine_sources, facts.machine_sources),
            ("размер подмножества", parsed.subset_size, facts.subset_size),
            ("лент", parsed.feeds, facts.feeds),
            ("программных интерфейсов", parsed.apis, facts.apis),
            ("хостов", parsed.hosts, facts.hosts),
        )
        if built != wanted
    ]
    # Классы причин сверяются с ЗАМЕРОМ, а не с текстом строки: совпадение
    # текста с самим собой ничего не проверяет, а вопрос здесь ровно один —
    # прочтёт ли приёмка написанное так же, как его понял замер.
    read_back = [(row.name, row.reason_class) for row in parsed.rejected]
    measured = [(name, reason_class) for name, _, reason_class in facts.rows]
    if read_back != measured:
        mismatches.append(
            f"таблица невошедших: разобрано {len(read_back)} строк из {len(measured)}; "
            f"расходятся {[pair for pair in read_back if pair not in measured]}"
        )
    if mismatches:
        raise DocumentBuildError(
            "построенный текст читается разбором приёмки не так, как построен: "
            + "; ".join(mismatches)
        )


def build_document(report_path: Path) -> str:
    """Текст выписки по отчёту разведки. Проверен разбором приёмки.

    Все семь фактов выписки выводятся из отчёта, ни один не задаётся снаружи:
    `registry_records_total` и `machine_sources_selected` — из `meta`, состав
    подмножества — формулой `is_reachable` (через `verdict_of`), причины
    невошедших — по классу вердикта."""
    report = load_report(report_path)
    meta = _load_meta(report_path)
    facts = collect_facts(report, meta)

    raw_stoplisted = meta.get("stoplisted")
    stoplisted: list[Mapping[str, Any]] = (
        [item for item in raw_stoplisted if isinstance(item, dict)]
        if isinstance(raw_stoplisted, list)
        else []
    )

    text = render(facts, report=report, meta=meta, stoplisted=stoplisted)
    _verify(text, facts)
    return text


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Выписка достижимого подмножества по отчёту разведочного прогона.",
    )
    parser.add_argument("--report", type=Path, required=True, help="отчёт probe_sources.py (JSON)")
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="куда записать выписку (.md); без него текст печатается в stdout",
    )
    args = parser.parse_args(argv)

    try:
        text = build_document(args.report)
    except (DocumentBuildError, SubsetImportError) as error:
        # `SubsetImportError` — отказы разбора самого отчёта (`load_report`,
        # `verdict_of`): неизвестный статус источника, оборванный дедлайном
        # прогон, отчёт не той формы. Тексты у них уже точные, и превращать их
        # в трассировку незачем: инструмент отвечает кодом, а не стеком.
        print(f"выписка не построена: {error}", file=sys.stderr)
        raise SystemExit(1) from None

    if args.out is None:
        print(text, end="")
        return
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(text, encoding="utf-8")
    print(f"выписка записана: {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
