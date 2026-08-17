"""Построение выписки достижимого подмножества по отчёту разведки.

Выписка — носитель, который читает ЧЕЛОВЕК, и одновременно один из трёх
носителей, которые сверяет приёмка (`import_reachable_subset.py`,
`verify_carriers`). Отсюда два требования, и они не совпадают: текст обязан
быть читаемым и обязан разбираться шаблонами сверки до последнего числа.

Сторожа здесь про второе. Главный из них — единственный, где ответ известен
НЕЗАВИСИМО от генератора: отчёт разведки этапа 1 лежит в репозитории, и рядом
лежит выписка, написанная по нему руками и зафиксированная приёмкой. Генератор,
которому дали тот отчёт, обязан воспроизвести все её числа, все имена
невошедших и все классы причин. Всё остальное — синтетика на ловушки,
названные при разборе задачи.

Сети и базы здесь нет: генератор читает JSON и пишет текст.
"""

import json
import re
from pathlib import Path
from typing import Any

import pytest
from build_subset_document import DocumentBuildError, build_document, main
from import_reachable_subset import (
    SubsetDocument,
    classify_document_reason,
    load_report,
    parse_document,
    verdict_of,
)

_BACKEND = Path(__file__).resolve().parents[2]
REPORT = _BACKEND / "docs" / "разведка-источников.json"
DOCUMENT = _BACKEND / "docs" / "достижимое-подмножество.md"


def _source(
    name: str,
    *,
    entry_point_field: str = "rss",
    host: str | None = None,
    status: str = "ok",
    response_status: int | None = 200,
    robots_status: int | None = None,
    error: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Запись отчёта разведки той формы, которую читает `load_report`."""
    hostname = host or f"{name.lower()}.example"
    item: dict[str, Any] = {
        "entry": {
            "name": name,
            "entry_point": f"https://{hostname}/feed",
            "entry_point_field": entry_point_field,
            "host": hostname,
        },
        "status": status,
    }
    if response_status is not None:
        item["response"] = {"status": response_status}
    if robots_status is not None:
        item["robots"] = {"status": robots_status}
    if error is not None:
        item["error"] = error
    return item


def _report_file(
    tmp_path: Path,
    sources: list[dict[str, Any]],
    *,
    registry_records_total: int | None = None,
    machine_sources_selected: int | None = None,
    extra_meta: dict[str, Any] | None = None,
) -> Path:
    meta: dict[str, Any] = {
        "script": "probe_sources.py",
        "purpose": "Фиксация достижимого подмножества машинных источников.",
        "started_at_utc": "2026-08-17T09:00:00+00:00",
        "vantage": "одна сеть, один адрес, одно время суток",
        "user_agent": "ORION-Aggregator/0.1 (+https://orion.example/bot)",
        "registry_records_total": registry_records_total
        if registry_records_total is not None
        else len(sources),
        "machine_sources_selected": machine_sources_selected
        if machine_sources_selected is not None
        else len(sources),
        "request_timeout_s": 20.0,
        "host_delay_ms": 2000,
        "concurrency": 4,
        "retries": 0,
        "tls_verification": "включена всегда; провал TLS записан как результат замера",
    }
    meta.update(extra_meta or {})
    path = tmp_path / "разведка.json"
    path.write_text(
        json.dumps({"meta": meta, "sources": sources}, ensure_ascii=False), encoding="utf-8"
    )
    return path


def _parsed(text: str, tmp_path: Path, name: str = "выписка.md") -> SubsetDocument:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return parse_document(path)


def _flat(text: str) -> str:
    """Текст, схлопнутый по пробелам, — ровно так его читает `parse_document`.

    Проза выписки переносится по 80 символов, поэтому оборот проверяется по
    схлопнутому тексту: иначе тест ловил бы место переноса, а не формулировку."""
    return re.sub(r"\s+", " ", text)


# --- 1. Сверка с зафиксированной выпиской этапа 1 ------------------------------


def test_the_stage_one_report_regenerates_the_fixed_stage_one_document(tmp_path: Path) -> None:
    """Единственная проверка, где правильный ответ получен не отсюда.

    Выписка этапа 1 написана человеком по отчёту этапа 1 и зафиксирована
    приёмкой. Генератор, которому дан тот же отчёт, обязан выдать те же шесть
    чисел, тот же поимённый список невошедших и те же классы причин. Совпадения
    текстов не требуется: сверка носителей сравнивает причины по классу, а не
    буквально."""
    fixed = parse_document(DOCUMENT)

    built = _parsed(build_document(REPORT), tmp_path)

    assert built.registry_records_total == fixed.registry_records_total
    assert built.machine_sources == fixed.machine_sources
    assert built.subset_size == fixed.subset_size
    assert built.feeds == fixed.feeds
    assert built.apis == fixed.apis
    assert built.hosts == fixed.hosts
    assert sorted(row.name for row in built.rejected) == sorted(row.name for row in fixed.rejected)
    assert {row.name: row.reason_class for row in built.rejected} == {
        row.name: row.reason_class for row in fixed.rejected
    }


# --- 2. Причина невошедшего ----------------------------------------------------


def test_the_rejected_reason_is_canonical_and_not_the_raw_text_of_the_verdict(
    tmp_path: Path,
) -> None:
    """Текст причины пишется ПО КЛАССУ вердикта, а не копированием
    `verdict.reason`.

    Ловушка проверена прогоном при разборе задачи: `classify_document_reason`
    смотрит на «403» и «404» РАНЬШЕ, чем на «недостижим», поэтому причина
    «источник недостижим: http_error — сервер вернул 403» опозналась бы
    документом как `bot_protection`, а в базе та же запись лежит как
    `unreachable`. Сверка носителей разошлась бы на шаге 5 — уже после того,
    как снимок залит."""
    record = _source(
        "Сервер с кодом в тексте отказа",
        status="request_failed",
        response_status=None,
        error={"kind": "http_error", "detail": "сервер вернул 403 при соединении"},
    )
    path = _report_file(tmp_path, [_source("Живой"), record])
    report = load_report(path)
    stored = verdict_of(report.records[1], probed_on=report.probed_on)

    parsed = _parsed(build_document(path), tmp_path)

    assert [row.name for row in parsed.rejected] == ["Сервер с кодом в тексте отказа"]
    assert parsed.rejected[0].reason_class == stored.reason_class
    assert "403" not in parsed.rejected[0].reason


def test_a_reason_that_no_longer_classifies_back_refuses_the_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Генератор проверяет СЕБЯ: каждая написанная причина обязана опознаваться
    обратно в тот класс, который дал вердикт замера.

    Без этой проверки расхождение носителей рождается молча — в тексте, который
    выглядит правильным, — и обнаруживается приёмочным прогоном после заливки
    снимка."""
    import build_subset_document as generator

    broken = dict(generator.REASON_TEXT_BY_CLASS)
    broken[next(iter(broken))] = "по причинам, которых разбор не знает"
    monkeypatch.setattr(generator, "REASON_TEXT_BY_CLASS", broken)
    path = _report_file(
        tmp_path,
        [_source("Живой"), _source("Запрет", status="skipped_by_robots", response_status=None)],
    )

    with pytest.raises(DocumentBuildError, match="причин"):
        build_document(path)


# --- 3. Числа --------------------------------------------------------------------


def test_the_document_declares_the_polled_count_not_the_count_in_the_file(
    tmp_path: Path,
) -> None:
    """В слоте «N машинных» стоит число ОПРОШЕННЫХ, а не число машинных записей
    файла.

    Именно это число сверяется со строками реестра в базе (проверка 1) и с
    размером снимка (`verify_carriers`), а записи стоп-листа в базу не
    попадают. Число из файла при этом не пропадает — оно названо рядом, иначе
    выписка выглядела бы как потерявшая источник."""
    path = _report_file(
        tmp_path,
        [_source("Живой"), _source("Запрет", status="skipped_by_robots", response_status=None)],
        registry_records_total=4,
        extra_meta={
            "machine_sources_in_file": 3,
            "stoplisted_skipped": 1,
            "stoplisted": [
                {
                    "index": 2,
                    "name": "Снятый источник",
                    "domain": "snyatyi.example",
                    "decided_on": "16.08.2026",
                    "reason": "заказчик отказался от источника",
                }
            ],
        },
    )

    text = build_document(path)
    parsed = _parsed(text, tmp_path)

    flat = _flat(text)
    assert parsed.registry_records_total == 4
    assert parsed.machine_sources == 2
    assert "подпадают 3, к опросу взяты **2 машинных**" in flat
    assert "Снятый источник" in flat
    assert "заказчик отказался от источника" in flat


def test_the_numerals_agree_with_the_counts(tmp_path: Path) -> None:
    """Русское числительное согласуется: «1 лента и 1 программный интерфейс, на
    1 различном хосте».

    Проверка не про красоту: шаблоны сверки цепляются за КОРЕНЬ слова именно
    затем, чтобы согласование было возможно, и выписка с «1 лент» читалась бы
    как машинный вывод, которому не доверяют."""
    path = _report_file(
        tmp_path,
        [
            _source("Лента", host="общий.example"),
            _source("Интерфейс", entry_point_field="api", host="общий.example"),
            _source("Запрет", status="skipped_by_robots", response_status=None),
        ],
    )

    text = build_document(path)
    parsed = _parsed(text, tmp_path)

    assert (parsed.subset_size, parsed.feeds, parsed.apis, parsed.hosts) == (2, 1, 1, 1)
    assert "2 источника:** 1 лента и 1 программный интерфейс" in _flat(text)
    assert "на **1** различном хосте" in _flat(text)


def test_a_reachable_sitemap_source_is_named_because_the_summary_cannot_count_it(
    tmp_path: Path,
) -> None:
    """Достижимая карта сайта — ни лента, ни программный интерфейс, и врезка
    подмножества третьего слагаемого не знает.

    Сверка носителей этого НЕ ловит (`feeds` и `apis` сличаются порознь), то
    есть прогон не упадёт, а опубликованная фраза перестанет сходиться сама с
    собой. Поэтому такие источники названы отдельной строкой, а не потеряны
    между слагаемыми."""
    path = _report_file(
        tmp_path,
        [
            _source("Лента"),
            _source("Карта сайта", entry_point_field="url"),
            _source("Запрет", status="skipped_by_robots", response_status=None),
        ],
    )

    text = build_document(path)
    parsed = _parsed(text, tmp_path)

    assert parsed.subset_size == 2
    assert parsed.feeds + parsed.apis == 1
    assert "карты сайта (Карта сайта)" in _flat(text)


# --- 4. Отказы -------------------------------------------------------------------


def test_a_report_where_every_source_is_reachable_is_refused(tmp_path: Path) -> None:
    """Пустая таблица невошедших — документ, который разбор сверки не примет
    вовсе. Отказ здесь, с названной причиной, лучше файла, который упадёт на
    шаге приёмки."""
    path = _report_file(tmp_path, [_source("Живой"), _source("Тоже живой")])

    with pytest.raises(DocumentBuildError, match="невошедших"):
        build_document(path)


def test_a_report_whose_meta_disagrees_with_its_own_records_is_refused(tmp_path: Path) -> None:
    """`machine_sources_selected` обязан совпадать с числом записей отчёта.

    Расхождение означает правленый руками отчёт, а число из `meta` едет в
    документ и оттуда в проверку 1. Строить выписку по такому отчёту — значит
    подгонять знаменатель приёмки."""
    path = _report_file(
        tmp_path,
        [_source("Живой"), _source("Запрет", status="skipped_by_robots", response_status=None)],
        machine_sources_selected=3,
    )

    with pytest.raises(DocumentBuildError, match="machine_sources_selected"):
        build_document(path)


# --- 5. Запуск -------------------------------------------------------------------


def test_main_writes_a_document_that_the_acceptance_parser_reads(tmp_path: Path) -> None:
    """Запуск как инструмента: на выходе файл, который читает тот самый разбор,
    которым его будет читать приёмка."""
    out = tmp_path / "достижимое-подмножество-этап-2.md"

    main(["--report", str(REPORT), "--out", str(out)])

    parsed = parse_document(out)
    assert parsed.machine_sources == load_report(REPORT).machine_sources_selected
    assert all(row.reason_class is not None for row in parsed.rejected)
    assert all(classify_document_reason(row.reason) is not None for row in parsed.rejected)


def test_a_truncated_probe_report_is_refused_by_code_and_not_by_traceback(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Отчёт с недоопрошенным источником (оборванный дедлайном прогон) выпиской
    не оформляется.

    Статус `not_probed_deadline` раскладке причин не подчиняется, и это
    правильно: «мы не успели» — не «источник недостижим». Проверяется здесь
    ответ ИНСТРУМЕНТА: код 1 и строка о причине, а не трассировка, — потому что
    отказ разбора отчёта прилетает из `import_reachable_subset`, мимо
    собственного класса ошибок."""
    path = _report_file(
        tmp_path,
        [
            _source("Живой"),
            _source("Не успели", status="not_probed_deadline", response_status=None),
        ],
    )

    with pytest.raises(SystemExit) as exit_info:
        main(["--report", str(path)])

    assert exit_info.value.code == 1
    assert "выписка не построена" in capsys.readouterr().err
