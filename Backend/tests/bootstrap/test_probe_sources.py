"""Отбор источников к разведке: КОГО `probe_sources.py` идёт опрашивать.

Сторож здесь ровно один, и он про совпадение двух отборов. Разведка меряет
достижимость, импорт реестра заводит строки в базе, а `import_reachable_subset`
кладёт снимок подмножества только тогда, когда отчёт разведки описывает РОВНО
тот реестр, что лежит в базе (проверка 1: `len(probe.records) ==
machine_sources_selected == doc.machine_sources == len(registry)`). Значит,
любое расхождение между «кого опросили» и «кого ввозим» — не косметика, а
приёмочный прогон, который не начнётся.

Расходятся они по одной причине: стоп-лист источников (`SOURCE_STOPLIST`) —
наша политика, а не свойство файла реестра, и до 17.08.2026 о ней знал только
импорт. Тесты этого файла сторожат, что о ней знает и разведка, — и знает ПО
ТОМУ ЖЕ КЛЮЧУ (нормализованный хост домашнего адреса), а не по похожему.

Сети здесь нет ни в одном тесте: `load_machine_sources` и `build_report`
читают файл и складывают числа, ничего не запрашивая.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from import_registry import SOURCE_STOPLIST, StoplistEntry, load_records, plan_import
from probe_sources import ProbeArgs, SourceProbe, build_report, load_machine_sources

from orion_aggregator.config import get_settings

_BACKEND = Path(__file__).resolve().parents[2]
REGISTRY = _BACKEND / "registry" / "sources.json"
"""Боевой реестр из репозитория. Тесты этого файла идут по нему намеренно:
отбор, проверенный только на выдуманных записях, проверен на выдуманном
реестре, а сходиться отборы обязаны на том файле, который поедет в прогон."""


def _feed_record(name: str, *, url: str, rss: str) -> dict[str, Any]:
    """Машинная запись реестра минимальной формы: имя, домашний адрес, лента."""
    return {"name": name, "type": "rss", "url": url, "rss": rss, "lang": "en"}


def _registry_file(tmp_path: Path, records: list[dict[str, Any]]) -> Path:
    path = tmp_path / "sources.json"
    path.write_text(json.dumps({"sources": records}, ensure_ascii=False), encoding="utf-8")
    return path


# --- 1. Отбор разведки == отбор импорта ---------------------------------------


def test_the_real_registry_is_probed_exactly_where_the_import_would_import() -> None:
    """Главный сторож файла: на боевом реестре разведка опрашивает поимённо тех
    и только тех, кого импорт заводит в базу.

    Сравниваются списки, а не множества: порядок отчёта — порядок реестра, и
    он же порядок строк базы; разошедшийся порядок означал бы, что один из двух
    отборов читает файл иначе."""
    selection = load_machine_sources(REGISTRY, None)
    plan = plan_import(load_records(REGISTRY))

    assert [entry.name for entry in selection.entries] == [item.name for item in plan.machine]
    assert selection.registry_total == plan.records_total
    assert selection.machine_total == plan.machine_total
    assert [skipped.domain for skipped in selection.stoplisted] == [
        item.domain for item in plan.stoplisted
    ]
    assert plan.defects == (), "реестр с дефектом импорт не ввозит вовсе — сравнивать нечего"


# --- 2. Стоп-лист --------------------------------------------------------------


@pytest.mark.parametrize("entry", SOURCE_STOPLIST, ids=lambda entry: entry.domain)
def test_a_stoplisted_domain_is_never_probed(entry: StoplistEntry, tmp_path: Path) -> None:
    """Запись стоп-листа не опрашивается, как бы её ни написали в файле.

    Домашний адрес нарочно записан с `www.` и заглавными: совпадение идёт по
    хосту ПОСЛЕ `normalize_url` — тем же ключом, каким его ищет импорт, — и
    другое написание того же сайта не вправе вернуть его в замер.

    Тест параметризован по всему `SOURCE_STOPLIST`: новая запись стоп-листа
    подпадает под проверку сама, без правки теста."""
    path = _registry_file(
        tmp_path,
        [
            _feed_record(
                f"стоп-лист {entry.domain}",
                url=f"https://WWW.{entry.domain.upper()}/blog",
                rss=f"https://{entry.domain}/blog/rss.xml",
            )
        ],
    )

    selection = load_machine_sources(path, None)

    assert selection.entries == [], f"домен {entry.domain!r} пошёл в замер"
    assert selection.machine_total == 1, "стоп-лист не меняет счёт машинных записей ФАЙЛА"
    assert [skipped.domain for skipped in selection.stoplisted] == [entry.domain]
    assert selection.stoplisted[0].name == f"стоп-лист {entry.domain}"
    assert selection.stoplisted[0].reason == entry.reason
    assert selection.stoplisted[0].decided_on == entry.decided_on


def test_the_stoplist_is_matched_by_the_home_address_not_by_the_entry_point_host(
    tmp_path: Path,
) -> None:
    """Ключ сравнения — хост ДОМАШНЕГО адреса, а не хост точки входа.

    Ловушка настоящая, а не выдуманная: у большинства источников реестра эти
    два хоста разные (лента живёт на `feeds.`, на `feedburner`, на чужом
    домене). Отбор по хосту точки входа поймал бы не тех и пропустил бы тех, и
    разошёлся бы с импортом — который сравнивает именно домашний адрес.

    Обе записи проверяются ещё и планом импорта: сторожится не «probe делает
    так, как я задумал», а «probe делает то же, что импорт»."""
    entry = SOURCE_STOPLIST[0]
    records = [
        _feed_record(
            "дом в стоп-листе, лента на чужом хосте",
            url=f"https://www.{entry.domain}/",
            rss="https://feeds.feedburner.com/some-other-name",
        ),
        _feed_record(
            "дом чужой, лента на домене стоп-листа",
            url="https://example.org/blog",
            rss=f"https://{entry.domain}/blog/rss.xml",
        ),
    ]

    selection = load_machine_sources(_registry_file(tmp_path, records), None)
    plan = plan_import(records)

    assert [item.name for item in selection.entries] == ["дом чужой, лента на домене стоп-листа"]
    assert [item.name for item in selection.stoplisted] == [
        "дом в стоп-листе, лента на чужом хосте"
    ]
    assert [item.name for item in plan.machine] == [item.name for item in selection.entries]


def test_the_stoplist_is_applied_before_the_limit(tmp_path: Path) -> None:
    """Отсев стоп-листа идёт ДО среза по `--limit`.

    Порядок существен: пробный заход `--limit 1` по реестру, где первой строкой
    стоит запись стоп-листа, при обратном порядке опросил бы ровно её — то есть
    сайт, от которого заказчик отказался, — и не опросил бы больше никого."""
    entry = SOURCE_STOPLIST[0]
    records = [
        _feed_record(
            "стоп-лист",
            url=f"https://{entry.domain}/",
            rss=f"https://{entry.domain}/rss/",
        ),
        _feed_record("первый", url="https://first.example/", rss="https://first.example/rss"),
        _feed_record("второй", url="https://second.example/", rss="https://second.example/rss"),
    ]

    selection = load_machine_sources(_registry_file(tmp_path, records), 1)

    assert [item.name for item in selection.entries] == ["первый"]
    assert selection.machine_total == 3, "`--limit` не меняет счёт машинных записей файла"
    assert len(selection.stoplisted) == 1


def test_a_record_whose_home_address_does_not_normalize_is_probed_and_not_dropped(
    tmp_path: Path,
) -> None:
    """Домашний адрес, который не нормализуется, разведку не останавливает.

    Разведка проверяет точку входа, а не домашний адрес: у неё нет способа
    отличить «дефект реестра» от «поля, которого она не читает». И тихого
    расхождения это не создаёт — такая запись для импорта дефект, а дефект
    отказывает импорт целиком, то есть до снимка подмножества дело не дойдёт."""
    records = [
        _feed_record("без домашнего адреса", url="", rss="https://ok.example/rss"),
    ]

    selection = load_machine_sources(_registry_file(tmp_path, records), None)
    plan = plan_import(records)

    assert [item.name for item in selection.entries] == ["без домашнего адреса"]
    assert selection.stoplisted == ()
    assert [defect.field for defect in plan.defects] == ["url"]


# --- 3. Отчёт называет отсев --------------------------------------------------


def test_the_report_names_both_counts_and_the_stoplisted_source(tmp_path: Path) -> None:
    """`meta` отчёта описывает файл ПОЛНОСТЬЮ: сколько машинных записей в нём
    (`machine_sources_in_file` — то самое число, которое сторожит
    `--expect-machine`), сколько взято к опросу и кто снят стоп-листом, с
    причиной и датой решения заказчика.

    Без этих полей отчёт, где записей на одну меньше правила отбора, читался бы
    как потеря источника."""
    entry = SOURCE_STOPLIST[0]
    records = [
        _feed_record("обычный", url="https://ok.example/", rss="https://ok.example/rss"),
        _feed_record(
            "снятый",
            url=f"https://{entry.domain}/",
            rss=f"https://{entry.domain}/rss/",
        ),
    ]
    path = _registry_file(tmp_path, records)
    selection = load_machine_sources(path, None)
    args = ProbeArgs(
        sources=path,
        out=tmp_path / "отчёт.json",
        deadline_s=900.0,
        limit=None,
        host_delay_ms=2000,
        concurrency=4,
    )
    now = datetime.now(UTC)

    report = build_report(
        args=args,
        settings=get_settings(),
        selection=selection,
        results={item.index: SourceProbe(entry=item, status="ok") for item in selection.entries},
        started_at=now,
        finished_at=now,
        deadline_hit=False,
    )

    meta = report["meta"]
    assert meta["registry_records_total"] == 2
    assert meta["machine_sources_in_file"] == 2
    assert meta["machine_sources_selected"] == 1
    assert meta["stoplisted_skipped"] == 1
    assert meta["stoplisted"] == [
        {
            "index": 1,
            "name": "снятый",
            "domain": entry.domain,
            "decided_on": entry.decided_on,
            "reason": entry.reason,
        }
    ]
    assert "стоп-лист" in meta["machine_source_rule"], (
        "правило отбора в отчёте обязано называть стоп-лист: по этому тексту "
        "человек пишет строку итогов приёмочной выписки"
    )
    json.dumps(report, ensure_ascii=False)
