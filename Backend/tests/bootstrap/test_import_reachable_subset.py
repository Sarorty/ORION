"""Перенос зафиксированного достижимого подмножества в снимок базы.

Сторожа здесь про одно: состав подмножества — приёмочное обязательство, а не
результат работы этого скрипта. Поэтому проверяется не «скрипт что-то записал»,
а что записанное СОВПАДАЕТ с уже зафиксированным составом, и что при любом
расхождении не записано ничего.

Тесты формулы и раскладки идут по НАСТОЯЩИМ файлам из `docs/` — они лежат в
репозитории и поедут в CI. Смысл именно в них: формула, проверенная на
выдуманном отчёте, проверена на выдуманном составе.
"""

import dataclasses
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest
import pytest_asyncio
import sqlalchemy as sa
from import_reachable_subset import (
    CheckFailed,
    ProbeReport,
    ReportFormatError,
    SubsetImportError,
    import_subset,
    is_reachable,
    load_report,
    parse_document,
    verdict_of,
)
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.models.reachable_subset import (
    ReachableSubset,
    ReachableSubsetMember,
    ReachableSubsetRepository,
)
from orion_aggregator.models.source import Source

_BACKEND = Path(__file__).resolve().parents[2]
REPORT = _BACKEND / "docs" / "разведка-источников.json"
DOCUMENT = _BACKEND / "docs" / "достижимое-подмножество.md"

_TYPE_BY_ENTRY_POINT_FIELD = {
    "rss": SourceType.FEED,
    "api": SourceType.API,
    "url": SourceType.SITEMAP,
}
"""Тип источника — по фактической точке входа, ровно как его ставит импорт
реестра: у `ReversingLabs` и `Fox-IT Blog` в реестре стоит `type: api`, но
точкой входа выбрана лента, и собирать мы будем ленту. Отсюда 51 лента и 9
программных интерфейсов в подмножестве, а не 49 и 11."""


def _written_differently(url: str) -> str:
    """Тот же адрес другой строкой: схема `http` и хост заглавными.

    `normalize_url` приводит обе записи к одному значению. Сцена дублей строит
    вторую точку входа именно так, а не копированием строки: проверка стоит на
    НОРМАЛИЗОВАННОЙ форме, и сцена на двух одинаковых строках не отличила бы
    её от сравнения строк.
    """
    parts = urlsplit(url)
    return urlunsplit(("http", parts.netloc.upper(), parts.path, parts.query, ""))


async def make_registry(
    session: AsyncSession,
    report: ProbeReport,
    *,
    moved: str | None = None,
    entry_point_copied: tuple[str, str] | None = None,
) -> list[Source]:
    """Реестр в базе по отчёту разведки: одна строка на каждую запись.

    `home_url` берётся из точки входа, а не из `entry.origin`, и это не
    небрежность. В отчёте разведки поля `url` записи реестра НЕТ вовсе, а
    `origin` — это `scheme://host` точки входа: у 54 записей из 72 он не равен
    адресу раздела, а у `bitdefender.com` и `zerodayinitiative.com` вдобавок
    один на двоих. Сцене нужен реестр, по которому член снимка находит свою
    строку тем же ключом, что и в бою (нормализованная точка входа), — она его
    и строит.

    `moved` — имя источника, чью точку входа сцена уводит в сторону: так
    проверяется проверка 4, а не счёт строк.

    `entry_point_copied` — пара «чья строка, чей адрес»: строка первого
    источника получает точку входа второго, записанную иначе
    (`_written_differently`). Так в реестре появляются две строки с ОДНОЙ
    нормализованной точкой входа. `home_url` первого при этом остаётся своим:
    `home_url_normalized` уникален по схеме, и совпасть им нельзя — а
    `entry_point_url` не уникален, поэтому такое состояние базы достижимо.
    """
    entry_points = {record.name: record.entry_point for record in report.records}
    if entry_point_copied is not None:
        unknown = [name for name in entry_point_copied if name not in entry_points]
        assert not unknown, f"в отчёте нет источников {unknown} — сцена устарела"

    sources: list[Source] = []
    for record in report.records:
        home_url = record.entry_point
        entry_point = record.entry_point
        if moved is not None and record.name == moved:
            entry_point = "https://example.invalid/источник-переехал/feed/"
            home_url = entry_point
        if entry_point_copied is not None and record.name == entry_point_copied[0]:
            entry_point = _written_differently(entry_points[entry_point_copied[1]])
        source = Source(
            name=record.name,
            home_url=home_url,
            type=_TYPE_BY_ENTRY_POINT_FIELD[record.entry_point_field],
            entry_point_url=entry_point,
            next_crawl_at=datetime.now(UTC),
        )
        session.add(source)
        sources.append(source)
    await session.flush()
    return sources


async def _counts(session: AsyncSession) -> tuple[int, int]:
    subsets = await session.scalar(sa.select(sa.func.count()).select_from(ReachableSubset))
    members = await session.scalar(sa.select(sa.func.count()).select_from(ReachableSubsetMember))
    return int(subsets or 0), int(members or 0)


async def _row(session: AsyncSession, name: str) -> Source:
    """Строка реестра по имени — ровно одна, иначе сцена уже не та."""
    rows = await session.scalars(sa.select(Source).where(Source.name == name))
    return rows.one()


def _write_report_with(tmp_path: Path, *, name: str, **changes: Any) -> Path:
    """Копия настоящего отчёта с точечной правкой одной записи."""
    payload = json.loads(REPORT.read_text(encoding="utf-8"))
    for item in payload["sources"]:
        if item["entry"]["name"] == name:
            item.update(changes)
            break
    else:  # pragma: no cover — сцена сломана, а не код
        raise AssertionError(f"в отчёте нет источника {name!r}")
    path = tmp_path / "отчёт.json"
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return path


@pytest_asyncio.fixture
async def report() -> ProbeReport:
    return load_report(REPORT)


def test_the_formula_on_the_real_report_gives_sixty_and_twelve() -> None:
    """Формула Р10 на настоящем отчёте: ровно 60 достижимых и 12 отвергнутых,
    и двенадцать — поимённо те же, что в таблице выписки.

    Это и есть сверка двух носителей до всякой базы: если формула прочитана
    иначе, чем её прочитал человек, писавший документ, расхождение видно
    здесь, а не после приёмочного прогона."""
    probe = load_report(REPORT)
    reachable = [record for record in probe.records if is_reachable(record)]
    unreachable = [record for record in probe.records if not is_reachable(record)]

    assert len(probe.records) == 72
    assert len(reachable) == 60
    assert len(unreachable) == 12

    document = parse_document(DOCUMENT)
    assert sorted(record.name for record in unreachable) == sorted(
        row.name for row in document.rejected
    )


def test_the_formula_tells_intezer_apart() -> None:
    """Единственный источник, на котором формулировка критерия и проверяется.

    Intezer ответил — то есть по прочтению «источник ответил и не запрещает
    нас» он в подмножестве, и состав становится 61. По Р10 нужен код 2xx, а
    404 означает мёртвый адрес: 60. Разница ровно в этом источнике, поэтому он
    здесь и стоит поимённо."""
    probe = load_report(REPORT)
    (intezer,) = [record for record in probe.records if record.name == "Intezer"]

    assert intezer.status == "ok"
    assert intezer.response_status == 404
    assert is_reachable(intezer) is False

    alive = dataclasses.replace(intezer, response_status=200)
    assert is_reachable(alive) is True

    would_be = [is_reachable(record) for record in probe.records].count(True)
    with_alive_intezer = sum(
        is_reachable(alive if record.name == "Intezer" else record) for record in probe.records
    )
    assert (would_be, with_alive_intezer) == (60, 61)


def test_every_rejection_gets_its_named_outcome() -> None:
    """Раскладка причин: 8 запретов robots.txt + 1 ответ 5xx на robots.txt →
    ROBOTS_DISALLOWED, 403 → BOT_PROTECTION, 404 → PAGE_NOT_FOUND, отказ TLS →
    SOURCE_UNREACHABLE. Ни одного UNKNOWN_FAILURE."""
    probe = load_report(REPORT)
    verdicts = {
        record.name: verdict_of(record, probed_on=probe.probed_on)
        for record in probe.records
        if not is_reachable(record)
    }
    outcomes = [verdict.outcome for verdict in verdicts.values()]

    assert outcomes.count(Outcome.ROBOTS_DISALLOWED) == 9
    assert outcomes.count(Outcome.BOT_PROTECTION) == 1
    assert outcomes.count(Outcome.PAGE_NOT_FOUND) == 1
    assert outcomes.count(Outcome.SOURCE_UNREACHABLE) == 1
    assert Outcome.UNKNOWN_FAILURE not in outcomes

    assert verdicts["SOCRadar"].outcome is Outcome.BOT_PROTECTION
    assert verdicts["Intezer"].outcome is Outcome.PAGE_NOT_FOUND
    assert verdicts["ThreatPost"].outcome is Outcome.ROBOTS_DISALLOWED
    assert "RFC 9309" in verdicts["ThreatPost"].reason
    assert verdicts["PT Swarm"].outcome is Outcome.SOURCE_UNREACHABLE
    assert "unable to get local issuer certificate" in verdicts["PT Swarm"].reason

    # Причина у каждого названа: `probe_reason` — NOT NULL по схеме, и пустая
    # строка была бы формальным её соблюдением при полном отказе от смысла.
    assert all(verdict.reason.strip() for verdict in verdicts.values())


async def test_an_unknown_status_refuses_the_import_and_writes_nothing(
    session: AsyncSession, report: ProbeReport, tmp_path: Path
) -> None:
    """Статус, не покрытый раскладкой, роняет импорт с названием источника —
    а не уезжает в UNKNOWN_FAILURE «на всякий случай». В базе ничего."""
    await make_registry(session, report)
    broken = _write_report_with(tmp_path, name="Snyk", status="чего-то-новое", response=None)

    with pytest.raises(ReportFormatError) as refusal:
        await import_subset(session, label="этап-1", report=broken, document=DOCUMENT)

    assert "чего-то-новое" in str(refusal.value)
    assert "Snyk" in str(refusal.value)
    assert await _counts(session) == (0, 0)


async def test_an_unknown_response_code_refuses_the_import(
    session: AsyncSession, report: ProbeReport, tmp_path: Path
) -> None:
    """То же и про код ответа: 500 на точке входа раскладкой не покрыт.

    Отдельная сцена, потому что ветка другая: статус «ok» раскладка знает, и
    молча свернуть в общий исход можно было бы именно здесь."""
    await make_registry(session, report)
    broken = _write_report_with(
        tmp_path, name="Snyk", status="ok", response={"status": 500, "final_url": "x"}
    )

    with pytest.raises(ReportFormatError) as refusal:
        await import_subset(session, label="этап-1", report=broken, document=DOCUMENT)

    assert "500" in str(refusal.value)
    assert await _counts(session) == (0, 0)


async def test_a_taken_label_refuses_and_leaves_the_first_snapshot_whole(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Снимок неизменяем: повторный импорт под той же меткой — «нельзя», а не
    «обновить»."""
    await make_registry(session, report)
    first = await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)
    assert (first.total, first.reachable, first.unreachable) == (72, 60, 12)

    with pytest.raises(CheckFailed) as refusal:
        await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    assert "этап-1" in str(refusal.value)
    assert await _counts(session) == (1, 72)


async def test_a_member_without_a_registry_row_refuses(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Проверка 4: строк реестра столько же (72), но у одной точка входа
    другая — член снимка лёг бы не на тот источник. Отказ, и в базе ничего.

    Счёт строк тут намеренно сходится: иначе провалилась бы проверка 1, и
    проверка 4 осталась бы непроверенной."""
    await make_registry(session, report, moved="Snyk")

    with pytest.raises(CheckFailed) as refusal:
        await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    assert "Snyk" in str(refusal.value)
    assert await _counts(session) == (0, 0)


async def test_a_missing_registry_row_refuses_on_the_count(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Соседний случай: строки реестра просто нет. Останавливает проверка 1 —
    и её сообщение называет оба числа, а не «что-то не сошлось»."""
    sources = await make_registry(session, report)
    await session.delete(sources[0])
    await session.flush()

    with pytest.raises(CheckFailed) as refusal:
        await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    assert "71" in str(refusal.value)
    assert await _counts(session) == (0, 0)


async def test_two_registry_rows_with_one_entry_point_refuse_and_write_nothing(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Проверка 4, ветка дублей: две строки реестра с РАЗНЫМИ `home_url`, но
    одной нормализованной точкой входа.

    Член снимка находит свою строку реестра по нормализованной точке входа
    (осознанное отступление от буквы брифа, обоснованное данными: `origin` не
    уникален, а поля `url` в отчёте разведки нет вовсе). При двух подходящих
    строках член лёг бы на ПРОИЗВОЛЬНУЮ из них, и знаменатель приёмочной
    метрики молча стал бы другим — от этого ветка и защищает.

    Счёт строк тут намеренно сходится (72), иначе импорт остановила бы
    проверка 1 и до проверки 4 дело не дошло бы.
    """
    await make_registry(session, report, entry_point_copied=("Snyk", "Krebs on Security"))

    # Сцена — та, что заявлена: строки точек входа разные, нормализованные
    # формы совпали, а `home_url` у строк остались своими.
    taker = await _row(session, "Snyk")
    giver = await _row(session, "Krebs on Security")
    assert taker.entry_point_url != giver.entry_point_url
    assert taker.home_url_normalized != giver.home_url_normalized
    duplicated = normalize_url(giver.entry_point_url)
    taken = normalize_url(taker.entry_point_url)
    assert duplicated is not None and taken is not None
    assert taken.value == duplicated.value

    with pytest.raises(CheckFailed) as refusal:
        await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    assert "несколько строк с одной точкой входа" in str(refusal.value)
    assert duplicated.value in str(refusal.value)
    # В базе не появилось НИ снимка, НИ одного члена — спрошено запросом, а не
    # выведено из текста отказа.
    assert await _counts(session) == (0, 0)


async def test_the_same_import_passes_on_a_registry_without_duplicates(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Вторая половина сцены выше, без которой сторож слеп: тот же импорт на
    реестре БЕЗ дублей проходит и записывает все 72 члена.

    Код, отказывающий всегда, прошёл бы проверку дублей ровно так же, как код,
    отказывающий по делу."""
    await make_registry(session, report)

    imported = await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    assert (imported.total, imported.reachable, imported.unreachable) == (72, 60, 12)
    assert await _counts(session) == (1, 72)


async def test_the_snapshot_carries_the_probe_metadata_from_meta(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Поля снимка берутся из `meta` отчёта, а не сочиняются: момент замера,
    ВЕСЬ текст оговорки о сети и параметры прогона.

    `retries: 0` проверяется поимённо: замер без повторов и замер с пятью
    повторами дают разные множества, и по числу источников их не различить."""
    await make_registry(session, report)
    await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    snapshot = await ReachableSubsetRepository(session).get("этап-1")
    assert snapshot is not None
    assert snapshot.probed_at == datetime.fromisoformat("2026-08-12T15:17:42.482558+00:00")
    assert snapshot.probed_at.tzinfo is not None
    assert snapshot.network == report.network
    assert "Повторов не делалось намеренно." in snapshot.network
    assert snapshot.probe_params["retries"] == 0
    assert snapshot.probe_params["request_timeout_s"] == 20.0
    assert snapshot.probe_params["host_delay_ms"] == 2000
    assert snapshot.probe_params["user_agent"].startswith("ORION-Aggregator/")
    assert snapshot.document_path == str(DOCUMENT)


async def test_all_seventy_two_are_members_not_only_the_sixty(
    session: AsyncSession, report: ProbeReport
) -> None:
    """Отвергнутые лежат в снимке рядом с принятыми со своим вердиктом: иначе
    на вопрос «почему источника нет в знаменателе» отвечает только `.md`."""
    await make_registry(session, report)
    await import_subset(session, label="этап-1", report=REPORT, document=DOCUMENT)

    members = await ReachableSubsetRepository(session).members("этап-1")
    assert len(members) == 72
    assert sum(1 for member in members if member.reachable) == 60
    assert all(member.probe_reason.strip() for member in members)
    assert all(member.probe_outcome != Outcome.UNKNOWN_FAILURE for member in members)

    by_name: dict[str, ReachableSubsetMember] = {}
    for member in members:
        source = await session.get(Source, member.source_id)
        assert source is not None, "член снимка ссылается на строку реестра, которой нет"
        by_name[source.name] = member
    assert by_name["Intezer"].reachable is False
    assert by_name["Intezer"].probe_outcome == Outcome.PAGE_NOT_FOUND
    assert by_name["Krebs on Security"].reachable is True
    assert by_name["Krebs on Security"].probe_outcome == Outcome.ACCEPTED
    # Адрес замера хранится копией — это тот же адрес, по которому пойдёт
    # загрузчик, и по нему же член нашёл свою строку реестра.
    assert by_name["Krebs on Security"].entry_point_url == "https://krebsonsecurity.com/feed/"


async def test_the_import_refuses_when_the_document_disagrees_with_the_report(
    session: AsyncSession, report: ProbeReport, tmp_path: Path
) -> None:
    """Проверка 2 берёт числа ИЗ ДОКУМЕНТА, а не из константы в коде: правка
    выписки обязана уронить импорт, а не быть незамеченной."""
    await make_registry(session, report)
    forged = tmp_path / "выписка.md"
    forged.write_text(
        DOCUMENT.read_text(encoding="utf-8").replace("— 60 источников:", "— 59 источников:"),
        encoding="utf-8",
    )

    with pytest.raises(SubsetImportError) as refusal:
        await import_subset(session, label="этап-1", report=REPORT, document=forged)

    assert "59" in str(refusal.value)
    assert await _counts(session) == (0, 0)
