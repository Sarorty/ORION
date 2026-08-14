"""Сверка двух носителей состава — снимка в базе и выписки для человека.

ГЛАВНОЕ ЗДЕСЬ — НЕ ТО, ЧТО СВЕРКА ЗЕЛЕНА НА СОГЛАСОВАННЫХ ДАННЫХ, А ТО, ЧТО
ОНА КРАСНЕЕТ. Утверждение «расхождений не найдено» выполняется и тогда, когда
сравнивать было нечего: сверка, не нашедшая в испорченной выписке ни одного
числа, не находит и ни одного расхождения — и выглядит ровно так же, как
сошедшаяся. Поэтому каждое место, которое сверка обязана поймать, портится
здесь по очереди отдельной сценой, а разбор документа, потерявший факт, обязан
падать, а не молчать.

Данные — настоящие: `docs/разведка-источников.json` и
`docs/достижимое-подмножество.md` лежат в репозитории и поедут в CI. Порча
делается во ВРЕМЕННОЙ копии; файлы в `docs/` неприкосновенны — состав
зафиксирован и пересмотру задним числом не подлежит.
"""

from pathlib import Path

import pytest
import pytest_asyncio
from import_reachable_subset import (
    CheckFailed,
    DocumentParseError,
    ProbeReport,
    import_subset,
    load_report,
    parse_document,
    verify_carriers,
)
from sqlalchemy.ext.asyncio import AsyncSession

# Тот же помощник, что строит реестр в базе по отчёту, — сцене нужны все 72
# строки, иначе сверять было бы нечего.
from bootstrap.test_import_reachable_subset import DOCUMENT, REPORT, make_registry

LABEL = "этап-1"


@pytest_asyncio.fixture
async def imported(session: AsyncSession) -> ProbeReport:
    """Реестр из 72 строк и снимок «этап-1» по настоящему отчёту."""
    report = load_report(REPORT)
    await make_registry(session, report)
    await import_subset(session, label=LABEL, report=REPORT, document=DOCUMENT)
    return report


def _forged(tmp_path: Path, old: str, new: str, *, name: str = "выписка.md") -> Path:
    """Копия настоящей выписки с одной подменой. Подмена обязана состояться:
    сцена, промахнувшаяся мимо текста, проверяла бы сверку на неизменённом
    документе и была бы зелёной по недоразумению."""
    text = DOCUMENT.read_text(encoding="utf-8")
    assert old in text, f"в выписке нет текста {old!r} — сцена устарела"
    path = tmp_path / name
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    return path


async def test_carriers_agree_on_the_untouched_document(
    session: AsyncSession, imported: ProbeReport
) -> None:
    """На согласованных данных расхождений нет — и это утверждение имеет вес
    только вместе со сценами ниже, которые показывают, что список расхождений
    умеет быть непустым."""
    result = await verify_carriers(session, label=LABEL, document=DOCUMENT)

    assert result.mismatches == ()
    assert result.agrees is True
    assert result.label == LABEL
    assert result.document_path == str(DOCUMENT)


async def test_a_row_removed_from_the_table_is_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """Из таблицы невошедших удалена строка — сверка называет источник."""
    forged = _forged(tmp_path, "| SOCRadar | точка входа ответила 403 — защита от роботов |\n", "")

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    said = [mismatch for mismatch in result.mismatches if "SOCRadar" in mismatch.what]
    assert said, result.mismatches
    assert "отсутствует" in said[0].in_document
    counted = [m for m in result.mismatches if "недостижимых" in m.what]
    assert counted and counted[0].in_database == "12" and counted[0].in_document == "11"


async def test_an_extra_row_in_the_table_is_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """Обратная порча: в таблице появился источник, которого нет в снимке."""
    forged = _forged(
        tmp_path,
        "| Intezer | точка входа ответила 404 — адрес мёртв |",
        "| Intezer | точка входа ответила 404 — адрес мёртв |\n"
        "| Выдуманный источник | `robots.txt` запрещает точку входа |",
    )

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    said = [m for m in result.mismatches if "Выдуманный источник" in m.what]
    assert said, result.mismatches
    assert "отсутствует" in said[0].in_database


async def test_a_changed_number_is_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """«60 источников» → «61 источник»: подмена одного числа в прозе."""
    forged = _forged(tmp_path, "— 60 источников:", "— 61 источник:")

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    said = [m for m in result.mismatches if m.what == "достижимых источников"]
    assert said, result.mismatches
    assert (said[0].in_database, said[0].in_document) == ("60", "61")


async def test_changed_type_counts_are_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """«51 лента и 9 программных» → «50 лент и 10 программных»: сумма та же,
    состав по типам другой. Ловится только соединением снимка с реестром."""
    forged = _forged(tmp_path, "51 лента и 9 программных", "50 лент и 10 программных")

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    feeds = [m for m in result.mismatches if m.what == "лент среди достижимых"]
    apis = [m for m in result.mismatches if m.what == "программных интерфейсов среди достижимых"]
    assert feeds and (feeds[0].in_database, feeds[0].in_document) == ("51", "50")
    assert apis and (apis[0].in_database, apis[0].in_document) == ("9", "10")


async def test_a_changed_host_count_is_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """«на **58** различных хостах» → «на **57**»."""
    forged = _forged(tmp_path, "на **58** различных хостах", "на **57** различных хостах")

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    said = [m for m in result.mismatches if "хостов" in m.what]
    assert said and (said[0].in_database, said[0].in_document) == ("58", "57")


async def test_a_changed_reason_class_is_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """Имя невошедшего то же, а причина другого класса: 403 «защита от
    роботов» подменена на 404 «адрес мёртв». Сверка сравнивает причины хотя бы
    по классу — иначе таблица могла бы врать про причину, сходясь именами."""
    forged = _forged(
        tmp_path,
        "| SOCRadar | точка входа ответила 403 — защита от роботов |",
        "| SOCRadar | точка входа ответила 404 — адрес мёртв |",
    )

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    said = [m for m in result.mismatches if m.what == "причина отказа «SOCRadar»"]
    assert said, result.mismatches
    assert said[0].in_database == "403, защита от роботов"
    assert said[0].in_document == "404, адрес мёртв"


async def test_an_unrecognisable_reason_is_found(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """Причина, не попавшая ни в один класс, — расхождение, а не «прочее».
    Опознание общих слов сходилось бы с чем угодно."""
    forged = _forged(
        tmp_path,
        "| SOCRadar | точка входа ответила 403 — защита от роботов |",
        "| SOCRadar | не взяли |",
    )

    result = await verify_carriers(session, label=LABEL, document=forged)

    assert not result.agrees
    said = [m for m in result.mismatches if m.what == "причина отказа «SOCRadar»"]
    assert said and "не опознана" in said[0].in_document


@pytest.mark.parametrize(
    ("what", "old", "new"),
    [
        ("раздел невошедших", "## Кто не вошёл и почему", "## Прочие замечания"),
        ("шапка таблицы", "| Источник | Причина |\n|---|---|\n", ""),
        (
            "числа подмножества",
            (
                "**Достижимое подмножество — 60 источников:** 51 лента и 9 программных\n"
                "интерфейсов, на **58** различных хостах."
            ),
            "Подмножество зафиксировано.",
        ),
        (
            "счёт машинных",
            "Из 116 записей реестра предшественника **72 машинных**",
            "Реестр предшественника разобран",
        ),
    ],
)
async def test_a_truncated_document_raises_rather_than_agreeing(
    session: AsyncSession,
    imported: ProbeReport,
    tmp_path: Path,
    what: str,
    old: str,
    new: str,
) -> None:
    """ГЛАВНЫЙ СТОРОЖ. Документ, потерявший факт, обязан уронить разбор.

    Иначе сверка на испорченной выписке не найдёт ни одного числа, не найдёт
    ни одного расхождения и объявит, что носители сошлись, — зелёная и
    бесполезная. Проверяется каждый обязательный факт по очереди: раздел
    невошедших, шапка их таблицы, врезка с числами подмножества, строка со
    счётом машинных."""
    forged = _forged(tmp_path, old, new, name=f"{what}.md")

    with pytest.raises(DocumentParseError):
        parse_document(forged)
    with pytest.raises(DocumentParseError):
        await verify_carriers(session, label=LABEL, document=forged)


async def test_a_document_cut_short_raises(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """То же для грубого обрыва: файл кончился до таблицы невошедших."""
    text = DOCUMENT.read_text(encoding="utf-8")
    cut = tmp_path / "обрыв.md"
    cut.write_text(text.split("## Кто не вошёл")[0], encoding="utf-8")

    with pytest.raises(DocumentParseError):
        await verify_carriers(session, label=LABEL, document=cut)


async def test_an_empty_table_raises(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """Пустая таблица — не «невошедших нет», а испорченный документ: разбор
    падает, а не отдаёт нулевой список, который сойдётся с пустым снимком."""
    text = DOCUMENT.read_text(encoding="utf-8")
    head, _, tail = text.partition("|---|---|\n")
    rows, _, rest = tail.partition("\nВосемь запретов")
    stripped = tmp_path / "пустая-таблица.md"
    stripped.write_text(f"{head}|---|---|\n\nВосемь запретов{rest}", encoding="utf-8")
    assert rows  # порча состоялась

    with pytest.raises(DocumentParseError):
        parse_document(stripped)


async def test_a_duplicated_row_raises(
    session: AsyncSession, imported: ProbeReport, tmp_path: Path
) -> None:
    """Источник, названный таблицей дважды, делает счёт невошедших
    неоднозначным: сравнение по множеству имён его бы не заметило."""
    forged = _forged(
        tmp_path,
        "| Intezer | точка входа ответила 404 — адрес мёртв |",
        "| Intezer | точка входа ответила 404 — адрес мёртв |\n"
        "| Intezer | точка входа ответила 404 — адрес мёртв |",
    )

    with pytest.raises(DocumentParseError):
        parse_document(forged)


async def test_verification_without_a_snapshot_raises(
    session: AsyncSession, imported: ProbeReport
) -> None:
    """Сверка неизвестной метки — отказ, а не «расхождений нет»: сравнивать
    нечего, и молчать об этом нельзя."""
    with pytest.raises(CheckFailed):
        await verify_carriers(session, label="метки-такой-нет", document=DOCUMENT)


def test_the_parser_reads_a_model_document_with_other_numerals(tmp_path: Path) -> None:
    """Разбор цепляется за КОРЕНЬ слова, а не за словоформу настоящей выписки.

    Тем же разбором читается модельный документ той же формы с другими
    числами — на нём прогоняется вся машинерия по смоделированной сети. В
    русском числительное согласуется с существительным: «51 лента», но «5
    лент» и «2 программных интерфейса». Шаблон, зацепленный за «лента»,
    находил бы факт только в настоящем документе, то есть проверялся бы ровно
    там, где и так известен ответ."""
    model = tmp_path / "модельная-выписка.md"
    model.write_text(
        "# Модельное достижимое подмножество\n\n"
        "Из 9 записей реестра предшественника **7 машинных** — те, у кого\n"
        "объявлена лента.\n\n"
        "**Достижимое подмножество — 7 источников:** 1 лента и 2 программных\n"
        "интерфейса, на **7** различных хостах.\n\n"
        "## Кто не вошёл и почему\n\n"
        "| Источник | Причина |\n"
        "|---|---|\n"
        "| Альфа | `robots.txt` запрещает точку входа |\n"
        "| Бета | точка входа ответила 404 — адрес мёртв |\n",
        encoding="utf-8",
    )

    document = parse_document(model)

    assert document.registry_records_total == 9
    assert document.machine_sources == 7
    assert document.subset_size == 7
    assert document.feeds == 1
    assert document.apis == 2
    assert document.hosts == 7
    assert [row.name for row in document.rejected] == ["Альфа", "Бета"]


def test_the_parser_reads_yet_another_set_of_word_forms(tmp_path: Path) -> None:
    """Второй набор словоформ: «1 источник», «5 лент», «5 программных
    интерфейсов». Один пример словоформы доказывает шаблон хуже, чем два."""
    model = tmp_path / "ещё-одна-модель.md"
    model.write_text(
        "Из 1 записи реестра **1 машинный** источник.\n\n"
        "**Достижимое подмножество — 1 источник:** 5 лент и 5 программных\n"
        "интерфейсов, на **1** различном хосте.\n\n"
        "## Кто не вошёл и почему\n\n"
        "| Источник | Причина |\n"
        "|---|---|\n"
        "| Гамма | сертификат не проверяется |\n",
        encoding="utf-8",
    )

    document = parse_document(model)

    assert (document.registry_records_total, document.machine_sources) == (1, 1)
    assert (document.subset_size, document.feeds, document.apis, document.hosts) == (1, 5, 5, 1)
