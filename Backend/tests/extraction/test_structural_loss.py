"""Потеря структурных узлов: блоков кода, подписей, ячеек таблиц, пунктов списков.

ПОЧЕМУ ЭТОТ ФАЙЛ ЗАВЕДЁН. Разбор недобора 22.08.2026 (отчёт пилота, §10.4–10.8)
показал: `trafilatura` теряет не абзацы, а узлы особого рода. В срезе «недобор
при опознанном `<article>`» теряется **80,68% слов `pre`/`code`** и **70,53%
слов таблиц**; на **750 публикациях (5,65% корпуса)** целиком пропадает крупный
узел с индикаторами компрометации. Для агрегатора киберугроз перечень
индикаторов — содержание, а не оформление.

ЧТО ЗДЕСЬ СТОРОЖИТСЯ, А ЧТО НЕТ. Здесь сторожится **обнаружение** потери: какие
узлы основного блока не доехали до вывода и какими признаками они обладают.
Правило удержания — что именно из потерянного возвращать — стоит рядом и
опирается на эти признаки; смешивать их нельзя, потому что обнаружение
объективно, а удержание есть выбор с ценой.

ПРОЧТЕНИЯ ВЫПИСАНЫ ДОСЛОВНО, потому что «узел потерян» — требование, а не
алгоритм, и §10.5 трижды показал, что бывает с невыписанным правилом:

* **узел потерян** := доля его троек подряд идущих слов, встречающихся в
  выводе, меньше 0,5. Тройки — по словам в нижнем регистре;
* **плотность ссылок** := слова внутри `<a>` к словам узла. Она разводит
  содержание и навигацию: у потерянных `li` треть слов сидит в узлах с
  плотностью ≥0,8, а у `pre`/`code` таких слов 24 из 197 536 (0,0%);
* **вложенные узлы снимаются**: `<pre><code>…</code></pre>` — ОДИН потерянный
  узел, а не два. Дефект найден осмотром живого тела 22.08.2026 и стоил бы
  двойного счёта слов в замере отдачи.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

from pilot_extract import (
    MAX_LINK_DENSITY,
    RETAINED_KINDS,
    TrafilaturaMode,
    extract_text,
    lost_structural_nodes,
    retained_structural_nodes,
    retained_text,
)

from . import corpus


def test_a_code_block_carrying_an_indicator_is_reported_as_lost() -> None:
    """Живое тело прогона-4, на котором потеря видна целиком.

    `snyk.io/blog/snyk-launch`, sha256 `cdfd1a5104cca634…`: основной блок
    опознан как `article` и несёт 663 слова видимого текста, а вывод — 390, то
    есть отношение 0,588 при коридоре §2.2 «80–130%». Недостачу даёт один узел:
    блок кода на 85 слов с адресом уязвимости `snyk.io/vuln/npm:bassmaster`,
    который в вывод не попадает НИ ОДНОЙ тройкой слов (покрытие 0,000).
    """
    lost = lost_structural_nodes(corpus.body("snyk"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    code_blocks = [node for node in lost if node.kind in ("pre", "code")]
    assert code_blocks, "блок кода с адресом уязвимости не признан потерянным"
    assert any("bassmaster" in node.text for node in code_blocks), (
        "потерян не тот узел: адреса уязвимости в нём нет"
    )
    assert all(node.carries_indicator for node in code_blocks)


def test_a_nested_code_inside_pre_is_one_lost_node_and_not_two() -> None:
    """Двойной счёт вложенных узлов — не теория, а найденный дефект.

    На этом же теле `<pre>` содержит `<code>` с ТЕМ ЖЕ текстом. Если считать
    оба, слова узла удвоятся, и замер отдачи от удержания завысит её вдвое —
    ровно это и случилось 22.08.2026 на первом прогоне, до починки.
    """
    lost = lost_structural_nodes(corpus.body("snyk"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    bassmaster = [node for node in lost if "bassmaster" in node.text]

    assert len(bassmaster) == 1, (
        f"один блок кода посчитан {len(bassmaster)} раз: вложенные узлы не сняты"
    )


def test_a_lost_node_reports_link_density_so_navigation_can_be_told_apart() -> None:
    """Плотность ссылок — то, чем содержание отличается от навигации.

    Без неё удержание вернуло бы меню вместе с кодом и сменило бы недобор на
    перебор: у потерянных `li` корпуса **33,8%** слов сидят в узлах с
    плотностью ≥0,8 (замер 22.08.2026).
    """
    lost = lost_structural_nodes(corpus.body("snyk"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert lost, "на теле с отношением 0,588 не найдено ни одного потерянного узла"
    assert all(0.0 <= node.link_density <= 1.0 for node in lost)

    code_blocks = [node for node in lost if node.kind in ("pre", "code")]
    assert all(node.link_density == 0.0 for node in code_blocks), (
        "у блока кода ссылок нет, и плотность обязана быть нулевой"
    )


def test_a_body_whose_text_is_taken_whole_reports_no_lost_nodes() -> None:
    """Обратная сцена: где терять нечего, находок быть не должно.

    Без неё обнаружение могло бы объявлять потерянным что угодно и всё равно
    зеленеть на сцене выше.
    """
    lost = lost_structural_nodes(corpus.body("nviso"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    heavy = [node for node in lost if node.words >= 20 and node.kind in ("pre", "code")]
    assert not heavy, f"на теле без потери кода найдено {len(heavy)} потерянных блоков"


# --- Удержание: что из потерянного возвращается в текст ------------------------
#
# ПРАВИЛО ВЫБРАНО ЗАМЕРОМ, А НЕ ВКУСОМ. Перебраны девять правил на всём
# корпусе (прогон-4, 13 280 страниц с отношением, замер 22.08.2026); выбрано
# правило H — «структурный узел содержания ИЛИ узел с индикатором»:
#
#   правило                          в коридор  в перебор  покинуло  вернуло слов  индикаторов
#   D: код+подписи+ячейки+li          328        14         5         458 713       304 из 312
#   F: только с индикатором            58         2         2          50 225       312 из 312
#   H: D или индикатор                331        14         5         460 715       312 из 312
#
# H СТРОГО ПРЕВОСХОДИТ D: та же цена, больше по каждой оси. Цена названа и не
# скрыта: 19 испорченных страниц (14 ушли выше 130%, 5 покинули коридор) против
# 331 починенной — семнадцать к одному.


def test_a_lost_code_block_comes_back_into_the_text() -> None:
    """То, ради чего всё делается: блок кода с адресом уязвимости возвращается."""
    body = corpus.body("snyk")

    before = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT).text
    after = retained_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert "bassmaster" not in before, "сцена бессмысленна: узел и так был в выводе"
    assert "bassmaster" in after, "блок кода с адресом уязвимости не вернулся"
    assert len(after.split()) > len(before.split())


def test_returned_nodes_are_only_content_and_never_navigation() -> None:
    """Сторож цены, а не отдачи.

    Ковровый возврат сменил бы недобор на перебор: у потерянных `li` корпуса
    **33,8%** слов сидят в узлах с плотностью ссылок ≥0,8 (замер 22.08.2026).
    Поэтому всякий возвращённый узел обязан быть либо содержательным по роду,
    либо несущим индикатор — третьего правило не знает."""
    for slug in ("snyk", "nviso", "lookout-broken", "cnews"):
        body = corpus.body(slug)
        returned = retained_structural_nodes(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)
        for node in returned:
            assert (
                node.carries_indicator
                or node.kind in RETAINED_KINDS
                or (node.kind == "li" and node.link_density < MAX_LINK_DENSITY)
            ), f"{slug}: возвращён узел {node.kind} с плотностью ссылок {node.link_density}"


def test_the_original_text_is_kept_whole_and_the_nodes_are_appended() -> None:
    """Место вставки — НАЗВАННЫЙ выбор, а не умолчание.

    Узлы дописываются В КОНЕЦ, в документном порядке между собой, и исходный
    текст не трогается вовсе. Выбор дешёвый и обратимый, но НЕ бесплатный:
    последний абзац вывода меняется, а по нему считается «конец» метрики
    `ГРАНИЦЫ`. Цена этого для §10.5 НЕ ЗАМЕРЕНА — записано вопросом задаче 9,
    а не умолчано."""
    body = corpus.body("snyk")

    before = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT).text
    after = retained_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert after.startswith(before), "исходный текст изменён, а не дополнен"


def test_a_body_with_nothing_lost_comes_back_unchanged() -> None:
    """Где возвращать нечего, текст обязан остаться побайтово тем же."""
    body = corpus.body("nviso")

    before = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT).text
    after = retained_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)

    if not retained_structural_nodes(body, mode=TrafilaturaMode.LIBRARY_DEFAULT):
        assert after == before


def test_an_indicator_survives_even_inside_a_link_heavy_list_item() -> None:
    """Сторож ВЕТКИ «или индикатор» — той половины правила H, что стоит первой.

    Сцена заведена 22.08.2026 после того, как мутация «снять ветку целиком»
    оставила сюиту зелёной: правило держалось на слове, а не на сюите.

    Тело `abuse.ch/blog/dot-bit-…`, sha256 `b58b35363022…`. Пункт списка
    «EITEST RIG-E FROM 185.156.173.99 SENDS CHTHONIC BANKING TROJAN» имеет
    плотность ссылок **1,00** — по правилу плотности это чистая навигация, и
    правило D выбросило бы его. Но внутри живой адрес, раздающий банковский
    троян, то есть ровно то, ради чего этот проект существует. На корпусе такая
    ветка добирает **8 страниц**, доводя спасение с 304 до 312 из 312.
    """
    body = corpus.body("abusech")

    before = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT).text
    assert "185.156.173.99" not in before, "сцена бессмысленна: адрес и так в выводе"

    saved = [
        node
        for node in retained_structural_nodes(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)
        if "185.156.173.99" in node.text
    ]
    assert saved, "адрес выброшен: ветка «или индикатор» не работает"
    assert saved[0].kind == "li"
    assert saved[0].link_density == 1.0, (
        "сцена перестала стеречь ветку: узел спасён плотностью, а не индикатором"
    )
    assert "185.156.173.99" in retained_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)


def test_a_link_heavy_list_item_without_an_indicator_stays_out() -> None:
    """Сторож САМОГО ПОРОГА плотности, а не только его существования.

    Сцена заведена 22.08.2026 после мутации «поднять порог до 1,01»: она
    оставила сюиту зелёной, потому что соседняя сцена проверяла правило ЕГО ЖЕ
    формулой и была тавтологичной. Здесь проверяется исход на живом узле.

    На том же теле `abuse.ch` лежат пункты списка с плотностью ссылок **1,00**
    и без единого индикатора — «The DGAs of Necurs», «Botnet C&C .bit domains»,
    «ROUGHTED CAMPAIGN RIG EK». Это перечень ссылок на чужие материалы, то есть
    навигация; вернуть её значило бы сменить недобор на перебор, и на корпусе
    это стоило бы страниц, а не абзацев.
    """
    body = corpus.body("abusech")

    lost = lost_structural_nodes(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)
    navigation = [
        node
        for node in lost
        if node.kind == "li" and node.link_density == 1.0 and not node.carries_indicator
    ]
    assert navigation, "сцена бессмысленна: ссылочных пунктов без индикатора на теле нет"

    retained = retained_structural_nodes(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)
    for node in navigation:
        assert node not in retained, (
            f"навигация возвращена в текст: <{node.kind}> «{node.text[:60]}» "
            f"с плотностью ссылок {node.link_density}"
        )

    text = retained_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)
    assert "The DGAs of Necurs" not in text
