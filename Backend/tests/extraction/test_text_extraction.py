"""Извлечение текста пилотом (§4.2 и §4.2.1 спецификации, задача 1 плана).

Три решения, которые здесь СТОРОЖАТСЯ, а не настраиваются:

* формат вывода — плоский `txt`, то есть `output_format` не передаётся вовсе;
* `include_comments=False` — единственное переопределение умолчания библиотеки;
* основной блок опознаётся **каскадом-Р**: `article` → `main` → `*[role=main]`,
  первый кандидат класса с ненулевой длиной видимого текста поддерева, иначе
  запасной `body`.

Режим `trafilatura` — наоборот, ПАРАМЕТР: выбор между умолчанием и
`favor_precision` — вопрос 7 пилота (§14.2), и код его не решает.

ВСЕ СЦЕНЫ СТОЯТ НА НАСТОЯЩИХ ТЕЛАХ прогона-4 — канонического корпуса этапа 2
(13 325 принятых публикаций, том `orion4_blobs`, база `orion_acceptance_4`,
порт 55436). sha256 каждого тела и запрос, которым оно находится в корпусе,
лежат в `tests/fixtures/extraction/тела.json`.

Единица счёта у всех чисел в докстрингах — СТРАНИЦА, знаменатель — 13 325
принятых публикаций прогона-4, граница замера 19.08.2026 (§10.5), если в
докстринге сцены не сказано иначе."""

from __future__ import annotations

import lxml.html
import pilot_extract
import pytest
import trafilatura
from pilot_extract import (
    MainBlock,
    TrafilaturaMode,
    extract_text,
    extract_text_in_both_modes,
)

from extraction import corpus
from orion_aggregator.fetching import classify as classify_module


def test_the_main_block_is_recognized_as_the_article_tag() -> None:
    """Первый класс каскада-Р — `article`, и опознание НАЗЫВАЕТСЯ признаком.

    Тело — `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_obshchalsya`,
    sha256 `9d05198d26d0ce1c5189626eeaf38758f77c92dfc2f4b80505ff272e8f7cc063`.
    На странице ровно один `<article>`, ни одного `<main>` и ни одного
    `*[role=main]`, — значит сцена меряет первый класс каскада и ничего кроме.

    Это самый населённый исход каскада: основной блок опознан как `<article>`
    у **67,35%** (8975 из 13 325) страниц прогона-4 (§10.5, замер 19.08.2026)."""
    result = extract_text(corpus.body("cnews"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert result.main_block is MainBlock.ARTICLE


def test_the_main_tag_is_the_second_class_and_never_outranks_the_article_tag() -> None:
    """Порядок классов каскада-Р — `article` СТРОГО раньше `main`, и объём
    кандидата на порядок не влияет.

    Два тела, потому что порядок пиннится только парой:

    * `security.lookout.com/threat-intelligence/article/abstractemu-mobile-
      rooting-malware`, sha256 `69ffc2ec7c4097ed52f116731e6f19335c727a71d400
      23f0cdc61937bb47fb22` — `<article>` на странице нет вовсе, `<main>` есть:
      без второго класса страница ушла бы в запасной `body`;
    * `dexpose.io/data-leak`, sha256 `48f050f994799ca7f98039df30c37e5a0bb76ec5
      06405707968d103298e7b783` — три `<article>` по 260, 239 и 232 знака
      видимого текста И `<main>` на 23 315 знаков, то есть **в 90 раз
      объёмнее**. Побеждает всё равно `article`.

    ПОЧЕМУ ЭТО СТОРОЖ, А НЕ ОПИСАНИЕ ОЧЕВИДНОГО. «Самый объёмный кандидат по
    видимому тексту» — одно из четырёх прочтений, перебранных §10.2, и на
    прогоне-4 оно даёт **16,12%** вместо 67,35%: та же фраза «основной блок
    опознан как `<article>`» при том же корпусе отличается вчетверо. Перестановка
    классов местами метрику не роняет — она меняет число, которое публикуется."""
    lookout = extract_text(corpus.body("lookout-broken"), mode=TrafilaturaMode.LIBRARY_DEFAULT)
    dexpose = extract_text(corpus.body("dexpose"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert lookout.main_block is MainBlock.MAIN
    assert dexpose.main_block is MainBlock.ARTICLE


def test_a_role_main_attribute_is_the_third_class_of_the_cascade() -> None:
    """Третий класс каскада-Р — `*[role=main]`, и он не декоративный.

    Тело — `jamf.com/blog/klue-incident`, sha256 `e6eec676eb92c72478c93a24300
    1427b4e7e3f618aa5c354d59f9fed09fdb4d9`. Ни `<article>`, ни `<main>` на
    странице нет; основной блок объявлен ролью — `<div role="main">`.

    Класс маленький и потому опасный: на прогоне-4 роль опознаёт основной блок
    у **86 страниц** (0,65% от 13 325, замер 21.08.2026 повторным разбором всех
    тел `orion4_blobs`) — их можно не заметить глазами и уронить в запасной
    `body`, где «внутри основного блока» означает «на всей странице». Класса
    `*[itemprop~=articleBody]` в наборе НЕТ вовсе — четвёртым его добавить
    соблазнительно, но каскад-Р восстановлен на прогоне-3 именно в этом
    составе, и добавка перестала бы воспроизводить 67,35% / 14,76% (§10.5)."""
    result = extract_text(corpus.body("jamf"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert result.main_block is MainBlock.ROLE_MAIN


def test_an_article_tag_without_visible_text_is_not_recognized_as_the_main_block() -> None:
    """«Тег `<article>` ПРИСУТСТВУЕТ» и «основной блок ОПОЗНАН как `<article>`»
    — РАЗНЫЕ величины, и каскад-Р разводит их условием ненулевого видимого
    текста поддерева.

    Тело — `endorlabs.com/learn/cisos-guide-build-vs-buy-ai-code-security`,
    sha256 `0bf947e4034e4de499cbb58cb0871e7472347df170754a60c608cd09299e7cac`.
    `<article>` на странице есть — ровно один, — но текста в нём нет ни знака
    (шаблон раскрывает его скриптом), `<main>` и `*[role=main]` отсутствуют,
    поэтому основным блоком становится запасной `body`.

    ЧИСЛА ЭТИХ ДВУХ ВЕЛИЧИН ОТЛИЧАЮТСЯ НА ОДИН ПУНКТ, И ИМЕННО ПОЭТОМУ ИХ ПУТАЮТ.
    Тег присутствует у **68,36%** (9109 из 13 325) страниц прогона-4, а опознан
    основным блоком — у **67,35%** (8975); разница — **134 страницы**, и все они
    этого класса (замер 21.08.2026 повторным разбором всех тел `orion4_blobs`,
    единица счёта — страница, знаменатель 13 325). §10.2 предупреждает прямо:
    близость 67,35 и 68,36 читается как опечатка одного числа. Без условия
    «ненулевой видимый текст» код опознавал бы `article` у 68,36% страниц —
    то есть выдавал бы за замеренное правило прочтение «`article` берётся
    всегда», у которого другое число и другая доля запасного `body`."""
    result = extract_text(corpus.body("endorlabs"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert result.main_block is MainBlock.FALLBACK_BODY


def test_the_result_names_the_page_where_the_main_block_does_not_exist() -> None:
    """Случай «основного блока нет» НАЗЫВАЕТСЯ отдельным признаком, а не
    прячется за тем, что страница всё равно посчитана целиком.

    Два тела:

    * `anti-malware.ru/news/2026-08-19-111332/51097`, sha256 `97ef1cebfcf7c3da
      c59c7ee3d443dd9467d672ba002ad43322c55edf8d24d1e9` — ни `<article>`, ни
      `<main>`, ни `*[role=main]`: основным блоком стал запасной `body`, и
      признак обязан сказать это вслух;
    * `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_obshchalsya` —
      блок опознан, признак истинен. Пара нужна, чтобы признак не оказался
      всегда ложным.

    ТРЕБОВАНИЕ ПРЯМОЕ И НЕ НАШЕ: «метрика границ ОБЯЗАНА объявить, что она
    делает, когда основного блока нет» (§2.2). Запасным `body` основной блок
    становится у **14,76%** (1967 из 13 325) страниц прогона-4 — каждая
    седьмая, одна из 6,8 (§10.5, замер 19.08.2026). На такой странице «внутри
    основного блока» означает «на всей странице» — вместе с меню, подвалом и
    блоком «читайте также», — то есть метрика ВЫГЛЯДИТ посчитанной, а считает
    другое. Без признака отличить эти страницы в замере нечем: результат у них
    той же формы, что у остальных."""
    fallback = extract_text(corpus.body("antimalware"), mode=TrafilaturaMode.LIBRARY_DEFAULT)
    recognized = extract_text(corpus.body("cnews"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert fallback.main_block_recognized is False
    assert recognized.main_block_recognized is True


def test_the_extraction_mode_has_no_default_because_choosing_it_is_a_pilot_question() -> None:
    """Режим `trafilatura` — ОБЯЗАТЕЛЬНЫЙ аргумент, у него нет умолчания.

    Выбор между умолчанием библиотеки и `favor_precision` — вопрос 7 пилота
    (§14.2), и отвечает на него разметка эталона, а не код. Умолчание в
    сигнатуре было бы ответом, записанным там, где его никто не прочтёт: в
    §4.2.1 ровно этим кончилось молчание про формат — «невыбранное неотличимо
    от выбранного».

    Цена вопроса названа обеими сторонами и обе стороны замерены: режим
    точности дешевле в **3,3 раза** (43,29 против 143,48 мс медианы — прогон-4,
    выборка 200 публикаций, §10.1) и он же дал **2 пустых вывода** против нуля
    у умолчания (замер 17.08.2026), а пустой вывод — это отказ по `НЕПУСТО`.
    По качеству режимы не мерялись НИ РАЗУ, поэтому выбрать их сейчас нечем."""
    with pytest.raises(TypeError):
        extract_text(corpus.body("cnews"))  # type: ignore[call-arg]


def test_the_stored_text_is_flat_txt_and_carries_no_markdown_syntax() -> None:
    """Формат вывода — плоский `txt`: `output_format` не передаётся вовсе.

    Тело — `aryaka.com/blog/enterprise-ai-agent-governance-layered-approach`,
    sha256 `837ff62aabd38c13f632cc888f274d31b778d87abc60aa14f218b369943a045b`.
    Страница структурная: тот же вызов с `output_format="markdown"` ставит в
    вывод **16** решёток (8 строк-заголовков) и **52** звёздочки жирного
    начертания, а плоский `txt` — ни одной. Сцена стоит на теле, у которого
    разница ЕСТЬ, поэтому проверяется формат, а не бедность страницы.

    ЭТО РЕШЕНИЕ ЗАКАЗЧИКА ОТ 18.08.2026, А НЕ УМОЛЧАНИЕ (§4.2.1). Утром того же
    дня был выбран markdown, вечером выбор отменён: у структуры не нашлось ни
    одного названного потребителя, а довод, на котором держалась комбинация
    «markdown без ссылок», оказался неверен. Формат — не параметр под подбор
    (§14.3), и вернуть его можно только переизвлечением всего корпуса — круг
    ≈44 минуты (13 325 × 198,81 мс, §10.1).

    ЧЕМ ОПАСНА ПОДМЕНА ИМЕННО ЗДЕСЬ. Отсечение краёв (§4.2) сравнивает текст
    блока с заголовком ДОСЛОВНО: `Snyk Security Blog` равен `Snyk Security
    Blog`, а `# Snyk Security Blog` — нет. При markdown правило не сработало бы
    НИ РАЗУ и молча: код исправен, признак не ловит ничего, видно только по
    метрике `ГРАНИЦЫ`."""
    body = corpus.body("aryaka")

    result = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)

    markdown = trafilatura.extract(body, include_comments=False, output_format="markdown") or ""
    assert "**" in markdown and "#" in markdown, "сцена потеряла свой предмет"
    assert result.text
    assert "**" not in result.text
    assert "#" not in result.text


def test_comments_are_kept_out_of_the_article_text() -> None:
    """`include_comments=False` — ПЕРЕОПРЕДЕЛЕНИЕ умолчания библиотеки (`True`),
    и у него обязан быть сторож.

    Тело — `brennan.day/what-remains-my-augustory`, sha256 `9feadd4bb10425a4b6
    8d2484290490a5ac19f82540f40dd20743fa1934b4c5c5`. С умолчанием библиотеки в
    текст статьи приезжает обвязка комментариев — «No comments yet. Be the first
    to share your thoughts!» и инструкция по входу через IndieAuth: **+53 слова
    и +319 знаков** (1213 → 1266 слов, 6765 → 7084 знака; единица счёта — эта
    страница, замер 21.08.2026).

    ПОЧЕМУ СТОРОЖ, А НЕ ДОВЕРИЕ К СТРОКЕ В ВЫЗОВЕ. Цена флага для нас ноль, а
    цена его забытья — отказы по метрике, которые до приёмки увидеть нечем:
    попадание редкое (**5,75%** страниц, замер 400 тел 18.08.2026 — порядка 766
    страниц корпуса), но крупное, а полтысячи чужих слов выбивают коридор
    `ОБЪЁМ` 80–130% сами по себе, без единой ошибки извлечения. Забыть параметр
    можно молча: вывод остаётся правдоподобным текстом.

    Отмена markdown (§4.2.1) этого решения не касается — оно от формата
    независимо."""
    body = corpus.body("brennan")

    result = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)

    with_comments = trafilatura.extract(body) or ""
    assert "No comments yet" in with_comments, "сцена потеряла свой предмет"
    assert "No comments yet" not in result.text
    assert len(with_comments.split()) - len(result.text.split()) == 53


def test_both_modes_are_available_and_return_their_own_output() -> None:
    """Прототип обязан УМЕТЬ ОБА режима и вернуть вывод каждого: пилот их
    сравнивает, а не выбирает один заранее (§14.2, вопрос 7).

    Тело — `anti-malware.ru/news/2026-08-19-111332/51097`, sha256 `97ef1cebfcf7
    c3dac59c7ee3d443dd9467d672ba002ad43322c55edf8d24d1e9`. Умолчание библиотеки
    даёт **455** слов, режим точности — **149**: точность выбросила две трети
    страницы (единица счёта — эта страница, замер 21.08.2026). Что из этого
    ближе к статье, решает разметка эталона, а не код.

    Без пары выводов вопрос 7 неразрешим в принципе: сравнивать не с чем, а
    прогон корпуса стоит ≈44 минуты на круг (§10.1) — то есть «переснимем
    другим режимом потом» это не бесплатная операция, а полный второй круг."""
    results = extract_text_in_both_modes(corpus.body("antimalware"))

    assert set(results) == set(TrafilaturaMode)
    assert results[TrafilaturaMode.LIBRARY_DEFAULT].mode is TrafilaturaMode.LIBRARY_DEFAULT
    assert results[TrafilaturaMode.FAVOR_PRECISION].mode is TrafilaturaMode.FAVOR_PRECISION
    assert len(results[TrafilaturaMode.LIBRARY_DEFAULT].text.split()) == 455
    assert len(results[TrafilaturaMode.FAVOR_PRECISION].text.split()) == 149


def test_the_precision_mode_can_return_nothing_where_the_default_returns_text() -> None:
    """Режим точности покупает время ценой ПУСТЫХ ВЫВОДОВ, и пустой вывод виден
    в результате, а не теряется.

    Тело — `catalyst.prodaft.com/public/report/tracing-a-browser-based-rat-to-
    meaningful-mantis`, sha256 `a8af5a3b0f3a33e1328028832f103d5196a813befee993
    cb9009147c6e493143`. Это оболочка SPA: умолчание библиотеки достаёт из неё
    девять слов («You need to enable JavaScript to run this app.»), режим
    точности — НИЧЕГО.

    Пустой вывод — это отказ по метрике `НЕПУСТО` (порог 0,95), то есть цена
    режима платится не временем, а знаменателем приёмки: на корпусе режим
    точности дал **2 пустых вывода** против нуля у умолчания (замер 17.08.2026),
    а всего пустых выводов на прогоне-4 — **25 из 13 325 (0,19%)** против 124
    (0,93%) на прогоне-3 (§10.5). Числа маленькие, но направление названо, и
    выбирать режим по одному только времени (3,3×, §10.1) нельзя.

    Десять публикаций `catalyst.prodaft.com` делят это одно тело оболочки —
    поэтому тел в корпусе меньше, чем публикаций (13 316 против 13 325)."""
    results = extract_text_in_both_modes(corpus.body("catalyst"))

    assert results[TrafilaturaMode.LIBRARY_DEFAULT].text
    assert results[TrafilaturaMode.FAVOR_PRECISION].text == ""


def test_the_visible_word_count_is_counted_over_the_stored_text() -> None:
    """Число видимых слов — это слова ХРАНИМОГО текста, числитель метрики
    `ОБЪЁМ` (§2.2). Единица счёта — слово, то есть последовательность
    непробельных знаков после схлопывания пробелов.

    Тело — `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_
    obshchalsya`, sha256 `9d05198d26d0ce1c5189626eeaf38758f77c92dfc2f4b8050
    5ff272e8f7cc063`: **438** слов при умолчании библиотеки (единица счёта —
    эта страница, замер 21.08.2026). Тело русское и не в ASCII — счёт обязан
    идти по раскодированному тексту, а не по байтам.

    ОТДЕЛЬНОЙ ОПЕРАЦИИ ОЧИЩЕНИЯ НАД НАШИМ ВЫВОДОМ НЕТ ВОВСЕ (§4.2.1, §2.2):
    формат плоский, символов разметки в тексте нет, поэтому между хранением и
    счётом не стоит ничего. Это не пропуск в формулировке, а её предмет.

    ЗНАМЕНАТЕЛЬ `ОБЪЁМ` ЗДЕСЬ НЕ СЧИТАЕТСЯ, И ЭТО НАЗВАННОЕ ОГРАНИЧЕНИЕ. Он —
    «слова видимого текста МЕЖДУ ГРАНИЦАМИ» размеченной страницы, то есть
    требует эталона; вдобавок само операциональное определение видимого текста
    пилот обязан ЗАФИКСИРОВАТЬ (§14.3), а разные определения дают от 0,842 до
    0,896 (§14.2). Вернуть здесь одно число под неназванным определением значило
    бы выдать выбор за замер."""
    result = extract_text(corpus.body("cnews"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert result.word_count == 438
    assert result.word_count == len(result.text.split())


def test_the_paragraph_count_is_counted_over_our_text_and_not_over_the_page() -> None:
    """Число абзацев — НАБЛЮДЕНИЕ БЕЗ ВЕРДИКТА (§2.2), и считается оно по
    нашему выводу: непустые строки плоского `txt`.

    Тело — `anti-malware.ru/news/2026-08-19-111332/51097`, sha256 `97ef1cebfcf7
    c3dac59c7ee3d443dd9467d672ba002ad43322c55edf8d24d1e9`. Абзацев в выводе
    **14**, а тегов `<p>` в основном блоке (здесь это запасной `body`) —
    **18**: числа разные на одной и той же странице, и подставить одно вместо
    другого — брак, а не уточнение (единица счёта — эта страница, замер
    21.08.2026).

    ПОЧЕМУ ВЕРДИКТА У НЕГО НЕТ. Метрика по числу абзацев убрана дважды и по
    разным причинам: текст «первое предложение + строки из одного символа +
    последнее» даёт 218 знаков вместо 6523 на медианной странице — 96,7% статьи
    уничтожено при всех трёх порогах, равных единице; а эталонное определение
    абзаца несогласуемо — три естественных прочтения сходятся в пределах ±1
    лишь на 10–43% страниц (замеры на замороженном корпусе, 15–16.08.2026).
    Пересъём это усилил: два способа счёта расходятся на 97,76% страниц нового
    корпуса, медиана отношения ×2,49, p90 ×9,00 (§2.2). Число полезно для
    диагностики и бесполезно как порог — потому и возвращается, и не сравнивается
    ни с каким порогом."""
    body = corpus.body("antimalware")

    result = extract_text(body, mode=TrafilaturaMode.LIBRARY_DEFAULT)

    tree = lxml.html.fromstring(body)
    assert len(list(tree.iter("p"))) == 18, "сцена потеряла свой предмет"
    assert result.paragraph_count == 14


def test_the_first_and_the_last_paragraph_of_the_main_block_are_returned_separately() -> None:
    """Отрезок метрики `ГРАНИЦЫ` — первый и последний `<p>` ОСНОВНОГО БЛОКА, и
    возвращается он отдельно от текста (правило семейства А, §2.2, §10.5).

    Тело — `security.lookout.com/threat-intelligence/article/abstractemu-mobile-
    rooting-malware`, sha256 `69ffc2ec7c4097ed52f116731e6f19335c727a71d40023f0
    cdc61937bb47fb22`. Основной блок — `<main>`, в нём 10 тегов `<p>`; первый
    начинается словами «Cybercriminals will try to use legitimate capabilities
    to obfuscate…», последний — «Lookout is scheduled to release security
    coverage…».

    ЭТА ЖЕ СЦЕНА ПОКАЗЫВАЕТ, ЗАЧЕМ ОТСЕЧЕНИЕ КРАЁВ НУЖНО. Наш вывод начинается
    не с первого `<p>`, а с заголовка и подзаголовка страницы, и кончается не
    последним `<p>` — то есть страница метрику `ГРАНИЦЫ` НЕ проходит. Это не
    поломка сцены, а базовый уровень: **0,1661** [0,160; 0,172] по семейству А
    на прогоне-4 (13 325 публикаций, единица счёта — страница, замер
    19.08.2026), и «вывод не начинается с первого `<p>`» верно для **73,93%**
    страниц. Прототип обязан отдать отрезок замеру, а не чинить края: правило
    отсечения подбирается на эталоне, и это единственное место этапа, где подбор
    допустим (§4.2, §3.5).

    Сравнение по 10 словам делает ЗАМЕР, а не извлекатель: здесь возвращается
    текст абзаца со схлопнутыми пробелами, чтобы у замера был один и тот же
    вход при любом прочтении порога."""
    result = extract_text(corpus.body("lookout-broken"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert result.main_block is MainBlock.MAIN
    assert result.first_paragraph is not None
    assert result.last_paragraph is not None
    assert (
        " ".join(result.first_paragraph.split()[:10])
        == "Cybercriminals will try to use legitimate capabilities to obfuscate malicious"
    )
    assert (
        " ".join(result.last_paragraph.split()[-10:])
        == "Android and Microsoft Edge for Android on June 23, 2026"
    )
    assert not result.text.startswith(result.first_paragraph)


def test_a_main_block_without_a_single_paragraph_tag_is_named_a_missing_segment() -> None:
    """Страница, у которой в основном блоке нет ни одного `<p>`, НАЗЫВАЕТ это
    признаком: отрезка нет, и страница считается неудачей `ГРАНИЦ`.

    Тело — `cloudsek.com/blog/the-5060-siege---industrialized-attacks-against-
    the-sip-telephony-ecosystem`, sha256 `f29b9f39634cd9e9ea74ae6fc08852ec340b
    09cd487dc9c2bfc7879638fa33e5`. Основной блок ОПОЗНАН — это `<article>`, — а
    тегов `<p>` в нём ноль: текст сверстан на `<div>`. То есть «отрезка нет» и
    «основного блока нет» — РАЗНЫЕ отказы, и на этом теле они разведены: блок
    опознан, отрезок отсутствует.

    Знаменатель у такой страницы НЕ сокращается: «страница без отрезка считается
    неудачей и из знаменателя не выводится» — прямое требование §2.2, и оно
    держит тот же рычаг, что и запрет расширять `BODY_NOT_MARKUP`: иначе метрику
    можно поднять, выкинув из счёта неудобные страницы. Величина класса
    названа: ни одного `<p>` в основном блоке нет у **7,62%** (1015 из 13 325)
    страниц прогона-4, а если исключить страницы с запасным `body` — у **6,76%**
    (901); §10.5, замер 19.08.2026.

    Пара к сцене — тело `security.lookout.com/…/abstractemu-mobile-rooting-
    malware`, где отрезок есть: признак обязан отличать одно от другого, а не
    быть всегда истинным."""
    missing = extract_text(corpus.body("cloudsek"), mode=TrafilaturaMode.LIBRARY_DEFAULT)
    present = extract_text(corpus.body("lookout-broken"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert missing.main_block is MainBlock.ARTICLE
    assert missing.main_block_recognized is True
    assert missing.boundary_segment_missing is True
    assert missing.first_paragraph is None
    assert missing.last_paragraph is None
    assert present.boundary_segment_missing is False


def test_the_segment_is_read_from_the_same_tree_the_text_is_extracted_from() -> None:
    """Отрезок и текст обязаны быть СОПОСТАВИМЫ: одно дерево — одна кодировка.

    Тело — `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_
    obshchalsya`, sha256 `9d05198d26d0ce1c5189626eeaf38758f77c92dfc2f4b80505ff
    272e8f7cc063`. Страница объявляет кодировку коротким тегом HTML5 —
    `<meta charset="utf-8">`, — и `lxml.html.fromstring` его НЕ ВИДИТ: libxml2
    читает только длинную форму `http-equiv="Content-Type"`, а без неё берёт
    свою умолчательную кодировку. Текст первого `<p>` в таком дереве выходит
    крокозябрами («Ð¦Ð¸Ñ„Ñ€Ð¾Ð²Ñ‹Ðµ…»), тогда как сам `trafilatura` читает ту же
    страницу правильно. Отрезок и текст оказываются в разных кодировках, и
    сравнение по 10 словам не совпадает НИКОГДА.

    ЦЕНА НАЗВАНА ЧИСЛОМ, И ОНА НЕ НУЛЕВАЯ: текст первого `<p>` у двух деревьев
    расходится на **325 страницах прогона-4 (2,44%)** — повторный разбор всех
    13 325 тел `orion4_blobs`, единица счёта — страница, замер 21.08.2026. При
    базовом уровне `ГРАНИЦ` 0,1661 это 2,44 пункта, отданных молча: код
    исправен, отрезок непустой, метрика просто не совпадает.

    ЗА КАСКАД-Р ПЛАТИТЬ НЕ ПРИХОДИТСЯ, И ЭТО ЗАМЕРЕНО, А НЕ ОБЕЩАНО. Тем же
    прогоном: опознание основного блока у двух деревьев совпадает на ВСЕХ
    13 325 страницах, доли те же самые — `article` 8975 (67,35%), `main` 2297,
    `*[role=main]` 86, запасной `body` 1967 (14,76%), расхождений ноль. То есть
    выбор дерева меняет только кодировку отрезка, а не числа §10.5.

    ВТОРАЯ ПОЛОВИНА СЦЕНЫ — ПРО ПУСТОЙ КОНЕЦ ОТРЕЗКА. Последний `<p>` этой
    статьи пуст, и правило семейства А выписано дословно: берётся ПОСЛЕДНИЙ
    `<p>`, а не последний непустой. Отрезок при этом есть (`<p>` в блоке
    семь), но конец его сравнивать не с чем — страница `ГРАНИЦЫ` не проходит.
    Признак «отрезка нет» на неё не ставится намеренно: он про блок без единого
    `<p>`, и подменять одно другим значило бы поменять публикуемое число
    «страниц без отрезка»."""
    result = extract_text(corpus.body("cnews"), mode=TrafilaturaMode.LIBRARY_DEFAULT)

    assert result.first_paragraph is not None
    assert " ".join(result.first_paragraph.split()[:10]) == (
        "Цифровые инструменты в подборе и адаптации сотрудников становятся дополнительным"
        " преимуществом"
    )
    assert " ".join(result.first_paragraph.split()[:10]) in result.text
    assert result.last_paragraph == ""
    assert result.boundary_segment_missing is False


def test_a_body_that_is_not_markup_is_refused_and_not_passed_off_as_a_page() -> None:
    """Тело, которое в дерево не разбирается, ОТКАЗЫВАЕТ названной ошибкой, а
    не возвращается как страница с запасным `body`.

    Вход здесь не тело корпуса, и это единственная сцена файла без тела: на
    прогоне-4 таких публикаций нет вовсе — 100% принятых тел обоих корпусов
    HTML, не разобралось `lxml` **0 из 13 316** (§10.3). Материал класса лежит
    на полке рядом: 302 неприкреплённых тела прогона-3 (280 лент, 18 JSON), и
    строка `{"items": []}` — та же, которой задача 5 плана проверяет
    `build_tree`.

    ПОЧЕМУ ОТКАЗ, А НЕ ТИХИЙ ПУСТОЙ РЕЗУЛЬТАТ. `lxml.html.fromstring` на этой
    строке НЕ падает: он возвращает дерево из одного `<span>`, и без отказа
    результат вышел бы правдоподобным — «основной блок не опознан, текст пуст»,
    то есть страница попала бы в те самые 14,76% запасного `body` и в отказ по
    `НЕПУСТО`, ничем не отличаясь от настоящей статьи без разметки. Исход «тело
    не разметка» — отдельный исход этапа (§7), и мерить его надо отдельно."""
    with pytest.raises(ValueError):
        extract_text(b'{"items": []}', mode=TrafilaturaMode.LIBRARY_DEFAULT)


@pytest.mark.parametrize("slug", corpus.slugs())
def test_the_visible_text_rule_is_the_one_the_cascade_numbers_were_measured_with(slug: str) -> None:
    """Мерка видимого текста у прототипа — ДОСЛОВНО производственная
    (`orion_aggregator.fetching.classify._visible_text_length`), и это сторож, а
    не совпадение.

    Пилот считает числа в контейнере, где пакета проекта нет вовсе (задача 1,
    шаг 3: смонтирован только `scripts/`, установлены только `trafilatura` и
    `py3langid`), поэтому правило пришлось повторить. Повторённое правило
    расходится с оригиналом молча: обе версии вернут правдоподобное число, и
    отличит их только эта сцена — на всех 18 телах фикстур сразу.

    ЧТО ЛОМАЕТСЯ ПРИ РАСХОЖДЕНИИ. Каскад-Р восстановлен на прогоне-3 перебором
    16 сочетаний, и ровно одно воспроизвело два независимых опубликованных
    числа до второго знака — с условием «производственный `_visible_text_length`
    поддерева больше нуля» (§10.5). Заменить мерку на определение видимого
    текста из §2.2 (минус `nav`, `aside`, `footer`, `header`, `form`, скрытые
    узлы) выглядит уточнением, а означает другое правило отбора кандидатов и
    другие доли: 67,35% и 14,76% перестают описывать код, не уронив ни одной
    другой проверки."""
    tree = pilot_extract._document_tree(corpus.body(slug))

    assert pilot_extract._visible_text_length(tree) == classify_module._visible_text_length(tree)
