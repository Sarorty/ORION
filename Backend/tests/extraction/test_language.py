"""Определение языка пилотом (§4.3 спецификации, задача 1 плана).

Одно решение, которое здесь СТОРОЖИТСЯ: `py3langid` зовётся **по хранимому
тексту** — по плоскому `txt`, который вернул предыдущий шаг, — и никакой
операции перед вызовом не стоит. §4.3 записывает этот вход явно, хотя сегодня
он совпадает с очевидным, и говорит почему: три редакции строка «по
извлечённому тексту» была верна лишь потому, что за формат отвечало умолчание
библиотеки, — и утреннее решение 18.08.2026 о markdown сменило бы вход
определителя, не тронув строку ни на букву.

Одно решение, которое здесь НЕ принимается: **правило письменности — вопрос 8
пилота**. Порог доли, определение текста и минимальный объём — параметры с
названным умолчанием, а не выбор кода.

ВСЕ СЦЕНЫ СТОЯТ НА НАСТОЯЩИХ ТЕЛАХ прогона-4 — канонического корпуса этапа 2
(13 325 принятых публикаций, том `orion4_blobs`, база `orion_acceptance_4`,
порт 55436). sha256 каждого тела и запрос, которым оно находится в корпусе,
лежат в `tests/fixtures/extraction/тела.json`.

Единица счёта у всех чисел в докстрингах — СТРАНИЦА, знаменатель — 13 325
принятых публикаций прогона-4, если в докстринге сцены не сказано иначе.
Границ замера здесь ДВЕ, и путать их нельзя: **19.08.2026** — числа §10.4,
снятые чужим скриптом, которого в репозитории нет; **21.08.2026** — числа,
снятые здешним кодом повторным разбором всех 13 325 тел `orion4_blobs`. Где
они расходятся и почему, разобрано в `SCRIPT_RULE_OF_10_4`."""

from __future__ import annotations

import py3langid
import pytest
from pilot_extract import (
    SCRIPT_RULE_OF_10_4,
    HtmlLangAgreement,
    Script,
    ScriptRule,
    ScriptVerdict,
    TextForScript,
    TrafilaturaMode,
    detect_language,
    extract_text,
)

from extraction import corpus


def _stored_text(slug: str) -> str:
    """Хранимый текст фикстуры — ровно то, что отдаёт предыдущий шаг пилота.

    Режим взят умолчательный библиотечный, и это НЕ ответ на вопрос 7 (§14.2):
    сцены языка от режима не зависят, а зависеть от невыбранного нельзя."""
    return extract_text(corpus.body(slug), mode=TrafilaturaMode.LIBRARY_DEFAULT).text


def test_the_language_is_the_verdict_of_py3langid_on_the_stored_text() -> None:
    """Ответ о языке даёт `py3langid`, а не атрибут `<html lang>`.

    Тело — `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_obshchalsya`,
    sha256 `9d05198d26d0ce1c5189626eeaf38758f77c92dfc2f4b80505ff272e8f7cc063`:
    438 слов русского текста.

    Сцена стоит первой потому, что однострочник `html_lang or "en"` на этой
    странице дал бы тот же `ru` и выглядел бы работающим. Разница видна не
    здесь, а на 1586 страницах прогона-4 (11,90%), где атрибута нет вовсе, и
    §4.3 называет её ростом ценности определителя в двадцать раз."""
    result = detect_language(corpus.body("cnews"), stored_text=_stored_text("cnews"))

    assert result.language == "ru"


def test_an_empty_extraction_gets_no_language_instead_of_the_english_the_determiner_hands_out() -> (
    None
):
    """Пустой вывод извлекателя — ОТСУТСТВИЕ языка, а не английский.

    Тело — `annex.security/blog/sleepyduck-malware`, sha256
    `faa3d1bfb1694e4db99623f0221633c68f8f8bd079d36ef2a447a17a7f15f6e6`:
    страница-заглушка на JavaScript, `trafilatura` возвращает с неё пустую
    строку. Таких страниц на прогоне-4 **25 из 13 325 (0,19%)** (§10.5), и все
    они — отказ по метрике `НЕПУСТО` (§2.2).

    ПОЧЕМУ БЕЗ СТОРОЖА ЭТО МОЛЧАЛИВАЯ ОШИБКА. `py3langid.classify("")`
    возвращает не отказ, а пару `("en", 9.06)` — английский с положительным
    весом; сцена проверяет это первой строкой, чтобы ловушка была видна прямо
    здесь. Атрибут этой же страницы объявляет `en`, то есть и однострочник
    `html_lang or "en"` тоже сказал бы «английский». Две независимые дороги
    приводят к одному неверному ответу о странице, на которой текста нет
    вовсе, — и отличить его от честного английского нечем."""
    stored = _stored_text("annex")
    assert stored == ""
    assert py3langid.classify(stored)[0] == "en"

    result = detect_language(corpus.body("annex"), stored_text=stored)

    assert result.language is None


def test_the_determiner_is_handed_the_stored_text_itself_and_not_a_copy_prepared_for_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Перед вызовом `py3langid` НЕ СТОИТ НИ ОДНОЙ ОПЕРАЦИИ.

    Тело — `xakep.ru/2026/08/19/commerzbank-hack`, sha256
    `c25a1acdf66aeed274223e1bee6ffd7678ceecda4595f02033b301e236b6cf92`: 348
    слов, переносы строк внутри — то есть любое «безобидное» схлопывание
    пробелов изменило бы объект, и сцена это заметит.

    ПРОВЕРЯЕТСЯ ТОЖДЕСТВО ОБЪЕКТА, А НЕ РАВЕНСТВО СТРОК, и это не педантизм:
    §4.3 записывает вход определителя явно именно потому, что один раз он чуть
    не сменился молча. Три редакции в документе стояло «по извлечённому
    тексту», и всё это время строка была верна — но верна лишь потому, что за
    формат отвечало умолчание библиотеки. Утреннее решение 18.08.2026 о
    markdown не тронуло бы её ни на букву и при этом сменило бы вход: на
    определитель уехали бы `#`, `*`, `-`, `>` и палки таблиц, а он работает по
    частотам символьных n-грамм, для которых шапка из решёток на короткой
    странице — заметная доля входа.

    Равенство строк такую подмену пропустило бы у любой операции, не меняющей
    текст на ЭТОЙ странице; тождество не пропускает ни одной."""
    stored = _stored_text("xakep")
    seen: list[str] = []

    def spy(instance: str, datatype: str = "uint16") -> tuple[str, float]:
        seen.append(instance)
        return "ru", 0.0

    monkeypatch.setattr(py3langid, "classify", spy)

    detect_language(corpus.body("xakep"), stored_text=stored)

    assert len(seen) == 1
    assert seen[0] is stored


def test_the_attribute_stays_a_hint_on_a_short_text_and_does_not_become_the_answer() -> None:
    """Атрибут `<html lang>` возвращается ПОДСКАЗКОЙ и ответом не становится —
    даже там, где подсказка права, а определитель ошибся.

    Тело — `r136a1.dev/2022/05/09/hello-world`, sha256
    `931023c1f25bca50057b0c1288f2b23e0bd3dcb36d169084b934577d96af2d4f`:
    хранимого текста **20 слов**. Атрибут объявляет `en` и прав; `py3langid` на
    двадцати словах отвечает `la` — латынь, — и не прав. Сцена фиксирует, что
    ответом остаётся `la`.

    ЦЕНА РЕШЕНИЯ НАЗВАНА ЗДЕСЬ, А НЕ СПРЯТАНА. §4.3 зовёт атрибут «подсказкой
    при коротком тексте», но НЕ говорит, при какой длине подсказка вступает в
    силу, и прототип этой границы не выдумывает: выдуманная граница — это
    молчаливый ответ на вопрос, которого никто не задавал, а таких ответов §4.3
    боится больше, чем ошибки на одной странице. Подсказка возвращается наружу
    отдельным полем, чтобы замер мог её увидеть и назвать цену числом; сам код
    ею не пользуется."""
    stored = _stored_text("r136a1")

    result = detect_language(corpus.body("r136a1"), stored_text=stored)

    assert len(stored.split()) == 20
    assert result.html_lang == "en"
    assert result.language == "la"


def test_the_writing_of_the_page_is_measured_from_its_text_and_not_taken_from_the_registry() -> (
    None
):
    """Письменность страницы — замер по тексту, а не поле реестра.

    Тело — `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_obshchalsya`,
    sha256 `9d05198d26d0ce1c5189626eeaf38758f77c92dfc2f4b80505ff272e8f7cc063`:
    7470 кириллических букв против 284 латинских в видимом тексте страницы.

    ПОЧЕМУ ЗАМЕР, А НЕ РЕЕСТР. Поле `lang` реестра не объявлено у **239
    источников из 288 (77,77% страниц корпуса, 10 363 из 13 325)**, а там, где
    объявлено, оно занижает: кириллицу дают **268 страниц у 9 источников**,
    тогда как `language=ru` стоит у **3 источников (60 страниц)** — занижение в
    **4,47 раза** (§10.4, замер 19.08.2026). Считать языковой состав по реестру
    значит не учесть три четверти материала.

    Пара «268 у 9» — одна из строк §10.4, которые здешнее правило воспроизводит
    ДОСЛОВНО (повторный разбор всех 13 325 тел `orion4_blobs`, 21.08.2026); что
    воспроизводится, а что нет, разобрано в `SCRIPT_RULE_OF_10_4`."""
    result = detect_language(corpus.body("cnews"), stored_text=_stored_text("cnews"))

    assert result.scripts == (Script.CYRILLIC,)


def test_the_attribute_disagreeing_with_the_writing_says_nothing_about_the_language() -> None:
    """Расхождение атрибута с ПИСЬМЕННОСТЬЮ идёт в наблюдение и вердиктом о
    ЯЗЫКЕ не является. Это разные величины, и сцена держит их врозь.

    Тело — `disconinja.hatenablog.com/entry/2025/12/14/152236`, sha256
    `14493398f928d9d0ce5e444a5e83ba54ff002e0e518c0cb2ee40a349b83358f5`. Атрибут
    объявляет `ja`; в видимом тексте страницы 1683 латинских буквы против 341
    каны и 160 ханьцзы, то есть письменность по правилу замера — ЛАТИНИЦА, и с
    атрибутом она расходится. При этом `py3langid` по хранимому тексту отвечает
    `ja` — то есть про ЯЗЫК атрибут не соврал.

    ПОЧЕМУ ЭТО ГЛАВНАЯ СЦЕНА РАЗДЕЛА. Прежняя редакция §4.3 объясняла
    расхождения одним сломанным сайтом («корейский источник объявляет `ko` при
    латинице»). Замер прогона-4 показал другое: расхождений **163 из 11 739
    (1,39%) у 11 источников** (§10.4, замер 19.08.2026), а здешним правилом при
    умолчании — **117 из тех же 11 739 у 9 источников** (замер 21.08.2026;
    разбор разрыва — в `SCRIPT_RULE_OF_10_4`, и весь он приходится ровно на
    корейские страницы из прежней формулировки). Крупнейшее расхождение при
    обоих правилах одно и то же — вот это, **30 страниц на обоих корпусах**.
    Это
    не поломка, а двуязычная запись под шаблоном блог-платформы: заголовки и
    команды латиницей, изложение — японским. Прочти кто-нибудь расхождение как
    «атрибут врёт» — и он выбросит верную подсказку на тридцати страницах."""
    result = detect_language(corpus.body("disconinja"), stored_text=_stored_text("disconinja"))

    assert result.html_lang == "ja"
    assert result.scripts == (Script.LATIN,)
    assert result.agreement is HtmlLangAgreement.DISAGREES
    assert result.language == "ja"


def test_a_region_subtag_is_the_same_code_as_the_bare_one_however_it_is_written() -> None:
    """`ru-RU`, `en-US` и `fr_FR` — те же коды, что `ru`, `en` и `fr`.

    Три тела, потому что различаются три способа записи региона, и каждый
    населён:

    * `xakep.ru/2026/08/19/commerzbank-hack`, sha256 `c25a1acdf66aeed274223e1b
      ee6ffd7678ceecda4595f02033b301e236b6cf92` — `ru-RU`, дефис;
    * `aryaka.com/blog/enterprise-ai-agent-governance-layered-approach`, sha256
      `837ff62aabd38c13f632cc888f274d31b778d87abc60aa14f218b369943a045b` —
      `en-US`, самая частая форма после голого `en`;
    * `cert.ssi.gouv.fr/actualite/CERTFR-2026-ACT-034`, sha256 `05fdf54e360216
      fc04a120c4ac197d5e3a588d01aaf71b5ad516c5281b2315ef` — `fr_FR`, **через
      подчёркивание**: по BCP 47 такой записи не бывает, а в корпусе она есть.

    ЧТО ЛОМАЕТСЯ БЕЗ ЭТОЙ СЦЕНЫ — НЕ ТРИ СТРАНИЦЫ, А СОРОК ПРОЦЕНТОВ ЗАМЕРА.
    Наблюдение §4.3 считается по знаменателю «страницы с непустым атрибутом» —
    **11 739**. Без приведения к первичному субтегу из него выпадают все записи
    с регионом: `en-US` 3964, `en-us` 437, `en-GB` 84, `fr-FR` 72, `fr_FR` 40,
    `ko-KR` 30, `it-IT` 30, `zh-CN` 25, `ru-RU` 20, `en-CA` 10, `pt-BR` 10 —
    **4722 страницы**, знаменатель падает до 7017. Причём падает молча: у них
    честный исход `CODE_OUTSIDE_THE_TABLE`, то есть ни одна страница не
    объявляется расхождением, просто наблюдение перестаёт видеть сорок
    процентов материала. Значения и частоты сняты 21.08.2026 повторным разбором
    всех 13 325 тел `orion4_blobs`, единица счёта — страница."""
    xakep = detect_language(corpus.body("xakep"), stored_text=_stored_text("xakep"))
    aryaka = detect_language(corpus.body("aryaka"), stored_text=_stored_text("aryaka"))
    certfr = detect_language(corpus.body("certfr"), stored_text=_stored_text("certfr"))

    assert (xakep.html_lang, xakep.html_lang_code) == ("ru-RU", "ru")
    assert (aryaka.html_lang, aryaka.html_lang_code) == ("en-US", "en")
    assert (certfr.html_lang, certfr.html_lang_code) == ("fr_FR", "fr")
    assert xakep.agreement is HtmlLangAgreement.AGREES
    assert aryaka.agreement is HtmlLangAgreement.AGREES
    assert certfr.agreement is HtmlLangAgreement.AGREES


def test_the_share_threshold_decides_whether_the_attribute_disagrees_with_the_writing() -> None:
    """Порог доли — ПАРАМЕТР, и он меняет сам ответ, а не его точность.

    Тело — `buaq.net/go-436027.html`, sha256 `107e3abe43049d17d8861e17464e1fae
    9528c42866c111a64edf514bbaa28622`: атрибут объявляет `en`, в видимом тексте
    2375 ханьцзы и 563 латинских буквы, то есть доля латиницы **0,1917**. Порог
    0,05 латиницу пропускает — и подсказка `en` СХОДИТСЯ с письменностью; порог
    0,20 её отсекает — и та же подсказка на том же теле РАСХОДИТСЯ.

    СЦЕНА СТОИТ ЗАТЕМ, ЧТОБЫ ЧИСЛО НЕ ПРОЧЛИ КАК СВОЙСТВО МАТЕРИАЛА. Правило
    письменности — **вопрос 8 пилота**, и его выбор меняет замер в разы:
    перебор порогов доли 0,05…0,5 по трём определениям текста дал на прогоне-3
    от **41 до 190** расхождений у **5…13** источников, а опубликованное «86 у
    9» не воспроизвело ни одно прочтение (§10.4, 19.08.2026). И само
    действующее число прогона-4 у двух правил разное: **163 из 11 739 у 11
    источников** у §10.4 против **117 у 9** у здешнего кода при умолчании. Обе
    величины сняты при названном прочтении, а не измерены у природы."""
    body = corpus.body("buaq-mixed")
    stored = _stored_text("buaq-mixed")

    fine = detect_language(body, stored_text=stored, rule=ScriptRule(share_threshold=0.05))
    coarse = detect_language(body, stored_text=stored, rule=ScriptRule(share_threshold=0.20))

    assert fine.scripts == (Script.HAN, Script.LATIN)
    assert fine.agreement is HtmlLangAgreement.AGREES
    assert coarse.scripts == (Script.HAN,)
    assert coarse.agreement is HtmlLangAgreement.DISAGREES


def test_the_definition_of_the_text_decides_whether_the_writing_is_recognized_at_all() -> None:
    """Определение текста — второй ПАРАМЕТР того же вопроса 8, и на одном теле
    он решает не «какая письменность», а «есть ли она вообще».

    Тело — `annex.security/blog/sleepyduck-malware`, sha256
    `faa3d1bfb1694e4db99623f0221633c68f8f8bd079d36ef2a447a17a7f15f6e6`. В
    видимом тексте всей страницы 107 латинских букв (это служебная обвязка
    заглушки), а в основном блоке каскада-Р — **ни одной**.

    ПОЧЕМУ ОБА ОТВЕТА ЗАКОННЫ, И ИМЕННО ПОЭТОМУ ВЫБОР — ЗА ПИЛОТОМ. §10.4
    считал состав тремя определениями извлечённого текста и ни одно не объявил
    каноническим. Здешним кодом на всех 13 325 телах (замер 21.08.2026):
    латиница **12 710** по видимому тексту всей страницы, **12 698** по тексту
    §2.2 и **12 683** по основному блоку; «письменность не опознана» существует
    только в третьем прочтении — **25 страниц**, где в блоке нет ни одной
    буквы, и эта страница одна из них.

    ЧИСЛО 158 ИЗ §10.4 СЮДА ПОДСТАВЛЯТЬ НЕЛЬЗЯ, хотя на вид оно та же величина:
    §10.4 берёт основной блок **каскада-1**, а прототип — каскад-Р,
    восстановленный §10.5 перебором 16 сочетаний. Разные блоки дают 158 и 25 —
    лучшей иллюстрации к тому, что параметр здесь не украшение, не найти."""
    body = corpus.body("annex")
    stored = _stored_text("annex")

    whole = detect_language(
        body, stored_text=stored, rule=ScriptRule(text=TextForScript.PRODUCTION_VISIBLE)
    )
    block = detect_language(
        body, stored_text=stored, rule=ScriptRule(text=TextForScript.MAIN_BLOCK)
    )

    assert whole.scripts == (Script.LATIN,)
    assert whole.agreement is HtmlLangAgreement.AGREES
    assert block.scripts == ()
    assert block.agreement is HtmlLangAgreement.SCRIPT_NOT_RECOGNIZED


def test_the_text_of_2_2_subtracts_the_service_nodes_that_the_production_rule_keeps() -> None:
    """Прочтение §2.2 — не то же самое, что производственный видимый текст, и
    сцена не даёт им молча слиться.

    Тело — `catalyst.prodaft.com/public/report/tracing-a-browser-based-rat-to-
    meaningful-mantis`, sha256 `a8af5a3b0f3a33e1328028832f103d5196a813befee993
    cb9009147c6e493143`. Производственное правило этапа 1 вычитает только
    `script` и `style` и насчитывает **52** латинские буквы; §2.2 вычитает ещё
    `noscript`, `nav`, `aside`, `footer`, `header`, `form` и скрытые узлы — и
    насчитывает **15**. Разница ровно **37 букв** — это `<noscript>` с фразой
    «You need to enable JavaScript to run this app.».

    ПОЧЕМУ СТОРОЖ НУЖЕН ИМЕННО ЗДЕСЬ. На корпусе два прочтения расходятся мало
    — латиница **12 710 против 12 698** страниц, расхождение атрибута **117 из
    11 739 против 127** (здешнее правило, повторный разбор всех 13 325 тел,
    замер 21.08.2026; §10.4 той же парой даёт 12 756/12 746 и 163/175), — и
    подмена одного другим прошла бы незамеченной по корпусным долям. А на
    отдельной странице она меняет вход определителя втрое."""
    body = corpus.body("catalyst")
    stored = _stored_text("catalyst")

    production = detect_language(
        body, stored_text=stored, rule=ScriptRule(text=TextForScript.PRODUCTION_VISIBLE)
    )
    spec = detect_language(body, stored_text=stored, rule=ScriptRule(text=TextForScript.SPEC_2_2))

    assert dict(production.letters) == {Script.LATIN: 52}
    assert dict(spec.letters) == {Script.LATIN: 15}


def test_the_stored_text_is_a_reading_of_its_own_and_it_can_flip_the_observation() -> None:
    """Хранимый текст — ЧЕТВЁРТОЕ прочтение, которого у §10.4 не было, и на
    одном теле оно переворачивает наблюдение.

    Тело — `buaq.net/go-436024.html`, sha256 `6c1d176b40ffd3b35c951a59e9fac4ec
    b6052f68e7ae64b7a4f9d9c75598e200`. Атрибут объявляет `en`. В видимом тексте
    страницы 431 ханьцзы и 203 латинские буквы — обвязка агрегатора, меню и
    кнопки; в хранимом тексте латиницы нет вовсе, 240 ханьцзы и ничего больше.
    При пороге доли 0,05 первое прочтение подсказку `en` ЗАСЧИТЫВАЕТ, второе —
    РАСХОДИТ.

    ПОЧЕМУ ПРОЧТЕНИЕ ДОБАВЛЕНО, А НЕ ВЗЯТО ИЗ §10.4. §10.4 перебрал три
    определения извлечённого текста и все три — по разметке страницы, потому
    что мерить было больше нечем: производственного разбора этапа 2 в образе
    нет, `publication_text` пуста. Прототип это препятствие снял, а §4.3 своими
    словами («письменность извлечённого текста») сегодня обозначает именно
    хранимый `txt`. **Числа по этому прочтению не снимались ни разу** — оно
    добавлено как кандидат к вопросу 8, а не как замер."""
    body = corpus.body("buaq-han")
    stored = _stored_text("buaq-han")

    page = detect_language(
        body,
        stored_text=stored,
        rule=ScriptRule(text=TextForScript.PRODUCTION_VISIBLE, share_threshold=0.05),
    )
    ours = detect_language(
        body,
        stored_text=stored,
        rule=ScriptRule(text=TextForScript.STORED, share_threshold=0.05),
    )

    assert dict(page.letters) == {Script.HAN: 431, Script.LATIN: 203}
    assert page.agreement is HtmlLangAgreement.AGREES
    assert dict(ours.letters) == {Script.HAN: 240}
    assert ours.agreement is HtmlLangAgreement.DISAGREES


def test_a_mixed_writing_is_told_apart_from_an_unrecognized_one() -> None:
    """«Письменностей две» и «письменности нет» — РАЗНЫЕ исходы с разными
    именами, а не два вида пустоты.

    Два тела, потому что различие пиннится только парой:

    * `buaq.net/go-436024.html`, sha256 `6c1d176b40ffd3b35c951a59e9fac4ecb6052
      f68e7ae64b7a4f9d9c75598e200` — 431 ханьцзы и 203 латинские буквы, при
      пороге 0,05 обе проходят: **смешанная**;
    * `annex.security/blog/sleepyduck-malware`, sha256 `faa3d1bfb1694e4db99623f
      0221633c68f8f8bd079d36ef2a447a17a7f15f6e6` в прочтении по основному
      блоку — букв нет ни одной: **не опознана**.

    ПОЧЕМУ ИСХОД НАЗВАН, А НЕ ВЫЧИСЛЯЕТСЯ ИЗ ДЛИНЫ КОРТЕЖА. Тем же приёмом
    §2.2 требует называть запасной `body` отдельным значением, а не «`body` как
    все прочие»: величина, которую каждый читатель выводит сам, у каждого
    выходит своя. Смешанный язык страницы — долг §11, и он перестал быть
    умозрительным: `buaq.net` печатает китайский под атрибутом `en` на **40
    страницах из 88 принятых** (прогон-4, §10.4), и весь прирост расхождений
    прогона-3 к прогону-4 — **+21 страница** — дал он один. Чтобы этот долг
    когда-нибудь посчитали, у него должно быть имя в выводе."""
    mixed = detect_language(
        corpus.body("buaq-han"),
        stored_text=_stored_text("buaq-han"),
        rule=ScriptRule(share_threshold=0.05),
    )
    unknown = detect_language(
        corpus.body("annex"),
        stored_text=_stored_text("annex"),
        rule=ScriptRule(text=TextForScript.MAIN_BLOCK, share_threshold=0.05),
    )

    assert mixed.scripts == (Script.HAN, Script.LATIN)
    assert mixed.verdict is ScriptVerdict.MIXED
    assert unknown.scripts == ()
    assert unknown.verdict is ScriptVerdict.NOT_RECOGNIZED
    assert unknown.agreement is HtmlLangAgreement.SCRIPT_NOT_RECOGNIZED


def test_the_minimum_volume_is_a_parameter_and_it_says_what_not_recognized_means() -> None:
    """Минимальный объём текста — третий ПАРАМЕТР вопроса 8: с какого числа
    букв ответ вообще считается ответом.

    Тело — `r136a1.dev/2022/05/09/hello-world`, sha256 `931023c1f25bca50057b0c1
    288f2b23e0bd3dcb36d169084b934577d96af2d4f`, прочтение по основному блоку: в
    блоке **15 букв** (13 латинских и 2 каны) — это полоска навигации, а не
    текст. При минимуме 15 письменность опознаётся, при 16 — нет; заодно сцена
    пиннит, что сравнение НЕСТРОГОЕ.

    ПОЧЕМУ ЭТО НЕ МЕЛОЧЬ. Вопрос 8 требует от пилота записать правило
    алгоритмом, и первым пунктом там стоит ровно это: «на каком минимальном
    объёме текста письменность считается опознанной». Умолчание — **одна
    буква**, и это не выбор, а воспроизведение замера: §10.4 читает «не
    опознана» как «в блоке ни одной буквы». Страниц с таким блоком на прогоне-4
    **25** при каскаде-Р прототипа (замер 21.08.2026) и **158** у §10.4, чей
    третий замер идёт по каскаду-1, — то есть даже это число уже зависит от
    правила. Любой другой минимум сдвинет его снова и сдвинет молча: при
    минимумах, отличных от единицы, его не мерил никто."""
    body = corpus.body("r136a1")
    stored = _stored_text("r136a1")

    enough = detect_language(
        body,
        stored_text=stored,
        rule=ScriptRule(text=TextForScript.MAIN_BLOCK, minimum_letters=15),
    )
    too_little = detect_language(
        body,
        stored_text=stored,
        rule=ScriptRule(text=TextForScript.MAIN_BLOCK, minimum_letters=16),
    )

    assert dict(enough.letters) == {Script.LATIN: 13, Script.KANA: 2}
    assert enough.scripts == (Script.LATIN,)
    assert enough.verdict is ScriptVerdict.SINGLE
    assert too_little.scripts == ()
    assert too_little.verdict is ScriptVerdict.NOT_RECOGNIZED


def test_the_default_rule_is_the_reading_the_numbers_of_10_4_were_measured_with() -> None:
    """Умолчание правила — не удобство, а воспроизведение прочтения, в котором
    сняты опубликованные числа.

    Тело — `buaq.net/go-436027.html`, sha256 `107e3abe43049d17d8861e17464e1fae
    9528c42866c111a64edf514bbaa28622`: при умолчании оно попадает в число
    расхождений — **117 из 11 739** здешним правилом на прогоне-4 (замер
    21.08.2026; §10.4 при своём правиле публикует 163), — а при пороге 0,05 не
    попадает (соседняя сцена). То есть смена умолчания меняет публикуемое
    число, ничего не ломая.

    ИМЕННО ТАК ЗДЕСЬ УЖЕ ТЕРЯЛИ ЧИСЛА. §10.4 не смог воспроизвести четыре
    величины прогона-3 (хангыль 180/5, кана 95/6, «330 нелатинских у 16»,
    «86 расхождений из 11 612 у 9») ровно потому, что правило письменности
    прогона-3 в репозиторий не коммитилось: перебор порогов 0,05…0,5 по трём
    определениям текста ровно 86 при 9 источниках не дал ни разу. Сцена — плата
    за то, чтобы это не повторилось: умолчание названо и сторожится."""
    body = corpus.body("buaq-mixed")

    by_default = detect_language(body, stored_text=_stored_text("buaq-mixed"))

    assert by_default.rule == SCRIPT_RULE_OF_10_4
    assert SCRIPT_RULE_OF_10_4 == ScriptRule(
        text=TextForScript.PRODUCTION_VISIBLE, share_threshold=None, minimum_letters=1
    )
    assert by_default.scripts == (Script.HAN,)
    assert by_default.agreement is HtmlLangAgreement.DISAGREES


def test_a_page_without_the_attribute_gets_a_language_and_not_a_default_english() -> None:
    """Нет атрибута — нет и подсказки; ответ по-прежнему даёт определитель, и
    никакого запасного `"en"` в коде не заводится.

    Тело — `4hou.com/posts/2XzM`, sha256 `b795da8fa5c3305f9a1a1dcaa0adf1f246c18
    6496a0cb44c4e61882376d29da2`: атрибута `<html lang>` нет вовсе, в видимом
    тексте 3134 ханьцзы против 239 латинских букв, `py3langid` отвечает `zh`.

    ЭТО ГЛАВНЫЙ ДОВОД §4.3, И ОН СЧИТАЕТСЯ ЧИСЛОМ. Однострочник
    `html_lang or "en"` молча ставит английский **1586 страницам прогона-4
    (11,90%)** — каждой восьмой; и 1586, и знаменатель 11 739 воспроизведены
    здешним кодом дословно (повторный разбор всех 13 325 тел, 21.08.2026). Прежде довод держался на 1,7% замороженного
    корпуса (71 странице), то есть ценность определителя выросла в двадцать
    раз. И это уже не гипотетика: среди страниц без атрибута **22 у трёх
    источников — нелатинские** (`4hou.com` 20 ханьцзы, `huggingface.co` 1 кана,
    Recorded Future 1 кана; §10.4, замер 19.08.2026), и эта страница — одна из
    тех двадцати."""
    result = detect_language(corpus.body("4hou"), stored_text=_stored_text("4hou"))

    assert result.html_lang is None
    assert result.html_lang_code is None
    assert result.agreement is HtmlLangAgreement.NO_ATTRIBUTE
    assert result.language == "zh"
    assert result.scripts == (Script.HAN,)
