"""Каскад даты пилота (§4.1 спецификации этапа 2, задача 1 плана).

Каскад: JSON-LD `datePublished` → `meta property="article:published_time"` →
`itemprop="datePublished"` → ЛЕНТА (резерв) → заголовок ответа → ОТКАЗ.

ВСЕ СЦЕНЫ СТОЯТ НА НАСТОЯЩИХ ТЕЛАХ прогона-4 — канонического корпуса этапа 2
(13 325 принятых публикаций, том `orion4_blobs`, база `orion_acceptance_4`,
порт 55436). Придуманная разметка здесь запрещена по той же причине, по какой
пилот вообще существует: три редакции подряд числа правились рассуждением, и
каждая правка была опровергнута прогоном. sha256 каждого тела и запрос, которым
оно находится в корпусе, лежат в `tests/fixtures/extraction/тела.json`.

Единица счёта у всех чисел в докстрингах — СТРАНИЦА, знаменатель — 13 325
принятых публикаций прогона-4, граница замера 19.08.2026 (§10.3), если в
докстринге сцены не сказано иначе."""

from __future__ import annotations

from datetime import date

import pytest
from pilot_extract import (
    CascadeStep,
    NaiveLaterThanFetch,
    PublishedAtOrigin,
    Refusal,
    Rejection,
    extract_published_at,
)

from extraction import corpus


def test_a_top_level_json_ld_date_published_is_taken_and_the_step_is_named() -> None:
    """Первый шаг каскада: `datePublished` в объекте ВЕРХНЕГО УРОВНЯ блока
    `<script type="application/ld+json">`.

    Тело — `blog.nicter.jp/2018/06/mirai-80`, sha256
    `acfa67869456ba5c1e041a88811cb97c837baf82000cc7b39a153323ae85fc15`. У него
    единственное структурное значение даты во всём документе: ни `@graph`, ни
    `meta article:published_time`, ни `itemprop` на странице нет. Значит эта
    сцена меряет ровно первый шаг и ничего кроме.

    Смещение у значения НЕ нулевое (`+09:00`), и это важно: результат обязан
    сохранить исходную строку рядом со значением — по ней и только по ней видно
    перепутанный пояс (§2.1, «исходное смещение сохраняется для диагностики»).

    Без этой сцены каскад не имеет входа вовсе: JSON-LD с непустым
    `datePublished` есть у 10 409 страниц прогона-4 (78,116%) — это самый
    населённый шаг, и он же единственный, чья поломка не видна ни по какой
    другой метрике, кроме полноты."""
    result = extract_published_at(corpus.body("nicter"), fetched_at=corpus.fetched_at("nicter"))

    assert result.raw_value == "2018-06-21T16:42:44+09:00"
    assert result.step is CascadeStep.JSON_LD


def test_json_ld_inside_at_graph_is_unrolled() -> None:
    """`@graph` — часть ЗАФИКСИРОВАННОЙ развёртки, а не расширение.

    Тело — `rustdesk.com/blog/enhanced-acl-in-rustdesk-server-pro`, sha256
    `a6aa53fde3174f8702d47f429ac52fcd98a7b8632d388105f96f442db3921091`. Его
    единственный `datePublished` лежит
    ВНУТРИ `@graph`; ни `meta`, ни `itemprop` на странице нет. Значит без
    развёртки `@graph` страница молча теряет дату целиком — не «берёт другую»,
    а отказывает.

    Почему это нижняя граница развёртки, а не вкус: на замороженном корпусе
    развёртка §4.1 даёт ровно 92,80% страниц с признаком — опубликованную
    долю, — а БЕЗ разворота выходит 86,35%. Шесть с половиной пунктов полноты
    держатся на этой сцене. Страниц, у которых дата есть только в `@graph`, на
    прогоне-4 — 2013 (единица счёта — страница)."""
    result = extract_published_at(corpus.body("rustdesk"), fetched_at=corpus.fetched_at("rustdesk"))

    assert result.raw_value == "2025-02-19T00:00:00.000Z"
    assert result.step is CascadeStep.JSON_LD


def test_when_a_document_declares_several_dates_the_latest_one_wins() -> None:
    """При нескольких `datePublished` в документе берётся ПОЗДНЯЯ (§2.1, §4.1).

    Тело — `threatfabric.com/blogs/threatfabrics-behavioural-fraud-detection-
    patent-what-it-means`, sha256
    `58a867d77efc29f62d8cf8779a601a846cea9bc6394d670341bf8180b008d844`. В нём
    два блока JSON-LD: один объявляет `2024-10-01` (дата запуска раздела), другой
    — `2026-07-21T08:50:00.000Z` (дата статьи). Ранняя дата тут не «первая
    публикация», а шаблон.

    ПРАВИЛО ОБРАТНОЕ ОТМЕНЁННОМУ, и сцена стоит именно поэтому. Прежняя
    редакция §4.1 велела брать раннюю, объясняя это тем, что «при обновлении
    статьи добавляется более поздняя дата». Механизма этого в материале не
    нашлось, а замер дал обратное: у ThreatFabric видимая дата статьи совпала с
    ПОЗДНИМ блоком десять раз из десяти (§2.1). Отменённая формулировка стояла в
    соседнем предложении с действующей — то есть ошибка тут воспроизводится
    чтением документа, и ловить её обязан код."""
    result = extract_published_at(
        corpus.body("threatfabric"), fetched_at=corpus.fetched_at("threatfabric")
    )

    assert result.raw_value == "2026-07-21T08:50:00.000Z"
    assert result.raw_value != "2024-10-01"


def test_a_worded_date_is_parsed_and_not_silently_dropped() -> None:
    """Словесные даты обязаны разбираться — «Apr 11, 2023», «November 23, 2019».

    Тело — `security.lookout.com/threat-intelligence/article/ios-16-4`, sha256
    `3fd286db92e3b382232e7d106a09b76d8c6d9bb0f9fe4a0860c926146a449d17`. Его
    единственное структурное значение даты — `Apr 11, 2023`; ни `meta`, ни
    `itemprop` на странице нет. Без разбора словесной формы страница отказывает,
    а не «берёт хуже».

    ЦЕНА ОТКАЗА НАЗВАНА ЧИСЛОМ, и она — про метрику, а не про полноту. Если
    каскад словесные даты не читает, самопротиворечивость по календарным дням
    UTC падает со **105 до 14** страниц (прогон-4, 13 325 публикаций, единица
    счёта — страница, замер 19.08.2026, §10.3) — занижение в 7,5 раза И В
    БЕЗОПАСНУЮ СТОРОНУ. Такая ошибка сигнала не подаёт: метрика выглядит чистой
    ровно потому, что половина значений не прочтена. Видно её только по тому,
    что число подозрительно хорошее — то есть не видно никак, кроме этой
    сцены."""
    result = extract_published_at(
        corpus.body("lookout-verbal"), fetched_at=corpus.fetched_at("lookout-verbal")
    )

    assert result.raw_value == "Apr 11, 2023"
    assert result.published_at is not None
    assert result.published_at.date() == date(2023, 4, 11)


def test_a_ld_json_block_with_raw_newlines_is_read_softly() -> None:
    """Прочтение JSON внутри `<script type="application/ld+json">` — МЯГКОЕ.

    Тело — `security.lookout.com/threat-intelligence/article/abstractemu-mobile-
    rooting-malware`, sha256
    `69ffc2ec7c4097ed52f116731e6f19335c727a71d40023f0cdc61937bb47fb22`. Его
    единственный блок JSON-LD несёт СЫРЫЕ переводы строк внутри строкового
    значения — строгий `json.loads` на нём падает («Invalid control character»),
    и страница теряет дату целиком: другого структурного признака у неё нет.
    Мягкий `json.loads(..., strict=False)` тот же блок читает.

    ЧИСЛО, РАДИ КОТОРОГО ПРОЧТЕНИЕ ЗАПИСАНО ДОСЛОВНО: строгое прочтение на
    прогоне-4 занижает JSON-LD с непустым `datePublished` до **10 405 вместо
    10 409**, «хотя бы один из трёх признаков» — до 11 041 вместо 11 045, а
    самопротиворечивость до 161/134/104 вместо 162/135/105 (единица счёта —
    страница, знаменатель 13 325, замер 19.08.2026, §10.3). Мягкое прочтение
    чинит **4 битых блока из 57**. Разница мелкая ровно настолько, чтобы
    сойти за округление, — потому прочтение и названо словом, а не подразумевается."""
    result = extract_published_at(
        corpus.body("lookout-broken"), fetched_at=corpus.fetched_at("lookout-broken")
    )

    assert result.raw_value == "Oct 28, 2021"
    assert result.step is CascadeStep.JSON_LD


def test_a_date_published_deeper_than_the_calibrated_unrolling_is_not_taken() -> None:
    """ГЛУБИНА РАЗВЁРТКИ JSON-LD ЗАФИКСИРОВАНА, и сторож ловит её РАСШИРЕНИЕ.

    Тело — `aryaka.com/blog/enterprise-ai-agent-governance-layered-approach`,
    sha256 `837ff62aabd38c13f632cc888f274d31b778d87abc60aa14f218b369943a045b`.
    Его `datePublished` (`2026-03-18T00:00:00+00:00`) лежит ГЛУБЖЕ развёртки
    §4.1 — не в объекте верхнего уровня, не в развёрнутом списке верхнего
    уровня и не в `@graph`. Полный рекурсивный обход его нашёл бы; наш каскад
    обязан его не увидеть и уйти на следующий шаг — `meta
    property="article:published_time"` со значением `2026-03-18T06:09:24-07:00`.

    ПОЧЕМУ СТОРОЖ СМОТРИТ В ЭТУ СТОРОНУ, А НЕ В ОБРАТНУЮ. Сузить развёртку
    страшно (без разворота полнота падает с 92,80% до 86,35% на замороженном
    корпусе), но заметно: полнота — публикуемая метрика, просадка в шесть
    пунктов не спрячется. Расширить развёртку — соблазнительно и незаметно:
    полная рекурсия на прогоне-4 добавляет **+10 страниц (+0,08 п.п.)** полноты
    и при этом поднимает число самопротиворечивых страниц со **162 до 187**
    (единица счёта — страница с разными строками `datePublished`, знаменатель
    13 325, замер 19.08.2026, §10.3, §4.1). Восемь сотых пункта полноты
    покупаются двадцатью пятью новыми конфликтами — не окупается. Прибавку
    видно в отчёте, а порчу — нет, поэтому сторож стоит здесь.

    Эта же сцена — единственный вход второго шага каскада: у страницы нет
    `itemprop`, и `meta` для неё не «одна из», а единственная."""
    result = extract_published_at(corpus.body("aryaka"), fetched_at=corpus.fetched_at("aryaka"))

    assert result.raw_value == "2026-03-18T06:09:24-07:00"
    assert result.raw_value != "2026-03-18T00:00:00+00:00"
    assert result.step is CascadeStep.META_ARTICLE_PUBLISHED_TIME


def test_the_itemprop_microdata_step_is_reached_when_json_ld_and_meta_are_absent() -> None:
    """Третий шаг каскада — `itemprop="datePublished"` в микроданных.

    Тело — `r136a1.dev/2022/05/09/hello-world`, sha256
    `931023c1f25bca50057b0c1288f2b23e0bd3dcb36d169084b934577d96af2d4f`.
    Разметка — `<time datetime="2022-05-09T16:32:27+02:00"
    itemprop="datePublished">`, то есть значение лежит в атрибуте `datetime`, а
    не в `content` и не в тексте. Ни JSON-LD, ни `meta article:published_time`
    у страницы нет.

    ПОЧЕМУ ЭТОТ ШАГ НЕЛЬЗЯ ВЫБРОСИТЬ, ХОТЯ ОН САМЫЙ РЕДКИЙ. `itemprop` —
    единственный из трёх структурных признаков, который при смене популяции
    ВЫРОС: 1,4% на замороженном корпусе против **2,18% (291 страница из
    13 325)** на прогоне-4 (единица счёта — страница, замер 19.08.2026, §10.3).
    Растёт он потому, что беднее размеченные источники расширенного реестра
    чаще пользуются микроданными, чем JSON-LD, — то есть по мере роста реестра
    цена этого шага будет расти, а не падать. Страниц, у которых `itemprop`
    единственный признак, на прогоне-4 — 83."""
    result = extract_published_at(corpus.body("r136a1"), fetched_at=corpus.fetched_at("r136a1"))

    assert result.raw_value == "2022-05-09T16:32:27+02:00"
    assert result.step is CascadeStep.ITEMPROP


def test_a_date_before_the_year_2000_is_rejected_and_the_reason_is_recorded() -> None:
    """Проверка правдоподобия: дата ранее 2000 года отвергается.

    Тело — `meltedinhex.com/tracker`, sha256
    `345e5b873d3bf7154c9ee8795df6ff2e83b1e1096172f2a138d6e51f17874b0d`. Его
    JSON-LD объявляет `0001-01-01T00:00:00Z` — это НУЛЕВОЕ ВРЕМЯ Go, то есть
    незаполненное поле в генераторе сайта, а не архивная статья. Проверка ловит
    поломку генератора, и лечится она отбрасыванием значения, а не поиском
    истины.

    Числа: таких страниц на прогоне-4 **шесть (0,045%)** — тот же литерал у
    `potato.id` (4) и `meltedinhex.com` (2); знаменатель 13 325, единица счёта
    — страница, замер 19.08.2026 (§10.3). На замороженном корпусе их было ноль,
    то есть у проверки впервые появился материал.

    ОТВЕРГНУТОЕ ЗНАЧЕНИЕ ОБЯЗАНО ОСТАТЬСЯ ВИДНЫМ. Пилот отвечает на вопрос 1
    («что вернее — разметка, лента или текст»), и молча выброшенное значение из
    этого ответа выпадает: по результату должно быть видно не только что
    выбрано, но и что отвергнуто и почему."""
    result = extract_published_at(
        corpus.body("meltedinhex"), fetched_at=corpus.fetched_at("meltedinhex")
    )

    assert result.published_at is None
    assert [(item.raw_value, item.step, item.reason) for item in result.rejected] == [
        ("0001-01-01T00:00:00Z", CascadeStep.JSON_LD, Rejection.BEFORE_2000)
    ]


def test_the_refusal_is_worded_strictly_as_not_found_in_any_cascade_step() -> None:
    """ОТКАЗ формулируется СТРОГО, и формулировка — это число.

    То же тело `meltedinhex.com/tracker` (sha256
    `345e5b873d3bf7154c9ee8795df6ff2e83b1e1096172f2a138d6e51f17874b0d`), но
    сцена стережёт другое: как именно каскад называет свой отказ, когда
    единственное значение отвергнуто, ленты не дали, а заголовка ответа нет.
    Отказ обязан называться «`datePublished` не нашлось НИ В ОДНОМ ШАГЕ
    каскада» — это строгое прочтение, и оно описывает то, что мы действительно
    умеем.

    ПОЧЕМУ ЭТО НЕ ПРИДИРКА К СЛОВАМ. У проверки «`dateModified` без
    `datePublished`» на прогоне-4 ТРИ прочтения и три разных числа при одном и
    том же материале: строгое — **0**, узкое («в JSON-LD есть непустой
    `dateModified` и нет ни одного непустого `datePublished` ни в одном объекте
    развёртки») — **30**, буквальное («в том же объекте JSON-LD») — **87**
    (знаменатель 13 325, единица счёта — страница, замер 19.08.2026, §10.3).
    Прежняя редакция печатала под именем узкого прочтения число 30, а её
    собственная формулировка давала 87. В код идёт строгое; узкое и буквальное
    живут в наблюдении §2.4 и в код не попадают никогда."""
    result = extract_published_at(
        corpus.body("meltedinhex"), fetched_at=corpus.fetched_at("meltedinhex")
    )

    assert result.published_at is None
    assert result.refusal is Refusal.NOT_FOUND_IN_ANY_STEP


def test_date_modified_never_becomes_the_publication_date_but_is_observed() -> None:
    """`dateModified` датой публикации НЕ считается — ни при каких условиях.

    Тело — `netlify.com/blog/you-own-your-content`, sha256
    `e503c47aa21807973d9468c0f9096a076d18c14968ec593edb14ae2dcef7590a`. Его
    JSON-LD объявляет `dateModified` = `2026-04-13T14:24:14Z` и НЕ объявляет
    `datePublished` вовсе; `meta article:published_time` при этом несёт
    `2026-04-10T21:55:00.000Z`. Между двумя значениями трое суток, поэтому
    подмена здесь не спрячется за округлением: если `dateModified` пролезет в
    каскад, ответ уедет на три дня и уедет БЕСШУМНО.

    Довод, по которому эта дверь заперта, замерен: `dateModified` расходится с
    `datePublished` более чем на семь суток на **29,2% страниц** — то есть
    прямой риск для метрики `ГРУБЫХ` (отклонение более 7 суток), а прибавка
    полноты от расширения каскада слабыми признаками (`<time>`, `dateModified`,
    `og:updated`, мета-тег `date`) — **+0,24 п.п.** (замер на замороженном
    корпусе, на прогоне-4 не переснимался — допущение названо, §4.1).

    НАБЛЮДЕНИЕ ПРИ ЭТОМ ЗАПИСЫВАЕТСЯ. §2.4 требует публиковать «`dateModified`
    без `datePublished`» наблюдением: в код идёт строгое прочтение (0 страниц
    прогона-4), а узкое (30) и буквальное (87) остаются числами наблюдения — и
    снять их можно только если факт замечен."""
    result = extract_published_at(corpus.body("netlify"), fetched_at=corpus.fetched_at("netlify"))

    assert result.raw_value == "2026-04-10T21:55:00.000Z"
    assert result.step is CascadeStep.META_ARTICLE_PUBLISHED_TIME
    assert result.date_modified_seen is True
    assert "2026-04-13T14:24:14Z" not in [item.raw_value for item in result.rejected]


@pytest.mark.parametrize(
    ("slug", "raw_value"),
    [
        ("xakep", "2026-08-19T13:30:58+00:00"),
        ("dexpose", "August 19, 2026T14:00:00+00:00"),
    ],
)
def test_a_date_later_than_the_moment_the_body_was_downloaded_is_rejected(
    slug: str, raw_value: str
) -> None:
    """Проверка правдоподобия: дата ПОЗЖЕ МОМЕНТА ЗАГРУЗКИ ТЕЛА отвергается.

    Оба тела — из тех семи страниц прогона-4 (0,053%), где эта проверка
    срабатывает, и оба выбраны потому, что поясом источника они НЕ лечатся:

    * `xakep.ru/2026/08/19/commerzbank-hack`, sha256
      `c25a1acdf66aeed274223e1bee6ffd7678ceecda4595f02033b301e236b6cf92`:
      `itemprop` объявляет `2026-08-19T13:30:58+00:00` с ЯВНЫМ нулевым
      смещением — на 14 минут позже загрузки (13:16:20 UTC);
    * `dexpose.io/data-leak`, sha256
      `48f050f994799ca7f98039df30c37e5a0bb76ec506405707968d103298e7b783`:
      искорёженный литерал `August 19, 2026T14:00:00+00:00` — на 1 ч 52 мин
      позже загрузки (12:07:48 UTC).

    ЭТИ ДВЕ СТРАНИЦЫ — ОТДЕЛЬНЫЙ ПУНКТ ВОПРОСА 10 ПИЛОТА. Прежняя редакция §4.1
    утверждала, что все такие страницы — наивные московские значения `cnews.ru`
    и `Anti-Malware.ru`, прочтённые как UTC; **на прогоне-4 это неверно и
    отменено 19.08.2026**: наивных пять из семи, а эти две — иного рода.
    Правило «что делать с наивным значением в будущем» их не касается вовсе, и
    сцена стережёт именно это: они отвергаются НЕЗАВИСИМО от того, чем
    кончится вопрос 10.

    Искорёженный литерал стережётся ещё и тем, что он ДОЛЖЕН РАЗБИРАТЬСЯ. Если
    хвост `T14:00:00+00:00` после словесной даты не прочитан, значение молча
    выпадает из проверки, каскад берёт соседнее `2026-08-19T09:01:32+00:00` — и
    страница выглядит здоровой. Дефект исчезает не потому, что его нет, а
    потому, что его не прочли."""
    result = extract_published_at(corpus.body(slug), fetched_at=corpus.fetched_at(slug))

    assert result.published_at is None
    assert result.refusal is Refusal.NOT_FOUND_IN_ANY_STEP
    assert raw_value in [
        item.raw_value for item in result.rejected if item.reason is Rejection.LATER_THAN_FETCH
    ]


def test_a_page_published_on_the_download_day_before_the_download_is_kept() -> None:
    """Граница проверки «в будущем» — МОМЕНТ ЗАГРУЗКИ, а не календарная полночь.

    Тело — `anti-malware.ru/news/2026-08-19-111332/51097`, sha256
    `97ef1cebfcf7c3dac59c7ee3d443dd9467d672ba002ad43322c55edf8d24d1e9`. Оно
    загружено 19.08.2026 в 11:48:20 UTC, а `meta article:published_time`
    объявляет `2026-08-19T12:56:28+03:00` — то есть 09:56:28 UTC ТОГО ЖЕ ДНЯ,
    на час пятьдесят два РАНЬШЕ загрузки. Это нормальная свежая новость, и
    каскад обязан её принять.

    ПОЧЕМУ СЦЕНА СТОИТ ОТДЕЛЬНО ОТ СЦЕНЫ ОБ ОТКАЗЕ. Обе границы — «позже
    момента загрузки» и «позже календарной полуночи дня замера» — на теле,
    загруженном в полдень, ведут себя одинаково на семи страницах и
    противоположно на ста тридцати пяти. Числа: по моменту загрузки на
    прогоне-4 отвергается **7** страниц (0,053%), по полуночи 19.08.2026 —
    **142** (1,07%); разница **135 страниц** — это ровно такие статьи, как эта
    (знаменатель 13 325, единица счёта — страница, замер 19.08.2026, §10.3).
    Подмена границы не роняет ни одной другой сцены и не видна в полноте на
    глаз — она видна только здесь.

    Второе значение этой страницы — наивное `itemprop` `2026-08-19 12:56`,
    которое ПОЗЖЕ загрузки; до него каскад не доходит, потому что `meta` стоит
    раньше. Это и есть причина, по которой §10.3 насчитывает семь страниц
    «любым значением трёх признаков» и пять — «единственным значением, которое
    вернул бы каскад»."""
    result = extract_published_at(
        corpus.body("antimalware"), fetched_at=corpus.fetched_at("antimalware")
    )

    assert result.raw_value == "2026-08-19T12:56:28+03:00"
    assert result.step is CascadeStep.META_ARTICLE_PUBLISHED_TIME
    assert result.refusal is None


def test_a_naive_value_later_than_the_download_reaches_both_measured_outcomes() -> None:
    """ЗАМЕРЕННЫЙ КОНФЛИКТ ДВУХ ПРАВИЛ ДОКУМЕНТА, и он НЕ разрешается здесь.

    Тело — `biz.cnews.ru/news/line/2026-08-19_hrmost_kazhdyj_tretijkto_obshchalsya`,
    sha256 `9d05198d26d0ce1c5189626eeaf38758f77c92dfc2f4b80505ff272e8f7cc063`.
    Единственное структурное значение — JSON-LD `2026-08-19T13:41:38` БЕЗ
    часового пояса; тело загружено в 11:59:08 UTC. Значение московское, но
    пояса в нём нет.

    Два правила спецификации дают на нём противоположный ответ:

    * §4.4 — «наивные значения принимаются наравне с прочими»; прочитанные как
      UTC, они дают 2026-08-19 13:41:38 UTC;
    * §4.1 — «дата позже момента загрузки отвергается».

    Конфликт ЗАМЕРЕН, а не предположен: на прогоне-4 таких страниц семь, из них
    наивных ПЯТЬ (`biz.cnews.ru` 3, `anti-malware.ru` 2), а две — иного рода
    (`xakep.ru` с ЯВНЫМ `+00:00`, `dexpose.io` с искорёженным литералом);
    знаменатель 13 325, единица счёта — страница, замер 19.08.2026 (§10.3).
    Прежнее утверждение «все шесть — наивные московские, в поясе источника ноль»
    на прогоне-4 НЕВЕРНО и отменено 19.08.2026.

    **ПРАВИЛО РАЗРЕШЕНИЯ — ВОПРОС 10 ПИЛОТА, И КОД ЕГО НЕ ВЫБИРАЕТ.** Сцена
    требует ровно того, что требует от пилота задача: обе ветви ДОСТИЖИМЫ,
    поведение задаётся параметром, оба исхода замерены на настоящем теле.
    Умолчание — `ACCEPT` (побеждает §4.4), и оно ВРЕМЕННОЕ: при нём страница
    сохраняет дату, чья календарная дата UTC совпадает с настоящей (московское
    13:41 и UTC 13:41 — один и тот же день 19.08.2026), а метрика §2.1
    сравнивает именно календарные даты; при `REJECT` те же пять страниц теряют
    дату целиком. То есть умолчание выбрано по цене ошибки, а не по правоте —
    заменить его вправе только ответ на вопрос 10."""
    accepted = extract_published_at(
        corpus.body("cnews"),
        fetched_at=corpus.fetched_at("cnews"),
        naive_later_than_fetch=NaiveLaterThanFetch.ACCEPT,
    )
    rejected = extract_published_at(
        corpus.body("cnews"),
        fetched_at=corpus.fetched_at("cnews"),
        naive_later_than_fetch=NaiveLaterThanFetch.REJECT,
    )

    assert accepted.raw_value == "2026-08-19T13:41:38"
    assert accepted.step is CascadeStep.JSON_LD
    assert accepted.refusal is None

    assert rejected.published_at is None
    assert rejected.refusal is Refusal.NOT_FOUND_IN_ANY_STEP
    assert [(item.raw_value, item.reason) for item in rejected.rejected] == [
        ("2026-08-19T13:41:38", Rejection.LATER_THAN_FETCH)
    ]


def test_the_default_of_the_naive_conflict_is_the_one_named_in_the_docstring() -> None:
    """Умолчание параметра названо и сторожится отдельно от самих ветвей.

    Умолчание — `ACCEPT`; довод и его временность разобраны в сцене выше. Сцена
    нужна потому, что умолчание — это то, что попадёт в замер пилота, если
    вызывающий про параметр забудет: молчаливая смена умолчания сдвинет пять
    страниц прогона-4 и ни одной сцены не уронит."""
    default = extract_published_at(corpus.body("cnews"), fetched_at=corpus.fetched_at("cnews"))
    explicit = extract_published_at(
        corpus.body("cnews"),
        fetched_at=corpus.fetched_at("cnews"),
        naive_later_than_fetch=NaiveLaterThanFetch.ACCEPT,
    )

    assert default == explicit


def test_a_self_contradictory_page_is_observed_and_still_gets_a_date() -> None:
    """Самопротиворечивость — НАБЛЮДЕНИЕ, а не отказ.

    Тело — `threatfabric.com/blogs/threatfabrics-behavioural-fraud-detection-
    patent-what-it-means`, sha256
    `58a867d77efc29f62d8cf8779a601a846cea9bc6394d670341bf8180b008d844`: два
    блока JSON-LD объявляют `2024-10-01` и `2026-07-21T08:50:00.000Z` — почти
    два года врозь. Страница обязана получить дату (позднюю) И одновременно
    быть помеченной как противоречивая.

    ПОЧЕМУ НЕ ОТКАЗ. Отказ здесь стоил бы 105 страниц полноты прогона-4 ради
    сигнала, который и так можно опубликовать рядом со значением; а главное —
    противоречие не означает, что ОБА значения плохи: у ThreatFabric видимая
    дата статьи совпала с поздним блоком десять раз из десяти (§2.1). Факт
    противоречия публикуется наблюдением (§2.4), и по нему пилот отвечает на
    вопрос 6 — сколько грубых промахов остаётся после правила «поздняя дата».

    Состав противоречивых страниц прогона-4 почти неподвижен между прогонами:
    `cloudsek.com` 91, `threatfabric.com` 10, `bishopfox.com` 2,
    `research.checkpoint.com` 2 — итого 105 (единица счёта — страница с разными
    календарными днями UTC, знаменатель 13 325, замер 19.08.2026, §10.3)."""
    result = extract_published_at(
        corpus.body("threatfabric"), fetched_at=corpus.fetched_at("threatfabric")
    )

    assert result.raw_value == "2026-07-21T08:50:00.000Z"
    assert result.refusal is None
    assert result.self_contradictory is True


def test_self_contradiction_is_counted_in_calendar_days_utc_not_strings() -> None:
    """ЕДИНИЦА СЧЁТА САМОПРОТИВОРЕЧИВОСТИ НАЗВАНА: календарный день UTC.

    Тело — `cloudsek.com/blog/the-5060-siege---industrialized-attacks-against-
    the-sip-telephony-ecosystem`, sha256
    `f29b9f39634cd9e9ea74ae6fc08852ec340b09cd487dc9c2bfc7879638fa33e5`. Оно
    объявляет `2026-06-23T08:42:00.567Z` и `Jun 23, 2026` — РАЗНЫЕ строки и
    РАЗНЫЕ моменты, но ОДИН календарный день UTC. Противоречия здесь нет:
    читатель видит одну и ту же дату.

    ПОЧЕМУ ЕДИНИЦУ ПРИХОДИТСЯ СТЕРЕЧЬ ТЕЛОМ, А НЕ ДОГОВОРОМ. На одном и том же
    материале прогона-4 та же величина равна **162 (1,216%)** по разным
    строкам, **135 (1,013%)** по разным моментам и **105 (0,788%)** по разным
    календарным дням UTC (знаменатель 13 325, единица счёта — страница, замер
    19.08.2026, §10.3). Три числа, один материал, разброс в полтора раза — то
    есть подмена единицы выглядит как уточнение формулировки, а меняет
    публикуемое число. Эта страница — одна из **57**, где строки расходятся, а
    день один, и одна из **30**, где расходятся даже моменты; на них счёт по
    строкам и по моментам даёт «противоречие», а верный ответ — «нет».

    Правило §2.1 «сравниваются календарные даты в UTC» стоит на замере: только
    UTC-дата видна на странице у 132 страниц выборки, только местная — ни у
    одной."""
    result = extract_published_at(corpus.body("cloudsek"), fetched_at=corpus.fetched_at("cloudsek"))

    assert result.distinct_days == (date(2026, 6, 23),)
    assert result.self_contradictory is False


def test_the_feed_is_the_reserve_step_when_the_page_carries_no_structural_date() -> None:
    """ЛЕНТА — РЕЗЕРВ, и работает она ровно там, где разметки нет.

    Тело — `catalyst.prodaft.com/public/report/tracing-a-browser-based-rat-to-
    meaningful-mantis`, sha256
    `a8af5a3b0f3a33e1328028832f103d5196a813befee993cb9009147c6e493143`, 1666
    байт: страница-оболочка, у которой нет ни JSON-LD, ни
    `meta article:published_time`, ни `itemprop`. Запись ленты
    (`raw_item.payload` прогона-4) несёт `published` = `Thu, 06 Aug 2026
    13:29:36 +0000`.

    ИЕРАРХИЯ ЗДЕСЬ ПЕРЕВЁРНУТА ОТНОСИТЕЛЬНО ПЕРВОЙ РЕДАКЦИИ, и это замер, а не
    вкус: из 200 публикаций замороженного корпуса дата листинга совпала с датой
    страницы в 179 случаях (89,5%) и РАЗОШЛАСЬ В ЧЕТЫРЁХ (2,0%) — от трёх до
    ста пятидесяти семи суток. Слепое доверие ленте валит порог грубых промахов
    само по себе, поэтому лента стоит резервом.

    ОБЪЁМ РАБОТЫ РЕЗЕРВА ВЫРОС ВЧЕТВЕРО, и это довод в пользу отдельной сцены,
    а не примечание: страниц без единого структурного признака даты было 4,7%
    замороженного корпуса, стало **2280 из 13 325 = 17,111%** на прогоне-4
    (единица счёта — страница, замер 19.08.2026, §10.3). Ветвь, рассчитанная на
    каждую двадцатую страницу, работает теперь на каждой шестой.

    Порядок «страница первична» принят РАБОЧЕЙ ГИПОТЕЗОЙ, подлежащей проверке
    на эталоне первым же прогоном (§4.1): на CloudSEK видимый текст совпал с
    датой ЛЕНТЫ 25 раз из 25. Если лента окажется точнее, меняется порядок
    шагов — одна константа, а не устройство."""
    result = extract_published_at(
        corpus.body("catalyst"),
        fetched_at=corpus.fetched_at("catalyst"),
        listing_payload=corpus.entry("catalyst")["лента"],
    )

    assert result.raw_value == "Thu, 06 Aug 2026 13:29:36 +0000"
    assert result.step is CascadeStep.FEED
    assert result.published_at is not None
    assert result.published_at.date() == date(2026, 8, 6)


def test_the_response_header_is_the_last_step_before_refusal() -> None:
    """Последний шаг каскада перед ОТКАЗОМ — заголовок ответа.

    То же тело `catalyst.prodaft.com` (sha256
    `a8af5a3b0f3a33e1328028832f103d5196a813befee993cb9009147c6e493143`), но
    БЕЗ записи ленты: так выглядит страница, найденная обходом листинга, а не
    лентой. Заголовок ответа прогона-4 — `Last-Modified: Mon, 17 Aug 2026
    14:26:48 GMT` (снят из `fetch.response_headers`, значение настоящее).

    ЭТОТ ШАГ НАЗВАН СПЕЦИФИКАЦИЕЙ И ОДНОВРЕМЕННО СПОРИТ С СОСЕДНИМ РЕШЕНИЕМ —
    оговорка обязана стоять здесь, а не в другом файле. §4.1 ставит «заголовок
    ответа» пятым шагом каскада, и перечисление `PublishedAtOrigin` держит для
    него значение `http_header`; при этом §4.4 отменяет решение этапа 1 о
    `lastmod` карт сайта словами «это дата ИЗМЕНЕНИЯ файла, и в каскад она не
    входит». Величины разной надёжности, но одной природы. Пилот исполняет то,
    что написано в каскаде, и называет спор: если ответ на вопрос 1 покажет,
    что заголовок врёт чаще, чем молчит, шаг снимается — это правка одной
    строки списка, а не устройства.

    Знаменатель, из-за которого шаг вообще нужен: у 124 публикаций прогона-3
    (`knifecoat.com` 79, `synacktiv.com` 30, `courier.co.il` 15) даты нет ни на
    странице, ни в ленте — то есть безошибочный извлекатель на них всё равно
    вернёт отказ, и потолок метрики `ВСЕГО` равен 0,9907, а не единице (§4.4)."""
    result = extract_published_at(
        corpus.body("catalyst"),
        fetched_at=corpus.fetched_at("catalyst"),
        response_headers=corpus.entry("catalyst")["заголовки_ответа"],
    )

    assert result.raw_value == "Mon, 17 Aug 2026 14:26:48 GMT"
    assert result.step is CascadeStep.RESPONSE_HEADER
    assert result.published_at is not None
    assert result.published_at.date() == date(2026, 8, 17)


@pytest.mark.parametrize("slug", corpus.slugs())
def test_the_cascade_never_produces_url_path_or_heuristic_origins(slug: str) -> None:
    """СТОРОЖ, КОТОРОГО ТРЕБУЕТ §4.1 ДОСЛОВНО: «`URL_PATH` и `HEURISTIC` этап 2
    не производит вовсе; значения не удаляются, но в сюите стоит сторож: каскад
    не производит их ни на одном входе».

    Прогоняется КАЖДОЕ тело фикстур — все пятнадцать страниц прогона-4, включая
    те, что кончаются отказом. Оба запрещённых происхождения означают догадку:
    `URL_PATH` — дату из адреса, `HEURISTIC` — из видимого текста. Ни то, ни
    другое пилоту не разрешено, и запрет проверяется на входах, а не на
    намерении: `htmldate` в режиме по умолчанию даёт **26,7% грубых промахов**
    ровно потому, что догадывается, — а её 96,8% пользы дают те же структурные
    шаги, что и здесь (§4.1).

    Заодно сцена держит соответствие шага каскада перечислению происхождения
    этапа 1: `itemprop` относится к `SCHEMA_ORG` — это та же разметка
    schema.org, только в микроданных, — а не к `META`."""
    entry = corpus.entry(slug)
    result = extract_published_at(
        corpus.body(slug),
        fetched_at=corpus.fetched_at(slug),
        listing_payload=entry.get("лента"),
        response_headers=entry.get("заголовки_ответа"),
    )

    assert result.origin not in (PublishedAtOrigin.URL_PATH, PublishedAtOrigin.HEURISTIC)
    assert (result.origin is None) is (result.step is None)
    if result.step is CascadeStep.ITEMPROP:
        assert result.origin is PublishedAtOrigin.SCHEMA_ORG


def test_a_date_published_in_a_dict_valued_property_is_not_taken() -> None:
    """ВТОРАЯ ФОРМА РАСШИРЕНИЯ РАЗВЁРТКИ, которую первый сторож не ловит.

    `test_a_date_published_deeper_than_the_calibrated_unrolling_is_not_taken`
    стережёт расширение ВНУТРЬ `@graph`: у `aryaka.com` дата лежит в списке
    внутри `@graph`, и её достаёт только полная рекурсия. Но развернуть можно и
    в другую сторону — взять СЛОВАРНЫЕ ЗНАЧЕНИЯ объекта верхнего уровня, — и
    та сцена этого не замечает: мутация «`objects.extend(v for v in
    node.values() if isinstance(v, dict))`» оставляла сюиту зелёной целиком
    (140 сцен, замер 21.08.2026).

    Тело — `blog.nviso.eu/2026/07/22/intercepting-android-webview-traffic-…`,
    sha256 `8bca7cd5ed3ad79d56e9ea77832a96fcaa413171175ebc1cd49deeeee5ca9dc1`.
    Его JSON-LD — `{"@context", "@type", "mainEntity"}`, и `datePublished`
    лежит в `mainEntity`, то есть в СЛОВАРНОМ ЗНАЧЕНИИ объекта верхнего уровня,
    на глубине 1. Калиброванная развёртка §4.1 туда не идёт, и шаг JSON-LD у
    этой страницы пуст; дату берёт второй шаг каскада — `meta
    property="article:published_time"`, и берёт ТО ЖЕ САМОЕ значение.

    ЧТО ИМЕННО СТЕРЕЖЁТСЯ — ШАГ, А НЕ ЗНАЧЕНИЕ, и это не придирка. Замер по
    всем 13 316 телам принятых публикаций прогона-4 (21.08.2026): расширение
    развёртки на уровень меняет ИТОГОВОЕ ЗНАЧЕНИЕ даты на **нуле** страниц, а
    ШАГ каскада — на **десяти**, все `meta_article_published_time → json_ld`, и
    все десять — это `NVISO Labs` целиком (у источника ровно 10 принятых
    публикаций). То есть порча невидима в полноте и видна только в
    происхождении даты — а происхождение и есть предмет вопроса 1 пилота
    («что вернее: разметка страницы, дата листинга или видимая дата»).

    ДВЕ ПОРОДЫ ЧИСЕЛ, КОТОРЫЕ ЗДЕСЬ ЛЕГКО ПОДМЕНИТЬ. «Рекурсия добавляет +10
    страниц» на прогоне-4 воспроизводится как ПОКРЫТИЕ JSON-LD (страниц, где
    JSON-LD начал давать значение): 10 при расширении на уровень, 12 при полной
    рекурсии. Как ПОЛНОТА КАСКАДА (страниц, где каскад начал давать дату) обе
    величины — **ноль**: `meta` эти страницы уже закрывает. Единица счёта у
    довода обязана называться, иначе «+0,08 п.п. полноты» покупается тем, чего
    в полноте нет вовсе."""
    result = extract_published_at(corpus.body("nviso"), fetched_at=corpus.fetched_at("nviso"))

    assert result.step is CascadeStep.META_ARTICLE_PUBLISHED_TIME
    assert result.raw_value == "2026-07-22T14:08:17+00:00"
