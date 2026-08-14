"""Типизированные исходы конвейера (§3 плана построения агрегатора).

Каждый переход между узлами возвращает исход, а не «получилось / не получилось».
Группа исхода существенна: реакция на группы разная — вторая не требует ничего,
третья требует наблюдения за источником, четвёртая требует вызова человека.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType


class OutcomeGroup(StrEnum):
    TAKEN = "taken"
    NOT_MATERIAL = "not_material"
    FETCH_FAILED = "fetch_failed"
    EXTRACT_FAILED = "extract_failed"


class Outcome(StrEnum):
    # Группа 1 — материал взят
    ACCEPTED = "accepted"
    DISPUTED_TO_ANALYST = "disputed_to_analyst"
    # Группа 2 — материал оказался не тем
    NOT_AN_ARTICLE = "not_an_article"
    DUPLICATE_BY_URL = "duplicate_by_url"
    DUPLICATE_BY_CONTENT = "duplicate_by_content"
    REPRINT = "reprint"
    TRANSLATION = "translation"
    TOO_OLD = "too_old"
    FUTURE_DATE = "future_date"
    OFF_TOPIC = "off_topic"
    # Ответ 304: с прошлого раза ничего не изменилось. В той же группе, что и
    # «дубль по адресу», и по той же причине — система сработала правильно,
    # материала не появилось. У предшественника условных запросов не было
    # вовсе: за 127 циклов обхода 10 635 ответов «такая статья уже есть»
    # против 405 новых, то есть 3,7% полезной работы.
    NOT_MODIFIED = "not_modified"
    # Группа 3 — взять не удалось (изменился внешний мир)
    SOURCE_UNREACHABLE = "source_unreachable"
    PAGE_NOT_FOUND = "page_not_found"
    REDIRECT_OFFSITE = "redirect_offsite"
    # Редирект в пределах ТОГО ЖЕ хоста: тело пришло, но оно принадлежит
    # ДРУГОМУ адресу. Отдельный исход от `redirect_offsite`, потому что ответ
    # разный: чужой хост — подозрение и повтор, свой — «адрес переехал», и
    # повторять его бессмысленно.
    #
    # ЗА КОНЕЧНЫМ АДРЕСОМ МЫ НЕ ИДЁМ, и это измеренное решение, а не робость.
    # Первая редакция ставила по такому исходу задачу на конечный адрес: «нас
    # увели на индекс» и «статья переехала на новый slug» по одному адресу не
    # различаются, а материал терять не хотелось.
    #
    # ВЫГРУЗОК ДВЕ, И КАЖДОЕ ЧИСЛО НИЖЕ НАЗЫВАЕТ СВОЮ. Счёт по ВТОРОМУ
    # (приёмочному) прогону — 154 строки исхода на 154 адресах:
    #
    #   * адресов назначения всего 38, из них 11 УЖЕ лежат на полке — источник
    #     назвал их своей же лентой, и терять их отказ не мог;
    #   * новыми задачами стали бы 27 адресов;
    #   * назначения сосредоточены до неприличия: 102 строки из 154 ведут на
    #     ОДИН адрес — индекс блога Cato Networks, — а остальные ведут на
    #     разделы и продуктовые страницы того же сайта (`/sd-wan`,
    #     `/platform/firewall-as-a-service-fwaas` и подобные);
    #   * каждая из них — валидный HTML без единого маркера, то есть приёмка
    #     принимает её безоговорочно и закрывает её адрес НАВСЕГДА
    #     (воспроизведено зондом на живом конвейере: индекс блога лёг
    #     публикацией).
    #
    # То есть механизм не убирал ложную приёмку, а переносил её. Что было БЕЗ
    # этого исхода, видно в ПЕРВОМ прогоне (до починок), и там же лежит число
    # 96: девяносто шесть принятых тел с ОДНОЙ суммой sha256 под разными
    # адресами Cato Networks — крупнейшая такая группа корпуса. Во втором
    # прогоне крупнейшая группа принятых тел с общей sha256 равна ЕДИНИЦЕ, то
    # есть исход своё дело сделал.
    #
    # Цена отказа от механизма посчитана и принята: ОДНА настоящая статья
    # (Elastic) на этом корпусе, и она вернётся, как только источник упомянет
    # её в ленте. Пропуск обратим, ложная приёмка нет — правило этапа именно об
    # этом.
    #
    # ЧТО ЭТОТ ИСХОД ДЕЛАЕТ С МЕТРИКАМИ. Он лежит в группе `fetch_failed`,
    # поэтому попадает в ЗНАМЕНАТЕЛЬ `generic_outcome_share` и никогда в её
    # числитель, а из числителя `download_success_rate` уходит, оставаясь в её
    # знаменателе. Отсюда общее рассуждение: одна доля от новых отказов
    # УЛУЧШАЕТСЯ, ничего не починив, вторая ухудшается, и публиковать их надо
    # вместе.
    #
    # ЗАМЕР, КОТОРЫЙ ЗДЕСЬ СТОЯЛ РАНЬШЕ, ЗАМЕРОМ НЕ БЫЛ, и это сказано прямо,
    # потому что цена такой ошибки — доверие ко всем остальным числам файла.
    # Стояло `8/800 = 1,0000% -> 8/948 = 0,8439%` и `4300/4435 -> 4138/4435`.
    # Проверено восстановлением ОБОИХ корпусов приёмки: у второй пары
    # знаменатель 4435 принадлежит ПЕРВОМУ прогону, а числитель 4138 — ВТОРОМУ
    # (у второго знаменатель 4437); первой пары нет ни в одном корпусе ни с
    # одной стороны ни при какой нарезке — ни 800, ни 948, ни числителя 8. Зато
    # она самосогласована арифметически (948 - 800 = 148 «новых отказов», а
    # 8/800 — ровно порог 1%), то есть построена от желаемого вывода, а не от
    # данных.
    #
    # ЗАМЕР ПО ФАКТУ — обе стороны внутри ОДНОГО (приёмочного) корпуса,
    # контрфактуалом «те же адреса без этого исхода были бы приняты»:
    #
    #     download_success_rate: 4292/4437 = 0,96732 -> 4138/4437 = 0,93261
    #                            (-3,59% относительных)
    #     generic_outcome_share:    0/906 = 0,0000% ->    0/1060 = 0,0000%
    #
    # Адресов, получивших этот исход, в приёмочном корпусе 154, а не 148.
    #
    # И ГЛАВНОЕ, ЧТО ИЗ ЭТОГО СЛЕДУЕТ: на этих данных `generic_outcome_share`
    # от новых отказов НЕ УЛУЧШАЕТСЯ ВОВСЕ — улучшать нечего, обобщённых
    # исходов в приёмочном прогоне ноль, и знаменатель растёт при нулевом
    # числителе. Общее рассуждение выше верно и остаётся здесь как
    # предупреждение на будущее, но наблюдается оно не на этом корпусе, а
    # прежние числа выдавали его за наблюдение. Ухудшение
    # `download_success_rate` при этом настоящее — и оно НЕ «ровно на ту же
    # величину», как утверждалось: 3,59% против нуля.
    ADDRESS_MOVED = "address_moved"
    BOT_PROTECTION = "bot_protection"
    PAYWALL = "paywall"
    ROBOTS_DISALLOWED = "robots_disallowed"
    RATE_LIMITED = "rate_limited"
    TIMEOUT = "timeout"
    RESPONSE_TOO_LARGE = "response_too_large"
    # Группа 4 — извлечь не удалось (сломались мы)
    TEXT_NOT_EXTRACTED = "text_not_extracted"
    DATE_NOT_PARSED = "date_not_parsed"
    SOURCE_RULES_FAILED = "source_rules_failed"
    LANGUAGE_UNSUPPORTED = "language_unsupported"
    # Обобщённый исход — единственный, и он измеряется отдельно (решение Р6)
    UNKNOWN_FAILURE = "unknown_failure"


_GROUPS: dict[Outcome, OutcomeGroup] = {
    Outcome.ACCEPTED: OutcomeGroup.TAKEN,
    Outcome.DISPUTED_TO_ANALYST: OutcomeGroup.TAKEN,
    Outcome.NOT_AN_ARTICLE: OutcomeGroup.NOT_MATERIAL,
    Outcome.DUPLICATE_BY_URL: OutcomeGroup.NOT_MATERIAL,
    Outcome.DUPLICATE_BY_CONTENT: OutcomeGroup.NOT_MATERIAL,
    Outcome.REPRINT: OutcomeGroup.NOT_MATERIAL,
    Outcome.TRANSLATION: OutcomeGroup.NOT_MATERIAL,
    Outcome.TOO_OLD: OutcomeGroup.NOT_MATERIAL,
    Outcome.FUTURE_DATE: OutcomeGroup.NOT_MATERIAL,
    Outcome.OFF_TOPIC: OutcomeGroup.NOT_MATERIAL,
    Outcome.NOT_MODIFIED: OutcomeGroup.NOT_MATERIAL,
    Outcome.SOURCE_UNREACHABLE: OutcomeGroup.FETCH_FAILED,
    Outcome.PAGE_NOT_FOUND: OutcomeGroup.FETCH_FAILED,
    Outcome.REDIRECT_OFFSITE: OutcomeGroup.FETCH_FAILED,
    Outcome.ADDRESS_MOVED: OutcomeGroup.FETCH_FAILED,
    Outcome.BOT_PROTECTION: OutcomeGroup.FETCH_FAILED,
    Outcome.PAYWALL: OutcomeGroup.FETCH_FAILED,
    Outcome.ROBOTS_DISALLOWED: OutcomeGroup.FETCH_FAILED,
    Outcome.RATE_LIMITED: OutcomeGroup.FETCH_FAILED,
    Outcome.TIMEOUT: OutcomeGroup.FETCH_FAILED,
    # Тело ответа больше settings.max_response_bytes — внешний мир оказался
    # больше, чем мы согласны принять, а не то, что мы сами сломались при
    # разборе уже полученного содержимого (см. Task 9, ревью Finding 1).
    Outcome.RESPONSE_TOO_LARGE: OutcomeGroup.FETCH_FAILED,
    Outcome.TEXT_NOT_EXTRACTED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.DATE_NOT_PARSED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.SOURCE_RULES_FAILED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.LANGUAGE_UNSUPPORTED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.UNKNOWN_FAILURE: OutcomeGroup.EXTRACT_FAILED,
}

OUTCOME_GROUP: Mapping[Outcome, OutcomeGroup] = MappingProxyType(_GROUPS)
GENERIC_OUTCOMES = frozenset({Outcome.UNKNOWN_FAILURE})


def group_of(outcome: Outcome) -> OutcomeGroup:
    return OUTCOME_GROUP[outcome]


@dataclass(frozen=True, slots=True)
class OutcomeRouting:
    """Два ответа об исходе, а не один признак «терминальности».

    Вопросов действительно два, и ответы на них расходятся ровно на
    `TERMINAL_DESPITE_GROUP`: «страница не найдена» закрывает ЗАДАЧУ (повторять
    её бессмысленно), но НЕ закрывает АДРЕС (вердикта о материале нет — на полку
    класть нечего). Слитый в один признак, этот случай обязательно уедет в одну
    из двух сторон, и обе стороны дорогие: либо пять походов к чужому хосту за
    404, либо строка-пустышка на полке, которую `upsert` со своим `DO NOTHING`
    переписать уже не может, — адрес закрыт навсегда и молча (сверка 3.1).
    """

    closes_the_task: bool
    """Задача уходит в `complete()`, а не в `fail()` (Р5): повторять её нечего.
    Вопрос о СУДЬБЕ ЗАДАЧИ в очереди, не о материале."""
    closes_the_address: bool
    """Разбор адреса ОКОНЧЕН: по нему создаётся строка публикации, и ворота
    статей (`Pipeline._is_settled`) больше этот адрес не возьмут. Вопрос о
    СТРАНИЦЕ, не о задаче."""


TERMINAL_DESPITE_GROUP: frozenset[Outcome] = frozenset(
    {Outcome.PAGE_NOT_FOUND, Outcome.ROBOTS_DISALLOWED, Outcome.ADDRESS_MOVED}
)
"""Исходы ТРЕТЬЕЙ ГРУППЫ, закрывающие задачу вопреки своей группе: повторять
их бессмысленно — страница не появится от повтора, запрет не снимется, а
редирект воспроизведётся тем же редиректом.

ТРЕТЬИМ ЗДЕСЬ СТОИТ «АДРЕС ПЕРЕЕХАЛ»: пять попыток по одному переехавшему
адресу — это пять походов к чужому хосту за одним и тем же редиректом. Задача
закрыта, АДРЕС не закрыт: вердикта о материале по запрошенному адресу нет — на
полку класть нечего, и на следующем обходе он берётся снова.

ЦЕНА ЭТОГО «НЕ ЗАКРЫТ» НАЗВАНА ПРЯМО И С НАЗВАННЫМ КОРПУСОМ: во ВТОРОМ
(приёмочном) прогоне таких адресов 154, из них 145 — Cato Networks; все они
будут запрашиваться КАЖДЫЙ обход и получать тот же редирект, пока источник не
перестанет так отвечать или пока этап 2 не научится читать тело конечного
адреса. Это дешёвое направление ошибки — повторный запрос против безвозвратно
закрытого адреса, — но оно не бесплатное.

Здесь стояло «148 адресов (101 из них Cato Networks)» БЕЗ УКАЗАНИЯ КОРПУСА, и
пересчёт обеих выгрузок разделил эту пару надвое. 148 — число НАСТОЯЩЕЕ и
точное, но принадлежит ПЕРВОМУ прогону, до починок: там 148 адресов из 4300
принятых на стадии загрузки получили тело чужого адреса И ЛЕГЛИ ПУБЛИКАЦИЕЙ
(см. врезку `ADDRESS_MOVED`). Числа 101 нет ни в одной выгрузке ни с одной
стороны: среди тех 148 адресов Cato Networks — 143 (дальше Snyk 3, Elastic
Security Labs 1, Qualys 1). Ближайшее к 101 — 102, но это счёт НАЗНАЧЕНИЙ во
втором прогоне (столько строк ведут на индекс блога Cato), то есть совсем
другая величина.

ЭТО НЕ ВСЁ РАСХОЖДЕНИЕ ДВУХ СТОЛБЦОВ, и путать эти два множества нельзя.
Задача 9 добавила третий исход, у которого столбцы расходятся, — `not_modified`:
он закрывает задачу (как и вся его группа) и НЕ закрывает адрес. «Терминальным
вопреки группе» он при этом не является ни в каком смысле — в группе 2 задачу
закрывают все, — поэтому сюда не входит. Полное расхождение считает сторож
`test_closing_the_task_and_closing_the_address_are_two_different_columns`, и
это множество он проверяет на ВКЛЮЧЕНИЕ, а не на равенство.

ИМЯ для этой пары, а не её источник: таблица ниже перечисляет обоих поимённо и
не выводится отсюда. Вывод таблицы отсюда сделал бы сверку проверкой выражения
самого с собой."""

# Каждый исход назван ПОИМЁННО: ни comprehension по `Outcome`, ни вывода из
# группы. Иначе новый исход получал бы маршрут сам собой, а тест тотальности
# сверял бы перечисление с самим собой и не мог бы упасть никогда (см.
# `test_every_outcome_has_a_row_in_the_routing_table`). Цена — двадцать шесть
# строк, которые надо дописать руками; ровно этого мы и добиваемся. Число здесь
# названо потому, что оно менялось трижды и обязано сходиться с `len(Outcome)`:
# двадцать четыре после этапа 0, двадцать пять с `not_modified`, двадцать шесть
# с `address_moved`.
# Столбцы: закрывает задачу / закрывает адрес.
#
# Проверка группы (`group_of`) в объявлении не участвует вовсе: номера групп в
# комментариях — для человека, а согласие таблицы с группировкой закреплено
# тестами `test_groups_one_and_two_close_the_task` и
# `test_groups_three_and_four_send_the_task_back_for_another_try`. Расхождение
# между таблицей и группами обязано быть видно тестом, а не скрыто общим
# выражением.
OUTCOME_ROUTING: Mapping[Outcome, OutcomeRouting] = MappingProxyType(
    {
        # Группа 1 — материал взят
        Outcome.ACCEPTED: OutcomeRouting(True, True),
        Outcome.DISPUTED_TO_ANALYST: OutcomeRouting(True, True),
        # Группа 2 — материал оказался не тем
        Outcome.NOT_AN_ARTICLE: OutcomeRouting(True, True),
        Outcome.DUPLICATE_BY_URL: OutcomeRouting(True, True),
        Outcome.DUPLICATE_BY_CONTENT: OutcomeRouting(True, True),
        Outcome.REPRINT: OutcomeRouting(True, True),
        Outcome.TRANSLATION: OutcomeRouting(True, True),
        Outcome.TOO_OLD: OutcomeRouting(True, True),
        Outcome.FUTURE_DATE: OutcomeRouting(True, True),
        Outcome.OFF_TOPIC: OutcomeRouting(True, True),
        # …и ОДНО ИСКЛЮЧЕНИЕ внутри этой группы: «нового нет» закрывает ЗАДАЧУ
        # (опрос состоялся, повторять нечего — следующий поставит планировщик),
        # но НЕ закрывает АДРЕС. Закрыть адрес значит «по нему создаётся строка
        # публикации», а по ответу 304 её не создаёт никто: тела нет, вердикта о
        # материале нет. Оставленный здесь `True` был бы не неточностью, а
        # взведённым капканом: пусти условные запросы на страницы — и
        # `_process_fetch_page` положил бы на полку публикацию с пустым
        # `content_sha256`, которую `upsert` со своим `DO NOTHING` переписать не
        # может, то есть адрес закрылся бы навсегда и молча (сверка 3.1).
        # Ровно поэтому отдельной ветки «исключить not_modified из создания
        # публикации» в конвейере НЕТ: верный ответ уже стоит здесь.
        Outcome.NOT_MODIFIED: OutcomeRouting(True, False),
        # Группа 3 — взять не удалось: повтор с растущей задержкой…
        Outcome.SOURCE_UNREACHABLE: OutcomeRouting(False, False),
        Outcome.REDIRECT_OFFSITE: OutcomeRouting(False, False),
        Outcome.BOT_PROTECTION: OutcomeRouting(False, False),
        Outcome.PAYWALL: OutcomeRouting(False, False),
        Outcome.RATE_LIMITED: OutcomeRouting(False, False),
        Outcome.TIMEOUT: OutcomeRouting(False, False),
        Outcome.RESPONSE_TOO_LARGE: OutcomeRouting(False, False),
        # …кроме трёх: повторять их бессмысленно, но АДРЕС они не закрывают
        # (`TERMINAL_DESPITE_GROUP` — ровно эта тройка и ничего больше).
        Outcome.PAGE_NOT_FOUND: OutcomeRouting(True, False),
        Outcome.ROBOTS_DISALLOWED: OutcomeRouting(True, False),
        # «Адрес переехал»: тело принадлежит ДРУГОМУ адресу, поэтому под
        # запрошенным оно не принимается ни в каком виде — иначе повторяется
        # ровно то, что случилось в ПЕРВОМ прогоне этапа 1, до починок, где 96
        # адресов Cato Networks получили один и тот же индекс блога и все стали
        # публикациями (крупнейшая группа принятых тел с общей sha256 в той
        # выгрузке; во втором прогоне такая группа равна единице). Корпус здесь
        # назван потому, что выгрузок две и число принадлежит именно первой:
        # во втором прогоне этих публикаций уже нет — их и убрал этот исход.
        # `closes_the_address=False` обязателен: вердикта о материале по
        # ЗАПРОШЕННОМУ адресу мы не выносили и выносить не можем — тела этого
        # адреса мы не видели.
        Outcome.ADDRESS_MOVED: OutcomeRouting(True, False),
        # Группа 4 — извлечь не удалось (сломались мы): повтор
        Outcome.TEXT_NOT_EXTRACTED: OutcomeRouting(False, False),
        Outcome.DATE_NOT_PARSED: OutcomeRouting(False, False),
        Outcome.SOURCE_RULES_FAILED: OutcomeRouting(False, False),
        Outcome.LANGUAGE_UNSUPPORTED: OutcomeRouting(False, False),
        Outcome.UNKNOWN_FAILURE: OutcomeRouting(False, False),
    }
)


def closes_the_task(outcome: Outcome) -> bool:
    """Закрыта ли ЗАДАЧА этим исходом (Р5): `True` — `complete()`, `False` —
    `fail()` с растущей задержкой, пока не исчерпаны попытки.

    Вопрос про очередь, а не про материал: страница, ответившая 503, даёт исход
    нетерминальной группы и в очередь возвращается, а 404 задачу закрывает,
    оставаясь исходом той же третьей группы."""
    return OUTCOME_ROUTING[outcome].closes_the_task


def closes_the_address(outcome: Outcome) -> bool:
    """Разобран ли АДРЕС СТРАНИЦЫ окончательно — то есть создаётся ли по нему
    строка публикации и отвечают ли ворота статей «этот адрес уже разобран».

    Область вопроса названа прямо и она узкая: это вердикт О СТРАНИЦЕ,
    спрашиваемый воротами статей (`Pipeline._is_settled`) и загрузкой страницы
    (`Pipeline._process_fetch_page`). Он НЕ задаётся ни о точке входа
    источника, ни о самом источнике, и граница держится сторожем
    `test_closing_the_address_is_a_verdict_about_a_page_never_about_a_source`.

    ЗАДАЧИ 4 И 7 ПРЕДСКАЗЫВАЛИ ЗДЕСЬ ДРУГОЕ, и предсказание не исполнилось
    намеренно. Ожидалось, что 25-й исход «нового нет» ляжет в группу «материал
    оказался не тем» и ПО ФОРМУЛЕ ГРУППЫ начнёт закрывать адрес, а спасать
    будет только узость этого вопроса. Таблица говорит иначе: строки публикации
    по ответу 304 не создаёт никто, и объявлять адрес разобранным нечем. Обе
    защиты при этом остаются на месте — и узкая область вопроса, и строка
    таблицы: одной было бы мало."""
    return OUTCOME_ROUTING[outcome].closes_the_address
