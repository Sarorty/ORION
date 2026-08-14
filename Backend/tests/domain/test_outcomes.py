import ast
from pathlib import Path
from types import ModuleType

from orion_aggregator import pipeline
from orion_aggregator.domain.outcomes import (
    GENERIC_OUTCOMES,
    OUTCOME_GROUP,
    OUTCOME_ROUTING,
    TERMINAL_DESPITE_GROUP,
    Outcome,
    OutcomeGroup,
    closes_the_address,
    closes_the_task,
    group_of,
)


def test_every_outcome_has_a_group():
    missing = [o for o in Outcome if o not in OUTCOME_GROUP]
    assert missing == []


def test_groups_match_the_plan():
    assert group_of(Outcome.ACCEPTED) is OutcomeGroup.TAKEN
    assert group_of(Outcome.DISPUTED_TO_ANALYST) is OutcomeGroup.TAKEN
    assert group_of(Outcome.NOT_AN_ARTICLE) is OutcomeGroup.NOT_MATERIAL
    assert group_of(Outcome.ROBOTS_DISALLOWED) is OutcomeGroup.FETCH_FAILED
    assert group_of(Outcome.DATE_NOT_PARSED) is OutcomeGroup.EXTRACT_FAILED


def test_external_world_and_our_breakage_are_distinct_groups():
    """Группы 3 и 4 разделены: реакция на них разная (§3 плана)."""
    assert group_of(Outcome.BOT_PROTECTION) is not group_of(Outcome.TEXT_NOT_EXTRACTED)


def test_the_dictionary_has_twenty_six_outcomes():
    """Р8: «нового нет» — там же, где «дубль по адресу», и по той же причине:
    система сработала правильно, материала не появилось.

    ДВАДЦАТЬ ШЕСТОЙ ИСХОД — «адрес переехал», и он в третьей группе, а не во
    второй: редирект в пределах хоста означает, что материала по запрошенному
    адресу мы НЕ ПОЛУЧИЛИ, а не что он оказался не тем. Разбор ПЕРВОГО
    прогона этапа 1, до починок (корпус назван, потому что выгрузок две): 148
    адресов из 4300 принятых на стадии загрузки получили тело чужого адреса и
    были записаны принятыми статьями."""
    assert len(Outcome) == 26
    assert group_of(Outcome.NOT_MODIFIED) is OutcomeGroup.NOT_MATERIAL
    assert group_of(Outcome.ADDRESS_MOVED) is OutcomeGroup.FETCH_FAILED


def test_only_one_generic_outcome_exists():
    """Обобщённый исход ровно один, и он опознаваем — на этом стоит метрика Р6."""
    assert GENERIC_OUTCOMES == frozenset({Outcome.UNKNOWN_FAILURE})


# ---------------------------------------------------------------------------
# Таблица маршрутизации исходов (задача 4 этапа 1, Р5).
# ---------------------------------------------------------------------------


def test_every_outcome_has_a_row_in_the_routing_table():
    """Таблица — в одном месте и полная (Р5): «различие записывается таблицей
    исходов, а не условиями по коду». Список исходов уже дважды дрейфовал
    (последним добавился `response_too_large`, следующим будет «нового нет» из
    задачи 9), и ветвление по коду разошлось бы с ним молча.

    ЧТО ИМЕННО ЛОВИТ ЭТОТ СТОРОЖ: задача 9 заводит 25-й исход, и до тех пор,
    пока его не внесли в `OUTCOME_ROUTING` руками — вместе с ответами на оба
    вопроса, закрывает ли он задачу и закрывает ли адрес, — прогон обязан быть
    красным.

    КАК ИМЕННО ОН ОТКАЗЫВАЕТ — важно знать заранее, потому что до текста этого
    утверждения дело, скорее всего, не дойдёт. Забытый исход роняет ИМПОРТ, а не
    тест: `pipeline._ADDRESS_CLOSING_OUTCOMES` строится на уровне модуля обходом
    всего перечисления, и на пропущенном ключе `closes_the_address` даёт
    `KeyError` раньше, чем pytest доберётся до сборки тестов. Отпечаток —
    `ERROR` на сборке модулей, а не `FAILED` здесь (проверено мутацией: удаление
    строки `Outcome.RESPONSE_TOO_LARGE` из таблицы даёт
    `ERROR tests/domain/test_outcomes.py - KeyError: <Outcome.RESPONSE_TOO_LARGE>`
    и ноль запущенных тестов).

    Это осознанно и это СИЛЬНЕЕ обещанного: приложение с неполной таблицей вовсе
    не поднимается, а не работает с молчаливым умолчанием. Утверждение ниже
    остаётся второй линией — оно называет пропуск ПРЯМО и по имени, если импорт
    когда-нибудь перестанет обходить перечисление целиком (проверено на живой
    мутации: `set(OUTCOME_ROUTING) == set(Outcome)` там `False`, пропущенный
    исход — `response_too_large`).

    ПОЧЕМУ ПРЕЖНЯЯ ФОРМА НЕ ЛОВИЛА НИЧЕГО. Тест стоял как
    `assert [o for o in Outcome if o not in OUTCOME_ROUTING] == []`, а сам
    словарь строился comprehension'ом `{outcome: … for outcome in Outcome}` —
    то есть обе стороны выводились из одного и того же перечисления, и
    утверждение не могло стать ложным ни при каком добавлении исхода. Хуже
    того, «поведение по умолчанию», от которого сторож должен защищать, и было
    этим comprehension: новый исход молча получал маршрут по своей группе.
    Поэтому таблица теперь — литеральный словарь, где каждый исход назван
    поимённо, а тест сверяет её ключи с `set(Outcome)`."""
    assert set(OUTCOME_ROUTING) == set(Outcome)


def test_groups_one_and_two_close_the_task():
    """Р5: «материал взят» и «материал оказался не тем» закрывают ЗАДАЧУ —
    она уходит в `complete()`. Про адрес и тем более про источник здесь не
    сказано ничего: это отдельный вопрос и отдельный столбец таблицы."""
    settled_groups = (OutcomeGroup.TAKEN, OutcomeGroup.NOT_MATERIAL)
    kept_open = [
        outcome
        for outcome in Outcome
        if group_of(outcome) in settled_groups and not closes_the_task(outcome)
    ]
    assert kept_open == []
    # Поимённо — чтобы падение называло исход, а не только группу.
    assert closes_the_task(Outcome.ACCEPTED)
    assert closes_the_task(Outcome.DISPUTED_TO_ANALYST)
    assert closes_the_task(Outcome.DUPLICATE_BY_URL)
    assert closes_the_task(Outcome.TOO_OLD)


def test_groups_three_and_four_send_the_task_back_for_another_try():
    """Р5, вторая половина, и измеренный долг этапа 0: исход ЛЮБОЙ группы
    закрывал задачу через `complete()`, а `fail()` вызывался единственный раз —
    из перехвата исключения, то есть механизм повторов был мёртв."""
    assert not closes_the_task(Outcome.TIMEOUT)
    assert not closes_the_task(Outcome.RATE_LIMITED)
    assert not closes_the_task(Outcome.TEXT_NOT_EXTRACTED)
    # Вся пара групп разом, за вычетом трёх исключений Р5: перечисление тремя
    # исходами выше не поймало бы исход, забытый при добавлении в словарь.
    failing_groups = (OutcomeGroup.FETCH_FAILED, OutcomeGroup.EXTRACT_FAILED)
    closed_anyway = {
        outcome
        for outcome in Outcome
        if group_of(outcome) in failing_groups and closes_the_task(outcome)
    }
    assert closed_anyway == TERMINAL_DESPITE_GROUP


def test_page_not_found_and_robots_disallowed_close_the_task_despite_their_group():
    """Исключение из Р5: повторять их бессмысленно — страница не появится от
    повтора, а запрет не снимется. Пять попыток по 404 — это пять походов к
    чужому хосту за ничем."""
    assert closes_the_task(Outcome.PAGE_NOT_FOUND)
    assert closes_the_task(Outcome.ROBOTS_DISALLOWED)
    assert group_of(Outcome.PAGE_NOT_FOUND) is OutcomeGroup.FETCH_FAILED


def test_closing_the_task_and_closing_the_address_are_two_different_columns():
    """СТОРОЖ на самое опасное упрощение этой задачи. «Задача закрыта» (Р5) и
    «адрес разобран окончательно» (предикат ворот `Pipeline._is_settled`) — не
    одно и то же, и различаются они РОВНО НА ЧЕТЫРЁХ ИСХОДАХ, перечисленных в
    утверждении ниже поимённо. Две пары этого расхождения появились уже после
    первой редакции — «нового нет» и «адрес переехал», — и оба раза его
    приходилось вписывать руками; счётчик в этом заголовке дважды отставал от
    утверждения, стоящего десятью строками ниже.

    Цена слияния измерена этапом 0 и записана в докстринге `_is_settled`: как
    только на полке появляется строка публикации с нетерминальным исходом,
    ворота отвечают «дубль», а `upsert` со своим `DO NOTHING` переписать её уже
    не может — адрес закрыт навсегда и молча. Именно это стоило потерянных
    статей в сверке 3.1.

    ЧЕТВЁРТАЯ СТРОКА РАСХОЖДЕНИЯ — «адрес переехал» (разбор приёмочного прогона
    этапа 1). Она вписана сюда руками и обязана быть здесь по обеим колонкам
    сразу: задачу исход закрывает (повтор даст тот же самый редирект), а
    адрес — НЕТ, потому что тела
    запрошенного адреса мы не видели вовсе и вердикта о нём не выносили.
    Оставленный `closes_the_address=True` положил бы на полку тело ЧУЖОГО
    адреса — ровно то, что случилось с 96 адресами Cato Networks, получившими
    одну и ту же сумму sha256.

    ТРЕТЬЯ СТРОКА РАСХОЖДЕНИЯ ПОЯВИЛАСЬ В ЗАДАЧЕ 9, и её пришлось вписать сюда
    руками. Задачи 4 и 7 предсказывали обратное — что «нового нет» ляжет в
    группу «материал оказался не тем» и ПО ФОРМУЛЕ ГРУППЫ закроет адрес, а
    спасать будет только то, что на точке входа этот вопрос не задаётся. Предсказание
    не исполнилось, и намеренно: `closes_the_address` означает «по адресу
    создаётся строка публикации», а по «нового нет» её не создаёт никто —
    ответ 304 не несёт ни тела, ни вердикта о материале. Оставленный `True`,
    он был бы не безобидной неточностью таблицы, а взведённым капканом: пусти
    условные запросы на страницы (этап 10 и дальше) — и `_process_fetch_page`
    положил бы на полку публикацию с пустым `content_sha256`, которую `upsert`
    со своим `DO NOTHING` переписать не может. Ровно поэтому ветки «исключить
    not_modified из создания публикации» в конвейере НЕТ: правильный ответ уже
    стоит в таблице."""
    only_task = {o for o in Outcome if closes_the_task(o) and not closes_the_address(o)}
    assert only_task == {
        Outcome.PAGE_NOT_FOUND,
        Outcome.ROBOTS_DISALLOWED,
        Outcome.NOT_MODIFIED,
        Outcome.ADDRESS_MOVED,
    }
    assert not any(closes_the_address(o) and not closes_the_task(o) for o in Outcome)
    # `TERMINAL_DESPITE_GROUP` — ИМЯ для ТРОЙКИ ИСХОДОВ ТРЕТЬЕЙ ГРУППЫ, а не для
    # всего расхождения столбцов: «нового нет» лежит в группе 2, где задачу
    # закрывают все, и «терминальным вопреки группе» он не является ни в каком
    # смысле. Таблица сверяется с этим именем, а не выводится из него (см.
    # `domain/outcomes.py`), поэтому здесь именно ВКЛЮЧЕНИЕ, а не равенство:
    # равенство пришлось бы поддерживать, испортив смысл самого имени.
    assert TERMINAL_DESPITE_GROUP < only_task
    assert TERMINAL_DESPITE_GROUP == {
        o for o in only_task if group_of(o) is OutcomeGroup.FETCH_FAILED
    }


def _functions_naming(module: ModuleType, *names: str) -> set[str]:
    """Имена функций модуля, в теле которых упомянуто хоть одно из `names`.

    Разбор синтаксического дерева, а не поиск подстроки: подстрока нашлась бы
    и в докстринге, где имя `closes_the_address` как раз обязано упоминаться —
    вся эта задача про то, где его звать можно, а где нельзя.
    """
    source = Path(str(module.__file__)).read_text(encoding="utf-8")
    tree = ast.parse(source)
    found: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        for inner in ast.walk(node):
            if isinstance(inner, ast.Name) and inner.id in names:
                found.add(node.name)
    return found


def test_closing_the_address_is_a_verdict_about_a_page_never_about_a_source():
    """`closes_the_address` спрашивается ТОЛЬКО на пути загрузки страницы.
    Исход «нового нет» (25-й, задача 9) ляжет в группу «материал оказался не
    тем» — там же, где «дубль по адресу», — и по формуле начнёт закрывать
    адрес. На точке входа это означало бы источник, обойдённый ровно один раз
    в жизни. Сторож держит границу со стороны таблицы; парный сторож на
    конвейере — в `test_outcome_routing.py`."""
    askers = _functions_naming(pipeline, "closes_the_address", "_ADDRESS_CLOSING_OUTCOMES")
    assert askers == {"_process_fetch_page", "_is_settled"}, (
        "вердикт об АДРЕСЕ спрашивается не там, где ему место: он про страницу, "
        f"а не про точку входа и не про источник — {sorted(askers)}"
    )
    assert "_process_collect_list" not in askers
