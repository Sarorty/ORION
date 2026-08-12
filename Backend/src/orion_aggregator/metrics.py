"""Приёмочные метрики конвейера (Task 10 brief, §Context).

Это метрики ПРИЁМКИ, а не отчётности: этап не считается сделанным, пока
порог не выполнен на размеченной выборке. Каждая функция — один SQL-агрегат
над `session`, а не построчная загрузка в Python: на объёмах, для которых
эти метрики вообще имеют смысл, разница — между одним запросом к БД и тысячами
объектов ORM, которые никому не нужны поштучно.

Два порога отвечают на измеренные поломки предшественника:

1. «Повторных скачиваний одной страницы ≤ 1,05» (`refetch_ratio`).
   Предшественник скачивал одну страницу до трёх раз, потому что неудача
   никогда не запоминалась, а проверка на дубликат стояла последним шагом
   конвейера — уже после того, как был запущен браузер.
2. «Доля обобщённых исходов ≤ 1%» (`generic_outcome_share`). В плане этот
   пункт звучал как «доля решений с записанной причиной — 100%», но это
   инвариант схемы (`Decision.reason` — NOT NULL), а не метрика: он
   выполняется по построению и ничего не измеряет. Заменён на долю
   обобщённых исходов — это в миниатюре главная поломка предшественника:
   единственное сообщение «не удалось определить дату» встретилось 3165 раз
   и скрывало под собой четыре разных состояния, среди которых не было ни
   одной настоящей ошибки разбора даты.

Все три функции принимают `session` позиционно и `since`/`until` — только по
ключу. Окно ВСЮДУ полуоткрытое: `since <= t < until` — согласовано с
границами помесячных партиций `decision` (`models/decision.py`), так что два
соседних окна никогда не считают одну и ту же строку дважды.
"""

from __future__ import annotations

import datetime as dt

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.outcomes import GENERIC_OUTCOMES, Outcome, OutcomeGroup
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch


async def refetch_ratio(session: AsyncSession, *, since: dt.datetime, until: dt.datetime) -> float:
    """Загрузок на один уникальный нормализованный адрес за окно `[since, until)`.

    Считается по таблице `fetch` (слой загрузок, а не решений): числитель —
    все строки `fetch`, попавшие в окно по `fetched_at`, знаменатель — число
    различных `url_normalized` среди них. Порог приёмки — ≤ 1,05 (Task 10
    brief, §Context): у предшественника одна и та же страница могла быть
    скачана до трёх раз, потому что провал загрузки нигде не запоминался.

    Окно полуоткрытое: `since <= fetched_at < until`.

    Возвращает `0.0` для пустого окна (ни одной загрузки), а не
    `ZeroDivisionError` и не `None` — пустое окно (тихий час) само по себе
    законный результат запроса, и метрика не должна на нём падать.
    """
    stmt = sa.select(
        sa.func.count().label("total"),
        sa.func.count(sa.distinct(Fetch.url_normalized)).label("distinct_urls"),
    ).where(Fetch.fetched_at >= since, Fetch.fetched_at < until)
    row = (await session.execute(stmt)).one()
    total = int(row.total)
    distinct_urls = int(row.distinct_urls)
    if distinct_urls == 0:
        return 0.0
    return total / distinct_urls


async def generic_outcome_share(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime
) -> float:
    """Доля обобщённых исходов среди решений (`decision`) групп
    `FETCH_FAILED` и `EXTRACT_FAILED` («взять не удалось» и «извлечь не
    удалось») за окно `[since, until)`.

    Знаменатель — не все решения окна и не «неуспешные решения» в
    неформальном смысле, который предлагали более ранние формулировки этой
    метрики. У словаря `Outcome` нет однозначного критерия неуспеха:
    `DISPUTED_TO_ANALYST` (группа `TAKEN`) — успех, спорный материал ушёл
    аналитику, а не потерян; `TOO_OLD` (группа `NOT_MATERIAL`) — система
    сработала правильно, отбросив то, что и должна была отбросить. Это
    возражение верно и им нельзя пренебречь — но вывод «значит, знаменатель —
    все решения окна» был неверным: на «всех решениях» порог тем мягче, чем
    больше среди них успешных, и одно и то же число неопознанных исходов
    проходит или не проходит приёмку в зависимости от того, насколько удачным
    было окно. Критерий приёмки, который двое посчитают по-разному, не
    годится в качестве критерия приёмки.

    Группы `FETCH_FAILED` и `EXTRACT_FAILED` — единственные, где само
    называние состояния и составляет всю задачу узла конвейера: «взять не
    удалось» и «извлечь не удалось» не описывают материал, а фиксируют
    собственный провал системы в определении происходящего. Обобщённый
    исход (`GENERIC_OUTCOMES`) в этих группах — это провал именно в
    назывании, а не альтернативный, но легитимный результат работы (как
    `TOO_OLD` или `DISPUTED_TO_ANALYST`). Отсюда знаменатель — решения
    именно этих двух групп (решение Р6, зафиксировано ответом 4 к сверке
    этапа 0 и §6 плана построения). Порог приёмки — ≤ 1%.

    Группы берутся из `domain.outcomes.OutcomeGroup`, а не зашиваются
    строками прямо в фильтр: список исходов в этом проекте уже дважды
    дрейфовал независимо от кода, который его использовал (см. историю
    `journal.py` и `outcome_breakdown` ниже), и зашитая здесь строка стала бы
    третьим таким дрейфом. `outcome_group` денормализована в строке решения
    (`journal.DecisionJournal.record`, через `group_of`), поэтому фильтр по
    группе не требует JOIN. Множество обобщённых исходов по-прежнему берётся
    из `GENERIC_OUTCOMES` (`domain/outcomes.py`), а не зашивается строкой
    `"unknown_failure"` — по той же причине.

    Решения стадии `QUEUE` не считаются НИ В ЧИСЛИТЕЛЕ, НИ В ЗНАМЕНАТЕЛЕ, и
    фильтр здесь один на оба конца дроби. Стадия `queue` описывает не исход
    очередной попытки, а СУДЬБУ ЗАДАЧИ (`Pipeline._record_task_death`), и по
    построению повторяет исход уже посчитанной попытки: последний известный
    исход умершей задачи — тот самый, с которым её последняя попытка уже
    записана стадией загрузки. Посчитанные здесь, эти строки удвоили бы одну и
    ту же неудачу сразу в двух концах дроби, а порог метрики — 1%, запаса на
    двойной счёт у него нет.

    ЧЕСТНАЯ ОГОВОРКА про второй путь смерти (сторож аренды, задача 5). У него
    записи о попытке нет вовсе — задача умерла, ни разу не сообщив об исходе, —
    и обобщённый исход в его записи не дубль, а единственное свидетельство. Этот
    фильтр его тоже не считает: стадия у обеих смертей одна (`queue`), и
    различать их здесь нечем, кроме как заглядывая в `details`, то есть считая
    метрику по JSONB-полю. Выбор сделан в сторону НЕДОсчёта: лишняя строка в
    метрике с порогом 1% стоит ложной приёмки, а зависший обработчик остаётся
    виден по «попыткам на страницу» и по `task.status`.

    Окно полуоткрытое: `since <= decided_at < until`.

    Возвращает `0.0`, если в окне нет ни одного решения групп `FETCH_FAILED`/
    `EXTRACT_FAILED` — как и в `refetch_ratio`, пустой знаменатель это
    законный результат запроса, а не исключение и не `None`.
    """
    generic_case = sa.case((Decision.outcome.in_(GENERIC_OUTCOMES), 1))
    stmt = sa.select(
        sa.func.count().label("total"),
        sa.func.count(generic_case).label("generic"),
    ).where(
        Decision.decided_at >= since,
        Decision.decided_at < until,
        Decision.outcome_group.in_((OutcomeGroup.FETCH_FAILED, OutcomeGroup.EXTRACT_FAILED)),
        Decision.stage != PipelineStage.QUEUE,
    )
    row = (await session.execute(stmt)).one()
    total = int(row.total)
    generic = int(row.generic)
    if total == 0:
        return 0.0
    return generic / total


async def outcome_breakdown(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime
) -> dict[OutcomeGroup, dict[Outcome, int]]:
    """Разбивка решений (`decision`) по группе и типу исхода за окно `[since, until)`.

    Один запрос `GROUP BY outcome_group, outcome` — группировка идёт по
    денормализованной колонке `outcome_group` (`models/decision.py`,
    решение 5 задачи 7), поэтому запрос обходится без JOIN и без повторения
    `domain.outcomes._GROUPS` в SQL.

    Окно полуоткрытое: `since <= decided_at < until`.

    Группы, для которых в окне нет ни одной строки, ОТСУТСТВУЮТ в
    возвращаемом словаре — а не присутствуют в нём с пустым вложенным
    словарём. Вызывающий код обязан проверять наличие группы (`in` /
    `.get(...)`), а не индексировать по ней вслепую.
    """
    stmt = (
        sa.select(Decision.outcome_group, Decision.outcome, sa.func.count().label("n"))
        .where(Decision.decided_at >= since, Decision.decided_at < until)
        .group_by(Decision.outcome_group, Decision.outcome)
    )
    result = await session.execute(stmt)
    breakdown: dict[OutcomeGroup, dict[Outcome, int]] = {}
    for outcome_group, outcome, n in result.all():
        breakdown.setdefault(OutcomeGroup(outcome_group), {})[Outcome(outcome)] = int(n)
    return breakdown
