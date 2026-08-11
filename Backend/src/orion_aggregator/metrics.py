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
    """Доля решений (`decision`) с обобщённым исходом за окно `[since, until)`.

    Знаменатель — ВСЕ решения окна, а не только «неуспешные». Это
    отступление от брифа задачи (бриф требовал делить на число неуспешных
    решений) — решение постановщика, зафиксированное явно: у словаря
    `Outcome` нет однозначного критерия неуспеха. `DISPUTED_TO_ANALYST` —
    успех (спорный материал ушёл аналитику, а не потерян), `TOO_OLD` —
    система сработала правильно, отбросив то, что и должна была отбросить.
    Знаменатель, который два читателя брифа посчитают по-разному, не годится
    в качестве критерия приёмки — поэтому знаменатель здесь один и тот же
    для всех: все решения окна.

    Множество обобщённых исходов берётся из `GENERIC_OUTCOMES`
    (`domain/outcomes.py`), а не зашивается строкой `"unknown_failure"` —
    ровно тот дрейф, на котором предшественник уже спотыкался дважды: сперва
    единственное сообщение об ошибке скрыло четыре состояния, затем список
    исходов и список причисленных к «обобщённым» рассинхронизировались бы,
    если бы второй список жил отдельной строкой прямо в SQL. Порог приёмки —
    ≤ 1% (решение Р6).

    Окно полуоткрытое: `since <= decided_at < until`.

    Возвращает `0.0` для пустого окна.
    """
    generic_case = sa.case((Decision.outcome.in_(GENERIC_OUTCOMES), 1))
    stmt = sa.select(
        sa.func.count().label("total"),
        sa.func.count(generic_case).label("generic"),
    ).where(Decision.decided_at >= since, Decision.decided_at < until)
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
