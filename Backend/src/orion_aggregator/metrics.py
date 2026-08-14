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
import uuid
from dataclasses import dataclass

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.outcomes import GENERIC_OUTCOMES, Outcome, OutcomeGroup
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.reachable_subset import ReachableSubset, ReachableSubsetMember
from orion_aggregator.models.source import Source
from orion_aggregator.models.source_observation import SourceObservation


async def refetch_ratio(session: AsyncSession, *, since: dt.datetime, until: dt.datetime) -> float:
    """Загрузок СТРАНИЦ на один уникальный нормализованный адрес за окно
    `[since, until)`.

    Считается по таблице `fetch` (слой загрузок, а не решений): числитель —
    строки `fetch` СТАДИИ FETCH, попавшие в окно по `fetched_at`, знаменатель —
    число различных `url_normalized` среди них.

    ОПРОСЫ ТОЧКИ ВХОДА ИСКЛЮЧЕНЫ ПО СТАДИИ, и это починка, а не сужение.
    Обе точки записи слоя загрузок зовут один `pipeline._fetch_row`, поэтому до
    появления колонки `stage` источник, обойдённый 24 раза за сутки, давал +24
    в числитель и +1 в знаменатель: метрика показывала 24 повторных скачивания
    там, где ни одна СТРАНИЦА не скачивалась дважды. Листинг скачивается по
    расписанию столько раз, сколько назначено расписанием, — это не повтор.

    ПОРОГ 1,05 НА ЭТАПЕ 1 НЕ ПРЕДЪЯВЛЯЕТСЯ. Повторы задачи ожили в задаче 4, и
    постоянно недоступная страница даёт до пяти строк на один адрес; порог
    недостижим до отрицательного кэша этапа 3. Значение печатается честным, а в
    ответе API рядом с ним стоят `enforced: false` и `enforced_from_stage: 3` —
    чтобы красную строку в отчёте о приёмке не приходилось объяснять устно и
    чтобы её нельзя было предъявить как невзятый порог.

    Окно полуоткрытое: `since <= fetched_at < until`.

    Возвращает `0.0` для пустого окна (ни одной загрузки страниц), а не
    `ZeroDivisionError` и не `None` — пустое окно (тихий час) само по себе
    законный результат запроса, и метрика не должна на нём падать.
    """
    stmt = sa.select(
        sa.func.count().label("total"),
        sa.func.count(sa.distinct(Fetch.url_normalized)).label("distinct_urls"),
    ).where(
        Fetch.fetched_at >= since,
        Fetch.fetched_at < until,
        Fetch.stage == PipelineStage.FETCH,
    )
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

    ФИЛЬТРА ПО СТАДИИ ЗДЕСЬ НЕТ, И ЭТО РЕШЕНИЕ, А НЕ УПУЩЕНИЕ. Записи стадии
    `QUEUE` — смерть задачи по исчерпании попыток
    (`pipeline.record_task_death`, оба её пути) — считаются наравне со всеми
    остальными. Запись о смерти есть решение о материале и судится той же
    меркой: метрика спрашивает ровно одно — назвала ли система, что произошло.
    Спрятать от неё именно ту стадию, где записывается честное «не знаем»,
    значит ослепить её на том единственном случае, ради которого она заведена.

    Опасение двойного счёта, из-за которого стадия `QUEUE` вообще появилась,
    относится к ДРУГОЙ метрике — «попыток на страницу» (Р9), считаемой по
    решениям стадии загрузки, — и снимается самим НАЛИЧИЕМ отдельной стадии, а
    не сокрытием этой стадии от всех метрик разом: та метрика фильтрует по
    `fetch`, и запись стадии `queue` в неё не попадает.

    Арифметика здесь честна в обе стороны, и различать два пути смерти не
    требуется — ни третьей стадией, ни разбором `details`:

    * задача, пять раз получившая НАЗВАННЫЙ исход, добавляет в знаменатель одну
      строку с тем же названным исходом и долю не поднимает;
    * задача, пять раз упавшая неназванным исключением, добавляет по единице и в
      числитель, и в знаменатель — и это правда: мы шесть раз не смогли назвать,
      что произошло;
    * задача, умершая по истечении аренды, не сообщив об исходе ни разу,
      приходит с обобщённым исходом и поднимает долю — тоже правда: зависший
      обработчик ровно тот случай, ради которого метрика заведена.

    Окно полуоткрытое: `since <= decided_at < until`.

    Возвращает `0.0`, если в окне нет ни одного решения групп `FETCH_FAILED`/
    `EXTRACT_FAILED` — как и в `refetch_ratio`, пустой знаменатель это
    законный результат запроса, а не исключение и не `None`.
    """
    return (await generic_outcome_counts(session, since=since, until=until)).share


@dataclass(frozen=True, slots=True)
class GenericOutcomeCounts:
    """Доля обобщённых исходов ВМЕСТЕ со своими счётчиками.

    Существует потому, что доля без счётчиков непроверяема снаружи: 1.0 на одном
    решении и 1.0 на восьмистах — разные факты, а по одному отношению их не
    различить. Второе следствие практическое: потребителю, которому нужны и
    доля, и счётчики (эндпоинт разбивки по источникам), иначе пришлось бы
    спрашивать базу ДВАЖДЫ об одном и том же окне — один раз за отношением,
    второй за числами, из которых оно и получено.
    """

    generic: int
    total: int
    share: float


async def generic_outcome_counts(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime
) -> GenericOutcomeCounts:
    """Числитель, знаменатель и доля обобщённых исходов за окно
    `[since, until)` — ОДНИМ запросом.

    Разбор смысла величины — в докстринге `generic_outcome_share` выше; она же
    и есть тонкая обёртка над этой функцией, оставленная потому, что метрика
    объявлена в интерфейсах задачи 10 отдающей одно число.
    """
    generic_case = sa.case((Decision.outcome.in_(GENERIC_OUTCOMES), 1))
    stmt = sa.select(
        sa.func.count().label("total"),
        sa.func.count(generic_case).label("generic"),
    ).where(*_failed_group_window(since, until))
    row = (await session.execute(stmt)).one()
    total = int(row.total)
    generic = int(row.generic)
    return GenericOutcomeCounts(
        generic=generic, total=total, share=generic / total if total else 0.0
    )


async def outcome_breakdown(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime
) -> dict[OutcomeGroup, dict[Outcome, int]]:
    """Разбивка решений (`decision`) по группе и типу исхода за окно `[since, until)`.

    Один запрос `GROUP BY outcome_group, outcome` — группировка идёт по
    денормализованной колонке `outcome_group` (`models/decision.py`,
    решение 5 задачи 7), поэтому запрос обходится без JOIN и без повторения
    `domain.outcomes._GROUPS` в SQL.

    Фильтра по стадии здесь НЕТ, и разбивка включает строки стадии `QUEUE`
    (смерть задачи по исчерпании попыток) наравне со всеми остальными — сказано
    прямо, чтобы это не наследовалось молча. Согласовано с
    `generic_outcome_share` выше: запись о смерти есть решение о материале, и
    судится оно той же меркой. Читателю приёмки это видно как лишняя единица в
    том исходе, с которым задача умерла; при разборе по стадиям (задача 11)
    фильтр вводится ТАМ, где он нужен, а не прячется здесь для всех сразу.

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


class UnknownSubsetError(LookupError):
    """Метки достижимого подмножества с таким именем в базе нет.

    Отказ, а не пустой результат: опечатка в запросе не должна выглядеть как
    факт о системе. Пустая выдача читалась бы как «ничего не скачали», то есть
    как измеренный провал там, где измерения не было вовсе.
    """


@dataclass(frozen=True, slots=True)
class SubsetCoverage:
    """ТРЕТЬЕ ЧИСЛО приёмочной метрики: сколько источников подмножества не дали
    в окне ни одного решения стадии загрузки — и почему.

    ЗАЧЕМ ОНО СУЩЕСТВУЕТ. `download_success_rate` фильтрует по стадии загрузки,
    поэтому адреса, не дошедшие до загрузки, в знаменатель не попадают вовсе —
    и метрика ОТ ПАДЕНИЯ ХОСТА УЛУЧШАЕТСЯ. Измерено A/B на страничной задаче:
    при живом `robots.txt` и лежащей странице — 5 решений стадии загрузки; при
    лежащем целиком хосте — 0, потому что решение уходит на стадию ворот. Пять
    единиц знаменателя превращаются в ноль, и по двум опубликованным числам
    этого не видно. Это ровно тот класс, который план называет главной
    опасностью: «метрика улучшается тем, что мы потеряли материал».

    ЧЕТЫРЕ ПРИЧИНЫ, А НЕ ТРИ, и четвёртая названа явно. Три первые заданы
    требованием («запрещены правилом», «недоступны», «не обходились»);
    четвёртая — источник, который обойдён, доступен, ничего не запрещал и
    просто не дал новых адресов (пустая лента, ответ «нового нет», всё уже
    разобрано). Подшить её к любой из трёх значило бы соврать в обе стороны:
    к «недоступным» — объявить потерей то, что потерей не является, к
    «запрещённым правилом» — приписать источнику запрет, которого он не
    объявлял. Обе подмены выглядят безобидно, поэтому названы поимённо.

    ЧИСЛА СХОДЯТСЯ ПРЯМО ЗДЕСЬ: `sources_settled + sources_silent ==
    subset_size`, а четыре причины в сумме дают `sources_silent`. Два
    опубликованных числа, которые не сходятся, — ровно тот дефект, что стоил
    этапу 0 переписывания критерия приёмки.
    """

    subset_size: int
    """Достижимых членов снимка — тот же состав, по которому считается
    знаменатель."""
    sources_settled: int
    """Дали в окне хотя бы одно решение стадии загрузки."""
    sources_silent: int
    """Не дали ни одного. Именно эти и исчезают из знаменателя молча."""
    robots_forbidden: int
    """Запрещены ПРАВИЛОМ: `robots.txt` прочитан, и в нём стоит запрет —
    законное исключение, наша вежливость, а не потеря."""
    unreachable: int
    """Недоступны: хост не ответил — сам либо своим `robots.txt` (5xx или
    сетевой отказ, по RFC 9309 §2.3.1.4 это полный запрет). ПОТЕРЯННЫЙ
    МАТЕРИАЛ, от потери которого доля растёт."""
    not_crawled: int
    """Не обходились в окне ни разу: наблюдений нет. Тоже дыра в покрытии, но
    другая — не источник отказал, а мы к нему не пришли."""
    crawled_without_pages: int
    """Обойдены и доступны, новых адресов не дали. См. «четыре причины» выше."""


@dataclass(frozen=True, slots=True)
class DownloadSuccessRate:
    """Доля успешных скачиваний (Р9, редакция 12.08.2026) вместе со своими
    счётчиками, второй величиной и покрытием подмножества."""

    pages_taken: int
    pages_settled: int
    value: float | None
    """`None` при пустом знаменателе — и это решение, а не отсутствие данных о
    решении. У метрики «чем больше, тем лучше» `1.0` на пустом окне это
    молчаливая приёмка непроведённого прогона, а `0.0` — вердикт по данным там,
    где данных нет. Обе цифры лгут; счётчики отдаются рядом со значением
    ВСЕГДА, чтобы читатель видел, из чего оно (не) посчитано."""
    attempts: int
    attempts_per_page: float | None
    """Вторая величина Р9, БЕЗ ПОРОГА: на этапе 1 назначить его не на чем, а
    назначенный наугад хуже отсутствующего. Считается по ТОМУ ЖЕ знаменателю,
    что и первая, поэтому `value / attempts_per_page` даёт ровно ту долю,
    которую дал бы отменённый счёт по попыткам, — третьего, ни с чем не
    сходящегося числа не возникает."""
    subset_label: str
    subset_size: int
    coverage: SubsetCoverage


@dataclass(frozen=True, slots=True)
class SourceDownloadRate:
    """Строка разбивки доли успешных скачиваний по источникам."""

    source_id: uuid.UUID
    source_name: str
    pages_taken: int
    pages_settled: int
    value: float
    attempts: int
    share_of_denominator: float


@dataclass(frozen=True, slots=True)
class SourceGenericShare:
    """Строка разбивки доли обобщённых исходов по источникам.

    `source_id`/`source_name` допускают `None`: решения без источника не
    выбрасываются, а собираются в одну строку — выброшенные сломали бы
    сходимость разбивки с общей метрикой.
    """

    source_id: uuid.UUID | None
    source_name: str | None
    generic: int
    total: int
    share: float


_FAILED_GROUPS = (OutcomeGroup.FETCH_FAILED, OutcomeGroup.EXTRACT_FAILED)
"""Знаменатель доли обобщённых исходов — ОДИН на общую цифру и на разбивку.
Две копии этого фильтра разъехались бы правкой одной из них, и разъехались бы
между двумя числами, которые обязаны сходиться (см. `_failed_group_window`)."""


def _failed_group_window(since: dt.datetime, until: dt.datetime) -> list[sa.ColumnElement[bool]]:
    """Условия окна и групп для доли обобщённых исходов. Вынесено в общий
    хелпер, чтобы разбивка и общая цифра не разъехались правкой одной из них."""
    return [
        Decision.decided_at >= since,
        Decision.decided_at < until,
        Decision.outcome_group.in_(_FAILED_GROUPS),
    ]


async def generic_outcome_share_by_source(
    session: AsyncSession,
    *,
    since: dt.datetime,
    until: dt.datetime,
    limit: int | None = None,
) -> list[SourceGenericShare]:
    """Доля обобщённых исходов В РАЗБИВКЕ ПО ИСТОЧНИКАМ за окно `[since, until)`.

    Общая цифра после правок сверки этапа 0 растёт по построению, и один
    систематически кривой источник держит её зажжённой: по общей цифре не
    понять, порог не взят из-за загрузчика или из-за одного сайта.

    ТРИ СВОЙСТВА, И КАЖДОЕ — РЕШЕНИЕ:

    * возвращаются СЧЁТЧИКИ, а не только доля: доля 1.0 на одном наблюдении и
      доля 1.0 на восьмистах — разные факты;
    * решения БЕЗ ИСТОЧНИКА не отбрасываются, а собираются в строку с
      `source_id=None`: сумма разбивки обязана сходиться с общей метрикой прямо
      в ответе, а два опубликованных числа, которые не сходятся, это ровно тот
      дефект, что стоил этапу 0 переписывания критерия приёмки;
    * малые знаменатели НЕ отсекаются: источник с одним решением остаётся в
      выдаче со своим `total=1`. Порог отсечения по объёму — это скрытие, а
      разбивка заводилась ради видимости.

    Порядок — по абсолютному ВКЛАДУ (`generic DESC`, затем `total DESC`, затем
    `source_id`), а не по доле: сортировка по доле поднимает наверх источник с
    одним обобщённым исходом из одного и прячет тот, что даёт восемь из десяти.
    `limit` отрезает хвост уже упорядоченной выдачи.

    Окно полуоткрытое: `since <= decided_at < until`.
    """
    generic_case = sa.case((Decision.outcome.in_(GENERIC_OUTCOMES), 1))
    generic_count = sa.func.count(generic_case).label("generic")
    total_count = sa.func.count().label("total")
    stmt = (
        sa.select(Decision.source_id, Source.name, generic_count, total_count)
        .select_from(Decision)
        .outerjoin(Source, Source.id == Decision.source_id)
        .where(*_failed_group_window(since, until))
        .group_by(Decision.source_id, Source.name)
        .order_by(sa.desc(generic_count), sa.desc(total_count), Decision.source_id)
    )
    if limit is not None:
        stmt = stmt.limit(limit)
    rows = (await session.execute(stmt)).all()
    return [
        SourceGenericShare(
            source_id=row.source_id,
            source_name=row.name,
            generic=int(row.generic),
            total=int(row.total),
            share=int(row.generic) / int(row.total),
        )
        for row in rows
    ]


def _subset_members(label: str) -> sa.Select[tuple[uuid.UUID]]:
    """Достижимые члены снимка с названной меткой — подзапрос, общий для
    знаменателя и для покрытия. Одно выражение на оба: посчитанные по разным
    составам, эти два числа говорили бы о разных множествах источников."""
    return (
        sa.select(ReachableSubsetMember.source_id)
        .join(ReachableSubset, ReachableSubset.id == ReachableSubsetMember.subset_id)
        .where(ReachableSubset.label == label, ReachableSubsetMember.reachable)
    )


async def _require_subset(session: AsyncSession, label: str) -> None:
    """`UnknownSubsetError`, если снимка с такой меткой нет.

    Существование метки проверяется ОТДЕЛЬНЫМ запросом, а не выводится из
    пустого знаменателя: снимок из нуля достижимых источников и опечатка в
    метке — разные состояния, и метрика обязана различать их отказом, а не
    одинаковым нулём. Зовут её обе величины, включая разбивку: пустой список
    источников читался бы как «никто ничего не дал».
    """
    exists = (
        await session.execute(sa.select(ReachableSubset.id).where(ReachableSubset.label == label))
    ).scalar_one_or_none()
    if exists is None:
        raise UnknownSubsetError(f"достижимого подмножества с меткой {label!r} в базе нет")


async def _subset_size(session: AsyncSession, label: str) -> int:
    """Число ДОСТИЖИМЫХ членов снимка — тот же состав, по которому считается
    знаменатель. Отвергнутые в него не входят: они лежат в снимке ради ответа
    на вопрос «почему источника нет в знаменателе», а не ради знаменателя."""
    await _require_subset(session, label)
    size = (
        await session.execute(
            sa.select(sa.func.count()).select_from(_subset_members(label).subquery())
        )
    ).scalar_one()
    return int(size)


def _last_fetch_decisions(label: str, since: dt.datetime, until: dt.datetime) -> sa.Subquery:
    """Решения стадии загрузки, ограниченные снимком подмножества, с номером
    по убыванию давности внутри пары «источник и адрес» и числом попыток пары.

    Четыре вещи здесь несущие, и каждая — ответ на конкретную поломку:

    * **`ORDER BY decided_at DESC, id DESC`, вторым ключом именно `id`.**
      `decided_at` приходит из `now()`, а `now()` в PostgreSQL —
      `transaction_timestamp()`, фиксированный на всю транзакцию: две строки,
      записанные одной транзакцией, получают побайтно одну и ту же метку. Без
      второго ключа «последнее» решение на такой паре не определено, и два
      независимых подсчёта дают разные числа на одних и тех же данных — ровно
      то, что Р9 запрещает своей последней фразой. `id` — bigserial, монотонен
      и уникален, поэтому порядок становится полным, а не «почти полным».

      ЧЕГО ЭТОТ КЛЮЧ НЕ ДЕЛАЕТ, названо здесь потому, что раньше здесь стояло
      именно оно: он **не** разводит запись об исчерпании попыток с последней
      неудачей. Та пара действительно делит метку (замер по корпусу приёмочного
      прогона: 140 записей о смерти из 143 совпадают меткой с решением стадии
      загрузки по тому же адресу), но в этот подзапрос она не попадает вовсе —
      смерть пишется стадией `QUEUE`, а фильтр ниже берёт только `FETCH`. На
      корпусе прогона пар стадии `FETCH` с одинаковой меткой ноль, и счёт с
      обратным вторым ключом даёт то же самое число. То есть ключ сегодня
      сторожит СЛУЧАЙ, КОТОРОГО В ДАННЫХ НЕТ, и держится он не на замере, а на
      свойстве транзакции: как только стадия загрузки запишет два решения одной
      транзакцией, метрика без него станет неопределённой молча.
    * **`PARTITION BY source_id, url_normalized`** — единица наблюдения из Р9:
      ПАРА, а не адрес. Один адрес, пришедший из лент двух источников, — это
      две единицы, и разбивка по источникам поэтому сходится с общей величиной
      по сложению.
    * **`url_normalized IS NOT NULL`** — решение без адреса не образует пары;
      вместе с соединением по `source_id` это же отсекает решения без
      источника, о которых Р9 молчит: отнести их к подмножеству нельзя ни
      включением, ни исключением.
    * **число попыток окном по той же паре** — вторая величина считается по
      ТОМУ ЖЕ знаменателю, что и первая.
    """
    partition = (Decision.source_id, Decision.url_normalized)
    return (
        sa.select(
            Decision.source_id.label("source_id"),
            Decision.outcome_group.label("outcome_group"),
            sa.func.row_number()
            .over(
                partition_by=partition,
                order_by=(Decision.decided_at.desc(), Decision.id.desc()),
            )
            .label("rn"),
            sa.func.count().over(partition_by=partition).label("attempts"),
        )
        .where(
            Decision.stage == PipelineStage.FETCH,
            Decision.decided_at >= since,
            Decision.decided_at < until,
            Decision.url_normalized.is_not(None),
            Decision.source_id.in_(_subset_members(label)),
        )
        .subquery()
    )


async def _subset_coverage(
    session: AsyncSession, *, label: str, since: dt.datetime, until: dt.datetime, subset_size: int
) -> SubsetCoverage:
    """Покрытие подмножества — КЛЮЧОМ, а не эвристикой по окну времени.

    МОДЕЛЬ СЧЁТА НАЗВАНА ЦЕЛИКОМ, иначе число непроверяемо. Источник
    подмножества, не давший в окне ни одного решения стадии загрузки, относится
    к причине по ПОСЛЕДНЕМУ СВОЕМУ НАБЛЮДЕНИЮ в окне — тем же полным порядком
    (`observed_at DESC, id DESC`), что и «последнее решение» в самой метрике, и
    по той же причине: `observed_at` получает умолчание `now()`, неподвижное
    внутри транзакции. Источник, полдня лежавший и к вечеру поднявшийся,
    числится поднявшимся, а не недоступным.

    Ветвление читает ТИПИЗИРОВАННЫЕ колонки и ничего не разбирает из `details`:

    1. наблюдений в окне нет вовсе -> «не обходились»;
    2. исход `robots_disallowed`, вид недоступности пуст -> запрет ПРАВИЛОМ;
    3. исход `robots_disallowed`, вид недоступности назван -> `robots.txt`
       недостижим, то есть хост не ответил (RFC 9309 §2.3.1.4);
    4. любой другой исход группы «взять не удалось» -> хост не ответил;
    5. остальное -> обойдён, адресов не дал.

    Порядок ветвей существен, и существен ДВАЖДЫ. `robots_disallowed` сам лежит
    в группе «взять не удалось», поэтому обе его ветви обязаны стоять ДО пункта
    4. И пункт 4 обязан стоять ДО пункта 5: источник, чьи страницы когда-то
    отвергались воротами, а сегодня хост лёг, — это потерянный материал,
    который обязан попасть в «недоступен» и потребовать разбирательства, а не
    спрятаться под «законное исключение». Сторож — `tests/test_metrics.py::
    test_a_source_that_fell_after_its_pages_were_refused_is_unreachable_not_forbidden`.

    ОБЛАСТЬ ЭТОЙ ФУНКЦИИ У́ЖЕ, ЧЕМ КАЖЕТСЯ, и это сказано затем, чтобы ошибки в
    ней не переоценивались и не недооценивались. Классифицируются ТОЛЬКО
    МОЛЧАВШИЕ источники — те, у кого в окне нет ни одного решения стадии
    загрузки (`members.c.source_id.not_in(settled_sources)`). Знаменатель
    приёмочной метрики отсюда не берётся вовсе; всё, что здесь может поехать, —
    РАЗБИВКА ПРИЧИН МОЛЧАНИЯ, третье публикуемое число. Оно, впрочем, и есть
    единственное, что отличает «доля выросла, потому что мы стали лучше» от
    «доля выросла, потому что хост лёг и выпал из знаменателя».

    ОКНА ВРЕМЕНИ ЗДЕСЬ ДВА, И ОБА НЕ ДЕКОРАТИВНЫ. У `last_observation` —
    `since <= observed_at < until`: наблюдение прошлого месяца о поведении
    источника в этом окне не говорит ничего. У `page_refusals` — то же по
    `decided_at`: источник, запрещавший страницы в прошлом месяце и открытый
    сейчас, не «запрещён правилом». Оба снимались мутацией при зелёной сюите,
    потому что все прежние сцены ставили и наблюдения, и решения «сейчас», а
    окна брали заведомо широкими. Сторожа — `test_coverage_does_not_classify_a_
    source_by_an_observation_outside_the_window` и
    `test_coverage_does_not_count_page_refusals_made_outside_the_window`.

    `observed_at.desc()` в `DISTINCT ON` сторожится отдельно и той же ценой:
    внутри одной транзакции метки наблюдений равны (`now()` неподвижен), при
    равных метках `desc()` и `asc()` дают один ответ, и сцене приходится
    разводить метки явно (`acceptance_data.observe_at`).
    """
    last_observation = (
        sa.select(
            SourceObservation.source_id.label("source_id"),
            SourceObservation.outcome.label("outcome"),
            SourceObservation.outcome_group.label("outcome_group"),
            SourceObservation.unavailable_kind.label("unavailable_kind"),
        )
        .where(SourceObservation.observed_at >= since, SourceObservation.observed_at < until)
        .distinct(SourceObservation.source_id)
        .order_by(
            SourceObservation.source_id,
            SourceObservation.observed_at.desc(),
            SourceObservation.id.desc(),
        )
        .subquery()
    )
    settled_sources = sa.select(
        sa.distinct(_last_fetch_decisions(label, since, until).c.source_id)
    ).subquery()
    page_refusals = (
        sa.select(sa.distinct(Decision.source_id).label("source_id"))
        .where(
            Decision.stage == PipelineStage.GATE,
            Decision.outcome == Outcome.ROBOTS_DISALLOWED,
            Decision.decided_at >= since,
            Decision.decided_at < until,
            Decision.source_id.is_not(None),
        )
        .subquery()
    )
    members = _subset_members(label).subquery()
    reason = sa.case(
        (last_observation.c.source_id.is_(None), "not_crawled"),
        (
            sa.and_(
                last_observation.c.outcome == Outcome.ROBOTS_DISALLOWED,
                last_observation.c.unavailable_kind.is_(None),
            ),
            "robots_forbidden",
        ),
        (last_observation.c.outcome == Outcome.ROBOTS_DISALLOWED, "unreachable"),
        (last_observation.c.outcome_group == OutcomeGroup.FETCH_FAILED, "unreachable"),
        # Обход удался, а каждая его страница отвергнута воротами: запрет
        # бывает не только на точке входа.
        (page_refusals.c.source_id.is_not(None), "robots_forbidden"),
        else_="crawled_without_pages",
    ).label("reason")
    stmt = (
        sa.select(reason, sa.func.count().label("n"))
        .select_from(members)
        .outerjoin(last_observation, last_observation.c.source_id == members.c.source_id)
        .outerjoin(page_refusals, page_refusals.c.source_id == members.c.source_id)
        .where(members.c.source_id.not_in(sa.select(settled_sources)))
        .group_by(reason)
    )
    by_reason = {row.reason: int(row.n) for row in (await session.execute(stmt)).all()}
    silent = sum(by_reason.values())
    return SubsetCoverage(
        subset_size=subset_size,
        sources_settled=subset_size - silent,
        sources_silent=silent,
        robots_forbidden=by_reason.get("robots_forbidden", 0),
        unreachable=by_reason.get("unreachable", 0),
        not_crawled=by_reason.get("not_crawled", 0),
        crawled_without_pages=by_reason.get("crawled_without_pages", 0),
    )


async def download_success_rate(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime, subset: str
) -> DownloadSuccessRate:
    """Доля успешных скачиваний по достижимому подмножеству за окно
    `[since, until)` — приёмочная метрика этапа 1 (Р9, редакция 12.08.2026).

    ФОРМУЛА ДОСЛОВНО: числитель — адреса, чьё ПОСЛЕДНЕЕ решение стадии загрузки
    в окне принадлежит группе «материал взят»; знаменатель — все адреса, по
    которым в окне было хотя бы одно решение стадии загрузки. Единица
    наблюдения — пара «источник и адрес». ИЗ ЗНАМЕНАТЕЛЯ НЕ ВЫЧИТАЕТСЯ НИЧЕГО:
    ни «не найдено», ни платный доступ, ни защита от роботов, ни «не статья» —
    обращение состоялось, материала мы не получили, значит не скачали. Порог
    приёмки — ≥ 0,9.

    ПО СТРАНИЦАМ, А НЕ ПО ПОПЫТКАМ. Адрес, взятый с третьей попытки, — это одна
    взятая страница из одной, а не одна треть. Счёт по попыткам делал бы
    приёмку функцией `task_max_attempts`, то есть приёмкой, которую можно взять
    правкой конфигурации. Цена настойчивости видна во ВТОРОЙ величине —
    `attempts_per_page`, — и она без порога.

    ВНЕ ЗНАМЕНАТЕЛЯ ОСТАЮТСЯ ПО СТАДИИ, А НЕ СПИСКОМ ИСКЛЮЧЕНИЙ: `robots_
    disallowed` приходит стадией GATE (Р7), «нового нет» — стадией COLLECT
    (Р8). Списка в формуле нет, и расширить его в свою пользу нечем.

    ВЕЛИЧИНЫ ПО ОКНАМ НЕ СКЛАДЫВАЮТСЯ. Один адрес может встретиться в двух
    соседних окнах, поэтому сумма двух суток НЕ равна метрике за двое суток, а
    среднее помесячных отчётов — не годовая метрика. Окно при этом остаётся
    полуоткрытым (`since <= decided_at < until`), как у соседей: два соседних
    окна не считают одну строку дважды. Одно другому не противоречит — второе
    про строки, первое про адреса.

    РЯДОМ С ЧИСЛИТЕЛЕМ И ЗНАМЕНАТЕЛЕМ ПУБЛИКУЕТСЯ ТРЕТЬЕ ЧИСЛО — покрытие
    (`SubsetCoverage`): метрика фильтрует по стадии загрузки и потому
    УЛУЧШАЕТСЯ от падения хоста. Без покрытия этого не видно ни по одному из
    двух опубликованных чисел.

    Неизвестная метка — `UnknownSubsetError`, а не пустой результат.
    """
    subset_size = await _subset_size(session, subset)
    last = _last_fetch_decisions(subset, since, until)
    taken_case = sa.case((last.c.outcome_group == OutcomeGroup.TAKEN, 1))
    row = (
        await session.execute(
            sa.select(
                sa.func.count().label("pages_settled"),
                sa.func.count(taken_case).label("pages_taken"),
                sa.func.coalesce(sa.func.sum(last.c.attempts), 0).label("attempts"),
            ).where(last.c.rn == 1)
        )
    ).one()
    pages_settled = int(row.pages_settled)
    pages_taken = int(row.pages_taken)
    attempts = int(row.attempts)
    return DownloadSuccessRate(
        pages_taken=pages_taken,
        pages_settled=pages_settled,
        value=pages_taken / pages_settled if pages_settled else None,
        attempts=attempts,
        attempts_per_page=attempts / pages_settled if pages_settled else None,
        subset_label=subset,
        subset_size=subset_size,
        coverage=await _subset_coverage(
            session, label=subset, since=since, until=until, subset_size=subset_size
        ),
    )


async def download_success_rate_by_source(
    session: AsyncSession, *, since: dt.datetime, until: dt.datetime, subset: str
) -> list[SourceDownloadRate]:
    """Та же величина В РАЗБИВКЕ ПО ИСТОЧНИКАМ за окно `[since, until)`.

    Приёмочное число без разбивки публиковать нельзя: по фактическим данным
    разведки один источник (Snyk, 1662 записи из 4132) даёт 40% знаменателя,
    вместе с Intel 471 — 54%. Общее число без доли каждого читается не тем, чем
    является, поэтому доля считается метрикой, а не прикидывается глазами.

    Считается ТЕМ ЖЕ подзапросом, что и общая величина, поэтому суммы
    числителей, знаменателей и попыток сходятся с ней по сложению — свойство,
    ради которого единицей наблюдения и выбрана пара «источник и адрес».

    ИСТОЧНИК БЕЗ ЕДИНОЙ ПАРЫ В ВЫДАЧЕ ОТСУТСТВУЕТ, а не стоит с нулём: ноль
    читался бы как «загрузчик у него не работает», тогда как загрузчик к нему
    не ходил. Сколько таких — отвечает покрытие (`SubsetCoverage`), а живость
    источника меряет здоровье источника (Р6).

    Порядок — по доле в знаменателе, по убыванию: первым обязан стоять тот, чей
    вклад в общее число наибольший.
    """
    await _require_subset(session, subset)
    last = _last_fetch_decisions(subset, since, until)
    taken_case = sa.case((last.c.outcome_group == OutcomeGroup.TAKEN, 1))
    settled = sa.func.count().label("pages_settled")
    stmt = (
        sa.select(
            last.c.source_id,
            Source.name,
            settled,
            sa.func.count(taken_case).label("pages_taken"),
            sa.func.coalesce(sa.func.sum(last.c.attempts), 0).label("attempts"),
        )
        .join(Source, Source.id == last.c.source_id)
        .where(last.c.rn == 1)
        .group_by(last.c.source_id, Source.name)
        .order_by(sa.desc(settled), last.c.source_id)
    )
    rows = (await session.execute(stmt)).all()
    denominator = sum(int(row.pages_settled) for row in rows)
    return [
        SourceDownloadRate(
            source_id=row.source_id,
            source_name=row.name,
            pages_taken=int(row.pages_taken),
            pages_settled=int(row.pages_settled),
            value=int(row.pages_taken) / int(row.pages_settled),
            attempts=int(row.attempts),
            share_of_denominator=int(row.pages_settled) / denominator,
        )
        for row in rows
    ]
