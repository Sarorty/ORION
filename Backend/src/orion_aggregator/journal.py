"""Журнал решений конвейера и слепки конфигурации, их породившие.

Журнал решений — не лог для людей, а данные: по нему считаются метрики,
по нему калибруются пороги, на нём обучается следующая версия классификатора
(Task 7 brief, §Context). Три факта задают эту форму:

1. Единственное сообщение об ошибке предшественника «не удалось определить
   дату» встретилось 3165 раз и скрывало под собой четыре совершенно разных
   состояния — не статья, не по теме, слишком старая публикация и
   самостоятельно испорченный URL; реальных ошибок разбора даты среди них не
   было ни одной. Отсюда — типизированный `outcome` и НЕПУСТАЯ `reason` у
   каждого решения (`DecisionJournal.record` отклоняет пустую и пробельную
   причину `ValueError`-ом до того, как она вообще доходит до БД — схема
   останавливает null, а не ложь).
2. Эти 3165 строк пришли всего с 79 уникальных адресов: неудача никогда не
   запоминалась. Объём определяется числом УВИДЕННЫХ адресов, а не числом
   опубликованных материалов — отсюда `decision` партиционирована помесячно
   (см. модель `models.decision.Decision` и миграцию 0004). Ретенция —
   18 месяцев; удаление — DETACH + DROP партиции целиком, никогда построчный
   DELETE. Эта задача ретенцию не реализует — `ensure_decision_partition`
   ниже лишь готовит партиционирование так, чтобы будущее удаление было
   однострочным вызовом.
3. Без записи о том, какая конфигурация породила решение, монитор дрейфа не
   отличит изменение входного потока от собственного изменения системы. Без
   версии правил разбора источника поломка этих правил (текст извлёкся
   наполовину, классификатор отверг хороший материал) будет искаться в
   модели, хотя неисправность — в источнике. Отсюда — `ConfigSnapshotRegistry`
   и обязательный `source_rules_version` в каждой записи.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import date
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.outcomes import Outcome, group_of

# `ConfigSnapshot`/`Decision` НЕ импортируются здесь, на уровне модуля,
# несмотря на то что оба класса используются ниже (в `ConfigSnapshotRegistry.
# ensure` и `DecisionJournal.record`). Причина — `models.decision.Decision`
# импортирует отсюда же `PipelineStage`, чтобы колонка `stage` бралась из
# того же источника истины, что и `outcome`/`outcome_group` (см. докстринг
# `models/decision.py`). Импорт `Decision` здесь, на уровне модуля, замкнул
# бы цикл `journal -> models.decision -> journal` именно тогда, когда первым
# загружается пакет `models` (то есть практически всегда — любое обращение к
# любой модели идёт через `models/__init__.py`): `journal.py` попытался бы
# забрать ещё не определённый класс `Decision` из не до конца загруженного
# `models.decision`. Отложенные импорты внутри тел методов решают это: к
# моменту, когда метод реально вызывается, оба модуля уже полностью
# загружены — вне зависимости от того, какой из двух импортирован первым.


class PipelineStage(StrEnum):
    """Узел конвейера, принявший решение."""

    QUEUE = "queue"
    """Решение о СУДЬБЕ ЗАДАЧИ, а не об исходе очередной попытки: смерть задачи
    по исчерпании попыток (`Pipeline._record_task_death` — оба её пути, `fail()`
    и сторож аренды), а позже — решения планировщика обхода.

    Отдельная стадия, а не `FETCH`, по измеримой причине, и причина ровно одна.
    «Попыток на страницу» — вторая публикуемая величина Р9 — считается ПО
    РЕШЕНИЯМ СТАДИИ ЗАГРУЗКИ, и запись о смерти, поставленная на `fetch`,
    добавила бы в этот счёт вторую строку о той же самой попытке, которую
    `_process_fetch_page` уже записал: число попыток на страницу росло бы от
    того, что мы стали лучше отчитываться. Долю успешных скачиваний стадия
    загрузки не задела бы вовсе: её знаменатель считается ПО АДРЕСАМ, и вторая
    строка о том же адресе его не удваивает и вердикт адреса не меняет.

    ЧЕГО ЭТА СТАДИЯ НЕ ОЗНАЧАЕТ: она не «служебная» и не исключается из метрик.
    Доля обобщённых исходов (`metrics.generic_outcome_share`) видит её наравне
    со всеми остальными, и это решение, а не забытый фильтр: запись о смерти
    есть решение о материале, а метрика спрашивает ровно одно — назвала ли
    система, что произошло. Спрятать от неё именно ту стадию, где записывается
    честное «не знаем», значило бы ослепить её на том единственном случае, ради
    которого она заведена. Двойной счёт снимается САМИМ НАЛИЧИЕМ отдельной
    стадии там, где он опасен (фильтр по `fetch` в величине «попыток на
    страницу»), а не сокрытием стадии от всех метрик разом."""
    COLLECT = "collect"
    GATE = "gate"
    FETCH = "fetch"
    PARSE = "parse"
    CLASSIFY = "classify"
    DEDUP = "dedup"


class ConfigSnapshotRegistry:
    """Дедупликация слепков конфигурации по SHA-256 канонического JSON."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def ensure(self, payload: dict[str, Any]) -> int:
        """Возвращает id существующего слепка с тем же содержимым либо
        создаёт новый.

        ``sort_keys=True`` в ``json.dumps`` сортирует ключи РЕКУРСИВНО на
        любом уровне вложенности — encoder применяет сортировку к каждому
        встреченному словарю по мере сериализации, а не только к словарю
        верхнего уровня, — поэтому порядок ключей вложенных словарей тоже не
        порождает новый слепок (проверено: `{"a": {"y": 1, "x": 2}}` и
        `{"a": {"x": 2, "y": 1}}` канонизируются в одну и ту же строку).
        Списки словарей канонизируются иначе: элементы списка не
        переупорядочиваются, поэтому `{"a": [{"x": 1}, {"y": 2}]}` и
        `{"a": [{"y": 2}, {"x": 1}]}` дадут РАЗНЫЕ хеши. Для конфигурации
        классификатора (пороги, версии словарей, feature-флаги) список
        словарей — не естественная форма данных, поэтому это осознанно
        принятый риск, а не незамеченный баг.
        """
        from orion_aggregator.models.config_snapshot import ConfigSnapshot

        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        content_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        insert_stmt = pg_insert(ConfigSnapshot).values(content_hash=content_hash, payload=payload)
        # DO NOTHING на конфликте не возвращает строку — RETURNING пуст,
        # если строка уже существовала, а нам нужен id в обоих случаях: и
        # когда слепок только что создан, и когда он уже был. DO UPDATE,
        # переписывающее content_hash тем же самым значением, с точки зрения
        # данных ничего не меняет — это намеренно бессмысленная операция,
        # единственная цель которой — заставить PostgreSQL сгенерировать
        # RETURNING id при конфликте так же, как при вставке.
        upsert_stmt = insert_stmt.on_conflict_do_update(
            index_elements=[ConfigSnapshot.content_hash],
            set_={"content_hash": insert_stmt.excluded.content_hash},
        ).returning(ConfigSnapshot.id)
        result = await self._session.execute(upsert_stmt)
        return int(result.scalar_one())


class DecisionJournal:
    """Запись решений конвейера в партиционированный журнал."""

    def __init__(self, session: AsyncSession, config_snapshot_id: int) -> None:
        self._session = session
        self._config_snapshot_id = config_snapshot_id

    async def record(
        self,
        *,
        stage: PipelineStage,
        outcome: Outcome,
        reason: str,
        source_id: uuid.UUID | None,
        url_normalized: str | None,
        url_raw: str | None = None,
        source_rules_version: int,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Записывает одно решение конвейера.

        `reason` обязателен по смыслу, а не только по схеме (решение 5
        задачи): единственное сообщение предшественника «не удалось
        определить дату» скрывало четыре разных состояния под одной фразой.
        Пустая или пробельная причина отклоняется здесь, в Python, ДО того,
        как строка вообще сформирована для вставки, — `ValueError`. NOT NULL
        в схеме (см. `models.decision.Decision.reason`) — вторая, независимая
        линия обороны на случай прямой вставки в обход этого класса.
        """
        from orion_aggregator.models.decision import Decision

        if not reason or not reason.strip():
            raise ValueError("reason не может быть пустым или состоять только из пробелов")
        decision = Decision(
            stage=stage,
            outcome=outcome,
            # Денормализовано умышленно (решение 5 задачи): outcome_group
            # заполняется здесь из group_of и хранится рядом с outcome, чтобы
            # метрика «доля обобщённых исходов» и другие запросы по группам
            # исходов не требовали JOIN или повторения domain.outcomes._GROUPS
            # прямо в SQL.
            outcome_group=group_of(outcome),
            reason=reason,
            source_id=source_id,
            url_raw=url_raw,
            url_normalized=url_normalized,
            config_snapshot_id=self._config_snapshot_id,
            source_rules_version=source_rules_version,
            details=details if details is not None else {},
        )
        self._session.add(decision)
        await self._session.flush()


def _first_of_next_month(d: date) -> date:
    if d.month == 12:
        return date(d.year + 1, 1, 1)
    return date(d.year, d.month + 1, 1)


async def ensure_decision_partition(session: AsyncSession, month: date) -> None:
    """Создаёт партицию `decision_YYYY_MM`, если её ещё нет. Идемпотентна —
    `CREATE TABLE IF NOT EXISTS`, повторный вызов для уже существующей
    партиции не падает (используется в ретенции: перед DETACH/DROP старой
    партиции всегда должна существовать партиция для новых записей).

    Верхняя граница диапазона — первое число СЛЕДУЮЩЕГО месяца, вычисленное
    явно (`_first_of_next_month`), а не как `month + 31 день`: у месяца
    переменное число дней, и жёстко зашитые 31 сутки либо оставили бы
    последние дни месяца без партиции, либо породили бы пересекающиеся
    диапазоны с соседней партицией.

    Понятие «текущий месяц» эта функция не вычисляет сама — она принимает
    его параметром. Вызывающий код обязан брать «текущий месяц» из часов БД
    (`SELECT now()`), а не из процесса Python: расхождение часовых поясов
    между процессом и БД иначе могло бы оставить самую первую запись без
    партиции-дома.
    """
    start = date(month.year, month.month, 1)
    end = _first_of_next_month(start)
    partition_name = f"decision_{start:%Y_%m}"
    # Литералы дат встраиваются прямо в текст DDL, а не передаются как bind
    # parameters: asyncpg/PostgreSQL не поддерживают параметры расширенного
    # протокола в CREATE TABLE ("parameters are supported only in SELECT,
    # INSERT, UPDATE, DELETE, MERGE and VALUES statements" — проверено
    # эмпирически, попытка передать :start/:end как параметры падает с
    # "the server expects 0 arguments for this query"). Инъекции не
    # возникает: start/end — объекты datetime.date, вычисленные этой же
    # функцией, а не пользовательский ввод.
    await session.execute(
        sa.text(
            f'CREATE TABLE IF NOT EXISTS "{partition_name}" PARTITION OF decision '
            f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
        )
    )


async def ensure_decision_partitions_for_current_and_next_month(session: AsyncSession) -> None:
    """Создаёт партиции журнала на текущий и следующий месяц. Вызывается при
    старте приложения (решение Р2 этапа 0, `api/app.py:_lifespan`).

    Без этого вызова журнал жив ровно до конца месяца, следующего за тем, в
    котором накатили миграцию 0004: она создала две партиции и на этом всё.
    Первая же вставка `Decision` за их пределами падает с `no partition of
    relation "decision" found for row`, а поскольку журналирует КАЖДАЯ стадия
    конвейера, падение поднимается из `_process_*` в `run_once` и
    останавливает конвейер целиком — не «теряется запись в журнале», а встаёт
    вся обработка.

    «Текущий месяц» берётся из часов БД (`date_trunc('month', now())`), а не
    из процесса Python, — ровно как требует докстринг
    `ensure_decision_partition` выше: при расхождении часовых поясов между
    процессом и БД последние часы месяца процесс считал бы текущим уже
    следующий месяц (или наоборот), и самая первая вставка после старта
    осталась бы без партиции-дома.

    Следующий месяц создаётся вместе с текущим, потому что старт в последний
    день месяца иначе оставлял бы запас в считанные часы. Это НЕ делает вызов
    при старте достаточным навсегда: он покрывает время только до первого
    числа месяца, следующего за созданными, и процесс, доживший без
    перезапуска до этой границы, упрётся в неё так же, как упирался бы без
    вызова вовсе. Периодическое обновление (вместе с ретенцией — отцеплением
    партиций старше 18 месяцев) — работа этапа 1.

    Коммит остаётся за вызывающим: DDL здесь ничем не отличается от прочей
    работы сессии, и решение о границе транзакции принимает тот, кто эту
    сессию открыл.
    """
    result = await session.execute(sa.text("SELECT date_trunc('month', now())::date"))
    current_month: date = result.scalar_one()
    await ensure_decision_partition(session, current_month)
    await ensure_decision_partition(session, _first_of_next_month(current_month))
