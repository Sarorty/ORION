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
   18 месяцев (`Settings.decision_retention_months`); удаление — DETACH + DROP
   партиции целиком, никогда построчный DELETE
   (`drop_decision_partitions_older_than` ниже, вызывается тактом обслуживания
   воркера под своим дросселем и ОТДЕЛЬНОЙ транзакцией).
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
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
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
    по исчерпании попыток (`pipeline.record_task_death` — оба её пути, `fail()`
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


CONFIG_SNAPSHOT_FIELDS: tuple[str, ...] = (
    "user_agent",
    "http_timeout_s",
    "max_response_bytes",
    "default_host_interval_ms",
    "task_lease_s",
    "task_max_attempts",
    "worker_batch_size",
)
"""Поля `Settings`, попадающие в слепок конфигурации, — ОДИН перечень, а не
копия в каждом собирающем месте.

Копий было две — у воркера и у приёмочного прогона, отличавшиеся ровно ключом
`run`, — и обе не сторожились ничем: удаление `"user_agent"` из воркерской
оставляло сюиту зелёной на 1124 passed (воспроизведено). Единственная сцена
сверяла запись в базе с той же функцией, которой запись была сделана, то есть
саму с собой.

ЧЕМ ОПАСЕН ВЫПАВШИЙ КЛЮЧ — не пропуском поля, а СКЛЕЙКОЙ. Слепки
дедуплицируются по SHA-256 содержимого (`ConfigSnapshotRegistry.ensure`),
поэтому пропавший ключ не оставляет дырки в отчёте: две РАЗНЫЕ конфигурации
получают один и тот же `content_hash` и одну строку на двоих. Монитор дрейфа,
ради которого слепок существует, после этого отвечает «конфигурация не
менялась» на вопрос, поставленный ровно затем, чтобы отличить изменение
системы от изменения входного потока. Полнота перечня и вес каждого ключа
сторожатся `tests/models/test_decision_journal.py`."""

CONFIG_SNAPSHOT_ABSENT_FIELDS: dict[str, str] = {
    "database_url": "адрес базы: где лежат решения, а не чем они приняты",
    "test_database_url": "то же, и живёт только в прогоне сюиты",
    "blob_root": "путь к хранилищу копий — размещение, а не правило решения",
    "worker_id_prefix": "имя процесса; уникальное на запуск, порождало бы слепок на рестарт",
    "reachable_subset_label": "метка снимка подмножества — предмет прогона, а не конфигурация",
    "allow_private_addresses": (
        "ДОЛГ: разрешение ходить на непубличные адреса — в бою всегда false, "
        "но включённое меняет исход (source_unreachable против настоящего ответа)"
    ),
    "robots_ttl_s": "ДОЛГ: срок жизни вердикта ворот",
    "robots_unavailable_ttl_s": "ДОЛГ: срок жизни вердикта ворот при не-2xx",
    "robots_max_bytes": "ДОЛГ: потолок чтения robots.txt",
    "robots_crawl_delay_max_ms": "ДОЛГ: потолок объявленной задержки обхода",
    "sitemap_max_urls": "ДОЛГ: потолок адресов одной карты сайта",
    "sitemap_max_depth": "ДОЛГ: потолок глубины вложенных карт",
    "max_decompressed_bytes": "ДОЛГ: потолок распакованного тела",
    "failure_ratio_window": "ДОЛГ: окно доли неудач",
    "crawl_penalty_growth": "ДОЛГ: основание штрафа расписания",
    "crawl_penalty_max_s": "ДОЛГ: потолок штрафа расписания",
    "worker_idle_sleep_s": "темп процесса, решения от него не зависят",
    "worker_min_sleep_s": "темп процесса",
    "worker_lease_renew_interval_s": "темп процесса",
    "reap_interval_s": "дроссель дела обслуживания",
    "maintenance_interval_s": "дроссель дела обслуживания",
    "retention_interval_s": "дроссель дела обслуживания",
    "scheduler_interval_s": "дроссель дела обслуживания",
    "scheduler_batch_size": "размер пачки планировщика: темп, а не правило",
    "decision_retention_months": "срок хранения журнала — уборка, а не решение",
}
"""Поля `Settings`, в слепок НЕ входящие, и почему. Существует затем, чтобы
разбиение всех полей настроек на две части было ПОЛНЫМ и проверялось машиной:
настройка, заведённая завтра, обязана попасть в один из двух списков, а не
тихо остаться вне обоих.

ПОМЕЧЕННЫЕ «ДОЛГ» — НЕ РЕШЕНИЕ, А ПРОБЕЛ, и помечены они затем, чтобы не
считаться решением. Все они влияют на исход решения напрямую:
`sitemap_max_urls` определяет, какие адреса вообще станут задачами (остаток
уезжает в `over_url_cap`); `robots_*` — как долго живёт вердикт ворот;
`crawl_penalty_*` и `failure_ratio_window` — расписание и здоровье источника.
Слепок, их не несущий, отвечает «конфигурация та же» на прогонах, которые
сравнивать нельзя. Здесь они НЕ добавляются намеренно: состав слепка входит в
содержимое хеша, и его расширение сделало бы решения двух уже снятых
приёмочных корпусов несопоставимыми с будущими. Это решение заказчика, а не
правка сторожа, — и до тех пор оно обязано быть НАЗВАНО, а не умолчано."""


def config_snapshot_payload(settings: Settings, *, run: str | None = None) -> dict[str, Any]:
    """Слепок конфигурации, породившей решения, — ЕДИНСТВЕННОЕ место сборки.

    `run` — отличительная метка прогона (`"acceptance"` у приёмочного): слепки
    дедуплицируются по содержимому, и решения приёмочного прогона обязаны быть
    отличимы от решений обычного воркера, шедшего с теми же настройками. Иначе
    на вопрос «какой конфигурацией получено это число» слепок отвечал бы «такой
    же, как у всего остального». Без `run` ключа в payload НЕТ вовсе, а не
    `None`: `{"run": None}` — другое содержимое и другой хеш, то есть воркер
    получил бы новый слепок от одного лишь появления этого параметра.

    `worker_id` сюда не входит намеренно: идентификатор уникален на каждый
    запуск и порождал бы новый слепок при каждом рестарте — монитор дрейфа
    видел бы изменение системы там, где менялся только pid.
    """
    payload: dict[str, Any] = {} if run is None else {"run": run}
    payload.update({name: getattr(settings, name) for name in CONFIG_SNAPSHOT_FIELDS})
    return payload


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


def _partition_name(month: date) -> str:
    """Имя партиции журнала за месяц. Одно на весь модуль: создание, проверка
    существования и удаление обязаны звать партицию одинаково, иначе проверка
    будет искать не то, что создало создание."""
    return f"decision_{month:%Y_%m}"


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

    `IF NOT EXISTS` НЕ ДЕЛАЕТ вызов безопасным относительно другого такого же:
    проверка существования и создание не атомарны, и параллельный вызов
    получает `DuplicateTableError` (обёрнутый SQLAlchemy в `ProgrammingError`)
    вопреки написанному `IF NOT EXISTS`. Случается это ровно тогда, когда
    воркеров запускают вместе — при выкатке и при масштабировании, — поэтому
    отказ здесь означал бы падение второго воркера на старте. Гонка считается
    успехом, но только после ПРОВЕРКИ (`to_regclass`): «упало, наверное это
    гонка» — догадка, а «упало, и партиция на месте» — факт; если партиции
    нет, исключение поднимается дальше, потому что журнал без партиции
    останавливает конвейер целиком.

    Оператор идёт в SAVEPOINT (`begin_nested`): упавший DDL отравляет
    транзакцию целиком, а обслуживание делает в этой же транзакции ещё три
    дела (см. `maintenance.Maintenance.run_due`), и терять их из-за
    выигранной кем-то гонки незачем.
    """
    start = date(month.year, month.month, 1)
    end = _first_of_next_month(start)
    partition_name = _partition_name(start)
    # Литералы дат встраиваются прямо в текст DDL, а не передаются как bind
    # parameters: asyncpg/PostgreSQL не поддерживают параметры расширенного
    # протокола в CREATE TABLE ("parameters are supported only in SELECT,
    # INSERT, UPDATE, DELETE, MERGE and VALUES statements" — проверено
    # эмпирически, попытка передать :start/:end как параметры падает с
    # "the server expects 0 arguments for this query"). Инъекции не
    # возникает: start/end — объекты datetime.date, вычисленные этой же
    # функцией, а не пользовательский ввод.
    statement = sa.text(
        f'CREATE TABLE IF NOT EXISTS "{partition_name}" PARTITION OF decision '
        f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
    )
    try:
        async with session.begin_nested():
            await session.execute(statement)
    except ProgrammingError:
        created_by_someone_else = await session.execute(
            sa.text("SELECT to_regclass(:name) IS NOT NULL"), {"name": partition_name}
        )
        if not created_by_someone_else.scalar_one():
            raise


async def ensure_decision_partitions_around(session: AsyncSession, month: date) -> None:
    """Создаёт партиции журнала за `month` и за следующий месяц.

    Месяц — ПАРАМЕТР, а не собственное вычисление: продовый путь берёт его из
    часов БД (обёртка ниже), а обслуживание воркера сравнивает с ним
    запомненный месяц и на границе месяца зовёт эту функцию заново. Тест
    границы месяца при этом не ждёт календаря — он подменяет источник месяца,
    а не эту функцию.
    """
    await ensure_decision_partition(session, month)
    await ensure_decision_partition(session, _first_of_next_month(month))


async def decision_partitions_exist_around(session: AsyncSession, month: date) -> bool:
    """Существуют ли ОБЕ партиции — за `month` и за следующий за ним месяц.

    Дешёвый вопрос к каталогу вместо памяти процесса. Обслуживание могло бы
    помнить, для какого месяца оно партиции уже обеспечило, — и такая память
    имеет право соврать: партицию сносит не только календарь, но и ручная
    уборка, восстановление из дампа и чужой скрипт. Кэш, поверивший себе,
    не пересоздал бы её до первого числа следующего месяца, а всё это время
    конвейер стоял бы на первой же записи в журнал.
    """
    result = await session.execute(
        sa.text("SELECT to_regclass(:current) IS NOT NULL AND to_regclass(:next) IS NOT NULL"),
        {
            "current": _partition_name(month),
            "next": _partition_name(_first_of_next_month(month)),
        },
    )
    return bool(result.scalar_one())


async def current_month_of_database(session: AsyncSession) -> date:
    """Первое число текущего месяца ПО ЧАСАМ БД.

    Одна функция на всех, кому нужен этот вопрос (обёртка ниже и обслуживание
    воркера), и по той же причине, по которой месяц вообще берётся у базы:
    процесс и база могут стоять в разных поясах, и в последние часы месяца
    процесс считал бы текущим уже следующий — то есть первая же запись после
    полуночи осталась бы без партиции-дома.
    """
    result = await session.execute(sa.text("SELECT date_trunc('month', now())::date"))
    month: date = result.scalar_one()
    return month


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
    вызова вовсе. Периодическое обновление — такт обслуживания воркера
    (`maintenance.Maintenance.run_due`), который зовёт
    `ensure_decision_partitions_around` при каждой смене месяца; ретенция —
    `drop_decision_partitions_older_than` ниже.

    Коммит остаётся за вызывающим: DDL здесь ничем не отличается от прочей
    работы сессии, и решение о границе транзакции принимает тот, кто эту
    сессию открыл.
    """
    await ensure_decision_partitions_around(session, await current_month_of_database(session))


# Границы партиции читаются ИЗ КАТАЛОГА (`pg_inherits` + `pg_class.
# relpartbound`), а не выводятся из имени: имя — удобство для человека, а
# решение об удалении данных не должно опираться на строковый разбор имени,
# которое эта система вправе однажды начать строить иначе.
#
# Горизонт — МЕСЯЦ ПО ЧАСАМ БД, минус `months`, и накрыт `LEAST` со СВОИМ
# текущим месяцем. Второй член — не перестраховка ради симметрии: партиция
# текущего месяца это та, в которую прямо сейчас пишет КАЖДАЯ стадия
# конвейера, и её отцепление останавливает обработку целиком, а не теряет
# журнал. Ошибка в настройке (ноль, отрицательное число) обязана стоить
# лишней сохранённой партиции, а не остановленной обработки.
_STALE_PARTITIONS_SQL = sa.text(
    """
    SELECT c.relname AS name
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = 'decision'::regclass
      AND (
            regexp_match(pg_get_expr(c.relpartbound, c.oid), 'TO \\(''([^'']+)''\\)')
          )[1]::timestamptz <= LEAST(
              date_trunc('month', now()) - make_interval(months => :months),
              date_trunc('month', now())
          )
    ORDER BY c.relname
    """
)


async def drop_decision_partitions_older_than(
    session: AsyncSession, months: int
) -> tuple[str, ...]:
    """Ретенция журнала (решение Р2 этапа 0): отцепляет и удаляет партиции
    `decision`, чья ВЕРХНЯЯ граница раньше горизонта хранения. Возвращает
    имена удалённых.

    `DETACH PARTITION` + `DROP TABLE`, а НИКОГДА не построчный `DELETE`:
    журнал ведётся по УВИДЕННЫМ адресам, а не по принятым публикациям, и это
    самая быстрорастущая таблица системы — построчное удаление стоило бы
    полного прохода и раздутия таблицы, тогда как отцепление партиции есть
    операция над каталогом.

    Каждая партиция идёт в СВОЁМ savepoint: проигравший гонку воркер видит
    партицию уже отцепленной и получает `UndefinedTable`, а упавший DDL
    отравляет транзакцию целиком — без savepoint одна проигранная гонка
    стоила бы всей остальной уборки. Гонка при этом не ошибка: партиции нет
    ровно потому, что её только что удалил другой воркер, и удалённой она
    засчитывается ТОМУ, кто её удалил, а не обоим.

    Коммит — за вызывающим, как и у соседей по модулю. Вызывающий обязан
    держать эту работу ОТДЕЛЬНОЙ транзакцией: `DETACH` берёт на родителе
    `ACCESS EXCLUSIVE`, и удерживать его вместе с возвратом зависших задач
    значило бы остановить выдачу задач всем воркерам разом на время DDL.
    """
    stale = await session.execute(_STALE_PARTITIONS_SQL, {"months": months})
    dropped: list[str] = []
    for name in [str(row.name) for row in stale]:
        try:
            async with session.begin_nested():
                await session.execute(sa.text(f'ALTER TABLE decision DETACH PARTITION "{name}"'))
                await session.execute(sa.text(f'DROP TABLE "{name}"'))
        except ProgrammingError:
            continue
        dropped.append(name)
    return tuple(dropped)
