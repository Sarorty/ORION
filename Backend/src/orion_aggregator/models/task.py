"""Таблица `task`: персистентная очередь работ с арендой.

Три измеримых провала предшественника определяют форму этой таблицы (Task 6
brief, §Context):

1. Очередь жила в памяти без ограничения размера и терялась целиком при
   каждом перезапуске — а перезапуск был раз в шесть часов. Отсюда — задача
   не DTO в памяти процесса, а строка таблицы БД: она переживает перезапуск
   ровно потому, что не зависит от того, жив ли процесс, который её поставил.
2. Одна страница скачивалась до трёх раз: воркер падал между скачиванием и
   коммитом, задача повторно захватывалась и переделывалась заново. Отсюда —
   `claimed_at`/`lease_until`/`worker_id`: задача выдаётся в аренду, а не
   безусловно, и истёкшая аренда — обнаружимое, а не тихо потерянное событие
   (`queue.postgres.PostgresTaskQueue.reap_expired`).
3. Вежливость была «паузой между источниками», а не лимитом на хост, хотя
   несколько источников могут жить на одном домене. Отсюда — `host` как
   отдельное индексируемое поле (лимит применяется в `host_gate`, не здесь).

Enum-поля (`kind`, `status`, `last_outcome`) хранятся как VARCHAR с
CHECK-ограничением, а не как нативный PostgreSQL enum — тот же приём и по
той же причине, что в `models/source.py` (нативный enum нельзя расширить
внутри транзакции на старых версиях PG, миграции с ним мучительны).
"""

from __future__ import annotations

import datetime as dt
import uuid
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Uuid
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.queue.protocol import TaskKind, TaskStatus

_ENUM_LENGTH = 32
"""Наибольшее значение среди TaskKind/TaskStatus/Outcome — 21 символ
(``language_unsupported``); 32 оставляет запас без прицела на что-то
конкретное (тот же запас, что в models/source.py)."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь, чтобы не создавать импортную
    зависимость `models.task` -> `models.source` ради приватного хелпера.

    ``create_constraint`` по умолчанию False начиная с SQLAlchemy 1.4 — без
    явного True для нативного ``native_enum=False`` никакого CHECK-ограничения
    создано не будет.
    """
    return sa.Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda e: [m.value for m in e],
        length=length,
        create_constraint=True,
    )


class Task(Base):
    """Строка очереди работ."""

    __tablename__ = "task"
    __table_args__ = (
        # Горячий запрос claim() (решение 3 задачи): выбор готовых к выдаче
        # задач по приоритету и сроку. DESC на priority — новые высокоприо-
        # ритетные задачи должны обгонять старые низкоприоритетные, а не
        # наоборот.
        sa.Index(
            "ix_task_claim_ready",
            sa.text("priority DESC"),
            "run_after",
            postgresql_where=sa.text("status = 'ready'"),
        ),
        # Горячий запрос reap_expired() (решение 3 задачи): истёкшие аренды.
        sa.Index(
            "ix_task_lease_until_running",
            "lease_until",
            postgresql_where=sa.text("status = 'running'"),
        ),
        sa.Index("ix_task_host", "host"),
        # Р4 (этап 1, задача 3): живая задача на адрес — одна. Уникальность
        # берётся ПО ВИДУ РАБОТЫ, двумя индексами, и это не удобство:
        #
        # * обход НЕСЁТ адрес точки входа, а два разных источника вправе
        #   иметь одну точку входа — общий индекс по одному адресу заставил
        #   бы один из них молча голодать;
        # * разбор индекса карт сайта ставит на каждую вложенную карту новую
        #   COLLECT_LIST ТОГО ЖЕ источника, пока родительская ещё `running`
        #   — уникальность «одна живая задача обхода на источник» отсекла бы
        #   их все (проверено прогоном: из двух вложенных карт не поставилось
        #   ни одной).
        #
        # `kind` в предикате ОБОИХ индексов — не украшение, а условие
        # работоспособности `ON CONFLICT`: без него строка попадает под оба
        # индекса, а назвать в арбитре можно только один — второй сработает
        # исключением и разорвёт транзакцию вызывающего (`duplicate key value
        # violates unique constraint`, измерено на PG 17). С `kind` строка
        # попадает ровно под один индекс, и арбитр однозначен.
        #
        # Предикат частичный по `ready`/`running` НАРОЧНО: `done` и `dead` не
        # имеют права закрывать адрес навсегда. «Разобран ли адрес
        # окончательно» — вопрос ворот конвейера (`Pipeline._is_settled`,
        # публикация с терминальным исходом), а не очереди; слив эти два
        # запрета, очередь стала бы вечным отрицательным кэшем, которого этап
        # 1 не проектирует.
        sa.Index(
            "uq_task_live_collect",
            "source_id",
            "url_normalized",
            unique=True,
            postgresql_where=sa.text("status IN ('ready', 'running') AND kind = 'collect_list'"),
        ),
        sa.Index(
            "uq_task_live_fetch",
            "url_normalized",
            unique=True,
            postgresql_where=sa.text("status IN ('ready', 'running') AND kind = 'fetch_page'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    kind: Mapped[TaskKind] = mapped_column(_enum_column(TaskKind), nullable=False)
    status: Mapped[TaskStatus] = mapped_column(
        _enum_column(TaskStatus), nullable=False, default=TaskStatus.READY
    )
    # ON DELETE RESTRICT, а не CASCADE (аудит этапа 0, находка 5.7; общее
    # правило — в докстринге models/publication.py). Задача — не корпус, но и
    # не пустое место: невыполненная задача, стёртая вместе с источником,
    # уносит обнаруженный адрес, который больше нигде не записан, и делает
    # это молча. Единственная цена решения — удаляющий источник обязан сперва
    # разобраться с его очередью явным `DELETE FROM task`.
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="RESTRICT"), nullable=False
    )
    url_normalized: Mapped[str | None] = mapped_column(nullable=True)
    # Исходный адрес задачи — тот, по которому реально уходит запрос (Р4).
    # КОЛОНКА, а не ключ в `payload`: до этой ревизии его доставали
    # выражением по JSONB (`queue.postgres._TASK_URL_RAW_SQL`) и одноимённой
    # функцией конвейера, то есть очередь держала у себя соглашение конвейера
    # о ключах `payload` — знание, которое ей не принадлежит и которое
    # разъехалось бы с конвейером молча при первом же новом виде задачи.
    #
    # NULL разрешён: исходный адрес может быть неизвестен (задачи, доставшиеся
    # от этапа 0, строки, заведённые ремонтным скриптом), и запрет уронил бы
    # обратную засыпку на первой же такой строке. Ключом дедупликации при этом
    # остаётся `url_normalized` — эта колонка ни в один индекс не входит.
    url_raw: Mapped[str | None] = mapped_column(nullable=True)
    host: Mapped[str | None] = mapped_column(nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    priority: Mapped[int] = mapped_column(nullable=False, default=0)
    # СРОК СТАВЯТ ТЕ ЖЕ ЧАСЫ, ПО КОТОРЫМ ЕГО ПОТОМ СВЕРЯЮТ, — часы базы.
    # До этой ревизии здесь стояло Python-умолчание (`dt.datetime.now(dt.UTC)`),
    # то есть часы ПРОЦЕССА, а предикат выдачи (`run_after <=
    # clock_timestamp()` в `queue/postgres._CLAIM_SQL`, там же в `locked`, и
    # `GREATEST(run_after, ...)` в `_NEXT_READY_SQL`) сравнивает эту метку с
    # часами СЕРВЕРА. Разница двух часов — не настройка, а данность: измерено
    # прямым соединением с поправкой на круговорот (минимальный RTT 0.43 мс) —
    # хост опережает контейнер PostgreSQL на +0.76 ± 0.21 мс, то есть на
    # величину, сравнимую со временем между постановкой и захватом. Поэтому
    # задача, поставленная «сейчас», не готова СЕЙЧАС. Отпечаток — мигающие
    # `test_different_hosts_are_claimed_together` и
    # `test_null_host_tasks_are_not_limited_to_one_per_claim` (`assert 1 == 2`),
    # трижды за ветку списанные на нагрузку. Величина расхождения при этом не
    # наша: она гуляет сама по себе, и в проде, где воркер и база — разные
    # машины, та же рассинхронизация в другую сторону выдаёт задачу РАНЬШЕ
    # назначенного срока, обходя растущую задержку повтора (Р3).
    #
    # `clock_timestamp()`, а не `now()`: `now()` неподвижен внутри транзакции,
    # и все задачи, поставленные одной транзакцией (пачка адресов с одного
    # листинга, весь круг конвейера, весь тест целиком), получили бы ОДИН срок
    # — момент её начала. Это и неправда про «когда задача стала готова», и
    # ничья в `ORDER BY priority DESC, run_after ASC`, разрешаемая
    # произвольно. Тот же выбор и по той же причине сделан для `updated_at`
    # ниже.
    #
    # Умолчание СЕРВЕРНОЕ (`server_default`), а не Python-овское с
    # `sa.func.clock_timestamp()` в качестве значения: серверное живёт в DDL и
    # потому накрывает ЛЮБУЮ вставку — ORM-путь, `INSERT` из миграции, ручной
    # `INSERT` из psql, — а не только те, что прошли через SQLAlchemy.
    run_after: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.clock_timestamp(),
    )
    claimed_at: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    lease_until: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    worker_id: Mapped[str | None] = mapped_column(nullable=True)
    attempts: Mapped[int] = mapped_column(nullable=False, default=0)
    # ИСХОД ПОСЛЕДНЕЙ ПОПЫТКИ, А НЕ ИТОГ ЗАДАЧИ — и «последней» здесь значит
    # «последней НЕУДАВШЕЙСЯ»: пишет колонку только `PostgresTaskQueue.fail`,
    # а `complete()` её не трогает и не чистит. Поэтому `status = done` при
    # `last_outcome = unknown_failure` — законное состояние (задача прошла с
    # пятой попытки, поле хранит исход четвёртой), а не порча данных: так
    # выглядят восемь задач Check Point в приёмочном прогоне этапа 1. Почему
    # выбрано хранить, а не чистить, — в докстринге `PostgresTaskQueue.fail`.
    # Читать эти две колонки в отрыве от `status` нельзя: вместе они говорят
    # «чего задача стоила», а «чем кончилась» говорит `status`.
    last_outcome: Mapped[Outcome | None] = mapped_column(_enum_column(Outcome), nullable=True)
    # Пара к `last_outcome` и с тем же смыслом «последняя попытка»: ЧТО за отказ
    # (словарь исходов) и ПОЧЕМУ (текст). Обе колонки пишет
    # `PostgresTaskQueue.fail` одним оператором. До правки находки 6.1 аудита
    # писать сюда было нечем — `fail()` текста не принимал, и колонка оставалась
    # NULL всегда: `dead`-задача была неотличима от соседней `dead`-задачи с тем
    # же обобщённым исходом. Правка 6.1 подключила колонку к интерфейсу очереди,
    # но заполнил её только путь перехвата исключения — на пути маршрутизации
    # исходов текст не передавался вовсе, и в приёмочном прогоне этапа 1
    # колонка снова оказалась пуста во всех 4495 задачах при 132 мёртвых.
    # Текст отказа теперь везёт `pipeline._TaskOutcome` — от той ветки, которая
    # назначила исход, до самого `fail()`.
    last_error: Mapped[str | None] = mapped_column(nullable=True)

    created_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
    # onupdate=clock_timestamp(), не server_default: см. models/source.py —
    # now()/transaction_timestamp() фиксировано на момент начала транзакции
    # и не продвигается между операторами внутри неё (в т.ч. внутри одной
    # тестовой транзакции с savepoint'ами). clock_timestamp() берёт реальное
    # время исполнения оператора вне зависимости от границ транзакции.
    updated_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.func.now(),
        onupdate=sa.func.clock_timestamp(),
    )
