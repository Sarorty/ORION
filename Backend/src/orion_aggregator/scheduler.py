"""Планировщик обхода: ставит задачи `COLLECT_LIST` по расписанию источников.

С этого модуля система начинает работать сама. До него `SourceRepository.
due_for_crawl` не звала ни одна строка рабочего кода — очередь наполнялась
руками из теста и вызовом `Pipeline.enqueue_source`.

ПЛАНИРУЕТ КАЖДЫЙ ВОРКЕР, А ПРАВО НА ПОСТАНОВКУ РАЗЫГРЫВАЕТСЯ В БАЗЕ. Отдельный
процесс-планировщик — вторая единица развёртывания и единая точка отказа: пока
он лежит, конвейер тих, и по очереди это неотличимо от пустого реестра. `FOR
UPDATE SKIP LOCKED` даёт взаимное исключение бесплатно и тем же приёмом,
который уже разобран в `queue/postgres.py`; отбор и продвижение срока идут
одним оператором (`SourceRepository.claim_due_for_crawl`).

ПОСТАНОВКА И ПРОДВИЖЕНИЕ СРОКА — ОДНА ТРАНЗАКЦИЯ, и коммитит её вызывающий
(такт обслуживания). Продвинуть срок и не поставить задачу значит потерять
обход на целый интервал; поставить и не продвинуть — ставить его каждый тик.
Поэтому отказ постановки НЕ перехватывается здесь: он обязан дойти до
`Maintenance`, который откатит транзакцию целиком (у каждого дела такта своя
транзакция и свой перехват — см. `maintenance.Maintenance.run_due`).

ЧЕГО ЭТОТ МОДУЛЬ НЕ ПИШЕТ В ЖУРНАЛ РЕШЕНИЙ — отставание. «Обойдён с
опозданием» не решение о материале, места в словаре исходов ему нет, и
записанное обобщённым исходом оно отравило бы долю обобщённых исходов, у
которой приёмочный порог 1%. Отставание уезжает в `overdue_s` — в payload
задачи, откуда его возьмёт наблюдение за источником (задача 7,
`schedule_lag_s`). В журнал попадает ровно одно решение и по другому поводу:
пропуск постановки (`enqueue` вернул `None`), потому что контракт очереди
требует записать УВИДЕННЫЙ адрес, а не проглотить пропуск.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.journal import DecisionJournal, PipelineStage
from orion_aggregator.models.source import DueSource, SourceRepository
from orion_aggregator.queue.protocol import TaskKind, TaskQueue, TaskSpec


@dataclass(frozen=True, slots=True)
class ScheduledCrawl:
    """Итог планирования ОДНОГО источника."""

    source_id: uuid.UUID
    crawl_id: uuid.UUID
    task_id: uuid.UUID | None
    """`None` — живая задача обхода уже стоит (Р4); постановка пропущена,
    но `next_crawl_at` всё равно продвинут."""
    overdue_s: float


class CrawlScheduler:
    """Один тик планирования: отобрать просроченные источники и поставить им
    задачи обхода.

    НАСТРОЕК НЕ ПРИНИМАЕТ, и это не упущение. Всё, чем планировщик управляем,
    задаётся вызывающим на каждом тике (`now`, `limit` у `schedule_due`) либо
    приходит из строки источника (`next_crawl_at`, `crawl_interval`), а всё,
    что настройками задаётся, — потолки, сроки, задержки — принадлежит
    очереди и загрузчику, которые получают их сами. Прежде `Settings` тут
    были: конструктор их принимал и клал в поле, которого не читала ни одна
    строка. Поле снято, а не оставлено «на будущее»: непрочитанная зависимость
    читается как влияние настройки на планирование, которого нет.
    """

    def __init__(
        self,
        queue_factory: Callable[[AsyncSession], TaskQueue],
        journal_factory: Callable[[AsyncSession], DecisionJournal],
    ) -> None:
        # ФАБРИКИ ОТ СЕССИИ, а не готовые объекты, — по той же причине, что и у
        # `Pipeline` (см. его докстринг): очередь и журнал обязаны исполнять
        # свой SQL в ТОЙ ЖЕ транзакции, в которой продвинут срок обхода, а
        # сессию открывает вызывающий. Готовый объект, собранный на чужой
        # сессии, коммитился бы отдельно от продвижения срока — то есть ровно
        # тем разрывом, ради закрытия которого обе половины делаются вместе.
        self._queue_factory = queue_factory
        self._journal_factory = journal_factory

    async def schedule_due(
        self, session: AsyncSession, *, now: datetime, limit: int
    ) -> list[ScheduledCrawl]:
        """Ставит задачи обхода всем источникам, чей срок наступил. Коммит — за
        вызывающим (`Maintenance`).

        Исключение НЕ перехватывается: см. докстринг модуля. Единственный
        случай, который здесь мог бы уронить обход всего реестра из-за одного
        источника, — ненормализуемая точка входа, и он закрыт не перехватом, а
        запасным ключом (см. `_schedule_one`).
        """
        queue = self._queue_factory(session)
        journal = self._journal_factory(session)
        due = await SourceRepository(session).claim_due_for_crawl(now, limit)
        return [await self._schedule_one(queue, journal, source, now=now) for source in due]

    async def _schedule_one(
        self, queue: TaskQueue, journal: DecisionJournal, source: DueSource, *, now: datetime
    ) -> ScheduledCrawl:
        """Одна задача обхода: `crawl_id`, нормализованный адрес, отставание в
        payload — и запись в журнал, если постановка пропущена.

        ЗАДАЧА НЕСЁТ НОРМАЛИЗОВАННУЮ ТОЧКУ ВХОДА. Без неё частичный уникальный
        индекс Р4 задачу обхода не накрывает вовсе: NULL'ы в уникальном индексе
        PostgreSQL считает различными, и два воркера, разошедшиеся на любом
        другом окне, поставили бы два обхода одного источника молча.

        И НЕСЁТ ИСХОДНЫЙ АДРЕС, КАК ЕСТЬ, — тем же приёмом, что
        `Pipeline.enqueue_source`. Колонка `task.url_raw` заведена задачей 3
        ради записи о смерти задачи; пустая у задач планировщика, она означала
        бы, что смерть автоматически поставленного обхода не может назвать
        адрес, — то есть колонка есть, а половина записей по-прежнему без
        адреса.

        Ненормализуемая точка входа здесь невозможна (`Source` проверяет её при
        записи), но обрабатывается всё равно: строка могла быть записана в
        обход ORM, а падение планировщика из-за одного кривого источника
        остановило бы обход ВСЕГО реестра. Ключом тогда становится адрес как
        есть — тот же выбор и по той же причине, что в `Pipeline.enqueue_source`
        и в `Fetch.url_normalized`: ключ похуже несравнимо лучше отсутствующего.
        """
        crawl_id = uuid.uuid4()
        entry_point = source.entry_point_url
        normalized = normalize_url(entry_point)
        task_id = await queue.enqueue(
            TaskSpec(
                kind=TaskKind.COLLECT_LIST,
                source_id=source.id,
                url_normalized=(normalized.value if normalized is not None else entry_point),
                host=normalized.host if normalized is not None else None,
                url_raw=entry_point,
                payload={
                    # Ключ `entry_point_url` — соглашение конвейера с самим
                    # собой: по нему `Pipeline._process_collect_list` берёт
                    # адрес запроса. `crawl_id` связывает в одно всё, что
                    # породит этот обход; `overdue_s` станет `schedule_lag_s`
                    # наблюдения задачи 7 — единственный путь, которым
                    # отставание остаётся измеримым (в журнал решений оно не
                    # пишется, см. докстринг модуля).
                    "entry_point_url": entry_point,
                    "crawl_id": str(crawl_id),
                    "scheduled_at": now.isoformat(),
                    "overdue_s": source.overdue_s,
                },
            )
        )
        if task_id is None:
            # Живая задача обхода на эту точку входа уже стоит (Р4). Это не
            # ошибка — повторный проход планировщика обязан быть бесплатным, —
            # но и не молчание: журнал ведётся по УВИДЕННЫМ адресам, а не по
            # поставленным задачам. Стадия `QUEUE`, а не `COLLECT`: решается
            # судьба ЗАДАЧИ, а не материала, и в знаменатель «попыток на
            # страницу» (Р9) эта стадия не входит.
            await journal.record(
                stage=PipelineStage.QUEUE,
                outcome=Outcome.DUPLICATE_BY_URL,
                reason="обход не поставлен: живая задача на точку входа уже стоит",
                source_id=source.id,
                url_normalized=normalized.value if normalized is not None else None,
                url_raw=entry_point,
                source_rules_version=source.parse_rules_version,
            )
        return ScheduledCrawl(
            source_id=source.id,
            crawl_id=crawl_id,
            task_id=task_id,
            overdue_s=source.overdue_s,
        )
