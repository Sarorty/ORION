"""Оркестратор конвейера: очередь → загрузка → сборка ленты → журнал.

Урок предшественника, прямо определяющий границу транзакций ниже (Task 9
brief, §Context, пункт D1): воркер падал МЕЖДУ скачиванием и коммитом —
задача переподхватывалась, страница скачивалась заново, и метрика
«повторных скачиваний одной страницы ≤ 1,05» ломалась не воротами
(классификатором), а очередью. Отсюда — две независимые границы:

1. `claim()` коммитится СРАЗУ И ОТДЕЛЬНО от обработки задач, которые он
   выдал. Аренда обязана остаться реальной, даже если обработка одной из
   выданных задач упадёт, — иначе задача тихо откатилась бы обратно в
   READY вместо того, чтобы повиснуть в RUNNING до истечения аренды, и
   симулированное падение воркера (см. тесты) перестало бы быть падением:
   `reap_expired` было бы попросту нечего реанимировать.
2. Запись каждой отдельной задачи (RawItem/Fetch/Publication/Decision) и её
   `complete()` коммитятся ОДНИМ вызовом `session.commit()` — в одной и той
   же транзакции. Если обработка задачи бросает исключение до этого
   коммита, транзакция откатывается целиком: blob уже мог быть записан на
   диск (адресация по содержимому делает повторную запись не-операцией —
   Р1 задачи 8), но ни одна строка БД не оказывается наполовину
   зафиксированной. Отказ упавшей задачи (`fail()` плюс запись причины в
   журнал решений) пишется ПОСЛЕ этого отката — своей, третьей транзакцией,
   и обработка пачки продолжается со следующей задачи: исключение одной
   задачи не должно стоить всех остальных (аудит этапа 0, находка 4.2, и
   комментарий в `run_once`).

`Pipeline.run_once` открывает ОДНУ сессию из `session_factory` на весь
вызов и использует `session.commit()`/`session.rollback()` как границы
для (1) и (2) выше, вместо того чтобы открывать отдельное соединение под
каждый шаг: `Source`, созданный тестом через ту же сессию (см.
`tests/pipeline/conftest.py`), должен быть виден задачам этой же сессии
без промежуточного commit; если та же сессия ловит незакоммиченные записи
между шагами savepoint'ами (см. `tests/conftest.py`), `session.commit()`
внутри одного теста освобождает savepoint данного шага, а последующий
`session.rollback()` откатывает только НЕЗАВЕРШЁННЫЙ шаг — ровно то
поведение, которое требуется здесь (проверено эмпирически при подготовке
задачи: релиз одного savepoint'а не откатывается более поздним rollback'ом
к другому savepoint'у).

Ревью задачи 9 (Finding 2): очередь принимается как абстрактный
`queue.protocol.TaskQueue`, а не как конкретный `PostgresTaskQueue`, —
`Pipeline` не импортирует и не конструирует конкретную реализацию нигде.
Коммит остаётся полностью в руках `Pipeline` (см. выше) — он держит
`session` и вызывает `session.commit()`/`session.rollback()` сам; очередь
лишь исполняет SQL НА ЭТОЙ ЖЕ сессии, что и остальные записи задачи, и не
обязана уметь коммитить сама себя.

Связь очереди с сессией держится КОНСТРУКЦИЕЙ, а не дисциплиной вызывающего
(задача 5, шаг 5). Раньше `Pipeline` получал готовую очередь, и требование
«очередь и `session_factory` смотрят на одну сессию» держалось на докстринге:
на тестах этапа 0 это работало, потому что тестовая фабрика отдавала одну и
ту же сессию, а в проде не работало вовсе — `run_once` открывает сессию сам,
и с настоящим `async_sessionmaker` захват и `commit()` уезжали в разные
транзакции, то есть аренда не фиксировалась никогда. Теперь принимается
`queue_factory: Callable[[AsyncSession], TaskQueue]`, и очередь строится
ВНУТРИ той сессии, в которой идёт круг: другой сессии в этом месте взять
негде.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType, TracebackType
from typing import Any, Protocol
from urllib.parse import urljoin

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.collectors.feed import collect_feed
from orion_aggregator.collectors.protocol import CollectionResult, SkipReason
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, closes_the_address, closes_the_task
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.fetching.downloader import Downloader, FetchResult, Validators
from orion_aggregator.fetching.robots import RobotsGate, RobotsVerdict, override_is_signed
from orion_aggregator.health import CrawlObservation, SourceHealth
from orion_aggregator.journal import DecisionJournal, PipelineStage
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.http_validator import HttpValidatorRepository
from orion_aggregator.models.publication import Publication, PublicationRepository
from orion_aggregator.models.raw_item import RawItem, RawItemKind
from orion_aggregator.models.source import Source
from orion_aggregator.queue.protocol import (
    ClaimedTask,
    DeadTask,
    FailResult,
    TaskKind,
    TaskQueue,
    TaskSpec,
    TaskStatus,
)
from orion_aggregator.storage.protocol import BlobStore

_CLAIM_KINDS: list[TaskKind] = [TaskKind.COLLECT_LIST, TaskKind.FETCH_PAGE]

_SOURCE_RULES_VERSION = 1
"""Этап 0 не содержит специфичных для источника правил разбора — версия
зафиксирована на 1 до появления такого механизма на более поздних этапах."""

_TASK_STAGES: dict[TaskKind, PipelineStage] = {
    TaskKind.COLLECT_LIST: PipelineStage.COLLECT,
    TaskKind.FETCH_PAGE: PipelineStage.FETCH,
}
"""Узел конвейера, к которому относится задача каждого вида. Нужен записи об
отказе задачи, упавшей с исключением: своей стадии у такого отказа нет —
исключение могло случиться на любом шаге обработки, — а стадия задачи
известна всегда."""

_MAX_ERROR_CHARS = 300
"""Сообщение исключения в причине отказа обрезается: `Decision.reason` —
`TEXT` без предела, но причина читается человеком в общем ряду с остальными,
и трассировка чужой библиотеки на несколько килобайт делает журнал
нечитаемым, не добавляя к диагнозу ничего сверх типа исключения и первой
строки сообщения."""

_SKIP_JOURNAL_OUTCOME: Mapping[SkipReason, Outcome | None] = MappingProxyType(
    {
        # Ссылки нет или она не нормализуется — материал ПОТЕРЯН, идти по нему
        # некуда, и записать это обязаны мы. Исход обобщённый, и это СОЗНАТЕЛЬНОЕ
        # ИСКЛЮЧЕНИЕ из принципа «у пропуска есть имя — значит исход не
        # обобщённый»: собственного исхода в словаре у этих двух состояний нет,
        # а называть их `unknown_failure` — отдельное решение ревью этапа 0,
        # закреплённое сторожем
        # `test_links_that_did_not_normalize_are_journaled_as_our_own_failure`.
        # НЕ «дочинять» это до именного исхода мимоходом: сначала исход в
        # словаре, потом здесь.
        SkipReason.NO_LINK: Outcome.UNKNOWN_FAILURE,
        SkipReason.LINK_NOT_NORMALIZED: Outcome.UNKNOWN_FAILURE,
        # Дата ЕСТЬ, и разобрать её мы не смогли — наш провал разбора, и у него
        # есть собственное имя в словаре исходов. Обобщённым он быть не должен:
        # доля обобщённых исходов заведена ровно для «не умеем назвать», а это
        # мы назвать умеем.
        SkipReason.DATE_NOT_PARSED: Outcome.DATE_NOT_PARSED,
        # Даты нет вовсе — МОЛЧАНИЕ ИСТОЧНИКА, а не наш провал, и записать это
        # исходом `date_not_parsed` значило бы приписать нам чужое поведение:
        # лента, которая дат не публикует конструктивно, давала бы по записи о
        # нашей поломке на каждый обход. Соответствия в словаре исходов у
        # «источник дат не даёт» нет, и заводить его — не эта задача. Материал
        # при этом не теряется (запись остаётся в `entries`), а сам факт не
        # пропадает: он уже посчитан в `links_skipped` наблюдения.
        SkipReason.NO_DATE: None,
        # Потолок числа адресов ставит конвейер более поздней задачи; она же и
        # решит, чем это журналировать. Здесь `None` — «эта задача такого
        # пропуска не порождает», а не «журналировать не надо».
        SkipReason.OVER_URL_CAP: None,
    }
)
"""Чем журналируется каждая причина пропуска — и `None` там, где не
журналируется ничем. Таблица ЛИТЕРАЛЬНАЯ и накрывает все причины поимённо;
тотальность стережёт `test_every_skip_reason_says_what_it_is_journalled_as`,
иначе новая причина молча не попадала бы в журнал вовсе."""

_SKIP_REASON_LABELS: Mapping[SkipReason, str] = MappingProxyType(
    {
        SkipReason.NO_LINK: "ссылки нет вовсе",
        SkipReason.LINK_NOT_NORMALIZED: "ссылки не нормализовались",
        SkipReason.NO_DATE: "даты нет",
        SkipReason.DATE_NOT_PARSED: "дата не разобралась",
        SkipReason.OVER_URL_CAP: "адрес не взят из-за потолка",
    }
)
"""Причины пропуска ЧЕЛОВЕЧЕСКИМИ словами — только для текста причины в
журнале, который читает человек. В наблюдение за источником уезжают сами ключи
`SkipReason`, а не эти подписи: по подписи нельзя ни считать метрики, ни
сравнивать источники между собой.

Причина, не нашедшая подписи, печатается своим ключом (`.get` с запасным
значением), а не роняет обход: новый член перечисления, добавленный более
поздней задачей, обязан стоить нечитаемой строки в журнале, а не потерянного
обхода источника."""

_ADDRESS_CLOSING_OUTCOMES: tuple[Outcome, ...] = tuple(
    outcome for outcome in Outcome if closes_the_address(outcome)
)
"""Исходы, на которых разбор АДРЕСА СТРАНИЦЫ окончен, — форма для SQL-фильтра
`IN` (см. `_is_settled`). Берётся из таблицы маршрутизации
(`domain.outcomes.OUTCOME_ROUTING`), а не перечисляется здесь строками и не
выводится из групп: раньше здесь стояли `_TERMINAL_GROUPS`/`_TERMINAL_OUTCOMES`,
и вывод из группы означал, что 404 и «запрещено robots.txt» закрывают адрес
заодно с задачей, — то есть на полку ложилась бы пустышка, которую `upsert` со
своим `DO NOTHING` переписать не может (сверка 3.1). Столбцов в таблице два
именно поэтому."""


@dataclass(frozen=True, slots=True)
class RoundResult:
    """Исход одного круга обработчика (Р1).

    Число захваченных задач само по себе не отвечает на вопрос, ради
    которого воркер его спрашивает: ноль означает и «очередь пуста», и «все
    готовые задачи отсеяны воротами хоста». Цикл
    `while (n := await run_once(...))`, стоявший в документах этапа 0 как
    критерий готовности, при боевом интервале ворот (2000 мс) обрабатывает
    одну задачу и останавливается, оставив полку пустой.
    """

    claimed: int
    settled: int
    """Сколько задач круга покинуло очередь ПО ДЕЙСТВИЮ САМОГО КРУГА:
    успешно завершённые его `complete()` плюс умершие на его `fail()` по
    исчерпании попыток. Отличается от `claimed` на те, что ушли в повтор.

    Считается по СУДЬБЕ задачи, а не по группе исхода, и разница не
    словесная: «терминальный исход» — суждение о МАТЕРИАЛЕ, и страница,
    ответившая 503, даёт исход нетерминальной группы, хотя задача может
    завершиться и уйти из очереди (по исчерпании попыток). Определение через
    группу отдало бы этот счётчик маршрутизации исходов
    (`domain.outcomes.OUTCOME_ROUTING`), которая меняется отдельно и смысл
    счётчика менять не должна.

    «ПО ДЕЙСТВИЮ САМОГО КРУГА» — вторая половина определения, и она столь же
    существенна. Очередь вправе ОТКАЗАТЬ кругу: `complete()` возвращает
    `False`, а `fail()` — `FailResult(recorded=False, ...)`, если задача уже
    не наша (Р2). За таким отказом стоит ровно одно из двух: задачу перехватил
    другой воркер — тогда её судьбу отчитает он, — либо её похоронил такт
    обслуживания по истечении аренды, и тогда она уже уехала в
    `ReapResult.dead`, откуда её смерть и попадёт в журнал решений. Засчитав
    такую задачу ещё и здесь, круг посчитал бы ОДНУ смерть дважды на двух
    разных поверхностях отчётности — и приёмочные метрики раздулись бы ровно
    на разницу.

    Поэтому отвергнутое очередью действие не считается ничем, и `dead` сама по
    себе основанием не является: она означает лишь, что задача мертва, а не
    что её похоронил этот круг. Обе стороны закреплены прогоном
    (`tests/pipeline/test_round_result.py`), потому что различие видно только
    в поведении, а не в типах."""
    next_ready_at: datetime | None
    """Считается в КОНЦЕ круга, вызовом `TaskQueue.next_ready_at` — после
    того, как круг поставил порождённые им задачи. Значение, взятое при
    захвате, устарело бы к этому моменту."""


class SessionContext(Protocol):
    """То немногое, что `Pipeline` требует от результата `session_factory()`
    — форма `async with maker() as session: ...`. Обычный
    `AsyncSession`, будучи и сам себе асинхронным контекстным менеджером
    (`__aenter__` возвращает `self`), этому протоколу удовлетворяет "как
    есть"; тестовая фабрика может отдавать ОДНУ и ту же сессию на все
    вызовы, оборачивая её в `contextlib.asynccontextmanager`, ничего не
    закрывая на выходе (см. `tests/pipeline/conftest.py`).

    Три аргумента `__aexit__` объявлены ПОЗИЦИОННО-ТОЛЬКО (`/`), и это не
    стиль. Раньше здесь стояло `*exc_info: object`, и `async_sessionmaker`
    этому протоколу не удовлетворял вовсе: у `AsyncSession.__aexit__` ровно
    три именованных параметра, а `*args` требует принимать их сколько угодно.
    Тесты этого не замечали (их фабрика — `asynccontextmanager`), а прод-
    сборка воркера — первое место, где фабрикой становится сам
    `async_sessionmaker`, и утверждение докстринга «удовлетворяет как есть»
    оказалось ложным. С `/` совпадают обе стороны: у `AsyncSession` параметры
    зовутся `type_/value/traceback`, у `contextlib` — `typ/value/traceback`, и
    разница в именах перестаёт что-либо значить.
    """

    async def __aenter__(self) -> AsyncSession: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
        /,
    ) -> bool | None: ...


class LeaseHolder(Protocol):
    """Тот, кто продлевает аренду задачи, пока она обрабатывается.

    Протокол здесь, а не импорт `worker.LeaseKeeper`, ровно потому, что
    зависимость направлена в другую сторону: воркер собирает `Pipeline`, а не
    наоборот, и импорт `worker` отсюда замкнул бы цикл. Заодно это делает
    сторожа необязательным: тесты задач 1–4 и приёмочные скрипты собирают
    конвейер без него.
    """

    def hold(self, task_id: uuid.UUID) -> AbstractAsyncContextManager[None]:
        """Пока тело блока выполняется, аренда задачи продлевается."""
        ...


class NullLeaseKeeper:
    """Сторож аренды, который ничего не делает, — умолчание `Pipeline`.

    Не «заглушка ради типов»: без сторожа конвейер работоспособен целиком,
    просто задача, обработка которой длиннее аренды, будет реанимирована
    сторожем аренды как повисшая. Ровно так конвейер и работал весь этап 0.
    """

    @asynccontextmanager
    async def hold(self, task_id: uuid.UUID) -> AsyncIterator[None]:
        yield


class Pipeline:
    """Связывает очередь, хранилище, загрузчик и журнал решений в один
    проход обработки источника: от точки входа до публикации или
    типизированного отказа."""

    def __init__(
        self,
        session_factory: Callable[[], SessionContext],
        queue_factory: Callable[[AsyncSession], TaskQueue],
        robots: RobotsGate,
        blobs: BlobStore,
        downloader: Downloader,
        config_snapshot_id: int,
        settings: Settings,
        lease_keeper: LeaseHolder | None = None,
    ) -> None:
        self._session_factory = session_factory
        # ФАБРИКА, а не готовая очередь (задача 5, шаг 5): очередь строится из
        # той сессии, которую круг открыл сам, — см. докстринг модуля.
        self._queue_factory = queue_factory
        # Ворота вежливости — ГОТОВЫЙ объект, а не фабрика от сессии: свою
        # транзакцию на запись кэша они открывают сами (см. докстринг
        # `RobotsGate`), потому что кэш `robots.txt` — общее знание о хосте, а не
        # результат работы задачи, и откат задачи не должен его стирать.
        # Аргумент ОБЯЗАТЕЛЬНЫЙ, без умолчания: конвейер, собранный без ворот,
        # молча ходил бы в чужую сеть, не спросив разрешения, — а это ровно то
        # состояние, из которого мы выбираемся. Пусть сборка падает громко.
        self._robots = robots
        self._blobs = blobs
        self._downloader = downloader
        self._config_snapshot_id = config_snapshot_id
        # Используется для длительности аренды claim() (`task_lease_s`),
        # размера пачки (`worker_batch_size`) и текста записи о смерти
        # (`task_max_attempts`). Настройки САМОЙ очереди (в т.ч.
        # `default_host_interval_ms`) остаются за `queue_factory`: Pipeline их
        # не видит и не обязан видеть.
        self._settings = settings
        self._lease_keeper: LeaseHolder = (
            lease_keeper if lease_keeper is not None else NullLeaseKeeper()
        )

    @property
    def lease_keeper(self) -> LeaseHolder:
        """Сторож аренды этого конвейера — читается воркером, который за него
        отчитывается, и тестом, который спрашивает у сторожа, не потерял ли он
        задачу."""
        return self._lease_keeper

    async def enqueue_source(self, source: Source) -> uuid.UUID | None:
        """Ставит в очередь `COLLECT_LIST` для источника. `None` — живая
        задача обхода этого источника по этому же адресу уже стоит (Р4):
        планировщик обхода на медленном источнике поставил бы вторую, пока
        первая ещё в работе, и источник опрашивался бы вдвое чаще заявленного.

        Задача обхода НЕСЁТ АДРЕС ТОЧКИ ВХОДА, и это не украшение: на нём
        держится и её уникальность (частичный индекс не видит задачу с NULL —
        NULL в PostgreSQL различны), и вход задачи 10 во вложенные карты
        сайта. Если нормализация не состоялась (битый адрес в реестре,
        неподдерживаемая схема), ключом становится адрес КАК ЕСТЬ — тот же
        выбор и по той же причине, что уже сделан для `Fetch.url_normalized` в
        `_process_collect_list`: ключ похуже несравнимо лучше отсутствующего.

        Всё, что нужно обработчику задачи, кладётся в `payload` заранее —
        `_process_collect_list` ниже намеренно не перечитывает строку
        `Source` из БД внутри своей транзакции: обработка задачи может
        оказаться на ДРУГОМ соединении (в проде — обычно так и есть), для
        которого строка, ещё не закоммиченная тем соединением, что вызвало
        `enqueue_source`, попросту не существует.
        """
        entry_point = source.entry_point_url
        normalized_entry = normalize_url(entry_point)
        async with self._session_factory() as session:
            task_id = await self._queue_factory(session).enqueue(
                TaskSpec(
                    kind=TaskKind.COLLECT_LIST,
                    source_id=source.id,
                    url_normalized=(
                        normalized_entry.value if normalized_entry is not None else entry_point
                    ),
                    host=normalized_entry.host if normalized_entry is not None else None,
                    # Исходный адрес — КАК ЕСТЬ, не нормализованный: по нему
                    # реально уйдёт запрос (`_process_collect_list` читает
                    # `payload["entry_point_url"]`), а нормализация — функция
                    # сравнения и сознательно теряет информацию.
                    url_raw=entry_point,
                    payload={"entry_point_url": entry_point},
                )
            )
            await session.commit()
            return task_id

    async def run_once(self, worker_id: str) -> RoundResult:
        """Захватывает пачку задач, обрабатывает их одну за другой и
        возвращает ИСХОД круга (Р1).

        Цикл `while (n := await pipeline.run_once(...)):`, который документы
        этапа 0 приводили как критерий готовности, НЕВЕРЕН и здесь отменён.
        Ноль захваченных задач не означает пустую очередь: `claim()` отбирает
        кандидатов с предикатом `hg.next_allowed_at <= clock_timestamp()`,
        поэтому ноль возвращается и тогда, когда все готовые задачи отсеяны
        воротами хоста. При боевом интервале (2000 мс) такой цикл
        обрабатывает одну задачу и останавливается, оставив полку пустой.
        Вместо него — цикл, который спит до `RoundResult.next_ready_at` и
        останавливается только на `None`.

        `claimed` считает ВСЕ выданные задачи, включая упавшие: пачка
        обработана до конца в любом случае, а исход каждой задачи виден в
        журнале решений и в её `last_outcome`, а не в этом числе. `settled`
        считает только те, что покинули очередь ПО ДЕЙСТВИЮ ЭТОГО КРУГА, —
        успешно завершённые и умершие по исчерпании попыток; ушедшая в
        повтор задача не считается, как не считается и та, чьё завершение или
        отказ очередь отвергла (задача уже не наша — Р2). Полное определение
        со всеми оговорками — у поля `RoundResult.settled`, и при любом
        расхождении управляет оно.
        """
        settled = 0
        async with self._session_factory() as session:
            queue = self._queue_factory(session)
            claim_result = await queue.claim(
                worker_id,
                _CLAIM_KINDS,
                limit=self._settings.worker_batch_size,
                lease=timedelta(seconds=self._settings.task_lease_s),
            )
            # Аренда коммитится ОТДЕЛЬНО и НЕМЕДЛЕННО (см. докстринг
            # модуля, п.1): падение обработки одной из выданных задач ниже
            # не должно откатывать сам факт того, что она была выдана.
            await session.commit()

            for task in claim_result.tasks:
                journal = DecisionJournal(session, self._config_snapshot_id)
                # Аренда продлевается ВСЁ ВРЕМЯ обработки задачи, включая
                # запись её отказа: `try` стоит ВНУТРИ этого блока, а не
                # снаружи. Иначе долгая задача выглядела бы для сторожа аренды
                # повисшей, её вернули бы в очередь, второй воркер скачал бы ту
                # же страницу, а первый довёл бы свою до конца — ровно тройная
                # загрузка одной страницы у предшественника. По умолчанию здесь
                # `NullLeaseKeeper`, то есть пустой контекст.
                async with self._lease_keeper.hold(task.id):
                    try:
                        if task.kind is TaskKind.COLLECT_LIST:
                            outcome = await self._process_collect_list(
                                session, journal, queue, task
                            )
                        else:
                            outcome = await self._process_fetch_page(session, journal, task)
                        # Судьбу задачи решает ТАБЛИЦА исходов (Р5), а не
                        # ветвление по коду и не группа: до этой правки любой
                        # исход закрывал задачу через `complete()`, а `fail()`
                        # вызывался единственный раз — из перехвата исключения
                        # ниже, то есть механизм повторов был мёртв и одна
                        # временная сетевая ошибка стоила адреса навсегда.
                        if closes_the_task(outcome):
                            completed = await queue.complete(task.id, worker_id)
                            # complete() — В ТОЙ ЖЕ транзакции, что и записи
                            # этой задачи (см. докстринг модуля, п.2): один
                            # `session.commit()` на весь блок.
                            await session.commit()
                            # Задача покинула очередь — считается ПОСЛЕ
                            # коммита, а не до: незакоммиченное завершение
                            # задачи не факт. `False` от `complete()` (задача
                            # уже не наша — Р2) считается несостоявшимся
                            # завершением: очередь эту задачу не отпускала, и
                            # `settled` расти не имеет права. Записи задачи при
                            # этом остаются закоммиченными и потерей не
                            # являются — повторная обработка того же адреса
                            # идемпотентна (`PublicationRepository.upsert`,
                            # адресация копий по SHA-256).
                            if completed:
                                settled += 1
                        else:
                            # `retry_after=None` — «взять растущую задержку из
                            # очереди». Отдельный срок из заголовка
                            # `Retry-After` появится вместе с исходом
                            # `RATE_LIMITED` в задаче 8; заводить сейчас поле,
                            # которое некому заполнить, — та же «заведено
                            # впрок, значит не проверено», от которой этап 0
                            # уже отбивался.
                            failed = await queue.fail(task.id, worker_id, outcome, None)
                            died = failed.recorded and failed.status is TaskStatus.DEAD
                            if died:
                                # Запись о смерти коммитится ВМЕСТЕ с самим
                                # отказом: смерть без причины в журнале — та же
                                # молчаливая потеря, только на один шаг позже.
                                await record_task_death(
                                    session,
                                    journal,
                                    _dead_task_of(task, outcome),
                                    max_attempts=self._settings.task_max_attempts,
                                )
                            await session.commit()
                            if died:
                                settled += 1
                    except Exception as error:  # noqa: BLE001
                        # Перехват намеренно слепой, и `noqa` выше стоит
                        # именно поэтому: любое исключение обработки одной
                        # задачи — это ровно тот случай, ради которого написана
                        # эта ветка, а перечислить заранее, чем именно упадёт
                        # разбор чужого HTML, нельзя. `BLE001` молчит, когда
                        # исключение пробрасывают дальше, — но пробрасывать его
                        # здесь и значит вернуть находку 4.2.
                        #
                        # Исключение одной задачи НЕ прекращает обработку пачки
                        # (аудит этапа 0, находка 4.2). Раньше здесь стоял
                        # `raise`: задачи, стоявшие в пачке ПОСЛЕ отравленной,
                        # не обрабатывались вовсе — при том что `claim()` уже
                        # сжёг им попытку, а `reap_expired`/`fail` не двигают
                        # `run_after`, поэтому порядок выдачи от раунда к
                        # раунду один и тот же и отравленная задача каждый раз
                        # снова оказывалась впереди. Хвост пачки
                        # детерминированно доезжал до `dead`, не оставив ни
                        # строки `fetch`, ни записи в журнале, ни публикации:
                        # потерянное не попадало НИ В ЧИСЛИТЕЛЬ, НИ В
                        # ЗНАМЕНАТЕЛЬ приёмочных метрик, и метрика улучшалась
                        # ровно тем, что мы потеряли материал.
                        #
                        # Порядок ниже существенен: `rollback` откатывает
                        # незавершённую транзакцию задачи целиком (см.
                        # докстринг модуля, п.2), и только ПОСЛЕ него сессия
                        # годится для записи отказа. `fail()` и запись в
                        # журнал коммитятся вместе, одной транзакцией: отказ
                        # без причины в журнале — та же молчаливая потеря,
                        # только на один шаг позже.
                        await session.rollback()
                        outcome_of_failure = await self._record_task_failure(
                            session, queue, task, worker_id, error
                        )
                        # Умершая задача очередь ПОКИНУЛА, вернувшаяся в
                        # повтор — нет. Судьба берётся у очереди (`fail()`
                        # применяет порог попыток), а не пересчитывается здесь.
                        # Отказ, который очередь НЕ ПРИНЯЛА (`recorded is
                        # False` — задача уже не наша), очередь никуда не
                        # двигал вовсе, поэтому не считается ничем: сама по
                        # себе `dead` в этом случае означает лишь, что задача
                        # умерла раньше и не в этом круге.
                        died = (
                            outcome_of_failure.recorded
                            and outcome_of_failure.status is TaskStatus.DEAD
                        )
                        if died:
                            # Смерть пишется ТОЙ ЖЕ функцией, что и на пути
                            # маршрутизации выше: два места, пишущие о смерти
                            # задачи, разъедутся молча — и разъедутся в
                            # журнале, по которому считаются приёмочные
                            # метрики. Исход здесь `UNKNOWN_FAILURE` не по
                            # умолчанию, а потому, что он и есть последний
                            # известный исход этой задачи: ровно его только что
                            # записал `_record_task_failure`.
                            await record_task_death(
                                session,
                                journal,
                                _dead_task_of(task, Outcome.UNKNOWN_FAILURE),
                                max_attempts=self._settings.task_max_attempts,
                            )
                        await session.commit()
                        if died:
                            settled += 1
                        continue

            # ПОСЛЕ обработки пачки и последнего коммита, а не при захвате:
            # круг сам порождает задачи (обход листинга ставит FETCH_PAGE), и
            # значение, взятое в начале, отчиталось бы о пустой очереди при
            # непочатых задачах — см. `TaskQueue.next_ready_at`.
            next_ready_at = await queue.next_ready_at(_CLAIM_KINDS)
            return RoundResult(
                claimed=len(claim_result.tasks),
                settled=settled,
                next_ready_at=next_ready_at,
            )

    async def _record_task_failure(
        self,
        session: AsyncSession,
        queue: TaskQueue,
        task: ClaimedTask,
        worker_id: str,
        error: Exception,
    ) -> FailResult:
        """Отказ задачи, упавшей с исключением: возврат в очередь (или смерть
        по исчерпании попыток) плюс запись причины в журнал решений.

        Исход — `UNKNOWN_FAILURE` (группа 4, «извлечь не удалось»): всё, что
        `Downloader` умеет назвать, он уже назвал типизированным исходом и
        исключением не бросает, — сюда попадает ровно то, чему мы имени не
        нашли. Это и есть та доля, которую меряет `generic_outcome_share`;
        прятать её под именуемым исходом значило бы ослепить метрику,
        заведённую ровно для «мы систематически не умеем назвать, что
        произошло».

        Запись делается на КАЖДОМ падении, а не только на последнем (когда
        задача умирает): промежуточные попытки иначе не видны нигде, кроме
        `task.attempts`, а смерть задачи — не одномоментное событие, а итог
        серии одинаковых отказов, который по одной последней записи не
        восстановить. Признак «задача умерла» при этом стоит в `details`
        отдельным полем, а не выводится из текста причины.
        """
        # Текст отказа идёт И в очередь (`task.last_error`), И в журнал
        # решений ниже (аудит этапа 0, находка 6.1): в журнале он часть
        # причины, по которой считаются метрики, а в строке очереди — ответ
        # на вопрос «чем упала ВОТ ЭТА задача» тому, кто смотрит на очередь, а
        # не на журнал. Тип исключения стоит перед сообщением: сообщение
        # бывает пустым, тип — никогда.
        result = await queue.fail(
            task.id,
            worker_id,
            Outcome.UNKNOWN_FAILURE,
            None,
            error=f"{type(error).__name__}: {_short_error(error)}",
        )
        journal = DecisionJournal(session, self._config_snapshot_id)
        if not result.recorded:
            # `fail()` отказался трогать задачу: к моменту вызова она была уже
            # не `running` либо числилась за другим воркером — аренда истекла и
            # её реанимировал `reap_expired`, её перехватил другой воркер или
            # она уже завершена (см. queue/postgres.py, Р-владелец-задачи).
            # Написать здесь «возвращена в очередь» значило бы соврать журналу,
            # по которому считаются метрики, — ровно та болезнь
            # предшественника, ради которой журнал и заведён.
            fate = (
                "отказ в очередь не записан: задача уже не принадлежала этому "
                f"воркеру (статус {result.status.value})"
            )
        elif result.status is TaskStatus.DEAD:
            fate = "попытки исчерпаны, задача переведена в dead и больше не будет выполнена"
        else:
            # `recorded` означает, что оператор отработал, а он пишет ровно два
            # статуса — DEAD или READY; ветка выше забрала первый.
            fate = "задача возвращена в очередь для повторной попытки"
        await journal.record(
            stage=_TASK_STAGES[task.kind],
            outcome=Outcome.UNKNOWN_FAILURE,
            reason=(
                f"обработка задачи {task.kind.value} прервана исключением "
                f"{type(error).__name__} на попытке {task.attempts}: "
                f"{_short_error(error)}; {fate}"
            ),
            source_id=task.source_id,
            url_normalized=task.url_normalized,
            # Исходный адрес — ИЗ КОЛОНКИ захваченной задачи (`ClaimedTask.
            # url_raw`), а не разбором её `payload`. До Р4 здесь стояла
            # функция `_task_url_raw`, SQL-двойник которой жил в очереди: две
            # копии одного разбора, уже разъезжавшиеся на порядке ключей,
            # пустой строке и не-строковых значениях. Обе сняты — путь
            # сторожа аренды (`DeadTask.url_raw`) и этот путь читают теперь
            # одну и ту же колонку.
            url_raw=task.url_raw,
            source_rules_version=_SOURCE_RULES_VERSION,
            details={
                "task_id": str(task.id),
                "task_kind": task.kind.value,
                # Читается тестами и будущими метриками как признак смерти:
                # текст причины для этого не годится, он для человека. Стоит
                # ФАКТИЧЕСКИЙ статус из `FailResult`, в том числе когда отказ
                # записан не был, — предположение о судьбе задачи в журнал
                # попасть не имеет права.
                "task_status": result.status.value,
                "attempts": task.attempts,
                "error_type": type(error).__name__,
            },
        )
        # Судьба задачи возвращается вызывающему целиком, обеими половинами:
        # `run_once` считает по ней `RoundResult.settled` (задача, ушедшая в
        # повтор, очередь не покинула; отказ, который очередь не приняла, её
        # не двигал вовсе), и пересчитывать порог попыток на своей стороне он
        # не имеет права — иначе `task_max_attempts` сравнивался бы в двух
        # местах и мог бы разъехаться.
        return result

    async def _process_collect_list(
        self, session: AsyncSession, journal: DecisionJournal, queue: TaskQueue, task: ClaimedTask
    ) -> Outcome:
        """Обход источника целиком: разбор ленты плюс наблюдение за источником.

        Разделение на два метода не косметическое. Наблюдение обязано быть
        записано ПО ЛЮБОМУ исходу, включая те, на которых разбор ленты
        заканчивается ранним возвратом (лента не пришла, тело не сохранено):
        базовая линия из одних удачных обходов — систематическая ошибка
        выжившего, она по построению не может показать деградацию, ради
        обнаружения которой заведена. Пока запись стояла бы в конце тела
        разбора, каждый ранний возврат молча уносил бы её с собой.
        """
        counters = _CrawlCounters()
        # Строка реестра читается ОДИН раз на задачу и передаётся дальше: её
        # спрашивают трое (ворота вежливости, наблюдение за источником и версия
        # правил разбора), и три отдельных чтения означали бы три ответа на один
        # вопрос — с окном между ними, в которое куратор правит переопределение.
        source = await self._source_for_task(session, task)
        outcome, result = await self._collect_from_entry_point(
            session, journal, queue, task, source, counters
        )
        await self._record_crawl(session, task, source, outcome, result, counters)
        return outcome

    async def _record_crawl(
        self,
        session: AsyncSession,
        task: ClaimedTask,
        source: Source | None,
        outcome: Outcome,
        result: FetchResult | None,
        counters: _CrawlCounters,
    ) -> None:
        """Наблюдение за источником и его здоровье — В ТОЙ ЖЕ транзакции, что и
        остальные записи задачи (см. докстринг `health`).

        `parse_rules_version` берётся по СВЕЖЕЙ строке реестра
        (`_source_for_task`), а не из слепка в payload: правила разбора
        меняются между постановкой задачи и её исполнением, и наблюдение,
        подписанное старой версией, приписало бы падение полноты не той
        причине.

        Два случая обходятся без строки наблюдения, и оба штатные. Источник
        удалён, пока задача ждала — записывать наблюдение не за кем, а
        `after_task` при этом всё равно зовётся и просто не находит строки:
        отдельная ветка «а вдруг вернётся» была бы догадкой. Задача пришла без
        `crawl_id` — так законно выглядят задачи, поставленные до появления
        планировщика (очередь переживает выкатку) и `Pipeline.enqueue_source`;
        наблюдение без обхода не к чему привязать, но здоровье источника по
        исходу такой задачи пишется наравне со всеми (Р6: по исходу КАЖДОЙ
        задачи).

        `result` бывает `None`, и это не «загрузка не удалась», а «запроса не
        было»: ворота вежливости решают ДО обращения к сети, и тогда у обхода нет
        ни кода ответа, ни длительности. Ноль в этих полях означал бы мгновенный
        пустой ответ — то есть выдуманный замер; наблюдение при этом остаётся,
        потому что обход состоялся и его исход известен.
        """
        health = SourceHealth(session, self._settings)
        crawl_id = _task_crawl_id(task)
        if crawl_id is None or source is None:
            await health.after_task(source_id=task.source_id, outcome=outcome)
            return
        blob = result.blob if result is not None else None
        await health.after_crawl(
            CrawlObservation(
                crawl_id=crawl_id,
                source_id=source.id,
                task_id=task.id,
                outcome=outcome,
                status_code=result.status_code if result is not None else None,
                content_size=blob.size if blob is not None else None,
                content_sha256=blob.sha256 if blob is not None else None,
                elapsed_ms=result.elapsed_ms if result is not None else None,
                links_found=counters.found,
                links_skipped=counters.skipped,
                links_passed_gate=counters.links_passed_gate,
                links_enqueued=counters.links_enqueued,
                schedule_lag_s=_task_schedule_lag_s(task),
                parse_rules_version=source.parse_rules_version,
            )
        )

    async def _previous_accepted_sha256(
        self, session: AsyncSession, url_normalized: str
    ) -> str | None:
        """Сумма тела ПОСЛЕДНЕЙ ПРИНЯТОЙ загрузки этого адреса — единственный
        вход признака `content_unchanged`.

        Признак изменения у нас СВОЙ и независимый от валидаторов сервера
        (Р8): сервер вправе отдавать разный `ETag` на одинаковое содержимое, и
        мы это ВИДИМ и меряем, но не лечим догадкой. Исход при совпадении сумм
        НЕ подменяется на «нового нет»: подмена означала бы, что мы перестали
        разбирать листинг, а разбор — единственное место, где собираются
        ссылки. Если предыдущий проход упал посреди постановки задач, пропуск
        разбора потерял бы недособранные ссылки не на цикл, а навсегда — до
        следующей публикации в ленте. Дорогое направление ошибки.

        Фильтр по исходу обязателен: тело, не прошедшее приёмку, в хранилище не
        попадает вовсе, а `content_sha256` неудачной загрузки пуст — сравнивать
        было бы не с чем и не с чего.
        """
        found = await session.execute(
            select(Fetch.content_sha256)
            .where(
                Fetch.url_normalized == url_normalized,
                Fetch.outcome == Outcome.ACCEPTED,
                Fetch.content_sha256.is_not(None),
            )
            .order_by(Fetch.fetched_at.desc(), Fetch.id.desc())
            .limit(1)
        )
        return found.scalar_one_or_none()

    async def _source_for_task(self, session: AsyncSession, task: ClaimedTask) -> Source | None:
        """Строка реестра ВНУТРИ транзакции задачи — по свежему состоянию, а не
        по слепку в payload.

        Этап 0 намеренно не перечитывал `Source` в транзакции задачи и клал всё
        нужное в `payload`: обработка может идти на другом соединении, для
        которого строка, ещё не закоммиченная тем, кто ставил задачу, попросту
        не существует. Здесь это уже не так — задача выдана `claim()`, то есть
        её постановка закоммичена, — а работать по слепку нельзя: и правила
        разбора, и переопределение `robots.txt` куратором меняются МЕЖДУ
        постановкой и исполнением, и слепок описывал бы вчерашний реестр.

        Отсутствие строки — штатный `None`, а не исключение: источник могли
        удалить, пока задача ждала в очереди, и ронять из-за этого обработку
        значило бы менять удаление источника на потерю пачки задач.
        """
        found = await session.execute(select(Source).where(Source.id == task.source_id))
        return found.scalar_one_or_none()

    async def _robots_allows(
        self,
        journal: DecisionJournal,
        task: ClaimedTask,
        source: Source,
        url_normalized: str | None,
        url_raw: str,
    ) -> RobotsVerdict | None:
        """ЕДИНСТВЕННОЕ место, где спрашивается вердикт ворот и пишется отказ.

        Возвращает вердикт, если идти можно, и `None`, если нельзя, — отказ к
        этому моменту уже записан решением стадии GATE. Стадия существенна:
        `robots_disallowed` — решение ВОРОТ, а не загрузки, и посчитав его
        решением стадии загрузки, мы получили бы приёмочную метрику, которая
        падает ровно оттого, что мы стали вежливее, — то есть метрику,
        подталкивающую вежливость нарушать.

        Все значения `details` берутся ИЗ ВЕРДИКТА и ниоткуда больше. Это не
        экономия на запросе, а устранение окна: между записью кэша и его
        перечиткой другой воркер успевает переписать строку повторным замером
        того же хоста, и в журнал попал бы вид недоступности, к которому этот
        отказ не относится.
        """
        verdict = await self._robots.verdict(url_raw, source)
        if verdict.allowed:
            return verdict
        await journal.record(
            stage=PipelineStage.GATE,
            outcome=Outcome.ROBOTS_DISALLOWED,
            reason=_robots_refusal_reason(verdict),
            source_id=task.source_id,
            url_normalized=url_normalized,
            url_raw=url_raw,
            source_rules_version=_SOURCE_RULES_VERSION,
            details={
                **_robots_details(verdict),
                # Отклонённое переопределение — ФАКТ, а не молчание: куратор,
                # поставивший галочку и не назвавший ни причины, ни имени,
                # обязан увидеть, почему она не подействовала. Условие берётся
                # у ворот (`override_is_signed`), а не пересчитывается здесь:
                # две копии одного правила разошлись бы молча.
                "robots_override_rejected": (
                    source.robots_override and not override_is_signed(source)
                ),
            },
        )
        return None

    async def _record_missing_source(
        self, journal: DecisionJournal, task: ClaimedTask, url_raw: str
    ) -> Outcome:
        """Строки реестра нет, а задача есть. Молча пропустить нельзя: без неё
        неизвестно ни переопределение `robots.txt`, ни версия правил разбора, то
        есть решение принимать не из чего.

        Судьбу задачи решает ТАБЛИЦА исходов (Р5), а не эта ветка: исход
        `source_rules_failed` лежит в группе «извлечь не удалось» и возвращает
        задачу в очередь, пока не исчерпаны попытки, — после чего она умирает с
        записью о смерти. Закрыть задачу здесь своим `complete()` значило бы
        завести ВТОРОЕ место, решающее судьбу задачи, и первое же изменение
        таблицы разошлось бы с ним молча.

        `source_id` записи — `NULL`, а не идентификатор из задачи: внешний ключ
        журнала указывает на реестр, которого в этот момент нет.
        """
        await journal.record(
            stage=_TASK_STAGES[task.kind],
            outcome=Outcome.SOURCE_RULES_FAILED,
            reason=(
                f"источника {task.source_id} нет в реестре: решать по нему нечем — "
                "ни переопределения robots.txt, ни правил разбора"
            ),
            source_id=None,
            url_normalized=task.url_normalized,
            url_raw=url_raw,
            source_rules_version=_SOURCE_RULES_VERSION,
            details={"task_id": str(task.id), "task_kind": task.kind.value},
        )
        return Outcome.SOURCE_RULES_FAILED

    async def _collect_from_entry_point(
        self,
        session: AsyncSession,
        journal: DecisionJournal,
        queue: TaskQueue,
        task: ClaimedTask,
        source: Source | None,
        counters: _CrawlCounters,
    ) -> tuple[Outcome, FetchResult | None]:
        """Обходит ленту источника и возвращает исход, решающий СУДЬБУ ЗАДАЧИ
        обхода (`run_once` спрашивает у него `closes_the_task`), вместе с
        итогом загрузки самой точки входа — из него наблюдение берёт код
        ответа, объём и хэш тела. `None` вместо итога означает, что запроса не
        было вовсе: ворота решили раньше сети.

        Исход — тот, с которым загрузилась сама точка входа. Лента, ответившая
        503, обязана дать повтор: до маршрутизации таблицей источник в этом
        случае закрывался через `complete()` и не опрашивался до следующего
        планового обхода — одна сетевая ошибка стоила ему целого цикла.

        Про АДРЕС здесь не спрашивается ничего, и это граница, а не упущение
        (см. `domain.outcomes.closes_the_address` и сторож
        `test_no_outcome_at_all_closes_the_address_of_an_entry_point`): 25-й
        исход «нового нет» (задача 9) ляжет в группу «материал оказался не тем»
        и по формуле закроет адрес — спрошенная здесь, она означала бы
        источник, обойдённый ровно один раз в жизни.
        """
        entry_point_url = str(task.payload["entry_point_url"])
        crawl_id = _task_crawl_id(task)
        entry_point_normalized = normalize_url(entry_point_url)
        if source is None:
            return await self._record_missing_source(journal, task, entry_point_url), None

        # ВОРОТА ВЕЖЛИВОСТИ ДО ЗАПРОСА, а не после ответа. Иначе запрет
        # узнавался бы постфактум — ровно та болезнь предшественника, из-за
        # которой пятнадцать доменов отвечали отказом в каждом из 127 циклов.
        verdict = await self._robots_allows(
            journal,
            task,
            source,
            entry_point_normalized.value if entry_point_normalized is not None else None,
            entry_point_url,
        )
        if verdict is None:
            # Отказ уже записан решением стадии GATE. Строки слоя загрузок нет и
            # быть не должно: она означала бы попытку, которой не было.
            return Outcome.ROBOTS_DISALLOWED, None

        # `url_normalized` в схеме NOT NULL, а нормализация может не состояться
        # (точка входа с неподдерживаемой схемой, битый адрес в реестре). Тогда
        # ключом становится адрес КАК ЕСТЬ: ключ похуже несравнимо лучше
        # отсутствующего. Одно значение на троих — строку слоя загрузок, строку
        # валидаторов и запись журнала: три отдельных выражения разъехались бы
        # молча, и разъехались бы в ключе, по которому валидатор ищется.
        entry_point_key = (
            entry_point_normalized.value if entry_point_normalized is not None else entry_point_url
        )

        # УСЛОВНЫЙ ЗАПРОС — то, ради чего вся задача. Валидаторы прошлого
        # ответа читаются ДО запроса и уезжают в заголовки; их отсутствие
        # (адрес запрашивается впервые, сервер их не называет вовсе — 20 из 60
        # источников подмножества) означает обычный безусловный запрос.
        validators = HttpValidatorRepository(session)
        stored = await validators.get(entry_point_key)
        result = await self._downloader.fetch(entry_point_url, stored)

        # Сумма тела ПРЕДЫДУЩЕЙ ПРИНЯТОЙ загрузки того же адреса — читается
        # ДО того, как в базу ляжет строка нынешней, иначе «предыдущей» стала
        # бы она сама. Служит признаку `content_unchanged` ниже.
        previous_sha256 = await self._previous_accepted_sha256(session, entry_point_key)

        # Строка слоя загрузок пишется и здесь, на стадии COLLECT, — тем же
        # набором полей, что и на стадии FETCH_PAGE (аудит этапа 0, находка
        # 5.1). Раньше при успешной загрузке ленты тело попадало в хранилище
        # копий, а ссылаться на него было нечему: `final_url`, `status_code`,
        # `response_headers`, `elapsed_ms`, `fetched_at`, `cascade_step` —
        # всё, что решение Р4 требует хранить рядом с телом, — для лент не
        # сохранялось нигде. Единственным следом оставалась запись журнала, в
        # которой стоит адрес ИЗ РЕЕСТРА: переезд точки входа на другой адрес
        # (урок §3.5) по данным не восстанавливался, а слой загрузок был слеп
        # к целой стадии — на редко публикующем источнике вплоть до всех
        # запросов разом.
        #
        # Пишется ВСЕГДА, до и независимо от исхода, — ровно как в
        # `_process_fetch_page`: слой загрузок хранит попытки, а не успехи,
        # и `elapsed_ms` неудавшейся загрузки ленты для здоровья источника
        # значит не меньше удавшейся.
        fetch_row = _fetch_row(
            source_id=task.source_id,
            url_normalized=entry_point_key,
            result=result,
        )
        session.add(fetch_row)
        await session.flush()

        await journal.record(
            stage=PipelineStage.COLLECT,
            outcome=result.outcome,
            reason=_fetch_reason(result, subject="точка входа источника"),
            source_id=task.source_id,
            url_normalized=entry_point_normalized.value if entry_point_normalized else None,
            url_raw=entry_point_url,
            source_rules_version=_SOURCE_RULES_VERSION,
            details={
                **_robots_details(verdict),
                **_content_unchanged_details(result, previous_sha256),
            },
        )
        if result.outcome is Outcome.NOT_MODIFIED:
            # «Нового нет»: тело не скачивалось вовсе, разбирать нечего.
            # Валидаторы всё равно обновляются — RFC 9110 §15.4.5 разрешает
            # серверу прислать в 304-ответе новый `ETag`, и потерять его значило
            # бы получить на следующем обходе полное тело. Постановки задач
            # здесь нет, поэтому «после разбора листинга» тут вырождается в
            # «сразу»: терять нечего, хвоста листинга не существует.
            await _store_validators(
                validators, entry_point_key, result, task, fetch_row, previous=stored
            )
            # Счётчики ссылок остаются `None` — до подсчёта не дошли (см. ниже).
            return result.outcome, result
        if result.outcome is not Outcome.ACCEPTED or result.blob is None:
            # Счётчики ссылок остаются `None`: до подсчёта не дошли. Ноль
            # означал бы «листинг не дал ни одной ссылки» — совсем другое
            # состояние источника, и различить их потом будет нечем.
            return result.outcome, result

        content = await self._blobs.get(result.blob.sha256)
        collected = collect_feed(content, result.final_url)
        counters.count_entries(collected)
        await self._journal_skipped_entries(journal, task, collected, entry_point_url, verdict)

        # Дедупликация ВНУТРИ одного прохода — по множеству в памяти (ответ 1,
        # пункт 3): одна лента может содержать две записи с одним
        # нормализованным адресом (например, тот же адрес с меткой рассылки в
        # параметрах), а публикации, по которой ворота ниже узнали бы дубль,
        # в этот момент ещё нет ни у одной из них — она появится только после
        # выполнения задачи FETCH_PAGE. Без множества обе записи встали бы в
        # очередь и обе были бы скачаны.
        seen_in_this_pass: set[str] = set()

        for entry in collected.entries:
            # RawItem пишется ВСЕГДА, вне зависимости от исхода ворот —
            # это сырая запись факта «мы это видели» (см. models/raw_item.py),
            # а не решение о том, стоит ли её обрабатывать дальше.
            #
            # `id` задаётся здесь, а не колоночным default'ом при вставке
            # (аудит этапа 0, находка 6.2): он нужен ниже, в payload задачи
            # FETCH_PAGE, ДО того как строка попадёт в базу, — иначе пришлось
            # бы делать `flush()` на каждую запись ленты ради одного значения.
            raw_item_id = uuid.uuid4()
            session.add(
                RawItem(
                    id=raw_item_id,
                    source_id=task.source_id,
                    kind=RawItemKind.FEED_ENTRY,
                    url_raw=entry.url_raw,
                    url_normalized=entry.url_normalized,
                    payload=entry.payload,
                )
            )

            # Ворота спрашивают о РЕШЕНИИ, а не о СВИДЕТЕЛЬСТВЕ (сверка 3.1,
            # ответ 1). Раньше здесь стоял запрос к `raw_item` — «эта ссылка
            # уже появлялась в листинге», — но `raw_item` пишется всегда, до
            # и независимо от того, чем кончится загрузка: одна временная
            # сетевая ошибка (503, таймаут, ограничение частоты) навсегда
            # выбрасывала публикацию, потому что на следующем обходе адрес
            # уже «известен» и отклоняется как дубль. `raw_item` — сырой
            # слой, запись факта появления ссылки; вопрос ворот другой:
            # «мы уже разобрались с этим адресом окончательно?» Ответ на него
            # живёт в `publication`, и только у исходов, ЗАКРЫВАЮЩИХ АДРЕС
            # (см. `_ADDRESS_CLOSING_OUTCOMES`): публикация с исходом групп 3-4
            # означает «адрес ещё не разобран», и адрес ставится в очередь
            # заново. Проверка исхода дублирует условие, при котором
            # публикация вообще создаётся (см. `_process_fetch_page`), — это
            # намеренно: публикацию может создать и другой путь (более
            # поздний этап, ручной ввод), а инвариант ворот не должен
            # зависеть от чужой дисциплины.
            reason: str | None = None
            if entry.url_normalized in seen_in_this_pass:
                reason = "адрес уже встречался в этой же ленте на этом проходе"
            elif await self._is_settled(session, entry.url_normalized):
                reason = "адрес уже разобран: на полке есть публикация с терминальным исходом"
            seen_in_this_pass.add(entry.url_normalized)

            if reason is not None:
                await journal.record(
                    stage=PipelineStage.GATE,
                    outcome=Outcome.DUPLICATE_BY_URL,
                    reason=reason,
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    url_raw=entry.url_raw,
                    source_rules_version=_SOURCE_RULES_VERSION,
                )
                continue

            entry_host = normalize_url(entry.url_normalized)
            # Исходный адрес, ДОСТРОЕННЫЙ от финального адреса ленты, — тот же
            # самый, что уезжает в `payload` ниже. Два места, одно значение:
            # колонка `task.url_raw` — ключ записи о смерти задачи (её читают
            # оба пути — сторож аренды и `fail()`), а `payload` остаётся
            # соглашением конвейера с самим собой (`_process_fetch_page`).
            request_url = urljoin(result.final_url, entry.url_raw)

            # ВТОРОЕ место, где спрашиваются ворота вежливости, — постановка.
            # Запрещённый адрес не имеет права занимать очередь: разрешённым от
            # лежания в ней он не станет. Двойной записи в журнал при этом не
            # возникает — адрес, отсеянный здесь, задачи не порождает, а адрес,
            # ставший запрещённым уже после постановки, запишется один раз,
            # перед самим запросом.
            #
            # Ворота стоят ДО `counters.passed_gate`, и это решение, а не
            # порядок строк: «прошёл ворота» здесь значит «адрес — новый
            # материал, за которым мы имеем право идти». Запрет владельца сайта
            # — не наша внутренняя экономия (в отличие от пропуска постановки
            # по Р4), он виден в базовой линии источника как разрыв между
            # `links_found` и `links_passed_gate`, и это правда о нём.
            if (
                await self._robots_allows(journal, task, source, entry.url_normalized, request_url)
                is None
            ):
                continue

            # Ворота пройдены: адрес — НОВЫЙ материал. Это свойство ИСТОЧНИКА,
            # и оно считается отдельно от того, поставили ли мы задачу
            # (`counters.enqueued` ниже): постановку мог пропустить Р4, и
            # засчитав такой пропуск сюда, мы записали бы нашу внутреннюю
            # экономию в деградацию источника.
            counters.passed_gate += 1

            queued = await queue.enqueue(
                TaskSpec(
                    kind=TaskKind.FETCH_PAGE,
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    host=entry_host.host if entry_host is not None else None,
                    # В payload кладётся адрес, по которому реально уйдёт
                    # запрос (см. `_process_fetch_page`), поэтому он обязан
                    # быть абсолютным: `CollectedEntry.url_raw` — ссылка из
                    # ленты КАК ЕСТЬ, и она бывает относительной (абсолютной
                    # `collect_feed` делает только нормализованную форму).
                    # База — ФИНАЛЬНЫЙ адрес загрузки ленты, тот же, от
                    # которого достраивался `url_normalized` (урок §3.5:
                    # достройка от адреса конфигурации теряла поддомен и
                    # превращала все ссылки в 404). Нормализация при этом НЕ
                    # применяется — она функция сравнения, см. ниже.
                    #
                    # `raw_item_id` едет здесь же (аудит этапа 0, находка 6.2):
                    # публикацию создаёт ДРУГАЯ задача в ДРУГОЙ транзакции, и
                    # связать её с сырьём постфактум нечем — совпадение
                    # `url_normalized` не тождество (одна ссылка приходит из
                    # разных источников и обходов, строк сырья на один адрес
                    # бывает несколько). Строка сырья и эта задача коммитятся
                    # одной транзакцией, поэтому к моменту, когда задача будет
                    # выдана, строка уже есть — FK выполним.
                    payload={
                        "url_raw": request_url,
                        "raw_item_id": str(raw_item_id),
                        # Обход, породивший эту страницу. Едет в
                        # `fetch.crawl_id` (см. `_process_fetch_page`): без
                        # него «доля принятых публикаций от числа скачанных»
                        # считалась бы по календарному окну, то есть смешивала
                        # бы обходы разных дней и разных версий правил разбора.
                        # `None` не кладётся вовсе — задача старой формы
                        # отличается от задачи с пустым обходом.
                        **({"crawl_id": str(crawl_id)} if crawl_id is not None else {}),
                    },
                    url_raw=request_url,
                )
            )
            if queued is not None:
                counters.enqueued += 1
            if queued is None:
                # Живая задача на этот адрес уже стоит (Р4). Это РЕШЕНИЕ
                # ворот, и оно обязано попасть в журнал: журнал ведётся по
                # УВИДЕННЫМ адресам, а не по поставленным задачам, и молчание
                # здесь сделало бы повторный обход листинга невидимым — ровно
                # та слепота, из-за которой у предшественника полнота сбора
                # ссылок была 21,4%.
                #
                # Проверка `seen_in_this_pass` выше остаётся и срабатывает
                # раньше: у неё своя, более точная причина («адрес уже
                # встречался в этой же ленте»). Индекс — ВТОРАЯ линия, та, что
                # держит инвариант между разными проходами и разными
                # воркерами, где множества в памяти одного прохода нет.
                await journal.record(
                    stage=PipelineStage.GATE,
                    outcome=Outcome.DUPLICATE_BY_URL,
                    reason="живая задача на этот адрес уже стоит",
                    source_id=task.source_id,
                    url_normalized=entry.url_normalized,
                    url_raw=entry.url_raw,
                    source_rules_version=_SOURCE_RULES_VERSION,
                )

        # ВАЛИДАТОРЫ ПИШУТСЯ ЗДЕСЬ — в той же транзакции, что и постановка
        # задач по собранным ссылкам, и ПОСЛЕ неё. Это не оформление, а защита
        # от дорогой дыры: падение посреди разбора листинга откатывает валидатор
        # вместе с задачами, следующий опрос уходит без условных заголовков,
        # получает 200 и пересобирает всё. Валидатор, записанный раньше
        # постановки (или своей транзакцией), превратил бы любое падение посреди
        # прохода в безвозвратную потерю хвоста листинга: следующий опрос
        # получил бы 304 и не стал бы разбирать ленту вовсе — а недособранные
        # ссылки теряются не на цикл, а до следующей публикации в ленте.
        await _store_validators(
            validators, entry_point_key, result, task, fetch_row, previous=stored
        )
        return result.outcome, result

    async def _journal_skipped_entries(
        self,
        journal: DecisionJournal,
        task: ClaimedTask,
        collected: CollectionResult,
        entry_point_url: str,
        verdict: RobotsVerdict,
    ) -> None:
        """Пропуски разбора — в журнал решений, КАЖДЫЙ под своим исходом.

        Одной записью на всё было нельзя: пропуски разной природы попадают в
        разные группы, а группа решает, попадёт ли запись в
        `generic_outcome_share` — метрику с приёмочным порогом 1%. Померено:
        лента, у которой дат нет конструктивно, при записи всех пропусков
        обобщённым исходом даёт долю обобщённых 1.0000 на ровном месте, при
        нынешнем распределении — 0.0000, а здоровье источника не шевелится ни
        в том, ни в другом случае (пропуск — строка ЖУРНАЛА, а здоровье
        пишется ИСХОДОМ ЗАДАЧИ, который остаётся `accepted`).

        Причины, у которых в словаре исходов нет своего имени, объединяются в
        ОДНУ запись под общим исходом (см. `_SKIP_JOURNAL_OUTCOME`): у них
        общая природа — материал потерян, идти по нему некуда, — и разбивка по
        ним живёт в тексте причины и в `links_skipped` наблюдения.

        Причины, помеченные `None`, не журналируются вовсе. Это не молчание:
        они целиком видны в наблюдении за источником, а запись о них в журнал
        означала бы решение о материале, которого никто не принимал.
        """
        by_outcome: dict[Outcome, dict[str, int]] = {}
        for reason in SkipReason:
            count = collected.skipped.get(reason, 0)
            outcome = _SKIP_JOURNAL_OUTCOME.get(reason)
            if not count or outcome is None:
                continue
            by_outcome.setdefault(outcome, {})[reason] = count
        for outcome, reasons in by_outcome.items():
            await journal.record(
                stage=PipelineStage.COLLECT,
                outcome=outcome,
                # Причина собирается ИЗ СЛОВАРЯ — числом и перечислением
                # причин: терять разбор по причинам ровно в том сообщении, ради
                # которого он и заводится, было бы смешно. Ключи те же самые,
                # что уезжают в наблюдение (`counters.skipped`), — один
                # источник на двух потребителей, а не два похожих списка.
                reason=_skipped_reason(reasons),
                source_id=task.source_id,
                url_normalized=None,
                url_raw=entry_point_url,
                source_rules_version=_SOURCE_RULES_VERSION,
                # Основание, по которому мы вообще пошли за этим листингом, — у
                # КАЖДОГО решения стадии COLLECT, а не только у самой загрузки:
                # «на каком основании мы туда пошли» — вопрос об обходе, и запись
                # о пропущенных записях ленты принадлежит тому же обходу.
                details=_robots_details(verdict),
            )

    async def _is_settled(self, session: AsyncSession, url_normalized: str) -> bool:
        """Разобран ли адрес окончательно — есть ли публикация с исходом,
        закрывающим адрес. Это и есть предикат ворот (см. вызов выше).

        Фильтр по `_ADDRESS_CLOSING_OUTCOMES` НЕ избыточен, хотя и выглядит таковым:
        живого пути к нетерминальной публикации сегодня нет (его закрывает
        тот же вопрос `closes_the_address` в `_process_fetch_page`), но схема такую строку
        принимает молча — CHECK на `publication.outcome` перечисляет весь
        словарь исходов, а не только терминальные, — и создать её может любой
        другой путь (более поздний этап, ручной ввод, ремонтный скрипт). Как
        только строка появилась, предикат без фильтра отвечает True, ворота
        выдают `duplicate_by_url`, а `upsert` с его `DO NOTHING` переписать
        её уже не может: адрес закрыт навсегда и молча. Это ровно дефект 3.1
        сверки, один раз уже стоивший потерянных статей.

        Снятие фильтра роняет
        `tests/pipeline/test_gate_and_request_address.py::
        test_the_gate_predicate_closes_an_address_only_on_a_terminal_outcome`
        — тест кладёт нетерминальную публикацию напрямую через репозиторий,
        поэтому проверяет предикат сам по себе, а не в композиции с соседним
        стражем.
        """
        settled = await session.execute(
            select(Publication.id)
            .where(
                Publication.url_normalized == url_normalized,
                Publication.outcome.in_(_ADDRESS_CLOSING_OUTCOMES),
            )
            .limit(1)
        )
        return settled.scalar_one_or_none() is not None

    async def _process_fetch_page(
        self, session: AsyncSession, journal: DecisionJournal, task: ClaimedTask
    ) -> Outcome:
        """Скачивает одну страницу и возвращает исход, решающий СУДЬБУ ЗАДАЧИ
        (`run_once` спрашивает у него `closes_the_task`).

        Здесь же — и единственный на весь конвейер вопрос об АДРЕСЕ
        (`closes_the_address`): полка получает строку только тогда, когда
        вердикт о СТРАНИЦЕ вынесен. Два вопроса расходятся ровно на
        `TERMINAL_DESPITE_GROUP`: 404 закрывает задачу (повторять нечего), но
        публикации не создаёт — иначе на полке оказалась бы пустышка с чужим
        исходом и пустым `content_sha256`, которую `upsert` со своим
        `DO NOTHING` переписать не может.
        """
        url = task.url_normalized
        if url is None:
            # Контракт очереди это гарантирует (FETCH_PAGE всегда ставится
            # с url_normalized — см. `_process_collect_list` выше), но
            # mypy об этом не знает; узкое исключение вместо молчаливого
            # пропуска некорректной задачи.
            raise ValueError(f"задача FETCH_PAGE {task.id} без url_normalized")
        url_raw = str(task.payload.get("url_raw", url))

        source = await self._source_for_task(session, task)
        if source is None:
            return await self._record_missing_source(journal, task, url_raw)

        # ВОРОТА ВЕЖЛИВОСТИ ДО ЗАПРОСА. Отсев при постановке (см.
        # `_collect_from_entry_point`) эту проверку не заменяет и заменить не
        # может: между постановкой и исполнением проходит время, за которое хост
        # успевает и запретить раздел, и перестать отвечать. Отсев экономит
        # очередь, эта проверка держит инвариант «ни один запрос в чужую сеть не
        # уходит без вердикта ворот».
        verdict = await self._robots_allows(journal, task, source, url, url_raw)
        if verdict is None:
            # Здоровье пишется и здесь: Р6 требует его по исходу КАЖДОЙ задачи,
            # а `robots_disallowed` в таблице влияния помечен «источник не
            # отвечал» (мы туда не ходили) и растит счётчик неудач.
            await SourceHealth(session, self._settings).after_task(
                source_id=task.source_id, outcome=Outcome.ROBOTS_DISALLOWED
            )
            return Outcome.ROBOTS_DISALLOWED

        # В сеть уходит ИСХОДНЫЙ адрес, не нормализованный (сверка 3.2,
        # ответ 2). §4 плана требует нормализовать «до любых сравнений» —
        # про сравнения, не про адрес запроса: `normalize_url` принудительно
        # переписывает схему на https, снимает завершающий слэш, выбрасывает
        # параметры вроде `ref` и переупорядочивает остальные, то есть
        # сознательно теряет информацию ради сравнимости. Точка входа
        # источника запрашивается по исходному адресу с самого начала
        # (см. `_process_collect_list`) — теперь конвейер симметричен.
        # `url_normalized` остаётся ключом дедупликации и значением
        # `Fetch.url_normalized`; перенаправление, если исходный адрес на
        # него ответит, фиксируется в `Fetch.final_url`.
        result = await self._downloader.fetch(url_raw)

        fetch_row = _fetch_row(
            source_id=task.source_id,
            url_normalized=url,
            result=result,
            # Обход, чьей страницей является эта загрузка, — из payload задачи,
            # читаемого защитно: задачи, поставленные до появления обходов,
            # законно приходят без него (очередь переживает выкатку), и `None`
            # здесь означает «страница не принадлежит обходу», а не ошибку.
            crawl_id=_task_crawl_id(task),
        )
        session.add(fetch_row)
        await session.flush()

        # Здоровье источника — по исходу КАЖДОЙ задачи (Р6), а не только
        # обхода: страница, стабильно отвечающая 403, говорит о том, что нас
        # перестали пускать, ровно столько же, сколько молчащий листинг.
        # Наблюдения здесь не пишется: базовая линия ведётся ПО ОБХОДАМ ТОЧКИ
        # ВХОДА, а строка на каждую страницу завела бы второй слой загрузок
        # рядом с `fetch`, где эти же данные уже лежат. Следствие названо
        # прямо: `consecutive_failures` растёт и от страничных задач, а
        # `failure_ratio` их не видит вовсе — два числа про разное (разбор в
        # докстринге `health`).
        await SourceHealth(session, self._settings).after_task(
            source_id=task.source_id, outcome=result.outcome
        )

        await journal.record(
            stage=PipelineStage.FETCH,
            outcome=result.outcome,
            reason=_fetch_reason(result, subject="страница"),
            source_id=task.source_id,
            url_normalized=url,
            url_raw=url_raw,
            source_rules_version=_SOURCE_RULES_VERSION,
            details=_robots_details(verdict),
        )

        if not closes_the_address(result.outcome):
            # Неудачная загрузка НЕ создаёт строку на полке (ответ 1, пункт 2):
            # исходы групп «взять не удалось» и «извлечь не удалось» — не
            # решение об адресе, а сообщение о том, что решения пока нет.
            # Сюда же попадают 404 и «запрещено robots.txt»: они закрывают
            # ЗАДАЧУ, но вердикта о материале не выносят, и по таблице
            # маршрутизации адрес не закрывают (`TERMINAL_DESPITE_GROUP`).
            # Строка `fetch` и запись в журнале выше сохраняют факт попытки
            # целиком, так что не теряется ничего; полка хранит материал, а
            # не следы неудач. Попутно это обезвреживает `DO NOTHING` в
            # `upsert`: строки-пустышки с чужим исходом и пустым
            # `content_sha256`, которую нельзя переписать и которая навсегда
            # закрывала бы адрес для ворот, больше не возникает.
            return result.outcome

        repo = PublicationRepository(session)
        await repo.upsert(
            source_id=task.source_id,
            url_normalized=url,
            url_raw=url_raw,
            outcome=result.outcome,
            raw_item_id=_task_raw_item_id(task),
            fetch_id=fetch_row.id,
            content_sha256=result.blob.sha256 if result.blob is not None else None,
        )
        return result.outcome


async def record_task_death(
    session: AsyncSession, journal: DecisionJournal, dead: DeadTask, *, max_attempts: int
) -> None:
    """Решение о СУДЬБЕ ЗАДАЧИ: попытки исчерпаны, задача больше не будет
    выполнена. Общая запись для ОБОИХ путей смерти — `fail()`, вернувшего
    `DEAD` (этот модуль), и `ReapResult.dead` сторожа аренды
    (`maintenance.Maintenance`).

    ФУНКЦИЯ МОДУЛЯ, а не метод `Pipeline`, ровно поэтому: у обслуживания нет
    ни конвейера, ни его сессии — оно открывает свою и получает готовые
    `DeadTask` в `ReapResult.dead`. Метод, требующий `Pipeline`, ему просто
    нечем позвать, и второй, «своей» записи о смерти здесь заводить нельзя:
    два места, пишущие о смерти задачи, разъедутся молча — и разъедутся в
    журнале, по которому считаются приёмочные метрики. `max_attempts`
    передаётся параметром по той же причине: настройки у обслуживания свои, а
    порог, попадающий в текст причины, обязан быть тем же, каким его применила
    очередь.

    Вход единственный — `DeadTask`, и второй сигнатуры у этой функции не
    существует. Путь `fail()` строит `DeadTask` сам (`_dead_task_of`) из того,
    что уже держит в руках; путь обслуживания получает его от очереди. Общей
    эта запись может быть только по общему входу.

    Стадия — `QUEUE`, не стадия задачи: разбор причины — в докстринге
    `journal.PipelineStage.QUEUE`. Коротко: величина «попыток на страницу»
    (Р9) считается по решениям СТАДИИ ЗАГРУЗКИ, и та же неудачная попытка
    попала бы в её счёт дважды — как отказ загрузки и как смерть задачи.
    Стадия НЕ выводит эту запись из метрик: доля обобщённых исходов видит
    её наравне со всеми остальными, и это решение, а не забытый фильтр
    (см. `metrics.generic_outcome_share`).

    Исход — ПОСЛЕДНИЙ ИЗВЕСТНЫЙ исход задачи, а не выдуманный новый:
    задача, пять раз подряд получившая «источник не отвечает», так и
    записывается — и в доле обобщённых исходов она честно ничего не
    поднимает, добавляя одну строку с названным исходом в знаменатель.
    `UNKNOWN_FAILURE` ставится ТОЛЬКО при `dead.last_outcome is None` —
    когда задача умерла по истечении аренды, ни разу не сообщив, что с ней
    случилось; там он честен, и долю он законно поднимает: зависший
    обработчик — ровно тот случай, ради которого метрика заведена.
    Поставленный же на месте ИЗВЕСТНОГО исхода, он соврал бы про задачу, о
    которой нам как раз всё известно, — отсюда условие, а не умолчание.

    `session` в подписи — та транзакция, в которой запись обязана
    оказаться; `journal` вызывающий строит поверх неё сам (у обслуживания
    сессия своя, не сессия круга). Телом функции `session` не используется —
    журнал уже связан с ней вызывающим и сам делает `flush()`, — но параметр
    назван в «Интерфейсах» и оставлен намеренно: он называет владельца
    транзакции, а журнал, собранный на чужой сессии, закоммитился бы не с тем
    `fail()`, ради которого пишется.
    """
    await journal.record(
        stage=PipelineStage.QUEUE,
        outcome=(dead.last_outcome if dead.last_outcome is not None else Outcome.UNKNOWN_FAILURE),
        reason=(
            f"попытки исчерпаны ({dead.attempts} из "
            f"{max_attempts}), задача больше не будет выполнена"
        ),
        source_id=dead.source_id,
        url_normalized=dead.url_normalized,
        url_raw=dead.url_raw,
        source_rules_version=_SOURCE_RULES_VERSION,
        details={
            "task_id": str(dead.id),
            "task_kind": dead.kind.value,
            "attempts": dead.attempts,
            # Признак смерти для тестов и будущих метрик — отдельное поле,
            # а не текст причины: причина для человека.
            "task_status": TaskStatus.DEAD.value,
        },
    )


async def _store_validators(
    repository: HttpValidatorRepository,
    url_normalized: str,
    result: FetchResult,
    task: ClaimedTask,
    fetch_row: Fetch,
    *,
    previous: Validators | None,
) -> None:
    """Записывает валидаторы адреса по итогу ответа — если ответ их принёс.

    ОТВЕТ БЕЗ ВАЛИДАТОРОВ НЕ СОЗДАЁТ СТРОКИ ВОВСЕ, и это не оптимизация:
    CHECK `ck_http_validator_not_empty` запрещает строку из двух `NULL`,
    поэтому безусловная вставка на таком ответе дала бы не пустую строку, а
    `IntegrityError` — то есть падение задачи по вине ограничения,
    поставленного ради чистоты данных. Ответ без обоих заголовков — законное
    поведение сервера: 20 из 60 источников подмножества не отдают ни `ETag`,
    ни `Last-Modified`, и для них экономия не работает вовсе. Сторож —
    `test_a_response_without_any_validators_stores_no_row`.

    ПОЛНЫЙ ОТВЕТ ЗАМЕЩАЕТ, 304 ДОПОЛНЯЕТ. Ответ 200 несёт валидаторы текущего
    представления целиком, поэтому записывается как есть: сервер, переставший
    отдавать `Last-Modified`, его и не имеет. Ответ 304 несёт только то, что
    сервер решил повторить (RFC 9111 §4.3.4: хранимые заголовки ОБНОВЛЯЮТСЯ
    пришедшими, а не заменяются на них), и стереть по нему прежний
    `Last-Modified` значило бы ослабить следующий условный запрос ответом,
    который как раз подтвердил, что ничего не изменилось.

    Строка, оставшаяся от адреса без валидаторов в ответе, намеренно НЕ
    удаляется: удаление означало бы, что один странный ответ стирает рабочий
    валидатор. Устаревший валидатор безопасен — сервер, который его больше не
    выдаёт, ответит на него полным телом.
    """
    fresh = (
        Validators(
            etag=result.etag if result.etag is not None else previous.etag,
            last_modified=(
                result.last_modified if result.last_modified is not None else previous.last_modified
            ),
        )
        if result.outcome is Outcome.NOT_MODIFIED and previous is not None
        else Validators(etag=result.etag, last_modified=result.last_modified)
    )
    if fresh.etag is None and fresh.last_modified is None:
        return
    await repository.store(
        url_normalized=url_normalized,
        validators=fresh,
        source_id=task.source_id,
        fetch_id=fetch_row.id,
    )


def _content_unchanged_details(result: FetchResult, previous_sha256: str | None) -> dict[str, Any]:
    """Признак «тело то же, что в прошлый принятый раз» — в `details` решения
    стадии COLLECT.

    Ключ появляется ТОЛЬКО там, где вопрос имеет смысл: тело пришло и было
    принято. У ответа 304 тела нет вовсе, у неудачной загрузки — нечего
    сравнивать, и `false` там означал бы «содержимое изменилось», то есть
    отвечал бы на незаданный вопрос. Метрика задачи 11 считает долю по тем
    решениям, где ключ есть.

    Это НАШ признак изменения, независимый от `ETag` сервера: доля ответов,
    у которых валидатор сменился, а тело нет, — материал для разговора с
    источником, а не повод угадывать исход.
    """
    if result.blob is None:
        return {}
    return {
        "content_unchanged": previous_sha256 is not None and previous_sha256 == result.blob.sha256
    }


def _fetch_row(
    *,
    source_id: uuid.UUID | None,
    url_normalized: str,
    result: FetchResult,
    crawl_id: uuid.UUID | None = None,
) -> Fetch:
    """Строка слоя загрузок по итогу одной попытки — ОДНА на обе стадии.

    Общий конструктор, а не два одинаковых списка полей на COLLECT и
    FETCH_PAGE (аудит этапа 0, находка 5.1): именно расхождение двух стадий
    и было дефектом — у одной набор полей был полным, у другой строки не было
    вовсе. Пока набор один на обе, разъехаться им нечем.

    Ни одно поле здесь не необязательно, хотя схема почти всё разрешает
    оставить пустым (находка 7.5): `response_headers` — единственное место,
    где живут `etag`/`last-modified`/`content-type` ответа, а на них строится
    условный GET этапа 1, которым держится приёмочный порог `refetch_ratio`;
    `cascade_step` — единственный признак, каким шагом каскада получено тело;
    `elapsed_ms` — единственный источник для здоровья источника. Их нельзя
    переснять позже: страницы меняются.

    `crawl_id` — единственное поле с умолчанием, и умолчание это `None`
    осознанно: загрузка САМОЙ ТОЧКИ ВХОДА обходу не помечается. Она уже описана
    строкой наблюдения (`source_observation`: код ответа, объём, хэш,
    длительность), и пометив её ещё и здесь, мы удвоили бы знаменатель величины
    «доля принятых публикаций от числа скачанных за обход» — она про СТРАНИЦЫ,
    а листинг публикацией не становится никогда.
    """
    return Fetch(
        source_id=source_id,
        crawl_id=crawl_id,
        url_normalized=url_normalized,
        final_url=result.final_url,
        status_code=result.status_code,
        response_headers=result.headers,
        content_sha256=result.blob.sha256 if result.blob is not None else None,
        content_size=result.blob.size if result.blob is not None else None,
        elapsed_ms=result.elapsed_ms,
        cascade_step=result.cascade_step,
        outcome=result.outcome,
    )


def _short_error(error: Exception) -> str:
    """Первая строка сообщения исключения, обрезанная до `_MAX_ERROR_CHARS`.
    Пустое сообщение (`raise OSError()`) заменяется на «без сообщения»:
    `DecisionJournal.record` отклоняет пустую причину, а причина собирается
    из этой строки."""
    message = str(error).strip().splitlines()
    first = message[0].strip() if message else ""
    if not first:
        return "без сообщения"
    if len(first) > _MAX_ERROR_CHARS:
        return first[:_MAX_ERROR_CHARS] + "…"
    return first


def _dead_task_of(task: ClaimedTask, outcome: Outcome) -> DeadTask:
    """`DeadTask` для задачи, которую только что похоронил НАШ `fail()`.

    Существует ровно потому, что вход у `record_task_death` один и второй
    сигнатуры у неё нет (см. её докстринг): у пути `fail()` на руках
    `ClaimedTask`, у пути обслуживания — готовый `DeadTask` из
    `ReapResult.dead`, и сводит их эта функция, а не развилка внутри записи.

    Всё берётся из захваченной задачи, ничего не перечитывается из БД:
    `attempts` — число попыток НА МОМЕНТ ОБРАБОТКИ (`claim` увеличивает
    счётчик, поэтому первая обработка видит `1`), `url_raw` — ИЗ КОЛОНКИ
    `task.url_raw` (Р4), той же самой, что читает `reap_expired`, а не разбором
    `payload`. `last_outcome` — тот самый исход, с которым только что позвали
    `fail()`: последний известный, а не выдуманный новый.
    """
    return DeadTask(
        id=task.id,
        kind=task.kind,
        source_id=task.source_id,
        url_raw=task.url_raw,
        url_normalized=task.url_normalized,
        attempts=task.attempts,
        last_outcome=outcome,
    )


def _task_crawl_id(task: ClaimedTask) -> uuid.UUID | None:
    """Идентификатор обхода из payload задачи — читается ЗАЩИТНО, тем же
    приёмом и по той же причине, что `_task_raw_item_id`: задачи, поставленные
    до появления планировщика обхода, законно приходят без него (очередь
    переживает перезапуск, в том числе развёртывание новой версии), и
    `Pipeline.enqueue_source` его не кладёт вовсе.

    `None` здесь — не «мы не смогли прочесть», а «эта задача обходу не
    принадлежит»: строки наблюдения по ней не будет, здоровье источника
    запишется как у всех.
    """
    payload = task.payload if isinstance(task.payload, dict) else {}
    raw = payload.get("crawl_id")
    if raw is None:
        return None
    try:
        return uuid.UUID(str(raw))
    except ValueError:
        return None


def _task_schedule_lag_s(task: ClaimedTask) -> float | None:
    """Отставание обхода от расписания — из payload, куда его положил
    планировщик (`ScheduledCrawl.overdue_s`, посчитанный ЧАСАМИ СЕРВЕРА).

    Это единственный путь, которым отставание остаётся измеримым: в журнал
    решений планировщик его не пишет и писать не будет — «обойдён с
    опозданием» не решение о материале, места в словаре исходов ему нет, а
    записанное обобщённым исходом оно отравило бы долю обобщённых исходов, у
    которой приёмочный порог 1%.

    Читается защитно и по той же асимметрии цены, что и соседи: пропавшее
    отставание стоит одного незаполненного поля наблюдения, а исключение
    стоило бы всего обхода — payload у задачи один и тот же на каждой попытке,
    поэтому отказ был бы детерминированным вплоть до `dead`.
    """
    payload = task.payload if isinstance(task.payload, dict) else {}
    raw = payload.get("overdue_s")
    # bool — подкласс int, и `True` молча стал бы отставанием в одну секунду.
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        return None
    return float(raw)


def _skipped_reason(skipped: dict[str, int]) -> str:
    """Текст причины для журнала: сколько записей ленты пропущено при разборе и
    ПО КАКИМ причинам.

    Число и разбивка вместе, а не одно из двух: числом меряют, разбивкой
    чинят. Порядок причин задаётся объявлением `SkipReason`, а не порядком
    ключей словаря, — иначе одна и та же ситуация давала бы в журнале разный
    текст от прогона к прогону.
    """
    total = sum(skipped.values())
    parts = [
        f"{_SKIP_REASON_LABELS.get(reason, reason.value)}: {skipped[reason]}"
        for reason in SkipReason
        if reason in skipped
    ]
    return f"записей ленты пропущено при разборе: {total}; по причинам: {', '.join(parts)}"


@dataclass
class _CrawlCounters:
    """Четыре числа обхода, накапливаемые ПО ХОДУ разбора списка.

    Изменяемый объект, а не возврат из каждой ветки: разбор списка отвечает за
    исход задачи, а наблюдение пишется снаружи и по любому исходу, включая
    ранние возвраты. Ноль и `None` при этом не одно и то же — см. `found`.
    """

    found: int | None = None
    """`None` — до подсчёта не дошли (лента не пришла или тело не сохранено);
    ноль — листинг не дал ни одной ссылки. Разница ровно та, ради которой
    заводится базовая линия."""
    skipped: dict[str, int] | None = None
    passed_gate: int = 0
    enqueued: int = 0

    @property
    def links_passed_gate(self) -> int | None:
        """Ноль ворот на неразобранном списке — не ноль, а «не считали».
        Отдельные свойства вместо `int | None` в самих счётчиках нужны, чтобы
        инкремент по ходу разбора оставался одной строкой без проверки на
        `None` в каждом витке цикла."""
        return self.passed_gate if self.found is not None else None

    @property
    def links_enqueued(self) -> int | None:
        return self.enqueued if self.found is not None else None

    def count_entries(self, collected: CollectionResult) -> None:
        """Отметить, что список РАЗОБРАН: с этого момента ноль означает ноль.

        `skipped` копируется словарём со СТРОКОВЫМИ ключами: значения
        `SkipReason` — строки, но в колонку `jsonb` уезжает то, что осталось от
        них после чужого сериализатора, а по этим ключам будут считаться
        метрики. Приведение делается один раз и здесь, а не у каждого
        потребителя.
        """
        self.found = len(collected.entries)
        self.skipped = {str(reason): count for reason, count in collected.skipped.items()}


def _task_raw_item_id(task: ClaimedTask) -> uuid.UUID | None:
    """Строка сырья, из которой выросла эта задача, — если задача её несёт.

    Читается защитно и МОЛЧА даёт `None` на всём, что не разбирается,
    — по асимметрии цены (правило `fetching/classify.py`). Отсутствующая
    связь стоит одной непроставленной ссылки: публикация всё равно создаётся,
    материал не теряется. Исключение здесь стоило бы самой публикации:
    payload у задачи один и тот же на каждой попытке, поэтому отказ был бы
    детерминированным — задача доехала бы до `dead`, а адрес остался бы без
    материала совсем.

    Задачи, поставленные ДО появления этой связи, законно приходят без ключа:
    очередь переживает перезапуск (в том числе развёртывание новой версии),
    и на момент выкатки в ней лежат задачи старой формы.
    """
    payload = task.payload if isinstance(task.payload, dict) else {}
    raw = payload.get("raw_item_id")
    if raw is None:
        return None
    try:
        return uuid.UUID(str(raw))
    except ValueError:
        return None


def _robots_details(verdict: RobotsVerdict) -> dict[str, Any]:
    """Основание вердикта ворот — в `details` КАЖДОГО решения стадий COLLECT и
    FETCH.

    Отдельной записи «разрешено» журнал не заводит: он ведётся по решениям об
    АДРЕСАХ, а не по обращениям за конфигурацией чужого сайта. Вместо неё
    основание едет рядом с решением, ради которого спрашивалось, — и у любой
    загрузки видно, на каком основании мы пошли. Иначе `unavailable` пришлось бы
    ВЫВОДИТЬ по косвенным признакам, а раздел «Интерфейсы» требует его ВИДЕТЬ.
    """
    return {
        "robots_source": verdict.source,
        "unavailable_kind": verdict.unavailable_kind,
        "undefined_since": (
            verdict.undefined_since.isoformat() if verdict.undefined_since is not None else None
        ),
        "crawl_delay_ms": verdict.crawl_delay_ms,
    }


def _robots_refusal_reason(verdict: RobotsVerdict) -> str:
    """Причина отказа ЧЕЛОВЕЧЕСКИМИ словами — и она различает два разных отказа
    под одним исходом.

    Запрет по правилу не снимется никогда без подписи куратора; запрет по
    недоступности снимется сам, как только сервер оживёт. Читающему журнал это
    нужно знать, не открывая кэш, — а исход у обоих один.
    """
    if verdict.unavailable_kind is None:
        return "правило robots.txt запрещает этот адрес нашему представлению"
    since = (
        f", недоступен с {verdict.undefined_since.isoformat()}"
        if verdict.undefined_since is not None
        else ""
    )
    return (
        f"robots.txt недоступен ({verdict.unavailable_kind}{since}) — по RFC 9309 §2.3.1.4 "
        "это полный запрет; снять его может ответ сервера или подписанное "
        "переопределение куратора"
    )


def _fetch_reason(result: FetchResult, *, subject: str) -> str:
    """Общая формулировка причины для стадий COLLECT и FETCH — обе просто
    докладывают исход `Downloader.fetch`, различаясь только тем, ЧТО
    именно было загружено (`subject`: «точка входа источника» / «страница»)."""
    if result.outcome is Outcome.ACCEPTED:
        return f"{subject} получен(а) и принят(а) по содержанию"
    return f"{subject} не принят(а), исход: {result.outcome.value}"
