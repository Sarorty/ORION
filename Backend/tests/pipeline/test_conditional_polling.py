"""Условные запросы на прод-пути конвейера (задача 9).

96% работы предшественника уходило впустую именно здесь: условных запросов у
него не было вовсе — ноль совпадений по коду, — и за 127 циклов обхода он
получил 10 635 ответов «такая статья уже есть» против 405 новых.

СЦЕНА ЗАДАЁТСЯ ОТВЕТОМ СЕРВЕРА, а не подменой методов конвейера: лента этого
модуля (`feed`) сама решает, ответить ли 304 на присланный `If-None-Match`,
сменить ли `ETag`, назвать ли валидаторы вообще. Ни один тест не ходит в сеть —
транспорт замощён `httpx.MockTransport` поверх общих маршрутов пакета.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy import Engine, select
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.journal import DecisionJournal, PipelineStage
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.publication import Publication
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import Pipeline
from orion_aggregator.queue.postgres import PostgresTaskQueue
from orion_aggregator.queue.protocol import TaskKind, TaskStatus
from orion_aggregator.scheduler import CrawlScheduler

from .conftest import _CrashingBlobStore, _make_handler, _Route, drain

pytestmark = pytest.mark.asyncio

_ATOM = "application/atom+xml; charset=utf-8"

ENTRY_POINT = "https://a.example/feed/"
ENTRY_POINT_KEY = "https://a.example/feed"
"""Нормализованная форма точки входа: `normalize_url` снимает завершающий слэш.
Ключ строки валидаторов и `fetch.url_normalized` — он же."""

MOVED_ENTRY_POINT = "https://a.example/moved-feed/"
MOVED_ENTRY_POINT_KEY = "https://a.example/moved-feed"

FIRST_ETAG = '"v1"'
SECOND_ETAG = '"v2"'
LAST_MODIFIED = "Sat, 01 Aug 2026 09:00:00 GMT"
"""Непрозрачная строка, пересылаемая обратно дословно; с часами она не
сравнивается нигде, поэтому «прибитым к календарю» тест от неё не становится."""

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"


# ---------------------------------------------------------------------------
# Лента, которая умеет отвечать на условный запрос.
# ---------------------------------------------------------------------------


@dataclass
class _ConditionalFeed:
    """Сервер ленты: что он называет своими валидаторами и как реагирует на
    присланные нами.

    `honours_conditional=False` — сервер, который условный запрос ВИДИТ, но
    отвечает полным телом: так ведёт себя источник, крутящий `ETag` на
    неизменном содержимом (сцена `test_a_server_that_rotates_etags_...`).

    `repeats_last_modified_in_304=False` — сервер, повторяющий в 304-ответе
    ТОЛЬКО `ETag`. Это обычное поведение, а не экзотика, и именно на нём видна
    разница между «304 замещает хранимые валидаторы» и «304 их дополняет».
    """

    etag: str | None = FIRST_ETAG
    last_modified: str | None = LAST_MODIFIED
    honours_conditional: bool = True
    repeats_last_modified_in_304: bool = True
    body: bytes = field(default_factory=lambda: (_FIXTURES_DIR / "unit42_feed.xml").read_bytes())

    def respond(self, request: httpx.Request) -> httpx.Response:
        headers: dict[str, str] = {}
        if self.etag is not None:
            headers["etag"] = self.etag
        if self.last_modified is not None:
            headers["last-modified"] = self.last_modified
        if self.honours_conditional and self._matches(request):
            if not self.repeats_last_modified_in_304:
                headers.pop("last-modified", None)
            return httpx.Response(304, headers=headers)
        return httpx.Response(200, content=self.body, headers={"content-type": _ATOM, **headers})

    def _matches(self, request: httpx.Request) -> bool:
        """Сверка идёт ПО ТОМУ ВАЛИДАТОРУ, КОТОРЫЙ У СЕРВЕРА ЕСТЬ.

        `ETag` сильнее: RFC 9110 §13.1.3 предписывает получателю игнорировать
        `If-Modified-Since` при наличии `If-None-Match`. Ветка по дате — не
        симметричное украшение: `Last-Modified` отдают 35 источников
        подмножества против 31 с `ETag`, то есть более РАСПРОСТРАНЁННЫЙ случай
        — именно тот, где условный запрос держится на одной дате.
        """
        if self.etag is not None:
            return request.headers.get("if-none-match") == self.etag
        if self.last_modified is not None:
            return request.headers.get("if-modified-since") == self.last_modified
        return False


@pytest.fixture
def feed() -> _ConditionalFeed:
    return _ConditionalFeed()


@pytest_asyncio.fixture
async def http_client(
    feed: _ConditionalFeed,
    http_routes: dict[str, _Route],
    recorded_requests: list[httpx.Request],
    settings: Settings,
) -> AsyncIterator[httpx.AsyncClient]:
    """Общие маршруты пакета плюс лента, отвечающая на условный запрос.

    Подменяется именно `http_client`, а не отдельные маршруты: `_Route` —
    фиксированная пара «код + тело», а условный ответ по определению зависит от
    ЗАПРОСА. Ворота вежливости и загрузчик берут этот же клиент, то есть сцена
    остаётся одной на весь круг.
    """
    others = _make_handler(http_routes, [])

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_requests.append(request)
        if str(request.url) in (ENTRY_POINT, MOVED_ENTRY_POINT):
            return feed.respond(request)
        return others(request)

    async with make_http_client(settings, transport=httpx.MockTransport(handler)) as client:
        yield client


# ---------------------------------------------------------------------------
# Пробы: прямые вопросы к базе своим SQL.
# ---------------------------------------------------------------------------


async def _validator_rows(session: AsyncSession) -> int:
    result = await session.execute(sa.text("SELECT count(*) FROM http_validator"))
    return int(result.scalar_one())


async def _stored_validators(session: AsyncSession, url_normalized: str) -> Any:
    result = await session.execute(
        sa.text(
            "SELECT etag, last_modified, source_id, fetch_id "
            "FROM http_validator WHERE url_normalized = :url"
        ),
        {"url": url_normalized},
    )
    return result.one_or_none()


async def _fetch_rows_with_body(
    session: AsyncSession, url_normalized: str = ENTRY_POINT_KEY
) -> int:
    """Сколько раз ТЕЛО точки входа реально доехало до хранилища.

    Именно тело, а не число строк `fetch`: слой загрузок хранит попытки, и
    строка про 304 в нём тоже есть — вопрос теста в том, скачивалось ли
    содержимое второй раз.
    """
    result = await session.execute(
        sa.text(
            'SELECT count(*) FROM "fetch" '
            "WHERE url_normalized = :url AND content_sha256 IS NOT NULL"
        ),
        {"url": url_normalized},
    )
    return int(result.scalar_one())


async def _decisions_at_stage(session: AsyncSession, stage: PipelineStage) -> list[Decision]:
    rows = await session.execute(
        select(Decision).where(Decision.stage == stage).order_by(Decision.id)
    )
    return list(rows.scalars().all())


async def _collect_tasks(session: AsyncSession) -> list[Task]:
    rows = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.COLLECT_LIST)
        .order_by(Task.created_at, Task.id)
        .execution_options(populate_existing=True)
    )
    return list(rows.scalars().all())


async def _publications(session: AsyncSession) -> list[Publication]:
    rows = await session.execute(select(Publication))
    return list(rows.scalars().all())


@pytest.fixture
def poll(
    pipeline: Pipeline,
    session: AsyncSession,
    source: Source,
    settings: Settings,
    config_snapshot_id: int,
) -> Callable[[], Awaitable[None]]:
    """Один ЗАПЛАНИРОВАННЫЙ обход источника целиком: тик планировщика плюс
    обработка поставленной им задачи вместе со всеми порождёнными страничными.

    Обход ставит ПЛАНИРОВЩИК, а не `Pipeline.enqueue_source`, и это не
    формальность. `crawl_id` и `overdue_s` кладёт в payload именно он, а без
    `crawl_id` конвейер пишет здоровье через `after_task` и НЕ ПИШЕТ строки
    наблюдения вовсе (`_record_crawl`). То есть на `enqueue_source` целая
    половина прод-пути «нового нет» — наблюдение за обходом с этим исходом —
    не исполнялась бы ни разу, и её отказ (например, CHECK схемы, не знающий
    нового исхода) не был бы виден ничем.
    """
    scheduler = CrawlScheduler(
        lambda s: PostgresTaskQueue(s, settings),
        lambda s: DecisionJournal(s, config_snapshot_id),
        settings,
    )

    async def run() -> None:
        source.next_crawl_at = datetime.now(UTC) - timedelta(seconds=1)
        await session.flush()
        crawls = await scheduler.schedule_due(session, now=datetime.now(UTC), limit=16)
        assert len(crawls) == 1, f"планировщик отобрал не один источник, а {len(crawls)}"
        assert crawls[0].task_id is not None, "обход не поставлен: живая задача уже стоит"
        await drain(pipeline, session)

    return run


async def _observations(session: AsyncSession) -> list[Any]:
    result = await session.execute(
        sa.text("SELECT outcome, content_sha256, links_found FROM source_observation ORDER BY id")
    )
    return list(result.all())


def _conditional_requests_to(recorded: list[httpx.Request], url: str) -> list[httpx.Request]:
    return [request for request in recorded if str(request.url) == url]


# ---------------------------------------------------------------------------
# Сцены.
# ---------------------------------------------------------------------------


async def test_the_second_poll_of_an_unchanged_entry_point_downloads_nothing(
    session: AsyncSession,
    poll: Callable[[], Awaitable[None]],
    recorded_requests: list[httpx.Request],
) -> None:
    """96% работы предшественника уходило впустую именно здесь: каждый цикл
    качалось всё заново, а дедупликация делалась постфактум базой."""
    await poll()  # первый обход: 200 + ETag
    assert await _fetch_rows_with_body(session) == 1, "первый обход не скачал ленту вовсе"

    await poll()  # второй обход: 304

    assert recorded_requests[-1].headers["if-none-match"] == FIRST_ETAG
    assert await _fetch_rows_with_body(session) == 1


async def test_not_modified_closes_the_task_and_creates_no_publication(
    session: AsyncSession, poll: Callable[[], Awaitable[None]]
) -> None:
    """Публикация с пустым content_sha256 закрыла бы адрес навсегда: upsert умеет
    только DO NOTHING."""
    await poll()
    await poll()

    tasks = await _collect_tasks(session)
    assert len(tasks) == 2, "второй обход не поставлен или слился с первым"
    assert tasks[-1].status == TaskStatus.DONE, (
        "задача, получившая «нового нет», ушла в повтор: опрос состоялся, повторять нечего"
    )
    # Исход берётся из ЖУРНАЛА, а не из `task.last_outcome`: последний пишет
    # только `fail()`, и у завершённой задачи он пуст — утверждение о нём было
    # бы утверждением о механике очереди, а не об исходе обхода.
    assert (await _decisions_at_stage(session, PipelineStage.COLLECT))[-1].outcome == (
        Outcome.NOT_MODIFIED
    )

    publications = await _publications(session)
    # Контроль невакуумности: полка в этой сцене НАПОЛНЕНА — три статьи первого
    # обхода. Утверждение «строк с not_modified ноль» без него было бы истинным
    # и на конвейере, который не создаёт публикаций вовсе.
    assert len(publications) == 3
    assert [p for p in publications if p.outcome == Outcome.NOT_MODIFIED] == []

    # Наблюдение за ОБХОДОМ пишется и по «нового нет» — базовая линия из одних
    # удачных обходов есть систематическая ошибка выжившего. Тела у него нет, и
    # ссылки не считались вовсе: `None` здесь означает «до подсчёта не дошли», а
    # ноль означал бы «листинг не дал ни одной ссылки» — совсем другое
    # состояние источника.
    observations = await _observations(session)
    assert [row.outcome for row in observations] == ["accepted", "not_modified"]
    assert observations[-1].content_sha256 is None
    assert observations[-1].links_found is None


async def test_not_modified_updates_the_response_time_but_not_the_accepted_time(
    session: AsyncSession, poll: Callable[[], Awaitable[None]], source: Source
) -> None:
    """Р8 дословно: 304 — не отказ, но и не принятая публикация."""
    await poll()
    await session.refresh(source)
    responded_before = source.last_response_at
    accepted_before = source.last_accepted_at
    assert responded_before is not None and accepted_before is not None, (
        "первый обход не записал здоровья вовсе — сравнивать не с чем"
    )

    await poll()
    await session.refresh(source)

    assert source.last_response_at is not None and source.last_response_at > responded_before, (
        "источник, исправно отвечающий 304, перестал двигать отметку ответа и выглядит мёртвым"
    )
    assert source.last_accepted_at == accepted_before, (
        "безупречно работающий кэш выглядит как источник, публикующий каждый час"
    )
    assert source.consecutive_failures == 0, "«нового нет» посчитан неудачей источника"


async def test_validators_are_written_only_after_the_listing_is_fully_collected(
    poll: Callable[[], Awaitable[None]],
    captured_statements: list[str],
) -> None:
    """Порядок записей в одной транзакции: задачи FETCH_PAGE, затем http_validator.

    Валидатор, записанный РАНЬШЕ постановки, превратил бы любое падение посреди
    прохода в безвозвратную потерю хвоста листинга: следующий опрос ушёл бы с
    условными заголовками, получил 304 и не стал бы разбирать ленту вовсе.
    """
    await poll()

    task_inserts = [i for i, sql in enumerate(captured_statements) if _is_task_insert(sql)]
    validator_inserts = [
        i for i, sql in enumerate(captured_statements) if _is_validator_insert(sql)
    ]
    assert len(validator_inserts) == 1, "строка валидаторов записана не один раз"
    # Задач FETCH_PAGE три (плюс сама задача обхода, поставленная раньше всех):
    # без этой проверки утверждение о порядке было бы истинным и при нулевом
    # числе поставленных задач.
    assert len(task_inserts) >= 4, f"постановка задач не видна в SQL вовсе: {task_inserts}"
    assert validator_inserts[0] > task_inserts[-1], (
        "валидатор записан раньше, чем поставлена последняя задача по собранным ссылкам"
    )


async def test_a_crash_mid_listing_leaves_no_validators_behind(
    session: AsyncSession, pipeline: Pipeline, source: Source, blob_store: _CrashingBlobStore
) -> None:
    """Иначе падение посреди прохода теряло бы хвост листинга не на цикл, а
    навсегда: следующий опрос получил бы 304 и не стал бы разбирать ленту."""
    blob_store.armed = True  # падение сразу после записи blob, до коммита задачи
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")

    assert await _validator_rows(session) == 0


async def test_a_crash_after_the_listing_was_collected_leaves_no_validators_behind(
    session: AsyncSession,
    pipeline: Pipeline,
    source: Source,
    queue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ВТОРАЯ ПОЛОВИНА того же предмета, и без неё первая половина слепа.

    В сцене выше падение случается ВНУТРИ загрузки ленты — до того, как
    валидатор вообще мог быть записан: она зелена и при реализации, которая
    пишет валидатор своей отдельной транзакцией, потому что до записи дело не
    доходит. Транзакционная граница видна только там, где запись УЖЕ СДЕЛАНА, а
    фиксация ещё нет: `complete()` роняется после полностью успешного обхода.
    Приём тот же, что у сторожа здоровья
    `test_a_failure_to_complete_the_task_rolls_back_the_health_it_wrote`.
    """

    async def refuses_to_complete(task_id: Any, worker_id: Any) -> None:
        raise RuntimeError("симулированное падение сразу после обхода, до фиксации")

    monkeypatch.setattr(queue, "complete", refuses_to_complete)
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")

    assert await _validator_rows(session) == 0, (
        "валидатор пережил откат задачи: он записан не в той транзакции, "
        "в которой стоят задачи по собранным ссылкам"
    )


async def test_a_response_without_any_validators_stores_no_row(
    session: AsyncSession, poll: Callable[[], Awaitable[None]], feed: _ConditionalFeed
) -> None:
    """CHECK `ck_http_validator_not_empty` запрещает строку из двух `NULL`,
    поэтому `store(...)` зовётся только когда сервер прислал хоть один
    валидатор. Ответ без `ETag` и без `Last-Modified` — законное поведение
    сервера (20 из 60 источников подмножества не отдают ни одного), и
    безусловная вставка на нём дала бы не пустую строку, а `IntegrityError`:
    задача падала бы из-за ограничения, поставленного ради чистоты данных."""
    feed.etag = None
    feed.last_modified = None

    await poll()

    tasks = await _collect_tasks(session)
    assert tasks[-1].status == TaskStatus.DONE, (
        "обход упал на ответе без валидаторов: безусловная вставка дала IntegrityError"
    )
    assert (await _decisions_at_stage(session, PipelineStage.COLLECT))[-1].outcome == (
        Outcome.ACCEPTED
    )
    assert await _validator_rows(session) == 0


async def test_a_source_with_only_a_last_modified_revalidates_by_date(
    session: AsyncSession,
    poll: Callable[[], Awaitable[None]],
    feed: _ConditionalFeed,
    recorded_requests: list[httpx.Request],
) -> None:
    """САМЫЙ ЧАСТЫЙ СЛУЧАЙ ПОДМНОЖЕСТВА, а не краевой: `Last-Modified` отдают
    35 источников из 60, `ETag` — 31. Источник без `ETag` обязан экономить
    ровно так же — на одном `If-Modified-Since`.

    Сцена существует потому, что все остальные держатся на `ETag`: путь «304 в
    ответ на дату» не исполнялся бы ни разу, и обнаружилось бы это на
    приёмочном прогоне задачи 12, где чинить дороже всего.
    """
    feed.etag = None

    await poll()  # первый обход: 200 + Last-Modified
    assert await _fetch_rows_with_body(session) == 1, "первый обход не скачал ленту вовсе"
    stored = await _stored_validators(session, ENTRY_POINT_KEY)
    assert stored is not None and (stored.etag, stored.last_modified) == (None, LAST_MODIFIED)

    await poll()  # второй обход: 304 по дате

    sent = recorded_requests[-1].headers
    assert sent["if-modified-since"] == LAST_MODIFIED
    assert "if-none-match" not in sent, "отправлен валидатор, которого у нас нет"
    assert (await _decisions_at_stage(session, PipelineStage.COLLECT))[-1].outcome == (
        Outcome.NOT_MODIFIED
    )
    assert await _fetch_rows_with_body(session) == 1


async def test_a_304_that_repeats_only_the_etag_keeps_the_stored_last_modified(
    session: AsyncSession, poll: Callable[[], Awaitable[None]], feed: _ConditionalFeed
) -> None:
    """Ответ 304 ДОПОЛНЯЕТ хранимые валидаторы, а не замещает их.

    RFC 9111 §4.3.4 отсылает к §3.2: «add each header field … replacing field
    values that are already present» — то есть пришедшие поля обновляют
    одноимённые, а не выбрасывают остальные. Повторить в 304 только `ETag` —
    обычное поведение сервера; замещение целиком стирало бы по нему рабочий
    `Last-Modified`, то есть ответ, ПОДТВЕРДИВШИЙ неизменность, ослаблял бы
    следующий условный запрос. Без этой сцены правило слияния не сторожилось
    ничем: мутация «304 замещает целиком» проходила всей сюитой.
    """
    feed.repeats_last_modified_in_304 = False

    await poll()
    before = await _stored_validators(session, ENTRY_POINT_KEY)
    assert before is not None and (before.etag, before.last_modified) == (
        FIRST_ETAG,
        LAST_MODIFIED,
    ), "первый обход не сохранил обоих валидаторов — сливать будет нечего"

    await poll()

    after = await _stored_validators(session, ENTRY_POINT_KEY)
    assert after is not None
    assert after.etag == FIRST_ETAG
    assert after.last_modified == LAST_MODIFIED, (
        "304, повторивший только ETag, стёр хранимый Last-Modified: ответ, "
        "подтвердивший неизменность, ослабил следующий условный запрос"
    )


async def test_changing_the_entry_point_url_starts_without_validators(
    session: AsyncSession,
    poll: Callable[[], Awaitable[None]],
    source: Source,
    recorded_requests: list[httpx.Request],
) -> None:
    """Ключ — адрес, поэтому правила «сбрось валидаторы при смене входа» нет
    вовсе: его невозможно забыть исполнить."""
    await poll()
    await poll()
    # Первая половина: по СТАРОМУ адресу условные заголовки уходят. Без неё
    # проверка ниже зелена и на конвейере, который их не шлёт никогда.
    assert _conditional_requests_to(recorded_requests, ENTRY_POINT)[-1].headers["if-none-match"]

    source.entry_point_url = MOVED_ENTRY_POINT
    await session.flush()
    await poll()

    moved = _conditional_requests_to(recorded_requests, MOVED_ENTRY_POINT)
    assert len(moved) == 1, "новый адрес не опрошен вовсе"
    assert "if-none-match" not in moved[-1].headers
    assert "if-modified-since" not in moved[-1].headers
    # Осиротевшая строка старого адреса безвредна и остаётся на месте: её
    # больше никто не спрашивает, а убирает её ретенция, которой этап 1 не
    # занимается. Правило «сбрось валидаторы» не пишется вовсе.
    assert await _stored_validators(session, ENTRY_POINT_KEY) is not None
    assert await _stored_validators(session, MOVED_ENTRY_POINT_KEY) is not None


async def test_a_server_that_rotates_etags_is_visible_in_the_journal(
    session: AsyncSession, poll: Callable[[], Awaitable[None]], feed: _ConditionalFeed
) -> None:
    """Разный ETag на одинаковое содержимое мы видим и меряем, но не лечим
    догадкой: подмена исхода стоила бы разбора листинга.

    `decisions` берётся запросом: без этого в теле стояло бы неопределённое
    имя и тест падал бы `NameError` независимо от реализации — то есть был бы
    не строгим, а неработающим."""
    await poll()
    # Тело ТО ЖЕ, `ETag` другой, и на условный запрос сервер отвечает полным
    # ответом — ровно поведение источника, крутящего валидатор впустую.
    feed.honours_conditional = False
    feed.etag = SECOND_ETAG
    await poll()

    decisions = await _decisions_at_stage(session, PipelineStage.COLLECT)
    assert decisions[-1].details["content_unchanged"] is True
    assert decisions[-1].outcome == Outcome.ACCEPTED
    # Исход НЕ подменяется на «нового нет»: подмена означала бы, что мы
    # перестали разбирать листинг, а разбор — единственное место, где
    # собираются ссылки.
    assert decisions[0].details["content_unchanged"] is False, (
        "первый обход, которому не с чем сравнивать, объявлен неизменившимся"
    )


async def test_not_modified_stays_out_of_the_download_metric_denominator(
    session: AsyncSession, poll: Callable[[], Awaitable[None]]
) -> None:
    """Опрос точки входа — стадия сбора списка; метрика считается по стадии
    загрузки страницы (Р8/Р9). Иначе получилась бы та же ловушка, что с
    robots.txt: чем лучше работают условные запросы, тем хуже метрика."""
    await poll()
    await poll()

    rows = await session.execute(
        select(Decision).where(Decision.outcome == Outcome.NOT_MODIFIED).order_by(Decision.id)
    )
    unchanged = list(rows.scalars().all())
    assert len(unchanged) == 1, "решения с исходом «нового нет» нет вовсе — проверять нечего"
    assert unchanged[0].stage == PipelineStage.COLLECT
    assert await _decisions_at_stage(session, PipelineStage.FETCH) != [], (
        "стадия загрузки страниц пуста: проверка «not_modified не на ней» вакуумна"
    )
    assert all(
        d.outcome != Outcome.NOT_MODIFIED
        for d in await _decisions_at_stage(session, PipelineStage.FETCH)
    )


# ---------------------------------------------------------------------------
# Перехват SQL: единственный способ увидеть ПОРЯДОК записей одной транзакции.
# ---------------------------------------------------------------------------


def _is_task_insert(sql: str) -> bool:
    lowered = " ".join(sql.split()).lower()
    return lowered.startswith("insert into task")


def _is_validator_insert(sql: str) -> bool:
    lowered = " ".join(sql.split()).lower()
    return lowered.startswith("insert into http_validator")


@pytest.fixture
def captured_statements() -> Iterator[list[str]]:
    """Тексты SQL в том порядке, в каком они уходили в базу.

    Слушатель ставится на КЛАСС `Engine`, а не на конкретный движок: движок
    сессии создаётся фикстурой `session` и до тела теста наружу не выдаётся.
    Снимается всегда — иначе следующий тест писал бы в чужой список.
    """
    statements: list[str] = []

    def before_cursor_execute(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        statements.append(statement)

    sa.event.listen(Engine, "before_cursor_execute", before_cursor_execute)
    try:
        yield statements
    finally:
        sa.event.remove(Engine, "before_cursor_execute", before_cursor_execute)
