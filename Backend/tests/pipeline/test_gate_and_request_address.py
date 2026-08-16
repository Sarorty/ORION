"""Два дефекта сверки этапа 0 (3.1 и 3.2), закрытые ответами 1 и 2
[docs/ответы-на-сверку.md]:

* **3.1** — ворота спрашивали `raw_item` («видели ссылку в листинге»), а
  `raw_item` пишется всегда, независимо от того, чем кончилась загрузка.
  Один 503 навсегда выбрасывал публикацию: на следующем обходе адрес уже
  «известен» и отклоняется как дубль, а переписать оставшуюся на полке
  строку-пустышку нельзя — `upsert` умеет только `DO NOTHING`.
* **3.2** — статья запрашивалась по НОРМАЛИЗОВАННОМУ адресу, хотя
  нормализация — функция сравнения и сознательно теряет информацию
  (схема, завершающий слэш, параметры вроде `ref`, порядок параметров).

Ни один тест здесь не ходит в сеть: весь HTTP замощен `httpx.MockTransport`
поверх фикстур `tests/fixtures/http/` (см. `conftest.py` этого пакета).
Маршруты задаются по ТОЧНОМУ адресу, поэтому «по какому адресу ушёл
запрос» проверяется здесь напрямую, а не косвенно.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy import func, select

from orion_aggregator.collectors.protocol import SkipReason
from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.publication import Publication, PublicationRepository
from orion_aggregator.models.raw_item import RawItem
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.pipeline import _SKIP_JOURNAL_OUTCOME
from orion_aggregator.queue.protocol import TaskKind

from .conftest import _load_fixture, _Route, advance_clock_to, crawl_source, fetches_of

pytestmark = pytest.mark.asyncio

_HTML = "text/html; charset=utf-8"
_ATOM = "application/atom+xml; charset=utf-8"


def _atom_feed(*links: str) -> bytes:
    """Лента из перечисленных ссылок — ровно та форма, которую даёт
    `tests/fixtures/http/unit42_feed.xml`, но с адресами, заданными тестом:
    каждый тест ниже проверяет поведение на СВОЁМ наборе адресов (сломанный,
    повторяющийся, отличающийся от своей нормальной формы)."""
    entries = "".join(
        (
            "<entry>"
            f"<title>Запись {number}</title>"
            f'<link href="{link}" rel="alternate"/>'
            f"<id>{link}#{number}</id>"
            "<published>2026-08-01T09:00:00Z</published>"
            "</entry>"
        )
        for number, link in enumerate(links, start=1)
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента, собранная тестом</title>"
        "<id>https://a.example/generated-feed/</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        f"{entries}"
        "</feed>"
    ).encode()


def _atom_feed_with_date(published: str | None) -> bytes:
    """Лента из одной записи с ЗАДАННОЙ меткой даты — или вовсе без неё.

    Отдельно от `_atom_feed` затем, что тот всегда ставит разбираемую
    `<published>`: различить «даты нет» и «дату не разобрали» на нём нельзя, а
    именно эта разница и решает, каким исходом пропуск попадёт в журнал.
    """
    date_tag = f"<published>{published}</published>" if published is not None else ""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента, собранная тестом</title>"
        "<id>https://a.example/dated-feed/</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        "<entry>"
        "<title>Запись с меткой даты</title>"
        '<link href="https://a.example/blog/campaign-one/" rel="alternate"/>'
        "<id>https://a.example/blog/campaign-one/#1</id>"
        f"{date_tag}"
        "</entry>"
        "</feed>"
    ).encode()


async def _feed_source(session, name: str, entry_point_url: str) -> Source:
    """`home_url` у каждого источника свой: `home_url_normalized` — UNIQUE."""
    source = Source(
        name=name,
        home_url=f"https://a.example/{name}/",
        type=SourceType.FEED,
        entry_point_url=entry_point_url,
        next_crawl_at=datetime.now(UTC),
    )
    session.add(source)
    await session.flush()
    return source


async def _publication(session, url_normalized: str) -> Publication | None:
    row = await session.execute(
        select(Publication).where(Publication.url_normalized == url_normalized)
    )
    return row.scalar_one_or_none()


async def _decisions(session, url_normalized: str) -> list[Decision]:
    rows = await session.execute(select(Decision).where(Decision.url_normalized == url_normalized))
    return list(rows.scalars().all())


def _requested(recorded: list[httpx.Request], url: str) -> int:
    return sum(1 for request in recorded if str(request.url) == url)


# ---------------------------------------------------------------------------
# 3.1 — ворота спрашивают о РЕШЕНИИ (publication с терминальным исходом),
#       а не о СВИДЕТЕЛЬСТВЕ (raw_item).
# ---------------------------------------------------------------------------


async def test_a_transient_fetch_failure_does_not_lose_the_publication(
    session, pipeline, http_routes, recorded_requests, settings: Settings
):
    """Прогон из 3.1 сверки: статья отдаёт 503 на первом обходе и 200 на
    втором. До правки второй обход не доходил до сети вовсе — адрес уже был
    в `raw_item`, ворота отклоняли его как дубль, и на полке навсегда
    оставалась строка с исходом `source_unreachable` и пустым
    `content_sha256`.

    С задачи 4 первый обход стоит не одной попытки, а всех отпущенных:
    `source_unreachable` больше не закрывает задачу, и она возвращается в
    очередь с растущей задержкой, пока не умрёт по исчерпании попыток. Это и
    есть ожившие повторы, поэтому числа ниже названы через
    `settings.task_max_attempts`. Проверяемое свойство от этого не меняется:
    ВТОРОЙ обход обязан снова дойти до сети — ворота не считают адрес
    разобранным, пока на полке нет публикации.
    """
    article = "https://a.example/flaky"
    http_routes["https://a.example/flaky-feed/"] = _Route(200, _ATOM, body=_atom_feed(article))
    http_routes[article] = _Route(503, _HTML, body=_load_fixture("unit42_article_1.html"))
    source = await _feed_source(session, "flaky", "https://a.example/flaky-feed/")

    await crawl_source(pipeline, session, source)

    first_attempt = await fetches_of(session, article)
    assert [f.outcome for f in first_attempt] == [
        Outcome.SOURCE_UNREACHABLE
    ] * settings.task_max_attempts

    # Сервер починился.
    http_routes[article] = _Route(200, _HTML, body=_load_fixture("unit42_article_1.html"))
    await crawl_source(pipeline, session, source)

    # Второй обход реально дошёл до сети: попытки первого плюс одна удачная.
    assert _requested(recorded_requests, article) == settings.task_max_attempts + 1
    publication = await _publication(session, article)
    assert publication is not None
    assert publication.outcome == Outcome.ACCEPTED
    assert publication.content_sha256


async def test_an_address_settled_with_a_terminal_outcome_is_rejected_by_the_gate(
    session, pipeline, source, recorded_requests
):
    """Обратная сторона: терминальный исход обязан быть терминальным.

    `not_an_article` — группа «материал оказался не тем»; адрес с такой
    публикацией на следующем обходе отклоняется воротами как
    `duplicate_by_url` и повторно не качается. Иначе правка 3.1 превратила
    бы ворота в «качать всё всегда»."""
    settled = "https://a.example/blog/campaign-one"
    repo = PublicationRepository(session)
    await repo.upsert(
        source_id=source.id,
        url_normalized=settled,
        url_raw="https://a.example/blog/campaign-one/",
        outcome=Outcome.NOT_AN_ARTICLE,
    )
    await session.flush()

    await crawl_source(pipeline, session, source)

    gate = [d for d in await _decisions(session, settled) if d.stage == "gate"]
    assert [d.outcome for d in gate] == [Outcome.DUPLICATE_BY_URL]
    assert await fetches_of(session, settled) == []
    assert not any("campaign-one" in str(r.url) for r in recorded_requests)
    # Соседние записи той же ленты при этом обработаны как обычно — ворота
    # отсекают адрес, а не обход.
    assert await _publication(session, "https://a.example/blog/campaign-two") is not None


@pytest.mark.parametrize(
    ("outcome", "closes_the_address"),
    [
        (Outcome.ACCEPTED, True),  # группа 1 — материал взят
        (Outcome.NOT_AN_ARTICLE, True),  # группа 2 — материал оказался не тем
        (Outcome.SOURCE_UNREACHABLE, False),  # группа 3 — взять не удалось
        (Outcome.UNKNOWN_FAILURE, False),  # группа 4 — извлечь не удалось
    ],
)
async def test_the_gate_predicate_closes_an_address_only_on_a_terminal_outcome(
    session, pipeline, source, outcome, closes_the_address
):
    """Тест на САМ предикат ворот (`Pipeline._is_settled`), а не на его
    композицию с соседним стражем.

    Стражей у правила «неудача не закрывает адрес» два, и до этого теста оба
    соседних теста (`test_a_transient_fetch_failure_does_not_lose_the_publication`
    и `test_a_failed_fetch_writes_fetch_and_journal_but_no_publication`)
    смотрели только на ВТОРОГО — на вопрос `closes_the_address` в
    `_process_fetch_page`, который не даёт конвейеру создать публикацию на
    исходах групп 3-4. Пока нетерминальной публикации в базе не возникает,
    предикат ворот с фильтром по `_ADDRESS_CLOSING_OUTCOMES` и без него ведёт
    себя одинаково, поэтому снятие фильтра не роняло ни одного теста: набор
    давал зелёный свет на удаление «избыточной» проверки, возвращающее дефект
    3.1 сверки.

    Здесь публикация кладётся в базу НАПРЯМУЮ через репозиторий, мимо
    конвейера, — ровно так, как её может создать другой путь (более поздний
    этап, ручной ввод, ремонтный скрипт) и как схема это молча разрешает:
    CHECK на `publication.outcome` перечисляет все исходы словаря, а не
    только терминальные. Соседний страж на такую строку не влияет никак, и
    ответ предиката определяется только его собственным фильтром.

    Цена ошибки несимметрична (`fetching/classify.py`, докстринг): ложная
    приёмка здесь означает `duplicate_by_url` на воротах, `_is_settled`
    закрывает адрес НАВСЕГДА, `upsert` умеет только `DO NOTHING` — потеря
    молчаливая и безвозвратная. Поэтому проверяются все четыре группы, а не
    только та, ради которой правка делалась.
    """
    url = f"https://a.example/predicate/{outcome.value}"
    repo = PublicationRepository(session)
    await repo.upsert(
        source_id=source.id,
        url_normalized=url,
        url_raw=f"{url}/",
        outcome=outcome,
    )
    await session.flush()

    assert await pipeline._is_settled(session, url) is closes_the_address


async def test_a_non_terminal_publication_does_not_close_the_address_at_the_gate(
    session, pipeline, source, recorded_requests
):
    """То же правило, но через настоящий обход: адрес, у которого на полке
    уже лежит публикация с исходом группы «взять не удалось», обязан быть
    взят снова.

    Публикация кладётся напрямую через репозиторий: живого пути к
    нетерминальной публикации сегодня нет (его закрывает проверка группы в
    `_process_fetch_page`), поэтому воспроизвести состояние обходом
    невозможно — а схема такую строку принимает, и как только она появится,
    предикат без фильтра закроет адрес навсегда и молча.

    Публикация после обхода остаётся нетерминальной: `upsert` умеет только
    `ON CONFLICT DO NOTHING` и переписать чужую строку не может. Это здесь не
    проверяется — ворота отвечают за то, чтобы адрес СНОВА ДОШЁЛ ДО СЕТИ, а
    не за содержимое полки, и ремонт `upsert` не должен ронять этот тест.
    """
    unsettled = "https://a.example/blog/campaign-one"
    repo = PublicationRepository(session)
    await repo.upsert(
        source_id=source.id,
        url_normalized=unsettled,
        url_raw="https://a.example/blog/campaign-one/",
        outcome=Outcome.SOURCE_UNREACHABLE,
    )
    await session.flush()

    await crawl_source(pipeline, session, source)

    gate = [d for d in await _decisions(session, unsettled) if d.stage == "gate"]
    assert [d.outcome for d in gate] == []
    # Обход реально дошёл до сети — по ИСХОДНОМУ адресу (сверка 3.2).
    assert _requested(recorded_requests, "https://a.example/blog/campaign-one/") == 1
    assert [f.outcome for f in await fetches_of(session, unsettled)] == [Outcome.ACCEPTED]


async def test_a_failed_fetch_writes_fetch_and_journal_but_no_publication(
    session, pipeline, http_routes, settings: Settings
):
    """Ответ 1, пункт 2: полка хранит материал, а не следы неудач. Строка
    `fetch` и решение в журнале пишутся всегда — теряться не должно ничего,
    но на полку неудачная загрузка не попадает.

    Строк и решений столько, сколько было попыток (задача 4: `bot_protection`
    не закрывает задачу, она возвращается в очередь до исчерпания попыток), —
    и решения стадии `fetch` считаются ОТДЕЛЬНО от записи о смерти задачи,
    которая живёт на стадии `queue` ровно затем, чтобы не раздувать величину
    «попыток на страницу»."""
    article = "https://a.example/bot-protected"
    http_routes["https://a.example/protected-feed/"] = _Route(200, _ATOM, body=_atom_feed(article))
    source = await _feed_source(session, "protected", "https://a.example/protected-feed/")

    await crawl_source(pipeline, session, source)

    assert await _publication(session, article) is None
    fetches = await fetches_of(session, article)
    assert [f.outcome for f in fetches] == [Outcome.BOT_PROTECTION] * settings.task_max_attempts
    fetch_decisions = [d for d in await _decisions(session, article) if d.stage == "fetch"]
    assert [d.outcome for d in fetch_decisions] == [
        Outcome.BOT_PROTECTION
    ] * settings.task_max_attempts
    assert all(d.reason for d in fetch_decisions)


async def test_a_bulletin_published_only_as_pdf_is_not_destroyed_by_its_content_type(
    session, pipeline, settings, http_routes, recorded_requests
):
    """БЮЛЛЕТЕНЬ В PDF НА ЖИВОМ КОНВЕЙЕРЕ: адрес остаётся открытым, отказ виден.

    ЧТО ЗДЕСЬ БЫЛО. Сцена та же, а утверждения — обратные: она проверяла, что
    ответ `application/pdf` кладёт на полку публикацию с `not_an_article`, и
    что второй обход к адресу уже не идёт. Финальное ревью нашло цену этой
    конструкции в корпусе второго приёмочного прогона: источник IC3 (ФБР) —
    пять бюллетеней ФБР/CISA, публикуемых ТОЛЬКО в PDF, и все пять уничтожены
    молча. Адрес закрыт навсегда (`upsert` умеет только `DO NOTHING`), тело не
    сохранено (на полку кладётся только `ACCEPTED`), счётчик неудач ОБНУЛЁН
    (группа «материал оказался не тем» не считается неудачей), метрика
    обобщённых исходов молчит (исход назван). Сто процентов выпуска источника
    уничтожено, и ни один сигнал не загорелся.

    ЧТО ПРОВЕРЯЕТСЯ ТЕПЕРЬ — три свойства отказа, а не одно имя:
    публикации нет (адрес откроется этапу 2 или 5), счётчик неудач источника
    растёт (отказ виден), задача повторяется и на СЛЕДУЮЩИЙ обход адрес
    запрашивается снова.

    ЦЕНА НАЗВАНА ПРЯМО И ПРОВЕРЯЕТСЯ ЗДЕСЬ ЖЕ: отказ обратимый, значит задача
    уходит в повтор, и попытки жгутся каждый обход. Это дешёвое направление
    ошибки, но не бесплатное — ровно как у `page_not_found` и `address_moved`.
    """
    article = "https://a.example/report.pdf"
    http_routes["https://a.example/pdf-feed/"] = _Route(200, _ATOM, body=_atom_feed(article))
    http_routes[article] = _Route(200, "application/pdf", body=b"%PDF-1.7\n" + b"x" * 200)
    source = await _feed_source(session, "pdf", "https://a.example/pdf-feed/")

    await crawl_source(pipeline, session, source)

    assert await _publication(session, article) is None, (
        "адрес закрыт публикацией по одному лишь заголовку типа содержимого"
    )
    assert [f.outcome for f in await fetches_of(session, article)] == [
        Outcome.TEXT_NOT_EXTRACTED
    ] * settings.task_max_attempts
    await session.refresh(source)
    assert source.consecutive_failures > 0, "отказ не виден здоровью источника"

    # Адрес не закрыт: следующий обход снова идёт в сеть, и ворота его не
    # объявляют ни дублем, ни разобранным.
    requested_once = _requested(recorded_requests, article)
    await crawl_source(pipeline, session, source)
    assert _requested(recorded_requests, article) > requested_once
    gate = [d for d in await _decisions(session, article) if d.stage == "gate"]
    assert [d.outcome for d in gate] == [], "ворота объявили адрес разобранным"


async def test_a_textless_stub_never_becomes_a_publication(
    session, pipeline, settings, http_routes
):
    """ЗАГЛУШКА БЕЗ ТЕКСТА НА ЖИВОМ КОНВЕЙЕРЕ — последняя ложная приёмка
    приёмочного прогона этапа 1.

    Тело настоящее, с полки: 212 байт Incapsula (`<meta name="robots">`, один
    `<script src>`, пустой `<body>`), пришедшие кодом 200 с типом `text/html`
    по адресу статьи Cato Networks. Ни подписи, ни маркера, ни тега обновления;
    байтовый порог пустоты она перешагивает втрое. На полку легла публикация с
    суммой заглушки, и адрес закрылся навсегда.

    Юнит-сцена стоит в `tests/fetching/test_classify.py`; здесь проверяется то,
    чего юнит проверить не может: что на прод-пути по такому телу НЕ создаётся
    строка публикации и что здоровье источника видит неудачу."""
    article = "https://a.example/blog/incapsula/"
    http_routes["https://a.example/stub-feed/"] = _Route(200, _ATOM, body=_atom_feed(article))
    http_routes[article] = _Route(200, _HTML, body=_load_fixture("incapsula_textless_stub.html"))
    source = await _feed_source(session, "stub", "https://a.example/stub-feed/")

    await crawl_source(pipeline, session, source)

    url = "https://a.example/blog/incapsula"
    assert await _publication(session, url) is None, "заглушка легла на полку как статья"
    assert [f.outcome for f in await fetches_of(session, url)] == [
        Outcome.TEXT_NOT_EXTRACTED
    ] * settings.task_max_attempts
    await session.refresh(source)
    assert source.consecutive_failures > 0, "отказ не виден здоровью источника"


async def test_a_textless_stub_at_a_sitemap_entry_point_is_refused_by_the_collector(
    session, pipeline, http_routes, db_probe
):
    """ВТОРАЯ ПОЛОВИНА ПАРЫ, и ответ на неё даёт СБОРЩИК, а не приёмка.

    Приёмка не спрашивает у листинга «есть ли тут текст»: у него пустое тело
    бывает законным (пустая карта сайта — это «сегодня не публиковали»), и
    отказ по ней объявил бы неудачей тихий день источника. Проверяется, что
    из-за этого дыры не возникло: та же заглушка на точке входа карты сайта
    получает НАЗВАННЫЙ отказ разбора — корень документа не `urlset`.

    Сцена именно на карте сайта, а не на ленте, и это не случайный выбор: у
    ленты сборщик такого отказа не даёт — см. названную границу в следующей
    сцене этого файла."""
    entry = "https://a.example/sitemap-stub.xml"
    http_routes[entry] = _Route(200, _HTML, body=_load_fixture("incapsula_textless_stub.html"))
    source = Source(
        name="sitemap-stub",
        home_url="https://a.example/sitemap-stub/",
        type=SourceType.SITEMAP,
        entry_point_url=entry,
        next_crawl_at=datetime.now(UTC),
    )
    session.add(source)
    await session.flush()

    await crawl_source(pipeline, session, source)

    collect = [d for d in await _decisions(session, entry) if d.stage == "collect"]
    assert Outcome.SOURCE_RULES_FAILED in {d.outcome for d in collect}, (
        "заглушка на точке входа карты сайта прошла как законный пустой листинг"
    )
    await session.refresh(source)
    assert source.consecutive_failures > 0
    assert all(o.counts_as_failure for o in await db_probe.observations(source.id))


async def test_a_textless_stub_at_a_feed_entry_point_is_a_named_blind_spot(
    session, pipeline, http_routes
):
    """НАЗВАННАЯ ГРАНИЦА, а не проверка починки: у ЛЕНТЫ та же заглушка
    проходит как законный пустой листинг.

    `feedparser` на чужой разметке не падает и не жалуется — он возвращает ноль
    записей, а ноль записей есть законное «сегодня не публиковали». Отличить
    одно от другого может только разбор (`parsed.version` пуст у тела, которое
    лентой не является), то есть СБОРЩИК, у которого разбор есть; приёмка,
    располагающая одной лишь длиной текста, отличить их не может, не объявив
    заодно неудачей пустую карту сайта.

    Сцена зафиксирована, чтобы слепота была видна и была подписана: когда её
    закроют в `collectors/feed.py`, упадёт этот тест, а не прод."""
    entry = "https://a.example/feed-stub/"
    http_routes[entry] = _Route(200, _ATOM, body=_load_fixture("incapsula_textless_stub.html"))
    source = await _feed_source(session, "feed-stub", entry)

    await crawl_source(pipeline, session, source)

    collect = [
        d for d in await _decisions(session, "https://a.example/feed-stub") if d.stage == "collect"
    ]
    assert [d.outcome for d in collect] == [Outcome.ACCEPTED], (
        "слепота ленты закрыта — обнови докстринг и перенеси сцену в починки"
    )
    await session.refresh(source)
    assert source.consecutive_failures == 0, "сцена потеряла предмет: отказ уже виден"


async def test_two_feed_entries_with_one_normalized_address_queue_a_single_task(
    session, pipeline, http_routes, recorded_requests
):
    """Ответ 1, пункт 3: дедупликация ВНУТРИ одного прохода — по множеству в
    памяти. Ворота смотрят на `publication`, которой в момент постановки в
    очередь ещё нет ни у одной из двух записей, поэтому без множества обе
    поставились бы в очередь и обе были бы скачаны."""
    article = "https://a.example/twice"
    http_routes["https://a.example/twice-feed/"] = _Route(
        200, _ATOM, body=_atom_feed(article, "https://a.example/twice/?utm_source=letter")
    )
    http_routes[article] = _Route(200, _HTML, body=_load_fixture("unit42_article_2.html"))
    source = await _feed_source(session, "twice", "https://a.example/twice-feed/")

    await crawl_source(pipeline, session, source)

    tasks = await session.execute(
        select(func.count())
        .select_from(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE, Task.url_normalized == article)
    )
    assert tasks.scalar_one() == 1
    assert _requested(recorded_requests, article) == 1
    assert len(await fetches_of(session, article)) == 1
    # Сырьё при этом пишется на КАЖДУЮ запись ленты: `raw_item` — свидетельство
    # «ссылка появилась в листинге», а не решение (ответ 1, пункт 2).
    raw = await session.execute(
        select(func.count()).select_from(RawItem).where(RawItem.url_normalized == article)
    )
    assert raw.scalar_one() == 2


# ---------------------------------------------------------------------------
# 3.2 — в сеть уходит ИСХОДНЫЙ адрес, ключом остаётся нормализованный.
# ---------------------------------------------------------------------------


async def test_the_downloader_is_given_the_raw_address_not_the_normalized_one(
    session, pipeline, http_routes, recorded_requests
):
    """Оба адреса ленты отличаются от своей нормальной формы: у первого
    завершающий слэш, у второго — параметр `ref` (он в `TRACKING_PARAMS`).
    Маршруты замощены ТОЛЬКО по исходным адресам: запрос по нормализованному
    не найдёт маршрута и получит 404. Ключом дедупликации при этом остаётся
    нормализованный адрес — его и проверяем в `fetch`/`publication`."""
    raw_slash = "https://a.example/raw/one/"
    raw_ref = "https://a.example/raw/two?ref=rss"
    http_routes["https://a.example/raw-feed/"] = _Route(
        200, _ATOM, body=_atom_feed(raw_slash, raw_ref)
    )
    http_routes[raw_slash] = _Route(200, _HTML, body=_load_fixture("unit42_article_1.html"))
    http_routes[raw_ref] = _Route(200, _HTML, body=_load_fixture("unit42_article_2.html"))
    source = await _feed_source(session, "raw", "https://a.example/raw-feed/")

    await crawl_source(pipeline, session, source)

    requested = {str(r.url) for r in recorded_requests}
    assert raw_slash in requested
    assert raw_ref in requested
    assert "https://a.example/raw/one" not in requested
    assert "https://a.example/raw/two" not in requested

    for normalized, raw in (
        ("https://a.example/raw/one", raw_slash),
        ("https://a.example/raw/two", raw_ref),
    ):
        publication = await _publication(session, normalized)
        assert publication is not None
        assert publication.outcome == Outcome.ACCEPTED
        assert publication.content_sha256
        assert publication.url_raw == raw
        fetches = await fetches_of(session, normalized)
        assert [f.final_url for f in fetches] == [raw]


async def test_a_campaign_tagged_feed_link_is_requested_without_its_tags(
    session, pipeline, http_routes, recorded_requests
):
    """HABR: 40 АДРЕСОВ ИЗ 40, 100% ВЫПУСКА ИСТОЧНИКА, ОТКЛОНЁННЫЕ ВОРОТАМИ.

    Сцена — приёмочный прогон этапа 1 дословно, включая правило: `habr.com`
    объявляет `Disallow: /*?*utm_` в группе `User-agent: *`, а собственная
    лента отдаёт ссылки с `?utm_campaign=…&utm_source=habrahabr&utm_medium=rss`.
    Ворота спрашиваются об адресе, по которому мы СОБИРАЕМСЯ идти, и на
    разукрашенном адресе честно отвечают «нельзя»: 40 решений стадии `gate` с
    исходом `robots_disallowed` — единственные на весь прогон
    (`docs/сверка-этапа-1-с-кодом.md:144-147`).

    Владелец сайта при этом не запрещал ни статью, ни раздел: без меток
    кампании тот же адрес открыт, и он же стоит в `<guid isPermaLink="true">`
    самой ленты. Запрещена наклейка, которую мы сами не считаем частью адреса
    (`TRACKING_PARAM_PREFIXES`), — значит и стучаться мы обязаны без неё.

    Маршрут замощён ТОЛЬКО по чистому адресу: запрос с метками не найдёт
    маршрута и получит 404, то есть «пошли по правильному адресу» проверяется
    ответом, а не только списком запросов. Утверждений при этом три, и каждое
    закрывает свой способ проиграть: отсутствие отказа ворот (иначе адрес не
    дошёл бы до сети), сам ушедший запрос (иначе исход можно было бы поставить
    и не ходя) и публикация с телом (иначе HTML не доехал бы до полки)."""
    tagged = "https://a.example/blog/one/?utm_campaign=42&utm_source=rss&utm_medium=rss"
    clean = "https://a.example/blog/one/"
    http_routes["https://a.example/robots.txt"] = _Route(
        200, "text/plain", body=b"User-agent: *\nDisallow: /*?*utm_\n"
    )
    http_routes["https://a.example/tagged-feed/"] = _Route(200, _ATOM, body=_atom_feed(tagged))
    http_routes[clean] = _Route(200, _HTML, body=_load_fixture("unit42_article_1.html"))
    source = await _feed_source(session, "tagged", "https://a.example/tagged-feed/")

    await crawl_source(pipeline, session, source)

    refusals = [
        d
        for d in await _decisions(session, "https://a.example/blog/one")
        if d.outcome == Outcome.ROBOTS_DISALLOWED
    ]
    assert refusals == [], (
        "ворота отклонили адрес: запрос ушёл бы с метками кампании, "
        f"причина — {refusals[0].reason if refusals else ''}"
    )
    requested = {str(r.url) for r in recorded_requests}
    assert clean in requested, "запрос по чистому адресу не ушёл вовсе"
    assert tagged not in requested, "запрос ушёл с метками кампании — ровно то, что запрещено"

    publication = await _publication(session, "https://a.example/blog/one")
    assert publication is not None
    assert publication.outcome == Outcome.ACCEPTED
    assert publication.content_sha256, "на полке нет тела: HTML до неё не доехал"
    assert publication.url_raw == clean


async def test_stripping_campaign_tags_leaves_every_other_parameter_alone(
    session, pipeline, http_routes, recorded_requests
):
    """ГРАНИЦА ПРАВКИ ВЫШЕ, названная отдельной сценой: снимаются ТОЛЬКО
    вендорские пространства отслеживания, и адрес запроса меняется ровно на
    них.

    `ref` в `TRACKING_PARAMS` есть, но с адреса запроса он НЕ снимается —
    обычное слово сайт вправе использовать для маршрутизации, и решение это
    принято раньше (см. соседний тест про нормализованный адрес). Здесь оба
    вида параметров стоят в ОДНОЙ ссылке, поэтому «сняли лишнее» и «не сняли
    нужное» проверяются одним запросом, а не двумя сценами, которые можно
    починить порознь и неверно."""
    tagged = "https://a.example/blog/two/?ref=rss&utm_source=letter&id=7"
    expected = "https://a.example/blog/two/?ref=rss&id=7"
    http_routes["https://a.example/mixed-feed/"] = _Route(200, _ATOM, body=_atom_feed(tagged))
    http_routes[expected] = _Route(200, _HTML, body=_load_fixture("unit42_article_2.html"))
    source = await _feed_source(session, "mixed", "https://a.example/mixed-feed/")

    await crawl_source(pipeline, session, source)

    requested = {str(r.url) for r in recorded_requests}
    assert expected in requested, (
        "адрес запроса собран не так: порядок параметров, `ref` и завершающий "
        f"слэш обязаны остаться нетронутыми. Ушло: {sorted(requested)}"
    )


async def test_stripping_campaign_tags_does_not_leak_into_the_deduplication_key(
    session, pipeline, http_routes, recorded_requests
):
    """СТРАЖ ГРАНИЦЫ: снятие меток кампании — это адрес ЗАПРОСА, а не ключ
    дедупликации, и здесь это проверяется на параметре, где две функции
    РАСХОДЯТСЯ. `ref` — вендорским префиксом не является, поэтому
    `without_tracking_params` его нарочно СОХРАНЯЕТ (граница описана в
    `domain/url.without_tracking_params`), а `normalize_url` — ключ
    дедупликации — так же нарочно ОТБРАСЫВАЕТ (`ref` в `TRACKING_PARAMS`).

    Если бы дедуп-ключ ошибочно строился из адреса запроса ПОСЛЕ снятия меток
    (а не из `entry.url_normalized`, который считает `normalize_url` над
    исходной ссылкой независимо), `ref` просочился бы в ключ. Тогда те же две
    ссылки ленты, различающиеся только значением `ref`, получили бы РАЗНЫЕ
    ключи — то есть одна и та же страница задвоилась бы, ровно дефект 3.2,
    который уже был закрыт для нормализованного адреса и не имеет права
    вернуться через новую функцию."""
    article = "https://a.example/ref-twice"
    http_routes["https://a.example/ref-twice-feed/"] = _Route(
        200,
        _ATOM,
        body=_atom_feed(
            f"{article}?ref=newsletter&utm_source=one",
            f"{article}?ref=social&utm_source=two",
        ),
    )
    http_routes[article] = _Route(200, _HTML, body=_load_fixture("unit42_article_1.html"))
    source = await _feed_source(session, "ref-twice", "https://a.example/ref-twice-feed/")

    await crawl_source(pipeline, session, source)

    tasks = await session.execute(
        select(func.count())
        .select_from(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE, Task.url_normalized == article)
    )
    assert tasks.scalar_one() == 1, "ref просочился в ключ дедупликации: задача задвоилась"
    assert len(await fetches_of(session, article)) == 1


async def test_a_relative_feed_link_is_requested_against_the_final_feed_address(
    session, pipeline, http_routes, recorded_requests
):
    """Место, где ответ 2 оказался неполон: `FeedEntry.url_raw` — ссылка из
    ленты КАК ЕСТЬ, и она бывает относительной (`collectors/feed.py`
    достраивает от финального адреса только нормализованную форму). Запрос
    по такой строке ушёл бы в `httpx` без схемы и хоста и вернулся бы
    `source_unreachable` — сеть тут ни при чём. Поэтому в `payload` задачи
    кладётся исходный адрес, ДОСТРОЕННЫЙ от финального адреса ленты, и
    ненормализованный.

    Тот же адрес обязан лечь и в КОЛОНКУ `task.url_raw` (Р4), и проверяются
    обе стороны шва, а не одна: `payload` читает сам конвейер, поэтому его
    разъезд роняет полтора десятка тестов сразу, а колонку читает только
    запись о смерти задачи — её пропажа не видна нигде, кроме журнала
    решений, по которому считаются приёмочные метрики. Относительная ссылка
    здесь — самый строгий случай: в колонке обязан оказаться ДОСТРОЕННЫЙ
    адрес, а не `/relative/article/` и не `NULL`."""
    http_routes["https://a.example/relative-feed/"] = _Route(
        200, _ATOM, body=_atom_feed("/relative/article/")
    )
    http_routes["https://a.example/relative/article/"] = _Route(
        200, _HTML, body=_load_fixture("unit42_article_3.html")
    )
    source = await _feed_source(session, "relative", "https://a.example/relative-feed/")

    await crawl_source(pipeline, session, source)

    assert _requested(recorded_requests, "https://a.example/relative/article/") == 1
    publication = await _publication(session, "https://a.example/relative/article")
    assert publication is not None
    assert publication.outcome == Outcome.ACCEPTED

    queued = await session.execute(
        select(Task).where(Task.kind == TaskKind.FETCH_PAGE, Task.source_id == source.id)
    )
    task = queued.scalar_one()
    assert task.url_raw == "https://a.example/relative/article/", (
        "колонка `task.url_raw` не получила достроенный исходный адрес: запись о смерти "
        f"этой задачи уедет в журнал с {task.url_raw!r}"
    )


async def test_a_moved_feed_resolves_its_relative_links_against_the_address_it_landed_on(
    session, pipeline, http_routes, recorded_requests
):
    """Урок §3.5 дословно: база достройки относительных ссылок — ФИНАЛЬНЫЙ
    адрес ленты, а не тот, что записан в реестре источников.

    Ни одна фикстура этого пакета до сих пор не давала ленте переехать: у всех
    остальных `result.final_url` совпадает с адресом из `payload` задачи, и
    подмена одного другим неразличима — обе базы дают один и тот же ответ.
    Здесь лента отвечает 301 и уезжает в другой раздел того же хоста (хост
    намеренно тот же: смену хоста `Downloader` считает подозрительной и
    отвечает `REDIRECT_OFFSITE`, до разбора ленты дело не дошло бы вовсе), а
    единственная её запись ссылается на статью ОТНОСИТЕЛЬНО. Достройка от
    адреса из реестра уводит запрос в исчезнувший раздел — ровно тот 404, из
    которого §3.5 и вырос, — и делает это молча: неудачная загрузка публикации
    не создаёт, источник просто перестаёт давать материал.

    Обе базы проверяются разом, потому что их две и они разъезжаются
    независимо: `collect_feed(..., result.final_url)` строит ключ
    дедупликации (`url_normalized`), а `urljoin(result.final_url, ...)` в
    `payload` — адрес, по которому реально уйдёт запрос.
    """
    configured = "https://a.example/old-section/feed/"
    landed = "https://a.example/new-section/feed/"
    article = "https://a.example/new-section/article/one/"
    http_routes[configured] = _Route(301, _ATOM, body=b"", extra_headers={"location": landed})
    http_routes[landed] = _Route(200, _ATOM, body=_atom_feed("../article/one/"))
    http_routes[article] = _Route(200, _HTML, body=_load_fixture("unit42_article_1.html"))
    source = await _feed_source(session, "moved-section", configured)

    await crawl_source(pipeline, session, source)

    assert _requested(recorded_requests, article) == 1
    # Достройка от адреса из реестра дала бы вот это — раздел, которого больше
    # нет; ни один запрос туда уйти не имеет права.
    assert _requested(recorded_requests, "https://a.example/old-section/article/one/") == 0
    publication = await _publication(session, "https://a.example/new-section/article/one")
    assert publication is not None
    assert publication.outcome == Outcome.ACCEPTED


# ---------------------------------------------------------------------------
# Финальное ревью, п.4: собственный провал разбора называется провалом.
# ---------------------------------------------------------------------------


async def test_links_that_did_not_normalize_are_journaled_as_our_own_failure(
    session, pipeline, http_routes
):
    """Ссылки записей ленты, которые не удалось нормализовать, — это «мы не
    смогли разобрать», а не «материал оказался не тем». Записывались они с
    `not_an_article` — исходом группы 2, той самой, которую таблица
    маршрутизации (`domain.outcomes.closes_the_address`) считает окончательным
    разбором адреса, — а приёмка ровно тот же случай («тип не назван, определить не смогли»)
    называет `unknown_failure` группы 4. Смысл групп расходился между двумя
    файлами.

    Материал при этом не терялся (`url_normalized=None`, публикации нет),
    поэтому цена дефекта — не потеря, а слепая метрика: `outcome_group`
    решает, попадёт ли запись в знаменатель `generic_outcome_share`
    (`metrics.py` считает по группам `FETCH_FAILED`/`EXTRACT_FAILED`), а
    метрика заведена ровно чтобы ловить «мы систематически не умеем
    назвать, что произошло». Под группой 2 собственные провалы разбора не
    попадали в неё ни числителем, ни знаменателем."""
    feed = "https://a.example/broken-links-feed/"
    # ftp:// не нормализуется (`domain.url`: схемы только http/https) — ровно
    # тот случай, который `collect_feed` считает в `skipped`.
    #
    # ВТОРАЯ ЗАПИСЬ, ГОДНАЯ, — не украшение сцены. Лента, у которой НИ ОДНА
    # запись не извлеклась, с задачи 10 означает сломанные правила разбора:
    # конвейер пишет по ней `source_rules_failed`, задача уходит в повтор и
    # приносит по такой же записи на каждую из пяти попыток. Тест не об этом —
    # он о том, каким исходом называется ОДИН пропуск на исправном в остальном
    # обходе, и лента из единственной битой ссылки подменяла бы предмет.
    http_routes[feed] = _Route(
        200,
        _ATOM,
        body=_atom_feed("ftp://a.example/archive.zip", "https://a.example/blog/campaign-one/"),
    )
    source = await _feed_source(session, "broken-links", feed)

    await crawl_source(pipeline, session, source)

    rows = await session.execute(
        select(Decision).where(Decision.source_id == source.id, Decision.url_normalized.is_(None))
    )
    skipped = list(rows.scalars().all())
    assert [d.outcome for d in skipped] == [Outcome.UNKNOWN_FAILURE]
    assert [d.outcome_group for d in skipped] == [OutcomeGroup.EXTRACT_FAILED]
    assert "не нормализовались" in skipped[0].reason


async def test_every_skip_reason_says_what_it_is_journalled_as() -> None:
    """Сторож тотальности таблицы `_SKIP_JOURNAL_OUTCOME`: новая причина
    пропуска обязана получить строку ЗДЕСЬ — с исходом или с явным `None`.

    Объявлен `async` при том, что ничего не ждёт, и это не небрежность: у модуля
    стоит `pytestmark = pytest.mark.asyncio`, поэтому синхронная функция получала
    метку, которая для неё бессмысленна, и каждый прогон сюиты печатал
    `PytestWarning`. Единственный шум за всю сюиту — и он делал «прогон зелёный»
    неотличимым от «прогон зелёный и чистый». Утверждение теста от смены формы
    не меняется.

    Без него причина, добавленная более поздней задачей, молча не попадала бы в
    журнал вовсе: чтение через `.get()` вернуло бы `None`, то есть «не
    журналировать», и пропуск стал бы невидимым ровно тем способом, из-за
    которого у предшественника полнота сбора ссылок была 21,4%. Тест не ходит в
    базу намеренно: пропуск обязан называться одной строкой.
    """
    assert set(_SKIP_JOURNAL_OUTCOME) == set(SkipReason)


async def test_an_unparsable_date_is_journalled_by_its_own_name_not_as_unknown(
    session, pipeline, http_routes
):
    """Дата ЕСТЬ, разобрать её мы не смогли — у этого провала есть собственное
    имя в словаре исходов, и обобщённым он быть не должен: доля обобщённых
    исходов (порог 1%) заведена ровно для «не умеем назвать», а это мы назвать
    умеем. Запись при этом остаётся в `entries` — материал не теряется,
    страдало бы только имя причины."""
    feed = "https://a.example/worded-date-feed/"
    http_routes[feed] = _Route(200, _ATOM, body=_atom_feed_with_date("вчера вечером"))
    source = await _feed_source(session, "worded-date", feed)

    await crawl_source(pipeline, session, source)

    rows = await session.execute(
        select(Decision).where(Decision.source_id == source.id, Decision.url_normalized.is_(None))
    )
    skipped = list(rows.scalars().all())
    assert [d.outcome for d in skipped] == [Outcome.DATE_NOT_PARSED]
    assert [d.outcome_group for d in skipped] == [OutcomeGroup.EXTRACT_FAILED]


async def test_a_feed_that_never_publishes_dates_writes_no_decision_at_all(
    session, pipeline, http_routes
):
    """Даты нет вовсе — МОЛЧАНИЕ ИСТОЧНИКА, а не наш провал разбора, и записать
    это исходом `date_not_parsed` значило бы приписать нам чужое поведение.

    Цена не гипотетическая, она измерена: пока такой пропуск журналировался
    (любым исходом группы «извлечь не удалось»), лента без дат давала долю
    обобщённых исходов 1.0000 на ровном месте — при приёмочном пороге 1%.
    Сегодня таких лент в подмножестве нет (все 48 разобранных имеют долю дат
    1.0), а на источниках с программным интерфейсом отсутствующая дата — норма.

    Факт при этом не теряется: он посчитан в `links_skipped` наблюдения за
    источником. Не пишется именно РЕШЕНИЕ — потому что решения о материале
    здесь никто не принимал."""
    feed = "https://a.example/dateless-feed/"
    http_routes[feed] = _Route(200, _ATOM, body=_atom_feed_with_date(None))
    source = await _feed_source(session, "dateless", feed)

    await crawl_source(pipeline, session, source)

    rows = await session.execute(
        select(Decision).where(Decision.source_id == source.id, Decision.url_normalized.is_(None))
    )
    assert list(rows.scalars().all()) == []


# ---------------------------------------------------------------------------
# Р4 (задача 3) — живая задача на адрес одна, и адрес есть у обоих видов
# задач. Ворота конвейера при этом никуда не деваются: индекс — ВТОРАЯ линия,
# та, что держит инвариант между разными проходами и разными воркерами.
# ---------------------------------------------------------------------------


async def test_a_crawl_task_carries_the_address_of_its_entry_point(session, pipeline, source):
    """Задача обхода СТАВИТСЯ С АДРЕСОМ — на этом держится и её уникальность, и
    вход задачи 10 во вложенные карты. Задача без адреса не накрывается ничем:
    NULL в PostgreSQL различны, и частичный индекс её попросту не видит.

    Тест живёт в пакете конвейера, а не очереди, по одной причине: адрес
    точки входа кладёт `Pipeline.enqueue_source`, а фикстура `pipeline` есть
    только здесь.
    """
    task_id = await pipeline.enqueue_source(source)

    assert task_id is not None
    row = await session.get(Task, task_id, populate_existing=True)
    assert row is not None
    assert row.url_normalized == "https://a.example/feed", (
        "задача обхода поставлена без нормализованной точки входа: уникальность её не видит"
    )
    # Исходный адрес — КАК ЕСТЬ, в собственной колонке, а не только в payload.
    assert row.url_raw == source.entry_point_url


async def test_a_second_pass_over_the_same_listing_queues_nothing_new(session, pipeline, source):
    """Р4 на уровне конвейера: повторный обход листинга, пока задачи первого
    ещё живы, не ставит их вторично. У предшественника этого не было, и
    страница качалась дважды — это же прямо работает на порог «повторных
    скачиваний ≤ 1,05».

    Пропущенная постановка обязана оставить след в ЖУРНАЛЕ: журнал ведётся по
    увиденным адресам, а не по поставленным задачам, и молчаливый пропуск
    сделал бы повторный обход листинга невидимым — ровно та слепота, из-за
    которой у предшественника полнота сбора ссылок была 21,4%.
    """
    await pipeline.enqueue_source(source)
    first = await pipeline.run_once("w1")
    assert first.claimed == 1

    queued = await _fetch_page_tasks(session, source)
    assert len(queued) == 3, "первый круг не поставил задачи загрузки — сцены для теста нет"

    # Задачи первого прохода остаются ЖИВЫМИ (`ready`), но не мешаются под
    # ногами у второго обхода: круг выдаёт по одной задаче на хост, а все они
    # живут на одном хосте с лентой. Срок сдвигается вперёд — статус не
    # меняется, поэтому уникальность продолжает их видеть.
    await session.execute(
        sa.update(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE)
        .values(run_after=datetime.now(UTC) + timedelta(hours=1))
    )
    await session.flush()

    await pipeline.enqueue_source(source)
    await advance_clock_to(session, datetime.now(UTC) + timedelta(minutes=1))
    second = await pipeline.run_once("w1")
    assert second.claimed == 1, "второй круг взял не задачу обхода — сцена собралась не та"

    assert [t.id for t in await _fetch_page_tasks(session, source)] == [t.id for t in queued], (
        "повторный обход листинга поставил задачи загрузки вторично"
    )
    gate = [
        d
        for d in await _decisions_of_source(session, source)
        if d.stage == "gate" and d.outcome == Outcome.DUPLICATE_BY_URL
    ]
    assert len(gate) == 3, (
        "пропущенная постановка не оставила следа в журнале: повторный обход листинга "
        f"невидим, решений ворот записано {len(gate)}"
    )
    assert all("живая задача" in d.reason for d in gate), (
        f"причина отказа ворот не названа: {[d.reason for d in gate]}"
    )


async def _fetch_page_tasks(session, source: Source) -> list[Task]:
    rows = await session.execute(
        select(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE, Task.source_id == source.id)
        .order_by(Task.url_normalized)
    )
    return list(rows.scalars().all())


async def _decisions_of_source(session, source: Source) -> list[Decision]:
    rows = await session.execute(select(Decision).where(Decision.source_id == source.id))
    return list(rows.scalars().all())
