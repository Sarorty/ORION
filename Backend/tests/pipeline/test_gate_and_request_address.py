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

from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import func, select

from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.models.decision import Decision
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import Publication, PublicationRepository
from orion_aggregator.models.raw_item import RawItem
from orion_aggregator.models.source import Source
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind

from .conftest import _load_fixture, _Route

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


async def _crawl(pipeline, source: Source) -> None:
    await pipeline.enqueue_source(source)
    while await pipeline.run_once("w1"):
        pass


async def _publication(session, url_normalized: str) -> Publication | None:
    row = await session.execute(
        select(Publication).where(Publication.url_normalized == url_normalized)
    )
    return row.scalar_one_or_none()


async def _fetches(session, url_normalized: str) -> list[Fetch]:
    rows = await session.execute(select(Fetch).where(Fetch.url_normalized == url_normalized))
    return list(rows.scalars().all())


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
    session, pipeline, http_routes, recorded_requests
):
    """Прогон из 3.1 сверки: статья отдаёт 503 на первом обходе и 200 на
    втором. До правки второй обход не доходил до сети вовсе — адрес уже был
    в `raw_item`, ворота отклоняли его как дубль, и на полке навсегда
    оставалась строка с исходом `source_unreachable` и пустым
    `content_sha256`."""
    article = "https://a.example/flaky"
    http_routes["https://a.example/flaky-feed/"] = _Route(200, _ATOM, body=_atom_feed(article))
    http_routes[article] = _Route(503, _HTML, body=_load_fixture("unit42_article_1.html"))
    source = await _feed_source(session, "flaky", "https://a.example/flaky-feed/")

    await _crawl(pipeline, source)

    first_attempt = await _fetches(session, article)
    assert [f.outcome for f in first_attempt] == [Outcome.SOURCE_UNREACHABLE]

    # Сервер починился.
    http_routes[article] = _Route(200, _HTML, body=_load_fixture("unit42_article_1.html"))
    await _crawl(pipeline, source)

    assert _requested(recorded_requests, article) == 2  # второй обход реально дошёл до сети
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

    await _crawl(pipeline, source)

    gate = [d for d in await _decisions(session, settled) if d.stage == "gate"]
    assert [d.outcome for d in gate] == [Outcome.DUPLICATE_BY_URL]
    assert await _fetches(session, settled) == []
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
    смотрели только на ВТОРОГО — на проверку группы в `_process_fetch_page`,
    которая не даёт конвейеру создать публикацию на исходах групп 3-4. Пока
    нетерминальной публикации в базе не возникает, предикат ворот с фильтром
    по `_TERMINAL_OUTCOMES` и без него ведёт себя одинаково, поэтому снятие
    фильтра не роняло ни одного теста: набор давал зелёный свет на удаление
    «избыточной» проверки, возвращающее дефект 3.1 сверки.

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

    await _crawl(pipeline, source)

    gate = [d for d in await _decisions(session, unsettled) if d.stage == "gate"]
    assert [d.outcome for d in gate] == []
    # Обход реально дошёл до сети — по ИСХОДНОМУ адресу (сверка 3.2).
    assert _requested(recorded_requests, "https://a.example/blog/campaign-one/") == 1
    assert [f.outcome for f in await _fetches(session, unsettled)] == [Outcome.ACCEPTED]


async def test_a_failed_fetch_writes_fetch_and_journal_but_no_publication(
    session, pipeline, http_routes
):
    """Ответ 1, пункт 2: полка хранит материал, а не следы неудач. Строка
    `fetch` и решение в журнале пишутся всегда — теряться не должно ничего,
    но на полку неудачная загрузка не попадает."""
    article = "https://a.example/bot-protected"
    http_routes["https://a.example/protected-feed/"] = _Route(200, _ATOM, body=_atom_feed(article))
    source = await _feed_source(session, "protected", "https://a.example/protected-feed/")

    await _crawl(pipeline, source)

    assert await _publication(session, article) is None
    fetches = await _fetches(session, article)
    assert [f.outcome for f in fetches] == [Outcome.BOT_PROTECTION]
    fetch_decisions = [d for d in await _decisions(session, article) if d.stage == "fetch"]
    assert [d.outcome for d in fetch_decisions] == [Outcome.BOT_PROTECTION]
    assert all(d.reason for d in fetch_decisions)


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

    await _crawl(pipeline, source)

    tasks = await session.execute(
        select(func.count())
        .select_from(Task)
        .where(Task.kind == TaskKind.FETCH_PAGE, Task.url_normalized == article)
    )
    assert tasks.scalar_one() == 1
    assert _requested(recorded_requests, article) == 1
    assert len(await _fetches(session, article)) == 1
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

    await _crawl(pipeline, source)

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
        fetches = await _fetches(session, normalized)
        assert [f.final_url for f in fetches] == [raw]


async def test_a_relative_feed_link_is_requested_against_the_final_feed_address(
    session, pipeline, http_routes, recorded_requests
):
    """Место, где ответ 2 оказался неполон: `FeedEntry.url_raw` — ссылка из
    ленты КАК ЕСТЬ, и она бывает относительной (`collectors/feed.py`
    достраивает от финального адреса только нормализованную форму). Запрос
    по такой строке ушёл бы в `httpx` без схемы и хоста и вернулся бы
    `source_unreachable` — сеть тут ни при чём. Поэтому в `payload` задачи
    кладётся исходный адрес, ДОСТРОЕННЫЙ от финального адреса ленты, и
    ненормализованный."""
    http_routes["https://a.example/relative-feed/"] = _Route(
        200, _ATOM, body=_atom_feed("/relative/article/")
    )
    http_routes["https://a.example/relative/article/"] = _Route(
        200, _HTML, body=_load_fixture("unit42_article_3.html")
    )
    source = await _feed_source(session, "relative", "https://a.example/relative-feed/")

    await _crawl(pipeline, source)

    assert _requested(recorded_requests, "https://a.example/relative/article/") == 1
    publication = await _publication(session, "https://a.example/relative/article")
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
    `not_an_article` — исходом группы 2, той самой, которую
    `pipeline._TERMINAL_GROUPS` считает окончательным разбором адреса, — а
    приёмка ровно тот же случай («тип не назван, определить не смогли»)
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
    http_routes[feed] = _Route(200, _ATOM, body=_atom_feed("ftp://a.example/archive.zip"))
    source = await _feed_source(session, "broken-links", feed)

    await _crawl(pipeline, source)

    rows = await session.execute(
        select(Decision).where(Decision.source_id == source.id, Decision.url_normalized.is_(None))
    )
    skipped = list(rows.scalars().all())
    assert [d.outcome for d in skipped] == [Outcome.UNKNOWN_FAILURE]
    assert [d.outcome_group for d in skipped] == [OutcomeGroup.EXTRACT_FAILED]
    assert "не нормализовались" in skipped[0].reason
