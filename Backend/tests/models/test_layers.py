"""Тесты слоёв данных: сырьё (`RawItem`), загрузки (`Fetch`), публикации
(`Publication`/`PublicationText`/`PublicationFeatures`) — Task 8.

Пять тестов ниже прямо привязаны к решениям задачи (см. task-8-brief.md,
§Context и §Decisions):

- идемпотентность upsert по `url_normalized` — решение Р1, защита от
  повторной обработки после падения воркера между скачиванием и коммитом;
- `Fetch.final_url` — урок §3.5 (потерянный источник из-за относительных
  ссылок, достроенных от исходного, а не финального адреса);
- отделение текста от публикации и её признаков — решение Р5, правовая
  страховка под открытый вопрос 10.9 (текст можно будет удалить, признаки —
  никогда, иначе неизмерим recall классификатора);
- гетерогенный `payload` в `RawItem` — состав полей у разных типов
  источников различается (§5 плана);
- двусторонняя связь `Publication.raw_item_id` — переизвлечение публикации
  из уже сохранённого сырья должно быть штатной операцией (§5 плана).
"""

from datetime import UTC, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
import sqlalchemy.exc

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.domain.url import resolve_link
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import (
    Publication,
    PublicationFeatures,
    PublicationRepository,
    PublicationText,
)
from orion_aggregator.models.raw_item import RawItem, RawItemKind
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def source(session) -> Source:
    src = Source(
        name="Unit 42",
        home_url="https://unit42.paloaltonetworks.com/",
        type=SourceType.FEED,
        entry_point_url="https://unit42.paloaltonetworks.com/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


async def _publication_count(session, url_normalized: str) -> int:
    result = await session.execute(
        sa.select(sa.func.count())
        .select_from(Publication)
        .where(Publication.url_normalized == url_normalized)
    )
    return result.scalar_one()


async def test_upsert_is_idempotent_by_normalized_url(session, source):
    """Повторная обработка после падения обработчика не создаёт дубля (решение Р1)."""
    repo = PublicationRepository(session)
    first, created_first = await repo.upsert(
        source_id=source.id,
        url_normalized="https://a.example/x",
        url_raw="https://a.example/x",
        outcome=Outcome.ACCEPTED,
    )
    second, created_second = await repo.upsert(
        source_id=source.id,
        url_normalized="https://a.example/x",
        url_raw="https://a.example/x",
        outcome=Outcome.ACCEPTED,
    )

    assert (created_first, created_second) == (True, False)
    # Оба вызова обязаны указывать на одну и ту же строку.
    assert first.id == second.id
    assert await _publication_count(session, "https://a.example/x") == 1


async def test_fetch_records_the_final_url_after_redirects(session, source):
    """Уроки §3.5: без финального адреса относительные ссылки теряют поддомен."""
    fetch = Fetch(
        source_id=source.id,
        url_normalized="https://example.com/a",
        final_url="https://research.example.com/a",
        status_code=200,
        outcome=Outcome.ACCEPTED,
    )
    session.add(fetch)
    await session.flush()
    await session.refresh(fetch)

    assert fetch.final_url != fetch.url_normalized
    assert fetch.final_url == "https://research.example.com/a"

    # Это и есть провал предшественника, воспроизведённый и исправленный:
    # относительная ссылка, достроенная от ИСХОДНОГО адреса, теряет поддомен
    # и превращается в 404; достроенная от ФИНАЛЬНОГО — остаётся рабочей.
    resolved_from_final = resolve_link(fetch.final_url, "/posts/one")
    resolved_from_original = resolve_link(fetch.url_normalized, "/posts/one")

    assert resolved_from_final == "https://research.example.com/posts/one"
    assert resolved_from_original == "https://example.com/posts/one"
    assert resolved_from_final != resolved_from_original


async def test_deleting_the_text_keeps_the_publication_and_its_features(session, source):
    """Правовая страховка Р5 под открытый вопрос 10.9: удаление PublicationText
    не должно каскадить ни на Publication, ни на PublicationFeatures — иначе
    признаки отвергнутого классификатором материала исчезали бы вместе с
    текстом, и recall стал бы неизмерим."""
    publication = Publication(
        source_id=source.id,
        url_normalized="https://a.example/keep",
        url_raw="https://a.example/keep",
        outcome=Outcome.ACCEPTED,
    )
    session.add(publication)
    await session.flush()

    text_row = PublicationText(publication_id=publication.id, text="содержимое", char_count=10)
    features_row = PublicationFeatures(
        publication_id=publication.id, features={"lang": "ru", "length": 10}
    )
    session.add_all([text_row, features_row])
    await session.flush()

    await session.delete(text_row)
    await session.flush()

    remaining_text = await session.execute(
        sa.select(PublicationText).where(PublicationText.publication_id == publication.id)
    )
    assert remaining_text.scalar_one_or_none() is None

    remaining_publication = await session.execute(
        sa.select(Publication).where(Publication.id == publication.id)
    )
    assert remaining_publication.scalar_one_or_none() is not None

    remaining_features = await session.execute(
        sa.select(PublicationFeatures).where(PublicationFeatures.publication_id == publication.id)
    )
    assert remaining_features.scalar_one_or_none() is not None


async def test_deleting_the_publication_removes_its_text_and_features(session, source):
    """Обратное направление того же каскада (решение Р5): удаление Publication
    само по себе — не деятельность классификатора, а, например, ретенция или
    ручная зачистка мусора — стирает и текст, и признаки. Каскад проверяется
    на уровне БД (FK ON DELETE CASCADE), а не эмулируется в Python."""
    publication = Publication(
        source_id=source.id,
        url_normalized="https://a.example/gone",
        url_raw="https://a.example/gone",
        outcome=Outcome.ACCEPTED,
    )
    session.add(publication)
    await session.flush()
    publication_id = publication.id

    text_row = PublicationText(publication_id=publication_id, text="содержимое", char_count=10)
    features_row = PublicationFeatures(publication_id=publication_id, features={"lang": "ru"})
    session.add_all([text_row, features_row])
    await session.flush()

    await session.delete(publication)
    await session.flush()

    remaining_text = await session.execute(
        sa.select(PublicationText).where(PublicationText.publication_id == publication_id)
    )
    remaining_features = await session.execute(
        sa.select(PublicationFeatures).where(PublicationFeatures.publication_id == publication_id)
    )
    assert remaining_text.scalar_one_or_none() is None
    assert remaining_features.scalar_one_or_none() is None


async def test_raw_payload_accepts_heterogeneous_shapes(session, source):
    """Состав полей у разных типов источников различается (§5 плана): RSS-запись
    и сообщение телеграм-канала не имеют ничего общего в наборе ключей, и
    payload обязан принять оба без потерь."""
    feed_item = RawItem(
        source_id=source.id,
        kind=RawItemKind.FEED_ENTRY,
        url_raw="https://a.example/feed-item",
        url_normalized="https://a.example/feed-item",
        payload={"title": "Заголовок", "summary": "Текст записи", "guid": "abc-123"},
    )
    telegram_item = RawItem(
        source_id=source.id,
        kind=RawItemKind.TELEGRAM_MESSAGE,
        url_raw="https://t.me/channel/42",
        url_normalized="https://t.me/channel/42",
        payload={"message_id": 42, "views": 1000, "has_media": True},
    )
    session.add_all([feed_item, telegram_item])
    await session.flush()
    await session.refresh(feed_item)
    await session.refresh(telegram_item)

    assert feed_item.kind is RawItemKind.FEED_ENTRY
    assert telegram_item.kind is RawItemKind.TELEGRAM_MESSAGE
    # Наборы ключей не пересекаются и оба сохраняются целиком — ни одна
    # схема не навязывает общую форму payload.
    assert set(feed_item.payload.keys()) == {"title", "summary", "guid"}
    assert set(telegram_item.payload.keys()) == {"message_id", "views", "has_media"}
    assert feed_item.payload["guid"] == "abc-123"
    assert telegram_item.payload["message_id"] == 42


async def test_publication_links_back_to_its_raw_item(session, source):
    """Связь между слоями двусторонняя: переизвлечение — штатная операция (§5).
    Publication.raw_item_id, прочитанный заново из БД, обязан указывать на тот
    же RawItem, из которого публикация была построена."""
    raw_item = RawItem(
        source_id=source.id,
        kind=RawItemKind.LISTING_LINK,
        url_raw="https://a.example/article",
        url_normalized="https://a.example/article",
        payload={},
    )
    session.add(raw_item)
    await session.flush()

    publication = Publication(
        source_id=source.id,
        raw_item_id=raw_item.id,
        url_normalized="https://a.example/article",
        url_raw="https://a.example/article",
        outcome=Outcome.ACCEPTED,
    )
    session.add(publication)
    await session.flush()

    reloaded = await session.execute(sa.select(Publication).where(Publication.id == publication.id))
    loaded_publication = reloaded.scalar_one()
    assert loaded_publication.raw_item_id == raw_item.id


async def test_direct_duplicate_insert_violates_the_unique_constraint(session, source):
    """Уникальность url_normalized — ограничение схемы, а не только поведение
    PublicationRepository.upsert: прямая вставка второй строки в обход
    репозитория обязана упасть с IntegrityError, иначе уникальность существует
    только в дисциплине вызывающего кода."""
    first = Publication(
        source_id=source.id,
        url_normalized="https://a.example/dup",
        url_raw="https://a.example/dup",
        outcome=Outcome.ACCEPTED,
    )
    session.add(first)
    await session.flush()

    second = Publication(
        source_id=source.id,
        url_normalized="https://a.example/dup",
        url_raw="https://a.example/dup",
        outcome=Outcome.ACCEPTED,
    )
    session.add(second)
    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await session.flush()
