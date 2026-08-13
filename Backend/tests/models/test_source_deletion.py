"""Что делает с остальными слоями удаление строки `sources`.

Инвариант, который стерегут эти тесты (аудит этапа 0, находка 5.7):
**удаление источника не имеет права уничтожить ни одной строки другого
слоя.** Он не абстрактный. Докстринг `models/publication.py` объявляет, что
отвергнутый классификатором материал не удаляется НИКОГДА — иначе recall
(долю пропущенного релевантного материала) невозможно измерить задним
числом. Пока `publication.source_id` стоял `ON DELETE CASCADE`, один
`DELETE FROM sources` уносил корпус калибровки по этому источнику вместе с
признаками, на которых были приняты решения, и докстринг был не описанием
схемы, а ложным утверждением о ней.

Способов выполнить инвариант ровно два, и оба здесь проверены:

- строка не может пережить источник (`source_id` NOT NULL) — тогда удаление
  источника ОТКАЗЫВАЕТСЯ целиком (`ON DELETE RESTRICT`): `raw_item`,
  `publication`, `task`;
- строка переживает источник (`source_id` NULL допустим) — тогда рвётся
  только связь (`ON DELETE SET NULL`): `fetch`, `decision`.

`ON DELETE CASCADE` от `sources` не остаётся нигде, и последний тест файла
следит за этим по `pg_constraint`, а не по перечислению моделей: новый слой,
заведённый с каскадом, будет пойман, даже если про него забудут написать
отдельный тест.

Почему отказ, а не тихое удаление: см. докстринг
`fetching/classify.py` — ложная приёмка молчалива и безвозвратна, видимый
отказ дёшев. `DELETE FROM sources`, упавший с `ForeignKeyViolation`, виден
тому, кто его выполнил; исчезнувший корпус — никому. Вывод источника из
обращения в этой системе и так не удаление, а состояние
(`SourceState.RETIRED`), поэтому цена отказа — ноль.
"""

import uuid
from datetime import UTC, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
import sqlalchemy.exc

from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import PipelineStage
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.publication import (
    Publication,
    PublicationFeatures,
    PublicationText,
)
from orion_aggregator.models.raw_item import RawItem, RawItemKind
from orion_aggregator.models.source import Source
from orion_aggregator.models.source_observation import SourceObservation
from orion_aggregator.models.task import Task
from orion_aggregator.queue.protocol import TaskKind

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def source(session) -> Source:
    src = Source(
        name="Cascade Test Source",
        home_url="https://cascade.example/",
        type=SourceType.FEED,
        entry_point_url="https://cascade.example/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


async def _delete_source(session, source_id) -> None:
    """Удаление источника внутри вложенного savepoint'а.

    Без него откат неудавшегося `DELETE` уносил бы и подготовку теста:
    фикстура `session` держит весь тест в одной транзакции, и
    `session.rollback()` вернул бы её к состоянию до вставок, после чего
    проверять «строки на месте» было бы не на чем.
    """
    async with session.begin_nested():
        await session.execute(sa.delete(Source).where(Source.id == source_id))


async def _count(session, model) -> int:
    result = await session.execute(sa.select(sa.func.count()).select_from(model))
    return result.scalar_one()


async def test_deleting_a_source_with_publications_is_refused(session, source):
    """Прямая находка 5.7: публикация, её текст и её признаки переживают
    попытку удалить источник, потому что попытка не удаётся."""
    publication = Publication(
        source_id=source.id,
        url_normalized="https://cascade.example/one",
        url_raw="https://cascade.example/one",
        # Именно отвергнутый материал: ради него и написан инвариант.
        outcome=Outcome.OFF_TOPIC,
    )
    session.add(publication)
    await session.flush()
    session.add_all(
        [
            PublicationText(publication_id=publication.id, text="тело", char_count=4),
            PublicationFeatures(publication_id=publication.id, features={"lang": "ru"}),
        ]
    )
    await session.flush()

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await _delete_source(session, source.id)

    assert await _count(session, Publication) == 1
    assert await _count(session, PublicationText) == 1
    assert await _count(session, PublicationFeatures) == 1
    assert await _count(session, Source) == 1


async def test_deleting_a_source_with_raw_items_is_refused(session, source):
    """Сырьё — тот же корпус, что и публикации: по нему переизвлекают
    публикацию, когда правила разбора исправлены (§5 плана). Каскад уносил и
    его."""
    session.add(
        RawItem(
            source_id=source.id,
            kind=RawItemKind.FEED_ENTRY,
            url_raw="https://cascade.example/two",
            url_normalized="https://cascade.example/two",
            payload={"title": "что-то"},
        )
    )
    await session.flush()

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await _delete_source(session, source.id)

    assert await _count(session, RawItem) == 1


async def test_deleting_a_source_with_tasks_is_refused(session, source):
    """Задача — не корпус, но и не пустое место: невыполненная задача, стёртая
    вместе с источником, уносит адрес, который был обнаружен и никуда не
    записан больше. Правило то же — видимый отказ дешевле молчаливой потери."""
    session.add(
        Task(
            kind=TaskKind.FETCH_PAGE,
            source_id=source.id,
            url_normalized="https://cascade.example/three",
            host="cascade.example",
            payload={},
        )
    )
    await session.flush()

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await _delete_source(session, source.id)

    assert await _count(session, Task) == 1


async def test_deleting_a_source_with_observations_is_refused(session, source):
    """Базовая линия обходов — тот же корпус калибровки, что и отвергнутые
    публикации, и по той же причине: задним числом эти факты не
    восстанавливаются (Р6). Каскад унёс бы её одним `DELETE FROM sources`
    молча, а именно молчаливость и делает такую потерю невосполнимой."""
    session.add(
        SourceObservation(
            source_id=source.id,
            crawl_id=uuid.uuid4(),
            outcome=Outcome.ACCEPTED,
            outcome_group=OutcomeGroup.TAKEN,
            counts_as_failure=False,
            parse_rules_version=1,
        )
    )
    await session.flush()

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await _delete_source(session, source.id)

    assert await _count(session, SourceObservation) == 1


async def test_deleting_a_source_keeps_fetch_rows_and_only_clears_the_link(session, source):
    """Вторая половина инварианта: где `source_id` допускает NULL, строка
    переживает источник, теряя только связь. Это ровно то, что уже обещали
    докстринги `models/fetch.py` и `models/decision.py`, — здесь проверяется,
    что обещание исполняется и после смены остальных каскадов."""
    fetch = Fetch(
        source_id=source.id,
        url_normalized="https://cascade.example/four",
        final_url="https://cascade.example/four",
        status_code=200,
        outcome=Outcome.ACCEPTED,
        stage=PipelineStage.FETCH,
    )
    session.add(fetch)
    await session.flush()
    fetch_id = fetch.id

    await session.execute(sa.delete(Source).where(Source.id == source.id))
    await session.flush()

    surviving = await session.execute(sa.select(Fetch).where(Fetch.id == fetch_id))
    row = surviving.scalar_one()
    await session.refresh(row)
    assert row.source_id is None


async def test_no_foreign_key_to_sources_deletes_rows_on_cascade(session):
    """Сторож инварианта на уровне схемы, а не перечня моделей.

    `confdeltype` в `pg_constraint`: 'c' — CASCADE, 'r' — RESTRICT, 'n' —
    SET NULL, 'a' — NO ACTION. Любая новая таблица, сославшаяся на `sources`
    с каскадом, провалит этот тест, даже если отдельного теста про неё никто
    не написал. Партиции `decision` попадают в выборку наравне с родителем —
    и обязаны подчиняться тому же правилу.
    """
    result = await session.execute(
        sa.text(
            """
            -- Имя берётся из pg_class, а не из regclass: regclass печатает
            -- `"fetch"` в кавычках (FETCH — зарезервированное слово).
            -- confdeltype объявлена как "char" — asyncpg отдаёт её байтами,
            -- поэтому приведение к text здесь обязательно.
            SELECT child.relname AS child, con.conname, con.confdeltype::text
            FROM pg_constraint con
            JOIN pg_class child ON child.oid = con.conrelid
            WHERE con.contype = 'f' AND con.confrelid = 'sources'::regclass
            ORDER BY child.relname, con.conname
            """
        )
    )
    constraints = [(row.child, row.conname, row.confdeltype) for row in result]

    assert constraints, "ни одного FK на sources не найдено — тест смотрит не туда"
    cascading = [(child, name) for child, name, deltype in constraints if deltype == "c"]
    assert cascading == [], (
        "FK на sources с ON DELETE CASCADE: удаление источника молча уничтожит "
        f"строки этих таблиц — {cascading}"
    )
    by_child = {child: deltype for child, _, deltype in constraints}
    assert by_child["raw_item"] == "r"
    assert by_child["publication"] == "r"
    assert by_child["task"] == "r"
    assert by_child["source_observation"] == "r"
    assert by_child["fetch"] == "n"
    assert by_child["decision"] == "n"
