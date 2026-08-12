"""Таблицы `publication`, `publication_text`, `publication_features`: слой
публикаций — то, что осталось после разбора сырья и загрузки.

Правовая страховка (Task 8 brief, §Context, decision 4): вправе ли этот
проект хранить копии текста стороннего материала — открытый вопрос (см.
план агрегатора, §10.9). Одновременно классификатор требует, чтобы
отвергнутый материал НИКОГДА не удалялся, иначе его recall (доля
пропущенного релевантного материала) невозможно измерить задним числом —
без сохранённых отказов некому подтвердить, что среди них не было ложных.
Эти два требования сталкиваются лбами: юридическая осторожность тянет к
удалению текста, измеримость классификатора тянет к вечному хранению
решения по нему. Поэтому текст живёт ОТДЕЛЬНО от публикации и ОТДЕЛЬНО от
признаков, на которых принято решение: `publication_text` можно будет
зачистить (например, по требованию правообладателя или по истечении срока
хранения — сама ретенция здесь не реализуется), не теряя ни факта решения
(`Publication.outcome`), ни данных, на которых оно основано
(`PublicationFeatures.features`). Каскад направлен только в одну сторону —
удаление `Publication` уносит с собой и текст, и признаки (это её
принадлежность), а удаление `PublicationText` не задевает ничего, кроме
самого себя (признаки переживают удаление текста, ровно как того требует
измеримость classifier'а).

Отдельно — про удаление ИСТОЧНИКА (аудит этапа 0, находка 5.7). До правки
`publication.source_id` стоял `ON DELETE CASCADE`, и один `DELETE FROM
sources` уносил весь корпус калибровки по этому источнику вместе с
признаками — то есть ровно то, что абзац выше объявляет неудаляемым
НИКОГДА. Воспроизведено прогоном:

    после наполнения:         {publication: 1, text: 1, features: 1}
    после удаления текста:    {publication: 1, text: 0, features: 1}
    после удаления источника: {publication: 0, text: 0, features: 0}

Правило, которое теперь держит вся схема: **удаление источника не имеет
права уничтожить ни одной строки другого слоя**. Способов ровно два, и
выбор между ними определяет не вкус, а то, может ли строка пережить
источник: где `source_id` NOT NULL (`publication`, `raw_item`, `task`) —
`ON DELETE RESTRICT`, удаление источника отказывается целиком; где NULL
допустим по смыслу (`fetch`, `decision` — источник мог быть ещё не
определён) — `ON DELETE SET NULL`, строка остаётся, рвётся только связь.
`ON DELETE CASCADE` от `sources` не остаётся нигде; сторож —
`tests/models/test_source_deletion.py`, читающий `pg_constraint`, а не
список моделей.

Почему отказ дешевле: правило `fetching/classify.py` — видимый отказ дёшев,
молчаливая потеря безвозвратна. Упавший `DELETE FROM sources` видит тот, кто
его выполнил; исчезнувший корпус не видит никто. Цена отказа здесь близка к
нулю: вывод источника из обращения в этой системе — состояние
(`SourceState.RETIRED`), а не удаление строки.
"""

from __future__ import annotations

import datetime as dt
import uuid
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Uuid, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base
from orion_aggregator.domain.outcomes import Outcome

_ENUM_LENGTH = 32
"""Тот же запас, что в models/source.py, models/task.py, models/decision.py:
не привязан к конкретному значению, оставлен с запасом."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь, чтобы не создавать импортную
    зависимость `models.publication` -> `models.source` ради приватного
    хелпера.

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


class PublishedAtOrigin(StrEnum):
    """Откуда взята дата публикации — источники по убыванию надёжности, от
    структурированных (лента, schema.org) до угаданных эвристикой."""

    FEED = "feed"
    SCHEMA_ORG = "schema_org"
    META = "meta"
    HTTP_HEADER = "http_header"
    URL_PATH = "url_path"
    HEURISTIC = "heuristic"


class Publication(Base):
    """Строка слоя публикаций: результат разбора одного адреса, независимо
    от того, принят материал классификатором или отвергнут."""

    __tablename__ = "publication"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    # ON DELETE RESTRICT, а не CASCADE: см. докстринг модуля. Публикация не
    # может пережить источник (source_id NOT NULL), поэтому единственный
    # способ не потерять её при удалении источника — не дать удалить
    # источник.
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="RESTRICT"), nullable=False
    )
    # Рабочий конвейер это поле ЗАПОЛНЯЕТ: `Pipeline` передаёт сюда строку
    # сырья, из которой выросла задача (аудит этапа 0, находка 6.2 — до неё
    # связь была заведена схемой, но не подключена, и поле всегда оставалось
    # NULL). NULL при этом остаётся допустимым: публикация может быть создана
    # и другим путём (ручной ввод, ремонтный скрипт, задача старой формы,
    # лежавшая в очереди на момент выкатки), а связь с сырьём — свидетельство
    # происхождения, а не условие существования публикации.
    # Удаление RawItem не должно стирать уже построенную по нему публикацию —
    # отсюда SET NULL, а не CASCADE.
    raw_item_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, sa.ForeignKey("raw_item.id", ondelete="SET NULL"), nullable=True
    )
    fetch_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, sa.ForeignKey("fetch.id", ondelete="SET NULL"), nullable=True
    )
    # UNIQUE — ключ идемпотентности PublicationRepository.upsert (см. ниже):
    # один нормализованный адрес не может породить две строки публикации.
    url_normalized: Mapped[str] = mapped_column(sa.Text, nullable=False, unique=True)
    url_raw: Mapped[str] = mapped_column(sa.Text, nullable=False)
    canonical_url: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    title: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    published_at: Mapped[dt.datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    published_at_origin: Mapped[PublishedAtOrigin | None] = mapped_column(
        _enum_column(PublishedAtOrigin), nullable=True
    )
    language: Mapped[str | None] = mapped_column(sa.String(8), nullable=True)
    author: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    content_sha256: Mapped[str | None] = mapped_column(sa.String(64), nullable=True)
    discovered_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
    extractor_version: Mapped[str] = mapped_column(sa.String(32), nullable=False, default="0")
    parse_rules_version: Mapped[int] = mapped_column(nullable=False, default=1)
    outcome: Mapped[Outcome] = mapped_column(_enum_column(Outcome), nullable=False)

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


class PublicationText(Base):
    """Отделённый от публикации текст. См. докстринг модуля: удаление этой
    строки — единственное, что каскад ЗАДЕВАЕТ ТОЛЬКО ЕЁ САМУ. Направление
    каскада (FK, объявленный здесь → `publication.id`) действует лишь при
    удалении РОДИТЕЛЯ (Publication); удаление ЭТОЙ строки не имеет исходящих
    FK и потому не может каскадом задеть ничего постороннего."""

    __tablename__ = "publication_text"

    publication_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("publication.id", ondelete="CASCADE"), primary_key=True
    )
    text: Mapped[str] = mapped_column(sa.Text, nullable=False)
    char_count: Mapped[int] = mapped_column(nullable=False)
    extracted_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )


class PublicationFeatures(Base):
    """Признаки, на которых классификатор принял решение по публикации —
    переживают удаление текста (см. докстринг модуля): признаки нужны, чтобы
    задним числом посчитать recall классификатора, даже если сам текст уже
    зачищен."""

    __tablename__ = "publication_features"

    publication_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("publication.id", ondelete="CASCADE"), primary_key=True
    )
    features: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    computed_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )


class PublicationRepository:
    """Запись публикаций. `upsert` — единственный метод этого слоя: остальные
    операции над публикациями (обновление после переизвлечения, простановка
    признаков и т.д.) — предмет более поздних задач."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def upsert(
        self,
        *,
        source_id: uuid.UUID,
        url_normalized: str,
        url_raw: str,
        outcome: Outcome,
        raw_item_id: uuid.UUID | None = None,
        fetch_id: uuid.UUID | None = None,
        canonical_url: str | None = None,
        title: str | None = None,
        published_at: dt.datetime | None = None,
        published_at_origin: PublishedAtOrigin | None = None,
        language: str | None = None,
        author: str | None = None,
        content_sha256: str | None = None,
        extractor_version: str = "0",
        parse_rules_version: int = 1,
    ) -> tuple[Publication, bool]:
        """Вставляет публикацию или возвращает уже существующую по
        `url_normalized`. Второй элемент кортежа — True, если строка вставлена
        именно этим вызовом.

        Идемпотентность нужна не абстрактно, а под конкретный сценарий:
        воркер, обработавший материал, падает МЕЖДУ скачиванием/разбором и
        коммитом результата — задача (см. `queue`/`Task`) при этом остаётся
        невыполненной и будет переподхвачена заново после истечения аренды.
        Повторная обработка того же адреса обязана не породить вторую строку
        публикации, а вернуть уже существующую.

        Реализовано как `INSERT ... ON CONFLICT (url_normalized) DO NOTHING
        RETURNING id`, и только если ничего не вернулось — последующий
        `SELECT`. Порядок операций здесь не "сначала SELECT, потом INSERT при
        отсутствии": между такими SELECT и INSERT есть окно, в которое второй
        параллельный воркер успевает вставить ту же строку — это гонка
        (race condition), а не идемпотентность, и именно она должна быть
        исключена, а не подтверждена задним числом кодом, который её не
        видит.
        """
        insert_stmt = (
            pg_insert(Publication)
            .values(
                source_id=source_id,
                raw_item_id=raw_item_id,
                fetch_id=fetch_id,
                url_normalized=url_normalized,
                url_raw=url_raw,
                canonical_url=canonical_url,
                title=title,
                published_at=published_at,
                published_at_origin=published_at_origin,
                language=language,
                author=author,
                content_sha256=content_sha256,
                extractor_version=extractor_version,
                parse_rules_version=parse_rules_version,
                outcome=outcome,
            )
            .on_conflict_do_nothing(index_elements=[Publication.url_normalized])
            .returning(Publication.id)
        )
        result = await self._session.execute(insert_stmt)
        inserted_id = result.scalar_one_or_none()
        if inserted_id is not None:
            inserted = await self._session.execute(
                select(Publication).where(Publication.id == inserted_id)
            )
            return inserted.scalar_one(), True

        existing = await self._session.execute(
            select(Publication).where(Publication.url_normalized == url_normalized)
        )
        return existing.scalar_one(), False
