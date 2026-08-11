"""слои данных

Три таблицы одного слоя конвейера (Task 8 brief, §Context):

1. `raw_item` — сырой слой: то, что источник отдал как есть. Набор полей у
   RSS-записи, элемента API, строки sitemap, ссылки с листинга и сообщения
   телеграм-канала не имеет ничего общего и меняется чаще, чем что-либо ещё
   в системе, поэтому `payload` — `jsonb`, а не набор типизированных колонок.
2. `fetch` — слой загрузок: одна попытка получить содержимое по
   нормализованному адресу. `final_url` хранится обязательным (NOT NULL) и
   отдельно от `url_normalized`: источник был потерян целиком, потому что
   относительные ссылки со страницы достраивались от адреса, которым
   источник был СКОНФИГУРИРОВАН, а не от адреса, на который в итоге привёл
   редирект, — из-за чего терялся поддомен и все ссылки превращались в 404
   (`domain/url.py`, §3.5).
3. `publication`/`publication_text`/`publication_features` — слой публикаций.
   Текст живёт ОТДЕЛЬНО от строки публикации и ОТДЕЛЬНО от признаков, на
   которых принято решение классификатора: вправе ли проект хранить копии
   стороннего текста — открытый юридический вопрос (план агрегатора, §10.9),
   а классификатору признаки отвергнутого материала нужны НАВСЕГДА, иначе
   его recall никогда не измерить задним числом. Каскад удаления направлен
   только в одну сторону: `publication_text.publication_id` и
   `publication_features.publication_id` ссылаются на `publication.id` с
   `ON DELETE CASCADE` — удаление публикации уносит и текст, и признаки, —
   но удаление СТРОКИ `publication_text` не имеет исходящих FK и потому не
   способно задеть ничего, кроме себя.

Причина, по которой все три таблицы живут в той же базе, что и `sources`,
`task`, `decision`, а не в отдельной БД под сырьё: граница между двумя
разными СУБД — это распределённая операция без транзакции, на которой
документы теряются или дублируются.

`raw_item.source_id` и `publication.source_id` — `ON DELETE CASCADE`
(сырьё и публикации принадлежат источнику так же, как задачи в `task`,
§0003). `fetch.source_id`, `publication.raw_item_id`,
`publication.fetch_id` — `ON DELETE SET NULL` по той же причине, что и
`decision.source_id` (§0004): удаление источника/сырья/загрузки не должно
стирать уже полученный по нему результат следующего слоя.

`publication.url_normalized` — UNIQUE: ключ идемпотентности
`PublicationRepository.upsert` (`INSERT ... ON CONFLICT (url_normalized) DO
NOTHING RETURNING id`), защищающей от дублей при повторной обработке одного
и того же адреса воркером, переподхватившим задачу после чужого падения.

Enum-поля (`raw_item.kind`, `fetch.outcome`, `publication.published_at_origin`,
`publication.outcome`) хранятся как VARCHAR с CHECK-ограничением, а не как
нативный PostgreSQL enum-тип — тот же приём и по той же причине, что в
0002/0003/0004 (нативный enum нельзя расширить внутри транзакции на старых
версиях PG, миграции с ним мучительны).

Revision ID: 0005
Revises: 0004
Create Date: 2026-08-11 17:30:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0005"
down_revision: Union[str, Sequence[str], None] = "0004"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_OUTCOME_VALUES = (
    "accepted", "disputed_to_analyst",
    "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
    "translation", "too_old", "future_date", "off_topic",
    "source_unreachable", "page_not_found", "redirect_offsite", "bot_protection",
    "paywall", "robots_disallowed", "rate_limited", "timeout",
    "text_not_extracted", "date_not_parsed", "source_rules_failed",
    "language_unsupported", "unknown_failure",
)


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "raw_item",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("source_id", sa.Uuid(), nullable=False),
        sa.Column(
            "kind",
            sa.Enum(
                "feed_entry", "api_item", "sitemap_entry", "listing_link", "telegram_message",
                name="rawitemkind", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column("url_raw", sa.Text(), nullable=False),
        sa.Column("url_normalized", sa.Text(), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "discovered_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["source_id"], ["sources.id"], name=op.f("fk_raw_item_source_id_sources"), ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_raw_item")),
    )
    op.create_index(op.f("ix_raw_item_url_normalized"), "raw_item", ["url_normalized"], unique=False)

    op.create_table(
        "fetch",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("source_id", sa.Uuid(), nullable=True),
        sa.Column("url_normalized", sa.Text(), nullable=False),
        # Финальный адрес ПОСЛЕ всех редиректов — см. докстринг модуля выше и
        # models/fetch.py: без него относительные ссылки со скачанной
        # страницы достраиваются от неверной базы, и источник можно
        # потерять безвозвратно, как это произошло у предшественника.
        sa.Column("final_url", sa.Text(), nullable=False),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("response_headers", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("content_sha256", sa.String(length=64), nullable=True),
        sa.Column("content_size", sa.Integer(), nullable=True),
        sa.Column("elapsed_ms", sa.Integer(), nullable=True),
        sa.Column("cascade_step", sa.String(length=32), nullable=True),
        sa.Column(
            "outcome",
            sa.Enum(
                *_OUTCOME_VALUES,
                name="outcome", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column(
            "fetched_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["source_id"], ["sources.id"], name=op.f("fk_fetch_source_id_sources"), ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_fetch")),
    )
    op.create_index(op.f("ix_fetch_url_normalized"), "fetch", ["url_normalized"], unique=False)

    op.create_table(
        "publication",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("source_id", sa.Uuid(), nullable=False),
        sa.Column("raw_item_id", sa.Uuid(), nullable=True),
        sa.Column("fetch_id", sa.Uuid(), nullable=True),
        sa.Column("url_normalized", sa.Text(), nullable=False),
        sa.Column("url_raw", sa.Text(), nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=True),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "published_at_origin",
            sa.Enum(
                "feed", "schema_org", "meta", "http_header", "url_path", "heuristic",
                name="publishedatorigin", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=True,
        ),
        sa.Column("language", sa.String(length=8), nullable=True),
        sa.Column("author", sa.Text(), nullable=True),
        sa.Column("content_sha256", sa.String(length=64), nullable=True),
        sa.Column(
            "discovered_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.Column("extractor_version", sa.String(length=32), nullable=False),
        sa.Column("parse_rules_version", sa.Integer(), nullable=False),
        sa.Column(
            "outcome",
            sa.Enum(
                *_OUTCOME_VALUES,
                name="outcome", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["source_id"], ["sources.id"], name=op.f("fk_publication_source_id_sources"), ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["raw_item_id"], ["raw_item.id"], name=op.f("fk_publication_raw_item_id_raw_item"), ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["fetch_id"], ["fetch.id"], name=op.f("fk_publication_fetch_id_fetch"), ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_publication")),
        sa.UniqueConstraint("url_normalized", name=op.f("uq_publication_url_normalized")),
    )

    op.create_table(
        "publication_text",
        sa.Column("publication_id", sa.Uuid(), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("char_count", sa.Integer(), nullable=False),
        sa.Column(
            "extracted_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["publication_id"], ["publication.id"],
            name=op.f("fk_publication_text_publication_id_publication"), ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("publication_id", name=op.f("pk_publication_text")),
    )

    op.create_table(
        "publication_features",
        sa.Column("publication_id", sa.Uuid(), nullable=False),
        sa.Column("features", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "computed_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["publication_id"], ["publication.id"],
            name=op.f("fk_publication_features_publication_id_publication"), ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("publication_id", name=op.f("pk_publication_features")),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table("publication_features")
    op.drop_table("publication_text")
    op.drop_table("publication")
    op.drop_index(op.f("ix_fetch_url_normalized"), table_name="fetch")
    op.drop_table("fetch")
    op.drop_index(op.f("ix_raw_item_url_normalized"), table_name="raw_item")
    op.drop_table("raw_item")
