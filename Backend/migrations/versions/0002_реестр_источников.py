"""реестр источников

Таблица `sources`: реестр живёт в БД, а не в конфиг-файле, читаемом один раз
при старте (Task 4 brief, §Context) — иначе автоматически обнаруженный
источник не может войти в строй без перезапуска, а параллельная запись из
нескольких процессов теряет изменения. Поля здоровья (state,
consecutive_failures, failure_ratio, trust_prior, next_crawl_at, ...)
присутствуют с первого дня, хотя правила перехода между состояниями —
предмет более поздних этапов.

Enum-поля (type, category, state) хранятся как VARCHAR с CHECK-ограничением
(``sa.Enum(..., native_enum=False, create_constraint=True, ...)``), а не как
нативный PostgreSQL enum-тип: нативный enum нельзя расширить внутри
транзакции на старых версиях PG, что делает миграции мучительными.
``create_constraint`` начиная с SQLAlchemy 1.4 по умолчанию False — без
явного True CHECK-ограничение для не-нативного enum не создаётся.

Revision ID: 0002
Revises: 0001
Create Date: 2026-08-11 15:21:55.121505

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0002"
down_revision: Union[str, Sequence[str], None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "sources",
        # --- Группа 1: кто это ---
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("home_url", sa.String(), nullable=False),
        sa.Column("home_url_normalized", sa.String(), nullable=False),
        sa.Column(
            "type",
            sa.Enum(
                "feed", "api", "sitemap", "listing", "telegram",
                name="sourcetype", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column("language", sa.String(length=8), nullable=True),
        sa.Column("owner_org", sa.String(), nullable=True),
        sa.Column(
            "category",
            sa.Enum(
                "research_blog", "vendor_bulletin", "regulator_registry",
                "news_outlet", "community",
                name="sourcecategory", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=True,
        ),
        # --- Группа 2: как обходить ---
        sa.Column("entry_point_url", sa.String(), nullable=False),
        sa.Column("crawl_interval_s", sa.Integer(), nullable=False),
        sa.Column("pagination_rules", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("exclusion_rules", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("request_options", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("robots_override", sa.Boolean(), nullable=False),
        sa.Column("robots_override_reason", sa.String(), nullable=True),
        sa.Column("robots_override_by", sa.String(), nullable=True),
        sa.Column("robots_override_at", sa.DateTime(timezone=True), nullable=True),
        # --- Группа 3: как разбирать ---
        sa.Column("parse_rules", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("parse_rules_version", sa.Integer(), nullable=False),
        # --- Группа 4: как себя ведёт ---
        sa.Column(
            "state",
            sa.Enum(
                "active", "degraded", "dormant", "retired", "quarantined",
                name="sourcestate", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column("last_response_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_accepted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("consecutive_failures", sa.Integer(), nullable=False),
        sa.Column("failure_ratio", sa.Float(), nullable=False),
        sa.Column("median_publish_interval_s", sa.Integer(), nullable=True),
        sa.Column("trust_prior", sa.Float(), nullable=True),
        sa.Column("next_crawl_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_sources")),
        sa.UniqueConstraint("home_url_normalized", name=op.f("uq_sources_home_url_normalized")),
    )
    op.create_index(
        op.f("ix_sources_state_next_crawl_at"), "sources", ["state", "next_crawl_at"], unique=False
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index(op.f("ix_sources_state_next_crawl_at"), table_name="sources")
    op.drop_table("sources")
