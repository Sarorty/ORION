"""очередь и лимит хоста

Таблица `task`: персистентная очередь работ. Предшественник держал очередь
в памяти без ограничения размера, и она терялась целиком на каждом
шестичасовом перезапуске (Task 6 brief, §Context) — отсюда таблица БД, а не
структура в памяти процесса. `claimed_at`/`lease_until`/`worker_id` несут
аренду задачи: один и тот же воркер, упавший между скачиванием страницы и
коммитом результата, раньше мог получить ту же страницу заново до трёх раз
— `queue.postgres.PostgresTaskQueue.reap_expired` обнаруживает истёкшую
аренду и возвращает задачу в очередь явно, а не полагается на то, что
кто-то заметит зависшую задачу вручную.

Таблица `host_gate`: лимит частоты обращений — на хост, а не на источник
(предшественник выдерживал только «паузу между источниками», хотя несколько
источников могут жить на одном домене). Продвигается той же транзакцией,
что и `claim`, — воркерам не нужна общая память между собой.

Enum-поля (`kind`, `status`, `last_outcome`) хранятся как VARCHAR с
CHECK-ограничением, а не как нативный PostgreSQL enum-тип — тот же приём,
что и в 0002 (нативный enum нельзя расширить внутри транзакции на старых
версиях PG, и миграции с ним мучительны).

Revision ID: 0003
Revises: 0002
Create Date: 2026-08-11 16:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0003"
down_revision: Union[str, Sequence[str], None] = "0002"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "task",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column(
            "kind",
            sa.Enum(
                "collect_list", "fetch_page",
                name="taskkind", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.Enum(
                "ready", "running", "done", "failed", "dead",
                name="taskstatus", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column("source_id", sa.Uuid(), nullable=False),
        sa.Column("url_normalized", sa.String(), nullable=True),
        sa.Column("host", sa.String(), nullable=True),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False),
        sa.Column("run_after", sa.DateTime(timezone=True), nullable=False),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("worker_id", sa.String(), nullable=True),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column(
            "last_outcome",
            sa.Enum(
                "accepted", "disputed_to_analyst",
                "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
                "translation", "too_old", "future_date", "off_topic",
                "source_unreachable", "page_not_found", "redirect_offsite", "bot_protection",
                "paywall", "robots_disallowed", "rate_limited", "timeout",
                "text_not_extracted", "date_not_parsed", "source_rules_failed",
                "language_unsupported", "unknown_failure",
                name="outcome", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=True,
        ),
        sa.Column("last_error", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(
            ["source_id"], ["sources.id"], name=op.f("fk_task_source_id_sources"), ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_task")),
    )
    # Горячий запрос claim(): готовые к выдаче задачи по приоритету и сроку.
    op.create_index(
        op.f("ix_task_claim_ready"), "task", [sa.text("priority DESC"), "run_after"],
        unique=False, postgresql_where=sa.text("status = 'ready'"),
    )
    # Горячий запрос reap_expired(): истёкшие аренды.
    op.create_index(
        op.f("ix_task_lease_until_running"), "task", ["lease_until"],
        unique=False, postgresql_where=sa.text("status = 'running'"),
    )
    op.create_index(op.f("ix_task_host"), "task", ["host"], unique=False)

    op.create_table(
        "host_gate",
        sa.Column("host", sa.String(), nullable=False),
        sa.Column("next_allowed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("min_interval_ms", sa.Integer(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("host", name=op.f("pk_host_gate")),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table("host_gate")
    op.drop_index(op.f("ix_task_host"), table_name="task")
    op.drop_index(
        op.f("ix_task_lease_until_running"), table_name="task",
        postgresql_where=sa.text("status = 'running'"),
    )
    op.drop_index(
        op.f("ix_task_claim_ready"), table_name="task",
        postgresql_where=sa.text("status = 'ready'"),
    )
    op.drop_table("task")
