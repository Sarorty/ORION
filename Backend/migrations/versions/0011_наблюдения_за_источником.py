"""наблюдения за источником

Задача 7 этапа 1. Этап 0 завёл поля здоровья источника, но их не писала ни одна
строка рабочего кода; эта ревизия даёт месту, куда их писать, и заводит базовую
линию — то, ради чего этап 8 сможет различить три состояния деградации
(источник замолчал сам / мы перестали его понимать / нас перестали пускать).

ТРИ НЕЗАВИСИМЫХ ИЗМЕНЕНИЯ, И КАЖДОЕ НУЖНО САМО ПО СЕБЕ.

1. `source_observation` — по строке на ПОПЫТКУ обхода (неудачная задача
   повторяется, и один обход оставляет столько строк, сколько было попыток;
   счёт «за обход» сводит их по `crawl_id`). Не партиционируется намеренно:
   горизонт — тысяча источников при обходе от часа до суток, то есть единицы
   миллионов строк в год, а срок жизни базовой линии ДОЛЬШЕ срока жизни
   журнала решений (тот ретенцируется отцеплением партиций через 18 месяцев).
   Жила бы базовая линия в журнале — этап 8 калибровался бы по окну, которое
   сам же и удаляет.
2. `sources.failure_ratio_window_n` — размер окна, по которому посчитана доля
   неудач. Одна неудача из одного наблюдения и пятьдесят из пятидесяти дают
   одно и то же число; без второго поля молодой источник неотличим от мёртвого.
3. `fetch.crawl_id` + индекс — связь СТРАНИЦЫ с обходом, который её породил.
   Величина «доля принятых публикаций от числа скачанных» считается по одному
   обходу, а не по календарному окну: иначе она смешивает обходы разных дней и
   разных версий правил разбора.

ЧЕГО ЭТА РЕВИЗИЯ НЕ ДЕЛАЕТ — не трогает НИ ОДНОЙ существующей строки. Обе новые
колонки добавляются с умолчанием (`0` и `NULL`), обратной засыпки нет и быть не
может: наблюдений за прошлые обходы не существует, а `crawl_id` у загрузок,
сделанных до появления планировщика, восстановить не из чего — придумать его
значило бы завести данные, которых не было. Поэтому и отдельного сторожа
миграции над непустой базой (как `tests/test_migration_0008_backfill.py`) здесь
нет: сторожить нечего, шагов с данными в ревизии ноль.

`failure_ratio_window_n` берёт `DEFAULT 0` и в схеме, и в модели — то есть у
источника без наблюдений окно пусто, а не «посчитано по нулю наблюдений и вышло
ноль неудач». Разница видна в том же месте, что и у `trust_prior`: отсутствие
основания не есть хорошее основание.

Revision ID: 0011
Revises: 0010
Create Date: 2026-08-13 00:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0011"
down_revision: Union[str, Sequence[str], None] = "0010"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_OUTCOME_VALUES = (
    "accepted", "disputed_to_analyst",
    "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
    "translation", "too_old", "future_date", "off_topic",
    "source_unreachable", "page_not_found", "redirect_offsite", "bot_protection",
    "paywall", "robots_disallowed", "rate_limited", "timeout", "response_too_large",
    "text_not_extracted", "date_not_parsed", "source_rules_failed",
    "language_unsupported", "unknown_failure",
)

_OUTCOME_GROUP_VALUES = ("taken", "not_material", "fetch_failed", "extract_failed")


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "source_observation",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source_id", sa.Uuid(), nullable=False),
        sa.Column("crawl_id", sa.Uuid(), nullable=False),
        sa.Column("task_id", sa.Uuid(), nullable=True),
        sa.Column(
            "observed_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.Column(
            "outcome",
            sa.Enum(
                *_OUTCOME_VALUES,
                name="outcome", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        # Денормализовано рядом с исходом — тем же приёмом, что
        # `decision.outcome_group`: доля неудач считается по окну одним
        # оператором, и без этих двух колонок он повторял бы разбиение исходов
        # по группам прямо в SQL, то есть завёл бы вторую копию
        # `domain.outcomes`, расходящуюся с первой молча.
        sa.Column(
            "outcome_group",
            sa.Enum(
                *_OUTCOME_GROUP_VALUES,
                name="outcomegroup", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        sa.Column("counts_as_failure", sa.Boolean(), nullable=False),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("content_size", sa.Integer(), nullable=True),
        sa.Column("content_sha256", sa.String(length=64), nullable=True),
        sa.Column("elapsed_ms", sa.Integer(), nullable=True),
        # NULL ≠ 0: «до подсчёта не дошли» (обход не добрался до разбора
        # списка) — не то же самое, что «ссылок не было».
        sa.Column("links_found", sa.Integer(), nullable=True),
        # jsonb, а не число: пропуски ПО ПРИЧИНАМ. Одно число здесь стирало бы
        # ровно тот сигнал, по которому этап 8 отличает «мы перестали его
        # понимать» от «источник замолчал».
        sa.Column("links_skipped", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("links_passed_gate", sa.Integer(), nullable=True),
        sa.Column("links_enqueued", sa.Integer(), nullable=True),
        sa.Column("schedule_lag_s", sa.Double(), nullable=True),
        sa.Column("parse_rules_version", sa.Integer(), server_default=sa.text("1"), nullable=False),
        # RESTRICT, как у `raw_item`/`publication`/`task` (ревизия 0007), а НЕ
        # CASCADE. Инвариант этапа 0 (аудит, находка 5.7): удаление источника
        # не имеет права уничтожить ни одной строки другого слоя. Базовая
        # линия — корпус калибровки этапа 8, задним числом не
        # восстанавливаемый, и каскад унёс бы его одним `DELETE FROM sources`
        # молча. Отказ дёшев: вывод источника из обращения здесь и так не
        # удаление, а состояние (`SourceState.RETIRED`).
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["sources.id"],
            name=op.f("fk_source_observation_source_id_sources"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_source_observation")),
    )
    op.create_index(
        op.f("ix_source_observation_source_id_observed_at"),
        "source_observation",
        ["source_id", "observed_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_source_observation_crawl_id"), "source_observation", ["crawl_id"], unique=False
    )

    op.add_column(
        "sources",
        sa.Column("failure_ratio_window_n", sa.Integer(), server_default=sa.text("0"), nullable=False),
    )
    op.add_column("fetch", sa.Column("crawl_id", sa.Uuid(), nullable=True))
    op.create_index(op.f("ix_fetch_crawl_id"), "fetch", ["crawl_id"], unique=False)


def downgrade() -> None:
    """Downgrade schema.

    Порядок обратный порядку `upgrade`, и таблица наблюдений уходит целиком:
    оставленная пустой, она означала бы базовую линию, которой нет, — а
    откатившаяся схема обязана совпадать с той, что была, а не быть «почти
    такой же».
    """
    op.drop_index(op.f("ix_fetch_crawl_id"), table_name="fetch")
    op.drop_column("fetch", "crawl_id")
    op.drop_column("sources", "failure_ratio_window_n")
    op.drop_index(op.f("ix_source_observation_crawl_id"), table_name="source_observation")
    op.drop_index(
        op.f("ix_source_observation_source_id_observed_at"), table_name="source_observation"
    )
    op.drop_table("source_observation")
