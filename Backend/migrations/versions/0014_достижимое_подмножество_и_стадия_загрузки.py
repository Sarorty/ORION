"""достижимое подмножество и стадия загрузки

Задача 11 этапа 1 — приёмочные метрики. ТРИ НЕЗАВИСИМЫХ ИЗМЕНЕНИЯ, и каждое
закрывает свою поломку счёта.

1. `reachable_subset` + `reachable_subset_member` — ЗНАМЕНАТЕЛЬ приёмочной
   метрики Р9, снимком в базе, а не флагом в реестре и не файлом рядом с
   кодом. Разбор целиком — в `models/reachable_subset.py`; здесь важно то, что
   держится схемой, а не кодом: `label` уникален, обе ссылки `ON DELETE
   RESTRICT`, а строка члена неизменяема и неудалима триггером. Знаменатель,
   который можно подвинуть одним `UPDATE`, — это подгонка знаменателя, которую
   Р10 запрещает прямым текстом.

2. `fetch.stage` — какая стадия породила строку слоя загрузок. Обе точки записи
   зовут один `pipeline._fetch_row`, поэтому источник, опрошенный 24 раза за
   сутки, давал +24 в числитель `refetch_ratio` и +1 в знаменатель: метрика
   показывала 24 повторных скачивания там, где ни одна СТРАНИЦА не скачивалась
   дважды.

3. `source_observation.unavailable_kind` — вид недоступности `robots.txt` в том
   обходе. Покрытие подмножества обязано отличить «владелец сайта запретил» от
   «хост не отвечал», а оба состояния приходят ОДНИМ исходом
   (`robots_disallowed`: по RFC 9309 §2.3.1.4 недостижимый `robots.txt` значит
   полный запрет). До этой колонки различие лежало только в `details` решения,
   то есть в свободном JSON. Разница не косметическая: первое — законное
   исключение, второе — потерянный материал, ОТ ПОТЕРИ КОТОРОГО МЕТРИКА
   УЛУЧШАЕТСЯ.

ШАГ С ДАННЫМИ ЗДЕСЬ ОДИН — засыпка `fetch.stage`, и он ПРИБЛИЗИТЕЛЬНЫЙ, что
сказано прямо. Строка получает `collect`, если её нормализованный адрес
совпадает с нормализованной точкой входа какого-либо источника, иначе `fetch`.
Правило верно ровно до первого переезда точки входа: после переезда старые
строки листинга опознаются как страницы. Цена принята сознательно — данные до
этапа 1 суть данные разработки, приёмочных чисел на них никто не предъявлял и
не предъявит, а альтернатива (оставить колонку nullable) означала бы, что
метрика вечно живёт с третьим состоянием «стадия неизвестна».

НОРМАЛИЗАЦИЯ В ЗАСЫПКЕ ВОСПРОИЗВЕДЕНА SQL-ВЫРАЖЕНИЕМ, А НЕ ВЫЗОВОМ
`domain.url.normalize_url`: применённая миграция не имеет права зависеть от
изменяемого прикладного кода (тот же принцип, по которому 0006/0011/0013
дублируют список исходов литералами). Выражение покрывает ровно то, на чём
стоит совпадение точки входа, — схему `https`, регистр хоста и завершающий
слэш; всё остальное расхождение уходит в `fetch`, то есть в сторону
СТРОЖАЙШЕГО прочтения: лишняя строка в числителе `refetch_ratio` даёт ложную
тревогу, пропущенная — ложную приёмку.

ОГРАНИЧЕНИЙ СО СЛОВАРЁМ ИСХОДОВ СТАНОВИТСЯ ВОСЕМЬ: седьмое (`fetch.outcome`,
`decision.outcome`, `task.last_outcome`, `publication.outcome`,
`source_observation.outcome` и партиции журнала) считает сторож
`tests/test_migrations_match_models.py::
test_every_outcome_check_in_the_database_accepts_every_outcome`, восьмое —
`reachable_subset_member.probe_outcome`, заводимое здесь. Список исходов
продублирован литералами по той же причине, что в 0006/0011/0013.

Revision ID: 0014
Revises: 0013
Create Date: 2026-08-13 00:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0014"
down_revision: Union[str, Sequence[str], None] = "0013"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# Полный список значений Outcome на момент этой ревизии — идентичен спискам из
# 0006/0011/0013 плюс `not_modified` (заведён 0013). Продублирован здесь по той
# же причине: применённая миграция не зависит от изменяемого прикладного кода.
_OUTCOME_VALUES = (
    "accepted", "disputed_to_analyst", "not_an_article", "duplicate_by_url",
    "duplicate_by_content", "reprint", "translation", "too_old", "future_date",
    "off_topic", "not_modified", "source_unreachable", "page_not_found",
    "redirect_offsite", "bot_protection", "paywall", "robots_disallowed",
    "rate_limited", "timeout", "response_too_large", "text_not_extracted",
    "date_not_parsed", "source_rules_failed", "language_unsupported",
    "unknown_failure",
)

_PIPELINE_STAGE_VALUES = ("queue", "collect", "gate", "fetch", "parse", "classify", "dedup")
"""Стадии конвейера (`journal.PipelineStage`). В `fetch` осмысленны только
`collect` и `fetch`, но перечисление берётся ОБЩЕЕ: второй словарь стадий
разошёлся бы с первым молча, а сузить его здесь значило бы завести именно
второй."""

_UNAVAILABLE_KINDS = ("absent_4xx", "unparsable_body", "undefined_5xx", "unreachable")
"""Виды недоступности `robots.txt` — тот же перечень, что в ревизии 0012 для
`robots_txt.unavailable_kind`."""

_FROZEN_MESSAGE = (
    "состав достижимого подмножества фиксируется до этапа и не пересматривается "
    "(решение Р10): создайте новый снимок с другой меткой"
)

_BACKFILL_STAGE_SQL = """
UPDATE "fetch" AS f
SET stage = 'collect'
WHERE EXISTS (
    SELECT 1
    FROM sources s
    WHERE regexp_replace(lower(s.entry_point_url), '^https?://', 'https://')
          = regexp_replace(lower(f.url_normalized), '^https?://', 'https://')
       OR rtrim(regexp_replace(lower(s.entry_point_url), '^https?://', 'https://'), '/')
          = rtrim(regexp_replace(lower(f.url_normalized), '^https?://', 'https://'), '/')
)
"""
"""Приблизительная засыпка — см. докстринг ревизии. Сравнение идёт по двум
формам сразу (как есть и без завершающего слэша), потому что `url_normalized`
слэш снимает, а `sources.entry_point_url` хранит адрес как его записал
куратор."""


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "reachable_subset",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("label", sa.Text(), nullable=False),
        sa.Column("probed_at", sa.DateTime(timezone=True), nullable=False),
        # NOT NULL: «из какой сети замерено» — не необязательное поле, а
        # половина смысла замера. Ограничение достоверности обязано ехать
        # вместе с данными, а не отдельным абзацем в другом файле.
        sa.Column("network", sa.Text(), nullable=False),
        sa.Column("probe_params", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("document_path", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_reachable_subset")),
        sa.UniqueConstraint("label", name=op.f("uq_reachable_subset_label")),
    )
    op.create_table(
        "reachable_subset_member",
        sa.Column("subset_id", sa.BigInteger(), nullable=False),
        sa.Column("source_id", sa.Uuid(), nullable=False),
        sa.Column("entry_point_url", sa.Text(), nullable=False),
        sa.Column("reachable", sa.Boolean(), nullable=False),
        sa.Column(
            "probe_outcome",
            sa.Enum(
                *_OUTCOME_VALUES,
                name="outcome", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=False,
        ),
        # NOT NULL, как `decision.reason`: вердикт без названной причины — это
        # ровно та единственная строка на все случаи жизни, ради устранения
        # которой заведён журнал решений.
        sa.Column("probe_reason", sa.Text(), nullable=False),
        # RESTRICT, а НЕ CASCADE, и это существенно в обе стороны. По
        # `source_id`: `SET NULL`, как в `decision.source_id`, дал бы
        # молчаливое уменьшение знаменателя при удалении источника — тихое
        # улучшение метрики от действия, к качеству загрузчика отношения не
        # имеющего. По `subset_id`: каскад исполняется СТРОЧНЫМИ `DELETE` по
        # членам, а их отклоняет триггер неизменяемости ниже — то есть
        # объявленный каскад описывал бы поведение, которого нет, и удаление
        # снимка падало бы невнятной ошибкой вместо внятного запрета.
        sa.ForeignKeyConstraint(
            ["subset_id"],
            ["reachable_subset.id"],
            name=op.f("fk_reachable_subset_member_subset_id_reachable_subset"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["sources.id"],
            name=op.f("fk_reachable_subset_member_source_id_sources"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("subset_id", "source_id", name=op.f("pk_reachable_subset_member")),
    )
    op.create_index(
        "ix_reachable_subset_member_subset_id_reachable",
        "reachable_subset_member",
        ["subset_id"],
        unique=False,
        postgresql_where=sa.text("reachable"),
    )

    # НЕИЗМЕНЯЕМОСТЬ — DDL, А НЕ ОБЕЩАНИЕ В ДОКСТРИНГЕ. Изменить состав можно
    # только НОВЫМ снимком с другой меткой, и тогда в отчёте видно, по какой
    # метке посчитано.
    # ERRCODE НАЗНАЧЕН ЯВНО, а не оставлен на умолчание `P0001`
    # (`raise_exception`). Измерено прогоном: asyncpg отдаёт `P0001` как
    # `RaiseError`, а драйвер SQLAlchemy переводит его в БАЗОВЫЙ
    # `sqlalchemy.exc.DBAPIError` — тип, под который подходит любая ошибка базы
    # вообще, включая нарушение внешнего ключа и синтаксическую. Отказ, который
    # вызывающий не может отличить по типу от чего угодно другого, вынуждает
    # ловить всё подряд. `23514` (check_violation) переводится в
    # `sqlalchemy.exc.IntegrityError` — и это ровно то, чем неизменяемость и
    # является: ограничением целостности, а не внутренней ошибкой.
    op.execute(
        f"""
        CREATE FUNCTION reachable_subset_is_frozen() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION '{_FROZEN_MESSAGE}' USING ERRCODE = '23514';
        END;
        $$ LANGUAGE plpgsql
        """
    )
    op.execute(
        """
        CREATE TRIGGER reachable_subset_member_is_frozen
            BEFORE UPDATE OR DELETE ON reachable_subset_member
            FOR EACH ROW EXECUTE FUNCTION reachable_subset_is_frozen()
        """
    )

    # --- 2. Стадия в строке слоя загрузок -----------------------------------
    #
    # Колонка добавляется NULLABLE, засыпается и только потом становится NOT
    # NULL: `ALTER TABLE ... ADD COLUMN ... NOT NULL` без умолчания падает на
    # непустой таблице, а умолчание здесь было бы ровно тем, чего колонка не
    # должна иметь никогда (см. `pipeline._fetch_row`).
    op.add_column(
        "fetch",
        sa.Column(
            "stage",
            sa.Enum(
                *_PIPELINE_STAGE_VALUES,
                name="pipelinestage", native_enum=False, create_constraint=True, length=32,
            ),
            nullable=True,
        ),
    )
    op.execute(_BACKFILL_STAGE_SQL)
    op.execute("UPDATE \"fetch\" SET stage = 'fetch' WHERE stage IS NULL")
    op.alter_column("fetch", "stage", nullable=False)
    op.create_index(
        op.f("ix_fetch_stage_fetched_at"), "fetch", ["stage", "fetched_at"], unique=False
    )

    # --- 3. Вид недоступности в наблюдении за источником --------------------
    op.add_column("source_observation", sa.Column("unavailable_kind", sa.Text(), nullable=True))
    op.create_check_constraint(
        "unavailable_kind",
        "source_observation",
        "unavailable_kind IS NULL OR unavailable_kind IN ("
        + ", ".join(f"'{kind}'" for kind in _UNAVAILABLE_KINDS)
        + ")",
    )
    op.create_index(
        op.f("ix_source_observation_observed_at"),
        "source_observation",
        ["observed_at"],
        unique=False,
    )


def downgrade() -> None:
    """Downgrade schema.

    Порядок обратный порядку `upgrade`. Снимок уходит целиком: оставленный
    пустым, он означал бы знаменатель, которого нет, — а откатившаяся схема
    обязана совпадать с той, что была, а не быть «почти такой же». Триггер и
    функция снимаются ДО таблицы: `DROP TABLE` унёс бы триггер, но функцию
    оставил бы висеть, и повторный `upgrade` упал бы на `CREATE FUNCTION`.
    """
    op.drop_index(op.f("ix_source_observation_observed_at"), table_name="source_observation")
    # Имя даётся КОРОТКОЕ: соглашение об именовании (`db/base.py`) само
    # разворачивает его в `ck_source_observation_unavailable_kind`, а полное имя
    # оно развернуло бы второй раз и получило бы несуществующее ограничение.
    op.drop_constraint("unavailable_kind", "source_observation", type_="check")
    op.drop_column("source_observation", "unavailable_kind")

    op.drop_index(op.f("ix_fetch_stage_fetched_at"), table_name="fetch")
    op.drop_column("fetch", "stage")

    op.execute("DROP TRIGGER IF EXISTS reachable_subset_member_is_frozen ON reachable_subset_member")
    op.execute("DROP FUNCTION IF EXISTS reachable_subset_is_frozen()")
    op.drop_index(
        "ix_reachable_subset_member_subset_id_reachable", table_name="reachable_subset_member"
    )
    op.drop_table("reachable_subset_member")
    op.drop_table("reachable_subset")
