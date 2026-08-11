"""журнал решений и слепок конфигурации

Таблица `config_snapshot`: слепок JSON-конфигурации (пороги классификатора,
версии словарей, feature-флаги), дедуплицированный по SHA-256
канонизированного payload — см. `journal.ConfigSnapshotRegistry.ensure`.

Таблица `decision`: партиционированный помесячно (`PARTITION BY RANGE
(decided_at)`) журнал решений конвейера (Task 7 brief, §Context). Три факта
задают её форму:

1. Единственное сообщение об ошибке предшественника «не удалось определить
   дату» встретилось 3165 раз и скрывало под собой четыре совершенно разных
   состояния — не статья, не по теме, слишком старая публикация и
   самостоятельно испорченный URL; реальных ошибок разбора даты среди них не
   было ни одной. Отсюда — типизированный `outcome` и НЕПУСТАЯ `reason` у
   каждой строки (NOT NULL здесь — вторая линия обороны; первая —
   `ValueError` в `journal.DecisionJournal.record`, отклоняющий пустую и
   пробельную строку раньше, чем она вообще доходит до БД).
2. Эти 3165 строк пришли всего с 79 уникальных адресов (медиана повторов —
   37, максимум — 72): неудача никогда не запоминалась. Объём здесь
   определяется числом УВИДЕННЫХ адресов (один листинг — десятки ссылок, из
   которых публикацией становятся единицы), а не числом скачанных страниц —
   отсюда партиционирование по месяцу и будущее удаление целыми партициями
   (DETACH + DROP), а не построчным DELETE, начиная с 18-месячного возраста
   (сама ретенция — предмет более поздней задачи; здесь только
   партиционирование, к ней готовое).
3. Без записи о том, какая конфигурация породила решение, монитор дрейфа не
   отличит изменение входного потока от собственного изменения системы. А
   если у источника сломались правила разбора и текст извлёкся наполовину,
   классификатор отвергнет хороший материал — без версии правил источника в
   строке охота за причиной уйдёт в модель, хотя неисправность в источнике.
   Отсюда — `config_snapshot_id` и `source_rules_version` как отдельные, а
   не подразумеваемые поля.

Alembic не умеет автогенерировать партиционированные таблицы — DDL таблицы
`decision`, её индексов и партиций написан вручную через `op.execute`, а не
через `op.create_table`.

`source_id` ссылается на `sources(id)` (не на `source` — фактическое имя
таблицы реестра источников, заданное в 0002, множественное число) с
`ON DELETE SET NULL`: решение о URL может быть принято раньше, чем стало
известно, какому источнику он принадлежит, а удаление источника не должно
стирать историю уже принятых по нему решений.

`stage`/`outcome`/`outcome_group` хранятся как VARCHAR(32) с
CHECK-ограничением — тот же приём, что и в 0002/0003 (нативный PostgreSQL
enum нельзя расширить внутри транзакции на старых версиях PG, миграции с ним
мучительны); PARTITION BY здесь ни на что не влияет — CHECK-ограничения
родительской партиционированной таблицы автоматически наследуются всеми её
партициями.

Партиции на текущий и следующий месяц создаются прямо здесь той же логикой,
что использует `journal.ensure_decision_partition` в рантайме: верхняя
граница — явно вычисленное первое число следующего месяца (никаких жёстко
зашитых 31 суток), а «текущий месяц» берётся из часов БД (`now()`), а не
процесса, который выполняет миграцию, — расхождение часовых поясов иначе
могло бы оставить самую первую запись без партиции-дома.

Revision ID: 0004
Revises: 0003
Create Date: 2026-08-11 13:39:08.000000

"""

from datetime import date
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0004"
down_revision: Union[str, Sequence[str], None] = "0003"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _first_of_next_month(d: date) -> date:
    """Первое число месяца, следующего за месяцем `d` — без жёстко зашитых
    31 суток. Тождественна `journal.ensure_decision_partition._first_of_next_month`
    и НАМЕРЕННО продублирована, а не импортирована оттуда: применённая
    историческая миграция не должна зависеть от изменяемого прикладного кода
    — тот же принцип, по которому CHECK-списки значений enum'ов ниже
    захардкожены как литералы, а не получены импортом `Outcome`/
    `OutcomeGroup`/`PipelineStage` (см. докстринг модуля). Если эта функция
    в `journal.py` когда-нибудь изменится, эта копия остаётся как есть —
    так и должно быть: миграция воспроизводит DDL, действовавший на момент
    её применения, а не текущее поведение приложения."""
    if d.month == 12:
        return date(d.year + 1, 1, 1)
    return date(d.year, d.month + 1, 1)


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "config_snapshot",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("content_hash", sa.CHAR(length=64), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_config_snapshot")),
        sa.UniqueConstraint("content_hash", name=op.f("uq_config_snapshot_content_hash")),
    )

    op.execute(
        """
        CREATE TABLE decision (
            id                    bigserial      NOT NULL,
            decided_at            timestamptz    NOT NULL DEFAULT now(),
            source_id             uuid           NULL,
            stage                 varchar(32)    NOT NULL,
            outcome               varchar(32)    NOT NULL,
            outcome_group         varchar(32)    NOT NULL,
            reason                text           NOT NULL,
            url_raw               text           NULL,
            url_normalized        text           NULL,
            config_snapshot_id    bigint         NOT NULL,
            source_rules_version  integer        NOT NULL DEFAULT 1,
            details               jsonb          NOT NULL DEFAULT '{}'::jsonb,
            CONSTRAINT pk_decision PRIMARY KEY (id, decided_at),
            CONSTRAINT fk_decision_source_id_sources FOREIGN KEY (source_id)
                REFERENCES sources(id) ON DELETE SET NULL,
            CONSTRAINT fk_decision_config_snapshot_id_config_snapshot FOREIGN KEY (config_snapshot_id)
                REFERENCES config_snapshot(id),
            CONSTRAINT ck_decision_pipelinestage CHECK (
                stage IN ('collect', 'gate', 'fetch', 'parse', 'classify', 'dedup')
            ),
            CONSTRAINT ck_decision_outcome CHECK (
                outcome IN (
                    'accepted', 'disputed_to_analyst',
                    'not_an_article', 'duplicate_by_url', 'duplicate_by_content', 'reprint',
                    'translation', 'too_old', 'future_date', 'off_topic',
                    'source_unreachable', 'page_not_found', 'redirect_offsite', 'bot_protection',
                    'paywall', 'robots_disallowed', 'rate_limited', 'timeout',
                    'text_not_extracted', 'date_not_parsed', 'source_rules_failed',
                    'language_unsupported', 'unknown_failure'
                )
            ),
            CONSTRAINT ck_decision_outcomegroup CHECK (
                outcome_group IN ('taken', 'not_material', 'fetch_failed', 'extract_failed')
            )
        ) PARTITION BY RANGE (decided_at);
        """
    )
    op.execute("CREATE INDEX ix_decision_outcome_decided_at ON decision (outcome, decided_at);")
    op.execute("CREATE INDEX ix_decision_source_decided_at ON decision (source_id, decided_at);")
    op.execute("CREATE INDEX ix_decision_url_normalized ON decision (url_normalized);")

    # Партиции на текущий и следующий месяц. «Текущий» берём из часов БД
    # (now()), а не процесса Python, выполняющего миграцию (см. докстринг
    # модуля) — расхождение часовых поясов иначе могло бы оставить самую
    # первую запись без партиции-дома.
    conn = op.get_bind()
    current_month: date = conn.execute(
        sa.text("SELECT date_trunc('month', now())::date")
    ).scalar_one()
    next_month = _first_of_next_month(current_month)
    after_next_month = _first_of_next_month(next_month)
    # Литералы дат встроены прямо в текст DDL, а не переданы как bind
    # parameters: asyncpg/PostgreSQL не поддерживают параметры расширенного
    # протокола в CREATE TABLE (проверено эмпирически — попытка передать
    # :start/:end как параметры падает с "the server expects 0 arguments for
    # this query"). Инъекции не возникает: start/end вычислены этой же
    # функцией из часов БД, а не получены извне.
    for start, end in ((current_month, next_month), (next_month, after_next_month)):
        partition_name = f"decision_{start:%Y_%m}"
        conn.execute(
            sa.text(
                f'CREATE TABLE IF NOT EXISTS "{partition_name}" PARTITION OF decision '
                f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
            )
        )


def downgrade() -> None:
    """Downgrade schema."""
    op.execute("DROP TABLE decision")  # партиции падают вместе с родителем
    op.drop_table("config_snapshot")
