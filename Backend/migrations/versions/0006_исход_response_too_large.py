"""новый исход response_too_large

Ревью задачи 9 (Finding 1): `Downloader.fetch` присваивал превышению
`settings.max_response_bytes` посреди потокового чтения обобщённый исход
`UNKNOWN_FAILURE` — а это ровно то, для чего словарь `Outcome` существует:
конкретное, именуемое состояние («тело больше нашего собственного потолка»)
не должно тратить бюджет метрики «доля обобщённых исходов ≤ 1%», которая
существует именно для того, чтобы отличать НАЗЫВАЕМЫЕ причины от
предшественника, прятавшего четыре разных состояния под одним сообщением.

`RESPONSE_TOO_LARGE` относится к группе `fetch_failed` (взять не удалось) —
семантически это внешний мир оказался больше, чем мы согласны принять, а не
то, что мы сами сломались при разборе уже полученного содержимого
(`extract_failed`).

Четыре CHECK-ограничения ссылаются на полный список значений `Outcome`
литералами (тот же приём и по той же причине, что и в 0003/0004/0005:
применённая историческая миграция не должна зависеть от изменяемого
`domain.outcomes.Outcome`) — их все нужно расширить одним новым значением:

- `task.last_outcome` (`ck_task_outcome`, заведена в 0003)
- `decision.outcome` (`ck_decision_outcome`, заведена в 0004; партиционированная
  родительская таблица — CHECK, применённый к родителю, автоматически
  наследуется всеми существующими и будущими партициями, без отдельного
  прохода по каждой)
- `fetch.outcome` (`ck_fetch_outcome`, заведена в 0005)
- `publication.outcome` (`ck_publication_outcome`, заведена в 0005)

0003/0004/0005 НЕ редактируются задним числом — это исторические ревизии,
воспроизводящие DDL, действовавший на момент их применения (тот же принцип,
что уже используется в докстринге 0004 для `_first_of_next_month`).

Revision ID: 0006
Revises: 0005
Create Date: 2026-08-11 20:00:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0006"
down_revision: Union[str, Sequence[str], None] = "0005"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# Полный список значений Outcome ДО этой миграции — идентичен _OUTCOME_VALUES
# из 0005 (и инлайн-списку CHECK'ов в 0003/0004), продублирован здесь по той
# же причине: применённая миграция не зависит от изменяемого прикладного кода.
_OUTCOME_VALUES_BEFORE = (
    "accepted", "disputed_to_analyst",
    "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
    "translation", "too_old", "future_date", "off_topic",
    "source_unreachable", "page_not_found", "redirect_offsite", "bot_protection",
    "paywall", "robots_disallowed", "rate_limited", "timeout",
    "text_not_extracted", "date_not_parsed", "source_rules_failed",
    "language_unsupported", "unknown_failure",
)

# ... плюс новое значение, вставленное на своё место в группе fetch_failed —
# сразу после timeout, перед group 4 (extract_failed).
_OUTCOME_VALUES_AFTER = (
    "accepted", "disputed_to_analyst",
    "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
    "translation", "too_old", "future_date", "off_topic",
    "source_unreachable", "page_not_found", "redirect_offsite", "bot_protection",
    "paywall", "robots_disallowed", "rate_limited", "timeout", "response_too_large",
    "text_not_extracted", "date_not_parsed", "source_rules_failed",
    "language_unsupported", "unknown_failure",
)

_CONSTRAINTS: tuple[tuple[str, str, str], ...] = (
    # (имя таблицы, имя ограничения, колонка)
    ("task", "ck_task_outcome", "last_outcome"),
    ("decision", "ck_decision_outcome", "outcome"),
    ("fetch", "ck_fetch_outcome", "outcome"),
    ("publication", "ck_publication_outcome", "outcome"),
)


def _values_sql(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def upgrade() -> None:
    """Upgrade schema."""
    # `"fetch"` — в двойных кавычках: FETCH зарезервировано в SQL (курсорный
    # оператор), голое имя таблицы `fetch` не парсится как идентификатор.
    for table, constraint, column in _CONSTRAINTS:
        op.execute(f'ALTER TABLE "{table}" DROP CONSTRAINT {constraint}')
        op.execute(
            f'ALTER TABLE "{table}" ADD CONSTRAINT {constraint} '
            f"CHECK ({column} IN ({_values_sql(_OUTCOME_VALUES_AFTER)}))"
        )


def downgrade() -> None:
    """Downgrade schema.

    Если к моменту отката существует строка со значением
    `response_too_large`, `ADD CONSTRAINT` ниже сам упадёт с "check
    constraint ... is violated by some row" — PostgreSQL проверяет CHECK
    против уже имеющихся данных при добавлении ограничения, отдельная
    ручная проверка здесь была бы декоративной и лишь дублировала бы то,
    что база и так делает надёжнее.
    """
    for table, constraint, column in _CONSTRAINTS:
        op.execute(f'ALTER TABLE "{table}" DROP CONSTRAINT {constraint}')
        op.execute(
            f'ALTER TABLE "{table}" ADD CONSTRAINT {constraint} '
            f"CHECK ({column} IN ({_values_sql(_OUTCOME_VALUES_BEFORE)}))"
        )
