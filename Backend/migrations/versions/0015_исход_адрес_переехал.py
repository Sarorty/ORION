"""новый исход address_moved

Разбор ПЕРВОГО прогона этапа 1, до починок («разбор коротких тел», раздел 4):
загрузчик сравнивал запрошенный и конечный адреса ТОЛЬКО ПО ХОСТУ, поэтому
редирект в пределах одного хоста (`/blog/<статья>` -> `/blog/`) проходил молча,
а приёмка тела про адрес не знает вовсе. 148 адресов из 4300 принятых на стадии
загрузки получили тело чужого адреса и стали публикациями; 143 из них — Cato
Networks, и все они получили один и тот же индекс блога (одна сумма sha256 на
96 адресов).

Корпус назван, а число Cato исправлено со 101 на 143 по пересчёту обеих
выгрузок: 101 не встречается ни в одной. Правка ТЕКСТОВАЯ — тело миграции,
её `revision`/`down_revision` и список значений не тронуты, применённая
ревизия ведёт себя ровно так же.

`address_moved` относится к группе `fetch_failed` (взять не удалось): материала
по запрошенному адресу мы не получили — это не суждение о том, что материал
оказался не тем. Задачу исход закрывает (повтор даст тот же редирект), АДРЕС —
нет (тела запрошенного адреса мы не видели, класть на полку нечего).

Четыре CHECK-ограничения ссылаются на полный список значений `Outcome`
литералами (тот же приём и по той же причине, что в 0003/0004/0005/0006/0013:
применённая историческая миграция не должна зависеть от изменяемого
`domain.outcomes.Outcome`) — их все нужно расширить одним новым значением:

- `task.last_outcome` (`ck_task_outcome`, заведена в 0003)
- `decision.outcome` (`ck_decision_outcome`, заведена в 0004; партиционированная
  родительская таблица — CHECK, применённый к родителю, наследуется всеми
  существующими и будущими партициями)
- `fetch.outcome` (`ck_fetch_outcome`, заведена в 0005)
- `publication.outcome` (`ck_publication_outcome`, заведена в 0005)

Пятое и шестое места, где перечисление тоже живёт и где его легко забыть,
названы поимённо:

- `source_observation.outcome` (`ck_source_observation_outcome`, заведена в 0011
  внутри `create_table`);
- `reachable_subset_member.probe_outcome`
  (`ck_reachable_subset_member_outcome`, заведена в 0014 там же).

Обеим колонкам новый исход сегодня не пишет никто: наблюдение ведётся по исходу
ОБХОДА, а обход — это листинг, которому вопрос о переезде адреса не задаётся
вовсе (см. `Downloader.fetch`, условие `expecting`); проба достижимости —
разовый замер точки входа. Ограничения всё равно расширяются: словарь исходов
один на все таблицы, а колонка, принимающая двадцать пять значений из двадцати
шести, — это отложенный `IntegrityError` в тот день, когда писать в неё начнут
откуда-то ещё. Оба ограничения нашёл не автор миграции, а сторож
`tests/test_migrations_match_models.py::
test_every_outcome_check_in_the_database_accepts_every_outcome`, и ровно за этим
он написан.

Revision ID: 0015
Revises: 0014
Create Date: 2026-08-13 22:00:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0015"
down_revision: Union[str, Sequence[str], None] = "0014"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# Полный список значений Outcome ДО этой миграции — идентичен `_OUTCOME_VALUES`
# из 0014.
_OUTCOME_VALUES_BEFORE = (
    "accepted", "disputed_to_analyst", "not_an_article", "duplicate_by_url",
    "duplicate_by_content", "reprint", "translation", "too_old", "future_date",
    "off_topic", "not_modified", "source_unreachable", "page_not_found",
    "redirect_offsite", "bot_protection", "paywall", "robots_disallowed",
    "rate_limited", "timeout", "response_too_large", "text_not_extracted",
    "date_not_parsed", "source_rules_failed", "language_unsupported",
    "unknown_failure",
)

# ... плюс новое значение, вставленное на своё место в группе fetch_failed —
# сразу после `redirect_offsite`, с которым оно составляет пару «редирект увёл
# на чужой хост» / «редирект увёл на другой адрес того же хоста».
_OUTCOME_VALUES_AFTER = (
    "accepted", "disputed_to_analyst", "not_an_article", "duplicate_by_url",
    "duplicate_by_content", "reprint", "translation", "too_old", "future_date",
    "off_topic", "not_modified", "source_unreachable", "page_not_found",
    "redirect_offsite", "address_moved", "bot_protection", "paywall",
    "robots_disallowed", "rate_limited", "timeout", "response_too_large",
    "text_not_extracted", "date_not_parsed", "source_rules_failed",
    "language_unsupported", "unknown_failure",
)

_CONSTRAINTS: tuple[tuple[str, str, str], ...] = (
    # (имя таблицы, имя ограничения, колонка)
    ("task", "ck_task_outcome", "last_outcome"),
    ("decision", "ck_decision_outcome", "outcome"),
    ("fetch", "ck_fetch_outcome", "outcome"),
    ("publication", "ck_publication_outcome", "outcome"),
    ("source_observation", "ck_source_observation_outcome", "outcome"),
    ("reachable_subset_member", "ck_reachable_subset_member_outcome", "probe_outcome"),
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

    Если к моменту отката существует строка со значением `address_moved`,
    `ADD CONSTRAINT` ниже сам упадёт с "check constraint ... is violated by
    some row" — PostgreSQL проверяет CHECK против уже имеющихся данных при
    добавлении ограничения, отдельная ручная проверка здесь была бы
    декоративной.
    """
    for table, constraint, column in _CONSTRAINTS:
        op.execute(f'ALTER TABLE "{table}" DROP CONSTRAINT {constraint}')
        op.execute(
            f'ALTER TABLE "{table}" ADD CONSTRAINT {constraint} '
            f"CHECK ({column} IN ({_values_sql(_OUTCOME_VALUES_BEFORE)}))"
        )
