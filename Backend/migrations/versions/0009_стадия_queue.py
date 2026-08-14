"""стадия queue в журнале решений

Задача 4 этапа 1 (Р5): смерть задачи по исчерпании попыток пишется в журнал
решений отдельной записью, и стадия у неё своя — `queue`, а не `fetch`.

Почему не `fetch`, и причина ровно одна: «попыток на страницу» — вторая
публикуемая величина Р9 — считается ИМЕННО ПО РЕШЕНИЯМ СТАДИИ ЗАГРУЗКИ, и одна
и та же неудачная попытка попала бы в этот счёт дважды: как отказ загрузки и как
смерть задачи. Долю успешных скачиваний стадия загрузки не задела бы вовсе — её
знаменатель считается ПО АДРЕСАМ, и вторая строка о том же адресе его не
удваивает.

Чего эта стадия НЕ означает: она не выводит записи из метрик. Доля обобщённых
исходов видит её наравне со всеми остальными (`metrics.generic_outcome_share` —
фильтра по стадии там нет намеренно): запись о смерти есть решение о материале,
и метрика спрашивает ровно одно — назвала ли система, что произошло. Двойной
счёт снимается наличием отдельной стадии там, где он опасен, а не сокрытием
стадии от всех метрик разом.

Список значений `stage` выписан литералами ДО и ПОСЛЕ — тот же приём и по той
же причине, что в 0006 (расширение `ck_decision_outcome` под
`response_too_large`): применённая историческая миграция не должна зависеть от
изменяемого `journal.PipelineStage`. 0004 задним числом НЕ редактируется — она
воспроизводит DDL, действовавший на момент её применения.

`decision` — партиционированная родительская таблица: CHECK, применённый к
родителю, автоматически наследуется всеми существующими и будущими партициями,
отдельного прохода по ним не нужно (та же оговорка стоит в 0006).

Миграция трогает только СХЕМУ: ни одной строки не читает и не пишет, поэтому
отдельного сторожа на данных (по образцу `tests/test_migration_0008_backfill.py`)
ей не требуется. Сторожем служит обычная сюита: тесты конвейера пишут решение
стадии `queue` в базу, мигрированную на head, и без этой ревизии падают на
нарушении CHECK.

Revision ID: 0009
Revises: 0008
Create Date: 2026-08-12 12:00:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0009"
down_revision: Union[str, Sequence[str], None] = "0008"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_CONSTRAINT = "ck_decision_pipelinestage"

# Полный список значений PipelineStage ДО этой миграции — идентичен инлайн-
# списку CHECK'а в 0004.
_STAGE_VALUES_BEFORE = ("collect", "gate", "fetch", "parse", "classify", "dedup")

# ... плюс новое значение. Стоит первым — очередь предшествует обходу листинга,
# и порядок здесь читается человеком; на семантику CHECK он не влияет.
_STAGE_VALUES_AFTER = ("queue", "collect", "gate", "fetch", "parse", "classify", "dedup")


def _values_sql(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def upgrade() -> None:
    """Upgrade schema."""
    op.execute(f"ALTER TABLE decision DROP CONSTRAINT {_CONSTRAINT}")
    op.execute(
        f"ALTER TABLE decision ADD CONSTRAINT {_CONSTRAINT} "
        f"CHECK (stage IN ({_values_sql(_STAGE_VALUES_AFTER)}))"
    )


def downgrade() -> None:
    """Downgrade schema.

    Если к моменту отката в журнале есть решение стадии `queue`, `ADD
    CONSTRAINT` ниже сам упадёт с "check constraint ... is violated by some
    row": PostgreSQL проверяет CHECK против уже имеющихся данных при добавлении
    ограничения, и отдельная ручная проверка здесь лишь дублировала бы то, что
    база делает надёжнее (та же оговорка — в 0006).
    """
    op.execute(f"ALTER TABLE decision DROP CONSTRAINT {_CONSTRAINT}")
    op.execute(
        f"ALTER TABLE decision ADD CONSTRAINT {_CONSTRAINT} "
        f"CHECK (stage IN ({_values_sql(_STAGE_VALUES_BEFORE)}))"
    )
