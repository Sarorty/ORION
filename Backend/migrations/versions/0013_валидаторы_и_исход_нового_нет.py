"""валидаторы и исход нового нет

Задача 9 этапа 1. Условных запросов у предшественника не было ВОВСЕ — ноль
совпадений по коду, а в заголовках стоял `Cache-Control: max-age=0`, то есть
кэш отключался намеренно. Цена измерена его же логами: за 127 циклов обхода
10 635 ответов «такая статья уже есть» против 405 новых — 3,7% полезной работы.

ДВА НЕЗАВИСИМЫХ ИЗМЕНЕНИЯ.

1. Новый, 25-й исход `not_modified` в группе 2 («материал оказался не тем»):
   опрос состоялся, система сработала правильно, материала не появилось.
   Расширяются CHECK-ограничения, перечисляющие словарь исходов литералами.
2. Таблица `http_validator` — `ETag`/`Last-Modified` по адресу. Ключ АДРЕС, а
   не источник: валидатор принадлежит ресурсу, а источник уже на этом этапе
   бывает с несколькими точками входа (директивы `Sitemap` задачи 8, индексы
   карт задачи 10). Разбор целиком — в `models/http_validator.py`.

ОГРАНИЧЕНИЙ СО СЛОВАРЁМ ИСХОДОВ ПЯТЬ, А НЕ ЧЕТЫРЕ, и пятое стоит назвать
отдельно, потому что найдено оно не чтением, а прогоном. Четыре известны с
ревизии 0006 (`task.last_outcome`, `decision.outcome`, `fetch.outcome`,
`publication.outcome`), а пятое — `source_observation.outcome` — завела ревизия
0011 внутри `create_table` через `sa.Enum(create_constraint=True)`, и отдельной
строкой оно не названо нигде. Пропусти его — и первый же обход, закончившийся
новым исходом, падал бы `IntegrityError` на записи наблюдения, то есть ровно на
том пути, ради которого исход и заводится. Автогенерация здесь слепа по
построению (см. `db/autogenerate.py`, следствие пункта 2), поэтому вместе с
ревизией заведён сторож
`tests/test_migrations_match_models.py::test_every_outcome_check_in_the_database_accepts_every_outcome`:
он читает `pg_constraint` и сверяет КАЖДЫЙ такой CHECK со словарём `Outcome`.

`decision` партиционирована: CHECK, применённый к родителю, наследуется всеми
существующими и будущими партициями, отдельного прохода по ним не требуется.
Исторические ревизии (0003/0004/0005/0006/0011) НЕ редактируются: они
воспроизводят DDL, действовавший на момент их применения.

ШАГОВ С ДАННЫМИ В РЕВИЗИИ НОЛЬ. Новая таблица создаётся пустой; расширение
CHECK ни одной существующей строки не трогает и упасть на непустой базе не
может — список значений только расширяется. Отсюда и отсутствие сторожа над
непустой базой (как `tests/test_migration_0008_backfill.py`): проверять нечего.

Revision ID: 0013
Revises: 0012
Create Date: 2026-08-13 00:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0013"
down_revision: Union[str, Sequence[str], None] = "0012"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# Полный список значений Outcome ДО этой миграции — идентичен спискам из
# 0006 и 0011, продублирован здесь по той же причине: применённая миграция не
# зависит от изменяемого прикладного кода.
_OUTCOME_VALUES_BEFORE = (
    "accepted", "disputed_to_analyst",
    "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
    "translation", "too_old", "future_date", "off_topic",
    "source_unreachable", "page_not_found", "redirect_offsite", "bot_protection",
    "paywall", "robots_disallowed", "rate_limited", "timeout", "response_too_large",
    "text_not_extracted", "date_not_parsed", "source_rules_failed",
    "language_unsupported", "unknown_failure",
)

# ... плюс новое значение, вставленное на своё место в группе not_material —
# последним в группе, перед группой fetch_failed.
_OUTCOME_VALUES_AFTER = (
    "accepted", "disputed_to_analyst",
    "not_an_article", "duplicate_by_url", "duplicate_by_content", "reprint",
    "translation", "too_old", "future_date", "off_topic", "not_modified",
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
    # Пятое, заведённое ревизией 0011 внутри create_table (см. докстринг).
    ("source_observation", "ck_source_observation_outcome", "outcome"),
)

_NOT_EMPTY_CHECK = "etag IS NOT NULL OR last_modified IS NOT NULL"


def _values_sql(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _rewrite_outcome_checks(values: tuple[str, ...]) -> None:
    # `"fetch"` — в двойных кавычках: FETCH зарезервировано в SQL (курсорный
    # оператор), голое имя таблицы `fetch` не парсится как идентификатор.
    for table, constraint, column in _CONSTRAINTS:
        op.execute(f'ALTER TABLE "{table}" DROP CONSTRAINT {constraint}')
        op.execute(
            f'ALTER TABLE "{table}" ADD CONSTRAINT {constraint} '
            f"CHECK ({column} IN ({_values_sql(values)}))"
        )


def upgrade() -> None:
    """Upgrade schema."""
    _rewrite_outcome_checks(_OUTCOME_VALUES_AFTER)
    op.create_table(
        "http_validator",
        sa.Column("url_normalized", sa.Text(), nullable=False),
        # Обе строки — ДОСЛОВНО как их выдал сервер: без переформатирования
        # даты и без снятия кавычек и префикса `W/`. Любое приведение рискует
        # не совпасть с тем, что сервер сравнивает, а цена несовпадения —
        # полное тело вместо 304.
        sa.Column("etag", sa.Text(), nullable=True),
        sa.Column("last_modified", sa.Text(), nullable=True),
        sa.Column("source_id", sa.Uuid(), nullable=True),
        sa.Column("fetch_id", sa.Uuid(), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        # Строка без единого валидатора означала бы пустой условный запрос.
        # Прямое следствие для конвейера: `store(...)` зовётся только когда
        # ответ принёс хоть один валидатор — иначе не пустая строка, а
        # IntegrityError.
        sa.CheckConstraint(_NOT_EMPTY_CHECK, name=op.f("ck_http_validator_not_empty")),
        # SET NULL, а не CASCADE: валидатор принадлежит РЕСУРСУ и переживает
        # удаление и источника, и строки загрузки. Осиротевшая строка безвредна
        # — адрес просто перестаёт запрашиваться.
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["sources.id"],
            name=op.f("fk_http_validator_source_id_sources"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["fetch_id"],
            ["fetch.id"],
            name=op.f("fk_http_validator_fetch_id_fetch"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("url_normalized", name=op.f("pk_http_validator")),
    )


def downgrade() -> None:
    """Downgrade schema.

    Порядок обратный порядку `upgrade`, и таблица уходит целиком: оставленная
    пустой, она означала бы прочитанные валидаторы, которых нет.

    Если к моменту отката существует строка со значением `not_modified`,
    `ADD CONSTRAINT` сам упадёт с "check constraint ... is violated by some
    row" — PostgreSQL проверяет CHECK против уже имеющихся данных при
    добавлении ограничения, и ручная проверка здесь лишь дублировала бы то,
    что база делает надёжнее.
    """
    op.drop_table("http_validator")
    _rewrite_outcome_checks(_OUTCOME_VALUES_BEFORE)
