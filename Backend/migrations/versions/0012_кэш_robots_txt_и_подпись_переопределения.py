"""кэш robots.txt и подпись переопределения

Задача 8 этапа 1. `robots.txt` у предшественника не читался ВООБЩЕ — ноль
совпадений по коду, — и цена измерена: пятнадцать доменов отвечали отказом в
каждом из 127 циклов обхода. Эта ревизия даёт вежливости место в схеме.

ТРИ НЕЗАВИСИМЫХ ИЗМЕНЕНИЯ, И КАЖДОЕ НУЖНО САМО ПО СЕБЕ.

1. `robots_txt` — общий кэш прочитанных файлов, ключ хост. Не в памяти воркера:
   воркеров несколько, и память каждого умножала бы число обращений к
   `/robots.txt` на число наших процессов, а перезапуск (выкатка — штатная
   операция) обнулял бы её и повторял бы это умножение. CHECK на
   `unavailable_kind` не украшение: по нему различаются РАЗРЕШАЮЩАЯ (4xx, файла
   нет — ограничений нет) и ЗАПРЕЩАЮЩАЯ (5xx, правил мы не знаем) недоступность,
   то есть противоположные решения, и различать их разбором человекочитаемого
   текста было бы ровно той ошибкой, которую исправляет весь журнал решений.
2. `host_gate.robots_crawl_delay_ms` — ОБЪЯВЛЕННАЯ хостом задержка отдельно от
   действующего интервала. Наивное `min_interval_ms = GREATEST(min_interval_ms,
   delay)` сделало бы из интервала храповик: убранный сайтом `Crawl-delay: 35`
   запирал бы хост на 35 секунд навсегда. Действующий интервал пересчитывается
   от объявленного и от умолчания при каждом чтении `robots.txt`; SQL `claim()`
   при этом не меняется — он по-прежнему читает только `min_interval_ms`.
3. `ck_sources_robots_override_is_signed` — переопределение `robots.txt` не
   бывает анонимным. Вторая, независимая линия обороны (первая — в коде ворот),
   тот же приём, что `reason NOT NULL` в журнале решений.

ЧЕГО ЭТА РЕВИЗИЯ НЕ ДЕЛАЕТ — не трогает НИ ОДНОЙ существующей строки. Новая
колонка добавляется с умолчанием NULL («хост задержки не объявлял»), обратной
засыпки нет и быть не может: чужой `robots.txt` за прошлое неизвестен, а
придумать его значило бы завести данные, которых не было. Поэтому и отдельного
сторожа миграции над непустой базой (как `tests/test_migration_0008_backfill.py`)
здесь нет: шагов с данными в ревизии ноль.

ЕДИНСТВЕННОЕ МЕСТО, ГДЕ РЕВИЗИЯ МОЖЕТ УПАСТЬ НА НЕПУСТОЙ БАЗЕ, названо прямо:
CHECK пункта 3 добавляется VALIDATED, то есть проверяет существующие строки. На
строке с `robots_override = true` и пустой подписью `ALTER TABLE` откажет — и это
выбрано намеренно, а не по недосмотру. Альтернатива (`NOT VALID` либо
молчаливая зачистка подписи) означала бы либо схему, которая обещает инвариант и
не держит его, либо потерю решения куратора без его ведома. Отказ виден и
чинится одной строкой SQL; ни одна такая строка сегодня существовать не может —
`robots_override` не выставляет ни одна строка рабочего кода этапа 0.

Revision ID: 0012
Revises: 0011
Create Date: 2026-08-13 00:00:00.000000

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0012"
down_revision: Union[str, Sequence[str], None] = "0011"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_UNAVAILABLE_KIND_CHECK = (
    "unavailable_kind IS NULL OR unavailable_kind IN "
    "('absent_4xx', 'unparsable_body', 'undefined_5xx', 'unreachable')"
)

_OVERRIDE_IS_SIGNED_CHECK = (
    "robots_override = false OR "
    "(robots_override_reason IS NOT NULL AND robots_override_by IS NOT NULL)"
)


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "robots_txt",
        sa.Column("host", sa.String(), nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        # NULL — ответа не было вовсе (сетевой отказ, таймаут, TLS).
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("final_url", sa.Text(), nullable=True),
        # Прочитанный ПРЕФИКС, не более settings.robots_max_bytes; NULL — тела
        # не было вовсе.
        sa.Column("content", sa.Text(), nullable=True),
        sa.Column("content_sha256", sa.String(length=64), nullable=True),
        sa.Column("truncated", sa.Boolean(), nullable=False),
        sa.Column("crawl_delay_ms", sa.Integer(), nullable=True),
        sa.Column("sitemaps", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("unavailable_kind", sa.Text(), nullable=True),
        sa.Column("unavailable_reason", sa.Text(), nullable=True),
        sa.Column("undefined_since", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            _UNAVAILABLE_KIND_CHECK, name=op.f("ck_robots_txt_unavailable_kind")
        ),
        sa.PrimaryKeyConstraint("host", name=op.f("pk_robots_txt")),
    )
    op.add_column("host_gate", sa.Column("robots_crawl_delay_ms", sa.Integer(), nullable=True))
    op.execute(
        "ALTER TABLE sources ADD CONSTRAINT ck_sources_robots_override_is_signed "
        f"CHECK ({_OVERRIDE_IS_SIGNED_CHECK})"
    )


def downgrade() -> None:
    """Downgrade schema.

    Порядок обратный порядку `upgrade`, и кэш уходит целиком: оставленная пустой
    таблица означала бы прочитанные `robots.txt`, которых нет, — а откатившаяся
    схема обязана совпадать с той, что была, а не быть «почти такой же».
    """
    op.execute("ALTER TABLE sources DROP CONSTRAINT ck_sources_robots_override_is_signed")
    op.drop_column("host_gate", "robots_crawl_delay_ms")
    op.drop_table("robots_txt")
