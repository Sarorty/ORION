"""живая задача на адрес

Решение Р4 этапа 1. Две половины, одна ревизия — потому что обе правят
таблицу `task` и обе бессмысленны поодиночке.

**Уникальность — по виду работы.** У предшественника повторный обход того же
листинга ставил те же адреса вторично, и страница качалась дважды; порог
приёмки «повторных скачиваний ≤ 1,05» ломался не воротами, а очередью.
Индексов два, и `kind` стоит в предикате КАЖДОГО — не для красоты:

* обход НЕСЁТ адрес точки входа, а два разных источника вправе иметь одну
  точку входа, поэтому уникальность обхода — по ПАРЕ (источник, адрес);
  общий индекс по одному адресу заставил бы второй источник голодать;
* разбор индекса карт сайта ставит на каждую вложенную карту новую
  COLLECT_LIST того же источника, пока родительская ещё `running`, поэтому
  уникальность «одна живая задача обхода на источник» отсекла бы их все;
* без `kind` в предикате строка попадает под ОБА индекса, а назвать в
  арбитре `ON CONFLICT` можно только один — второй сработает исключением и
  разорвёт транзакцию вызывающего (`duplicate key value violates unique
  constraint`, измерено на PG 17).

Предикат частичный по `ready`/`running`: `done` и `dead` не закрывают адрес.
«Разобран ли адрес окончательно» — вопрос ворот конвейера, а не очереди.

**Исходный адрес переезжает из `payload` в колонку `task.url_raw`.** До этой
ревизии его доставали SQL-выражением по ключам `payload` в очереди и
Python-двойником в конвейере; копии успели разъехаться тремя способами
(порядок ключей, пустая строка, не-строковые значения) и были сведены как
явно временный шов. Шов кончается здесь. Границу это чинит такую: пока адрес
доставался выражением по `payload`, очередь держала у себя соглашение
конвейера о ключах — знание, которое ей не принадлежит.

**Порядок шагов существенен, и каждый следующий зависит от предыдущего.**

1. Колонка `url_raw` и её обратная засыпка.
2. Живые задачи обхода БЕЗ адреса получают адрес — иначе уникальность их не
   видит вовсе (NULL в PostgreSQL различны, частичный индекс их пропускает),
   и первая же новая задача обхода того же источника встанет рядом.
3. Свёртка уже существующих живых дублей — ПОСЛЕ шага 2, потому что шаг 2
   сам может их породить: две задачи обхода одного источника без адреса
   получают один и тот же адрес.
4. И только теперь `CREATE UNIQUE INDEX`: на непустой базе с дублями он
   упал бы.

`downgrade` удаляет оба индекса и колонку. Свёрнутые дубли обратно НЕ
воскрешаются: они помечены `dead` с названной причиной, адрес при этом не
потерян — `dead` постановку не блокирует, и следующий обход поставит его
заново.

Revision ID: 0008
Revises: 0007
Create Date: 2026-08-12 22:07:31.208940

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0008"
down_revision: Union[str, Sequence[str], None] = "0007"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# Выражение, которым очередь ЧИТАЛА исходный адрес из `payload` до этой
# ревизии (`queue.postgres._TASK_URL_RAW_SQL`, снятая здесь же). Выписано
# ЛИТЕРАЛОМ, а не импортом константы: миграция обязана делать одно и то же
# через год, когда константы уже нет.
#
# Три оговорки в нём — не украшение, а ровно те три признака, по которым две
# копии разбора однажды разъехались, и засыпка обязана повторить снятую копию
# ДОСЛОВНО, иначе адрес у старых строк поедет:
#
#   * порядок ключей: `entry_point_url` ПЕРВЫМ (COLLECT_LIST), `url_raw`
#     вторым (FETCH_PAGE) — задача, несущая оба ключа, отдаёт первый;
#   * `NULLIF(..., '')` — пустая строка не адрес: без него `COALESCE`
#     остановился бы на `''` вместо того, чтобы дойти до `url_normalized`;
#   * `jsonb_typeof(...) = 'string'` — значение другого типа не адрес: без
#     него `->>` стрингифицирует что угодно, и `0` превращается в текст `'0'`.
_URL_RAW_FROM_PAYLOAD = """
    COALESCE(
        NULLIF(CASE WHEN jsonb_typeof(payload -> 'entry_point_url') = 'string'
                    THEN payload ->> 'entry_point_url' END, ''),
        NULLIF(CASE WHEN jsonb_typeof(payload -> 'url_raw') = 'string'
                    THEN payload ->> 'url_raw' END, ''),
        url_normalized
    )
"""

# Свёртка живых дублей. Выживает РАБОТАЮЩАЯ задача, а при её отсутствии —
# самая ранняя; остальные уходят в `dead` с названной причиной, то есть
# видимым отказом, а не тихим удалением. Ключ разбиения повторяет ключи двух
# индексов сразу: у обхода — пара (источник, адрес), у загрузки — один адрес,
# и `CASE` по `kind` сводит оба в одно выражение.
_COLLAPSE_LIVE_DUPLICATES = """
    WITH ranked AS (
        SELECT id, row_number() OVER (
                   PARTITION BY kind,
                                CASE WHEN kind = 'collect_list' THEN source_id::text ELSE '' END,
                                url_normalized
                   ORDER BY (status = 'running') DESC, created_at
               ) AS rn
        FROM task
        WHERE status IN ('ready', 'running') AND url_normalized IS NOT NULL
    )
    UPDATE task SET status = 'dead',
                    last_error = 'свёрнут дубль живой задачи при вводе уникальности (Р4)'
    WHERE id IN (SELECT id FROM ranked WHERE rn > 1)
"""

_COLLECT_INDEX_WHERE = "status IN ('ready', 'running') AND kind = 'collect_list'"
_FETCH_INDEX_WHERE = "status IN ('ready', 'running') AND kind = 'fetch_page'"


def _give_live_crawls_the_address_of_their_entry_point() -> None:
    """Живым задачам обхода без адреса проставляет нормализованную точку
    входа их источника.

    Нормализация делается в Python, вызовом `domain.url.normalize_url`, и это
    осознанное исключение из правила «миграция не зовёт код приложения».
    Альтернатива — записать `sources.entry_point_url` КАК ЕСТЬ — выглядит
    честнее, но даёт ключ, который НИКОГДА не совпадёт с тем, что кладёт
    `Pipeline.enqueue_source` (а он кладёт нормализованный): уникальность на
    такие задачи попросту не подействует, то есть шаг не сделает того, ради
    чего он здесь. `normalize_url` при этом, в отличие от снятой
    `_TASK_URL_RAW_SQL`, никуда не девается и остаётся ядром домена.

    Обратная сторона исключения названа прямо: если `normalize_url` изменится,
    эта миграция на новой базе сделает не то же, что делала на старой. Цена
    ограничена — правятся только строки, доставшиеся от этапа 0, то есть
    задачи, живые на момент однократной накатки.
    """
    from orion_aggregator.domain.url import normalize_url

    bind = op.get_bind()
    rows = bind.execute(
        sa.text(
            """
            SELECT t.id, s.entry_point_url
            FROM task t
            JOIN sources s ON s.id = t.source_id
            WHERE t.kind = 'collect_list'
              AND t.status IN ('ready', 'running')
              AND t.url_normalized IS NULL
            """
        )
    ).all()
    for task_id, entry_point_url in rows:
        normalized = normalize_url(entry_point_url)
        # Ключ похуже несравнимо лучше отсутствующего — тот же выбор, что уже
        # сделан в `Pipeline.enqueue_source` для точки входа, которая не
        # нормализовалась.
        value = normalized.value if normalized is not None else entry_point_url
        bind.execute(
            sa.text("UPDATE task SET url_normalized = :value WHERE id = :id"),
            {"value": value, "id": task_id},
        )


def upgrade() -> None:
    """Upgrade schema."""
    # 1. Колонка исходного адреса и её засыпка. NULL разрешён: исходный адрес
    #    может быть неизвестен, и запрет уронил бы засыпку на первой же строке
    #    без адреса.
    op.add_column("task", sa.Column("url_raw", sa.String(), nullable=True))
    op.execute(f"UPDATE task SET url_raw = {_URL_RAW_FROM_PAYLOAD} WHERE url_raw IS NULL")

    # 2. Живые задачи обхода без адреса получают адрес — до свёртки дублей.
    _give_live_crawls_the_address_of_their_entry_point()

    # 3. Свёртка уже существующих живых дублей — до создания индексов.
    op.execute(_COLLAPSE_LIVE_DUPLICATES)

    # 4. Сама уникальность.
    op.create_index(
        "uq_task_live_collect",
        "task",
        ["source_id", "url_normalized"],
        unique=True,
        postgresql_where=sa.text(_COLLECT_INDEX_WHERE),
    )
    op.create_index(
        "uq_task_live_fetch",
        "task",
        ["url_normalized"],
        unique=True,
        postgresql_where=sa.text(_FETCH_INDEX_WHERE),
    )


def downgrade() -> None:
    """Downgrade schema.

    Свёрнутые дубли обратно не воскрешаются: какая именно строка была
    `ready`, а какая `running` до свёртки, в данных не сохранено, а
    воскрешение по причине в `last_error` вернуло бы в очередь именно те
    задачи, ради устранения которых ревизия и написана. Адрес при этом не
    потерян — `dead` постановку не блокирует.
    """
    op.drop_index(
        "uq_task_live_fetch", table_name="task", postgresql_where=sa.text(_FETCH_INDEX_WHERE)
    )
    op.drop_index(
        "uq_task_live_collect", table_name="task", postgresql_where=sa.text(_COLLECT_INDEX_WHERE)
    )
    op.drop_column("task", "url_raw")
