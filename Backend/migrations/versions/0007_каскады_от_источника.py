"""каскады от источника

Аудит этапа 0, находка 5.7. `publication.source_id`, `raw_item.source_id` и
`task.source_id` были объявлены `ON DELETE CASCADE`, и один `DELETE FROM
sources` уносил разом корпус калибровки классификатора, сырьё, из которого
его можно переизвлечь, и невыполненные задачи очереди. Воспроизведено
прогоном:

    после наполнения:         {publication: 1, text: 1, features: 1}
    после удаления текста:    {publication: 1, text: 0, features: 1}
    после удаления источника: {publication: 0, text: 0, features: 0}

При этом докстринг `models/publication.py` объявляет обратное: отвергнутый
классификатором материал не удаляется НИКОГДА, иначе recall (долю
пропущенного релевантного материала) невозможно измерить задним числом.
Пока схема стояла на каскаде, это утверждение было ложным — исправляется
схема, а не докстринг.

Правило, к которому приведены ВСЕ внешние ключи на `sources`: удаление
источника не имеет права уничтожить ни одной строки другого слоя. Способ
зависит от того, может ли строка пережить источник:

- `source_id` NOT NULL (`publication`, `raw_item`, `task`) — пережить не
  может, поэтому `ON DELETE RESTRICT`: удаление источника отказывается
  целиком, громко и обратимо;
- `source_id` NULL допустим по смыслу (`fetch`, `decision`: источник мог
  быть ещё не определён к моменту записи) — строка остаётся, рвётся только
  связь, `ON DELETE SET NULL`. Эти два ключа уже были такими и здесь не
  трогаются.

`ON DELETE CASCADE` от `sources` после этой ревизии не остаётся нигде.
Направление «внутрь публикации» (`publication_text`, `publication_features`
→ `publication`) остаётся каскадным и к находке отношения не имеет: удаление
самой публикации — осознанный акт (ретенция, зачистка), а не побочный
эффект удаления чего-то другого.

Цена решения: источник, по которому есть хоть одна строка любого из трёх
слоёв, больше нельзя удалить одним оператором — сперва придётся явно
удалить его данные. Это осознанно: вывод источника из обращения в этой
системе — состояние (`SourceState.RETIRED`), а не удаление строки, а по
правилу `fetching/classify.py` видимый отказ дёшев, молчаливая потеря —
нет. Обратный переход (`downgrade`) возвращает ровно те `ON DELETE
CASCADE`, что стояли до ревизии.

Ревизия выполняется на пустых таблицах бесплатно: `DROP CONSTRAINT` /
`ADD CONSTRAINT` для внешнего ключа берёт ACCESS EXCLUSIVE на дочернюю
таблицу и проверяет существующие строки. С началом этапа 1, когда в этих
таблицах появятся данные, та же правка станет заметной по времени —
поэтому она делается сейчас.

Revision ID: 0007
Revises: 0006
Create Date: 2026-08-12 09:00:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0007"
down_revision: Union[str, Sequence[str], None] = "0006"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# (таблица, имя ограничения, колонка). Имена — те, что породило соглашение об
# именовании (`db/base.py`) в миграциях 0003 и 0005; проверены по
# `pg_constraint` на базе, мигрированной на 0006.
_FOREIGN_KEYS: tuple[tuple[str, str, str], ...] = (
    ("task", "fk_task_source_id_sources", "source_id"),
    ("raw_item", "fk_raw_item_source_id_sources", "source_id"),
    ("publication", "fk_publication_source_id_sources", "source_id"),
)


def _rewrite(on_delete: str) -> None:
    for table, constraint, column in _FOREIGN_KEYS:
        op.execute(f'ALTER TABLE "{table}" DROP CONSTRAINT {constraint}')
        op.execute(
            f'ALTER TABLE "{table}" ADD CONSTRAINT {constraint} '
            f"FOREIGN KEY ({column}) REFERENCES sources (id) ON DELETE {on_delete}"
        )


def upgrade() -> None:
    """Upgrade schema."""
    _rewrite("RESTRICT")


def downgrade() -> None:
    """Downgrade schema.

    Возврат к `ON DELETE CASCADE` — то есть к состоянию, в котором удаление
    источника снова уносит его публикации, сырьё и задачи. Обратимость здесь
    ради обратимости миграции, а не потому, что каскад приемлем.
    """
    _rewrite("CASCADE")
