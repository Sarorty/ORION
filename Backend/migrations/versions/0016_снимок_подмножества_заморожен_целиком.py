"""снимок подмножества заморожен целиком, а не только его члены

Ревизия 0014 объявила снимок достижимого подмножества неизменяемым и защитила
ЧЛЕНОВ: триггер `reachable_subset_member_is_frozen` отклоняет `UPDATE` и
`DELETE` по `reachable_subset_member`. Родительская строка при этом осталась
без защиты, а докстринг `models/reachable_subset.py` утверждал неизменяемость
без оговорок — то есть обещал больше, чем делала схема.

ЧТО ИМЕННО БЫЛО ОТКРЫТО. `UPDATE reachable_subset SET label = ...` проходил
молча, а `label` — это КЛЮЧ, которым метрика выбирает знаменатель
(`metrics._subset_members`, `download_success_rate(subset=...)`). Переименовать
снимок значит переназначить, по какому составу посчитано опубликованное число,
не тронув ни одной строки состава. Ровно та подгонка знаменателя, которую Р10
запрещает прямым текстом, только сделанная снаружи защищённой таблицы. Тем же
`UPDATE` правились `probed_at`, `network`, `probe_params` и `document_path` —
всё, чем снимок отчитывается о том, КАК он снят: снимок, у которого можно
переписать условия замера, не доказывает ничего.

`DELETE` по родителю был закрыт, но КОСВЕННО и не полностью: `ON DELETE
RESTRICT` со стороны членов отклоняет удаление снимка, У КОТОРОГО ЕСТЬ ЧЛЕНЫ.
Пустой снимок удалялся молча — а пустой снимок это не пустота, это факт «замер
сделан, достижимых не нашлось», и стереть его значит стереть сам замер.

ПОЧЕМУ ТРИГГЕР, А НЕ ОТЗЫВ ПРАВ. `REVOKE UPDATE` действует на роль, а
приложение и миграции ходят одной и той же ролью `orion`; отзыв либо не
защитит от приложения, либо потребует второй роли — то есть второй единицы
развёртывания ради одной таблицы. Триггер защищает ОТ ВСЕХ, включая тот код,
который его и завёл, и снимается только новой миграцией — то есть осознанно и
с записью в истории.

Функция переиспользуется та же (`reachable_subset_is_frozen`, 0014): текст
отказа и `ERRCODE = '23514'` (check_violation, он же `IntegrityError` на
стороне SQLAlchemy — разбор в 0014) обязаны быть одни на обе таблицы. Вторая
копия функции разошлась бы с первой молча, и отказ на родителе выглядел бы
иначе, чем отказ на членах.

Данных миграция не трогает: только триггер.

Revision ID: 0016
Revises: 0015
Create Date: 2026-08-14 10:00:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0016"
down_revision: Union[str, Sequence[str], None] = "0015"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TRIGGER reachable_subset_is_frozen
            BEFORE UPDATE OR DELETE ON reachable_subset
            FOR EACH ROW EXECUTE FUNCTION reachable_subset_is_frozen()
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS reachable_subset_is_frozen ON reachable_subset")
