"""Таблицы `reachable_subset` и `reachable_subset_member`: снимок достижимого
подмножества источников — ЗНАМЕНАТЕЛЬ приёмочной метрики Р9.

Знаменатель, который можно подвинуть, — не знаменатель. Отсюда форма этих двух
таблиц целиком.

ПОЧЕМУ СНИМОК В БАЗЕ, А НЕ ОДНО ИЗ ТРЁХ ОЧЕВИДНЫХ МЕСТ. Р10 требует двух
носителей: снимок в базе (по нему считает метрика) и выписку для человека
(`docs/достижимое-подмножество.md`). Три альтернативы отвергнуты явно, чтобы не
перерешивать их потом:

* *Флаг в реестре* (`Source.reachable`) — реестр меняется каждым обходом, и
  булево поле в нём правится одним `UPDATE`. Знаменатель, который можно
  подвинуть незаметно, — это подгонка знаменателя, которую Р10 запрещает прямым
  текстом.
* *Файл рядом с кодом* — не соединяется с `decision` в одном запросе, а значит
  метрику пришлось бы считать в Python поверх выгрузки; ровно тот случай, от
  которого предостерегает докстринг `metrics.py`.
* *Вычислять состав на лету* (все источники, у которых есть хоть одно успешное
  обращение) — знаменатель начинает зависеть от того же кода, который метрика
  судит: чем хуже загрузчик, тем меньше знаменатель и тем выше доля. Метрику,
  которая улучшается от собственной поломки, предъявлять нельзя.

ВЕРДИКТ ХРАНИТСЯ НА КАЖДЫЙ ОПРОШЕННЫЙ ИСТОЧНИК, А НЕ ТОЛЬКО НА ПРОШЕДШИЕ.
Отвергнутые лежат рядом с принятыми: иначе на вопрос «почему источника нет в
знаменателе» отвечает только `.md`, а он к моменту вопроса уже разойдётся с
базой.

НЕИЗМЕНЯЕМОСТЬ ДЕРЖИТСЯ СХЕМОЙ, А НЕ ОБЕЩАНИЕМ, И ДЕРЖИТСЯ НА ОБЕИХ ТАБЛИЦАХ.
Триггеры БД отклоняют `UPDATE` и `DELETE` и по `reachable_subset_member`
(миграция 0014), и по самому `reachable_subset` (миграция 0016), `label`
уникален, а обе ссылки — `ON DELETE RESTRICT`. Последнее существенно: `SET
NULL`, как в `decision.source_id`, дал бы молчаливое уменьшение знаменателя при
удалении источника — то есть тихое улучшение метрики от действия, к качеству
загрузчика отношения не имеющего. Изменить состав можно только создав снимок С
НОВОЙ МЕТКОЙ, и тогда в отчёте видно, по какой метке посчитано.

Второй триггер понадобился потому, что до него это утверждение было ШИРЕ, чем
схема. Защищены были только члены, а `UPDATE reachable_subset SET label = ...`
проходил молча — и `label` есть КЛЮЧ, которым метрика выбирает знаменатель.
Переименовать снимок значило переназначить, по какому составу посчитано
опубликованное число, не тронув ни одной строки состава: та же подгонка
знаменателя, только сделанная снаружи защищённой таблицы. Тем же `UPDATE`
правились `probed_at`, `network`, `probe_params` и `document_path` — всё, чем
снимок отчитывается о том, КАК он снят. `DELETE` по родителю был закрыт лишь
косвенно (`RESTRICT` со стороны членов) и потому не полностью: снимок БЕЗ
членов удалялся молча, а это не пустота, а факт «замер сделан, достижимых не
нашлось».

`ON DELETE CASCADE` на `subset_id` был бы прямо недостижим: каскад исполняется
строчными `DELETE` по членам, а их отклоняет тот же триггер — то есть удаление
снимка падало бы невнятной ошибкой вместо внятного запрета, и объявленный
каскад описывал бы поведение, которого нет.

МЕТОДОВ ПРАВКИ У РЕПОЗИТОРИЯ НЕТ И НЕ ПОЯВИТСЯ: состав фиксируется до этапа и
не пересматривается задним числом (Р10). Снимок пишется целиком одним вызовом.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Sequence
from enum import StrEnum
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Uuid, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.models.source import Source

_ENUM_LENGTH = 32
"""Тот же запас, что в models/source.py, models/fetch.py, models/decision.py."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь по той же причине, что и в соседних
    моделях: не создавать импортную зависимость ради приватного хелпера."""
    return sa.Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda e: [m.value for m in e],
        length=length,
        create_constraint=True,
    )


class ReachableSubset(Base):
    """Один замер достижимости: когда, откуда, какими параметрами и куда
    выписан результат для человека."""

    __tablename__ = "reachable_subset"

    id: Mapped[int] = mapped_column(sa.BigInteger, primary_key=True, autoincrement=True)
    label: Mapped[str] = mapped_column(sa.Text, nullable=False, unique=True)
    """Имя, которым метрика называет свой знаменатель. Уникально: две разные
    выборки под одной меткой означали бы два разных числа под одним именем."""
    probed_at: Mapped[dt.datetime] = mapped_column(sa.DateTime(timezone=True), nullable=False)
    network: Mapped[str] = mapped_column(sa.Text, nullable=False)
    """Откуда замерено. NOT NULL, потому что «из какой сети» — не необязательное
    поле, а половина смысла замера: достижимость измеряется из точки, и
    ограничение достоверности обязано ехать вместе с данными, а не отдельным
    абзацем в другом файле."""
    probe_params: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    """Параметры прогона разведки (таймаут, число повторов, задержка на хост).
    Замер без повторов и замер с пятью повторами дают разные множества, и по
    одному только числу источников их не различить."""
    document_path: Mapped[str] = mapped_column(sa.Text, nullable=False)
    """Путь до выписки для человека (Р10, второй носитель). Сверяются оба
    носителя в обе стороны — командой, а не глазами."""
    created_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
    """Когда снимок ЗАПИСАН — не то же, что `probed_at` (когда ЗАМЕРЕН):
    на этапе 1 снимок появляется из уже сделанного отчёта разведки, то есть
    позже замера."""


class ReachableSubsetMember(Base):
    """Вердикт замера по ОДНОМУ источнику — и по принятому, и по отвергнутому."""

    __tablename__ = "reachable_subset_member"
    __table_args__ = (
        # Частичный: метрика спрашивает только достижимых, а отвергнутые нужны
        # лишь для чтения человеком (эндпоинт снимка).
        sa.Index(
            "ix_reachable_subset_member_subset_id_reachable",
            "subset_id",
            postgresql_where=sa.text("reachable"),
        ),
    )

    subset_id: Mapped[int] = mapped_column(
        sa.BigInteger,
        sa.ForeignKey("reachable_subset.id", ondelete="RESTRICT"),
        primary_key=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="RESTRICT"), primary_key=True
    )
    entry_point_url: Mapped[str] = mapped_column(sa.Text, nullable=False)
    """Адрес НА МОМЕНТ ЗАМЕРА, своей копией: точка входа переезжает (урок §3.5,
    из-за него же существует `fetch.final_url`), и без копии снимок описывал бы
    замер по сегодняшнему реестру, а не по вчерашнему заходу."""
    reachable: Mapped[bool] = mapped_column(nullable=False)
    probe_outcome: Mapped[Outcome] = mapped_column(_enum_column(Outcome), nullable=False)
    """Тот же словарь исходов, что и всюду: замер — такое же обращение к
    источнику, и второй словарь для него разошёлся бы с первым молча."""
    probe_reason: Mapped[str] = mapped_column(sa.Text, nullable=False)
    """NOT NULL, как `decision.reason`, и по той же причине: вердикт без
    названной причины — это ровно та единственная строка на все случаи жизни,
    ради устранения которой заведён журнал решений."""


class ReachableSubsetRepository:
    """Запись и чтение снимка. Правки нет и не будет — см. докстринг модуля."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        label: str,
        probed_at: dt.datetime,
        network: str,
        probe_params: dict[str, Any],
        document_path: str,
        members: Sequence[tuple[Source, bool, Outcome, str]],
    ) -> ReachableSubset:
        """Снимок целиком одним вызовом: метаданные замера и вердикт на каждый
        опрошенный источник.

        Отдельного метода «добавить члена» нет намеренно. Состав, который можно
        дописать после того, как по нему посчитали, — это тот же подвижный
        знаменатель, только в рассрочку.

        `entry_point_url` берётся из строки реестра ЗДЕСЬ и хранится копией:
        см. докстринг колонки.
        """
        subset = ReachableSubset(
            label=label,
            probed_at=probed_at,
            network=network,
            probe_params=probe_params,
            document_path=document_path,
        )
        self._session.add(subset)
        await self._session.flush()
        self._session.add_all(
            [
                ReachableSubsetMember(
                    subset_id=subset.id,
                    source_id=source.id,
                    entry_point_url=source.entry_point_url,
                    reachable=reachable,
                    probe_outcome=probe_outcome,
                    probe_reason=probe_reason,
                )
                for source, reachable, probe_outcome, probe_reason in members
            ]
        )
        await self._session.flush()
        return subset

    async def get(self, label: str) -> ReachableSubset | None:
        """`None` для неизвестной метки — не пустой снимок: пустой читался бы
        как «замер сделан, достижимых нет», то есть как факт о системе там, где
        факта нет вовсе."""
        found = await self._session.execute(
            select(ReachableSubset).where(ReachableSubset.label == label)
        )
        return found.scalar_one_or_none()

    async def members(self, label: str) -> list[ReachableSubsetMember]:
        """Все члены снимка в ТОМ ЖЕ порядке, в каком их отдаёт эндпоинт
        `GET /sources/reachable-subset/{label}`: достижимые первыми, затем по
        ИМЕНИ ИСТОЧНИКА, затем по его идентификатору.

        ПОРЯДОК ОБЯЗАН СОВПАДАТЬ С ЭНДПОИНТОМ, и это не вкус. Р10 требует
        сверять два носителя состава подмножества — снимок в базе и выписку для
        человека — СРАВНЕНИЕМ, командой, а не глазами (это делает задача 13).
        Два чтения одного снимка, расходящиеся порядком, делают такую сверку
        либо ложноположительной, либо ложноотрицательной. Померено на именах
        «Аврора» и «Ярость», размещённых на хостах в обратном алфавитном
        порядке: сортировка по адресу точки входа и сортировка по имени дают
        противоположные последовательности.

        Третий ключ (`source_id`) обязателен: имена источников не уникальны, и
        без него порядок «почти полон» — то есть не определён ровно там, где
        сверка и сломается. Сторож совпадения двух чтений —
        `tests/test_api.py::test_both_readings_of_a_snapshot_agree_on_the_order`.

        МЕТОД СУЩЕСТВУЕТ ДЛЯ ВНЕШНИХ ПОТРЕБИТЕЛЕЙ (он объявлен в интерфейсах
        задачи и им пользуется сверка носителей), а не для эндпоинта: эндпоинту
        нужны имена источников рядом с вердиктом, и он берёт их своим запросом.
        Отсюда единственное требование к обоим: порядок один. Разъедутся —
        разъедется сверка, а не выдача.
        """
        found = await self._session.execute(
            select(ReachableSubsetMember)
            .join(ReachableSubset, ReachableSubset.id == ReachableSubsetMember.subset_id)
            .join(Source, Source.id == ReachableSubsetMember.source_id)
            .where(ReachableSubset.label == label)
            .order_by(
                ReachableSubsetMember.reachable.desc(),
                Source.name,
                ReachableSubsetMember.source_id,
            )
        )
        return list(found.scalars().all())
