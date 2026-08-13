"""Таблица `source_observation`: базовая линия по источнику — как он ведёт себя
ОБЫЧНО, а не как он чувствует себя сейчас.

ЕДИНИЦА СТРОКИ — ПОПЫТКА ОБХОДА, А НЕ ОБХОД. Разбор — в докстринге класса
ниже; коротко: неудачная задача повторяется, и один обход оставляет здесь
столько строк, сколько было попыток. Всякий счёт «за обход» обязан сводить их
по `crawl_id`.

ПОЧЕМУ ЭТО ОТДЕЛЬНАЯ ТАБЛИЦА, А НЕ ПОЛЯ ИСТОЧНИКА. Поля `sources` отвечают на
вопрос «как он себя чувствует сейчас», и их перезаписывает каждая задача.
Базовая линия отвечает на вопрос «как обычно» и по построению есть
РАСПРЕДЕЛЕНИЕ, а не последнее значение: этап 8 обязан отличить «ссылок заметно
меньше обычного» от «в этот раз меньше», и по одному числу эта разница не
видна.

ПОЧЕМУ НЕ ЖУРНАЛ РЕШЕНИЙ. Три независимые причины. Он хранит строку на АДРЕС, а
не число ссылок за обход. Он ретенцируется отцеплением партиций через 18
месяцев — то есть окно калибровки само себя стирает. И пересчёт распределения
по нему на каждом опросе — сканирование, которого не выдержит горизонт в тысячу
источников.

ПОЧЕМУ НЕ ПАРТИЦИОНИРУЕТСЯ. Горизонт — тысяча источников при обходе от часа до
суток, то есть единицы миллионов строк в год, а срок жизни базовой линии дольше
срока жизни журнала (см. выше). Партиционирование здесь стоило бы ровно того
механизма ретенции, от которого таблица и уходит.

ПОЧЕМУ `counts_as_failure` ХРАНИТСЯ РЯДОМ С ИСХОДОМ. Тем же приёмом и по той же
причине, что `decision.outcome_group`: доля неудач считается по окну в
пятьдесят наблюдений одним `UPDATE ... FROM (SELECT ...)`, и без
денормализованной пометки этот запрос повторял бы разбиение исходов по группам
прямо в SQL — то есть завёл бы вторую копию `domain.outcomes`, которая
разъехалась бы с первой молча.

ТРИ СОСТОЯНИЯ ДЕГРАДАЦИИ ЧИТАЮТСЯ ЧЕТЫРЬМЯ ЧИСЛАМИ — это и есть проверка, что
состав полей выбран не наугад:

- источник замолчал сам: `status_code=200`, `content_size` в норме,
  `links_found` в норме, `links_passed_gate ≈ 0`;
- мы перестали его понимать: `status_code=200`, `content_size` в норме,
  `links_found` резко ниже базовой линии;
- нас перестали пускать: `status_code` изменился, либо `content_size`
  схлопнулся, либо `content_sha256` совпал с заглушкой другого адреса.
"""

from __future__ import annotations

import datetime as dt
import uuid
from enum import StrEnum

import sqlalchemy as sa
from sqlalchemy import Uuid
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from orion_aggregator.db.base import Base
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup

_ENUM_LENGTH = 32
"""Тот же запас, что в models/source.py, models/fetch.py, models/decision.py."""


def _enum_column[E: StrEnum](enum_cls: type[E], *, length: int = _ENUM_LENGTH) -> sa.Enum:
    """VARCHAR + CHECK вместо нативного PostgreSQL enum. См. models/source.py —
    тот же приём, продублированный здесь, чтобы не создавать импортную
    зависимость между модулями моделей ради приватного хелпера."""
    return sa.Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda e: [m.value for m in e],
        length=length,
        create_constraint=True,
    )


class SourceObservation(Base):
    """Одно наблюдение за источником: что дала ОДНА ПОПЫТКА его обхода.

    Именно попытка, а не обход, и разница измерима: неудачная задача обхода
    повторяется до исчерпания попыток, и один недоступный обход оставляет здесь
    пять строк с ОДНИМ И ТЕМ ЖЕ `crawl_id`. Всякий, кто считает по этой таблице
    величину «за обход», обязан сначала свести строки по `crawl_id` — как это
    делает `health._FAILURE_RATIO_SQL`, иначе настойчивость очереди попадает в
    характеристику источника (померено: 9 удачных обходов плюс 1 недоступный
    дают 14 строк и долю 0.357 вместо 0.100).

    Строки на попытку сохранены намеренно, а не свёрнуты в одну: `elapsed_ms`,
    `status_code` и число попыток на обход — сами по себе сигнал, и восстановить
    их после свёртки будет нечем. Числа про ссылки при этом у неудачных попыток
    `NULL`, поэтому средние по ним (`avg(links_found)`) свёртки не требуют.
    """

    __tablename__ = "source_observation"
    __table_args__ = (
        # Горячий запрос доли неудач: последние N наблюдений одного источника.
        sa.Index("ix_source_observation_source_id_observed_at", "source_id", "observed_at"),
        sa.Index("ix_source_observation_crawl_id", "crawl_id"),
    )

    id: Mapped[int] = mapped_column(sa.BigInteger, primary_key=True, autoincrement=True)
    # ON DELETE RESTRICT, как у `raw_item`/`publication`/`task`, а НЕ CASCADE.
    # Наблюдение без источника действительно не значит ничего — но из этого не
    # следует, что удаление источника вправе стереть базовую линию: она есть
    # корпус калибровки этапа 8 и задним числом не восстанавливается (Р6),
    # ровно как корпус отвергнутых публикаций. Инвариант этапа 0 (аудит,
    # находка 5.7) говорит прямо: удаление источника не имеет права уничтожить
    # ни одной строки другого слоя, и его стережёт
    # `tests/models/test_source_deletion.py`. Цена отказа тут нулевая: вывод
    # источника из обращения в этой системе и так не удаление, а состояние
    # (`SourceState.RETIRED`).
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, sa.ForeignKey("sources.id", ondelete="RESTRICT"), nullable=False
    )
    # НЕ внешний ключ: `crawl_id` порождает планировщик и кладёт в payload
    # задачи, собственной таблицы обходов в системе нет и заводить её незачем —
    # обход есть событие, а не сущность со своим состоянием.
    crawl_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    # NULL — наблюдение записано не задачей очереди (пересчёт, ручной прогон).
    # Внешнего ключа нет намеренно: задачи из очереди уходят, а наблюдение о
    # них остаётся — оно и есть та память, которой у предшественника не было.
    task_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    observed_at: Mapped[dt.datetime] = mapped_column(
        sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
    )
    outcome: Mapped[Outcome] = mapped_column(_enum_column(Outcome), nullable=False)
    outcome_group: Mapped[OutcomeGroup] = mapped_column(_enum_column(OutcomeGroup), nullable=False)
    counts_as_failure: Mapped[bool] = mapped_column(nullable=False)

    # --- Ответ источника: по этим полям различаются «не понимаем» и «не пускают» ---
    status_code: Mapped[int | None] = mapped_column(nullable=True)
    content_size: Mapped[int | None] = mapped_column(nullable=True)
    content_sha256: Mapped[str | None] = mapped_column(sa.String(64), nullable=True)
    elapsed_ms: Mapped[int | None] = mapped_column(nullable=True)

    # --- Что дал листинг. NULL ≠ 0: «до подсчёта не дошли» против «ссылок не было» ---
    links_found: Mapped[int | None] = mapped_column(nullable=True)
    links_skipped: Mapped[dict[str, int] | None] = mapped_column(JSONB, nullable=True)
    """По ПРИЧИНАМ (`collectors.protocol.SkipReason`), а не одним числом. Одно
    число стирало бы ровно тот сигнал, по которому этап 8 отличает «мы
    перестали его понимать» от «источник замолчал»."""
    links_passed_gate: Mapped[int | None] = mapped_column(nullable=True)
    """Сколько ссылок оказалось НОВЫМ материалом — свойство источника."""
    links_enqueued: Mapped[int | None] = mapped_column(nullable=True)
    """Сколько мы реально поставили в очередь — НАШЕ свойство: постановку могла
    пропустить живая задача на тот же адрес (Р4). Смешать эти два числа значит
    записать нашу внутреннюю экономию в деградацию источника."""

    schedule_lag_s: Mapped[float | None] = mapped_column(sa.Double, nullable=True)
    """На сколько обход опоздал против расписания. Единственный путь, которым
    отставание остаётся измеримым: планировщик его в журнал решений не пишет —
    «обойдён с опозданием» не решение о материале, и записанное обобщённым
    исходом оно отравило бы долю обобщённых исходов с порогом 1%."""
    parse_rules_version: Mapped[int] = mapped_column(
        nullable=False, server_default=sa.text("1"), default=1
    )
    """Версия правил разбора ИСТОЧНИКА на момент обхода — по свежей строке
    реестра, а не по слепку в payload задачи: правила меняются между
    постановкой и исполнением, и наблюдение, подписанное старой версией,
    приписало бы падение полноты не той причине."""
