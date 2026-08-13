"""Здоровье источника и базовая линия его обходов (Р6).

ЭТАП 0 ЗАВЁЛ ПОЛЯ, НО ИХ НЕ ПИСАЛА НИ ОДНА СТРОКА РАБОЧЕГО КОДА. У
предшественника этих полей не было вовсе — ни `last_success`, ни
`failure_count`, — и все 116 источников были помечены включёнными, включая
шесть без связи и семнадцать, отдававших ошибки; молчащий источник получал
полную эскалацию с запуском браузера на каждом цикле, 57 таких штурмов за
проход. Этот модуль — то место, где поля наконец пишутся.

ЧТО ЧЕМ ДВИГАЕТСЯ, И ПОЧЕМУ ЭТО ТРИ РАЗНЫХ ВОПРОСА, А НЕ ОДИН.

- `last_response_at` — источник ОТВЕТИЛ хоть чем-то, включая 404 и платный
  доступ. Это про то, жив ли он на сети, а не про то, дал ли он материал.
- `last_accepted_at` — источник дал ПРИНЯТУЮ публикацию.
- `consecutive_failures` — подряд идущие исходы групп «взять не удалось» и
  «извлечь не удалось»; обнуляет их любой случай, когда система отработала
  правильно, включая правильный отсев.

Ранняя редакция Р6 говорила «обнуляются любым ответом», и это была ошибка: 404
и платный доступ — ответы, но неудачи. Смешение этих двух фактов и есть тот
случай, когда мёртвый источник выглядит живым, а на их разделении стоит всё
различение трёх состояний деградации.

ПОЧЕМУ ТАБЛИЦА ВЛИЯНИЯ ЛИТЕРАЛЬНАЯ. Эффект каждого исхода написан в
`HEALTH_EFFECT` руками. Вывод из групп выглядит дешевле и надёжнее, но у него
есть свойство, которое здесь недопустимо: он раздаёт эффект новым исходам
МОЛЧА. Следующий исход — «нового нет» (304) — при вычислении из `group_of`
получил бы и `accepted`, и `counts_as_failure` сам собой, а `RESPONDED`
пришлось бы дополнять руками, и забыть об этом было бы нечему помешать. Плата
за ручную таблицу — риск разойтись с `OUTCOME_GROUP` — на веру не принимается:
`test_the_failure_counter_follows_the_outcome_groups` сверяет КАЖДУЮ строку
таблицы с группой исхода, `test_every_cell_of_the_responded_column_is_named_by_the_rule`
— столбец «ответил» с независимо выведенным правилом Р6, а
`test_the_health_table_names_every_outcome_exactly_once` — ключи таблицы с
`set(Outcome)`. Первые два ловят расхождение, третий — пропуск. Вычисление из
групп сделало бы первую сверку тавтологией.

ПОЧЕМУ `unknown_failure` ПОМЕЧЕН «ОТВЕТИЛ», И ПОЧЕМУ ЭТОТ ВОПРОС ЗАКРЫТ. У этого
исхода два живых пути. Первый — `fetching.classify.classify_body`: страница
ОТВЕТИЛА кодом 200, но тело почти пустое или тип не назван; там «ответил» —
чистая правда. Второй — `Pipeline._record_task_failure`: задача упала с
исключением, и ответа могло не быть вовсе. Снять пометку значит соврать про
первый путь: источник, пять раз ответивший заглушкой, выглядел бы ни разу не
ответившим, то есть мёртвым, — а он жив. Сегодня второй путь здоровья не пишет
вовсе (запись живёт в транзакции задачи и откатывается вместе с ней), поэтому
спорного случая нет. Когда более поздняя задача захочет писать здоровье и по
пути исключения, ей понадобится ОТДЕЛЬНЫЙ ВХОД, а не другая пометка в этой
таблице: один и тот же исход означает в двух путях разное, и пометкой это не
выражается в принципе.

ЧТО МЕРЯЕТ КАЖДЫЙ ИЗ ДВУХ СЧЁТЧИКОВ НЕУДАЧ — и почему их нельзя равнять.
`consecutive_failures` растёт по КАЖДОЙ ЗАДАЧЕ, включая страничные;
`failure_ratio` считается по ОБХОДАМ (см. `_FAILURE_RATIO_SQL`), причём попытки
одного обхода в неё входят один раз. Отсюда законные расхождения, которые не
являются ошибкой ни одного из чисел: листинг цел, а три его страницы отвечают
404 — устойчивое `consecutive_failures = 3` при `failure_ratio = 0.00`; один
недоступный обход, доведённый до смерти задачи, — пять строк наблюдения, но
одна неудача в доле. Порог, поставленный этапом 8 на оба числа сразу, будет
судить о двух разных вещах одним правилом.

ПОЧЕМУ ЗДОРОВЬЕ ПИШЕТСЯ В ТОЙ ЖЕ ТРАНЗАКЦИИ, ЧТО И ИСХОД ЗАДАЧИ. Иначе
возможно состояние «здоровье говорит, что источник ответил, а строки `fetch`
нет» — и дальше этап 8 судит по данным, которых не было. Отсюда обе операции
принимают чужую сессию и не коммитят сами: границу транзакции держит тот, кто
эту сессию открыл (`pipeline.Pipeline`).
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, group_of


@dataclass(frozen=True, slots=True)
class HealthEffect:
    """Три последствия одного исхода для здоровья источника — три ПОМЕТКИ, а не
    одна с ветвлением. Ни одна не выводится из другой: 404 — одновременно ответ
    и неудача, и смешение этих двух фактов было дефектом первой редакции."""

    responded: bool
    accepted: bool
    counts_as_failure: bool


# Каждый исход назван ПОИМЁННО: ни comprehension по `Outcome`, ни вывода из
# группы — тем же приёмом и по той же причине, что `domain.outcomes.
# OUTCOME_ROUTING`. Цена — двадцать четыре строки, которые надо дописать
# руками; ровно этого мы и добиваемся.
# Столбцы: ответил / дал принятую публикацию / растит счётчик неудач.
HEALTH_EFFECT: Mapping[Outcome, HealthEffect] = MappingProxyType(
    {
        # Группа 1 — материал взят: ответил, принят, счётчик обнуляется.
        Outcome.ACCEPTED: HealthEffect(True, True, False),
        Outcome.DISPUTED_TO_ANALYST: HealthEffect(True, True, False),
        # Группа 2 — материал оказался не тем: источник отработал правильно,
        # система отработала правильно, публикации нет. Счётчик обнуляется —
        # правильный отсев не есть неудача источника.
        Outcome.NOT_AN_ARTICLE: HealthEffect(True, False, False),
        Outcome.DUPLICATE_BY_URL: HealthEffect(True, False, False),
        Outcome.DUPLICATE_BY_CONTENT: HealthEffect(True, False, False),
        Outcome.REPRINT: HealthEffect(True, False, False),
        Outcome.TRANSLATION: HealthEffect(True, False, False),
        Outcome.TOO_OLD: HealthEffect(True, False, False),
        Outcome.FUTURE_DATE: HealthEffect(True, False, False),
        Outcome.OFF_TOPIC: HealthEffect(True, False, False),
        # «Нового нет» (304) — САМАЯ ДОРОГАЯ КЛЕТКА ЭТОЙ ТАБЛИЦЫ, и обе её
        # половины названы отдельно.
        # `responded=True`: 304 ЕСТЬ ОТВЕТ ИСТОЧНИКА. Без этого источник,
        # исправно отдающий «изменений нет», перестал бы двигать
        # `last_response_at` и выглядел бы мёртвым — зеркало дефекта Р6, где
        # мёртвый выглядел живым, — а лестница деградации этапа 8 понижала бы
        # частоту опроса ровно тем источникам, на которых условные запросы
        # работают идеально. Ошибиться здесь легко: исход лежит в группе
        # «материал оказался не тем», а не в «материал взят».
        # `accepted=False`: обязателен по Р8. Иначе безупречно работающий кэш
        # выглядел бы как источник, публикующий каждый час.
        Outcome.NOT_MODIFIED: HealthEffect(True, False, False),
        # Группа 3 — взять не удалось. Здесь столбец «ответил» ПЕРЕСЕКАЕТ
        # границу группы, и это главная причина, по которой он не выводится ни
        # из чего: часть этих исходов есть ответ источника, часть — его
        # молчание, а один — наше собственное решение туда не ходить.
        Outcome.SOURCE_UNREACHABLE: HealthEffect(False, False, True),
        Outcome.PAGE_NOT_FOUND: HealthEffect(True, False, True),
        Outcome.REDIRECT_OFFSITE: HealthEffect(True, False, True),
        Outcome.BOT_PROTECTION: HealthEffect(True, False, True),
        Outcome.PAYWALL: HealthEffect(True, False, True),
        # Мы туда не ходили вовсе (Р7): запрет читается ДО запроса, поэтому
        # ответа не было — не потому, что источник молчит.
        Outcome.ROBOTS_DISALLOWED: HealthEffect(False, False, True),
        Outcome.RATE_LIMITED: HealthEffect(True, False, True),
        Outcome.TIMEOUT: HealthEffect(False, False, True),
        Outcome.RESPONSE_TOO_LARGE: HealthEffect(True, False, True),
        # Группа 4 — извлечь не удалось (сломались мы): ответ был всегда, иначе
        # извлекать было бы не из чего.
        Outcome.TEXT_NOT_EXTRACTED: HealthEffect(True, False, True),
        Outcome.DATE_NOT_PARSED: HealthEffect(True, False, True),
        Outcome.SOURCE_RULES_FAILED: HealthEffect(True, False, True),
        Outcome.LANGUAGE_UNSUPPORTED: HealthEffect(True, False, True),
        Outcome.UNKNOWN_FAILURE: HealthEffect(True, False, True),
    }
)

RESPONDED: frozenset[Outcome] = frozenset(
    outcome for outcome, effect in HEALTH_EFFECT.items() if effect.responded
)
"""ПРОИЗВОДНОЕ от таблицы, а не второе перечисление: иначе факт «ответил»
вносился бы в двух местах и первая же правка одного из них разъехалась бы
молча. Из ГРУПП он при этом по-прежнему не выводится: `page_not_found` и
`timeout` оба лежат в «взять не удалось», но у первого ответ есть, а у второго
его нет вовсе."""


def health_effect(outcome: Outcome) -> HealthEffect:
    """Чтение `HEALTH_EFFECT[outcome]` и ничего больше: не вычисляет и не
    домысливает. Исход, не внесённый в таблицу, даёт `KeyError` — видимый отказ
    вместо тихого эффекта по умолчанию."""
    return HEALTH_EFFECT[outcome]


@dataclass(frozen=True, slots=True)
class CrawlObservation:
    """Что дал ОДИН обход источника — строка базовой линии.

    Четыре числа про ссылки допускают `None`, и это не то же самое, что ноль:
    `None` значит «до подсчёта не дошли» (обход не добрался до разбора списка),
    ноль — «ссылок не было». Различить их потом будет нечем.
    """

    crawl_id: uuid.UUID
    source_id: uuid.UUID
    task_id: uuid.UUID | None
    outcome: Outcome
    status_code: int | None
    content_size: int | None
    content_sha256: str | None
    elapsed_ms: int | None
    links_found: int | None
    links_skipped: dict[str, int] | None
    """По ПРИЧИНАМ, как их отдаёт `CollectionResult.skipped` (Р11), и ключи
    здесь — члены `SkipReason`, а не свободные строки. Свободный текст означал
    бы, что по этим ключам нельзя ни считать метрики, ни сравнивать источники
    между собой."""
    links_passed_gate: int | None
    links_enqueued: int | None
    schedule_lag_s: float | None
    parse_rules_version: int


# ОДИН `UPDATE` БЕЗ ЧТЕНИЯ СТРОКИ. Два воркера, обрабатывающие задачи одного
# источника одновременно, иначе перетрут счётчик друг друга: прочитанное
# значение устареет между `SELECT` и `UPDATE`.
#
# ВЕТКА РОСТА СЧЁТЧИКА СТОИТ ПЕРВОЙ. Первая редакция писала
# `CASE WHEN :responded THEN 0 WHEN :failure THEN counter + 1 ELSE counter END`,
# и у `rate_limited`/`bot_protection` истинными оказывались ОБА флага —
# побеждала первая ветка, то есть защита от роботов ОБНУЛЯЛА счётчик неудач
# (проверено на PG 17: `SELECT CASE WHEN true THEN 0 WHEN true THEN 8 ELSE 7
# END` → `0`). Сейчас обе пометки берутся из ОДНОЙ строки `HEALTH_EFFECT`, где
# у исхода ровно одна пометка каждого рода, поэтому порядок веток не может
# ничего решить; ветка роста всё равно стоит первой, чтобы случайная
# невзаимоисключающая правка ломала тест, а не молчала. `ELSE` оставлен
# защитой на случай, когда у исхода появится третье состояние.
#
# `last_response_at` ДВИГАЕТСЯ СВОИМ УСЛОВИЕМ и в счётчике не участвует вовсе:
# 404 — это и ответ, и неудача одновременно.
#
# ШТРАФ ТОЛЬКО ОТОДВИГАЕТ СРОК (`GREATEST`). Право решающего голоса у
# планировщика; уменьшать `next_crawl_at` нельзя ни при каком исходе — это
# вернуло бы цикл «опросили — упало — опросили немедленно», а именно он у
# предшественника давал 57 штурмов молчащего источника за проход.
#
# ШТРАФ МЕРЯЕТСЯ ИНТЕРВАЛОМ ОБХОДА ИСТОЧНИКА, А НЕ АБСОЛЮТНЫМИ СЕКУНДАМИ, и это
# исправление, а не украшение. Абсолютный штраф (300 с с удвоением, потолок
# 21 600 с) при боевых настройках не двигал срок ВООБЩЕ: планировщик ставит
# `clock_timestamp() + crawl_interval_s`, умолчание интервала — 86 400 с, и
# `GREATEST` из двух всегда выбирал срок планировщика. Померено: десять неудач
# подряд — сдвиг 0.0 с на всех десяти; механизм оживал только при интервале
# 3 600 с и ниже. То есть у источника с суточным обходом защиты от долбёжки не
# было вовсе, а выглядела она работающей.
#
# Формула: `next = clock_timestamp() + interval * growth^failures`, ограниченная
# сверху `crawl_penalty_max_s`. `failures` — значение ДО этого обновления,
# поэтому ПЕРВАЯ неудача даёт ровно один интервал, то есть штатное расписание:
# одна временная сетевая ошибка расписание менять не должна. Вторая даёт два
# интервала, третья — четыре.
#
# Что это даёт на источнике, недоступном неделю. МОДЕЛЬ СЧЁТА НАЗВАНА, потому
# что от неё зависит число: один шаг штрафа на один ЗАПЛАНИРОВАННЫЙ обход,
# внутренние повторы задачи (`fail()` с растущей задержкой очереди) в счёт не
# входят — они растят счётчик быстрее, то есть дают не больше обходов, а меньше.
# Суточный: сроки 1, 2, 4 и далее 7 суток (потолок), обходы приходятся на 0, 1,
# 3 и 7-е сутки — ЧЕТЫРЕ за первую неделю вместо семи. Часовой: сроки 1, 2, 4,
# 8, 16, 32, 64, 128 ч и далее 168 ч, обходы — на 0, 1, 3, 7, 15, 31, 63 и 127-м
# часу, девятый попадает уже на 255-й, то есть ВОСЕМЬ за первую неделю вместо
# ста шестидесяти восьми.
#
# Показатель степени ограничен отдельно (`:penalty_max_shift`): `power(2, 2000)`
# в PostgreSQL не «очень много», а ошибка переполнения, то есть упавший `UPDATE`
# вместо большого штрафа — а источник, неудачный тысячу раз подряд, ровно тот,
# у кого этот оператор обязан отработать.
_AFTER_TASK_SQL = sa.text(
    """
    UPDATE sources
    SET last_response_at = CASE WHEN :responded THEN clock_timestamp() ELSE last_response_at END,
        last_accepted_at = CASE WHEN :accepted THEN clock_timestamp() ELSE last_accepted_at END,
        consecutive_failures = CASE
            WHEN :counts_as_failure THEN consecutive_failures + 1
            WHEN :clears THEN 0
            ELSE consecutive_failures END,
        next_crawl_at = GREATEST(
            next_crawl_at,
            clock_timestamp() + CASE
                WHEN :counts_as_failure THEN make_interval(secs => LEAST(
                    crawl_interval_s
                        * power(:penalty_growth, LEAST(consecutive_failures, :penalty_max_shift)),
                    :penalty_max_s))
                ELSE interval '0' END
        ),
        updated_at = clock_timestamp()
    WHERE id = :source_id
    """
)

_PENALTY_MAX_SHIFT = 20
"""Потолок ПОКАЗАТЕЛЯ СТЕПЕНИ, а не самого штрафа: тот ограничен настройкой
`crawl_penalty_max_s`. Существует затем, что `power(2, ...)` в PostgreSQL при
большом показателе не насыщается, а падает с переполнением, — а источник,
неудачный тысячу раз подряд, это ровно тот случай, в котором `UPDATE` обязан
отработать, а не отказать."""

_FAILURE_RATIO_SQL = sa.text(
    """
    UPDATE sources s
    SET failure_ratio = w.ratio, failure_ratio_window_n = w.n
    FROM (SELECT count(*) AS n,
                 (count(*) FILTER (WHERE counts_as_failure))::float8
                     / GREATEST(count(*), 1) AS ratio
          FROM (SELECT counts_as_failure, observed_at, id
                FROM (SELECT DISTINCT ON (crawl_id)
                             crawl_id, counts_as_failure, observed_at, id
                      FROM source_observation
                      WHERE source_id = :source_id
                      ORDER BY crawl_id, observed_at DESC, id DESC) per_crawl
                ORDER BY observed_at DESC, id DESC
                LIMIT :window) t) w
    WHERE s.id = :source_id
    """
)
"""Окно — по ЧИСЛУ ОБХОДОВ, а не наблюдений и не за календарный период (Р6).

ПОЧЕМУ ПО ОБХОДАМ, А НЕ ПО СТРОКАМ. Строка наблюдения пишется на КАЖДУЮ ПОПЫТКУ
обхода, а неудачная задача повторяется до исчерпания попыток: один недоступный
обход оставляет пять строк с одним и тем же `crawl_id`. Померено: девять
удачных обходов плюс один недоступный дают 14 строк и долю 0.357 против честной
0.100 — завышение в 3.6 раза, и один сбойный обход съедал бы 10% окна
калибровки, а удачный 2%. Порог этапа 8, поставленный на такое число, срабатывал
бы от НАСТОЙЧИВОСТИ ОЧЕРЕДИ, а не от поведения источника.

Отсюда `DISTINCT ON (crawl_id)`: обход входит в окно ровно один раз, и решает за
него ПОСЛЕДНЯЯ его попытка. Последняя, а не любая: обход, удавшийся с третьего
раза, — удачный обход; засчитав его в неудачи, мы объявили бы неудачей ровно тот
случай, ради которого существует механизм повторов.

ПОЧЕМУ НЕ КАЛЕНДАРНОЕ ОКНО. Источник с суточным интервалом даёт за неделю 7
точек, с часовым — 168; один порог означал бы для них разное. Хуже: лестница
деградации этапа 8 сама понижает частоту, то есть календарное окно схлопывалось
бы ровно тогда, когда по нему судят.

`ORDER BY observed_at DESC, id DESC` — обе половины обязательны: `observed_at`
получает умолчание `now()`, неподвижное внутри одной транзакции, и попытки,
записанные одной транзакцией, различает только `id`.

`GREATEST(count(*), 1)` в знаменателе — не защита от пустого окна (при нулевом
`n` подзапрос вернёт строку с `n = 0`, и доля должна выйти нулём, а не
ошибкой деления).

ЧТО ЭТА ВЕЛИЧИНА НЕ МЕРЯЕТ, И ЧЕМ ОНА ОТЛИЧАЕТСЯ ОТ СОСЕДНЕЙ. `failure_ratio`
считается по ОБХОДАМ, `consecutive_failures` — по ЗАДАЧАМ, включая страничные, и
множества событий у них разные. Живой пример, а не теория: листинг цел, три его
страницы отвечают 404 — устойчивое `consecutive_failures = 3` при
`failure_ratio = 0.00`. Оба числа верны, каждое про своё; порог, поставленный
этапом 8 на оба сразу, будет судить о двух разных вещах одним правилом."""


class SourceHealth:
    """Запись здоровья источника и наблюдений за его обходами.

    Сессия — ЧУЖАЯ и не коммитится здесь: здоровье обязано лечь в ту же
    транзакцию, что и исход задачи (см. докстринг модуля).
    """

    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._settings = settings

    async def after_task(self, *, source_id: uuid.UUID, outcome: Outcome) -> None:
        """Поля здоровья по исходу ОДНОЙ задачи — Р6 требует этого от каждой,
        а не от успешных.

        `flush()` перед оператором обязателен и не является перестраховкой.
        `Session.execute` автоматически выталкивает несохранённые изменения
        только для ORM-операторов; для `text()` он этого не делает вовсе
        (проверено прогоном: без этой строки счётчик, изменённый через объект
        `Source` и ещё не сохранённый, уезжал в базу ПОСЛЕ нашего `UPDATE` и
        стирал его). Цена ошибки не тестовая: любой держатель строки источника
        в той же транзакции — куратор, правящий переопределение `robots.txt`,
        планировщик, продвинувший срок, — молча отменил бы запись здоровья.
        """
        await self._session.flush()
        await self._write(source_id, health_effect(outcome))

    async def _write(self, source_id: uuid.UUID, effect: HealthEffect) -> None:
        """Сам оператор. Отдельно от `after_task` затем, что ОДИН путь пишет
        здоровье не по табличному эффекту исхода: см. `after_crawl`."""
        await self._session.execute(
            _AFTER_TASK_SQL,
            {
                "source_id": source_id,
                "responded": effect.responded,
                "accepted": effect.accepted,
                "counts_as_failure": effect.counts_as_failure,
                # Отрицание ТОЙ ЖЕ строки таблицы, а не второй признак:
                # четыре группы Р6 — разбиение, третьего состояния у исхода
                # сегодня нет.
                "clears": not effect.counts_as_failure,
                "penalty_growth": self._settings.crawl_penalty_growth,
                "penalty_max_s": self._settings.crawl_penalty_max_s,
                "penalty_max_shift": _PENALTY_MAX_SHIFT,
            },
        )

    async def after_crawl(self, observation: CrawlObservation) -> None:
        """Строка базовой линии плюс здоровье плюс пересчёт доли неудач — три
        шага одной транзакции, в названном порядке.

        Порядок существен: доля считается ПО НАБЛЮДЕНИЯМ, включая только что
        записанное. Посчитанная до вставки, она отставала бы ровно на один
        обход — то есть всегда описывала бы прошлое состояние источника.
        """
        from orion_aggregator.models.source_observation import SourceObservation

        effect = health_effect(observation.outcome)
        self._session.add(
            SourceObservation(
                source_id=observation.source_id,
                crawl_id=observation.crawl_id,
                task_id=observation.task_id,
                outcome=observation.outcome,
                # Обе денормализованные пометки заполняются ЗДЕСЬ и только
                # здесь — из `group_of` и из таблицы влияния соответственно.
                # Вызывающий их не передаёт, поэтому рассинхронизация с
                # `outcome` невозможна на уровне API (тот же приём, что у
                # `DecisionJournal.record` с `outcome_group`).
                outcome_group=group_of(observation.outcome),
                counts_as_failure=effect.counts_as_failure,
                status_code=observation.status_code,
                content_size=observation.content_size,
                content_sha256=observation.content_sha256,
                elapsed_ms=observation.elapsed_ms,
                links_found=observation.links_found,
                links_skipped=observation.links_skipped,
                links_passed_gate=observation.links_passed_gate,
                links_enqueued=observation.links_enqueued,
                schedule_lag_s=observation.schedule_lag_s,
                parse_rules_version=observation.parse_rules_version,
            )
        )
        await self._session.flush()
        # `accepted=False` ВСЕГДА, каким бы ни был исход обхода, и это не
        # правка таблицы, а разница между двумя вопросами. `last_accepted_at`
        # по Р6 значит «источник дал ПРИНЯТУЮ ПУБЛИКАЦИЮ»; принятая точка входа
        # публикацией не становится никогда — исход `accepted` означает здесь
        # «листинг получен и принят по содержанию», не более. Оставь табличный
        # эффект — и источник, исправно отдающий листинг и не публикующий ни
        # строки, вечно выглядел бы публикующим: ровно тот случай «мёртвый
        # источник выглядит живым», против которого написан Р6, и ровно то, что
        # называет имя сторожа
        # `test_last_accepted_at_moves_only_on_an_accepted_publication`.
        # `last_accepted_at` двигают СТРАНИЧНЫЕ задачи (`_process_fetch_page`),
        # у которых `accepted` означает созданную публикацию.
        await self._write(observation.source_id, replace(effect, accepted=False))
        await self._session.execute(
            _FAILURE_RATIO_SQL,
            {
                "source_id": observation.source_id,
                "window": self._settings.failure_ratio_window,
            },
        )
