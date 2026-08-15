"""Поля здоровья источника: кто их двигает и по какому исходу (Р6)."""

from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy as sa
from pipeline.conftest import drain
from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome, OutcomeGroup, group_of
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.health import HEALTH_EFFECT, RESPONDED, health_effect
from orion_aggregator.models.source import Source

# `pytestmark = pytest.mark.asyncio` здесь НЕ ставится, в отличие от соседнего
# файла: половина проверок этого модуля синхронна (таблица влияния в базу не
# ходит намеренно), а пометка на синхронной функции даёт предупреждение pytest
# и ничего не даёт взамен — режим `asyncio_mode = "auto"` из `pyproject.toml`
# распознаёт асинхронные тесты сам.


@pytest.mark.parametrize("outcome", list(Outcome))
def test_the_failure_counter_follows_the_outcome_groups(outcome):
    """Р6 задаёт счётчик ГРУППАМИ: растят «взять не удалось» и «извлечь не
    удалось», обнуляют «материал взят» и «материал оказался не тем».

    Таблица `HEALTH_EFFECT` написана руками (чтобы новый исход не получал
    эффект молча), и цена этого решения — риск разойтись с `OUTCOME_GROUP`.
    Тест сверяет два НЕЗАВИСИМЫХ источника построчно и потому этот риск
    закрывает; будь эффект вычислен из группы, та же проверка была бы
    тавтологией и не значила бы ничего."""
    effect = health_effect(outcome)
    failing = group_of(outcome) in (OutcomeGroup.FETCH_FAILED, OutcomeGroup.EXTRACT_FAILED)
    assert effect.counts_as_failure is failing
    assert effect.accepted is (group_of(outcome) is OutcomeGroup.TAKEN)


def test_clearing_and_counting_can_never_both_be_true():
    """Первая редакция разметки допускала исход, у которого истинны и «ответил»,
    и «неудача», а SQL решал это порядком веток `CASE` — и `bot_protection`
    ОБНУЛЯЛ счётчик (проверено на PG 17: `CASE WHEN true THEN 0 WHEN true THEN
    8 END` → 0). Тест закрепляет, что решать нечего."""
    for outcome in Outcome:
        effect = health_effect(outcome)
        assert not (effect.counts_as_failure and effect.accepted)


def test_a_response_is_not_the_same_thing_as_a_success():
    """`RESPONDED` — единственное, что задаётся перечислением, и оно ПЕРЕСЕКАЕТ
    границы групп: 404 и платный доступ лежат в «взять не удалось», но ответ у
    них есть, а у таймаута и `robots_disallowed` его нет. Смешение «ответил» с
    «дал материал» — тот самый случай, когда мёртвый источник выглядит живым
    (Р6)."""
    assert Outcome.PAGE_NOT_FOUND in RESPONDED
    assert Outcome.PAYWALL in RESPONDED
    assert Outcome.TIMEOUT not in RESPONDED
    assert Outcome.SOURCE_UNREACHABLE not in RESPONDED
    assert Outcome.ROBOTS_DISALLOWED not in RESPONDED  # мы туда не ходили вовсе (Р7)
    # 304 ЕСТЬ ОТВЕТ ИСТОЧНИКА, и это самая дорогая клетка таблицы задачи 9.
    # Без неё источник, исправно отвечающий «нового нет», перестал бы двигать
    # `last_response_at` и выглядел бы мёртвым — зеркало дефекта Р6, где мёртвый
    # выглядел живым, — а лестница деградации этапа 8 понижала бы частоту опроса
    # ровно тем источникам, на которых условные запросы работают идеально.
    assert Outcome.NOT_MODIFIED in RESPONDED


def test_the_health_table_names_every_outcome_exactly_once():
    """Сторож стыка (раздел «Стыки»): задача 9 заводит 25-й исход, и он обязан
    получить строку ЗДЕСЬ, в чужой для неё таблице.

    Прежняя пара сторожей не ловила этого вовсе, и это стоит назвать, чтобы
    форму не «упростили» обратно. `test_a_response_is_not_the_same_thing_as_a_success`
    — фиксированный список из пяти утверждений про уже существующие исходы: он
    зелен при любом числе новых. `test_health_is_written_for_every_task_outcome`
    сверяет реализацию с `health_effect()`, то есть с тем же источником истины,
    из которого реализация и считает: при выводе эффекта из групп новый исход
    получал бы его сам собой, и тест оставался бы зелёным на молча
    необработанном исходе.

    Здесь сверяются ключи таблицы со СЛОВАРЁМ исходов — двумя независимыми
    списками, — и красным становится ровно факт «исход есть, строки нет». Тест
    не ходит в базу намеренно: пропуск обязан называться одной строкой, а не
    через падение восьми асинхронных тестов на `KeyError`."""
    assert set(HEALTH_EFFECT) == set(Outcome)


async def test_a_successful_crawl_stamps_both_timestamps_and_clears_the_failure_counter(
    session, source, health
):
    """Полей здоровья у предшественника не было вовсе — ни `last_success`, ни
    `failure_count`; все 116 источников были помечены включёнными. На этапе 0
    поля завелись, но их не писала ни одна строка рабочего кода."""
    source.consecutive_failures = 3
    await health.after_task(source_id=source.id, outcome=Outcome.ACCEPTED, penalizes_schedule=True)
    await session.refresh(source)
    assert source.last_response_at is not None
    assert source.last_accepted_at is not None
    assert source.consecutive_failures == 0


async def test_an_unreachable_source_counts_a_failure_and_does_not_touch_last_response_at(
    session, source, health
):
    """Шесть источников предшественника были помечены недоступными и
    оставались включёнными: недоступность нигде не накапливалась. Ответа не
    было — `last_response_at` не двигается, счётчик растёт."""
    await health.after_task(
        source_id=source.id, outcome=Outcome.SOURCE_UNREACHABLE, penalizes_schedule=True
    )
    await session.refresh(source)
    assert source.last_response_at is None
    assert source.consecutive_failures == 1


async def test_a_page_not_found_is_a_response_and_still_a_failure(session, source, health):
    """Два факта об одном исходе, и их нельзя смешивать (Р6): источник ответил
    — `last_response_at` двигается; материала мы не получили — счётчик неудач
    растёт. Ранняя редакция Р6 («обнуляются любым ответом») отменена именно
    здесь: 404 и платный доступ суть ответы, но неудачи, и на этом разделении
    стоит различение трёх состояний деградации."""
    source.consecutive_failures = 2
    await health.after_task(
        source_id=source.id, outcome=Outcome.PAGE_NOT_FOUND, penalizes_schedule=True
    )
    await session.refresh(source)
    assert source.last_response_at is not None
    assert source.consecutive_failures == 3
    assert source.last_accepted_at is None


async def test_bot_protection_grows_the_failure_counter_and_never_clears_it(
    session, source, health
):
    """Прямая проверка дефекта, найденного ревью и воспроизведённого на PG 17:
    при порядке веток `CASE WHEN :responded THEN 0 WHEN :failure THEN +1`
    защита от роботов ОБНУЛЯЛА счётчик — ровно наоборот задуманному, и молча.
    Это худший из возможных промахов: источник, который нас перестал пускать,
    выглядел бы здоровее всех."""
    source.consecutive_failures = 4
    await health.after_task(
        source_id=source.id, outcome=Outcome.BOT_PROTECTION, penalizes_schedule=True
    )
    await session.refresh(source)
    assert source.consecutive_failures == 5


async def test_last_accepted_at_moves_only_on_an_accepted_publication(session, source, health):
    """Ответ был, публикации не было. Готовит место под Р8: исход «нового нет»
    (304) встанет ровно сюда — он обновляет `last_response_at`, но НЕ
    `last_accepted_at`. Иначе условные запросы, работая идеально, выглядели бы
    как источник, публикующий каждый час. Здесь берётся `duplicate_by_url` —
    исход той же группы, существующий уже сейчас; задача 9 добавляет к нему
    «нового нет» — и, поскольку он ляжет в «материал оказался не тем», счётчик
    неудач он обнулит автоматически, а `RESPONDED` придётся дополнить руками:
    это и стережёт тест `test_a_response_is_not_the_same_thing_as_a_success`."""
    await health.after_task(
        source_id=source.id, outcome=Outcome.DUPLICATE_BY_URL, penalizes_schedule=True
    )
    await session.refresh(source)
    assert source.last_response_at is not None
    assert source.last_accepted_at is None


async def test_health_is_written_in_the_same_transaction_as_the_task_outcome(
    pipeline, source, session, blob_store, db_probe, seeded_crawl
):
    """Откат упавшей задачи обязан откатывать и здоровье. Иначе возможно
    состояние «источник ответил», при котором строки `fetch` не существует, —
    и этап 8 судит по факту, которого не было.

    Обход СТАВИТСЯ (`seeded_crawl`), иначе круг не захватит ничего и все три
    утверждения выполнились бы на пустой очереди — тест был бы зелен при
    полностью отсутствующей записи здоровья.
    """
    blob_store.armed = True  # падение сразу после записи blob, до коммита задачи
    await pipeline.run_once("w1")
    await session.refresh(source)
    assert source.last_response_at is None
    assert await db_probe.count_observations(source.id) == 0
    assert await db_probe.count_fetches(source_id=source.id) == 0


async def test_a_failure_to_complete_the_task_rolls_back_the_health_it_wrote(
    pipeline, source, session, queue, db_probe, seeded_crawl, monkeypatch
):
    """Вторая половина того же предмета, и без неё первая половина слепа.

    В сцене выше падение случается ДО того, как здоровье вообще написано, —
    она доказывает лишь, что до записи дело не дошло. Транзакционную границу
    видно только там, где запись УЖЕ СДЕЛАНА, а фиксация ещё нет: `complete()`
    роняется после успешного обхода, и если здоровье с наблюдением жили в той
    же транзакции — они обязаны откатиться вместе с ним. Вынесенный вперёд
    `commit()` (или собственная транзакция у `SourceHealth`) оставляет их на
    месте, и тест краснеет.
    """

    async def refuses_to_complete(task_id, worker_id) -> None:
        raise RuntimeError("симулированный отказ очереди при завершении задачи")

    monkeypatch.setattr(queue, "complete", refuses_to_complete)

    assert (await pipeline.run_once("w1")).claimed == 1
    await session.refresh(source)
    assert source.last_response_at is None
    assert source.last_accepted_at is None
    assert await db_probe.count_observations(source.id) == 0
    assert await db_probe.count_fetches(source_id=source.id) == 0


async def test_failure_ratio_is_computed_over_the_last_fifty_observations(
    session, source, health, make_observations
):
    """Окно — пятьдесят наблюдений (Р6), а не календарный период: источник с
    суточным интервалом даёт за неделю 7 точек, с часовым — 168, и один порог
    означал бы для них разное. Лестница деградации этапа 8 к тому же сама
    меняет частоту опроса.

    Старые наблюдения обязаны ВЫПАСТИ из окна: 25 неудач, вытесненные
    пятьюдесятью успехами, дают ноль. Проверка обеих величин обязательна —
    доля без размера окна не отличает «ноль из пятидесяти» от «ноль из
    одного»."""
    await make_observations(source, failures=25, successes=0)
    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(1.0)

    await make_observations(source, failures=0, successes=50)
    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(0.0)
    assert source.failure_ratio_window_n == 50


async def test_the_window_takes_the_fifty_newest_crawls_and_not_the_fifty_oldest(
    session, source, health, make_observations, settings: Settings
):
    """ПЕРВЫЙ ключ порядка окна — `observed_at DESC` — сторожится ЗДЕСЬ, и
    только здесь.

    Соседний тест (`..._over_the_last_fifty_observations`) вытесняет старые
    наблюдения новыми и выглядит сторожем этого же свойства, но им не является:
    все его строки записаны одной транзакцией, а `observed_at` получает
    умолчание `now()` = `transaction_timestamp()`, неподвижное внутри неё.
    При РАВНЫХ метках `ORDER BY observed_at DESC, id DESC` и `... ASC, id DESC`
    дают один и тот же ответ — сортирует фактически только `id`. Поэтому
    мутация `DESC -> ASC`, превращающая окно пятидесяти ПОСЛЕДНИХ обходов в окно
    пятидесяти САМЫХ СТАРЫХ, оставалась зелёной на всей сюите (воспроизведено,
    1124 passed).

    Здесь метки РАЗВЕДЕНЫ: пятьдесят неудач отправлены на сутки назад,
    пятьдесят успехов записаны «сейчас». Правильное окно берёт успехи и даёт
    ноль; перевёрнутое берёт неудачи и даёт единицу. Числа выбраны так, чтобы
    обе стороны были крайними: промежуточное значение можно получить и
    случайно.

    Свойство, которое этим закреплено, — не стилистика запроса: доля неудач
    отвечает на вопрос «как источник ведёт себя СЕЙЧАС». Окно самых старых
    обходов отвечало бы на него состоянием источника в день его заведения, и
    поднявшийся источник никогда бы не поднялся в глазах системы.
    """
    window = settings.failure_ratio_window
    await make_observations(source, failures=window, successes=0, aged_by=timedelta(days=1))
    await make_observations(source, failures=0, successes=window)

    await session.refresh(source)
    assert source.failure_ratio_window_n == window
    assert source.failure_ratio == pytest.approx(0.0), (
        "окно взяло САМЫЕ СТАРЫЕ обходы вместо последних: доля неудач стала бы "
        "описывать источник в день его заведения, а не сейчас"
    )


async def test_the_failure_ratio_of_a_source_is_computed_over_its_own_observations(
    session, source, health, make_observations
):
    """ДОЛЯ НЕУДАЧ — ВЕЛИЧИНА ИСТОЧНИКА, а не всего реестра. Условие
    `WHERE source_id = :source_id` во внутреннем запросе `_FAILURE_RATIO_SQL` —
    единственное, что это обеспечивает, и его снятие оставляло сюиту зелёной
    (воспроизведено, 1124 passed).

    ТЯЖЕСТЬ ЭТОЙ МУТАЦИИ В ЕЁ БЕЗМОЛВНОСТИ. Внешний `UPDATE ... WHERE s.id =
    :source_id` остаётся адресным, поэтому ни ошибки, ни пустого поля не
    возникает: каждый источник исправно получает число — просто одно и то же
    на всех. В приёмочном прогоне это 72 одинаковых значения, и отличить их от
    правды нечем, кроме как знать, что так быть не должно.

    Почему сцены не было: во всей сюите доля неудач меряется на ОДНОМ источнике,
    а на одном источнике общая доля и своя совпадают тождественно.

    Проверяются ОБА источника, а не один: у того, чьи наблюдения записаны
    первыми, общая доля случайно совпадает со своей (соседа в базе ещё нет), и
    сцена из одного утверждения прошла бы при снятом условии.
    """
    neighbour = Source(
        name="сосед по реестру",
        home_url="https://neighbour.example/",
        type=SourceType.FEED,
        entry_point_url="https://neighbour.example/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(neighbour)
    await session.flush()

    await make_observations(source, failures=3, successes=0)
    await make_observations(neighbour, failures=0, successes=3)
    # Ещё одна неудача первому — чтобы его доля считалась ПОСЛЕ появления
    # чужих наблюдений, а не до.
    await make_observations(source, failures=1, successes=0)

    await session.refresh(source)
    await session.refresh(neighbour)
    assert (source.failure_ratio, source.failure_ratio_window_n) == (pytest.approx(1.0), 4), (
        "доля неудач посчитана по наблюдениям всего реестра: окно вобрало чужие обходы"
    )
    assert (neighbour.failure_ratio, neighbour.failure_ratio_window_n) == (pytest.approx(0.0), 3), (
        "исправный сосед получил долю неудач упавшего источника"
    )


async def test_failure_ratio_reports_how_many_observations_it_is_based_on(
    session, source, health, make_observations
):
    """Одна неудача из одного наблюдения и пятьдесят из пятидесяти дают одно
    число. Без размера окна молодой источник неотличим от мёртвого — та же по
    структуре ошибка, что трактовка отсутствия доверия как низкого доверия
    (`Source.trust_prior`, решение этапа 0)."""
    await make_observations(source, failures=1, successes=0)
    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(1.0)
    assert source.failure_ratio_window_n == 1


async def test_next_crawl_at_is_pushed_forward_by_a_failure_but_never_backwards(
    session, source, health
):
    """Штраф за неудачу только отодвигает срок (Р6: право решающего голоса у
    планировщика, здоровье может лишь отодвинуть). Возврат назад дал бы цикл
    «опросили — упало — опросили немедленно»: у предшественника молчащий
    источник получал 57 штурмов за проход.

    Две половины обязательны: без первой утверждение `>=` выполняется и при
    полностью не работающем штрафе.

    Дальний срок взят заведомо за потолком штрафа (семь суток), а не «через
    сутки», как в первой редакции: штраф меряется теперь ИНТЕРВАЛОМ ОБХОДА
    источника, у которого умолчание — сутки, поэтому вторая неудача честно
    уносит срок на двое суток вперёд, и прежнее «через сутки» проверяло бы не
    «штраф не двигает назад», а «штраф меньше суток»."""
    near = datetime.now(UTC) + timedelta(seconds=1)
    source.next_crawl_at = near
    await session.flush()
    await health.after_task(source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True)
    await session.refresh(source)
    assert source.next_crawl_at > near

    far = datetime.now(UTC) + timedelta(days=30)
    source.next_crawl_at = far
    await session.flush()
    await health.after_task(source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True)
    await session.refresh(source)
    assert source.next_crawl_at == far


@pytest.mark.parametrize("outcome", list(Outcome))
async def test_health_is_written_for_every_task_outcome(session, source, health, outcome):
    """Р6: здоровье пишется по исходу КАЖДОЙ задачи. Не «по успешным» и не «по
    перечисленным в коде» — сторож против исхода, добавленного позже и молча
    оставшегося без обработки (список исходов уже дважды дрейфовал, следующим
    придёт «нового нет» по Р8).

    Утверждения сверяют ВСЕ ТРИ последствия с ожидаемым эффектом, от
    известного начального состояния. Ранняя редакция этого теста утверждала
    `source.updated_at is not None` — колонка объявлена `nullable=False` с
    `server_default`, то есть утверждение не могло быть ложным никогда, и тест
    был зелёным при полностью пустом обработчике, создавая параметризацией
    видимость покрытия всех исходов."""
    effect = health_effect(outcome)
    source.consecutive_failures = 7
    source.last_response_at = None
    source.last_accepted_at = None
    await session.flush()

    await health.after_task(source_id=source.id, outcome=outcome, penalizes_schedule=True)
    await session.refresh(source)

    assert (source.last_response_at is not None) is effect.responded
    assert (source.last_accepted_at is not None) is effect.accepted
    assert source.consecutive_failures == (8 if effect.counts_as_failure else 0)


_NO_RESPONSE_IN_FETCH_FAILED: frozenset[Outcome] = frozenset(
    {
        Outcome.SOURCE_UNREACHABLE,  # соединения не было вовсе
        Outcome.TIMEOUT,  # ответа не дождались
        Outcome.ROBOTS_DISALLOWED,  # мы туда не ходили: запрет читается ДО запроса (Р7)
    }
)
"""Исключения из правила Р6, выписанные ЗДЕСЬ и поимённо — независимо от
`HEALTH_EFFECT`. В этом весь смысл: тест ниже сверяет два списка, составленных
порознь, и потому краснеет от переворота ЛЮБОЙ клетки столбца «ответил», а не
только тех семи, что названы в фиксированных утверждениях выше."""


def test_every_cell_of_the_responded_column_is_named_by_the_rule():
    """Правило Р6 про «ответил» выведено здесь заново, а не пересказано из
    таблицы: группы «материал взят», «материал оказался не тем» и «извлечь не
    удалось» входят в `RESPONDED` ЦЕЛИКОМ (ответ был всегда, иначе извлекать
    было бы не из чего), группа «взять не удалось» — с тремя поимённо
    названными исключениями.

    Зачем ещё один сторож рядом с `test_a_response_is_not_the_same_thing_as_a_success`.
    Тот проверяет пять клеток из двадцати четырёх; переворот бита у любого из
    остальных семнадцати — включая `unknown_failure`, вокруг которого шёл
    отдельный спор, — не ловился ничем. Здесь несущими становятся все двадцать
    четыре, и это НЕ тавтология: расхождение двух независимо составленных
    списков означает, что неверен один из них, и разбираться придётся, какой.
    """
    expected = frozenset(
        outcome
        for outcome in Outcome
        if group_of(outcome) is not OutcomeGroup.FETCH_FAILED
        or outcome not in _NO_RESPONSE_IN_FETCH_FAILED
    )
    assert RESPONDED == expected


async def test_a_successful_crawl_through_the_pipeline_moves_the_health_of_the_source(
    pipeline, session, source, seeded_crawl, db_probe
):
    """СЦЕНА ПРОД-ПУТИ, и без неё вся задача воспроизводима молча.

    Три теста здоровья, идущие через конвейер, утверждали ОТСУТСТВИЕ записи
    (`is None`, `count == 0`), а остальные звали `SourceHealth` напрямую из
    теста. Такой набор зелен и при полностью снятой врезке: измерено — три
    мутации по одной строке каждая (`after_crawl` в `_record_crawl`,
    `after_task` внутри `after_crawl`, `after_task` в `_process_fetch_page`)
    порознь и вместе давали 624 passed при `last_response_at = None` после
    десяти обходов и трёх принятых страниц. То есть состояние «поля здоровья не
    пишет ни одна строка рабочего кода», ради выхода из которого написана вся
    задача, возвращалось незаметно.

    Проверяются обе половины: `last_response_at` двигает загрузка листинга,
    `last_accepted_at` — принятая ПУБЛИКАЦИЯ, то есть страничная задача. Первое
    без второго зелено при мёртвой врезке в `_process_fetch_page`.
    """
    await drain(pipeline, session)

    await session.refresh(source)
    assert source.last_response_at is not None
    assert source.last_accepted_at is not None
    assert source.consecutive_failures == 0
    assert await db_probe.count_observations(source.id) == 1


async def test_a_failing_page_task_through_the_pipeline_grows_the_failure_counter(
    pipeline, session, source, missing_pages_crawl, db_probe
):
    """Вторая половина прод-пути: здоровье пишется по исходу КАЖДОЙ задачи, а
    не только обхода. Листинг здесь цел и принят, а все три его страницы
    отвечают 404 — то есть `last_response_at` двигается, а счётчик неудач
    растёт СТРАНИЧНЫМИ задачами.

    Заодно это та самая сцена, на которой видно расхождение двух счётчиков:
    `consecutive_failures = 3` при `failure_ratio = 0.0`, потому что доля
    считается по обходам, а обход был ровно один и он удался. Оба числа верны,
    и порог, поставленный этапом 8 на оба сразу, будет судить о разном.
    """
    await drain(pipeline, session)

    await session.refresh(source)
    assert source.consecutive_failures == 3
    assert source.last_response_at is not None
    assert source.last_accepted_at is None
    assert source.failure_ratio == pytest.approx(0.0)


async def test_failing_pages_grow_the_counter_and_leave_the_schedule_alone(
    pipeline, session, source, missing_pages_crawl
):
    """ДВА УТВЕРЖДЕНИЯ СРАЗУ, И В ЭТОМ ВСЯ СЦЕНА: страничные отказы обязаны
    растить счётчик И не двигать расписание. Порознь каждое из них зелено при
    неверном коде — счётчик стережёт соседняя сцена, а «сдвиг 0» получился бы и
    у полностью снятой записи здоровья.

    Фикстура та же, что у соседа: листинг цел и принят, три его страницы
    отвечают 404. Живой источник, у которого временно легли статьи, — самый
    частый вид беды в корпусе, а не выдуманный крайний случай.

    Измерено ДО починки на этой самой сцене: сдвиг 259 200 с, то есть трое
    суток сверх назначенного планировщиком срока. Три страничных отказа подряд
    давали показатели степени 0, 1 и 2, последний уносил обход на четверо суток
    от «сейчас» — при точке входа, которая только что отдалась и обнулила
    счётчик. `GREATEST` умеет только отодвигать (Р6), поэтому успех этого не
    снимал: источник парковался до потолка в семь суток и переставал давать
    материал, а приёмочная метрика от этого РОСЛА — знаменатель терялся вместе
    с источником.

    Срок сравнивается с тем, что назначил ПЛАНИРОВЩИК (`schedule_crawl` внутри
    фикстуры), а не с «сейчас»: единственный правильный ответ здесь —
    ТОЖДЕСТВЕННОЕ равенство, а не «примерно интервал». Расписание после обхода
    ведёт планировщик, и здоровье страничных задач в этом поле не участвует
    вовсе.
    """
    await session.refresh(source)
    planned = source.next_crawl_at

    await drain(pipeline, session)

    await session.refresh(source)
    assert source.consecutive_failures == 3, (
        "страничные отказы обязаны растить счётчик: без этого сцена доказывает "
        "не расцепление, а отсутствие записи здоровья"
    )
    shift_s = (source.next_crawl_at - planned).total_seconds()
    assert shift_s == 0, (
        "страничные отказы отодвинули обход ЖИВОГО источника на "
        f"{shift_s:.0f} с: штраф расписания принадлежит задачам точки входа, а "
        "счётчик — всем задачам (разбор во врезке над `_AFTER_TASK_SQL`)"
    )


async def test_a_failing_crawl_still_pushes_the_schedule_forward(
    session, source, make_crawls, schedule_crawl, settings: Settings
):
    """ВТОРАЯ ПОЛОВИНА ТОГО ЖЕ РАЗДЕЛЕНИЯ, и без неё починка снимается молча.
    Соседняя сцена требует, чтобы СТРАНИЦЫ срока не двигали; эта — чтобы ТОЧКА
    ВХОДА его двигала. Порознь они описывают половину решения, и половина эта
    легко выполняется полным отключением штрафа.

    Измерено, а не предположено: мутация `penalizes_schedule=True` ->
    `False` в `after_crawl` — то есть штраф расписания, снятый целиком, —
    оставляла 294 теста `health`, `pipeline` и `worker` зелёными. Значение
    флага в точке вызова не стерёг никто: сцены штрафа зовут `after_task`
    напрямую и передают его сами.

    Неудачных обходов ДВА, а не один, и это не запас. Первая неудача даёт РОВНО
    один интервал — в точности тот срок, что планировщик уже назначил, — то
    есть на ней зелено и полностью мёртвое расписание (разбор в
    `test_the_first_failure_leaves_the_schedule_exactly_where_it_was`).
    Различает живой штраф от мёртвого только вторая ступень.
    """
    await schedule_crawl()
    await session.refresh(source)
    planned = source.next_crawl_at
    interval = source.crawl_interval_s
    assert interval * 2 < settings.crawl_penalty_max_s, (
        "сцена бессмысленна: проверяемая ступень срезается потолком штрафа"
    )

    await make_crawls(source, failures=2)

    await session.refresh(source)
    shift_s = (source.next_crawl_at - planned).total_seconds()
    assert interval - 5 < shift_s < interval + 5, (
        "второй неудачный обход обязан унести срок ровно на один интервал "
        f"дальше назначенного ({interval} с), а сдвиг вышел {shift_s:.0f} с: "
        "штраф расписания у задач точки входа снят или переадресован"
    )


async def test_the_failure_ratio_counts_crawls_and_not_the_attempts_they_took(
    session, source, health, make_crawls
):
    """Доля неудач считается по ОБХОДАМ, а не по строкам наблюдения.

    Строка пишется на КАЖДУЮ ПОПЫТКУ, а неудачная задача обхода повторяется до
    исчерпания попыток: один недоступный обход оставляет пять строк с одним и
    тем же `crawl_id`. Девять удачных обходов плюс один недоступный дают 14
    строк — и доля, посчитанная по строкам, выходит 0.357 вместо честной 0.100,
    завышение в 3.6 раза. Порог этапа 8, поставленный на такое число,
    срабатывал бы от НАСТОЙЧИВОСТИ ОЧЕРЕДИ, а не от поведения источника: один
    сбойный обход съедал бы 10% окна калибровки, удачный — 2%.

    Размер окна проверяется рядом и обязателен: доля 0.100 выходит и из «одна
    неудача на десять обходов», и из «пять неудач на пятьдесят», а вошло в неё
    ровно десять обходов.
    """
    await make_crawls(source, successes=9, failures=1, attempts_per_failure=5)
    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(0.1)
    assert source.failure_ratio_window_n == 10


async def test_a_crawl_that_succeeded_on_a_retry_is_a_successful_crawl(
    session, source, health, make_crawls
):
    """За обход отвечает ПОСЛЕДНЯЯ его попытка, а не любая. Обход, удавшийся с
    третьего раза, — удачный обход; засчитав его в неудачи, мы объявили бы
    провалом источника ровно тот случай, ради которого существует механизм
    повторов, и доля неудач мерила бы качество нашей сети."""
    await make_crawls(source, successes=0, failures=0, retried_successes=1)
    await session.refresh(source)
    assert source.failure_ratio == pytest.approx(0.0)
    assert source.failure_ratio_window_n == 1


async def test_the_penalty_moves_the_date_the_scheduler_itself_assigned(
    session, source, health, schedule_crawl
):
    """Штраф проверяется от срока, назначенного ПЛАНИРОВЩИКОМ, а не
    выставленного руками, — и только так он вообще проверяется.

    Прежняя сцена ставила срок «сейчас + 1 с» — состояния, которого планировщик
    после постановки обхода не создаёт никогда, — и потому была зелена при
    штрафе, не двигающем срок ВООБЩЕ. Измерено на боевых настройках: абсолютный
    штраф (потолок 21 600 с) против срока планировщика (`сейчас +
    crawl_interval_s`, умолчание 86 400 с) давал сдвиг 0.0 с на всех десяти
    неудачах подряд.

    Первая неудача расписание не меняет намеренно: одна сетевая ошибка не повод
    трогать график. Со второй штраф удваивается, и к третьей срок уезжает более
    чем на сутки дальше назначенного.
    """
    await schedule_crawl()
    await session.refresh(source)
    planned = source.next_crawl_at

    for _ in range(3):
        await health.after_task(
            source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True
        )
    await session.refresh(source)
    assert source.next_crawl_at > planned + timedelta(days=1)


async def test_the_penalty_stops_at_its_ceiling_instead_of_growing_forever(
    session, source, health, schedule_crawl
):
    """Вторая половина штрафа: он ограничен сверху. Без потолка удвоение на
    сотне неудач подряд уносит срок за пределы разумного (и за пределы
    `timestamptz` — на тысяче), то есть источник, недоступный неделю, не
    вернулся бы в обход никогда. С потолком он опрашивается раз в семь суток —
    редко, но обход продолжается, а решение о его судьбе принимает этап 8, не
    арифметика штрафа."""
    await schedule_crawl()
    for _ in range(30):
        await health.after_task(
            source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True
        )
    await session.refresh(source)
    assert source.next_crawl_at < datetime.now(UTC) + timedelta(days=8)


async def test_the_first_failure_leaves_the_schedule_exactly_where_it_was(
    session, source, health, schedule_crawl, settings: Settings
):
    """ПЕРВАЯ неудача даёт РОВНО ОДИН интервал, то есть штатное расписание, и
    это решение, записанное во врезке над `_AFTER_TASK_SQL`: одна временная
    сетевая ошибка расписание менять не должна.

    До этой сцены обе стороны решения держались одними словами: мутация
    `power(:penalty_growth, LEAST(consecutive_failures, ...))` ->
    `LEAST(consecutive_failures + 1, ...)` оставляла сюиту зелёной на
    1124 passed (воспроизведено), при том что комментарий рядом объявляет
    решением ровно обратное. Соседние сцены её не ловили: самая длинная делает
    30 неудач и смотрит на потолок, а `test_the_penalty_moves_the_date_the_
    scheduler_itself_assigned` спрашивает три неудачи разом и утверждает
    неравенство, которое при сдвиге на единицу только усиливается.

    Проверяются ОБЕ соседние ступени, потому что мимо одной пройти легко:

    * первая неудача — срок не двигается вовсе (штраф равен интервалу, который
      планировщик уже назначил, и `GREATEST` выбирает между двумя почти
      равными моментами);
    * вторая — срок уезжает РОВНО НА ОДИН интервал дальше назначенного, а не
      на три и не на ноль.

    `consecutive_factors` берётся ДО обновления — отсюда и сдвиг ступеней;
    показатель степени у первой неудачи равен нулю, а не единице.
    """
    await schedule_crawl()
    await session.refresh(source)
    planned = source.next_crawl_at
    interval = source.crawl_interval_s
    assert interval * 2 < settings.crawl_penalty_max_s, (
        "сцена бессмысленна: обе проверяемые ступени срезаются потолком штрафа"
    )

    await health.after_task(source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True)
    await session.refresh(source)
    after_first = (source.next_crawl_at - planned).total_seconds()
    assert 0 <= after_first < 5, (
        "ПЕРВАЯ неудача сдвинула расписание: одна временная сетевая ошибка не повод "
        f"трогать график, а срок уехал на {after_first:.0f} с"
    )

    await health.after_task(source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True)
    await session.refresh(source)
    after_second = (source.next_crawl_at - planned).total_seconds()
    assert interval - 5 < after_second < interval + 5, (
        f"вторая неудача обязана дать ровно два интервала (сдвиг на {interval} с "
        f"от назначенного), а дала сдвиг {after_second:.0f} с"
    )


async def test_a_source_that_failed_a_thousand_times_still_gets_its_health_written(
    session, source, health, settings: Settings
):
    """ПОКАЗАТЕЛЬ СТЕПЕНИ ОГРАНИЧЕН ОТДЕЛЬНО, и без этого `UPDATE` здоровья не
    «даёт большой штраф», а ПАДАЕТ.

    ЧИСЛО 1024 — НЕ КРУГЛОЕ, А ИЗМЕРЕННОЕ. В PostgreSQL
    `power(2.0::float8, 1023::float8)` возвращает 8.98846567431158e+307, а
    `power(2.0::float8, 1024::float8)` — `ERROR: value out of range: overflow`.
    Порог проверяется прямо здесь, в savepoint, а не пересказывается: сцена,
    объявляющая переполнение и не показывающая его, стоила бы ровно столько же,
    сколько комментарий.

    ДОСТИЖИМОСТЬ ИЗМЕРЕНА ПО КОРПУСУ приёмочного прогона, а не выведена из
    общих соображений — и измерение поправило довод, на котором держалась
    находка. Возражение звучало так: счётчик обнуляет ЛЮБОЙ удачный исход, а
    задачи одного обхода идут вперемешку, поэтому 1024 подряд недостижимы.
    Корпус его снимает: перемежения не возникает, когда неудача — свойство
    ИСТОЧНИКА, а не отдельной страницы. У SecurityLab.ru лента отдалась
    (`collect -> accepted`, 120 ссылок), а на всех 120 статьях прогон записал
    отказ (исход `paywall`; платной стены на сайте нет — это JS-челлендж
    Qrator, замер `docs/замер-securitylab-qrator.md`; на счёт неудач подряд
    причина отказа не влияет): 120 адресов x 5 попыток (`task_max_attempts`)
    = **600 неудач подряд без единого успеха, за 26 минут одного обхода**. Это
    и есть достигнутый максимум корпуса — 59% порога.

    Отсюда точная формула потолка за ОДИН обход: `links_enqueued x
    task_max_attempts`. Проверена на том же источнике (120 x 5 = 600 в точности)
    и даёт по корпусу четыре источника, у которых потолок УЖЕ выше 1024:
    Snyk 1662 -> 8310, Cato Networks 797 -> 3985, intel471 569 -> 2845,
    Wiz 224 -> 1120. Чтобы Snyk дошёл до переполнения, ему не нужно «умирать»:
    достаточно, чтобы лента продолжала работать, а статьи ушли под платную
    стену или защиту от роботов, — то есть ровно сценарий SecurityLab, уже
    случившийся в этом же прогоне.

    Риск, стало быть, пропорционален РАЗМЕРУ ЛЕНТЫ, а не длительности аварии.
    Второй путь — упавшая точка входа — даёт всего +5 за обход (сам листинг x
    5 попыток; в корпусе ровно так у трёх источников), то есть годы; он
    неопасен. `_PENALTY_MAX_SHIFT` — не перестраховка и не мёртвый код, а
    единственное, что стоит между штатным сбоем крупнейшего источника
    подмножества и упавшим `UPDATE` здоровья.
    """
    async with session.begin_nested():
        assert (await session.execute(sa.text("SELECT power(2.0::float8, 1023::float8)"))).scalar()
    with pytest.raises(DBAPIError):
        async with session.begin_nested():
            await session.execute(sa.text("SELECT power(2.0::float8, 1024::float8)"))

    source.consecutive_failures = 1024
    await session.flush()

    await health.after_task(source_id=source.id, outcome=Outcome.TIMEOUT, penalizes_schedule=True)

    await session.refresh(source)
    assert source.consecutive_failures == 1025
    penalty_s = (source.next_crawl_at - datetime.now(UTC)).total_seconds()
    assert settings.crawl_penalty_max_s - 60 < penalty_s <= settings.crawl_penalty_max_s, (
        "штраф на тысяче неудач обязан упереться в свой потолок, а не улететь "
        f"куда угодно: получено {penalty_s:.0f} с при потолке {settings.crawl_penalty_max_s:.0f}"
    )


async def test_an_unreachable_crawl_through_the_pipeline_counts_a_failure_by_itself(
    pipeline, session, source, unreachable_crawl
):
    """Третья половина прод-пути, и без неё запись здоровья ПО ОБХОДУ не
    охраняется ничем.

    Измерено: снятие одной строки (`after_crawl` больше не пишет здоровье)
    оставляло сюиту зелёной целиком — в остальных сценах все три поля успевали
    проставить СТРАНИЧНЫЕ задачи, и обход мог не писать ничего. Здесь страничных
    задач нет вовсе: точка входа недоступна, обход кончается на ней, и всё, что
    известно о здоровье источника, пишет он сам.

    Круг ровно один, а не `drain`: `source_unreachable` задачу не закрывает, и
    полный слив довёл бы её до исчерпания попыток — тогда счётчик показывал бы
    число попыток очереди, а не число неудач источника."""
    await pipeline.run_once("w1")
    await session.refresh(source)
    assert source.consecutive_failures == 1
    assert source.last_response_at is None
    assert source.failure_ratio == pytest.approx(1.0)
    assert source.failure_ratio_window_n == 1


async def test_health_is_written_even_for_a_task_that_carries_no_crawl(pipeline, session, source):
    """Р6 требует здоровья по исходу КАЖДОЙ задачи, а не только тех, что несут
    обход. Задачи без `crawl_id` — не экзотика: их ставит `enqueue_source`, и
    ровно так выглядят задачи, поставленные до появления планировщика и
    пережившие выкатку в очереди.

    Наблюдения по такой задаче не будет (привязать его не к чему), а здоровье
    обязано быть. Без этой сцены ветка «обхода нет» не проверяется ничем:
    измерено, её снятие одной строкой сюиту не роняло."""
    await pipeline.enqueue_source(source)
    await pipeline.run_once("w1")
    await session.refresh(source)
    assert source.last_response_at is not None
    assert source.consecutive_failures == 0


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("crawl_penalty_growth", 1.0),  # штраф перестаёт расти
        ("crawl_penalty_growth", 0.0),  # штраф превращается в мгновенный повтор
        ("crawl_penalty_max_s", 0.0),  # потолок обнуляет штраф целиком
        ("failure_ratio_window", 0),  # окно пусто, доля вечно нулевая
    ],
)
def test_the_health_settings_refuse_the_values_that_switch_the_mechanism_off(setting, value):
    """Отказ на старте вместо молча снятой защиты.

    Каждое из этих значений выключает механизм ЦЕЛИКОМ и при этом выглядит
    настройкой: единичный рост — «штраф не растёт», нулевой потолок — «штрафа
    нет», нулевое окно — «доля неудач всегда 0.0 у всех источников разом».
    Настройки читаются из окружения (`ORION_*`), то есть достижимы опечаткой, а
    отсутствие штрафа за неудачу стоило предшественнику 57 штурмов молчащего
    источника за проход — то есть цена ошибки несимметрична, и по правилу
    приёмки решение смещается в сторону видимого отказа.
    """
    with pytest.raises(ValidationError):
        Settings(**{setting: value})
