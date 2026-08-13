"""Базовая линия по источнику: то, ради чего этап 8 сможет различить три
состояния деградации. Задним числом не восстанавливается (Р6)."""

import pytest
from pipeline.conftest import drain

from orion_aggregator.collectors.protocol import SkipReason
from orion_aggregator.domain.outcomes import Outcome

pytestmark = pytest.mark.asyncio


async def test_a_crawl_records_how_many_links_the_entry_point_gave(
    pipeline, source, seeded_crawl, db_probe
):
    """«Сколько ссылок обычно даёт листинг» (источники §4) — первое из трёх
    чисел, по которым этап 8 отличает «мы перестали его понимать» от «источник
    замолчал». Считается в момент обхода: восстановить его потом нечем."""
    await pipeline.run_once("w1")
    observation = await db_probe.single_observation(source.id)
    assert observation.links_found == 3
    assert observation.links_skipped == {}


async def test_skipped_links_are_recorded_by_reason_not_as_one_number(
    pipeline, source, half_broken_crawl, db_probe
):
    """Контракт `CollectionResult.skipped` (Р11) отдаёт пропуски ПО ПРИЧИНАМ,
    и базовая линия обязана их такими и сохранить. У предшественника 3 162
    отказа «не удалось определить дату» скрывали четыре разных состояния, и
    отладить это было нельзя; одно число здесь воспроизвело бы ту же слепоту
    ровно в тех данных, по которым этап 8 будет отличать «мы перестали его
    понимать» от «источник замолчал»."""
    await pipeline.run_once("w1")
    observation = await db_probe.single_observation(source.id)
    assert observation.links_skipped == {SkipReason.LINK_NOT_NORMALIZED: 1, SkipReason.NO_DATE: 2}


async def test_the_baseline_separates_links_found_passed_and_enqueued(
    pipeline, session, source, seeded_crawl, schedule_crawl, db_probe
):
    """Три числа, а не одно. «Прошло ворота» — свойство источника (новые
    материалы), «поставлено в очередь» — наше (Р4 могла пропустить постановку
    из-за живой задачи). Смешать их значит записать нашу внутреннюю экономию
    в деградацию источника.

    Между двумя обходами лежит ПОЛНАЯ обработка первого (`drain`), и иначе
    сцену не поставить: круг выдаёт по одной задаче на хост, а ворота статей
    отвечают «адрес уже разобран» только по строке на полке — то есть после
    того, как три страницы первого обхода скачаны. Два круга подряд дали бы
    один обход, а не два.
    """
    await drain(pipeline, session)
    await schedule_crawl()
    await pipeline.run_once("w1")
    first, second = await db_probe.observations(source.id)
    assert (first.links_found, first.links_passed_gate, first.links_enqueued) == (3, 3, 3)
    assert (second.links_found, second.links_passed_gate) == (3, 0)


async def test_response_size_and_body_hash_are_recorded_for_every_crawl(
    pipeline, source, seeded_crawl, db_probe
):
    """«Отвечает нормально, объём ответа прежний, но ссылок меньше» и «ответ
    стал заглушкой» — два из трёх признаков таблицы состояний читаются ТОЛЬКО
    из этих полей. Без них «не понимаем» и «не пускают» неразличимы."""
    await pipeline.run_once("w1")
    observation = await db_probe.single_observation(source.id)
    assert observation.status_code == 200
    assert observation.content_size > 0
    assert len(observation.content_sha256) == 64


async def test_a_failed_crawl_still_writes_an_observation(
    pipeline, source, unreachable_crawl, db_probe
):
    """Наблюдение пишется по ЛЮБОМУ исходу. Базовая линия, состоящая из одних
    удачных обходов, — систематическая ошибка выжившего: она по построению не
    может показать деградацию, ради обнаружения которой заведена."""
    await pipeline.run_once("w1")
    observation = await db_probe.single_observation(source.id)
    assert observation.outcome == Outcome.SOURCE_UNREACHABLE.value
    assert observation.links_found is None


async def test_pages_of_one_crawl_are_findable_by_crawl_id(
    pipeline, source, seeded_crawl, db_probe
):
    """«Доля принятых публикаций от числа скачанных» (источники §4) считается
    по одному обходу, а не по календарному окну: иначе она смешивает обходы
    разных дней и разных версий правил разбора."""
    for _ in range(6):
        await pipeline.run_once("w1")
    crawl_id = (await db_probe.single_observation(source.id)).crawl_id
    assert await db_probe.count_fetches(crawl_id=crawl_id) == 3
    assert await db_probe.count_accepted(crawl_id=crawl_id) == 3


async def test_the_schedule_lag_from_the_scheduler_lands_in_the_observation(
    pipeline, source, overdue_crawl, db_probe
):
    """Стык с задачей 6: пропущенные обходы не навёрстываются, но отставание
    обязано быть измеримым. Иначе «мы не успеваем обходить реестр» отличается
    от «источник замолчал» только на глаз — а действия у них противоположные."""
    await pipeline.run_once("w1")
    observation = await db_probe.single_observation(source.id)
    assert observation.schedule_lag_s == pytest.approx(7200, abs=60)


async def test_the_baseline_outlives_journal_retention(
    session, source, db_probe, aged_observations_and_decisions
):
    """Наблюдения лежат ОТДЕЛЬНО от партиционированного журнала решений.
    Ретенция журнала — 18 месяцев с `DETACH PARTITION` + `DROP` (задача 5);
    если бы базовая линия жила там, этап 8 калибровался бы по окну, которое
    сам же и удаляет.

    Тест сравнивает «до» и «после» и требует, чтобы ретенция реально что-то
    удалила: утверждение «наблюдений больше нуля» само по себе выполняется и
    тогда, когда отцеплять было нечего."""
    assert await db_probe.table_is_not_partitioned("source_observation")
    observations_before = await db_probe.count_observations(source.id)
    decisions_before = await db_probe.count_decisions(source.id)
    assert observations_before > 0 and decisions_before > 0

    dropped = await db_probe.run_decision_retention(months=18)
    assert dropped  # ретенция действительно отцепила старую партицию

    assert await db_probe.count_decisions(source.id) < decisions_before
    assert await db_probe.count_observations(source.id) == observations_before


async def test_the_observation_is_signed_with_the_current_parse_rules_version(
    pipeline, session, source, seeded_crawl, db_probe
):
    """Версия правил разбора берётся по СВЕЖЕЙ строке реестра
    (`Pipeline._source_for_task`), а не из слепка в payload задачи.

    Сцена ставится именно так, как это происходит в жизни: обход уже поставлен,
    и ТОЛЬКО ПОСЛЕ этого куратор правит правила. Слепок payload'а такой правки
    не видит вовсе, и наблюдение, подписанное вчерашней версией, приписало бы
    падение полноты не той причине — предыдущей версии правил, которая на самом
    деле уже не работала."""
    source.parse_rules_version = 7
    await session.flush()
    await pipeline.run_once("w1")
    observation = await db_probe.single_observation(source.id)
    assert observation.parse_rules_version == 7
