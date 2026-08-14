"""Решения воркера, не требующие базы: сколько спать и как себя называть."""

from datetime import UTC, datetime, timedelta

import pytest

from orion_aggregator.config import Settings
from orion_aggregator.pipeline import RoundResult
from orion_aggregator.worker import make_worker_id, sleep_for

NOW = datetime(2026, 8, 12, 10, 0, tzinfo=UTC)


def test_a_round_that_claimed_nothing_but_knows_when_to_wake_does_not_stop_the_worker(
    worker_settings: Settings,
):
    """Р1: ноль захваченных задач НЕ означает пустую очередь — готовые задачи
    могли быть отсеяны воротами хоста. Цикл `while (n := await run_once(...))`,
    который документы этапа 0 приводили как критерий готовности, при боевом
    интервале 2000 мс обрабатывал ОДНУ задачу и вставал: возврат боевого
    интервала в фикстуру `tests/pipeline/conftest.py` ронял 18 тестов
    конвейера из 36."""
    result = RoundResult(claimed=0, settled=0, next_ready_at=NOW + timedelta(seconds=2))
    assert sleep_for(result, NOW, worker_settings) == pytest.approx(2.0)


def test_an_empty_queue_is_slept_on_with_a_capped_interval_not_forever(
    worker_settings: Settings,
):
    """`next_ready_at is None` — готовых задач нет вовсе. Спать «до внешнего
    события» нельзя: круг воркера — единственное место, где вызываются
    планировщик обхода и обслуживание, поэтому сон ограничен сверху."""
    result = RoundResult(claimed=0, settled=0, next_ready_at=None)
    assert sleep_for(result, NOW, worker_settings) == worker_settings.worker_idle_sleep_s


def test_a_far_away_wake_up_time_is_still_capped(worker_settings: Settings):
    """Ворота хоста, поднятые до часа `Crawl-delay`'ом (Р7), не должны
    выключать обслуживание на час: партиция на границе месяца не создалась бы,
    а `reap_expired` не вернул бы ни одной зависшей задачи."""
    result = RoundResult(claimed=0, settled=0, next_ready_at=NOW + timedelta(hours=1))
    assert sleep_for(result, NOW, worker_settings) == worker_settings.worker_idle_sleep_s


def test_a_wake_up_time_already_in_the_past_does_not_spin_the_loop(
    worker_settings: Settings,
):
    """`next_ready_at` в прошлом законен, и не потому, что его посчитали рано:
    он берётся отдельным вызовом `TaskQueue.next_ready_at` в КОНЦЕ круга
    («Интерфейсы»). Просто между концом круга и пробуждением проходит время —
    ворота хоста за него могли открыться, и срок, бывший будущим, стал
    прошлым. Нулевой сон превратил бы цикл в непрерывный опрос базы."""
    result = RoundResult(claimed=0, settled=0, next_ready_at=NOW - timedelta(seconds=30))
    assert sleep_for(result, NOW, worker_settings) == worker_settings.worker_min_sleep_s


def test_a_round_that_claimed_work_does_not_sleep_at_all(worker_settings: Settings):
    """Работа есть — следующий круг немедленно; иначе пропускная способность
    воркера упирается в длину сна, а не в скорость сети."""
    result = RoundResult(claimed=8, settled=8, next_ready_at=NOW + timedelta(seconds=2))
    assert sleep_for(result, NOW, worker_settings) == 0.0


def test_two_incarnations_of_the_same_process_get_different_worker_ids():
    """Р2 сверяет владельца задачи по `worker_id`. Если перезапущенный процесс
    носит тот же идентификатор, что и его зависший предшественник, сверка
    перестаёт различать их, и опоздавший `complete()` зависшего воркера
    закроет работу, которую сейчас держит живой."""
    first = make_worker_id("orion")
    second = make_worker_id("orion")
    assert first != second
    assert first.startswith("orion-")
