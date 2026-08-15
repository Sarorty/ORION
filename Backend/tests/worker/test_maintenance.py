"""Обслуживание: партиции журнала, дросселированный reap, два воркера рядом."""

import asyncio
from datetime import date

import pytest
from pydantic import ValidationError

from orion_aggregator.config import Settings
from orion_aggregator.queue.protocol import TaskStatus

pytestmark = pytest.mark.asyncio


class _FakeMonotonic:
    """Монотонные часы, которыми управляет тест.

    Дросселирование `reap` считается по `time.monotonic()` (Р «дросселирование
    на стороне воркера»), и проверить его настоящим ожиданием нельзя: боевой
    интервал — 30 секунд, а потолок времени на тест — 30 (`pyproject.toml`).
    Подменяются именно часы, а не интервал: интервал — предмет проверки, и
    тест, уменьшивший его до нуля, проверял бы уже не тот код, что работает в
    проде.
    """

    def __init__(self, value: float) -> None:
        self._value = value

    def __call__(self) -> float:
        return self._value

    def advance(self, seconds: float) -> None:
        self._value += seconds


async def test_partitions_exist_before_the_first_round_even_without_the_api(
    maintenance_factory, db_probe
):
    """Долг этапа 0: партиции журнала создавались ТОЛЬКО в `lifespan`
    FastAPI-приложения. Воркер, запущенный без API (штатный режим —
    это разные процессы), писал бы первое же решение в таблицу без партиции,
    получал бы `no partition of relation "decision" found for row`, и вставал
    бы весь конвейер, а не журнал.

    Месяц берётся у пробы (`db_probe.month`), а не литералом: литерал сделал
    бы тест бомбой с часовым механизмом — на исправном коде он покраснел бы
    первого числа следующего месяца, и разбираться пришлось бы не с кодом, а с
    календарём."""
    maintenance = await maintenance_factory()
    this_month = await db_probe.month(0)
    await db_probe.drop_partition(months_ago=0)
    report = await maintenance.run_due(force=True)
    assert report.partitions_ensured_for == this_month
    assert await db_probe.partition_exists(months_ago=0)
    assert await db_probe.partition_exists(months_ago=-1)


async def test_a_failed_reap_does_not_erase_the_partition_the_same_tick_created(
    maintenance_factory, db_probe, journal_write
):
    """Партиция и сторож аренды — РАЗНЫЕ транзакции, и это не стилистика.

    DDL в PostgreSQL транзакционен: `rollback()`, которым такт отвечает на
    упавший сторож аренды, откатил бы вместе с ним и создание партиции. Отчёт
    при этом продолжал бы утверждать, что партиция обеспечена, а следующий
    такт не повторил бы работу. Дальше журналирует КАЖДАЯ стадия конвейера —
    и встаёт весь конвейер, до конца месяца или до перезапуска процесса, при
    одной строке «сторож аренды не отработал» в логе.

    Сцена берёт штатный отказ сторожа аренды (взаимоблокировка двух
    одновременных уборок) и штатный же случай отсутствия партиции: воркер без
    API на базе, мигрированной в прошлом месяце."""
    await db_probe.drop_partition(months_ago=0)
    maintenance = await maintenance_factory(failing_reap=True)

    report = await maintenance.run_due(force=True)

    assert report.partitions_ensured_for == await db_probe.month(0), (
        "отчёт о партициях обязан говорить правду: по нему судят, обеспечены ли они"
    )
    assert await db_probe.partition_exists(months_ago=0), (
        "откат упавшего сторожа аренды снёс партицию, созданную этим же тактом"
    )
    assert report.requeued == 0 and report.dead == 0
    await journal_write()  # запись решения проходит — конвейер не встал


async def test_a_partition_dropped_behind_the_workers_back_is_created_again(
    maintenance_factory, db_probe
):
    """Кэш месяца не имеет права заменять собой проверку.

    Партицию сносит не только календарь: ручная уборка, восстановление из
    дампа, чужой скрипт. Такт, помнящий «в этом месяце уже сделано», не
    пересоздал бы её до первого числа следующего месяца — а до тех пор весь
    конвейер стоял бы на первой же записи в журнал."""
    maintenance = await maintenance_factory()
    await maintenance.run_due(force=True)

    await db_probe.drop_partition(months_ago=0)
    report = await maintenance.run_due(force=True)

    assert report.partitions_ensured_for == await db_probe.month(0)
    assert await db_probe.partition_exists(months_ago=0)


async def test_a_tick_whose_own_commit_fails_does_not_kill_the_worker(
    maintenance_factory, expired_tasks
):
    """Докстринг `run_due` обещает, что исключение ЛЮБОГО из четырёх дел
    логируется и воркера не роняет. Коммит — часть дела, а не то, что
    случается после него: обрыв соединения между обновлением сторожа аренды и
    фиксацией этой работы обязан стоить одного такта обслуживания, а не
    процесса, который в этот момент обрабатывает пачку задач."""
    maintenance = await maintenance_factory(failing_commit=True)

    report = await maintenance.run_due(force=True)

    assert report.requeued == 0, "такт отчитался о работе, которая не зафиксирована"
    assert report.dead == 0
    assert report.partitions_ensured_for is None


async def test_a_partition_is_created_when_the_month_turns_under_a_running_worker(
    maintenance_factory, db_probe
):
    """Вызов при старте покрывает время только до первого числа месяца,
    следующего за созданными: процесс, доживший без перезапуска до этой
    границы, упрётся в неё так же, как если бы вызова не было вовсе
    (докстринг `ensure_decision_partitions_for_current_and_next_month`).
    Здесь месяц «переводится» подменённым источником текущего месяца, а не
    ожиданием календаря."""
    maintenance = await maintenance_factory(month_source=[date(2026, 8, 1), date(2026, 9, 1)])
    await maintenance.run_due(force=True)
    report = await maintenance.run_due(force=True)
    assert report.partitions_ensured_for == date(2026, 9, 1)
    assert await db_probe.partition_exists(date(2026, 10, 1))


async def test_reap_is_throttled_between_rounds_on_the_worker_side(maintenance_factory):
    """Дросселирование — у воркера, а не в SQL: шестнадцать воркеров, зовущих
    `reap_expired` каждым кругом, дают шестнадцать полных проходов по индексу
    `lease_until` в секунду при полностью простаивающей очереди. Проверяется
    именно ОТСУТСТВИЕ вызова, а не его дешевизна."""
    clock = _FakeMonotonic(0.0)
    maintenance = await maintenance_factory(monotonic=clock, counting_queue=True)
    await maintenance.run_due(force=True)
    await maintenance.run_due()
    assert maintenance.queue.reap_calls == 1
    clock.advance(maintenance.settings.reap_interval_s + 0.1)
    await maintenance.run_due()
    assert maintenance.queue.reap_calls == 2


async def test_the_partition_deed_is_throttled_by_its_own_interval(maintenance_factory, db_probe):
    """У ПАРТИЦИЙ ЖУРНАЛА СВОЙ ДРОССЕЛЬ, а не соседский.

    Два из четырёх дросселей такта сторожа имели (`reap_interval_s` — соседняя
    сцена, `scheduler_interval_s` — `tests/worker/test_scheduler.py::
    test_the_scheduler_tick_has_its_own_throttle_and_its_own_batch_size`), а
    этот и ретенция — нет: подмена `maintenance_interval_s` на соседнюю
    настройку с другим порядком величины не роняла ничего. Цена названа прямо:
    с дросселем ретенции (3600 с) партиции журнала начали бы проверяться раз в
    час вместо раза в минуту, и первое же удаление партиции текущего месяца
    чужой уборкой стоило бы часа отказов `IntegrityError` на КАЖДОЙ записи
    журнала, то есть на каждой стадии конвейера.

    ОБЕ ПОЛОВИНЫ ПРОВЕРЯЮТСЯ, иначе сцена ловила бы только одну сторону
    подмены: до истечения интервала дело не делается вовсе, по его истечении —
    делается. Часы подменены (`_FakeMonotonic`), потому что интервал боевой:
    настоящее ожидание в минуту не влезло бы в потолок времени на тест.
    """
    clock = _FakeMonotonic(0.0)
    maintenance = await maintenance_factory(monotonic=clock)
    settings = maintenance.settings
    assert settings.maintenance_interval_s not in (
        settings.reap_interval_s,
        settings.retention_interval_s,
        settings.scheduler_interval_s,
    ), "дроссели совпали значениями — подмена соседним стала бы неразличимой"
    await maintenance.run_due(force=True)

    # Работа для следующего такта есть: партицию текущего месяца снесли (так её
    # сносит ручная уборка, восстановление из дампа, чужой скрипт).
    await db_probe.drop_partition(months_ago=0)
    assert (await maintenance.run_due()).partitions_ensured_for is None
    clock.advance(settings.maintenance_interval_s - 0.001)
    assert (await maintenance.run_due()).partitions_ensured_for is None, (
        "дело сделано раньше своего интервала: дроссель взят у соседа с меньшим периодом"
    )

    clock.advance(0.001)
    assert (await maintenance.run_due()).partitions_ensured_for == await db_probe.month(0), (
        "дело не сделано по истечении своего интервала: дроссель взят у соседа с большим периодом"
    )
    assert await db_probe.partition_exists(months_ago=0)


async def test_the_retention_deed_is_throttled_by_its_own_interval(maintenance_factory, db_probe):
    """Вторая половина той же пары: у ретенции журнала тоже СВОЙ дроссель.

    Ретенция — единственное дело такта, которое УДАЛЯЕТ данные, и час между её
    заходами выбран ровно поэтому: `DETACH PARTITION` берёт на родителе `ACCESS
    EXCLUSIVE`, то есть останавливает выдачу задач всем воркерам разом. Подмена
    её дросселя на дроссель партиций (60 с) делала бы это шестьдесят раз в час
    вместо одного — и сюита этого не замечала.

    Сцена требует РАБОТЫ на каждом ожидаемом заходе, иначе «дело не делалось» и
    «делать было нечего» неотличимы: перед каждым тактом заводится своя
    просроченная партиция.
    """
    clock = _FakeMonotonic(0.0)
    maintenance = await maintenance_factory(monotonic=clock)
    settings = maintenance.settings
    assert settings.retention_interval_s not in (
        settings.reap_interval_s,
        settings.maintenance_interval_s,
        settings.scheduler_interval_s,
    ), "дроссели совпали значениями — подмена соседним стала бы неразличимой"
    await db_probe.create_partition(months_ago=19)
    assert (await maintenance.run_due(force=True)).partitions_dropped

    stale = await db_probe.create_partition(months_ago=20)
    assert (await maintenance.run_due()).partitions_dropped == ()
    clock.advance(settings.retention_interval_s - 0.001)
    assert (await maintenance.run_due()).partitions_dropped == (), (
        "партиция отцеплена раньше интервала ретенции: дроссель взят у соседа с меньшим периодом"
    )

    clock.advance(0.001)
    assert (await maintenance.run_due()).partitions_dropped == (stale,), (
        "партиция не отцеплена по истечении интервала ретенции: дроссель взят у соседа "
        "с большим периодом"
    )


async def test_two_workers_creating_the_same_partition_do_not_crash(maintenance_factory, db_probe):
    """`CREATE TABLE IF NOT EXISTS ... PARTITION OF` не атомарен относительно
    другого такого же: параллельный вызов получает `DuplicateTableError`
    вопреки `IF NOT EXISTS`. Обслуживание обязано считать это успехом — иначе
    второй воркер падает на старте ровно в тот момент, когда их запускают
    вместе (выкатка, масштабирование).

    МЕСЯЦ БЕРЁТСЯ ИЗ ЧАСОВ БД, А НЕ ИЗ КАЛЕНДАРЯ АВТОРА. Здесь стоял литерал
    `date(2026, 9, 1)` — месяц, следующий за месяцем написания сцены, — при
    том что обслуживание считает свой месяц сервером (`date_trunc('month',
    now())`). 01.10.2026 партиция с этим именем перестала бы создаваться, и
    сцена покраснела бы в коде, к которому никто не притрагивался: разбор ушёл
    бы в исправный конвейер, а причиной было бы наступление октября. Проба
    читает тот же источник, что и предмет проверки (`_DbProbe.month`), поэтому
    сцена не имеет срока годности.
    """
    month = await db_probe.month(0)
    await db_probe.drop_partition(month)
    left, right = await maintenance_factory(), await maintenance_factory()
    await asyncio.gather(left.run_due(force=True), right.run_due(force=True))
    assert await db_probe.partition_count(month) == 1


async def test_two_workers_reaping_concurrently_do_not_return_the_same_task_twice(
    maintenance_factory, db_probe, expired_tasks
):
    """Возврат задачи двумя воркерами сразу сжёг бы ей две попытки за один
    раз и приблизил бы её к `dead` вдвое быстрее заслуженного. Суммарный
    возврат обязан равняться числу протухших задач, а не их удвоению."""
    assert len(expired_tasks) > 1  # иначе равенство ниже выполняется само собой
    left, right = await maintenance_factory(), await maintenance_factory()
    reports = await asyncio.gather(left.run_due(force=True), right.run_due(force=True))
    assert sum(r.requeued for r in reports) == len(expired_tasks)


async def test_a_dead_task_is_recorded_with_its_last_known_outcome_at_stage_queue(
    maintenance_factory, db_probe, exhausted_task
):
    """Р5 плюс «Интерфейсы»: запись о смерти идёт стадией `QUEUE`, а исход
    берётся ПОСЛЕДНИЙ ИЗВЕСТНЫЙ, а не выдумывается. Стадия `FETCH` раздула бы
    вторую публикуемую величину Р9 — «попыток на страницу», она считается по
    решениям стадии загрузки, — и удвоила бы счёт в доле обобщённых исходов:
    одна и та же неудачная загрузка попала бы в оба счёта и как отказ
    загрузки, и как смерть задачи. Выдуманный `unknown_failure`
    съел бы бюджет метрики обобщённых исходов (порог 1%) на задаче, про
    которую нам как раз всё известно: пять раз подряд «источник не отвечает».

    Запись делает общая `record_task_death` задачи 4 — своей копии здесь
    нет, иначе две записи о смерти разъедутся молча."""
    maintenance = await maintenance_factory()
    report = await maintenance.run_due(force=True)
    assert report.dead == 1
    decision = await db_probe.single_decision_for(exhausted_task.url_normalized)
    assert decision.stage == "queue"
    assert decision.outcome == "source_unreachable"
    assert decision.details["task_status"] == "dead"
    assert decision.reason


async def test_the_death_of_a_task_is_recorded_even_when_the_month_has_no_partition_yet(
    maintenance_factory, db_probe, exhausted_task
):
    """ПОРЯДОК ДЕЛ ТАКТА: партиции ПЕРЕД сторожем аренды. Докстринг `run_due`
    объявляет этот порядок существенным («писать их некуда, если партиции
    текущего месяца нет»), и до этой сцены обещание держали одни слова:
    перестановка блока сторожа аренды выше блока партиций оставляла сюиту
    зелёной.

    ПОЧЕМУ СЦЕНЫ НЕ БЫЛО. Обе её половины по отдельности уже стояли рядом —
    `test_a_failed_reap_does_not_erase_the_partition_the_same_tick_created`
    сносит партицию, `test_a_dead_task_is_recorded_with_its_last_known_outcome_
    at_stage_queue` заводит задачу с исчерпанными попытками, — но вместе они
    не встречались ни разу, а порядок дел значит что-то только при их
    КОНЪЮНКЦИИ. Во всей остальной сюите партиция текущего месяца есть всегда.

    ЧТО ИЗМЕРЕНО ПЕРЕСТАНОВКОЙ (сначала сторож аренды, потом партиции) — три
    следствия, и ни одно из них не видно снаружи как отказ:

    * `report.dead == 0` при задаче, которая на самом деле умерла: `record`
      делает `flush()` сразу за `add`, поэтому `IntegrityError` («no partition
      of relation "decision" found for row») поднимается ВНУТРИ `_reap`, а
      `_in_own_transaction` его перехватывает и возвращает `if_it_failed`;
    * записи о смерти в журнале НЕТ — откат снял вместе с ней и `UPDATE`,
      которым очередь уже пометила задачу мёртвой;
    * задача остаётся в `running` с истёкшей арендой.

    ПОТЕРЯ НЕ ВЕЧНАЯ, И ЭТО СКАЗАНО ЧЕСТНО: следующий такт идёт уже по
    созданной партиции и хоронит задачу как положено, то есть цена
    перестановки — один интервал сторожа аренды молчания плюс отчёт, который
    в этот такт соврал. Соврал он ровно тому, кто по нему судит: `dead` —
    величина, публикуемая обслуживанием наружу.

    Сцена — не выдумка: воркер без API на базе, мигрированной в прошлом
    месяце, запускается ровно в этом состоянии, и `force=True` на старте
    существует именно ради него.
    """
    await db_probe.drop_partition(months_ago=0)
    maintenance = await maintenance_factory()

    report = await maintenance.run_due(force=True)

    assert report.partitions_ensured_for == await db_probe.month(0)
    assert report.dead == 1, (
        "сторож аренды отработал РАНЬШЕ партиций: запись о смерти писать некуда, "
        "IntegrityError перехвачен `_in_own_transaction`, и отчёт назвал ноль там, "
        "где задача умерла"
    )
    decision = await db_probe.single_decision_for(exhausted_task.url_normalized)
    assert decision.stage == "queue"
    assert decision.details["task_status"] == "dead"
    assert await db_probe.count_tasks(status=TaskStatus.DEAD) == 1
    assert await db_probe.count_tasks(status=TaskStatus.RUNNING) == 0


async def test_a_task_that_died_without_ever_reporting_an_outcome_is_the_generic_one(
    maintenance_factory, db_probe, silently_expired_task
):
    """Единственный честный `unknown_failure`: `DeadTask.last_outcome is
    None` — задача умерла по истечении аренды, ни разу не сообщив, что с ней
    случилось. Такая запись действительно поднимает долю обобщённых исходов,
    и это правильно: зависший обработчик — ровно тот случай, ради которого
    метрика заведена."""
    maintenance = await maintenance_factory()
    report = await maintenance.run_due(force=True)
    assert report.dead == 1
    decision = await db_probe.single_decision_for(silently_expired_task.url_normalized)
    assert decision.stage == "queue"
    assert decision.outcome == "unknown_failure"


async def test_partitions_older_than_the_retention_horizon_are_detached_and_dropped(
    maintenance_factory, db_probe
):
    """Решение Р2 этапа 0: срок хранения 18 месяцев, удаление отцеплением
    партиции, а не `DELETE`. Создание партиций без удаления есть рост базы без
    предела, а журнал ведётся по УВИДЕННЫМ адресам — это самая быстрорастущая
    таблица системы."""
    stale = await db_probe.create_partition(months_ago=19)  # возвращает имя партиции
    await db_probe.create_partition(months_ago=17)
    report = await (await maintenance_factory()).run_due(force=True)
    assert report.partitions_dropped == (stale,)
    assert not await db_probe.partition_exists(months_ago=19)
    assert await db_probe.partition_exists(months_ago=17)


async def test_retention_never_drops_the_partition_that_is_being_written(
    maintenance_factory, db_probe, journal_write
):
    """Отцепить партицию текущего месяца значило бы обрушить запись каждого
    решения конвейера — то есть остановить обработку целиком, а не потерять
    журнал. Горизонт считается от часов БД, и текущий месяц в него не
    попадает ни при каком значении настройки."""
    maintenance = await maintenance_factory(retention_months=0)
    await maintenance.run_due(force=True)
    await journal_write()  # запись за текущий месяц по-прежнему проходит
    assert await db_probe.partition_exists(months_ago=0)


async def test_retention_never_drops_the_current_partition_at_a_negative_horizon(
    maintenance_factory, db_probe, journal_write
):
    """Пол текущего месяца проверяется ОТРИЦАТЕЛЬНЫМ сроком хранения, а не
    нулевым: при нуле горизонт до текущего месяца не достаёт вовсе, и сцена с
    нулём проверяет не пол, а арифметику. Замер на коде без пола: при
    `months = −1` отцепляется партиция ТЕКУЩЕГО месяца, то есть та, в которую
    прямо сейчас пишет каждая стадия конвейера.

    Значение приходит мимо валидации настроек (`model_copy`) намеренно:
    настройка такое число не пропустит (см. соседний тест), но пол в SQL —
    вторая, независимая линия обороны, и держать он обязан в том числе то, чего
    первая не пропустила бы."""
    maintenance = await maintenance_factory(retention_months=-1)

    report = await maintenance.run_due(force=True)

    current = f"decision_{(await db_probe.month(0)):%Y_%m}"
    assert current not in report.partitions_dropped
    assert await db_probe.partition_exists(months_ago=0)
    await journal_write()  # запись за текущий месяц по-прежнему проходит


async def test_a_negative_retention_horizon_is_refused_by_the_settings():
    """Дорога к отрицательному сроку хранения закрыта на входе:
    `ORION_DECISION_RETENTION_MONTHS=-1` достижим из окружения, а значит,
    достижим и по ошибке. Видимый отказ на старте — правило приёмки этапа;
    молча удалять данные тем больше, чем меньше число, нельзя."""
    with pytest.raises(ValidationError):
        Settings(decision_retention_months=-1)


async def test_two_workers_dropping_the_same_partition_do_not_crash(maintenance_factory, db_probe):
    """Та же гонка, что и при создании, только с другой стороны: проигравший
    получает `UndefinedTable` на уже отцепленной партиции. Обслуживание не
    имеет права ронять воркера — оно обслуживание, а не обработка."""
    await db_probe.create_partition(months_ago=19)
    left, right = await maintenance_factory(), await maintenance_factory()
    reports = await asyncio.gather(left.run_due(force=True), right.run_due(force=True))
    assert sum(len(r.partitions_dropped) for r in reports) == 1


async def test_a_failed_deed_is_retried_next_round_not_after_the_full_interval(
    maintenance_factory,
):
    """ДРОССЕЛЬ ДВИГАЕТ СДЕЛАННАЯ РАБОТА, А НЕ ПОПЫТКА.

    Отметка ставилась ДО вызова дела и при отказе не откатывалась: дело,
    которое не отработало, повторялось не следующим кругом, а через полный свой
    интервал — 60 с у партиций журнала, 30 с у сторожа аренды и планировщика,
    час у ретенции. Цена не гипотетическая: партиции текущего месяца нет, такт
    падает переходящей ошибкой (обрыв соединения, взаимоблокировка двух
    уборок) — и следующие ~60 секунд КАЖДАЯ запись в журнал падает
    `IntegrityError`, а журналирует каждая стадия конвейера.

    Отказ здесь — обрыв НА КОММИТЕ, а не выдуманное исключение внутри дела:
    так дело успевает отработать целиком и всё равно не становится фактом, то
    есть проверяется ровно граница «работа сделана» / «работа зафиксирована»,
    которую обслуживание объявляет своим докстрингом.

    Часы не двигаются между кругами вовсе — в этом всё утверждение: интервал
    сторожа аренды (боевые 30 с) не истёк ни на миллисекунду, и до починки
    второго вызова не было бы. Обратная половина (после УСПЕХА дроссель
    держит) стоит рядом —
    `test_reap_is_throttled_between_rounds_on_the_worker_side`, и без неё эта
    сцена зеленела бы от снятого дросселя.
    """
    clock = _FakeMonotonic(0.0)
    maintenance = await maintenance_factory(
        monotonic=clock, counting_queue=True, failing_commit=True
    )
    report = await maintenance.run_due(force=True)
    assert (report.requeued, report.dead) == (0, 0), "упавшее дело попало в отчёт как сделанное"
    assert maintenance.queue.reap_calls == 1

    report = await maintenance.run_due()
    assert maintenance.queue.reap_calls == 2, (
        "упавшее дело не повторилось следующим кругом: отметка дросселя ушла вперёд за работу, "
        f"которой не было (интервал сторожа аренды — {maintenance.settings.reap_interval_s} с)"
    )
