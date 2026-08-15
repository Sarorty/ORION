"""Ворота вежливости. `robots.txt` у предшественника не читался ВООБЩЕ —
ноль совпадений по коду, — и цена измерена: пятнадцать доменов отвечали
отказом в каждом из 127 циклов обхода.

Случаи ниже не выдуманы: они взяты из разведочного прогона по 72 машинным
источникам (`docs/разведка-источников.json`, разбор — в
`docs/достижимое-подмножество.md`). Восемь источников запрещены своим
`robots.txt` (у Kaspersky стоит `Disallow: */feed`), ThreatPost отсёкся
правилом 5xx (его `/robots.txt` ответил 503), `Crawl-delay` объявлен у пяти
источников со значениями 35, 30, 10, 10 и 1 секунда, а `robots.txt`
опрошенных хостов объявил 177 адресов карт сайта. Ни один тест здесь не
ходит в сеть."""

from __future__ import annotations

import ast
import hashlib
import inspect
import urllib.robotparser
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.robotparser import RobotFileParser

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

import orion_aggregator.fetching.client
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.fetching import robots
from orion_aggregator.models.host_gate import HostGate
from orion_aggregator.models.robots_txt import RobotsTxt

# `pytestmark = pytest.mark.asyncio` здесь НЕ ставится, в отличие от соседних
# файлов: режим `asyncio_mode = "auto"` (pyproject.toml) и так помечает каждую
# асинхронную функцию, а на четырёх синхронных сторожах ниже эта же метка даёт
# `PytestWarning` — то есть общий признак, поставленный ради единообразия, стоил
# бы предупреждений ровно в тех тестах, которые проверяют стандартную библиотеку
# и разобранное дерево, а не работу с базой.

_DISALLOW_SECTION = b"User-agent: *\nDisallow: /private/\nAllow: /blog/\n"


def _cache_key(content: str) -> str:
    """Ключ локального кэша разбора считается ЗДЕСЬ независимо от кода ворот:
    иначе тест сверял бы выражение с самим собой."""
    return hashlib.sha256(content.encode()).hexdigest()


async def _kind(session: AsyncSession, host: str) -> str | None:
    """Вид недоступности, записанный в кэш для этого хоста."""
    row = await session.get(RobotsTxt, host)
    assert row is not None, f"строки кэша robots.txt для {host} нет вовсе"
    return row.unavailable_kind


async def _ttl(session: AsyncSession, host: str) -> timedelta:
    row = await session.get(RobotsTxt, host)
    assert row is not None, f"строки кэша robots.txt для {host} нет вовсе"
    return row.expires_at - row.fetched_at


async def test_a_disallowed_path_is_refused_and_the_verdict_names_robots(gate, source):
    """Пятнадцать доменов предшественника отвечали 403 в каждом из 127 циклов
    именно потому, что запрет узнавался постфактум, из ответа, а не до запроса."""
    verdict = await gate.verdict("https://a.example/private/report", source)
    assert verdict.allowed is False
    assert verdict.source == "robots"


async def test_an_allowed_path_passes(gate, source):
    verdict = await gate.verdict("https://a.example/blog/one", source)
    assert (verdict.allowed, verdict.source) == (True, "robots")


async def test_the_rule_that_kept_kaspersky_out_of_the_subset_is_honoured(gate_kaspersky, source):
    """Настоящее правило настоящего источника: `Disallow: */feed` у Kaspersky.
    Восемь источников вышли из достижимого подмножества именно так — это
    решение владельца сайта, а не наша неудача."""
    verdict = await gate_kaspersky.verdict("https://securelist.com/feed/", source)
    assert (verdict.allowed, verdict.source) == (False, "robots")


async def test_wildcards_and_anchors_inside_paths_are_honoured(gate_wildcards, source):
    """Поведение версиезависимо: на Python 3.13 `RuleLine` имеет `matcher` и
    `Disallow: /*.pdf$` работает, на 3.9 то же правило не срабатывает вовсе.
    Тест обязан громко упасть, если проект поедет на старый интерпретатор, —
    на этом стоит решение «новых зависимостей не вводим»."""
    refused = await gate_wildcards.verdict("https://a.example/doc.pdf", source)
    allowed = await gate_wildcards.verdict("https://a.example/doc.pdfx", source)
    assert (refused.allowed, allowed.allowed) == (False, True)


async def test_a_missing_robots_txt_allows_but_the_verdict_says_unavailable(gate_404, source):
    """RFC 9309 §2.3.1.3: весь диапазон 4xx — «MAY access any resources»."""
    verdict = await gate_404.verdict("https://a.example/blog/one", source)
    assert (verdict.allowed, verdict.source) == (True, "unavailable")


@pytest.mark.parametrize("status", [401, 403])
async def test_a_401_or_403_on_robots_txt_allows_and_does_not_invent_a_ban(
    gate_factory, source, status
):
    """Здесь мы расходимся не с RFC, а со стандартной библиотекой:
    `RobotFileParser.read()` ставит на 401/403 `disallow_all = True` по
    конвенции старого черновика. 403 на /robots.txt — это обычно защита от
    роботов, не пустившая нас к файлу; записать это как «robots запретил»
    значит приписать источнику запрет, которого он не объявлял, и спрятать
    настоящую причину под чужим именем."""
    gate = gate_factory(robots_status=status)
    verdict = await gate.verdict("https://a.example/blog/one", source)
    assert (verdict.allowed, verdict.source) == (True, "unavailable")


def test_the_standard_library_would_have_invented_that_ban():
    """Сторож на причину предыдущего теста: пока `read()` ведёт себя так, наш
    отказ её вызывать — содержательное решение, а не вкусовщина."""
    source_text = inspect.getsource(urllib.robotparser.RobotFileParser.read)
    assert "if err.code in (401, 403)" in source_text
    assert "self.disallow_all = True" in source_text


async def test_binary_garbage_instead_of_robots_txt_allows_and_says_unavailable(
    gate_garbage, source
):
    """Мусор ВМЕСТО файла: директив не извлеклось ни одной, значит правил нет
    и ограничений нет."""
    verdict = await gate_garbage.verdict("https://a.example/blog/one", source)
    assert (verdict.allowed, verdict.source) == (True, "unavailable")


async def test_unparsable_lines_are_skipped_and_the_rest_of_the_rules_hold(gate_dirty, source):
    """RFC говорит о parseable rules, а не о файле целиком: одна кривая строка
    не отменяет соседние запреты и не открывает хост."""
    refused = await gate_dirty.verdict("https://a.example/private/x", source)
    allowed = await gate_dirty.verdict("https://a.example/blog/one", source)
    assert (refused.allowed, allowed.allowed) == (False, True)


async def test_a_server_error_disallows_the_whole_host(gate_503, source):
    """Живой случай, а не выдуманный: /robots.txt ThreatPost ответил 503, и по
    RFC 9309 §2.3.1.4 это полный запрет — «the robots.txt file is undefined and
    the crawler MUST assume complete disallow». Прежняя редакция Р7 разрешала
    здесь ходить; ошибка была в дорогую сторону — мы шли бы к источнику,
    который в этот момент не может сказать нам «нельзя»."""
    verdict = await gate_503.verdict("https://threatpost.com/feed/", source)
    assert (verdict.allowed, verdict.source) == (False, "unavailable")


@pytest.mark.parametrize("failure", ["connect_error", "timeout", "tls_error"])
async def test_an_unreachable_host_disallows_the_whole_host(gate_factory, source, failure):
    """Сетевой отказ неотличим от 5xx по смыслу: файла у нас нет, значит правил
    мы не знаем."""
    gate = gate_factory(robots_failure=failure)
    verdict = await gate.verdict("https://a.example/blog/one", source)
    assert verdict.allowed is False


async def test_the_refusal_names_which_kind_of_unavailability_it_was(
    gate_503, gate_404, session, source
):
    """`source` трёхзначен по контракту, поэтому 4xx и 5xx различает
    `unavailable_kind` — слить их в одно значение значит вернуть ту самую
    ошибку, которую Р7 исправляет."""
    undefined = await gate_503.verdict("https://a.example/x", source)
    absent = await gate_404.verdict("https://b.example/x", source)
    assert (undefined.allowed, absent.allowed) == (False, True)
    assert await _kind(session, "a.example") == "undefined_5xx"
    assert await _kind(session, "b.example") == "absent_4xx"


async def test_the_verdict_is_read_from_the_shared_cache_not_refetched(
    gate, source, robots_requests
):
    await gate.verdict("https://a.example/blog/one", source)
    await gate.verdict("https://a.example/blog/two", source)
    assert len(robots_requests) == 1


async def test_a_second_worker_reuses_the_cache_written_by_the_first(
    gate, second_worker_gate, source, robots_requests
):
    """Кэш в памяти воркера умножал бы обращения к /robots.txt на число наших
    процессов: вежливость не должна зависеть от того, сколько инстансов мы
    запустили."""
    await gate.verdict("https://a.example/blog/one", source)
    await second_worker_gate.verdict("https://a.example/blog/two", source)
    assert len(robots_requests) == 1


async def test_an_expired_cache_entry_is_refetched(gate, session, source, robots_requests):
    await gate.verdict("https://a.example/blog/one", source)
    await session.execute(text("UPDATE robots_txt SET expires_at = now() - interval '1 second'"))
    await gate.verdict("https://a.example/blog/one", source)
    assert len(robots_requests) == 2


async def test_an_unavailable_verdict_expires_sooner_than_a_readable_one(
    gate, gate_503, gate_404, session, source
):
    """Пятнадцать минут против суток — и в обе стороны. В запрещающую: один 503
    иначе закрывал бы хост на сутки. В разрешающую: 404, случившийся при выкатке
    сайта, иначе на сутки открывал бы то, что уже снова запрещено.

    Хостов три, а не два: разрешающая половина утверждения проверяется только
    третьим (404) — на двух он был бы утверждением про запрет и молчал бы ровно
    о том, что названо второй фразой докстринга."""
    settings = get_settings()
    await gate.verdict("https://a.example/blog/one", source)
    await gate_503.verdict("https://b.example/blog/one", source)
    await gate_404.verdict("https://c.example/blog/one", source)

    assert await _ttl(session, "a.example") == timedelta(seconds=settings.robots_ttl_s)
    assert await _ttl(session, "b.example") == timedelta(seconds=settings.robots_unavailable_ttl_s)
    assert await _ttl(session, "c.example") == timedelta(seconds=settings.robots_unavailable_ttl_s)
    assert await _ttl(session, "b.example") < await _ttl(session, "a.example")


async def test_an_undefined_robots_txt_is_rechecked_but_never_self_unlocks(
    gate_503, session, source, robots_requests
):
    """Истечение срока — ПОВТОРНЫЙ ЗАМЕР, а не смягчение. RFC разрешает после
    ~30 дней недоступности ходить свободно; мы этого не делаем: самовольно
    переходить от запрета к разрешению по таймеру значит разрешать себе то,
    чего никто не разрешал."""
    first = await gate_503.verdict("https://a.example/x", source)
    await session.execute(text("UPDATE robots_txt SET expires_at = now() - interval '1 second'"))
    await session.execute(
        text("UPDATE robots_txt SET undefined_since = now() - interval '40 days'")
    )
    long_lying_since = (await session.get(RobotsTxt, "a.example")).undefined_since
    second = await gate_503.verdict("https://a.example/x", source)
    assert (first.allowed, second.allowed) == (False, False)
    assert len(robots_requests) == 2
    # ВТОРАЯ половина «повторного замера»: срок недоступности этим замером не
    # обнуляется. Без этого утверждения тест зелен и тогда, когда
    # `undefined_since` переписывается на каждом замере, — а «лежит сороковой
    # день» превращалось бы в «лежит пятнадцать минут», то есть основание звать
    # куратора стиралось бы ровно тем действием, которое его подтверждает.
    assert second.undefined_since == long_lying_since


async def test_the_host_unlocks_when_the_server_starts_answering_again(
    gate_503, gate, session, source
):
    """Единственный способ снять запрет без куратора — ответ самого сервера."""
    assert (await gate_503.verdict("https://a.example/blog/one", source)).allowed is False
    await session.execute(text("UPDATE robots_txt SET expires_at = now() - interval '1 second'"))
    assert (await gate.verdict("https://a.example/blog/one", source)).allowed is True


async def test_how_long_the_host_has_been_undefined_is_recorded(gate_503, session, source):
    """Чтобы разговор с куратором опирался на факт: «лежит двенадцатый день»
    видно в журнале без раскопок."""
    await gate_503.verdict("https://a.example/x", source)
    row = await session.get(RobotsTxt, "a.example")
    assert row.undefined_since is not None


async def test_crawl_delay_raises_the_host_interval(gate_krebs_crawl_delay, session, source):
    """Настоящее значение настоящего источника: `Crawl-delay: 35` у Krebs on
    Security против нашего умолчания в 2 секунды. Из пяти источников с
    объявленной задержкой четверым интервал приходится ПОДНИМАТЬ — ветка
    основная, а не экзотическая."""
    await gate_krebs_crawl_delay.verdict("https://krebsonsecurity.com/feed/", source)
    gate_row = await session.get(HostGate, "krebsonsecurity.com")
    assert gate_row.robots_crawl_delay_ms == 35_000
    assert gate_row.min_interval_ms == 35_000


async def test_a_raised_crawl_delay_pulls_the_promise_already_issued_by_the_queue(
    gate_krebs_crawl_delay, session, source
):
    """ПОРЯДОК КРУГА — claim -> robots -> запрос, и обещание выдаётся ПЕРВЫМ.

    `gate_upsert` очереди чеканит хосту, которого ещё нет в таблице,
    `next_allowed_at = сейчас + default_host_interval_ms` (2000 мс) — читать
    `robots.txt` в тот момент ещё никто не ходил. Через мгновение выясняется,
    что хост попросил 35 секунд; раньше поднимался только `min_interval_ms`, а
    двухсекундное обещание оставалось как есть, и СЛЕДУЮЩИЙ запрос к хосту
    уходил через 2 секунды вместо 35 — по одному такому на каждый хост с
    объявленной задержкой.

    Строка ворот заводится здесь ровно в той форме, в какой её чеканит очередь
    (база плюс умолчание), а не «как-нибудь»: срок пересчитывается ОТ БАЗЫ
    (`next_allowed_at - min_interval_ms`), и сцена, поставившая произвольный
    срок, проверяла бы не ту арифметику. Равенство точное, а не «около»:
    выражение целиком интервальное, часов процесса в нём нет.
    """
    default_ms = get_settings().default_host_interval_ms
    base = datetime.now(UTC)
    session.add(
        HostGate(
            host="krebsonsecurity.com",
            next_allowed_at=base + timedelta(milliseconds=default_ms),
            min_interval_ms=default_ms,
        )
    )
    await session.flush()

    await gate_krebs_crawl_delay.verdict("https://krebsonsecurity.com/feed/", source)

    gate_row = await session.get(HostGate, "krebsonsecurity.com", populate_existing=True)
    assert gate_row.min_interval_ms == 35_000
    assert gate_row.next_allowed_at == base + timedelta(milliseconds=35_000), (
        "обещание осталось двухсекундным при объявленных 35: первый же следующий запрос "
        "уйдёт раньше, чем попросил хост, — ровно та вежливость, ради которой читается robots.txt"
    )


async def test_a_disappeared_crawl_delay_does_not_shorten_the_promise_already_issued(
    gate, session, source
):
    """ХРАПОВИК Р7 С ДРУГОЙ СТОРОНЫ: поднимать — да, укорачивать — нет.

    Подтягивание обещания за поднятой задержкой (соседняя сцена) не имеет права
    работать в обратную сторону: `min_interval_ms` возвращается к умолчанию,
    когда сайт убрал `Crawl-delay` (это не храповик, см. соседний тест про
    исчезнувшую задержку), но уже выданное обещание не ходить раньше срока при
    этом остаётся — сбрасывать его мы не вправе, и это то же основание, по
    которому ворота никогда не выставляются в «сейчас».
    """
    promised_until = datetime.now(UTC) + timedelta(seconds=35)
    session.add(HostGate(host="a.example", next_allowed_at=promised_until, min_interval_ms=35_000))
    await session.flush()

    await gate.verdict("https://a.example/blog/one", source)

    gate_row = await session.get(HostGate, "a.example", populate_existing=True)
    assert gate_row.min_interval_ms == get_settings().default_host_interval_ms
    assert gate_row.next_allowed_at == promised_until, (
        "выданное обещание укорочено вместе с интервалом: храповик Р7 сломан в ту сторону, "
        "в которую его ломать нельзя"
    )


async def test_crawl_delay_never_lowers_the_interval_below_the_default(
    gate_small_crawl_delay, session, source
):
    """`Crawl-delay: 1` (настоящее значение Bleeping Computer) при умолчании
    2000 мс не даёт права ходить чаще нас самих (Р7)."""
    await gate_small_crawl_delay.verdict("https://a.example/blog/one", source)
    gate_row = await session.get(HostGate, "a.example")
    assert gate_row.min_interval_ms == get_settings().default_host_interval_ms


async def test_a_crawl_delay_that_disappeared_returns_the_interval_to_the_default(
    gate_krebs_crawl_delay, gate, session, source
):
    """GREATEST от ПРЕДЫДУЩЕГО значения сделал бы из интервала храповик: убранный
    сайтом Crawl-delay: 35 запирал бы хост на 35 секунд навсегда."""
    await gate_krebs_crawl_delay.verdict("https://krebsonsecurity.com/feed/", source)
    await session.execute(text("UPDATE robots_txt SET expires_at = now() - interval '1 second'"))
    await gate.verdict("https://krebsonsecurity.com/feed/", source)
    gate_row = await session.get(HostGate, "krebsonsecurity.com")
    assert gate_row.robots_crawl_delay_ms is None
    assert gate_row.min_interval_ms == get_settings().default_host_interval_ms


async def test_a_fractional_crawl_delay_is_read_by_us_and_rounded_up(
    gate_fractional_delay, gate_factory, source
):
    """`Crawl-delay: 2.5` — единственный реальный пробел стандартной библиотеки;
    вычитываем сами и округляем ВВЕРХ: ошибка округления уходит в сторону
    большей вежливости.

    Второй хост здесь не дубль первого, а НАПРАВЛЕНИЕ округления. На `2.5`
    округление вверх и вниз дают одно и то же число (2500), то есть первое
    утверждение сторожит только сам факт чтения дробного значения; направление
    видно лишь на значении, которое в целые миллисекунды не укладывается."""
    verdict = await gate_fractional_delay.verdict("https://a.example/blog/one", source)
    assert verdict.crawl_delay_ms == 2500

    uneven = gate_factory(robots_body=b"User-agent: *\nCrawl-delay: 1.0005\nDisallow: /private/\n")
    rounded = await uneven.verdict("https://b.example/blog/one", source)
    assert rounded.crawl_delay_ms == 1001


def test_the_standard_library_still_drops_fractional_delays():
    """Сторож на причину, по которой у нас есть свой разбор: гейт `isdecimal()`
    пропускает только целые. Если Python однажды это починит, тест скажет, что
    наш разбор можно снять, — а не оставит его жить мёртвым грузом."""
    parser = RobotFileParser()
    parser.parse(["User-agent: *", "Crawl-delay: 2.5", "Disallow:"])
    assert parser.crawl_delay("ORION-Aggregator") is None


_DELAY_CAP_MS = get_settings().robots_crawl_delay_max_ms
"""Потолок объявленной задержки — из НАСТРОЙКИ, а не литералом: величина здесь
не проверяется (она инженерная оценка, см. `config.py`), проверяется то, что
слишком большое значение ОБРЕЗАЕТСЯ до неё, а не отбрасывается и не уезжает в
колонку целиком."""

_INT32_MAX = 2_147_483_647
"""Предел колонок `robots_txt.crawl_delay_ms` и `host_gate.robots_crawl_delay_ms`
— обычный `Integer`, то есть 2 147 483 647 мс ≈ 24,8 суток. Ради него потолок и
существует."""


@pytest.mark.parametrize(
    ("declared", "expected_ms"),
    [
        ("2.5", 2500),
        ("35", 35_000),
        ("0", 0),
        ("nan", None),
        ("inf", None),
        ("Infinity", None),
        ("-inf", None),
        ("-60", None),
        ("1e20", _DELAY_CAP_MS),
        ("999999999", _DELAY_CAP_MS),
        ("not-a-number", None),
    ],
    ids=[
        "fractional",
        "whole",
        "zero_is_declared_not_absent",
        "nan",
        "inf",
        "infinity_spelled_out",
        "negative_inf",
        "negative",
        "exponent_overflows_the_column",
        "whole_overflows_the_column",
        "not_a_number",
    ],
)
async def test_a_wild_crawl_delay_is_filtered_and_the_cache_is_still_written(
    gate_factory, session, source, robots_requests, declared, expected_ms
):
    """Чужой `Crawl-delay` — чужой ввод, и разобран он был голым `float()`.

    ЧЕМ ЭТО ЛОМАЛОСЬ (замерено до починки на боевых `Settings`): `nan` давал
    `ValueError: cannot convert float NaN to integer`, `inf` и `Infinity` —
    `OverflowError`, `-60` доезжал до колонки «объявленная задержка» как
    −60000, `1e20` — как 99999999999999991611392, `999999999` — как
    999999999000; последние два не влезают в `Integer` ни при каком раскладе.

    ПРОВЕРЯЕТСЯ НЕ «НЕ БРОСИЛОСЬ», А ИНВАРИАНТ МОДУЛЯ. Исключение уходило
    наружу из `verdict` ДО записи кэша, то есть ломало заявленное здесь «один
    запрос на хост за `robots_ttl_s`»: каждая из пяти попыток каждой задачи
    снова стучалась в `/robots.txt`, все задачи хоста уходили в `dead`, и так на
    каждом обходе — источник недоступен при полностью исправном сервере. Поэтому
    сцена смотрит на строку кэша, на строку ворот и на ЧИСЛО УШЕДШИХ ЗАПРОСОВ
    после второго вердикта, а «не бросилось» проверяется само собой.

    НАПРАВЛЕНИЕ РАЗНОЕ У ДВУХ ВИДОВ ДИЧИ, и обе половины стоят в таблице.
    Нечисловое, `nan`, обе бесконечности и отрицательное — значения НЕТ
    (`None`), интервал возвращается к нашему умолчанию: числом секунд они не
    являются, а «минус минута» не является просьбой. Слишком большое —
    ОБРЕЗАЕТСЯ потолком: отбрасывание вернуло бы нас к двум секундам, то есть
    сделало бы нас менее вежливыми, чем просил сайт (Р7 требует обратного).
    Правильные значения (`2.5`, `35`) проходят нетронутыми, а `0` остаётся
    объявленным нулём, а не превращается в «не объявлял»."""
    body = f"User-agent: *\nCrawl-delay: {declared}\nDisallow: /private/\n".encode()
    gate = gate_factory(robots_body=body)

    verdict = await gate.verdict("https://a.example/private/report", source)
    assert verdict.crawl_delay_ms == expected_ms
    # Правила файла при этом соблюдаются: выброшено значение задержки, а не файл.
    assert verdict.allowed is False
    assert verdict.unavailable_kind is None

    row = await session.get(RobotsTxt, "a.example")
    assert row is not None, "строки кэша нет: вердикт не дошёл до записи"
    assert row.crawl_delay_ms == expected_ms
    assert row.crawl_delay_ms is None or row.crawl_delay_ms <= _INT32_MAX

    gate_row = await session.get(HostGate, "a.example")
    assert gate_row.robots_crawl_delay_ms == expected_ms
    assert gate_row.min_interval_ms == max(
        get_settings().default_host_interval_ms, expected_ms or 0
    )

    await gate.verdict("https://a.example/blog/one", source)
    assert len(robots_requests) == 1, "кэш не сработал: за /robots.txt сходили второй раз"


@pytest.mark.parametrize(
    "value",
    [
        # Ноль обрезал бы ЛЮБУЮ объявленную задержку в ноль, то есть молча снял
        # бы вежливость со всех хостов разом (`config.py`, разбор у поля).
        0,
        -1,
        # Потолок, сам не влезающий в int32, отменяет единственное, ради чего он
        # заведён: `Crawl-delay: 999999999` снова доехал бы до колонки целиком.
        _INT32_MAX + 1,
    ],
    ids=["zero_cancels_every_declared_delay", "negative", "cap_does_not_fit_the_column"],
)
def test_the_crawl_delay_cap_refuses_the_values_that_cancel_it(value):
    """Оба ограничения потолка — `ge=1` и `le`, — и ни одно не украшение.

    Поле заведено недавно и сторожа не имело вовсе: его ограничения снимались
    бесследно, как и три соседних (`tests/pipeline/test_collector_selection.py::
    test_the_sitemap_settings_refuse_the_values_that_switch_the_mechanism_off`).
    Читается оно из окружения (`ORION_ROBOTS_CRAWL_DELAY_MAX_MS`), значит
    достижимо опечаткой, а оба вырожденных значения тихи: воркер стартует,
    вердикты пишутся, и разница видна только в колонке `crawl_delay_ms` —
    нулевая вежливость к каждому хосту либо `IntegrityError`/переполнение на том
    самом значении, ради которого потолок и существует.

    Сама величина потолка здесь по-прежнему не проверяется (она инженерная
    оценка, см. `_DELAY_CAP_MS`) — проверяются только границы, за которыми
    механизм перестаёт быть собой.
    """
    with pytest.raises(ValidationError):
        Settings(robots_crawl_delay_max_ms=value)


async def test_sitemap_directives_are_remembered(gate_sitemaps, source):
    """Готовый вход для сборщика карт сайта (Р7, задача 10): `robots.txt`
    опрошенных хостов объявил 177 адресов карт — это не гипотетический вход."""
    verdict = await gate_sitemaps.verdict("https://a.example/blog/one", source)
    assert verdict.sitemaps == (
        "https://a.example/sitemap-index.xml",
        "https://a.example/news-sitemap.xml",
    )


async def test_a_redirect_of_robots_txt_to_another_host_is_followed(gate_redirecting, source):
    """Для страницы смена хоста — REDIRECT_OFFSITE, для robots.txt — норма
    (RFC 9309 §2.3.1.2). Поэтому robots.txt не качается через Downloader."""
    verdict = await gate_redirecting.verdict("https://a.example/private/report", source)
    assert (verdict.allowed, verdict.source) == (False, "robots")


async def test_a_robots_txt_of_megabytes_is_read_up_to_the_cap_and_still_decides(
    gate_huge, session, source
):
    """Мегабайтный robots.txt не роняет воркера, не съедает память и не открывает
    хост целиком: разбирается прочитанный префикс."""
    verdict = await gate_huge.verdict("https://a.example/private/report", source)
    assert verdict.allowed is False
    row = await session.get(RobotsTxt, "a.example")
    assert row.truncated is True
    assert len(row.content.encode()) <= get_settings().robots_max_bytes


async def test_a_line_cut_in_half_by_the_cap_is_dropped(gate_cut_line, source):
    """`Allow: /pub`, оставшийся от `Allow: /public-data`, разрешил бы шире
    написанного — обрезок строки не участвует в разборе."""
    verdict = await gate_cut_line.verdict("https://a.example/pub", source)
    assert verdict.allowed is False


async def test_a_curator_override_allows_a_disallowed_path(gate, source_with_override):
    verdict = await gate.verdict("https://a.example/private/report", source_with_override)
    assert (verdict.allowed, verdict.source) == (True, "override")


async def test_a_curator_override_does_not_cancel_crawl_delay(
    gate_crawl_delay, session, source_with_override
):
    """Вежливость к хосту сохраняется даже при переопределении запрета (Р7)."""
    verdict = await gate_crawl_delay.verdict("https://a.example/private/x", source_with_override)
    assert verdict.allowed is True
    assert verdict.crawl_delay_ms == 5000
    gate_row = await session.get(HostGate, "a.example")
    assert gate_row.min_interval_ms == 5000


async def test_a_curator_override_lifts_even_an_undefined_robots_txt(
    gate_503, session, source_with_override
):
    """Запрет от 5xx мы не снимаем по таймеру, но подпись куратора его снимает —
    это и есть предусмотренный Р7 выход для источника, чей robots.txt лежит.
    `Crawl-delay` при этом неизвестен, и интервал остаётся умолчанием: молчащий
    файл не даёт права ходить чаще."""
    verdict = await gate_503.verdict("https://a.example/blog/one", source_with_override)
    assert (verdict.allowed, verdict.source) == (True, "override")
    assert verdict.crawl_delay_ms is None
    gate_row = await session.get(HostGate, "a.example")
    assert gate_row.min_interval_ms == get_settings().default_host_interval_ms


async def test_an_anonymous_override_does_not_apply(gate, source_with_anonymous_override):
    """Переопределение требует названной причины и имени (Р7). Без них решение
    принимается по robots.txt — при сомнении видимый отказ, а не приёмка."""
    verdict = await gate.verdict("https://a.example/private/report", source_with_anonymous_override)
    assert (verdict.allowed, verdict.source) == (False, "robots")


async def test_the_schema_refuses_an_anonymous_override(session, source):
    """Вторая, независимая линия обороны — как `reason NOT NULL` в журнале.

    Фикстура `source` запрашивается НЕ для удобства: без неё `UPDATE` идёт по
    пустой таблице, задевает ноль строк, CHECK проверять нечего — и тест
    зеленел бы при любой реализации, а падал бы при верной. Строка, которую
    UPDATE обязан задеть, проверяется отдельным утверждением, чтобы будущая
    правка фикстур не вернула ту же пустоту молча."""
    affected = await session.execute(
        text("UPDATE sources SET robots_override_reason = null WHERE id = :id"), {"id": source.id}
    )
    assert affected.rowcount == 1
    with pytest.raises(IntegrityError):
        await session.execute(
            text("UPDATE sources SET robots_override = true WHERE id = :id"), {"id": source.id}
        )
        await session.flush()


async def test_an_override_belongs_to_a_source_not_to_a_host(
    gate, source_with_override, other_source_on_the_same_host
):
    """«Действует на источник целиком» — не «на хост»: соседний источник того же
    хоста запрет по-прежнему соблюдает."""
    allowed = await gate.verdict("https://a.example/private/x", source_with_override)
    refused = await gate.verdict("https://a.example/private/x", other_source_on_the_same_host)
    assert (allowed.allowed, refused.allowed) == (True, False)


def test_the_blocking_read_of_robotfileparser_is_never_called():
    """`RobotFileParser.read()` ходит в сеть синхронным urlopen и заблокировала бы
    цикл событий. Разрешены только parse/can_fetch/crawl_delay/site_maps.

    Сравнивается разобранное дерево, а не текст: `".read()" not in source_text`
    ловил бы и законный `response.read()`, и промахивался бы мимо
    `getattr(parser, "read")()`. Заодно проверяется, что искомый вызов вообще
    существует в дереве (`parse`), — иначе тест зеленел бы на пустом файле."""
    tree = ast.parse(Path(robots.__file__).read_text(encoding="utf-8"))
    called = {
        node.func.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }
    assert "parse" in called
    assert "read" not in called
    assert "urlopen" not in called


def test_parse_marks_the_parser_as_read_so_the_verdict_is_not_a_stub():
    """`can_fetch`/`crawl_delay` возвращают заглушку, пока `mtime()` нулевой;
    `parse()` вызывает `modified()` сам — проверяется, а не принимается на веру."""
    parser = RobotFileParser()
    parser.parse(_DISALLOW_SECTION.decode().splitlines())
    assert parser.mtime() != 0
    assert parser.can_fetch("ORION-Aggregator", "https://a.example/private/x") is False


def test_certificate_verification_is_never_disabled():
    """У предшественника verify=False стоял глобально ради двух источников.
    В разведке этим отсёкся PT Swarm, и он остался вне подмножества — видимой
    проблемой, а не тихо принятым сертификатом.

    Проверяется ЗНАЧЕНИЕ аргумента в дереве, а не подстрока `verify`: иначе
    тест запретил бы упоминать проверку сертификатов даже в докстринге, где
    объясняется, почему её не отключают."""
    tree = ast.parse(Path(orion_aggregator.fetching.client.__file__).read_text(encoding="utf-8"))
    falsy_verify = [
        kw
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        for kw in node.keywords
        if kw.arg == "verify"
        and not (isinstance(kw.value, ast.Constant) and kw.value.value is True)
    ]
    assert falsy_verify == []


# ---------------------------------------------------------------------------
# Круг починки 1: вид недоступности — машиночитаемое различие, а не текст.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("scene", "expected_kind", "reason_fragment"),
    [
        ({"robots_status": 404, "robots_body": b"not found"}, "absent_4xx", "404"),
        ({"robots_status": 503, "robots_body": b"unavailable"}, "undefined_5xx", "503"),
        ({"robots_body": b"\x89PNG\r\n\x1a\n\xff\xfe\x00binary"}, "unparsable_body", "директив"),
        ({"robots_failure": "connect_error"}, "unreachable", "ConnectError"),
    ],
    ids=["absent_4xx", "undefined_5xx", "unparsable_body", "unreachable"],
)
async def test_each_kind_of_unavailability_is_named_by_its_own_name(
    gate_factory, session, source, scene, expected_kind, reason_fragment
):
    """Четыре вида недоступности — четыре РАЗНЫХ имени, и различие
    машиночитаемое: по нему отличают разрешающую недоступность от запрещающей, а
    «источник лежал» от «источник не обходился».

    Направление вердикта этих подмен не ловит: `unreachable` и `undefined_5xx`
    запрещают оба, `absent_4xx` и `unparsable_body` разрешают оба, — то есть
    внутри пары имя можно испортить, ничего не сломав в поведении. Измерено:
    подмена `unreachable` на `undefined_5xx` и `unparsable_body` на `absent_4xx`
    не роняла НИ ОДНОГО теста, как и полностью не записанная причина. Отсюда этот
    сторож — на имя и на непустую причину, а не на `allowed`.

    Причина проверяется на СОДЕРЖАНИЕ, а не на непустоту: «непустая строка»
    остаётся зелёной у любой заглушки, а имя вида без кода ответа или без класса
    исключения не отвечает на вопрос, из-за чего хост закрыт."""
    gate = gate_factory(**scene)
    verdict = await gate.verdict("https://a.example/blog/one", source)
    assert verdict.unavailable_kind == expected_kind

    row = await session.get(RobotsTxt, "a.example")
    assert row.unavailable_kind == expected_kind
    assert reason_fragment in (row.unavailable_reason or "")


async def test_the_parse_cache_evicts_the_oldest_and_keeps_the_recently_used():
    """Потолок локального кэша разбора — не обещание, а поведение.

    Ключ задаёт ВНЕШНИЙ МИР (содержимое чужих файлов), поэтому потолок здесь не
    украшение: без вытеснения словарь растёт ровно столько, сколько разных
    `robots.txt` мы встретили за жизнь процесса. Проверяются обе половины:
    лишнее вытесняется, а недавно использованное — переживает вытеснение
    (иначе «кэш» отдавал бы промах ровно на том файле, который читают чаще всех).

    Кэш чистится перед прогоном намеренно: он общий на процесс, и соседние тесты
    оставляют в нём свои записи."""
    robots.PARSER_CACHE.clear()
    limit = robots.PARSER_CACHE_MAX

    def body(number: int) -> str:
        return f"User-agent: *\nDisallow: /section-{number}/\n"

    for number in range(limit):
        await robots.parse_cached(body(number), None)
    assert len(robots.PARSER_CACHE) == limit

    # Самый давний ключ трогаем ещё раз — он обязан пережить вытеснение.
    await robots.parse_cached(body(0), None)
    for number in range(limit, limit + 5):
        await robots.parse_cached(body(number), None)

    assert len(robots.PARSER_CACHE) == limit
    assert _cache_key(body(0)) in robots.PARSER_CACHE, "недавно использованный разбор вытеснен"
    assert _cache_key(body(1)) not in robots.PARSER_CACHE, "самый давний разбор не вытеснен"
