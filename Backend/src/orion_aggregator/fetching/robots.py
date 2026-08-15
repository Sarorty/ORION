"""Ворота вежливости: `robots.txt`, `Crawl-delay` и подписанное переопределение.

`robots.txt` у предшественника не читался ВООБЩЕ — ноль совпадений по коду, — и
цена измерена: пятнадцать доменов отвечали отказом в каждом из 127 циклов
обхода. Запрет узнавался постфактум, из ответа, а не до запроса; здесь он
узнаётся до.

КОД ОТВЕТА РЕШАЕТ НАПРАВЛЕНИЕ ВЕРДИКТА — по таблице, а не по общему смыслу:

| Ответ на `/robots.txt`      | `allowed` | `source`      | `unavailable_kind` |
|-----------------------------|-----------|---------------|--------------------|
| 2xx с разобранным телом     | по правилам | `robots`    | —                  |
| 400–499, включая 401 и 403  | `True`    | `unavailable` | `absent_4xx`       |
| 2xx, тело не разбирается    | `True`    | `unavailable` | `unparsable_body`  |
| 5xx                         | `False`   | `unavailable` | `undefined_5xx`    |
| сетевая ошибка, таймаут, TLS| `False`   | `unavailable` | `unreachable`      |

`unavailable` больше НЕ означает «разрешено»: направление решения несёт
`allowed`, а причину — `unavailable_kind`. Слить 4xx и 5xx в одно значение
нельзя: 4xx — «файла нет, ограничений нет» (RFC 9309 §2.3.1.3), 5xx — «правил мы
не знаем, значит полный запрет» (§2.3.1.4).

401 И 403 РАЗРЕШАЮТ, И ЗДЕСЬ МЫ РАСХОДИМСЯ НЕ С RFC, А СО СТАНДАРТНОЙ
БИБЛИОТЕКОЙ. `RobotFileParser.read()` в CPython 3.13 ставит на 401/403
`disallow_all = True` с комментарием «most likely this applies to the entire
site» — конвенция старого черновика, которую RFC 9309 §2.3.1.3 не поддерживает.
Причина следовать RFC содержательная: 403 на `/robots.txt` — это, как правило,
защита от роботов, не пустившая нас к файлу, и записать это как «robots
запретил» значит приписать источнику запрет, которого он не объявлял, спрятав
настоящую причину под чужим именем. Расхождение бесплатно: `read()` мы не
вызываем никогда (она к тому же ходит в сеть синхронным `urlopen` и заблокировала
бы цикл событий), флаги `allow_all`/`disallow_all` ставит только она, значит вся
политика по кодам ответа — наша и вся здесь. Используются только `parse`,
`can_fetch`, `crawl_delay`, `site_maps` — чистые операции в памяти; сторож —
`tests/fetching/test_robots.py::test_the_blocking_read_of_robotfileparser_is_never_called`.

ЧТО УМЕЕТ И ЧЕГО НЕ УМЕЕТ `urllib.robotparser` НАШЕЙ ВЕРСИИ (проверено прогоном
на Python 3.13, а не по памяти):

* `Disallow: /*.pdf$` и `Disallow: /blog/*/private` отрабатывают ВЕРНО — у
  `RuleLine` есть `matcher`. Распространённое «этот парсер не умеет подстановок»
  верно для Python 3.9 и к нам не относится; поведение версиезависимо, поэтому
  закреплено тестом, который громко упадёт на старом интерпретаторе, — на этом
  стоит решение «новых зависимостей не вводим»;
* `Crawl-delay: 1.5` теряется молча: гейт `line[1].strip().isdecimal()`
  пропускает только целые. Это ЕДИНСТВЕННЫЙ реальный пробел, и он закрыт здесь
  своим разбором (`_declared_crawl_delays`) с округлением ВВЕРХ — ошибка
  округления уходит в сторону большей вежливости. У этого же гейта есть вторая,
  менее приятная сторона: он отбивает и `nan`, и `inf`, и `-60`, поэтому в наш
  разбор попадает ровно то, чего больше никто не фильтрует, — отсюда
  `_delay_seconds`. Слишком большое значение приходит, наоборот, ОБОИМИ путями
  (целое `999999999` гейт пропускает), и потолок стоит на их слиянии, в
  `_crawl_delay_ms`;
* `Request-rate` не понимается; директива редкая, и её отсутствие не меняет
  направления ошибки — мы остаёмся на `Crawl-delay` или на умолчании.

ДВА КЭША, И ОНИ ПРО РАЗНОЕ. Общий (таблица `robots_txt`, ключ — хост) снимает
повторный ПОХОД В СЕТЬ и общий у всех воркеров; локальный (`PARSER_CACHE`,
ключ — `content_sha256`) снимает повторный РАЗБОР и живёт в памяти процесса. Это
кэш чистой функции от содержимого: он не бывает «протухшим» относительно БД —
либо содержимое то же, либо ключ другой.

ЗАПРОС `/robots.txt` НЕ ПРОХОДИТ ЧЕРЕЗ `host_gate`: иначе ворота хоста ждали бы
вердикта, а вердикт — ворот. Частота держится ДРУГИМ механизмом — сроком жизни
кэша: один запрос на хост за `robots_ttl_s`. Этот инвариант не бесплатен и один
раз уже не держался: пока запись кэша лежала в транзакции задачи, она
откатывалась вместе с упавшей задачей, и умирающая задача ходила за
`/robots.txt` на каждой из пяти попыток (померено на продовых сессиях: пачка из
пяти источников с одним отравленным дала `{p1: 1, p2: 5, p3: 1, p4: 1, p5: 1}`).
Отсюда собственная транзакция у записи кэша — см. докстринг `RobotsGate`.

ЗАПРОС `/robots.txt` НЕ ПРОХОДИТ И ЧЕРЕЗ `Downloader`, и это не
экономия: `Downloader` объявил бы смену хоста `REDIRECT_OFFSITE` (верно для
страницы и неверно для `robots.txt` — RFC 9309 §2.3.1.2 требует следовать не
менее чем пяти редиректам, в том числе на другой authority), прогнал бы тело
через `classify_body` (приёмка материала, а `robots.txt` — не материал) и
положил бы принятое в хранилище копий (конфигурации чужого сайта там делать
нечего). Предел цепочки — клиентский `max_redirects=20`, что больше требуемых
пяти; более длинная цепочка даёт `TooManyRedirects` и вердикт `unreachable`.
Из загрузчика берётся ровно одно — ЧТЕНИЕ ТЕЛА ПОД ПОТОЛОК
(`read_body_with_cap`) вместе с объявлением `Accept-Encoding`: потолок у ворот
свой (512 КиБ против 10 МиБ), а вот способ не дать сжатому ответу занять
память сверх потолка обязан быть один — второй его копией и была дыра, которую
эта функция закрыла.

ГОНКА ЗА ОБНОВЛЕНИЕМ НЕ ЛЕЧИТСЯ БЛОКИРОВКОЙ, И ЭТО РЕШЕНИЕ. Два воркера,
одновременно увидевшие протухший кэш, сходят за файлом оба. Цена болезни — один
лишний запрос на хост в сутки; цена лекарства — advisory-lock на сетевую
операцию с таймаутом. Запись — `INSERT … ON CONFLICT (host) DO UPDATE`,
побеждает последний, содержимое у обоих одно.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import math
import re
from collections import OrderedDict
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Literal
from urllib.robotparser import RobotFileParser

import httpx
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import Settings
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.fetching.downloader import ACCEPT_ENCODING, read_body_with_cap
from orion_aggregator.models.robots_txt import RobotsTxt
from orion_aggregator.models.source import Source

VerdictSource = Literal["robots", "unavailable", "override"]
"""На каком основании принят вердикт. Три значения и ровно три: правила самого
файла, его недоступность (с видом в `unavailable_kind`) и подпись куратора."""

UnavailableKind = Literal["absent_4xx", "unparsable_body", "undefined_5xx", "unreachable"]

_ALLOWING_KINDS: frozenset[str] = frozenset({"absent_4xx", "unparsable_body"})
"""Виды недоступности, при которых ходить МОЖНО: файла нет либо в нём нет ни
одной директивы — правил нет, ограничений нет. Остальные два запрещают."""

_UNDEFINED_KINDS: frozenset[str] = frozenset({"undefined_5xx", "unreachable"})
"""Виды недоступности, при которых хост считается НЕОПРЕДЕЛЁННЫМ: именно с них
начинается отсчёт `undefined_since`, и именно они снимаются либо ответом сервера,
либо подписью куратора — но никогда таймером (см. `expires_at`)."""

_DIRECTIVE = re.compile(
    r"^(user-agent|disallow|allow|crawl-delay|request-rate|sitemap|host)\s*:", re.IGNORECASE
)
"""Признак того, что перед нами вообще `robots.txt`, а не что-то другое, отданное
на его месте. Проверяется НАЛИЧИЕ хоть одной директивы, а не корректность всех:
RFC говорит о *parseable rules*, а не о файле целиком — строка, которую разобрать
не удалось, пропускается, остальные правила соблюдаются. Мусор ВМЕСТО файла (ни
одной директивы) — это `unparsable_body`, то есть правил нет и ограничений нет."""

PARSER_CACHE: OrderedDict[str, _ParsedRobots] = OrderedDict()
PARSER_CACHE_MAX = 256
"""Локальный кэш разбора и его потолок.

Имена БЕЗ подчёркивания намеренно: МЕХАНИЗМ вытеснения — поведение, а не
обещание, и проверяется он прогоном напрямую (`tests/fetching/test_robots.py`,
`test_the_parse_cache_evicts_the_oldest_and_keeps_the_recently_used`), а не через
сеть и базу. Нужен он не «на всякий случай»: ключ — содержимое ЧУЖОГО файла, то
есть множество ключей задаёт внешний мир, а не мы. Вытесняется самый давний,
использование обновляет давность.

САМО ЧИСЛО 256 НЕ СТОРОЖИТСЯ НИЧЕМ, и это сказано здесь, чтобы не читалось
наоборот. Сторож выше держит вытеснение и порядок давности, а не величину:
десятикратное увеличение потолка оставляет сюиту зелёной целиком (проверено
прогоном: `256` → `2560`, **1142 passed**, как и без мутации). Закрепить
величину литералом в тесте было бы хуже молчания — она ниоткуда не выведена, и
тест выдал бы оценку за замер.

Что о величине ИЗВЕСТНО ЗАМЕРОМ: на приёмочном прогоне этапа 1 (60 источников,
58 хостов) кэш держал **57 различных тел** `robots.txt` — потолок не был близок
ни разу, то есть на сегодняшнем горизонте он не работает вовсе и работать не
должен. Число, выведенное из замера, появится тогда, когда появится горизонт, на
котором вытеснение случается: целевая тысяча источников (раздел 8 плана
построения) — первый такой."""


@dataclass(frozen=True, slots=True)
class RobotsVerdict:
    """Снимок ОДНОГО решения ворот — целиком, включая обоснование.

    Шесть полей, а не два, ровно затем, чтобы вызывающему не приходилось идти за
    половиной обоснования в кэш вторым запросом: между двумя чтениями другой
    воркер успевает переписать строку повторным замером того же хоста, и в журнал
    попал бы вид недоступности от чужого решения.
    """

    allowed: bool
    crawl_delay_ms: int | None
    sitemaps: tuple[str, ...]
    source: VerdictSource
    unavailable_kind: UnavailableKind | None
    undefined_since: dt.datetime | None
    """С какого момента хост НЕПРЕРЫВНО недоступен. Едет в `details` каждого
    отказа: «лежит двенадцатый день» должно быть видно в журнале без раскопок —
    иначе разговор с куратором опирается на ощущение, а не на факт."""


def override_is_signed(source: Source) -> bool:
    """Действует ли переопределение куратора: только при названных причине И
    имени.

    Анонимное переопределение (`robots_override = true` при пустых подписях) НЕ
    действует — решение принимается по `robots.txt`, а факт отклонённого
    переопределения пишется в `details` решения. Исключение здесь было бы хуже:
    оно ушло бы в `UNKNOWN_FAILURE` и потратило бы бюджет метрики обобщённых
    исходов на состояние, которое мы прекрасно называем.

    Функция МОДУЛЯ, а не приватный метод ворот: то же самое условие читает
    конвейер, когда пишет в `details` отказ от переопределения, и вторая копия
    условия разошлась бы с первой молча.
    """
    return bool(
        source.robots_override
        and (source.robots_override_reason or "").strip()
        and (source.robots_override_by or "").strip()
    )


@dataclass(frozen=True, slots=True)
class _ParsedRobots:
    """Разобранный файл: сам парсер плюс то, чего он не отдаёт."""

    parser: RobotFileParser
    has_directives: bool
    sitemaps: tuple[str, ...]
    declared_delays: dict[str, float]
    """`Crawl-delay` ПО ГРУППАМ, вычитанный нами, — включая дробные, которые
    стандартная библиотека молча теряет. Ключ — токен агента в нижнем регистре
    (`*` для группы по умолчанию)."""


@dataclass(frozen=True, slots=True)
class _Cached:
    """Строка кэша в том виде, в каком её читает вердикт, — одна и та же и при
    попадании в кэш, и сразу после записи."""

    content: str | None
    content_sha256: str | None
    crawl_delay_ms: int | None
    sitemaps: tuple[str, ...]
    unavailable_kind: UnavailableKind | None
    undefined_since: dt.datetime | None


@dataclass(frozen=True, slots=True)
class _Reading:
    """Что дал ОДИН поход за `/robots.txt`."""

    status_code: int | None
    final_url: str | None
    content: str | None
    content_sha256: str | None
    truncated: bool
    unavailable_kind: UnavailableKind | None
    unavailable_reason: str | None


_CACHE_COLUMNS = (
    RobotsTxt.content,
    RobotsTxt.content_sha256,
    RobotsTxt.crawl_delay_ms,
    RobotsTxt.sitemaps,
    RobotsTxt.unavailable_kind,
    RobotsTxt.undefined_since,
)

# Объявленная задержка едет в СВОЮ колонку, а действующий интервал
# ПЕРЕСЧИТЫВАЕТСЯ от неё и от умолчания — не `GREATEST` от прежнего значения:
# то сделало бы из интервала храповик (разбор — в `models/host_gate.py`).
#
# УЖЕ ВЫДАННОЕ ОБЕЩАНИЕ ПОДТЯГИВАЕТСЯ ЗА ПОДНЯТЫМ ИНТЕРВАЛОМ, и это правка, а не
# исходное поведение. Порядок круга — claim -> robots -> запрос, и `gate_upsert`
# очереди в момент claim'а чеканит хосту, которого ещё нет в таблице,
# `next_allowed_at = сейчас + default_host_interval_ms` (2000 мс). Через
# мгновение здесь выясняется, что хост попросил 35 секунд, — и раньше
# поднимался только `min_interval_ms`, а обещание оставалось двухсекундным:
# СЛЕДУЮЩИЙ запрос к хосту, попросившему 35 секунд, уходил через 2. По одному
# такому на каждый хост с объявленной задержкой — то есть ровно та вежливость,
# ради которой `robots.txt` и читается, не соблюдалась именно там, где о ней
# попросили вслух.
#
# ПЕРЕСЧЁТ, А НЕ «СЕЙЧАС ПЛЮС ИНТЕРВАЛ»: `next_allowed_at - min_interval_ms` —
# это момент, в который хосту в последний раз разрешили запрос (обе стороны,
# которые пишут эту колонку, ставят её как «база + интервал»), и новое обещание
# отсчитывается от той же базы. «Сейчас + новый интервал» отодвинуло бы срок
# ещё и на время похода за `/robots.txt`, то есть наказывало бы хост за наш
# круг.
#
# ХРАПОВИК Р7 ЦЕЛ: внешний `GREATEST` не даёт сроку уехать НАЗАД ни при каком
# значении. Убранный сайтом `Crawl-delay` возвращает `min_interval_ms` к
# умолчанию (см. выше), но уже выданное обещание не укорачивает — сбрасывать
# чужое обещание не ходить раньше срока мы не вправе, и это то же основание, по
# которому здесь никогда не выставляется «сейчас». На ВСТАВКЕ срок остаётся
# `clock_timestamp()`: строки не было, значит и обещания не было.
_GATE_SQL = sa.text(
    """
    INSERT INTO host_gate (host, next_allowed_at, min_interval_ms,
                           robots_crawl_delay_ms, updated_at)
    VALUES (:host, clock_timestamp(),
            GREATEST(CAST(:default_ms AS int), COALESCE(CAST(:delay_ms AS int), 0)),
            CAST(:delay_ms AS int), clock_timestamp())
    ON CONFLICT (host) DO UPDATE
    SET min_interval_ms = GREATEST(CAST(:default_ms AS int),
                                   COALESCE(CAST(:delay_ms AS int), 0)),
        next_allowed_at = GREATEST(
            host_gate.next_allowed_at,
            host_gate.next_allowed_at
                - (host_gate.min_interval_ms * interval '1 millisecond')
                + (GREATEST(CAST(:default_ms AS int), COALESCE(CAST(:delay_ms AS int), 0))
                   * interval '1 millisecond')),
        robots_crawl_delay_ms = CAST(:delay_ms AS int),
        updated_at = clock_timestamp()
    """
)


class RobotsGate:
    """Спрашивается ПЕРЕД каждым походом в чужую сеть.

    СВОЯ СЕССИЯ И СВОЯ ТРАНЗАКЦИЯ НА ЗАПИСЬ КЭША, а не сессия задачи, — и это
    исправление, а не стиль. Кэш `robots.txt` не результат работы задачи, а общее
    знание о хосте; положенный в транзакцию задачи, он откатывается вместе с ней,
    и заявленный этим модулем инвариант «один запрос на хост за срок жизни кэша»
    перестаёт держаться. Померено на продовых сессиях: пачка из пяти источников,
    у второго обработка падает исключением — `{p1: 1, p2: 5, p3: 1, p4: 1,
    p5: 1}` обращений к `/robots.txt`, то есть умирающая задача ходила к чужому
    хосту на каждой из пяти попыток. Приём тот же, что у такта обслуживания
    (задача 5): своя транзакция каждому делу, потому что откат одного не должен
    стирать работу другого.

    Клиент — тот же, что у загрузчика (`fetching.client.make_http_client`), но
    запрос уходит своим: см. докстринг модуля.
    """

    def __init__(
        self,
        session_factory: Callable[[], AbstractAsyncContextManager[AsyncSession]],
        client: httpx.AsyncClient,
        settings: Settings,
    ) -> None:
        self._session_factory = session_factory
        self._client = client
        self._settings = settings

    @property
    def _agent_token(self) -> str:
        """Токен продукта из `User-Agent` — часть до `/`.

        `Entry.applies_to` делает `split("/")[0]` и сама, но зависимость от этого
        записана здесь, а не подразумевается: сопоставление агентов — их правило,
        и держаться оно должно на нашем значении, а не на чужой реализации.
        """
        return self._settings.user_agent.split("/")[0]

    async def verdict(self, url: str, source: Source) -> RobotsVerdict:
        """Можно ли идти по этому адресу — и на каком основании."""
        normalized = normalize_url(url)
        if normalized is None:
            # Хоста у такого адреса нет, значит нет и хоста, чьи правила мы могли
            # бы нарушить, — а сходить по нему всё равно не выйдет: `Downloader`
            # назовёт его `source_unreachable`. Запретить здесь значило бы
            # записать кривой адрес как `robots_disallowed`, то есть приписать
            # источнику запрет, которого он не объявлял, — та же подмена имени,
            # из-за которой мы не следуем конвенции `read()` на 401/403.
            return RobotsVerdict(
                allowed=True,
                crawl_delay_ms=None,
                sitemaps=(),
                source="unavailable",
                unavailable_kind=None,
                undefined_since=None,
            )
        cached = await self._cached(normalized.host)
        if cached is None:
            cached = await self._refresh(normalized.host)
        return await self._verdict_from(cached, url, source)

    async def _cached(self, host: str) -> _Cached | None:
        """Живая строка кэша — по часам БД, как везде в проекте.

        Читается СВОЕЙ короткой сессией, а не сессией задачи: чтение и запись
        кэша обязаны смотреть на одно и то же состояние, а держать сессию
        открытой через сетевой запрос (между промахом и записью) значило бы
        занимать соединение на время чужого ответа.
        """
        async with self._session_factory() as session:
            found = await session.execute(
                sa.select(*_CACHE_COLUMNS).where(
                    RobotsTxt.host == host, RobotsTxt.expires_at > sa.func.now()
                )
            )
            row = found.tuples().one_or_none()
        if row is None:
            return None
        content, sha256, crawl_delay_ms, sitemaps, kind, undefined_since = row
        return _Cached(
            content=content,
            content_sha256=sha256,
            crawl_delay_ms=crawl_delay_ms,
            sitemaps=tuple(sitemaps),
            unavailable_kind=_as_kind(kind),
            undefined_since=undefined_since,
        )

    async def _refresh(self, host: str) -> _Cached:
        """Поход за файлом, запись кэша и пересчёт интервала хоста.

        Запись и пересчёт — ОДНА транзакция, и она СВОЯ (см. докстринг класса):
        строка кэша и интервал хоста описывают один и тот же замер, а вместе с
        задачей не откатываются вовсе.
        """
        reading = await self._read(host)
        parsed = (
            await parse_cached(reading.content, reading.content_sha256)
            if reading.content is not None and reading.unavailable_kind is None
            else None
        )
        crawl_delay_ms = self._crawl_delay_ms(parsed)
        sitemaps = parsed.sitemaps if parsed is not None else ()
        async with self._session_factory() as session:
            undefined_since = await self._store(session, host, reading, crawl_delay_ms, sitemaps)
            await self._apply_interval(session, host, crawl_delay_ms)
            await session.commit()
        return _Cached(
            content=reading.content,
            content_sha256=reading.content_sha256,
            crawl_delay_ms=crawl_delay_ms,
            sitemaps=sitemaps,
            unavailable_kind=reading.unavailable_kind,
            undefined_since=undefined_since,
        )

    async def _read(self, host: str) -> _Reading:
        """Сам запрос: потоково, с потолком и обрезкой хвостовой неполной строки.

        Направление вердикта здесь не решается — решается только то, ЧТО мы
        прочитали; таблица кодов ответа применяется ниже, в `_kind_of`.

        ЧТЕНИЕ ОБЩЕЕ С ЗАГРУЗЧИКОМ (`read_body_with_cap`), А НЕ СВОЯ КОПИЯ
        ЦИКЛА, и это исправление, а не уборка: копия держала потолок только на
        несжатом теле. `Content-Encoding: gzip` на `/robots.txt` разворачивался
        `httpx` целым сетевым куском ДО сравнения с потолком — замерено на
        настоящем сокете: 65 536 Б с провода, 64,2 МиБ в памяти при потолке в
        512 КиБ, пик `tracemalloc` 193,8 МиБ. Потолок у ворот СВОЙ
        (`robots_max_bytes`), функция чтения — одна.
        """
        url = f"https://{host}/robots.txt"
        cap = self._settings.robots_max_bytes
        try:
            async with self._client.stream(
                "GET",
                url,
                headers={
                    "User-Agent": self._settings.user_agent,
                    "Accept-Encoding": ACCEPT_ENCODING,
                },
            ) as response:
                body, truncated = await read_body_with_cap(response, cap)
                status_code = response.status_code
                final_url = str(response.url)
        except (httpx.RequestError, httpx.InvalidURL) as error:
            # Сетевой отказ, таймаут, TLS и слишком длинная цепочка редиректов —
            # файла у нас нет, значит правил мы не знаем (RFC 9309 §2.3.1.4).
            return _Reading(
                status_code=None,
                final_url=None,
                content=None,
                content_sha256=None,
                truncated=False,
                unavailable_kind="unreachable",
                unavailable_reason=_error_reason(error),
            )

        kind = _kind_of(status_code)
        if kind is not None:
            return _Reading(
                status_code=status_code,
                final_url=final_url,
                content=None,
                content_sha256=None,
                truncated=False,
                unavailable_kind=kind,
                unavailable_reason=f"статус {status_code}",
            )

        raw = _cut_to_cap(bytes(body), cap) if truncated else bytes(body)
        content = _decode(raw)
        # Хэш считается по ПРОЧИТАННЫМ БАЙТАМ и один раз: он же уезжает в кэш
        # разбора ключом, и второй, посчитанный от перекодированного текста,
        # завёл бы в кэше вторую запись того же файла.
        content_sha256 = hashlib.sha256(raw).hexdigest()
        parsed = await parse_cached(content, content_sha256)
        return _Reading(
            status_code=status_code,
            final_url=final_url,
            content=content,
            content_sha256=content_sha256,
            truncated=truncated,
            unavailable_kind=None if parsed.has_directives else "unparsable_body",
            unavailable_reason=(
                None if parsed.has_directives else "в теле ответа нет ни одной директивы"
            ),
        )

    def _crawl_delay_ms(self, parsed: _ParsedRobots | None) -> int | None:
        """`Crawl-delay` в миллисекундах: сперва стандартная библиотека, потом
        наш разбор дробного значения.

        Порядок именно такой, а не наоборот: групповую принадлежность агента
        считает `_find_entry`, и подменять её своей означало бы завести вторую
        трактовку правил. Наш разбор закрывает ровно тот случай, который она
        теряет молча, — дробное значение (`isdecimal()` пропускает только целые).

        ПОТОЛОК СТОИТ ЗДЕСЬ, А НЕ В `_declared_crawl_delays`, И ЭТО ЗАМЕР, А НЕ
        ВКУС. Слишком большое значение приходит ОБОИМИ путями: `Crawl-delay:
        999999999` и `Crawl-delay: 99999999999999999999` — целые, гейт
        `isdecimal()` их пропускает, и стандартная библиотека отдаёт их
        нетронутыми (проверено прогоном: `crawl_delay()` вернула
        99999999999999999999). Фильтр, поставленный только в нашем разборе,
        закрыл бы дробную половину и оставил открытой целую, а в колонку
        `Integer` не влезает ни та, ни другая.

        ОБРЕЗАЕМ, А НЕ ОТБРАСЫВАЕМ, и цена названа: хост, объявивший
        бессмыслицу, остаётся вежливо-редким (не чаще раза в
        `robots_crawl_delay_max_ms`), а не возвращается к нашему умолчанию в две
        секунды. Отбрасывание было бы ошибкой в дорогую сторону — оно сделало бы
        нас МЕНЕЕ вежливыми, чем просил сайт, ровно против Р7 и против
        направления округления двумя строками ниже. Обратная сторона выбора
        тоже названа: источник с абсурдной задержкой обходится раз в неделю, и
        увидеть это можно в `host_gate.robots_crawl_delay_ms` — там лежит
        обрезанное значение, а не то, что мы придумали.
        """
        if parsed is None:
            return None
        cap_ms = self._settings.robots_crawl_delay_max_ms
        whole = parsed.parser.crawl_delay(self._agent_token)
        if whole is not None:
            return min(int(whole) * 1000, cap_ms)
        declared = _resolve_declared_delay(parsed.declared_delays, self._agent_token)
        if declared is None:
            return None
        # Округление ВВЕРХ: ошибка округления уходит в сторону большей вежливости.
        return min(math.ceil(declared * 1000), cap_ms)

    async def _store(
        self,
        session: AsyncSession,
        host: str,
        reading: _Reading,
        crawl_delay_ms: int | None,
        sitemaps: tuple[str, ...],
    ) -> dt.datetime | None:
        """Запись кэша. Возвращает `undefined_since` — тот, что оказался в
        строке: при повторном 5xx он ОСТАЁТСЯ прежним, и именно прежний обязан
        уехать в вердикт.
        """
        clock = await session.execute(sa.select(sa.func.now()))
        now: dt.datetime = clock.scalar_one()
        undefined = reading.unavailable_kind in _UNDEFINED_KINDS
        ttl = (
            self._settings.robots_unavailable_ttl_s
            if reading.unavailable_kind is not None
            else self._settings.robots_ttl_s
        )
        statement = pg_insert(RobotsTxt).values(
            host=host,
            fetched_at=now,
            expires_at=now + dt.timedelta(seconds=ttl),
            status_code=reading.status_code,
            final_url=reading.final_url,
            content=reading.content,
            content_sha256=reading.content_sha256,
            truncated=reading.truncated,
            crawl_delay_ms=crawl_delay_ms,
            sitemaps=list(sitemaps),
            unavailable_kind=reading.unavailable_kind,
            unavailable_reason=reading.unavailable_reason,
            # На ВСТАВКЕ хост недоступен впервые — отсчёт начинается сейчас.
            undefined_since=now if undefined else None,
        )
        upsert = statement.on_conflict_do_update(
            index_elements=[RobotsTxt.host],
            set_={
                "fetched_at": statement.excluded.fetched_at,
                "expires_at": statement.excluded.expires_at,
                "status_code": statement.excluded.status_code,
                "final_url": statement.excluded.final_url,
                "content": statement.excluded.content,
                "content_sha256": statement.excluded.content_sha256,
                "truncated": statement.excluded.truncated,
                "crawl_delay_ms": statement.excluded.crawl_delay_ms,
                "sitemaps": statement.excluded.sitemaps,
                "unavailable_kind": statement.excluded.unavailable_kind,
                "unavailable_reason": statement.excluded.unavailable_reason,
                # НЕ `excluded`: при повторном 5xx момент начала недоступности
                # остаётся прежним, иначе «лежит двенадцатый день» превращалось
                # бы в «лежит пятнадцать минут» на каждом замере — а это ровно то
                # основание, ради которого зовут куратора. Первый же 2xx или 4xx
                # снимает отсчёт: недоступность кончилась.
                "undefined_since": (
                    sa.func.coalesce(RobotsTxt.undefined_since, now) if undefined else sa.null()
                ),
            },
        ).returning(RobotsTxt.undefined_since)
        written = await session.execute(upsert)
        undefined_since: dt.datetime | None = written.scalar_one()
        return undefined_since

    async def _apply_interval(
        self, session: AsyncSession, host: str, crawl_delay_ms: int | None
    ) -> None:
        """Объявленная задержка — в `host_gate`, действующий интервал — оттуда же
        пересчётом. Пишется по КАЖДОМУ чтению файла, включая недоступность:
        молчащий файл не даёт права ходить чаще, но и не имеет права оставить
        хост без строки ворот вовсе.
        """
        await session.execute(
            _GATE_SQL,
            {
                "host": host,
                "default_ms": self._settings.default_host_interval_ms,
                "delay_ms": crawl_delay_ms,
            },
        )

    async def _verdict_from(self, cached: _Cached, url: str, source: Source) -> RobotsVerdict:
        """Сборка вердикта из строки кэша — ОДИН раз и целиком."""
        if cached.unavailable_kind is None and cached.content is not None:
            parsed = await parse_cached(cached.content, cached.content_sha256)
            allowed = parsed.parser.can_fetch(self._agent_token, url)
            verdict_source: VerdictSource = "robots"
        else:
            allowed = cached.unavailable_kind in _ALLOWING_KINDS
            verdict_source = "unavailable"
        if not allowed and override_is_signed(source):
            # Переопределение снимает ЗАПРЕТ и ничего больше: `Crawl-delay` и
            # карты сайта остаются теми, что объявил хост. Иначе override
            # экономил бы чтение файла и терял вместе с ним вежливость.
            allowed, verdict_source = True, "override"
        return RobotsVerdict(
            allowed=allowed,
            crawl_delay_ms=cached.crawl_delay_ms,
            sitemaps=cached.sitemaps,
            source=verdict_source,
            unavailable_kind=cached.unavailable_kind,
            undefined_since=cached.undefined_since,
        )


async def parse_cached(content: str, sha256: str | None) -> _ParsedRobots:
    """Разбор под ЛОКАЛЬНЫМ кэшем, ключ — хэш содержимого.

    ФУНКЦИЯ МОДУЛЯ, а не метод ворот: кэш общий на процесс, у него нет ни
    сессии, ни клиента, ни настроек, и вытеснение из него — свойство модуля,
    которое проверяется прогоном напрямую (`tests/fetching/test_robots.py`), а
    не через сеть и базу.

    Разбор — блокирующая операция (чужой цикл по строкам и компиляция
    регулярных выражений), поэтому уезжает в поток: цикл событий держит
    соединения с базой и соседние задачи круга.
    """
    key = sha256 if sha256 is not None else hashlib.sha256(content.encode()).hexdigest()
    hit = PARSER_CACHE.get(key)
    if hit is not None:
        PARSER_CACHE.move_to_end(key)
        return hit
    parsed = await asyncio.to_thread(_parse_robots, content)
    PARSER_CACHE[key] = parsed
    # Вытесняется самый давний: ключ задаёт содержимое ЧУЖИХ файлов, то есть
    # множество ключей определяет внешний мир, а не мы.
    while len(PARSER_CACHE) > PARSER_CACHE_MAX:
        PARSER_CACHE.popitem(last=False)
    return parsed


def _parse_robots(content: str) -> _ParsedRobots:
    """Чистая функция от содержимого — то, что уезжает в поток и в кэш."""
    parser = RobotFileParser()
    # `parse()` попутно вызывает `modified()`, без которого `can_fetch` и
    # `crawl_delay` возвращали бы заглушку по нулевому `mtime()`. Проверяется
    # тестом, а не принимается на веру.
    parser.parse(content.splitlines())
    return _ParsedRobots(
        parser=parser,
        has_directives=any(_DIRECTIVE.match(line.strip()) for line in content.splitlines()),
        sitemaps=tuple(parser.site_maps() or ()),
        declared_delays=_declared_crawl_delays(content),
    )


def _declared_crawl_delays(content: str) -> dict[str, float]:
    """`Crawl-delay` ПО ГРУППАМ, включая дробный.

    Группы читаются тем же правилом, что и в `RobotFileParser.parse`: строка
    `user-agent` после строки правила начинает НОВУЮ группу, до первой строки
    `user-agent` директивы не относятся ни к кому. Повторять здесь весь разбор
    незачем — нужны только те значения, которые стандартная библиотека роняет.

    ЗДЕСЬ ЖЕ ЕДИНСТВЕННЫЙ ФИЛЬТР ДИКИХ ЗНАЧЕНИЙ, и он не перестраховка: гейт
    `isdecimal()` стандартной библиотеки отбивает всё, кроме целых, — значит до
    голого `float()` ниже доходит ровно то, чего больше никто не проверяет
    (`nan`, `inf`, `-inf`, `-60`). Разбор `_delay_seconds` объявлен отдельной
    функцией, а не вписан сюда, чтобы условие приёма читалось одной строкой и
    не растворилось в конечном автомате групп.
    """
    delays: dict[str, float] = {}
    agents: list[str] = []
    state = 0  # 0 — начало, 1 — видели user-agent, 2 — видели правило
    for raw in content.splitlines():
        line = raw.split("#", 1)[0].strip()
        name, separator, value = line.partition(":")
        if not separator:
            continue
        name = name.strip().lower()
        value = value.strip()
        if name == "user-agent":
            if state == 2:
                agents = []
            agents.append(value.lower())
            state = 1
        elif name == "crawl-delay":
            if state != 0:
                seconds = _delay_seconds(value)
                if seconds is not None:
                    for agent in agents:
                        delays[agent] = seconds
                # Состояние меняет САМА СТРОКА, а не её значение: `Crawl-delay`
                # — правило, и следующий `User-agent` начинает новую группу
                # независимо от того, приняли мы объявленное число или нет.
                state = 2
        elif name in ("disallow", "allow", "request-rate"):
            if state != 0:
                state = 2
    return delays


def _delay_seconds(value: str) -> float | None:
    """Объявленное значение `Crawl-delay` как ЧИСЛО СЕКУНД либо `None` — «такого
    значения у нас нет».

    Принимаются только КОНЕЧНЫЕ НЕОТРИЦАТЕЛЬНЫЕ числа, и обе половины условия
    названы:

    * `nan`, `inf`, `-inf` (а `Infinity` — их же написание, которое `float()`
      понимает) числом секунд не являются вовсе. `math.ceil` от них не
      возвращает ничего — он БРОСАЕТ (`ValueError` на NaN, `OverflowError` на
      бесконечности), причём исключение уходит наружу из `verdict` ДО записи
      кэша, то есть роняет заявленный этим модулем инвариант «один запрос на
      хост за `robots_ttl_s`»: хост стучится в `/robots.txt` на каждой из пяти
      попыток каждой задачи и уходит в `dead` при полностью исправном сервере.
      Отбрасываем, а не подставляем потолок: `Crawl-delay: Infinity` в смысле
      «не ходи вовсе» — догадка о намерении, а не объявленная величина, и
      способ сказать «не ходи» у стандарта есть свой (`Disallow: /`), и он
      здесь соблюдается. Ровно так же поступает и стандартная библиотека —
      расхождения трактовок не заводим;
    * отрицательное значение не является просьбой: по Р7 объявленная задержка
      наш интервал только ПОДНИМАЕТ и ниже умолчания не опускает, то есть
      −60 секунд не может значить ничего, кроме «значения нет». Сегодня оно
      доезжает до `host_gate.robots_crawl_delay_ms` как −60000 — колонка
      «объявленная задержка» хранит отрицательную задержку.

    Ноль при этом ЗАКОНЕН и отбрасыванию не подлежит: «объявил ноль» и «не
    объявлял» — разные состояния, и различить их потом нечем (см. комментарий у
    `host_gate.robots_crawl_delay_ms`). Потолок сверху здесь НЕ применяется: он
    нужен обеим ветвям разбора, включая ту, что идёт мимо этой функции, и стоит
    поэтому в `RobotsGate._crawl_delay_ms`.
    """
    try:
        seconds = float(value)
    except ValueError:
        return None
    if not math.isfinite(seconds) or seconds < 0:
        return None
    return seconds


def _resolve_declared_delay(delays: dict[str, float], agent_token: str) -> float | None:
    """Значение для НАШЕГО агента: сперва названный поимённо, потом группа `*`.

    Правило сопоставления — то же, что у `Entry.applies_to` (подстрока в токене
    продукта, без учёта регистра): две разные трактовки одного `User-agent`
    разошлись бы в ту сторону, где мы соблюдаем не свою задержку.
    """
    token = agent_token.split("/")[0].lower()
    for agent, seconds in delays.items():
        if agent != "*" and agent in token:
            return seconds
    return delays.get("*")


def _kind_of(status_code: int) -> UnavailableKind | None:
    """Таблица кодов ответа — целиком и в одном месте.

    Всё, что не 2xx и не 4xx, идёт в `undefined_5xx`: 1xx и 3xx сюда не доходят
    (клиент следует редиректам сам), а если однажды дойдут, при сомнении решение
    смещается в сторону видимого отказа, а не приёмки. Настоящий код ответа при
    этом не теряется — он и в `status_code`, и в тексте `unavailable_reason`.
    """
    if 200 <= status_code < 300:
        return None
    if 400 <= status_code < 500:
        return "absent_4xx"
    return "undefined_5xx"


def _as_kind(value: str | None) -> UnavailableKind | None:
    """Значение колонки — обратно в тип вердикта.

    Значение вне списка невозможно (CHECK в схеме), и молча превращать его в
    «ограничений нет» нельзя: неизвестный вид недоступности обязан быть видимым
    отказом, а не разрешением по умолчанию.
    """
    if value is None:
        return None
    if value in _ALLOWING_KINDS or value in _UNDEFINED_KINDS:
        # Литеральный тип проверяется списками выше, а не `cast` вслепую.
        return value  # type: ignore[return-value]
    raise ValueError(f"неизвестный вид недоступности robots.txt: {value!r}")


def _cut_to_cap(body: bytes, cap: int) -> bytes:
    """Прочитанный префикс без последней, разрезанной потолком строки.

    `Allow: /pub`, оставшийся от `Allow: /public-data`, разрешил бы ШИРЕ
    написанного — обрезок отбрасывается целиком. Если перевода строки в префиксе
    нет вовсе, не остаётся ничего: одна строка, о которой неизвестно, где она
    кончается, правилом не является.
    """
    prefix = body[:cap]
    end = prefix.rfind(b"\n")
    return prefix[: end + 1] if end >= 0 else b""


def _decode(raw: bytes) -> str:
    """Байты в текст. Невалидная UTF-8-последовательность не отменяет остальных
    строк (RFC 9309 §2.3), поэтому `errors="replace"`, а не отказ.

    Нулевой байт заменяется тем же символом замены: PostgreSQL не принимает его в
    `TEXT` вовсе, и тело, отданное вместо `robots.txt` двоичным мусором, иначе
    роняло бы запись кэша — то есть весь обход хоста.
    """
    return raw.decode("utf-8", errors="replace").replace("\x00", "�")


def _error_reason(error: Exception) -> str:
    """Человекочитаемая причина недоступности: тип, сообщение и — если он есть —
    класс ПРИЧИНЫ. TLS-отказ приходит `ConnectError`-ом, и без причины он
    неотличим от отказа в соединении (в разведке это `ssl.SSLCertVerificationError`
    внутри `httpx.ConnectError`).
    """
    cause = f" ({type(error.__cause__).__name__})" if error.__cause__ is not None else ""
    return f"{type(error).__name__}: {error}{cause}"
