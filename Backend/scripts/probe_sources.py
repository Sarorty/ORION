"""Разведочный прогон источников: фиксация ДОСТИЖИМОГО ПОДМНОЖЕСТВА.

Это СКРИПТ, а не тест: он ходит в чужую сеть, не проверяет кодом ни одного
утверждения и печатает числа для человека. В pytest он не входит и входить
не должен.

Зачем он нужен. Состав «достижимого подмножества источников» — приёмочное
обязательство: подмножество фиксируется ДО этапа 1 и задним числом не
пересматривается. Значит, зафиксировано оно должно быть измерением, а не
чтением реестра: строка в `sources.json` не сообщает ни того, разрешает ли
источник машинный обход, ни того, отвечает ли он вообще, ни того, есть ли в
его ленте даты. Этот скрипт делает ровно один заход к каждому машинному
источнику и записывает, что из этого вышло, — в JSON, который дальше живёт
как приложение к обязательству.

Что считается МАШИННЫМ источником (отбор, а не суждение о качестве): запись
реестра, у которой есть ключ `rss` или ключ `api`, либо `type == "sitemap"`.
Точка входа — `rss`, иначе `api`, иначе `url`. На реестре из 116 записей
таких 72 (58 записей с `rss` + 15 с `api` + 1 `sitemap` = 74 минус две
записи, у которых объявлены СРАЗУ и `rss`, и `api`: «ReversingLabs» и
«Fox-IT Blog»). Число 72, а не 74, — это не потеря источников, а отсутствие
двойного счёта: у каждого источника ровно одна точка входа.

СТОП-ЛИСТ. Из подпавших под правило к опросу идут все, кроме источников
`import_registry.SOURCE_STOPLIST` — тех, кому заказчик отказал во ввозе
навсегда. Список берётся импортом из инструмента реестра, а не копируется
сюда: снимок достижимого подмножества ложится в базу только тогда, когда
отчёт разведки описывает РОВНО те строки, которые импорт завёл (проверка 1 в
`import_reachable_subset.py`), а два разных списка отказанных разъехались бы
молча. Отсеянные не пропадают: их имена, домены, причины и даты решения лежат
в `meta.stoplisted`, а числа «сколько машинных в файле» и «сколько взято к
опросу» стоят в `meta` порознь (`machine_sources_in_file` против
`machine_sources_selected`).

Метод, по одному источнику:

1. Хост точки входа. Один раз на ПРОИСХОЖДЕНИЕ (схема+хост+порт) качается
   `/robots.txt` и разбирается штатным `urllib.robotparser` — не самописным
   разбором: правила соответствия User-Agent и путей в RFC 9309 полны
   частностей (`$`, `*`, длиннейшее совпадение, слияние групп), и своя
   реализация означала бы, что подмножество зафиксировано по НАШЕМУ
   пониманию robots.txt, а не по общепринятому.
2. Если robots.txt запрещает точку входа — запрос НЕ делается, источник
   помечается запрещённым. Это результат замера, а не ошибка и не повод
   искать обход.
3. Иначе — ОДИН GET к точке входа. Ни повторов, ни второй попытки другим
   User-Agent, ни обхода защиты от роботов: отказ — тоже результат.
4. Если ответ похож на ленту или на JSON — тело разбирается ради счётчиков
   (сколько записей, у скольких есть дата, массив это или объект).

Вежливость к чужим сайтам — не пожелание, а устройство скрипта:

* один хост обслуживает РОВНО ОДНА задача, и она идёт по своим источникам
  последовательно, поэтому двух одновременных запросов к одному хосту не
  бывает по построению, а не по совпадению настроек;
* между запросами к одному хосту — пауза не меньше `--host-delay-ms`
  (по умолчанию 2000 мс), считая от КОНЦА предыдущего запроса до начала
  следующего, а не от начала до начала: при медленном ответе строгая
  трактовка даёт больший интервал, а не меньший. Пауза распространяется и
  на пару «robots.txt → точка входа»;
* одновременно в сети не больше `--concurrency` запросов (по умолчанию 4),
  а так как хост не делает двух запросов сразу, это же число ограничивает и
  количество одновременно опрашиваемых хостов;
* тело читается потоком и обрывается на 512 КиБ;
* проверка сертификатов не отключается ни при каких условиях — провал TLS
  записывается как результат (`tls_certificate_invalid`), а не обходится.

ЧЕГО ЭТОТ СКРИПТ НЕ ДЕЛАЕТ (границы замера — их надо нести вместе с
данными, иначе отчёт прочитают как более сильное утверждение, чем он
делает):

* не меряет доступность из разных сетей. Все запросы уходят из ОДНОЙ сети с
  ОДНОГО адреса в одно время суток; источник, закрытый для этого адреса
  геоблокировкой, фильтрацией провайдера или репутацией диапазона, здесь
  неотличим от источника, закрытого для всех. Оговорка вынесена в
  `meta.vantage` — не в комментарий, а в сами данные;
* не повторяет попытку. Один отказ = одна запись; отличить разовый сбой от
  постоянного одним заходом нельзя, и скрипт этого не утверждает;
* не проверяет robots.txt хоста, НА КОТОРЫЙ увёл редирект. Проверен robots
  точки входа; редирект httpx проходит внутри того же запроса, и уход на
  чужой хост только ЗАПИСЫВАЕТСЯ (`offsite_redirect`), а на этапе 1 такой
  источник обязан получить отдельное решение;
* не судит о содержании. `feedparser` здесь считает записи, а не
  выясняет, статьи ли это; `classify_body` из `fetching/classify.py`
  намеренно не вызывается — приёмка содержимого принадлежит конвейеру, а не
  разведке, и её вердикт на ленте (а не на статье) ничего не значил бы;
* не измеряет условные запросы. Записывается только НАЛИЧИЕ `ETag` и
  `Last-Modified`; работает ли `If-None-Match`/`If-Modified-Since` на самом
  деле (отдаёт ли источник 304), покажет этап 1 — здесь это был бы второй
  запрос к тому же адресу;
* не разбирает карты сайта. Адреса `Sitemap:` из robots.txt выписываются
  как готовый вход для сборщика карт, но ни один из них не качается;
* не пишет ни в базу, ни в хранилище и вообще ничего не меняет — только
  читает реестр и создаёт файл отчёта.

Запуск (из каталога Backend — оттуда `uv run` видит проект и `.env`):

    cd Backend
    uv run python /path/to/probe_sources.py \
        --sources /path/to/реестр/sources.json \
        --out /path/to/разведка-источников.json

Пробный заход на нескольких источниках перед полным прогоном:

    uv run python /path/to/probe_sources.py --sources ... --out ... --limit 3
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import re
import socket
import ssl
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser

import feedparser
import httpx

# Стоп-лист берётся ИЗ ИНСТРУМЕНТА ИМПОРТА, а не копируется сюда списком.
# Причина числовая: `import_reachable_subset` кладёт снимок подмножества только
# при равенстве `len(probe.records) == machine_sources_selected ==
# doc.machine_sources == len(registry)` (проверка 1), то есть отчёт разведки
# обязан описывать РОВНО те строки, которые импорт завёл в базе. Два списка
# отказанных источников — в разведке свой, в импорте свой — разъедутся на
# второй же записи, и разойдутся они молча: увидит расхождение приёмочный
# прогон, уже сходив в чужую сеть. Скрипт-к-скрипту импорт здесь такой же, как
# `acceptance_run.py` → `import_reachable_subset.py`: у pytest
# `pythonpath = ["scripts"]`, у mypy `mypy_path = "src:scripts"`, а при запуске
# каталог скрипта и так первый в `sys.path`.
from import_registry import stoplist_entry_for

from orion_aggregator.collectors.feed import collect_feed
from orion_aggregator.collectors.protocol import SkipReason
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.url import normalize_url

_REQUEST_TIMEOUT_S = 20.0
"""Таймаут на запрос — фиксированное число, а не `Settings.http_timeout_s`.

`user_agent` берётся из настроек импортом (это требование: рядом с данными
должно стоять то самое имя, которым мы представлялись), а таймаут — нет, и
различие намеренное. Настройка читается из окружения и `.env`
(`ORION_HTTP_TIMEOUT_S`), то есть у двух прогонов на двух машинах она может
молча разойтись — а условия замера, которым фиксируется приёмочное
обязательство, расходиться не вправе. Число совпадает с дефолтом настройки
(20 с) и записывается в `meta.request_timeout_s`, так что оно видно рядом с
результатом, а не спрятано в коде."""

_BODY_CAP_BYTES = 4 * 1024 * 1024
"""Потолок читаемого тела. Читается потоком, обрывается по достижении
потолка; накопитель живёт до конца разбора ОДНОГО ответа и в отчёт не
попадает никогда — там только счётчики и заголовки. Поэтому расход памяти
ограничен `--concurrency` буферами и не зависит от числа источников: скрипт
на 72 источниках и на 1000 занимает одинаково.

Обрыв записывается (`truncated`), и это не косметика: у обрезанного тела
разбор ленты или JSON может не удаться, и отчёт обязан показывать, что
причина в нашем потолке, а не в источнике."""

_DEFAULT_DEADLINE_S = 900.0
_DEFAULT_HOST_DELAY_MS = 2000
_DEFAULT_CONCURRENCY = 4

_MAX_RECORDED_SITEMAPS = 50
"""Сколько адресов `Sitemap:` из robots.txt попадает в отчёт. Полное их
число пишется отдельным счётчиком (`sitemaps_total`), поэтому усечение
видно и не подделывает картину: бывают robots.txt с сотнями карт, и
единственное, что дал бы полный список, — вырожденный по размеру отчёт."""

_MAX_RECORDED_JSON_KEYS = 30
_ERROR_DETAIL_MAX_CHARS = 300

_VANTAGE_NOTE = (
    "Замер выполнен из ОДНОЙ сети с ОДНОГО адреса за один заход. "
    "Недостижимость здесь означает 'недостижим отсюда и сейчас', а не "
    "'недостижим вообще': геоблокировка, фильтрация провайдера, репутация "
    "диапазона адресов и разовый сбой в этих данных неотличимы друг от "
    "друга. Повторов не делалось намеренно."
)
"""Ограничение достоверности, которое обязано ехать вместе с данными, а не
жить в голове того, кто прогон запускал."""

_BOUNDARIES: tuple[str, ...] = (
    (
        "Один заход на источник, без повторов: разовый сбой и постоянная "
        "недоступность здесь неразличимы."
    ),
    (
        "robots.txt проверен только для точки входа; robots хоста, на который "
        "увёл редирект, не запрашивался."
    ),
    (
        "Наличие ETag/Last-Modified записано, но условный запрос "
        "(If-None-Match/If-Modified-Since) не делался: отдаёт ли источник 304, "
        "этот прогон не измерял."
    ),
    (
        "Тело читалось до 512 КиБ; у обрезанных ответов разбор ленты и JSON "
        "может не удаться — это следствие потолка, а не свойство источника "
        "(поле truncated)."
    ),
    (
        "Карты сайта не запрашивались и не разбирались: адреса Sitemap: из "
        "robots.txt выписаны как вход для этапа 1."
    ),
    "Содержание не оценивалось: считались записи ленты и элементы JSON, а не статьи.",
    (
        "Источники стоп-листа (meta.stoplisted) не опрашивались вовсе: отчёт о "
        "них не утверждает ничего — ни что они достижимы, ни что нет. Это "
        "названное решение по источнику, а не результат замера."
    ),
    (
        "Прогон одномоментный: показывает состояние источников на момент "
        "замера, а не их устойчивость во времени."
    ),
)
"""Границы замера — в самом отчёте, а не только в докстринге скрипта.
Приёмочный документ будут читать отдельно от кода, и цифра «столько-то
источников достижимо» без этого списка читается как утверждение сильнее
того, которое прогон делает."""

_ROBOTS_VERDICT_MEANINGS: dict[str, str] = {
    "allowed": "robots.txt получен и разбор разрешает нашему User-Agent точку входа",
    "disallowed": "robots.txt получен и запрещает нашему User-Agent именно эту точку входа",
    "no_robots_txt": (
        "на /robots.txt ответ 400–499 — «недоступен», ограничений нет (RFC 9309 §2.3.1.3). "
        "Сюда входят 401 и 403: стандарт не делает для них исключения, хотя "
        "urllib.robotparser.read() считает их полным запретом по конвенции старого черновика"
    ),
    "robots_unavailable": "на /robots.txt ответ 5xx — полный запрет (RFC 9309 §2.3.1.4)",
    "robots_unexpected_status": "на /robots.txt код, не покрытый RFC (например, 3xx без адреса)",
    "robots_request_failed": "запрос за /robots.txt не дошёл вовсе — см. robots.error",
}
"""Словарь вердиктов robots — рядом со `_STATUS_MEANINGS` и по той же
причине: отчёт обязан читаться сам по себе."""

_STATUS_MEANINGS: dict[str, str] = {
    "ok": "robots разрешил, запрос сделан, ответ получен (код ответа — в response.status)",
    "request_failed": "robots разрешил, запрос сделан, ответа нет (вид отказа — в error.kind)",
    "skipped_by_robots": "robots.txt запрещает точку входа для нашего User-Agent; запрос не делался",
    "skipped_robots_unavailable": (
        "сервер ответил на /robots.txt кодом 5xx или неожиданным кодом; по RFC 9309 §2.3.1.4 "
        "это полный запрет, запрос к точке входа не делался"
    ),
    "host_unreachable": (
        "хост не ответил уже на /robots.txt — DNS, TLS, отказ соединения или таймаут "
        "(вид отказа — в error.kind); к точке входа не ходили, она недостижима по той же "
        "причине"
    ),
    "not_probed_deadline": "источник не успели опросить до истечения --deadline-s",
    "not_probed_unfinished": "источник остался неопрошенным не по времени (см. stderr прогона)",
    "internal_error": "ошибка самого скрипта на этом источнике (см. error)",
}
"""Словарь значений поля `status` — кладётся в `meta`, чтобы отчёт читался
без исходника скрипта: он переживёт и скрипт, и того, кто его запускал.

`host_unreachable` отделён от `skipped_robots_unavailable` не ради дробности.
Первое обнаружено прогоном: пока оба случая назывались одним статусом,
источник с неразрешающимся именем хоста попадал в отчёт как «robots
недоступен» — то есть выглядел вопросом политики чужого сайта, хотя на деле
хост не существует. Вид отказа при этом лежал в `robots.error` и в глаза не
бросался. Теперь причина стоит в самой строке источника (`error.kind`), а
`skipped_robots_unavailable` означает ровно то, что означает: сервер жив и
ответил, но ответил так, что ходить дальше нельзя."""


# --- Аргументы ---


@dataclass(slots=True)
class ProbeArgs:
    """Разобранные аргументы командной строки."""

    sources: Path
    out: Path
    deadline_s: float
    limit: int | None
    host_delay_ms: int
    concurrency: int


def parse_args(argv: Sequence[str] | None = None) -> ProbeArgs:
    parser = argparse.ArgumentParser(
        description="Разведочный прогон источников ORION: фиксация достижимого подмножества.",
    )
    parser.add_argument(
        "--sources",
        type=Path,
        required=True,
        help="путь к реестру источников (sources.json)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        required=True,
        help=(
            "куда записать JSON-отчёт. Обязателен намеренно: у скрипта нет "
            "безопасного значения по умолчанию — оно уронило бы файл отчёта в "
            "тот каталог, из которого скрипт запущен, то есть в рабочее дерево "
            "репозитория"
        ),
    )
    parser.add_argument(
        "--deadline-s",
        type=float,
        default=_DEFAULT_DEADLINE_S,
        help=(
            "жёсткий общий потолок времени прогона в секундах (по умолчанию 900). "
            "По истечении скрипт прекращает опрос и ВСЁ РАВНО пишет отчёт, пометив "
            "недоопрошенные источники статусом not_probed_deadline"
        ),
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help=(
            "опросить только первые N машинных источников в порядке реестра "
            "(для пробного захода перед полным прогоном)"
        ),
    )
    parser.add_argument(
        "--host-delay-ms",
        type=int,
        default=_DEFAULT_HOST_DELAY_MS,
        help=(
            "минимальная пауза между запросами к ОДНОМУ хосту, мс (по умолчанию 2000). "
            "Уменьшать нельзя без причины: это вежливость к чужому серверу"
        ),
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=_DEFAULT_CONCURRENCY,
        help="сколько запросов (и, значит, хостов) одновременно, всего (по умолчанию 4)",
    )
    ns = parser.parse_args(argv)
    return ProbeArgs(
        sources=ns.sources,
        out=ns.out,
        deadline_s=ns.deadline_s,
        limit=ns.limit,
        host_delay_ms=ns.host_delay_ms,
        concurrency=ns.concurrency,
    )


# --- Отбор источников ---


@dataclass(frozen=True, slots=True)
class SourceEntry:
    """Машинный источник реестра, приведённый к тому, что нужно замеру."""

    index: int
    """Порядковый номер записи в реестре (с нуля). Отчёт печатается в этом
    порядке независимо от того, кто когда ответил, — два прогона сравнимы
    построчно."""

    name: str
    registry_type: str
    entry_point: str
    entry_point_field: str
    """Из какого поля взята точка входа: `rss`, `api` или `url`."""

    host: str
    """Хост точки входа как он записан в адресе (в нижнем регистре, без
    порта). Именно ПО НЕМУ группируется вежливость — не по нормализованному
    ключу `domain.url.normalize_url`: тот снимает `www.` (см. его
    `_normalize_host`), а `www.example.com` и `example.com` — это два разных
    имени в сети, и robots.txt у них тоже может быть разный."""

    origin: str
    """Схема+хост+порт — то, для чего robots.txt один. Практически у всех
    записей реестра схема https и порт по умолчанию, но группировка сделана
    по происхождению, а не по хосту, потому что robots.txt определён именно
    так (RFC 9309, §2.3): у http:// и https:// одного хоста это разные
    файлы, и подменять их друг другом нельзя."""

    lang: str | None
    priority: int | None
    note: str | None
    enabled: bool


def _machine_entry_point(record: dict[str, Any]) -> tuple[str, str] | None:
    """Точка входа машинного источника и поле, из которого она взята, либо
    `None`, если источник не машинный.

    Порядок предпочтения задан условием отбора: `rss`, иначе `api`, иначе
    `url` (последнее — только для `type == "sitemap"`, у остальных без
    `rss`/`api` машинной точки входа нет вовсе). Две записи реестра
    объявляют сразу и `rss`, и `api`; лента выигрывает, и источник входит в
    подмножество ОДИН раз — иначе один и тот же сайт получил бы две строки
    отчёта и два запроса вместо одного."""
    for key in ("rss", "api"):
        value = record.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip(), key
    if record.get("type") == "sitemap":
        value = record.get("url")
        if isinstance(value, str) and value.strip():
            return value.strip(), "url"
    return None


@dataclass(frozen=True, slots=True)
class SkippedByStoplist:
    """Машинная запись реестра, к которой замер не идёт: домен в стоп-листе.

    Отсев не молчаливый: причина и дата решения заказчика едут в отчёт вместе
    с числами (`meta.stoplisted`). Отчёт, где машинных записей на одну меньше
    правила отбора и нигде не сказано почему, читается как потерянный
    источник — то есть как наша ошибка, а не как названное решение."""

    index: int
    name: str
    domain: str
    """Нормализованный хост домашнего адреса — тот самый ключ, по которому
    запись совпала со стоп-листом."""

    decided_on: str
    reason: str


@dataclass(frozen=True, slots=True)
class MachineSelection:
    """Кого разведка опрашивает, и из чего этот отбор получился."""

    entries: list[SourceEntry]
    """Отобранные к опросу: машинные записи минус стоп-лист, затем срез по
    `--limit`."""

    registry_total: int
    """Записей в файле реестра — всех, включая листинги."""

    machine_total: int
    """Машинных записей В ФАЙЛЕ: до стоп-листа и до `--limit`. То самое число,
    которое сторожит `import_registry.py --expect-machine`, — оно про файл, а
    не про то, сколько мы решили опросить."""

    stoplisted: tuple[SkippedByStoplist, ...]
    """Отсеянные стоп-листом — по всему файлу, а не по срезу `--limit`: это
    факт о реестре, как и `machine_total`."""


def load_machine_sources(path: Path, limit: int | None) -> MachineSelection:
    """Читает реестр и отбирает машинные источники к опросу.

    Отбор — два шага, и второй тут не для порядка. Правило («есть `rss` или
    `api`, либо `type == "sitemap"`») говорит, кого МОЖНО обходить машинно;
    стоп-лист (`import_registry.SOURCE_STOPLIST`) говорит, кого мы РЕШИЛИ не
    обходить вовсе. Разведка обязана знать оба: снимок достижимого
    подмножества ложится в базу только если отчёт разведки описывает ровно те
    строки реестра, которые импорт завёл (проверка 1 в
    `import_reachable_subset.py`), а импорт записи стоп-листа не заводит.

    Совпадение со стоп-листом ищется по нормализованному хосту ДОМАШНЕГО
    адреса записи (`url`), а не по хосту точки входа — тем же ключом, каким
    его ищет `plan_import`. Это не придирка: у большинства записей реестра эти
    два хоста разные (лента живёт на `feeds.`, на feedburner, на чужом
    домене), и отбор по точке входа отсеял бы не тех.

    Отсев идёт ДО среза по `--limit`: иначе пробный заход `--limit 1` по
    реестру, где запись стоп-листа стоит первой, опросил бы ровно её.

    Записи с точкой входа, у которой не разбирается хост (не http/https,
    мусор вместо адреса), в подмножество не попадают и молча не теряются:
    они падают с явной ошибкой, потому что это дефект реестра, а не
    свойство источника, и чинить его надо в реестре."""
    with path.open(encoding="utf-8") as fp:
        payload = json.load(fp)
    records = payload["sources"] if isinstance(payload, dict) else payload
    entries: list[SourceEntry] = []
    stoplisted: list[SkippedByStoplist] = []
    machine_total = 0
    for index, record in enumerate(records):
        chosen = _machine_entry_point(record)
        if chosen is None:
            continue
        machine_total += 1
        entry_point, field_name = chosen
        # Стоп-лист проверяется ДО разбора точки входа: к этому источнику мы не
        # идём вовсе, и придираться к адресу, по которому не пойдём, незачем.
        # `plan_import` в этом месте устроен наоборот (сначала `_plan_one`,
        # потом стоп-лист), и разойтись эти порядки могут ровно на одной записи —
        # снятой стоп-листом И с непригодным адресом. Расхождение безобидно по
        # порядку шагов приёмки: импорт реестра идёт ПЕРВЫМ и на дефекте
        # отказывает целиком, то есть до разведки такой файл не доживает.
        #
        # Домашний адрес, который не нормализуется, замер не останавливает:
        # разведка читает точку входа, а `url` для неё — чужое поле, и отличить
        # «дефект реестра» от «поля, которого она не смотрит», ей нечем. Тихого
        # расхождения отсюда не выйдет по той же причине: для импорта такая
        # запись — дефект, а дефект отказывает импорт целиком.
        home_url = str(record.get("url") or "")
        home = normalize_url(home_url) if home_url else None
        stoplist_entry = stoplist_entry_for(home.host) if home is not None else None
        if stoplist_entry is not None:
            stoplisted.append(
                SkippedByStoplist(
                    index=index,
                    name=str(record.get("name", "")),
                    domain=stoplist_entry.domain,
                    decided_on=stoplist_entry.decided_on,
                    reason=stoplist_entry.reason,
                )
            )
            continue
        parts = urlsplit(entry_point)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise SystemExit(
                f"отказ: у источника {record.get('name')!r} точка входа {entry_point!r} "
                "не является http(s)-адресом — это дефект реестра, а не свойство источника"
            )
        host = parts.hostname.lower()
        origin = urlunsplit((parts.scheme, parts.netloc.lower(), "", "", ""))
        entries.append(
            SourceEntry(
                index=index,
                name=str(record.get("name", "")),
                registry_type=str(record.get("type", "")),
                entry_point=entry_point,
                entry_point_field=field_name,
                host=host,
                origin=origin,
                lang=record.get("lang"),
                priority=record.get("priority"),
                note=record.get("note"),
                enabled=bool(record.get("enabled", True)),
            )
        )
    if limit is not None:
        entries = entries[:limit]
    return MachineSelection(
        entries=entries,
        registry_total=len(records),
        machine_total=machine_total,
        stoplisted=tuple(stoplisted),
    )


# --- Записи отчёта ---


@dataclass(slots=True)
class ErrorRecord:
    """Отказ, РАЗЛОЖЕННЫЙ на вид, класс исключения и текст.

    `kind` — то, ради чего эта запись существует: таймаут, отказ DNS, провал
    TLS и отказ в соединении обязаны различаться в отчёте. Сваленные в одно
    «источник недоступен» они дали бы приёмочному документу ровно ту потерю
    различий, на которой предшественник этого проекта потерял четыре разные
    причины под одним сообщением (см. `fetching/downloader.py`)."""

    kind: str
    error_class: str
    cause_class: str | None
    detail: str


@dataclass(slots=True)
class RobotsRecord:
    """Что дал robots.txt происхождения. Одна запись на происхождение,
    дублируется в каждый источник этого хоста — так строка отчёта читается
    целиком, без сшивания с другой таблицей."""

    url: str
    verdict: str
    entry_point_allowed: bool
    status: int | None = None
    elapsed_ms: int | None = None
    bytes_read: int | None = None
    truncated: bool = False
    crawl_delay_s: float | None = None
    request_rate: str | None = None
    sitemaps_total: int = 0
    sitemaps: list[str] = field(default_factory=list)
    parse_error: str | None = None
    error: ErrorRecord | None = None


@dataclass(slots=True)
class ResponseRecord:
    """Ответ точки входа: всё, что нужно этапу 1, и ничего из тела."""

    status: int
    final_url: str
    final_host: str | None
    redirects: int
    offsite_redirect: bool
    content_type: str | None
    content_length_header: int | None
    bytes_read: int
    truncated: bool
    has_etag: bool
    etag: str | None
    has_last_modified: bool
    last_modified: str | None
    headers_ms: int
    elapsed_ms: int


@dataclass(slots=True)
class FeedRecord:
    """Счётчики разбора ленты. Ни одной записи ленты в отчёт не попадает —
    только числа."""

    version: str | None
    bozo: bool
    bozo_class: str | None
    entries_total: int
    entries_usable: int
    entries_skipped: int
    """Записи, ПОТЕРЯННЫЕ при разборе, — только по причинам, оставляющим нас
    без адреса (`no_link`, `link_not_normalized`). Пропуски по дате в это число
    не входят: с задачи 7 `CollectionResult.skipped` считает и их, но запись без
    даты не отбрасывается, и приплюсовав её сюда, замер объявил бы потерянным
    материал, который никуда не делся."""
    entries_with_date: int
    date_share: float | None


@dataclass(slots=True)
class JsonRecord:
    """Что представляет собой JSON-ответ на верхнем уровне."""

    top_level: str
    count: int | None
    keys: list[str] | None
    error: str | None


@dataclass(slots=True)
class SourceProbe:
    """Строка отчёта по одному источнику."""

    entry: SourceEntry
    status: str
    robots: RobotsRecord | None = None
    response: ResponseRecord | None = None
    error: ErrorRecord | None = None
    feed: FeedRecord | None = None
    json_body: JsonRecord | None = None
    xml_root_tag: str | None = None


# --- Различение отказов ---


_TIMEOUT_KIND_BY_CLASS: tuple[tuple[type[BaseException], str], ...] = (
    (httpx.ConnectTimeout, "timeout_connect"),
    (httpx.ReadTimeout, "timeout_read"),
    (httpx.WriteTimeout, "timeout_write"),
    (httpx.PoolTimeout, "timeout_pool"),
    (httpx.TimeoutException, "timeout"),
)
"""Таймауты различаются ПО КЛАССУ httpx и проверяются раньше цепочки
причин. Порядок существен: `ConnectTimeout` — подкласс `TimeoutException`
(та же ловушка, что описана в `fetching/downloader.py`), и общий класс,
стоящий раньше частного, съел бы различие «не смогли соединиться» против
«соединились, но ответа не дождались» — а это разные болезни источника."""

_KIND_BY_CAUSE: tuple[tuple[type[BaseException], str], ...] = (
    (ssl.SSLCertVerificationError, "tls_certificate_invalid"),
    (ssl.SSLError, "tls_handshake_failed"),
    (socket.gaierror, "dns_not_resolved"),
    (socket.herror, "dns_not_resolved"),
    (ConnectionRefusedError, "connection_refused"),
    (ConnectionResetError, "connection_reset"),
    (BrokenPipeError, "connection_reset"),
)
"""Всё остальное различается только ПО ПРИЧИНЕ: httpx заворачивает и отказ
DNS, и просроченный сертификат, и закрытый порт в один `httpx.ConnectError`
(см. его же комментарий в `fetching/downloader.py`: «DNS-ошибка у httpx
тоже оборачивается в ConnectError»). Настоящий диагноз лежит в цепочке
`__cause__`/`__context__` — там `ssl.SSLCertVerificationError`,
`socket.gaierror` или `ConnectionRefusedError`, — и достаётся он оттуда, а
не угадывается по тексту сообщения.

Порядок снова существен и снова из-за наследования: все перечисленные
классы — потомки `OSError`, а `SSLCertVerificationError` ещё и потомок
`SSLError`, поэтому частное стоит раньше общего."""

_KIND_BY_HTTPX_CLASS: tuple[tuple[type[BaseException], str], ...] = (
    (httpx.TooManyRedirects, "too_many_redirects"),
    (httpx.RemoteProtocolError, "protocol_error"),
    (httpx.LocalProtocolError, "protocol_error"),
    (httpx.ProxyError, "proxy_error"),
    (httpx.UnsupportedProtocol, "unsupported_protocol"),
    (httpx.ConnectError, "connect_failed"),
    (httpx.ReadError, "read_failed"),
    (httpx.WriteError, "write_failed"),
    (httpx.NetworkError, "network_error"),
    (httpx.InvalidURL, "invalid_url"),
    (httpx.RequestError, "request_error"),
)
"""Последний рубеж: причина не опознана, но класс httpx о чём-то говорит.
`connect_failed` здесь означает буквально «соединиться не удалось, а чем
именно — из исключения не извлеклось», и в отчёте это видно как отдельный
вид, а не подделывается под DNS или TLS."""


def _class_name(exc: BaseException) -> str:
    return f"{type(exc).__module__}.{type(exc).__qualname__}"


def _cause_chain(exc: BaseException, depth: int = 10) -> list[BaseException]:
    """Исключение и его причины — снаружи внутрь.

    Идём и по `__cause__` (`raise ... from ...`, так делает httpx), и по
    `__context__` (неявная цепочка внутри `except`): httpcore и anyio
    пользуются обоими, и ограничься мы одним — половина настоящих диагнозов
    осталась бы невидимой. Глубина ограничена, потому что цепочка в
    принципе может быть циклической."""
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and len(chain) < depth and id(current) not in seen:
        chain.append(current)
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return chain


def _classify_error(exc: BaseException) -> ErrorRecord:
    """Раскладывает отказ на вид/класс/причину — см. `ErrorRecord`."""
    chain = _cause_chain(exc)
    kind: str | None = None
    cause_class: str | None = None

    for exc_class, name in _TIMEOUT_KIND_BY_CLASS:
        if isinstance(exc, exc_class):
            kind = name
            break

    if kind is None:
        for link in chain:
            for exc_class, name in _KIND_BY_CAUSE:
                if isinstance(link, exc_class):
                    kind, cause_class = name, _class_name(link)
                    break
            if kind is not None:
                break

    if kind is None:
        for exc_class, name in _KIND_BY_HTTPX_CLASS:
            if isinstance(exc, exc_class):
                kind = name
                break

    if cause_class is None and len(chain) > 1:
        cause_class = _class_name(chain[-1])
    detail = " ".join(str(exc).split())[:_ERROR_DETAIL_MAX_CHARS]
    return ErrorRecord(
        kind=kind or "unexpected",
        error_class=_class_name(exc),
        cause_class=cause_class,
        detail=detail,
    )


# --- Ход прогона ---


class Deadline:
    """Общий потолок времени прогона.

    Проверяется КООПЕРАТИВНО (перед каждым запросом и перед каждой паузой
    вежливости) и, сверх того, срабатывает жёстко в `run_probe`, где
    незавершённые задачи снимаются. Двух уровней два потому, что одного не
    хватает ни одного: кооперативная проверка не прервёт запрос, уже
    висящий в сети, а жёсткое снятие само по себе оставило бы источник без
    записи о том, почему он не опрошен."""

    def __init__(self, seconds: float) -> None:
        self._at = time.monotonic() + seconds

    def remaining(self) -> float:
        return self._at - time.monotonic()

    def expired(self) -> bool:
        return self.remaining() <= 0.0


@dataclass(slots=True)
class HostGate:
    """Ворота вежливости ОДНОГО хоста.

    Отдельного замка здесь нет намеренно: хост обслуживает ровно одна
    задача (см. `run_probe`), и запросов к нему одновременно не бывает по
    построению. Ворота держат только паузу — от КОНЦА предыдущего запроса
    до начала следующего."""

    delay_s: float
    next_allowed_at: float = 0.0

    async def wait(self) -> None:
        pause = self.next_allowed_at - time.monotonic()
        if pause > 0:
            await asyncio.sleep(pause)

    def mark_finished(self) -> None:
        self.next_allowed_at = time.monotonic() + self.delay_s


@dataclass(slots=True)
class RawResponse:
    """ВРЕМЕННЫЙ результат одного GET — единственное место, где живёт тело.

    Объект не кладётся ни в `SourceProbe`, ни в отчёт и умирает сразу после
    того, как из тела посчитаны числа. Это и есть выполнение требования «в
    память кладутся только счётчики и заголовки»: одновременно таких тел не
    больше, чем `--concurrency`, и от числа источников их количество не
    зависит."""

    status: int
    final_url: str
    redirects: int
    headers: httpx.Headers
    body: bytes
    truncated: bool
    headers_ms: int
    elapsed_ms: int


@dataclass(slots=True)
class ProbeContext:
    """Общее состояние прогона: клиент, ограничитель, дедлайн, накопитель
    результатов."""

    args: ProbeArgs
    settings: Settings
    client: httpx.AsyncClient
    in_flight: asyncio.Semaphore
    """Сколько запросов разрешено держать в сети одновременно. Назван не
    `limit`, чтобы не путался с `--limit` (тот про число источников)."""

    deadline: Deadline
    results: dict[int, SourceProbe]
    total: int
    completed: int = 0


async def _read_capped(response: httpx.Response) -> tuple[bytes, bool]:
    """Читает тело потоком и обрывает на `_BODY_CAP_BYTES`.

    `response.aread()` не вызывается нигде — он сначала забуферизовал бы
    ответ целиком, и потолок перестал бы что-либо значить (ровно то же
    рассуждение, что в `fetching/downloader.py`). Возвращается ещё и признак
    обрыва: без него неудача разбора обрезанной ленты выглядела бы как
    свойство источника."""
    body = bytearray()
    truncated = False
    async for chunk in response.aiter_bytes():
        room = _BODY_CAP_BYTES - len(body)
        if len(chunk) > room:
            body.extend(chunk[:room])
            truncated = True
            break
        body.extend(chunk)
    return bytes(body), truncated


async def _get(url: str, gate: HostGate, ctx: ProbeContext) -> RawResponse | ErrorRecord:
    """ОДИН GET: пауза вежливости, глобальный ограничитель, потоковое чтение.

    Пауза ждётся ДО захвата ограничителя — спящий хост не должен занимать
    один из `--concurrency` слотов, иначе вежливость к одному источнику
    оборачивалась бы простоем всех остальных.

    Повторов здесь нет и не будет: единственная попытка — часть замера, а
    не его настройка."""
    await gate.wait()
    headers = {"User-Agent": ctx.settings.user_agent}
    started = time.monotonic()
    try:
        async with (
            ctx.in_flight,
            ctx.client.stream("GET", url, headers=headers) as response,
        ):
            headers_ms = int((time.monotonic() - started) * 1000)
            body, truncated = await _read_capped(response)
            return RawResponse(
                status=response.status_code,
                final_url=str(response.url),
                redirects=len(response.history),
                headers=response.headers,
                body=body,
                truncated=truncated,
                headers_ms=headers_ms,
                elapsed_ms=int((time.monotonic() - started) * 1000),
            )
    except (httpx.HTTPError, httpx.InvalidURL, ValueError, OSError) as exc:
        # `httpx.InvalidURL` — НЕ подкласс `httpx.HTTPError` (находка 4.1
        # аудита этапа 0), а `OSError`/`ValueError` долетают сюда из разбора
        # адреса и из TLS в обход обёрток httpx. Отказ на одном источнике
        # обязан остаться записью в отчёте, а не обрывать прогон.
        return _classify_error(exc)
    finally:
        gate.mark_finished()


# --- robots.txt ---


def _robots_verdict_from_status(status: int) -> tuple[str | None, bool]:
    """Вердикт, следующий из ОДНОГО КОДА ОТВЕТА robots.txt, либо `None`,
    если код ничего не решает и надо разбирать тело.

    Соответствие взято ИЗ САМОГО RFC 9309, а не из
    `urllib.robotparser.RobotFileParser.read()`, и это существенная правка:
    стандартная библиотека здесь стандарту НЕ следует. `read()` трактует 401
    и 403 как запрет на весь сайт — это конвенция старого черновика, — тогда
    как RFC 9309 §2.3.1.3 относит к «недоступен» весь диапазон 400–499 без
    единой оговорки про 401 и 403: «If a server status code indicates that
    the robots.txt file is unavailable to the crawler, then the crawler MAY
    access any resources on the server».

    Разница не косметическая. Ответ 403 на `robots.txt` — это обычно не
    «сайт нам запретил», а защита от роботов, которая не пустила нас даже к
    этому файлу. Записать такой случай как `robots_disallowed` значило бы
    приписать источнику запрет, которого он не объявлял, и спрятать
    настоящую причину — ровно то смешение разных состояний под одним именем,
    против которого заведены типизированные исходы. Поэтому при 4xx мы идём
    к точке входа и записываем то, что она ответила НА САМОМ ДЕЛЕ.

    Итого: 2xx — решает содержимое файла; 400–499 — ограничений нет
    (§2.3.1.3); 5xx и сетевые ошибки — полный запрет (§2.3.1.4). 3xx сюда
    доходит лишь как поломка (редиректы клиент уже прошёл сам) и вместе с
    прочими неожиданными кодами трактуется консервативно."""
    if 200 <= status < 300:
        return None, False
    if 400 <= status < 500:
        return "no_robots_txt", True
    if 500 <= status < 600:
        return "robots_unavailable", False
    return "robots_unexpected_status", False


def _parse_robots(entry_point: str, text: str) -> tuple[RobotFileParser, str | None]:
    """Разбирает robots.txt штатным разбором и возвращает разборщик и
    описание сбоя разбора, если он был.

    `parse()` вместо `read()` — потому что тело мы уже скачали сами (см.
    `_robots_verdict_from_status`). `parse()` сам проставляет отметку
    времени (`modified()`), от которой зависят и `can_fetch`, и
    `crawl_delay`: без неё `can_fetch` возвращает False на ЧТО УГОДНО, а
    `crawl_delay` — None всегда, и весь замер robots молча выродился бы в
    «всё запрещено, задержек нет».

    Разбор обёрнут в `except Exception` не из перестраховки: сюда приходит
    файл с чужого сервера, и единственное, чего он не вправе сделать, — это
    уронить прогон. Сбой разбора записывается и трактуется как «robots не
    прочитан»."""
    parser = RobotFileParser()
    parser.set_url(entry_point)
    try:
        parser.parse(text.splitlines())
    except Exception as exc:  # noqa: BLE001
        # Перехват намеренно слепой: сюда приходит файл с ЧУЖОГО сервера, и
        # перечислить заранее всё, чем он может уронить разбор (сурогатные
        # байты в шаблоне пути, кривой `$`, неожиданный тип в `re`), нельзя —
        # список пришлось бы дополнять по факту каждого нового падения, то
        # есть после потерянного прогона. Сбой записан в отчёт (`parse_error`)
        # и трактуется как «robots не прочитан», а не проглочен.
        return parser, f"{_class_name(exc)}: {' '.join(str(exc).split())[:120]}"
    return parser, None


async def fetch_robots(
    origin: str, entry_point: str, gate: HostGate, ctx: ProbeContext
) -> RobotsRecord:
    """Один заход за `/robots.txt` происхождения.

    Вердикт вычисляется для НАШЕГО User-Agent (`Settings.user_agent`) и для
    ТОЙ САМОЙ точки входа, а не для корня сайта: запрет вида
    `Disallow: /feed/` касается ленты, но не главной страницы, и проверка
    корня дала бы неверный ответ в обе стороны."""
    robots_url = f"{origin}/robots.txt"
    outcome = await _get(robots_url, gate, ctx)
    if isinstance(outcome, ErrorRecord):
        # Сеть до robots.txt не дошла. RFC 9309 §2.3.1.4 приравнивает это к
        # полному запрету — так и поступаем: одна недостижимость не повод
        # ходить к источнику «на всякий случай». Вердикт при этом ОТДЕЛЬНЫЙ
        # («запрос за robots не удался»), а не общий с 5xx: во втором случае
        # сервер жив и ответил, в этом — не ответил вовсе, и для приёмочного
        # документа это разные факты.
        return RobotsRecord(
            url=robots_url,
            verdict="robots_request_failed",
            entry_point_allowed=False,
            error=outcome,
        )

    record = RobotsRecord(
        url=robots_url,
        verdict="unknown",
        entry_point_allowed=False,
        status=outcome.status,
        elapsed_ms=outcome.elapsed_ms,
        bytes_read=len(outcome.body),
        truncated=outcome.truncated,
    )
    verdict, allowed = _robots_verdict_from_status(outcome.status)
    if verdict is not None:
        record.verdict = verdict
        record.entry_point_allowed = allowed
        return record

    text = outcome.body.decode("utf-8", errors="surrogateescape")
    parser, parse_error = _parse_robots(entry_point, text)
    record.parse_error = parse_error
    sitemaps = parser.site_maps() or []
    record.sitemaps_total = len(sitemaps)
    record.sitemaps = list(sitemaps[:_MAX_RECORDED_SITEMAPS])
    delay = parser.crawl_delay(ctx.settings.user_agent)
    record.crawl_delay_s = float(delay) if delay is not None else None
    rate = parser.request_rate(ctx.settings.user_agent)
    record.request_rate = f"{rate.requests}/{rate.seconds}" if rate is not None else None
    record.entry_point_allowed = parser.can_fetch(ctx.settings.user_agent, entry_point)
    record.verdict = "allowed" if record.entry_point_allowed else "disallowed"
    return record


# --- Разбор тела ---


_XML_ROOT_TAG_PATTERN = re.compile(rb"<\s*([A-Za-z_][\w.:-]*)")
"""Имя первого НАСТОЯЩЕГО элемента документа: объявление (`<?xml`),
DOCTYPE и комментарий (`<!`) под это выражение не подходят, потому что
после `<` у них не буква. Нужно ровно для одного различия, которое иначе
читалось бы неверно: у карты сайта корень `urlset`, и «0 записей ленты» у
неё — не пустая лента, а не лента вовсе."""

_FEED_CONTENT_MARKERS: tuple[str, ...] = ("xml", "rss", "atom")
_FEED_BODY_PREFIXES: tuple[bytes, ...] = (b"<?xml", b"<rss", b"<feed", b"<rdf")

_SITEMAP_ROOT_TAGS: tuple[str, ...] = ("urlset", "sitemapindex")
"""Корни карты сайта. По `Content-Type` (`application/xml`) карта неотличима
от ленты, и `feedparser` разобрал бы её без единой жалобы — вернув ноль
записей. В отчёте это выглядело бы как «источник отдаёт пустую ленту», то
есть как дефект источника, хотя источник отдал ровно то, что обещал.
Поэтому у карты сайта записывается только корневой тег, а разбора ленты не
делается: карты этот скрипт не разбирает вовсе (см. границы замера в
докстринге модуля)."""


def _body_head(body: bytes) -> bytes:
    """Начало тела без BOM и ведущих пробелов — по нему опознаётся форма
    ответа, когда `Content-Type` не назван или назван заглушкой."""
    return body.lstrip(b"\xef\xbb\xbf \t\r\n")[:4096]


def _looks_like_json(content_type: str, head: bytes) -> bool:
    return "json" in content_type or head[:1] in (b"{", b"[")


def _looks_like_feed(content_type: str, head: bytes) -> bool:
    if any(marker in content_type for marker in _FEED_CONTENT_MARKERS):
        return True
    lowered = head[:16].lower()
    return any(lowered.startswith(prefix) for prefix in _FEED_BODY_PREFIXES)


def _feed_record(body: bytes, final_url: str) -> FeedRecord:
    """Счётчики ленты — по ПРАВИЛАМ ЭТАПА 1, а не по своим.

    Записи и даты считает `collectors.feed.collect_feed` — тот самый код,
    который будет разбирать эти ленты в конвейере. Скопировать сюда его
    правила (порядок предпочтения `published`/`updated`, достраивание ссылок
    от финального адреса, отсев записей без ссылки) означало бы измерить
    подмножество по правилам, которых в проде нет, — а замер обязан
    отвечать на вопрос «что увидит этап 1», а не «что увидел бы другой
    разборщик».

    Тело разбирается ДВАЖДЫ, и это осознанно: `collect_feed` не отдаёт
    наружу ни `version`, ни `bozo`, а именно они отличают «источник вернул
    пустую ленту» от «источник вернул не ленту» и показывают, что тело было
    обрезано нашим потолком. Второй разбор стоит один раз на источник и
    работает на теле не больше 512 КиБ.

    Ни одна запись ленты в отчёт не попадает: и `collect_feed`, и
    `feedparser` дают объекты, которые живут только внутри этой функции."""
    parsed = feedparser.parse(body)
    bozo = bool(parsed.get("bozo", 0))
    bozo_exception = parsed.get("bozo_exception")
    collected = collect_feed(body, final_url)
    usable = len(collected.entries)
    # `skipped` с задачи 7 — словарь ПО ПРИЧИНАМ, а не число. Здесь считаются
    # только те причины, после которых записи не остаётся: пропуск по дате
    # оставляет запись в `entries`, и сложив всё подряд, замер получил бы
    # `entries_total` больше, чем записей в ленте.
    lost = sum(
        count
        for reason, count in collected.skipped.items()
        if reason in (SkipReason.NO_LINK, SkipReason.LINK_NOT_NORMALIZED)
    )
    with_date = sum(1 for item in collected.entries if item.published_at is not None)
    version = parsed.get("version")
    bozo_class = _class_name(bozo_exception) if isinstance(bozo_exception, BaseException) else None
    return FeedRecord(
        version=str(version) if version else None,
        bozo=bozo,
        bozo_class=bozo_class,
        entries_total=usable + lost,
        entries_usable=usable,
        entries_skipped=lost,
        entries_with_date=with_date,
        date_share=round(with_date / usable, 4) if usable else None,
    )


def _json_record(body: bytes, truncated: bool) -> JsonRecord:
    """Что представляет собой JSON-ответ на верхнем уровне: массив или
    объект и сколько в нём элементов.

    Разбор обрезанного тела почти наверняка не удастся — поэтому неудача
    подписывается причиной («тело обрезано нашим потолком»), а не выдаётся
    за кривой JSON источника.

    Имена ключей объекта записываются (не больше `_MAX_RECORDED_JSON_KEYS`):
    у машинного API верхнего уровня это ровно тот признак, по которому
    этап 1 узнает, где лежит список материалов, — `{"items": [...]}` и
    голый массив требуют разного сборщика. Значения не записываются никогда."""
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        reason = "тело обрезано на потолке чтения" if truncated else " ".join(str(exc).split())
        return JsonRecord(top_level="unparsed", count=None, keys=None, error=reason[:200])
    if isinstance(payload, list):
        return JsonRecord(top_level="array", count=len(payload), keys=None, error=None)
    if isinstance(payload, dict):
        keys = [str(key) for key in list(payload)[:_MAX_RECORDED_JSON_KEYS]]
        return JsonRecord(top_level="object", count=len(payload), keys=keys, error=None)
    return JsonRecord(top_level=type(payload).__name__, count=None, keys=None, error=None)


def _xml_root_tag(head: bytes) -> str | None:
    match = _XML_ROOT_TAG_PATTERN.search(head)
    if match is None:
        return None
    return match.group(1).decode("ascii", errors="replace")[:64]


def _response_record(entry: SourceEntry, raw: RawResponse) -> ResponseRecord:
    """Заголовки ответа, приведённые к отчёту.

    «Чужой хост» определяется НОРМАЛИЗОВАННЫМ сравнением
    (`domain.url.normalize_url`) — тем же, которым `Downloader` выносит
    `REDIRECT_OFFSITE`. Иначе переезд `example.com` → `www.example.com`
    попал бы в отчёт как уход на чужой хост, и приёмочный документ
    зафиксировал бы событие, которого конвейер не увидит.

    `has_etag`/`has_last_modified` — отдельные признаки рядом со
    значениями: этап 1 строит на них условные запросы, и доля источников,
    у которых валидатор есть, это самостоятельное число, которое не должно
    требовать разбора строк при чтении отчёта."""
    content_length = raw.headers.get("content-length")
    final = normalize_url(raw.final_url)
    requested = normalize_url(entry.entry_point)
    offsite = final is not None and requested is not None and final.host != requested.host
    etag = raw.headers.get("etag")
    last_modified = raw.headers.get("last-modified")
    return ResponseRecord(
        status=raw.status,
        final_url=raw.final_url,
        final_host=final.host if final is not None else None,
        redirects=raw.redirects,
        offsite_redirect=offsite,
        content_type=raw.headers.get("content-type"),
        content_length_header=int(content_length) if (content_length or "").isdigit() else None,
        bytes_read=len(raw.body),
        truncated=raw.truncated,
        has_etag=etag is not None,
        etag=etag,
        has_last_modified=last_modified is not None,
        last_modified=last_modified,
        headers_ms=raw.headers_ms,
        elapsed_ms=raw.elapsed_ms,
    )


# --- Опрос одного источника и одного хоста ---


async def probe_entry_point(
    entry: SourceEntry, robots: RobotsRecord, gate: HostGate, ctx: ProbeContext
) -> SourceProbe:
    """Один источник целиком: вердикт robots, при разрешении — один GET и
    разбор тела ради счётчиков."""
    if not robots.entry_point_allowed:
        if robots.error is not None:
            # За robots.txt не дошёл даже запрос: хост не отвечает. Отказ
            # поднимается в САМУ строку источника (`error`), а не остаётся
            # внутри записи robots — иначе несуществующий домен читался бы в
            # отчёте как вопрос политики чужого сайта (найдено прогоном).
            return SourceProbe(
                entry=entry, status="host_unreachable", robots=robots, error=robots.error
            )
        status = (
            "skipped_robots_unavailable"
            if robots.verdict in ("robots_unavailable", "robots_unexpected_status")
            else "skipped_by_robots"
        )
        return SourceProbe(entry=entry, status=status, robots=robots)

    outcome = await _get(entry.entry_point, gate, ctx)
    if isinstance(outcome, ErrorRecord):
        return SourceProbe(entry=entry, status="request_failed", robots=robots, error=outcome)

    probe = SourceProbe(
        entry=entry,
        status="ok",
        robots=robots,
        response=_response_record(entry, outcome),
    )
    content_type = (outcome.headers.get("content-type") or "").lower()
    head = _body_head(outcome.body)
    if head.startswith(b"<"):
        probe.xml_root_tag = _xml_root_tag(head)
    is_sitemap = (probe.xml_root_tag or "").lower() in _SITEMAP_ROOT_TAGS
    if _looks_like_json(content_type, head):
        probe.json_body = _json_record(outcome.body, outcome.truncated)
    elif _looks_like_feed(content_type, head) and not is_sitemap:
        probe.feed = _feed_record(outcome.body, outcome.final_url)
    return probe


async def probe_host(host: str, entries: list[SourceEntry], ctx: ProbeContext) -> None:
    """Все источники ОДНОГО хоста — последовательно, одной задачей.

    Отсюда и берётся «не более одного одновременного запроса к одному
    хосту»: это свойство устройства, а не настройки, которую можно забыть
    выставить. robots.txt качается один раз на происхождение и переиспользуется
    всеми источниками этого хоста — второй заход за тем же файлом был бы
    лишним запросом к чужому серверу.

    Неожиданная ошибка на одном источнике не уносит остальные источники
    хоста: она записывается строкой отчёта со статусом `internal_error`.
    Молча проглоченной она при этом не становится — статус виден и в
    отчёте, и в прогрессе."""
    gate = HostGate(delay_s=ctx.args.host_delay_ms / 1000.0)
    robots_by_origin: dict[str, RobotsRecord] = {}
    for entry in entries:
        if ctx.deadline.expired():
            return
        try:
            robots = robots_by_origin.get(entry.origin)
            if robots is None:
                robots = await fetch_robots(entry.origin, entry.entry_point, gate, ctx)
                robots_by_origin[entry.origin] = robots
            if ctx.deadline.expired():
                return
            probe = await probe_entry_point(entry, robots, gate, ctx)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            # Перехват намеренно слепой: ошибка в разборе ОДНОГО чужого
            # ответа не вправе унести остальные источники этого хоста. Отмена
            # по дедлайну через него не проходит — `CancelledError` поднят
            # веткой выше.
            probe = SourceProbe(entry=entry, status="internal_error", error=_classify_error(exc))
        _record(ctx, probe, host)


def _record(ctx: ProbeContext, probe: SourceProbe, host: str) -> None:
    """Кладёт результат и печатает строку прогресса в stderr.

    Прогресс идёт в stderr, а не в stdout, ровно затем, чтобы отчёт (файл) и
    ход прогона (поток) не смешивались: прогон длинный, и человек обязан
    видеть его продвижение, не дожидаясь конца."""
    ctx.results[probe.entry.index] = probe
    ctx.completed += 1
    detail = ""
    if probe.response is not None:
        detail = f"{probe.response.status} {probe.response.elapsed_ms}мс"
        if probe.response.truncated:
            detail += " обрезано"
    elif probe.error is not None:
        detail = probe.error.kind
    elif probe.robots is not None:
        detail = probe.robots.verdict
    if probe.feed is not None:
        share = probe.feed.date_share
        share_text = "-" if share is None else f"{share:.0%}"
        detail += f" лента={probe.feed.entries_usable} с_датой={share_text}"
    elif probe.json_body is not None:
        detail += f" json={probe.json_body.top_level}:{probe.json_body.count}"
    progress = f"[{ctx.completed:>3}/{ctx.total}]"
    print(
        f"{progress} {probe.status:<26} {detail:<34} {host}  {probe.entry.name}",
        file=sys.stderr,
        flush=True,
    )


async def run_probe(entries: list[SourceEntry], ctx: ProbeContext) -> bool:
    """Поднимает по задаче на хост и ждёт их до дедлайна. Возвращает
    признак «дедлайн сработал».

    Ожидание — через `asyncio.wait(..., timeout=...)`, а не `gather`:
    по истечении общего потолка недоделанные задачи снимаются, а всё, что
    успело записаться в `ctx.results`, остаётся. Отчёт пишется в любом
    случае — это требование к прогону, а не любезность."""
    by_host: dict[str, list[SourceEntry]] = {}
    for entry in entries:
        by_host.setdefault(entry.host, []).append(entry)

    tasks = [
        asyncio.create_task(probe_host(host, host_entries, ctx), name=f"host:{host}")
        for host, host_entries in by_host.items()
    ]
    if not tasks:
        # `asyncio.wait` на пустом наборе — ValueError, а пустой набор здесь
        # законен (`--limit 0`, реестр без машинных источников).
        return False
    done, pending = await asyncio.wait(tasks, timeout=max(ctx.deadline.remaining(), 0.0))
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    for task in done:
        exc = task.exception()
        if exc is not None:
            # Задача хоста уронила саму себя — источники этого хоста
            # останутся без записей и будут добиты в `_fill_unprobed`.
            # Сообщение печатается, а не проглатывается: это дефект скрипта.
            print(f"сбой задачи {task.get_name()}: {exc!r}", file=sys.stderr, flush=True)
    return bool(pending)


def _fill_unprobed(entries: list[SourceEntry], ctx: ProbeContext, deadline_hit: bool) -> None:
    """Проставляет статус источникам, до которых прогон не дошёл.

    Недоопрошенный источник обязан быть В ОТЧЁТЕ явной строкой, а не
    отсутствовать в нём: отсутствие читается как «такого источника нет», и
    приёмочный документ, собранный по неполному прогону, тихо
    зафиксировал бы подмножество меньше настоящего."""
    reason = "not_probed_deadline" if deadline_hit else "not_probed_unfinished"
    for entry in entries:
        if entry.index not in ctx.results:
            ctx.results[entry.index] = SourceProbe(entry=entry, status=reason)


# --- Отчёт ---


def build_report(
    args: ProbeArgs,
    settings: Settings,
    selection: MachineSelection,
    results: dict[int, SourceProbe],
    started_at: datetime,
    finished_at: datetime,
    deadline_hit: bool,
) -> dict[str, Any]:
    """Собирает отчёт: `meta` (условия замера) и `sources` (что вышло).

    Условия замера лежат в отчёте, а не в памяти запускавшего: через
    полгода спор о составе подмножества будет вестись по этому файлу, и
    ответы на «каким User-Agent», «с каким таймаутом», «откуда» обязаны
    находиться в нём же."""
    entries = selection.entries
    ordered = [results[entry.index] for entry in entries]
    by_status: dict[str, int] = {}
    for probe in ordered:
        by_status[probe.status] = by_status.get(probe.status, 0) + 1
    meta = {
        "script": "probe_sources.py",
        "purpose": (
            "Фиксация достижимого подмножества машинных источников до этапа 1. "
            "Состав подмножества задним числом не пересматривается."
        ),
        "started_at_utc": started_at.isoformat(),
        "finished_at_utc": finished_at.isoformat(),
        "elapsed_s": round((finished_at - started_at).total_seconds(), 3),
        "vantage": _VANTAGE_NOTE,
        "user_agent": settings.user_agent,
        "sources_path": str(args.sources),
        "out_path": str(args.out),
        "registry_records_total": selection.registry_total,
        # ТРИ ЧИСЛА, А НЕ ОДНО, и различаются они намеренно.
        # `machine_sources_in_file` — сколько записей файла подпадает под
        # правило отбора; это то, что сторожит `import_registry --expect-machine`,
        # и оно не меняется от наших решений. `machine_sources_selected` — сколько
        # взято К ОПРОСУ (после стоп-листа и после `--limit`); именно его сверяет
        # проверка 1 в `import_reachable_subset.py` со строками реестра в базе.
        # `stoplisted_skipped` — разница между ними по названной причине.
        # Одним числом это не выражается: отчёт, где 328 превратились в 327 без
        # объяснения, читается как потерянный источник.
        "machine_sources_in_file": selection.machine_total,
        "machine_sources_selected": len(entries),
        "stoplisted_skipped": len(selection.stoplisted),
        "stoplisted": [asdict(item) for item in selection.stoplisted],
        "machine_source_rule": (
            "запись реестра, у которой есть ключ 'rss' или ключ 'api', либо type == 'sitemap'; "
            "точка входа — rss, иначе api, иначе url. К опросу из подпавших под правило "
            "берутся все, кроме снятых стоп-листом (см. stoplisted): стоп-лист — решение "
            "заказчика по конкретному источнику, а не свойство файла реестра"
        ),
        "hosts_total": len({entry.host for entry in entries}),
        "limit": args.limit,
        "deadline_s": args.deadline_s,
        "deadline_hit": deadline_hit,
        "host_delay_ms": args.host_delay_ms,
        "concurrency": args.concurrency,
        "request_timeout_s": _REQUEST_TIMEOUT_S,
        "body_cap_bytes": _BODY_CAP_BYTES,
        "follow_redirects": True,
        "tls_verification": "включена всегда; провал TLS записан как результат замера",
        "retries": 0,
        "status_counts": dict(sorted(by_status.items())),
        "status_meanings": _STATUS_MEANINGS,
        "robots_verdict_meanings": _ROBOTS_VERDICT_MEANINGS,
        "boundaries": _BOUNDARIES,
        "python": platform.python_version(),
        "httpx": httpx.__version__,
        "feedparser": feedparser.__version__,
    }
    return {"meta": meta, "sources": [asdict(probe) for probe in ordered]}


def _print_summary(report: dict[str, Any]) -> None:
    meta = report["meta"]
    print(file=sys.stderr)
    print("=== Итог разведочного прогона ===", file=sys.stderr)
    for key in (
        "machine_sources_in_file",
        "stoplisted_skipped",
        "machine_sources_selected",
        "hosts_total",
        "elapsed_s",
        "deadline_hit",
    ):
        print(f"{key:<28} {meta[key]}", file=sys.stderr)
    for status, count in meta["status_counts"].items():
        print(f"{status:<28} {count}", file=sys.stderr)
    print(f"{'отчёт':<28} {meta['out_path']}", file=sys.stderr)


async def _async_main(args: ProbeArgs) -> None:
    settings = get_settings()
    selection = load_machine_sources(args.sources, args.limit)
    entries = selection.entries
    print(
        f"отобрано машинных источников: {len(entries)} из {selection.registry_total} записей "
        f"реестра (под правило отбора подпадают {selection.machine_total}); "
        f"хостов: {len({entry.host for entry in entries})}",
        file=sys.stderr,
        flush=True,
    )
    # Отсев печатается ПЕРЕД прогоном, а не только в отчёте: человек, ждущий 327
    # источников и увидевший 328 в конце, узнает о расхождении через час
    # хождения по чужой сети, а не на первой секунде.
    for skipped in selection.stoplisted:
        print(
            f"снят стоп-листом: {skipped.name} ({skipped.domain}, "
            f"решение {skipped.decided_on}) — {skipped.reason}",
            file=sys.stderr,
            flush=True,
        )

    started_at = datetime.now(UTC)
    ctx = ProbeContext(
        args=args,
        settings=settings,
        # Клиент собирается здесь, а не через `fetching.client.make_http_client`:
        # тот берёт таймаут из настроек, а условия замера не вправе молча
        # зависеть от локального .env (см. `_REQUEST_TIMEOUT_S`). `verify` не
        # трогается ни здесь, ни где-либо ещё — проверка сертификатов остаётся
        # включённой по умолчанию httpx.
        #
        # Пул вдвое шире `--concurrency` НЕ ослабляет ограничение: сколько
        # запросов одновременно в сети, решает семафор ниже. Запас нужен ровно
        # затем, чтобы задержавшееся keepalive-соединение к уже опрошенному
        # хосту не заставило следующий запрос ждать места в пуле: это ожидание
        # httpx считает `PoolTimeout`, и оно записалось бы в отчёт как отказ
        # источника — то есть наша собственная теснота стала бы «фактом» о
        # чужом сайте.
        client=httpx.AsyncClient(
            follow_redirects=True,
            timeout=_REQUEST_TIMEOUT_S,
            limits=httpx.Limits(
                max_connections=args.concurrency * 2,
                max_keepalive_connections=args.concurrency,
            ),
        ),
        in_flight=asyncio.Semaphore(args.concurrency),
        deadline=Deadline(args.deadline_s),
        results={},
        total=len(entries),
    )

    deadline_hit = False
    try:
        deadline_hit = await run_probe(entries, ctx)
    finally:
        # Отчёт пишется при любом исходе — в том числе после дедлайна и после
        # Ctrl+C: половина измерения, оставшаяся только в памяти убитого
        # процесса, равна отсутствию измерения.
        #
        # Всё в этом блоке до последней строки — СИНХРОННОЕ: `await` внутри
        # `finally` у отменяемой задачи может немедленно получить
        # `CancelledError` и до записи файла не дойти. Поэтому клиент
        # закрывается ПОСЛЕДНИМ, уже после того, как отчёт лежит на диске.
        _fill_unprobed(entries, ctx, deadline_hit)
        report = build_report(
            args=args,
            settings=settings,
            selection=selection,
            results=ctx.results,
            started_at=started_at,
            finished_at=datetime.now(UTC),
            deadline_hit=deadline_hit,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("w", encoding="utf-8") as fp:
            json.dump(report, fp, ensure_ascii=False, indent=2)
            fp.write("\n")
        _print_summary(report)
        await ctx.client.aclose()


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    try:
        asyncio.run(_async_main(args))
    except KeyboardInterrupt:
        print("прогон прерван с клавиатуры; отчёт записан по тому, что успело", file=sys.stderr)
        raise SystemExit(130) from None


if __name__ == "__main__":
    main()
