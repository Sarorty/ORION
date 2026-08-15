"""Прогон машинерии приёмки ЦЕЛИКОМ на смоделированной сети.

ЗАЧЕМ ЭТОТ ФАЙЛ СУЩЕСТВУЕТ. Приёмочный прогон по настоящей сети ходит к
шестидесяти чужим сайтам и идёт часами; решение о его запуске принимает
заказчик. Но машинерия — импорт реестра, импорт снимка подмножества, сверка
носителей, обход, сходимость, отчёт из трёх чисел — обязана быть доказана ДО
того, как кнопку нажмут, и доказана прогоном, а не чтением диффа. Здесь она и
доказывается: те же три скрипта, та же база, тот же конвейер, тот же воркер, —
но сеть смоделирована локальным сервером, а данные подменены модельными той же
СТРУКТУРЫ.

ЧТО ИМЕННО СМОДЕЛИРОВАНО, А ЧТО НАСТОЯЩЕЕ. Смоделированы ровно две вещи:
содержимое реестра предшественника и содержимое отчёта разведки (плюс выписка
для человека, построенная по ним). Всё остальное — настоящее: `import_registry`,
`import_reachable_subset`, `acceptance_run` запускаются ОТДЕЛЬНЫМИ ПРОЦЕССАМИ
теми же командами, что пойдут в бой, база — настоящий PostgreSQL с настоящими
миграциями, HTTP — настоящий сокет, настоящий `httpx`, настоящий `robots.txt`.
Подмены транспорта здесь нет намеренно: замощённый транспорт доказал бы, что
работает конвейер, но не что работает ЗАПУСК.

ПОЧЕМУ КАЖДЫЙ ИСТОЧНИК НА СВОЁМ АДРЕСЕ 127.0.0.x. Ворота вежливости ключуются
ПО ХОСТУ, и хост нормализованного адреса не включает порт. Модель на одном
127.0.0.1 с разными портами дала бы ОДИН хост на все источники — то есть
проверяла бы совсем не ту очередь, что настоящая. Разные адреса петли
(127.0.0.0/8 весь локальный в Linux) дают настоящие независимые ворота. В macOS
петля по умолчанию отвечает только на 127.0.0.1, поэтому этот прогон идёт в
контейнере — там же, где пойдёт настоящий.

ЧТО МОДЕЛЬ ВОСПРОИЗВОДИТ ИЗ НАСТОЯЩИХ ДАННЫХ:

* обе стороны отбора машинных источников (ленты, программные интерфейсы,
  листинги, запись с ОБОИМИ ключами сразу);
* все четыре класса отказа замера (запрет `robots.txt`, `robots.txt` с 5xx,
  403, 404) и пятый — отказ TLS;
* источник, чья точка входа разобралась, но не дала НИ ОДНОЙ записи. В
  настоящем подмножестве ленты с нулём записей нет ни одной (48 разобранных
  лент, медиана 15, минимум больше нуля), зато есть четыре источника, чья точка
  входа ответила 2xx и не дала списка вовсе: `Socket`, `SecureWorks`, `Sekoia`
  (объявлены лентами, отдали JSON и HTML) и `Industrial Cyber` (интерфейс,
  уведённый редиректом на заслон защиты от роботов). Модель воспроизводит
  ПОСЛЕДСТВИЕ — источник без строк в знаменателе, — а не их причину: точки
  входа, отдающей не то, чем она объявлена, в модели нет, и это записано
  в §10 методики как непройденное;
* страницу, отвечающую 404, и страницу за защитой от роботов — чтобы доля
  успешных скачиваний не была тривиальной единицей;
* страницу, отвечающую 503 ОДИН раз и 200 на повторе, — чтобы прогон
  ДОСИДЕЛ хвост растущих задержек, а не остановился на «очередь почти пуста»;
* ШТАТНЫЕ интерфейсы WordPress, отвечающие массивом с `date` и `date_gmt`,
  расходящимися на три часа: импорт реестра выдаёт им разделяемый набор правил
  по форме точки входа, поэтому в модели они РАБОТАЮТ и дают страницы — как и
  девять интерфейсов настоящего подмножества после того же импорта. Расхождение
  меток намеренное: возьми правила `date` вместо `date_gmt` — модель покажет
  сдвиг, а не совпадение;
* самодельный интерфейс, точка входа которого под набор не подходит: правил он
  не получает и падает ВИДИМО (`source_rules_failed`). Без него модель
  доказывала бы, что правила выдаются, но не что они выдаются разборчиво, и
  всеядное распознавание прошло бы её насквозь.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import uvicorn

SUBSET_LABEL = "модель"
FIRST_OCTET = 2
"""Модельные хосты идут с 127.0.0.2: 127.0.0.1 занят самим сервером и базой."""


@dataclass(frozen=True, slots=True)
class ModelPage:
    """Одна страница модельного источника."""

    path: str
    status: int = 200
    body: bytes | None = None
    headers: dict[str, str] = field(default_factory=dict)
    flaky_first_status: int | None = None
    """Код ПЕРВОГО ответа, если он отличается от последующих: 503 на первой
    попытке и 200 на второй заставляет задачу уйти в повтор с задержкой в
    минуту. Ради этой минуты модель и существует — она проверяет, что прогон
    досиживает хвост, а не объявляет очередь пустой."""


@dataclass(frozen=True, slots=True)
class ModelSource:
    """Модельный источник: строка реестра, запись отчёта разведки и поведение
    сервера — в одном месте, чтобы три носителя не разъехались уже в модели."""

    name: str
    octet: int
    kind: str
    """`feed` | `api` | `listing`."""
    reachable: bool
    entries: int = 0
    robots_body: str = "User-agent: *\nAllow: /\n"
    robots_status: int = 200
    probe_status: str = "ok"
    probe_response_status: int | None = 200
    probe_error: dict[str, str] | None = None
    document_reason: str = ""
    pages: tuple[ModelPage, ...] = ()
    custom_api_path: str | None = None
    """Путь интерфейса, НЕ подходящего под набор правил WordPress. `None` —
    штатный `/wp-json/wp/v2/posts`."""

    @property
    def host(self) -> str:
        return f"127.0.0.{self.octet}"

    @property
    def origin(self) -> str:
        # Именно `https` и именно без порта. Ворота вежливости запрашивают
        # `https://{host}/robots.txt` ЖЁСТКО (`fetching/robots.py`, `_read`):
        # ни схема, ни порт из адреса точки входа туда не переезжают. Модель на
        # `http://127.0.0.2:8099` получила бы на robots отказ соединения, то
        # есть полный запрет по RFC 9309 §2.3.1.4 — и проверяла бы, как
        # конвейер не ходит никуда.
        return f"https://{self.host}"

    @property
    def entry_point(self) -> str:
        if self.kind == "feed":
            return f"{self.origin}/feed.xml"
        if self.kind == "api":
            return f"{self.origin}{self.custom_api_path or '/wp-json/wp/v2/posts'}"
        return f"{self.origin}/blog"


def _article(title: str, number: int) -> bytes:
    """Настоящая по структуре статья: заголовок, дата, несколько абзацев.

    Пустая страница классифицировалась бы как `not_an_article`, и модель
    измеряла бы разбор пустоты вместо загрузки.
    """
    paragraphs = "\n".join(
        f"<p>Абзац {index} модельной публикации «{title}». "
        "Текст существует, чтобы классификатор тела видел статью, а не заглушку. "
        "Повторяется ровно столько раз, сколько нужно для правдоподобного объёма.</p>"
        for index in range(1, 9)
    )
    return (
        "<!doctype html><html lang='ru'><head><meta charset='utf-8'>"
        f"<title>{title} · модельный источник</title></head><body><article>"
        f"<h1>{title}</h1><time datetime='2026-08-1{number % 9}'>12 августа 2026</time>"
        f"{paragraphs}</article></body></html>"
    ).encode()


def _not_found_page() -> bytes:
    return (
        b"<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        b"<title>404 Not Found</title></head><body><h1>Not Found</h1>"
        b"<p>The requested page does not exist.</p></body></html>"
    )


def _bot_protection_page() -> bytes:
    return (
        b"<!doctype html><html><head><meta charset='utf-8'>"
        b"<title>Just a moment...</title></head><body>"
        b"<h1>Checking your browser before accessing the site.</h1>"
        b"<p>Enable JavaScript and cookies to continue.</p></body></html>"
    )


def build_model_sources() -> list[ModelSource]:
    """Состав модели. Числа здесь — ЕДИНСТВЕННЫЙ источник правды для всех трёх
    носителей: реестра, отчёта и выписки."""
    sources: list[ModelSource] = []
    octet = FIRST_OCTET

    # --- Достижимые ленты ---
    # Лента с четырьмя целыми страницами: чистый числитель.
    sources.append(
        ModelSource(
            name="Модель · лента целиком",
            octet=octet,
            kind="feed",
            reachable=True,
            entries=4,
            pages=tuple(
                ModelPage(f"/articles/{i}.html", body=_article(f"Целая статья {i}", i))
                for i in range(1, 5)
            ),
        )
    )
    octet += 1
    # Лента, у которой одна страница отвечает 404: настоящая неудача в числителе.
    sources.append(
        ModelSource(
            name="Модель · лента с мёртвой ссылкой",
            octet=octet,
            kind="feed",
            reachable=True,
            entries=3,
            pages=(
                ModelPage("/articles/1.html", body=_article("Живая статья", 1)),
                ModelPage("/articles/2.html", status=404, body=_not_found_page()),
                ModelPage("/articles/3.html", body=_article("Ещё живая статья", 3)),
            ),
        )
    )
    octet += 1
    # Лента с одной страницей, отвечающей 503 ОДИН раз: хвост повтора.
    sources.append(
        ModelSource(
            name="Модель · лента с временным отказом",
            octet=octet,
            kind="feed",
            reachable=True,
            entries=2,
            pages=(
                ModelPage("/articles/1.html", body=_article("Обычная статья", 1)),
                ModelPage(
                    "/articles/2.html",
                    body=_article("Статья, доступная со второй попытки", 2),
                    flaky_first_status=503,
                ),
            ),
        )
    )
    octet += 1
    # Лента с защитой от роботов на одной странице.
    sources.append(
        ModelSource(
            name="Модель · лента с защитой от роботов",
            octet=octet,
            kind="feed",
            reachable=True,
            entries=2,
            pages=(
                ModelPage("/articles/1.html", body=_article("Доступная статья", 1)),
                ModelPage(
                    "/articles/2.html",
                    status=403,
                    body=_bot_protection_page(),
                    headers={"cf-mitigated": "managed_challenge"},
                ),
            ),
        )
    )
    octet += 1
    # ЛЕНТА БЕЗ ЗАПИСЕЙ: источник доступен, список разобрался, публикаций нет.
    # Ни строки ни в числитель, ни в знаменатель, и в покрытии подмножества —
    # «обойден, но без страниц».
    #
    # В настоящем подмножестве такой ленты НЕТ НИ ОДНОЙ (48 разобранных лент,
    # минимум записей больше нуля). Здесь она стоит не как копия реальности, а
    # как способ получить в модели то же ПОСЛЕДСТВИЕ, каким там оборачиваются
    # четыре источника с точкой входа, не отдавшей списка вовсе (§8.2
    # методики). Причину — точку входа, отдающую не то, чем объявлена, — модель
    # не воспроизводит, и это названо непройденным в §10.
    sources.append(
        ModelSource(
            name="Модель · пустая лента",
            octet=octet,
            kind="feed",
            reachable=True,
            entries=0,
        )
    )
    octet += 1

    # --- Достижимые программные интерфейсы ---
    # ЧЕТЫРЕ ШТАТНЫХ WORDPRESS REST. Импорт реестра выдаёт им разделяемый набор
    # правил разбора по форме точки входа (`/wp-json/wp/v2/posts`), поэтому
    # здесь они РАБОТАЮТ и дают страницы — как и все девять интерфейсов
    # настоящего подмножества после того же импорта. Ответ отдаётся в форме,
    # записанной разведкой: массив в корне, `link`, `title.rendered`, `date` и
    # `date_gmt`.
    for index in range(4):
        sources.append(
            ModelSource(
                name=f"Модель · интерфейс WordPress {index + 1}",
                octet=octet,
                kind="api",
                reachable=True,
                entries=3,
                pages=tuple(
                    # У ПЕРВОГО интерфейса одна страница отвечает 404 — иначе
                    # доля успешных скачиваний в модели становится больше
                    # порога, и модель перестаёт проходить ветку «порог не
                    # взят, код выхода 3». Ветка эта интереснее нулевой: она
                    # доказывает, что прогон печатает число, не притворяясь
                    # успешным, и что несданный порог отличим от сбоя.
                    ModelPage(
                        f"/articles/{page}.html",
                        status=404 if (index == 0 and page == 2) else 200,
                        body=_not_found_page()
                        if (index == 0 and page == 2)
                        else _article(f"Запись интерфейса {page}", page),
                    )
                    for page in range(1, 4)
                ),
            )
        )
        octet += 1
    # ПЯТЫЙ — САМОДЕЛЬНЫЙ, и он здесь ради обратной половины правила: точка
    # входа, не подходящая под набор, правил НЕ получает и падает ВИДИМО
    # (`source_rules_failed`), а не получает угаданный набор. Без него модель
    # доказывала бы только то, что правила выдаются, но не то, что они выдаются
    # разборчиво — а всеядное распознавание прошло бы её насквозь.
    sources.append(
        ModelSource(
            name="Модель · самодельный интерфейс",
            octet=octet,
            kind="api",
            reachable=True,
            entries=3,
            custom_api_path="/api/posts",
        )
    )
    octet += 1

    # --- Недостижимые: все пять классов отказа замера ---
    sources.append(
        ModelSource(
            name="Модель · запрещён robots.txt",
            octet=octet,
            kind="feed",
            reachable=False,
            robots_body="User-agent: *\nDisallow: /feed.xml\n",
            probe_status="skipped_by_robots",
            probe_response_status=None,
            document_reason="`robots.txt` запрещает точку входа",
        )
    )
    octet += 1
    sources.append(
        ModelSource(
            name="Модель · robots.txt ответил 503",
            octet=octet,
            kind="feed",
            reachable=False,
            robots_status=503,
            probe_status="skipped_robots_unavailable",
            probe_response_status=None,
            document_reason="`robots.txt` ответил 503 — RFC 9309 §2.3.1.4 требует полного запрета",
        )
    )
    octet += 1
    sources.append(
        ModelSource(
            name="Модель · точка входа отдаёт 403",
            octet=octet,
            kind="feed",
            reachable=False,
            probe_response_status=403,
            document_reason="точка входа ответила 403 — защита от роботов",
        )
    )
    octet += 1
    sources.append(
        ModelSource(
            name="Модель · точка входа отдаёт 404",
            octet=octet,
            kind="api",
            reachable=False,
            probe_response_status=404,
            document_reason="точка входа ответила 404 — адрес мёртв",
        )
    )
    octet += 1
    sources.append(
        ModelSource(
            name="Модель · сертификат не проверяется",
            octet=octet,
            kind="feed",
            reachable=False,
            probe_status="host_unreachable",
            probe_response_status=None,
            probe_error={
                "kind": "tls_certificate_invalid",
                "message": "unable to get local issuer certificate",
            },
            document_reason="сертификат не проверяется: `unable to get local issuer certificate`",
        )
    )
    octet += 1

    # --- Листинги: не машинные, в импорт не идут ---
    for index in range(3):
        sources.append(
            ModelSource(
                name=f"Модель · листинг {index + 1}",
                octet=octet,
                kind="listing",
                reachable=False,
                probe_status="not_probed",
            )
        )
        octet += 1
    return sources


def _is_machine(source: ModelSource) -> bool:
    return source.kind in {"feed", "api"}


def build_registry(sources: Sequence[ModelSource]) -> dict[str, Any]:
    """Реестр в форме предшественника: те же ключи, та же необязательность.

    Запись «Модель · лента целиком» несёт И `rss`, И `api` — как `ReversingLabs`
    и `Fox-IT Blog` в настоящем файле: отбор обязан посчитать её один раз, а
    точку входа взять из `rss`.
    """
    records: list[dict[str, Any]] = []
    for index, source in enumerate(sources):
        record: dict[str, Any] = {
            "name": source.name,
            "url": source.origin,
            "enabled": True,
            "lang": "ru",
            "priority": 1,
        }
        if source.kind == "feed":
            record["rss"] = source.entry_point
            record["type"] = "rss"
            record["date_source"] = "pubDate"
            record["date_format"] = "rfc2822"
            if index == 0:
                # Обе точки входа сразу — проверка порядка отбора.
                record["api"] = f"{source.origin}/wp-json/wp/v2/posts"
                record["type"] = "api"
        elif source.kind == "api":
            record["api"] = source.entry_point
            record["type"] = "api"
            record["date_source"] = "date"
            record["date_format"] = "iso"
        else:
            record["type"] = "html"
        if index == 1:
            record["note"] = "No connection(VPN)"
            record["lang"] = ""
        records.append(record)
    return {"sources": records}


def build_report(sources: Sequence[ModelSource]) -> dict[str, Any]:
    """Отчёт разведки в форме `docs/разведка-источников.json`."""
    machine = [source for source in sources if _is_machine(source)]
    records: list[dict[str, Any]] = []
    for index, source in enumerate(machine):
        response: dict[str, Any] | None = None
        if source.probe_status == "ok":
            response = {
                "status": source.probe_response_status,
                "final_url": source.entry_point,
                "final_host": source.host,
                "redirects": 0,
                "offsite_redirect": False,
                "content_type": "application/xml",
                "content_length_header": 1024,
                "bytes_read": 1024,
                "truncated": False,
                "has_etag": False,
                "etag": None,
                "has_last_modified": False,
                "last_modified": None,
                "headers_ms": 3,
                "elapsed_ms": 5,
            }
        verdict = "allowed"
        if source.probe_status == "skipped_by_robots":
            verdict = "disallowed"
        elif source.probe_status == "skipped_robots_unavailable":
            verdict = "robots_unavailable"
        elif source.probe_status == "host_unreachable":
            verdict = "robots_request_failed"
        records.append(
            {
                "entry": {
                    "index": index,
                    "name": source.name,
                    "registry_type": "rss" if source.kind == "feed" else "api",
                    "entry_point": source.entry_point,
                    "entry_point_field": "rss" if source.kind == "feed" else "api",
                    "host": source.host,
                    "origin": source.origin,
                    "lang": "ru",
                    "priority": 1,
                    "note": None,
                    "enabled": True,
                },
                "status": source.probe_status,
                "robots": {
                    "url": f"{source.origin}/robots.txt",
                    "verdict": verdict,
                    "entry_point_allowed": verdict == "allowed",
                    "status": source.robots_status,
                    "crawl_delay_s": None,
                    "sitemaps": [],
                    "parse_error": None,
                    "error": None,
                },
                "response": response,
                "error": source.probe_error,
                "feed": (
                    {
                        "version": "atom10",
                        "bozo": False,
                        "entries_total": source.entries,
                        "entries_usable": source.entries,
                        "entries_skipped": 0,
                        "entries_with_date": source.entries,
                        "date_share": 1.0,
                    }
                    if source.kind == "feed" and source.probe_status == "ok"
                    else None
                ),
                "json_body": None,
                "xml_root_tag": "feed" if source.kind == "feed" else None,
            }
        )
    return {
        "meta": {
            "script": "model_acceptance_run.py",
            "purpose": "Модельный отчёт разведки: та же структура, другие данные.",
            "started_at_utc": "2026-08-12T15:17:42.482558+00:00",
            "finished_at_utc": "2026-08-12T15:18:18.179171+00:00",
            "vantage": (
                "Замер СМОДЕЛИРОВАН локальным сервером на петле. Это не измерение "
                "достижимости чего бы то ни было, а проверка машинерии приёмки."
            ),
            "user_agent": "ORION-Aggregator/0.1 (+https://orion.example/bot; abuse@orion.example)",
            "registry_records_total": len(sources),
            "machine_sources_selected": len(machine),
            "machine_source_rule": (
                "запись реестра, у которой есть ключ 'rss' или ключ 'api', либо "
                "type == 'sitemap'; точка входа — rss, иначе api, иначе url"
            ),
            "host_delay_ms": 2000,
            "concurrency": 4,
            "request_timeout_s": 20.0,
            "tls_verification": "включена всегда; провал TLS записан как результат замера",
            "retries": 0,
        },
        "sources": records,
    }


_FEED_WORD = {1: "лента", 2: "ленты", 3: "ленты", 4: "ленты"}
_API_WORD = {1: "программный интерфейс", 2: "программных интерфейса"}


def _feeds_phrase(count: int) -> str:
    return f"{count} {_FEED_WORD.get(count, 'лент')}"


def _apis_phrase(count: int) -> str:
    return f"{count} {_API_WORD.get(count, 'программных интерфейсов')}"


def build_document(sources: Sequence[ModelSource]) -> str:
    """Выписка для человека — ТОЙ ЖЕ формы, что `docs/достижимое-подмножество.md`.

    Форма важна не для красоты: сверку носителей делает разбор настоящего
    документа, и модель проверяет его именно тем, что он обязан разобрать
    ДРУГИЕ числа в тех же оборотах. Разбор, вцепившийся в «51 лента», на модели
    упадёт — и это правильный исход, а не помеха.
    """
    machine = [source for source in sources if _is_machine(source)]
    reachable = [source for source in machine if source.reachable]
    feeds = sum(1 for source in reachable if source.kind == "feed")
    apis = sum(1 for source in reachable if source.kind == "api")
    hosts = len({source.host for source in reachable})
    rejected = [source for source in machine if not source.reachable]
    rows = "\n".join(f"| {source.name} | {source.document_reason} |" for source in rejected)
    return f"""# Достижимое подмножество источников (МОДЕЛЬ)

**Замер:** смоделирован · **Инструмент:** `scripts/model_acceptance_run.py`

Это НЕ приёмочный артефакт и не описывает ни одного настоящего источника.
Документ построен по модельным данным, чтобы прогнать машинерию приёмки целиком.

## Результат

Из {len(sources)} записей реестра **{len(machine)} машинных** — те, у кого объявлена
лента или программный интерфейс либо тип «карта сайта». Остальные
{len(sources) - len(machine)} — страницы-разделы, их обход относится к этапу 5.

**Достижимое подмножество — {len(reachable)} источников:** {_feeds_phrase(feeds)} и
{_apis_phrase(apis)}, на **{hosts}** различных хостах.

## Критерий

Источник входит в подмножество, если выполнены оба условия:

1. `robots.txt` хоста не запрещает нашему представлению его точку входа;
2. точка входа ответила кодом 2xx.

## Кто не вошёл и почему

| Источник | Причина |
|---|---|
{rows}
"""


# ---------------------------------------------------------------------------
# Модельный сервер
# ---------------------------------------------------------------------------


class ModelServer:
    """ASGI-приложение, отвечающее за все модельные хосты сразу.

    Один сокет на `0.0.0.0`, а разные источники различаются заголовком `Host` —
    так модель обходится одним процессом, оставаясь при этом множеством хостов
    для ворот вежливости.
    """

    def __init__(self, sources: Sequence[ModelSource]) -> None:
        self._by_host = {source.host: source for source in sources}
        self.hits: dict[tuple[str, str], int] = {}
        self._lock = threading.Lock()

    def _count(self, host: str, path: str) -> int:
        with self._lock:
            key = (host, path)
            self.hits[key] = self.hits.get(key, 0) + 1
            return self.hits[key]

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        assert scope["type"] == "http"
        headers = {key.decode(): value.decode() for key, value in scope["headers"]}
        host = headers.get("host", "").split(":")[0]
        path: str = scope["path"]
        status, body, content_type = self._respond(host, path)
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", content_type.encode()),
                    (b"content-length", str(len(body)).encode()),
                ]
                + self._extra_headers(host, path),
            }
        )
        await send({"type": "http.response.body", "body": body})

    def _extra_headers(self, host: str, path: str) -> list[tuple[bytes, bytes]]:
        source = self._by_host.get(host)
        if source is None:
            return []
        for page in source.pages:
            if page.path == path:
                return [(k.encode(), v.encode()) for k, v in page.headers.items()]
        return []

    def _respond(self, host: str, path: str) -> tuple[int, bytes, str]:
        # Считается КАЖДОЕ обращение, а не только к страницам: по этой таблице
        # видно, что `robots.txt` спрашивался ровно один раз на хост (кэш ворот
        # работает) и что к недостижимым источникам прогон не ходил вовсе.
        seen = self._count(host, path)
        source = self._by_host.get(host)
        if source is None:
            return 404, b"unknown model host", "text/plain; charset=utf-8"
        if path == "/robots.txt":
            if source.robots_status != 200:
                return source.robots_status, b"service unavailable", "text/plain"
            return 200, source.robots_body.encode(), "text/plain; charset=utf-8"
        if path == "/feed.xml":
            return 200, self._feed(source), "application/atom+xml; charset=utf-8"
        if source.kind == "api" and path == source.entry_point.removeprefix(source.origin):
            # Самодельный интерфейс отвечает ТЕМ ЖЕ телом: он падает не на
            # содержимом, а на отсутствии правил разбора, и модель обязана
            # различать эти два отказа.
            return 200, self._api(source), "application/json; charset=utf-8"
        for page in source.pages:
            if page.path != path:
                continue
            if page.flaky_first_status is not None and seen == 1:
                return page.flaky_first_status, b"temporarily unavailable", "text/plain"
            return page.status, page.body or b"", "text/html; charset=utf-8"
        return 404, _not_found_page(), "text/html; charset=utf-8"

    def _feed(self, source: ModelSource) -> bytes:
        items = "".join(
            f"<entry><title>Статья {index + 1} · {source.name}</title>"
            f"<link href='{source.origin}/articles/{index + 1}.html' rel='alternate'/>"
            f"<id>{source.origin}/articles/{index + 1}.html</id>"
            f"<published>2026-08-1{index % 9}T09:00:00Z</published>"
            f"<updated>2026-08-1{index % 9}T09:00:00Z</updated></entry>"
            for index in range(source.entries)
        )
        return (
            "<?xml version='1.0' encoding='UTF-8'?>"
            "<feed xmlns='http://www.w3.org/2005/Atom'>"
            f"<title>{source.name}</title><id>{source.entry_point}</id>"
            "<updated>2026-08-12T09:00:00Z</updated>"
            f"{items}</feed>"
        ).encode()

    def _api(self, source: ModelSource) -> bytes:
        """Ответ в форме WordPress REST — ровно той, что отдают восемь из девяти
        интерфейсов настоящего подмножества (разведка записала `top_level:
        "array"`, `count: 10`).

        ДВЕ МЕТКИ ВРЕМЕНИ, И ОБЕ НАИВНЫЕ, как у настоящего WordPress: `date` —
        в часовом поясе сайта, `date_gmt` — по Гринвичу. Они СПЕЦИАЛЬНО
        расходятся на три часа: правила разбора берут `date_gmt`, и если
        когда-нибудь возьмут `date`, модель покажет сдвиг, а не совпадение.
        """
        posts = [
            {
                "id": index + 1,
                "date": f"2026-08-1{index % 9}T12:00:00",
                "date_gmt": f"2026-08-1{index % 9}T09:00:00",
                "link": f"{source.origin}/articles/{index + 1}.html",
                "title": {"rendered": f"Запись {index + 1} · {source.name}"},
            }
            for index in range(source.entries)
        ]
        return json.dumps(posts, ensure_ascii=False).encode()


def _loopback_alias_available(octet: int) -> bool:
    """Отвечает ли петля на 127.0.0.{octet}. В Linux — да для всей 127.0.0.0/8;
    в macOS — только для 127.0.0.1, и модель там не пойдёт."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind((f"127.0.0.{octet}", 0))
        return True
    except OSError:
        return False
    finally:
        probe.close()


HTTPS_PORT = 443
"""Только 443 и никакой другой.

Ворота вежливости строят адрес `robots.txt` как `https://{host}/robots.txt` —
без порта. Модель на любом другом порту получила бы на `robots.txt` отказ
соединения, то есть полный запрет по RFC 9309 §2.3.1.4, и прогон честно не
пошёл бы никуда. Порт здесь не настройка, а следствие прод-кода.
"""


def issue_model_certificate(workdir: Path, sources: Sequence[ModelSource]) -> tuple[Path, Path]:
    """Самоподписанный сертификат на все модельные адреса петли.

    ЗАЧЕМ ВООБЩЕ TLS В МОДЕЛИ. Незачем — если бы прод-код спрашивал
    `robots.txt` по той же схеме, что и точку входа. Он спрашивает по `https`
    всегда, поэтому модель без TLS проверяла бы не обход, а отказ обхода.

    ДОВЕРИЕ ВНОСИТСЯ ОКРУЖЕНИЕМ, А НЕ ПРАВКОЙ КОДА. `httpx` 0.28 при
    `trust_env=True` (умолчание нашей фабрики клиента) читает `SSL_CERT_FILE` и
    строит контекст от него вместо связки certifi. Значит модельному прогону
    достаточно переменной окружения: ни `verify=False`, ни подмены фабрики
    клиента, ни правки `RobotsGate` не требуется — проверка сертификата
    остаётся ВКЛЮЧЕННОЙ, просто доверенный корень другой.

    Сертификат самоподписанный и одновременно свой собственный корень
    (`CA:TRUE`): один файл и как предъявляемый сервером, и как доверяемый
    клиентом. Срок — сутки: он не должен пережить прогон.
    """
    cert = workdir / "model-ca.pem"
    key = workdir / "model-ca.key"
    addresses = ",".join(f"IP:{source.host}" for source in sources)
    completed = subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-subj",
            "/CN=ORION model network",
            "-addext",
            f"subjectAltName=IP:127.0.0.1,{addresses}",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
        ],
        check=False,
        capture_output=True,
    )
    if completed.returncode != 0 or not cert.exists():
        raise RuntimeError(
            "не удалось выписать модельный сертификат (нужен openssl в образе): "
            + completed.stderr.decode(errors="replace")[-500:]
        )
    return cert, key


# ---------------------------------------------------------------------------
# Прогон
# ---------------------------------------------------------------------------


def run_step(
    title: str,
    command: list[str],
    *,
    expect: Sequence[int] = (0,),
    env: dict[str, str] | None = None,
) -> int:
    print("\n" + "#" * 78)
    print(f"# {title}")
    print(f"# $ {' '.join(command)}")
    print("#" * 78, flush=True)
    completed = subprocess.run(command, check=False, env=env)
    print(f"[код выхода: {completed.returncode}]", flush=True)
    if completed.returncode not in expect:
        print(
            f"ШАГ «{title}» ЗАВЕРШИЛСЯ КОДОМ {completed.returncode}, "
            f"ожидался один из {list(expect)}.",
            file=sys.stderr,
        )
    return completed.returncode


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python scripts/model_acceptance_run.py",
        description="Прогон машинерии приёмки целиком на смоделированной сети.",
    )
    parser.add_argument("--workdir", type=Path, default=Path("var/model-acceptance"))
    parser.add_argument("--max-duration", default="20m")
    parser.add_argument(
        "--max-attempts", type=int, default=3, help="ORION_TASK_MAX_ATTEMPTS модели"
    )
    args = parser.parse_args(argv)

    sources = build_model_sources()
    if not _loopback_alias_available(sources[-1].octet):
        print(
            f"Петля не отвечает на 127.0.0.{sources[-1].octet}: модель требует "
            "всей 127.0.0.0/8 (Linux). Запускай в контейнере.",
            file=sys.stderr,
        )
        return 1

    workdir: Path = args.workdir
    workdir.mkdir(parents=True, exist_ok=True)
    registry_path = workdir / "модельный-реестр.json"
    report_path = workdir / "модельная-разведка.json"
    document_path = workdir / "модельное-подмножество.md"
    json_out = workdir / "отчёт-приёмки.json"

    registry_path.write_text(
        json.dumps(build_registry(sources), ensure_ascii=False, indent=1), encoding="utf-8"
    )
    report_path.write_text(
        json.dumps(build_report(sources), ensure_ascii=False, indent=1), encoding="utf-8"
    )
    document_path.write_text(build_document(sources), encoding="utf-8")

    machine = [source for source in sources if _is_machine(source)]
    reachable = [source for source in machine if source.reachable]
    print("Модель построена:")
    print(f"    записей реестра:      {len(sources)}")
    print(f"    машинных:             {len(machine)}")
    print(f"    достижимых:           {len(reachable)}")
    print(f"    каталог:              {workdir}")

    certificate, private_key = issue_model_certificate(workdir, sources)
    server = ModelServer(sources)
    config = uvicorn.Config(
        server,
        host="0.0.0.0",
        port=HTTPS_PORT,
        log_level="warning",
        access_log=False,
        ssl_certfile=str(certificate),
        ssl_keyfile=str(private_key),
    )
    running = uvicorn.Server(config)
    thread = threading.Thread(target=running.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 30
    while not running.started and time.monotonic() < deadline:
        time.sleep(0.05)
    if not running.started:
        print("Модельный сервер не поднялся.", file=sys.stderr)
        return 1
    print(f"    модельный сервер:     0.0.0.0:{HTTPS_PORT} (TLS, {certificate})")

    python = sys.executable
    scripts = Path(__file__).resolve().parent
    # Доверие модельному корню — окружением дочерних процессов, а не правкой
    # кода. Проверка сертификата при этом остаётся включённой.
    child_env = dict(
        os.environ,
        SSL_CERT_FILE=str(certificate),
        # Модельная сеть ЖИВЁТ НА ПЕТЛЕ, а сторож адреса назначения
        # (`fetching.client.PrivateAddressGuard`) отвергает `127.0.0.x` до
        # подключения — без этой строки модель получила бы `source_unreachable`
        # на всех шестидесяти источниках и «доказала» бы работоспособность
        # машинерии нулями. Разрешение стоит ЗДЕСЬ, в окружении дочерних
        # процессов, а не в коде: боевой прогон идёт с умолчанием `false`, и
        # разница между ним и моделью обязана быть видна одной строкой.
        ORION_ALLOW_PRIVATE_ADDRESSES="true",
        # Число попыток срезано с боевых пяти до трёх. Хвост растущих задержек при пяти
        # попытках — 60+120+240+480 = 900 секунд, то есть модельный прогон
        # пятнадцать минут ждал бы того, что доказывается двумя шагами:
        # `next_ready_at` в задержке не `None`, и прогон её досиживает.
        # Механизм от количества шагов не зависит, а стоимость проверки —
        # зависит. Три попытки дают хвост 60+120 = 180 секунд и при этом
        # оставляют на месте оба интересных случая: страница, ожившая со
        # второй попытки, и задача, умершая по исчерпании попыток.
        ORION_TASK_MAX_ATTEMPTS=str(args.max_attempts),
    )
    started = dt.datetime.now(dt.UTC)
    failures: list[str] = []
    try:
        if run_step(
            "ШАГ 1. Импорт реестра",
            [
                python,
                str(scripts / "import_registry.py"),
                "--input",
                str(registry_path),
                "--expect-machine",
                str(len(machine)),
            ],
            env=child_env,
        ):
            failures.append("импорт реестра")
        if run_step(
            "ШАГ 2. Повторный импорт реестра — доказательство идемпотентности",
            [
                python,
                str(scripts / "import_registry.py"),
                "--input",
                str(registry_path),
                "--expect-machine",
                str(len(machine)),
            ],
            env=child_env,
        ):
            failures.append("повторный импорт реестра")
        if run_step(
            "ШАГ 3. Импорт снимка подмножества и сверка трёх носителей",
            [
                python,
                str(scripts / "import_reachable_subset.py"),
                "--label",
                SUBSET_LABEL,
                "--report",
                str(report_path),
                "--document",
                str(document_path),
            ],
            env=child_env,
        ):
            failures.append("импорт снимка")
        if (
            run_step(
                "ШАГ 4. Повторный импорт снимка — метка занята, снимок неизменяем",
                [
                    python,
                    str(scripts / "import_reachable_subset.py"),
                    "--label",
                    SUBSET_LABEL,
                    "--report",
                    str(report_path),
                    "--document",
                    str(document_path),
                ],
                expect=(1,),
                env=child_env,
            )
            == 0
        ):
            failures.append("повторный импорт снимка НЕ отказал")
        code = run_step(
            "ШАГ 5. Приёмочный прогон",
            [
                python,
                str(scripts / "acceptance_run.py"),
                "--subset",
                SUBSET_LABEL,
                "--document",
                str(document_path),
                "--max-duration",
                args.max_duration,
                "--rss-interval-s",
                "10",
                "--json-out",
                str(json_out),
            ],
            expect=(0, 3),
            env=child_env,
        )
        if code not in (0, 3):
            failures.append("приёмочный прогон")
    finally:
        running.should_exit = True
        thread.join(timeout=10)

    elapsed = (dt.datetime.now(dt.UTC) - started).total_seconds()
    print("\n" + "=" * 78)
    print(f"МОДЕЛЬНЫЙ ПРОГОН ЗАВЕРШЁН ЗА {elapsed:.1f} с")
    print("=" * 78)
    print("Обращения к модельному серверу (хост, путь, раз):")
    for (host, path), count in sorted(server.hits.items()):
        print(f"    {host:<12} {path:<28} {count}")
    if failures:
        print("\nНЕУДАЧНЫЕ ШАГИ: " + ", ".join(failures), file=sys.stderr)
        return 1
    print("\nВсе шаги машинерии отработали.")
    return 0


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    raise SystemExit(main())
