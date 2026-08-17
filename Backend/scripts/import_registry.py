"""Импорт реестра источников в таблицу `sources`.

Это ИНСТРУМЕНТ ПРИЁМКИ, а не часть конвейера: он читает один файл
(`registry/sources.json`, ЧАСТЬ РЕПОЗИТОРИЯ) и заводит в базе строки для тех
источников, которые вообще можно обходить машинно. В файле 372 записи: 116 —
реестр предшественника, 256 — добавлены 17.08.2026 из выгрузки ветки BD.
Машинных записей 328 (72 предшественника + все 256 расширения — они все
машинные), листингов (`type == "html"`) 44, все — из предшественника.
Запускается руками, повторный запуск безопасен.

РЕЕСТР — ЧАСТЬ РЕПОЗИТОРИЯ, А НЕ ВНЕШНИЙ КАТАЛОГ. До 17.08.2026 файл жил в
домашнем каталоге куратора, вне репозитория (чужие данные предшественника, в
git не ехали): `--input` был обязателен, а сторож состава пропускался в CI по
отсутствию файла (история — `tests/bootstrap/test_import_registry.py`, раздел
7, до правки от 17.08.2026; буквальный путь того каталога, если он нужен, —
там же, раздел 12). Теперь путь по умолчанию — `DEFAULT_REGISTRY_PATH`
(`registry/sources.json`, вычислен от расположения ЭТОГО файла, а не
абсолютным путём одной машины); `--input` остаётся аргументом ДЛЯ ОТКЛОНЕНИЯ
от умолчания (боевой прогон исторической приёмки этапа 1 монтировал файл
докером под `/data/...`, см. README), а не обязательным на каждый запуск.

О ПОЛЯХ РИТМА (`crawl_interval_s`, `median_publish_interval_s`) У 256 НОВЫХ
ЗАПИСЕЙ. Выгрузка BD измеряла оба поля, но проверка показала, что
`crawl_interval_s` там — не измерение, а копия расписания обхода: у 141
записи из 270, где заполнены оба поля, он побитово равен
`median_publish_interval_s`, а у оставшихся 129 из тех же 270 принимает ровно
одно из двух круглых значений — 604800 с (неделя, 90 записей) или 3600 с (час,
39 записей), то есть тоже расписание, просто из другого набора чисел. Заказчик
решил поля ритма не переносить, а оставить пустыми до честного измерения:
формат предшественника (`ENTRY_POINT_FIELDS`, ниже) их не несёт вовсе, поэтому
`реестр-к-импорту.json` → `registry/sources.json` эти поля не содержит, и
после импорта у всех 256 новых записей `crawl_interval_s` — общее умолчание
(см. `CRAWL_INTERVAL_S` ниже, как и у всех остальных источников), а
`median_publish_interval_s` — `NULL`: не чужое число и не наша догадка.

ЧТО ТАКОЕ МАШИННЫЙ ИСТОЧНИК. Запись, у которой объявлена лента (`rss`) или
программный интерфейс (`api`), либо тип которой — карта сайта
(`type == "sitemap"`). Правило записано ровно так же, как в разведочном
прогоне (`scripts/probe_sources.py`), и это существенно: снимок достижимого
подмножества снят по ТОМУ ЖЕ отбору, и если реестр в базе соберётся по
другому правилу, снимок перестанет описывать реестр. Остальные 44 записи —
листинги (`type == "html"`): страницы-разделы, обход которых появится на
этапе 5. Они не отбрасываются молча, а перечисляются в протоколе как
пропущенные с причиной.

ТОЧКА ВХОДА И ТИП. Точка входа берётся в порядке `rss` → `api` → `url`, и тип
источника определяется ПОЛЕМ, давшим точку входа, а не полем `type` записи:
`rss` → FEED, `api` → API, `url` → SITEMAP. Две записи («ReversingLabs»,
«Fox-IT Blog») объявляют СРАЗУ и `rss`, и `api`, а `type` у них — `api`;
собирать мы будем ленту, поэтому тип у них FEED. Каждый источник входит в
реестр РОВНО ОДИН раз: два адреса одного сайта — это не два источника.
Расхождение между заявленным `type` и типом по точке входа не прячется, а
называется в протоколе отдельной строкой.

ЧТО НЕ ПЕРЕНОСИТСЯ И ПОЧЕМУ (полный разбор — в `DROPPED_FIELD_REASONS`).
Короткая версия: `enabled` у всех 116 записей стоит `true`, включая пять
помеченных «нет связи» и восемнадцать, стабильно отдававших отказ, — это
описание поломки, а не факт о источнике; `priority`, `quality_score`,
`avg_score` — непроверенные нами оценки; `note` — справка; `category` у
единственной записи имеет значение, которого нет в нашем словаре; `timeout`
переносить некуда, таймаут у нас общий. Ни одно из этих полей не теряется
молча: каждое названо в протоколе вместе с причиной.

ОТКАЗ ВМЕСТО ДОГАДКИ. Адрес (домашний или точки входа), который не проходит
`normalize_url`, — отказ импорта ЦЕЛИКОМ: не «запись как есть», не «пропустим
одну строку». То же для двух записей, чьи домашние адреса нормализуются в
одно и то же значение: `home_url_normalized` уникален, и такая пара — дефект
реестра, а не повод молча оставить одну из них. Проверка идёт ДО первой
вставки, поэтому в базу при отказе не попадает ничего, включая хорошие
записи, шедшие до битой.

ПРАВИЛА РАЗБОРА ИНТЕРФЕЙСА: ОДИН НАБОР НА ВСЕХ, ВЫДАВАЕМЫЙ ПО ФОРМЕ АДРЕСА.
Сырых полей предшественника (`date_source`, `date_format`, …) сборщику
`ApiCollector` мало: он читает раздел `api` с путями к адресу, заголовку и
дате, и без этого раздела КАЖДЫЙ источник типа «программный интерфейс» отдаёт
`SOURCE_RULES_FAILED` и ноль страниц. В реестре предшественника тринадцать
точек входа типа `api`, и все тринадцать — штатный WordPress REST
(`/wp-json/wp/v2/posts`); та же точка объявлена ещё у одной записи, которую мы
собираем лентой. Поэтому набор ровно один (`WORDPRESS_REST_PARSE_RULES`) и
выдаётся он ПО ФОРМЕ АДРЕСА (`is_wordpress_rest_endpoint`), а не по имени
источника: специфика источника у нас — данные, а четырнадцать копий одного
набора или ветка `if name == ...` вернули бы её в код (докстринг
`collectors/api.py`). Распознавание намеренно узкое — путь оканчивается на
`/wp-json/wp/v2/posts`, а не «в адресе есть слово api»: интерфейс незнакомой
формы правил НЕ получает и падает видимо на сборе, потому что угаданный набор
дал бы разбор, похожий на работающий, — записи с чужими путями просто не
находились бы, а источник выглядел бы молчащим.

После расширения реестра 256 записями (17.08.2026) точек входа типа `api`
стало двадцать четыре: тринадцать — из реестра предшественника (разобрано
выше), одиннадцать — из выгрузки BD. Все одиннадцать новых оказались тем же
путём `/wp-json/wp/v2/posts` — совпадение состава ЭТИХ данных, а не особое
правило для них: набор по-прежнему один и тот же, и выдаётся он той же
проверкой формы адреса.

`items` в наборе НЕТ намеренно: WordPress отдаёт массив записей в КОРНЕ ответа
(разведка подтверждает форму у восьми из девяти интерфейсов достижимого
подмножества: `top_level == "array"`, по десять записей), а
`ApiCollector._records` трактует отсутствие `items` ровно как «массив лежит в
корне». Пустой `items` был бы не уточнением, а объявлением пути, которого нет.

ПОЧЕМУ ДАТА БЕРЁТСЯ ИЗ `date_gmt`, А НЕ ИЗ `date`. Оба поля описывают один и
тот же момент публикации и оба приходят строкой БЕЗ СМЕЩЕНИЯ; различает их
только то, в каком поясе эта строка записана: `date` — во времени сайта,
`date_gmt` — по Гринвичу (документация WordPress REST API, Post Schema; контракт
взят оттуда, а не из полей предшественника). Наивную метку наш разбор молча не
приводит: `_parse_declared` даёт результат, только если пояс ОБЪЯВЛЕН в
правилах, иначе возвращает `None`. Значит, пояс объявлять придётся в любом
случае, и весь вопрос — какой.

Для `date` честного ответа нет ни одного: пояс сайта в ответе не сообщается,
у каждого из четырнадцати он свой, меняется вместе с настройкой сайта и
переходом на летнее время. Любая фиксированная зона рядом с `date` — догадка,
записанная как факт, и цена ей до половины суток сдвига у каждой статьи,
причём сдвига НЕЗАМЕТНОГО: сдвинутая дата выглядит ровно как дата. Для
`date_gmt` ответ известен из контракта поля, один и тот же у всех источников и
не зависит от настроек сайта: UTC. Поэтому в наборе стоит `date_gmt` с
`published_at_timezone: "UTC"` — это не подстановка пояса вместо
отсутствующего, а чтение объявленного.

Реестр предшественника говорит здесь обратное: у тринадцати из четырнадцати
записей стоит `date_source: "date"` (у четырнадцатой, «Orca Security», поля
нет вовсе). Это ровно тот случай, ради которого записано «предшественник —
описание поломки, а не образец»: унаследовать `date` значило бы унаследовать
молчаливый сдвиг, который глобальные ограничения этапа прямо запрещают.

`--expect-machine` (по умолчанию 328) — сторож на сами входные данные. Скрипт
печатает свой счёт машинных записей и падает при расхождении ДО всякой
записи в базу: разойтись он может только от правки `sources.json`, а тогда
снимок достижимого подмножества перестаёт соответствовать реестру, и молча
импортировать «сколько получилось» значит потерять это несоответствие.

СТОП-ЛИСТ ИСТОЧНИКОВ (`SOURCE_STOPLIST`). Запись реестра, чей домен в этом
списке, машинной быть не перестаёт (файл её так и объявляет) и в
`machine_total` считается по-прежнему — но в базу не идёт: в протокол уходит
как «пропущено (стоп-лист)» с причиной. Отказ живёт в коде намеренно: рабочая
база пуста и заливается этим скриптом заново из файла реестра, поэтому
удаление строки из данных ничего не гарантирует, а исключение здесь
переживает любую следующую заливку. Разбор устройства и порядок пополнения —
в докстринге самого `SOURCE_STOPLIST`.

ИДЕМПОТЕНТНОСТЬ. Ключ — `home_url_normalized` (он `unique`). У уже
существующей строки НЕ ТРОГАЕТСЯ НИЧЕГО: ни `consecutive_failures`, ни
`failure_ratio`, ни `last_response_at`, ни `next_crawl_at`, ни `parse_rules`.
Причина не в осторожности вообще, а в том, что здоровье — измеренное, а
файл предшественника про здоровье не знает ничего: повторный импорт,
переписывающий строку «как в файле», обнулял бы историю наблюдений при
каждом запуске. Поэтому существующая строка считается пропущенной, и
протокол называет, сколько таких и почему.

Коды возврата: 0 — импорт прошёл; 2 — счёт машинных разошёлся с
`--expect-machine`; 3 — дефект реестра (адрес не нормализуется, либо два
адреса схлопываются в один).

Пример (реестр берётся из репозитория, `--input` не нужен):

    ORION_DATABASE_URL=postgresql+asyncpg://orion:orion@localhost:55432/orion \\
    uv run python scripts/import_registry.py \\
        --json-out var/import-registry.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.config import get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.source_state import SourceState, SourceType
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.models.source import Source

DEFAULT_REGISTRY_PATH = Path(__file__).resolve().parent.parent / "registry" / "sources.json"
"""Путь к реестру источников по умолчанию — файл лежит В РЕПОЗИТОРИИ
(`registry/sources.json`), а не во внешнем каталоге предшественника
(до 17.08.2026 было наоборот, разбор — в докстринге модуля). Вычисляется от
расположения ЭТОГО файла (`scripts/import_registry.py`), а не абсолютным
путём одной машины: скрипт обязан находить реестр на любом клоне
репозитория, а не только там, где его писали."""

DEFAULT_EXPECT_MACHINE = 328
"""Сколько машинных записей в реестре по умолчанию (`registry/sources.json`).
Не «примерно столько», а измеренное число: 72 источника предшественника (58
лент + 13 программных интерфейсов + 1 карта сайта, вместе со SecurityLab.ru —
стоп-лист исключает его ПОСЛЕ этого счёта, см. `SOURCE_STOPLIST`) + 256
источников, добавленных 17.08.2026 из выгрузки ветки BD (245 лент + 11
программных интерфейсов, карт сайта среди новых нет)."""

CRAWL_INTERVAL_S = 86400
"""Интервал обхода у всех импортированных источников. Одинаковый намеренно:
частота обхода — измеряемая величина (по `median_publish_interval_s`), а из
формата реестра её взять неоткуда — ни у предшественника, ни у 256 записей
расширения (заказчик решил не переносить чужие поля ритма, см. докстринг
модуля), — и `priority` ею не является."""

ENTRY_POINT_FIELDS: tuple[str, ...] = ("rss", "api", "url")
"""Порядок предпочтения точки входа. Лента выигрывает у интерфейса, интерфейс
— у домашнего адреса; именно этот порядок даёт на реестре предшественника 72
источника вместо 74 (два источника, «ReversingLabs» и «Fox-IT Blog», не
удваиваются, см. докстринг модуля)."""

PARSE_RULE_FIELDS: tuple[str, ...] = (
    "date_source",
    "date_format",
    "date_pattern",
    "date_class",
    "filter_url",
    "exclude_patterns",
)
"""Поля файла, уезжающие в `Source.parse_rules` как есть. Все шесть — про то,
КАК разбирать страницу источника, то есть ровно та специфика, которая у
предшественника жила в коде (вплоть до обфусцированного CSS-класса для даты,
см. докстринг `models/source.py`), и ради которой `parse_rules` — данные.

Они остаются в строке И У ИНТЕРФЕЙСОВ, рядом с разделом `api`, хотя `date_source`
там прямо противоречит нашему выбору поля даты. Довод за то, чтобы оставить:
эти же поля лежат у пятидесяти восьми лент и там тоже не читаются никем
(feedparser разбирает даты сам), а убрать их только у интерфейсов значило бы
завести две политики для одной колонки — и потом объяснять, почему одна и та же
строка файла в реестре то есть, то нет. КТО ИЗ ДВУХ ВЫИГРЫВАЕТ, сомнению не
подлежит и потому сказано вслух: РАЗДЕЛ `api`. Не потому что он «новее», а
потому что он единственный, кого читает код: `ApiCollector` берёт пути из
`parse_rules["api"]` и про ключ `date_source` не знает вовсе. Сырые поля здесь —
запись того, что было объявлено в файле предшественника, а не действующее
правило."""

WORDPRESS_REST_POSTS_PATH = "/wp-json/wp/v2/posts"
"""Путь штатной коллекции записей WordPress REST. Признак узкий и названный
именно поэтому: адрес, оканчивающийся на него, — заявка на известный контракт
ответа, а «в адресе встречается api» не означает ничего."""

WORDPRESS_REST_PARSE_RULES: Mapping[str, Mapping[str, str]] = {
    "api": {
        # Контракт полей — из документации WordPress REST API (Post Schema), а не
        # из полей предшественника: `link` — адрес записи, `title.rendered` —
        # заголовок в готовом к показу виде, `date_gmt` — момент публикации по
        # Гринвичу (`date` — тот же момент во времени сайта, и почему взято не
        # оно, разобрано в докстринге модуля).
        "url": "link",
        "title": "title.rendered",
        "published_at": "date_gmt",
        "published_at_format": "iso8601",
        # Пояс объявлен, потому что WordPress отдаёт `date_gmt` строкой без
        # смещения. Это не догадка о поясе, а имя того пояса, который поле уже
        # объявило собой; без объявления `_parse_declared` вернул бы `None`, и
        # интерфейсы отдавали бы страницы вовсе без даты публикации.
        "published_at_timezone": "UTC",
    }
}
"""Разделяемый набор правил разбора для WordPress REST. ОДИН литерал на все
источники такой формы — не пятнадцать копий и не ветка по имени источника.

Ключа `items` здесь нет намеренно: массив записей лежит в корне ответа, и
`ApiCollector._records` понимает его отсутствие именно так."""

API_RULES_SECTION = "api"
"""Имя раздела правил, который читает `ApiCollector` (его `_RULES_KEY`). Совпадает
с именем поля точки входа `api` в файле предшественника — совпадение случайное,
и величины это разные: одна про файл, другая про `Source.parse_rules`."""

LISTING_SKIP_REASON = "страницы-разделы, этап 5"
"""Почему листинги (`type == "html"`) не импортируются: обхода страниц-разделов
у нас пока нет вовсе, и строка реестра без способа её обойти — это не
источник, а обещание."""

DROPPED_FIELD_REASONS: Mapping[str, str] = {
    "enabled": (
        # Формулировка называет ИСТОЧНИК ФАКТА («в реестре предшественника»), а
        # не просто число: тот же протокол печатается и на модельном реестре из
        # восемнадцати записей, и безадресное «у всех 116 записей» читалось бы
        # там как утверждение о входе, которого никто не делал.
        #
        # ПЯТЬ, А НЕ ШЕСТЬ, и эта строка ПЕЧАТАЕТСЯ ОПЕРАТОРУ, то есть неверное
        # число уезжало не в комментарий, а в протокол развёртывания. Записей с
        # непустым `note` в реестре предшественника шесть, но пометку
        # `No connection(VPN)` несут пять — F6, CrowdStrike, SecurityWeek,
        # Recorded Future, Seqrite Blog; шестая (F.A.C.C.T.) помечена
        # «Site returns 403, may need proper User-Agent and headers». Разница не
        # косметическая: по этой строке отбирают источники, которым нужен канал
        # через VPN, а 403 лечится заголовками.
        "в реестре предшественника у всех 116 записей стоит true, включая пять помеченных «нет связи» и "
        "восемнадцать, стабильно отдававших отказ в каждом из 127 циклов "
        "предшественника, — это описание поломки, а не факт о источнике; "
        "достижимость живёт в снимке подмножества и в полях здоровья"
    ),
    "priority": "оценка предшественника, нами не проверенная",
    "quality_score": "оценка предшественника, нами не проверенная",
    "avg_score": "оценка предшественника, нами не проверенная",
    "note": "справка человека о поломке; переносится в протокол, но не в реестр как факт",
    "category": (
        "у единственной записи значение government, которого нет в словаре "
        "SourceCategory (research_blog, vendor_bulletin, regulator_registry, "
        "news_outlet, community); подобрать «похожее» значит выдумать факт"
    ),
    "timeout": (
        "у единственной записи 90; в модели такого поля нет — таймаут общий "
        "(Settings.http_timeout_s), переносить некуда"
    ),
    "added_from_discovery": "происхождение записи у предшественника; наш автопоиск ведёт свой учёт",
    "added_at": "когда запись завёл предшественник; к нашей строке отношения не имеет",
}
"""Поля файла, которые НЕ переносятся, и причина по каждому. Словарь — не
украшение докстринга: по нему строится раздел протокола, поэтому забыть
причину, добавив поле, физически нельзя."""


@dataclass(frozen=True, slots=True)
class StoplistEntry:
    """Одна запись стоп-листа отказанных источников.

    ПОЧЕМУ СТОП-ЛИСТ, А НЕ ПРАВКА `sources.json`. Рабочая база пуста, а
    заливает её именно этот скрипт из файла реестра. Реестр с 17.08.2026 живёт
    В РЕПОЗИТОРИИ (`registry/sources.json`, см. докстринг модуля) — редактировать
    его можно, но правка ничего не гарантирует: файл читается ЗАНОВО при каждом
    запуске, и строка, вычеркнутая один раз, либо вернётся, если кто-то отменит
    эту правку, либо (при следующем расширении реестра, тем же путём, каким в
    файл попали 256 записей BD) может появиться заново в новой выгрузке —
    исключение по коду от состояния файла на диске не зависит вовсе. Единственный
    отказ, переживающий повторный импорт, — код, сторожимый сюитой: запись здесь,
    а не молчаливое отсутствие строки где-то в данных.
    """

    domain: str
    """Нормализованный хост домашнего адреса (`NormalizedUrl.host` из
    `normalize_url`) — без `www.`, в нижнем регистре, без схемы и порта.
    Сравнение идёт по хосту, а не по имени записи или сырой строке `url`:
    имя в файле — произвольная строка человека («SecurityLab.ru»,
    возможные варианты написания), а хост после нормализации один и тот же
    для любого написания одного и того же сайта."""
    decided_on: str
    """Дата решения заказчика, формат ДД.ММ.ГГГГ — тот, которым решение
    названо в переписке, а не ISO: это протокол решения, не машинный ключ."""
    reason: str
    """Причина ОДНОЙ СТРОКОЙ — печатается в протоколе импорта (см.
    `format_report`, `report_as_json`), а не только лежит в комментарии кода:
    куратор, недосчитавшийся источника, обязан узнать причину из вывода
    скрипта, а не идти читать исходники."""


SOURCE_STOPLIST: tuple[StoplistEntry, ...] = (
    StoplistEntry(
        domain="securitylab.ru",
        decided_on="16.08.2026",
        reason=(
            "источник за защитой от ботов Qrator; приёмочный прогон этапа 1 дал "
            "120 адресов источника, все с исходом PAYWALL (ни одной страницы); "
            "заказчик решил не тратить работу на обход защиты и убрать источник "
            "совсем, а не оставить попытку меньшего масштаба"
        ),
    ),
)
"""Источники, которым отказано во ввозе НАВСЕГДА — что бы ни лежало в файле
реестра на момент запуска. Это ЯВНЫЙ И ДОКУМЕНТИРОВАННЫЙ отказ (см.
`StoplistEntry`), а не удаление строки где-то в данных.

ПОПОЛНЕНИЕ. Одна запись `StoplistEntry` на источник: домен — нормализованный
хост его домашнего адреса, дата и причина решения заказчика — как в примере
выше. Добавление записи не требует правки ни `plan_import` (см.
`stoplist_entry_for`, вызывается для каждой машинной записи), ни теста-сторожа
(`tests/bootstrap/test_import_registry.py`, раздел 11 — параметризован по
ЭТОМУ кортежу целиком).

ЧЕГО СТОП-ЛИСТ НЕ ДЕЛАЕТ. Не меняет `machine_total` (см. `plan_import`) и не
похож на `RegistryDefect`: попадание записи в стоп-лист — не дефект реестра и
не смена входных данных, а наша политика, поэтому `--expect-machine`
продолжает сторожить ровно то, для чего заведён, — совпадает ли файл с тем,
что было на приёмке этапа 1, — независимо от того, сколько записей в
стоп-листе сегодня."""


def stoplist_entry_for(domain: str) -> StoplistEntry | None:
    """Запись стоп-листа по нормализованному хосту, либо `None`.

    Линейный проход по кортежу, а не словарь: список короткий (штучные записи
    по решению заказчика, не тысячи), и словарь ради нескольких элементов —
    лишняя структура данных без выигрыша."""
    for entry in SOURCE_STOPLIST:
        if entry.domain == domain:
            return entry
    return None


_TYPE_BY_ENTRY_POINT_FIELD: Mapping[str, SourceType] = {
    "rss": SourceType.FEED,
    "api": SourceType.API,
    "url": SourceType.SITEMAP,
}

_TYPE_BY_DECLARED: Mapping[str, SourceType] = {
    "rss": SourceType.FEED,
    "api": SourceType.API,
    "sitemap": SourceType.SITEMAP,
    "html": SourceType.LISTING,
}
"""Как поле `type` файла соотносится с нашими типами. Нужно ровно для одного:
показать в протоколе записи, у которых заявленный тип разошёлся с типом по
точке входа. Для отбора и для колонки `Source.type` этот словарь не
используется — там решает поле, давшее точку входа."""


class ImportRefused(RuntimeError):
    """Импорт не состоялся целиком. Общий предок для причин отказа: вызывающему
    важно отличить «ничего не записано» от «записано частично», а частичной
    записи у нас не бывает."""


class MachineCountMismatch(ImportRefused):
    """Счёт машинных записей разошёлся с ожидаемым."""

    def __init__(self, *, expected: int, actual: int) -> None:
        super().__init__(
            f"машинных записей {actual}, ожидалось {expected}: входные данные изменились, "
            "и снимок достижимого подмножества им больше не соответствует"
        )
        self.expected = expected
        self.actual = actual


class RegistryDefects(ImportRefused):
    """В реестре есть записи, которые нельзя импортировать, не выдумав факт."""

    def __init__(self, defects: Sequence[RegistryDefect]) -> None:
        super().__init__(f"дефектных записей реестра: {len(defects)}")
        self.defects = tuple(defects)


@dataclass(frozen=True, slots=True)
class RegistryDefect:
    """Одна виновная запись: кто, какое поле, какое значение и что не так."""

    name: str
    field: str
    value: str
    reason: str


@dataclass(frozen=True, slots=True)
class PlannedSource:
    """Машинная запись, приведённая к колонкам `Source`. Чистый результат
    отображения: базы здесь ещё нет."""

    name: str
    home_url: str
    home_url_normalized: str
    home_url_host: str
    """Нормализованный хост домашнего адреса (`NormalizedUrl.host`) — рядом с
    `home_url_normalized`, а не вычисляется из него заново: `plan_import`
    сверяет его со стоп-листом (`stoplist_entry_for`) для КАЖДОЙ машинной
    записи, и вычисление хоста заново разбором строки было бы тем же самым
    кодом дважды, один раз в `normalize_url`, другой — реконструкцией."""
    entry_point_url: str
    entry_point_field: str
    type: SourceType
    language: str | None
    parse_rules: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class StoplistedSource:
    """Машинная запись, исключённая стоп-листом. НЕ дефект реестра (адрес
    разбирается и обходить его умеем) и не листинг (это не про способ сбора):
    исключение — наша политика, и у неё есть причина, а не только имя."""

    name: str
    domain: str
    reason: str


@dataclass(frozen=True, slots=True)
class NoteEntry:
    """Пометка предшественника: справка, а не факт. Машинный флаг рядом —
    потому что смысл пометки зависит от него: из шести помеченных записей
    машинная ровно одна."""

    name: str
    note: str
    machine: bool


@dataclass(frozen=True, slots=True)
class ImportPlan:
    """Что мы собираемся сделать, посчитанное без базы."""

    records_total: int
    machine_total: int
    """Сколько записей ПРОШЛО ОТБОР, включая дефектные. Считается отдельно от
    `len(machine)` намеренно (найдено прогоном на порченом файле): дефектная
    запись выпадает из `machine`, и если сторож `--expect-machine` смотрит на
    длину списка, то один битый адрес превращается в сообщение «машинных 71,
    ожидалось 72» — то есть в диагноз «состав реестра изменился» вместо
    «адрес не разбирается». Два разных дефекта входа обязаны давать два
    разных сообщения, иначе чинят не то."""
    machine: tuple[PlannedSource, ...]
    listings: tuple[str, ...]
    defects: tuple[RegistryDefect, ...]
    stoplisted: tuple[StoplistedSource, ...]
    """Машинные записи, исключённые стоп-листом (`SOURCE_STOPLIST`). НЕ
    вычитается из `machine_total`: этот счёт сторожит `--expect-machine`,
    то есть отвечает на вопрос «изменился ли файл», а стоп-лист — наша
    политика, а не свойство файла (см. докстринг `SOURCE_STOPLIST`)."""
    dropped_fields: Mapping[str, int]
    parse_rule_fields: Mapping[str, int]
    notes: tuple[NoteEntry, ...]
    entry_point_overrides_declared_type: tuple[str, ...]
    wordpress_rest_granted: tuple[str, ...]
    """Кому выдан разделяемый набор правил WordPress REST."""
    wordpress_rest_granted_unread: tuple[str, ...]
    """Подмножество предыдущего: записи, которые мы собираем НЕ интерфейсом, —
    раздел `api` у них верен, но лежит непрочитанным. Считается отдельно, чтобы
    число «выдан 14» нельзя было прочитать как «интерфейсов у нас 14»."""
    api_without_parse_rules: tuple[str, ...]
    """Источники ТИПА API, которым набор не подошёл. Каждый из них не даст ни
    одной страницы, поэтому список — предупреждение, а не строка статистики."""


@dataclass(frozen=True, slots=True)
class ImportReport:
    """Протокол импорта: то же самое, что печатается человеку, но числами."""

    records_total: int
    machine_total: int
    imported: int
    imported_names: tuple[str, ...]
    skipped_existing: int
    skipped_existing_names: tuple[str, ...]
    skipped_listing: int
    skipped_listing_names: tuple[str, ...]
    skipped_stoplisted: int
    stoplisted: tuple[StoplistedSource, ...]
    by_entry_point: Mapping[str, int]
    dropped_fields: Mapping[str, int]
    parse_rule_fields: Mapping[str, int]
    notes: tuple[NoteEntry, ...]
    entry_point_overrides_declared_type: tuple[str, ...]
    wordpress_rest_granted: tuple[str, ...]
    wordpress_rest_granted_unread: tuple[str, ...]
    api_without_parse_rules: tuple[str, ...]
    dry_run: bool
    now: datetime


# --- Чистые функции отбора и отображения -----------------------------------
#
# Их и сторожат тесты: база сюда не заходит, поэтому правило отбора можно
# проверить на синтетических записях, а не только боевым прогоном.


def is_machine_source(record: Mapping[str, Any]) -> bool:
    """Можно ли обходить источник машинно.

    Записано ОДНИМ выражением намеренно: это то же правило, по которому снят
    снимок достижимого подмножества, и любая его перезапись «для читаемости»
    — повод для расхождения между реестром и снимком.
    """
    return bool(record.get("rss")) or bool(record.get("api")) or record.get("type") == "sitemap"


def entry_point_of(record: Mapping[str, Any]) -> tuple[str, str]:
    """Адрес точки входа и ИМЯ ПОЛЯ, из которого он взят.

    Имя поля возвращается вместе с адресом, а не выводится потом: тип
    источника определяется именно им (см. `source_type_of`), и восстановить
    его по адресу задним числом нельзя — `.../feed` в пути ничего не
    гарантирует.

    Не машинная запись — ошибка вызова, а не пустой результат: у листинга
    `url` тоже есть, и вернуть его как точку входа значило бы завести листинг
    в реестр под видом карты сайта.
    """
    if not is_machine_source(record):
        raise ValueError(f"запись {record.get('name')!r} не машинная: точки входа у неё нет")
    for field_name in ENTRY_POINT_FIELDS:
        value = record.get(field_name)
        if value:
            return str(value), field_name
    raise ValueError(f"у записи {record.get('name')!r} нет ни одного адреса")


def source_type_of(entry_point_field: str) -> SourceType:
    """Тип источника по ПОЛЮ, давшему точку входа, а не по полю `type` записи.

    Поле `type` описывает намерение предшественника, а не то, что мы будем
    забирать: у «ReversingLabs» и «Fox-IT Blog» стоит `api`, но объявлены и
    лента, и интерфейс, и собирать мы будем ленту.
    """
    source_type = _TYPE_BY_ENTRY_POINT_FIELD.get(entry_point_field)
    if source_type is None:
        raise ValueError(f"неизвестное поле точки входа: {entry_point_field!r}")
    return source_type


def parse_rules_of(record: Mapping[str, Any]) -> dict[str, Any]:
    """Правила разбора: только реально присутствующие непустые ключи.

    Пустое значение не переносится как пустое: `date_pattern: ""` в JSONB —
    это утверждение «шаблон задан и он пустой», а в файле это означает ровно
    «шаблона нет».
    """
    return {
        field_name: record[field_name] for field_name in PARSE_RULE_FIELDS if record.get(field_name)
    }


def is_wordpress_rest_endpoint(url: str) -> bool:
    """Похож ли адрес на штатную коллекцию записей WordPress REST.

    Смотрит ТОЛЬКО на путь: строка запроса (`?per_page=100`) формы ответа не
    меняет, а хост не значит ничего — WordPress живёт на любом. Хвост, а не
    равенство: движок законно ставится в подкаталог, и тогда путь выглядит как
    `/blog/wp-json/wp/v2/posts`.

    Проверка узкая намеренно. Ошибиться можно в две стороны, и стоят они
    разного: не узнать WordPress — это видимый `SOURCE_RULES_FAILED` на первом
    же сборе, то есть починка по протоколу; узнать его там, где его нет, —
    правила, которые не находят ни одной записи, то есть источник, выглядящий
    молчащим. Второе дороже, поэтому признак назван, а не угадан.
    """
    return urlsplit(url).path.rstrip("/").endswith(WORDPRESS_REST_POSTS_PATH)


def api_parse_rules_of(record: Mapping[str, Any]) -> dict[str, Any]:
    """Раздел `api` для записи — либо пустой словарь, если адрес не опознан.

    Ключом служит поле `api` записи, а не её точка входа, и расходятся эти две
    величины ровно в одном случае: запись объявила И ленту, И интерфейс (тогда
    собираем мы ленту, см. `ENTRY_POINT_FIELDS`). У всех источников типа API
    поле `api` и ЕСТЬ точка входа, поэтому требование «интерфейс незнакомой
    формы правил не получает» выполняется буквально. Ленте же раздел `api` не
    мешает и не помогает: `FeedCollector` его не читает, а объявление
    «интерфейс этого сайта — WordPress REST» остаётся верным фактом о
    источнике, и вычёркивать его, чтобы строка выглядела опрятнее, значило бы
    выбросить проверенное знание. Сколько таких записей — говорит протокол.

    Каждой записи достаётся СВОЙ словарь, а не общий литерал: строки уезжают в
    `jsonb` разных источников, и общий вложенный объект связал бы их будущие
    правки в одну.
    """
    entry_point = record.get(API_RULES_SECTION)
    if not entry_point or not isinstance(entry_point, str):
        return {}
    if not is_wordpress_rest_endpoint(entry_point):
        return {}
    return {section: dict(paths) for section, paths in WORDPRESS_REST_PARSE_RULES.items()}


def dropped_fields_of(record: Mapping[str, Any]) -> dict[str, Any]:
    """Поля записи, которые мы сознательно не переносим, со значениями.

    Проверка `in`, а не истинность: `enabled: false` — тоже объявленное поле,
    и в протоколе оно обязано быть названо, а не исчезнуть за ложностью.
    """
    return {
        field_name: record[field_name]
        for field_name in DROPPED_FIELD_REASONS
        if field_name in record
    }


def language_of(record: Mapping[str, Any]) -> str | None:
    """Язык источника или `None`. Пусто — это `None`, а не догадка по домену:
    десять записей языка не объявляют вовсе, и вывести его из зоны значило бы
    записать в реестр наше предположение как факт источника."""
    value = record.get("lang")
    if not value:
        return None
    return str(value)


def _plan_one(record: Mapping[str, Any]) -> PlannedSource | RegistryDefect:
    """Одна машинная запись → строка будущего реестра либо дефект."""
    name = str(record.get("name", ""))
    home_url = str(record.get("url") or "")
    normalized = normalize_url(home_url) if home_url else None
    if normalized is None:
        return RegistryDefect(
            name=name,
            field="url",
            value=home_url,
            reason="домашний адрес не нормализуется",
        )
    entry_point, entry_point_field = entry_point_of(record)
    if normalize_url(entry_point) is None:
        return RegistryDefect(
            name=name,
            field=entry_point_field,
            value=entry_point,
            reason="адрес точки входа не нормализуется",
        )
    return PlannedSource(
        name=name,
        home_url=home_url,
        home_url_normalized=normalized.value,
        home_url_host=normalized.host,
        entry_point_url=entry_point,
        entry_point_field=entry_point_field,
        type=source_type_of(entry_point_field),
        language=language_of(record),
        # Сырые поля предшественника и раздел `api` лежат рядом. Спор между
        # `date_source: "date"` и `api.published_at: "date_gmt"` разрешён в
        # пользу раздела `api`, и разрешён не здесь, а тем, что раздел `api` —
        # единственное, что читает код (`ApiCollector`); ключ `date_source` не
        # читает никто. Разбор — в докстрингах модуля и `PARSE_RULE_FIELDS`.
        parse_rules=parse_rules_of(record) | api_parse_rules_of(record),
    )


def plan_import(records: Sequence[Mapping[str, Any]]) -> ImportPlan:
    """Весь разбор входного файла без единого обращения к базе.

    Считает и то, что в базу не поедет: листинги, отброшенные поля, пометки.
    Протокол обязан рассказывать про весь вход, а не только про записанное, —
    иначе «пропало 44 записи» приходится выяснять вычитанием.
    """
    machine: list[PlannedSource] = []
    listings: list[str] = []
    defects: list[RegistryDefect] = []
    stoplisted: list[StoplistedSource] = []
    notes: list[NoteEntry] = []
    overridden: list[str] = []
    wordpress_rest: list[str] = []
    wordpress_rest_unread: list[str] = []
    api_without_rules: list[str] = []
    dropped: dict[str, int] = {field_name: 0 for field_name in DROPPED_FIELD_REASONS}
    parse_rule_hits: dict[str, int] = {field_name: 0 for field_name in PARSE_RULE_FIELDS}
    seen_normalized: dict[str, str] = {}
    machine_total = 0

    for record in records:
        name = str(record.get("name", ""))
        for field_name in dropped_fields_of(record):
            dropped[field_name] += 1
        note = record.get("note")
        if note:
            notes.append(NoteEntry(name=name, note=str(note), machine=is_machine_source(record)))
        if not is_machine_source(record):
            listings.append(name)
            continue
        machine_total += 1
        planned = _plan_one(record)
        if isinstance(planned, RegistryDefect):
            defects.append(planned)
            continue
        # Стоп-лист проверяется здесь, а не в `_plan_one`: до этой строки запись
        # уже прошла нормализацию (значит, домен у неё есть и он настоящий), а
        # исключение по стоп-листу — не дефект адреса, и останавливать на нём
        # весь импорт (как `RegistryDefects` делает для дефектов) нельзя —
        # остальные записи файла ни при чём. Запись просто не идёт дальше в
        # `machine`, но `machine_total` уже посчитан строкой выше и не
        # уменьшается: см. докстринг `SOURCE_STOPLIST`.
        stoplist_entry = stoplist_entry_for(planned.home_url_host)
        if stoplist_entry is not None:
            stoplisted.append(
                StoplistedSource(
                    name=name, domain=planned.home_url_host, reason=stoplist_entry.reason
                )
            )
            continue
        first_owner = seen_normalized.get(planned.home_url_normalized)
        if first_owner is not None:
            defects.append(
                RegistryDefect(
                    name=name,
                    field="url",
                    value=planned.home_url_normalized,
                    reason=(
                        f"домашний адрес схлопывается с адресом записи {first_owner!r}; "
                        "home_url_normalized уникален, две такие строки в реестре не живут"
                    ),
                )
            )
            continue
        seen_normalized[planned.home_url_normalized] = name
        # Счёт идёт по объявленным полям файла, а не по ключам готовых правил:
        # в правилах теперь лежит и раздел `api`, которого в файле нет вовсе, и
        # «сколько записей объявили ключ» обязано остаться утверждением о ВХОДЕ.
        for field_name in PARSE_RULE_FIELDS:
            if field_name in planned.parse_rules:
                parse_rule_hits[field_name] += 1
        if API_RULES_SECTION in planned.parse_rules:
            wordpress_rest.append(name)
            if planned.type is not SourceType.API:
                wordpress_rest_unread.append(name)
        elif planned.type is SourceType.API:
            api_without_rules.append(name)
        declared = _TYPE_BY_DECLARED.get(str(record.get("type", "")))
        if declared is not None and declared is not planned.type:
            overridden.append(f"{name}: заявлен {declared.value}, взят {planned.type.value}")
        machine.append(planned)

    return ImportPlan(
        records_total=len(records),
        machine_total=machine_total,
        machine=tuple(machine),
        listings=tuple(listings),
        defects=tuple(defects),
        stoplisted=tuple(stoplisted),
        dropped_fields=dropped,
        parse_rule_fields=parse_rule_hits,
        notes=tuple(notes),
        entry_point_overrides_declared_type=tuple(overridden),
        wordpress_rest_granted=tuple(wordpress_rest),
        wordpress_rest_granted_unread=tuple(wordpress_rest_unread),
        api_without_parse_rules=tuple(api_without_rules),
    )


def by_entry_point_of(planned: Sequence[PlannedSource]) -> dict[str, int]:
    """Разбивка машинных записей по типу, полученному из точки входа."""
    counts = {source_type.value: 0 for source_type in _TYPE_BY_ENTRY_POINT_FIELD.values()}
    for item in planned:
        counts[item.type.value] += 1
    return counts


# --- Работа с базой ---------------------------------------------------------


async def _existing_normalized(session: AsyncSession, wanted: Sequence[str]) -> set[str]:
    """Какие из интересующих нас адресов в реестре уже есть.

    Спрашиваем ровно про свои адреса, а не читаем таблицу целиком: реестр
    будет расти автопоиском, и «прочитать всё» превратилось бы в вычитку
    таблицы ради 328 сравнений.
    """
    if not wanted:
        return set()
    rows = await session.execute(
        sa.select(Source.home_url_normalized).where(Source.home_url_normalized.in_(wanted))
    )
    return set(rows.scalars().all())


async def import_registry(
    session: AsyncSession,
    records: Sequence[Mapping[str, Any]],
    *,
    now: datetime,
    dry_run: bool = False,
    expect_machine: int | None = None,
) -> ImportReport:
    """Заводит в реестре недостающие машинные источники и возвращает протокол.

    НЕ коммитит: коммит — за вызывающим. Импорт реестра и то, ради чего он
    делается (снимок подмножества, приёмочный прогон), должны иметь право
    стать фактом одной транзакцией.

    Существующая строка не трогается ВООБЩЕ — ни одной колонкой. Разбор
    причины — в докстринге модуля.
    """
    if now.tzinfo is None:
        raise ValueError("момент импорта обязан быть с часовым поясом")

    plan = plan_import(records)
    # Оба сторожа — ДО первого `session.add`. Отказ обязан быть полным: строка,
    # успевшая попасть в базу до обнаружения дефекта, — это ровно тот частичный
    # импорт, которого не бывает.
    if expect_machine is not None and plan.machine_total != expect_machine:
        raise MachineCountMismatch(expected=expect_machine, actual=plan.machine_total)
    if plan.defects:
        raise RegistryDefects(plan.defects)

    existing = await _existing_normalized(
        session, [item.home_url_normalized for item in plan.machine]
    )

    imported: list[str] = []
    skipped_existing: list[str] = []
    try:
        for item in plan.machine:
            if item.home_url_normalized in existing:
                skipped_existing.append(item.name)
                continue
            imported.append(item.name)
            if dry_run:
                continue
            session.add(
                Source(
                    name=item.name,
                    home_url=item.home_url,
                    entry_point_url=item.entry_point_url,
                    type=item.type,
                    language=item.language,
                    parse_rules=dict(item.parse_rules),
                    # Состояние у всех ACTIVE: достижимость измерена и живёт в
                    # снимке подмножества, а не в реестре. Пометить источник
                    # DORMANT по чужой записи «нет связи» значило бы завести
                    # непроверенное суждение как наше состояние.
                    state=SourceState.ACTIVE,
                    crawl_interval_s=CRAWL_INTERVAL_S,
                    next_crawl_at=now,
                )
            )
        if not dry_run:
            # Flush, а не commit: строки становятся видимыми в этой транзакции
            # (и ограничение уникальности срабатывает здесь, а не в чужом
            # коммите), но фактом их делает вызывающий.
            await session.flush()
    except Exception:
        await session.rollback()
        raise

    return ImportReport(
        records_total=plan.records_total,
        # Дефектов здесь уже быть не может (проверено выше), поэтому
        # `machine_total` — это `len(machine) + len(stoplisted)`: счёт ПО ФАЙЛУ,
        # что описывает ВХОД, а не результат ни отбора, ни нашей политики
        # стоп-листа (см. докстринг `SOURCE_STOPLIST`).
        machine_total=plan.machine_total,
        imported=len(imported),
        imported_names=tuple(imported),
        skipped_existing=len(skipped_existing),
        skipped_existing_names=tuple(skipped_existing),
        skipped_listing=len(plan.listings),
        skipped_listing_names=plan.listings,
        skipped_stoplisted=len(plan.stoplisted),
        stoplisted=plan.stoplisted,
        by_entry_point=by_entry_point_of(plan.machine),
        dropped_fields=plan.dropped_fields,
        parse_rule_fields=plan.parse_rule_fields,
        notes=plan.notes,
        entry_point_overrides_declared_type=plan.entry_point_overrides_declared_type,
        wordpress_rest_granted=plan.wordpress_rest_granted,
        wordpress_rest_granted_unread=plan.wordpress_rest_granted_unread,
        api_without_parse_rules=plan.api_without_parse_rules,
        dry_run=dry_run,
        now=now,
    )


# --- Протокол ---------------------------------------------------------------


def format_report(report: ImportReport) -> str:
    """Человекочитаемый протокол импорта."""
    lines: list[str] = []
    if report.dry_run:
        lines.append("ПРОБНЫЙ ПРОГОН (--dry-run): ничего не записано")
    lines.append(f"Импорт реестра источников, момент импорта {report.now.isoformat()}")
    lines.append(f"  записей на входе:                {report.records_total:>4}")
    lines.append(f"  машинных:                        {report.machine_total:>4}")
    lines.append(f"  импортировано:                   {report.imported:>4}")
    lines.append(
        f"  пропущено (уже в реестре):       {report.skipped_existing:>4}"
        "   причина: строка уже есть, здоровье и правила разбора не трогаем"
    )
    lines.append(
        f"  пропущено (листинги):            {report.skipped_listing:>4}"
        f"   причина: {LISTING_SKIP_REASON}"
    )
    lines.append(
        f"  пропущено (стоп-лист):           {report.skipped_stoplisted:>4}"
        "   причина: заказчик решил не ввозить источник, см. ниже"
    )
    for stoplisted_item in report.stoplisted:
        lines.append(
            f"    {stoplisted_item.name} ({stoplisted_item.domain}): {stoplisted_item.reason}"
        )

    lines.append("")
    lines.append("Разбивка МАШИННЫХ записей по точке входа (описывает вход, а не запись):")
    titles = {
        "feed": "лент (rss)",
        "api": "программных интерфейсов (api)",
        "sitemap": "карт сайта (url)",
    }
    for key, count in report.by_entry_point.items():
        lines.append(f"  {titles.get(key, key):<32} {count:>4}")

    if report.entry_point_overrides_declared_type:
        lines.append("")
        lines.append(
            "Заявленный в файле type разошёлся с типом по точке входа (взята точка входа):"
        )
        for item in report.entry_point_overrides_declared_type:
            lines.append(f"  {item}")

    lines.append("")
    lines.append("Правила разбора: сколько МАШИННЫХ записей объявили ключ:")
    for field_name, count in report.parse_rule_fields.items():
        tail = "   (на этих данных ветка мертва)" if count == 0 else ""
        lines.append(f"  {field_name:<20} {count:>4}{tail}")

    lines.append("")
    lines.append(
        f"Разделяемый набор правил WordPress REST (адрес оканчивается на "
        f"{WORDPRESS_REST_POSTS_PATH}):"
    )
    lines.append(f"  выдан записям:                   {len(report.wordpress_rest_granted):>4}")
    lines.append(
        f"  из них собираются не интерфейсом:{len(report.wordpress_rest_granted_unread):>5}"
        "   раздел api у них верен, но его никто не читает"
    )
    for name in report.wordpress_rest_granted_unread:
        lines.append(f"    {name}")
    if report.api_without_parse_rules:
        # Предупреждение, а не строка статистики: каждый такой источник отдаст
        # SOURCE_RULES_FAILED на первом же сборе и ноль страниц за прогон.
        lines.append(
            f"  ПРЕДУПРЕЖДЕНИЕ: интерфейсов БЕЗ правил разбора: "
            f"{len(report.api_without_parse_rules)} — их точка входа не опознана, "
            "каждый из них даст source_rules_failed и ни одной страницы, пока "
            "куратор не заполнит parse_rules:"
        )
        for name in report.api_without_parse_rules:
            lines.append(f"    {name}")
    else:
        lines.append("  интерфейсов без правил разбора:     0")

    lines.append("")
    lines.append("Отброшенные поля (в скобках — сколько записей входа их объявили):")
    for field_name, reason in DROPPED_FIELD_REASONS.items():
        lines.append(f"  {field_name} ({report.dropped_fields.get(field_name, 0)}): {reason}")

    lines.append("")
    lines.append(f"Пометки предшественника (note) — справка, не факт; их {len(report.notes)}:")
    for note in report.notes:
        mark = "машинный" if note.machine else "листинг"
        lines.append(f"  [{mark}] {note.name}: {note.note}")

    return "\n".join(lines)


def report_as_json(report: ImportReport) -> dict[str, Any]:
    """Тот же протокол машинно-читаемо."""
    return {
        "now": report.now.isoformat(),
        "dry_run": report.dry_run,
        "records_total": report.records_total,
        "machine_total": report.machine_total,
        "imported": report.imported,
        "imported_names": list(report.imported_names),
        "skipped_existing": report.skipped_existing,
        "skipped_existing_names": list(report.skipped_existing_names),
        "skipped_listing": report.skipped_listing,
        "skipped_listing_reason": LISTING_SKIP_REASON,
        "skipped_listing_names": list(report.skipped_listing_names),
        "skipped_stoplisted": report.skipped_stoplisted,
        "stoplisted": [
            {"name": item.name, "domain": item.domain, "reason": item.reason}
            for item in report.stoplisted
        ],
        "by_entry_point": dict(report.by_entry_point),
        "entry_point_overrides_declared_type": list(report.entry_point_overrides_declared_type),
        "parse_rule_fields": dict(report.parse_rule_fields),
        "wordpress_rest_rules": {
            "endpoint_path": WORDPRESS_REST_POSTS_PATH,
            "rules": {
                section: dict(paths) for section, paths in WORDPRESS_REST_PARSE_RULES.items()
            },
            "granted": list(report.wordpress_rest_granted),
            "granted_unread": list(report.wordpress_rest_granted_unread),
            "api_without_parse_rules": list(report.api_without_parse_rules),
        },
        "dropped_fields": [
            {
                "field": field_name,
                "declared_by_records": report.dropped_fields.get(field_name, 0),
                "reason": reason,
            }
            for field_name, reason in DROPPED_FIELD_REASONS.items()
        ],
        "notes": [
            {"name": note.name, "note": note.note, "machine": note.machine} for note in report.notes
        ],
    }


# --- Точка входа скрипта ----------------------------------------------------


def load_records(path: Path) -> list[dict[str, Any]]:
    """Читает файл реестра. Форма — `{"sources": [...]}`.

    Проверки формы явные, а не понадеявшиеся на структуру: `--input` умеет
    принимать путь ВЗАМЕН умолчания (`DEFAULT_REGISTRY_PATH`), и единственный
    способ узнать, что вместо реестра подсунули не тот файл, — сказать об этом
    вслух при чтении, а не упасть неведомой ошибкой доступа к ключу глубже.
    """
    with path.open(encoding="utf-8") as handle:
        payload: object = json.load(handle)
    if not isinstance(payload, dict):
        raise TypeError(
            f"{path}: ожидался объект с ключом sources, получен {type(payload).__name__}"
        )
    if "sources" not in payload:
        raise ValueError(f"{path}: в файле нет ключа sources — это не реестр источников")
    raw = payload["sources"]
    if not isinstance(raw, list):
        raise TypeError(f"{path}: sources — {type(raw).__name__}, а должен быть список записей")
    records: list[dict[str, Any]] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise TypeError(
                f"{path}: запись №{index} — {type(item).__name__}, а должна быть объектом"
            )
        records.append(item)
    return records


@dataclass(frozen=True, slots=True)
class ImportArgs:
    sources: Path
    expect_machine: int
    json_out: Path | None
    dry_run: bool


def parse_args(argv: Sequence[str] | None = None) -> ImportArgs:
    parser = argparse.ArgumentParser(
        description=(
            "Импорт реестра источников в таблицу sources. "
            "Идемпотентен: повторный запуск не создаёт дублей и не трогает здоровье."
        ),
    )
    parser.add_argument(
        # `--input` — имя из методики приёмки, и оно главное: в документе
        # прогона стоит именно эта команда. `--sources` оставлен вторым именем,
        # потому что описывает содержимое точнее, и потому что расхождение имён
        # флага между методикой и кодом обнаруживается ровно один раз — когда
        # по методике пробуют запустить прогон.
        "--input",
        "--sources",
        dest="sources",
        type=Path,
        default=DEFAULT_REGISTRY_PATH,
        help=(
            "путь к реестру источников. По умолчанию — файл в репозитории "
            "(registry/sources.json, DEFAULT_REGISTRY_PATH); домашний каталог "
            "куратора для импорта больше не нужен, аргумент остаётся для "
            "ОТКЛОНЕНИЯ от умолчания (например, монтирование докером своего файла)"
        ),
    )
    parser.add_argument(
        "--expect-machine",
        type=int,
        default=DEFAULT_EXPECT_MACHINE,
        help=(
            "сколько машинных записей ожидается (по умолчанию 328). При расхождении "
            "скрипт печатает свой счёт и падает ДО всякой записи в базу: разойтись "
            "он может только от правки входных данных, а тогда снимок достижимого "
            "подмножества перестаёт соответствовать реестру"
        ),
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="куда записать тот же протокол машинно-читаемо (необязательно)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "посчитать и напечатать протокол, ничего не записав. База всё равно "
            "опрашивается — иначе «пропущено как уже существующие» было бы догадкой"
        ),
    )
    ns = parser.parse_args(argv)
    return ImportArgs(
        sources=ns.sources,
        expect_machine=ns.expect_machine,
        json_out=ns.json_out,
        dry_run=ns.dry_run,
    )


async def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    records = load_records(args.sources)
    plan = plan_import(records)

    # Оба сторожа проверяются здесь ЕЩЁ РАЗ, до соединения с базой: сломанный
    # реестр не повод будить PostgreSQL, а сообщение об отказе не должно
    # зависеть от того, поднята ли база. Внутри `import_registry` те же
    # проверки повторены — она вызывается и из тестов напрямую.
    print(f"записей на входе: {plan.records_total}, машинных по нашему счёту: {plan.machine_total}")
    if plan.machine_total != args.expect_machine:
        print(
            f"ОТКАЗ: машинных {plan.machine_total}, ожидалось {args.expect_machine}. "
            "Входные данные изменились — снимок достижимого подмножества им больше "
            "не соответствует. В базу не записано ничего.",
            file=sys.stderr,
        )
        return 2
    if plan.defects:
        print("ОТКАЗ: дефекты реестра, в базу не записано ничего:", file=sys.stderr)
        for defect in plan.defects:
            print(
                f"  {defect.name}: {defect.field}={defect.value!r} — {defect.reason}",
                file=sys.stderr,
            )
        return 3

    now = datetime.now(UTC)
    engine = make_engine(str(get_settings().database_url))
    try:
        maker = make_sessionmaker(engine)
        async with maker() as session:
            report = await import_registry(
                session,
                records,
                now=now,
                dry_run=args.dry_run,
                expect_machine=args.expect_machine,
            )
            if not args.dry_run:
                await session.commit()
    finally:
        await engine.dispose()

    print(format_report(report))
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        with args.json_out.open("w", encoding="utf-8") as handle:
            json.dump(report_as_json(report), handle, ensure_ascii=False, indent=2)
            handle.write("\n")
        print(f"\nмашинно-читаемый протокол: {args.json_out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
