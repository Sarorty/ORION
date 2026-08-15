"""`Downloader` — единственная включённая ступень загрузки (простой GET).

Вторая ступень — headless-браузер — по итогам этапа 1 **объявлена и не
включена**: решение заказчика от 12.08.2026 (Р12). Работа по сайтам со
стабильным отказом в объём проекта не заложена, и это не разовая работа —
защита обновляется, и решение ломается молча. Здесь раньше стояло, что вторая
ступень «появится этапом 1»; этап 1 закрыт, ступени нет, и обещание в
докстринге было бы неверным утверждением о текущем состоянии. Что конструкция
всё же заложена, видно по `cascade_step`: имя сработавшей ступени пишется в
строку загрузки ВСЕГДА, а не остаётся пустым, иначе на этапе 2 не отличить
«ступень была одна» от «поле не заполняли».

Три измеримых провала предшественника определяют эту реализацию (Task 9
brief, §Context):

1. Загрузки принимались по размеру файла — приёмка передана
   `fetching.classify.classify_body`, отдельной чистой функции; сюда
   попадает только код ответа, потоковая проверка потолка размера и
   определение конечного адреса.
2. Пятисекундный таймаут покрывал и получение ответа, и рендеринг браузером
   разом, из-за чего в 27.6% случаев результат не возвращался вовсе.
   Браузерной ступени эскалации здесь нет (`cascade_step` всегда
   `"plain"`) — см. Р12 выше; таймаут на HTTP-запрос задаётся
   `settings.http_timeout_s` и выставляется на клиенте в
   `fetching.client.make_http_client` — ЕДИНСТВЕННОМ месте, где клиент
   собирается. Раньше здесь стояло «вызывающий код обязан сконфигурировать
   переданный `httpx.AsyncClient`», и это обязательство не исполнял никто
   вне тестов (аудит этапа 0, находки 6.3 и 6.4): ни `http_timeout_s`, ни
   `follow_redirects=True` не встречались в `src/`. Обязательство,
   записанное только в докстринге, не выполняется — теперь оно в коде.
3. Финальный адрес терялся: относительные ссылки на странице достраивались
   от адреса конфигурации, а не от адреса, на который в итоге привёл
   редирект. `final_url` ниже — `str(response.url)`, взятый уже ПОСЛЕ того,
   как `httpx` прошёл все редиректы (см. `domain.url.resolve_link`,
   которым позже пользуется `collectors.feed.collect_feed`). Слова «прошёл
   все редиректы» держатся на `follow_redirects=True` — параметре КЛИЕНТА,
   который этот класс не выставляет и выставить не может; с клиентом без
   него 301 доходит сюда как обычный не-2xx и становится
   `source_unreachable`. Отсюда `fetching.client.make_http_client`.

Поток ответа читается `read_body_with_cap` — с ручным подсчётом байт и
прерыванием ПОСРЕДИ потока, как только накопленный размер превышает
`settings.max_response_bytes`, — `await response.aread()` здесь нигде не
вызывается: это свело бы на нет весь смысл потокового потолка, сначала
буферизовав ответ целиком. Потолок держится и на СЖАТОМ ответе; почему для
этого пришлось отобрать распаковку у `httpx`, разобрано у самой функции.
"""

from __future__ import annotations

import time
import zlib
from dataclasses import dataclass

import httpx

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.fetching.classify import BodyExpectation, classify_body
from orion_aggregator.storage.protocol import BlobRef, BlobStore

_PLAIN_CASCADE_STEP = "plain"
"""Единственная включённая ступень эскалации. Ступень headless-браузера
объявлена и не включена решением заказчика от 12.08.2026 (Р12); имя ступени
пишется в строку загрузки всегда, чтобы «ступень была одна» и «поле не
заполняли» различались."""


@dataclass(frozen=True, slots=True)
class Validators:
    """Валидаторы прошлого ответа сервера — то, что уезжает в условный запрос.

    Обе строки хранятся и пересылаются ДОСЛОВНО, как их выдал сервер: без
    переформатирования даты, без снятия кавычек и префикса `W/`. Любое
    приведение рискует не совпасть с тем, что сервер СРАВНИВАЕТ, а цена
    несовпадения — полное тело вместо 304, то есть ровно та работа, ради
    отказа от которой всё это и делается.

    Читает и пишет их `Pipeline` (таблица `http_validator`); загрузчик их
    только принимает и возвращает — сессии он по-прежнему не видит.
    """

    etag: str | None
    last_modified: str | None


@dataclass(frozen=True, slots=True)
class FetchResult:
    """Итог одной попытки скачивания одного адреса.

    `blob` — `None` при ЛЮБОМ неитоговом (не `ACCEPTED`) исходе (решение 1
    задачи): содержимое, не прошедшее приёмку по содержанию, никогда не
    попадает в хранилище — иначе хранилище наполнилось бы страницами
    «не найдено» и заглушками защиты от роботов ровно так же, как у
    предшественника.
    """

    outcome: Outcome
    final_url: str
    status_code: int | None
    headers: dict[str, str]
    blob: BlobRef | None
    elapsed_ms: int
    cascade_step: str
    etag: str | None = None
    """Валидаторы ОТВЕТА, вынутые отдельными полями, — и они не дублируют
    `headers` бесполезно: там лежит всё, что сказал сервер, а здесь ровно то,
    что уедет в условный запрос следующего обхода. Заполняются при ЛЮБОМ
    ответе, включая 304: RFC 9110 §15.4.5 разрешает серверу прислать в 304
    новый `ETag`, и потерять его значило бы получить на следующем обходе полное
    тело вместо второго 304.

    Умолчание `None` означает «ответа не было вовсе либо сервер валидаторов не
    назвал» — и это НЕ пустая строка: пустой строкой условный запрос отправить
    можно, отсутствием — нельзя."""
    last_modified: str | None = None
    body_size: int | None = None
    """СКОЛЬКО БАЙТ ТЕЛА МЫ РЕАЛЬНО ПРОЧИТАЛИ — и это не то же, что `blob.size`
    и не то же, что заголовок `content-length`.

    `blob` есть только у принятого содержимого, поэтому размер тела, которое
    приёмка ОТКЛОНИЛА, до этой правки не сохранялся нигде: ни в `FetchResult`,
    ни в строке `fetch` (её `content_size` — размер СОХРАНЁННОГО тела и таким
    остаётся). Между тем именно он различает два совершенно разных отказа под
    одним исходом `unknown_failure`: «тело пришло, а мы не смогли его назвать»
    и «тела не было вовсе». В приёмочном прогоне этапа 1 семь мёртвых задач
    Check Point — второй случай (интерстишиал AWS WAF: код 202, тип `text/html`,
    `content-length: 0`), и по одному лишь исходу он неотличим от первого.

    Число НАШЕ, а не серверное: `content-length` из `headers` — обещание
    сервера, которое он вправе не сдержать, а на превышении потолка размера
    чтение обрывается посреди потока и заголовок разошёлся бы с
    действительностью на порядок.

    `None` — ответа не было вовсе (сетевая ошибка, таймаут): ноль означал бы
    пустое тело, то есть состоявшийся ответ, а его не было. Единственный
    потребитель сегодня — текст отказа в `task.last_error`
    (`pipeline._response_facts`)."""


def _elapsed_ms(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


def _conditional_headers(validators: Validators | None) -> dict[str, str]:
    """Заголовки условного запроса — ТОЛЬКО по непустым значениям.

    Если известны оба валидатора, отправляются оба: RFC 9110 §13.1.3
    предписывает получателю игнорировать `If-Modified-Since` при наличии
    `If-None-Match`, так что это законно и безопасно, а сервер, который
    поддерживает лишь один из двух, получает тот, который понимает.

    Пустой словарь означает ровно одно — запрос безусловный, и ответ 304 на
    него будет нарушением протокола (см. ветку 304 в `fetch`).
    """
    if validators is None:
        return {}
    headers: dict[str, str] = {}
    if validators.etag is not None:
        headers["If-None-Match"] = validators.etag
    if validators.last_modified is not None:
        headers["If-Modified-Since"] = validators.last_modified
    return headers


def _no_response_result(outcome: Outcome, url: str, elapsed_ms: int) -> FetchResult:
    """Общий конструктор `FetchResult` для веток, где ответ не был получен
    вообще (сетевая ошибка, таймаут) — `final_url` в этом случае остаётся
    запрошенным адресом: лучшего кандидата у нас нет."""
    return FetchResult(
        outcome=outcome,
        final_url=url,
        status_code=None,
        headers={},
        blob=None,
        elapsed_ms=elapsed_ms,
        cascade_step=_PLAIN_CASCADE_STEP,
    )


ACCEPT_ENCODING = "gzip, deflate"
"""ЧТО МЫ СОГЛАСНЫ ПРИНЯТЬ СЖАТЫМ — объявляется НАМИ, а не берётся у `httpx`.

Ровно тот набор, который `httpx` 0.28.1 объявляет сам (замерено:
`httpx.Client().headers["accept-encoding"] == "gzip, deflate"`), поэтому ни
трафик, ни то, как нас видит чужой сервер, эта строка не меняет. Она нужна
затем, чтобы объявленное и распаковываемое (`_INFLATED`) стояли рядом и не
разошлись молча: набор `httpx` собирается из УСТАНОВЛЕННЫХ пакетов
(`brotli`, `zstandard` расширяют его сами по факту установки), то есть
поставленная кем-то зависимость иначе тихо добавила бы в заголовок кодировку,
которой у нас нет распаковщика.
"""

_INFLATED: dict[str, int] = {"gzip": zlib.MAX_WBITS | 16, "deflate": zlib.MAX_WBITS}
"""Транспортные кодировки, которые мы распаковываем САМИ, и окно zlib к каждой."""


class _Inflater:
    """Распаковщик одной транспортной кодировки С ПОТОЛКОМ НА ВЫХОДЕ.

    Весь смысл — во втором аргументе `zlib.decompressobj().decompress`:
    `max_length` обрывает распаковку по РАЗЖАТОМУ размеру, а нераспакованный
    остаток входа остаётся в `unconsumed_tail`, то есть занимает не больше
    сетевого куска. Декодер `httpx` этого аргумента не передаёт (замерено на
    0.28.1: `GZipDecoder.decode` вызывает `decompress(data)` без потолка), и
    именно поэтому потолок тела у нас не держался.
    """

    __slots__ = ("_object", "_untried_raw_deflate", "tail")

    def __init__(self, coding: str) -> None:
        self._object = zlib.decompressobj(_INFLATED[coding])
        # «deflate» в дикой природе бывает и без zlib-обёртки; запасной разбор
        # — тот же, что у `httpx.DeflateDecoder`, и по той же причине.
        self._untried_raw_deflate = coding == "deflate"
        self.tail = b""

    def feed(self, data: bytes, room: int) -> bytes:
        """Разжать очередной вход, отдав НЕ БОЛЬШЕ `room` байт.

        Остаток входа — в `tail`; вызывающий обязан скормить его обратно, пока
        тот непуст либо пока не кончилось место.
        """
        try:
            out = self._object.decompress(data, room)
        except zlib.error as error:
            if self._untried_raw_deflate:
                self._object = zlib.decompressobj(-zlib.MAX_WBITS)
                self._untried_raw_deflate = False
                return self.feed(data, room)
            # Тем же исключением, что бросил бы `httpx`: оно подкласс
            # `httpx.RequestError`, а на него у обоих вызывающих уже есть
            # названный отказ. Свой тип исключения завёл бы второй, никем не
            # пойманный путь наружу.
            raise httpx.DecodingError(str(error)) from error
        self._untried_raw_deflate = False
        self.tail = self._object.unconsumed_tail
        return out


def _codings(headers: httpx.Headers) -> list[str]:
    """Транспортные кодировки ответа, `identity` не считается кодировкой.

    Разбор тот же, что у `httpx._models.Response._decoder`: список по запятым,
    регистр не важен.
    """
    declared = headers.get_list("content-encoding", split_commas=True)
    return [value for value in (item.strip().lower() for item in declared) if value != "identity"]


async def read_body_with_cap(response: httpx.Response, cap: int) -> tuple[bytearray, bool]:
    """Прочитать тело потоком, не дав ему занять больше потолка. Второе
    значение — «потолок превышен».

    ПОЧЕМУ РАСПАКОВКА ОТОБРАНА У `httpx`. `response.aiter_bytes()` отдаёт уже
    разжатые куски: каждый СЕТЕВОЙ кусок распаковывается ЦЕЛИКОМ до того, как
    наш счётчик сравнится с потолком, и прервать поток можно только после.
    Замерено на настоящем сокете (`httpx` 0.28.1, Python 3.13, тело из нулей,
    коэффициент 1028,8): сетевой кусок — 65 536 Б, первый же разжатый кусок из
    него — 67 300 592 Б, то есть 64,2 МиБ при потолке в 10 МиБ. Пик
    `tracemalloc` на этом ответе — 142,3 МиБ у загрузчика (потолок 10 МиБ) и
    193,8 МиБ у ворот `robots.txt` (потолок 512 КиБ, у ворот к разжатому куску
    добавляется копия в `bytes(body)`); RSS процесса рос на 136 и 201 МиБ. Под
    `mem_limit: 2g` приёмочного контейнера это несколько ответов до OOM всего
    процесса.

    ТРИ ВЕТКИ, И ГРАНИЦА МЕЖДУ НИМИ — ЗАЯВЛЕННАЯ КОДИРОВКА, А НЕ ВКУС.

    1. Кодировки нет вовсе (или она `identity`) — читаем `aiter_bytes()`,
       буква в букву как раньше: распаковывать нечего, декодер `httpx` на этом
       пути пустой, а `body_size` продолжает считать ПРОЧИТАННЫЕ куски
       целиком, как обещает его докстринг. Эта же ветка — единственная, по
       которой ходит `httpx.MockTransport` с телом-байтами: у такого ответа
       поток уже вычитан конструктором, и `aiter_raw()` на нём бросает
       `StreamConsumed`.
    2. Ровно одна кодировка, и она наша (`_INFLATED`) — берём СЫРЫЕ куски
       (`aiter_raw()`) и разжимаем сами с потолком. Пик после этого — потолок
       плюс один сетевой кусок, и он не зависит от коэффициента сжатия.
    3. Всё остальное — кодировка, которой мы не знаем, либо ЦЕПОЧКА кодировок:
       сырые куски отдаются как есть, без распаковки. Для незнакомой
       кодировки это ровно сегодняшнее поведение (`httpx` неизвестные
       кодировки молча пропускает мимо декодера, `SUPPORTED_DECODERS[value]`
       под `except KeyError: continue`). Для цепочки — расхождение, и оно
       названо: `httpx` её разжал бы, мы нет, и тело уйдёт в приёмку
       нераспакованным, то есть будет отвергнуто. Цена принята сознательно:
       двойное транспортное сжатие в дикой природе не встречается, а
       распаковщик о двух ступенях — вторая поверхность, на которой потолок
       пришлось бы доказывать заново.

    `flush()` у распаковщика НЕ вызывается, и это не забывчивость: у него нет
    потолка на выход вовсе (`Decompress.flush(length)` — начальный размер
    буфера, а не предел), то есть он вернул бы ровно ту дыру, которую эта
    функция закрывает. Терять на этом нечего: весь разжатый выход рождается из
    входа, а вход мы скармливаем до пустого `tail`.
    """
    codings = _codings(response.headers)
    inflater = _Inflater(codings[0]) if len(codings) == 1 and codings[0] in _INFLATED else None
    stream = response.aiter_bytes() if not codings else response.aiter_raw()

    body = bytearray()
    exceeded = False
    async for chunk in stream:
        if inflater is None:
            body.extend(chunk)
        else:
            data = chunk
            while True:
                room = cap + 1 - len(body)
                if room <= 0:
                    break
                out = inflater.feed(data, room)
                data = inflater.tail
                if not out:
                    # Пустой выход означает, что потолок `room` НЕ был достигнут,
                    # то есть вход разобран целиком (`unconsumed_tail` zlib
                    # непуст ровно тогда, когда выход упёрся в потолок, а тогда
                    # `out` длиной в `room` и непуст). Условие выхода написано
                    # по `out`, а не по `data`: цикл, крутящийся, пока непуст
                    # вход, обязан иметь доказательство продвижения, и
                    # доказательство здесь — именно непустой выход.
                    break
                body.extend(out)
        if len(body) > cap:
            # Прерываем ПОСРЕДИ потока — до чтения оставшегося тела ответа.
            # `async with` у вызывающего закроет поток при выходе из блока,
            # довычитывать его не нужно.
            exceeded = True
            break
    return body, exceeded


class Downloader:
    """Скачивает один адрес: обычный GET, потоковая проверка потолка
    размера, приёмка содержимого через `classify.classify_body`."""

    def __init__(self, client: httpx.AsyncClient, settings: Settings, blobs: BlobStore) -> None:
        self._client = client
        self._settings = settings
        self._blobs = blobs

    async def fetch(
        self,
        url: str,
        validators: Validators | None = None,
        *,
        expecting: BodyExpectation = BodyExpectation.ARTICLE,
    ) -> FetchResult:
        """Одна попытка скачивания. `validators` — то, что сервер выдал в
        прошлый раз по ЭТОМУ ЖЕ адресу; их наличие делает запрос условным.

        `expecting` — ЧЕГО ЖДУТ ОТ ТЕЛА, и загрузчик этого знать не может:
        `Downloader` — общая ступень для точки входа источника и для отдельной
        страницы, а из ответа роль адреса не выводится ничем. Единственное, на
        что параметр влияет, — приёмка содержимого (`classify_body`); сам
        запрос от него не зависит ни одним заголовком. Умолчание — вопрос
        страницы, то есть более строгий из двух (см. докстринг `classify`).

        `Cache-Control: max-age=0` не отправляется никогда и заводить его здесь
        нельзя: у предшественника он стоял в заголовках, то есть кэш
        отключался НАМЕРЕННО, и ценой были 10 635 ответов «такая статья уже
        есть» против 405 новых. Сторож — `test_cache_control_max_age_zero_is_never_sent`.

        `Accept-Encoding` ставится явно и совпадает с тем, что `httpx` объявил
        бы сам, — то есть сжатие мы по-прежнему принимаем и обычным клиентом
        быть не перестаём. Зачем тогда ставить, разобрано у `ACCEPT_ENCODING`;
        как при этом держится потолок — у `read_body_with_cap`.
        """
        started = time.monotonic()
        requested = normalize_url(url)
        headers = {
            "User-Agent": self._settings.user_agent,
            "Accept-Encoding": ACCEPT_ENCODING,
            **_conditional_headers(validators),
        }
        try:
            async with self._client.stream("GET", url, headers=headers) as response:
                body, exceeded = await read_body_with_cap(
                    response, self._settings.max_response_bytes
                )
                elapsed_ms = _elapsed_ms(started)
                final_url = str(response.url)
                response_headers = dict(response.headers)
                # Регистронезависимо: `httpx.Headers` — сам по себе
                # регистронезависимое отображение, и разбирать `dict` выше по
                # ключам было бы второй, ошибающейся копией того же чтения.
                etag = response.headers.get("etag")
                last_modified = response.headers.get("last-modified")

                if exceeded:
                    # Ревью задачи 9 (Finding 1): раньше здесь стоял
                    # `UNKNOWN_FAILURE` — это НЕ то же самое, что "не смогли
                    # классифицировать": превышение settings.max_response_bytes
                    # это конкретное, именуемое условие (внешний мир оказался
                    # больше, чем мы согласны принять), а `UNKNOWN_FAILURE`
                    # существует ровно для того, чтобы НЕ прятать такие
                    # состояния под общим ярлыком — предшественник так
                    # потерял разницу между четырьмя разными причинами под
                    # одним сообщением об ошибке. Это не таймаут (тело
                    # пришло, просто его слишком много) — отсюда отдельное
                    # значение, а не подмена TIMEOUT.
                    return FetchResult(
                        outcome=Outcome.RESPONSE_TOO_LARGE,
                        final_url=final_url,
                        status_code=response.status_code,
                        headers=response_headers,
                        blob=None,
                        elapsed_ms=elapsed_ms,
                        cascade_step=_PLAIN_CASCADE_STEP,
                        etag=etag,
                        last_modified=last_modified,
                        body_size=len(body),
                    )

                final_normalized = normalize_url(final_url)
                moved = (
                    requested is not None
                    and final_normalized is not None
                    and final_normalized.value != requested.value
                )
                if (
                    requested is not None
                    and final_normalized is not None
                    and final_normalized.host != requested.host
                ):
                    # Редирект увёл на другой хост. Этап 0 трактует ЛЮБУЮ
                    # смену хоста как подозрительную и требующую внимания
                    # человека/более поздних этапов, а не как безопасную —
                    # в т.ч. смену поддомена: тихо довериться редиректу
                    # здесь опаснее, чем один раз лишний раз пометить его
                    # типизированным исходом (см. отчёт по задаче).
                    return FetchResult(
                        outcome=Outcome.REDIRECT_OFFSITE,
                        final_url=final_url,
                        status_code=response.status_code,
                        headers=response_headers,
                        blob=None,
                        elapsed_ms=elapsed_ms,
                        cascade_step=_PLAIN_CASCADE_STEP,
                        etag=etag,
                        last_modified=last_modified,
                        body_size=len(body),
                    )

                if moved and expecting is BodyExpectation.ARTICLE:
                    # РЕДИРЕКТ В ПРЕДЕЛАХ ХОСТА — ГЛАВНАЯ ДЫРА ПЕРВОГО
                    # ПРОГОНА ЭТАПА 1 (до починок): 148 адресов из 4300
                    # принятых на стадии загрузки. Раньше сравнивался
                    # только ХОСТ, поэтому `/blog/<статья>` -> `/blog/`
                    # проходил молча, а `classify_body` про адрес не знает
                    # вовсе — её вход это код, заголовки и тело. Индекс блога
                    # валидный HTML без маркеров, значит `ACCEPTED`: 143 адреса
                    # Cato Networks получили одно и то же пятимегабайтное тело
                    # (одна сумма sha256 на 96 адресов), и все они закрыты
                    # публикациями навсегда.
                    #
                    # ПОЧЕМУ ЗДЕСЬ НЕ РАЗЛИЧАЮТСЯ ПЕРЕЕЗД И ПОДМЕНА. Из 148
                    # редиректов 13 вели на настоящую переехавшую статью
                    # (сменился slug), 135 — на индекс, главную или продуктовую
                    # страницу. По одному лишь адресу они не различаются ничем,
                    # и правило этапа требует при сомнении выбирать видимый
                    # отказ. Ответ поэтому один на оба случая: тело НЕ
                    # принимается под запрошенным адресом — и всё. За конечным
                    # адресом конвейер НЕ ИДЁТ, хотя первая редакция шла;
                    # почему счёт по корпусу это запретил, разобрано у
                    # `Outcome.ADDRESS_MOVED`.
                    #
                    # ВОПРОС ЗАДАЁТСЯ ТОЛЬКО СТРАНИЦЕ (`expecting`). У точки
                    # входа конечный адрес — БАЗА достройки ссылок
                    # (`urljoin(final_url, href)`), и редирект на ней
                    # (`/feed` -> `/feed/atom.xml`) норма: чем оказалось тело,
                    # решает сборщик разбором, а не мы сравнением адресов. Объяви
                    # переезд и здесь — источник, отвечающий редиректом на своей
                    # точке входа, не обошёлся бы ни разу.
                    #
                    # СРАВНИВАЮТСЯ НОРМАЛИЗОВАННЫЕ ЗНАЧЕНИЯ ЦЕЛИКОМ, а не пути:
                    # `normalize_url` уже сводит `http` -> `https`, `www.`,
                    # хвостовой слэш и метки рассылки, то есть «тот же адрес в
                    # другой записи» сюда не доходит. На корпусе прогона
                    # проверено: расхождение по значению дало ровно те же 148
                    # строк, что и сравнение по путям, — расхождений только в
                    # параметрах запроса нет ни одного. Значит защищаться
                    # приходится от БУДУЩЕГО, и сторож заведён именно на это
                    # различие (`test_a_redirect_that_only_changes_a_query_
                    # parameter_is_another_address`): без него замена сравнения
                    # значений на сравнение путей проходила молча — найдено
                    # мутацией в ревью.
                    return FetchResult(
                        outcome=Outcome.ADDRESS_MOVED,
                        final_url=final_url,
                        status_code=response.status_code,
                        headers=response_headers,
                        blob=None,
                        elapsed_ms=elapsed_ms,
                        cascade_step=_PLAIN_CASCADE_STEP,
                        etag=etag,
                        last_modified=last_modified,
                        body_size=len(body),
                    )

                if response.status_code == 304:
                    # ВЕТКА ПЕРЕЕЗДА СТОИТ ВЫШЕ ЭТОЙ, и сегодня это ничего не
                    # решает: условные запросы шлёт только обход листинга
                    # (`_process_collect_list`), а листингу вопрос о переезде не
                    # задаётся вовсе. Как только условные запросы дойдут до
                    # страниц (докстринг `NOT_MODIFIED` прямо это обещает),
                    # порядок станет решающим: переехавшая страница ответит
                    # `ADDRESS_MOVED`, а не `NOT_MODIFIED`. Это и есть верный
                    # ответ — валидаторы хранятся ПО АДРЕСУ, и «не изменилось»
                    # про чужой адрес было бы утверждением о том, чего мы не
                    # проверяли, — но написано это здесь затем, чтобы порядок
                    # не выглядел случайным.
                    #
                    # ВЕТКА СТОИТ ПЕРЕД `classify_body` — иначе 304 как не-2xx
                    # стал бы `source_unreachable`, то есть исправно работающий
                    # кэш выглядел бы недоступным источником и растил счётчик
                    # неудач. Тела здесь нет по определению, поэтому потолок
                    # размера выше сработать не мог, а хранилище копий не
                    # трогается вовсе: скачивать нечего.
                    #
                    # 304 БЕЗ ОТПРАВЛЕННЫХ НАМИ ВАЛИДАТОРОВ — нарушение
                    # протокола (304 бывает только ответом на условный запрос).
                    # Закрыть по нему задачу терминально значило бы принять
                    # мусор; при сомнении решение смещается в сторону видимого
                    # отказа. Условие спрашивает про ОТПРАВЛЕННЫЕ заголовки, а
                    # не про `validators is None`: `Validators(None, None)` —
                    # тоже безусловный запрос.
                    conditional = bool(_conditional_headers(validators))
                    return FetchResult(
                        outcome=(Outcome.NOT_MODIFIED if conditional else Outcome.UNKNOWN_FAILURE),
                        final_url=final_url,
                        status_code=response.status_code,
                        headers=response_headers,
                        blob=None,
                        elapsed_ms=elapsed_ms,
                        cascade_step=_PLAIN_CASCADE_STEP,
                        etag=etag,
                        last_modified=last_modified,
                        body_size=len(body),
                    )

                content = bytes(body)
                outcome = classify_body(response.status_code, response_headers, content, expecting)
                blob: BlobRef | None = None
                if outcome is Outcome.ACCEPTED:
                    blob = await self._blobs.put(content)
                return FetchResult(
                    outcome=outcome,
                    final_url=final_url,
                    status_code=response.status_code,
                    headers=response_headers,
                    blob=blob,
                    elapsed_ms=elapsed_ms,
                    cascade_step=_PLAIN_CASCADE_STEP,
                    etag=etag,
                    last_modified=last_modified,
                    body_size=len(body),
                )
        except (httpx.ConnectError, httpx.ConnectTimeout):
            # `ConnectTimeout` — подкласс `TimeoutException` (httpx._exceptions:
            # TimeoutException -> ConnectTimeout), поэтому эта ветка обязана
            # стоять РАНЬШЕ общего `except httpx.TimeoutException` ниже —
            # иначе более широкий except перехватил бы её первым и присвоил
            # неверный исход (TIMEOUT вместо SOURCE_UNREACHABLE). DNS-ошибка
            # у httpx тоже оборачивается в ConnectError, отдельной ветки не
            # требует.
            return _no_response_result(Outcome.SOURCE_UNREACHABLE, url, _elapsed_ms(started))
        except httpx.TimeoutException:
            return _no_response_result(Outcome.TIMEOUT, url, _elapsed_ms(started))
        except httpx.RequestError:
            # Прочие транспортные ошибки (протокол, слишком много
            # редиректов и т.п.) явно в решении задачи не перечислены, но
            # по смыслу ближе всего к «источник недостижим», а не к
            # обобщённому исходу.
            return _no_response_result(Outcome.SOURCE_UNREACHABLE, url, _elapsed_ms(started))
        except (httpx.InvalidURL, ValueError):
            # Адрес, который не является адресом (аудит этапа 0, находка
            # 4.1). `httpx.InvalidURL` — НЕ подкласс `httpx.RequestError`
            # (проверено прогоном), поэтому ни одна ветка выше его не видела
            # и исключение уходило наружу — в `Pipeline.run_once`, где до
            # правки находки 4.2 убивало всю пачку задач. Поверхность узкая и
            # измерена: из шестнадцати кривых адресов наружу уходили ровно
            # два — с нечитаемым портом (`http://example.com:notaport/x`) и с
            # незакрытой скобкой IPv6 (`http://[::1/x`); прочие («не адрес
            # вовсе», пробел в имени хоста, `ftp://`, пустая строка) уже
            # давали корректный `source_unreachable`, и этот исход выбран
            # здесь ровно для того, чтобы кривой адрес не разделялся на два
            # разных исхода в зависимости от того, каким именно способом он
            # кривой.
            #
            # `ValueError` ловится вместе с ним намеренно широко: `httpx`
            # роняет его из разбора адреса не только через `InvalidURL` (в
            # т.ч. из обработки cookie на уже полученном ответе), а цена
            # ошибки здесь несимметрична — «взять не удалось» не создаёт
            # публикации, адрес берётся на следующем обходе, отказ виден в
            # журнале и метриках, тогда как исключение наружу стоит пачки
            # задач (см. правило в `fetching/classify.py`). Оборотная
            # сторона названа честно: `ValueError`, брошенный нашим
            # собственным кодом внутри `try` выше, тоже станет здесь видимым
            # отказом, а не упадёт наружу.
            return _no_response_result(Outcome.SOURCE_UNREACHABLE, url, _elapsed_ms(started))
