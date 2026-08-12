"""`Downloader` — единственная ступень загрузки этапа 0 (простой GET).

Три измеримых провала предшественника определяют эту реализацию (Task 9
brief, §Context):

1. Загрузки принимались по размеру файла — приёмка передана
   `fetching.classify.classify_body`, отдельной чистой функции; сюда
   попадает только код ответа, потоковая проверка потолка размера и
   определение конечного адреса.
2. Пятисекундный таймаут покрывал и получение ответа, и рендеринг браузером
   разом, из-за чего в 27.6% случаев результат не возвращался вовсе. Этап 0
   не содержит браузерной ступени эскалации (`cascade_step` всегда
   `"plain"`) — она появится этапом 1; таймаут на HTTP-запрос задаётся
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

Поток ответа проверяется через `response.aiter_bytes()` с ручным подсчётом
байт и прерыванием ПОСРЕДИ потока, как только накопленный размер превышает
`settings.max_response_bytes`, — `await response.aread()` здесь нигде не
вызывается: это свело бы на нет весь смысл потокового потолка, сначала
буферизовав ответ целиком.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import httpx

from orion_aggregator.config import Settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.url import normalize_url
from orion_aggregator.fetching.classify import classify_body
from orion_aggregator.storage.protocol import BlobRef, BlobStore

_PLAIN_CASCADE_STEP = "plain"
"""Единственная ступень эскалации этапа 0 — ступень headless-браузера
появится этапом 1 (решение 2 задачи: «в стадии 0 нет второй ступени»)."""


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


def _elapsed_ms(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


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


class Downloader:
    """Скачивает один адрес: обычный GET, потоковая проверка потолка
    размера, приёмка содержимого через `classify.classify_body`."""

    def __init__(self, client: httpx.AsyncClient, settings: Settings, blobs: BlobStore) -> None:
        self._client = client
        self._settings = settings
        self._blobs = blobs

    async def fetch(self, url: str) -> FetchResult:
        started = time.monotonic()
        requested = normalize_url(url)
        headers = {"User-Agent": self._settings.user_agent}
        try:
            async with self._client.stream("GET", url, headers=headers) as response:
                body = bytearray()
                exceeded = False
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > self._settings.max_response_bytes:
                        # Прерываем ПОСРЕДИ потока — до чтения оставшегося
                        # тела ответа. `async with` ниже закроет поток при
                        # выходе из блока, довычитывать его не нужно.
                        exceeded = True
                        break
                elapsed_ms = _elapsed_ms(started)
                final_url = str(response.url)
                response_headers = dict(response.headers)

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
                    )

                final_normalized = normalize_url(final_url)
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
                    )

                content = bytes(body)
                outcome = classify_body(response.status_code, response_headers, content)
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
