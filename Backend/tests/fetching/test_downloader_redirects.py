"""Юнит-тесты `Downloader`, не входящие в шесть обязательных тестов брифа:
финальный адрес после редиректа, редирект на чужой хост, и порядок
перехвата исключений httpx (`ConnectTimeout` — подкласс `TimeoutException`,
см. докстринг `downloader.py`)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from orion_aggregator.config import Settings, get_settings
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.classify import BodyExpectation
from orion_aggregator.fetching.client import make_http_client
from orion_aggregator.fetching.downloader import Downloader
from orion_aggregator.storage.filesystem import FilesystemBlobStore

pytestmark = pytest.mark.asyncio

_ARTICLE_BODY = (
    "<html><head><title>Разбор атаки на цепочку поставок</title></head>"
    "<body><h1>Разбор атаки на цепочку поставок</h1><p>Полноценный текст "
    "статьи: он заведомо длиннее порога пустоты и не содержит ни одного "
    "маркера заглушки, поэтому приёмку по содержанию проходит.</p></body></html>"
).encode()
"""Тело, которое `classify_body` ПРИНИМАЕТ. Существует затем, чтобы тесты
редиректа проверяли ПОРЯДОК веток, а не подсовывали заглушку, отвергаемую
приёмкой при любом порядке: с телом, которое приёмку не проходит, проверка
чужого хоста может стоять где угодно — исход всё равно не будет `ACCEPTED`.
Контроль «это тело действительно принимается» стоит прямо в тесте ниже."""


@pytest_asyncio.fixture
async def make_downloader(
    tmp_path: Path,
) -> AsyncIterator[Callable[..., Downloader]]:
    """Возвращает фабрику: обработчик MockTransport -> готовый `Downloader`.
    Закрывает ВСЕ созданные за тест клиенты по завершении, не заставляя
    каждый тест делать это вручную.

    Необязательный `settings` нужен тесту потолка размера: дефолтный потолок
    — 10 МиБ, и тело такого размера в тесте не нужно никому."""
    clients: list[httpx.AsyncClient] = []

    def factory(
        handler: Callable[[httpx.Request], httpx.Response],
        *,
        settings: Settings | None = None,
    ) -> Downloader:
        transport = httpx.MockTransport(handler)
        resolved = settings if settings is not None else get_settings()
        # Через прод-фабрику, а не своим конструктором: параметры клиента —
        # часть проверяемого поведения (см. tests/fetching/test_client.py).
        client = make_http_client(resolved, transport=transport)
        clients.append(client)
        return Downloader(client, resolved, FilesystemBlobStore(tmp_path))

    yield factory

    for client in clients:
        await client.aclose()


async def test_final_url_reflects_a_same_host_redirect(make_downloader) -> None:
    """`final_url` — адрес ПОСЛЕ редиректа, не адрес запроса. Это поле, ради
    которого существует вся задача (см. докстринг downloader.py, п.3).

    Исход при этом `ADDRESS_MOVED`, а не `ACCEPTED`, и это ровно та правка,
    которую потребовал приёмочный прогон этапа 1: тело, полученное по другому
    адресу, под запрошенным не принимается. Само поле `final_url` от этого
    стало НУЖНЕЕ, а не декоративнее — по нему конвейер ставит задачу на
    конечный адрес."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/old-path":
            return httpx.Response(302, headers={"location": "https://a.example/new-path"})
        return httpx.Response(
            200,
            content=(
                "<html><head><title>ok</title></head><body>"
                "<p>содержимое достаточно длинное, чтобы не быть пустым</p></body></html>"
            ).encode(),
            headers={"content-type": "text/html"},
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/old-path")
    assert result.final_url == "https://a.example/new-path"
    assert result.outcome is Outcome.ADDRESS_MOVED


async def test_a_redirect_to_another_address_of_the_same_host_is_not_the_page_we_asked_for(
    make_downloader,
) -> None:
    """ГЛАВНАЯ ДЫРА ПРИЁМОЧНОГО ПРОГОНА ЭТАПА 1: 148 адресов из 4300.

    Сравнивался только ХОСТ, поэтому редирект `/blog/<статья>` -> `/blog/`
    проходил молча, а `classify_body` про адрес не знает вовсе: индекс блога —
    валидный HTML без маркеров, значит `ACCEPTED`. 101 адрес Cato Networks
    получил один и тот же пятимегабайтный индекс блога (одна сумма sha256 на
    96 адресов), и все они записаны принятыми статьями НАВСЕГДА.

    Тело здесь — настоящая статья (`_ARTICLE_BODY`), то есть проверка стоит
    ДО приёмки по содержанию и цена ошибки максимальная: приёмка, отработав
    первой, положила бы это тело на полку под ЧУЖИМ адресом."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/blog/an-article":
            return httpx.Response(302, headers={"location": "https://a.example/blog/"})
        return httpx.Response(
            200, content=_ARTICLE_BODY, headers={"content-type": "text/html; charset=utf-8"}
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/blog/an-article")

    assert result.outcome is Outcome.ADDRESS_MOVED
    assert result.blob is None, "тело чужого адреса легло в хранилище"
    assert result.final_url == "https://a.example/blog/", (
        "конечный адрес потерян: он единственная запись о том, КУДА увело, — "
        "по ней разбирают, подмена это или переезд (`Fetch.final_url`)"
    )


async def test_a_redirect_that_only_changes_a_query_parameter_is_another_address(
    make_downloader,
) -> None:
    """СТОРОЖ НА СРАВНЕНИЕ ЗНАЧЕНИЙ, А НЕ ПУТЕЙ, которого не было: ревью
    показало мутацией, что сравнение можно заменить на сравнение путей
    (`.split("?")[0]`) и вся сюита останется зелёной — ни одна фикстура
    редиректа не меняла ТОЛЬКО параметр запроса.

    Различие не косметическое: `url_normalized` — ключ дедупликации И ключ
    публикации, и параметры запроса в него входят (снимаются только метки
    рассылки). Тело, полученное по `?id=2`, положенное на полку под `?id=1`, —
    это ровно та ложная приёмка, которую чинит вся задача, только в мелком
    масштабе.

    На корпусе прогона таких расхождений ноль — значит сторож защищает от
    будущей регрессии, а не от прошлой."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/p?id=1":
            return httpx.Response(302, headers={"location": "https://a.example/p?id=2"})
        return httpx.Response(
            200, content=_ARTICLE_BODY, headers={"content-type": "text/html; charset=utf-8"}
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/p?id=1")

    assert result.outcome is Outcome.ADDRESS_MOVED, (
        "тело адреса ?id=2 принято под адресом ?id=1: сравниваются пути, а не адреса"
    )
    assert result.blob is None


async def test_a_redirect_that_ends_on_a_missing_page_is_still_called_a_move(
    make_downloader,
) -> None:
    """НАЗВАННОЕ СЛЕДСТВИЕ ПОРЯДКА ВЕТОК, а не случайность: адрес сравнивается
    ДО приёмки тела, поэтому редирект, приведший на 404, называется переездом, а
    не «страница не найдена». Так же ведёт себя и соседняя проверка чужого
    хоста, и по той же причине: ответ описывает ДРУГОЙ адрес, каким бы ни был
    его код, а про запрошенный мы по-прежнему не знаем ничего.

    Цена — одно имя вместо другого, и не более: за конечным адресом конвейер
    не идёт вовсе, а оба исхода АДРЕС не закрывают, поэтому запрошенный адрес
    берётся на следующем обходе в обоих случаях. Код конечного ответа при этом
    сохранён в строке загрузки — по нему видно, что там было 404."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/blog/an-article":
            return httpx.Response(302, headers={"location": "https://a.example/blog/gone"})
        return httpx.Response(
            404,
            content=b"<html><head><title>404 Not Found</title></head><body></body></html>",
            headers={"content-type": "text/html"},
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/blog/an-article")

    assert result.outcome is Outcome.ADDRESS_MOVED
    assert result.status_code == 404, "код конечного ответа потерян — разбирать будет нечем"


async def test_a_redirect_that_only_normalisation_undoes_is_the_same_address(
    make_downloader,
) -> None:
    """ЛОЖНЫХ ОТКАЗОВ БЫТЬ НЕ ДОЛЖНО на том, что и так один адрес: `http` ->
    `https`, `www.` <-> без него, хвостовой слэш, метка рассылки в параметрах.
    Все четыре различия `normalize_url` сводит сама, и сравнение идёт по её
    результату, а не по строке ответа."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "http://a.example/blog/an-article":
            return httpx.Response(
                301,
                headers={"location": "https://www.a.example/blog/an-article/?utm_source=rss"},
            )
        return httpx.Response(
            200, content=_ARTICLE_BODY, headers={"content-type": "text/html; charset=utf-8"}
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("http://a.example/blog/an-article")

    assert result.outcome is Outcome.ACCEPTED, (
        "тот же самый адрес в другой записи объявлен переехавшим — это ложный отказ "
        "на каждой странице каждого источника, который отвечает редиректом на https"
    )
    assert result.blob is not None


async def test_a_listing_that_redirects_within_its_host_is_still_collected(
    make_downloader,
) -> None:
    """ВОПРОС ЗАДАЁТСЯ ТОЛЬКО СТРАНИЦЕ. У точки входа конечный адрес — это
    БАЗА для достройки ссылок (`urljoin(result.final_url, ...)`), и редирект
    `/sitemap.xml` -> `/sitemap_index.xml` для неё норма, а не подмена: чем
    оказалось тело, решает сборщик разбором. Объяви переезд и здесь — и
    источник, отвечающий редиректом на своей точке входа, не обошёлся бы ни
    разу, а разбор ленты не начался бы вовсе."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/feed":
            return httpx.Response(302, headers={"location": "https://a.example/feed/atom.xml"})
        return httpx.Response(
            200,
            content=(
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<feed xmlns="http://www.w3.org/2005/Atom"><title>Лента</title>'
                "<id>https://a.example/feed/atom.xml</id></feed>"
            ).encode(),
            headers={"content-type": "application/atom+xml; charset=utf-8"},
        )

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/feed", expecting=BodyExpectation.LISTING)

    assert result.outcome is Outcome.ACCEPTED
    assert result.final_url == "https://a.example/feed/atom.xml"


async def test_a_redirect_to_a_different_host_is_flagged_offsite(make_downloader) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/moved":
            return httpx.Response(302, headers={"location": "https://parked-domain.example/"})
        return httpx.Response(200, content=b"whatever", headers={"content-type": "text/html"})

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/moved")
    assert result.outcome is Outcome.REDIRECT_OFFSITE
    assert result.blob is None
    assert result.final_url == "https://parked-domain.example/"


async def test_an_offsite_redirect_is_flagged_before_the_body_is_ever_accepted(
    make_downloader, tmp_path: Path
) -> None:
    """Проверка чужого хоста стоит ДО приёмки по содержанию — и это порядок,
    а не совпадение. Тест выше подаёт тело в 8 байт, которое приёмку не
    проходит НИКОГДА, поэтому при любом порядке веток даёт не-`ACCEPTED` и
    порядок не сторожит вовсе.

    Здесь тело — полноценная статья (`_ARTICLE_BODY`), и цена ошибки
    максимальная: если приёмка отработает первой, припаркованный домен
    получит `ACCEPTED`, его тело ляжет в хранилище, `pipeline._is_settled`
    закроет адрес НАВСЕГДА (`upsert` умеет только `on_conflict_do_nothing`),
    и снаружи паркинг будет неотличим от взятой статьи.

    Контроль «тело действительно принимается» идёт ВТОРЫМ вызовом,
    после проверки пустоты хранилища: иначе он сам положил бы туда blob."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/moved":
            return httpx.Response(302, headers={"location": "https://parked-domain.example/"})
        return httpx.Response(200, content=_ARTICLE_BODY, headers={"content-type": "text/html"})

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/moved")
    assert result.outcome is Outcome.REDIRECT_OFFSITE
    assert result.blob is None
    assert list(tmp_path.rglob("*.gz")) == []

    accepted = await downloader.fetch("https://parked-domain.example/")
    assert accepted.outcome is Outcome.ACCEPTED
    assert accepted.blob is not None


async def test_a_redirect_to_a_subdomain_of_the_requested_host_is_offsite(
    make_downloader, tmp_path: Path
) -> None:
    """«ЛЮБАЯ смена хоста, в т.ч. смену поддомена» из докстринга
    `Downloader.fetch` — сравнение хостов ТОЧНОЕ, а не по суффиксу.
    Сравнение через `endswith` считало бы `parked.a.example` своим для
    `a.example`, и припаркованный поддомен с полноценной страницей уходил бы
    в `ACCEPTED` — молчаливая безвозвратная потеря адреса."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://a.example/moved":
            return httpx.Response(302, headers={"location": "https://parked.a.example/"})
        return httpx.Response(200, content=_ARTICLE_BODY, headers={"content-type": "text/html"})

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/moved")
    assert result.outcome is Outcome.REDIRECT_OFFSITE
    assert result.final_url == "https://parked.a.example/"
    assert result.blob is None
    assert list(tmp_path.rglob("*.gz")) == []


async def test_a_redirect_to_a_lookalike_suffix_host_is_offsite(
    make_downloader, tmp_path: Path
) -> None:
    """Вторая половина того же: `evil-example.com` ЗАКАНЧИВАЕТСЯ на
    `example.com`, не будучи ни им, ни его поддоменом. Суффиксное сравнение
    пропускало бы и подмену имени целиком."""

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://example.com/moved":
            return httpx.Response(302, headers={"location": "https://evil-example.com/"})
        return httpx.Response(200, content=_ARTICLE_BODY, headers={"content-type": "text/html"})

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://example.com/moved")
    assert result.outcome is Outcome.REDIRECT_OFFSITE
    assert result.final_url == "https://evil-example.com/"
    assert result.blob is None
    assert list(tmp_path.rglob("*.gz")) == []


async def test_connect_error_maps_to_source_unreachable(make_downloader) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/down")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.blob is None
    assert result.status_code is None


async def test_connect_timeout_maps_to_source_unreachable_not_timeout(make_downloader) -> None:
    """`httpx.ConnectTimeout` — ПОДКЛАСС `httpx.TimeoutException`. Если бы
    ветка `except httpx.TimeoutException` в `Downloader.fetch` стояла раньше
    `except (httpx.ConnectError, httpx.ConnectTimeout)`, этот тест поймал бы
    исход TIMEOUT вместо правильного SOURCE_UNREACHABLE."""

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("connect timed out", request=request)

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/slow-to-connect")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE


async def test_read_timeout_maps_to_timeout(make_downloader) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("read timed out", request=request)

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/slow-to-respond")
    assert result.outcome is Outcome.TIMEOUT


async def test_a_redirect_loop_maps_to_source_unreachable_not_a_generic_outcome(
    make_downloader,
) -> None:
    """Прочие транспортные ошибки (`httpx.RequestError` помимо соединения и
    таймаута) обязаны получать ИМЕНОВАННЫЙ исход. Цепочка длиннее
    `max_redirects` упирается в `httpx.TooManyRedirects` — ровно тот случай,
    который назван в докстринге `fetching/client.py` («подкласс
    `RequestError`, который `Downloader` уже превращает в
    `source_unreachable`»).

    Подмена его на `UNKNOWN_FAILURE` публикации не создаёт и потому дёшева,
    но прячет названную причину под общим ярлыком и жжёт SLO
    `generic_outcome_share` — ровно тот провал предшественника (четыре
    разные причины под одним сообщением об ошибке), против которого написан
    модуль. Ошибка настоящая, а не гипотетическая: цикл редиректов —
    обычное состояние сломанной CMS."""

    def handler(request: httpx.Request) -> httpx.Response:
        # Каждый шаг ведёт на новый адрес того же хоста — цепочка не
        # зацикливается на одном URL, а именно упирается в `max_redirects`.
        return httpx.Response(302, headers={"location": f"{request.url}x"})

    downloader = make_downloader(handler)
    result = await downloader.fetch("https://a.example/hop")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.status_code is None
    assert result.blob is None


async def test_a_body_of_exactly_the_size_cap_is_accepted(make_downloader) -> None:
    """Граница потолка размера: потолок ПРЕВЫШАЕТСЯ строго, а не
    достигается. Тело ровно в `max_response_bytes` — это ещё «столько мы
    согласны принять», и `>=` вместо `>` превращал бы его в
    `RESPONSE_TOO_LARGE`.

    Соседнее значение сторожит
    `tests/pipeline/test_walking_skeleton.py::test_downloader_stops_at_the_response_size_cap`
    (20 КиБ при потолке 4 КиБ), а здесь закрыта сторона попадания —
    симметрично паре тестов на `_MIN_BODY_BYTES` в `test_classify.py`."""
    settings = get_settings().model_copy(update={"max_response_bytes": 4096})
    head = "<html><head><title>Статья ровно в потолок</title></head><body><p>".encode()
    tail = b"</p></body></html>"
    body = head + b"x" * (settings.max_response_bytes - len(head) - len(tail)) + tail
    assert len(body) == settings.max_response_bytes

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body, headers={"content-type": "text/html"})

    downloader = make_downloader(handler, settings=settings)
    result = await downloader.fetch("https://a.example/at-the-cap")
    assert result.outcome is Outcome.ACCEPTED
    assert result.blob is not None
    assert result.blob.size == settings.max_response_bytes


async def test_an_unparsable_port_does_not_escape_as_an_exception(make_downloader) -> None:
    """Аудит этапа 0, находка 4.1 (перепроверено прогоном — заявленной в
    аудите таблицы адресов не существует, реальная поверхность узкая).

    `httpx.InvalidURL` — НЕ подкласс `httpx.RequestError`, поэтому ни одна из
    веток перехвата `Downloader.fetch` его не видела, и исключение уходило
    наружу — в `Pipeline.run_once`, где до правки убивало всю пачку задач.
    Из шестнадцати проверенных кривых адресов наружу уходят ровно два: с
    нечитаемым портом (здесь) и с незакрытой скобкой IPv6 (тест ниже);
    остальные (`'не адрес вовсе'`, `'http://exa mple.com/x'`, `'ftp://…'`,
    пустая строка) уже давали корректный `source_unreachable`.

    Исход — группа «взять не удалось», а не «извлечь не удалось»: адрес,
    который не является адресом, — это ровно то, при чём мы до источника не
    дошли, и остальные шесть кривых адресов дают тот же самый исход. Ошибка
    при этом остаётся ВИДИМОЙ (правило `fetching/classify.py`): публикация не
    создаётся, адрес берётся на следующем обходе, отказ записан в журнал.
    """

    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover - не вызывается
        raise AssertionError("до транспорта дело не доходит: адрес не разбирается")

    downloader = make_downloader(handler)
    result = await downloader.fetch("http://example.com:notaport/x")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.blob is None
    assert result.status_code is None


async def test_an_unclosed_ipv6_bracket_does_not_escape_as_an_exception(make_downloader) -> None:
    """Второй из двух реально роняющих адресов: `httpx` разбирает остаток
    `::1/x` как порт и бросает тот же `httpx.InvalidURL: Invalid port`."""

    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover - не вызывается
        raise AssertionError("до транспорта дело не доходит: адрес не разбирается")

    downloader = make_downloader(handler)
    result = await downloader.fetch("http://[::1/x")
    assert result.outcome is Outcome.SOURCE_UNREACHABLE
    assert result.blob is None
