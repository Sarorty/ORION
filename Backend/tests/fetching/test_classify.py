"""Юнит-тесты `classify_body` — чистая функция, без сети и без БД (задача 9,
решение 3: эвристики приёмки проверяются отдельно от `Downloader`)."""

from pathlib import Path

from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.fetching.classify import classify_body

_HTML = {"content-type": "text/html; charset=utf-8"}
_FEED = {"content-type": "application/atom+xml; charset=utf-8"}

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"


def _html(body: str) -> bytes:
    return body.encode("utf-8")


def _load_fixture(name: str) -> bytes:
    return (_FIXTURES_DIR / name).read_bytes()


def test_a_normal_article_page_is_accepted() -> None:
    body = _html(
        "<html><head><title>Разбор атаки</title></head>"
        "<body><h1>Разбор атаки</h1><p>Текст статьи, достаточно длинный, "
        "чтобы не считаться пустым телом ответа.</p></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_status_404_is_page_not_found_regardless_of_body() -> None:
    assert classify_body(404, _HTML, _html("<html></html>")) is Outcome.PAGE_NOT_FOUND


def test_status_410_is_page_not_found() -> None:
    assert classify_body(410, _HTML, _html("<html></html>")) is Outcome.PAGE_NOT_FOUND


def test_a_not_found_page_served_with_status_200_in_english_is_detected_by_title() -> None:
    """Ровно случай предшественника (§3.7): код ответа 200, но по
    содержанию — страница «не найдена»."""
    body = _html("<html><head><title>404 Page Not Found</title></head><body></body></html>")
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_a_not_found_page_served_with_status_200_in_russian_is_detected_by_heading() -> None:
    body = _html(
        "<html><head><title>Ошибка</title></head><body><h1>Страница не найдена</h1></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_status_429_is_rate_limited() -> None:
    assert classify_body(429, _HTML, _html("slow down")) is Outcome.RATE_LIMITED


def test_status_403_without_markers_is_paywall() -> None:
    """401/402/403 без узнаваемых маркеров всё равно классифицируются как
    PAYWALL — в словаре исходов нет отдельного значения для «доступ
    запрещён без явного маркера» (см. docstring classify_body)."""
    body = _html("<html><body>Access denied</body></html>")
    assert classify_body(403, _HTML, body) is Outcome.PAYWALL


def test_status_401_with_subscription_marker_is_paywall() -> None:
    body = _html("<html><body>Subscribe to continue reading this article</body></html>")
    assert classify_body(401, _HTML, body) is Outcome.PAYWALL


def test_cloudflare_style_interstitial_is_bot_protection_by_header() -> None:
    headers = {"content-type": "text/html; charset=utf-8", "cf-mitigated": "managed_challenge"}
    body = _html("<html><body>proceeding...</body></html>")
    assert classify_body(403, headers, body) is Outcome.BOT_PROTECTION


def test_cf_mitigated_header_is_bot_protection_regardless_of_body_length() -> None:
    """`cf-mitigated` — заголовок, который ставит инфраструктура источника,
    подделать его содержимым статьи нельзя, поэтому в отличие от текстовых
    маркеров он не привязан к порогу длины тела (сверка 3.3, ответ 6, п.1)."""
    headers = {"content-type": "text/html; charset=utf-8", "cf-mitigated": "managed_challenge"}
    long_article = "<p>Разбор обхода защиты от роботов. " + "x" * 200 + "</p>"
    body = _html(
        f"<html><head><title>Обычная статья</title></head><body>{long_article * 20}</body></html>"
    )
    assert classify_body(403, headers, body) is Outcome.BOT_PROTECTION


def test_bot_protection_interstitial_is_detected_by_title_text_without_the_header() -> None:
    body = _html("<html><head><title>Just a moment...</title></head><body></body></html>")
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_real_bot_protection_fixture_is_still_detected_by_title_without_the_header() -> None:
    """Регрессия: `tests/fixtures/http/bot_protection.html` — настоящий
    короткий интерстишиал (444 байта, маркер в `<title>`) — обязан
    по-прежнему распознаваться и после сужения области поиска маркеров."""
    body = _load_fixture("bot_protection.html")
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_checking_your_browser_marker_in_body_text_is_accepted_not_bot_protection() -> None:
    """Дефект 3.3: статья, ЦИТИРУЮЩАЯ фразу интерстишиала в теле (а не в
    `<title>`), — обычный материал по профильной тематике агрегатора
    (разбор обходов защиты от роботов), а не сама защита. Маркеры теперь
    ищутся только в `<title>`, как и маркеры «не найдено»."""
    body = _html(
        "<html><head><title>Как исследователи обходят защиту CDN</title></head>"
        "<body><p>В статье разбирается, как выглядит характерное сообщение "
        '"Checking your browser before accessing example.com", которое '
        "показывают некоторые CDN, и как боты обходят эту проверку. Текста "
        "достаточно, чтобы тело не считалось пустым.</p></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_article_about_bypassing_cloudflare_with_marker_in_title_is_accepted() -> None:
    """Дефект 3.3, основной случай: заголовок самой статьи содержит фразу
    маркера интерстишиала («Just a moment»), но лишь как часть более
    длинного заголовка, а не заголовок целиком — разделяющий признак
    (ревью, находка 1), а не длина тела (тело здесь нарочно > 4 КБ, ровно
    пример из сверки 3.3, чтобы показать, что дело не в пороге длины)."""
    paragraph = (
        "<p>В этом разборе показано, как устроен интерстишиал Cloudflare и "
        "какие приёмы используются, чтобы автоматизированные проверки "
        "проходили его без участия человека, оставаясь неотличимыми от "
        "обычного посетителя браузера.</p>"
    )
    body = _html(
        "<html><head><title>Bypassing Cloudflare Just a moment interstitial"
        f"</title></head><body>{paragraph * 30}</body></html>"
    )
    assert len(body) > 4000
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_short_article_with_marker_as_part_of_a_longer_title_is_accepted() -> None:
    """Ревью, находка 1: длина тела НЕ разделяет короткий интерстишиал и
    короткую статью про интерстишиалы — поднять порог нельзя (сверка 3.3
    даёт пример ложного срабатывания уже на 4 КБ), а опустить — не спасает
    именно этот случай. Разделяет форма заголовка: у интерстишиала маркер
    — это весь заголовок, у статьи — часть более длинного. Здесь тело
    КОРОТКОЕ (в отличие от предыдущего теста) — под старым (round-1)
    условием «короткое тело + подстрока в title» это ложно засчиталось бы
    как BOT_PROTECTION; корректный признак — точное совпадение заголовка
    с маркером — не должен сработать и тут."""
    body = _html(
        "<html><head><title>Bypassing Cloudflare Just a moment interstitial"
        "</title></head><body><p>Короткая заметка о теме.</p></body></html>"
    )
    assert len(body) < 300
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_title_with_extra_whitespace_and_trailing_ellipsis_still_matches_marker() -> None:
    """Разделяющий признак — «маркер занимает заголовок целиком или почти
    целиком» — обязан переживать типографский шум вокруг маркера: лишние
    пробелы и хвостовое многоточие, которое `<title>Just a moment...</title>`
    несёт не как часть содержания, а как декоративный довесок."""
    body = _html("<html><head><title>  Just A Moment...  </title></head><body></body></html>")
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_real_cloudflare_title_with_site_name_after_pipe_is_bot_protection() -> None:
    """Ревью round 3, поломка 1: требование РАВЕНСТВА всего заголовка
    маркеру убило распознавание настоящих заглушек, у которых в заголовке
    есть имя сайта — реальный заголовок Cloudflare `Attention Required! |
    Cloudflare` после нормализации не равен `attention required` целиком
    (мешают ` | cloudflare`). Разделяющий признак теперь — сегмент
    заголовка, разбитого по типичным разделителям имени сайта, при
    условии, что ОСТАЛЬНЫЕ сегменты короткие (похожи на имя сайта, а не
    на продолжение содержательной фразы)."""
    body = _html(
        "<html><head><title>Attention Required! | Cloudflare</title></head><body>"
        "Sorry, you have been blocked.</body></html>"
    )
    assert classify_body(403, _HTML, body) is Outcome.BOT_PROTECTION


def test_checking_your_browser_title_with_site_name_after_double_colon_is_bot_protection() -> None:
    """Тот же случай поломки 1, другой маркер и другой разделитель
    (`::`, а не `|`) — оба входят в `_TITLE_SEGMENT_SEPARATORS`."""
    body = _html(
        "<html><head><title>Checking your browser :: Example CDN</title></head>"
        "<body>Please wait...</body></html>"
    )
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_title_with_long_meaningful_tail_after_dash_is_accepted() -> None:
    """Обратная сторона поломки 1: если бы сегментное сравнение допускало
    ЛЮБОЕ количество сегментов без ограничения на их длину, заголовок вида
    «Just a moment — почему проверки Cloudflare ломают сборщики» (обычная
    статья, использующая тире для присоединения содержательной придаточной
    части, а не имени сайта) снова ложно засчитывался бы. Хвост здесь
    длиннее `_TITLE_SITE_NAME_MAX_CHARS`, поэтому совпадение не
    засчитывается."""
    body = _html(
        "<html><head><title>Just a moment — почему проверки Cloudflare "
        "ломают сборщики</title></head><body><p>Короткая статья на тему "
        "автоматизированного сбора данных и как его останавливают "
        "антибот-системы.</p></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_non_html_content_type_is_not_an_article() -> None:
    headers = {"content-type": "image/png"}
    assert classify_body(200, headers, b"\x89PNG\r\n\x1a\n...") is Outcome.NOT_AN_ARTICLE


def test_text_plain_body_is_accepted_and_left_to_stage_two_to_classify() -> None:
    """Ответ 6, п.6, «Отдельно про text/plain»: источник, отдающий текст без
    HTML-обёртки, не должен отбрасываться терминально на этапе приёмки —
    тело сохраняется, а решение о типе материала остаётся уровню 1
    классификатора (этап 2), который работает по разметке `schema.org`, а
    не по заголовку `Content-Type`."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = (
        "Обычный текст без HTML-обёртки, но достаточно длинный, чтобы не "
        "считаться пустым телом ответа для целей classify_body."
    ).encode()
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_text_plain_not_found_page_in_english_is_page_not_found() -> None:
    """Ревью, находка 3: `_matches_not_found_pattern` раньше вызывалась
    только при `kind == "html"` — после того как text/plain перестал
    сразу браковаться как `NOT_AN_ARTICLE` (п.5), страница «не найдена»,
    отданная как обычный текст, проходила приёмку как `ACCEPTED` — ровно
    урок предшественника (докстринг модуля) через новую дверь."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = b"404 Page not found. The requested URL was not found on this server."
    assert len(body) >= 64
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_text_plain_not_found_page_in_russian_is_page_not_found() -> None:
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = "Ошибка. Страница не найдена на этом сервере.".encode()
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_short_text_plain_404_not_found_lead_is_page_not_found() -> None:
    """Ревью round 3, поломка 2, прямой пример из ревью: короткий
    текстовый ответ, у которого «404 Not Found» — это первая строка
    (суррогат заголовка для текста без HTML-обёртки), обязан браковаться."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = b"404 Not Found\nThe requested resource could not be located on this server."
    assert body.find(b"\n") < 20
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_text_plain_article_mentioning_404_in_the_middle_is_accepted() -> None:
    """Ревью round 3, поломка 2: `_matches_not_found_pattern_in_plain_text`
    раньше искала маркеры по ВСЕМУ телу без ограничения — статья на
    профильную для агрегатора тему (злоупотребление кодами HTTP-ответа),
    упоминающая «404» где-то в середине текста, ложно бракуется. Область
    сравнения теперь ограничена «шапкой» текста, аналогично `<title>` для
    HTML, поэтому упоминание far за её пределами не учитывается."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    intro = (
        "Разбор техники, которую используют операторы вредоносного "
        "программного обеспечения, чтобы маскировать трафик управления под "
        "обычные ошибки веб-сервера и уходить от автоматизированных систем "
        "обнаружения на периметре сети. "
    )
    body = (
        intro + "Часть операторов C2-фреймворков намеренно возвращают код "
        "ответа 404 клиентам без валидного токена авторизации."
    ).encode()
    assert body.find(b"\n") == -1
    assert body.index(b"404") > 200
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_short_text_plain_with_port_number_containing_404_is_accepted() -> None:
    """Ревью round 3, поломка 2, второе условие: `404` совпадала подстрокой
    внутри любого числа («12404» — порт, цена, айди) даже в пределах
    короткой «шапки» — сама по себе граница поиска этого не чинит. `404`
    теперь засчитывается только как ОТДЕЛЬНЫЙ токен, а не подстрока."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = "Сервис слушает порт 12404 и это совершенно нормальная конфигурация.".encode()
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_short_text_plain_404_error_page_is_page_not_found() -> None:
    """Ревью round 4: настоящая страница ошибки простым текстом — это
    десятки-сотни байт, что и проверяется здесь как контрольная точка
    для нового условия по общей длине тела (см. соседний тест на статью
    того же формата, но другого размера)."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = b"404 Not Found\nThe page you requested could not be located on this server."
    assert len(body) < 200
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_long_text_plain_article_titled_abusing_http_404_is_accepted() -> None:
    """Ревью round 4, буквально прогон из ревью, третье появление одного и
    того же класса перелёта: статья `Abusing HTTP 404 responses for
    command and control`, отданная как `text/plain`, с заголовком-маркером
    ровно в первой строке (в границах «шапки» из round 3) — но тело в
    сотню раз больше настоящей страницы ошибки. Ограничение шапкой одной
    длины тела не заменяет: у настоящей статьи маркер стоит ровно там же,
    где и у страницы ошибки, поэтому разделяет не положение маркера, а
    общий размер тела."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    paragraph = (
        "Command and control frameworks increasingly abuse legitimate-looking "
        "HTTP error responses to blend malicious traffic with ordinary "
        "background noise generated by broken links and scanners. "
    )
    body = ("Abusing HTTP 404 responses for command and control\n" + paragraph * 40).encode()
    assert body.split(b"\n")[0] == b"Abusing HTTP 404 responses for command and control"
    assert len(body) > 2048
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_octet_stream_content_type_remains_not_an_article() -> None:
    """В отличие от `text/plain`, бинарный мусор без текста сохранять
    незачем — этапу 2 разбирать в нём нечего (нет ни HTML, ни текста)."""
    headers = {"content-type": "application/octet-stream"}
    assert classify_body(200, headers, b"\x00\x01\x02\x03" * 20) is Outcome.NOT_AN_ARTICLE


def test_empty_body_is_not_an_article() -> None:
    assert classify_body(200, _HTML, b"") is Outcome.NOT_AN_ARTICLE


def test_near_empty_body_is_not_an_article() -> None:
    assert classify_body(200, _HTML, b"<html></html>") is Outcome.NOT_AN_ARTICLE


def test_feed_content_type_is_accepted_so_pipeline_can_fetch_the_entry_point() -> None:
    """Downloader — общая ступень и для точки входа источника (лента), и
    для отдельных страниц. Если бы фид отвергался как NOT_AN_ARTICLE, вся
    задача COLLECT_LIST заваливалась бы на первом же шаге."""
    body = b'<?xml version="1.0"?><feed><entry><title>x</title></entry></feed>'
    assert classify_body(200, _FEED, body) is Outcome.ACCEPTED


def test_a_5xx_status_maps_to_source_unreachable() -> None:
    assert (
        classify_body(503, _HTML, _html("<html>maintenance</html>")) is Outcome.SOURCE_UNREACHABLE
    )


def test_an_unmapped_4xx_status_maps_to_source_unreachable() -> None:
    assert (
        classify_body(400, _HTML, _html("<html>bad request</html>")) is Outcome.SOURCE_UNREACHABLE
    )
