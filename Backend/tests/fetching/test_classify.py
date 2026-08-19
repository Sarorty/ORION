"""Юнит-тесты `classify_body` — чистая функция, без сети и без БД (задача 9,
решение 3: эвристики приёмки проверяются отдельно от `Downloader`).

Направление ошибки, по которому калиброваны эти тесты (ревью round 5):
терминальны только группы 1 (`TAKEN`) и 2 (`NOT_MATERIAL`) —
`pipeline._is_settled` закрывает адрес навсегда, как только по нему есть
публикация с таким исходом. Значит ложная приёмка — молчаливая безвозвратная
потеря, а ложный исход групп 3-4 — видимый отказ,
который повторяется на следующем обходе и светится в здоровье источника.
Поэтому «при сомнении — видимый отказ», и тесты проверяют именно это
смещение, а не круглые значения порогов.

ПОСЛЕ ФИНАЛЬНОГО РЕВЬЮ ТЕРМИНАЛЬНЫЙ ИСХОД ЗДЕСЬ ОСТАЛСЯ ОДИН — `ACCEPTED`.
Отказ по заголовку `Content-Type` выносил `NOT_AN_ARTICLE` группы 2 и на
приёмочном прогоне уничтожил весь выпуск источника IC3 (пять бюллетеней
ФБР/CISA в PDF): адрес закрыт навсегда, тело не сохранено, счётчик неудач
обнулён, метрика молчит. Поэтому утверждения о маршрутизации
(`closes_the_address`, `health_effect`, `GENERIC_OUTCOMES`) стоят прямо в
юнит-тестах приёмки, а не только в `tests/domain/`: одно имя исхода не
говорит, что этот исход делает с адресом."""

import gzip
from pathlib import Path

import lxml.etree
import pytest

from orion_aggregator.domain.outcomes import GENERIC_OUTCOMES, Outcome, closes_the_address
from orion_aggregator.fetching import classify as classify_module
from orion_aggregator.fetching.classify import BodyExpectation, classify_body
from orion_aggregator.health import health_effect

_HTML = {"content-type": "text/html; charset=utf-8"}
_FEED = {"content-type": "application/atom+xml; charset=utf-8"}
_TEXT = {"content-type": "text/plain; charset=utf-8"}
_JSON = {"content-type": "application/json"}

_INCAPSULA_HEADERS = {
    "x-iinfo": "51-28322932-0 0NNN RT(1786662523584 36) q(0 -1 -1 -1) r(0 -1) B10(4,314,0) U18",
    "connection": "close",
    "content-type": "text/html",
    "cache-control": "no-cache, no-store",
    "content-length": "212",
    "strict-transport-security": "max-age=31536000",
}
"""Заголовки ДОСЛОВНО из строки `fetch` приёмочного прогона этапа 1 — ответ,
которым Incapsula отдала заглушку вместо статьи Cato Networks. Кода 403 в них
нет, маркера защиты нет, тип обычный `text/html`: по заголовкам этот ответ от
статьи не отличается ничем."""

_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "http"


def _html(body: str) -> bytes:
    return body.encode("utf-8")


def _load_fixture(name: str) -> bytes:
    return (_FIXTURES_DIR / name).read_bytes()


def _visible_text_length_with(tree: lxml.etree._Element, non_text_tags: frozenset[str]) -> int:
    """Та же величина, посчитанная с ДРУГИМ набором вычитаемых тегов.

    Подмена ручная и точечная (`try/finally`), потому что величина нужна не
    вместо производственной, а РЯДОМ с ней — в одном утверждении: «сегодня 80,
    без вычитания стилей было бы 1361». Через `monkeypatch` то же самое
    потребовало бы двух проходов теста ради одного сравнения."""
    saved = classify_module._NON_TEXT_TAGS
    classify_module._NON_TEXT_TAGS = non_text_tags
    try:
        return classify_module._visible_text_length(tree)
    finally:
        classify_module._NON_TEXT_TAGS = saved


def _html_page(title: str | None = None, heading: str | None = None, paragraphs: int = 1) -> bytes:
    """Страница с заданными `<title>`/`<h1>` и телом, заведомо длиннее
    `_MIN_BODY_BYTES`. `None` означает ОТСУТСТВИЕ элемента, а не пустой."""
    head = f"<head><title>{title}</title></head>" if title is not None else "<head></head>"
    h1 = f"<h1>{heading}</h1>" if heading is not None else ""
    paragraph = (
        "<p>Разбор инцидента: как операторы вредоносного программного "
        "обеспечения маскируют управляющий трафик под обычные ответы "
        "веб-сервера и уходят от обнаружения на периметре сети.</p>"
    )
    return _html(f"<html>{head}<body>{h1}{paragraph * paragraphs}</body></html>")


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


def test_status_401_is_paywall() -> None:
    """401 входит в кортеж `(401, 402, 403)` наравне с 403 — это ЕДИНСТВЕННОЕ,
    что здесь проверяется, и единственное место, где 401 проверяется вообще.

    Тест назывался `…_with_subscription_marker_is_paywall`, и тело в нём
    говорило про подписку. Читатель считал покрытым поведение, которого нет:
    маркеров подписки в `classify_body` не существует, тело в решении не
    участвует (проверено подстановкой тела без единого следа подписки — тест
    остался зелёным). Тело теперь нейтральное, чтобы имя не обещало лишнего."""
    body = _html("<html><body>Access denied for this account</body></html>")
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


_AWS_WAF_CHALLENGE_HEADERS = {
    "via": "1.1 f71e1afcd5c7f0fbd1e8e23183dee70c.cloudfront.net (CloudFront)",
    "server": "CloudFront",
    "x-cache": "Error from cloudfront",
    "content-type": "text/html; charset=UTF-8",
    "cache-control": "no-store, max-age=0",
    "content-length": "0",
    "x-amzn-waf-action": "challenge",
    "access-control-expose-headers": "x-amzn-waf-action",
}
"""Заголовки ДОСЛОВНО из строки `fetch` приёмочного прогона этапа 1
(`research.checkpoint.com`, 63 таких ответа). Тело у них пустое: AWS WAF
отдаёт интерстишиал только запросу с `Accept: text/html`, а мы его не шлём."""


def test_the_aws_waf_challenge_is_bot_protection_and_not_our_own_breakage() -> None:
    """ВСЕ 70 ОБОБЩЁННЫХ РЕШЕНИЙ ПРИЁМОЧНОГО ПРОГОНА — это вот этот ответ.

    `research.checkpoint.com` стоит за AWS WAF, и на действие `Challenge` тот
    отвечает кодом 202 с заголовком `x-amzn-waf-action: challenge` и ПУСТЫМ
    телом. Защиту мы узнавали только по вендорскому заголовку Cloudflare либо
    по маркерам в теле — здесь нет ни того, ни другого, и ответ проваливался в
    ветку «тело почти пустое» -> `UNKNOWN_FAILURE`. То есть источник, прямо
    говорящий «ты бот, реши задачу», записывался как «сломались мы и не знаем
    почему», и провалил побочную метрику `generic_outcome_share` (0,0812 при
    пороге 0,01).

    Слепота при этом ОБЩАЯ, а не про Check Point: любой сайт за AWS WAF даёт
    тот же ответ."""
    assert classify_body(202, _AWS_WAF_CHALLENGE_HEADERS, b"") is Outcome.BOT_PROTECTION


def test_the_aws_waf_header_decides_by_its_value_not_by_its_presence() -> None:
    """ПОЧЕМУ НЕ ПРОВЕРКА НА ПРИСУТСТВИЕ, как у `cf-mitigated`. Документация
    AWS (WAF Developer Guide, «CAPTCHA and Challenge action behavior») называет
    ровно два значения этого заголовка — `challenge` и `captcha`, — и оба
    ставятся только тогда, когда действие ПРЕРВАЛО запрос. При этом имя
    `x-amzn-waf-action` не зарезервировано за самим WAF: пользовательский ответ
    действия `Block` вправе назвать любой заголовок кроме `content-type`, а
    вставка заголовков в ЗАПРОС для действий `Allow`/`Count` работает в том же
    пространстве имён `x-amzn-waf-*` — то есть заголовок с чужим значением
    может доехать и до нормального ответа со статьёй.

    Цена ошибки несимметрична: сузить до двух известных значений не стоит нам
    ни одного распознавания (третьего значения AWS не документирует), а
    проверка на присутствие отказала бы КАЖДОЙ странице сайта, где такой
    заголовок ставится не защитой."""
    headers = {**_AWS_WAF_CHALLENGE_HEADERS, "x-amzn-waf-action": "allow"}
    body = _html_page(title="Обычная статья за AWS WAF", heading="Обычная статья", paragraphs=3)
    assert classify_body(200, headers, body) is Outcome.ACCEPTED
    # Регистр значения при этом НЕ РАЗЛИЧАЕТСЯ: сервер вправе написать его как
    # угодно, и `captcha` от `CAPTCHA` отличается только тем, кто печатал
    # заголовок. Первая редакция этого утверждения говорила обратное тому, что
    # делает код («сравнивается с учётом регистра»), при зелёном тесте —
    # найдено ревью прогоном.
    for spelling in ("captcha", "CAPTCHA", " Captcha "):
        assert (
            classify_body(405, {**_AWS_WAF_CHALLENGE_HEADERS, "x-amzn-waf-action": spelling}, b"")
            is Outcome.BOT_PROTECTION
        ), f"написание {spelling!r} не опознано: значение сравнивается БЕЗ учёта регистра"


def test_bot_protection_interstitial_is_detected_by_title_text_without_the_header() -> None:
    body = _html("<html><head><title>Just a moment...</title></head><body></body></html>")
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_real_bot_protection_fixture_is_still_detected_by_title_without_the_header() -> None:
    """Регрессия: `tests/fixtures/http/bot_protection.html` — настоящий
    короткий интерстишиал (444 байта, маркер в `<title>`) — обязан
    по-прежнему распознаваться и после сужения области поиска маркеров."""
    body = _load_fixture("bot_protection.html")
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_the_real_cyble_interstitial_from_the_acceptance_run_is_bot_protection() -> None:
    """ДЕСЯТЬ ЛОЖНЫХ ПРИЁМОК ПРИЁМОЧНОГО ПРОГОНА ЭТАПА 1, и все десять — весь
    улов источника Cyble: `pages_taken` равен 10 из 10, и каждая из десяти
    страниц — вот эта заглушка.

    Фикстура — НАСТОЯЩЕЕ тело с полки прогона, байт в байт (12 136 байт):
    крутилка, перезагрузка страницы через пять секунд и `<title>One moment,
    please...</title>`. Словарь знал `just a moment`, но не эту формулировку, и
    заглушка уходила в терминальный `ACCEPTED` — то есть адрес закрывался
    навсегда.

    Размер здесь и есть суть дела: 12 КиБ — это размер заметки, поэтому ни
    порог пустого тела, ни любой другой порог по длине этот класс не ловят и
    ловить не могут. Видимого текста в теле 80 символов."""
    body = _load_fixture("cyble_one_moment_interstitial.html")
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_an_article_about_one_moment_interstitials_is_still_accepted() -> None:
    """Цена нового маркера, названная прямо: он ищется по общему правилу
    «маркер СОСТАВЛЯЕТ подпись», а не подстрокой. Статья, чья тема — эти самые
    заглушки, маркер цитирует ВНУТРИ фразы и принимается."""
    body = _html_page(
        title="Почему CDN отвечают One moment, please вместо статьи",
        heading="Разбор интерстишиалов",
        paragraphs=3,
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_checking_your_browser_marker_in_body_text_is_accepted_not_bot_protection() -> None:
    """Дефект 3.3: статья, ЦИТИРУЮЩАЯ фразу интерстишиала в тексте абзаца
    (а не в `<title>`/`<h1>`), — обычный материал по профильной тематике
    агрегатора (разбор обходов защиты от роботов), а не сама защита.
    Область поиска маркеров — заголовок страницы (`<title>` и `<h1>`), одна
    и та же для обоих семейств маркеров; проза в неё не входит.

    Цитата вынесена ОТДЕЛЬНЫМ абзацем, а не спрятана внутри фразы. Пока она
    стояла в середине предложения, тест держался не на границе области
    поиска, а на правиле «маркер внутри сегмента — цитата»: расширение
    области поиска на весь `<body>` (проверено мутацией) не красило его
    вовсе. Отдельный абзац — единственная форма, при которой цитата
    неотличима от подписи ничем, кроме того, ГДЕ её искали."""
    body = _html(
        "<html><head><title>Как исследователи обходят защиту CDN</title></head>"
        "<body><p>Just a moment...</p><p>Именно так выглядит заглушка, которую "
        "показывают некоторые CDN, и ниже разобрано, как боты проходят эту "
        "проверку. Текста достаточно, чтобы тело не считалось пустым.</p></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_short_article_with_marker_as_part_of_a_longer_title_is_accepted() -> None:
    """Ревью, находка 1: длина тела НЕ разделяет короткий интерстишиал и
    короткую статью про интерстишиалы — поднять порог нельзя (сверка 3.3
    даёт пример ложного срабатывания уже на 4 КБ), а опустить — не спасает
    именно этот случай. Разделяет форма заголовка: у интерстишиала маркер
    СОСТАВЛЯЕТ сегмент подписи, у статьи — сидит внутри фразы. Тело здесь
    КОРОТКОЕ: под старым (round-1) условием «короткое тело + подстрока в
    title» это ложно засчиталось бы как BOT_PROTECTION.

    Заголовок подобран так, чтобы решало ровно заявленное. Прежний
    (`Bypassing Cloudflare Just a moment interstitial`) держался не на форме
    подписи, а на ДЛИНЕ остатка — 33 символа против порога 28: снятие
    правила «маркер на краю сегмента» не красило тест вовсе. Здесь остаток
    короткий («обход на практике», 17), поэтому длина спасти не может, и
    вердикт держится ровно на том, что маркер стоит ВНУТРИ сегмента."""
    body = _html(
        "<html><head><title>Обход Just a moment на практике"
        "</title></head><body><p>Короткая заметка о теме.</p></body></html>"
    )
    assert len(body) < 300
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_title_with_extra_whitespace_and_trailing_ellipsis_still_matches_marker() -> None:
    """Разделяющий признак обязан переживать типографский шум: лишние
    пробелы и хвостовое многоточие, которое подпись несёт не как часть
    содержания, а как декоративный довесок (или как след обрезки заголовка
    шаблоном CMS).

    Многоточие стоит в САМОМ конце подписи, после имени сайта, и это
    единственная позиция, где снятие краевой пунктуации что-то решает.
    Прежний вход (`  Just A Moment...  `) не сторожил её вовсе: там маркер
    начинает сегмент и продолжает собственную фразу
    (`continues_its_own_phrase`), поэтому вердикт не зависел от того,
    отброшены точки или нет — удаление `.…!?` из `_TITLE_STRIP_CHARS` тест
    не красило. Здесь три точки прибавляются к ОСТАТКУ («example security
    analytics» — 26 символов, с точками 29 при пороге 28), и без их
    отсечения заглушка уходит в `ACCEPTED`."""
    body = _html(
        "<html><head><title>  Just A Moment | Example Security Analytics...  "
        "</title></head><body></body></html>"
    )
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


def test_checking_your_browser_title_between_two_double_colons_is_bot_protection() -> None:
    """Тот же случай поломки 1, другой маркер и другой разделитель
    (`::`, а не `|`) — оба входят в `_TITLE_SEGMENT_SEPARATORS`.

    Маркер стоит в СРЕДНЕМ сегменте, и это единственная позиция, при которой
    `"::"` в списке разделителей что-то решает. Прежний вход (`Checking your
    browser :: Example CDN`) начинался с маркера, поэтому засчитывался и без
    всякого разделения на сегменты (маркер начинает единственный сегмент и
    продолжает собственную фразу) — удаление `"::"` из списка тест не
    красило, то есть `"::"` не сторожил никто. Здесь без разделителя маркер
    оказывается ВНУТРИ единственного сегмента, то есть цитатой, и заглушка
    уходит в `ACCEPTED`."""
    body = _html(
        "<html><head><title>Example :: Checking your browser :: please wait</title></head>"
        "<body>Please wait...</body></html>"
    )
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_a_named_unreadable_content_type_is_a_visible_reversible_refusal() -> None:
    """Тип назван, и текстом мы его не прочитаем — исход `TEXT_NOT_EXTRACTED`.

    ЗДЕСЬ СТОЯЛ `NOT_AN_ARTICLE`, И ОН ЗАКРЫВАЛ АДРЕС НАВСЕГДА. Проверяется не
    одно имя исхода, а все три его свойства сразу: адрес не закрыт (публикации
    нет, этап 2 или 5 вернётся), счётчик неудач растёт (отказ виден), исход
    назван (бюджет метрики «мы не умеем назвать» не тратится). Утверждения о
    маршрутизации стоят здесь, а не только в `tests/domain/`: имя исхода без
    них ничего не значит — именно так `not_an_article` и выглядел безобидным.

    ЦЕНА ЭТОЙ ОБРАТИМОСТИ — РАСПИСАНИЕ, А НЕ ЗАПРОСЫ, и раньше она была
    названа не та. Считалось, что цена — «5 адресов x 5 попыток = 25 запросов
    за обход вместо 5». Запросы дешевле всего в этой цене. Обратимый отказ
    растит `consecutive_failures`, а штраф расписания
    (`health._AFTER_TASK_SQL`) насыщается на потолке `crawl_penalty_max_s` =
    7 суток. Померено на числах IC3 (`crawl_interval_s = 86400`, замер по
    корпусу приёмки): штраф по неудачам подряд — 1, 2, 4, 7, 7, 7 суток, то
    есть потолок достигается с ЧЕТВЁРТОЙ неудачи подряд, а один обход теперь
    даёт их 25. Источник, ради спасения материала которого починка делалась,
    переходит с СУТОЧНОГО обхода на СЕМИСУТОЧНЫЙ, и происходит это внутри
    первого же обхода.

    Направление всё равно защитимое: в этом режиме уже живут источники с
    платной стеной (SecurityLab несёт в корпусе 600 накопленных неудач),
    механизм не новый, а бюллетени теперь сохраняются для этапа 2 вместо
    уничтожения. Но цена — семикратное падение частоты опроса, и назвать её
    надо так.

    СЮИТА ЭТОЙ ЦЕНЫ НЕ ВИДИТ, и это сказано затем, чтобы её не искали здесь:
    приёмка содержимого и расписание упражняются ПОРОЗНЬ — сцены приёмки
    (этот файл) до планировщика не доходят, а сцены расписания
    (`tests/health/`, `tests/worker/test_scheduler.py`) идут мимо приёмки.
    Число 25 — проекция на боевые данные, а не замер прогона: в корпусе эти
    пять адресов получили `not_an_article`, который адрес закрывал, поэтому
    повторов там не было вовсе."""
    headers = {"content-type": "image/png"}
    outcome = classify_body(200, headers, b"\x89PNG\r\n\x1a\n...")
    assert outcome is Outcome.TEXT_NOT_EXTRACTED
    assert not closes_the_address(outcome), "адрес закрыт навсегда по одному заголовку"
    assert health_effect(outcome).counts_as_failure, "отказ не виден здоровью источника"
    assert outcome not in GENERIC_OUTCOMES, "названный отказ тратит бюджет обобщённых"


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
    теперь засчитывается только как ОТДЕЛЬНЫЙ токен, а не подстрока.

    Число ЗАКАНЧИВАЕТ первую строку, и это принципиально. Прежний вход
    («Сервис слушает порт 12404 и это совершенно нормальная конфигурация»)
    держался не на границе токена, а на правиле «маркер внутри сегмента —
    цитата»: подстрочный поиск находил `404` в середине строки, там же её и
    оставлял, и снятие `\\b` тест не красило. Здесь `404` пришёлся бы ровно
    на конец сегмента, то есть на законное место подписи, и остаток («порт
    12») сошёл бы за имя сайта — вердикт держится ровно на том, что внутри
    `12404` отдельного токена `404` нет."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = (
        "Порт 12404\nСлужба слушает его штатно, и это совершенно нормальная конфигурация стенда."
    ).encode()
    assert body.split(b"\n")[0].endswith(b"12404")
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_short_text_plain_with_a_marker_inside_a_longer_word_is_accepted() -> None:
    """Правая граница токена: `not found` совпадает подстрокой внутри `not
    founder`, и совпадение приходится на НАЧАЛО сегмента — законное место
    подписи, где правило края спасти уже не может. Остаток («er but owner»)
    короткий и сходит за имя сайта, поэтому заметка ушла бы в
    `PAGE_NOT_FOUND`: детерминированный ложный отказ на каждом обходе.

    Левую границу того же токена сторожит соседний тест про `12404`,
    правую — этот: `\\b` с одной стороны не защищает от промаха с другой,
    и обе мутации (снятие правой границы и подстрочный поиск) проверены
    прогоном порознь."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = (
        "Not founder but owner\nЗаметка о том, кому принадлежит инфраструктура и кто её создал."
    ).encode()
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_short_text_plain_404_error_page_is_page_not_found() -> None:
    """Настоящая страница ошибки простым текстом: маркер СОСТАВЛЯЕТ первую
    строку целиком, остаток строки пуст (ревью round 5, п.5 — разделяет
    форма первой строки, а не общий размер тела, см. соседний тест на
    статью того же формата)."""
    headers = {"content-type": "text/plain; charset=utf-8"}
    body = b"404 Not Found\nThe page you requested could not be located on this server."
    assert len(body) < 200
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_long_text_plain_article_titled_abusing_http_404_is_accepted() -> None:
    """Статья `Abusing HTTP 404 responses for command and control`,
    отданная как `text/plain`, с заголовком ровно в первой строке. Маркер
    стоит там же, где и у страницы ошибки, но НЕ составляет строку: он
    внутри длинной фразы, остаток строки — 46 символов. Разделяет форма
    первой строки; общий размер тела (`_NOT_FOUND_TEXT_MAX_BODY_BYTES`
    из round 4) в решении больше не участвует — он менял дешёвое
    направление ошибки на дорогое, см. соседний тест на длинную страницу
    ошибки."""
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


def test_octet_stream_content_type_is_unknown_failure_not_not_an_article() -> None:
    """Ревью round 5, п.1: `application/octet-stream` — ленивая заглушка
    сервера для чего угодно, включая HTML статьи, а не заявление «это не
    материал». `NOT_AN_ARTICLE` (группа 2, терминальная) закрыл бы адрес
    навсегда по одному лишь незаполненному заголовку сервера; «не смогли
    определить» — это `UNKNOWN_FAILURE` группы 4, видимый и повторяемый."""
    headers = {"content-type": "application/octet-stream"}
    assert classify_body(200, headers, b"\x00\x01\x02\x03" * 20) is Outcome.UNKNOWN_FAILURE


def test_empty_body_is_unknown_failure() -> None:
    """Ревью round 5, п.1: пустое тело при коде 200 — не суждение о
    материале, а пустая загрузка (обрыв, пустой ответ CDN). Терминальный
    `NOT_AN_ARTICLE` закрывал адрес навсегда из-за временного сбоя."""
    assert classify_body(200, _HTML, b"") is Outcome.UNKNOWN_FAILURE


def test_near_empty_body_is_unknown_failure() -> None:
    assert classify_body(200, _HTML, b"<html></html>") is Outcome.UNKNOWN_FAILURE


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


# --- Ревью round 5, п.1: «не смогли определить» больше не терминально ---


def test_article_without_any_content_type_header_is_unknown_failure() -> None:
    """Обычная статья, у которой сервер вовсе не прислал `Content-Type`.
    `NOT_AN_ARTICLE` терминален — статья была бы потеряна безвозвратно
    из-за отсутствующего заголовка. Отсутствие заголовка — это «мы не
    смогли определить», исход группы 4."""
    assert classify_body(200, {}, _html_page("Разбор атаки", paragraphs=8)) is (
        Outcome.UNKNOWN_FAILURE
    )


def test_article_served_as_octet_stream_is_unknown_failure() -> None:
    """Та же статья с ленивой заглушкой сервера вместо типа содержимого."""
    headers = {"content-type": "application/octet-stream"}
    body = _html_page("Разбор атаки", paragraphs=8)
    assert classify_body(200, headers, body) is Outcome.UNKNOWN_FAILURE


def test_truncated_html_body_is_unknown_failure() -> None:
    """Оборванная загрузка (`<html>` и три перевода строки) — временный
    сбой, а не установленный факт «это не материал»."""
    assert classify_body(200, _HTML, b"<html>\n\n\n") is Outcome.UNKNOWN_FAILURE


def test_unrecognized_named_content_type_is_unknown_failure() -> None:
    """Тип назван, но не входит ни в один известный список: положительного
    определения «это не материал» нет, значит нет и права на терминальный
    исход — при сомнении выбирается видимый отказ."""
    headers = {"content-type": "application/x-sqlite3"}
    assert classify_body(200, headers, b"SQLite format 3\x00" * 8) is Outcome.UNKNOWN_FAILURE


_UNREADABLE_TYPES_NAMED_ONE_BY_ONE: tuple[str, ...] = (
    "image/png",
    "video/mp4",
    "audio/mpeg",
    "font/woff2",
    "application/pdf",
    "application/zip",
    "application/gzip",
    "application/x-tar",
    "application/x-7z-compressed",
    "application/x-rar-compressed",
)
"""ПО ОДНОМУ ПРЕДСТАВИТЕЛЮ НА КАЖДУЮ СТРОКУ `_UNREADABLE_CONTENT_TYPES`, и
перечислены они ЛИТЕРАЛАМИ, а не взяты из самой таблицы. Перебор по таблице
модуля выглядел бы полнее и не сторожил бы ничего: удали из неё строку — и
цикл просто перестанет её проверять, оставшись зелёным. Ровно так четыре
мутации таблиц типов (`audio/`, `font/`, `x-tar`, `x-7z`, `x-rar`) прошли всю
сюиту из 1086 тестов незамеченными.

Пять строк из десяти до финального ревью не упоминались в дереве тестов ни
разу — счёт `git grep -c` по `tests` на `9aa20a6`: `audio/` 0, `font/` 0,
`x-tar` 0, `x-7z` 0, `x-rar` 0."""


@pytest.mark.parametrize("content_type", _UNREADABLE_TYPES_NAMED_ONE_BY_ONE)
def test_every_named_unreadable_type_refuses_a_page_and_reaches_the_collector(
    content_type: str,
) -> None:
    """ТОТАЛЬНОСТЬ ТАБЛИЦЫ `_UNREADABLE_CONTENT_TYPES` — каждая её строка
    проверена обеими половинами пары.

    У СТРАНИЦЫ тип решает: текста из такого тела не извлечь, исход
    `TEXT_NOT_EXTRACTED`. У ЛИСТИНГА не решает ничего: чем является его тело,
    знает сборщик, у которого для этого есть разбор, а не заголовок, — и
    `application/gzip` тут не экзотика, а штатная форма карты сайта.

    Проверять только страницу было бы мало: приёмка, у которой вопрос о роли
    пропал вовсе, зеленела бы на половине сцен."""
    headers = {"content-type": content_type}
    body = b"\x00\x01\x02\x03" * 40
    assert classify_body(200, headers, body, BodyExpectation.ARTICLE) is (
        Outcome.TEXT_NOT_EXTRACTED
    )
    assert classify_body(200, headers, body, BodyExpectation.LISTING) is Outcome.ACCEPTED


_TYPES_WITH_MARKUP_NAMED_ONE_BY_ONE: tuple[str, ...] = (
    # `_HTML_CONTENT_TYPES`
    "text/html",
    "application/xhtml+xml",
    # `_FEED_CONTENT_TYPES`
    "application/atom+xml",
    "application/rss+xml",
    "application/xml",
    "text/xml",
    "application/json",
)
"""ВСЕ строки `_HTML_CONTENT_TYPES` и `_FEED_CONTENT_TYPES`, перечисленные
литералами по той же причине, что и таблица выше.

Что покупает каждая строка — не «разбор ради разбора», а ЗРЕНИЕ: тип, выпавший
из этих таблиц, становится «незнакомым», тело не отдаётся lxml, подписи
пустые, и заглушка перестаёт узнаваться.

ПРОВЕРЯЛСЯ ЧАЩЕ ВСЕГО ТИП, КОТОРЫМ НЕ ПОЛЬЗУЕТСЯ НИКТО. Замер по разведке 72
источников (`docs/разведка-источников.json`, тип ТОЧКИ ВХОДА): `rss+xml` — 27
источников, `text/xml` — 12, `application/xml` — 9, `application/json` — 9,
`text/html` — 5, а `application/atom+xml` — НИ ОДНОГО. Тот же счёт по корпусу
второго приёмочного прогона совпадает: `rss+xml` 26, `text/html` 16,
`text/xml` 12, `application/xml` 9, `application/json` 9, `atom+xml` 0.
Счёт упоминаний в дереве тестов был обратным: `atom+xml` — 18, `application/
xml` — 7, `application/json` — 3, а `rss+xml` и `text/xml` — 0 и 0. То есть
39 источников из 72 объявляют точку входа типом, не проверявшимся ни разу,
зато тип, которым не пользуется ни один источник, проверялся чаще всех.

`application/xhtml+xml` не встречается ни в разведке, ни в корпусе, и здесь он
не по частоте, а по тотальности: строка стоит в таблице, значит выпасть из неё
молча не должна. В дереве тестов он тоже не упоминался ни разу."""


@pytest.mark.parametrize("content_type", _TYPES_WITH_MARKUP_NAMED_ONE_BY_ONE)
def test_a_stub_is_recognised_under_every_type_that_carries_markup(content_type: str) -> None:
    """ТОТАЛЬНОСТЬ ТАБЛИЦ РАЗМЕТКИ, и сторожит она не разбор, а РАСПОЗНАВАНИЕ
    ЗАГЛУШКИ — обеими половинами пары.

    Выпадение строки не ломает обход: тип, ставший незнакомым, у листинга даёт
    `accepted`. Ломается другое, и это дороже: интерстишиал на точке входа
    становится ЗАКОННЫМ ПУСТЫМ ЛИСТИНГОМ — счётчик неудач источника
    обнуляется, `last_accepted_at` двигается, мёртвый источник выглядит живым.
    У страницы тот же выпавший тип даёт `unknown_failure` — видимый отказ, но
    он бьёт по метрике обобщённых исходов с порогом ≤ 0,01.

    Обе половины проверяются одним утверждением каждая, потому что и портятся
    они одновременно, а зеленела бы любая проверка поодиночке."""
    stub = _html_page("Just a moment...", paragraphs=4)
    headers = {"content-type": content_type}
    assert classify_body(200, headers, stub, BodyExpectation.ARTICLE) is Outcome.BOT_PROTECTION
    assert classify_body(200, headers, stub, BodyExpectation.LISTING) is Outcome.BOT_PROTECTION


@pytest.mark.parametrize("content_type", _TYPES_WITH_MARKUP_NAMED_ONE_BY_ONE)
def test_a_real_body_under_every_type_that_carries_markup_is_still_accepted(
    content_type: str,
) -> None:
    """Контроль невакуумности к сцене выше: строгость таблиц не покупается
    отказом настоящему телу. Тот же набор типов, тело без единого маркера —
    принимается обеими ролями."""
    body = _html_page("Разбор атаки на цепочку поставок", paragraphs=4)
    headers = {"content-type": content_type}
    assert classify_body(200, headers, body, BodyExpectation.ARTICLE) is Outcome.ACCEPTED
    assert classify_body(200, headers, body, BodyExpectation.LISTING) is Outcome.ACCEPTED


@pytest.mark.parametrize("status_code", [401, 402, 403])
def test_every_status_of_the_access_denied_branch_is_a_paywall(status_code: int) -> None:
    """Ветка «доступ закрыт» названа тремя кодами, и каждый проверен отдельно.
    Мутация `(401, 402, 403)` -> `(401, 403)` прошла всю сюиту: 402 не
    упоминался ни одним тестом, а выпав из ветки, он становится `не-2xx` и
    уезжает в `source_unreachable` — то есть «нас не пускают» записывается как
    «источник недоступен», и лестница деградации этапа 8 читает чужой сигнал."""
    body = _html_page("Только для подписчиков", paragraphs=4)
    assert classify_body(status_code, _HTML, body) is Outcome.PAYWALL


# --- Ревью round 5, п.2: маркеры защиты ищутся в <title> И <h1> ---


def test_interstitial_with_site_name_in_title_is_detected_by_h1() -> None:
    """Заглушка, у которой в `<title>` стоит имя сайта, а маркер — в
    `<h1>`. Сужение области поиска до `<title>` пропускало её как
    `ACCEPTED` — самую дорогую из возможных ошибок (адрес закрыт навсегда,
    на полке лежит интерстишиал)."""
    body = _html_page("example.com", heading="Checking your browser before accessing…")
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_interstitial_without_title_at_all_is_detected_by_h1() -> None:
    body = _html_page(None, heading="Checking your browser before accessing…")
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_bot_protection_fixture_is_detected_by_h1_when_title_is_a_site_name() -> None:
    """Регрессионный тест на фикстуру держался исключительно на её
    `<title>`. Маркеры в `<h1>` («Checking your browser before accessing
    a.example») обязаны ловиться и без него."""
    body = _load_fixture("bot_protection.html").replace(
        b"<title>Just a moment...</title>", b"<title>a.example</title>"
    )
    assert b"Just a moment" not in body
    assert classify_body(503, _HTML, body) is Outcome.BOT_PROTECTION


def test_interstitial_with_status_403_stays_bot_protection_not_paywall() -> None:
    """Порядок ветвей: проверка защиты — ДО ветки 401/402/403, иначе
    интерстишиал с кодом 403 стал бы `PAYWALL`. Здесь маркер в `<h1>`,
    заголовка `cf-mitigated` нет."""
    body = _html_page("example.com", heading="Attention Required!")
    assert classify_body(403, _HTML, body) is Outcome.BOT_PROTECTION


# --- Ревью round 5, п.3: дефис в заголовке больше не обнуляет защиту ---


def test_title_with_hyphenated_word_in_a_long_tail_is_accepted() -> None:
    """Контрпример из докстринга ломался от одного дефиса внутри слова:
    `-` — разделитель сегментов, поэтому содержательный хвост распадался
    на короткие куски и поштучная проверка «каждый сегмент ≤ порога»
    проходила. Теперь считается СУММАРНЫЙ остаток заголовка, и дробление
    хвоста ничего не даёт.

    Здесь же закрыто и «содержательный хвост через тире ⇒ ACCEPTED»: тест с
    тем же заголовком, но без дефиса внутри слова
    (`test_title_with_long_meaningful_tail_after_dash_is_accepted`), убран
    как строго более слабый — множество красящих его мутаций проверено
    прогоном и целиком содержится в множестве этого теста, а поштучный
    подсчёт остатка по сегментам красит только этот."""
    body = _html_page("Just a moment — почему анти-бот проверки ломают сборщики", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_checking_your_browser_title_with_hyphenated_tail_is_accepted() -> None:
    body = _html_page("Checking your browser — разбор JS-челленджа Cloudflare", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def _multiword_tail(length: int) -> str:
    """Хвост заголовка ровно заданной длины, ОБЯЗАТЕЛЬНО из нескольких
    слов: порог длины применяется только к многословному остатку (см.
    `_remainder_is_a_site_name`), односложный проходит как имя сайта при
    любой длине."""
    head = "ф" * (length // 2)
    return f"{head} {'ф' * (length - len(head) - 1)}"


def test_multiword_title_remainder_at_the_threshold_is_bot_protection() -> None:
    """Граница порога остатка, сторона совпадения: многословный хвост в 28
    символов — это ещё похоже на имя издания, маркер СОСТАВЛЯЕТ заголовок.

    28 стоит здесь ЧИСЛОМ, а не ссылкой на `_MARKER_REMAINDER_MAX_CHARS`.
    Пока хвост строился из самого порога, пара «ровно порог / порог + 1»
    была самореферентна: оба теста оставались зелёными при любом значении
    порога (проверено подстановкой 3 и 200), то есть не проверяли ничего.
    Число обязано меняться руками вместе с порогом — в этом весь смысл."""
    body = _html_page(f"Just a moment — {_multiword_tail(28)}", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_multiword_title_remainder_one_char_over_the_threshold_is_accepted() -> None:
    """Та же граница, соседнее значение: на один символ длиннее — это уже
    не имя издания, а содержательный хвост заголовка статьи."""
    body = _html_page(f"Just a moment — {_multiword_tail(29)}", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_a_stub_with_a_realistic_site_name_at_the_threshold_is_page_not_found() -> None:
    """Та же граница, но подпись — не искусственный хвост из одной буквы, а
    настоящая по устройству заглушка: маркер, разделитель, многословное имя
    русскоязычного института. Остаток — «центр мониторинга киберугроз», 28
    символов ровно.

    Единственный тест границы с реалистичной подписью до этого брал
    `example.com` — самое короткое возможное имя сайта, то есть проверял
    порог с запасом в 17 символов и молчал бы о любой ошибке в его
    окрестности."""
    body = _html_page("404 Not Found | Центр мониторинга киберугроз", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_a_stub_with_a_realistic_site_name_one_char_over_the_threshold_is_accepted() -> None:
    """Соседнее значение той же границы: остаток «центр мониторинга
    киберугрозы» — 29 символов, и подпись перестаёт отличаться от заголовка
    статьи с содержательным хвостом. Это верхний край класса пропусков,
    названного в докстринге модуля («ПРЕДЕЛ РАСПОЗНАВАНИЯ ПО ПОДПИСИ»,
    класс 1), а не дефект."""
    body = _html_page("404 Not Found | Центр мониторинга киберугрозы", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


# --- Заглушка, продолжающая фразу маркера собственным адресом ---


def test_interstitial_with_a_long_hyphenated_host_is_bot_protection() -> None:
    """Канонический заголовок Cloudflare — незаконченная фраза, которую
    достраивает адрес источника, поэтому остаток у неё принципиально
    неограничен: он равен длине домена. Проверка «остаток короткий» тут
    неприменима — распознавание заглушки не имеет права зависеть от того,
    насколько длинный домен у источника (дефисы в домене вдобавок дробят
    его на сегменты). Разделяет структура: маркер начинает сегмент, и
    сегмент продолжается тем же куском."""
    title = (
        "Checking your browser before accessing "
        "very-long-subdomain-name.security-research.example.org"
    )
    assert classify_body(200, _HTML, _html_page(title, paragraphs=8)) is Outcome.BOT_PROTECTION


def test_interstitial_with_a_cyrillic_host_is_bot_protection() -> None:
    """Тот же случай с кириллическим доменом: письменность домена на
    вердикт влиять не должна."""
    title = "Checking your browser before accessing почта.пример.рф"
    assert classify_body(200, _HTML, _html_page(title, paragraphs=8)) is Outcome.BOT_PROTECTION


def test_interstitial_with_a_host_in_another_segment_is_bot_protection() -> None:
    """Обратная сторона: когда имя хоста лежит в ДРУГОМ сегменте, а не
    продолжает фразу маркера, работает проверка остатка — и остаток
    засчитывается как имя сайта, потому что это ОДИН токен без пробелов."""
    body = _html_page("Just a moment... | почта.пример.рф", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_interstitial_with_a_long_host_in_another_segment_is_bot_protection() -> None:
    """Тот же случай с длинным дефисным доменом: длина односложного
    остатка ничего не значит — доменное имя бывает любой длины, и мерить
    его нечем. Порог остатка применяется только к многословному хвосту.

    Заголовок нарочно БЕЗ завершающей пунктуации после маркера: иначе
    маркер отрезался бы в отдельную фразу (`_SENTENCE_BOUNDARY_PATTERN`),
    остаток оказался бы пустым, и проверка «остаток — одно имя» не
    выполнялась бы вовсе."""
    title = "Just a moment | very-long-subdomain-name.security-research.example.org"
    assert classify_body(200, _HTML, _html_page(title, paragraphs=8)) is Outcome.BOT_PROTECTION


# --- Ревью round 5, п.4: HTML-путь «не найдено» — та же дисциплина ---


def test_html_article_title_quoting_404_inside_a_phrase_is_accepted() -> None:
    """`404` в заголовке статьи — часть длинной фразы, а не название
    заглушки. Раньше HTML-путь искал маркеры подстрокой, и статья
    закрывала адрес как `PAGE_NOT_FOUND`."""
    body = _html_page("Abusing HTTP 404 responses for C2", paragraphs=25)
    assert len(body) > 8000
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_html_title_with_404_inside_a_longer_number_is_accepted() -> None:
    """Подстрока `404` внутри числа `12404` — тот самый дефект, который
    round 3 починил для `text/plain` и не тронул в HTML, притом что через
    HTML идут практически все реальные статьи.

    Число ЗАКАНЧИВАЕТ заголовок по той же причине, что и в тесте
    `text/plain`: пока за ним стояло «в конфигурации», подстрочное
    совпадение оказывалось в середине сегмента и отбрасывалось правилом
    «маркер внутри сегмента — цитата», то есть граница токена не решала
    ничего и снятие `\\b` тест не красило."""
    body = _html_page("Порт 12404", paragraphs=25)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_a_stub_whose_marker_ends_the_last_segment_is_page_not_found() -> None:
    """Маркер засчитывается на ЛЮБОМ краю сегмента, а не только в начале.
    `Пример | Ошибка 404` — обычная форма русскоязычной заглушки: имя сайта
    впереди, диагноз в конце. Все остальные тесты кладут маркер в начало
    сегмента, поэтому условие `ends_segment` не сторожил никто, а его потеря
    отправляет такую заглушку в терминальный `ACCEPTED`: тело ляжет в
    хранилище с настоящей суммой, `pipeline._is_settled` закроет адрес
    навсегда, и снаружи заглушка будет неотличима от взятой статьи."""
    body = _html_page("Пример | Ошибка 404", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_html_404_stub_with_site_name_in_title_is_page_not_found() -> None:
    """Обратная сторона: настоящая заглушка называется `404 – Not Found |
    example.com` — маркер составляет заголовок, остаток короткий."""
    body = _html_page("404 – Not Found | example.com")
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_article_citing_several_markers_is_a_named_cost() -> None:
    """Названная цена вычитания ВСЕХ совпадений маркеров
    (`_marker_remainder`): статья, чья тема и есть эти маркеры, цитирует их
    по нескольку раз, и её остаток сокращается так же, как остаток
    заглушки. Здесь совпадают `page not found`, `not found` и `404`,
    остаток — 27 символов при пороге 28, и статья получает отказ.

    Тест закрепляет цену, а не желаемое поведение: правильный вердикт
    здесь — `ACCEPTED`, но признака, отделяющего эту подпись от подписи
    заглушки, в ней нет (докстринг модуля, «ПРЕДЕЛ РАСПОЗНАВАНИЯ ПО
    ПОДПИСИ»). Отказ выбран сознательно, потому что он в дешёвом,
    ВИДИМОМ направлении: группа 3, публикация не создаётся, адрес
    берётся на следующем обходе. Если правка когда-нибудь сделает этот
    случай `ACCEPTED` без разбора тела — убедись, что вместе с ним не
    вернулись в терминальный `ACCEPTED` настоящие заглушки вроде
    `404 Not Found | Palo Alto Networks Unit 42`."""
    body = _html_page("Page Not Found: как CDN отдают 200 вместо 404", paragraphs=25)
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


# --- Ревью round 5, п.5: text/plain без порога по длине тела ---


def test_long_text_plain_error_page_is_page_not_found() -> None:
    """Настоящая страница ошибки длиннее 1 КиБ. Порог round 4 по общей
    длине тела принимал её как статью и закрывал адрес навсегда — обмен
    дешёвого направления ошибки на дорогое."""
    body = (
        b"404 Not Found\nThe requested URL was not found on this server.\n"
        + b"Please contact the administrator. " * 40
    )
    assert len(body) > 1024
    assert classify_body(200, _TEXT, body) is Outcome.PAGE_NOT_FOUND


def test_text_plain_note_opening_with_a_not_found_phrase_is_accepted() -> None:
    """Заметка, начинающаяся с оборота «Not found in...»: маркер стоит в
    начале строки, но не СОСТАВЛЯЕТ её — остаток длинный."""
    body = b"Not found in VirusTotal: hash 8f3c2a1b9d0e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2"
    assert len(body) >= 64
    assert classify_body(200, _TEXT, body) is Outcome.ACCEPTED


def test_text_plain_marker_ending_exactly_at_the_lead_boundary_is_page_not_found() -> None:
    """Граница шапки, сторона попадания: фраза-маркер укладывается в
    `_NOT_FOUND_TEXT_LEAD_BYTES` целиком (последний её байт — ровно
    последний байт шапки)."""
    lead = "A" * 185 + ". "
    body = (lead + "404 Not Found. " + "Дальше идёт длинный текст. " * 60).encode()
    assert len(lead.encode()) + len(b"404 Not Found") == classify_module._NOT_FOUND_TEXT_LEAD_BYTES
    assert len(body) > 1024
    assert classify_body(200, _TEXT, body) is Outcome.PAGE_NOT_FOUND


def test_text_plain_marker_starting_after_the_lead_boundary_is_accepted() -> None:
    """Та же граница, соседнее значение: фраза начинается ровно за шапкой
    и в область сравнения не попадает."""
    lead = "A" * 198 + ". "
    body = (lead + "404 Not Found. " + "Дальше идёт длинный текст. " * 60).encode()
    assert len(lead.encode()) == classify_module._NOT_FOUND_TEXT_LEAD_BYTES
    assert classify_body(200, _TEXT, body) is Outcome.ACCEPTED


# --- Ревью round 5, п.6: lxml не разбирает не-HTML ---


def test_plain_text_body_quoting_interstitial_markup_is_not_parsed_as_html() -> None:
    """Тело `text/plain`, внутри которого процитирована разметка
    интерстишиала. Разбор ЛЮБОГО тела как HTML засчитывал такую цитату как
    саму защиту."""
    body = (
        "Пример разметки заглушки: <html><head><title>Just a moment...</title>"
        "</head><body></body></html> — именно её отдаёт CDN."
    ).encode()
    assert classify_body(200, _TEXT, body) is Outcome.ACCEPTED


def test_bodies_without_markup_are_never_handed_to_the_parser(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Разбор тела — только у типов, у которых есть разметка (HTML и
    feed-типы): иначе lxml разбирал бы простой текст, бинарные ответы и
    ответы без типа вплоть до `max_response_bytes`. Проверка по заголовку
    `cf-mitigated` при этом остаётся безусловной — она бесплатная."""

    def explode(body: bytes, encoding: str) -> object:
        raise AssertionError("тело без разметки не должно разбираться")

    monkeypatch.setattr(classify_module, "_parse_html", explode)
    text_body = "Обычный текст без разметки, достаточно длинный для приёмки.".encode() * 2
    assert classify_body(200, _TEXT, text_body) is Outcome.ACCEPTED
    assert classify_body(200, {"content-type": "image/png"}, b"\x89PNG" * 40) is (
        Outcome.TEXT_NOT_EXTRACTED
    )
    assert classify_body(200, {}, text_body) is Outcome.UNKNOWN_FAILURE
    cf_headers = {"content-type": "text/plain", "cf-mitigated": "challenge"}
    assert classify_body(200, cf_headers, text_body) is Outcome.BOT_PROTECTION


# --- Редирект разметкой (`<meta http-equiv="refresh">`) ---


def test_the_real_arctic_wolf_meta_refresh_body_is_a_moved_address() -> None:
    """ЧЕТЫРЕ ЛОЖНЫЕ ПРИЁМКИ ПРИЁМОЧНОГО ПРОГОНА ЭТАПА 1, Arctic Wolf.

    Фикстура — настоящее тело с полки, целиком: 122 байта, одна строка
    `<meta http-equiv="refresh" content="0;URL='...'">` и ни одного символа
    видимого текста. `Downloader` идёт за HTTP-редиректами, но редирект
    РАЗМЕТКОЙ — не HTTP-редирект, и его не видит никто.

    Исход тот же, что у редиректа в пределах хоста, и по той же причине:
    материала по запрошенному адресу мы не получили, а вердикта о нём вынести
    не можем. Сайт отвечает так же и сегодня — это устойчивое поведение
    источника, а не сбой, и читаем его неправильно мы."""
    body = _load_fixture("arctic_wolf_meta_refresh.html")
    assert classify_body(200, _HTML, body) is Outcome.ADDRESS_MOVED


def test_an_article_that_carries_a_refresh_tag_is_still_accepted() -> None:
    """ЛОЖНЫХ ОТКАЗОВ БЫТЬ НЕ ДОЛЖНО. Тег обновления встречается и на живых
    страницах (автообновление сводки, редирект в шапке шаблона), и правило
    смотрит не на его наличие, а на то, ЕСТЬ ЛИ НА СТРАНИЦЕ ЧТО ЧИТАТЬ:
    заглушка-редирект видимого текста не содержит вовсе."""
    body = _html(
        "<html><head><title>Сводка инцидентов</title>"
        '<meta http-equiv="refresh" content="600;URL=/dashboard">'
        "</head><body><h1>Сводка инцидентов</h1>"
        "<p>Разбор инцидента: как операторы вредоносного программного "
        "обеспечения маскируют управляющий трафик под обычные ответы "
        "веб-сервера и уходят от обнаружения на периметре сети.</p>"
        "</body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_a_page_that_only_refreshes_itself_is_not_a_moved_address() -> None:
    """Тег обновления БЕЗ адреса (`content="30"`) — это перезагрузка той же
    страницы, а не переезд: называть её переездом значило бы называть адрес,
    которого нет, и постановка задачи по нему пришлась бы на себя саму.

    ИСХОД ЗДЕСЬ БЫЛ `ACCEPTED` И ОСТАВЛЕН ЧЕСТНОЙ ГРАНИЦЕЙ ПРЕДЫДУЩЕЙ ПРАВКИ:
    «страница без видимого текста — отдельный класс, этой починке не
    принадлежит». Класс закрыт финальным ревью, и тело, у которого читать
    нечего, теперь получает `TEXT_NOT_EXTRACTED` вне зависимости от того, есть
    ли на нём тег обновления. Предмет этой сцены от того не изменился и
    проверяется по-прежнему: исход НЕ `ADDRESS_MOVED` — адрес, которого нет,
    так и не назван."""
    body = _html('<html><head><meta http-equiv="refresh" content="30"></head><body></body></html>')
    outcome = classify_body(200, _HTML, body)
    assert outcome is not Outcome.ADDRESS_MOVED
    assert outcome is Outcome.TEXT_NOT_EXTRACTED


def test_a_page_that_only_refreshes_itself_but_has_text_is_still_accepted() -> None:
    """Та же сцена с текстом на странице: тег обновления без адреса не отменяет
    приёмку сам по себе. Без этой половины утверждение выше читалось бы как
    «тег обновления без адреса — отказ», а отказ там даёт пустота, а не тег."""
    body = _html(
        '<html><head><title>Сводка</title><meta http-equiv="refresh" content="30"></head>'
        "<body><h1>Сводка инцидентов</h1><p>Разбор инцидента: как операторы "
        "вредоносного программного обеспечения маскируют управляющий трафик "
        "под обычные ответы веб-сервера.</p></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_the_subtraction_of_script_and_style_is_measured_on_a_real_body() -> None:
    """САМА ВЕЛИЧИНА, НА НАСТОЯЩЕМ ТЕЛЕ С ПОЛКИ, и обе половины вычитания сразу.

    Прежний сторож назывался «вычитание `script`/`style`», а сторожил одну
    половину: подстрока `<style` не встречалась во всём этом файле ни разу, и
    мутация `_NON_TEXT_TAGS` -> `frozenset({"script"})` оставляла всю сюиту
    зелёной (1086 passed). Отсюда сторож на саму величину: он падает от снятия
    ЛЮБОЙ из двух строк, потому что число меняется от каждой.

    Тело — заглушка Cyble с полки приёмочного прогона, 12 136 байт. Числа не
    круглые и взяты замером: 80 символов видимого текста в производственном
    виде, 1361 без вычитания стилей, 5201 без вычитания скриптов. Оба
    промаха перелетают И порог редиректа разметкой (200), И порог пустоты
    (ноль), то есть обе половины покупают вердикт, а не аккуратность.

    ЦЕНА КАЖДОЙ ПОЛОВИНЫ ПРОВЕРЯЕТСЯ, А НЕ ПЕРЕСКАЗЫВАЕТСЯ: два числа из
    докстринга снимаются здесь же подменой таблицы. Первого утверждения
    достаточно, чтобы упасть от снятия любой из двух строк, — остальные
    существуют затем, чтобы написанное в докстринге было прогнано, а не
    заявлено."""
    body = _load_fixture("cyble_one_moment_interstitial.html")
    assert len(body) == 12136
    tree = classify_module._parse_html(body, classify_module._body_encoding(_HTML, body))
    assert tree is not None

    assert classify_module._visible_text_length(tree) == 80

    without_style = _visible_text_length_with(tree, frozenset({"script"}))
    without_script = _visible_text_length_with(tree, frozenset({"style"}))
    assert (without_style, without_script) == (1361, 5201)
    assert without_style > classify_module._MARKUP_REDIRECT_MAX_TEXT_CHARS
    assert without_script > classify_module._MARKUP_REDIRECT_MAX_TEXT_CHARS


@pytest.mark.parametrize(
    ("tag", "filler"),
    [
        ("script", "window.location.href='/new-place';var attempt={n:0,retry:true};"),
        ("style", ".interstitial{display:block;margin:0 auto;padding:24px;color:#333}"),
    ],
)
def test_a_markup_redirect_that_carries_a_non_text_block_is_still_a_moved_address(
    tag: str, filler: str
) -> None:
    """ВЕРДИКТ, ПО ОДНОЙ СЦЕНЕ НА КАЖДУЮ ПОЛОВИНУ вычитания.

    Класс, ради которого вычитание нужно, — заглушка-редирект с невидимым
    блоком внутри: тег обновления плюс `location.href` в `<script>` либо
    оформление заглушки в `<style>`. Без вычитания «видимым текстом»
    становится содержимое блока, порог не срабатывает, и заглушка уходит в
    терминальный `ACCEPTED` — адрес закрывается навсегда телом, которое ни
    одного слова материала не содержит.

    Настоящего тела ИМЕННО ЭТОГО вида на полке нет, и сцена этого не
    скрывает: заглушки-редиректы прогона (Arctic Wolf, 122 байта) состоят из
    одного тега. Настоящим измерением подкреплён РАЗМЕР блока — см. сцену
    выше, где та же величина снята с тела Cyble."""
    block = filler * 8
    body = _html(
        '<html><head><meta http-equiv="refresh" content="0;url=/new-place">'
        f"<{tag}>{block}</{tag}></head><body></body></html>"
    )
    assert len(block) > classify_module._MARKUP_REDIRECT_MAX_TEXT_CHARS * 2, (
        "блок короче порога — мутация вычитания не будет видна"
    )
    assert classify_body(200, _HTML, body) is Outcome.ADDRESS_MOVED


def test_a_markup_redirect_is_a_moved_address_for_a_listing_too() -> None:
    """ЧТЕНИЕ ТЕЛА ЗАДАЁТСЯ ОБЕИМ РОЛЯМ — как подпись «страница не найдена» и
    маркеры защиты от роботов, которые листингу задавались всегда.

    Круг починки 1 обусловил эту ветку ожиданием, объяснив это уроком карты
    сайта в `.xml.gz`. Урок был про ЗАГОЛОВОК `Content-Type`, который ставит
    инфраструктура источника; здесь читается сама разметка. Повторное ревью
    прогнало сцену и показало цену обусловливания: точка входа с таким телом
    давала пустой листинг, то есть законный `accepted`, — счётчик неудач
    источника обнулялся, `last_accepted_at` двигался, и источник, переставший
    отдавать ленту, выглядел здоровым и публикующим.

    Что происходит на живом конвейере после снятия условия, проверяет
    `tests/pipeline/test_moved_address.py::
    test_an_entry_point_whose_body_is_a_markup_redirect_is_a_visible_refusal`:
    названное решение, рост счётчика неудач, неудача в наблюдении."""
    body = _load_fixture("arctic_wolf_meta_refresh.html")
    assert classify_body(200, _HTML, body, BodyExpectation.ARTICLE) is Outcome.ADDRESS_MOVED
    assert classify_body(200, _HTML, body, BodyExpectation.LISTING) is Outcome.ADDRESS_MOVED


def test_a_real_feed_is_not_mistaken_for_a_markup_redirect() -> None:
    """Оборотная сторона: у ЛЕНТЫ тега обновления не бывает, и вопрос к ней
    ничего не стоит. Лента без единой записи (законное состояние: источник
    ничего не публиковал) обязана остаться принятой — иначе снятие условия
    покупалось бы отказом на пустых лентах."""
    empty_feed = _html(
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>Лента без записей</title>"
        "<id>https://a.example/feed/</id>"
        "<updated>2026-08-01T12:00:00Z</updated>"
        "</feed>"
    )
    assert classify_body(200, _FEED, empty_feed, BodyExpectation.LISTING) is Outcome.ACCEPTED


def test_a_stub_that_apologises_before_redirecting_is_still_a_moved_address() -> None:
    """Заглушка-редирект часто добавляет одну фразу «если вас не перенаправило,
    нажмите сюда». Порог видимого текста берётся с запасом ровно на неё."""
    body = _html(
        '<html><head><meta http-equiv="refresh" content="0;url=/new-place">'
        "</head><body><p>Если переход не произошёл автоматически, "
        "нажмите на ссылку.</p></body></html>"
    )
    assert classify_body(200, _HTML, body) is Outcome.ADDRESS_MOVED


# --- Граница `_MIN_BODY_BYTES` ---


def test_short_html_error_page_below_min_body_bytes_is_page_not_found() -> None:
    """Настоящая страница ошибки законно короче `_MIN_BODY_BYTES`: 59 байт
    — типичный её размер. «Почти пустое тело» — это про ОТСУТСТВИЕ
    признаков вообще, а не про то, что признак нашёлся в коротком теле,
    поэтому проверка маркеров идёт раньше. Иначе самый очевидный случай
    «страница не найдена» записывался бы как `UNKNOWN_FAILURE`: в метрику
    `generic_outcome_share` попадало бы то, что мы прекрасно определили, а
    в здоровье источника уходил бы неверный сигнал."""
    body = b"<html><body><h1>404 Not Found</h1><p>nope</p></body></html>"
    assert len(body) < classify_module._MIN_BODY_BYTES
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_short_text_plain_error_page_below_min_body_bytes_is_page_not_found() -> None:
    """Тот же порядок для `text/plain`: «404 Not Found» одной строкой —
    это 13 байт, и это определённый исход, а не «не смогли определить»."""
    body = b"404 Not Found\n"
    assert len(body) < classify_module._MIN_BODY_BYTES
    assert classify_body(200, _TEXT, body) is Outcome.PAGE_NOT_FOUND


def test_interstitial_with_exclamation_and_multiword_site_name_is_bot_protection() -> None:
    """`!` и `?` — границы фразы наравне с `.` и `…`. Без этого два
    одинаковых по устройству заголовка расходились: `Just a moment... |
    <имя сайта>` ловился (многоточие отрезало маркер в отдельную фразу, и
    остаток оказывался пуст), а `Attention Required! | <имя сайта>` — нет.
    Это артефакт набора символов, а не различие по смыслу: и то и другое —
    законченное восклицание, которым заглушка представляется целиком."""
    title = "Attention Required! | Security Research Lab of Example University"
    assert classify_body(200, _HTML, _html_page(title, paragraphs=8)) is Outcome.BOT_PROTECTION


def test_body_of_exactly_min_bytes_is_accepted() -> None:
    body = b"<p>" + b"x" * 57 + b"</p>"
    assert len(body) == classify_module._MIN_BODY_BYTES
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_body_one_byte_below_min_bytes_is_unknown_failure() -> None:
    body = b"<p>" + b"x" * 56 + b"</p>"
    assert len(body) == classify_module._MIN_BODY_BYTES - 1
    assert classify_body(200, _HTML, body) is Outcome.UNKNOWN_FAILURE


def test_a_body_of_nothing_but_whitespace_is_unknown_failure() -> None:
    """Пустота тела меряется ПО СОДЕРЖАНИЮ, а не по числу байт: ответ из
    трёхсот пробелов (или переводов строк) — это пустой ответ CDN, а не
    материал длиной 300 байт.

    Направление ошибки дорогое: без `strip()` такое тело проходит порог
    длины, маркеров в нём нет по определению, и `classify_body` выдаёт
    `ACCEPTED` — `Downloader` кладёт пробелы в хранилище, публикация
    получает НАСТОЯЩУЮ сумму (сумму пробелов), и адрес закрывается
    навсегда. Соседние тесты пустоты подают только КОРОТКИЕ тела, где
    вердикт даёт длина сама по себе, поэтому `strip()` они не сторожат."""
    assert classify_body(200, _HTML, b" " * 300) is Outcome.UNKNOWN_FAILURE
    assert classify_body(200, _HTML, b"\n" * 300) is Outcome.UNKNOWN_FAILURE
    assert classify_body(200, _TEXT, b"\t \r\n" * 75) is Outcome.UNKNOWN_FAILURE


# --- Финальное ревью, п.1: тело не в UTF-8 больше не ослепляет приёмку ---

_NOT_FOUND_PAGE = (
    "<html><head>{meta}<title>Страница не найдена</title></head>"
    "<body><h1>Страница не найдена</h1><p>Запрошенного документа на этом "
    "сервере нет: проверьте адрес или воспользуйтесь поиском по сайту.</p>"
    "</body></html>"
)
"""Одна и та же заглушка для всех проверок кодировки — меняется только то,
в чём её отдали и как она об этом сказала."""


def test_a_not_found_page_in_windows_1251_is_detected_by_the_charset_header() -> None:
    """Кодировка объявлена в `Content-Type`, и заглушка распознаётся так же,
    как в UTF-8. Пока тело декодировалось как UTF-8 безусловно, кириллица в
    cp1251 после `errors="replace"` превращалась в строку из `�`: ни один
    маркер не совпадал, оба семейства молчали, и заглушка уходила в
    терминальный `ACCEPTED`. Это не промах эвристики на частном теле — на
    таком теле не работала НИ ОДНА проверка по содержанию."""
    body = _NOT_FOUND_PAGE.format(meta="").encode("cp1251")
    headers = {"content-type": "text/html; charset=windows-1251"}
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_a_not_found_page_in_koi8_r_is_detected_by_the_charset_header() -> None:
    """Та же заглушка в другой однобайтовой кириллической кодировке —
    правило общее, а не список известных кодировок."""
    body = _NOT_FOUND_PAGE.format(meta="").encode("koi8-r")
    headers = {"content-type": "text/html; charset=koi8-r"}
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_a_not_found_page_declaring_its_charset_only_in_a_meta_tag_is_detected() -> None:
    """Заголовок ответа кодировку не назвал — берётся декларация из самой
    разметки (короткая форма HTML5)."""
    body = _NOT_FOUND_PAGE.format(meta='<meta charset="windows-1251">').encode("cp1251")
    assert classify_body(200, {"content-type": "text/html"}, body) is Outcome.PAGE_NOT_FOUND


def test_a_not_found_page_declaring_its_charset_in_a_http_equiv_meta_is_detected() -> None:
    """Старая форма той же декларации — `http-equiv`, ровно та, что стоит
    на институциональных сайтах, доживших до наших дней вместе с cp1251."""
    meta = "<meta http-equiv='Content-Type' content='text/html; charset=windows-1251'>"
    body = _NOT_FOUND_PAGE.format(meta=meta).encode("cp1251")
    assert classify_body(200, {"content-type": "text/html"}, body) is Outcome.PAGE_NOT_FOUND


def test_the_charset_header_wins_over_a_contradicting_meta_declaration() -> None:
    """Заголовок ответа авторитетнее разметки: его ставит сервер, который и
    отдаёт байты, а `<meta>` переживает перекодировку файла молча."""
    body = _NOT_FOUND_PAGE.format(meta='<meta charset="utf-8">').encode("cp1251")
    headers = {"content-type": "text/html; charset=windows-1251"}
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_an_unknown_charset_name_falls_back_to_utf_8() -> None:
    """Объявить можно что угодно — `charset=unicode` не существует. Такое
    имя не должно ни ронять приёмку, ни отменять последний рубеж: тело
    читается как UTF-8, которым оно и является."""
    body = _NOT_FOUND_PAGE.format(meta="").encode()
    assert classify_body(200, {"content-type": "text/html; charset=unicode"}, body) is (
        Outcome.PAGE_NOT_FOUND
    )


def test_a_cyrillic_page_without_any_charset_declaration_is_read_as_utf_8() -> None:
    """Кодировку не назвали нигде. Умолчание — UTF-8, и оно названо ЯВНО:
    отданный без него на угадывание lxml читает кириллицу как latin-1 и
    портит подпись одинаково для utf-8 и для cp1251."""
    body = _NOT_FOUND_PAGE.format(meta="").encode()
    assert classify_body(200, {"content-type": "text/html"}, body) is Outcome.PAGE_NOT_FOUND


def test_a_cyrillic_article_in_windows_1251_is_still_accepted() -> None:
    """Обратная сторона: правильно прочитанная кириллица не создаёт ложных
    срабатываний — статья в cp1251 остаётся статьёй."""
    body = _html_page("Разбор атаки на инфраструктуру", paragraphs=4).decode().encode("cp1251")
    headers = {"content-type": "text/html; charset=windows-1251"}
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


def test_a_text_plain_not_found_page_in_windows_1251_is_page_not_found() -> None:
    """Тот же дефект декодирования на пути `text/plain`: у него нет
    `<title>`, но есть открывающая строка, и она точно так же не совпадала
    ни с одним маркером, будучи прочитанной как UTF-8."""
    body = "Страница не найдена. Проверьте адрес документа на этом сервере.".encode("cp1251")
    headers = {"content-type": "text/plain; charset=windows-1251"}
    assert classify_body(200, headers, body) is Outcome.PAGE_NOT_FOUND


def test_a_body_that_lies_about_its_charset_still_returns_an_outcome() -> None:
    """Последний рубеж на месте: байты не соответствуют объявленной
    кодировке (и не соответствуют вообще никакой). Испорченные байты
    заменяются на `�` — приёмка обязана вернуть исход, а не упасть на одном
    кривом теле и оборвать обработку всей задачи."""
    body = "Страница не найдена".encode("cp1251") + b"\xff\xfe" * 40
    headers = {"content-type": "text/html; charset=utf-8"}
    assert classify_body(200, headers, body) is Outcome.ACCEPTED


# --- Финальное ревью, п.2: остаток считается по ВСЕМ совпадениям маркера ---


def test_a_stub_naming_itself_twice_with_a_site_name_is_page_not_found() -> None:
    """Настоящая заглушка Unit 42: `404 Not Found | Palo Alto Networks Unit
    42`. Имя сайта — 26 символов, короче порога, правило должно было
    сработать. Не срабатывало потому, что из фрагмента вычиталось ОДНО
    совпадение маркера, а второе слово диагноза оставалось в остатке
    (`404 | palo alto…` — 32, `not found | palo alto…` — 38). Чем подробнее
    заглушка себя называла, тем хуже распознавалась."""
    body = _html_page("404 Not Found | Palo Alto Networks Unit 42", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_a_stub_naming_itself_in_two_languages_is_page_not_found() -> None:
    """Тот же класс на русскоязычной заглушке: два маркера разных языков в
    соседних сегментах, имя сайта — 27 символов."""
    body = _html_page("404 | Страница не найдена | Информационная безопасность", paragraphs=4)
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_an_article_remainder_does_not_shrink_from_a_second_marker() -> None:
    """Обратная сторона: у настоящей статьи лишних совпадений маркера нет,
    поэтому вычитание всех совпадений её остаток не сокращает и в дорогую
    сторону ошибку не сдвигает. Остаток здесь — 34 символа, статья
    принимается."""
    body = _html_page("404 Not Found — почему серверы врут о кодах ответа", paragraphs=8)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


# --- Финальное ревью, п.3: тела feed-типов проверяются по подписи ---


def test_an_interstitial_served_with_an_xml_content_type_is_bot_protection() -> None:
    """Заглушка, отданная с `content-type: application/xml`. Пока подпись
    проверялась только при `kind == "html"`, такое тело падало прямо в
    терминальный `ACCEPTED`: адрес закрыт навсегда, на полке лежит
    интерстишиал с настоящей суммой."""
    body = _html(
        "<html><head><title>Just a moment...</title></head>"
        "<body><p>Проверяем ваш браузер, подождите.</p></body></html>"
    )
    assert classify_body(200, {"content-type": "application/xml"}, body) is Outcome.BOT_PROTECTION


def test_a_not_found_stub_served_as_xml_with_a_declaration_is_page_not_found() -> None:
    """Та же дыра для «не найдено», и тело здесь — настоящий XML с
    декларацией кодировки в первой строке. Декларация существенна: строка с
    ней роняет разбор `ValueError`, поэтому тело отдаётся lxml байтами."""
    body = _html(
        '<?xml version="1.0" encoding="utf-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<title>404 Not Found | example.com</title>"
        "<subtitle>Запрошенного документа на сервере нет</subtitle>"
        "</feed>"
    )
    assert classify_body(200, _FEED, body) is Outcome.PAGE_NOT_FOUND


def test_a_real_feed_is_still_accepted_although_its_body_is_now_parsed() -> None:
    """Обратная сторона: у настоящей ленты в `<title>` стоит её название, и
    проверка подписи ей ничем не грозит — точка входа источника обязана
    приниматься, иначе задача COLLECT_LIST валилась бы на первом шаге."""
    body = _load_fixture("unit42_feed.xml")
    assert body.startswith(b"<?xml")
    assert classify_body(200, _FEED, body) is Outcome.ACCEPTED


def test_a_json_body_is_left_exactly_as_it_was() -> None:
    """`application/json` тоже feed-тип, и разбор его тела как разметки не
    должен ничего менять: подписи там нет, вердикт прежний — короткий ответ
    «не смогли определить», длинный принят и оставлен этапу 2."""
    short = b'{"error": "page not found"}'
    long = b'{"error": "page not found", "detail": "' + b"x" * 80 + b'"}'
    assert classify_body(200, _JSON, short) is Outcome.UNKNOWN_FAILURE
    assert classify_body(200, _JSON, long) is Outcome.ACCEPTED


# --- Аудит этапа 0, находка 1.2: подпись text/plain и защита от роботов ---

_TEXT_TAIL = "\nДальше идёт текст, чтобы тело было заведомо длиннее порога пустоты."
"""Хвост, уводящий тело за `_MIN_BODY_BYTES`: подпись `text/plain` — это
первая строка, и хвост в неё не входит, но без него срабатывала бы ветка
«тело почти пустое» и проверяемое различие пряталось бы за ней."""


def test_text_plain_interstitial_is_bot_protection() -> None:
    """Асимметрия была СЕМЕЙСТВЕННОЙ, а не типовой: подпись `text/plain`
    (`_plain_text_captions`) подставлялась исключительно семейству «не
    найдено», а защита от роботов получала пустой кортеж и держалась на
    одном заголовке `cf-mitigated`. Интерстишиал, отданный с
    `content-type: text/plain` и без этого заголовка, уходил прямо в
    терминальный `ACCEPTED` — адрес закрыт навсегда, на полке лежит
    заглушка. Область поиска у семейств общая, как и правило сравнения."""
    body = ("Just a moment..." + _TEXT_TAIL).encode()
    assert classify_body(200, _TEXT, body) is Outcome.BOT_PROTECTION


def test_text_plain_checking_your_browser_is_bot_protection() -> None:
    """Второй маркер того же семейства: заглушка достраивает фразу адресом
    самого источника (`continues_its_own_phrase`)."""
    body = ("Checking your browser before accessing example.com" + _TEXT_TAIL).encode()
    assert classify_body(200, _TEXT, body) is Outcome.BOT_PROTECTION


def test_text_plain_attention_required_with_a_site_name_is_bot_protection() -> None:
    """Третий маркер, и здесь же — общее правило про имя сайта за
    разделителем: остаток `cloudflare` похож на имя сайта."""
    body = ("Attention Required! | Cloudflare" + _TEXT_TAIL).encode()
    assert classify_body(200, _TEXT, body) is Outcome.BOT_PROTECTION


def test_text_plain_article_quoting_an_interstitial_marker_is_still_accepted() -> None:
    """Обратная сторона: правило сравнения общее, поэтому расширение
    области поиска не делает из цитаты заглушку — маркер внутри фразы, а не
    на краю сегмента, остаётся цитатой ровно как у «не найдено»."""
    body = (
        "Разбор того, как выглядит сообщение Just a moment у типовых CDN и "
        "почему оно ломает сборщики." + _TEXT_TAIL
    ).encode()
    assert classify_body(200, _TEXT, body) is Outcome.ACCEPTED


def test_text_plain_not_found_stub_stays_page_not_found() -> None:
    """Контроль того, что общая подпись ничего не отняла у семейства, ради
    которого она изначально и заводилась."""
    for lead in ("404 Not Found", "Страница не найдена"):
        body = (lead + _TEXT_TAIL).encode()
        assert classify_body(200, _TEXT, body) is Outcome.PAGE_NOT_FOUND


# --- Аудит этапа 0, находка 1.1: разметка внутри подписи рвёт токен ---


def test_a_marker_split_by_a_line_break_inside_the_heading_is_page_not_found() -> None:
    """Куски `itertext()` склеивались ПУСТОЙ строкой, поэтому текстовые узлы,
    разделённые разметкой без собственных пробелов, слипались в один токен
    (`404not found`) и граница `\\b` не срабатывала. Заглушка, у которой
    вёрстка переносит вторую половину диагноза на новую строку, уходила в
    терминальный `ACCEPTED`."""
    body = _html_page("Портал", heading="404<br>Not Found")
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_a_marker_split_by_nested_elements_is_page_not_found() -> None:
    """Тот же механизм на вложенных элементах — обычная вёрстка страницы
    ошибки, где половинки диагноза стилизуются по-разному."""
    body = _html_page("Портал", heading="<span>404</span><span>Not Found</span>")
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_a_bot_protection_marker_split_by_nested_elements_is_bot_protection() -> None:
    """Разрыв токена бьёт и по защите от роботов — то есть по семейству, у
    которого цена пропуска выше."""
    body = _html_page("Портал", heading="<span>Just a</span><span>moment...</span>")
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


_GLUED_SITE_NAME = (
    "<span>Cyber</span><span>Threat</span><span>Intelligence</span>"
    "<span>Online</span><span>Portal</span>"
)
"""Имя сайта, разложенное вёрсткой по элементам. Склейкой без разделителя
оно даёт ОДИН токен-домен (`cyberthreatintelligenceonlineportal`, 35
символов без пробелов — имя сайта при любой длине), склейкой пробелом —
многословный остаток в 39 символов, то есть длиннее
`_MARKER_REMAINDER_MAX_CHARS`."""


def test_a_stub_with_a_glued_site_name_stays_page_not_found() -> None:
    """Контроль в дорогую сторону, ради которого подпись считается ОБОИМИ
    способами, а не одним только пробельным: замена склейки на пробельную
    чинит разрыв токена, но вносит свой класс промахов — слипшееся имя
    сайта перестаёт быть одним токеном, остаток превышает порог, и заглушка
    уходит в терминальный `ACCEPTED`. Маркер засчитывается, если нашёлся в
    ЛЮБОЙ из двух форм, поэтому обе популяции закрыты сразу."""
    body = _html_page("Портал", heading=f"404 Not Found | {_GLUED_SITE_NAME}")
    assert classify_body(200, _HTML, body) is Outcome.PAGE_NOT_FOUND


def test_an_interstitial_with_a_glued_site_name_stays_bot_protection() -> None:
    """Тот же контроль для семейства защиты от роботов."""
    body = _html_page("Портал", heading=f"{_GLUED_SITE_NAME} | Just a moment...")
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_an_article_whose_heading_is_split_by_markup_is_still_accepted() -> None:
    """Обратная сторона обеих форм: вёрстка внутри заголовка настоящей
    статьи не создаёт маркера ни в склеенной, ни в пробельной форме —
    маркер там внутри фразы, а не на краю сегмента."""
    heading = "Abusing HTTP <code>404</code> responses for command and control"
    body = _html_page("Портал", heading=heading, paragraphs=8)
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


# --- Приёмка знает, чего от неё хотят: листинг статьёй не бывает никогда ---
#
# `Downloader` — общая ступень для точки входа источника и для отдельной
# страницы, и до починки внутри работала одна и та же `classify_body`: вопрос
# «а статья ли это?» задавался телу карты сайта ровно так же, как телу
# кандидата в статьи. К листингу этот вопрос неприменим ПО ПОСТРОЕНИЮ —
# карта сайта, лента и программный интерфейс статьями не бывают, — и штатная
# форма `.xml.gz`, приходящая телом типа `application/gzip`, получала
# терминальный `not_an_article`, не дойдя до сборщика вовсе.

_GZIP = {"content-type": "application/gzip"}
_XML_TYPE = {"content-type": "application/xml"}

_SITEMAP_XML = (
    b'<?xml version="1.0" encoding="UTF-8"?>'
    b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
    b"<url><loc>https://a.example/blog/one</loc></url>"
    b"<url><loc>https://a.example/blog/two</loc></url>"
    b"</urlset>"
)


def _compressed_sitemap() -> bytes:
    """Карта сайта В ТОМ ВИДЕ, В КАКОМ ЕЁ ОТДАЁТ СЕРВЕР: сжатое тело, которое
    распакует сборщик по магии `\\x1f\\x8b`. Это не транспортное сжатие
    (`Content-Encoding`), которое снимает загрузчик сам —
    `fetching.downloader.read_body_with_cap`, у `httpx` распаковка отобрана
    починкой потолка тела."""
    body = gzip.compress(_SITEMAP_XML)
    assert body.startswith(b"\x1f\x8b")
    assert len(body) >= classify_module._MIN_BODY_BYTES
    return body


def test_a_compressed_listing_is_not_refused_by_the_type_the_server_named() -> None:
    """ОБЕ ПОЛОВИНЫ ОДНОГО ПРЕДМЕТА в одном утверждении: одно и то же тело с
    одним и тем же заголовком принимается как ЛИСТИНГ и отвергается как
    СТРАНИЦА. Проверка одной половины зеленела бы на приёмке, у которой вопрос
    о роли пропал вовсе, — то есть на архиве, уехавшем на полку принятой
    статьёй (самое дорогое направление ошибки: `upsert` умеет только
    `DO NOTHING`, адрес закрыт навсегда)."""
    body = _compressed_sitemap()
    assert classify_body(200, _GZIP, body, BodyExpectation.LISTING) is Outcome.ACCEPTED
    assert classify_body(200, _GZIP, body, BodyExpectation.ARTICLE) is Outcome.TEXT_NOT_EXTRACTED


def test_the_default_expectation_is_the_stricter_question() -> None:
    """Умолчание — вопрос СТРАНИЦЫ, и это не вкусовщина. Забытый аргумент обязан
    давать более строгий вопрос: листингу лишний отказ стоит видимого исхода на
    один обход, а странице лишняя снисходительность — двоичного файла на полке
    навсегда."""
    assert classify_body(200, _GZIP, _compressed_sitemap()) is Outcome.TEXT_NOT_EXTRACTED


def test_a_listing_whose_type_the_server_did_not_name_reaches_the_collector() -> None:
    """Отказ ПО ТИПУ СОДЕРЖИМОГО неприменим к листингу целиком, а не только в
    своей терминальной половине: тип, не названный вовсе, — это «мы не смогли
    определить, что это», а определять за листинг будет сборщик, у которого для
    этого есть разбор, а не заголовок. Ошибётся — скажет об этом названным
    отказом (`CollectionFailed`), и он будет виден.

    Странице тот же ответ по-прежнему даёт `unknown_failure`: там определять
    больше нечем, и терминальным этот исход не является."""
    assert classify_body(200, {}, _SITEMAP_XML, BodyExpectation.LISTING) is Outcome.ACCEPTED
    assert classify_body(200, {}, _SITEMAP_XML) is Outcome.UNKNOWN_FAILURE


def test_a_listing_keeps_every_check_that_does_apply_to_it() -> None:
    """Что остаётся применимым — остаётся, и снисходительность к типу
    содержимого не превращается в приёмку чего угодно. Пустое тело, коды
    ответа, защита от роботов и подпись «страница не найдена» спрашиваются у
    листинга ровно так же, как у страницы."""
    body = _compressed_sitemap()
    assert classify_body(200, _GZIP, b"", BodyExpectation.LISTING) is Outcome.UNKNOWN_FAILURE
    assert classify_body(404, _GZIP, body, BodyExpectation.LISTING) is Outcome.PAGE_NOT_FOUND
    assert classify_body(503, _GZIP, body, BodyExpectation.LISTING) is Outcome.SOURCE_UNREACHABLE
    assert classify_body(403, _GZIP, body, BodyExpectation.LISTING) is Outcome.PAYWALL
    assert classify_body(429, _GZIP, body, BodyExpectation.LISTING) is Outcome.RATE_LIMITED
    interstitial = {"content-type": "application/gzip", "cf-mitigated": "challenge"}
    assert classify_body(200, interstitial, body, BodyExpectation.LISTING) is (
        Outcome.BOT_PROTECTION
    )
    stub = _html_page("Just a moment...", paragraphs=4)
    assert classify_body(200, _XML_TYPE, stub, BodyExpectation.LISTING) is Outcome.BOT_PROTECTION
    gone = _html_page("404 Not Found | example.com", paragraphs=4)
    assert classify_body(200, _XML_TYPE, gone, BodyExpectation.LISTING) is Outcome.PAGE_NOT_FOUND


def test_a_real_feed_is_accepted_by_both_questions() -> None:
    """Контроль невакуумности: разделение вопросов не меняет ничего там, где до
    сих пор всё работало, — лента, объявленная feed-типом, принималась и
    принимается обоими."""
    body = _load_fixture("unit42_feed.xml")
    assert classify_body(200, _FEED, body, BodyExpectation.LISTING) is Outcome.ACCEPTED
    assert classify_body(200, _FEED, body, BodyExpectation.ARTICLE) is Outcome.ACCEPTED


# --- Тело, в котором читать нечего: заглушка Incapsula приёмочного прогона ---


def test_the_real_incapsula_stub_from_the_acceptance_run_is_a_visible_refusal() -> None:
    """ПОСЛЕДНЯЯ ЛОЖНАЯ ПРИЁМКА ПРИЁМОЧНОГО ПРОГОНА ЭТАПА 1, воспроизведённая
    настоящим телом с полки — байт в байт, вместе с заголовками ответа.

    212 байт по адресу статьи Cato Networks: `<meta name="robots">`, один
    `<script src>` и пустое `<body>`. Ни `<title>`, ни `<h1>` — маркеры не
    видят её в принципе; байтовый порог она перешагивает втрое; тега обновления
    у неё нет. Она уходила в `ACCEPTED`, то есть на полку ложилась публикация с
    суммой заглушки, а адрес закрывался навсегда.

    Проверяется не только имя исхода, но и все три его свойства: адрес открыт,
    отказ виден здоровью, исход назван."""
    body = _load_fixture("incapsula_textless_stub.html")
    assert len(body) == 212
    assert b"<title" not in body.lower() and b"<h1" not in body.lower()
    assert len(body.strip()) > classify_module._MIN_BODY_BYTES

    outcome = classify_body(200, _INCAPSULA_HEADERS, body)
    assert outcome is Outcome.TEXT_NOT_EXTRACTED
    assert not closes_the_address(outcome)
    assert health_effect(outcome).counts_as_failure
    assert outcome not in GENERIC_OUTCOMES


def test_the_incapsula_stub_is_not_recognised_by_its_own_header() -> None:
    """ПОЧЕМУ НЕ ПОДПИСЬЮ, а отсутствием содержимого — с ценой, а не с мнением.

    Заголовок `x-iinfo`, которым Incapsula представляется, стоит в корпусе
    второго прогона на 653 ПРИНЯТЫХ ответах: он ставится на всё, что проходит
    через её прокси, а не только на блокировку (в отличие от `cf-mitigated`).
    Внести его в `_BOT_PROTECTION_HEADERS` значило бы отказать 653 настоящим
    статьям — сцена проверяет, что этого не сделано."""
    assert "x-iinfo" in _INCAPSULA_HEADERS, "сцена потеряла свой предмет"
    article = _html_page("Разбор атаки на цепочку поставок", paragraphs=6)
    assert classify_body(200, _INCAPSULA_HEADERS, article) is Outcome.ACCEPTED


def test_a_page_with_a_single_character_of_text_is_still_accepted() -> None:
    """ГРАНИЦА СТРОГОГО НУЛЯ, а не «мало текста». Порог здесь не догадка о том,
    сколько текста бывает у короткой заметки: замер по 4195 принятым телам
    корпуса даёт ровно одно тело с нулём (заглушка выше), ближайшее принятое —
    760 символов, ближайшая принятая СТРАНИЦА — 1835.

    Сцена держит именно это: один символ — уже не ноль."""
    body = _html("<html><head></head><body><p>—</p>" + "<span></span>" * 40 + "</body></html>")
    assert len(body) > classify_module._MIN_BODY_BYTES
    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_an_empty_listing_body_is_not_a_failure_of_the_source() -> None:
    """ВТОРАЯ ПОЛОВИНА ПАРЫ, и она НЕ симметрична первой — намеренно.

    Пустая карта сайта (`<urlset></urlset>`) не несёт ни одного текстового узла
    и означает ровно «сегодня не публиковали». Отказывать по ней значило бы
    объявить неудачей тихий день источника, то есть отменить решение, которое
    отдельно записано сторожем
    `tests/pipeline/test_listing_acceptance.py::
    test_a_crawl_that_brought_no_links_is_a_zero_the_health_does_not_see`.

    Различает половины СОДЕРЖАНИЕ, а не роль: редирект разметкой задаётся обеим
    ролям, потому что тег обновления с адресом — положительное высказывание
    тела и законным состоянием ленты не бывает (0 совпадений на 57 точках входа
    прогона). Пустота — не высказывание, а отсутствие, и у листинга отсутствие
    законно."""
    empty_sitemap = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"></urlset>'
    )
    assert len(empty_sitemap) > classify_module._MIN_BODY_BYTES
    tree = classify_module._parse_html(empty_sitemap, "utf-8")
    assert tree is not None
    assert classify_module._visible_text_length(tree) == 0, "сцена потеряла свой предмет"
    assert classify_body(200, _XML_TYPE, empty_sitemap, BodyExpectation.LISTING) is (
        Outcome.ACCEPTED
    )
    assert classify_body(200, _XML_TYPE, empty_sitemap, BodyExpectation.ARTICLE) is (
        Outcome.TEXT_NOT_EXTRACTED
    )


# --- Заслон вендора, отданный кодом 200: тело есть, а материала в нём нет ---

_ALIYUN_HEADERS = {
    "date": "Mon, 17 Aug 2026 07:55:11 GMT",
    "pragma": "no-cache",
    "server": "Tengine",
    "connection": "keep-alive",
    "set-cookie": "acw_sc__v2=; expires=Thu, 01 Jan 1970 00:00:00 GMT; max-age=0; path=/; HttpOnly",
    "content-type": "text/html; charset=utf-8",
    "cache-control": "no-cache, no-store",
    "content-length": "23682",
    "strict-transport-security": "max-age=31536000",
}
"""Заголовки ДОСЛОВНО из строки `fetch` прогона-3 — ответ, которым Aliyun WAF
отдал проверку вместо статьи xz.aliyun.com. Кода отказа в них нет, маркера
защиты нет, тип обычный `text/html`: по заголовкам этот ответ от статьи не
отличается ничем."""


def test_the_real_aliyun_waf_interstitial_of_the_third_run_is_bot_protection() -> None:
    """СТО ПРИНЯТЫХ ПУБЛИКАЦИЙ ПРОГОНА-3, и все сто — весь улов источника
    xz.aliyun.com: 100 тел из 100 — вот эта проверка.

    Фикстура — НАСТОЯЩЕЕ тело с полки прогона, байт в байт (23 682 байта,
    sha256 `cf953329…`): `<textarea id="renderData">` с зашифрованным
    аргументом, `<meta name="aliyun_waf_aa">` и скрипт, который ставит cookie
    `acw_sc__v2` и перезагружает страницу. Тела все сто разные (в каждом свой
    nonce), поэтому дедупликация по содержимому их не собирает.

    ДВЕ МЕРЫ РАЗМЕРА ЗДЕСЬ РАСХОДЯТСЯ, и путать их нельзя. В БАЙТАХ тело
    крупное — 23 КиБ, то есть размер заметки, и видимого текста в нём 3559
    символов; ни один байтовый порог этот класс не ловит и ловить не может. В
    УЗЛАХ разметки оно крошечное — ВОСЕМЬ, как и все 101 заслон стадии `fetch`,
    — и ловит его именно эта мера (`_INTERSTITIAL_MAX_NODES`). Подпись не ловит
    его вовсе: `<title>` у тела нет."""
    body = _load_fixture("aliyun_waf_interstitial.html")
    assert classify_body(200, _ALIYUN_HEADERS, body) is Outcome.BOT_PROTECTION


_CATO_INCAPSULA_HEADERS = {
    "x-iinfo": "48-91675068-0 0NNN RT(1786950153857 90457) q(0 -1 -1 -1) r(0 -1) B12(8,881072,0) U18",
    "connection": "close",
    "content-type": "text/html",
    "cache-control": "no-cache, no-store",
    "content-length": "854",
    "strict-transport-security": "max-age=31536000",
}
"""Заголовки ДОСЛОВНО из строки `fetch` прогона-3 — ответ, которым Incapsula
отдала заслон вместо статьи Cato Networks. `x-iinfo` в них есть, но решать он
не вправе: тот же заголовок стоит на сотнях ПРИНЯТЫХ ответов, потому что
ставится на всё, что проходит через прокси (см.
`test_the_incapsula_stub_is_not_recognised_by_its_own_header`)."""


_IMPERVA_SCRIPT = (
    '<script type="text/javascript" '
    'src="/_Incapsula_Resource?SWJIYLWA=719d34d31c8e3a6e6fffd425f7e032f3&ns=1&cb=122424823"'
    " async></script>"
)
"""Ровно тот тег, который прокси Imperva вписывает во ВСЕ HTML-ответы
фронтируемого сайта. Это не догадка: на стадии `fetch` прогона-3 он стоит на 11
телах одиннадцати разных адресов, и заслоном из них является ОДНО. На стадии
`collect` (302 тела точек входа) его не несёт ни одно тело."""


def test_the_real_incapsula_iframe_interstitial_of_the_third_run_is_bot_protection() -> None:
    """ЕДИНСТВЕННЫЙ ЗАСЛОН ИСТОЧНИКА CATO NETWORKS В ПРОГОНЕ-3 — 1 тело из 652,
    остальные 651 приняты законно.

    Фикстура — НАСТОЯЩЕЕ тело с полки прогона, байт в байт (854 байта, sha256
    `fd2ceff5…`): `<iframe src="/_Incapsula_Resource?…">`, внутри которого одна
    фраза «Request unsuccessful. Incapsula incident ID: …». Видимого текста в
    нём 82 символа — то есть ни пустым, ни бестекстовым это тело не является, и
    ветка «читать нечего» его не видит; подписи у него нет вовсе.

    Это НЕ та же заглушка, что `incapsula_textless_stub.html` прогона-1 (212
    байт, ноль видимого текста): вендор один, форма разная, и разбор их
    расходится — см. соседнюю сцену про уже названный отказ."""
    body = _load_fixture("incapsula_iframe_interstitial.html")
    assert classify_body(200, _CATO_INCAPSULA_HEADERS, body) is Outcome.BOT_PROTECTION


def test_a_vendor_interstitial_without_a_single_visible_character_keeps_its_named_refusal() -> None:
    """ГРАНИЦА НОВОЙ ВЕТКИ СВЕРХУ: она отнимает только у `ACCEPTED` и не
    переименовывает ни одного УЖЕ НАЗВАННОГО отказа.

    Тело то же самое по вендору и по маркеру — заглушка Incapsula прогона-1
    (212 байт, `<script src="/_Incapsula_Resource…">`), — но видимого текста в
    ней НОЛЬ, а у нуля имя уже есть, и разное у двух ролей: у страницы это
    `TEXT_NOT_EXTRACTED` (`_carries_no_visible_text`), у листинга — законная
    пустота (пустая карта сайта означает «сегодня не публиковали»). Оба решения
    записаны сторожами этапа 1, здесь и в `tests/pipeline/`.

    Цена решения названа прямо: заслон вендора БЕЗ единого видимого символа
    своим именем не зовётся. На полном корпусе она нулевая — у всех 101
    заслона видимый текст есть (минимум 82 символа), и тела с нулём в корпусе
    нет ни одного."""
    body = _load_fixture("incapsula_textless_stub.html")
    assert b"_Incapsula_Resource" in body, "сцена потеряла свой предмет"

    assert classify_body(200, _INCAPSULA_HEADERS, body) is Outcome.TEXT_NOT_EXTRACTED
    assert classify_body(200, _INCAPSULA_HEADERS, body, BodyExpectation.LISTING) is (
        Outcome.ACCEPTED
    )


def test_ten_real_varonis_articles_carrying_the_incapsula_marker_are_the_price_of_one_signal() -> (
    None
):
    """ОДНОГО ИМЕНИ ВЕНДОРА МАЛО, и цена названа числом: голый маркер даёт на
    стадии `fetch` прогона-3 не 101 тело, а 111 — лишние десять это НАСТОЯЩИЕ статьи
    varonis.com по 221-255 КБ, в которые прокси Incapsula вписывает
    `<script src="/_Incapsula_Resource…">` перед самым `</body>`. Замерено
    сплошным разбором всех 13 312 тел стадии `fetch` (счёт по ТЕЛАМ; строк
    решений с телом 13 321 при 14 166 решениях стадии), а не предположено.

    ОТСЕКАЕТ ИХ НЕ РАЗМЕР, А ПОДПИСЬ, и это разница круга 2. Узлов у этих
    десяти 1472-1732 (переснято в круге 4 тем же `_markup_node_count`, которым
    мерит код: 1472, 1515, 1515, 1525, 1555, 1664, 1673, 1683, 1731, 1732;
    прежнее «1465-1724» не сходилось ни с одного конца, то есть было снято
    другой величиной), и снятый теперь порог в двадцать узлов их тоже отсекал —
    но отсекал заодно и soft-404, и заглушку-редирект, и короткую статью про
    обход WAF (сцены ниже). `<title>` есть у всех десяти, и им они отличаются
    от всех 101 заслона, у которых подписи нет вовсе.

    Тело здесь собрано по форме настоящего (тот же тег в том же месте, тот же
    вид адреса), а не взято с полки: настоящее весит четверть мегабайта, и
    держать десять таких в репозитории ради одного утверждения незачем."""
    article = _html(
        "<html><head><title>Разбор атаки на цепочку поставок</title></head>"
        "<body><h1>Разбор атаки на цепочку поставок</h1>"
        + "<p>Операторы вредоносного программного обеспечения маскируют "
        "управляющий трафик под обычные ответы веб-сервера.</p>"
        * 40
        + _IMPERVA_SCRIPT
        + "</body></html>"
    )
    assert b"_Incapsula_Resource" in article, "сцена потеряла свой предмет"
    assert article.count(b"<p>") == 40, "статья перестала быть структурно полноценной"

    assert classify_body(200, _CATO_INCAPSULA_HEADERS, article) is Outcome.ACCEPTED


def test_a_captionless_body_without_a_single_vendor_marker_is_not_bot_protection() -> None:
    """ЗЕРКАЛО: отрицательных признаков одних мало, имя вендора обязательно.

    Тело здесь без подписи и без переезда — то есть оба отрицательных условия
    ветки выполнены, — и всё же это законная короткая заметка. Без маркерного
    условия правило звучало бы «тело, не назвавшее себя, нам не нравится», то
    есть стало бы безграничным рычагом сужения знаменателя, который §2.5
    спецификации запрещает прямо.

    ПОДПИСИ У ТЕЛА НЕТ НАМЕРЕННО, и это исправление круга 2: прежняя редакция
    этой сцены несла `<title>`, и после появления условия о подписи она
    краснела бы на подписи, а не на маркере — то есть сторожила бы не то, о чём
    названа. Проверено мутацией: снятие маркерного условия из
    `_body_is_a_vendor_interstitial` роняет её на `BOT_PROTECTION`."""
    note = _html(
        "<html><head></head><body><p>Ботнет сменил управляющий домен; "
        "подробностей пока нет.</p></body></html>"
    )
    assert not classify_module._html_captions(classify_module._parse_html(note, "utf-8")), (
        "сцена потеряла свой предмет"
    )
    assert not any(marker in note for marker in classify_module._VENDOR_INTERSTITIAL_MARKERS)

    assert classify_body(200, _HTML, note) is Outcome.ACCEPTED


def test_a_vendor_interstitial_returned_by_an_entry_point_is_bot_protection_for_a_listing_too() -> (
    None
):
    """ВОПРОС ЗАДАЁТСЯ ОБЕИМ РОЛЯМ — как подпись «страница не найдена», маркеры
    защиты от роботов и редирект разметкой, которые листингу задавались всегда.

    Читается САМА РАЗМЕТКА, а не заголовок `Content-Type`: урок карты сайта в
    `.xml.gz` сюда не переносится. Заслон на точке входа без этой ветки даёт
    пустой листинг, то есть законный `accepted`, — счётчик неудач источника
    обнуляется, `last_accepted_at` двигается, и источник, переставший отдавать
    ленту, выглядит здоровым и публикующим.

    Сцена зелёная с рождения — сторожем она стала мутацией: обусловливание
    ветки `expectation is BodyExpectation.ARTICLE` роняет её на `ACCEPTED`."""
    body = _load_fixture("aliyun_waf_interstitial.html")
    assert classify_body(200, _ALIYUN_HEADERS, body, BodyExpectation.ARTICLE) is (
        Outcome.BOT_PROTECTION
    )
    assert classify_body(200, _ALIYUN_HEADERS, body, BodyExpectation.LISTING) is (
        Outcome.BOT_PROTECTION
    )


def test_a_vendor_interstitial_served_with_status_403_stays_bot_protection_not_paywall() -> None:
    """ПОЧЕМУ ВЕТКА СТОИТ ИМЕННО ЗДЕСЬ — рядом с проверкой защиты от роботов и
    ДО ветки 401/402/403.

    Все 101 заслон прогона-3 (стадия `fetch`, счёт по телам) пришли кодом 200,
    но код заслон выбирает
    сам и волен сменить его завтра: тот же вендор на другом сайте отдаёт ту же
    страницу кодом 403. Ниже ветки доступа она стала бы `PAYWALL` — то есть
    отказ назвался бы чужим именем, и человек в очереди пошёл бы искать
    подписку вместо разговора с вендором. Ровно этим обоснован порядок у
    соседней проверки (`test_interstitial_with_status_403_stays_bot_protection_
    not_paywall`), и новая ветка встаёт в него, а не рядом с ним.

    Сцена зелёная с рождения — сторожем она стала мутацией: перенос ветки
    ниже 401/402/403 роняет её на `PAYWALL`."""
    body = _load_fixture("aliyun_waf_interstitial.html")
    assert classify_body(403, _ALIYUN_HEADERS, body) is Outcome.BOT_PROTECTION


# --- Заслон вендора НЕ ОТНИМАЕТ у тел, назвавших себя сами ---
#
# Все шесть сцен ниже красные на редакции круга 1 и зелёные после замены порога
# узлов на условие о подписи. Механизм у входа один и он ИЗМЕРЕН, а не
# предположен: Imperva вписывает `_Incapsula_Resource` во ВСЕ HTML-ответы
# фронтируемого сайта — отсюда десять статей varonis.com с маркером в корпусе, —
# а страницы ошибок и заглушки-редиректы того же сайта идут через тот же прокси.


def test_a_soft_404_behind_the_imperva_proxy_stays_page_not_found_and_is_not_sent_to_retries() -> (
    None
):
    """ГЛАВНАЯ ЦЕНА ПОРЯДКА ВЕТВЕЙ, И ОНА В ИМЕНИ СЦЕНЫ: `PAGE_NOT_FOUND` —
    это `OutcomeRouting(True, False)`, то есть ЗАКРЫТИЕ задачи; `BOT_PROTECTION`
    — `OutcomeRouting(False, False)`, то есть МЁРТВЫЙ адрес уходит в повторы до
    `task_max_attempts` и портит `attempts_per_page`.

    На редакции круга 1 это тело давало `BOT_PROTECTION`: ветка заслона стоит
    ВЫШЕ проверки «не найдено» (иначе интерстишиал с кодом 403 стал бы
    `PAYWALL`) и на порог узлов забирала у неё тело без всякого условия.
    Порядок исправить нельзя — обе ветки не могут стоять и выше, и ниже
    401/402/403 разом, — поэтому непересечение обеспечивает сам предикат: тело
    С ПОДПИСЬЮ он не берёт.

    Подпись здесь и в `<title>`, и в `<h1>`: ровно так её отдаёт Apache, и
    ровно так её видит `_html_captions`."""
    body = _html(
        "<html><head><title>404 Not Found</title></head>"
        "<body><h1>404 Not Found</h1>"
        "<p>The requested URL was not found on this server.</p>"
        + _IMPERVA_SCRIPT
        + "</body></html>"
    )
    assert classify_body(200, _CATO_INCAPSULA_HEADERS, body) is Outcome.PAGE_NOT_FOUND


def test_a_russian_soft_404_behind_the_imperva_proxy_stays_page_not_found() -> None:
    """То же на другой половине словаря: `_NOT_FOUND_MARKERS` знает русские
    подписи («страница не найдена», «страница не существует», «не найдено»), и
    ветка заслона отнимала тело у них тоже.

    Сцена отдельная, а не параметр к предыдущей, по той же причине, по которой
    в этом файле отдельны английский и русский сторожи самой ветки «не
    найдено»: обход маркера через кодировку и через словарь — разные отказы, и
    краснеть они должны по отдельности."""
    body = _html(
        "<html><head><title>Страница не найдена</title></head>"
        "<body><h1>Страница не найдена</h1>"
        "<p>Запрошенный адрес на этом сервере отсутствует.</p>" + _IMPERVA_SCRIPT + "</body></html>"
    )
    assert classify_body(200, _CATO_INCAPSULA_HEADERS, body) is Outcome.PAGE_NOT_FOUND


def test_a_markup_redirect_behind_the_imperva_proxy_stays_address_moved() -> None:
    """ВТОРАЯ ВЕТКА, У КОТОРОЙ ЗАСЛОН ОТНИМАЛ, и закрыть её условием о подписи
    НЕ УДАЛОСЬ — это измерено, а не предположено.

    Заглушка-редирект подписи не имеет: настоящее тело прогона-1 (Arctic Wolf,
    `tests/fixtures/http/arctic_wolf_meta_refresh.html`, 122 байта) несёт один
    тег обновления и ни `<title>`, ни `<h1>`. Условия о подписи ей поэтому мало,
    и первая редакция починки, где стояло только оно, оставляла эту сцену
    красной — вывод приложен в отчёте круга 2. Отсюда в предикате ВТОРОЕ
    отрицательное условие: тело, сказавшее «материал в другом месте», заслоном
    не считается.

    Видимого текста здесь немного, но не ноль: с нулём тело не дошло бы до
    ветки заслона вовсе (её берёт условие «читать нечего»), и сцена молча
    меряла бы не свой предмет."""
    body = _html(
        '<html><head><meta http-equiv="refresh" '
        'content="0;URL=https://www.catonetworks.com/blog/new-address"></head>'
        "<body>Материал переехал" + _IMPERVA_SCRIPT + "</body></html>"
    )
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert classify_module._visible_text_length(tree) > 0, "сцена потеряла свой предмет"

    assert classify_body(200, _CATO_INCAPSULA_HEADERS, body) is Outcome.ADDRESS_MOVED


def test_a_short_article_about_bypassing_the_aliyun_waf_is_accepted_not_bot_protection() -> None:
    """ТОТ ЖЕ ЖАНР, ЧТО У ДВУХ СТАРШИХ СЦЕН СОСЕДНЕГО СЕМЕЙСТВА
    (`test_an_article_about_one_moment_interstitials_is_still_accepted` и
    `test_checking_your_browser_marker_in_body_text_is_accepted_not_bot_protection`),
    и у ветки заслона такой сцены не было вовсе — это и был дефект.

    Случай не гипотетический: xz.aliyun.com — площадка, публикующая разборы
    обхода WAF, то есть ровно тот источник, у которого имя `acw_sc__v2` стоит и
    в заслоне, и в тексте статьи про заслон.

    Тело КОРОТКОЕ намеренно: 15 абзацев — это 20 узлов разметки, то есть ровно
    снятый порог круга 1, и под ним статья получала `BOT_PROTECTION`. Разделяет
    её и заслон не длина, а форма: у статьи есть `<title>` и `<h1>`, у всех 101
    заслона корпуса подписи нет вовсе."""
    paragraph = (
        "<p>Проверка ставит cookie acw_sc__v2, и разобрать её алгоритм можно "
        "прямо в отладчике браузера.</p>"
    )
    body = _html(
        "<html><head><title>Как устроен заслон Aliyun WAF</title></head>"
        "<body><h1>Разбор проверки acw_sc__v2</h1>" + paragraph * 15 + "</body></html>"
    )
    assert b"acw_sc__v2" in body, "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED


def test_a_short_legitimate_page_behind_the_imperva_proxy_is_accepted() -> None:
    """Та же цена с другой стороны: короткая законная страница фронтируемого
    сайта. Маркер в ней стоит не потому, что она о заслонах, а потому что его
    вписал прокси — то есть по механизму, измеренному на десяти статьях
    varonis.com.

    От тех десяти она отличается ровно размером (там 1472-1732 узла, здесь
    семь), и в этом суть сцены: под порогом круга 1 те десять спасал размер, а
    эту — ничто."""
    body = _html(
        "<html><head><title>Уведомление о новой уязвимости</title></head>"
        "<body><h1>Уведомление о новой уязвимости</h1>"
        "<p>Производитель подтвердил проблему и обещает исправление на неделе.</p>"
        + _IMPERVA_SCRIPT
        + "</body></html>"
    )
    assert classify_body(200, _CATO_INCAPSULA_HEADERS, body) is Outcome.ACCEPTED


def test_a_real_page_whose_only_caption_is_an_h1_behind_the_proxy_is_accepted() -> None:
    """ПОДПИСЬ — ЭТО `<title>` И `<h1>`, А НЕ ОДИН `<title>`, и разница
    измерена на ПОЛНОМ корпусе: тел, у которых `<title>` нет, а `<h1>` есть, на
    стадии `fetch` ТРИ из 13 312 — team-cymru.com (470 узлов, 66 759 байт) и два
    island.io (798 и 865 узлов); на стадии `collect` — НОЛЬ из 302.

    Маркера они не несут только потому, что их сайты не фронтируются Imperva;
    случись обратное, правило по одному `<title>` отняло бы у источника весь
    улов. Первая редакция починки читала именно `<title>`, и эта сцена на ней
    краснела — вывод приложен в отчёте круга 2. Поэтому предикат спрашивает
    `_html_captions`, то есть ТУ ЖЕ подпись, что читают обе маркерные проверки:
    двух понятий подписи в одном модуле быть не должно."""
    body = _html(
        "<html><head></head>"
        "<body><h1>Team Cymru поддержала операцию Интерпола</h1>"
        + "<p>Совместная операция закрыла инфраструктуру, обслуживавшую фишинговые "
        "кампании в двенадцати странах.</p>" * 30 + _IMPERVA_SCRIPT + "</body></html>"
    )
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert not classify_module._element_captions(tree, ".//title"), "сцена потеряла свой предмет"
    assert classify_module._element_captions(tree, ".//h1"), "сцена потеряла свой предмет"

    assert classify_body(200, _CATO_INCAPSULA_HEADERS, body) is Outcome.ACCEPTED


# --- ФОРМА И РАЗМЕР ВМЕСТЕ: обе стороны порога заперты телом ---
#
# Круг 1 ставил ОДИН размер, круг 2 заменил его формой, круг 3 поставил оба.
# Пара сцен ниже запирает порог с обеих сторон: на семнадцати узлах заслон
# ещё назван, на шестидесяти пяти — уже нет, и цена этого названа терминальной.


def _decorated_aliyun_interstitial(decorations: int) -> bytes:
    """Тот же заслон Aliyun, которому вендор добавил `decorations` пустых пар
    тегов оформления. Пять узлов у остова плюс два на каждую пару."""
    return _html(
        '<html><head><meta name="aliyun_waf_aa" content="1adb65ab2eec0824754c04a19aa316e0">'
        "</head><body><span>Идёт проверка соединения</span>"
        + "<div><span></span></div>" * decorations
        + "</body></html>"
    )


def test_an_interstitial_decorated_up_to_the_threshold_is_still_bot_protection() -> None:
    """ЗАПАС ПОРОГА — ЭТО ЕГО СМЫСЛ, и он проверяется телом, а не рассуждением.

    У всех 101 настоящего заслона корпуса узлов ровно ВОСЕМЬ; порог стоит на
    18, то есть заслон волен вырасти на десять узлов оформления и остаться
    названным. Здесь остов из пяти узлов и шесть пар оформления — семнадцать
    узлов, на один под порогом.

    Разница с соседней сценой ниже — ровно одна пара тегов, и в этом суть:
    порог есть порог, и цена его названа там."""
    body = _decorated_aliyun_interstitial(6)
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert classify_module._markup_node_count(tree) == 17, "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_an_interstitial_of_exactly_eighteen_nodes_locks_the_threshold_from_below() -> None:
    """НИЖНИЙ ЗАМОК ПОРОГА, И БЕЗ НЕГО ЕГО НЕ БЫЛО ВОВСЕ.

    Соседняя пара сцен (17 узлов — заслон, 19 — уже нет) запирала порог только
    СВЕРХУ: между 17 и 19 значение 18 ничем не отличалось от 17, и обе мутации
    — `_INTERSTITIAL_MAX_NODES = 17` и замена строгого сравнения на нестрогое
    (`>` на `>=`) — оставляли ЗЕЛЁНЫМИ все 460 тестов, трогающих `classify`.
    То есть порог можно было молча опустить на шаг, и сюита этого не видела,
    хотя докстринг соседней сцены прямо утверждал обратное.

    Тело здесь ровно НА пороге: восемнадцать узлов, то есть последнее значение,
    при котором ветка ещё говорит. Оно краснеет на ОБЕИХ мутациях сразу — при
    пороге 17 (`18 > 17`) и при нестрогом сравнении (`18 >= 18`), — и в этом
    его смысл: одна сцена, два молчавших сторожа.

    Остов тот же, что у соседей (пять узлов), шесть пар оформления (двенадцать)
    и один непарный `<div>` — итого восемнадцать; непарный узел здесь именно
    затем, чтобы попасть на нечётное расстояние от остова, которого парное
    оформление не даёт."""
    body = _html(
        '<html><head><meta name="aliyun_waf_aa" content="1adb65ab2eec0824754c04a19aa316e0">'
        "</head><body><span>Идёт проверка соединения</span>"
        + "<div><span></span></div>" * 6
        + "<div></div>"
        + "</body></html>"
    )
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert classify_module._markup_node_count(tree) == 18, "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION
    assert classify_module._INTERSTITIAL_MAX_NODES == 18, (
        "тело этой сцены стоит РОВНО на пороге, и вердикт выше — утверждение о нём"
    )


def test_an_interstitial_decorated_past_the_threshold_escapes_and_this_is_the_recorded_price() -> (
    None
):
    """ГРАНИЦА, ЗАПИСАННАЯ ТЕЛОМ: за порогом заслон уходит в ТЕРМИНАЛЬНЫЙ
    `ACCEPTED` — адрес закрыт навсегда, на полке лежит заслон.

    Эта сцена утверждает НЕ ТО, ЧЕГО МЫ ХОТИМ, а то, как оно есть, и стоит
    здесь именно поэтому: круг 2 снял порог ради этого обхода, круг 3 вернул
    порог ради восьми точек входа, и обмен обязан быть виден в сюите, а не
    только в отчёте. Если кто-нибудь молча подвинет порог или сменит условие —
    эта сцена покраснеет и потребует назвать новую цену.

    ЧЕМ ОБМЕН ОПРАВДАН — ЗАМЕРОМ, А НЕ ВКУСОМ. ВОСЕМЬ точек входа (стадия
    `collect`, счёт по телам), у которых порог — ЕДИНСТВЕННЫЙ сторож, —
    НАСТОЯЩИЕ тела прогона-3: 19, 268, 291, 306, 333, 341, 1069 и 3528 узлов.
    Круг 3 писал здесь «десять», и это была ошибка породы: десятка — число
    ПЕРЕВОРОТОВ круга 2 под вставкой `acw_sc__v2`, а два тела из неё
    (secpost.ru 146 и team-cymru.com 608) имеют корень `rss`, то есть
    отсеиваются условием ВЫШЕ порога. Заслонов крупнее восьми узлов в корпусе
    нет НИ ОДНОГО, и эта сцена синтетическая. То есть возвращённый порог платит
    гипотезой за измеренный дефект.

    ОСТАТОЧНЫЙ РИСК НАЗВАН В ПРАВИЛЬНЫХ ЕДИНИЦАХ: пропуск здесь ТЕРМИНАЛЕН, а
    ложный отказ, которым мы за него платили бы, ОБРАТИМ. Уменьшить его может
    только словарь подписей (`_BOT_PROTECTION_MARKERS`): у крупного оформленного
    заслона подпись, как правило, есть, и тогда его берёт
    `_looks_like_bot_protection` — но это наблюдение о заслонах вообще, а не
    замер по корпусу, и таким оно здесь и названо."""
    body = _decorated_aliyun_interstitial(30)
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert classify_module._markup_node_count(tree) == 65, "сцена потеряла свой предмет"
    assert b"aliyun_waf_aa" in body, "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED
    assert closes_the_address(Outcome.ACCEPTED), "цена этой границы — терминальная приёмка"


def test_the_aliyun_cookie_name_alone_is_enough_to_recognise_the_interstitial() -> None:
    """СТОРОЖ ВТОРОГО ИМЕНИ ALIYUN, И ОН ОБЯЗАН БЫТЬ ОТДЕЛЬНЫМ ТЕЛОМ.

    На стадии `fetch` прогона-3 `acw_sc__v2` и `aliyun_waf_aa` стоят на всех 100 телах
    РАЗОМ, поэтому любая сцена, взятая с полки, держится на втором имени.
    Замерено мутацией: полное удаление `b"acw_sc__v2"` из
    `_VENDOR_INTERSTITIAL_MARKERS` оставляло всю сюиту зелёной целиком (1310
    passed) — то есть константа стояла без единого сторожа.

    Тело поэтому синтетическое по необходимости: настоящего тела, несущего
    ТОЛЬКО имя cookie, на полке нет. Форма взята с настоящего — та же функция
    `reload`, тот же вызов `setCookie` в теле скрипта, — а второе имя из него
    убрано, и это проверено утверждением, а не глазом."""
    body = _html(
        "<html><head></head><body><span>Идёт проверка соединения</span>"
        '<script>function reload(e){setCookie("acw_sc__v2",e);'
        "document.location.reload()}</script></body></html>"
    )
    assert b"aliyun_waf_aa" not in body, "сцена потеряла свой предмет"
    assert b"_Incapsula_Resource" not in body, "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


# --- ТОЧКА ВХОДА: у листинга подписи нет ПО ПОСТРОЕНИЮ (круг 3) ---
#
# Круг 2 закрыл кражу у соседей условием о подписи и на стадии `fetch` заплатил
# за это ноль. На стадии `collect` условие о подписи ПУСТО СТРУКТУРНО: карта
# сайта (`<urlset><url><loc>`) не имеет ни `<title>`, ни `<h1>` никогда; лента
# WordPress, отданная программным интерфейсом (`/wp-json/wp/v2/posts`,
# `application/json`), разбирается в дерево из вложенных в JSON кусков разметки,
# и подпись у неё появляется только СЛУЧАЙНО — когда в окно ленты попала запись,
# чей `yoast_head` несёт экранированный `<title>`; настоящая лента RSS теряет
# подпись на пустом `<channel><title></title>` (два тела корпуса).
#
# Замер по 302 РАЗЛИЧНЫМ телам точек входа прогона-3 (стадия `collect`; строк
# решений 303): подписи нет у ДЕСЯТИ. Вписывание одной подстроки `acw_sc__v2`
# переворачивало на редакции круга 2 ВСЕ ДЕСЯТЬ — 3528, 1069, 608, 341, 333,
# 306, 291, 268, 146 и 19 узлов разметки; на редакции круга 1 — ДВА
# (nsfocusglobal.com/feed на 19 узлах и pointwild.com/wp-json/wp/v2/posts на
# ТРЁХ: подпись её держала, а размер — нет); на нынешней — НОЛЬ.
#
# ИЗ ЭТИХ ДЕСЯТИ ПОРОГ СТОРОЖИТ ВОСЕМЬ, а не всех: secpost.ru (146) и
# team-cymru.com (608) имеют корень `rss`, то есть формат НАЗВАЛИ и отсеиваются
# условием ВЫШЕ порога. Круг 3 перенёс десятку переворотов в описание класса
# порога, и круг 4 это исправил.

_SECPOST_HEADERS = {
    "date": "Mon, 17 Aug 2026 06:32:08 GMT",
    "vary": "Accept-Encoding",
    "server": "nginx/1.30.4",
    "connection": "keep-alive",
    "content-type": "text/xml;charset=UTF-8",
    "cache-control": "s-maxage=10",
    "content-length": "4979",
    "content-encoding": "gzip",
}
"""Заголовки ДОСЛОВНО из строки `fetch` прогона-3, стадия `collect` — ответ
точки входа secpost.ru. Тип `text/xml` даёт `kind='feed'`, то есть тело
разбирается как разметка и до ветки заслона доходит."""


def _with_a_waf_bypass_entry(feed: bytes) -> bytes:
    """Дописывает в ленту ЕЩЁ ОДНУ ЗАПИСЬ — разбор обхода Aliyun WAF, — то есть
    вписывает имя `acw_sc__v2` ровно туда, куда его кладёт жизнь.

    ВНУТРЬ `</channel>`, а не в хвост файла, и это не педантизм: приписка ПОСЛЕ
    корневого элемента перестраивает дерево (lxml оборачивает получившийся
    фрагмент, и корнем становится `span`), то есть сцена молча мерила бы не свой
    предмет — её сторожил бы порог, а не формат."""
    assert feed.count(b"</channel>") == 1, "сцена потеряла свой предмет"
    return feed.replace(
        b"</channel>",
        b"<item><link>https://secpost.ru/razbor-obhoda-aliyun-waf</link>"
        b'<description>setCookie("acw_sc__v2", arg2)</description></item></channel>',
    )


def test_a_real_entry_point_feed_carrying_the_aliyun_name_is_not_bot_protection() -> None:
    """Н1, ГЛАВНЫЙ ДЕФЕКТ КРУГА 2, НА НАСТОЯЩЕМ ТЕЛЕ ТОЧКИ ВХОДА.

    Фикстура — настоящее тело с полки прогона-3, байт в байт (15 124 байта,
    sha256 `02e6a761…`, стадия `collect`): лента RSS secpost.ru, у которой
    `<channel><title></title>` ПУСТ. `_html_captions` берёт ПЕРВЫЙ элемент
    `title` в документе, а первый здесь — пустой канальный; двадцать непустых
    `<title>` записей до него не доходят. Подписи у тела поэтому нет вовсе, и
    условие круга 2 на нём пусто.

    Вписанная подстрока не выдумана: secpost.ru — площадка, публикующая разборы
    обхода заслонов, и одна такая запись в окне ленты кладёт имя `acw_sc__v2` в
    тело точки входа целиком.

    ЦЕНА, КОТОРУЮ ЭТА СЦЕНА СТОРОЖИТ, — не одна статья, а весь улов источника:
    `BOT_PROTECTION` на точке входа даёт `OutcomeRouting(False, False)`, ноль
    собранных адресов, растущий счётчик неудач и повтор НА КАЖДОМ обходе, пока
    запись стоит в окне ленты; сверх того `BOT_PROTECTION` — рычаг, которым
    поднимают `host_gate.min_interval_ms`, то есть весь хост уходит в
    замедление."""
    body = _with_a_waf_bypass_entry(_load_fixture("secpost_rss_entry_point.xml"))
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert classify_module._names_its_listing_format(tree), "сцена потеряла свой предмет"
    assert b"acw_sc__v2" in body, "сцена потеряла свой предмет"

    assert classify_body(200, _SECPOST_HEADERS, body, BodyExpectation.LISTING) is Outcome.ACCEPTED


def test_a_sitemap_carrying_the_aliyun_name_is_not_bot_protection() -> None:
    """Н1б: КАРТА САЙТА — тот же класс, но подписи у неё нет НИКОГДА, а не
    случайно, и узлов у неё бывает МЕНЬШЕ, чем у заслона.

    Восемь адресов — это СЕМНАДЦАТЬ узлов, то есть карта сайта небольшого
    издания заведомо умещается ПОД порогом (`_INTERSTITIAL_MAX_NODES` = 18).
    Значит порогом этот класс не закрыть, и закрывает его отдельное условие:
    тело НАЗВАЛО СВОЙ ФОРМАТ корневым элементом (`_names_its_listing_format`) —
    такое же положительное высказывание о себе, как подпись и тег обновления.
    Утверждение о числе узлов стоит в сцене, а не в комментарии, именно
    поэтому: без него сцену молча сторожил бы порог.

    Имя вписано В АДРЕС карты — так, как оно туда и попадает: страница разбора
    обхода WAF попадает в карту сайта своим адресом.

    Карт сайта в корпусе прогона-3 нет ни одной (302 тела стадии `collect` по
    КОРНЮ ДЕРЕВА: 254 `rss`, 24 `div`, 20 `feed`, 2 `span`, по одному `rdf:rdf`
    и `xml`), поэтому сцена синтетическая по необходимости, и это названо, а не
    замолчано: свидетельство здесь — построение формата, а не замер. Единица
    счёта названа отдельно, потому что прежняя редакция считала ПЕРВЫЕ БАЙТЫ
    тела («262 RSS, 20 Atom, 18 JSON, два прочих»), а решение принимает КОРЕНЬ,
    и эти два счёта расходятся на восемь тел."""
    sitemap = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        + b"".join(
            b"<url><loc>https://example.org/post-%d</loc></url>" % index for index in range(7)
        )
        + b"<url><loc>https://example.org/razbor-obhoda-acw_sc__v2</loc></url>"
        + b"</urlset>"
    )
    tree = classify_module._parse_html(sitemap, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert classify_module._markup_node_count(tree) == 17, "сцена потеряла свой предмет"
    assert b"acw_sc__v2" in sitemap, "сцена потеряла свой предмет"

    assert classify_body(200, _XML_TYPE, sitemap, BodyExpectation.LISTING) is Outcome.ACCEPTED


def test_a_tiny_feed_without_a_channel_title_carrying_the_aliyun_name_is_not_bot_protection() -> (
    None
):
    """Та же граница на ленте, а не на карте: `<channel><title></title>` пуст —
    ровно как у двух настоящих тел корпуса (secpost.ru и team-cymru.com), — и
    записей в ленте одна. Пять узлов, то есть ВТРОЕ меньше, чем у заслона.

    Сцена отдельная от карты сайта, а не параметр к ней: карту и ленту
    `_LISTING_ROOT_TAGS` знает по разным корневым именам, и удаление любого из
    них должно краснеть по отдельности."""
    feed = (
        b'<?xml version="1.0"?><rss version="2.0"><channel><title></title>'
        b"<item><link>https://example.org/razbor-obhoda-acw_sc__v2</link></item>"
        b"</channel></rss>"
    )
    tree = classify_module._parse_html(feed, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert classify_module._markup_node_count(tree) == 5, "сцена потеряла свой предмет"

    assert classify_body(200, _XML_TYPE, feed, BodyExpectation.LISTING) is Outcome.ACCEPTED


def test_every_listing_root_is_a_statement_the_body_makes_about_itself() -> None:
    """СПИСОК `_LISTING_ROOT_TAGS` СТОРОЖИТСЯ ПОИМЁННО, а не двумя сценами из
    восьми.

    Имён в списке ВОСЕМЬ, и до круга 4 их было четыре: `rdf`, `channel`, `opml`
    и `xml` внесены после замера, который показал, что список покрывает 274 тела
    точек входа прогона-3 из 302, а 28 оставляет снаружи. Без сцены на каждое имя
    удаление любого оставляло бы сюиту зелёной — ровно та мутация, на которой
    круг 2 поймал второе имя Aliyun.

    Тела здесь минимальные и синтетические намеренно: сцена утверждает
    ЧЛЕНСТВО В СПИСКЕ, а не вердикт приёмки, — вердикт стоит у соседних сцен, и
    дублировать его восемь раз значило бы прятать предмет.

    В корпусе прогона-3 из этих восьми встречаются четыре: `rss` (254 тела),
    `feed` (20, Atom), `rdf` (1, RSS 1.0 fbi.gov) и `xml` (1, courier.co.il);
    карт сайта нет ни одной."""
    roots = {
        "urlset": b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<url><loc>https://example.org/a</loc></url></urlset>",
        "sitemapindex": b"<sitemapindex><sitemap><loc>https://example.org/s.xml</loc>"
        b"</sitemap></sitemapindex>",
        "rss": b'<rss version="2.0"><channel><item><link>https://example.org/a</link>'
        b"</item></channel></rss>",
        "feed": b'<feed xmlns="http://www.w3.org/2005/Atom"><entry>'
        b'<link href="https://example.org/a"/></entry></feed>',
        "rdf:rdf": b'<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"'
        b'  xmlns="http://purl.org/rss/1.0/"><item><link>https://example.org/a</link>'
        b"</item></rdf:RDF>",
        "channel": b"<channel><item><link>https://example.org/a</link></item></channel>",
        "opml": b'<opml version="2.0"><body><outline type="rss" xmlUrl="https://example.org/f"/>'
        b"</body></opml>",
        "xml": b"<xml><item><link>https://example.org/a</link></item></xml>",
    }
    assert len(roots) == len(classify_module._LISTING_ROOT_TAGS), (
        "сцена потеряла свой предмет: у каждого имени списка обязано быть своё тело"
    )
    for name, body in roots.items():
        tree = classify_module._parse_html(body, "utf-8")
        assert tree is not None, name
        assert tree.tag == name, f"сцена потеряла свой предмет: {name} -> {tree.tag}"
        assert classify_module._names_its_listing_format(tree), name

    page = classify_module._parse_html(_html("<html><body><p>текст</p></body></html>"), "utf-8")
    assert page is not None
    assert not classify_module._names_its_listing_format(page), "страница формата не называет"


_LISTING_ROOTS_OUTSIDE_THE_FOUR = {
    "rdf:RDF": '<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"'
    ' xmlns="http://purl.org/rss/1.0/"><item><link>{link}</link></item></rdf:RDF>',
    "atom:feed": '<atom:feed xmlns:atom="http://www.w3.org/2005/Atom">'
    "<atom:entry><atom:id>{link}</atom:id></atom:entry></atom:feed>",
    "channel": "<channel><item><link>{link}</link></item></channel>",
    "opml": '<opml version="2.0"><body><outline type="rss">{link}</outline></body></opml>',
    "xml": "<xml><item><link>{link}</link></item></xml>",
    "sm:urlset": '<sm:urlset xmlns:sm="http://www.sitemaps.org/schemas/sitemap/0.9">'
    "<sm:url><sm:loc>{link}</sm:loc></sm:url></sm:urlset>",
}
"""Корни листингов, которых в списке из четырёх имён не было, — по одному телу
на каждый.

ДВА ИЗ ШЕСТИ ВЗЯТЫ С ПОЛКИ ПРОГОНА-3, а не придуманы: лента RSS 1.0
`fbi.gov/news/stories/RSS` с корнем `rdf:RDF` (185 узлов) и
`courier.co.il/rss.php` с корнем `xml` (92 узла). Остальные четыре — построение
формата: RSS 1.0 и Atom вольны объявляться с ЛЮБЫМ префиксом, а `<channel>` и
`<opml>` суть законные корни фрагмента ленты и списка подписок.

ССЫЛКА ОДНА НА ВСЕХ и несёт имя `acw_sc__v2` ровно там, где его кладёт жизнь, —
в адресе записи про обход заслона."""

_A_WAF_BYPASS_LINK = "https://example.org/razbor-obhoda-acw_sc__v2"


@pytest.mark.parametrize("root", sorted(_LISTING_ROOTS_OUTSIDE_THE_FOUR))
def test_a_listing_whose_root_is_outside_the_four_names_is_not_bot_protection(root: str) -> None:
    """Н1г, ГЛАВНАЯ ДЫРА КРУГА 3: СПИСОК КОРНЕЙ ЗНАЛ ЧЕТЫРЕ ИМЕНИ ИЗ ВОСЬМИ, И
    ТАМ, ГДЕ ОН МОЛЧАЛ, КЛАСС ДЕРЖАЛ ОДИН ПОРОГ.

    Замер по 302 различным телам точек входа прогона-3: `_LISTING_ROOT_TAGS`
    покрывал 274 тела (254 `rss` и 20 `feed`), а 28 оставались вне списка —
    9,3 %. Два из них — настоящие ленты с корнями `rdf:rdf` и `xml`, и их эта
    правка забирает; остальные 26 (корни `div` и `span`) не забирает никакая —
    состав их разобран у `_LISTING_ROOT_TAGS` и у сцены
    `test_a_json_listing_below_the_threshold_is_the_price_the_root_list_cannot_close`.

    Проверено ПОСТРОЕНИЕМ: лента RSS 1.0 из одной записи, чей адрес несёт
    `acw_sc__v2`, — это ТРИ узла без подписи, то есть тело проходит все четыре
    отрицательных условия и получает `BOT_PROTECTION` для роли `LISTING`. Цена
    ровно та, за которую был забракован круг 2: ноль собранных адресов, растущий
    счётчик неудач, повтор на каждом обходе, пока запись стоит в окне ленты, и
    подъём `host_gate.min_interval_ms` на весь хост.

    ПРЕФИКСНЫЕ КОРНИ — ОТДЕЛЬНОЕ УТВЕРЖДЕНИЕ, И ОНО ЗАМЕРЕНО: `lxml.html`
    пространств имён НЕ разрешает и отдаёт имя корня БУКВАЛЬНО, вместе с
    префиксом и в нижнем регистре (`rdf:RDF` -> `rdf:rdf`, `atom:feed` ->
    `atom:feed`). Префикс при этом — свободный выбор автора документа: та же
    лента Atom законно объявляется и как `<feed>`, и как `<atom:feed>`, и как
    `<a:feed>`. Поэтому сравнивать полное имя нельзя — сравнивается МЕСТНОЕ
    (всё после последнего двоеточия), и `sm:urlset` здесь стоит затем, чтобы
    это утверждение краснело отдельно от списка имён."""
    body = _LISTING_ROOTS_OUTSIDE_THE_FOUR[root].format(link=_A_WAF_BYPASS_LINK).encode("utf-8")
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert classify_module._markup_node_count(tree) <= classify_module._INTERSTITIAL_MAX_NODES, (
        "сцена потеряла свой предмет: под порогом список корней — единственный сторож"
    )
    assert b"acw_sc__v2" in body, "сцена потеряла свой предмет"

    assert classify_module._names_its_listing_format(tree)
    assert classify_body(200, _XML_TYPE, body, BodyExpectation.LISTING) is Outcome.ACCEPTED


def test_a_listing_tag_deep_inside_an_interstitial_is_not_a_statement_about_the_format() -> None:
    """СПРАШИВАЕТСЯ КОРЕНЬ, А НЕ НАЛИЧИЕ ТЕГА ГДЕ УГОДНО, — и до круга 4 это
    свойство существовало только в прозе докстринга.

    Замерено мутацией: замена тела `_names_its_listing_format` на обход всего
    дерева (`any(... for node in tree.iter())`) оставляла ЗЕЛЁНЫМИ все 460
    тестов, трогающих `classify`. То есть отдельный абзац обоснования стоял без
    единого сторожа, и «корень» можно было молча заменить на «где угодно».

    ПОЧЕМУ РАЗНИЦА ДОРОГА. Корень — высказывание тела О СЕБЕ ЦЕЛИКОМ, и
    подделать его, оставшись работающим заслоном, вендор не может: заслон,
    завёрнутый в `<rss>`, не выполнит собственный сценарий перезагрузки. Тег
    ГДЕ УГОДНО не высказывание вовсе — он попадает в тело любым чужим
    фрагментом: разметкой, которую заслон эхом возвращает вместе с запросом,
    неэкранированным примером кода в записи, шаблоном площадки вокруг вставки
    вендора. Обход всего дерева поэтому даёт вендору рычаг шириной в один
    вложенный тег, а цена промаха здесь ТЕРМИНАЛЬНА: `ACCEPTED` закрывает
    адрес навсегда.

    Тело синтетическое по необходимости — заслонов, несущих внутри тег ленты, в
    корпусе прогона-3 нет ни одного (у всех 101 корень `span` или `html`, и
    членов `_LISTING_ROOT_TAGS` внутри нет), — и сцена утверждает СВОЙСТВО
    ПРЕДИКАТА, а не наблюдённый класс. Названо это прямо, как и у соседней
    сцены про восемь корней."""
    body = _html(
        '<html><head><meta name="aliyun_waf_aa" content="1adb65ab2eec0824754c04a19aa316e0">'
        "</head><body><span>Идёт проверка соединения</span>"
        "<div><rss><channel></channel></rss></div>"
        '<script>function reload(e){setCookie("acw_sc__v2",e)}</script>'
        "</body></html>"
    )
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert tree.tag == "html", "сцена потеряла свой предмет: корень обязан быть НЕ листингом"
    assert {node.tag for node in tree.iter()} & classify_module._LISTING_ROOT_TAGS, (
        "сцена потеряла свой предмет: член списка корней обязан лежать ВНУТРИ дерева"
    )
    assert classify_module._markup_node_count(tree) <= classify_module._INTERSTITIAL_MAX_NODES

    assert not classify_module._names_its_listing_format(tree)
    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_a_wordpress_api_listing_carrying_the_aliyun_name_is_not_bot_protection() -> None:
    """Н1в: ПРОГРАММНЫЙ ИНТЕРФЕЙС — СЕМЬ из ВОСЬМИ тел, у которых порог
    единственный сторож, и формата своего такое тело НЕ называет:
    `application/json` разбирается как разметка, и корнем дерева оказывается
    первый же `<div>` из вложенного в JSON текста записи. Условие о формате
    здесь пусто ровно так же, как условие о подписи, — остаётся РАЗМЕР.

    Настоящие числа этих семи тел: 268, 291, 306, 333, 341, 1069 и 3528 узлов —
    ШЕСТЬ точек входа `/wp-json/wp/v2/posts` (blog.nviso.eu, rstcloud.com,
    volexity.com, semperis.com, thedfirreport.com, zensec.co.uk) и одна
    `feed.json` (socket.dev). Восьмое тело класса — лента nsfocusglobal.com на
    19 узлах, и она у соседней сцены про верхний край порога.

    ЭТА СЦЕНА СТОИТ ВЫШЕ ПОРОГА НАМЕРЕННО (больше двадцати узлов) и утверждает
    его РАБОТУ. Класс «JSON НЕ БОЛЬШЕ 18 узлов» ею не покрыт вовсе, и до круга 4
    не был покрыт ничем — он у сцены
    `test_a_json_listing_below_the_threshold_is_the_price_the_root_list_cannot_close`,
    где назван ценой, которую список корней закрыть не может.

    Тело здесь собрано по форме настоящих, а не взято с полки: самое лёгкое из
    семи весит 164 КиБ, и держать такое в репозитории ради одного утверждения
    незачем."""
    listing = (
        b'[{"id":1,"content":{"rendered":"'
        + b'<div><h2>Aliyun WAF</h2><p>setCookie(\\"acw_sc__v2\\", arg2)</p></div>' * 12
        + b'"}}]'
    )
    tree = classify_module._parse_html(listing, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert sum(1 for _ in tree.iter()) > 20, "сцена потеряла свой предмет"
    assert b"acw_sc__v2" in listing, "сцена потеряла свой предмет"

    assert classify_body(200, _JSON, listing, BodyExpectation.LISTING) is Outcome.ACCEPTED


# --- ПОРЯДОК ВЕТВЕЙ: разобран по КАЖДОМУ соседу, а не только против 401/403 ---


def test_a_json_listing_below_the_threshold_is_the_price_the_root_list_cannot_close() -> None:
    """ОСТАТОК ДЫРЫ Н1г, НАЗВАННЫЙ ЦЕНОЙ, А НЕ ОБЪЯВЛЕННЫЙ ЗАКРЫТЫМ.

    Список корней закрыл 276 тел точек входа прогона-3 из 302. Оставшиеся 26 —
    JSON, и СПИСКОМ КОРНЕЙ ЭТОТ КЛАСС НЕ ЗАКРЫВАЕТСЯ В ПРИНЦИПЕ: у ответа
    `application/json` корневого элемента нет вовсе, а `lxml.html` разбирает
    его текст как разметку и корнем ставит первый попавшийся кусок из
    содержимого записей — `div` или `span`. Имя формата в такое тело вписать
    негде, и добавлять `div`/`span` в список нельзя: это корни половины
    настоящих заслонов (у ста тел xz.aliyun.com корень `span`).

    ЧТО ОСТАЁТСЯ СТОРОЖЕМ — ОДИН ПОРОГ, и здесь он не срабатывает. Тело —
    ответ `/wp-json/wp/v2/posts` из ОДНОЙ записи, у которой заполнен только
    `title.rendered`, и там лежит `acw_sc__v2`: ОДИН узел, подписи нет, формат
    не назван. Вердикт — `BOT_PROTECTION` для роли `LISTING`, то есть ноль
    собранных адресов и повтор на каждом обходе, пока запись стоит в окне.

    ЧТО ИМЕННО ОСТАЛОСЬ СНАРУЖИ СПИСКА — 26 ТЕЛ, И НЕ ВСЕ ОНИ JSON: 18 тел
    `application/json` и 8 тел, которые ЯВЛЯЮТСЯ лентами `<rss>`, но корня `rss`
    не имеют (семь лент WordPress с полными статьями в `<content:encoded>`,
    которым `lxml.html` подставил синтетический `<div>`, и nsfocusglobal.com,
    чьё тело пришло не раскодированным). Ни те, ни другие именем формата в
    корне не располагают.

    ЦЕНА ЗАМЕРЕНА, А НЕ ОЦЕНЕНА. На корпусе прогона-3 класс ПУСТ: из этих 26 тел
    до порога доходят ВОСЕМЬ (у остальных восемнадцати подпись есть), и узлов у
    них 19, 268, 291, 306, 333, 341, 1069 и 3528, то есть каждое ВЫШЕ порога.
    Вписывание `acw_sc__v2` в каждое из 302 тел даёт НОЛЬ переворотов. Класс
    поэтому построен, а не наблюдён, и сцена эта — не соседняя сцена про
    wp-json: та намеренно стоит ВЫШЕ порога (больше двадцати узлов) и
    утверждает работу порога, а эта утверждает его ОТКАЗ под порогом.

    НАПРАВЛЕНИЕ ОШИБКИ ЗДЕСЬ ОБРАТИМОЕ, и в этом отличие от цены с другого
    конца: `BOT_PROTECTION` не закрывает адрес (`OutcomeRouting(False, False)`),
    и как только запись уйдёт из окна ленты, источник вернётся сам. Закрывать
    остаток надо не списком корней, а положительным признаком формата у самого
    JSON — и это отдельная работа, а не оговорка здесь."""
    listing = b'[{"id":1,"link":"https://a.test/x","title":{"rendered":"acw_sc__v2"}}]'
    tree = classify_module._parse_html(listing, "utf-8")
    assert tree is not None
    assert tree.tag == "span", "сцена потеряла свой предмет: у JSON корня-формата нет"
    assert not classify_module._names_its_listing_format(tree), "сцена потеряла свой предмет"
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert classify_module._markup_node_count(tree) <= classify_module._INTERSTITIAL_MAX_NODES, (
        "сцена потеряла свой предмет: класс живёт ПОД порогом"
    )

    assert classify_body(200, _JSON, listing, BodyExpectation.LISTING) is Outcome.BOT_PROTECTION
    assert not closes_the_address(Outcome.BOT_PROTECTION), "цена этого остатка ОБРАТИМА"


def test_a_captionless_listing_of_nineteen_nodes_is_where_the_threshold_stops() -> None:
    """ВЕРХНИЙ КРАЙ ПОРОГА, ЗАПИСАННЫЙ ТЕЛОМ: девятнадцать узлов — уже НЕ
    заслон.

    Число не круглое и взято не из головы: ДЕВЯТНАДЦАТЬ узлов у
    nsfocusglobal.com/feed — самого мелкого настоящего тела ОБЕИХ стадий, у
    которого нет подписи, не назван формат и есть видимый текст. Порог поэтому
    стоит на 18, а не на 20 (значение круга 1) и не на 19: двадцать забрали бы
    эту точку входа.

    Сцена синтетическая по необходимости, и причина названа: у настоящего тела
    девятнадцать узлов — АРТЕФАКТ. Ответ nsfocusglobal.com пришёл не
    раскодированным (первые байты `8b 0c 00 00`), и девятнадцать узлов — это
    разбор двоичного мусора. Держать такое тело фикстурой значило бы поставить
    сторожа на версию lxml.

    ЗАПИРАЕТ ПОРОГ НЕ ПАРА, А ТРОЙКА, и это исправление круга 4. Сцена
    оформления на СЕМНАДЦАТИ узлах вместе с этой держала только ВЕРХНИЙ край:
    между ними лежало значение 18, и мутации `_INTERSTITIAL_MAX_NODES = 17` и
    `>` → `>=` оставляли зелёными все 460 тестов, трогающих `classify`. Нижний
    край держит третья сцена — тело РОВНО на восемнадцати узлах
    (`test_an_interstitial_of_exactly_eighteen_nodes_locks_the_threshold_from_below`),
    и только с ней порог нельзя подвинуть молча ни вверх, ни вниз."""
    listing = _html("<div>" + "<p>Разбор обхода acw_sc__v2 в дикой природе</p>" * 18 + "</div>")
    tree = classify_module._parse_html(listing, "utf-8")
    assert tree is not None
    assert classify_module._markup_node_count(tree) == 19, "сцена потеряла свой предмет"
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert not classify_module._names_its_listing_format(tree), "сцена потеряла свой предмет"

    assert classify_body(200, _JSON, listing, BodyExpectation.LISTING) is Outcome.ACCEPTED


@pytest.mark.parametrize("status_code", [200, 202, 299, 401, 402, 403])
def test_the_code_gate_lets_the_branch_speak_on_success_and_on_denied_access(
    status_code: int,
) -> None:
    """ШЛЮЗ ПО КОДУ ОТВЕТА, ЗАПЕРТЫЙ С ПОЛОЖИТЕЛЬНОЙ СТОРОНЫ.

    До круга 4 сторожем ему служила ОДНА сцена на 403, и три мутации
    `_the_body_stands_instead_of_the_material` оставляли зелёными все 460
    тестов, трогающих `classify`: удаление 401, удаление 402 и сужение всего
    класса 2xx до одного кода 200. То есть половина условия стояла без
    сторожа, а ветка обязана говорить на КЛАССЕ кодов, а не на трёх знакомых
    числах.

    ПОЧЕМУ ИМЕННО ЭТИ. 2xx — тело ПОДМЕНЯЕТ материал: сервер сказал «вот
    страница», а прислал проверку; все 101 заслон корпуса пришли кодом 200, а
    202 — код, которым AWS WAF отдаёт вызов-проверку. 401/402/403 — отказ в
    доступе, и ветка обязана стоять ВЫШЕ них: ниже тот же заслон с кодом 403
    назвался бы `PAYWALL`, и человек в очереди пошёл бы искать подписку вместо
    разговора с вендором.

    Тело — настоящее, с полки прогона-3; меняется только код."""
    body = _load_fixture("aliyun_waf_interstitial.html")

    assert classify_body(status_code, _ALIYUN_HEADERS, body) is Outcome.BOT_PROTECTION


@pytest.mark.parametrize("status_code", [301, 302, 307, 308, 400, 405, 451, 500, 503])
def test_the_code_gate_keeps_the_branch_silent_on_every_other_code(status_code: int) -> None:
    """ТОТ ЖЕ ШЛЮЗ, ЗАПЕРТЫЙ С ОТРИЦАТЕЛЬНОЙ СТОРОНЫ, — и он тоже стоял
    наполовину.

    Замерено мутацией: распространение условия на 3xx, 400, 405 и 451
    (`200 <= status_code < 400 or status_code in (400, 401, 402, 403, 405, 451)`)
    оставляло зелёными все 460 тестов — единственным сторожем отрицательной
    стороны была сцена на 503, то есть проверен был один класс 5xx из четырёх
    возможных направлений расширения.

    ЧТО КАЖДЫЙ КЛАСС ЗНАЧИТ, И ПОЧЕМУ ВЕТКЕ ТАМ ГОВОРИТЬ НЕЛЬЗЯ. 3xx — сервер
    сказал «материал в другом месте», и тело при нём вспомогательное, а не
    подменяющее. 400/405 — сервер сказал «запрос негоден», это высказывание о
    НАШЕМ запросе. 451 — «доступ закрыт по требованию права», и это не блокировка
    робота. 5xx — высказывание сервера О СЕБЕ, и оно сильнее имени вендора в теле:
    имя вписывает ПРОКСИ во все ответы фронтируемого сайта, включая его же
    страницы ошибок (в корпусе прогона-3 `_Incapsula_Resource` стоит на
    ОДИННАДЦАТИ телах, из которых заслон ОДНО).

    ИСХОД У ВСЕХ ОДИН — `SOURCE_UNREACHABLE`, и цена разницы названа у
    `_the_body_stands_instead_of_the_material` в единицах здоровья, а не
    маршрута: маршрут у `SOURCE_UNREACHABLE` и `BOT_PROTECTION` совпадает
    (`OutcomeRouting(False, False)`), а столбец «ответил» — нет.

    Тел с кодом не 200 в корпусе прогона-3 НЕТ вовсе (тела кладутся на полку
    только у `accepted`), поэтому свидетельство здесь — построение таблицы
    здоровья, а не замер, и это названо прямо."""
    body = _load_fixture("aliyun_waf_interstitial.html")

    assert classify_body(status_code, _ALIYUN_HEADERS, body) is Outcome.SOURCE_UNREACHABLE


def test_a_vendor_marker_in_a_503_body_does_not_overrule_the_server_s_own_statement() -> None:
    """Н4: СОСЕД СНИЗУ — `SOURCE_UNREACHABLE`, и маршрут у них ОДИН, а здоровье
    РАЗНОЕ. `OutcomeRouting(False, False)` у обоих; но
    `HealthEffect(responded=…)` у `BOT_PROTECTION` — `True`, а у
    `SOURCE_UNREACHABLE` — `False`. То есть ветка, поднятая выше 5xx, двигала бы
    `last_response_at` там, где он раньше не двигался: источник, лежащий под
    нагрузкой, выглядел бы отвечающим. Сверх того `BOT_PROTECTION` — рычаг,
    которым поднимают `host_gate.min_interval_ms`, и мы замедляли бы весь хост
    за то, что он упал.

    ВХОД ИЗМЕРЕН, А НЕ ПРИДУМАН: прокси Imperva вписывает `_Incapsula_Resource`
    во ВСЕ HTML-ответы фронтируемого сайта — в корпусе прогона-3 маркер стоит на
    ОДИННАДЦАТИ телах, из которых заслон ОДНО. Страница «503 Service
    Unavailable», отданная тем же прокси, несёт тот же тег и подписи, как
    правило, не имеет.

    РАЗЛИЧИЕ С ВЕРХНЕЙ ПРОВЕРКОЙ НАЗВАНО: `_looks_like_bot_protection` стоит
    выше 5xx законно, потому что требует ПОЛОЖИТЕЛЬНОГО высказывания тела о себе
    («Attention Required!» в подписи) — тело само говорит, что это блокировка.
    У этой ветки такого высказывания нет: имя вендора в теле ставит прокси, а не
    заслон.

    Код 503 взят как самый частый; условие в коде спрашивает не его, а класс —
    ветка говорит только на 2xx и на отказе в доступе."""
    body = _html(
        "<html><head></head><body><p>Service Unavailable</p>" + _IMPERVA_SCRIPT + "</body></html>"
    )
    tree = classify_module._parse_html(body, "utf-8")
    assert tree is not None
    assert not classify_module._html_captions(tree), "сцена потеряла свой предмет"
    assert b"_Incapsula_Resource" in body, "сцена потеряла свой предмет"

    assert classify_body(503, _CATO_INCAPSULA_HEADERS, body) is Outcome.SOURCE_UNREACHABLE
    assert not health_effect(Outcome.SOURCE_UNREACHABLE).responded
    assert health_effect(Outcome.BOT_PROTECTION).responded


# --- Н3: ОБХОД ШИРИНОЙ В ОДИН СИМВОЛ, и цена его названа терминальной ---
#
# Условие «подписи нет» отделяет заслон от страницы, и потому подпись стала
# рычагом: вендору достаточно приписать к заслону ЛЮБУЮ подпись, чтобы уйти в
# терминальный `ACCEPTED`. Три формы такого обхода закрыты ниже, и обе правки
# измерены на ПОЛНОМ корпусе — 13 614 тел обеих стадий: тел, у которых подпись
# только внутри `<svg>`, — НОЛЬ; тел, у которых вся подпись короче двух
# символов, — НОЛЬ. То есть закрытие стоит нуля настоящих тел.


def _aliyun_interstitial_with(caption_markup: str) -> bytes:
    """Заслон Aliyun той же формы, что и сто тел корпуса, которому дописана
    подпись `caption_markup`."""
    return _html(
        "<html><head>"
        '<meta name="aliyun_waf_aa" content="1adb65ab2eec0824754c04a19aa316e0">'
        + caption_markup
        + "</head><body><span>Идёт проверка соединения</span>"
        '<script>function reload(e){setCookie("acw_sc__v2",e)}</script>'
        "</body></html>"
    )


def test_a_title_inside_an_svg_is_not_a_caption_of_the_page() -> None:
    """ПЕРВАЯ ФОРМА ОБХОДА: `<svg><title>loading</title></svg>`.

    `_element_captions` искала `.//title` без оглядки на предков, то есть
    подписью считался заголовок ЛЮБОГО элемента `title` — включая служебный
    внутри рисунка. Заголовок `<svg>` — это доступное имя КАРТИНКИ, а не
    документа, и подписью страницы он не является ни для одной из трёх
    проверок, которым `_html_captions` подаёт свой ответ.

    Правка глобальная, а не местная, и это условие: два понятия подписи в одном
    модуле разошлись бы через круг. Цена глобальности замерена — на 13 614
    телах обеих стадий тел, у которых первая подпись лежит в `<svg>` и другой
    нет, НОЛЬ; ни один вердикт корпуса не меняется."""
    body = _aliyun_interstitial_with("<svg><title>loading</title></svg>")
    assert b"<title>" in body, "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION


def test_a_caption_of_a_single_character_is_not_a_caption() -> None:
    """ВТОРАЯ И ТРЕТЬЯ ФОРМЫ ОБХОДА: `<title>-</title>` и скрытый
    `<h1 style="display:none">x</h1>`.

    Подпись в один символ не называет тело — она называет ровно то, что вендор
    хотел сказать нашему правилу, и ничего больше. Порог поэтому не догадка о
    длине настоящего заголовка, а утверждение о ПУСТОТЕ высказывания: один знак
    не является именем.

    Замер по полному корпусу: тел, у которых ВСЯ подпись короче двух символов,
    — НОЛЬ из 13 614 (обе стадии). Кратчайшая настоящая подпись корпуса длиннее
    порога многократно, так что цена правки на корпусе нулевая.

    Скрытость `<h1>` при этом НЕ читается и читаться не будет: разбор
    оформления — отдельный класс работы, и здесь закрыт не он, а длина."""
    dash = _aliyun_interstitial_with("<title>-</title>")
    hidden = _html(
        "<html><head>"
        '<meta name="aliyun_waf_aa" content="1adb65ab2eec0824754c04a19aa316e0">'
        '</head><body><h1 style="display:none">x</h1>'
        "<span>Идёт проверка соединения</span></body></html>"
    )

    assert classify_body(200, _HTML, dash) is Outcome.BOT_PROTECTION
    assert classify_body(200, _HTML, hidden) is Outcome.BOT_PROTECTION


def test_a_two_character_caption_lets_the_interstitial_through_and_this_is_the_recorded_price() -> (
    None
):
    """ГРАНИЦА, ЗАПИСАННАЯ ТЕЛОМ, А НЕ ОБЪЯВЛЕННАЯ ЗАКРЫТОЙ.

    Обход сужен, но НЕ закрыт: вендору довольно двух знаков вместо одного.
    Закрыть его до конца эта ветка не может в принципе — она опознаёт заслон по
    ОТСУТСТВИЮ высказывания, а отсутствие подделывается любым присутствием.

    ЦЕНА НАЗВАНА В ПРАВИЛЬНЫХ ЕДИНИЦАХ: пропуск здесь ТЕРМИНАЛЕН — `ACCEPTED`
    закрывает адрес навсегда (`closes_the_address`), и на полку ложится
    публикация с суммой заслона. Это не «за пределами корпуса», а открытая
    дыра, и закрывать её надо словарём подписей (`_BOT_PROTECTION_MARKERS`),
    куда попадёт формулировка, когда появится настоящее тело.

    Сцена стоит здесь, чтобы правку было видно: если кто-то поднимет порог
    длины подписи или сменит правило, она покраснеет и потребует нового
    замера."""
    body = _aliyun_interstitial_with("<title>ok</title>")

    assert classify_body(200, _HTML, body) is Outcome.ACCEPTED
    assert closes_the_address(Outcome.ACCEPTED), "цена этой границы — терминальная приёмка"


def test_narrowing_the_caption_did_not_take_the_pages_whose_caption_is_merely_awkward() -> None:
    """ЦЕНА СУЖЕНИЯ ПОДПИСИ — С ДРУГОГО КОНЦА, и до круга 4 этого конца в сюите
    не было вовсе.

    Сужение (`<svg><title>` не подпись, подпись короче двух знаков не подпись)
    сторожилось ТОЛЬКО со стороны заслона: три сцены выше требуют, чтобы обход
    не проходил. Со стороны ЗАКОННОЙ страницы не стояло ничего, и две мутации
    оставляли зелёными все 460 тестов, трогающих `classify`:

    * `_GRAPHIC_CONTAINER_TAGS = {"svg", "figure", "header"}` — то есть список
      «где заголовок не подпись» можно было молча расширить на обычные
      контейнеры разметки, и страница, чей единственный `<h1>` лежит в
      `<header>`, стала бы бесподписной;
    * `continue` → `return None` в `_first_caption_element` — то есть, встретив
      служебный заголовок рисунка, поиск СДАВАЛСЯ бы вместо того, чтобы взять
      следующий, и страница со значком перед своим настоящим `<title>` тоже
      стала бы бесподписной.

    КЛАСС, КОТОРЫЙ ЭТИМ ОТКРЫВАЕТСЯ, НАЗВАН В ЕДИНИЦАХ ИСХОДА: бесподписное
    тело с именем вендора и не более чем 18 узлами получает `BOT_PROTECTION`
    там, где круг 2 давал `ACCEPTED`. Направление обратимое
    (`OutcomeRouting(False, False)`: ни публикации, ни закрытия адреса), но
    цена его — весь улов адреса до следующего обхода, а на точке входа — улов
    источника целиком.

    ЦЕНА НА КОРПУСЕ — НОЛЬ, И ЭТО ЗАМЕР, А НЕ ДОВОД: на 13 614 телах прогона-3,
    4195 телах приёмки этапа 1 и 4237 телах прогона-1 ни один вердикт от обеих
    правок не меняется. Оба тела ниже поэтому синтетические по необходимости —
    в корпусе таких нет, — и обе формы взяты не из головы: значок в шапке перед
    заголовком и `<h1>` внутри `<header>` — обычная разметка, а маркер в них
    стоит по механизму, измеренному на десяти статьях varonis.com (его вписывает
    прокси, а не площадка)."""
    an_icon_before_the_real_title = _html(
        "<html><head><svg><title>Логотип</title></svg>"
        "<title>Уведомление о новой уязвимости</title></head>"
        "<body><p>Производитель подтвердил проблему.</p>" + _IMPERVA_SCRIPT + "</body></html>"
    )
    a_heading_inside_a_header = _html(
        "<html><body><header><h1>Уведомление о новой уязвимости</h1></header>"
        "<p>Производитель подтвердил проблему.</p>" + _IMPERVA_SCRIPT + "</body></html>"
    )
    for body in (an_icon_before_the_real_title, a_heading_inside_a_header):
        tree = classify_module._parse_html(body, "utf-8")
        assert tree is not None
        assert (
            classify_module._markup_node_count(tree) <= classify_module._INTERSTITIAL_MAX_NODES
        ), "сцена потеряла свой предмет: без малого размера подпись ничего не решает"
        assert b"_Incapsula_Resource" in body, "сцена потеряла свой предмет"

    assert classify_body(200, _CATO_INCAPSULA_HEADERS, an_icon_before_the_real_title) is (
        Outcome.ACCEPTED
    )
    assert classify_body(200, _CATO_INCAPSULA_HEADERS, a_heading_inside_a_header) is (
        Outcome.ACCEPTED
    )
    for body in (an_icon_before_the_real_title, a_heading_inside_a_header):
        tree = classify_module._parse_html(body, "utf-8")
        assert tree is not None
        assert classify_module._html_captions(tree), (
            "вердикты выше держатся подписью, и подпись у обоих тел ЕСТЬ"
        )


def test_a_vendor_interstitial_shorter_than_the_byte_floor_keeps_its_name() -> None:
    """Н5: СОСЕД СНИЗУ — `UNKNOWN_FAILURE` по байтовому порогу, и цены у этого
    соседства НЕТ, но назвать его надо.

    Ветка заслона стоит ВЫШЕ `_is_empty_or_near_empty`, то есть тело короче
    `_MIN_BODY_BYTES` с именем вендора зовётся `BOT_PROTECTION`, а не
    обобщённым отказом. Проверено таблицами, а не на глаз: маршрут у обоих
    исходов один (`OutcomeRouting(False, False)` — ни публикации, ни закрытия
    адреса), здоровье тоже одно (`HealthEffect(True, False, True)` у обоих).
    Различаются они ровно одним: `UNKNOWN_FAILURE` входит в `GENERIC_OUTCOMES`,
    то есть тратит бюджет метрики «мы не умеем назвать, что произошло».

    Отсюда направление: ветка, которая ЗНАЕТ имя, обязана стоять выше ветки,
    которая признаётся в незнании. Обобщённая метрика от этого только
    выигрывает, и потерять ей нечего — исход и маршрут те же.

    ЧЕГО ЭТА СЦЕНА НЕ УТВЕРЖДАЕТ: что такое тело бывает. Тел короче 64 байт с
    именем вендора в полном корпусе нет (кратчайший заслон — 854 байта,
    catonetworks.com), и сцена сторожит ПОРЯДОК, а не класс."""
    body = b"<p>x</p><!--acw_sc__v2-->"
    assert len(body) < classify_module._MIN_BODY_BYTES, "сцена потеряла свой предмет"
    assert classify_module._is_empty_or_near_empty(body), "сцена потеряла свой предмет"

    assert classify_body(200, _HTML, body) is Outcome.BOT_PROTECTION
    assert closes_the_address(Outcome.BOT_PROTECTION) is closes_the_address(Outcome.UNKNOWN_FAILURE)
    assert health_effect(Outcome.BOT_PROTECTION) == health_effect(Outcome.UNKNOWN_FAILURE)
    assert Outcome.UNKNOWN_FAILURE in GENERIC_OUTCOMES
    assert Outcome.BOT_PROTECTION not in GENERIC_OUTCOMES


def test_a_vendor_interstitial_returned_with_status_404_stays_page_not_found() -> None:
    """СОСЕДИ СВЕРХУ — 404/410 и 429, и они решают РАНЬШЕ, чем тело вообще
    читается.

    Это верно и не требует правки: код 404 — высказывание сервера об АДРЕСЕ
    («его тут нет»), и оно сильнее любого суждения о теле. Заслон, отданный по
    несуществующему адресу, оставляет адрес несуществующим: `PAGE_NOT_FOUND`
    закрывает ЗАДАЧУ (`OutcomeRouting(True, False)`), тогда как
    `BOT_PROTECTION` отправил бы мёртвый адрес в повторы до
    `task_max_attempts`.

    Замером это направление НЕ подтверждено и подтверждено быть не может: в
    прогоне-3 все восемь решений `page_not_found` (стадия `fetch`) пришли кодом
    404, тела у них
    не сохранены (тела кладутся на полку только у `accepted`), а soft-404 кодом
    200 в корпусе нет ВОВСЕ. Свидетельство здесь — построение таблицы
    маршрутизации, и это названо прямо."""
    body = _load_fixture("aliyun_waf_interstitial.html")

    assert classify_body(404, _ALIYUN_HEADERS, body) is Outcome.PAGE_NOT_FOUND
    assert classify_body(429, _ALIYUN_HEADERS, body) is Outcome.RATE_LIMITED


def test_a_vendor_marker_in_a_body_without_markup_is_out_of_this_branch_entirely() -> None:
    """СОСЕДИ СНИЗУ — обе половины отказа ПО ТИПУ содержимого
    (`TEXT_NOT_EXTRACTED` и `UNKNOWN_FAILURE`), и спорить с ними ветке нечем:
    разметки у таких тел нет, дерева нет, и предикат отвечает `False` первой же
    строкой.

    Это ГРАНИЦА, а не согласие: заслон, отданный с `content-type: text/plain`
    или `application/pdf`, своим именем не назовётся никогда. Она перечислена
    среди прочих у `_VENDOR_INTERSTITIAL_MARKERS`, и цена её там названа
    терминальной для типов, которые ветка отказа не ловит.

    Здесь же цена нулевая ровно потому, что обе половины отказа по типу
    ОБРАТИМЫ: адрес не закрывается, задача уходит в повтор."""
    interstitial = b'function reload(e){setCookie("acw_sc__v2",e);document.location.reload()}'

    assert classify_body(200, _TEXT, interstitial) is Outcome.ACCEPTED
    assert classify_body(200, {"content-type": "application/pdf"}, interstitial) is (
        Outcome.TEXT_NOT_EXTRACTED
    )
    assert classify_body(200, {}, interstitial) is Outcome.UNKNOWN_FAILURE
