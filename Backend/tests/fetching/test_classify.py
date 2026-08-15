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
