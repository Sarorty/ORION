# tests/domain/test_url.py
import subprocess
import sys

import pytest

from orion_aggregator.domain.url import (
    TRACKING_PARAM_PREFIXES,
    TRACKING_PARAMS,
    normalize_url,
    resolve_link,
    without_tracking_params,
)

CANONICAL = "https://unit42.paloaltonetworks.com/threat-brief"

SEVEN_VARIANTS = [
    "https://unit42.paloaltonetworks.com/threat-brief",
    "https://unit42.paloaltonetworks.com/threat-brief/",
    "https://unit42.paloaltonetworks.com/threat-brief?utm_source=twitter",
    "https://unit42.paloaltonetworks.com/threat-brief#section-2",
    "http://unit42.paloaltonetworks.com/threat-brief",
    "https://www.unit42.paloaltonetworks.com/threat-brief",
    "https://UNIT42.PALOALTONETWORKS.COM/threat-brief",
]


@pytest.mark.parametrize("variant", SEVEN_VARIANTS)
def test_seven_variants_collapse_to_one(variant):
    """Уроки предшественника §3.6: из семи вариантов дублем опознавался только исходный."""
    normalized = normalize_url(variant)
    assert normalized is not None
    assert normalized.value == CANONICAL


def test_path_case_is_preserved():
    """RFC 3986: путь регистрозависим. Приведение склеило бы разные страницы (решение Р7)."""
    a = normalize_url("https://example.com/Blog/Post")
    b = normalize_url("https://example.com/blog/post")
    assert a is not None and b is not None
    assert a.value != b.value


def test_meaningful_query_params_survive_and_are_sorted():
    normalized = normalize_url("https://example.com/a?b=2&a=1&utm_medium=x&fbclid=y")
    assert normalized is not None
    assert normalized.value == "https://example.com/a?a=1&b=2"


def test_dot_segments_are_resolved():
    normalized = normalize_url("https://example.com/a/./b/../c")
    assert normalized is not None
    assert normalized.value == "https://example.com/a/c"


def test_default_ports_are_dropped():
    assert normalize_url("https://example.com:443/a").value == "https://example.com/a"
    assert normalize_url("http://example.com:80/a").value == "https://example.com/a"


def test_root_keeps_its_slash():
    assert normalize_url("https://example.com").value == "https://example.com/"


def test_non_http_schemes_are_rejected():
    assert normalize_url("mailto:a@example.com") is None
    assert normalize_url("javascript:void(0)") is None
    assert normalize_url("/relative/only") is None


def test_relative_links_resolve_against_the_final_url_not_the_original():
    """Уроки §3.5: источник был потерян целиком, потому что ссылки достраивались
    от исходного адреса и теряли поддомен. Исправление — две строки."""
    final = "https://research.example.com/blog/index.html"
    assert resolve_link(final, "/posts/one") == "https://research.example.com/posts/one"
    assert resolve_link(final, "two") == "https://research.example.com/blog/two"


def test_resolve_link_rejects_non_http():
    assert resolve_link("https://example.com/", "mailto:a@b.c") is None


def test_idn_host_is_punycoded():
    normalized = normalize_url("https://пример.рф/статья")
    assert normalized is not None
    assert normalized.host == "xn--e1afmkfd.xn--p1ai"


@pytest.mark.parametrize(
    ("escape", "literal"),
    [
        ("%2D", "-"),
        ("%2E", "."),
        ("%5F", "_"),
        ("%7E", "~"),
        ("%41", "A"),
        ("%30", "0"),
    ],
)
def test_percent_encoding_of_unreserved_characters_is_decoded(escape, literal):
    """Раскрывается ВЕСЬ unreserved-набор RFC 3986 (ALPHA / DIGIT / "-" / "." /
    "_" / "~"), а не один его представитель: каждый нераскрытый символ — это
    вторая процентная форма того же адреса, то есть второй ключ дедупликации
    на одну страницу. Классические пути ``/~user/`` живы до сих пор."""
    a = normalize_url(f"https://example.com/a{escape}b")
    b = normalize_url(f"https://example.com/a{literal}b")
    assert a is not None and b is not None
    assert a.value == b.value == f"https://example.com/a{literal}b"


def test_empty_valued_tracking_param_is_dropped():
    normalized = normalize_url("https://example.com/a?utm_source=")
    assert normalized is not None
    assert normalized.value == "https://example.com/a"


def test_a_meaningful_param_with_an_empty_value_stays_in_the_key():
    """Обратная сторона теста выше, и цена ошибки здесь несимметрична.

    ``…/search?q=`` (пустой поисковый запрос — отдельная страница со своим
    содержимым) и ``…/search`` — РАЗНЫЕ адреса. Если выбросить пустое значение
    вместе с именем (``parse_qsl`` без ``keep_blank_values``), оба получают ОДИН
    ключ, и второй адрес ворота молча пометят как ``DUPLICATE_BY_URL``; а если
    первый к тому моменту уже закрыт терминальным исходом, то `_is_settled`
    закрыл его навсегда, и второй не будет загружен НИКОГДА. Лишний ключ стоит
    одну повторную загрузку и виден в метрике; склейка двух разных адресов —
    молча потерянная страница."""
    with_empty_value = normalize_url("https://example.com/search?q=")
    without_param = normalize_url("https://example.com/search")
    assert with_empty_value is not None and without_param is not None
    assert with_empty_value.value == "https://example.com/search?q="
    assert without_param.value == "https://example.com/search"
    assert with_empty_value.value != without_param.value


# Имена перечислены ЛИТЕРАЛЬНО, а не взяты из самих TRACKING_PARAMS /
# TRACKING_PARAM_PREFIXES: параметризация по проверяемому набору
# самореферентна — вместе с именем из набора пропал бы и случай теста, и
# молчаливое выпадение имени осталось бы незамеченным.
_TRACKING_PARAMS_EXPECTED = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "yclid",
        "msclkid",
        "igshid",
        "_openstat",
        "ref",
        "ref_src",
        "spm",
    }
)
_TRACKING_PARAM_PREFIXES_EXPECTED = frozenset({"utm_", "mc_", "pk_", "stm_"})


@pytest.mark.parametrize("name", sorted(_TRACKING_PARAMS_EXPECTED))
def test_every_listed_tracking_param_is_stripped(name):
    """Список — это и есть поведение: молчаливое выпадение одного имени даёт по
    лишнему ключу дедупликации на каждый адрес с этим параметром, то есть
    повторную загрузку и второй экземпляр одной и той же статьи."""
    normalized = normalize_url(f"https://example.com/a?{name}=x")
    assert normalized is not None
    assert normalized.value == "https://example.com/a"


@pytest.mark.parametrize("prefix", sorted(_TRACKING_PARAM_PREFIXES_EXPECTED))
def test_every_listed_tracking_prefix_is_stripped(prefix):
    """То же для семейств, задаваемых префиксом (``utm_*``, Matomo ``pk_*`` и
    т.д.): имён в них неограниченно много, поэтому сторожится префикс."""
    normalized = normalize_url(f"https://example.com/a?{prefix}source=x")
    assert normalized is not None
    assert normalized.value == "https://example.com/a"


def test_nothing_beyond_the_listed_names_is_treated_as_tracking():
    """Единственный тест-«стена» в этом модуле, и он здесь намеренно: цена
    ошибки в двух направлениях разная. Забыть имя — это лишний ключ, одна
    повторная загрузка, видимая в метрике. А вот ДОБАВИТЬ в список значащее имя
    (``id``, ``page``, ``q``) — значит склеить разные страницы в один ключ: ворота
    молча пометят вторую как дубль, и если первая уже закрыта терминальным
    исходом, её адрес закрыт навсегда. Такое расширение обязано быть осознанным,
    поэтому список зафиксирован здесь буквально."""
    assert TRACKING_PARAMS == _TRACKING_PARAMS_EXPECTED
    assert TRACKING_PARAM_PREFIXES == _TRACKING_PARAM_PREFIXES_EXPECTED


@pytest.mark.parametrize("prefix", sorted(_TRACKING_PARAM_PREFIXES_EXPECTED))
def test_the_request_address_carries_no_vendor_campaign_tag(prefix):
    """Адрес ЗАПРОСА (не ключа дедупликации) от вендорских меток очищается —
    иначе `Disallow: /*?*utm_` у хоста отклоняет весь его выпуск, как это и
    случилось с Habr на приёмочном прогоне этапа 1 (40 адресов из 40)."""
    assert without_tracking_params(f"https://example.com/a?{prefix}source=x") == (
        "https://example.com/a"
    )


@pytest.mark.parametrize("name", sorted(_TRACKING_PARAMS_EXPECTED))
def test_the_request_address_keeps_every_name_that_is_only_a_dedup_key(name):
    """ГРАНИЦА, И ОНА НЕ СОВПАДАЕТ С `_is_tracking_param` — намеренно.

    `TRACKING_PARAMS` перечисляет ИМЕНА, и `ref` среди них: для сравнения он
    шум, а для запроса — нет, потому что обычное слово сайт вправе использовать
    для маршрутизации. Решение «в сеть уходит исходный адрес со всеми такими
    параметрами» принято сверкой 3.2 и сторожится в
    `tests/pipeline/test_gate_and_request_address.py`; здесь оно закреплено
    поимённо, чтобы расширение очистки до имён было ОСОЗНАННЫМ, а не
    случайным следствием правки одной строки: выброшенный маршрутизирующий
    параметр даёт другую страницу МОЛЧА."""
    address = f"https://example.com/a?{name}=x"
    assert without_tracking_params(address) == address


def test_the_request_address_changes_in_nothing_but_the_campaign_tags():
    """Схема, регистр, завершающий слэш, порядок оставшихся параметров и
    фрагмент обязаны пережить очистку побайтово: адрес запроса — не
    каноническая форма, и любая «попутная» правка здесь есть ровно тот дефект
    3.2, ради которого запрос и уехал с нормализованного адреса на исходный."""
    assert (
        without_tracking_params("http://A.Example/Path/?b=2&utm_medium=mail&a=1#part")
        == "http://A.Example/Path/?b=2&a=1#part"
    )


@pytest.mark.parametrize(
    "address",
    [
        "https://example.com/a?id=7",
        "https://example.com/a/",
        "https://example.com/a?",
        "не адрес вовсе",
    ],
)
def test_an_address_without_campaign_tags_is_returned_as_the_very_same_string(address):
    """Нечего снимать — возвращается ТА ЖЕ строка, а не пересобранная.
    Разбор и сборка обратно не идемпотентны на краях (пустой `?`, мусор вместо
    адреса), и адрес, которого правка не касается, не имеет права измениться по
    дороге. Проверяется тождеством объекта, а не равенством: равенство прошло бы
    и на случайно совпавшей пересборке."""
    assert without_tracking_params(address) is address


def test_tracking_param_names_are_matched_regardless_of_their_case():
    """Имена параметров в реальных ссылках приходят в любом регистре
    (``?UTM_Source=`` в письмах и соцсетях — обычное дело). Без приведения к
    нижнему регистру такой адрес не чистится, и одна и та же статья получает
    второй ключ — ровно §3.6 в миниатюре."""
    by_prefix = normalize_url("https://example.com/a?UTM_Source=x")
    by_exact_name = normalize_url("https://example.com/a?FBCLID=y")
    assert by_prefix is not None and by_exact_name is not None
    assert by_prefix.value == "https://example.com/a"
    assert by_exact_name.value == "https://example.com/a"


def test_malformed_input_returns_none_instead_of_raising():
    assert normalize_url("http://") is None
    assert normalize_url("") is None


def test_mismatched_scheme_and_port_still_normalize_correctly():
    """Ревью, находка 1: сравнение порта с дефолтом только исходной схемы
    ломало идемпотентность на несовпадающих парах схема/порт.
    ``http://…:443`` (443 — не дефолт для http) схлопывается с итоговой
    схемой https, для которой 443 как раз дефолт."""
    assert normalize_url("http://example.com:443/a").value == "https://example.com/a"
    # 80 — не дефолт для https, поэтому здесь порт обязан сохраниться.
    assert normalize_url("https://example.com:80/a").value == "https://example.com:80/a"


def test_ipv6_literal_hosts_keep_their_brackets():
    """Ревью, находка 2: без скобок ``https://::1:8080/a`` — не URL вообще,
    он не парсится обратно (полная потеря источника, тот же класс проблемы,
    что и §3.5)."""
    a = normalize_url("https://[::1]:8080/a")
    assert a is not None
    assert a.value == "https://[::1]:8080/a"
    assert a.host == "::1"

    b = normalize_url("https://[2001:db8::1]/a")
    assert b is not None
    assert b.value == "https://[2001:db8::1]/a"
    assert b.host == "2001:db8::1"


def test_repeated_query_keys_with_distinct_values_are_sorted():
    normalized = normalize_url("https://example.com/a?a=2&a=1")
    assert normalized is not None
    assert normalized.value == "https://example.com/a?a=1&a=2"


def test_www_dot_is_only_stripped_when_remainder_looks_like_a_domain():
    """§3.7: снятие ``www.`` без проверки остатка портит имя хоста —
    ``www.com`` существующий домен, а не поддомен ``www`` домена ``com``."""
    keeps_www = normalize_url("https://www.com/a")
    assert keeps_www is not None
    assert keeps_www.host == "www.com"
    assert keeps_www.value == "https://www.com/a"

    strips_www = normalize_url("https://www.example.com/a")
    assert strips_www is not None
    assert strips_www.host == "example.com"
    assert strips_www.value == "https://example.com/a"

    strips_www_multi_label_tld = normalize_url("https://www.co.uk/a")
    assert strips_www_multi_label_tld is not None
    assert strips_www_multi_label_tld.host == "co.uk"
    assert strips_www_multi_label_tld.value == "https://co.uk/a"


def test_repeated_www_labels_are_all_stripped():
    """Ревью правки §3.7: снятие только одного уровня ``www.`` ломает
    идемпотентность — ``www.www.example.com`` схлопывался в
    ``www.example.com``, а повторная нормализация схлопывала его дальше в
    ``example.com``. Два ключа на одну страницу. Снимать нужно все ведущие
    ``www.``, сохраняя условие про точку в остатке на каждом шаге."""
    single = normalize_url("https://www.www.example.com/a")
    assert single is not None
    assert single.host == "example.com"
    assert single.value == "https://example.com/a"

    triple = normalize_url("https://www.www.www.example.com/a")
    assert triple is not None
    assert triple.host == "example.com"
    assert triple.value == "https://example.com/a"

    # Случаи из первой правки не должны были пострадать от расширения на цикл.
    kept = normalize_url("https://www.com/a")
    assert kept is not None
    assert kept.host == "www.com"

    multi_label_tld = normalize_url("https://www.co.uk/a")
    assert multi_label_tld is not None
    assert multi_label_tld.host == "co.uk"


def test_bare_www_dot_host_is_rejected():
    """До первой правки остаток после снятия ``www.`` был пустым, и адрес
    отбраковывался (``if not host: return None``). Условие про точку в
    остатке не должно превращать мусорный адрес ``www.`` в валидный хост."""
    assert normalize_url("https://www./a") is None


def test_percent_encoded_non_ascii_collapses_with_literal_form():
    """§3.7: два ключа дедупликации на одну кириллическую статью — прямо
    против цели нормализации (русские источники в объёме по §10.2)."""
    literal = normalize_url("https://example.ru/статья")
    percent = normalize_url("https://example.ru/%D1%81%D1%82%D0%B0%D1%82%D1%8C%D1%8F")
    assert literal is not None
    assert percent is not None
    assert literal.value == percent.value == "https://example.ru/статья"


def test_reserved_percent_sequences_stay_encoded_next_to_non_ascii_bytes():
    """Зарезервированный ``%2F`` не должен раскрываться, даже когда стоит
    вплотную к раскрываемой не-ASCII последовательности."""
    normalized = normalize_url("https://example.com/a%2F%D1%81b")
    assert normalized is not None
    assert normalized.value == "https://example.com/a%2Fсb"


def test_invalid_utf8_percent_sequence_does_not_raise():
    """Невалидная UTF-8 последовательность обязана остаться как есть, а не
    уронить функцию — она вызывается на каждой ссылке, снятой с листинга."""
    normalized = normalize_url("https://example.com/%FF%FE")
    assert normalized is not None
    assert normalized.value == "https://example.com/%FF%FE"


_WATCHDOG_PROGRAM = """
import sys

from orion_aggregator.domain.url import normalize_url

first = normalize_url(sys.argv[1])
print("NONE" if first is None else first.value)
if first is not None:
    second = normalize_url(first.value)
    print("NONE" if second is None else second.value)
"""


def _normalize_twice_under_watchdog(raw, timeout=10.0):
    """Нормализует адрес в ОТДЕЛЬНОМ процессе с ограничением по времени и
    возвращает два прохода (значение и его повторную нормализацию).

    Отдельный процесс, а не прямой вызов и не поток: зацикливание внутри
    ``normalize_url`` — это не исключение, которое поймает pytest, а
    бесконечный цикл. Прямой вызов подвесил бы ВЕСЬ прогон молча, без единой
    строки вывода; поток нельзя ни прервать, ни убить — он продолжил бы жечь
    процессор и наращивать память до конца прогона. Процесс убивается, поэтому
    отказ выглядит как обычный красный тест за секунды."""
    done = subprocess.run(
        [sys.executable, "-c", _WATCHDOG_PROGRAM, raw],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
        check=False,
    )
    assert done.returncode == 0, f"normalize_url({raw!r}) упала: {done.stderr}"
    return done.stdout.splitlines()


def test_percent_run_starting_with_the_0x80_byte_terminates_and_decodes():
    """Прогон не-ASCII байт обязан ЗАВЕРШАТЬСЯ на любом байте 0x80–0xFF.

    0x80 — НИЖНЯЯ граница прогона, и она единственная, на которой строгое
    сравнение вместо нестрогого (``> 0x80`` вместо ``>= 0x80``) не сдвигает
    конец прогона: индекс не растёт, и функция уходит в бесконечный цикл,
    бесконечно наращивая список результата. Воркер встаёт намертво на ОДНОЙ
    ссылке из ленты — без исключения, без записи в журнал, без метрики,
    удерживая аренду задачи до её протухания, и так на каждом следующем
    проходе. Вход не экзотический: кириллическая «Ѐ» (U+0400) кодируется
    ровно как ``%D0%80``.

    Второе значение — повторная нормализация первого: идемпотентность этого
    адреса проверяется здесь, а не в общем списке ниже, где вызов не защищён
    ограничением по времени."""
    try:
        passes = _normalize_twice_under_watchdog("https://example.com/%D0%80x")
    except subprocess.TimeoutExpired:
        pytest.fail("normalize_url('https://example.com/%D0%80x') зациклилась на байте 0x80")
    assert passes == ["https://example.com/Ѐx", "https://example.com/Ѐx"]


def test_hex_digits_of_a_percent_escape_are_upper_cased():
    """RFC 3986, §6.2.2.1: в канонической форме шестнадцатеричные цифры
    процентной триады — заглавные. ``/a%2fb`` и ``/a%2Fb`` — один и тот же
    адрес, и разный регистр цифр не имеет права дать два ключа дедупликации.

    Сейчас регистр выправляется дважды (в ``_decode_unreserved`` и в
    ``_encode_path``), поэтому снятие любого одного из двух ``upper()``
    незаметно — этот тест сторожит результат, а не конкретную из двух строк."""
    lower = normalize_url("https://example.com/a%2fb")
    upper = normalize_url("https://example.com/a%2Fb")
    assert lower is not None and upper is not None
    assert lower.value == upper.value == "https://example.com/a%2Fb"

    # То же для триад, которые остались закодированными как невалидный UTF-8.
    invalid = normalize_url("https://example.com/%ff%fe")
    assert invalid is not None
    assert invalid.value == "https://example.com/%FF%FE"


def test_non_printable_decoded_run_stays_percent_encoded():
    """Раскрываются только ПЕЧАТНЫЕ не-ASCII символы. Неразрывный пробел,
    нулевой ширины пробел, bidi-управляющие — валидный UTF-8, но в раскрытом
    виде они превращают ключ дедупликации (и всё, что его показывает: журнал
    решений, метрики, отчёт об инциденте) в строку, которую глазом не
    прочитать и не сравнить. Ограничение известное и намеренно грубое: один
    непечатный символ оставляет закодированным ВЕСЬ прогон, а не только себя
    (``%D0%B0%C2%A0%D0%B1`` — буква, NBSP, буква)."""
    normalized = normalize_url("https://example.com/%D0%B0%C2%A0%D0%B1")
    assert normalized is not None
    assert normalized.value == "https://example.com/%D0%B0%C2%A0%D0%B1"


def test_space_in_path_collapses_with_its_percent_form():
    """Аудит этапа 0, находка 4.7: нормализация умела раскодировать `%XX`, но
    никогда не кодировала, — `/a b` и `/a%20b` давали два ключа дедупликации
    на одну страницу. Каноническим выбран процентный вид: пробел в пути
    адресом не является (RFC 3986), а буквенная форма уже занята
    unreserved-набором и не-ASCII."""
    literal = normalize_url("https://example.com/a b")
    percent = normalize_url("https://example.com/a%20b")
    assert literal is not None and percent is not None
    assert literal.value == percent.value == "https://example.com/a%20b"


def test_characters_allowed_in_a_path_are_not_encoded():
    """Кодируется только то, что в пути стоять не имеет права. Sub-delims,
    `:` и `@` — законные символы пути (RFC 3986, pchar), и их кодирование
    породило бы ровно ту же пару ключей на одну страницу, только с другой
    стороны."""
    normalized = normalize_url("https://example.com/a,b;c=d:e@f!g$h&i'j(k)l*m+n")
    assert normalized is not None
    assert normalized.value == "https://example.com/a,b;c=d:e@f!g$h&i'j(k)l*m+n"


def test_lone_percent_sign_is_encoded_and_valid_escapes_are_left_alone():
    """`%` кодируется, только когда он не начинает валидную триаду: иначе
    повторная нормализация превращала бы `%20` в `%2520` и ключ дедупликации
    расходился бы с самим собой на каждом проходе."""
    lone = normalize_url("https://example.com/скидка 100%")
    assert lone is not None
    assert lone.value == "https://example.com/скидка%20100%25"

    double = normalize_url("https://example.com/a%2520b")
    assert double is not None
    assert double.value == "https://example.com/a%2520b"


def test_trailing_dot_of_a_fully_qualified_host_is_stripped():
    """Аудит этапа 0, находка 4.7, вторая половина: `example.com.` — тот же
    хост, что и `example.com` (завершающая точка FQDN), но давал и второй ключ
    дедупликации, и ВТОРЫЕ ворота частоты на тот же сайт: `host` — ключ
    таблицы `host_gate`, и вежливость делилась надвое."""
    dotted = normalize_url("https://example.com./x")
    plain = normalize_url("https://example.com/x")
    assert dotted is not None and plain is not None
    assert dotted.host == plain.host == "example.com"
    assert dotted.value == plain.value == "https://example.com/x"

    # Точка не должна мешать снятию "www." — иначе получился бы третий ключ.
    with_www = normalize_url("https://www.example.com./x")
    assert with_www is not None
    assert with_www.host == "example.com"


def test_host_made_of_dots_only_is_rejected():
    """Снятие завершающей точки не имеет права превратить мусор в валидный
    хост — ровно как и снятие `www.` (см. тест выше про `https://www./a`)."""
    assert normalize_url("https://./a") is None
    assert normalize_url("https://.../a") is None


def test_repeated_slashes_collapse_before_dot_segments_are_resolved():
    """``posixpath.normpath`` сохраняет ведущий ``//`` (особенность POSIX) —
    схлопываем повторяющиеся слэши до нормализации точечных сегментов."""
    a = normalize_url("https://example.com//a")
    b = normalize_url("https://example.com/a")
    assert a is not None
    assert b is not None
    assert a.value == b.value == "https://example.com/a"


# Каждый абсолютный адрес, для которого где-либо в этом модуле ожидается
# успешная нормализация (normalize_url возвращает не None). Заведомо
# отклоняемые адреса (mailto:, javascript:, относительные, пустая строка)
# сюда не входят — для них идемпотентность нормализации не определена тем
# же образом (обе стороны сравнения потребовали бы .value от None).
ALL_NORMALIZABLE_URLS_IN_THIS_MODULE = [
    *SEVEN_VARIANTS,
    "https://example.com/Blog/Post",
    "https://example.com/blog/post",
    "https://example.com/a?b=2&a=1&utm_medium=x&fbclid=y",
    "https://example.com/a/./b/../c",
    "https://example.com:443/a",
    "http://example.com:80/a",
    "https://example.com",
    "https://research.example.com/blog/index.html",
    "https://research.example.com/posts/one",
    "https://research.example.com/blog/two",
    "https://пример.рф/статья",
    "https://example.com/a%2Db",
    "https://example.com/a-b",
    "https://example.com/a%2Eb",
    "https://example.com/a.b",
    "https://example.com/a%5Fb",
    "https://example.com/a_b",
    "https://example.com/a%7Eb",
    "https://example.com/a~b",
    "https://example.com/a%41b",
    "https://example.com/aAb",
    "https://example.com/a%30b",
    "https://example.com/a0b",
    "https://example.com/a?utm_source=",
    "https://example.com/search?q=",
    "https://example.com/search",
    "https://example.com/a?UTM_Source=x",
    "https://example.com/a?FBCLID=y",
    # "https://example.com/%D0%80x" сюда НЕ входит намеренно: его
    # идемпотентность проверяется под сторожевым потоком в
    # test_percent_run_starting_with_the_0x80_byte_terminates_and_decodes,
    # потому что здесь зацикливание подвесило бы весь прогон без вывода.
    "https://example.com/a%2fb",
    "https://example.com/a%2Fb",
    "https://example.com/%ff%fe",
    "https://example.com/%D0%B0%C2%A0%D0%B1",
    "http://example.com:443/a",
    "https://example.com:80/a",
    "https://[::1]:8080/a",
    "https://[2001:db8::1]/a",
    "https://example.com/a?a=2&a=1",
    "https://www.com/a",
    "https://www.example.com/a",
    "https://www.co.uk/a",
    "https://www.www.example.com/a",
    "https://www.www.www.example.com/a",
    "https://example.ru/статья",
    "https://example.ru/%D1%81%D1%82%D0%B0%D1%82%D1%8C%D1%8F",
    "https://example.com/a%2F%D1%81b",
    "https://example.com/%FF%FE",
    "https://example.com//a",
    "https://example.com/a b",
    "https://example.com/a%20b",
    "https://example.com/a,b;c=d:e@f!g$h&i'j(k)l*m+n",
    "https://example.com/скидка 100%",
    "https://example.com/a%2520b",
    "https://example.com./x",
    "https://www.example.com./x",
]


@pytest.mark.parametrize("url", ALL_NORMALIZABLE_URLS_IN_THIS_MODULE)
def test_normalize_url_is_idempotent(url):
    """value — ключ дедупликации: повторная нормализация уже нормализованного
    значения обязана давать то же самое значение, иначе одна и та же страница
    получит два разных ключа (ревью, находки 1 и 2)."""
    first = normalize_url(url)
    assert first is not None
    second = normalize_url(first.value)
    assert second is not None
    assert second.value == first.value
