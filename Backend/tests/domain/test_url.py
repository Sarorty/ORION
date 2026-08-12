# tests/domain/test_url.py
import pytest

from orion_aggregator.domain.url import normalize_url, resolve_link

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


def test_percent_encoding_of_unreserved_characters_is_decoded():
    a = normalize_url("https://example.com/a%2Db")
    b = normalize_url("https://example.com/a-b")
    assert a is not None and b is not None
    assert a.value == b.value


def test_empty_valued_tracking_param_is_dropped():
    normalized = normalize_url("https://example.com/a?utm_source=")
    assert normalized is not None
    assert normalized.value == "https://example.com/a"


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
    "https://example.com/a?utm_source=",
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
