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
