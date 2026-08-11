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
