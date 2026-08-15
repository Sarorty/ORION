"""Пути к массиву, адресу, заголовку и дате задаются ДАННЫМИ в parse_rules, а не
ветвлением по имени источника (Р11)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from orion_aggregator.collectors.api import ApiCollector
from orion_aggregator.collectors.protocol import CollectionFailed, SkipReason
from orion_aggregator.config import get_settings
from orion_aggregator.domain.outcomes import Outcome

_BASE = "https://a.example/v1/articles"

_SETTINGS = get_settings()
"""Настройки программному интерфейсу не нужны, но конструктор у всех сборщиков
один — см. `collectors.registry`."""
_RULES = {
    "api": {
        "items": "data.articles",
        "url": "links.self",
        "title": "attributes.title",
        "published_at": "attributes.published",
    }
}


def test_the_path_to_the_array_comes_from_the_rules(api_bytes: bytes) -> None:
    result = ApiCollector(_SETTINGS).collect(api_bytes, _BASE, _RULES)
    assert [e.title for e in result.entries] == ["Первая", "Вторая"]


def test_the_same_body_with_other_rules_yields_other_fields(api_bytes: bytes) -> None:
    """Проверяет ровно то, ради чего правила вынесены в данные: поведение меняется
    без выкладки кода."""
    rules = {"api": {"items": "data.articles", "url": "links.self", "title": "attributes.slug"}}
    result = ApiCollector(_SETTINGS).collect(api_bytes, _BASE, rules)
    assert [e.title for e in result.entries] == ["pervaya", "vtoraya"]


def test_paths_may_step_through_list_indices() -> None:
    body = json.dumps({"items": [{"links": [{"href": "https://a.example/x"}]}]}).encode()
    rules = {"api": {"items": "items", "url": "links.0.href"}}
    entry = ApiCollector(_SETTINGS).collect(body, _BASE, rules).entries[0]
    assert entry.url_normalized == "https://a.example/x"


def test_the_first_path_that_resolves_wins() -> None:
    """Список путей покрывает вариативность одного API без строки кода на источник."""
    body = json.dumps({"items": [{"url": "https://a.example/x"}]}).encode()
    rules = {"api": {"items": "items", "url": ["links.self", "url"]}}
    entry = ApiCollector(_SETTINGS).collect(body, _BASE, rules).entries[0]
    assert entry.url_normalized == "https://a.example/x"


def test_an_array_at_the_root_needs_no_items_path() -> None:
    body = json.dumps([{"url": "https://a.example/x"}]).encode()
    assert len(ApiCollector(_SETTINGS).collect(body, _BASE, {"api": {"url": "url"}}).entries) == 1


def test_missing_rules_are_a_named_refusal_not_an_empty_list(api_bytes: bytes) -> None:
    """У предшественника сломанное правило выглядело как «сегодня новостей нет» —
    отсюда полнота сбора 21,4%.

    Отказ назван по ТИПУ, а не по ключу: искать в причине `items` было бы
    неверно, потому что `items` необязателен (его отсутствие значит «массив в
    корне»), и такое утверждение закрепляло бы несуществующее правило."""
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(api_bytes, _BASE, {})
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED
    assert "api" in excinfo.value.reason


def test_rules_without_a_url_path_are_a_named_refusal(api_bytes: bytes) -> None:
    """Обязательный ключ ровно один. Без пути к адресу сборщик не может отдать
    ни одной записи — это поломка правил, а не пустой день источника, и стоит
    она ровно того же исхода."""
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(api_bytes, _BASE, {"api": {"items": "data.articles"}})
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED
    assert "url" in excinfo.value.reason


def test_a_path_that_leads_nowhere_is_a_named_refusal(api_bytes: bytes) -> None:
    with pytest.raises(CollectionFailed):
        ApiCollector(_SETTINGS).collect(
            api_bytes, _BASE, {"api": {"items": "data.nothing", "url": "url"}}
        )


def test_a_record_without_the_url_is_skipped_under_its_own_reason() -> None:
    body = json.dumps({"items": [{"title": "без ссылки"}, {"url": "https://a.example/x"}]}).encode()
    result = ApiCollector(_SETTINGS).collect(body, _BASE, {"api": {"items": "items", "url": "url"}})
    assert len(result.entries) == 1
    assert result.skipped == {SkipReason.NO_LINK: 1}


def test_a_record_whose_url_does_not_normalize_is_counted_apart_from_one_without_a_url() -> None:
    """Две разные поломки: «источник не отдал ссылку» и «ссылка есть, но это не
    адрес». Одним числом они неразличимы, а чинятся по-разному — первая правкой
    правил в реестре, вторая разговором с источником."""
    body = json.dumps({"items": [{"url": "mailto:a@b.c"}, {"title": "нет ссылки"}]}).encode()
    result = ApiCollector(_SETTINGS).collect(body, _BASE, {"api": {"items": "items", "url": "url"}})
    assert result.skipped == {SkipReason.LINK_NOT_NORMALIZED: 1, SkipReason.NO_LINK: 1}


def test_an_empty_array_is_not_a_failure() -> None:
    """Пустой список и список, из которого ничего не извлеклось, — разные вещи."""
    body = json.dumps({"items": []}).encode()
    result = ApiCollector(_SETTINGS).collect(body, _BASE, {"api": {"items": "items", "url": "url"}})
    assert (result.entries, result.skipped) == ([], {})


def test_a_missing_optional_field_is_none_not_a_failure() -> None:
    body = json.dumps({"items": [{"url": "https://a.example/x"}]}).encode()
    rules = {"api": {"items": "items", "url": "url", "title": "t"}}
    entry = ApiCollector(_SETTINGS).collect(body, _BASE, rules).entries[0]
    assert (entry.title, entry.published_at) == (None, None)


def test_a_record_without_a_date_is_counted_apart_from_one_we_could_not_read() -> None:
    """Отсутствующая дата — НОРМА для программного интерфейса: пятнадцать таких
    источников в реестре, и путь «пропуск по дате» на них несущий, а не
    краевой. Обе половины рядом: у первой записи даты нет вовсе, у второй она
    есть и не читается — под одним ключом эти два состояния и слились у
    предшественника в 3 165 одинаковых отказов."""
    body = json.dumps(
        {
            "items": [
                {"url": "https://a.example/x"},
                {"url": "https://a.example/y", "ts": "вчера"},
            ]
        }
    ).encode()
    rules = {"api": {"items": "items", "url": "url", "published_at": "ts"}}
    result = ApiCollector(_SETTINGS).collect(body, _BASE, rules)
    assert len(result.entries) == 2  # запись по дате НЕ отбрасывается
    assert result.skipped == {SkipReason.NO_DATE: 1, SkipReason.DATE_NOT_PARSED: 1}


def test_the_date_format_is_declared_in_the_rules() -> None:
    body = json.dumps({"items": [{"url": "https://a.example/x", "ts": 1785312000}]}).encode()
    rules = {
        "api": {
            "items": "items",
            "url": "url",
            "published_at": "ts",
            "published_at_format": "epoch_s",
        }
    }
    published_at = ApiCollector(_SETTINGS).collect(body, _BASE, rules).entries[0].published_at
    assert published_at is not None and published_at.tzinfo is not None


def test_a_naive_timestamp_without_a_declared_zone_is_not_guessed() -> None:
    """Global Constraints: наивная метка не приводится молча."""
    body = json.dumps({"items": [{"url": "https://a.example/x", "ts": "2026-08-01T12:00:00"}]})
    rules = {"api": {"items": "items", "url": "url", "published_at": "ts"}}
    entry = ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules).entries[0]
    assert entry.published_at is None
    assert entry.payload["published_at_raw"] == "2026-08-01T12:00:00"


def test_a_declared_zone_makes_the_naive_timestamp_usable() -> None:
    body = json.dumps({"items": [{"url": "https://a.example/x", "ts": "2026-08-01T12:00:00"}]})
    rules = {
        "api": {
            "items": "items",
            "url": "url",
            "published_at": "ts",
            "published_at_timezone": "UTC",
        }
    }
    entry = ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules).entries[0]
    assert entry.published_at == datetime(2026, 8, 1, 12, tzinfo=UTC)


def test_an_unknown_declared_zone_is_a_named_refusal_not_a_silent_none() -> None:
    """Опечатка в имени зоны — поломка ПРАВИЛ, а не свойство записи: молча
    отдав `None` на каждой записи, сборщик превратил бы её в «источник дат не
    публикует» и отправил бы куратора чинить не то."""
    body = json.dumps({"items": [{"url": "https://a.example/x", "ts": "2026-08-01T12:00:00"}]})
    rules = {
        "api": {
            "items": "items",
            "url": "url",
            "published_at": "ts",
            "published_at_timezone": "Nowhere/Nowhere",
        }
    }
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules)
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_a_body_that_is_not_json_is_a_named_refusal() -> None:
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(b"<html>oops</html>", _BASE, _RULES)
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_a_deeply_nested_body_is_a_named_refusal_not_a_recursion_error() -> None:
    """Разборщик JSON идёт по вложенности РЕКУРСИЕЙ, и на глубоком теле бросает
    `RecursionError` — потомка `RuntimeError`, а не `ValueError`, то есть мимо
    перехвата он уходил из `collect` не названным отказом, а падением стадии.

    Сорок килобайт тела — на два порядка меньше боевого `max_response_bytes`,
    поэтому потолок загрузчика такое тело не останавливает: единственное, что
    отделяет названный отказ от падения, — состав перехвата.

    Проверяется ИМЕННО отсутствие `RecursionError` наружу, а не только исход:
    `pytest.raises(CollectionFailed)` пропустил бы мимо себя падение по
    рекурсии, если бы оно случилось внутри и было бы переупаковано где-то ещё.
    """
    depth = 20_000
    body = (b"[" * depth) + (b"]" * depth)
    assert len(body) == 40_000, "тело перестало быть тем, о чём говорит сцена"
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(body, _BASE, _RULES)
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED
    assert not isinstance(excinfo.value, RecursionError)


def test_a_usable_string_on_the_second_path_beats_an_object_on_the_first() -> None:
    """РАДИ ЭТОГО СПИСОК ПУТЕЙ И ЗАВЕДЁН — вариативность одного API без строки
    кода на источник, — и до починки он её не давал.

    `_first_resolved` возвращал первое НЕПУСТОЕ значение любого типа, поэтому
    объект `{"href": …}` на первом пути обгонял годную строку на втором.
    Стоило это не «поле пустое», а потерю записи ЦЕЛИКОМ: непригодный адрес
    даёт `no_link`, и запись не берётся.

    Форма правил здесь буквально та, что стоит в докстринге модуля
    (`"url": ["links.self", "url"]`), а тело — тот случай, ради которого
    запасной путь и пишут: у источника `links.self` объект.
    """
    body = json.dumps(
        {
            "items": [
                {
                    "links": {"self": {"href": "https://a.example/x"}},
                    "url": "https://a.example/x",
                    "titles": {"main": {"value": "Объект"}, "plain": "Строка"},
                }
            ]
        }
    ).encode()
    rules = {
        "api": {
            "items": "items",
            "url": ["links.self", "url"],
            "title": ["titles.main", "titles.plain"],
        }
    }
    result = ApiCollector(_SETTINGS).collect(body, _BASE, rules)
    assert result.skipped == {}, "запись потеряна целиком: непригодный тип победил годную строку"
    assert [(e.url_normalized, e.title) for e in result.entries] == [
        ("https://a.example/x", "Строка")
    ]


def test_a_usable_date_on_the_second_path_beats_an_object_on_the_first() -> None:
    """Та же вариативность у даты: объект по первому пути не имеет права
    закрывать собой годное значение по второму. Число здесь пригодно наравне со
    строкой — `epoch_s` это именно число."""
    body = json.dumps(
        {"items": [{"url": "https://a.example/x", "published": {"value": "…"}, "ts": 1785312000}]}
    ).encode()
    rules = {
        "api": {
            "items": "items",
            "url": "url",
            "published_at": ["published", "ts"],
            "published_at_format": "epoch_s",
        }
    }
    result = ApiCollector(_SETTINGS).collect(body, _BASE, rules)
    assert result.skipped == {}
    assert result.entries[0].published_at == datetime(2026, 7, 29, 8, 0, tzinfo=UTC)


def test_an_unreadable_date_by_the_only_path_stays_our_own_failure() -> None:
    """ВТОРАЯ ПОЛОВИНА ОТБОРА ПО ТИПУ, без которой починка стала бы регрессом.

    Отбор меняет ПОРЯДОК предпочтения, а не глушит непригодное значение: когда
    пригодного нет ни по одному пути, вызывающий обязан получить то, что
    источник прислал, — иначе `date_not_parsed` («значение есть, прочитать не
    смогли мы») превратился бы в `no_date` («источник дат не даёт»), то есть
    наше непонимание было бы приписано источнику. Разница не косметическая:
    первый исход журналируется, второй — нет.
    """
    body = json.dumps({"items": [{"url": "https://a.example/x", "published": {"value": "…"}}]})
    rules = {"api": {"items": "items", "url": "url", "published_at": "published"}}
    result = ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules)
    assert result.skipped == {SkipReason.DATE_NOT_PARSED: 1}
    assert result.entries[0].payload["published_at_raw"] == "{'value': '…'}"


def test_an_unknown_declared_date_format_is_a_named_refusal_not_a_silent_none() -> None:
    """Опечатка в имени формата — поломка ПРАВИЛ, ровно как опечатка в имени
    зоны у соседней сцены, и проверяется тем же утверждением.

    Без проверки неизвестное имя уходило в `strptime` литеральным форматом и
    давало `None` на КАЖДОЙ записи, то есть `date_not_parsed` на всём
    источнике: в данных это выглядит как «мы перестали понимать даты этого
    источника», хотя причина — одна буква в реестре.
    """
    body = json.dumps({"items": [{"url": "https://a.example/x", "ts": "2026-08-01T12:00:00Z"}]})
    rules = {
        "api": {
            "items": "items",
            "url": "url",
            "published_at": "ts",
            "published_at_format": "iso-8601",
        }
    }
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules)
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED


def test_a_custom_strptime_format_is_accepted_and_a_bad_directive_is_not() -> None:
    """ГРАНИЦА ПРОВЕРКИ ФОРМАТА, ОБЕ СТОРОНЫ СРАЗУ.

    Проверка не имеет права свестись к «четыре наших имени и больше ничего»:
    формат `strptime` — законное значение правил, и куратор вправе его
    написать. Не имеет права она и пропускать всё подряд: `'%q'` — не
    директива, и такой формат не прочитает ни одной даты.

    Обе половины стоят вместе ещё и потому, что различение опирается на ТЕКСТ
    сообщения CPython (`_format_refusal`): смена формулировки в новой версии
    роняет одну из них, и зависимость перестаёт быть молчаливой.
    """
    body = json.dumps({"items": [{"url": "https://a.example/x", "ts": "01.08.2026 12:00"}]})
    rules = {
        "api": {
            "items": "items",
            "url": "url",
            "published_at": "ts",
            "published_at_format": "%d.%m.%Y %H:%M",
            "published_at_timezone": "UTC",
        }
    }
    entry = ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules).entries[0]
    assert entry.published_at == datetime(2026, 8, 1, 12, tzinfo=UTC)

    rules["api"]["published_at_format"] = "%q"
    with pytest.raises(CollectionFailed) as excinfo:
        ApiCollector(_SETTINGS).collect(body.encode(), _BASE, rules)
    assert excinfo.value.outcome is Outcome.SOURCE_RULES_FAILED
