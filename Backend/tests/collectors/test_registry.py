"""Выбор реализации — по типу источника ТАБЛИЦЕЙ, без условий по коду в
конвейере (Р11). У предшественника восемь источников имели зашитые в код
условия."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import orion_aggregator.collectors
from orion_aggregator.collectors.protocol import CollectionResult
from orion_aggregator.collectors.registry import COLLECTORS, collector_for
from orion_aggregator.config import get_settings
from orion_aggregator.domain.source_state import SourceType

_SETTINGS = get_settings()


def test_every_implemented_source_type_has_a_collector() -> None:
    assert set(COLLECTORS) == {SourceType.FEED, SourceType.API, SourceType.SITEMAP}


def test_a_source_type_without_a_collector_returns_none_and_does_not_raise() -> None:
    """LISTING и TELEGRAM реализаций не имеют. KeyError уронил бы задачу в
    UNKNOWN_FAILURE — то есть потратил бы бюджет метрики обобщённых исходов на
    состояние, которое мы прекрасно называем."""
    assert collector_for(SourceType.LISTING, _SETTINGS) is None
    assert collector_for(SourceType.TELEGRAM, _SETTINGS) is None


def test_every_collector_is_built_the_same_way() -> None:
    """Все три сборщика строятся ОДИНАКОВО — от настроек и больше ни от чего.

    Не стиль: у сборщика карты сайта настройки несут потолок распаковки, и
    таблица, знающая, кому из сборщиков они нужны, а кому нет, перестала бы
    быть таблицей и стала бы условием по типу источника. Проверяется вызовом
    конструктора у КАЖДОГО, а не подписью одного."""
    for factory in COLLECTORS.values():
        assert factory(_SETTINGS) is not None


@pytest.mark.parametrize("source_type", sorted(COLLECTORS))
def test_all_collectors_satisfy_the_common_contract(
    source_type: SourceType,
    minimal_body_for: Callable[[SourceType], bytes],
    minimal_rules_for: Callable[[SourceType], dict[str, Any]],
) -> None:
    """Контракт проверяется ВЫЗОВОМ, а не `isinstance(collector, Collector)`.

    Прогон на 3.13 показал две вещи, каждая из которых губит такую проверку по
    отдельности: `isinstance` с обычным `Protocol` — это `TypeError`
    («Instance and class checks can only be used with @runtime_checkable
    protocols»), то есть тест не запускается вовсе; а с `@runtime_checkable`
    он сверяет только НАЛИЧИЕ имени `collect`, но не его сигнатуру — класс с
    `def collect(self, a)` проходит. Оба варианта дают уверенность, которой
    нет: параметризация ниже требует, чтобы КАЖДАЯ реализация приняла три
    позиционных аргумента и вернула `CollectionResult` с полями нужных типов.

    Правила берутся из `minimal_rules_for`, а НЕ пустым словарём: контракт
    проверяется на рабочих правилах. Пустой словарь для `ApiCollector` — это
    «правил для типа нет вовсе», то есть законный `CollectionFailed`, и
    параметр `[API]` падал бы исключением, не дойдя ни до одного утверждения:
    тест выглядел бы проверкой контракта, а был бы проверкой отказа — причём
    красной. Поведение на негодных правилах — предмет отдельных тестов в
    `test_api.py`."""
    result = COLLECTORS[source_type](_SETTINGS).collect(
        minimal_body_for(source_type), "https://a.example/", minimal_rules_for(source_type)
    )
    assert isinstance(result, CollectionResult)
    assert isinstance(result.entries, list)
    assert isinstance(result.skipped, dict)
    # `all(...)` здесь законно проходит и на пустом словаре: пустой `skipped`
    # — штатное состояние («пропусков не было»), и требовать непустоты значило
    # бы требовать, чтобы минимальное тело обязательно что-то теряло. Работу
    # делает утверждение о типе выше; это — про значения, если они есть.
    assert all(isinstance(value, int) for value in result.skipped.values())


def test_the_feed_collector_is_the_old_one_behind_the_new_contract(feed_bytes: bytes) -> None:
    """`collect_feed` приводится к контракту; `rules` он игнорирует (Р11)."""
    result = COLLECTORS[SourceType.FEED](_SETTINGS).collect(
        feed_bytes, "https://a.example/feed/", {}
    )
    assert isinstance(result, CollectionResult)
    assert [e.url_normalized for e in result.entries] == [
        "https://a.example/blog/campaign-one",
        "https://a.example/blog/campaign-two",
        "https://a.example/blog/campaign-three",
    ]


def test_the_feed_collector_ignores_the_rules(feed_bytes: bytes) -> None:
    feed = COLLECTORS[SourceType.FEED](_SETTINGS)
    with_rules = feed.collect(feed_bytes, "https://a.example/feed/", {"api": {"items": "x"}})
    without = feed.collect(feed_bytes, "https://a.example/feed/", {})
    assert with_rules == without


def test_no_source_name_appears_in_collector_code() -> None:
    """Сторож против возвращения зашитых условий: разбор даты одного источника у
    предшественника опирался на обфусцированное имя css-класса.

    Каталог берётся от `__file__` пакета, а не относительным путём от текущего
    каталога, и список файлов проверяется на непустоту: `for` по пустому
    результату `glob` не выполняет ни одного утверждения, и тест, запущенный из
    другого каталога, зеленел бы вообще ни на что не посмотрев."""
    package_dir = Path(orion_aggregator.collectors.__file__).parent
    modules = sorted(package_dir.glob("*.py"))
    assert [m.name for m in modules] != []
    for path in modules:
        text = path.read_text(encoding="utf-8").lower()
        assert "unit42" not in text and "kaspersky" not in text and "securelist" not in text
