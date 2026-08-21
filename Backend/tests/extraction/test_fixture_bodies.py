"""Сторож честности фикстур: тела сцен — это тела КОРПУСА, а не правленый HTML.

Сцены каскада даты стоят на настоящих телах прогона-4, и весь их вес держится
на одном допущении: тело в `tests/fixtures/extraction/` — побайтово то же, что
лежит в томе `orion4_blobs` по адресу `<sha[0:2]>/<sha[2:4]>/<sha>.gz`.
Допущение это молчаливое и потому опасное: подправить разметку в фикстуре,
чтобы сцена позеленела, — правка на одну строку, и ни одна другая проверка её
не заметит. Здесь она замечается."""

from __future__ import annotations

import hashlib

import pytest

from extraction import corpus


@pytest.mark.parametrize("slug", corpus.slugs())
def test_the_fixture_body_still_hashes_to_the_sha256_recorded_in_the_corpus(slug: str) -> None:
    """sha256 РАСПАКОВАННОГО тела совпадает с `content_sha256` публикации.

    Это и есть адрес тела в томе прогона-4, и он же — ключ, которым фикстура
    находится в базе `orion_acceptance_4` (запрос выписан в `тела.json`).
    Расхождение означает одно из двух: фикстуру правили руками либо взяли не из
    того тома — оба случая делают числа сцен утверждениями о вымысле."""
    digest = hashlib.sha256(corpus.body(slug)).hexdigest()

    assert digest == corpus.sha256(slug)
