"""Типизированные исходы конвейера (§3 плана построения агрегатора).

Каждый переход между узлами возвращает исход, а не «получилось / не получилось».
Группа исхода существенна: реакция на группы разная — вторая не требует ничего,
третья требует наблюдения за источником, четвёртая требует вызова человека.
"""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType


class OutcomeGroup(StrEnum):
    TAKEN = "taken"
    NOT_MATERIAL = "not_material"
    FETCH_FAILED = "fetch_failed"
    EXTRACT_FAILED = "extract_failed"


class Outcome(StrEnum):
    # Группа 1 — материал взят
    ACCEPTED = "accepted"
    DISPUTED_TO_ANALYST = "disputed_to_analyst"
    # Группа 2 — материал оказался не тем
    NOT_AN_ARTICLE = "not_an_article"
    DUPLICATE_BY_URL = "duplicate_by_url"
    DUPLICATE_BY_CONTENT = "duplicate_by_content"
    REPRINT = "reprint"
    TRANSLATION = "translation"
    TOO_OLD = "too_old"
    FUTURE_DATE = "future_date"
    OFF_TOPIC = "off_topic"
    # Группа 3 — взять не удалось (изменился внешний мир)
    SOURCE_UNREACHABLE = "source_unreachable"
    PAGE_NOT_FOUND = "page_not_found"
    REDIRECT_OFFSITE = "redirect_offsite"
    BOT_PROTECTION = "bot_protection"
    PAYWALL = "paywall"
    ROBOTS_DISALLOWED = "robots_disallowed"
    RATE_LIMITED = "rate_limited"
    TIMEOUT = "timeout"
    RESPONSE_TOO_LARGE = "response_too_large"
    # Группа 4 — извлечь не удалось (сломались мы)
    TEXT_NOT_EXTRACTED = "text_not_extracted"
    DATE_NOT_PARSED = "date_not_parsed"
    SOURCE_RULES_FAILED = "source_rules_failed"
    LANGUAGE_UNSUPPORTED = "language_unsupported"
    # Обобщённый исход — единственный, и он измеряется отдельно (решение Р6)
    UNKNOWN_FAILURE = "unknown_failure"


_GROUPS: dict[Outcome, OutcomeGroup] = {
    Outcome.ACCEPTED: OutcomeGroup.TAKEN,
    Outcome.DISPUTED_TO_ANALYST: OutcomeGroup.TAKEN,
    Outcome.NOT_AN_ARTICLE: OutcomeGroup.NOT_MATERIAL,
    Outcome.DUPLICATE_BY_URL: OutcomeGroup.NOT_MATERIAL,
    Outcome.DUPLICATE_BY_CONTENT: OutcomeGroup.NOT_MATERIAL,
    Outcome.REPRINT: OutcomeGroup.NOT_MATERIAL,
    Outcome.TRANSLATION: OutcomeGroup.NOT_MATERIAL,
    Outcome.TOO_OLD: OutcomeGroup.NOT_MATERIAL,
    Outcome.FUTURE_DATE: OutcomeGroup.NOT_MATERIAL,
    Outcome.OFF_TOPIC: OutcomeGroup.NOT_MATERIAL,
    Outcome.SOURCE_UNREACHABLE: OutcomeGroup.FETCH_FAILED,
    Outcome.PAGE_NOT_FOUND: OutcomeGroup.FETCH_FAILED,
    Outcome.REDIRECT_OFFSITE: OutcomeGroup.FETCH_FAILED,
    Outcome.BOT_PROTECTION: OutcomeGroup.FETCH_FAILED,
    Outcome.PAYWALL: OutcomeGroup.FETCH_FAILED,
    Outcome.ROBOTS_DISALLOWED: OutcomeGroup.FETCH_FAILED,
    Outcome.RATE_LIMITED: OutcomeGroup.FETCH_FAILED,
    Outcome.TIMEOUT: OutcomeGroup.FETCH_FAILED,
    # Тело ответа больше settings.max_response_bytes — внешний мир оказался
    # больше, чем мы согласны принять, а не то, что мы сами сломались при
    # разборе уже полученного содержимого (см. Task 9, ревью Finding 1).
    Outcome.RESPONSE_TOO_LARGE: OutcomeGroup.FETCH_FAILED,
    Outcome.TEXT_NOT_EXTRACTED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.DATE_NOT_PARSED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.SOURCE_RULES_FAILED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.LANGUAGE_UNSUPPORTED: OutcomeGroup.EXTRACT_FAILED,
    Outcome.UNKNOWN_FAILURE: OutcomeGroup.EXTRACT_FAILED,
}

OUTCOME_GROUP: Mapping[Outcome, OutcomeGroup] = MappingProxyType(_GROUPS)
GENERIC_OUTCOMES = frozenset({Outcome.UNKNOWN_FAILURE})


def group_of(outcome: Outcome) -> OutcomeGroup:
    return OUTCOME_GROUP[outcome]
