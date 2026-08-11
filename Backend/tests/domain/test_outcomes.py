from orion_aggregator.domain.outcomes import (
    GENERIC_OUTCOMES,
    OUTCOME_GROUP,
    Outcome,
    OutcomeGroup,
    group_of,
)


def test_every_outcome_has_a_group():
    missing = [o for o in Outcome if o not in OUTCOME_GROUP]
    assert missing == []


def test_groups_match_the_plan():
    assert group_of(Outcome.ACCEPTED) is OutcomeGroup.TAKEN
    assert group_of(Outcome.DISPUTED_TO_ANALYST) is OutcomeGroup.TAKEN
    assert group_of(Outcome.NOT_AN_ARTICLE) is OutcomeGroup.NOT_MATERIAL
    assert group_of(Outcome.ROBOTS_DISALLOWED) is OutcomeGroup.FETCH_FAILED
    assert group_of(Outcome.DATE_NOT_PARSED) is OutcomeGroup.EXTRACT_FAILED


def test_external_world_and_our_breakage_are_distinct_groups():
    """Группы 3 и 4 разделены: реакция на них разная (§3 плана)."""
    assert group_of(Outcome.BOT_PROTECTION) is not group_of(Outcome.TEXT_NOT_EXTRACTED)


def test_only_one_generic_outcome_exists():
    """Обобщённый исход ровно один, и он опознаваем — на этом стоит метрика Р6."""
    assert GENERIC_OUTCOMES == frozenset({Outcome.UNKNOWN_FAILURE})
