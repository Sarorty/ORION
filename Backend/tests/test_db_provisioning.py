"""Тесты чистых функций из `db_provisioning.py`: построение и разбор имени
эфемерной тестовой базы, шаблон, порог «старше шести часов».

Сетевые функции того же модуля (`create_database`, `drop_database`,
`collect_garbage`) здесь не тестируются: фикстуру, которая сама создаёт
окружение для тестов, обычным тестом внутри этого же pytest не проверить.
Их поведение доказано прогоном — см. отчёт
`.superpowers/sdd/2026-08-12-этап-1-машинные-источники-и-загрузчик/
infra-test-db-report.md`.
"""

from datetime import UTC, datetime, timedelta

from db_provisioning import (
    DATABASE_PREFIX,
    DEFAULT_MAX_AGE,
    build_database_url,
    generate_database_name,
    is_stale,
    maintenance_url,
    matches_test_database_pattern,
    parse_created_at,
)

_FIXED_MOMENT = datetime(2026, 8, 12, 17, 30, 0, tzinfo=UTC)


def test_generate_database_name_encodes_the_given_timestamp():
    name = generate_database_name(_FIXED_MOMENT)
    assert name.startswith(f"{DATABASE_PREFIX}20260812t173000_")


def test_generate_database_name_matches_its_own_pattern():
    name = generate_database_name(_FIXED_MOMENT)
    assert matches_test_database_pattern(name) is True


def test_generate_database_name_treats_naive_datetime_as_utc():
    naive = _FIXED_MOMENT.replace(tzinfo=None)
    expected_prefix = f"{DATABASE_PREFIX}20260812t173000_"
    assert generate_database_name(naive).startswith(expected_prefix)


def test_generate_database_name_is_unique_across_calls():
    first = generate_database_name(_FIXED_MOMENT)
    second = generate_database_name(_FIXED_MOMENT)
    assert first != second, "случайный хвост обязан различать имена в ту же секунду"


def test_matches_test_database_pattern_rejects_names_outside_the_shape():
    assert matches_test_database_pattern("orion_test") is False
    assert matches_test_database_pattern("orion_test_") is False
    assert matches_test_database_pattern("orion_test_20260812t173000") is False  # без хвоста
    assert matches_test_database_pattern("orion_prod_20260812t173000_ab12cd34") is False
    assert matches_test_database_pattern("something_else_entirely") is False


def test_parse_created_at_reads_back_the_encoded_timestamp():
    name = generate_database_name(_FIXED_MOMENT)
    assert parse_created_at(name) == _FIXED_MOMENT


def test_parse_created_at_returns_none_for_a_name_outside_the_pattern():
    assert parse_created_at("not_our_database") is None


def test_is_stale_boundary_exactly_max_age_is_not_stale():
    """Ровно `DEFAULT_MAX_AGE` — граница: «старше шести часов» значит строго
    больше, а не «шесть часов и более»."""
    name = generate_database_name(_FIXED_MOMENT)
    now = _FIXED_MOMENT + DEFAULT_MAX_AGE
    assert is_stale(name, now=now) is False


def test_is_stale_one_second_past_the_boundary_is_stale():
    name = generate_database_name(_FIXED_MOMENT)
    now = _FIXED_MOMENT + DEFAULT_MAX_AGE + timedelta(seconds=1)
    assert is_stale(name, now=now) is True


def test_is_stale_a_fresh_database_is_not_stale():
    name = generate_database_name(_FIXED_MOMENT)
    now = _FIXED_MOMENT + timedelta(minutes=1)
    assert is_stale(name, now=now) is False


def test_is_stale_a_name_outside_the_pattern_is_never_stale():
    """Имя, не подходящее под шаблон, — не наша база; удалять его как мусор
    подбор не должен, независимо от `now`."""
    assert is_stale("some_unrelated_database", now=_FIXED_MOMENT + timedelta(days=365)) is False


def test_build_database_url_replaces_only_the_database_name():
    url = build_database_url("postgresql+asyncpg://orion:orion@localhost:55433/orion_test", "x")
    assert url == "postgresql+asyncpg://orion:orion@localhost:55433/x"


def test_maintenance_url_points_at_postgres_with_the_bare_scheme():
    url = maintenance_url("postgresql+asyncpg://orion:orion@localhost:55433/orion_test")
    assert url == "postgresql://orion:orion@localhost:55433/postgres"
