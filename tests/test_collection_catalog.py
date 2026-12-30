"""수집 화면의 하루 호출 수, 지연 판정, 표."""

import re
from datetime import UTC, datetime, timedelta

import pytest
from alembic.config import Config
from kortravelcommon.outbound_rate import rate_state_ddl
from kortravelcommon.schedule_settings import ScheduleSetting, check_change
from kortravelcommon.sync_freshness import ScheduledDataset, SyncFreshness
from sqlalchemy import create_engine, inspect, text

from alembic import command
from kortravelweather.collection_catalog import (
    DEFAULT_CRONS,
    collection_catalog,
    daily_budgets,
    since_applied,
    with_applied_crons,
)
from kortravelweather.repository import Base, WeatherRepository
from kortravelweather.settings import WeatherSettings, get_settings

NAME = "three_hourly_open_meteo_current_weather"
NOW = datetime(2026, 12, 23, 12, tzinfo=UTC)


def _setting(*, applied: str | None) -> ScheduleSetting:
    return ScheduleSetting(
        schedule=NAME, cron="47 0,12 * * *", base_cron=DEFAULT_CRONS[NAME], revision=2,
        applied_cron=applied, applied_revision=2 if applied else None,
        applied_at=NOW if applied else None, updated_at=NOW, updated_by="weather-admin",
        reason="시험",
    )


def _codes(cron: str, *, caps: dict[str, int], now: str = DEFAULT_CRONS[NAME]) -> list[str]:
    catalog = collection_catalog(_settings(caps))
    return [blocker.code for blocker in check_change(
        next(spec for spec in catalog.specs if spec.schedule == NAME), cron,
        default_cron=DEFAULT_CRONS[NAME], current={**DEFAULT_CRONS, NAME: now},
        specs=catalog.specs, budgets=daily_budgets(catalog),
    )]


def _settings(caps: dict[str, int]) -> WeatherSettings:
    return WeatherSettings(_env_file=None, KOR_TRAVEL_WEATHER_PROVIDER_LOCATION_CAPS=caps)


def test_a_provider_never_spends_more_calls_than_by_default():
    caps = {"open_meteo": 100}
    slower = "47 0,6,12,18 * * *"
    assert daily_budgets(collection_catalog(_settings(caps))) == {"open_meteo": 1600}
    # 시각을 옮기거나 간격을 늘리는 것은 되고, 더 자주 받는 것은 안 된다.
    assert _codes("50 1,4,7,10,13,16,19,22 * * *", caps=caps) == []
    assert _codes(slower, caps=caps) == []
    assert _codes("47 */2 * * *", caps=caps) != []
    # 위치 상한을 몰라도 간격을 늘렸다가 기본값으로 되돌릴 수 있다.
    for known in (caps, {}):
        assert _codes(slower, caps=known) == []
        assert _codes(DEFAULT_CRONS[NAME], caps=known, now=slower) == []


def test_lateness_follows_the_cron_that_is_really_loaded():
    entry = ScheduledDataset.from_cron("open_meteo", "open_meteo_current", DEFAULT_CRONS[NAME])
    other = ScheduledDataset.from_cron("weatherapi", "weatherapi_current", "7 */3 * * *")
    waiting = with_applied_crons([entry, other], {NAME: _setting(applied=None)})
    assert waiting == (entry, other)
    changed = with_applied_crons([entry, other], {NAME: _setting(applied="47 0,12 * * *")})
    assert changed == (
        ScheduledDataset.from_cron("open_meteo", "open_meteo_current", "47 0,12 * * *"), other,
    )


def test_success_before_the_change_counts_from_the_change():
    def row(dataset: str, at: datetime | None) -> SyncFreshness:
        return SyncFreshness(
            provider="open_meteo", dataset=dataset, last_alive_at=at, last_skipped_at=None,
            skip_reason=None, run_after_skip_at=None, first_run_at=None,
        )

    old, new = NOW - timedelta(hours=11), NOW + timedelta(hours=1)
    settings = {NAME: _setting(applied="47 0,12 * * *")}
    found = since_applied(
        [row("open_meteo_current", old), row("open_meteo_forecast", old)], settings
    )
    assert [item.last_alive_at for item in found] == [NOW, old]
    for at in (new, None):
        assert since_applied([row("open_meteo_current", at)], settings)[0].last_alive_at == at


def test_0067_makes_the_tables_the_code_declares_and_can_go_back(
    monkeypatch, weather_test_database_url
):
    names = ("dagster_schedule_settings", "collection_run_load", "collection_run_load_watch")

    def shape(engine):
        found = inspect(engine)
        return {
            name: (
                [(c["name"], str(c["type"]), c["nullable"]) for c in found.get_columns(name)],
                found.get_pk_constraint(name)["constrained_columns"],
                sorted((c["name"], c["sqltext"]) for c in found.get_check_constraints(name)),
                sorted((i["name"], tuple(i["column_names"])) for i in found.get_indexes(name)),
            )
            for name in names
        }

    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", weather_test_database_url)
    get_settings.cache_clear()
    engine = create_engine(weather_test_database_url)
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0067_collection_console")
        migrated = shape(engine)
        command.downgrade(config, "0066_provider_keys")
        assert not set(names) & set(inspect(engine).get_table_names())
        with engine.begin() as connection:
            Base.metadata.create_all(
                connection, tables=[Base.metadata.tables[name] for name in names]
            )
        assert shape(engine) == migrated
        # 개발 경로가 먼저 만든 표가 있어도 migration이 통과한다.
        command.upgrade(config, "head")
        with engine.connect() as connection:
            assert connection.scalar(text("SELECT count(*) FROM collection_run_load")) == 0
    finally:
        engine.dispose()
        get_settings.cache_clear()


def test_0068_makes_the_shared_rate_table_and_can_go_back(monkeypatch, weather_test_database_url):
    name = "weather_outbound_rate"

    def shape(engine):
        found = inspect(engine)
        return (
            [(c["name"], str(c["type"]), c["nullable"], c["default"])
             for c in found.get_columns(name)],
            found.get_pk_constraint(name)["constrained_columns"],
        )

    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", weather_test_database_url)
    get_settings.cache_clear()
    engine = create_engine(weather_test_database_url)
    config = Config("alembic.ini")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        command.upgrade(config, "0068_outbound_rate")
        migrated = shape(engine)
        for make in (
            lambda connection: connection.execute(text(rate_state_ddl(name))),
            lambda connection: Base.metadata.tables[name].create(connection),
        ):
            command.downgrade(config, "0067_collection_console")
            assert name not in inspect(engine).get_table_names()
            with engine.begin() as connection:
                make(connection)
            assert shape(engine) == migrated
            command.upgrade(config, "head")
    finally:
        engine.dispose()
        get_settings.cache_clear()


def test_0069_keeps_the_revision_beside_the_approval(monkeypatch, weather_test_database_url):
    table = "weather_export_approved_locations"
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", weather_test_database_url)
    get_settings.cache_clear()
    engine = create_engine(weather_test_database_url)
    config = Config("alembic.ini")

    def column():
        return next((
            (str(c["type"]), c["type"].timezone, c["nullable"])
            for c in inspect(engine).get_columns(table) if c["name"] == "data_revision_at"
        ), None)

    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        command.upgrade(config, "0068_outbound_rate")
        assert column() is None
        with engine.begin() as connection:
            connection.exec_driver_sql("SET LOCAL session_replication_role = replica")
            connection.exec_driver_sql("""
                INSERT INTO weather_export_generations (
                  generation_id, attempt_id, owner_id, seal_digest, namespace, data_revision_at,
                  source_collected_at, content_digest, point_count, created_at
                ) VALUES ('g', 'a', 'o', 's', 'n', '2026-12-26T00:00Z', now(), 'c', 1, now())
            """)
            connection.exec_driver_sql(f"""
                INSERT INTO {table} (
                  provider, dataset_key, location_id, namespace, generation_id, source_scope,
                  latitude, longitude, source_collected_at, published_at
                ) SELECT 'p', 'd', v, 'n', g, 's', 37, 127, now(), now()
                FROM (VALUES ('kept', 'g'), ('pruned', 'x')) AS v(v, g)
            """)
        command.upgrade(config, "head")
        assert column() == ("TIMESTAMP", True, True)
        with engine.connect() as connection:
            assert dict(connection.execute(text(
                f"SELECT location_id, data_revision_at = '2026-12-26T00:00Z' FROM {table}"
            )).all()) == {"kept": True, "pruned": None}
        command.downgrade(config, "0068_outbound_rate")
        assert column() is None
        command.upgrade(config, "head")
    finally:
        engine.dispose()
        get_settings.cache_clear()


def test_scheduled_datasets_have_distinct_korean_names():
    from kortravelweather.providers.catalog import dataset_label
    from kortravelweather.sync_catalog import SCHEDULED_DATASETS

    names = {
        (entry.provider, entry.dataset): dataset_label(entry.provider, entry.dataset)
        for entry in SCHEDULED_DATASETS
    }
    assert len(set(names.values())) == len(names)
    assert all(re.search("[가-힣]", name) for name in names.values()), names
    assert names["python-krforest-api", "krforest_mountain_weather"] == "산악기상관측"
    assert names["openweathermap", "openweathermap_forecast"] == "OpenWeatherMap 예보"


@pytest.mark.parametrize(("name", "table", "column", "before"), [
    ("ix_weather_current_values_alert_other", "weather_current_values", "location_id",
     "0069_inventory_revision"),
    ("ix_weather_sync_runs_dataset_started", "weather_sync_runs", "provider",
     "0070_other_alert_index"),
])
def test_read_index_migrations_build_the_model_index(
    monkeypatch, weather_test_database_url, name, table, column, before,
):
    """0070·0071의 색인이 ORM과 같고, 끊긴 빌드가 남긴 INVALID 색인도 다시 짓는다."""
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", weather_test_database_url)
    get_settings.cache_clear()
    engine = create_engine(weather_test_database_url)
    config = Config("alembic.ini")

    def shape():
        with engine.connect() as connection:
            return connection.execute(text(
                "SELECT pg_get_indexdef(indexrelid), indisvalid FROM pg_index"
                " WHERE indexrelid = to_regclass(:name)"
            ), {"name": name}).one_or_none()

    def reset():
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")

    try:
        reset()
        repository = WeatherRepository(weather_test_database_url)
        repository.create_schema()
        repository.engine.dispose()
        model = shape()
        assert model is not None and model.indisvalid
        reset()
        command.upgrade(config, "head")
        assert shape() == model
        # 실제로 이전 버전까지 내리고 ORM과 같은 색인만 미리 지어 둔다.
        # 버전 번호만 되돌리면 뒤따르는 키 표 등도 중복 생성하게 된다.
        command.downgrade(config, before)
        assert shape() is None
        with engine.begin() as connection:
            index = next(i for i in Base.metadata.tables[table].indexes if i.name == name)
            index.create(connection)
            built = connection.scalar(text("SELECT to_regclass(:name)::oid"), {"name": name})
            assert built is not None
        command.upgrade(config, "head")
        with engine.connect() as connection:
            assert connection.scalar(
                text("SELECT to_regclass(:name)::oid"), {"name": name},
            ) == built
        command.downgrade(config, before)
        assert shape() is None
        with engine.begin() as connection:
            connection.exec_driver_sql(
                f"CREATE INDEX {name} ON {table} ({column})"
            )
            connection.execute(text(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(:name)"
            ), {"name": name})
        command.upgrade(config, "head")
        assert shape() == model
    finally:
        engine.dispose()
        get_settings.cache_clear()
