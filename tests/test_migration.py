from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import pytest
from alembic.config import Config
from sqlalchemy import inspect, text

from alembic import command
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import get_settings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)

_KEY_TABLES = {
    "weather_public_api_keys", "weather_public_api_keys_counters", "weather_public_api_keys_usage",
}


def test_alembic_postgresql_schema_has_shared_safety_contract(monkeypatch) -> None:
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        engine = WeatherRepository(database_url).engine
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        # Leave historical facts in place while upgrading the final
        # projection migration so its DISTINCT ON backfill is exercised.
        command.upgrade(config, "0006_marker_lookup_index")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO weather_locations "
                    "(location_id, name, latitude, longitude, created_at, updated_at) "
                    "VALUES ('projection-backfill', 'Projection', 37, 127, "
                    "'2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00')"
                )
            )
            for suffix, known_at in (
                ("old", "2026-01-01 00:00:00+00"),
                ("new", "2026-01-01 01:00:00+00"),
            ):
                connection.execute(
                    text(
                        "INSERT INTO weather_source_records "
                        "(source_record_key, provider, dataset_key, source_entity_type, "
                        "source_entity_id, raw_payload_hash, payload, fetched_at, imported_at) "
                        "VALUES (:source_key, 'p', 'd', 'weather_response', "
                        "'projection-backfill', :hash, '{}', :known_at, :known_at)"
                    ),
                    {
                        "source_key": f"projection-source-{suffix}",
                        "hash": f"projection-hash-{suffix}",
                        "known_at": known_at,
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO weather_values "
                        "(value_id, location_id, provider, dataset_key, weather_domain, "
                        "forecast_style, metric_key, target_at, known_at, "
                        "normalization_version, payload, collected_at, source_record_key, "
                        "value_number) VALUES (:value_id, 'projection-backfill', 'p', 'd', "
                        "'weather', 'short', 'TMP', '2026-01-01 02:00:00+00', :known_at, "
                        "'test', '{}', :known_at, :source_key, :value_number)"
                    ),
                    {
                        "value_id": f"projection-value-{suffix}",
                        "known_at": known_at,
                        "source_key": f"projection-source-{suffix}",
                        "value_number": 1 if suffix == "old" else 2,
                    },
                )
        command.upgrade(config, "0058_export_attempt_failed_at")
        repository = WeatherRepository(database_url)
        try:
            repository.create_schema()  # ktwctl init-db와 개발 API startup이 쓰는 경로.
            assert not inspect(engine).has_schema("ops_console")
            assert _KEY_TABLES.isdisjoint(inspect(engine).get_table_names())
        finally:
            repository.engine.dispose()
        command.upgrade(config, "head")
        assert inspect(engine).has_table("ops_event", schema="ops_console")
        assert _KEY_TABLES.issubset(inspect(engine).get_table_names())
        with engine.connect() as connection:
            assert not connection.scalar(text("""
                SELECT EXISTS (
                    SELECT FROM pg_class c, LATERAL aclexplode(c.relacl) acl
                    WHERE c.relnamespace = 'public'::regnamespace
                      AND c.relname = ANY(:tables) AND acl.grantee = 0
                )
            """), {"tables": sorted(_KEY_TABLES)})
        # 재실행 시 이미 기록된 head는 no-op이다. CONCURRENTLY DDL과
        # revision 기록 사이 중단의 수동 정산은 migration 가이드를 따른다.
        command.upgrade(config, "head")

        inspector = inspect(engine)
        assert {"weather_export_attempts", "weather_export_chunks"}.issubset(
            inspector.get_table_names()
        )
        assert not inspector.get_foreign_keys("weather_export_attempts")
        assert "published_at" in {
            column["name"] for column in inspector.get_columns("weather_export_attempts")
        }
        attempt_columns = {
            column["name"] for column in inspector.get_columns("weather_export_attempts")
        }
        # 0057: 미결 생성 열이 두 partial 색인의 predicate이고, 예상 chunk 카운터 열은 없다.
        assert "pending" in attempt_columns and "plan_reference_count" not in attempt_columns
        receipt_index = next(
            item for item in inspector.get_indexes("weather_export_chunks")
            if item["name"] == "ix_weather_export_chunks_artifact_digest"
        )
        assert receipt_index["column_names"] == ["artifact_digest"]
        assert not receipt_index["unique"]
        assert inspector.get_foreign_keys("weather_export_chunks")[0]["referred_table"] == (
            "weather_export_attempts"
        )
        assert "ck_weather_locations_latitude" in {
            item["name"] for item in inspector.get_check_constraints("weather_locations")
        }
        assert "uq_weather_sync_runs_active" in {
            item["name"] for item in inspector.get_indexes("weather_sync_runs")
        }
        run_indexes = {item["name"] for item in inspector.get_indexes("weather_sync_runs")}
        assert "ix_weather_sync_runs_heartbeat" not in run_indexes  # 0048이 지웠다.
        assert "ix_weather_sync_runs_success_recent" in run_indexes
        attempt_indexes = {
            item["name"]: item for item in inspector.get_indexes("weather_export_attempts")
        }
        # 0056: fresh 후보 색인은 run 안 attempt_id 순서까지 준다(옛 run_id 색인은 지웠다).
        # 0057: 두 미결 색인의 predicate는 ``pending`` 하나다(옛 pending·fresh_keys는 지웠다).
        assert not {
            "ix_weather_export_attempts_fresh",
            "ix_weather_export_attempts_fresh_keys",
            "ix_weather_export_attempts_pending",
        } & set(attempt_indexes)
        assert attempt_indexes["ix_weather_export_attempts_pending_runs"]["column_names"] == [
            "run_id", "attempt_id",
        ]
        assert attempt_indexes["ix_weather_export_attempts_pending_ids"]["column_names"] == [
            "attempt_id",
        ]
        assert {
            attempt_indexes[name]["dialect_options"]["postgresql_where"]
            for name in ("ix_weather_export_attempts_pending_runs",
                         "ix_weather_export_attempts_pending_ids")
        } == {"pending"}
        catalog_index = next(
            item
            for item in inspector.get_indexes("weather_locations")
            if item["name"] == "ix_weather_locations_enabled_name_id"
        )
        assert catalog_index["column_names"] == ["name", "location_id"]
        assert set(catalog_index["dialect_options"]["postgresql_include"]) == {
            "latitude",
            "longitude",
            "nx",
            "ny",
            "region_code",
            "enabled",
        }
        assert "enabled IS TRUE" in catalog_index["dialect_options"]["postgresql_where"]
        # 0051이 제공처 전용 포인터 색인 셋을 지웠다(소유자 결정 2026-12-04).
        assert not {
            "ix_weather_current_values_provider_marker",
            "ix_weather_current_values_marker_provider_current",
            "ix_weather_current_values_marker_provider_forecast",
        } & {item["name"] for item in inspector.get_indexes("weather_current_values")}
        assert inspector.get_pk_constraint("weather_region_locations")["constrained_columns"] == [
            "level", "region_key",
        ]
        region_foreign_key = inspector.get_foreign_keys("weather_region_locations")
        assert len(region_foreign_key) == 1
        assert region_foreign_key[0]["constrained_columns"] == ["location_id"]
        assert region_foreign_key[0]["referred_table"] == "weather_locations"
        assert region_foreign_key[0]["options"]["ondelete"] == "CASCADE"
        assert {
            item["name"] for item in inspector.get_check_constraints("weather_region_locations")
        } == {
            "ck_weather_region_level", "ck_weather_region_members",
        }
        state_primary_key = inspector.get_pk_constraint("weather_region_projection_states")
        assert state_primary_key["constrained_columns"] == ["projection_key"]
        assert {
            item["name"] for item in inspector.get_check_constraints(
                "weather_region_projection_states"
            )
        } == {
            "ck_weather_region_projection_count",
        }
        with engine.connect() as connection:
            version = connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one()
            from alembic.script import ScriptDirectory

            assert version == ScriptDirectory.from_config(config).get_current_head()
            assert connection.execute(text(
                "SELECT count(*) FROM weather_region_locations"
            )).scalar_one() == 0
            assert connection.execute(text(
                "SELECT count(*) FROM weather_region_projection_states"
            )).scalar_one() == 0
            epochs = connection.execute(text(
                "SELECT target_name,epoch FROM weather_page_liveness_epochs"
            )).all()
            assert {name for name, _ in epochs} == {
                "weather_export_scope_plans", "weather_export_generations", "weather_export_heads",
            }
            assert all(type(value) is int and value >= 0 for _, value in epochs)
            snapshot_order = next(column for column in inspector.get_columns(
                "weather_export_snapshots"
            ) if column["name"] == "issue_order")
            assert snapshot_order["identity"] and not snapshot_order["nullable"]
            approved_indexes = inspector.get_indexes("weather_export_approved_locations")
            assert any(item["column_names"] == ["generation_id"] for item in approved_indexes)
            assert any(item["column_names"] == ["namespace"] for item in approved_indexes)
            primary = inspector.get_pk_constraint("weather_export_approved_locations")
            assert primary["constrained_columns"] == [
                "provider", "dataset_key", "location_id", "source_part",
            ]
            assert "weather_export_external_cohorts" in inspector.get_table_names()
            assert "weather_export_source_status" in inspector.get_table_names()
            assert "weather_export_publication_clock" in inspector.get_table_names()
            assert any(
                column["name"] == "location_ids" and column["nullable"]
                for column in inspector.get_columns("weather_export_generation_chunks")
            )
            # 0054: 단기예보 행 정리 색인은 보존 검사용 좁은 색인으로 바뀌었다(ADR-110).
            short_index = next(
                item
                for item in inspect(engine).get_indexes("weather_values")
                if item["name"] == "ix_weather_values_short_forecast_valid"
            )
            assert short_index["column_names"] == ["valid_at"]
            predicate = short_index["dialect_options"]["postgresql_where"]
            for column, value in (
                ("provider", "python-kma-api"),
                ("dataset_key", "kma_short_forecast"),
                ("weather_domain", "kma_short_forecast"),
                ("forecast_style", "short"),
            ):
                assert column in predicate and f"'{value}'" in predicate
            assert "valid_at IS NOT NULL" in predicate
            assert predicate.count(" AND ") == 4 and " OR " not in predicate
            assert connection.execute(
                text(
                    "SELECT indisvalid,indisready FROM pg_index WHERE "
                    "indexrelid='ix_weather_values_short_forecast_valid'::regclass"
                )
            ).one() == (True, True)
            trimmed = {item["name"] for item in inspect(engine).get_indexes("weather_values")}
            assert "ix_weather_values_short_forecast_retention" not in trimmed
            assert "ix_weather_values_location_time" not in trimmed
            # 0055: 일별 요약 기본키가 summary를 싣는다(reader index-only scan).
            assert "INCLUDE (summary)" in connection.scalar(text(
                "SELECT indexdef FROM pg_indexes WHERE indexname = 'weather_daily_summaries_pkey'"
            ))
            # 0056: artifact payload는 lz4로 압축한다(create_schema 경로와 같다).
            assert connection.scalar(text(
                "SELECT attcompression FROM pg_attribute WHERE attrelid = "
                "'weather_export_artifacts'::regclass AND attname = 'payload'"
            )) == "l"
            assert "orchestrator_run_id" in {
                column["name"] for column in inspect(engine).get_columns("weather_sync_runs")
            }
            weather_value_indexes = {
                item["name"] for item in inspect(engine).get_indexes("weather_values")
            }
            assert "ix_weather_values_marker_lookup" in weather_value_indexes
            # The marker observed pass filters ``forecast_style``; without this
            # index it scans past every newer forecast revision per location.
            assert "ix_weather_values_marker_observed" in weather_value_indexes
            # The marker alert pass had no index at all and fell back to a
            # sequential scan of the whole append-only table.
            assert "ix_weather_values_alert_lookup" in weather_value_indexes
            # The nearby bundle reads warnings from the projection on their own
            # budget; without this index that read walks the whole slice.
            projection_indexes = {
                item["name"] for item in inspect(engine).get_indexes("weather_current_values")
            }
            assert "ix_weather_current_values_alert_lookup" in projection_indexes
            # Without this the bundle read ranks a location's whole slice.
            assert "ix_weather_current_values_location_current" in projection_indexes
            projection_columns = {
                item["name"] for item in inspect(engine).get_columns("weather_current_values")
            }
            # The bundle sort keys must live on the pointer table, or the
            # per-location limit cannot be applied before the fact join.
            assert {"known_at", "source_record_key"} <= projection_columns
            assert "weather_current_values" in inspect(engine).get_table_names()
            projection_index_names = {
                item["name"] for item in inspect(engine).get_indexes("weather_current_values")
            }
            assert "ix_weather_current_values_location_target" in projection_index_names
            # 0050: fact 중복은 hash 기본키가 막는다(ADR-108). identity unique는 없다.
            assert "uq_weather_values_identity" not in {
                item["name"] for item in inspect(engine).get_unique_constraints("weather_values")
            }
            assert inspect(engine).get_pk_constraint("weather_values")["constrained_columns"] == [
                "value_id", "known_at",
            ]
            # 0049가 운영에서 읽히지 않은 (위치, 형식, 대상) 색인을 지웠다.
            assert "ix_weather_current_values_location_style_target" not in (
                projection_index_names
            )
            # 0066: 저장한 키는 공용 모양의 표에 있다. 옛 표는 되돌리기용으로 남는다.
            assert {"weather_provider_keys", "weather_provider_credentials"} <= set(
                inspect(engine).get_table_names()
            )
            assert "weather_admin_session_revocations" in inspect(engine).get_table_names()
            assert "weather_admin_login_rate_limits" in inspect(engine).get_table_names()
            # 0063: 설정 화면의 로그인 기록·감사 기록과 provider 키 변경자.
            assert {"weather_admin_auth_events", "weather_admin_audit_events"} <= set(
                inspect(engine).get_table_names()
            )
            assert "updated_by" in {
                column["name"]
                for column in inspect(engine).get_columns("weather_provider_credentials")
            }
            assert {
                item["name"]
                for item in inspect(engine).get_check_constraints("weather_admin_auth_events")
            } == {"ck_weather_admin_auth_events_type", "ck_weather_admin_auth_events_outcome"}
            current_value = connection.execute(
                text(
                    "SELECT value_id FROM weather_current_values "
                    "WHERE location_id = 'projection-backfill'"
                )
            ).scalar_one()
            assert current_value == "projection-value-new"
            # 0012 backfills the denormalised sort keys.  Removing NOT NULL took
            # away the only runtime assertion that the backfill ran at all, so
            # check the values here: disabling the loop entirely used to leave
            # the whole suite green.
            keys = connection.execute(
                text(
                    "SELECT cv.known_at = wv.known_at "
                    "   AND cv.source_record_key = wv.source_record_key "
                    "FROM weather_current_values cv "
                    "JOIN weather_values wv ON wv.value_id = cv.value_id "
                    "WHERE cv.location_id = 'projection-backfill'"
                )
            ).scalar_one()
            assert keys is True, (
                "the projection's sort keys do not match the fact it points at; "
                "the backfill did not run or did not finish"
            )
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO weather_sync_runs "
                    "(run_id, provider, dataset_key, status, started_at) "
                    "VALUES ('run-1', 'p', 'd', 'running', '2026-01-01 00:00:00+00')"
                )
            )
            with pytest.raises(Exception, match="unique"), connection.begin_nested():
                connection.execute(
                    text(
                        "INSERT INTO weather_sync_runs "
                        "(run_id, provider, dataset_key, status, started_at) "
                        "VALUES ('run-2', 'p', 'd', 'running', '2026-01-01 00:00:00+00')"
                    )
                )
            connection.execute(
                text(
                    "INSERT INTO weather_locations "
                    "(location_id, name, latitude, longitude, nx, ny, created_at, updated_at) "
                    "VALUES ('immutability', 'Immutable', 37, 127, 60, 127, "
                    "'2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00')"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO weather_source_records "
                    "(source_record_key, provider, dataset_key, source_entity_type, "
                    "source_entity_id, raw_payload_hash, payload, fetched_at, imported_at) "
                    "VALUES ('immutable-source', 'p', 'd', 'weather_response', 'immutability', "
                    "'hash', '{}', '2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00')"
                )
            )
            connection.execute(
                text(
                    "INSERT INTO weather_values "
                    "(value_id, location_id, provider, dataset_key, weather_domain, "
                    "forecast_style, metric_key, target_at, known_at, "
                    "normalization_version, payload, "
                    "collected_at, source_record_key, value_number) VALUES "
                    "('immutable-value', 'immutability', 'p', 'd', 'd', 'short', 'TMP', "
                    "'2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00', 'test', '{}', "
                    "'2026-01-01 00:00:00+00', 'immutable-source', 1)"
                )
            )
        with pytest.raises(Exception, match="immutable"), engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE weather_source_records SET payload='{}' "
                    "WHERE source_record_key='immutable-source'"
                )
            )
        with pytest.raises(Exception, match="immutable"), engine.begin() as connection:
            connection.execute(text("DELETE FROM weather_values WHERE value_id='immutable-value'"))
    finally:
        get_settings.cache_clear()


_MARKER_INDEXES = (
    "ix_weather_values_marker_lookup",
    "ix_weather_values_marker_observed",
    "ix_weather_values_alert_lookup",
)
_PROJECTION_INDEXES = (
    "ix_weather_current_values_marker_current",
    "ix_weather_current_values_marker_forecast",
    "ix_weather_current_values_alert_lookup",
    "ix_weather_current_values_alert_other",
    "ix_weather_current_values_location_current",
)
#: The purge's "still cited?" lookup. Unlike the marker/projection indexes
#: above, these are plain (no expression, no predicate) -- the assertion this
#: shares a loop with only checks that both schema paths agree, not ordering.
_PURGE_LOOKUP_INDEXES = (
    "ix_weather_values_source_record_key",
    "ix_weather_sync_run_sources_source_record_key",
    # 포인터 정리의 ``known_at_value`` 색인은 0052가 지웠다(TID 범위 batch, ADR-109).
    "ix_weather_current_values_location_target",
)


def _index_definitions(connection, table: str = "weather_values") -> dict[str, str]:
    rows = connection.execute(
        text("SELECT indexname, indexdef FROM pg_indexes WHERE tablename = :table"),
        {"table": table},
    ).all()
    return {name: definition for name, definition in rows}


def test_create_all_and_alembic_build_identical_marker_indexes(monkeypatch) -> None:
    """Both schema paths must produce byte-identical marker index definitions.

    ``create_all`` and ``alembic upgrade`` each claim these index names, and
    ``CREATE INDEX CONCURRENTLY IF NOT EXISTS`` silently accepts whatever is
    already there. A definition that merely shares the name is therefore
    permanent: an ascending index cannot serve the marker ORDER BY, so the
    query degrades to a per-location top-N sort and nothing reports it.
    Comparing names alone -- as this suite used to -- cannot catch that.
    """
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        repository = WeatherRepository(database_url)
        engine = repository.engine

        # 1) schema built by the ORM metadata
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        repository.create_schema()
        assert _KEY_TABLES.issubset(inspect(engine).get_table_names())
        with engine.connect() as connection:
            from_create_all = _index_definitions(connection)
            from_create_all.update(_index_definitions(connection, "weather_current_values"))
            from_create_all.update(_index_definitions(connection, "weather_sync_run_sources"))

        # 2) schema built by the migration chain
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        command.upgrade(Config("alembic.ini"), "head")
        with engine.connect() as connection:
            from_alembic = _index_definitions(connection)
            from_alembic.update(_index_definitions(connection, "weather_current_values"))
            from_alembic.update(_index_definitions(connection, "weather_sync_run_sources"))

        for name in _MARKER_INDEXES + _PROJECTION_INDEXES:
            assert name in from_create_all, f"{name} missing from create_all schema"
            assert name in from_alembic, f"{name} missing from alembic schema"
            assert from_create_all[name] == from_alembic[name], (
                f"{name} differs between schema paths:\n"
                f"  create_all: {from_create_all[name]}\n"
                f"  alembic   : {from_alembic[name]}"
            )
            # The marker queries read revisions descending; an ascending index
            # cannot serve that ordering.  포인터 표의 예보 마커는 가까운 대상 시각부터 읽는다
            # (ASC). 포인터 색인에는 revision 열이 없다(0052, ADR-109).
            if name != "ix_weather_current_values_marker_forecast":
                assert "DESC" in from_alembic[name]

        for name in _PURGE_LOOKUP_INDEXES:
            assert name in from_create_all, f"{name} missing from create_all schema"
            assert name in from_alembic, f"{name} missing from alembic schema"
            assert from_create_all[name] == from_alembic[name], (
                f"{name} differs between schema paths:\n"
                f"  create_all: {from_create_all[name]}\n"
                f"  alembic   : {from_alembic[name]}"
            )
    finally:
        get_settings.cache_clear()


def test_migration_leaves_a_pre_built_index_alone(monkeypatch) -> None:
    """An index built ahead of the deploy must survive the migration untouched.

    ``deploy/n150.md`` tells the operator to create these concurrently outside
    the deploy window, because building them while ``migrate`` holds the API
    down costs tens of minutes on a 28 GB table. That only saves anything if
    ``IF NOT EXISTS`` really does leave the pre-built index in place -- the oid
    must not change.
    """
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        engine = WeatherRepository(database_url).engine
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0008_admin_login_rate_limits")

        # Exactly the statements deploy/n150.md tells the operator to run.
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE INDEX ix_weather_values_marker_observed ON weather_values "
                "(location_id, metric_key, known_at DESC NULLS LAST, "
                "source_record_key DESC NULLS LAST, value_id DESC) "
                "WHERE metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY') "
                "AND forecast_style IN ('observed', 'nowcast')"
            )
            connection.exec_driver_sql(
                "CREATE INDEX ix_weather_values_alert_lookup ON weather_values "
                "(location_id, target_at DESC) "
                "WHERE weather_domain = 'weather_alert' OR metric_key = 'ALERT'"
            )
            # ``exec_driver_sql`` hands the string to psycopg, which reads
            # ``%`` as a placeholder; go through ``text()`` for the ILIKE
            # patterns.
            connection.execute(
                text(
                    "CREATE INDEX ix_weather_current_values_alert_lookup "
                    "ON weather_current_values (location_id, target_at DESC) "
                    "WHERE metric_key = 'ALERT' OR weather_domain ILIKE '%alert%' "
                    "OR weather_domain ILIKE '%warning%' "
                    "OR dataset_key ILIKE '%alert%' "
                    "OR dataset_key ILIKE '%warning%'"
                )
            )

        # 0013's index needs 0012's columns, so it can only be pre-built after
        # that revision -- which is what the runbook says. Proving the ordering
        # works here is the point: the previous version of this test listed the
        # index but never created it, so the survival check skipped it.
        command.upgrade(config, "0012_current_value_sort_keys")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "CREATE INDEX ix_weather_current_values_location_current "
                    "ON weather_current_values "
                    "(location_id, "
                    " (CASE WHEN forecast_style IN ('observed', 'nowcast') "
                    "  THEN 0 ELSE 1 END), "
                    " target_at DESC, known_at DESC NULLS LAST, "
                    " source_record_key DESC NULLS LAST, value_id DESC)"
                )
            )

        names = _MARKER_INDEXES + tuple(
            name for name in _PROJECTION_INDEXES if name not in {
                # 0070은 배포 때 짓는다. 이미 있는 색인을 남기는지는 그 migration의 시험이 본다.
                "ix_weather_current_values_alert_other",
                "ix_weather_current_values_marker_current",
                "ix_weather_current_values_marker_forecast",
                "ix_weather_current_values_marker_provider_current",
                "ix_weather_current_values_marker_provider_forecast",
            }
        )

        def oids(connection) -> dict[str, int]:
            rows = connection.execute(
                text("SELECT relname, oid FROM pg_class WHERE relname = ANY(:names)"),
                {"names": list(names)},
            ).all()
            return {name: oid for name, oid in rows}

        with engine.connect() as connection:
            before = oids(connection)

        # 0052는 포인터 표를 다시 짓는다(HOT 모양, ADR-109) — 그 전 revision까지만 미리 지은
        # 색인이 살아남는지 본다. 0052 뒤의 모양은 아래에서 확인한다.
        command.upgrade(config, "0051_provider_pointer_index_drop")

        with engine.connect() as connection:
            after = oids(connection)
            definitions = _index_definitions(connection)
            definitions.update(_index_definitions(connection, "weather_current_values"))

        # 0015 rebuilds ``weather_values`` to partition it, so every index on
        # that table is necessarily recreated and pre-building one saves
        # nothing.  Only the projection's indexes survive a deploy, and those
        # are the ones the runbook still tells operators to build ahead.
        rebuilt_by_partitioning = set(_MARKER_INDEXES)
        expected_prebuilt = set(names) - rebuilt_by_partitioning
        for name in sorted(rebuilt_by_partitioning & set(before)):
            assert before[name] != after.get(name), (
                f"{name} kept its oid across 0015; if the fact table is no "
                "longer rebuilt, the runbook should go back to pre-building it"
            )
        assert expected_prebuilt <= set(before), (
            f"{sorted(expected_prebuilt - set(before))} were never pre-created, so "
            "this test would prove nothing about them"
        )
        for name in sorted(expected_prebuilt):
            assert before[name] == after[name], f"{name} was rebuilt by the migration"
        # And the migration must still have produced every index it owns.
        for name in names:
            assert name in definitions
        command.upgrade(config, "head")
        with engine.connect() as connection:
            rebuilt = _index_definitions(connection, "weather_current_values")
        for name in _PROJECTION_INDEXES:
            assert name in rebuilt and "value_id" not in rebuilt[name]
    finally:
        get_settings.cache_clear()


def _revision_module(name: str):  # noqa: ANN202
    """Import a migration by path; alembic never exposes them as modules."""
    import importlib.util

    path = Path("alembic") / "versions" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"revision_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_backfill_pass_reports_exactly_what_it_repaired(monkeypatch) -> None:
    """``upgrade()`` stops when a pass reports zero, so the count has to be real.

    The pass is one statement over the whole table, and its return value is the
    only thing standing between "every pointer agrees with its fact" and
    "alembic recorded the revision anyway".  A count that is too low ends the
    loop early; one that never reaches zero fails the deploy.  So: N rows in
    need of repair must report exactly N, and the pass that follows must report
    zero rather than repairing them a second time.
    """
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        engine = WeatherRepository(database_url).engine
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0012_current_value_sort_keys")

        rows = 7
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO weather_locations "
                    "(location_id, name, latitude, longitude, created_at, updated_at) "
                    "VALUES ('sweep', 'Sweep', 37, 127, "
                    "'2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00')"
                )
            )
            for index in range(rows):
                connection.execute(
                    text(
                        "INSERT INTO weather_source_records "
                        "(source_record_key, provider, dataset_key, source_entity_type, "
                        "source_entity_id, raw_payload_hash, payload, fetched_at, "
                        "imported_at) VALUES (:key, 'p', 'd', 'weather_response', "
                        "'sweep', :key, '{}', :at, :at)"
                    ),
                    {"key": f"sweep-source-{index}", "at": "2026-01-01 00:00:00+00"},
                )
                connection.execute(
                    text(
                        "INSERT INTO weather_values "
                        "(value_id, location_id, provider, dataset_key, weather_domain, "
                        "forecast_style, metric_key, target_at, known_at, "
                        "normalization_version, payload, collected_at, source_record_key, "
                        "value_number) VALUES (:value_id, 'sweep', 'p', 'd', 'weather', "
                        "'short', :metric, '2026-01-01 02:00:00+00', :at, 'test', '{}', "
                        ":at, :key, 1)"
                    ),
                    {
                        "value_id": f"sweep-value-{index}",
                        "metric": f"M{index}",
                        "at": "2026-01-01 00:00:00+00",
                        "key": f"sweep-source-{index}",
                    },
                )
                # A pointer row as the outgoing release writes it: no sort keys.
                connection.execute(
                    text(
                        "INSERT INTO weather_current_values "
                        "(value_id, location_id, provider, dataset_key, weather_domain, "
                        "forecast_style, metric_key, target_at) "
                        "VALUES (:value_id, 'sweep', 'p', 'd', 'weather', 'short', "
                        ":metric, '2026-01-01 02:00:00+00')"
                    ),
                    {"value_id": f"sweep-value-{index}", "metric": f"M{index}"},
                )

        revision = _revision_module("0012_current_value_sort_keys")

        with engine.begin() as connection:
            repaired = revision._repair_pass(connection)
        assert repaired == rows, (
            f"the pass reported {repaired} of {rows} rows repaired; upgrade() "
            "treats that number as the amount of work left to do"
        )

        with engine.connect() as connection:
            disagreeing = connection.execute(
                text(
                    "SELECT count(*) FROM weather_current_values cv "
                    "JOIN weather_values wv ON wv.value_id = cv.value_id "
                    "WHERE cv.source_record_key IS DISTINCT FROM wv.source_record_key "
                    "   OR cv.known_at IS DISTINCT FROM wv.known_at"
                )
            ).scalar_one()
        assert disagreeing == 0

        # A pass that changes nothing is what upgrade() takes as proof that
        # every row is consistent, so it has to actually mean that.
        with engine.begin() as connection:
            assert revision._repair_pass(connection) == 0
    finally:
        get_settings.cache_clear()


def test_the_bundle_ordering_is_served_by_its_index(monkeypatch) -> None:
    """Plan the real statement and refuse a plan that has to sort.

    The ordering expression exists four times: SQLAlchemy's ``case()`` in the
    query, ``_CURRENT_PREFERENCE_EXPRESSION`` in the ORM index, ``_PREFERENCE``
    in revision 0013, and the pre-build block in ``deploy/n150.md``.  Comparing
    the strings would still not answer the only question that matters, because
    the query's copy is not a string at all -- PostgreSQL has to agree that the
    compiled ``case()`` and the stored index expression are the same thing.

    So ask PostgreSQL.  With sequential scans off, a matching expression yields
    an index scan that stops at the LIMIT; a mismatch yields a Sort node, and
    the read goes back to ranking every row in the location's slice.  This test
    binds the query to the ORM index; the migration's copy is held to the ORM
    index by ``test_create_all_and_alembic_build_identical_marker_indexes``, and
    the runbook's copy by ``test_migration_leaves_a_pre_built_index_alone``.
    """
    import contextlib
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal

    from sqlalchemy.dialects import postgresql

    from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue

    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        repository = WeatherRepository(database_url)
        with repository.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        repository.create_schema()

        locations = [f"plan-{index}" for index in range(12)]
        base = datetime(2026, 1, 1, tzinfo=UTC)
        for location_id in locations:
            repository.upsert_location(
                WeatherLocation(
                    location_id=location_id,
                    name=location_id,
                    latitude=37.5,
                    longitude=127.0,
                )
            )
            repository.record_source(
                source_record_key=f"plan-source-{location_id}",
                provider="p",
                dataset_key="d",
                source_entity_type="weather_response",
                source_entity_id=location_id,
                payload={"rows": [], "location": location_id},
            )
        repository.upsert_values(
            [
                WeatherValue(
                    location_id=location_id,
                    provider="p",
                    dataset_key="d",
                    weather_domain="weather",
                    forecast_style=(
                        ForecastStyle.OBSERVED if index % 3 == 0 else ForecastStyle.SHORT
                    ),
                    metric_key=f"M{index}",
                    target_at=base + timedelta(hours=index),
                    known_at=base,
                    value_number=Decimal(index),
                    source_record_key=f"plan-source-{location_id}",
                )
                for location_id in locations
                for index in range(40)
            ]
        )
        with repository.engine.begin() as connection:
            connection.execute(text("ANALYZE weather_current_values"))

        captured: list[str] = []

        class _Stop(Exception):
            pass

        class _Recorder:
            def execute(self, statement, *args, **kwargs):  # noqa: ANN001,ANN002,ANN003
                captured.append(
                    str(
                        statement.compile(
                            dialect=postgresql.dialect(),
                            compile_kwargs={"literal_binds": True},
                        )
                    )
                )
                raise _Stop

            def scalars(self, statement, *args, **kwargs):  # noqa: ANN001,ANN002,ANN003
                raise _Stop

        with contextlib.suppress(_Stop):
            WeatherRepository._current_value_models_many(
                WeatherRepository.__new__(WeatherRepository),
                _Recorder(),
                locations,
                limit_per_location=5,
                prefer_current=True,
            )
        assert captured, "no statement was compiled"
        statement = captured[0]
        assert "ORDER BY CASE WHEN" in statement, (
            "the read no longer orders by the preference expression; this test "
            "is planning something other than what it claims to"
        )

        with repository.engine.connect() as connection:
            # Not a performance assertion -- the fixture is far too small for the
            # planner to care.  Disabling the alternative is what makes the
            # question "can this index serve the ordering" answerable at all.
            connection.execute(text("SET enable_seqscan = off"))
            plan = "\n".join(line for (line,) in connection.execute(text("EXPLAIN " + statement)))

        assert "ix_weather_current_values_location_current" in plan, (
            f"the bundle read does not use its index:\n{plan}"
        )
        # 색인은 (위치, 선호, 대상 시각)까지다(0052, ADR-109). revision 동률 깨기는 그 앞부분이
        # 같은 작은 묶음 안의 Incremental Sort가 맡고 LIMIT에서 멈춘다. 앞부분까지 색인 순서여야
        # 한다 — 일반 Sort(위치 slice 전체 정렬)는 안 된다.
        assert re.search(r"(^|->\s+)Sort\b", plan, re.M) is None, (
            "PostgreSQL had to sort, so the query's ORDER BY and the index "
            f"expression are not the same expression:\n{plan}"
        )
        assert "Incremental Sort" in plan and re.search(
            r"Presorted Key: \(CASE WHEN .*\), weather_current_values\.target_at$", plan, re.M,
        ), plan
    finally:
        get_settings.cache_clear()


def test_backfill_corrects_sort_keys_left_stale_by_the_outgoing_release(
    monkeypatch,
) -> None:
    """Stale sort keys must be repaired, not just missing ones.

    Compose starts this migration while the previous release is still serving.
    That release moves a pointer by writing ``value_id`` alone -- the new
    columns are not in its model -- so the row ends up naming a new fact while
    carrying the *previous* fact's ``known_at`` and ``source_record_key``.  The
    keys are wrong but not null, so a "backfill what is missing" pass walks past
    the row forever and every later read orders that location on a fact it no
    longer points at.

    Re-running the revision is how such a row gets repaired, which is also the
    retry an operator performs after an interrupted deploy: alembic records the
    version only once ``upgrade()`` returns, so the second run has to be both
    safe and effective.
    """
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        engine = WeatherRepository(database_url).engine
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0006_marker_lookup_index")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO weather_locations "
                    "(location_id, name, latitude, longitude, created_at, updated_at) "
                    "VALUES ('stale-keys', 'Stale', 37, 127, "
                    "'2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00')"
                )
            )
            for suffix, known_at in (
                ("old", "2026-01-01 00:00:00+00"),
                ("new", "2026-01-01 01:00:00+00"),
            ):
                connection.execute(
                    text(
                        "INSERT INTO weather_source_records "
                        "(source_record_key, provider, dataset_key, source_entity_type, "
                        "source_entity_id, raw_payload_hash, payload, fetched_at, "
                        "imported_at) VALUES (:source_key, 'p', 'd', 'weather_response', "
                        "'stale-keys', :hash, '{}', :known_at, :known_at)"
                    ),
                    {
                        "source_key": f"stale-source-{suffix}",
                        "hash": f"stale-hash-{suffix}",
                        "known_at": known_at,
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO weather_values "
                        "(value_id, location_id, provider, dataset_key, weather_domain, "
                        "forecast_style, metric_key, target_at, known_at, "
                        "normalization_version, payload, collected_at, source_record_key, "
                        "value_number) VALUES (:value_id, 'stale-keys', 'p', 'd', "
                        "'weather', 'short', 'TMP', '2026-01-01 02:00:00+00', :known_at, "
                        "'test', '{}', :known_at, :source_key, 1)"
                    ),
                    {
                        "value_id": f"stale-value-{suffix}",
                        "known_at": known_at,
                        "source_key": f"stale-source-{suffix}",
                    },
                )
        command.upgrade(config, "0012_current_value_sort_keys")

        def sort_keys() -> tuple[Any, ...]:
            with engine.connect() as connection:
                return tuple(
                    connection.execute(
                        text(
                            "SELECT value_id, known_at, source_record_key "
                            "FROM weather_current_values "
                            "WHERE location_id = 'stale-keys'"
                        )
                    ).one()
                )

        value_id, _, source_key = sort_keys()
        assert value_id == "stale-value-new"
        assert source_key == "stale-source-new"

        # Exactly what the outgoing release's UPDATE path writes: the pointer
        # moves, the denormalised keys do not.
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE weather_current_values SET value_id = 'stale-value-old' "
                    "WHERE location_id = 'stale-keys'"
                )
            )
        assert sort_keys()[:3:2] == ("stale-value-old", "stale-source-new"), (
            "the pointer did not move, or moved its keys with it -- either way "
            "the stale row this test exists to repair was never created"
        )

        # An operator re-running the interrupted revision.
        command.stamp(config, "0011_current_value_alert_index")
        command.upgrade(config, "0012_current_value_sort_keys")

        value_id, known_at, source_key = sort_keys()
        assert value_id == "stale-value-old"
        assert source_key == "stale-source-old", (
            "the backfill skipped a row whose keys were stale rather than null, "
            "so its ordering names a fact the pointer no longer references"
        )
        assert known_at.isoformat().startswith("2026-01-01T00:00")
    finally:
        get_settings.cache_clear()


def test_migration_rebuilds_an_index_left_invalid_by_a_failed_build(
    monkeypatch,
) -> None:
    """A failed concurrent build must not be skipped forever by IF NOT EXISTS."""
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        engine = WeatherRepository(database_url).engine
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0008_admin_login_rate_limits")
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE INDEX ix_weather_values_alert_lookup ON weather_values "
                "(location_id, target_at DESC) "
                "WHERE weather_domain = 'weather_alert' OR metric_key = 'ALERT'"
            )
            # Mark it the way an interrupted CONCURRENTLY build leaves it.
            connection.exec_driver_sql(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = "
                "'ix_weather_values_alert_lookup'::regclass"
            )
        command.upgrade(config, "head")
        with engine.connect() as connection:
            valid = connection.execute(
                text(
                    "SELECT i.indisvalid FROM pg_class c "
                    "JOIN pg_index i ON i.indexrelid = c.oid "
                    "WHERE c.relname = 'ix_weather_values_alert_lookup'"
                )
            ).scalar_one()
        assert valid is True
    finally:
        get_settings.cache_clear()


def test_marker_kind_indexes_recover_retry_and_downgrade(monkeypatch):
    """현재/예보 인덱스 재시도는 유효 OID를 보존하고 미완료 인덱스만 복구한다."""
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    repo = WeatherRepository(TEST_DATABASE_URL)
    try:
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0034_marker_kind_indexes")
        names = ["ix_weather_current_values_marker_current",
                 "ix_weather_current_values_marker_forecast",
                 "ix_weather_current_values_marker_provider_current",
                 "ix_weather_current_values_marker_provider_forecast"]
        with repo.engine.begin() as connection:
            before = dict(connection.execute(text(
                "SELECT relname,oid FROM pg_class WHERE relname=ANY(:names)"
            ), {"names": names}).all())
            # 전용 테스트 DB에서 중단된 concurrent build의 catalog 상태를 재현한다.
            connection.execute(text(
                "UPDATE pg_index SET indisvalid=false WHERE indexrelid=:oid"
            ), {"oid": before[names[1]]})
        command.stamp(config, "0033_export_source_inventory")
        command.upgrade(config, "0034_marker_kind_indexes")
        with repo.engine.connect() as connection:
            after = dict(connection.execute(text(
                "SELECT relname,oid FROM pg_class WHERE relname=ANY(:names)"
            ), {"names": names}).all())
            valid = connection.execute(text(
                "SELECT bool_and(indisvalid AND indisready) FROM pg_index "
                "WHERE indexrelid=ANY(:oids)"
            ), {"oids": list(after.values())}).scalar_one()
        assert after[names[0]] == before[names[0]]
        assert after[names[1]] != before[names[1]] and valid
        command.downgrade(config, "0033_export_source_inventory")
        with repo.engine.connect() as connection:
            assert connection.execute(text(
                "SELECT count(*) FROM pg_class WHERE relname=ANY(:names)"
            ), {"names": names}).scalar_one() == 0
        command.upgrade(config, "0034_marker_kind_indexes")
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()


@pytest.mark.parametrize("statement,lock", [(0, 0), (750, 100), (300000, 9000)])
def test_marker_migration_timeouts_are_bounded_and_restored(statement, lock, monkeypatch):
    """concurrent DDL용 세션 timeout은 더 엄격한 호출자 설정과 예외 복구를 보존한다."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    module = _revision_module("0034_marker_kind_indexes")
    repo = WeatherRepository(TEST_DATABASE_URL)
    try:
        with repo.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            original = connection.execute(text(
                "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')"
            )).one()
            try:
                connection.execute(text("SELECT set_config('statement_timeout',:value,false)"),
                                   {"value": f"{statement}ms"})
                connection.execute(text("SELECT set_config('lock_timeout',:value,false)"),
                                   {"value": f"{lock}ms"})
                monkeypatch.setattr(module, "op", SimpleNamespace(
                    get_bind=lambda: connection,
                    get_context=lambda: SimpleNamespace(autocommit_block=nullcontext),
                ))
                with pytest.raises(RuntimeError, match="검증용"), module.bounded_autocommit():
                    settings = dict(connection.execute(text(
                        "SELECT name,setting::bigint FROM pg_settings "
                        "WHERE name IN ('statement_timeout','lock_timeout')"
                    )).all())
                    assert settings == {"statement_timeout": min(statement or 180000, 180000),
                                        "lock_timeout": min(lock or 5000, 5000)}
                    raise RuntimeError("검증용")
                settings = dict(connection.execute(text(
                    "SELECT name,setting::bigint FROM pg_settings "
                    "WHERE name IN ('statement_timeout','lock_timeout')"
                )).all())
                assert settings == {"statement_timeout": statement, "lock_timeout": lock}
            finally:
                for name, value in zip(
                    ("statement_timeout", "lock_timeout"), original, strict=True,
                ):
                    connection.execute(text("SELECT set_config(:name,:value,false)"),
                                       {"name": name, "value": value})
    finally:
        repo.engine.dispose()


def test_daily_precip_coverage_migration_nulls_only_partial_totals(monkeypatch):
    """0035는 6시간 RN1이 모두 있는 구간은 두고 부분 합계·부분 무강수만 미확정으로 바꾼다."""
    import json

    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    repo = WeatherRepository(TEST_DATABASE_URL)
    try:
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0034_marker_kind_indexes")

        def winners(hours, value="0"):
            cell = {"value": value, "provider": "python-kma-api", "rank": [0]}
            return {str(hour): {"precip": cell, "temp": cell} for hour in hours}

        rows = {
            "partial-dry": (winners(range(5, 7)), 0.0, False),
            "partial-wet": (winners(range(5, 7), "2"), 4.0, True),
            "covered-dry": (winners(range(5, 11)), 0.0, False),
        }
        with repo.engine.begin() as connection:
            for key, (hourly, total, occurred) in rows.items():
                connection.execute(text(
                    "INSERT INTO weather_daily_summaries "
                    "(location_id, date, slot, summary, hourly_winners, updated_at) VALUES "
                    "(:key, '2026-10-26', 'morning', CAST(:summary AS json), "
                    "CAST(:hourly AS json), now())"
                ), {"key": key, "hourly": json.dumps(hourly), "summary": json.dumps({
                    "location_id": key, "temp_avg": 10.5, "precip_sum_mm": total,
                    "precip_occurred": occurred,
                })})
        command.upgrade(config, "head")
        with repo.engine.connect() as connection:
            result = dict(connection.execute(text(
                "SELECT location_id, summary FROM weather_daily_summaries"
            )).all())
        assert result["partial-dry"] == {
            "location_id": "partial-dry", "temp_avg": 10.5,
            "precip_sum_mm": None, "precip_occurred": None,
        }
        assert result["partial-wet"]["precip_sum_mm"] is None
        assert result["partial-wet"]["precip_occurred"] is True
        assert result["covered-dry"] == {
            "location_id": "covered-dry", "temp_avg": 10.5,
            "precip_sum_mm": 0.0, "precip_occurred": False,
        }
        # 데이터 보정이라 되돌리기는 no-op이고 다시 올려도 결과가 같다.
        command.downgrade(config, "0034_marker_kind_indexes")
        command.upgrade(config, "head")
        with repo.engine.connect() as connection:
            assert dict(connection.execute(text(
                "SELECT location_id, summary FROM weather_daily_summaries"
            )).all()) == result
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()


def test_daily_precip_coverage_migration_commits_each_day(monkeypatch):
    """0035는 하루씩 commit한다. 다른 transaction이 한 날의 행을 쥐고 있어도 앞선 날의 보정과
    잠금은 migration 끝까지 남지 않고, 다시 실행하면 남은 날만 고친다."""
    import json

    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    repo = WeatherRepository(TEST_DATABASE_URL)
    try:
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0034_marker_kind_indexes")
        cell = {"value": "0", "provider": "python-kma-api", "rank": [0]}
        hourly = json.dumps({str(hour): {"precip": cell} for hour in (5, 6)})
        with repo.engine.begin() as connection:
            for day in ("2026-10-25", "2026-10-26"):
                connection.execute(text(
                    "INSERT INTO weather_daily_summaries "
                    "(location_id, date, slot, summary, hourly_winners, updated_at) VALUES "
                    "('partial', CAST(:day AS date), 'morning', CAST(:summary AS json), "
                    "CAST(:hourly AS json), now())"
                ), {"day": day, "hourly": hourly, "summary": json.dumps({
                    "precip_sum_mm": 0.0, "precip_occurred": False,
                })})

        def totals():
            with repo.engine.connect() as connection:
                return dict(connection.execute(text(
                    "SELECT date::text, summary->>'precip_sum_mm' "
                    "FROM weather_daily_summaries ORDER BY date"
                )).all())

        # publisher가 둘째 날 행을 쥐고 있다. 첫째 날은 이미 commit되어 남는다.
        holder = repo.engine.connect()
        try:
            holder.begin()
            holder.execute(text(
                "SELECT 1 FROM weather_daily_summaries WHERE date = '2026-10-26' FOR UPDATE"
            ))
            # 이후 head의 DDL과 섞지 않고 0035 자체의 부분 commit·재시도만 검증한다.
            with pytest.raises(Exception, match="lock timeout"):
                command.upgrade(config, "0035_daily_precip_coverage")
            assert totals() == {"2026-10-25": None, "2026-10-26": "0.0"}
        finally:
            holder.rollback()
            holder.close()
        command.upgrade(config, "0035_daily_precip_coverage")
        assert totals() == {"2026-10-25": None, "2026-10-26": None}
        with repo.engine.connect() as connection:
            assert connection.scalar(text("SELECT version_num FROM alembic_version")) == (
                "0035_daily_precip_coverage"
            )
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()


def test_provider_marker_migration_recovers_an_invalid_concurrent_build(monkeypatch):
    """0022 동시 빌드 실패로 남은 INVALID 인덱스가 재실행을 영구히 막지 않는다."""
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    repo = WeatherRepository(TEST_DATABASE_URL)
    name = "ix_weather_current_values_provider_marker"

    def reset():
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")

    def oid():
        with repo.engine.connect() as connection:
            return connection.execute(text(
                "SELECT i.indexrelid::bigint, i.indisvalid AND i.indisready FROM pg_index i "
                "WHERE i.indexrelid = to_regclass(:name)"
            ), {"name": name}).one()

    try:
        reset()
        config = Config("alembic.ini")
        # ORM에는 0051 뒤로 이 색인이 없다. 0022가 만든 정의를 기준으로 삼는다.
        command.upgrade(config, "0022_provider_marker_index")
        with repo.engine.connect() as connection:
            expected = _index_definitions(connection, "weather_current_values")[name]
        reset()
        command.upgrade(config, "0021_reverse_addresses")
        with repo.engine.begin() as connection:
            connection.exec_driver_sql(expected)
            # 중단된 CONCURRENTLY 빌드가 남기는 catalog 상태를 전용 시험 DB에서 재현한다.
            connection.execute(text(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(:name)"
            ), {"name": name})
        invalid, ready = oid()
        assert ready is False
        command.upgrade(config, "0022_provider_marker_index")
        rebuilt, ready = oid()
        assert ready is True and rebuilt != invalid
        with repo.engine.connect() as connection:
            assert _index_definitions(connection, "weather_current_values")[name] == expected
        # 이미 유효한 인덱스는 재실행해도 지우거나 다시 만들지 않는다.
        command.stamp(config, "0021_reverse_addresses")
        command.upgrade(config, "0022_provider_marker_index")
        assert oid() == (rebuilt, True)
        command.upgrade(config, "head")
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()


def test_0052_moves_only_pointers_with_a_fact_and_0053_drops_the_fact_index(monkeypatch) -> None:
    """0052는 fact 없는 포인터를 옮기지 않고 NOT NULL 제약 이름을 create_all과 같게 둔다.

    0053은 0052가 commit된 뒤 fact 색인을 지운다(ADR-109).
    """
    database_url = TEST_DATABASE_URL
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", database_url)
    get_settings.cache_clear()
    try:
        engine = WeatherRepository(database_url).engine
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0051_provider_pointer_index_drop")
        repository = WeatherRepository(database_url)
        from kortravelweather.partitions import ensure_default_partition

        with engine.begin() as connection:
            ensure_default_partition(connection)
            connection.execute(text(
                "INSERT INTO weather_locations (location_id, name, latitude, longitude, "
                "created_at, updated_at) VALUES ('m52', 'm52', 37, 127, now(), now())"
            ))
            connection.execute(text(
                "INSERT INTO weather_source_records (source_record_key, provider, dataset_key, "
                "source_entity_type, source_entity_id, raw_payload_hash, payload, fetched_at, "
                "imported_at) VALUES ('s52', 'p', 'd', 'r', 'm52', 'h52', '{}', now(), now())"
            ))
            connection.execute(text(
                "INSERT INTO weather_values (value_id, location_id, provider, dataset_key, "
                "weather_domain, forecast_style, metric_key, target_at, known_at, "
                "normalization_version, payload, collected_at, source_record_key, value_number) "
                "VALUES ('kept', 'm52', 'p', 'd', 'w', 'short', 'TMP', "
                "'2026-01-01 00:00+00', '2026-01-01 00:00+00', 't', '{}', now(), 's52', 1)"
            ))
            # FK trigger를 건너뛰어 fact 없는 포인터(옛 경합의 잔재)를 하나 만든다.
            connection.execute(text("SET LOCAL session_replication_role = replica"))
            connection.execute(text(
                "INSERT INTO weather_current_values (value_id, location_id, provider, dataset_key, "
                "weather_domain, forecast_style, metric_key, target_at, known_at, "
                "source_record_key) VALUES "
                "('kept', 'm52', 'p', 'd', 'w', 'short', 'TMP', '2026-01-01 00:00+00', "
                "'2026-01-01 00:00+00', NULL), "
                "('gone', 'm52', 'p', 'd', 'w', 'short', 'SKY', '2026-01-01 00:00+00', "
                "'2026-01-01 00:00+00', 's52')"
            ))
        command.upgrade(config, "head")
        with engine.connect() as connection:
            rows = connection.execute(text(
                "SELECT value_id, source_record_key FROM weather_current_values"
            )).all()
            names = set(connection.scalars(text(
                "SELECT conname FROM pg_constraint "
                "WHERE conrelid = 'weather_current_values'::regclass"
            )))
            fact_indexes = _index_definitions(connection)
        # NULL 정렬 키는 fact에서 채우고, fact 없는 포인터는 옮기지 않는다.
        assert rows == [("kept", "s52")]
        assert not any(name.startswith("weather_current_values_0052") for name in names), names
        assert "weather_current_values_pkey" in names
        assert "ix_weather_values_dataset_metric" not in fact_indexes
        repository.engine.dispose()
    finally:
        get_settings.cache_clear()


def test_0064_operator_resolution_upgrades_and_downgrades(monkeypatch) -> None:
    """Common 1.7.0 운영자 확정 열·제약·색인을 올리고, 내리면 0061 모양으로 돌아간다."""
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    repo = WeatherRepository(TEST_DATABASE_URL)
    added = {"resolution_actor", "resolution_reason"}

    def shape() -> tuple[set[str], set[str], set[str], str]:
        inspector = inspect(repo.engine)
        table = {"table_name": "ops_action", "schema": "ops_console"}
        columns = {item["name"] for item in inspector.get_columns(**table)}
        checks = {item["name"] for item in inspector.get_check_constraints(**table)}
        indexes = {item["name"] for item in inspector.get_indexes(**table)}
        with repo.engine.connect() as connection:
            guard = connection.execute(text(
                "SELECT pg_get_functiondef('ops_console.ops_action_guard()'::regprocedure)"
            )).scalar_one()
        return columns, checks, indexes, guard

    try:
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "head")
        columns, checks, indexes, guard = shape()
        assert added <= columns
        assert {"ops_action_resolved_by_check", "ops_action_operator_resolution"} <= checks
        assert "ops_action_target_idx" in indexes
        assert "resolution_actor" in guard
        command.downgrade(config, "0063_admin_settings")
        columns, checks, indexes, guard = shape()
        assert not added & columns and {"resolved_by", "resolved_request_id"} <= columns
        assert "ops_action_operator_resolution" not in checks
        assert "ops_action_resolved_by_check" in checks
        assert "ops_action_target_idx" not in indexes
        assert "resolution_actor" not in guard
        command.upgrade(config, "head")
        assert added <= shape()[0]
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()


def test_0065_drops_prebuilt_tables_and_restores_the_same_empty_ones(monkeypatch) -> None:
    """쓰지 않는 사전 구성 표를 지우고, 내리면 0044와 같은 모양의 빈 표로 돌아간다."""
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    repo = WeatherRepository(TEST_DATABASE_URL)
    tables = ("weather_export_prebuilt_builds", "weather_export_prebuilt_pages")

    def shape() -> list[tuple[Any, ...]]:
        """열, 제약, 색인, trigger, 함수의 정의 전체."""
        with repo.engine.connect() as connection:
            return [tuple(row) for row in connection.execute(text("""
                SELECT 'column', c.relname, a.attname, format_type(a.atttypid, a.atttypmod)
                       || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END
                FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
                WHERE c.relname = ANY(:tables) AND a.attnum > 0 AND NOT a.attisdropped
                UNION ALL
                SELECT 'constraint', c.relname, o.conname, pg_get_constraintdef(o.oid)
                FROM pg_constraint o JOIN pg_class c ON c.oid = o.conrelid
                WHERE c.relname = ANY(:tables)
                UNION ALL
                SELECT 'index', tablename, indexname, indexdef FROM pg_indexes
                WHERE tablename = ANY(:tables)
                UNION ALL
                SELECT 'trigger', c.relname, t.tgname, pg_get_triggerdef(t.oid)
                FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
                WHERE c.relname = ANY(:tables) AND NOT t.tgisinternal
                UNION ALL
                SELECT 'function', '', proname, pg_get_functiondef(oid) FROM pg_proc
                WHERE proname = 'weather_export_prebuilt_pages_reject_update'
                ORDER BY 1, 2, 3
            """), {"tables": list(tables)})]

    try:
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0064_ops_operator_resolve")
        before = shape()
        assert {row[0] for row in before} == {
            "column", "constraint", "index", "trigger", "function",
        }
        command.upgrade(config, "0065_export_prebuilt_drop")
        assert shape() == []
        with repo.engine.connect() as connection:
            assert connection.scalar(text("SELECT to_regclass('weather_export_snapshots')"))
        command.downgrade(config, "0064_ops_operator_resolve")
        assert shape() == before
        command.upgrade(config, "head")
        assert shape() == []
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()
