"""0054(fact 색인 정리)·0055(일별 요약 covering key)를 실제 PostgreSQL에서 올리고 내린다.

0054는 분할 표 부모 색인을 ``ON ONLY`` + 파티션별 ``CREATE INDEX CONCURRENTLY`` + ATTACH로 지어 빌드
동안 fact 읽기를 막지 않는다. 0055는 기본키에 ``summary``를 싣고 크기 CHECK를 붙인다.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta

import pytest
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

from alembic import command
from kortravelweather.export_daily import SUMMARY_MAX_BYTES, bounded_summary, summary_size
from kortravelweather.partitions import ensure_default_partition, ensure_partitions
from kortravelweather.retention import SHORT_FORECAST_PREDICATE
from kortravelweather.settings import get_settings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)
NEW = "ix_weather_values_short_forecast_valid"
OLD = ("ix_weather_values_short_forecast_retention", "ix_weather_values_location_time")


def _indexes(connection) -> dict[str, bool]:
    return dict(connection.execute(text(
        "SELECT c.relname, x.indisvalid FROM pg_index x JOIN pg_class c ON c.oid = x.indexrelid "
        "WHERE x.indrelid = 'weather_values'::regclass"
    )).all())


def _children(connection, parent: str) -> int:
    return connection.scalar(text(
        "SELECT count(*) FROM pg_inherits i JOIN pg_index x ON x.indexrelid = i.inhrelid "
        "WHERE i.inhparent = to_regclass(:parent) AND x.indisvalid"
    ), {"parent": parent})


def _partitions(connection) -> int:
    return connection.scalar(text(
        "SELECT count(*) FROM pg_inherits WHERE inhparent = 'weather_values'::regclass"
    ))


@pytest.fixture
def at_0053(monkeypatch):
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    engine = create_engine(TEST_DATABASE_URL)
    with engine.begin() as connection:
        connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
        connection.exec_driver_sql("DROP SCHEMA public CASCADE")
        connection.exec_driver_sql("CREATE SCHEMA public")
    config = Config("alembic.ini")
    command.upgrade(config, "0053_values_dataset_metric_drop")
    today = datetime.now(UTC).date()
    with engine.begin() as connection:
        ensure_default_partition(connection)
        ensure_partitions(
            connection, start=today - timedelta(days=2), end=today + timedelta(days=1),
        )
        connection.execute(text(
            "INSERT INTO weather_locations (location_id, name, latitude, longitude, created_at, "
            "updated_at) VALUES ('m54', 'm54', 37, 127, now(), now())"
        ))
        connection.execute(text(
            "INSERT INTO weather_source_records (source_record_key, provider, dataset_key, "
            "source_entity_type, source_entity_id, raw_payload_hash, payload, fetched_at, "
            "imported_at) VALUES ('s54', 'python-kma-api', 'kma_short_forecast', 'r', 'm54', "
            "'h54', '{}', now(), now())"
        ))
        connection.execute(text(
            "INSERT INTO weather_values (value_id, location_id, provider, dataset_key, "
            "weather_domain, forecast_style, metric_key, valid_at, target_at, known_at, "
            "normalization_version, payload, collected_at, source_record_key, value_number) "
            "SELECT 'v' || n, 'm54', 'python-kma-api', 'kma_short_forecast', 'kma_short_forecast', "
            "'short', 'TMP', now() + n * interval '1 minute', now() + n * interval '1 minute', "
            "now() - mod(n, 48) * interval '1 hour', 't', '{}', now(), 's54', 1 "
            "FROM generate_series(1, 3000) AS n"
        ))
    yield engine, config
    engine.dispose()
    get_settings.cache_clear()


def test_0054_builds_per_partition_without_blocking_readers_and_downgrades(at_0053):
    engine, config = at_0053
    # 시작 전부터 열린 읽기 transaction이 있으면 CONCURRENTLY 빌드가 그 끝을 기다린다. 그동안 새
    # 읽기는 막히지 않아야 한다(예전 0054는 부모 DROP INDEX의 ACCESS EXCLUSIVE를 빌드 내내 쥐었다).
    # REPEATABLE READ: snapshot을 transaction 끝까지 쥐어 CONCURRENTLY 빌드가 이 transaction을
    # 기다린다.
    holder = engine.connect().execution_options(isolation_level="REPEATABLE READ")
    holder.begin()
    holder.execute(text("SELECT count(*) FROM weather_values"))
    # alembic은 별도 프로세스로 돌린다(운영 one-shot migrate와 같다).
    migration = subprocess.Popen(
        [sys.executable, "-m", "alembic", "upgrade", "0054_fact_index_trim"],
        env={**os.environ, "KOR_TRAVEL_WEATHER_DATABASE_URL": TEST_DATABASE_URL},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    try:
        deadline = time.monotonic() + 60
        with engine.connect() as watcher:
            while time.monotonic() < deadline:
                waiting = watcher.scalar(text(
                    "SELECT count(*) FROM pg_stat_activity WHERE query ILIKE "
                    "'CREATE INDEX CONCURRENTLY%' AND wait_event_type = 'Lock'"
                ))
                if waiting:
                    break
                # pg_stat_activity는 transaction 안에서 처음 읽은 snapshot에 고정된다.
                watcher.rollback()
                time.sleep(0.1)
            else:
                activity = watcher.execute(text(
                    "SELECT state, wait_event_type, wait_event, left(query, 80) "
                    "FROM pg_stat_activity WHERE datname = current_database()"
                )).all()
                migration.kill()
                pytest.fail(
                    f"CONCURRENTLY 빌드가 열린 읽기를 기다리지 않았다: {activity} "
                    f"{migration.communicate()[0]}"
                )
        with engine.connect() as reader:
            reader.execute(text("SET lock_timeout = '1s'"))
            started = time.monotonic()
            assert reader.scalar(text(
                "SELECT count(*) FROM weather_values WHERE location_id = 'm54'"
            )) == 3000
            assert time.monotonic() - started < 1
    finally:
        holder.rollback()
        holder.close()
        output, _ = migration.communicate(timeout=120)
    assert migration.returncode == 0, output
    with engine.connect() as connection:
        indexes = _indexes(connection)
        assert indexes[NEW] is True
        assert not set(OLD) & set(indexes)
        assert _children(connection, NEW) == _partitions(connection)
        # 야간 partition 보존 검사(EXISTS)는 새 색인을 읽는다.
        connection.execute(text("SET enable_seqscan = off"))
        partition = connection.scalar(text(
            "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
            "WHERE i.inhparent = 'weather_values'::regclass AND c.relname <> "
            "'weather_values_default' ORDER BY 1 LIMIT 1"
        ))
        plan = "\n".join(connection.execute(text(
            f'EXPLAIN SELECT EXISTS (SELECT 1 FROM "{partition}" WHERE '
            + SHORT_FORECAST_PREDICATE + " AND valid_at >= now())"
        )).scalars())
        assert "short_valid_idx" in plan, plan
    # 다시 돌려도 바뀌지 않는다(남은 파티션 없음).
    command.upgrade(config, "0054_fact_index_trim")
    command.upgrade(config, "head")
    command.downgrade(config, "0053_values_dataset_metric_drop")
    with engine.connect() as connection:
        indexes = _indexes(connection)
        assert NEW not in indexes
        assert all(indexes[name] for name in OLD)
    command.upgrade(config, "head")
    with engine.connect() as connection:
        assert _indexes(connection)[NEW] is True


def test_0054_rebuilds_an_invalid_partition_index_left_by_an_interrupted_run(at_0053):
    engine, config = at_0053
    with engine.begin() as connection:
        partition = connection.scalar(text(
            "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
            "WHERE i.inhparent = 'weather_values'::regclass ORDER BY 1 LIMIT 1"
        ))
        # 끊긴 CONCURRENTLY 빌드가 남긴 무효 색인을 흉내낸다.
        connection.execute(text(
            f'CREATE INDEX "{partition}_short_valid_idx" ON "{partition}" (valid_at)'
        ))
        connection.execute(text(
            "UPDATE pg_index SET indisvalid = false "
            f"WHERE indexrelid = '\"{partition}_short_valid_idx\"'::regclass"
        ))
    command.upgrade(config, "0054_fact_index_trim")
    with engine.connect() as connection:
        assert _indexes(connection)[NEW] is True
        assert _children(connection, NEW) == _partitions(connection)
        definition = connection.scalar(text(
            "SELECT pg_get_indexdef(CAST(:name AS regclass))"
        ), {"name": f'"{partition}_short_valid_idx"'})
        assert "WHERE" in definition  # 부분 조건 없는 옛 무효 색인을 지우고 다시 지었다


def test_0055_covering_key_and_summary_size_check(at_0053):
    engine, config = at_0053
    command.upgrade(config, "head")
    with engine.connect() as connection:
        definition = connection.scalar(text(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'weather_daily_summaries_pkey'"
        ))
        assert "INCLUDE (summary)" in definition
        assert connection.scalar(text(
            "SELECT convalidated FROM pg_constraint "
            "WHERE conname = 'ck_weather_daily_summaries_summary_size'"
        )) is True
    insert = text(
        "INSERT INTO weather_daily_summaries (location_id, date, slot, summary, hourly_winners, "
        "updated_at) VALUES ('m54', current_date, 'noon', CAST(:summary AS json), '{}', now())"
    )
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(insert, {"summary": '{"pad": "' + "x" * SUMMARY_MAX_BYTES + '"}'})
    with engine.begin() as connection:
        connection.execute(insert, {"summary": '{"pad": "x"}'})
    command.downgrade(config, "0054_fact_index_trim")
    with engine.connect() as connection:
        assert "INCLUDE" not in connection.scalar(text(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'weather_daily_summaries_pkey'"
        ))
    command.upgrade(config, "head")


def test_bounded_summary_trims_only_the_provider_list():
    summary = {
        "location_id": "x" * 120, "date": "2026-12-11", "slot": "noon", "temp_min": -12.5,
        "temp_max": 31.25, "temp_avg": 1.0 / 3, "humidity_avg": 2.0 / 3, "precip_sum_mm": None,
        "precip_occurred": True, "sky_code": 4, "wind_speed_avg": 1.0 / 7, "sample_count": 6,
        "source_providers": sorted(f"provider-{index:03d}-" + "p" * 100 for index in range(30)),
        "partial": False,
    }
    assert summary_size(summary) > SUMMARY_MAX_BYTES
    bounded = bounded_summary(summary)
    assert summary_size(bounded) <= SUMMARY_MAX_BYTES
    assert bounded["source_providers"] == summary["source_providers"][
        : len(bounded["source_providers"])
    ]
    assert {k: v for k, v in bounded.items() if k != "source_providers"} == {
        k: v for k, v in summary.items() if k != "source_providers"
    }
    small = {**summary, "source_providers": ["python-kma-api"]}
    assert bounded_summary(small) is small
    with pytest.raises(ValueError):
        bounded_summary({**summary, "location_id": "x" * 3000, "source_providers": []})
