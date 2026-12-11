"""소유 PostgreSQL의 TEMP 파티션으로 단기예보 보존 검사의 색인·조회 예산을 검증한다."""

import importlib.util
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.schema import CreateIndex

from kortravelweather.repository import WeatherRepository, WeatherValueRow
from kortravelweather.retention import SHORT_FORECAST_PREDICATE


@pytest.mark.parametrize("original", ["0", "60s", "2s", "50ms"])
def test_partition_guard_restores_prior_timeout(weather_test_database_url, original):
    engine = create_engine(weather_test_database_url)
    try:
        with engine.begin() as connection:
            connection.execute(text(
                "CREATE TEMP TABLE weather_values_20400101 (provider text,dataset_key text,"
                "weather_domain text,forecast_style text,valid_at timestamptz) ON COMMIT DROP"
            ))
            connection.execute(text(
                "SELECT set_config('statement_timeout', :original, true)"
            ), {"original": original})
            before = connection.scalar(text("SHOW statement_timeout"))
            WeatherRepository._preserve_short_forecast_partition(
                connection, "weather_values_20400101",
            )
            assert connection.scalar(text("SHOW statement_timeout")) == before
    finally:
        engine.dispose()


def _nodes(node):
    return [node, *(item for child in node.get("Plans", []) for item in _nodes(child))]


def test_partition_guard_reads_the_narrow_valid_at_index(weather_test_database_url):
    """야간 partition 보존 검사(EXISTS)는 좁은 부분 색인 ``(valid_at)``을 읽는다(ADR-110, 0054)."""
    path = Path("alembic/versions/0054_fact_index_trim.py")
    spec = importlib.util.spec_from_file_location("fact_index_trim_migration", path)
    revision = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(revision)
    index = next(index for index in WeatherValueRow.__table__.indexes
                 if index.name == revision.NEW_INDEX)
    assert str(index.dialect_options["postgresql"]["where"]) == SHORT_FORECAST_PREDICATE
    assert revision.PREDICATE == SHORT_FORECAST_PREDICATE
    assert [column.name for column in index.columns] == ["valid_at"]
    names = {index.name for index in WeatherValueRow.__table__.indexes}
    assert revision.OLD_RETENTION_INDEX not in names
    assert revision.LOCATION_TIME_INDEX not in names
    engine = create_engine(weather_test_database_url)
    try:
        with engine.begin() as connection:
            # 같은 이름의 public 원표를 가릴 뿐 변경하지 않는다.
            connection.execute(text(
                "CREATE TEMP TABLE weather_values (value_id text,known_at timestamptz,"
                "valid_at timestamptz,provider text,dataset_key text,weather_domain text,"
                "forecast_style text,location_id text,metric_key text,target_at timestamptz) "
                "PARTITION BY RANGE(known_at)"
            ))
            connection.execute(text(
                "CREATE TEMP TABLE weather_values_20400101 PARTITION OF weather_values "
                "FOR VALUES FROM ('2040-01-01') TO ('2040-01-02')"
            ))
            connection.execute(text(
                "INSERT INTO weather_values SELECT n::text,'2040-01-01'::timestamptz,"
                "'2040-01-01'::timestamptz+mod(n,72)*interval '1 hour',"
                "CASE WHEN mod(n,10)=0 THEN 'other' ELSE 'python-kma-api' END,"
                "'kma_short_forecast','kma_short_forecast','short' "
                "FROM generate_series(1,20000) n"
            ))
            connection.execute(CreateIndex(index))
            connection.execute(text("ANALYZE weather_values"))
            # 시험 표는 작아 비용으로는 고를 수 없다 — "이 색인으로 읽을 수 있는가"를 묻는다.
            connection.execute(text("SET LOCAL enable_seqscan = off"))
            guard = (
                "SELECT EXISTS (SELECT 1 FROM weather_values_20400101 WHERE "
                + SHORT_FORECAST_PREDICATE + " AND valid_at >= :short_cutoff)"
            )
            for cutoff, expected in (("2040-01-03 23:00+00", True), ("2040-01-05", False)):
                params = {"short_cutoff": cutoff}
                assert connection.scalar(text(guard), params) is expected
                plan = connection.scalar(text("EXPLAIN (FORMAT JSON) " + guard), params)
                scans = [n for n in _nodes(plan[0]["Plan"]) if "Index Name" in n]
                assert scans and all(n["Index Name"].endswith("valid_at_idx") for n in scans)
            connection.execute(text("DROP TABLE weather_values CASCADE"))
    finally:
        engine.dispose()
