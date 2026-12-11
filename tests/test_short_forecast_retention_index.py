"""단기예보 보존 검사의 문장 예산 복원(색인과 계획은 tests/test_fact_index_trim_migration.py)."""


import pytest
from sqlalchemy import create_engine, text

from kortravelweather.repository import WeatherRepository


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

