"""프로세스마다 여는 DB 접속 수와 이름: API와 수집 실행이 따로 정하고, 설정만으로 되돌린다."""

from __future__ import annotations

import pytest
from pydantic import ValidationError
from sqlalchemy import text

from kortravelweather.repository import repository_from_settings
from kortravelweather.settings import WeatherSettings

API, RUN = "KOR_TRAVEL_WEATHER_API_DB_POOL", "KOR_TRAVEL_WEATHER_RUN_DB_POOL"


def _pool(repository) -> tuple[int, int]:
    pool = repository.engine.pool
    return pool.size(), pool._max_overflow


def test_defaults_and_overrides(monkeypatch) -> None:
    for name in (API, RUN):
        monkeypatch.delenv(name, raising=False)
    settings = WeatherSettings(_env_file=None)
    assert (settings.api_db_pool, settings.run_db_pool) == ((5, 7), (2, 2))
    monkeypatch.setenv(API, " 10+10 ")
    monkeypatch.setenv(RUN, "1+0")
    settings = WeatherSettings(_env_file=None)
    assert (settings.api_db_pool, settings.run_db_pool) == ((10, 10), (1, 0))


@pytest.mark.parametrize("value", ["", "12", "0+4", "-1+4", "5+-1", "5 + 7 + 1", "[5,7]", "100+1"])
def test_a_wrong_value_stops_the_process(monkeypatch, value) -> None:
    monkeypatch.setenv(API, value)
    with pytest.raises(ValidationError, match="접속 수"):
        WeatherSettings(_env_file=None)


def test_api_connections_use_their_own_size_and_name(weather_test_database_url) -> None:
    repository = repository_from_settings(
        WeatherSettings(_env_file=None, KOR_TRAVEL_WEATHER_DATABASE_URL=weather_test_database_url)
    )
    try:
        assert _pool(repository) == (5, 7)
        with repository.engine.connect() as connection:
            assert connection.scalar(text("SHOW application_name")) == "weather-api"
    finally:
        repository.engine.dispose()
