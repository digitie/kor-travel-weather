"""산불위험예보 공개 조회."""

from datetime import timedelta

import pytest
from kortravelweather_api.app import create_app
from krforest.parser import parse_wildfire_risk_forecast
from weather_reader import reader_client

from kortravelweather.area_forecast_store import publish_wildfire_risk
from kortravelweather.models import KST, WeatherLocation, kst_now
from kortravelweather.providers.krforest_wildfire import (
    KRFOREST_PROVIDER,
    KRFOREST_WILDFIRE_DATASET,
    WildfireFetch,
    wildfire_regions,
    wildfire_source_record,
)
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings


@pytest.fixture
def stack(weather_test_database_url):
    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    client = reader_client(create_app(
        WeatherSettings(environment="development", database_url=weather_test_database_url), repo,
    ))
    try:
        yield repo, client
    finally:
        client.close()
        repo.engine.dispose()


def publish(repo):
    now = kst_now()
    rows = [
        parse_wildfire_risk_forecast({
            "analdate": (now + timedelta(hours=hours)).astimezone(KST).strftime("%Y-%m-%d %H"),
            "area": "1", "d1": 10, "d2": 20, "d3": 70, "d4": 0, "doname": "경상남도",
            "maxi": 70, "meanavg": 60, "mini": 40, "regioncode": 48120, "sigucode": 48120,
            "sigun": "창원시", "std": 5, "upplocalcd": 48,
        }, scope="sigungu")
        for hours in (-2, 1)
    ]
    run = repo.start_sync_run(provider=KRFOREST_PROVIDER, dataset_key=KRFOREST_WILDFIRE_DATASET)
    publish_wildfire_risk(
        repo, run_id=run.run_id, regions=wildfire_regions(rows, rows[:1], now=now),
        source_record=wildfire_source_record(WildfireFetch(rows, rows[:1], 2), fetched_at=now),
        requests=1, collected_at=now,
    )


def test_region_lookup_labels_analysis_forecast_and_source(stack):
    repo, client = stack
    publish(repo)
    response = client.get("/v1/weather/wildfire-risk", params={"bjd_code": "4812510100"})
    assert response.status_code == 200
    data = response.json()["data"]
    assert data["region"] == {
        "sigungu_code": "48120", "name": "창원시", "sido_name": "경상남도", "match": "parent_city",
    }
    assert data["current"]["is_forecast"] is False
    assert data["current"]["leading_class"] == "high"
    assert [item["is_forecast"] for item in data["forecast"]] == [True]
    assert data["analysis_at"] == data["current"]["target_at"] and data["collected_at"]
    assert data["source"]["provider"] == "산림청 국립산림과학원"


def test_missing_values_are_not_an_empty_success(stack):
    repo, client = stack

    def get(**params):
        return client.get("/v1/weather/wildfire-risk", params=params)

    assert get(bjd_code="48120").json()["data"]["status"] == "not_collected"
    publish(repo)
    unknown = get(bjd_code="47940").json()["data"]
    assert (unknown["status"], unknown["stale"], unknown["current"]) == (
        "unknown_region", True, None,
    )
    repo.upsert_location(WeatherLocation(
        location_id="no-address", name="주소 없음", latitude=35.2, longitude=128.6,
    ))
    assert get(location_id="no-address").json()["data"]["status"] == "address_unknown"
    assert get(location_id="nowhere").status_code == 404
    assert get().status_code == 422
    assert get(bjd_code="48120", location_id="no-address").status_code == 422
    assert get(bjd_code="481").status_code == 422
