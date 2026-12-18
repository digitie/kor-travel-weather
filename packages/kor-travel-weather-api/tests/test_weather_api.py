from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.secrets import SecretCipher
from kortravelweather_api.app import create_app
from sqlalchemy import text

from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)


def test_health_and_location_admin(api_client: TestClient) -> None:
    assert api_client.get("/health").status_code == 200
    created = api_client.post(
        "/v1/admin/locations",
        json={
            "location_id": "seoul",
            "name": "서울",
            "latitude": 37.5665,
            "longitude": 126.978,
            "nx": 60,
            "ny": 127,
        },
    )
    assert created.status_code == 201
    listed = api_client.get("/v1/weather/locations")
    assert listed.status_code == 200
    assert listed.json()["data"][0]["location_id"] == "seoul"


def test_create_location_is_insert_only(api_client: TestClient) -> None:
    body = {
        "location_id": "same-id",
        "name": "첫 번째",
        "latitude": 37.5,
        "longitude": 127,
        "nx": 60,
        "ny": 127,
    }
    assert api_client.post("/v1/admin/locations", json=body).status_code == 201
    duplicate = {**body, "name": "두 번째"}
    response = api_client.post("/v1/admin/locations", json=duplicate)
    assert response.status_code == 409
    assert api_client.get("/v1/admin/locations").json()["data"][0]["name"] == "첫 번째"


def test_create_location_rejects_invalid_id_as_problem(api_client: TestClient) -> None:
    response = api_client.post(
        "/v1/admin/locations",
        json={
            "location_id": "bad/id",
            "name": "잘못된 ID",
            "latitude": 37.5,
            "longitude": 127,
            "nx": 60,
            "ny": 127,
        },
    )
    assert response.status_code == 422
    assert response.headers["content-type"].startswith("application/problem+json")


def test_public_does_not_expose_admin_metadata_or_disabled_locations(
    api_client: TestClient,
) -> None:
    created = api_client.post(
        "/v1/admin/locations",
        json={
            "location_id": "secret-place",
            "name": "비공개",
            "latitude": 37.5,
            "longitude": 127,
            "nx": 60,
            "ny": 127,
            "metadata": {"internal_token": "do-not-leak"},
        },
    )
    assert created.status_code == 201
    assert created.json()["data"]["metadata"]["internal_token"] == "do-not-leak"
    assert (
        "metadata" not in api_client.get("/v1/weather/locations/secret-place").json()["data"]
        or api_client.get("/v1/weather/locations/secret-place").json()["data"]["metadata"] == {}
    )
    assert (
        api_client.patch("/v1/admin/locations/secret-place", json={"enabled": False}).status_code
        == 200
    )
    assert api_client.get("/v1/weather/locations/secret-place").status_code == 404
    assert api_client.get("/v1/weather/locations").json()["data"] == []


def test_admin_cannot_move_anchor_after_fact(api_client: TestClient) -> None:
    api_client.post(
        "/v1/admin/locations",
        json={
            "location_id": "anchor",
            "name": "Anchor",
            "latitude": 37.5,
            "longitude": 127,
            "nx": 60,
            "ny": 127,
        },
    )
    repository = api_client.app.state.repository
    repository.record_source(
        source_record_key="anchor-source",
        provider="p",
        dataset_key="d",
        source_entity_type="weather_response",
        source_entity_id="anchor",
        payload={"rows": []},
    )
    repository.upsert_values(
        [
            WeatherValue(
                location_id="anchor",
                provider="p",
                dataset_key="d",
                weather_domain="d",
                forecast_style=ForecastStyle.SHORT,
                metric_key="TMP",
                target_at=datetime(2026, 1, 1, tzinfo=UTC),
                value_number=Decimal("1"),
                source_record_key="anchor-source",
            )
        ]
    )
    assert api_client.patch("/v1/admin/locations/anchor", json={"latitude": 38}).status_code == 409


def test_forecast_order_is_422(api_client: TestClient) -> None:
    response = api_client.get(
        "/v1/weather/locations/missing/forecast",
        params={"from": "2026-01-02T00:00:00Z", "to": "2026-01-01T00:00:00Z"},
    )
    assert response.status_code == 422
    assert response.headers["content-type"].startswith("application/problem+json")
    body = response.json()
    assert body["detail"] == "from/to 시간 범위가 올바르지 않습니다."
    assert "pydantic.dev" not in response.text


def test_resolve_merges_nearby_station_and_kma_source_bundle(api_client: TestClient) -> None:
    repository = api_client.app.state.repository
    station = WeatherLocation(
        location_id="airkorea-seoul",
        name="서울 측정소",
        latitude=37.5,
        longitude=127.0,
        metadata={
            "measurement_point": {
                "provider": "python-airkorea-api",
                "station_name": "서울",
                "address": "서울",
            }
        },
    )
    kma = WeatherLocation(
        location_id="kma-seoul",
        name="서울 KMA",
        latitude=37.51,
        longitude=127.01,
        nx=60,
        ny=127,
    )
    repository.create_location(station)
    repository.create_location(kma)
    for key, provider, location_id, style, metric in (
        ("resolve-air", "python-airkorea-api", station.location_id, ForecastStyle.OBSERVED, "PM10"),
        ("resolve-kma", "python-kma-api", kma.location_id, ForecastStyle.SHORT, "TMP"),
    ):
        dataset_key = (
            "airkorea_realtime_measurement"
            if provider.startswith("python-air")
            else "kma_short_forecast"
        )
        weather_domain = "air_quality" if provider.startswith("python-air") else "weather"
        repository.record_source(
            source_record_key=key,
            provider=provider,
            dataset_key=dataset_key,
            source_entity_type="weather_response",
            source_entity_id=location_id,
            payload={"rows": [{"metric": metric}]},
        )
        repository.upsert_values(
            [
                WeatherValue(
                    location_id=location_id,
                    provider=provider,
                    dataset_key=dataset_key,
                    weather_domain=weather_domain,
                    forecast_style=style,
                    metric_key=metric,
                    target_at=datetime(2026, 8, 31, 12, tzinfo=UTC),
                    value_number=Decimal("12"),
                    source_record_key=key,
                )
            ]
        )
    response = api_client.get(
        "/v1/weather/resolve", params={"lat": 37.5, "lon": 127.0, "radius_km": 25}
    )
    assert response.status_code == 200
    body = response.json()["data"]
    assert body["location"]["location_id"] == station.location_id
    assert {item["location_id"] for item in body["source_locations"]} == {
        station.location_id,
        kma.location_id,
    }
    assert {item["provider"] for item in body["latest"] + body["forecast"]} == {
        "python-airkorea-api",
        "python-kma-api",
    }


def test_marker_batch_returns_weather_and_alert_state(api_client: TestClient) -> None:
    repository = api_client.app.state.repository
    location = WeatherLocation(
        location_id="marker-seoul",
        name="마커 서울",
        latitude=37.5,
        longitude=127,
    )
    repository.create_location(location)
    repository.record_source(
        source_record_key="marker-source",
        provider="python-kma-api",
        dataset_key="kma_ultra_short_nowcast",
        source_entity_type="weather_response",
        source_entity_id=location.location_id,
        payload={"rows": [{"metric": "PTY"}]},
    )
    repository.upsert_values(
        [
            WeatherValue(
                location_id=location.location_id,
                provider="python-kma-api",
                dataset_key="kma_ultra_short_nowcast",
                weather_domain="weather",
                forecast_style=ForecastStyle.NOWCAST,
                metric_key="PTY",
                target_at=datetime(2026, 8, 31, 12, tzinfo=UTC),
                value_number=Decimal("1"),
                source_record_key="marker-source",
            )
        ]
    )
    response = api_client.get("/v1/weather/markers", params={"location_id": location.location_id})
    assert response.status_code == 200
    assert response.json()["data"][0]["latest"][0]["metric_key"] == "PTY"


def test_marker_batch_does_not_scan_the_full_location_catalog(
    api_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Marker batches resolve requested anchors through the location PK."""
    repository = api_client.app.state.repository
    suffix = uuid.uuid4().hex[:8]
    location_id = f"marker-id-lookup-{suffix}"
    source_key = f"marker-id-lookup-source-{suffix}"
    repository.create_location(
        WeatherLocation(
            location_id=location_id,
            name="ID 조회 마커",
            latitude=37.5,
            longitude=127.0,
        )
    )
    repository.record_source(
        source_record_key=source_key,
        provider="open_meteo",
        dataset_key="open_meteo_current",
        source_entity_type="weather_response",
        source_entity_id=location_id,
        payload={"rows": [{"metric": "TEMP"}]},
    )
    repository.upsert_values(
        [
            WeatherValue(
                location_id=location_id,
                provider="open_meteo",
                dataset_key="open_meteo_current",
                weather_domain="weather",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="TEMP",
                target_at=datetime.now(UTC),
                value_number=Decimal("20"),
                source_record_key=source_key,
            )
        ]
    )

    def full_catalog_forbidden(*args: object, **kwargs: object) -> list[WeatherLocation]:
        raise AssertionError("marker endpoint must not scan the full catalog")

    monkeypatch.setattr(repository, "list_locations", full_catalog_forbidden)
    response = api_client.get(
        "/v1/weather/markers", params={"location_id": location_id}
    )

    assert response.status_code == 200
    assert response.json()["data"][0]["location_id"] == location_id


def test_marker_projection_prefers_current_over_newer_forecast(api_client: TestClient) -> None:
    """A newly ingested forecast must not replace the marker's current value."""
    repository = api_client.app.state.repository
    suffix = uuid.uuid4().hex[:8]
    location_id = f"marker-current-preference-{suffix}"
    observed_source = f"marker-observed-source-{suffix}"
    forecast_source = f"marker-forecast-source-{suffix}"
    alert_old_source = f"marker-alert-old-source-{suffix}"
    alert_new_source = f"marker-alert-new-source-{suffix}"
    location = WeatherLocation(
        location_id=location_id,
        name="현재 우선 마커",
        latitude=37.51,
        longitude=127.01,
        metadata={"kma_alert_area_codes": ["fixture-area"]},
    )
    repository.create_location(location)
    repository.record_source(
        source_record_key=observed_source,
        provider="open_meteo",
        dataset_key="open_meteo_current",
        source_entity_type="weather_response",
        source_entity_id=location.location_id,
        payload={"rows": [{"kind": "observed"}]},
    )
    repository.record_source(
        source_record_key=forecast_source,
        provider="open_meteo",
        dataset_key="open_meteo_forecast",
        source_entity_type="weather_response",
        source_entity_id=location.location_id,
        payload={"rows": [{"kind": "forecast"}]},
    )
    repository.record_source(
        source_record_key=alert_old_source,
        provider="python-kma-api",
        dataset_key="kma_weather_alerts",
        source_entity_type="weather_response",
        source_entity_id=location.location_id,
        payload={"rows": [{"kind": "alert-old"}]},
    )
    repository.record_source(
        source_record_key=alert_new_source,
        provider="python-kma-api",
        dataset_key="kma_weather_alerts",
        source_entity_type="weather_response",
        source_entity_id=location.location_id,
        payload={"rows": [{"kind": "alert-new"}]},
    )
    now = datetime.now(UTC)
    alert_target = now - timedelta(hours=1)
    repository.upsert_values(
        [
            WeatherValue(
                location_id=location.location_id,
                provider="open_meteo",
                dataset_key="open_meteo_current",
                weather_domain="weather",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="TEMP",
                target_at=now - timedelta(minutes=10),
                known_at=now,
                value_number=Decimal("20"),
                source_record_key=observed_source,
            ),
            WeatherValue(
                location_id=location.location_id,
                provider="open_meteo",
                dataset_key="open_meteo_forecast",
                weather_domain="weather",
                forecast_style=ForecastStyle.SHORT,
                metric_key="TEMP",
                target_at=now + timedelta(hours=1),
                known_at=now + timedelta(seconds=1),
                value_number=Decimal("30"),
                source_record_key=forecast_source,
            ),
            WeatherValue(
                location_id=location.location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=alert_target,
                known_at=now - timedelta(minutes=10),
                value_text="이전 특보",
                severity="watch",
                payload={"stn_id": "108", "seq": "1", "areaCode": "fixture-area"},
                source_record_key=alert_old_source,
            ),
            WeatherValue(
                location_id=location.location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=alert_target,
                known_at=now - timedelta(minutes=1),
                value_text="최신 특보",
                severity="warning",
                payload={"stn_id": "108", "seq": "1", "areaCode": "fixture-area"},
                source_record_key=alert_new_source,
            ),
        ]
    )

    response = api_client.get(
        "/v1/weather/markers", params={"location_id": location.location_id}
    )
    assert response.status_code == 200
    temperature_rows = [
        row for row in response.json()["data"][0]["latest"] if row["metric_key"] == "TEMP"
    ]
    assert len(temperature_rows) == 1
    assert temperature_rows[0]["dataset_key"] == "open_meteo_current"
    assert temperature_rows[0]["forecast_style"] == "observed"
    assert temperature_rows[0]["value_number"] == 20.0
    assert [row["value_text"] for row in response.json()["data"][0]["alerts"]] == ["최신 특보"]


def test_marker_projection_hides_released_and_expired_alerts(api_client: TestClient) -> None:
    repository = api_client.app.state.repository
    suffix = uuid.uuid4().hex[:8]
    location_id = f"marker-alert-state-{suffix}"
    location = WeatherLocation(
        location_id=location_id,
        name="특보 상태 마커",
        latitude=37.52,
        longitude=127.02,
    )
    repository.create_location(location)
    now = datetime.now(UTC)
    source_keys = [f"marker-alert-state-{suffix}-{index}" for index in range(3)]
    for source_key in source_keys:
        repository.record_source(
            source_record_key=source_key,
            provider="python-kma-api",
            dataset_key="kma_weather_alerts",
            source_entity_type="weather_response",
            source_entity_id=location_id,
            payload={"rows": [{"source": source_key}]},
        )
    repository.upsert_values(
        [
            WeatherValue(
                location_id=location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now - timedelta(hours=2),
                known_at=now - timedelta(hours=2),
                value_text="호우주의보 발표",
                severity="watch",
                payload={"stn_id": "108", "seq": "1", "title": "호우주의보 발표"},
                source_record_key=source_keys[0],
            ),
            WeatherValue(
                location_id=location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now - timedelta(hours=1),
                known_at=now - timedelta(hours=1),
                value_text="호우주의보 해제",
                severity="watch",
                payload={"stn_id": "108", "seq": "2", "title": "호우주의보 해제"},
                source_record_key=source_keys[1],
            ),
            WeatherValue(
                location_id=location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now - timedelta(hours=3),
                known_at=now - timedelta(hours=3),
                valid_until=now - timedelta(minutes=1),
                value_text="강풍주의보 발표",
                severity="watch",
                payload={"stn_id": "108", "seq": "3", "title": "강풍주의보 발표"},
                source_record_key=source_keys[2],
            ),
        ]
    )
    response = api_client.get("/v1/weather/markers", params={"location_id": location_id})
    assert response.status_code == 200
    assert response.json()["data"][0]["alerts"] == []


def test_latest_projection_hides_released_alerts(api_client: TestClient) -> None:
    """The named latest endpoint follows the same alert state policy as markers."""
    repository = api_client.app.state.repository
    suffix = uuid.uuid4().hex[:8]
    location_id = f"latest-alert-state-{suffix}"
    location = WeatherLocation(
        location_id=location_id,
        name="최신 특보 상태",
        latitude=37.53,
        longitude=127.03,
    )
    repository.create_location(location)
    now = datetime.now(UTC)
    old_source = f"latest-alert-old-{suffix}"
    release_source = f"latest-alert-release-{suffix}"
    for source_key in (old_source, release_source):
        repository.record_source(
            source_record_key=source_key,
            provider="python-kma-api",
            dataset_key="kma_weather_alerts",
            source_entity_type="weather_response",
            source_entity_id=location_id,
            payload={"rows": [{"source": source_key}]},
        )
    repository.upsert_values(
        [
            WeatherValue(
                location_id=location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now - timedelta(hours=2),
                known_at=now - timedelta(hours=2),
                value_text="호우주의보 발표",
                payload={"stn_id": "108", "title": "호우주의보 발표"},
                source_record_key=old_source,
            ),
            WeatherValue(
                location_id=location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now - timedelta(hours=1),
                known_at=now - timedelta(hours=1),
                valid_until=now - timedelta(minutes=1),
                value_text="호우주의보 해제",
                payload={"stn_id": "108", "title": "호우주의보 해제"},
                source_record_key=release_source,
            ),
        ]
    )

    response = api_client.get(f"/v1/weather/locations/{location_id}/latest")

    assert response.status_code == 200
    assert [row for row in response.json()["data"] if row["metric_key"] == "ALERT"] == []


def test_forecast_route_excludes_alert_event_facts(api_client: TestClient) -> None:
    """Forecast consumers must receive weather values, not warning events."""
    repository = api_client.app.state.repository
    suffix = uuid.uuid4().hex[:8]
    location_id = f"forecast-alert-filter-{suffix}"
    repository.create_location(
        WeatherLocation(
            location_id=location_id,
            name="예보 특보 필터",
            latitude=37.54,
            longitude=127.04,
        )
    )
    now = datetime.now(UTC)
    weather_source = f"forecast-weather-{suffix}"
    alert_source = f"forecast-alert-{suffix}"
    for source_key, provider, dataset_key, payload in (
        (
            weather_source,
            "open_meteo",
            "open_meteo_forecast",
            {"rows": [{"metric": "TEMP"}]},
        ),
        (
            alert_source,
            "python-kma-api",
            "kma_weather_alerts",
            {"rows": [{"metric": "ALERT"}]},
        ),
    ):
        repository.record_source(
            source_record_key=source_key,
            provider=provider,
            dataset_key=dataset_key,
            source_entity_type="weather_response",
            source_entity_id=location_id,
            payload=payload,
        )
    repository.upsert_values(
        [
            WeatherValue(
                location_id=location_id,
                provider="open_meteo",
                dataset_key="open_meteo_forecast",
                weather_domain="weather",
                forecast_style=ForecastStyle.SHORT,
                metric_key="TEMP",
                target_at=now + timedelta(hours=1),
                value_number=Decimal("24"),
                source_record_key=weather_source,
            ),
            WeatherValue(
                location_id=location_id,
                provider="python-kma-api",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now,
                value_text="호우주의보 발표",
                payload={"stn_id": "108", "title": "호우주의보 발표"},
                source_record_key=alert_source,
            ),
        ]
    )

    response = api_client.get(f"/v1/weather/locations/{location_id}/forecast")

    assert response.status_code == 200
    rows = response.json()["data"]
    assert any(row["metric_key"] == "TEMP" for row in rows)
    assert all(row["metric_key"] != "ALERT" for row in rows)
    assert all(
        "alert" not in f"{row['dataset_key']} {row['weather_domain']}".lower()
        for row in rows
    )


def test_openapi_error_contract_matches_problem_handler(api_client: TestClient) -> None:
    schema = api_client.app.openapi()
    forecast_errors = schema["paths"]["/v1/weather/locations/{location_id}/forecast"]["get"][
        "responses"
    ]
    assert forecast_errors["422"]["content"]["application/problem+json"]["schema"] == {
        "$ref": "#/components/schemas/Problem"
    }
    admin_errors = schema["paths"]["/v1/admin/locations"]["post"]["responses"]
    assert "application/problem+json" in admin_errors["401"]["content"]
    assert "application/problem+json" in admin_errors["409"]["content"]
    assert "Problem" in schema["components"]["schemas"]
    assert schema["components"]["securitySchemes"]["AdminToken"] == {
        "type": "apiKey",
        "in": "header",
        "name": "x-admin-token",
        "description": "관리자 API token (server-side only)",
    }
    assert schema["paths"]["/v1/admin/locations"]["post"]["security"] == [{"AdminToken": []}]


def test_checked_in_openapi_matches_runtime(api_client: TestClient) -> None:
    checked_in = json.loads(
        Path(__file__).resolve().parents[1].joinpath("openapi.json").read_text()
    )
    assert api_client.app.openapi() == checked_in


def test_production_requires_admin_token(tmp_path) -> None:
    settings = WeatherSettings(
        environment="production", database_url=TEST_DATABASE_URL
    )
    try:
        create_app(settings, WeatherRepository(settings.database_url))
    except RuntimeError as exc:
        assert "ADMIN_TOKEN" in str(exc)
    else:
        raise AssertionError("production app must fail closed without admin token")


def test_production_rejects_weak_admin_token() -> None:
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url=TEST_DATABASE_URL,
        admin_token="change-this-token",
    )
    try:
        create_app(settings, WeatherRepository(settings.database_url))
    except RuntimeError as exc:
        assert "무작위" in str(exc)
    else:
        raise AssertionError("production app must reject weak admin tokens")


def test_provider_credential_admin_api_encrypts_and_redacts() -> None:
    encryption_key = SecretCipher.generate_key()
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        credential_encryption_key=encryption_key,
    )
    repository = WeatherRepository(settings.database_url)
    repository.create_schema()
    repository.delete_provider_credential("weatherapi")
    client = TestClient(create_app(settings, repository))
    secret = "weatherapi-admin-secret-1234"

    stored = client.put("/v1/admin/provider-credentials/weatherapi", json={"api_key": secret})
    assert stored.status_code == 200
    assert secret not in stored.text
    metadata = stored.json()["data"]
    assert metadata["provider"] == "weatherapi"
    assert metadata["configured"] is True
    assert metadata["source"] == "database"
    assert metadata["last4"] == "1234"
    assert metadata["fingerprint"] == f"sha256:{hashlib.sha256(secret.encode()).hexdigest()}"

    with repository.engine.connect() as connection:
        ciphertext = connection.execute(
            text(
                "SELECT ciphertext FROM weather_provider_credentials "
                "WHERE provider = 'weatherapi'"
            )
        ).scalar_one()
    assert secret not in ciphertext
    assert repository.get_provider_credential("weatherapi", settings.credential_cipher()) == secret

    listed = client.get("/v1/admin/provider-credentials")
    assert listed.status_code == 200
    listed_metadata = next(
        item for item in listed.json()["data"] if item["provider"] == "weatherapi"
    )
    assert listed_metadata == metadata
    assert secret not in listed.text

    deleted = client.delete("/v1/admin/provider-credentials/weatherapi")
    assert deleted.status_code == 200
    assert deleted.json()["data"] == {
        "provider": "weatherapi",
        "configured": False,
        "source": "none",
        "fingerprint": None,
        "last4": None,
        "updated_at": None,
    }


def test_provider_credential_environment_fallback_and_missing_encryption_key() -> None:
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        weatherapi_api_key="environment-secret",
    )
    repository = WeatherRepository(settings.database_url)
    repository.create_schema()
    repository.delete_provider_credential("weatherapi")
    client = TestClient(create_app(settings, repository))

    listed = client.get("/v1/admin/provider-credentials")
    assert listed.status_code == 200
    metadata = next(item for item in listed.json()["data"] if item["provider"] == "weatherapi")
    assert metadata["configured"] is True
    assert metadata["source"] == "environment"
    assert metadata["last4"] == "cret"
    assert "environment-secret" not in listed.text

    short_settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        weatherapi_api_key="abc",
    )
    short_client = TestClient(create_app(short_settings, repository))
    short_metadata = next(
        item
        for item in short_client.get("/v1/admin/provider-credentials").json()["data"]
        if item["provider"] == "weatherapi"
    )
    assert short_metadata["configured"] is True
    assert short_metadata["last4"] is None

    missing_key_settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
    )
    missing_key_client = TestClient(create_app(missing_key_settings, repository))
    response = missing_key_client.put(
        "/v1/admin/provider-credentials/weatherapi", json={"api_key": "must-not-persist"}
    )
    assert response.status_code == 503
    assert response.json()["code"] == "SECRET_KEY_MISSING"
    assert "must-not-persist" not in response.text
    assert repository.get_provider_credential_metadata("weatherapi") is None


def test_provider_credential_rejects_short_key() -> None:
    encryption_key = SecretCipher.generate_key()
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        credential_encryption_key=encryption_key,
    )
    repository = WeatherRepository(settings.database_url)
    repository.create_schema()
    repository.delete_provider_credential("weatherapi")
    client = TestClient(create_app(settings, repository))
    response = client.put(
        "/v1/admin/provider-credentials/weatherapi", json={"api_key": "abcd"}
    )
    assert response.status_code == 422
    assert repository.get_provider_credential_metadata("weatherapi") is None


def test_admin_session_revocation_is_durable_and_token_free() -> None:
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
    )
    repository = WeatherRepository(settings.database_url)
    repository.create_schema()
    client = TestClient(create_app(settings, repository))
    session = "opaque-session-value.for-test"

    revoked = client.post("/v1/admin/session-revocations/revoke", json={"session": session})
    assert revoked.status_code == 200
    assert session not in revoked.text
    checked = client.post("/v1/admin/session-revocations/check", json={"session": session})
    assert checked.status_code == 200
    assert checked.json() == {"revoked": True}
    other = client.post(
        "/v1/admin/session-revocations/check", json={"session": "another-session"}
    )
    assert other.status_code == 200
    assert other.json() == {"revoked": False}


def test_admin_login_rate_limit_bucket_is_shared_and_resettable() -> None:
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
    )
    repository = WeatherRepository(settings.database_url)
    repository.create_schema()
    client = TestClient(create_app(settings, repository))
    bucket = "a" * 64
    payload = {"bucket_hash": bucket}
    assert client.post("/v1/admin/login-rate-limit/success", json=payload).status_code == 200
    for _ in range(4):
        response = client.post("/v1/admin/login-rate-limit/failure", json=payload)
        assert response.status_code == 200
        assert response.json()["allowed"] is True
    fifth = client.post("/v1/admin/login-rate-limit/failure", json=payload)
    assert fifth.status_code == 200
    assert fifth.json()["allowed"] is False
    blocked = client.post("/v1/admin/login-rate-limit/check", json=payload)
    assert blocked.status_code == 200
    assert blocked.json()["allowed"] is False
    assert client.post(
        "/v1/admin/login-rate-limit/success", json=payload
    ).json() == {"cleared": True}
    allowed = client.post("/v1/admin/login-rate-limit/check", json=payload)
    assert allowed.status_code == 200
    assert allowed.json() == {"allowed": True, "retry_after": None}


def test_postgresql_repository_is_visible_to_testclient() -> None:
    settings = WeatherSettings(environment="development", database_url=TEST_DATABASE_URL)
    repository = WeatherRepository(settings.database_url)
    repository.create_schema()
    response = create_app(settings, repository).state.repository.list_locations()
    assert response == []
    client = TestClient(create_app(settings, repository))
    assert client.get("/v1/weather/locations").status_code == 200


def test_revisions_are_deduped_for_public_latest(tmp_path) -> None:
    settings = WeatherSettings(
        environment="development", database_url=TEST_DATABASE_URL
    )
    repo = WeatherRepository(settings.database_url)
    repo.create_schema()
    repo.upsert_location(
        WeatherLocation(location_id="x", name="X", latitude=37, longitude=127, nx=1, ny=1)
    )
    # latest의 과거 대상 선택과6시간 보존 안에서 revision만 비교한다.
    now = datetime.now(UTC)
    common = dict(
        location_id="x",
        provider="python-kma-api",
        dataset_key="kma_short_forecast",
        weather_domain="kma_short_forecast",
        forecast_style=ForecastStyle.SHORT,
        metric_key="TMP",
        issued_at=now - timedelta(hours=2),
        valid_at=now - timedelta(hours=1),
        target_at=now - timedelta(hours=1),
    )
    first = WeatherValue(
        **common, value_number=Decimal("1"), payload={"v": 1}, source_record_key="sr-1"
    )
    second = WeatherValue(
        **common, value_number=Decimal("2"), payload={"v": 2}, source_record_key="sr-2"
    )
    repo.record_source(
        source_record_key="sr-1",
        provider="python-kma-api",
        dataset_key="kma_short_forecast",
        source_entity_type="weather_response",
        source_entity_id="x",
        payload={"rows": [1]},
    )
    repo.record_source(
        source_record_key="sr-2",
        provider="python-kma-api",
        dataset_key="kma_short_forecast",
        source_entity_type="weather_response",
        source_entity_id="x",
        payload={"rows": [2]},
    )
    repo.upsert_values([first, second])
    assert len(repo.latest_values("x")) == 1
    assert repo.latest_values("x")[0].value_number == Decimal("2")
    assert len(repo.timeline("x", include_revisions=True)) == 2


def test_admin_run_sources_exposes_redacted_lineage(api_client: TestClient) -> None:
    repo = api_client.app.state.repository
    run = repo.start_sync_run(provider="p", dataset_key="d", locations_total=1)
    repo.ingest_batch(
        source_records=[
            {
                "source_record_key": "run-source",
                "provider": "p",
                "dataset_key": "d",
                "source_entity_type": "weather_response",
                "source_entity_id": "grid:1:1",
                "payload": {
                    "rows": [{"TMP": "1"}],
                    "response_metadata": {
                        "endpoint": "/x",
                        "request_url": "https://example.test?serviceKey=URLSECRET",
                        "request_params": {"apiKey": "SECRET", "nested": {"token": "SECRET2"}},
                    },
                },
                "run_id": run.run_id,
            }
        ]
    )
    response = api_client.get(f"/v1/admin/sync-runs/{run.run_id}/sources")
    assert response.status_code == 200
    source = response.json()["data"][0]
    assert source["source_record_key"] == "run-source"
    assert source["row_count"] == 1
    assert "rows" not in source
    assert source["response_metadata"]["request_params"] == {
        "apiKey": "[REDACTED]",
        "nested": {"token": "[REDACTED]"},
    }
    assert source["response_metadata"]["request_url"] == (
        "https://example.test?serviceKey=[REDACTED]"
    )


def test_admin_run_sources_reads_metadata_in_one_statement_without_raw_rows(
    api_client: TestClient,
) -> None:
    """원천이 많은 run도 원천 표를 한 번만 읽고, 원문 rows 전체를 가져오지 않는다.

    예전에는 키마다 threadpool·세션·원문 JSON 전체를 따로 읽었다(원천 수만큼 왕복).
    """
    from sqlalchemy import event

    repo = api_client.app.state.repository
    run = repo.start_sync_run(provider="p", dataset_key="d", locations_total=6)
    big_rows = [{"TMP": str(index), "pad": "x" * 200} for index in range(2000)]
    payloads = {
        "src-0": {"rows": big_rows, "response_metadata": {"endpoint": "/a", "token": "S0"}},
        "src-1": {"rows": [], "response_metadata": {"endpoint": "/b"}},
        "src-2": {"rows": {"not": "a list"}, "response_metadata": {"endpoint": "/c"}},
        "src-3": {"rows": [1, 2, 3]},
        "src-4": {"rows": [1], "response_metadata": None},
        "src-5": {"response_metadata": {"request_params": {"apiKey": "S5"}}},
    }
    repo.ingest_batch(
        source_records=[
            {
                "source_record_key": key,
                "provider": "p",
                "dataset_key": "d",
                "source_entity_type": "weather_response",
                "source_entity_id": key,
                "payload": payload,
                "run_id": run.run_id,
            }
            for key, payload in payloads.items()
        ]
    )
    statements: list[str] = []

    def before(_conn, _cursor, statement, _params, _context, _many):  # noqa: ANN001
        if "weather_source_records" in statement:
            statements.append(statement)

    event.listen(repo.engine, "before_cursor_execute", before)
    try:
        response = api_client.get(f"/v1/admin/sync-runs/{run.run_id}/sources")
    finally:
        event.remove(repo.engine, "before_cursor_execute", before)
    assert response.status_code == 200, response.text
    assert len(statements) == 1, statements  # 원천 수(6)와 무관하게 한 문장
    # payload 열 전체를 SELECT하지 않고 rows 길이·metadata만 DB에서 뽑는다.
    assert "weather_source_records.payload ->" in statements[0]
    assert not re.search(r"weather_source_records\.payload\s*(,|\bAS\b|$)", statements[0], re.M)
    data = {item["source_record_key"]: item for item in response.json()["data"]}
    assert list(data) == sorted(payloads)  # 기존 키 순서 유지
    assert {key: item["row_count"] for key, item in data.items()} == {
        "src-0": 2000, "src-1": 0, "src-2": None, "src-3": 3, "src-4": 1, "src-5": None,
    }
    assert data["src-0"]["response_metadata"] == {"endpoint": "/a", "token": "[REDACTED]"}
    assert data["src-3"]["response_metadata"] == {}
    assert data["src-4"]["response_metadata"] == {}  # JSON null도 빈 메타(예전엔 500)
    assert data["src-5"]["response_metadata"] == {"request_params": {"apiKey": "[REDACTED]"}}
    assert all("rows" not in item for item in data.values())


def test_location_list_reports_total_for_pagination(api_client: TestClient) -> None:
    repository = api_client.app.state.repository
    for index in range(101):
        repository.upsert_location(
            WeatherLocation(
                location_id=f"location-{index}",
                name=f"Location {index:03d}",
                latitude=37,
                longitude=127,
                nx=1,
                ny=1,
            )
        )
    first = api_client.get("/v1/weather/locations?limit=100")
    second = api_client.get("/v1/weather/locations?limit=100&offset=100")
    assert first.status_code == 200 and len(first.json()["data"]) == 100
    assert first.json()["meta"]["page"]["total"] == 101
    assert len(second.json()["data"]) == 1


_OBSERVED_METRICS = ("TMP", "REH", "WSD", "PCP")
_FORECAST_METRICS = ("TMP", "REH", "WSD", "PCP", "SKY", "PTY", "POP", "WAV")


def _seed_bundle_location(
    repository,
    location_id: str,
    *,
    now: datetime,
    observation_hours: int = 72,
    alert_age_hours: int | None = None,
    alert_valid_until: datetime | None = None,
    observed_metrics: int = 1,
    forecast_metrics: int = 1,
) -> None:
    """Seed one location shaped like production: dense observations + a warning."""
    repository.upsert_location(
        WeatherLocation(
            location_id=location_id,
            name=location_id,
            latitude=37.5,
            longitude=127.0,
            nx=60,
            ny=127,
        )
    )
    repository.record_source(
        source_record_key=f"{location_id}-source",
        provider="p",
        dataset_key="d",
        source_entity_type="weather_response",
        source_entity_id=location_id,
        payload={"rows": []},
    )
    # Row counts must exceed the per-location caps, or the caps never bite and
    # the assertions below pass whatever the implementation does.
    observed = _OBSERVED_METRICS[:observed_metrics]
    forecast = _FORECAST_METRICS[:forecast_metrics]
    values: list[WeatherValue] = []
    for hour in range(observation_hours):
        for metric in observed:
            values.append(
                WeatherValue(
                    location_id=location_id,
                    provider="p",
                    dataset_key="d",
                    weather_domain="weather",
                    forecast_style=ForecastStyle.OBSERVED,
                    metric_key=metric,
                    target_at=now - timedelta(hours=hour),
                    value_number=Decimal("1"),
                    source_record_key=f"{location_id}-source",
                )
            )
    # A forecast horizon reaching three days out, one row per hour per metric.
    for hour in range(1, 73):
        for metric in forecast:
            values.append(
                WeatherValue(
                    location_id=location_id,
                    provider="p",
                    dataset_key="d",
                    weather_domain="weather",
                    forecast_style=ForecastStyle.SHORT,
                    metric_key=metric,
                    target_at=now + timedelta(hours=hour),
                    value_number=Decimal("2"),
                    source_record_key=f"{location_id}-source",
                )
            )
    if alert_age_hours is not None:
        # A source record is immutable per (provider, dataset_key), so the
        # warning feed needs its own key.
        repository.record_source(
            source_record_key=f"{location_id}-alert-source",
            provider="p",
            dataset_key="kma_weather_alerts",
            source_entity_type="weather_response",
            source_entity_id=location_id,
            payload={"rows": []},
        )
        values.append(
            WeatherValue(
                location_id=location_id,
                provider="p",
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                target_at=now - timedelta(hours=alert_age_hours),
                valid_until=alert_valid_until,
                value_text="호우경보 발표",
                source_record_key=f"{location_id}-alert-source",
            )
        )
    repository.upsert_values(values)


def test_nearby_keeps_active_warnings_at_every_limit(api_client: TestClient) -> None:
    """A warning must not fall out of the bundle as observations pile up behind it.

    KMA warnings are OBSERVED rows whose ``target_at`` is the announcement
    time, so a shared current-value cap hides them once enough newer
    observations exist -- which is precisely when a map still needs the badge.
    """
    repository = api_client.app.state.repository
    now = datetime.now(UTC)
    for index in range(20):
        # 4 metrics x 24 h = 96 observations newer than the warning, so a
        # shared cap of 75 (limit=20) pushes the warning out of the response.
        _seed_bundle_location(
            repository,
            f"warned-{index:02d}",
            now=now,
            alert_age_hours=24,
            observed_metrics=4,
        )
    for limit in (1, 5, 20, 100):
        response = api_client.get(
            "/v1/weather/nearby",
            params={"lat": 37.5, "lon": 127.0, "radius_km": 50, "limit": limit},
        )
        assert response.status_code == 200
        payload = response.json()["data"]
        assert payload, f"limit={limit} returned no locations"
        for row in payload:
            assert row["alerts"], (
                f"limit={limit}: active warning dropped for {row['location_id']} "
                f"(bundle={response.json()['meta']['bundle']})"
            )


def test_nearby_forecast_keeps_the_near_term_when_the_budget_shrinks(
    api_client: TestClient,
) -> None:
    """A smaller cap must shorten the horizon from its far end, not its near end."""
    repository = api_client.app.state.repository
    now = datetime.now(UTC)
    for index in range(20):
        # Past rows (200 h x 4 metrics = 800) must exceed the forecast cap of
        # 125, or an ascending read without the ``from_at`` anchor still lands
        # on the future and the assertion below cannot see the difference.
        _seed_bundle_location(
            repository,
            f"horizon-{index:02d}",
            now=now,
            observation_hours=200,
            observed_metrics=4,
            forecast_metrics=8,
        )

    def earliest_forecast(limit: int) -> datetime:
        response = api_client.get(
            "/v1/weather/nearby",
            params={"lat": 37.5, "lon": 127.0, "radius_km": 50, "limit": limit},
        )
        assert response.status_code == 200
        forecast = response.json()["data"][0]["forecast"]
        assert forecast, f"limit={limit} returned an empty forecast"
        return min(
            datetime.fromisoformat(row["target_at"].replace("Z", "+00:00"))
            for row in forecast
        )

    wide = earliest_forecast(20)
    narrow = earliest_forecast(1)
    # A newest-first cap pushes the earliest row days into the future; dropping
    # the window anchor fills the cap with months-old observations instead, so
    # bound the answer on both sides.
    for label, earliest in (("wide", wide), ("narrow", narrow)):
        assert earliest >= now - timedelta(hours=1), (
            f"{label} request reaches back to {earliest}, now={now}"
        )
        assert earliest - now < timedelta(hours=3), (
            f"{label} request starts at {earliest}, now={now}"
        )


def test_nearby_row_budget_actually_shrinks_the_body(api_client: TestClient) -> None:
    """The budget must bound the payload, not merely report a smaller number.

    Asserting only ``meta.bundle`` passed even when the repository ignored the
    cap entirely, which is the regression that reintroduces the 504.
    """
    repository = api_client.app.state.repository
    now = datetime.now(UTC)
    for index in range(20):
        _seed_bundle_location(
            repository,
            f"budget-{index:02d}",
            now=now,
            observed_metrics=4 if index == 0 else 1,
            forecast_metrics=8 if index == 0 else 1,
        )

    def rows_per_location(limit: int) -> tuple[int, dict]:
        response = api_client.get(
            "/v1/weather/nearby",
            params={"lat": 37.5, "lon": 127.0, "radius_km": 50, "limit": limit},
        )
        assert response.status_code == 200
        body = response.json()
        first = body["data"][0]
        return len(first["latest"]) + len(first["forecast"]), body["meta"]["bundle"]

    narrow_rows, narrow_bundle = rows_per_location(1)
    wide_rows, wide_bundle = rows_per_location(20)

    assert narrow_bundle == {"latest_per_location": 200, "forecast_per_location": 500}
    assert wide_bundle == {"latest_per_location": 75, "forecast_per_location": 125}
    # The reported caps must be visible in the body itself.
    assert wide_rows < narrow_rows, (
        f"budget reported but not applied: narrow={narrow_rows} wide={wide_rows}"
    )
    assert wide_rows <= 75 + 125


def test_nearby_row_budget_math_is_clamped() -> None:
    from kortravelweather_api.routers.weather import _per_location_rows

    assert _per_location_rows(0, budget=1500, ceiling=200, floor=60) == 200
    assert _per_location_rows(1, budget=1500, ceiling=200, floor=60) == 200
    assert _per_location_rows(20, budget=1500, ceiling=200, floor=60) == 75
    assert _per_location_rows(100, budget=1500, ceiling=200, floor=60) == 60
    assert _per_location_rows(100, budget=2500, ceiling=500, floor=25) == 25
    assert _per_location_rows(10, budget=2500, ceiling=500, floor=25) == 250


def test_alert_values_many_reads_only_warnings_within_the_active_window(
    api_client: TestClient,
) -> None:
    """The dedicated read must be selective, not just "the newest 20 rows".

    Dropping the ``alerts_only`` predicate makes it return temperature rows,
    and dropping the window makes it walk a location's whole projection slice
    to answer nothing -- the scan this index exists to prevent.
    """
    repository = api_client.app.state.repository
    now = datetime.now(UTC)
    _seed_bundle_location(
        repository, "alerting", now=now, observed_metrics=4, alert_age_hours=24
    )
    _seed_bundle_location(repository, "quiet", now=now, observed_metrics=4)
    _seed_bundle_location(
        repository, "stale-alert", now=now, observed_metrics=4, alert_age_hours=24 * 10
    )
    # An announcement that carries an explicit end time stays active for as long
    # as that end time says -- heat and typhoon advisories routinely run past
    # the max age, which only bounds announcements with no end time at all.
    _seed_bundle_location(
        repository,
        "long-alert",
        now=now,
        observed_metrics=4,
        alert_age_hours=24 * 5,
        alert_valid_until=now + timedelta(days=2),
    )

    result = repository.alert_values_many(
        ["alerting", "quiet", "stale-alert", "long-alert"],
        limit_per_location=20,
        now=now,
    )

    assert [row.metric_key for row in result["alerting"]] == ["ALERT"]
    # A location with no warning must come back empty, not with its newest rows.
    assert result["quiet"] == []
    # No end time and older than the max age: the reducer would drop it anyway.
    assert result["stale-alert"] == []
    # Still valid, so it must survive however old the announcement is.
    assert [row.metric_key for row in result["long-alert"]] == ["ALERT"]


def test_current_value_read_rejects_contradictory_alert_flags(
    api_client: TestClient,
) -> None:
    """Asking to exclude and to isolate warnings at once must not pick one.

    The branch answers ``alerts_only`` when both are set, so a caller that
    asked for "no warnings" would silently receive nothing but warnings.
    """
    repository = api_client.app.state.repository
    with (
        repository._session_factory() as session,  # noqa: SLF001
        pytest.raises(ValueError, match="함께 쓸 수 없습니다"),
    ):
        repository._current_value_models_many(  # noqa: SLF001
            session,
            ["anything"],
            limit_per_location=1,
            prefer_current=False,
            exclude_alerts=True,
            alerts_only=True,
        )


def test_nearby_does_not_promote_ordinary_rows_to_warnings(
    api_client: TestClient,
) -> None:
    """A location without a warning must report none, whatever the read returns."""
    repository = api_client.app.state.repository
    now = datetime.now(UTC)
    for index in range(20):
        _seed_bundle_location(
            repository, f"quiet-{index:02d}", now=now, observed_metrics=4
        )
    response = api_client.get(
        "/v1/weather/nearby",
        params={"lat": 37.5, "lon": 127.0, "radius_km": 50, "limit": 100},
    )
    assert response.status_code == 200
    for row in response.json()["data"]:
        assert row["alerts"] == [], f"{row['location_id']} invented a warning"


def test_markers_and_nearby_agree_about_a_long_lived_warning(
    api_client: TestClient,
) -> None:
    """The badge and the bundle must never contradict each other.

    The map draws its badge from /markers and opens the detail from /nearby.
    When the two reads bound warnings differently, a user sees a warning badge
    on a marker whose bundle reports no warning at all.
    """
    repository = api_client.app.state.repository
    now = datetime.now(UTC)
    _seed_bundle_location(
        repository,
        "typhoon",
        now=now,
        observed_metrics=4,
        alert_age_hours=24 * 5,
        alert_valid_until=now + timedelta(days=2),
    )

    markers = api_client.get("/v1/weather/markers", params={"location_id": "typhoon"})
    assert markers.status_code == 200
    marker_alerts = [row["metric_key"] for row in markers.json()["data"][0]["alerts"]]

    nearby = api_client.get(
        "/v1/weather/nearby",
        params={"lat": 37.5, "lon": 127.0, "radius_km": 50, "limit": 100},
    )
    assert nearby.status_code == 200
    bundle = next(
        row for row in nearby.json()["data"] if row["location_id"] == "typhoon"
    )
    nearby_alerts = [row["metric_key"] for row in bundle["alerts"]]

    resolved = api_client.get(
        "/v1/weather/resolve", params={"lat": 37.5, "lon": 127.0, "radius_km": 50}
    )
    assert resolved.status_code == 200
    resolve_alerts = [row["metric_key"] for row in resolved.json()["data"]["alerts"]]

    assert marker_alerts == ["ALERT"]
    assert nearby_alerts == marker_alerts, (
        f"/markers says {marker_alerts} but /nearby says {nearby_alerts}"
    )
    assert resolve_alerts == marker_alerts, (
        f"/markers says {marker_alerts} but /resolve says {resolve_alerts}"
    )


def test_validation_and_prewarm_keep_public_contract() -> None:
    settings = WeatherSettings(
        _env_file=None, environment="development", database_url=TEST_DATABASE_URL
    )
    app = create_app(settings, repository=Mock())
    api_client = TestClient(app)

    @app.post("/validation-check")
    async def check(items: list[int]) -> list[int]:
        return items

    response = api_client.post("/validation-check", json=["private-marker"])
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"
    error = response.json()["errors"][0]
    assert error["loc"] == ["body", "0"]
    assert set(error) == {"loc", "msg", "type"}
    assert "private-marker" not in response.text

    app.state.prewarm.status = "running"
    assert api_client.get("/health").json()["service"] == "kor-travel-weather"
    ready = api_client.get("/ready")
    assert ready.status_code == 503
    assert ready.headers["retry-after"] == "1"
    assert ready.headers["cache-control"] == "no-store"
