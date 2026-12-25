from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.sync_freshness import ScheduledDataset, SyncFreshness
from kortravelweather_api.app import create_app

from kortravelweather import metrics
from kortravelweather.settings import WeatherSettings


def _settings(token: str) -> WeatherSettings:
    return WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token="a" * 32,
        metrics_token=token,
    )


def test_metrics_header_contract() -> None:
    token = "m" * 16
    client = TestClient(create_app(_settings(token), repository=object()))
    for headers in (
        [(b"authorization", b"Bearer \xff")],
        [(b"x-metrics-token", token.encode())],
        [],
        [(b"authorization", b"Bearer " + token.encode()), (b"authorization", b"Bearer wrong")],
    ):
        response = client.get("/metrics", headers=headers)
        assert response.status_code == 401
        assert response.headers["www-authenticate"] == "Bearer"
        assert response.headers["cache-control"] == "no-store, private"
    assert client.get("/metrics", headers={"authorization": f"Bearer {token}"}).status_code == 200


def test_production_serves_the_schema_but_no_document_page() -> None:
    client = TestClient(create_app(_settings("m" * 16), repository=object()))
    assert client.get("/openapi.json").status_code == 200
    for path in ("/docs", "/redoc", "/docs/oauth2-redirect"):
        assert client.get(path).status_code == 404, path


@pytest.mark.parametrize("token", ["a" * 16 + "é", "m" * 16 + " x"])
def test_metrics_invalid_configuration_is_rejected(token: str) -> None:
    with pytest.raises(ValueError) as exc:
        create_app(_settings(token), repository=object())
    assert token not in str(exc.value)


def test_freshness_is_per_scrape_and_uses_closed_labels() -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    start = now - timedelta(hours=1)
    key = ("unknown-provider-test", "unknown-dataset-test")
    scheduled = ScheduledDataset(*key, 600)
    row = SyncFreshness(*key, now - timedelta(seconds=25), None, start)

    def scrape() -> bytes:
        return metrics.sync_freshness_exposition(
            [scheduled], [row], now=now, window_start=start, observed_since=start
        ) + metrics.sync_failing_exposition([(*key, "failed", "unknown-raw-failure")])

    payload = scrape()
    assert payload == scrape()
    assert b"ktw_sync_last_success_age_seconds{" in payload
    assert b"ktw_sync_failing{" in payload
    assert b"unknown-provider-test" not in payload
    assert b"unknown-dataset-test" not in payload
    assert b"unknown-raw-failure" not in payload
