"""PostgreSQL·ASGI에서 실제 외부 키 발급, 판정, 사용량과 폐기를 검증한다."""

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from kortravelweather_api.app import create_app
from kortravelweather_api.auth import ADMIN_TOKEN_HEADER, SERVICE_READ_TOKEN_HEADER
from kortravelweather_api.external_keys import POLICY
from kortravelweather_api.roles import ADMIN_ROLES_HEADER
from sqlalchemy import text

from kortravelweather.settings import WeatherSettings

KEYS = "/v1/admin/public-api-keys"
READ = "/v1/weather/locations"
ADMIN = {
    ADMIN_TOKEN_HEADER: "fixture-admin",
    ADMIN_ROLES_HEADER: "admin",
    "x-kor-travel-weather-actor": "issuer",
}
BODY = {"label": "fixture", "per_minute": 10, "per_day": 100}
SITE = "https://browser.example"


@pytest.fixture
def client(repository, weather_test_database_url):
    with repository.engine.begin() as conn:
        conn.exec_driver_sql(
            "TRUNCATE weather_public_api_keys, weather_public_api_keys_counters, "
            "weather_public_api_keys_usage, weather_admin_audit_events"
        )
    settings = WeatherSettings(
        environment="development",
        database_url=weather_test_database_url,
        admin_token="fixture-admin",
        service_read_token="fixture-service",
        service_read_token_next="next-service",
    )
    with TestClient(create_app(settings, repository)) as http:
        yield http


def issue(client, **options):
    response = client.post(KEYS, headers=ADMIN, json=BODY | options)
    assert response.status_code == 201
    assert "no-store" in response.headers["cache-control"]
    data = response.json()["data"]
    return data["api_key"], KEYS + "/" + data["item"]["id"]


def test_server_key_lifecycle(client, repository):
    key, path = issue(client, per_minute=1)
    headers = {POLICY.header: key}
    assert client.get(READ).status_code == 401
    assert client.get(READ, params={"key": key}).status_code == 403
    result = client.get(READ, headers=headers)
    assert result.status_code == 200 and "no-store" in result.headers["cache-control"]
    limited = client.head(READ, headers=headers)
    assert limited.status_code == 429 and int(limited.headers["retry-after"]) > 0
    assert client.portal.call(client.app.state.public_keys.flush)
    rows = client.get(path + "/usage", headers=ADMIN).json()["data"]
    assert [(r["operation"], r["requests"], r["limited"]) for r in rows] == [(READ, 1, 1)]
    assert client.patch(path, headers=ADMIN, json={"per_minute": 4}).status_code == 200
    assert client.head(READ, headers=headers).status_code == 200
    assert client.patch(path, headers=ADMIN, json={"sites": [SITE]}).status_code == 422
    assert client.delete(path, headers=ADMIN).status_code == 200
    assert client.get(READ, headers=headers).status_code == 401
    assert client.patch(path, headers=ADMIN, json={"per_day": 2}).status_code == 409
    listing = client.get(KEYS, headers=ADMIN)
    assert key not in listing.text and "key_hash" not in listing.text
    assert listing.json()["data"][0]["status"] == "revoked"
    with repository.engine.connect() as conn:
        events = conn.execute(
            text("SELECT action, actor, payload FROM weather_admin_audit_events ORDER BY id")
        ).all()
        assert [row.action for row in events] == [
            "public_api_key.issue",
            "public_api_key.update",
            "public_api_key.revoke",
        ]
        assert all(row.actor == "issuer" for row in events)
        assert key not in str(events)


def test_browser_key_site_and_mixed_credentials(client):
    key, path = issue(client, sites=[SITE])
    url = READ + "?key=" + key
    assert client.get(url).status_code == 403
    assert client.get(url, headers={"Origin": SITE + ".evil"}).status_code == 403
    assert client.get(url, headers={"Origin": SITE}).status_code == 200
    assert client.head(url, headers={"Referer": SITE + "/map"}).status_code == 200
    assert client.get(url + "&key=", headers={"Origin": SITE}).status_code == 401
    assert client.get(url, headers={"Origin": SITE, POLICY.header: key}).status_code == 401
    assert client.get(url, headers={"Origin": SITE, **ADMIN}).status_code == 401
    assert (
        client.get(url, headers={"Origin": SITE, SERVICE_READ_TOKEN_HEADER: "bad"}).status_code
        == 401
    )
    assert client.get(READ + "/?key=" + key, follow_redirects=False).status_code == 403
    assert client.patch(path, headers=ADMIN, json={"sites": ["https://new.example"]}).is_success
    assert client.get(url, headers={"Origin": SITE}).status_code == 403


def test_internal_auth_and_routes(client):
    key, _ = issue(client)
    for token in ("fixture-service", "next-service"):
        assert client.get(READ, headers={SERVICE_READ_TOKEN_HEADER: token}).is_success
    assert client.get(READ, headers=ADMIN | {ADMIN_ROLES_HEADER: "viewer"}).is_success
    assert client.get(READ, headers={ADMIN_ROLES_HEADER: "admin"}).status_code == 401
    assert client.get(READ, headers={SERVICE_READ_TOKEN_HEADER: "wrong"}).status_code == 401
    assert client.get(READ, headers=[(POLICY.header, key)] * 2).status_code == 401
    assert (
        client.get(
            READ, headers={POLICY.header: key, SERVICE_READ_TOKEN_HEADER: "fixture-service"}
        ).status_code
        == 401
    )
    assert client.get(KEYS, headers=ADMIN | {ADMIN_ROLES_HEADER: "operator"}).status_code == 403
    assert (
        client.post(KEYS, headers=ADMIN | {ADMIN_ROLES_HEADER: "viewer"}, json=BODY).status_code
        == 403
    )
    for path in (KEYS, "/v1/admin/locations", "/v1/service/weather/markers", "/metrics"):
        assert client.get(path, headers={POLICY.header: key}).status_code == 403
        assert client.get(path, headers=ADMIN, params={"key": key}).status_code == 403
    assert client.post(READ, headers={POLICY.header: key}).status_code == 403
    schema = client.app.openapi()["paths"]
    assert {path for path in schema if path.startswith("/v1/weather/")} == POLICY.paths
    for path in POLICY.paths:
        for method in ("GET", "HEAD"):
            assert (
                client.request(method, path.replace("{location_id}", "sample")).status_code == 401
            )


def test_bad_issuance_does_not_create_keys(client):
    for field in (
        {"scopes": ["public:other"]},
        {"scopes": ["admin"]},
        {"per_day": 0},
        {"expires_at": (datetime.now(UTC) - timedelta(hours=1)).isoformat()},
    ):
        assert client.post(KEYS, headers=ADMIN, json=BODY | field).status_code == 422
    assert not client.get(KEYS, headers=ADMIN).json()["data"]
