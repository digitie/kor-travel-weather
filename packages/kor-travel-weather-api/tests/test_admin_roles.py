"""관리자 역할 가드 행렬: viewer ⊂ operator ⊂ admin, production fail-closed."""

from __future__ import annotations

import os

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.secrets import SecretCipher
from kortravelweather_api.app import create_app
from kortravelweather_api.roles import ADMIN_ROLES_HEADER, expand_roles, parse_roles
from sqlalchemy import text

from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)
ADMIN_TOKEN = "roles-admin-token-0123456789abcdef"


def _client(*, production: bool) -> TestClient:
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        admin_token=ADMIN_TOKEN,
        credential_encryption_key=SecretCipher.generate_key(),
    )
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    with repository.engine.begin() as connection:
        connection.execute(text(
            "TRUNCATE weather_provider_credentials, weather_admin_auth_events, "
            "weather_admin_audit_events RESTART IDENTITY"
        ))
    app = create_app(settings, repository)
    if production:
        # 가드는 요청마다 app.state.settings를 읽는다. 앱 생성 뒤 production 판정만 바꾼다.
        app.state.settings = settings.model_copy(update={"environment": "production"})
    client = TestClient(app)
    client.headers["x-admin-token"] = ADMIN_TOKEN
    return client


LOCATION = {"location_id": "roles-seoul", "name": "서울", "latitude": 37.5, "longitude": 127.0}

# (method, path, body, 최소 역할). None은 역할 없이 token만 요구하는 서버 내부 경로다.
MATRIX = [
    ("get", "/v1/admin/locations", None, "viewer"),
    ("get", "/v1/admin/providers", None, "viewer"),
    ("get", "/v1/admin/provider-credentials", None, "viewer"),
    ("get", "/v1/admin/sync-runs", None, "viewer"),
    ("get", "/v1/admin/settings", None, "viewer"),
    ("get", "/v1/admin/me", None, "viewer"),
    ("post", "/v1/admin/locations", LOCATION, "operator"),
    ("patch", "/v1/admin/locations/roles-missing", {"enabled": False}, "operator"),
    ("put", "/v1/admin/provider-credentials/weatherapi", {"api_key": "roles-secret-0001"},
     "admin"),
    ("delete", "/v1/admin/provider-credentials/weatherapi", None, "admin"),
    ("patch", "/v1/admin/settings", {"provider_keys": {"weatherapi": None}}, "admin"),
    ("get", "/v1/admin/auth-events", None, "admin"),
]
ROLES = ("viewer", "operator", "admin")


def _call(client: TestClient, method: str, path: str, body: object, roles: str | None):
    headers = {ADMIN_ROLES_HEADER: roles} if roles is not None else {}
    kwargs = {"json": body} if body is not None else {}
    return getattr(client, method)(path, headers=headers, **kwargs)


@pytest.mark.parametrize(("method", "path", "body", "minimum"), MATRIX)
def test_admin_route_role_matrix(method, path, body, minimum) -> None:
    client = _client(production=True)
    for role in ROLES:
        response = _call(client, method, path, body, role)
        allowed = ROLES.index(role) >= ROLES.index(minimum)
        if allowed:
            assert response.status_code not in {401, 403}, (role, response.text)
        else:
            assert response.status_code == 403, (role, response.text)
    # production: header가 없거나 틀리면 fail-closed.
    for roles in (None, "", "root", "viewer,root", "x" * 200):
        assert _call(client, method, path, body, roles).status_code == 403
    # token이 틀리면 역할과 무관하게 401이다.
    client.headers["x-admin-token"] = "wrong-token-wrong-token-wrong"
    assert _call(client, method, path, body, "admin").status_code == 401


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("post", "/v1/admin/auth-events", {"type": "login", "outcome": "failure"}),
        ("post", "/v1/admin/session-revocations/check", {"session": "abc"}),
        ("post", "/v1/admin/login-rate-limit/check", {"bucket_hash": "a" * 64}),
    ],
)
def test_internal_auth_boundary_routes_need_only_token(method, path, body) -> None:
    client = _client(production=True)
    assert _call(client, method, path, body, None).status_code in {200, 201}
    client.headers["x-admin-token"] = "wrong-token-wrong-token-wrong"
    assert _call(client, method, path, body, None).status_code == 401


def test_development_without_header_keeps_single_admin() -> None:
    client = _client(production=False)
    me = client.get("/v1/admin/me")
    assert me.status_code == 200
    assert me.json()["data"] == {"actor": "admin-token", "roles": ["viewer", "operator", "admin"]}
    # 개발에서도 형식이 틀린 header는 거부한다.
    assert client.get("/v1/admin/me", headers={ADMIN_ROLES_HEADER: "root"}).status_code == 403


def test_me_reports_actor_and_expanded_roles() -> None:
    client = _client(production=True)
    response = client.get(
        "/v1/admin/me",
        headers={ADMIN_ROLES_HEADER: "operator", "x-weather-admin-actor": "ops-user"},
    )
    assert response.json()["data"] == {"actor": "ops-user", "roles": ["viewer", "operator"]}


def test_ops_capabilities_follow_roles() -> None:
    client = _client(production=True)
    actions = {}
    for role in ROLES:
        response = client.get("/v1/ops/capabilities", headers={ADMIN_ROLES_HEADER: role})
        assert response.status_code == 200, response.text
        actions[role] = set(response.json()["data"]["actions"])
    assert actions["viewer"] == set()
    assert "job.launch" in actions["operator"]
    assert "run.force_terminate" not in actions["operator"]
    assert "run.force_terminate" in actions["admin"]
    assert actions["operator"] < actions["admin"]
    assert client.get("/v1/ops/capabilities").status_code == 403
    assert client.get(
        "/v1/ops/capabilities", headers={ADMIN_ROLES_HEADER: "superuser"}
    ).status_code == 403


def test_parse_and_expand_roles() -> None:
    assert parse_roles(" Admin ") == frozenset({"admin"})
    assert parse_roles("viewer,operator") == frozenset({"viewer", "operator"})
    assert parse_roles("") is None
    assert parse_roles("viewer,root") is None
    assert expand_roles(frozenset({"operator"})) == ("viewer", "operator")


def test_database_check() -> None:
    client = _client(production=True)
    path = "/v1/admin/api-checks/"
    assert _call(client, "post", path + "database", None, "operator").status_code == 403
    assert _call(client, "post", path + "Database", None, "admin").status_code == 404
    result = _call(client, "post", path + "database", None, "admin").json()
    assert result == {"id": "database", "status": "ok", "elapsed_ms": result["elapsed_ms"]}
    assert result["elapsed_ms"] >= 0
