"""관리자 설정 화면 API: provider 키 상태·쓰기, 감사 가림, 로그인 기록."""

from __future__ import annotations

import os

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.secrets import SecretCipher
from kortravelweather_api.app import create_app
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from kortravelweather.provider_keys import effective_key
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)
ADMIN_TOKEN = "settings-admin-token-0123456789"


def _repository() -> WeatherRepository:
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    with repository.engine.begin() as connection:
        connection.execute(text(
            "TRUNCATE weather_provider_keys, weather_admin_auth_events, "
            "weather_admin_audit_events RESTART IDENTITY"
        ))
    return repository


def _client(
    *,
    encryption: bool = True,
    key: str | None = None,
    token: str | None = ADMIN_TOKEN,
    keep_rows: bool = False,
    **env: object,
):
    settings = WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        admin_token=token,
        credential_encryption_key=(
            (key or SecretCipher.generate_key()) if encryption else None
        ),
        **env,
    )
    repository = WeatherRepository(TEST_DATABASE_URL) if keep_rows else _repository()
    client = TestClient(create_app(settings, repository))
    if token:
        client.headers["x-admin-token"] = token
    return client, repository, settings


def _audit_rows(repository: WeatherRepository) -> list[tuple[str, str, str, dict]]:
    with repository.engine.connect() as connection:
        return [
            tuple(row)
            for row in connection.execute(text(
                "SELECT actor, action, target, payload FROM weather_admin_audit_events "
                "ORDER BY id"
            ))
        ]


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("get", "/v1/admin/settings", None),
        ("patch", "/v1/admin/settings", {"provider_keys": {"weatherapi": None}}),
        ("get", "/v1/admin/auth-events", None),
        ("post", "/v1/admin/auth-events", {"type": "login", "outcome": "success"}),
    ],
)
def test_settings_routes_fail_closed_without_admin_token(method, path, body) -> None:
    client, _, _ = _client()
    client.headers.pop("x-admin-token")
    kwargs = {"json": body} if body is not None else {}
    assert getattr(client, method)(path, **kwargs).status_code == 401
    client.headers["x-admin-token"] = "wrong-token-wrong-token"
    assert getattr(client, method)(path, **kwargs).status_code == 401


def test_auth_events_record_and_page_newest_first() -> None:
    client, _, _ = _client()
    bodies = [
        {"type": "login", "outcome": "failure", "username": "admin",
         "reason": "invalid_credentials", "client": "203.0.113.7"},
        {"type": "login", "outcome": "success", "username": "admin", "client": "203.0.113.7"},
        {"type": "logout", "outcome": "success", "username": "admin"},
    ]
    for body in bodies:
        created = client.post("/v1/admin/auth-events", json=body)
        assert created.status_code == 201
        record = created.json()["data"]
        assert record["at"].endswith("Z") or record["at"].endswith("+00:00")
    page = client.get("/v1/admin/auth-events", params={"limit": 2})
    assert page.status_code == 200
    payload = page.json()
    assert payload["meta"]["page"]["total"] == 3
    assert [item["type"] for item in payload["data"]] == ["logout", "login"]
    assert payload["data"][1]["outcome"] == "success"
    assert set(payload["data"][0]) == {
        "id", "at", "type", "outcome", "username", "reason", "client",
    }
    rest = client.get("/v1/admin/auth-events", params={"limit": 2, "offset": 2}).json()
    assert rest["data"][0]["reason"] == "invalid_credentials"
    assert rest["data"][0]["client"] == "203.0.113.7"


@pytest.mark.parametrize(
    "body",
    [
        {"type": "signup", "outcome": "success"},
        {"type": "login", "outcome": "maybe"},
        {"type": "login", "outcome": "failure", "reason": "Bad Reason"},
        {"type": "login", "outcome": "failure", "client": "1.2.3.4; drop"},
        {"type": "login", "outcome": "failure", "password": "nope"},
    ],
)
def test_auth_event_rejects_invalid_shapes(body) -> None:
    client, _, _ = _client()
    assert client.post("/v1/admin/auth-events", json=body).status_code == 422


def _keys(response) -> dict[str, dict]:
    assert response.status_code == 200
    return {item["key"]: item for item in response.json()["data"]["provider_keys"]}


def _stored(repository: WeatherRepository) -> int:
    with repository.engine.connect() as connection:
        return connection.scalar(text("SELECT count(*) FROM weather_provider_keys"))


def test_get_settings_reports_status_without_values() -> None:
    env_secret = "env-weatherapi-secret-9876"
    client, _, _ = _client(weatherapi_api_key=env_secret)
    response = client.get("/v1/admin/settings")
    assert env_secret not in response.text
    assert response.json()["data"]["writable"] is True
    keys = _keys(response)
    assert {"python-kma-api", "weatherapi", "vworld", "kakao"} <= set(keys)
    # 키가 필요 없는 제공처는 허용 목록에 없다.
    assert "open_meteo" not in keys
    assert keys["weatherapi"] == {
        "key": "weatherapi",
        "label": "WeatherAPI",
        "env_var": "KOR_TRAVEL_WEATHER_WEATHERAPI_API_KEY",
        "env_visible": True,
        "source": "env",
        "status": {"configured": True, "hint": "9876", "error": None},
        "updated_at": None,
        "updated_by": None,
    }
    assert keys["accuweather"]["source"] == "none"
    assert keys["accuweather"]["status"] == {"configured": False, "hint": None, "error": None}


def test_patch_saves_keeps_and_clears_with_actor_in_audit() -> None:
    client, repository, settings = _client(weatherapi_api_key="env-weatherapi-secret-9876")
    db_secret = "db-weatherapi-secret-1234"
    saved = client.patch(
        "/v1/admin/settings",
        json={"provider_keys": {"weatherapi": db_secret, "vworld": "db-vworld-secret-5555"}},
        headers={"x-weather-admin-actor": "operator"},
    )
    assert db_secret not in saved.text
    keys = _keys(saved)
    assert keys["weatherapi"]["source"] == keys["vworld"]["source"] == "db"
    assert keys["weatherapi"]["status"]["hint"] == "1234"
    assert keys["weatherapi"]["updated_by"] == "operator"
    assert effective_key("weatherapi", settings=settings, engine=repository.engine) == db_secret
    providers = client.get("/v1/admin/providers").json()["data"]
    configured = {item["provider"]: item["credential_configured"] for item in providers}
    assert configured["weatherapi"] is True and configured["accuweather"] is False

    # 빈 값은 그대로 둔다. 저장된 값도 감사 기록도 바뀌지 않는다.
    client.patch("/v1/admin/settings", json={"provider_keys": {"weatherapi": "  ", "vworld": ""}})
    assert effective_key("weatherapi", settings=settings, engine=repository.engine) == db_secret
    assert len(_audit_rows(repository)) == 2

    # null은 저장한 값을 지우고 환경 설정으로 돌아간다.
    cleared = _keys(client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": None}},
        headers={"x-weather-admin-actor": "bad actor!"},
    ))
    assert cleared["weatherapi"]["source"] == "env"
    assert _audit_rows(repository) == [
        ("operator", "provider_key.set", "vworld", {}),
        ("operator", "provider_key.set", "weatherapi", {}),
        ("admin-token", "provider_key.clear", "weatherapi", {}),
    ]


@pytest.mark.parametrize(
    "body",
    [
        {"provider_keys": {"open_meteo": "leaked-secret-value-1"}},
        {"provider_keys": {"leaked-secret-value-1": "some-long-value"}},
        {"provider_keys": {"weatherapi": "leaked secret-value-1"}},
        {"provider_keys": {"weatherapi": ["leaked-secret-value-1"]}},
        {"weatherapi": "leaked-secret-value-1"},
    ],
)
def test_patch_rejects_bad_requests_without_echoing_values(body) -> None:
    client, repository, _ = _client()
    response = client.patch("/v1/admin/settings", json=body)
    assert response.status_code == 422
    assert "leaked" not in response.text
    assert _stored(repository) == 0 and _audit_rows(repository) == []


def test_patch_needs_encryption_key_to_save_but_not_to_clear() -> None:
    client, repository, _ = _client(encryption=False)
    assert client.get("/v1/admin/settings").json()["data"]["writable"] is False
    blocked = client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": "must-not-persist-1"}}
    )
    assert blocked.status_code == 503
    assert blocked.json()["code"] == "SECRET_KEY_MISSING"
    assert "must-not-persist-1" not in blocked.text
    assert _stored(repository) == 0
    assert client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": None}}
    ).status_code == 200


def test_unreadable_saved_value_is_reported_not_replaced_by_env() -> None:
    """저장한 값을 풀 수 없으면 상태에 까닭을 싣는다(500 아님, 환경 설정으로 대신하지 않음)."""
    env_secret, db_secret = "env-weatherapi-secret-9876", "db-weatherapi-secret-1234"
    client, _, _ = _client(weatherapi_api_key=env_secret)
    assert client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": db_secret}}
    ).status_code == 200
    for encryption, error in ((False, "SECRET_KEY_MISSING"), (True, "SECRET_DECRYPT_FAILED")):
        other, _, _ = _client(
            encryption=encryption, keep_rows=True, weatherapi_api_key=env_secret
        )
        response = other.get("/v1/admin/settings")
        item = _keys(response)["weatherapi"]
        assert item["source"] == "db"
        assert item["status"] == {"configured": True, "hint": "1234", "error": error}
        assert db_secret not in response.text and env_secret not in response.text


def test_database_failure_is_a_retryable_problem(monkeypatch: pytest.MonkeyPatch) -> None:
    client, _, _ = _client()

    def fail(*_args, **_kwargs):
        raise OperationalError("SELECT secret", {}, Exception("host=db.internal"))

    monkeypatch.setattr(client.app.state.provider_keys, "_read", fail)
    response = client.get("/v1/admin/settings")
    assert response.status_code == 503
    assert response.json()["code"] == "PROVIDER_KEYS_UNAVAILABLE"
    assert response.headers["retry-after"] == "5"
    assert "db.internal" not in response.text


def test_old_credential_routes_are_gone() -> None:
    client, _, _ = _client()
    assert client.get("/v1/admin/provider-credentials").status_code == 404
    assert client.put(
        "/v1/admin/provider-credentials/weatherapi", json={"api_key": "some-long-value"}
    ).status_code == 404
