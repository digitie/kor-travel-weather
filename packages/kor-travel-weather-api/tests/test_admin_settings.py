"""관리자 설정 화면 API: provider 키 상태·쓰기, 감사 가림, 로그인 기록."""

from __future__ import annotations

import os

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.secrets import SecretCipher
from kortravelweather_api.app import create_app
from sqlalchemy import text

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
            "TRUNCATE weather_provider_credentials, weather_admin_auth_events, "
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


def test_get_settings_reports_secret_status_without_values() -> None:
    env_secret = "env-weatherapi-secret-9876"
    client, _, _ = _client(weatherapi_api_key=env_secret)
    response = client.get("/v1/admin/settings")
    assert response.status_code == 200
    assert env_secret not in response.text
    data = response.json()["data"]
    assert data["writable"] is True
    keys = data["provider_keys"]
    assert {"python-kma-api", "weatherapi", "vworld", "kakao"} <= set(keys)
    # 키가 필요 없는 provider는 허용 목록에 없다.
    assert "open_meteo" not in keys
    assert keys["weatherapi"] == {
        "configured": True,
        "hint": "***9876",
        "error": None,
        "label": "WeatherAPI",
        "source": "env",
        "env_var": "KOR_TRAVEL_WEATHER_WEATHERAPI_API_KEY",
        "updated_at": None,
        "updated_by": None,
    }
    assert keys["accuweather"]["configured"] is False
    assert keys["accuweather"]["hint"] is None
    assert keys["accuweather"]["source"] == "none"


def test_patch_sets_replaces_keeps_and_clears_with_masked_audit() -> None:
    env_secret = "env-weatherapi-secret-9876"
    client, repository, settings = _client(weatherapi_api_key=env_secret)
    db_secret = "db-weatherapi-secret-1234"
    vworld_secret = "db-vworld-secret-5555"
    response = client.patch(
        "/v1/admin/settings",
        json={"provider_keys": {"weatherapi": db_secret, "vworld": vworld_secret}},
        headers={"x-weather-admin-actor": "operator"},
    )
    assert response.status_code == 200
    assert db_secret not in response.text and vworld_secret not in response.text
    keys = response.json()["data"]["provider_keys"]
    assert keys["weatherapi"]["source"] == "db"
    assert keys["weatherapi"]["hint"] == "***1234"
    assert keys["weatherapi"]["updated_by"] == "operator"
    assert keys["vworld"]["source"] == "db"
    encryption_key = settings.credential_cipher()
    assert repository.get_provider_credential("weatherapi", encryption_key) == db_secret

    # 빈 값은 유지다. 저장된 값도 감사 기록도 바뀌지 않는다.
    kept = client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": "  ", "vworld": ""}}
    )
    assert kept.status_code == 200
    assert repository.get_provider_credential("weatherapi", encryption_key) == db_secret
    assert len(_audit_rows(repository)) == 1

    # 교체
    replaced_secret = "db-weatherapi-secret-4321"
    replaced = client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": replaced_secret}}
    )
    assert replaced.json()["data"]["provider_keys"]["weatherapi"]["hint"] == "***4321"
    assert repository.get_provider_credential("weatherapi", encryption_key) == replaced_secret

    # null은 DB 값을 지우고 환경변수로 돌아간다.
    cleared = client.patch("/v1/admin/settings", json={"provider_keys": {"weatherapi": None}})
    weatherapi = cleared.json()["data"]["provider_keys"]["weatherapi"]
    assert weatherapi["source"] == "env"
    assert weatherapi["hint"] == "***9876"
    assert repository.get_provider_credential_metadata("weatherapi") is None

    audit = _audit_rows(repository)
    assert [row[:3] for row in audit] == [
        ("operator", "settings.update", "provider_keys"),
        ("admin-token", "settings.update", "provider_keys"),
        ("admin-token", "settings.update", "provider_keys"),
    ]
    assert audit[0][3] == {"vworld": "***", "weatherapi": "***"}
    assert audit[1][3] == {"weatherapi": "***"}
    assert audit[2][3] == {"weatherapi": None}
    with repository.engine.connect() as connection:
        dumped = connection.execute(text(
            "SELECT string_agg(payload::text, ' ') FROM weather_admin_audit_events"
        )).scalar_one()
    for secret in (db_secret, vworld_secret, replaced_secret):
        assert secret not in dumped


def test_patch_rejects_unknown_and_short_keys_without_echoing_values() -> None:
    client, repository, _ = _client()
    unknown = client.patch(
        "/v1/admin/settings", json={"provider_keys": {"open_meteo": "some-long-secret-value"}}
    )
    assert unknown.status_code == 422
    assert "some-long-secret-value" not in unknown.text
    short = client.patch("/v1/admin/settings", json={"provider_keys": {"weatherapi": "abc"}})
    assert short.status_code == 422
    assert "abc\"" not in short.text
    assert repository.list_provider_credential_metadata() == []
    assert _audit_rows(repository) == []


def test_patch_write_needs_encryption_key_but_clear_does_not() -> None:
    client, repository, _ = _client(encryption=False)
    assert client.get("/v1/admin/settings").json()["data"]["writable"] is False
    blocked = client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": "must-not-persist-1"}}
    )
    assert blocked.status_code == 503
    assert blocked.json()["code"] == "SECRET_KEY_MISSING"
    assert "must-not-persist-1" not in blocked.text
    assert repository.list_provider_credential_metadata() == []
    assert client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": None}}
    ).status_code == 200


def test_legacy_credential_routes_are_audited_with_actor() -> None:
    client, repository, _ = _client()
    secret = "legacy-route-secret-7777"
    stored = client.put(
        "/v1/admin/provider-credentials/weatherapi",
        json={"api_key": secret},
        headers={"x-weather-admin-actor": "bad actor!"},
    )
    assert stored.status_code == 200
    assert client.delete("/v1/admin/provider-credentials/weatherapi").status_code == 200
    assert _audit_rows(repository) == [
        ("admin-token", "provider_credential.set", "weatherapi", {"weatherapi": "***"}),
        ("admin-token", "provider_credential.clear", "weatherapi", {"weatherapi": None}),
    ]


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


def test_legacy_put_without_key_is_secret_key_missing() -> None:
    client, repository, _ = _client(encryption=False)
    blocked = client.put(
        "/v1/admin/provider-credentials/weatherapi", json={"api_key": "must-not-persist-2"}
    )
    assert blocked.status_code == 503
    assert blocked.json()["code"] == "SECRET_KEY_MISSING"
    assert "must-not-persist-2" not in blocked.text
    assert repository.list_provider_credential_metadata() == []


def test_unreadable_stored_values_are_reported_not_replaced_by_env() -> None:
    """저장한 값을 읽을 수 없으면 상태에 error를 싣는다(500 아님, env로 대체하지 않음)."""
    env_secret = "env-weatherapi-secret-9876"
    db_secret = "db-weatherapi-secret-1234"
    old_key = SecretCipher.generate_key()
    client, repository, _ = _client(key=old_key, weatherapi_api_key=env_secret)
    assert client.patch(
        "/v1/admin/settings", json={"provider_keys": {"weatherapi": db_secret}}
    ).status_code == 200

    # key를 잃음: 상태는 SECRET_KEY_MISSING, 쓰기는 503, 값·env 힌트는 싣지 않는다.
    missing, _, _ = _client(
        encryption=False, keep_rows=True, weatherapi_api_key=env_secret
    )
    status_missing = missing.get("/v1/admin/settings")
    assert status_missing.status_code == 200
    item = status_missing.json()["data"]["provider_keys"]["weatherapi"]
    assert item["error"] == "SECRET_KEY_MISSING"
    assert item["configured"] is True and item["source"] == "db"
    assert item["hint"] == "***1234"
    assert status_missing.json()["data"]["writable"] is False
    assert db_secret not in status_missing.text and env_secret not in status_missing.text

    # 다른 key: 상태는 SECRET_DECRYPT_FAILED, provider 경계는 env로 넘어가지 않고 실패한다.
    wrong, _, wrong_settings = _client(keep_rows=True, weatherapi_api_key=env_secret)
    item = wrong.get("/v1/admin/settings").json()["data"]["provider_keys"]["weatherapi"]
    assert item["error"] == "SECRET_DECRYPT_FAILED"
    assert item["hint"] == "***1234"
    from kortravelcommon.secrets import SecretDecryptError

    with pytest.raises(SecretDecryptError):
        repository.get_provider_credential("weatherapi", wrong_settings.credential_cipher())

    # 새 key를 앞에 두고 옛 key를 뒤에 둔 목록(교체 2단계)이면 다시 읽힌다.
    rotated, _, rotated_settings = _client(
        key=f"{SecretCipher.generate_key()},{old_key}", keep_rows=True
    )
    item = rotated.get("/v1/admin/settings").json()["data"]["provider_keys"]["weatherapi"]
    assert item["error"] is None
    cipher = rotated_settings.require_credential_cipher()
    assert repository.get_provider_credential("weatherapi", cipher) == db_secret
