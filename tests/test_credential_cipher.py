"""DB provider 키 암호화의 common ``SecretCipher`` 이관: 옛 값 호환·key 교체·실패 경계."""

from __future__ import annotations

import base64
import os

import pytest
from cryptography.fernet import Fernet
from kortravelcommon.secrets import (
    SecretCipher,
    SecretDecryptError,
    SecretKeyInvalid,
    SecretKeyMissing,
)
from sqlalchemy import text

from kortravelweather import cli
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import CREDENTIAL_KEY_ENV, WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)


def _legacy_encrypt(key: str, value: str) -> str:
    """이관 전 ``repository._credential_fernet`` + ``_upsert_credential``가 만들던 token."""
    return Fernet(key.encode("ascii")).encrypt(value.encode("utf-8")).decode("ascii")


def _openssl_style_key() -> str:
    """``openssl rand -base64 32``처럼 표준 base64(``+``·``/``)로 만든 기존 운영 key."""
    while True:
        key = base64.b64encode(os.urandom(32)).decode("ascii")
        if "+" in key or "/" in key:
            return key


def _settings(key: str | None, **values: object) -> WeatherSettings:
    return WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        credential_encryption_key=key,
        **values,
    )


@pytest.fixture
def repository() -> WeatherRepository:
    repo = WeatherRepository(TEST_DATABASE_URL)
    repo.create_schema()
    with repo.engine.begin() as connection:
        connection.execute(text(
            "TRUNCATE weather_provider_credentials, weather_admin_audit_events RESTART IDENTITY"
        ))
    yield repo
    repo.engine.dispose()


def _store_legacy_row(repository: WeatherRepository, provider: str, ciphertext: str) -> None:
    with repository.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO weather_provider_credentials "
                "(provider, ciphertext, fingerprint, last4, created_at, updated_at) "
                "VALUES (:provider, :ciphertext, 'legacy', '0001', now(), now())"
            ),
            {"provider": provider, "ciphertext": ciphertext},
        )


@pytest.mark.parametrize("key_factory", [Fernet.generate_key, _openssl_style_key])
def test_legacy_tokens_decrypt_with_secret_cipher(key_factory) -> None:
    raw = key_factory()
    key = raw.decode("ascii") if isinstance(raw, bytes) else raw
    token = _legacy_encrypt(key, "기존-provider-키-0001")
    cipher = _settings(key).credential_cipher()
    assert cipher is not None and cipher.key_count == 1
    assert cipher.decrypt(token) == "기존-provider-키-0001"
    # 반대 방향(새 값 → 옛 코드)도 같은 Fernet token이다(배포 되돌림 안전).
    assert Fernet(key.encode("ascii")).decrypt(cipher.encrypt("새-값-0002").encode()) == (
        "새-값-0002".encode()
    )


def test_legacy_row_is_read_through_repository(repository: WeatherRepository) -> None:
    key = _openssl_style_key()
    _store_legacy_row(repository, "weatherapi", _legacy_encrypt(key, "legacy-weatherapi-0001"))
    settings = _settings(key)
    assert repository.get_provider_credential("weatherapi", settings.credential_cipher()) == (
        "legacy-weatherapi-0001"
    )
    assert repository.unreadable_provider_credentials(settings.credential_cipher()) == {}


def test_key_setting_is_parsed_strictly_and_named_without_values() -> None:
    assert CREDENTIAL_KEY_ENV == "KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY"
    assert _settings(None).credential_cipher() is None
    assert _settings("   ").credential_cipher() is None
    with pytest.raises(SecretKeyMissing) as missing:
        _settings(None).require_credential_cipher()
    assert CREDENTIAL_KEY_ENV in str(missing.value)
    bad = "not-a-fernet-key"
    with pytest.raises(SecretKeyInvalid) as invalid:
        _settings(bad).credential_cipher()
    assert bad not in str(invalid.value) and CREDENTIAL_KEY_ENV in str(invalid.value)
    key = SecretCipher.generate_key()
    with pytest.raises(SecretKeyInvalid):
        _settings(f"{key},").credential_cipher()
    # 쉼표 목록(교체 중): 첫 key로 암호화, 모두로 복호화.
    assert _settings(f"{SecretCipher.generate_key()}, {key}").credential_cipher().key_count == 2


def test_app_refuses_to_start_with_malformed_key(repository: WeatherRepository) -> None:
    from kortravelweather_api.app import create_app

    with pytest.raises(SecretKeyInvalid):
        create_app(_settings("bad-key-value"), repository)


def test_missing_key_never_falls_back_to_env(repository: WeatherRepository) -> None:
    key = SecretCipher.generate_key()
    repository.apply_secret_settings(
        {"weatherapi": "db-weatherapi-0002"}, _settings(key).credential_cipher()
    )
    from kortravelweather.providers import create_configured_provider

    no_key = _settings(None, weatherapi_api_key="env-weatherapi-0001",
                       enabled_providers=["weatherapi"])
    with pytest.raises(SecretKeyMissing):
        create_configured_provider("weatherapi", settings=no_key, repository=repository)
    other = _settings(SecretCipher.generate_key(), weatherapi_api_key="env-weatherapi-0001",
                      enabled_providers=["weatherapi"])
    with pytest.raises(SecretDecryptError):
        create_configured_provider("weatherapi", settings=other, repository=repository)
    with pytest.raises(SecretKeyMissing):
        repository.apply_secret_settings({"kakao": "db-kakao-key-0003"}, None)
    # 삭제만 있는 변경은 key 없이도 된다.
    assert repository.apply_secret_settings({"weatherapi": None}, None) == {"weatherapi": None}


def test_rotate_reencrypts_with_first_key_then_old_key_can_go(
    repository: WeatherRepository, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    old = SecretCipher.generate_key()
    new = SecretCipher.generate_key()
    _store_legacy_row(repository, "weatherapi", _legacy_encrypt(old, "rotate-me-0001"))
    repository.apply_secret_settings(
        {"kakao": "rotate-kakao-0002"}, _settings(old).credential_cipher()
    )

    # ② 새 key를 앞에 둔 목록으로 ③ rotate.
    settings = _settings(f"{new},{old}")
    monkeypatch.setattr(cli, "get_settings", lambda: settings)
    assert cli.main(["rotate-credentials"]) == 0
    out = capsys.readouterr().out
    assert '"rotated": 2' in out
    assert "rotate-me-0001" not in out and new not in out and old not in out

    # ④ 옛 key를 빼도 읽힌다.
    only_new = _settings(new).credential_cipher()
    assert repository.get_provider_credential("weatherapi", only_new) == "rotate-me-0001"
    assert repository.get_provider_credential("kakao", only_new) == "rotate-kakao-0002"
    with repository.engine.connect() as connection:
        action, payload = connection.execute(text(
            "SELECT action, payload FROM weather_admin_audit_events ORDER BY id DESC LIMIT 1"
        )).one()
    assert action == "provider_credential.rotate"
    assert payload == {"kakao": "***", "weatherapi": "***"}


def test_rotate_is_all_or_nothing(repository: WeatherRepository) -> None:
    old = SecretCipher.generate_key()
    stranger = SecretCipher.generate_key()
    _store_legacy_row(repository, "kakao", _legacy_encrypt(old, "keep-me-0001"))
    _store_legacy_row(repository, "weatherapi", _legacy_encrypt(stranger, "lost-0002"))
    with repository.engine.connect() as connection:
        before = dict(connection.execute(text(
            "SELECT provider, ciphertext FROM weather_provider_credentials"
        )).all())
    with pytest.raises(SecretDecryptError):
        repository.rotate_provider_credentials(SecretCipher([SecretCipher.generate_key(), old]))
    with repository.engine.connect() as connection:
        after = dict(connection.execute(text(
            "SELECT provider, ciphertext FROM weather_provider_credentials"
        )).all())
    assert after == before


def test_rotate_without_key_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "get_settings", lambda: _settings(None))
    with pytest.raises(SecretKeyMissing):
        cli.main(["rotate-credentials"])
