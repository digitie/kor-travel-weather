"""DB provider 키 암호화의 common ``SecretCipher`` 이관: 옛 값 호환·key 교체·실패 경계."""

from __future__ import annotations

import base64
import os
import re

import pytest
from cryptography.fernet import Fernet
from kortravelcommon.secrets import SecretCipher, SecretKeyInvalid
from sqlalchemy import text

from kortravelweather import cli
from kortravelweather.provider_keys import effective_key
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import CREDENTIAL_KEY_ENV, WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)


def _legacy_fernet(key: str) -> Fernet:
    """옛 코드의 ``Fernet(value)``.

    cryptography 50까지는 key를 느슨하게 풀어 32바이트만 맞으면 받았다.
    51부터는 url-safe 형식이 아니면 거절하므로, 같은 느슨한 해석으로 푼 32바이트를 넘긴다.
    옛 해석은 알파벳이 아닌 글자를 버리고 첫 ``=``에서 끝난다. Python 3.14의 표준 함수는
    ``=`` 뒤의 글자도 읽으므로 여기서 직접 자른다.
    """
    kept = re.sub(r"[^A-Za-z0-9+/_-]", "", key.partition("=")[0])
    assert len(kept) == 43
    return Fernet(base64.urlsafe_b64encode(base64.urlsafe_b64decode(kept + "=")))


def _legacy_encrypt(key: str, value: str) -> str:
    """이관 전 ``repository._credential_fernet`` + ``_upsert_credential``가 만들던 token."""
    return _legacy_fernet(key).encrypt(value.encode("utf-8")).decode("ascii")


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
            "TRUNCATE weather_provider_keys, weather_admin_audit_events RESTART IDENTITY"
        ))
    yield repo
    repo.engine.dispose()


def _store_legacy_row(repository: WeatherRepository, provider: str, ciphertext: str) -> None:
    with repository.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO weather_provider_keys (key, ciphertext, hint, updated_at) "
                "VALUES (:provider, :ciphertext, '0001', now())"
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
    assert _legacy_fernet(key).decrypt(cipher.encrypt("새-값-0002").encode()) == (
        "새-값-0002".encode()
    )


@pytest.mark.parametrize(
    "key",
    [
        "+//+AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxw=",
        "-__-AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxw=",
    ],
)
def test_row_sealed_by_cryptography_50_is_read(repository: WeatherRepository, key: str) -> None:
    """cryptography 50.0.2가 만든 고정 값(common AC-16). 두 key는 같은 32바이트이고 시험용이다."""
    sealed = (
        "gAAAAABlU_EAAAAAAAAAAAAAAAAAAAAAAJ-gndoNssKi0oV0NUH9ayzMxWcU3a8zARZzIOEQ6vcQ"
        "gKcaQJyReJWne6m4ErZUPGmvpfAe-lbVY68siTRk74o="
    )
    _store_legacy_row(repository, "weatherapi", sealed)
    assert effective_key("weatherapi", settings=_settings(key), engine=repository.engine) == (
        "시험용-provider-키"
    )


def test_key_setting_is_parsed_strictly_and_named_without_values() -> None:
    assert CREDENTIAL_KEY_ENV == "KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY"
    assert _settings(None).credential_cipher() is None
    assert _settings("   ").credential_cipher() is None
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


@pytest.mark.parametrize(
    "decorate",
    [
        lambda k: f'"{k}"',  # 따옴표째 들어간 값(systemd EnvironmentFile·docker --env-file)
        lambda k: f"{k}=",  # 덧붙은 '='
        lambda k: f"{k[:20]} {k[20:]}",  # 가운데 공백
        lambda k: f"{k},",  # 끝 쉼표
        lambda k: f"{k} # note",  # 줄 끝 주석
    ],
)
def test_env_values_the_old_code_tolerated_now_stop_startup_but_lose_nothing(decorate) -> None:
    """옛 코드(``Fernet(value)``)는 이 값들을 느슨하게 받아 같은 32바이트로 풀었다. 새 코드는
    시작에서
    거절한다 — 정리한 key로 고치면 옛 token이 그대로 읽힌다(값을 잃지 않는다). 배포 전 점검 대상."""
    key = SecretCipher.generate_key()
    # 옛 코드가 그 값 그대로 받아 만든 token(옛 ``Fernet(value)``의 느슨한 base64 해석).
    token = _legacy_encrypt(decorate(key), "keep-0001")
    with pytest.raises(SecretKeyInvalid) as caught:
        _settings(decorate(key)).credential_cipher()
    assert key not in str(caught.value)
    cipher = _settings(key).credential_cipher()
    assert cipher is not None and cipher.decrypt(token) == "keep-0001"


def test_command_rotates_to_the_first_key_and_checks_before_the_old_key_goes(
    repository: WeatherRepository, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """``ktwctl provider-keys``가 Weather의 설정과 표로 공용 명령을 돌린다."""
    old, new = SecretCipher.generate_key(), SecretCipher.generate_key()
    _store_legacy_row(repository, "weatherapi", _legacy_encrypt(old, "rotate-me-0001"))
    monkeypatch.setattr(cli, "get_settings", lambda: _settings(f"{new},{old}"))
    assert cli.main(["provider-keys", "rotate", "--check"]) == 1
    assert cli.main(["provider-keys", "rotate"]) == 0
    assert cli.main(["provider-keys", "rotate", "--check"]) == 0
    assert cli.main(["provider-keys", "status"]) == 0
    out = capsys.readouterr().out
    assert "pending=1 weatherapi" in out and "rotated=1 weatherapi" in out
    assert "weatherapi=available source=db" in out
    assert "rotate-me-0001" not in out and new not in out and old not in out
    # 옛 키를 빼도 읽힌다.
    assert effective_key("weatherapi", settings=_settings(new), engine=repository.engine) == (
        "rotate-me-0001"
    )
    with repository.engine.connect() as connection:
        assert connection.execute(text(
            "SELECT actor, action, target FROM weather_admin_audit_events"
        )).all() == [("ktwctl", "provider_key.rotate", "weatherapi")]
    # 암호화 키가 없으면 바꾸지 않고 알린다.
    monkeypatch.setattr(cli, "get_settings", lambda: _settings(None))
    assert cli.main(["provider-keys", "rotate"]) == 1
