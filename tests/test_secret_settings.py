"""설정 화면 비밀값의 실효값 해석: DB override → 환경변수, 실행 시점 재해석."""

from __future__ import annotations

import os
from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet
from sqlalchemy import text

from kortravelweather import address_refresh
from kortravelweather.providers import create_configured_provider
from kortravelweather.repository import WeatherRepository
from kortravelweather.secret_settings import (
    SECRET_SETTING_KEYS,
    environment_secret,
    resolve_secret,
    secret_configured,
    secret_hint,
)
from kortravelweather.settings import WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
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


def _settings(**values: object) -> WeatherSettings:
    return WeatherSettings(
        _env_file=None,
        environment="development",
        database_url=TEST_DATABASE_URL,
        credential_encryption_key=Fernet.generate_key().decode("ascii"),
        **values,
    )


def test_allow_list_covers_keyed_providers_and_geocoders() -> None:
    assert {
        "python-kma-api", "python-airkorea-api", "python-khoa-api", "python-krforest-api",
        "python-krex-api", "weatherapi", "openweathermap", "visual_crossing", "tomorrow_io",
        "weatherbit", "weatherstack", "accuweather", "vworld", "kakao",
    } == SECRET_SETTING_KEYS


def test_env_fallback_when_no_database_override(repository: WeatherRepository) -> None:
    settings = _settings(weatherapi_api_key="env-weatherapi-0001", vworld_api_key="  ")
    assert resolve_secret("weatherapi", settings=settings, engine=repository.engine) == (
        "env-weatherapi-0001"
    )
    # 공백뿐인 env는 설정되지 않은 것으로 본다.
    assert environment_secret(settings, "vworld") is None
    assert resolve_secret("vworld", settings=settings, engine=repository.engine) is None
    # AirKorea는 data.go.kr 공유 키로 fallback하는 기존 규칙을 따른다.
    shared = _settings(data_go_kr_service_key="shared-data-go-kr-key")
    assert environment_secret(shared, "python-airkorea-api") == "shared-data-go-kr-key"


def test_database_override_wins_and_clear_returns_to_env(
    repository: WeatherRepository,
) -> None:
    settings = _settings(weatherapi_api_key="env-weatherapi-0001")
    key = settings.optional_credential_encryption_key()
    repository.apply_secret_settings(
        {"weatherapi": "db-weatherapi-0002", "kakao": "db-kakao-key-0003"}, key
    )
    assert resolve_secret("weatherapi", settings=settings, engine=repository.engine) == (
        "db-weatherapi-0002"
    )
    assert resolve_secret("kakao", settings=settings, engine=repository.engine) == (
        "db-kakao-key-0003"
    )
    assert secret_configured("kakao", settings=settings, engine=repository.engine)
    # engine 없이(DB를 보지 않는 경계) 해석하면 env만 본다.
    assert resolve_secret("weatherapi", settings=settings) == "env-weatherapi-0001"

    repository.apply_secret_settings({"weatherapi": None, "kakao": None}, key)
    assert resolve_secret("weatherapi", settings=settings, engine=repository.engine) == (
        "env-weatherapi-0001"
    )
    assert not secret_configured("kakao", settings=settings, engine=repository.engine)


def test_provider_factory_reads_override_at_run_time(repository: WeatherRepository) -> None:
    settings = _settings(weatherapi_api_key="env-weatherapi-0001", enabled_providers=["weatherapi"])
    key = settings.optional_credential_encryption_key()
    first = create_configured_provider("weatherapi", settings=settings, repository=repository)
    assert first.api_key == "env-weatherapi-0001"
    # 같은 settings 객체(재시작 없음)로 다음 실행이 새 DB 값을 쓴다.
    repository.apply_secret_settings({"weatherapi": "db-weatherapi-0002"}, key)
    second = create_configured_provider("weatherapi", settings=settings, repository=repository)
    assert second.api_key == "db-weatherapi-0002"


def test_address_refresh_uses_database_keys(
    repository: WeatherRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _settings()
    holder = SimpleNamespace(engine=repository.engine)
    assert address_refresh.configured(settings, repository.engine) is False
    assert address_refresh.run_address_refresh(holder, settings) == {"status": "not_configured"}

    repository.apply_secret_settings(
        {"vworld": "db-vworld-key-0004"}, settings.optional_credential_encryption_key()
    )
    assert address_refresh.configured(settings, repository.engine) is True
    seen: dict[str, object] = {}

    class FakeResolver:
        provider_id = address_refresh.VworldKakaoAddressResolver.provider_id

        def __init__(self, **kwargs: object) -> None:
            seen.update(kwargs)

        def close(self) -> None:
            seen["closed"] = True

    monkeypatch.setattr(address_refresh, "VworldKakaoAddressResolver", FakeResolver)
    monkeypatch.setattr(
        address_refresh, "refresh_reverse_addresses", lambda *args, **kwargs: {"status": "ok"}
    )
    assert address_refresh.run_address_refresh(holder, settings) == {"status": "ok"}
    assert seen["vworld_key"] == "db-vworld-key-0004"
    assert seen["kakao_key"] is None
    assert seen["closed"] is True


def test_secret_hint_masks_values() -> None:
    assert secret_hint("1234", configured=True) == "***1234"
    assert secret_hint(None, configured=True) == "***"
    assert secret_hint(None, configured=False) is None
