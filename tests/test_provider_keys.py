"""관리 화면에서 바꾸는 외부 API 키: 공용 계약 시험과 Weather만의 규칙."""

from __future__ import annotations

import os
from types import SimpleNamespace

import pytest
from alembic.config import Config
from cryptography.fernet import Fernet
from kortravelcommon.provider_keys import ProviderKeys, ProviderKeyUnavailable
from kortravelcommon.secrets import SecretCipher
from kortravelcommon.testing.provider_keys import PROVIDER_KEY_CASES, run_provider_key_case
from sqlalchemy import create_engine, text

from alembic import command
from kortravelweather import address_refresh, provider_keys
from kortravelweather.provider_keys import (
    PROVIDER_KEYS,
    build_provider_keys,
    effective_key,
    environment_key,
)
from kortravelweather.providers import create_configured_provider
from kortravelweather.repository import PROVIDER_KEYS_TABLE, WeatherRepository
from kortravelweather.settings import WeatherSettings, get_settings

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
            "TRUNCATE weather_provider_keys, weather_admin_audit_events RESTART IDENTITY"
        ))
    yield repo
    repo.engine.dispose()


def _settings(**values: object) -> WeatherSettings:
    return WeatherSettings(**{
        "_env_file": None,
        "environment": "development",
        "database_url": TEST_DATABASE_URL,
        "credential_encryption_key": SecretCipher.generate_key(),
        **values,
    })


def _audits(repository: WeatherRepository) -> list[tuple]:
    with repository.engine.connect() as connection:
        return [tuple(row) for row in connection.execute(text(
            "SELECT actor, action, target, payload FROM weather_admin_audit_events ORDER BY id"
        ))]


@pytest.mark.parametrize("case", PROVIDER_KEY_CASES, ids=lambda case: case.__name__)
def test_common_contract(case, repository: WeatherRepository) -> None:
    """공용 규칙을 Weather의 표와 감사 함수로 확인한다(옛 암호문 읽기, 교체, 30초 갱신 등)."""

    def make(encryption_key, environment):
        return ProviderKeys(
            create_engine(TEST_DATABASE_URL), PROVIDER_KEYS_TABLE, PROVIDER_KEYS,
            environment=environment.get, audit=provider_keys._record_audit,
            cipher=SecretCipher.from_value(encryption_key, required=False),
        )

    run_provider_key_case(
        case, make, names=("weatherapi", "vworld"), audit_count=lambda: len(_audits(repository))
    )


def test_allow_list_covers_keyed_providers_and_geocoders() -> None:
    assert [key.name for key in PROVIDER_KEYS][-2:] == ["vworld", "kakao"]
    assert {key.name for key in PROVIDER_KEYS} == {
        "python-kma-api", "python-airkorea-api", "python-khoa-api", "python-krforest-api",
        "python-krex-api", "weatherapi", "openweathermap", "visual_crossing", "tomorrow_io",
        "weatherbit", "weatherstack", "accuweather", "vworld", "kakao",
    }
    fields = {name.upper() for name in WeatherSettings.model_fields}
    for key in PROVIDER_KEYS:
        assert key.env_var.removeprefix("KOR_TRAVEL_WEATHER_") in fields


def test_environment_rules() -> None:
    settings = _settings(weatherapi_api_key="env-weatherapi-0001", vworld_api_key="  ")
    assert effective_key("weatherapi", settings=settings) == "env-weatherapi-0001"
    # 공백뿐인 값은 설정되지 않은 것으로 본다.
    assert environment_key(settings, "vworld") is None
    # 에어코리아 키가 없으면 공공데이터포털 공유 키를 쓴다.
    shared = _settings(data_go_kr_service_key="shared-data-go-kr-key")
    assert environment_key(shared, "python-airkorea-api") == "shared-data-go-kr-key"
    own = _settings(data_go_kr_service_key="shared-data-go-kr-key", airkorea_api_key="own-air-key")
    assert environment_key(own, "python-airkorea-api") == "own-air-key"


def test_saved_key_is_used_from_the_next_client_without_restart(
    repository: WeatherRepository,
) -> None:
    settings = _settings(weatherapi_api_key="env-weatherapi-0001", enabled_providers=["weatherapi"])

    def client_key() -> str:
        return create_configured_provider(
            "weatherapi", settings=settings, repository=repository
        ).api_key

    assert client_key() == "env-weatherapi-0001"
    keys = build_provider_keys(repository.engine, settings)
    keys.save({"weatherapi": "db-weatherapi-0002"}, actor="operator")
    assert client_key() == "db-weatherapi-0002"
    keys.save({"weatherapi": None}, actor=None)
    assert client_key() == "env-weatherapi-0001"
    assert _audits(repository) == [
        ("operator", "provider_key.set", "weatherapi", {}),
        ("admin-token", "provider_key.clear", "weatherapi", {}),
    ]


@pytest.mark.parametrize("other_key", [None, SecretCipher.generate_key()])
def test_unreadable_key_stops_only_that_provider(
    repository: WeatherRepository, other_key: str | None
) -> None:
    """저장한 값을 풀 수 없으면 환경 설정으로 넘어가지 않는다. 다른 제공처는 그대로 쓴다."""
    build_provider_keys(repository.engine, _settings()).save(
        {"weatherapi": "db-weatherapi-0002"}, actor=None
    )
    settings = _settings(
        credential_encryption_key=other_key, enabled_providers=["weatherapi", "openweathermap"],
        weatherapi_api_key="env-weatherapi-0001", openweathermap_api_key="env-openweather-0001",
    )
    with pytest.raises(ProviderKeyUnavailable) as caught:
        create_configured_provider("weatherapi", settings=settings, repository=repository)
    assert "0001" not in str(caught.value) and "0002" not in str(caught.value)
    assert create_configured_provider(
        "openweathermap", settings=settings, repository=repository
    ).api_key == "env-openweather-0001"


def test_address_refresh_uses_saved_keys(
    repository: WeatherRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _settings()
    holder = SimpleNamespace(engine=repository.engine)
    assert address_refresh.configured(settings, repository.engine) is False
    assert address_refresh.run_address_refresh(holder, settings) == {"status": "not_configured"}

    build_provider_keys(repository.engine, settings).save(
        {"vworld": "db-vworld-key-0004"}, actor=None
    )
    assert address_refresh.configured(settings) is False
    assert address_refresh.configured(settings, repository.engine) is True
    # 풀 수 없는 값도 "설정됨"으로 보이고, 실행은 다른 키로 넘어가지 않고 멈춘다.
    stranger = _settings(kakao_rest_api_key=None)
    assert address_refresh.configured(stranger, repository.engine) is True
    with pytest.raises(ProviderKeyUnavailable):
        address_refresh.run_address_refresh(holder, stranger)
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


def test_0066_moves_saved_keys_without_decrypting_and_can_go_back(monkeypatch) -> None:
    """암호문이 그대로 옮겨지고 새 코드로 풀린다. 내리면 그 사이 바꾼 것까지 옛 표로 간다."""
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", TEST_DATABASE_URL)
    get_settings.cache_clear()
    engine = create_engine(TEST_DATABASE_URL)
    key = SecretCipher.generate_key()
    values = {"weatherapi": "old-weatherapi-0001", "vworld": "old-vworld-0002",
              "kakao": "old-kakao-0003"}
    # 옛 코드가 쓰던 것과 같은 Fernet token이다.
    sealed = {name: Fernet(key).encrypt(value.encode()).decode() for name, value in values.items()}
    old_rows = text(
        "SELECT provider, ciphertext, fingerprint, last4, updated_at, updated_by "
        "FROM weather_provider_credentials ORDER BY provider"
    )
    # 환경 설정에 다른 값을 넣어 그 값으로 넘어가지 않는 것도 본다.
    settings = _settings(credential_encryption_key=key, weatherapi_api_key="env-weatherapi-9999")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0065_export_prebuilt_drop")
        with engine.begin() as connection:
            for name, token in sealed.items():
                connection.execute(text(
                    "INSERT INTO weather_provider_credentials (provider, ciphertext, fingerprint, "
                    "last4, created_at, updated_at, updated_by) VALUES (:name, :token, 'print', "
                    ":last4, '2026-10-01T00:00:00Z', '2026-11-02T03:04:05Z', 'operator')"
                ), {"name": name, "token": token, "last4": values[name][-4:]})
            before = connection.execute(old_rows).all()

        command.upgrade(config, "0066_provider_keys")
        with engine.connect() as connection:
            moved = connection.execute(text(
                "SELECT key, ciphertext, hint, updated_at, updated_by "
                "FROM weather_provider_keys ORDER BY key"
            )).all()
        assert [tuple(row) for row in moved] == [
            (row.provider, row.ciphertext, row.last4, row.updated_at, row.updated_by)
            for row in before
        ]
        keys = build_provider_keys(engine, settings)
        assert {name: keys.get(name) for name in values} == values

        # 바꾸지 않고 내리면 옛 표가 그대로다.
        command.downgrade(config, "0065_export_prebuilt_drop")
        with engine.connect() as connection:
            assert connection.execute(old_rows).all() == before

        # 새 버전에서 하나를 바꾸고 하나를 지운 뒤 내린다.
        command.upgrade(config, "0066_provider_keys")
        build_provider_keys(engine, settings).save(
            {"weatherapi": "new-weatherapi-0004", "kakao": None}, actor="operator"
        )
        command.downgrade(config, "0065_export_prebuilt_drop")
        with engine.connect() as connection:
            after = {row.provider: row for row in connection.execute(old_rows)}
        assert set(after) == {"weatherapi", "vworld"}
        assert after["vworld"].ciphertext == sealed["vworld"]
        assert after["vworld"].fingerprint == "print"
        assert after["weatherapi"].last4 == "0004"
        assert Fernet(key).decrypt(after["weatherapi"].ciphertext.encode()) == (
            b"new-weatherapi-0004"
        )
        command.upgrade(config, "head")
    finally:
        engine.dispose()
        get_settings.cache_clear()
