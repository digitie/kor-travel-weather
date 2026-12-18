"""관리자 "설정" 화면이 다루는 비밀값(provider 키)의 허용 목록과 실효값 해석.

실효값은 항상 **DB override → 환경변수** 순서다. DB override는 기존 암호화 저장소
(``weather_provider_credentials``, common ``SecretCipher``·Fernet)에 설정 키 이름으로 저장한다. 평문 키-값 표를
따로 두지 않는 이유는 provider 키를 DB에 평문으로 남기지 않기 위해서다.

API와 Dagster는 client를 만드는 그 순간에 이 순서로 다시 읽으므로, 관리 화면에서 바꾼
값은 재시작 없이 다음 수집 실행부터 쓰인다.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from sqlalchemy import select

from .providers.catalog import PROVIDER_CATALOG
from .repository import ProviderCredentialRow, read_secret_override

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

    from .settings import WeatherSettings

SecretSource = Literal["db", "env", "none"]

#: 비밀값 hint에 쓰는 가림 문자열. 원문은 끝 4자만 보인다.
SECRET_MASK = "***"


@dataclass(frozen=True, slots=True)
class SecretSettingSpec:
    """설정 화면에서 쓸 수 있는 비밀값 하나."""

    key: str
    label: str
    #: 환경변수 fallback을 읽는 ``WeatherSettings`` 필드 이름.
    settings_field: str
    #: 운영자 안내용 대표 환경변수 이름.
    env_var: str


def _provider_specs() -> tuple[SecretSettingSpec, ...]:
    return tuple(
        SecretSettingSpec(
            key=spec.key,
            label=spec.label,
            settings_field=spec.credential_field,
            env_var=f"KOR_TRAVEL_WEATHER_{spec.credential_field.upper()}",
        )
        for spec in PROVIDER_CATALOG
        if spec.auth_required and spec.credential_field
    )


#: 허용 목록. 인증이 필요한 수집 provider와 주소 갱신(VWorld·카카오) 키만 받는다.
SECRET_SETTING_SPECS: tuple[SecretSettingSpec, ...] = (
    *_provider_specs(),
    SecretSettingSpec(
        key="vworld",
        label="VWorld 주소 API",
        settings_field="vworld_api_key",
        env_var="KOR_TRAVEL_WEATHER_VWORLD_API_KEY",
    ),
    SecretSettingSpec(
        key="kakao",
        label="카카오 로컬 REST API",
        settings_field="kakao_rest_api_key",
        env_var="KOR_TRAVEL_WEATHER_KAKAO_REST_API_KEY",
    ),
)
SECRET_SETTING_KEYS = frozenset(spec.key for spec in SECRET_SETTING_SPECS)
_SPECS_BY_KEY = {spec.key: spec for spec in SECRET_SETTING_SPECS}


def secret_setting_spec(key: str) -> SecretSettingSpec:
    """허용 목록의 설정 키를 돌려준다. 목록 밖이면 ``KeyError``다."""
    return _SPECS_BY_KEY[key]


def environment_secret(settings: WeatherSettings, key: str) -> str | None:
    """설정 키 하나의 환경변수 값을 돌려준다(빈 값은 ``None``)."""
    spec = secret_setting_spec(key)
    if spec.key in {item.key for item in PROVIDER_CATALOG}:
        # provider 키는 AirKorea의 data.go.kr 공유 키 fallback 같은 기존 규칙을 따른다.
        value = settings.provider_api_key(spec.key)
    else:
        secret = getattr(settings, spec.settings_field)
        value = secret.get_secret_value() if secret else None
    value = value.strip() if value else None
    return value or None


def resolve_secret(
    key: str, *, settings: WeatherSettings, engine: Engine | None = None
) -> str | None:
    """실효 비밀값: DB override가 있으면 그것, 없으면 환경변수 값."""
    if engine is not None:
        database_value = read_secret_override(
            engine, key, settings.credential_cipher()
        )
        if database_value:
            return database_value
    return environment_secret(settings, key)


def secret_configured(
    key: str, *, settings: WeatherSettings, engine: Engine | None = None
) -> bool:
    """복호화 없이 실효값이 있는지만 확인한다(DB 행 또는 환경변수)."""
    if environment_secret(settings, key):
        return True
    if engine is None:
        return False
    with engine.connect() as connection:
        return connection.execute(
            select(ProviderCredentialRow.provider).where(ProviderCredentialRow.provider == key)
        ).first() is not None


def secret_hint(last4: str | None, *, configured: bool) -> str | None:
    """짧은 가림 hint. 값이 없으면 ``None``, 짧은 키는 끝자리도 보이지 않는다."""
    if not configured:
        return None
    return f"{SECRET_MASK}{last4}" if last4 else SECRET_MASK
