"""관리 화면에서 바꾸는 외부 API 키. 저장·읽기 규칙은 ``kortravelcommon.provider_keys``가 갖는다.

여기에는 Weather만의 것이 있다: 키 목록, 환경 설정을 읽는 규칙, 감사 기록, 저장소 만들기.

실효 값은 DB에 저장한 값, 없으면 환경 설정의 값이다. 저장한 값을 풀 수 없으면 환경 설정으로 대신하지
않고 그 키를 쓰는 작업만 멈춘다(``ProviderKeyUnavailable``).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from kortravelcommon.provider_keys import ProviderKey, ProviderKeyChange, ProviderKeys
from sqlalchemy import insert

from .providers.catalog import PROVIDER_CATALOG
from .repository import PROVIDER_KEYS_TABLE, AdminAuditEventRow
from .settings import CREDENTIAL_KEY_ENV

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, Engine

    from .settings import WeatherSettings

#: 주소 갱신에 쓰는 키 이름 → ``WeatherSettings`` 필드.
_ADDRESS_FIELDS = {"vworld": "vworld_api_key", "kakao": "kakao_rest_api_key"}


def _env(field: str) -> str:
    return f"KOR_TRAVEL_WEATHER_{field.upper()}"


#: 허용 목록이자 화면 순서. 인증이 필요한 수집 제공처와 주소 갱신 키만 받는다.
PROVIDER_KEYS: tuple[ProviderKey, ...] = (
    *(
        ProviderKey(spec.key, spec.label, _env(spec.credential_field))
        for spec in PROVIDER_CATALOG
        if spec.auth_required and spec.credential_field
    ),
    ProviderKey("vworld", "VWorld 주소 API", _env(_ADDRESS_FIELDS["vworld"])),
    ProviderKey("kakao", "카카오 로컬 REST API", _env(_ADDRESS_FIELDS["kakao"])),
)


def environment_key(settings: WeatherSettings, name: str) -> str | None:
    """환경 설정의 값. 에어코리아의 공공데이터포털 공유 키 규칙은 ``provider_api_key``가 갖는다."""
    field = _ADDRESS_FIELDS.get(name)
    if field is None:
        value = settings.provider_api_key(name)
    else:
        secret = getattr(settings, field)
        value = secret.get_secret_value() if secret else None
    return (value or "").strip() or None


def _record_audit(connection: Connection, changes: tuple[ProviderKeyChange, ...]) -> None:
    """저장과 같은 트랜잭션에서 이름, 동작, 사용자만 남긴다(값·암호문·힌트는 받지도 않는다)."""
    at = datetime.now(UTC)
    connection.execute(insert(AdminAuditEventRow), [
        {
            "at": at,
            "actor": (change.actor or "admin-token")[:64],
            "action": f"provider_key.{change.action}",
            "target": change.name,
            "payload": {},
        }
        for change in changes
    ])


def build_provider_keys(engine: Engine, settings: WeatherSettings) -> ProviderKeys:
    """저장소 하나를 만든다. 만들 때 DB를 읽지 않는다. 암호화 키의 형식이 틀리면 바로 실패한다."""
    return ProviderKeys(
        engine, PROVIDER_KEYS_TABLE, PROVIDER_KEYS,
        environment=lambda name: environment_key(settings, name),
        cipher=settings.credential_cipher(),
        key_env=CREDENTIAL_KEY_ENV,
        audit=_record_audit,
    )


def effective_key(
    name: str, *, settings: WeatherSettings, engine: Engine | None = None
) -> str | None:
    """client를 만들기 직전에 읽는 실효 값. ``engine``이 없으면 환경 설정만 본다.

    수집 run은 짧은 프로세스라 부를 때마다 DB를 새로 읽는다. 그래서 관리 화면에서 바꾼 값이 재시작
    없이 다음 수집부터 쓰인다.
    """
    if engine is None:
        return environment_key(settings, name)
    return build_provider_keys(engine, settings).get(name)
