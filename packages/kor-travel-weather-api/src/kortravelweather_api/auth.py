"""Admin and service-read authentication dependencies."""

from __future__ import annotations

import re

from fastapi import HTTPException, Request
from kortravelcommon.auth import constant_time_equal
from kortravelcommon.ops.context import actor_var
from kortravelcommon.service_tokens import ServiceKey, ServiceTokenRejected, ServiceTokenUsage
from kortravelcommon.web.service_tokens import hidden_rejection, service_token_dependency

#: 관리 웹 서버가 보내는 admin token header. 새 이름과 옛 이름을 함께 받는다. 보내는 쪽을 모두
#: 옮긴 뒤 옛 이름을 뺀다.
ADMIN_TOKEN_HEADER = "x-kor-travel-weather-admin-proxy-secret"
LEGACY_ADMIN_TOKEN_HEADER = "x-admin-token"
#: ADR-107 상세 읽기 token header. admin token header와 다르다.
SERVICE_READ_TOKEN_HEADER = "x-kor-travel-weather-service-token"
#: 관리 웹(Next.js) 서버가 확인한 로그인 계정의 이름. 브라우저 header는 proxy가 버리고
#: 서버가 다시 채운다. admin token과 함께 온 경우에만 믿는다. 옛 이름도 함께 받는다.
ADMIN_ACTOR_HEADER = "x-kor-travel-weather-actor"
LEGACY_ADMIN_ACTOR_HEADER = "x-weather-admin-actor"
#: 키를 바꿀 때 옛 키를 꺼도 되는지 보는 지표(프로세스별).
SERVICE_READ_USAGE = ServiceTokenUsage("weather", ["service-read"])
#: 서버가 계정 없이 admin token만으로 부른 요청의 이름.
DEFAULT_ADMIN_ACTOR = "admin-token"
_ACTOR_PATTERN = re.compile(r"^[A-Za-z0-9._@-]{1,64}$")


def _header(request: Request, name: str, legacy: str) -> str | None:
    """새 이름과 옛 이름으로 온 값. 둘 다 왔는데 다르면 ``ValueError``다."""
    current, old = request.headers.get(name), request.headers.get(legacy)
    if current is not None and old is not None and not constant_time_equal(current, old):
        raise ValueError("같은 뜻의 header 두 개의 값이 다릅니다.")
    return old if current is None else current


def supplied_admin_token(request: Request) -> str:
    """요청이 보낸 admin token. 없거나 두 이름의 값이 다르면 빈 문자열이다."""
    try:
        return _header(request, ADMIN_TOKEN_HEADER, LEGACY_ADMIN_TOKEN_HEADER) or ""
    except ValueError:
        return ""


async def require_admin(request: Request) -> None:
    settings = request.app.state.settings
    expected = settings.require_admin_token()
    supplied = supplied_admin_token(request)
    # Development intentionally permits local UI without a token. Production
    # always fails closed through WeatherSettings.require_admin_token().
    if expected is not None and not constant_time_equal(supplied, expected):
        raise HTTPException(status_code=401, detail="admin token이 필요합니다.")
    try:
        bind_actor(request)
    except ValueError as exc:
        raise HTTPException(status_code=403, detail="관리자 계정을 확인할 수 없습니다.") from exc


def bind_actor(request: Request) -> str | None:
    """admin token을 통과한 요청의 계정 이름. 호출 기록과 로그에도 같은 이름을 남긴다.

    header가 없으면 ``None``이다. 형식이 틀리면 ``ValueError``다. 다른 이름으로 기록하지 않는다.
    """
    supplied = _header(request, ADMIN_ACTOR_HEADER, LEGACY_ADMIN_ACTOR_HEADER)
    if supplied is None:
        return None
    if _ACTOR_PATTERN.fullmatch(supplied) is None:
        raise ValueError("관리자 계정 이름의 형식이 틀렸습니다.")
    request.state.actor = supplied
    actor_var.set(supplied)
    return supplied


def admin_actor(request: Request) -> str:
    """작업 기록에 남길 이름. ``require_admin``을 통과한 요청에서만 부른다."""
    return getattr(request.state, "actor", None) or DEFAULT_ADMIN_ACTOR


def _service_read_rejection(rejected: ServiceTokenRejected) -> HTTPException:
    if rejected.reason == "unconfigured":
        return hidden_rejection(rejected)
    return HTTPException(status_code=401, detail="service read token이 필요합니다.")


def _service_read_keys(request: Request) -> tuple[ServiceKey, ...]:
    return (request.app.state.settings.service_read_key(),)


#: ``/v1/service/weather/*``(ADR-107) 읽기 키. 지금 키와 다음 키를 받고 admin token은 받지 않는다.
#: 맞지 않으면 401, production에서 키가 없으면 표면이 꺼진 것이라 404다.
require_configured_service_reader = service_token_dependency(
    _service_read_keys,
    header=SERVICE_READ_TOKEN_HEADER,
    usage=SERVICE_READ_USAGE,
    on_reject=_service_read_rejection,
)
#: development는 키를 하나도 설정하지 않았을 때만 admin 표면과 같이 열어 둔다(로컬 UI·시험).
_check_service_read_open = service_token_dependency(
    _service_read_keys,
    header=SERVICE_READ_TOKEN_HEADER,
    allow_unconfigured=True,
    usage=SERVICE_READ_USAGE,
    on_reject=_service_read_rejection,
)


async def require_service_reader(request: Request) -> None:
    if request.app.state.settings.is_production:
        await require_configured_service_reader(request)
    else:
        await _check_service_read_open(request)
