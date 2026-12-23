"""Admin and service-read authentication dependencies."""

from __future__ import annotations

import re

from fastapi import HTTPException, Request
from kortravelcommon.auth import constant_time_equal
from kortravelcommon.service_tokens import ServiceKey, ServiceTokenRejected, ServiceTokenUsage
from kortravelcommon.web.service_tokens import hidden_rejection, service_token_dependency

#: ADR-107 상세 읽기 token header. admin token header(``x-admin-token``)와 다르다.
SERVICE_READ_TOKEN_HEADER = "x-kor-travel-weather-service-token"
#: 관리 웹(Next.js) 서버가 검증한 세션 사용자 이름. 브라우저 header는 proxy가 버리고
#: 서버가 다시 채운다. admin token과 함께 온 경우에만 의미가 있다.
ADMIN_ACTOR_HEADER = "x-weather-admin-actor"
#: 키를 바꿀 때 옛 키를 꺼도 되는지 보는 지표(프로세스별).
SERVICE_READ_USAGE = ServiceTokenUsage("weather", ["service-read"])
#: actor header가 없거나 형식이 맞지 않을 때의 기본 actor.
DEFAULT_ADMIN_ACTOR = "admin-token"
_ACTOR_PATTERN = re.compile(r"^[A-Za-z0-9._@-]{1,64}$")


async def require_admin(request: Request) -> None:
    settings = request.app.state.settings
    expected = settings.require_admin_token()
    supplied = request.headers.get("x-admin-token") or ""
    # Development intentionally permits local UI without a token. Production
    # always fails closed through WeatherSettings.require_admin_token().
    if expected is not None and not constant_time_equal(supplied, expected):
        raise HTTPException(status_code=401, detail="admin token이 필요합니다.")


def admin_actor(request: Request) -> str:
    """감사 기록에 남길 actor. ``require_admin``을 통과한 요청에서만 부른다."""
    supplied = (request.headers.get(ADMIN_ACTOR_HEADER) or "").strip()
    return supplied if _ACTOR_PATTERN.fullmatch(supplied) else DEFAULT_ADMIN_ACTOR


def _service_read_rejection(rejected: ServiceTokenRejected) -> HTTPException:
    if rejected.reason == "unconfigured":
        return hidden_rejection(rejected)
    return HTTPException(status_code=401, detail="service read token이 필요합니다.")


def _service_read_keys(request: Request) -> tuple[ServiceKey, ...]:
    return (request.app.state.settings.service_read_key(),)


#: ``/v1/service/weather/*``(ADR-107) 읽기 키. 지금 키와 다음 키를 받고 admin token은 받지 않는다.
#: 맞지 않으면 401, production에서 키가 없으면 표면이 꺼진 것이라 404다.
_check_service_read = service_token_dependency(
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
        await _check_service_read(request)
    else:
        await _check_service_read_open(request)
