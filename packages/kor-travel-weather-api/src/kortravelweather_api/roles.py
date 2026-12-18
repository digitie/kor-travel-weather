"""관리자 역할(viewer ⊂ operator ⊂ admin)과 관리 경로 가드.

역할 이름·계층·해석은 공용 ``kortravelcommon.admin_roles``(ADR-024)를 쓴다. 이 모듈은 Weather의
header 이름, 길이 상한, 개발 환경 단일 관리자 fallback만 더한다.

- ``viewer``: 조회
- ``operator``: 수집 실행·운영 조작(위치 추가·비활성화, Dagster 실행·일정 조작)
- ``admin``: 설정·provider 키·파괴적 작업(실행 강제 종료)

역할은 관리 웹(Next.js) 서버가 세션 설정(``KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES``)에서 읽어
``x-kor-travel-weather-roles`` header로 넘긴다. 이 header는 admin token과 함께 올 때만 믿는다.
production에서 header가 없거나 형식이 틀리면 403이다. 개발 환경에서 header가 없으면 기존 단일
관리자처럼 ``admin``으로 본다(형식이 틀린 header는 개발에서도 403).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Literal, cast

from fastapi import HTTPException, Request
from kortravelcommon import admin_roles

from .auth import require_admin

AdminRole = Literal["viewer", "operator", "admin"]
#: 낮은 권한부터. 뒤의 역할은 앞의 역할을 모두 포함한다(공용 ``BASELINE_ROLES``).
ROLE_ORDER = cast(tuple[AdminRole, ...], admin_roles.BASELINE_ROLES)
#: 기존 header 이름을 유지한다(공용 M8.1 형식 ``X-<AppId>-Roles``와 같은 모양).
ADMIN_ROLES_HEADER = "x-kor-travel-weather-roles"
_MAX_HEADER_LENGTH = 128


def parse_roles(raw: str | None) -> frozenset[AdminRole] | None:
    """쉼표로 구분한 역할 목록을 읽는다. 비었거나 모르는 역할이 있으면 ``None``이다."""
    if raw is None or len(raw) > _MAX_HEADER_LENGTH:
        return None
    try:
        roles = admin_roles.parse_roles_header(raw, allowed=ROLE_ORDER)
    except ValueError:
        return None
    return cast(frozenset[AdminRole], roles) if roles else None


def expand_roles(roles: frozenset[AdminRole]) -> tuple[AdminRole, ...]:
    """계층을 펼친다. ``admin``이면 세 역할 모두를 낮은 순서로 돌려준다."""
    expanded = admin_roles.expand_roles(roles)
    return tuple(role for role in ROLE_ORDER if role in expanded)


def request_roles(request: Request) -> tuple[AdminRole, ...]:
    """admin token을 통과한 요청의 실효 역할. 판정 불가면 403이다."""
    raw = request.headers.get(ADMIN_ROLES_HEADER)
    roles = parse_roles(raw)
    if roles is None:
        if raw is None and not request.app.state.settings.is_production:
            return ROLE_ORDER
        raise HTTPException(status_code=403, detail="관리자 역할을 확인할 수 없습니다.")
    return expand_roles(roles)


def require_role(required: AdminRole) -> Callable[[Request], Awaitable[tuple[AdminRole, ...]]]:
    """admin token(fail-closed)을 먼저 확인하고 ``required`` 이상의 역할을 요구한다."""

    async def dependency(request: Request) -> tuple[AdminRole, ...]:
        await require_admin(request)
        roles = request_roles(request)
        if not admin_roles.has_role(roles, required):
            raise HTTPException(status_code=403, detail="이 작업을 할 권한이 없습니다.")
        return roles

    dependency.__name__ = f"require_{required}"
    return dependency


require_viewer = require_role("viewer")
require_operator = require_role("operator")
require_admin_role = require_role("admin")
