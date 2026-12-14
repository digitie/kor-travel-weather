"""Admin and service-read authentication dependencies."""

from __future__ import annotations

from fastapi import HTTPException, Request
from kortravelcommon.auth import constant_time_equal

#: ADR-107 상세 읽기 token header. admin token header(``x-admin-token``)와 다르다.
SERVICE_READ_TOKEN_HEADER = "x-kor-travel-weather-service-token"


async def require_admin(request: Request) -> None:
    settings = request.app.state.settings
    expected = settings.require_admin_token()
    supplied = request.headers.get("x-admin-token") or ""
    # Development intentionally permits local UI without a token. Production
    # always fails closed through WeatherSettings.require_admin_token().
    if expected is not None and not constant_time_equal(supplied, expected):
        raise HTTPException(status_code=401, detail="admin token이 필요합니다.")


async def require_service_reader(request: Request) -> None:
    """``/v1/service/weather/*``(ADR-107) 읽기 token. admin token은 받지 않는다.

    - token이 설정돼 있으면 상수시간 비교로 맞아야 한다(없거나 다르면 401).
    - production에서 token이 없으면 표면이 꺼진 것이다(404) — admin token으로 대신 열지 않는다.
    - development에서 token이 없으면 admin 표면과 같이 열어 둔다(로컬 UI·시험).
    """
    settings = request.app.state.settings
    expected = settings.require_service_read_token()
    if expected is None:
        if settings.is_production:
            raise HTTPException(status_code=404, detail="Not Found")
        return
    supplied = request.headers.get(SERVICE_READ_TOKEN_HEADER) or ""
    if not constant_time_equal(supplied.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="service read token이 필요합니다.")
