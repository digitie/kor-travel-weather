"""공개 기상 조회의 세 인증 경로. 키와 사용량은 공용 런타임이 관리한다."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from kortravelcommon.external_keys.runtime import ApiKeyRejected, PublicApiKeys
from kortravelcommon.service_tokens import ServiceKey
from kortravelcommon.web.external_keys import ExternalReadPolicy, public_api_key_rejection
from sqlalchemy.ext.asyncio import create_async_engine

from kortravelweather.repository import PUBLIC_API_KEY_TABLES, WeatherRepository

from .auth import (
    ADMIN_ACTOR_HEADER,
    ADMIN_TOKEN_HEADER,
    LEGACY_ADMIN_ACTOR_HEADER,
    LEGACY_ADMIN_TOKEN_HEADER,
    SERVICE_READ_TOKEN_HEADER,
    require_configured_service_reader,
)
from .roles import ADMIN_ROLES_HEADER, require_viewer

POLICY = ExternalReadPolicy("weather", frozenset({
    "/v1/weather/regions",
    "/v1/weather/locations",
    "/v1/weather/locations/{location_id}",
    "/v1/weather/locations/{location_id}/latest",
    "/v1/weather/locations/{location_id}/forecast",
    "/v1/weather/nearby",
    "/v1/weather/resolve",
    "/v1/weather/markers",
    "/v1/weather/alert-events",
    "/v1/weather/wildfire-risk",
    "/v1/weather/mountain-forecasts",
    "/v1/weather/mountain-forecasts/{mountain_num}",
}))

_ADMIN_HEADERS = (
    ADMIN_TOKEN_HEADER, LEGACY_ADMIN_TOKEN_HEADER, ADMIN_ROLES_HEADER,
    ADMIN_ACTOR_HEADER, LEGACY_ADMIN_ACTOR_HEADER,
)


@asynccontextmanager
async def key_lifespan(app: FastAPI) -> AsyncIterator[None]:
    repository = app.state.repository
    if not isinstance(repository, WeatherRepository):
        yield
        return
    settings = app.state.settings
    engine = create_async_engine(
        repository.engine.url, hide_parameters=True, pool_pre_ping=True,
        pool_size=2, max_overflow=0, pool_timeout=2, connect_args={"connect_timeout": 2},
    )
    runtime = PublicApiKeys(engine, PUBLIC_API_KEY_TABLES, server_keys=(
        settings.service_read_key(),
        ServiceKey("admin", settings.admin_token, strict=False),
        ServiceKey("metrics", settings.metrics_token, strict=False),
    ))
    app.state.public_key_engine = engine
    app.state.public_keys = runtime
    try:
        await runtime.start()
        yield
    finally:
        try:
            await runtime.stop()
        finally:
            app.state.public_keys = None
            await engine.dispose()


def require_proxy(request: Request) -> None:
    if not request.app.state.settings.require_admin_token():
        raise HTTPException(401, "관리자 인증이 필요합니다.")
    if any(len(request.headers.getlist(name)) > 1 for name in _ADMIN_HEADERS):
        raise HTTPException(401, "중복된 관리자 인증입니다.")
    if ADMIN_ROLES_HEADER not in request.headers:
        raise HTTPException(403, "관리자 역할이 필요합니다.")


async def require_weather_read(request: Request) -> None:
    admin = any(name in request.headers for name in _ADMIN_HEADERS)
    service = SERVICE_READ_TOKEN_HEADER in request.headers
    external = POLICY.presented(request)
    if sum((admin, service, external)) > 1 or "authorization" in request.headers:
        raise HTTPException(401, "인증 수단을 하나만 보내세요.")
    if admin:
        require_proxy(request)
        await require_viewer(request)
        return
    if service:
        await require_configured_service_reader(request)
        return
    runtime = request.app.state.public_keys
    try:
        if runtime is None:
            raise ApiKeyRejected("unavailable" if external else "missing")
        POLICY.check(request, runtime)
    except ApiKeyRejected as exc:
        raise public_api_key_rejection(exc) from None
