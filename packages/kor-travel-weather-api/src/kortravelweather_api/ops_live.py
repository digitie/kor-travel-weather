# SPDX-License-Identifier: GPL-3.0-or-later
"""Weather operations capabilities and Common live transport."""

from __future__ import annotations

import hmac
from contextlib import asynccontextmanager
from dataclasses import replace
from time import monotonic
from typing import TYPE_CHECKING, Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from kortravelcommon.ops.action_handler import ActionAccess
from kortravelcommon.ops.capabilities import build_ops_capabilities
from kortravelcommon.ops.collection_console import COLLECTION_ACTIONS
from kortravelcommon.ops.live import (
    DEFAULT_TOPICS,
    LiveHub,
    LiveLimits,
    Principal,
    app_topic,
    build_live_router,
)
from kortravelcommon.ops.models import OpsCapabilities, OpsEnvelope, OpsMeta, OpsProblem
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from kortravelweather.ops_console import OPS_CONSOLE_SCHEMA, SYNC_CONSOLE_TOPIC

from .auth import bind_actor
from .ops_access import (
    ACTION_SCOPES,
    ACTION_SPECS,
    ADMIN_ACTOR,
    AUDIT_SCOPE,
    action_access,
)
from .response import request_id
from .roles import ADMIN_ROLES_HEADER, ROLE_ORDER, expand_roles, parse_roles

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from fastapi import FastAPI

    from kortravelweather.settings import WeatherSettings

OPS_PREFIX = "/v1/ops"
ADMIN_OPS_SCOPES = frozenset({
    "ops:read", "ops:logs", "ops:metrics", AUDIT_SCOPE, *ACTION_SCOPES.values(),
})
#: 공용 동작 등급 3 이상(실행 강제 종료)은 파괴적 작업이라 admin만 쓴다.
#: 수집 주기 변경은 등급이 낮아도 모든 회차에 영향을 주므로 admin만 쓴다.
DESTRUCTIVE_ACTION_TIER = 3
_GRANTED_SCOPES = frozenset({AUDIT_SCOPE, *ACTION_SCOPES.values()})
OPERATOR_ACTION_SCOPES = frozenset(
    scope for name, scope in ACTION_SCOPES.items()
    if ACTION_SPECS[name][1] < DESTRUCTIVE_ACTION_TIER and name not in COLLECTION_ACTIONS
)


def role_ops_scopes(top: str) -> frozenset[str]:
    """역할별 ops scope. 배포가 허용한 ``ADMIN_OPS_SCOPES`` 안에서만 좁힌다."""
    if top == "admin":
        return ADMIN_OPS_SCOPES
    allowed_actions = OPERATOR_ACTION_SCOPES if top == "operator" else frozenset()
    return frozenset(
        scope for scope in ADMIN_OPS_SCOPES
        if scope not in _GRANTED_SCOPES or scope in allowed_actions
    )


_BRIDGE_TOPICS = {"dagster.run", "dagster.step", "failure.signature"}


class OpsHttpError(Exception):
    def __init__(
        self, status: int, code: str, title: str, *, result: str | None = None,
        action_id: str | None = None,
    ) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.title = title
        self.result = result
        self.action_id = action_id


def ops_problem(request: Request, exc: OpsHttpError) -> JSONResponse:
    rid = request_id(request)
    request.state.ops_error_code = exc.code
    return JSONResponse(
        {
            "type": "about:blank",
            "title": exc.title,
            "status": exc.status,
            "code": exc.code,
            "request_id": rid,
            "errors": [],
            **({"result": exc.result, "action_id": exc.action_id}
               if exc.result is not None or exc.action_id is not None else {}),
        },
        status_code=exc.status,
        media_type="application/problem+json",
        headers={"X-Request-ID": rid, "Cache-Control": "no-store"},
    )


class WeatherLiveHub(LiveHub):
    @asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        try:
            yield
        finally:
            try:
                await self.shutdown()
            finally:
                await self.engine.dispose()


async def require_ops_admin(request: Request) -> Principal:
    # 관리 웹 서버의 token을 먼저 확인하고, 그 서버가 넣은 계정 이름과 역할만 읽는다.
    denied = OpsHttpError(
        403, "FORBIDDEN", "Forbidden",
        result="rejected" if request.url.path.startswith(f"{OPS_PREFIX}/actions") else None,
    )
    expected = request.app.state.settings.require_admin_token()
    supplied = request.headers.get("x-admin-token", "").encode()
    if not expected or not hmac.compare_digest(supplied, expected.encode()):
        raise denied
    try:
        actor = bind_actor(request) or ADMIN_ACTOR
    except ValueError as exc:
        raise denied from exc
    raw = request.headers.get(ADMIN_ROLES_HEADER)
    roles = parse_roles(raw)
    if roles is None:
        # production은 역할 header가 없거나 틀리면 거부한다.
        # 개발은 header가 없을 때만 단일 관리자다.
        if raw is not None or request.app.state.settings.is_production:
            raise denied
        top = ROLE_ORDER[-1]
    else:
        top = expand_roles(roles)[-1]
    return Principal(sub=actor, scopes=role_ops_scopes(top))


async def require_ops_access(
    request: Request,
    principal: Annotated[Principal, Depends(require_ops_admin)],
) -> ActionAccess:
    if not principal.sub.strip() or "ops:read" not in principal.scopes:
        raise OpsHttpError(403, "FORBIDDEN", "Forbidden")
    return action_access(principal, request.app.state.settings.ops_action_grants)


OpsAccess = Annotated[ActionAccess, Depends(require_ops_access)]


def install_ops_live(
    app: FastAPI, settings: WeatherSettings, *, rest_capabilities: tuple[str, ...] = (),
    actions: tuple[str, ...] = (),
) -> WeatherLiveHub:
    secret = settings.ops_live_ticket_secret
    key = secret.get_secret_value() if secret is not None else ""
    if key and (key != key.strip() or len(key.encode("utf-8")) < 32):
        raise ValueError("KT_OPS_LIVE_TICKET_SECRET requires at least 32 bytes without padding")
    admin_token = settings.require_admin_token()
    if key and key in {
        admin_token,
        settings.require_metrics_token(),
        *settings.service_read_tokens(),
    }:
        raise ValueError("KT_OPS_LIVE_TICKET_SECRET must differ from Weather API tokens")
    origins = settings.ops_live_allowed_origins if key else ()
    enabled = bool(origins)
    topics = [
        # 동작 이벤트에는 계정 이름이 있고 공용 채널은 계정으로 거르지 않는다. 관리자만 구독한다.
        replace(topic, scope=AUDIT_SCOPE) if topic.name == "action" else topic
        for topic in DEFAULT_TOPICS
        if topic.name == "log.tail"
        or (actions and topic.name in {"action", "failure.signature"})
        or (settings.ops_bridge_enabled and topic.name in _BRIDGE_TOPICS)
    ]
    if settings.ops_bridge_enabled and actions:
        topics.append(app_topic("weather", SYNC_CONSOLE_TOPIC.rsplit(".", 1)[1],
                                durable=True, filter_keys=("dataset_key", "provider")))
    hub = WeatherLiveHub(
        create_async_engine(
            make_url(settings.database_url).set(drivername="postgresql+psycopg"),
            pool_size=3,
            max_overflow=2,
            pool_timeout=2,
            pool_pre_ping=True,
            hide_parameters=True,
            connect_args={
                "connect_timeout": 3,
                "application_name": "weather-ops-live",
                "options": "-c statement_timeout=4000 -c lock_timeout=1000",
            },
        ),
        OPS_CONSOLE_SCHEMA,
        audience=f"{settings.ops_app}-ops-live",
        ticket_keys=key,
        allowed_origins=origins,
        topics=topics,
        limits=LiveLimits(replay_concurrency=2),
    )

    async def require_live_admin(request: Request) -> Principal:
        if not enabled:
            raise OpsHttpError(404, "NOT_FOUND", "Not Found")
        return await require_ops_admin(request)

    async def handle_ops_error(request: Request, exc: Exception) -> Response:
        assert isinstance(exc, OpsHttpError)
        return ops_problem(request, exc)

    app.add_exception_handler(OpsHttpError, handle_ops_error)
    # Next owns the admin session and will mint origin-bound Common tickets.
    app.include_router(
        build_live_router(hub, authenticate=require_live_admin, issue_tickets=False),
        prefix=OPS_PREFIX,
    )
    router = APIRouter()

    @router.get(
        "/capabilities",
        response_model=OpsEnvelope[OpsCapabilities],
        responses={403: {"model": OpsProblem}},
    )
    async def capabilities(
        request: Request,
        response: Response,
        access: OpsAccess,
    ) -> OpsEnvelope[OpsCapabilities]:
        start = monotonic()
        response.headers["Cache-Control"] = "no-store"
        return OpsEnvelope[OpsCapabilities](
            data=build_ops_capabilities(
                access,
                capabilities=(*rest_capabilities, "live"),
                topics=hub.topics.values(),
                actions=actions,
                live_enabled=enabled,
            ),
            meta=OpsMeta(
                request_id=request_id(request),
                duration_ms=int((monotonic() - start) * 1000),
            ),
        )

    app.include_router(router, prefix=OPS_PREFIX)
    return hub
