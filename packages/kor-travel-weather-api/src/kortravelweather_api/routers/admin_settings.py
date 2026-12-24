"""관리자 "설정" 화면 API: provider 키 상태·쓰기와 로그인 기록.

외부 API 키의 모델과 저장은 ``kortravelcommon.provider_keys``가 갖는다. 저장한 값을 풀 수 없으면
``status.error``에 까닭을 싣고, 500을 내거나 환경 설정의 값으로 대신하지 않는다.

모든 경로는 ``require_admin``(admin token, 설정돼 있으면 fail-closed) 뒤에 있고, 역할은
설정 읽기·``/me``가 viewer, 키 쓰기·로그인과 작업 기록 읽기가 admin이다. 로그인 기록 쓰기는 관리 웹
서버의 인증 경계(세션 전)가 쓰므로 token만 요구한다. 비밀값은
응답·감사 기록 어디에도 원문으로 남지 않는다.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from functools import partial
from time import perf_counter
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from kortravelcommon.admin_checks import CheckRegistry, CheckResult
from kortravelcommon.provider_keys import ProviderKeys
from kortravelcommon.provider_keys.api import (
    ProviderKeySettings,
    ProviderKeyUpdate,
    provider_key_settings,
)
from kortravelcommon.settings import AuthEventOutcome, AuthEventType
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool

from kortravelweather.repository import WeatherRepository

from ..auth import admin_actor, require_admin
from ..response import Envelope, envelope
from ..roles import AdminRole, require_admin_role, require_viewer

settings_router = APIRouter(
    prefix="/v1/admin", tags=["admin"], dependencies=[Depends(require_admin)]
)

_CONTROL = re.compile(r"[\x00-\x1f\x7f]")


class AuthEventRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: int
    at: datetime
    type: AuthEventType
    outcome: AuthEventOutcome
    username: str | None = None
    reason: str | None = None
    client: str | None = None


class AuditEventRecord(BaseModel):
    """관리자가 바꾼 일 한 건. 값은 싣지 않는다."""

    model_config = ConfigDict(extra="forbid")

    id: int
    at: datetime
    actor: str
    action: str
    target: str | None = None


class AuthEventCreate(BaseModel):
    """관리 웹 서버가 남기는 로그인·로그아웃 한 건. 비밀번호·세션 값은 받지 않는다."""

    model_config = ConfigDict(extra="forbid")

    type: AuthEventType
    outcome: AuthEventOutcome
    username: str | None = Field(default=None, max_length=64)
    reason: str | None = Field(default=None, max_length=64, pattern=r"^[a-z0-9_.-]+$")
    client: str | None = Field(default=None, max_length=64, pattern=r"^[0-9A-Za-z:._-]+$")

    @field_validator("username")
    @classmethod
    def printable_username(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = _CONTROL.sub("", value).strip()
        return cleaned or None


class AdminIdentity(BaseModel):
    """공용 AdminIdentity footer가 보여 줄 현재 actor와 실효 역할(낮은 순)."""

    model_config = ConfigDict(extra="forbid")

    actor: str
    roles: list[AdminRole]


AdminIdentityResponse = Envelope[AdminIdentity]
AdminSettingsResponse = Envelope[ProviderKeySettings]
AuthEventListResponse = Envelope[list[AuthEventRecord]]
AuthEventResponse = Envelope[AuthEventRecord]
AuditEventListResponse = Envelope[list[AuditEventRecord]]


async def _repository(request: Request) -> WeatherRepository:
    repo: WeatherRepository = request.app.state.repository
    return repo


def _provider_keys(request: Request) -> ProviderKeys:
    keys: ProviderKeys = request.app.state.provider_keys
    return keys


@settings_router.get(
    "/settings", response_model=AdminSettingsResponse, dependencies=[Depends(require_viewer)]
)
async def get_admin_settings(request: Request) -> dict[str, Any]:
    """외부 API 키마다 설정 여부, 끝 네 글자, 출처(db|env|none)를 돌려준다."""
    started = perf_counter()
    keys = _provider_keys(request)
    out = provider_key_settings(keys, await run_in_threadpool(keys.statuses))
    return envelope(request, started, out.model_dump(mode="json"))


@settings_router.patch(
    "/settings", response_model=AdminSettingsResponse, dependencies=[Depends(require_admin_role)]
)
async def patch_admin_settings(body: ProviderKeyUpdate, request: Request) -> dict[str, Any]:
    """허용한 키만 저장하거나 지운다. 빈 값은 그대로 두고 ``null``은 저장한 값을 지운다."""
    started = perf_counter()
    keys = _provider_keys(request)
    save = partial(keys.save, body.provider_keys, actor=admin_actor(request))
    out = provider_key_settings(keys, await run_in_threadpool(save))
    return envelope(request, started, out.model_dump(mode="json"))


def _auth_event_out(row: dict[str, Any]) -> dict[str, Any]:
    record = AuthEventRecord(**{**row, "at": row["at"].astimezone(UTC)})
    return record.model_dump(mode="json")


@settings_router.get(
    "/auth-events",
    response_model=AuthEventListResponse,
    dependencies=[Depends(require_admin_role)],
)
async def list_auth_events(
    request: Request,
    repo: Annotated[WeatherRepository, Depends(_repository)],
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0, le=100_000),
) -> dict[str, Any]:
    """관리자 로그인·로그아웃 기록을 최신순으로 돌려준다."""
    started = perf_counter()
    rows, total = await run_in_threadpool(
        lambda: repo.list_admin_auth_events(limit=limit, offset=offset)
    )
    return envelope(
        request,
        started,
        [_auth_event_out(row) for row in rows],
        limit=limit,
        offset=offset,
        total=total,
        returned=len(rows),
    )


@settings_router.get(
    "/audit-events",
    response_model=AuditEventListResponse,
    dependencies=[Depends(require_admin_role)],
)
async def list_audit_events(
    request: Request,
    repo: Annotated[WeatherRepository, Depends(_repository)],
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0, le=100_000),
) -> dict[str, Any]:
    """위치와 외부 API 키를 바꾼 기록을 최신순으로 돌려준다."""
    started = perf_counter()
    rows, total = await run_in_threadpool(
        lambda: repo.list_admin_audit_events(limit=limit, offset=offset)
    )
    return envelope(
        request,
        started,
        [AuditEventRecord(**row).model_dump(mode="json") for row in rows],
        limit=limit,
        offset=offset,
        total=total,
        returned=len(rows),
    )


@settings_router.post(
    "/auth-events",
    response_model=AuthEventResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_auth_event(
    body: AuthEventCreate,
    request: Request,
    repo: Annotated[WeatherRepository, Depends(_repository)],
) -> dict[str, Any]:
    """관리 웹 서버가 로그인·로그아웃 결과를 남긴다(브라우저 proxy는 이 쓰기를 막는다)."""
    started = perf_counter()
    row = await run_in_threadpool(
        lambda: repo.record_admin_auth_event(
            event_type=body.type,
            outcome=body.outcome,
            username=body.username,
            reason=body.reason,
            client=body.client,
        )
    )
    return envelope(request, started, _auth_event_out(row))


@settings_router.get("/me", response_model=AdminIdentityResponse)
async def admin_me(
    request: Request,
    roles: Annotated[tuple[AdminRole, ...], Depends(require_viewer)],
) -> dict[str, Any]:
    """현재 관리 세션의 actor와 역할. 역할 판정은 다른 관리 경로와 같은 가드를 쓴다."""
    started = perf_counter()
    identity = AdminIdentity(actor=admin_actor(request), roles=list(roles))
    return envelope(request, started, identity.model_dump(mode="json"))


@settings_router.post("/api-checks/{check_id}", dependencies=[Depends(require_admin_role)])
async def run_admin_check(
    check_id: str,
    repo: Annotated[WeatherRepository, Depends(_repository)],
) -> CheckResult:
    """서버에서 허용한 읽기 전용 점검만 실행한다."""

    def query() -> bool:
        with repo.engine.connect() as connection:
            return connection.scalar(text("SELECT 1")) == 1

    async def database() -> bool:
        return await run_in_threadpool(query)

    try:
        return await CheckRegistry({"database": database}).run(check_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="등록되지 않은 점검입니다.") from None
