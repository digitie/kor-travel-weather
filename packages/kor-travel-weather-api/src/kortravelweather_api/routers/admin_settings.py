"""관리자 "설정" 화면 API: provider 키 상태·쓰기와 로그인 기록.

모양은 ``kortravelcommon.settings`` 공용 계약에 맞춘다.

- ``SecretStatus`` = ``{configured, hint, error?}`` — ``error``는 DB에 저장한 값을 지금 읽을 수
  없을 때(``SECRET_KEY_MISSING``·``SECRET_DECRYPT_FAILED``)만 싣는다(common
  ``SecretStatus.unreadable``). 이때도 500이 아니고 env 키로 조용히 넘어가지 않는다.
- ``AuthEventRecord`` = ``{id, at, type, outcome, username?, reason?, client?}``

모든 경로는 ``require_admin``(admin token, 설정돼 있으면 fail-closed) 뒤에 있고, 역할은
설정 읽기·``/me``가 viewer, 키 쓰기·로그인 기록 읽기가 admin이다. 로그인 기록 쓰기는 관리 웹
서버의 인증 경계(세션 전)가 쓰므로 token만 요구한다. 비밀값은
응답·감사 기록 어디에도 원문으로 남지 않는다.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from time import perf_counter
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from kortravelcommon.admin_checks import CheckRegistry, CheckResult
from kortravelcommon.secrets import SecretDecryptError, SecretKeyMissing
from kortravelcommon.settings import SecretStatus as CommonSecretStatus
from kortravelcommon.settings import SecretStatusError
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool

from kortravelweather.repository import (
    WeatherRepository,
    normalize_provider_credential,
    provider_credential_last4,
)
from kortravelweather.secret_settings import (
    SECRET_SETTING_KEYS,
    SECRET_SETTING_SPECS,
    environment_secret,
    secret_hint,
)

from ..auth import admin_actor, require_admin
from ..response import Envelope, envelope
from ..roles import AdminRole, require_admin_role, require_viewer

settings_router = APIRouter(
    prefix="/v1/admin", tags=["admin"], dependencies=[Depends(require_admin)]
)

#: 한 번의 PATCH가 바꿀 수 있는 키 수. 허용 목록 크기보다 넉넉하게 둔다.
_MAX_PATCH_KEYS = 32
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")


class SecretStatus(BaseModel):
    """공용 계약의 비밀값 상태. hint는 끝 4자만 보이는 가림 문자열이다."""

    model_config = ConfigDict(extra="forbid")

    configured: bool
    hint: str | None = None
    #: 저장한 값을 읽을 수 없는 이유. 읽을 수 있으면 ``null``(UI는 이때 필드를 읽기 전용으로 둔다).
    error: SecretStatusError | None = None


class ProviderKeySetting(SecretStatus):
    label: str
    source: Literal["db", "env", "none"]
    env_var: str
    updated_at: datetime | None = None
    updated_by: str | None = None


class AdminSettingsOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider_keys: dict[str, ProviderKeySetting]
    #: DB에 키를 저장할 수 있는지(``KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`` 설정 여부).
    writable: bool


class AdminSettingsPatch(BaseModel):
    """키별 변경. 문자열은 저장·교체, 빈 문자열은 유지, ``null``은 DB 값 삭제(env로 복귀)."""

    model_config = ConfigDict(extra="forbid")

    provider_keys: dict[str, str | None] = Field(max_length=_MAX_PATCH_KEYS)

    @field_validator("provider_keys")
    @classmethod
    def allowed_keys(cls, value: dict[str, str | None]) -> dict[str, str | None]:
        unknown = sorted(set(value) - SECRET_SETTING_KEYS)
        if unknown:
            raise ValueError(f"지원하지 않는 설정 키입니다: {', '.join(unknown)}")
        for key, item in value.items():
            if item is not None and item.strip():
                # 길이 검사만 한다. 오류 문구에 값은 넣지 않는다.
                try:
                    normalize_provider_credential(item)
                except ValueError as exc:
                    raise ValueError(f"{key}: {exc}") from None
        return value


class AuthEventRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: int
    at: datetime
    type: Literal["login", "logout"]
    outcome: Literal["success", "failure"]
    username: str | None = None
    reason: str | None = None
    client: str | None = None


class AuthEventCreate(BaseModel):
    """관리 웹 서버가 남기는 로그인·로그아웃 한 건. 비밀번호·세션 값은 받지 않는다."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["login", "logout"]
    outcome: Literal["success", "failure"]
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
AdminSettingsResponse = Envelope[AdminSettingsOut]
AuthEventListResponse = Envelope[list[AuthEventRecord]]
AuthEventResponse = Envelope[AuthEventRecord]


async def _repository(request: Request) -> WeatherRepository:
    repo: WeatherRepository = request.app.state.repository
    return repo


def _settings_out(
    request: Request,
    rows: list[dict[str, Any]],
    unreadable: dict[str, SecretKeyMissing | SecretDecryptError],
    *,
    writable: bool,
) -> AdminSettingsOut:
    runtime = request.app.state.settings
    database = {row["provider"]: row for row in rows}
    provider_keys: dict[str, ProviderKeySetting] = {}
    for spec in SECRET_SETTING_SPECS:
        row = database.get(spec.key)
        env_value = None if row else environment_secret(runtime, spec.key)
        if row is not None:
            source: Literal["db", "env", "none"] = "db"
            last4 = row["last4"]
        elif env_value is not None:
            source = "env"
            last4 = provider_credential_last4(env_value)
        else:
            source = "none"
            last4 = None
        configured = source != "none"
        error: SecretStatusError | None = None
        failure = unreadable.get(spec.key) if row is not None else None
        if failure is not None:
            # 저장할 때 남긴 끝 4자만 힌트로 쓴다(평문·암호문은 넘기지 않는다).
            common = CommonSecretStatus.unreadable(failure, hint=last4)
            last4, error = common.hint, common.error
        provider_keys[spec.key] = ProviderKeySetting(
            configured=configured,
            hint=secret_hint(last4, configured=configured),
            error=error,
            label=spec.label,
            source=source,
            env_var=spec.env_var,
            updated_at=row["updated_at"] if row else None,
            updated_by=row["updated_by"] if row else None,
        )
    return AdminSettingsOut(provider_keys=provider_keys, writable=writable)


def _read_settings(request: Request, repo: WeatherRepository) -> AdminSettingsOut:
    """메타데이터와 행별 복호화 가능 여부를 읽어 상태를 만든다(평문은 이 밖으로 나가지 않는다)."""
    cipher = request.app.state.settings.credential_cipher()
    rows = repo.list_provider_credential_metadata()
    unreadable = repo.unreadable_provider_credentials(cipher)
    return _settings_out(request, rows, unreadable, writable=cipher is not None)


@settings_router.get(
    "/settings", response_model=AdminSettingsResponse, dependencies=[Depends(require_viewer)]
)
async def get_admin_settings(
    request: Request, repo: Annotated[WeatherRepository, Depends(_repository)]
) -> dict[str, Any]:
    """provider 키마다 설정 여부·가림 hint·출처(db|env|none)를 돌려준다."""
    started = perf_counter()
    out = await run_in_threadpool(_read_settings, request, repo)
    return envelope(request, started, out.model_dump(mode="json"))


@settings_router.patch(
    "/settings", response_model=AdminSettingsResponse, dependencies=[Depends(require_admin_role)]
)
async def patch_admin_settings(
    body: AdminSettingsPatch,
    request: Request,
    repo: Annotated[WeatherRepository, Depends(_repository)],
) -> dict[str, Any]:
    """허용된 provider 키만 저장·교체·삭제한다. 빈 값은 기존 값을 유지한다."""
    started = perf_counter()
    changes = {
        key: (value.strip() if value is not None else None)
        for key, value in body.provider_keys.items()
        if value is None or value.strip()
    }
    if changes:
        # 저장이 하나라도 있는데 key가 없으면 repository가 SecretKeyMissing을 올리고 app 예외
        # 처리기가 503 SECRET_KEY_MISSING으로 바꾼다. 삭제만 있는 변경은 key 없이도 된다.
        cipher = request.app.state.settings.credential_cipher()
        await run_in_threadpool(
            repo.apply_secret_settings, changes, cipher, actor=admin_actor(request)
        )
    out = await run_in_threadpool(_read_settings, request, repo)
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
