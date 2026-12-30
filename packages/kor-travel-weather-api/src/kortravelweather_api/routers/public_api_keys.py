"""관리자가 외부에 발급하는 읽기 키. 변경과 감사는 함께 커밋한다."""

from datetime import UTC, datetime, timedelta
from time import perf_counter
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Request
from kortravelcommon.callers import PUBLIC_READ
from kortravelcommon.external_keys.api import (
    PublicApiKeyIssue,
    PublicApiKeyIssued,
    PublicApiKeyItem,
    PublicApiKeyUpdate,
    PublicApiKeyUsageItem,
    issued_item,
    key_item,
    usage_items,
)
from kortravelcommon.external_keys.store import (
    PublicApiKeyNotEditable,
    issue_public_api_key,
    list_public_api_keys,
    public_api_key_usage,
    revoke_public_api_key,
    update_public_api_key,
)
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncConnection

from kortravelweather.repository import PUBLIC_API_KEY_TABLES as TABLES
from kortravelweather.repository import AdminAuditEventRow

from ..auth import SERVICE_READ_TOKEN_HEADER, admin_actor
from ..external_keys import require_proxy
from ..response import Envelope, envelope
from ..roles import require_admin_role


async def _management(request: Request) -> None:
    if SERVICE_READ_TOKEN_HEADER in request.headers or "authorization" in request.headers:
        raise HTTPException(401, "관리자 인증만 허용합니다.")
    require_proxy(request)
    if request.app.state.public_keys is None:
        raise HTTPException(503, "외부 키 저장소가 준비되지 않았습니다.")


router = APIRouter(
    prefix="/v1/admin/public-api-keys", tags=["admin"],
    dependencies=[Depends(require_admin_role), Depends(_management)],
)


async def _audit(
    conn: AsyncConnection, request: Request, action: str, key_id: str, payload: dict,
) -> None:
    await conn.execute(AdminAuditEventRow.__table__.insert().inline().values(
        at=datetime.now(UTC), actor=admin_actor(request), action=f"public_api_key.{action}",
        target=key_id, payload=payload,
    ))


@router.get("", response_model=Envelope[list[PublicApiKeyItem]])
async def public_keys(request: Request):
    started = perf_counter()
    async with request.app.state.public_key_engine.connect() as conn:
        # 기본 100행 뒤로 밀린 활성 키도 목록에서 폐기할 수 있어야 한다.
        count = await conn.scalar(select(func.count()).select_from(TABLES.keys))
        records = await list_public_api_keys(conn, TABLES, limit=count)
    return envelope(request, started, [key_item(row) for row in records])


@router.post("", response_model=Envelope[PublicApiKeyIssued], status_code=201)
async def create_public_key(request: Request, body: PublicApiKeyIssue):
    started = perf_counter()
    if body.scopes != [PUBLIC_READ]:
        raise HTTPException(422, "공개 읽기 권한만 발급합니다.")
    async with request.app.state.public_key_engine.begin() as conn:
        try:
            issued = await issue_public_api_key(
                conn, TABLES, created_by=admin_actor(request), **body.model_dump(),
            )
        except ValueError:
            raise HTTPException(422, "발급 조건을 확인하세요.") from None
        result = issued_item(issued)
        await _audit(conn, request, "issue", result.item.id, body.model_dump(
            mode="json", exclude={"label", "sites"},
        ) | {"site_count": len(body.sites)})
    await request.app.state.public_keys.refresh()
    return envelope(request, started, result)


@router.patch("/{key_id}", response_model=Envelope[PublicApiKeyItem])
async def patch_public_key(request: Request, key_id: UUID, body: PublicApiKeyUpdate):
    started = perf_counter()
    async with request.app.state.public_key_engine.begin() as conn:
        try:
            change = await update_public_api_key(conn, TABLES, key_id, body.changes)
        except PublicApiKeyNotEditable:
            raise HTTPException(409, "폐기하거나 만료된 키는 바꿀 수 없습니다.") from None
        except ValueError:
            raise HTTPException(422, "변경 조건을 확인하세요.") from None
        if change is None:
            raise HTTPException(404, "키를 찾을 수 없습니다.")
        await _audit(conn, request, "update", str(key_id), change.changed)
    await request.app.state.public_keys.refresh()
    return envelope(request, started, key_item(change.after))


@router.delete("/{key_id}", response_model=Envelope[PublicApiKeyItem])
async def delete_public_key(request: Request, key_id: UUID):
    started = perf_counter()
    async with request.app.state.public_key_engine.begin() as conn:
        record = await revoke_public_api_key(conn, TABLES, key_id, revoked_by=admin_actor(request))
        if record is None:
            raise HTTPException(404, "활성 키를 찾을 수 없습니다.")
        await _audit(conn, request, "revoke", str(key_id), {})
    await request.app.state.public_keys.refresh()
    return envelope(request, started, key_item(record))


@router.get("/{key_id}/usage", response_model=Envelope[list[PublicApiKeyUsageItem]])
async def public_key_usage(request: Request, key_id: UUID):
    started = perf_counter()
    since = datetime.now(ZoneInfo("Asia/Seoul")).date() - timedelta(days=29)
    async with request.app.state.public_key_engine.connect() as conn:
        rows = await public_api_key_usage(conn, TABLES, since=since, key_id=key_id)
    return envelope(request, started, usage_items(rows))
