"""Geo가 확인한 법정 코드 하나의 지도 표시용 경계."""
import re
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from vworld import VworldClient
from vworld.exceptions import VworldAuthError, VworldError

from ..roles import require_viewer

router = APIRouter(prefix="/v1/admin", dependencies=[Depends(require_viewer)])
_DIGITS = {"sido": 2, "sigg": 5, "emd": 8, "ri": 10}


@router.get("/region-boundary", include_in_schema=False)
async def selected_boundary(
    request: Request, level: Literal["sido", "sigg", "emd", "ri"], code: str,
) -> dict | None:
    if not re.fullmatch(r"[0-9]+", code) or len(code) != _DIGITS[level]:
        raise HTTPException(422, "법정 코드를 확인하세요.")
    key = request.app.state.settings.vworld_api_key
    if not key:
        return None
    try:
        async with VworldClient(api_key=key.get_secret_value(), timeout=3, max_retries=0) as client:
            # 동일 키도 VWorld 경로별로 인증 결과가 달라지는 경우가 있다.
            try:
                collection = await client.get_admin_boundaries(
                    level, codes=[code], source="data-api",
                )
            except VworldAuthError:
                collection = await client.get_admin_boundaries(level, codes=[code], source="ogc")
    except VworldError:
        return None
    features = collection["features"]
    if len(features) != 1 or features[0]["properties"].get("__vworld_code") != code:
        return None
    return features[0]
