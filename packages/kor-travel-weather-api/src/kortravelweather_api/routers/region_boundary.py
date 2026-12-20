"""Geo 법정 코드 또는 VWorld 지번 역조회로 확인한 단일 경계."""
import asyncio
import re
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from vworld import VworldClient
from vworld.exceptions import VworldAuthError, VworldError

from ..roles import require_viewer

router = APIRouter(prefix="/v1/admin", dependencies=[Depends(require_viewer)])
_DIGITS = {"sido": 2, "sigg": 5, "emd": 8, "ri": 10}
Level = Literal["sido", "sigg", "emd", "ri"]


def _valid_code(level: Level, code: str) -> bool:
    return (
        len(code) == _DIGITS[level]
        and re.fullmatch(r"[0-9]+", code) is not None
        and not code.startswith("00")
        and (level != "ri" or not code.endswith("00"))
    )


async def _parcel_code(client: VworldClient, level: Level, lon: float, lat: float) -> str | None:
    address = await client.get_address((lon, lat), type="parcel")
    results = address["response"]["result"]
    if not isinstance(results, list) or len(results) != 1 or results[0]["type"] != "parcel":
        return None
    # 행정동 코드·지번·도로명 코드는 섞지 않는다. 끝 두 자리가 00이면 리가 없다.
    legal = results[0]["structure"]["level4LC"]
    if not isinstance(legal, str) or not re.fullmatch(r"[0-9]{10}", legal):
        return None
    code = legal[:_DIGITS[level]]
    return code if _valid_code(level, code) else None


@router.get("/region-boundary", include_in_schema=False)
async def selected_boundary(
    request: Request, level: Level, code: str | None = None,
    lat: float | None = None, lon: float | None = None,
) -> dict | None:
    if code is not None:
        if lat is not None or lon is not None or not _valid_code(level, code):
            raise HTTPException(422, "법정 코드를 확인하세요.")
    elif lat is None or lon is None or not (32 < lat < 39 and 123 < lon < 132):
        raise HTTPException(422, "경계 조회 위치를 확인하세요.")
    key = request.app.state.settings.vworld_api_key
    if not key:
        return None
    try:
        # 역조회와 인증 경로 재시도까지 BFF의 8초 안에 마친다.
        async with asyncio.timeout(7), VworldClient(
            api_key=key.get_secret_value(), timeout=3, max_retries=0,
        ) as client:
            if code is None:
                assert lon is not None and lat is not None
                code = await _parcel_code(client, level, lon, lat)
                if code is None:
                    return None
            try:
                collection = await client.get_admin_boundaries(
                    level, codes=[code], source="data-api",
                )
            except VworldAuthError:
                collection = await client.get_admin_boundaries(level, codes=[code], source="ogc")
        features = collection["features"]
        if not isinstance(features, list) or len(features) != 1:
            return None
        properties = features[0]["properties"]
        if properties["__vworld_code"] != code or properties["__vworld_level"] != level:
            return None
        return features[0]
    except (VworldError, TimeoutError, KeyError, TypeError, AttributeError):
        return None
