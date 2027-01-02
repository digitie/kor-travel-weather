"""좌표로 주소를 찾지 못한 위치의 시군구.

해수욕장, 항구, 섬, 산의 좌표에는 주소가 없을 수 있다. 원천 자료의 주소를 먼저 쓰고, 그것도 없으면
사람이 확인한 표(``reference/location_regions.json``)를 쓴다. 가까운 육지 주소로는 짐작하지 않는다.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import cache
from importlib.resources import files
from typing import Any, Literal

from kortravelcommon.region_gate import SIDO_ALIASES

from .alert_area_mapping import district_codes

#: 표를 적을 때의 좌표와 이만큼(도, 1km 안팎) 넘게 달라지면 다른 곳으로 본다.
MAX_COORDINATE_DRIFT = 0.01


@dataclass(frozen=True, slots=True)
class LocationRegion:
    """``district_code``는 시군구 5자리 코드다."""

    district_code: str
    evidence: Literal["source_address", "reviewed_region"]

    @property
    def bjd_code(self) -> str:
        return self.district_code + "00000"


@cache
def reviewed_regions() -> dict[str, dict[str, Any]]:
    data = json.loads(
        files("kortravelweather")
        .joinpath("reference/location_regions.json")
        .read_text(encoding="utf-8")
    )
    return {row["location_id"]: row for row in data["locations"]}


@cache
def _renamed_districts() -> dict[tuple[str, str], dict[str, str]]:
    """나뉘거나 이름이 바뀐 옛 시군구와 일반구를 둔 시. 읍면동 → 지금 시군구다.

    통째로 한 시군구가 된 곳은 빈 이름에 그 코드를 둔다.
    """
    data = json.loads(
        files("kortravelweather")
        .joinpath("reference/district_dongs.json")
        .read_text(encoding="utf-8")
    )
    surfaces = {name: names for names in SIDO_ALIASES.values() for name in names}
    found = {}
    for full_name, codes in data["districts"].items():
        sido, _, sigungu = full_name.partition(" ")
        dongs = {dong: code for code, names in codes.items() for dong in names or [""]}
        for alias in surfaces.get(sido, (sido,)):
            found[alias, sigungu] = dongs
    return found


def _address_district(address: str | None) -> str | None:
    """주소 첫머리의 시도와 시군구가 한 곳만 가리킬 때 그 코드.

    "화성시 송산면"처럼 구가 빠졌거나 "인천 중구 을왕동"처럼 나뉜 옛 시군구는 읍면동으로 정해질
    때만 잇는다.
    """
    sido, sigungu, dong = (*(address or "").split()[:3], "", "", "")[:3]
    dongs = _renamed_districts().get((sido, sigungu))
    if dongs is not None and (code := dongs.get("") or dongs.get(dong)) is not None:
        return code
    if dongs is not None and not (dong and district_codes(sido, sigungu + dong)):
        return None
    sido, *rest = (address or "").split()[:3] or [""]
    for sigungu in ("".join(rest), "".join(rest[:1]), ""):
        if codes := district_codes(sido, sigungu):
            return next(iter(codes)) if len(codes) == 1 else None
    return None


def location_region(
    location_id: str, latitude: float, longitude: float, source_address: str | None,
) -> LocationRegion | None:
    if (code := _address_district(source_address)) is not None:
        return LocationRegion(code, "source_address")
    row = reviewed_regions().get(location_id)
    if row is None or max(
        abs(latitude - row["latitude"]), abs(longitude - row["longitude"])
    ) > MAX_COORDINATE_DRIFT:
        return None
    return LocationRegion(row["district_code"], "reviewed_region")
