"""공식 특보 구역과 법정동의 검증된 전체 행정구역 교집합."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime
from functools import cache
from importlib.resources import files
from typing import Any, Literal

from kortravelcommon.region_gate import SIDO_ALIASES

from .alert_events import source_time
from .models import kst_now


@cache
def area_mapping() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        files("kortravelweather").joinpath("reference/alert_areas.json").read_text(encoding="utf-8")
    )
    return data


@cache
def area_index() -> dict[str, dict[str, Any]]:
    return {area["area_code"]: area for area in area_mapping()["areas"]}


@cache
def _suffixes() -> dict[str, frozenset[str]]:
    return {
        key: frozenset(value.split(","))
        for key, value in area_mapping()["known_bjd_suffixes"].items()
    }


def known_bjd(code: str) -> bool:
    if not re.fullmatch(r"(?:[0-9]{2}|[0-9]{5}|[0-9]{10})", code):
        return False
    data = area_mapping()
    if len(code) == 2:
        return code in data["known_province_codes"]
    if len(code) == 5:
        return code in data["known_district_codes"]
    if code.endswith("00000000"):
        return code[:2] in data["known_province_codes"]
    if code.endswith("00000"):
        return code[:5] in data["known_district_codes"]
    return code[5:] in _suffixes().get(code[:5], frozenset())


@dataclass(frozen=True)
class AreaMatch:
    area_code: str
    scope: Literal["exact", "partial"]
    evidence: str


@cache
def _partial_prefixes() -> dict[str, list[str]]:
    """시군 전체를 확인한 부모 아래의 미분류 육상 코드만 일부로 연결한다."""
    result = {}
    for code, area in area_index().items():
        if not code.startswith("L") or area["scope_status"] != "unknown":
            continue
        parent = area_index().get(area.get("parent_code", ""))
        if parent and parent["scope_status"] == "verified":
            prefixes = parent["bjd_prefixes"]
            if prefixes and all(len(p) == 5 for p in prefixes):
                result[code] = prefixes
    # 제주 산지는 두 시에 걸친다. 시별 중산간·방위는 해당 시로만 한정한다.
    # 추자도는 섬의 소속을 확인할 자료가 없어 연결하지 않는다.
    for code, area in area_index().items():
        if area.get("parent_code") == "L1090000" and area["area_name"] == "제주도산지":
            result[code] = ["50110", "50130"]
        for city, district in (("L1091300", "50110"), ("L1091400", "50130")):
            if code == city or area.get("parent_code") == city:
                result[code] = [district]
    return result


@cache
def _candidates(prefix: str, include_partial: bool) -> tuple[str, ...]:
    result = []
    for code, area in area_index().items():
        if area["scope_status"] == "verified":
            prefixes = area["bjd_prefixes"]
        elif include_partial:
            prefixes = _partial_prefixes().get(code, [])
        else:
            continue
        if any(prefix.startswith(p) or p.startswith(prefix) for p in prefixes):
            result.append(code)
    return tuple(result)


@cache
def _historical_index() -> dict[str, dict[str, Any]]:
    return {a["area_code"]: a for a in area_mapping()["historical"]["areas"]}


def candidate_areas(bjd_code: str, *, include_partial: bool = False) -> list[str]:
    if not known_bjd(bjd_code):
        return []
    if len(bjd_code) == 10:
        bjd_code = bjd_code[:2] if bjd_code.endswith("00000000") else bjd_code[:5]
    # 이력은 최초 관측 시각으로 조회하므로 늦게 수집한 구 발표도 후보에 둔다.
    # 위치 저장에는 현행 _candidates만 쓴다. 실제 발표 시각은 scope_at에서 확인한다.
    codes = list(_candidates(bjd_code, include_partial))
    codes.extend(
        code
        for code, area in _historical_index().items()
        if any(bjd_code.startswith(p) or p.startswith(bjd_code) for p in area["bjd_prefixes"])
    )
    return codes


@cache
def _source_date(value: str | None) -> datetime | None:
    return source_time(value)


def _valid(area: dict[str, Any], at: datetime) -> bool:
    start = _source_date(area.get("code_valid_from"))
    end = _source_date(area.get("code_valid_until"))
    return start is not None and end is not None and start <= at < end


def scope_at(
    area_code: str, issued_at: datetime | None, *, include_partial: bool = False
) -> dict[str, Any] | None:
    if issued_at is None or issued_at.tzinfo is None:
        return None
    area = area_index().get(area_code)
    if area is None:
        until = _source_date(area_mapping()["historical"]["mapping_valid_until_kst"])
        if until is None or issued_at >= until:
            return None
        area = _historical_index().get(area_code)
    if area is None:
        return None
    mapping_start = datetime.fromisoformat(area_mapping()["mapping_valid_from"])
    mapping_end = area_mapping().get("mapping_valid_until")
    if issued_at < mapping_start or (
        mapping_end is not None and issued_at >= datetime.fromisoformat(mapping_end)
    ):
        return None
    if not _valid(area, issued_at):
        return None
    if area["scope_status"] == "verified":
        return area
    if not include_partial or area_code not in _partial_prefixes():
        return None
    parent = area_index().get(area["parent_code"])
    if not parent or not _valid(parent, issued_at):
        return None
    return {**area, "scope_status": "partial", "bjd_prefixes": _partial_prefixes()[area_code]}


@cache
def _district_names() -> dict[tuple[str, str], set[str]]:
    """확인된 시군 이름만 사용한다. 여러 구를 묶은 권역 이름은 주소가 아니다."""
    provinces = {
        "41": "경기",
        "51": "강원",
        "43": "충북",
        "44": "충남",
        "52": "전북",
        "47": "경북",
        "48": "경남",
        "27": "대구",
    }
    names: dict[tuple[str, str], set[str]] = {}
    for area in area_index().values():
        for prefix in area["bjd_prefixes"]:
            if len(prefix) != 5 or prefix[:2] not in provinces:
                continue
            if prefix.startswith("27") and area["area_name"] not in {"군위", "달성"}:
                continue
            suffix = "군" if int(prefix[2:]) >= 700 else "시"
            for alias in SIDO_ALIASES[provinces[prefix[:2]]]:
                names.setdefault((alias, area["area_name"] + suffix), set()).add(prefix)
    for alias in SIDO_ALIASES["제주"]:
        names[alias, "제주시"] = {"50110"}
        names[alias, "서귀포시"] = {"50130"}
    return names


def location_areas(
    bjd_code: str | None,
    *,
    sido: str | None = None,
    sigungu: str | None = None,
    at: datetime | None = None,
) -> list[AreaMatch]:
    """집계 조회와 달리 위치에는 시도 코드만으로 하위 구역을 붙이지 않는다."""
    at = at or kst_now()
    if bjd_code:
        if not known_bjd(bjd_code) or len(bjd_code) == 2 or bjd_code.endswith("00000000"):
            return []
        districts = {bjd_code[:5]}
        evidence = "kr_bjd"
    else:
        if not sido or not sigungu:
            return []
        parts = sigungu.split()
        if not parts or len(parts) > 2 or (len(parts) == 2 and not parts[1].endswith("구")):
            return []
        districts = _district_names().get((sido.strip(), parts[0]), set())
        if not districts:
            return []
        evidence = "sido_sigungu"
    # 일반구를 둔 시는 모든 구에 공통인 관계만 쓴다.
    codes = set.intersection(*(set(_candidates(d, True)) for d in districts))
    matches = []
    for code in sorted(codes):
        if not scope_at(code, at, include_partial=True):
            continue
        if code in _partial_prefixes():
            matches.append(AreaMatch(code, "partial", evidence + ":subarea"))
        else:
            matches.append(AreaMatch(code, "exact", evidence + ":whole"))
    return matches
