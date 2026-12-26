"""기상청 261125 지점표를 260601 CSV와 대조해 현재 구역을 만든다.

--previous는 de41f33f의 src/kortravelweather/reference/alert_areas.json이다.
--registry는 15000415 첨부 ZIP 안의 특보구역코드안내(261125).xlsx다.
새 지점표에는 REG_UP이 없다. 이전에 확인한 동일 구역의 관계만 유지한다.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime
from pathlib import Path

PREVIOUS_SHA = "cb0ebb337af7dda227ae7d347cecae43ed963e2a599da85b486bbcd507400657"
REGISTRY_SHA = "ae83ed379516c20b2385fed8bb0aef14c39a59392269aee644057986493a3eaa"


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def registry_rows(path):
    with zipfile.ZipFile(path) as archive:
        shared = [
            "".join(cell.itertext()) for cell in ET.fromstring(archive.read("xl/sharedStrings.xml"))
        ]
        sheet = ET.fromstring(archive.read("xl/worksheets/sheet1.xml"))
    rows = []
    for row in sheet.findall(".//{*}row"):
        fields = {}
        for cell in row.findall("{*}c"):
            raw = cell.findtext("{*}v")
            fields[cell.attrib["r"][0]] = shared[int(raw)] if cell.get("t") == "s" else raw
        rows.append(tuple(fields.get(k) for k in "BCDE"))
    if rows[1] != (
        "areaCode",
        "특보구역 명",
        "지점 시작일(YYYYMMDDHH00)",
        "지점 종료일(YYYYMMDDHH00)",
    ):
        raise ValueError("지점표 열 변경")
    records = {}
    for code, name, start, end in rows[2:]:
        if not re.fullmatch(r"[LS][0-9]{7}", code) or not name or code in records:
            raise ValueError(f"잘못되거나 중복된 구역 {code}")
        if datetime.strptime(start, "%Y%m%d%H%M") >= datetime.strptime(end, "%Y%m%d%H%M"):
            raise ValueError(f"잘못된 유효기간 {code}")
        records[code] = (name, start, end)
    return records


def build(registry, zones, previous):
    if digest(previous) != PREVIOUS_SHA or digest(registry) != REGISTRY_SHA:
        raise ValueError("이전 대응표 또는 지점표 판 변경. 차이를 먼저 검토하세요.")
    base = json.loads(previous.read_text(encoding="utf-8"))
    if digest(zones) != base["sources"]["zones"]["sha256"]:
        raise ValueError("구역 CSV 판 변경")
    old = {item["area_code"]: item for item in base["areas"]}
    with zones.open(encoding="cp949", newline="") as source:
        csv_names = {row["코드"]: row["특보구역 명"] for row in csv.DictReader(source)}
    if csv_names != {key: item["area_name"] for key, item in old.items()}:
        raise ValueError("이전 대응표와 CSV 불일치")
    records = registry_rows(registry)
    unchanged = {
        code
        for code, (name, start, end) in records.items()
        if code in old
        and csv_names[code] == name
        and old[code]["code_valid_from"] == start
        and old[code]["code_valid_until"] == end
    }
    areas = []
    for code, (name, start, end) in records.items():
        area = dict(
            area_code=code,
            area_name=name,
            scope_status="unknown",
            bjd_prefixes=[],
        )
        if code in unchanged:
            prior = old[code]
            parent = prior.get("parent_code")
            if parent in unchanged or (parent == "L1000000" and parent in records):
                area["parent_code"] = parent
                area["scope_status"] = prior["scope_status"]
                area["bjd_prefixes"] = prior["bjd_prefixes"]
        area.update(code_valid_from=start, code_valid_until=end)
        areas.append(area)
    # 구 지점표의 등록 종료일은 그대로 두고, 대응의 효력만 통합 시점에 닫는다.
    # 새 지점의 REG_UP이나 법정동을 구 지점에서 추정하지 않는다.
    change_at = records["L1180000"][1]
    history = []
    for code, prior in old.items():
        if code in records or prior["scope_status"] != "verified":
            continue
        if not all(p[:2] in {"29", "46"} for p in prior["bjd_prefixes"]):
            raise ValueError(f"별도의 종료 근거가 필요한 구역 {code}")
        history.append(
            {
                key: prior[key]
                for key in (
                    "area_code",
                    "area_name",
                    "scope_status",
                    "bjd_prefixes",
                    "parent_code",
                    "code_valid_from",
                    "code_valid_until",
                )
            }
        )
    return {
        "version": "official-261125-juso-202605-v2",
        "namespace": base["namespace"],
        # 기존에 확인한 관계만 이어받으므로 최초 확인일을 앞으로 옮기지 않는다.
        "mapping_valid_from": base["mapping_valid_from"],
        "mapping_valid_until": base["mapping_valid_until"],
        "sources": {
            "registry": {
                "sha256": REGISTRY_SHA,
                "url": base["sources"]["registry"]["url"],
                "credit": "기상청 기상특보 조회서비스 특보구역코드안내(261125), "
                "공공누리 제1유형, 제3자 권리 포함",
            },
            "zones": {
                **base["sources"]["zones"],
                "credit": "기상청 기상특보구역정보(20260601), 공공누리 제0유형",
            },
            "previous": {
                "version": base["version"],
                "sha256": PREVIOUS_SHA,
                "fields": ["parent_code", "scope_status", "bjd_prefixes"],
                "registry_sha256": base["sources"]["registry"]["sha256"],
            },
            "juso": base["sources"]["juso"],
        },
        "changes": {
            "added": sorted(records.keys() - old.keys()),
            "removed": sorted(old.keys() - records.keys()),
            "changed": sorted((records.keys() & old.keys()) - unchanged),
        },
        "known_province_codes": base["known_province_codes"],
        "known_district_codes": base["known_district_codes"],
        "known_bjd_suffixes": base["known_bjd_suffixes"],
        "areas": areas,
        "historical": {
            "mapping_valid_until_kst": change_at,
            "cutover_area_code": "L1180000",
            "areas": history,
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("registry", "zones", "previous", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    document = build(args.registry, args.zones, args.previous)
    args.output.write_text(
        json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(
        len(document["areas"]),
        "구역, verified",
        sum(row["scope_status"] == "verified" for row in document["areas"]),
    )
    for change, codes in document["changes"].items():
        print(change, len(codes), *codes)
