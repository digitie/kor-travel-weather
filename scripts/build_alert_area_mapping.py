"""특보구역 대응에 현행 행정구역과 예보업무규정 별표 9를 더한다.

--previous는 abb40103의 src/kortravelweather/reference/alert_areas.json이다. 261125 지점표와
260601 CSV를 대조한 앞 단계는 그 커밋의 이 스크립트가 만들었다.
--annex는 국가법령정보센터의 예보업무규정(기상청훈령 제1201호) 별표 9 한글 파일(HWPX)이다.
--bjd는 공공데이터포털 15063424 국토교통부_전국 법정동 CSV다.
--juso는 이전 대응표가 쓴 202605 도로명주소 한글 전체분 ZIP이다.

별표 9는 전남광주를 새 이름으로, 인천을 2026년 7월 개편 전 이름으로 적는다. 옛 코드와 새 코드는
두 공식 목록의 읍면동·리 이름을 대조해 잇는다. 하나라도 어긋나면 만들지 않는다.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict
from pathlib import Path

PREVIOUS_SHA = "e0823ab22f3633a49f01024c73b9677659bed200e67159d23ae5ac135da5550e"
ANNEX_SHA = "f9cba4c38288bc683f3e9132192dec356f632d1850adf6e0964b80282dab788c"
BJD_SHA = "e5657d4b53a16f72e42e9c0d91e84ff2d647e70dc56b9408da6fd057d0da45c3"
MERGED = "전남광주통합특별시"


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def clean(name):
    """원문마다 다른 가운뎃점과 공백만 맞춘다."""
    return re.sub(r"\s", "", re.sub("[․·ㆍ]", ".", name))


def annex_rows(path):
    """(묶음, 시군, 구역, 대상 지역). 행 병합을 풀고, 나열된 시군은 한 줄씩 나눈다."""
    with zipfile.ZipFile(path) as archive:
        section = ET.fromstring(archive.read("Contents/section0.xml"))
    rows = []
    for table in section.iterfind(".//{*}tbl"):
        spans = {}
        for tr in table.iterfind("{*}tr"):
            cells = {}
            for cell in tr.iterfind("{*}tc"):
                address, span = cell.find("{*}cellAddr"), cell.find("{*}cellSpan")
                column, row = int(address.get("colAddr")), int(address.get("rowAddr"))
                text = "".join(t.text or "" for t in cell.iterfind(".//{*}t")).strip()
                cells[column] = text
                spans[column] = (row + int(span.get("rowSpan")), text)
            if len(cells) < 2 or cells.get(0) == "구역 명칭":
                continue
            group = spans[0][1]
            coverage = cells[max(cells)]
            names = [cells[c] for c in sorted(cells) if 0 < c < max(cells)]
            # 시군 칸이 윗줄에서 이어지면 이 줄에는 구역 칸만 있다.
            middle = names[0] if 1 in cells else spans[1][1]
            leaf = names[-1]
            listed = leaf.split(",") if "해당" in coverage else [leaf]
            rows += [(group, middle, name.strip(), coverage) for name in listed]
    return rows


def juso_districts(path):
    names, dongs = {}, defaultdict(dict)
    with zipfile.ZipFile(path) as archive:
        for entry in archive.namelist():
            if not entry.lower().endswith(".txt"):
                continue
            with archive.open(entry) as source:
                for line in io.TextIOWrapper(source, encoding="cp949"):
                    row = line.split("|", 6)
                    if re.fullmatch("[0-9]{10}", row[1]):
                        names[row[1][:5]] = (row[2], clean(row[3]))
                        dongs[row[1][:5]][row[1]] = (row[4], row[5])
    return names, dongs


def bjd_districts(path):
    names, dongs = {}, defaultdict(dict)
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            code = row["법정동코드"]
            require(re.fullmatch("[0-9]{10}", code), "법정동코드 열 변경")
            if code.endswith("00000"):
                names[code[:5]] = (row["시도명"], clean(row["시군구명"]))
            else:
                dongs[code[:5]][code] = (row["읍면동명"], row["리명"])
    # 시도와, 일반구를 둔 시의 상위 코드에는 읍면동이 없다.
    return {code: names[code] for code in dongs}, dongs


def parts(text):
    """괄호 밖의 구분점에서만 나눈다."""
    return [p.strip() for p in re.split(r"[,․·ㆍ](?![^(]*\))", text) if p.strip()]


def covers_whole(dongs, leaves):
    """시군을 나눈 구역이 시군을 빠짐없이 덮는지 읍면동 이름으로 확인한다."""
    towns = {town for town, _ in dongs.values()}
    listed = set()
    for text in leaves:
        # "A면 제외"인 구역과 A면만의 구역이 짝이면 둘을 합쳐 전체다.
        if excluded := re.search(r"\((?:[가-힣]+군 )?([^()]+) 제외\)$", text):
            return any(other.endswith(" " + excluded[1]) for other in leaves)
        listed |= set(re.findall(r"[가-힣0-9]+[읍면동가]", text))
    return towns <= listed


def merged_areas(annex, registry, names, dongs, successors):
    """전남광주: 지점표의 모든 L118 구역을 별표 9의 대상 지역과 잇는다."""
    codes = {clean(a["area_name"]): a["area_code"] for a in registry}
    require(len(codes) == len(registry), "전남광주 구역 이름 중복")
    district = {n: c for c, (sido, n) in names.items() if sido == MERGED}
    old = {new: code for code, new in successors.items()}
    both = lambda found: sorted([*found, *(old[c] for c in found)])  # noqa: E731
    root = codes["전남광주통합시"]
    result = {root: ("L1000000", "verified", sorted({c[:2] for c in both(district.values())}))}
    middles = defaultdict(list)
    for group, middle, leaf, coverage in annex:
        if group != "전남광주":
            continue
        text = coverage.removeprefix(MERGED).removeprefix(" 중").strip()
        if text.startswith("해당"):
            [found] = [[c] for n, c in district.items() if n in (leaf + "시", leaf + "군")]
            result[codes[clean(leaf)]] = (root, "verified", both(found))
        elif all(p in district for p in parts(text)):
            # 별표 9에는 광주 전체 구역이 없다. 두 구역의 합을 지점표의 "광주"로 둔다.
            require(leaf in {"광주동부", "광주서부"}, f"새 구역 형태 {leaf}")
            found = [district[p] for p in parts(text)]
            result[codes[leaf]] = (codes["광주"], "verified", both(found))
            middles["광주"] += found
        else:
            home = district[re.match("[가-힣]+?[시군](?=[ (])", text)[0]]
            # 지점표는 나머지 구역 이름에 "(… 제외)"를 붙이기도 한다.
            own = [c for n, c in codes.items() if re.fullmatch(re.escape(leaf) + r"\(.+제외\)", n)]
            code = own[0] if own else codes[clean(leaf)]
            parent = codes.get(clean(middle), root)
            result[code] = (root if parent == code else parent, "partial", both([home]))
            middles[middle].append((home, text))
    for middle, leaves in middles.items():
        if middle == "광주":
            result[codes[middle]] = (root, "verified", both(leaves))
        elif middle in codes and codes[middle] not in result:
            [home] = {home for home, _ in leaves}
            require(covers_whole(dongs[home], [t for _, t in leaves]), f"{middle} 전체 미확인")
            result[codes[middle]] = (root, "verified", both([home]))
    require(result.keys() == set(codes.values()), "별표 9에 없는 전남광주 구역")
    return result


def incheon_areas(annex, old_names, old_dongs, names, dongs):
    """인천: 별표 9의 옛 구·동을 옛 코드로 읽고, 새 구는 동 이름으로 확인한다."""
    district = {n: c for c, (sido, n) in old_names.items() if sido == "인천광역시"}
    current = {n: c for c, (sido, n) in names.items() if sido == "인천광역시"}
    target = {"인천남부": "L1110120", "인천영종": "L1110110", "인천북부": "L1110130"}
    result, split = {}, {}
    for group, _, leaf, coverage in annex:
        if group != "인천" or leaf not in target:
            continue
        codes, towns = [], set()
        for part in parts(coverage.removeprefix("인천광역시 중").strip()):
            name, _, listed = part.partition("(")
            code = district[name]
            found = old_dongs[code]
            if listed:
                chosen = set(parts(listed.rstrip(")")))
                found = {k: v for k, v in found.items() if v[0] in chosen}
                require({v[0] for v in found.values()} == chosen, f"{leaf} 동 이름 불일치")
                split.setdefault(code, set()).update(found)
                codes += found
            else:
                codes.append(code)
            towns |= {v[0] for v in found.values()}
        # 다른 구역에도 있는 동 이름(금곡동)이 있어 구 전체가 들어갈 때만 잇는다.
        codes += [
            code
            for code in current.values()
            if code not in old_names and {v[0] for v in dongs[code].values()} <= towns
        ]
        result[target[leaf]] = ("L1110100", "verified", sorted(codes))
    for code, found in split.items():
        require(found == set(old_dongs[code]), f"{code} 동 누락")
    inland = set(district.values()) | set(current.values())
    inland -= {current["강화군"], current["옹진군"]}
    flat = [c for _, _, codes in result.values() for c in codes]
    require(len(flat) == len(set(flat)), "인천 구역 중복")
    require({c[:5] for c in flat} == inland, "인천 구역 누락")
    result["L1110100"] = ("L1110000", "verified", sorted(inland))
    # 다른 시도처럼 최상위 구역은 시도 전체로 둔다.
    result["L1110000"] = ("L1000000", "verified", ["28"])
    # 강화는 서도면 우도, 옹진은 백령·대청·연평면을 뺀 구역이라 군 전체가 아니다.
    # 우도만 속한 서해5도 구역은 강화군에 잇지 않는다. 옹진군은 어느 면인지 나누지 않는다.
    ganghwa, ongjin = [current["강화군"]], [current["옹진군"]]
    result["L1010900"] = ("L1110000", "partial", ganghwa)
    result["L1013600"] = ("L1110000", "partial", ongjin)
    result["L1014000"] = ("L1000000", "partial", ongjin)
    result["L1014200"] = result["L1014300"] = ("L1014000", "partial", ongjin)
    return result


def sejong_areas(annex, names, dongs):
    """세종: 북부와 남부가 시 전체를 덮는지만 확인한다. 나뉜 두 구역은 일부로 남는다."""
    [code] = [c for c, (sido, _) in names.items() if sido == "세종특별자치시"]
    leaves = [coverage for group, _, _, coverage in annex if group == "세종"]
    require(len(leaves) == 2 and covers_whole(dongs[code], leaves), "세종 전체 미확인")
    return {
        "L1170000": ("L1000000", "verified", [code]),
        "L1170100": ("L1170000", "verified", [code]),
    }


def other_areas(annex, names, dongs):
    """이름이 시군과 바로 맞지 않아 앞 단계가 비워 둔 나머지 구역."""
    district = {" ".join(name): code for code, name in names.items()}
    coverage = {clean(leaf): text for _, _, leaf, text in annex}
    require(coverage["울릉도.독도"] == "경북 울릉군", "울릉 대상 지역 변경")
    require(coverage["대전"] == "대전광역시", "대전 대상 지역 변경")
    require(coverage["추자도"] == "제주시 추자면", "추자도 대상 지역 변경")
    ulleung = [district["경상북도 울릉군"]]
    daejeon = sorted(code for name, code in district.items() if name.startswith("대전광역시 "))
    result = {
        "L1600000": ("L1000000", "verified", ulleung),
        "L1072100": ("L1600000", "verified", ulleung),
        # 대전은 시도이면서 나뉘지 않은 특보구역이다. 구까지 적어 위치의 구역임을 드러낸다.
        "L1030100": ("L1120000", "verified", daejeon),
        "L1120000": ("L1000000", "verified", daejeon),
        "L1091000": ("L1090000", "partial", [district["제주특별자치도 제주시"]]),
    }
    for middle, name, codes in (
        ("양평", "경기도 양평군", ("L1014400", "L1014410", "L1014420")),
        ("파주", "경기도 파주시", ("L1013700", "L1013710", "L1013720", "L1013730")),
    ):
        leaves = [text for group, city, _, text in annex if (group, city) == ("경기도", middle)]
        require(len(leaves) == len(codes) - 1, f"{middle} 구역 수 변경")
        home = [district[name]]
        # 별표 9 원문은 파주남부의 동 목록이 중간에 끊겨 있다. 전체라고 보지 않고 일부로 둔다.
        whole = covers_whole(dongs[home[0]], leaves)
        result[codes[0]] = ("L1010000", "verified" if whole else "partial", home)
        for code in codes[1:]:
            result[code] = (codes[0], "partial", home)
    return result


def build(previous, annex, bjd, juso):
    base = json.loads(previous.read_text(encoding="utf-8"))
    require(digest(previous) == PREVIOUS_SHA, "이전 대응표 판 변경")
    require(digest(annex) == ANNEX_SHA and digest(bjd) == BJD_SHA, "별표 또는 법정동 판 변경")
    require(digest(juso) == base["sources"]["juso"]["sha256"], "도로명주소 판 변경")
    rows = annex_rows(annex)
    old_names, old_dongs = juso_districts(juso)
    names, dongs = bjd_districts(bjd)
    require(sorted(old_names) == base["known_district_codes"], "이전 시군구 목록 불일치")

    merged = {n: c for c, (sido, n) in names.items() if sido == MERGED}
    successors = {
        code: merged[name]
        for code, (sido, name) in old_names.items()
        if sido in {"광주광역시", "전라남도"}
    }
    require(sorted(successors.values()) == sorted(merged.values()), "전남광주 시군구 불일치")
    for code, new in successors.items():
        missing = set(old_dongs[code].values()) - set(dongs[new].values())
        require(not missing, f"{code} 읍면동 불일치")

    resolved = {
        **merged_areas(
            rows,
            [a for a in base["areas"] if a["area_code"].startswith("L118")],
            names,
            dongs,
            successors,
        ),
        **incheon_areas(rows, old_names, old_dongs, names, dongs),
        **sejong_areas(rows, names, dongs),
        **other_areas(rows, names, dongs),
    }
    for area in base["areas"]:
        if area["area_code"] not in resolved:
            continue
        parent, status, prefixes = resolved[area["area_code"]]
        require(area.setdefault("parent_code", parent) == parent, "지점표 상위 구역과 다름")
        if status == "verified":
            area.update(scope_status="verified", bjd_prefixes=prefixes)
        else:
            area["partial_bjd_prefixes"] = prefixes

    suffixes = {
        code: ",".join(sorted({c[5:] for c in [*old_dongs[code], *dongs[code]]}))
        for code in sorted(old_names.keys() | names.keys())
    }
    base["version"] = "official-261125-annex-1201-bjd-20260729-v3"
    base["sources"]["annex"] = {
        "sha256": ANNEX_SHA,
        "url": "https://www.law.go.kr/행정규칙/예보업무규정",
        "credit": "기상청훈령 제1201호(2026. 11. 26.) 예보업무규정 별표 9",
    }
    base["sources"]["bjd"] = {
        "sha256": BJD_SHA,
        "url": "https://www.data.go.kr/data/15063424/fileData.do",
        "credit": "국토교통부 전국 법정동(20260729), 이용허락범위 제한 없음",
    }
    base["known_province_codes"] = sorted({code[:2] for code in suffixes})
    base["known_district_codes"] = list(suffixes)
    base["known_bjd_suffixes"] = suffixes
    # 시군구 이름은 현행을 우선한다. 사라진 코드에는 옛 이름을 남긴다.
    base["district_names"] = {
        code: " ".join({**old_names, **names}[code]).strip() for code in suffixes
    }
    return base, resolved


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("previous", "annex", "bjd", "juso", "output"):
        parser.add_argument("--" + option, type=Path, required=True)
    args = parser.parse_args()
    document, linked = build(args.previous, args.annex, args.bjd, args.juso)
    args.output.write_text(
        json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    for area in document["areas"]:
        if area["area_code"] in linked:
            _, status, found = linked[area["area_code"]]
            print(area["area_code"], area["area_name"], status, len(found), *found[:6])
