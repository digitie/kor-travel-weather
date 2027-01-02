"""구가 빠진 시와 나뉜 옛 시군구를 읍면동 이름으로 지금 시군구에 잇는 표를 만든다.

    python scripts/build_district_dongs.py --current 법정동코드.csv --former former_legal_dongs.tsv

``--current``는 국토교통부 전국 법정동(법정동코드, 법정동명, 폐지여부)이고, ``--former``는
kor-travel-geo가 행정표준코드관리시스템 자료로 만든 옛 이름 표다. 두 자료에서 읽은 코드는 모두
특보구역 대응표가 아는 법정동인지 확인한다. 한 이름이 두 시군구에 있으면 넣지 않는다. 통째로 한
시군구가 된 곳은 코드만 적는다.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path

MERGED = {"전라남도": "전남광주통합특별시", "광주광역시": "전남광주통합특별시"}
REFERENCE = Path(__file__).resolve().parents[1] / "src/kortravelweather/reference"


def current_rows(path: Path, names: dict[str, str]):
    """구를 둔 시의 읍면동. 자료를 만든 뒤 바뀐 코드는 대응표에 없으므로 옛 이름 표가 맡는다."""
    with path.open(encoding="cp949", newline="") as source:
        for code, full, state in csv.reader(source):
            words = full.split()
            if (
                state == "존재" and code.endswith("00") and not code.endswith("00000")
                and code[:5] in names and re.fullmatch(r"\S+ \S+시 ?\S+구", names[code[:5]])
            ):
                yield words[0], words[1], words[-1], code


def former_rows(path: Path, names: dict[str, str]):
    """시군구 이름이 없어졌는데 대응표에는 남은 것과, 구를 새로 둔 시."""
    known = set(names.values())
    with path.open(encoding="utf-8") as source:
        rows = csv.DictReader((line for line in source if line[0] != "#"), delimiter="\t")
        for row in rows:
            old = f"{row['옛시도']} {row['옛시군구']}"
            new = f"{row['시도']} {row['시군구']}"
            abolished = row["시군구폐지"] and old in known and old != new
            if abolished or (new.startswith(old + " ") and new.endswith("구")):
                yield row["옛시도"], row["옛시군구"], row["옛읍면동"], row["법정동코드"]


def merged_provinces(names: dict[str, str]):
    """시도가 합쳐져 코드만 바뀐 시군구. 옛 이름 표에는 시도 이름만 바뀐 것이 없다."""
    codes = {name: code for code, name in names.items()}
    for old in names.values():
        sido, _, sigungu = old.partition(" ")
        if sido in MERGED and (code := codes.get(f"{MERGED[sido]} {sigungu}")):
            yield old, code


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current", type=Path, required=True)
    parser.add_argument("--former", type=Path, required=True)
    args = parser.parse_args()
    mapping = json.loads((REFERENCE / "alert_areas.json").read_text(encoding="utf-8"))
    names = mapping["district_names"]
    suffixes = {key: set(value.split(",")) for key, value in mapping["known_bjd_suffixes"].items()}
    found: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for sido, sigungu, dong, code in (
        *current_rows(args.current, names), *former_rows(args.former, names),
    ):
        if code[5:] in suffixes.get(code[:5], ()):
            found[f"{sido} {sigungu}"][dong].add(code[:5])
    districts: dict[str, dict[str, list[str]]] = {
        name: {code: []} for name, code in merged_provinces(names)
    }
    for name, dongs in sorted(found.items()):
        grouped: dict[str, list[str]] = defaultdict(list)
        for dong, codes in sorted(dongs.items()):
            if len(codes) == 1:
                grouped[next(iter(codes))].append(dong)
        # 통째로 한 시군구가 된 곳은 읍면동을 가릴 일이 없다.
        districts[name] = (
            dict(sorted(grouped.items())) if len(grouped) > 1 else {next(iter(grouped)): []}
        )
    lines = ",\n".join(
        f"    {json.dumps(name, ensure_ascii=False)}: {json.dumps(codes, ensure_ascii=False)}"
        for name, codes in sorted(districts.items())
    )
    sources = {
        key: {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "credit": credit}
        for key, path, credit in (
            ("current", args.current, "국토교통부 전국 법정동, 이용허락범위 제한 없음"),
            ("former", args.former, "행정표준코드관리시스템 법정동코드 조회자료"),
        )
    }
    (REFERENCE / "district_dongs.json").write_text(
        '{\n  "note": "생성 파일. scripts/build_district_dongs.py가 만든다.",\n'
        f'  "sources": {json.dumps(sources, ensure_ascii=False)},\n'
        f'  "districts": {{\n{lines}\n  }}\n}}\n',
        encoding="utf-8", newline="\n",
    )


if __name__ == "__main__":
    main()
