# ruff: noqa: E501  -- 표 한 줄을 그대로 만드는 f-string이 읽기 쉽다.
"""``bench.py`` 전·후 JSON을 markdown 표로. 사용: ``python compare.py <dir>``(before-*.json, after-*.json)."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8").strip().splitlines()[-1])["result"]


def _pct(before: float, after: float) -> str:
    return f"{(after - before) / before * 100:+.0f}%" if before else "-"


def main(directory: str) -> None:
    root = Path(directory)
    wb, wa = _load(root / "before-write.json"), _load(root / "after-write.json")
    print("| 게시 | before | after | 변화 |\n| --- | --- | --- | --- |")
    for index, (b, a) in enumerate(zip(wb["issuances"], wa["issuances"], strict=True)):
        print(f"| 발표 {index + 1} values/s | {b['values_per_second']:,} | "
              f"{a['values_per_second']:,} | {_pct(b['values_per_second'], a['values_per_second'])} |")
        print(f"| 발표 {index + 1} chunk p50/p95 ms | {b['chunk_ms_p50']}/{b['chunk_ms_p95']} | "
              f"{a['chunk_ms_p50']}/{a['chunk_ms_p95']} | {_pct(b['chunk_ms_p50'], a['chunk_ms_p50'])} |")
    for key in ("pointer_updates", "pointer_hot_updates", "wal_bytes", "pointer_heap",
                "pointer_indexes"):
        print(f"| {key} | {wb[key]} | {wa[key]} | |")
    print()
    for label, data in (("before", wb), ("after", wa)):
        print(f"{label} top statements (calls, total ms, mean ms, rows, query):")
        for row in data["top_statements"][:6]:
            print("  ", " | ".join(row))
    print()
    rb, ra = _load(root / "before-read.json"), _load(root / "after-read.json")
    print("| 읽기 | rows b/a | p50 ms b→a | p95 ms b→a | p50 변화 | 포인터 SQL exec ms b→a | "
          "포인터 SQL buffers b→a |\n| --- | --- | --- | --- | --- | --- | --- |")
    for name, b in rb.items():
        a = ra[name]

        def pointer(stats: dict) -> tuple[float, int]:
            rows = [s for s in stats["statements"] if s["touches_pointers"]]
            return (round(sum(s["exec_ms"] for s in rows), 2),
                    sum(s["shared_hit"] + s["shared_read"] for s in rows))

        pb, pa = pointer(b), pointer(a)
        print(f"| {name} | {b['rows']}/{a['rows']} | {b['p50_ms']}→{a['p50_ms']} | "
              f"{b['p95_ms']}→{a['p95_ms']} | {_pct(b['p50_ms'], a['p50_ms'])} | "
              f"{pb[0]}→{pa[0]} | {pb[1]}→{pa[1]} |")


if __name__ == "__main__":
    main(sys.argv[1])
