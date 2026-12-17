"""CI pytest를 파일 단위로 N개 shard에 나누고, 나눈 결과가 전체 수집과 같은지 검사한다.

분할은 결정적이다. pytest 전체 실행과 같은 파일 순서를 측정된 파일별 소요 시간
(``.github/test-durations.json``)이 고르게 되도록 연속 구간으로 자른다. 순서를 섞지 않는
이유: 일부 시험은 schema를 지우거나 과거 revision으로 되돌린 채 끝나 뒤 시험에 영향을
준다. 연속 구간이면 한 shard 안의 시험 순서와 사이의 시험이 전체 실행과 같다.
측정값이 없는 새 파일은 ``def test_`` 개수에 측정된 시험당 평균 시간을 곱해 추정한다.
측정값이 낡아도 균형만 나빠질 뿐 누락·중복·순서는 ``check``가 막는다.

    python scripts/ci_test_shards.py files --shards 4 --index 1   # shard 1의 파일 목록
    python scripts/ci_test_shards.py check --shards 4             # 합집합 == 전체 수집
    python scripts/ci_test_shards.py merge out.json a.json b.json # 측정값 합치기

``pytest -p ci_test_shards``로 불러오면 ``KOR_TRAVEL_WEATHER_TEST_DURATIONS_OUT`` 경로에
파일별 setup·call·teardown 합계를 JSON으로 남긴다(shard 측정값 갱신용).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DURATIONS = ROOT / ".github" / "test-durations.json"
DURATIONS_OUT_ENV = "KOR_TRAVEL_WEATHER_TEST_DURATIONS_OUT"
TEST_DEF = re.compile(r"^\s*(?:async\s+)?def\s+test_", re.MULTILINE)
SKIP_PARTS = {"node_modules", ".venv", "__pycache__", ".git"}


def _walk(directory: Path) -> list[str]:
    # pytest Dir 수집기처럼 한 디렉터리 안의 파일·하위 디렉터리를 이름순으로 섞어 내려간다.
    found: list[str] = []
    for entry in sorted(directory.iterdir(), key=lambda item: item.name):
        if entry.name in SKIP_PARTS or entry.name.startswith("."):
            continue
        if entry.is_dir():
            found.extend(_walk(entry))
        elif entry.suffix == ".py" and (
            entry.name.startswith("test_") or entry.name.endswith("_test.py")
        ):
            found.append(entry.relative_to(ROOT).as_posix())
    return found


def test_files() -> list[str]:
    """pyproject testpaths 순서와 pytest 탐색 순서를 따른 시험 파일 목록."""
    config = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    found: list[str] = []
    for base in config["tool"]["pytest"]["ini_options"]["testpaths"]:
        found.extend(name for name in _walk(ROOT / base) if name not in found)
    return found


def weights(files: list[str]) -> dict[str, float]:
    measured: dict[str, float] = {}
    if DURATIONS.exists():
        measured = json.loads(DURATIONS.read_text(encoding="utf-8"))
    counts = {
        name: max(1, len(TEST_DEF.findall((ROOT / name).read_text(encoding="utf-8"))))
        for name in files
    }
    known = [name for name in files if name in measured]
    per_test = (
        sum(measured[name] for name in known) / sum(counts[name] for name in known)
        if known else 1.0
    )
    return {name: measured.get(name, counts[name] * per_test) for name in files}


def plan(shards: int) -> list[list[str]]:
    """수집 순서를 유지한 채 누적 시간이 k/N 경계에 가장 가까운 곳에서 자른다."""
    files = test_files()
    weight = weights(files)
    total = sum(weight.values())
    buckets: list[list[str]] = [[] for _ in range(shards)]
    index, cumulative = 0, 0.0
    for position, name in enumerate(files):
        remaining_files = len(files) - position
        remaining_shards = shards - index
        boundary = total * (index + 1) / shards
        # 경계를 넘기는 파일은 넘친 양이 모자란 양보다 작을 때만 현재 shard에 둔다.
        # 남은 shard마다 파일이 하나는 남게 한다.
        if (
            index < shards - 1
            and buckets[index]
            and (
                cumulative + weight[name] - boundary > boundary - cumulative
                or remaining_files < remaining_shards
            )
        ):
            index += 1
        buckets[index].append(name)
        cumulative += weight[name]
    return buckets


def collect(args: list[str]) -> list[str]:
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *args],
        cwd=ROOT, capture_output=True, text=True, check=False,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stdout + result.stderr)
        raise SystemExit(f"pytest 수집 실패({result.returncode}): {args[:3]}...")
    lines = result.stdout.splitlines()
    return [line for line in lines if "::" in line and not line.startswith(" ")]


def _normalized(node: str) -> str:
    # 매개변수 id에 수집 시각이 들어가는 시험이 있어 수집마다 달라진다. 분할 단위는
    # 파일이므로 매개변수 id를 뗀 이름별 개수로 비교해도 누락·중복을 잡는다.
    return node.split("[", 1)[0]


def _file_order(nodes: list[str]) -> list[str]:
    return list(dict.fromkeys(node.split("::", 1)[0] for node in nodes))


def check(shards: int) -> None:
    full_nodes = collect([])
    full = Counter(map(_normalized, full_nodes))
    union: Counter[str] = Counter()
    order: list[str] = []
    for index, files in enumerate(plan(shards), start=1):
        if not files:
            raise SystemExit(f"shard {index}에 배정된 파일이 없습니다.")
        ids = collect(files)
        print(f"shard {index}: 파일 {len(files)}개, 시험 {len(ids)}개")
        union.update(map(_normalized, ids))
        order.extend(_file_order(ids))
    if order != _file_order(full_nodes):
        raise SystemExit("shard를 이어 붙인 파일 순서가 전체 수집 순서와 다릅니다.")
    duplicated = sorted(node for node, count in union.items() if count > full.get(node, 0))
    missing = sorted(node for node, count in full.items() if union.get(node, 0) < count)
    print(f"전체 수집 {sum(full.values())}개, shard 합계 {sum(union.values())}개")
    if duplicated or missing:
        for node in missing[:50]:
            print(f"누락: {node}")
        for node in duplicated[:50]:
            print(f"중복: {node}")
        raise SystemExit(f"shard 분할 불일치: 누락 {len(missing)}개, 중복 {len(duplicated)}개")


def merge(out: Path, sources: list[Path]) -> None:
    total: dict[str, float] = defaultdict(float)
    for source in sources:
        for name, seconds in json.loads(source.read_text(encoding="utf-8")).items():
            total[name] += seconds
    out.write_text(
        json.dumps({name: round(total[name], 2) for name in sorted(total)}, indent=1) + "\n",
        encoding="utf-8",
        newline="\n",
    )


# --- pytest plugin: ``-p ci_test_shards`` ------------------------------------------------

_measured: dict[str, float] = defaultdict(float)


def pytest_runtest_logreport(report) -> None:  # noqa: ANN001 - pytest hook
    _measured[report.nodeid.split("::", 1)[0]] += report.duration


def pytest_sessionfinish(session) -> None:  # noqa: ANN001 - pytest hook
    target = os.environ.get(DURATIONS_OUT_ENV)
    if target:
        Path(target).write_text(
            json.dumps({name: round(seconds, 2) for name, seconds in sorted(_measured.items())}),
            encoding="utf-8",
        )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    files = commands.add_parser("files")
    files.add_argument("--shards", type=int, required=True)
    files.add_argument("--index", type=int, required=True, help="1부터 센다")
    checker = commands.add_parser("check")
    checker.add_argument("--shards", type=int, required=True)
    merger = commands.add_parser("merge")
    merger.add_argument("out", type=Path)
    merger.add_argument("sources", type=Path, nargs="+")
    args = parser.parse_args(argv)
    if args.command == "files":
        if not 1 <= args.index <= args.shards:
            raise SystemExit("--index는 1..--shards 범위여야 합니다.")
        print("\n".join(plan(args.shards)[args.index - 1]))
    elif args.command == "check":
        check(args.shards)
    else:
        merge(args.out, args.sources)


if __name__ == "__main__":
    main()
