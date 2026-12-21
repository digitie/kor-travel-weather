"""접은 일지의 링크와 문서에 새로 등장한 운영 주소를 고정 Common 도구로 검사한다."""

import re
import sys
import tomllib
from collections import Counter
from pathlib import Path
from urllib.parse import unquote, urlsplit


def folded(root: Path, error: str) -> bool:
    # journal.d에서 접은 뒤 링크의 기준은 docs/journal.md이다.
    source, _, target = error.partition(" -> ")
    if Path(source).parent != Path("docs/journal.d") or not source.endswith(".md"):
        return False
    path = Path(unquote(urlsplit(target).path))
    if path.is_absolute() or "\\" in target or not (root / source).is_file():
        return False
    resolved = (root / "docs" / path).resolve()
    return resolved.is_relative_to(root) and resolved.exists()


def route_group(root: Path, error: str) -> bool:
    # Common은 Next.js 경로 안의 첫 닫는 괄호에서 멈춘다. 같은 접두의 모든 링크를 확인한다.
    source, _, prefix = error.partition(" -> ")
    if not re.search(r"/\([\w-]+$", prefix):
        return False
    document = root / source
    if not document.resolve().is_relative_to(root) or not document.is_file():
        return False
    parts = document.read_text(encoding="utf-8").split("](" + prefix)
    for tail in parts[1:]:
        end = re.match(r"\)(/[^()\s]+)\)", tail)
        if not end:
            return False
        target = (document.parent / (prefix + ")" + end[1])).resolve()
        if not target.is_relative_to(root) or not target.is_file():
            return False
    return len(parts) > 1


def main(common: Path, ref: str) -> None:
    sys.path.insert(0, str(common / "tools"))
    import _scan
    import validate_document_links as links

    root = Path.cwd()
    if any(p.resolve() != p for p in links.collect_documents(root)):
        raise SystemExit("문서 심볼릭 링크를 확인하세요.")
    errors, files, targets = links.validate(root)
    pending = [item for item in errors if not folded(root, item)]
    missing = sum(not route_group(root, item) for item in pending)
    print(
        f"문서 {files}, 링크 {targets}, 접은 일지 {len(errors) - len(pending)}, "
        f"경로 그룹 {len(pending) - missing}, 오류 {missing}"
    )
    if not files or not targets or missing:
        raise SystemExit("문서 링크 검증 실패")

    # 전체 문서 정책과 별도로 여섯 규칙을 모두 적용한다. 원문과 주소는 출력하지 않는다.
    policy = tomllib.loads((common / ".prod-redaction-patterns").read_text(encoding="utf-8"))
    rules = {p["id"]: re.compile(p["regex"]) for p in policy["patterns"]}
    if len(rules) < 6:
        raise SystemExit("공용 가림 정책 누락")
    current = _scan.Snapshot(root, False, None)
    base = _scan.git(root, "merge-base", _scan.commit(root, ref), "HEAD").decode().strip()
    before = _scan.git(root, "ls-tree", "-r", "-z", "--name-only", base)
    existing = set(before.decode().split("\0"))
    changed = _scan.git(
        root,
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--no-renames",
        "--name-only",
        "-z",
        base,
        "--",
    )
    names = set(changed.decode().split("\0"))
    names.update(name for name, (_, oid) in current.entries.items() if not oid)
    budget = _scan.ArchiveBudget()

    def hits(name: str, data: bytes) -> Counter:
        return Counter(
            (part.name, key, match[0])
            for part in _scan.scan_parts(name, data, rules, budget)
            for key, pattern in rules.items()
            for match in pattern.finditer(part.value)
        )

    checked = 0
    for name in sorted(names & current.selected):
        if not name.startswith("docs/") and not ("/" not in name and name.endswith(".md")):
            continue
        checked += 1
        found = hits(name, current.read(name))
        if found and name in existing:
            blob = f"{base}:{name}"
            if int(_scan.git(root, "cat-file", "-s", blob)) > _scan.MAX_INPUT_BYTES:
                raise SystemExit("이전 문서 크기 제한 초과")
            found -= hits(name, _scan.git(root, "cat-file", "blob", blob))
        if found:
            raise SystemExit("새 가림 대상이 있습니다. 문서 변경분을 로컬에서 확인하세요.")
    print(f"변경 문서 {checked}개, 가림 규칙 {len(rules)}개")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(strict=True), sys.argv[2])
