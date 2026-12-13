"""PR별 작업 기록을 main에 들어온 순서대로 읽고 별도 문서 PR에서 합친다."""

import argparse
import os
import re
import subprocess
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
JOURNAL = "docs/journal.md"
RESUME = "docs/resume.md"
DIRECTORY = "docs/journal.d"
NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]*\.md")
HEADING = re.compile(r"## (\d{4}-\d{2}-\d{2}) — \S.*")
BAD_LINE = re.compile(r"^(?:# |(?:<{7}|\|{7}|={7}|>{7})(?: |$))", re.MULTILINE)


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=ROOT).decode("utf-8")


def validate(name: str, body: str) -> None:
    if not NAME.fullmatch(name) or name.lower() == "readme.md":
        raise ValueError(f"조각 파일 이름을 확인하세요: {name}")
    if "\r" in body or "\ufeff" in body or "\x00" in body or BAD_LINE.search(body):
        raise ValueError(f"{name}: LF, UTF-8, 제목과 충돌 마커를 확인하세요.")
    heading = HEADING.fullmatch(body.strip("\n").split("\n", 1)[0])
    if not heading:
        raise ValueError(f"{name}: 첫 줄은 '## YYYY-MM-DD — 제목' 형식입니다.")
    date.fromisoformat(heading[1])


def fragments() -> dict[str, str]:
    directory = ROOT / DIRECTORY
    if directory.is_symlink():
        raise ValueError("조각 디렉터리에 심볼릭 링크를 사용할 수 없습니다.")
    items = {}
    for path in directory.iterdir():
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"일반 파일만 허용합니다: {path}")
        if path.name == "README.md":
            continue
        body = path.read_bytes().decode("utf-8")
        validate(path.name, body)
        items[path.relative_to(ROOT).as_posix()] = body
    if len({name.casefold() for name in items}) != len(items):
        raise ValueError("대소문자만 다른 조각 이름이 있습니다.")
    return items


def ordered(items: dict[str, str], ref: str) -> list[str]:
    if not items:
        return []
    # first-parent로 merge와 squash를 같은 기준으로 본다. 미커밋 기록은 맨 앞에 둔다.
    history = git(
        "log",
        "--first-parent",
        "--diff-merges=first-parent",
        "--no-renames",
        "--diff-filter=A",
        "--name-only",
        "--format=%x00%H",
        ref,
        "--",
        DIRECTORY,
    )
    ranks: dict[str, int] = {}
    for rank, commit in enumerate(history.split("\0")[1:]):
        for path in commit.splitlines()[1:]:
            if path in items:
                ranks.setdefault(path, rank)
    return sorted(items, key=lambda path: (ranks.get(path, -1), path))


def block(items: dict[str, str], ref: str) -> str:
    order = ordered(items, ref)
    return "".join(items[path].strip("\n") + "\n\n" for path in order)


def assemble(previous: str, entries: str) -> str:
    if previous.startswith("# "):
        title, _, rest = previous.partition("\n")
        return title + "\n\n" + entries + rest.lstrip("\n")
    return entries + previous


def apply(items: dict[str, str], base: str) -> None:
    if not items:
        return
    if git("rev-parse", "--is-shallow-repository").strip() != "false":
        raise ValueError("전체 Git 이력이 필요합니다.")
    if git("rev-parse", "HEAD") != git("rev-parse", "--verify", base):
        raise ValueError("최신 기준 커밋에서 별도 접기 브랜치를 만드세요.")
    if git("status", "--porcelain", "--untracked-files=all", "--", DIRECTORY, JOURNAL):
        raise ValueError("미커밋 작업 기록이 남아 있습니다.")
    path = ROOT / JOURNAL
    if path.is_symlink() or set(git("ls-files", "--", *items).splitlines()) != set(items):
        raise ValueError("Git에 등록된 일반 파일만 합칠 수 있습니다.")
    old = path.read_bytes().decode("utf-8")
    text = assemble(old, block(items, "HEAD"))
    temp = path.with_suffix(".md.tmp")
    with temp.open("xb") as stream:
        stream.write(text.encode())
    os.replace(temp, path)
    for name in items:
        (ROOT / name).unlink()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--print", choices=["journal"], dest="show")
    parser.add_argument("--base", default="origin/main")
    args = parser.parse_args()
    items = fragments()
    if args.apply:
        apply(items, args.base)
    elif args.show:
        sys.stdout.buffer.write(block(items, "HEAD").encode())
    elif not args.check:
        print(f"합칠 작업 기록 {len(items)}개")


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        sys.exit(str(error))
