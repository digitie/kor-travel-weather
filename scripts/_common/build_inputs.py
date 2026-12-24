# SPDX-License-Identifier: GPL-3.0-or-later
# SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
# Origin: kor-travel-weather@ab6a2b21 scripts/build-images.py
# Derived-From: kor-travel-transport@ab69bdc scripts/build-images.py
# Derived-From: kor-travel-transport@1c52b06a scripts/build-images.py
# Modified: 2026-12-15 — Git 실행을 주입하고 압축 경로와 COPY 옵션 검증을 강화했다.
"""정상 이미지 제작용 Git 추적 사본과 제한된 Dockerfile COPY 입력을 검증한다."""

import hashlib
import json
import re
import stat
import tarfile
from collections.abc import Callable
from pathlib import Path

__all__ = ["BuildInputError", "copy_inputs", "materialize", "verify_context"]


class BuildInputError(ValueError):
    """지원하지 않는 빌드 입력 또는 원본과 일치하지 않는 사본."""


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _relative(name: str) -> None:
    if not name or Path(name).is_absolute() or ".." in Path(name).parts or "\\" in name:
        raise BuildInputError("허용되지 않은 상대 경로")


def _extract(archive: Path, source: Path) -> None:
    if not hasattr(tarfile, "data_filter") or not hasattr(tarfile, "tar_filter"):
        raise BuildInputError("안전한 tar 추출 필터가 필요합니다")

    def archive_filter(member, destination):
        safe = tarfile.data_filter(member, destination)
        if member.isdir():
            # data 필터의 경로·소유자 보호를 유지하며 제한적 umask에서도 탐색을 허용한다.
            return safe.replace(mode=tarfile.tar_filter(member, destination).mode)
        return safe

    try:
        with tarfile.open(archive, "r:") as tar:
            seen = set()
            for member in tar:
                _relative(member.name)
                name = Path(member.name)
                if name in seen or not (member.isfile() or member.isdir()):
                    raise BuildInputError("중복 경로·링크·특수 파일은 지원하지 않습니다")
                seen.add(name)
            tar.extractall(source, filter=archive_filter)
    except tarfile.TarError as exc:
        raise BuildInputError("Git 아카이브 추출 실패") from exc


def _exists(path: Path) -> bool:
    """읽을 수 없는 경로는 "없음"이 아니라 오류다(Python 3.14의 `Path.exists`는 거짓으로 답한다)."""
    try:
        path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return False
    return True


def materialize(
    repo: Path, revision: str, output: Path, *, run: Callable[[list[str]], bytes]
) -> dict:
    """앱이 확인한 Git 커밋을 새 출력 디렉터리에 풀고 파일별 증빙을 만든다."""
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise BuildInputError("전체 Git 커밋 SHA가 필요합니다")
    archive = output / "tracked-source.tar"
    source = output / "source"
    if _exists(archive) or _exists(source):
        raise BuildInputError("새 빌드 출력 경로가 필요합니다")
    git = ["git", "--no-replace-objects"]
    root = ["-C", str(repo)]
    run(
        [
            *git,
            "-c",
            "core.autocrlf=false",
            *root,
            "archive",
            "--format=tar",
            "--output",
            str(archive),
            revision,
        ]
    )
    source.mkdir()
    _extract(archive, source)
    entries, links = {}, {}
    rows = run([*git, *root, "ls-tree", "-rz", revision])
    for row in rows.split(b"\x00"):
        if not row:
            continue
        meta, name = row.split(b"\t", 1)
        mode, kind, oid = meta.decode().split()
        path = name.decode()
        _relative(path)
        if kind == "commit" and mode == "160000":
            links[path] = oid
            continue
        if kind != "blob" or mode not in {"100644", "100755"}:
            raise BuildInputError("지원하지 않는 tracked file mode")
        p = source / path
        if not p.is_file() or p.is_symlink():
            raise BuildInputError("Git 추적 파일 누락")
        data = p.read_bytes()
        if hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest() != oid:
            raise BuildInputError("archive와 Git blob 불일치")
        if bool(p.stat().st_mode & 0o111) != (mode == "100755"):
            raise BuildInputError("archive executable mode 불일치")
        entries[path] = {"gitBlob": oid, "sha256": _digest(data), "mode": mode}
    snapshot = {
        "files": entries,
        "gitlinks": links,
        "archiveSHA256": _digest(archive.read_bytes()),
        "fingerprints": _fingerprints(source),
    }
    verify_context(source, snapshot)
    return snapshot


def _fingerprints(source: Path) -> dict:
    result = {}
    for p in [source, *source.rglob("*")]:
        info = p.lstat()
        if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
            raise BuildInputError("추적 사본의 링크·특수 파일은 지원하지 않습니다")
        result[str(p.relative_to(source))] = [
            info.st_dev,
            info.st_ino,
            info.st_mode,
            info.st_uid,
            info.st_gid,
            info.st_size,
            info.st_mtime_ns,
            info.st_ctime_ns,
        ]
    return result


def verify_context(source: Path, snapshot: dict) -> None:
    """동일 바이트 재작성도 감지하도록 파일과 디렉터리의 메타데이터까지 대조한다."""
    if not source.is_dir() or source.is_symlink():
        raise BuildInputError("추적 사본의 디렉터리가 없습니다")
    current = _fingerprints(source)
    if current != snapshot["fingerprints"]:
        raise BuildInputError("tracked context metadata/bytes 변경")
    actual = {name for name, info in current.items() if stat.S_ISREG(info[2])}
    if actual != snapshot["files"].keys():
        raise BuildInputError("tracked context 파일 목록 변경")
    for name, expected in snapshot["files"].items():
        if _digest((source / name).read_bytes()) != expected["sha256"]:
            raise BuildInputError("tracked context bytes 변경")
        if bool(current[name][2] & 0o111) != (expected["mode"] == "100755"):
            raise BuildInputError("tracked context mode 변경")


def _patterns(text: str) -> list[tuple[bool, re.Pattern[str]]]:
    """두 앱이 쓰는 *, **, ?와 마지막 예외 규칙만 처리한다."""
    patterns = []
    for raw in text.removeprefix("\ufeff").splitlines():
        rule = raw.strip()
        if not rule or rule.startswith("#"):
            continue
        pattern = rule.removeprefix("!").strip().strip("/")
        _relative(pattern)
        # 상위 경로를 거부한 뒤 현재 디렉터리와 중복 구분자만 정리한다.
        pattern = Path(pattern).as_posix()
        if any(c in pattern for c in "[]"):
            raise BuildInputError("지원하지 않는 dockerignore 패턴")
        parts = {"**/": "(?:.*/)?", "**": ".*", "*": "[^/]*", "?": "[^/]"}
        tokens = re.findall(r"\*\*/|\*\*|.", pattern)
        regex = "".join(parts.get(t, re.escape(t)) for t in tokens)
        patterns.append((not rule.startswith("!"), re.compile(regex)))
    return patterns


def _ignored(name: str, patterns: list[tuple[bool, re.Pattern[str]]]) -> bool:
    ancestors = [name, *(str(p) for p in Path(name).parents if str(p) != ".")]
    for excluded, regex in reversed(patterns):
        if any(regex.fullmatch(p) for p in ancestors):
            return excluded
    return False


def _selectors(text: str) -> list[str]:
    """공백으로 구분된 정적 COPY만 해석한다. 앞선 단계의 복사는 입력에서 뺀다."""
    result = []
    stages = []
    # 주석 끝의 역슬래시는 다음 COPY를 이어 붙이지 않는다.
    lines = text.removeprefix("\ufeff").splitlines()
    if any(re.match(r"\s*#\s*escape\s*=", line, re.IGNORECASE) for line in lines):
        raise BuildInputError("Dockerfile escape 지시어는 지원하지 않습니다")
    # 빈 줄이나 주석은 이어지는 명령의 마지막 원본을 목적지로 바꾸지 않는다.
    code = "\n".join(
        line.rstrip() for line in lines if line.strip() and not line.lstrip().startswith("#")
    )
    if code.endswith("\\") or "\\\\\n" in code:
        raise BuildInputError("지원하지 않는 Dockerfile 줄 연결")
    for line in code.replace("\\\n", "").splitlines():
        fields = line.split()
        if not fields:
            continue
        instruction = fields[0].upper()
        if instruction in {"ADD", "ONBUILD"}:
            raise BuildInputError(f"지원하지 않는 Dockerfile 명령: {instruction}")
        if instruction == "FROM":
            alias = fields[-1] if len(fields) >= 4 and fields[-2].upper() == "AS" else ""
            stages.append(alias.lower())
            continue
        if instruction != "COPY":
            continue
        if any(c in line for c in "$*?[]<>\\\"'"):
            raise BuildInputError("지원하지 않는 COPY 구문")
        args = fields[1:]
        seen = set()
        while args and args[0].startswith("--"):
            flag = args.pop(0)
            key, _, value = flag.partition("=")
            if key in seen or not re.fullmatch(
                r"--(?:chmod=[0-7]{3,4}|chown=[\w.-]+(?::[\w.-]+)?|link|from=[\w.-]+)", flag
            ):
                raise BuildInputError("지원하지 않는 COPY 옵션")
            seen.add(key)
            if (
                key == "--from"
                and value.lower() not in stages[:-1]
                and not (value.isdecimal() and int(value) < len(stages) - 1)
            ):
                raise BuildInputError("확인되지 않은 COPY 단계")
        if len(args) < 2 or any(t.startswith("--") for t in args):
            raise BuildInputError("지원하지 않는 COPY 구문")
        if "--from" in seen:
            continue
        for item in args[:-1]:
            _relative(item)
            result.append(Path(item).as_posix())
    return result


def copy_inputs(source: Path, dockerfile: str, snapshot: dict) -> dict:
    """검증한 사본에서 선택자 순서와 파일별 SHA-256을 기존 증빙 형식으로 돌려준다."""
    _relative(dockerfile)
    files = snapshot["files"]

    def read(name: str) -> bytes:
        path = source / name
        if name not in files or path.is_symlink() or not path.is_file():
            raise BuildInputError("추적하지 않는 빌드 설정 파일")
        data = path.read_bytes()
        if _digest(data) != files[name]["sha256"]:
            raise BuildInputError("빌드 설정 파일 변경")
        return data

    ignore = dockerfile + ".dockerignore"
    if ignore not in files and not _exists(source / ignore):
        ignore = ".dockerignore"
    raw = read(ignore) if ignore in files or _exists(source / ignore) else None
    patterns = _patterns(raw.decode() if raw is not None else "")
    selectors = _selectors(read(dockerfile).decode().replace("\r\n", "\n"))
    selected = {}
    for item in selectors:
        matches = {
            name: entry["sha256"]
            for name, entry in files.items()
            if (item == "." or name == item or name.startswith(item + "/"))
            and not _ignored(name, patterns)
        }
        if not matches:
            raise BuildInputError("COPY source가 없거나 전부 제외됐습니다")
        selected.update(matches)
    if not selected:
        raise BuildInputError("검증할 COPY 입력이 없습니다")
    return {
        "selectors": selectors,
        "files": selected,
        "sha256": _digest(json.dumps(selected, sort_keys=True, separators=(",", ":")).encode()),
        "dockerignore": ignore,
        "dockerignoreSHA256": _digest(raw) if raw is not None else None,
    }
