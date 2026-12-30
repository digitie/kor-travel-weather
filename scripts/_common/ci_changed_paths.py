# SPDX-License-Identifier: GPL-3.0-or-later
# SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
"""CI가 비교할 두 리비전의 경로만 읽는다. 실행 범위와 비교 기준은 호출자가 정한다."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path


def changed(base: str, root: Path = Path("."), *, head: str = "HEAD") -> list[str]:
    """이동 전후 경로를 모두 반환한다. 비교 실패는 빈 목록과 구분해 예외로 알린다."""
    # 텍스트 모드는 파일명 속 CR과 CRLF를 LF로 바꾼다. NUL로 나눈 뒤 디코딩한다.
    result = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", "-z", "--end-of-options", base, head, "--"],
        cwd=root,
        check=True,
        capture_output=True,
    )
    return [name.decode("utf-8") for name in result.stdout.split(b"\0") if name]


def changed_or_none(base: str, root: Path = Path("."), *, head: str = "HEAD") -> list[str] | None:
    """비교 실패 시 전체 실행하는 소비자용. None과 빈 목록 모두 건너뛸 근거가 없다."""
    try:
        return changed(base, root, head=head)
    except (OSError, subprocess.CalledProcessError, UnicodeDecodeError) as exc:
        print(f"변경 경로를 읽지 못해 모두 실행한다: {exc}", file=sys.stderr)
        return None
