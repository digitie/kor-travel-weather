"""PR이 바꾼 파일로 화면 job을 돌릴지 정한다.

결과를 GITHUB_OUTPUT에 ``frontend=true|false``로 적는다.

``--base``가 비면 모두 돌린다. base가 기본 branch가 아닌 PR과 main push가 그렇다.
비교하지 못해도 모두 돌린다.
Python 시험은 문서·배포·화면 파일도 읽으므로 여기서 줄이지 않는다.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess

FRONTEND = re.compile(
    r"packages/kor-travel-weather-admin/"
    r"|packages/kor-travel-weather-api/openapi\.json$"
    r"|\.github/|deploy/"
    r"|scripts/(build-images|weather-build-contract|ci_scope)\.py$"
    r"|scripts/_common/"
    r"|\.nvmrc$|\.dockerignore$|\.gitattributes$|package(-lock)?\.json$"
    r"|kor-travel-common\.(policy\.toml|lock\.json|vendored\.json)$"
)


def changed_files(base: str) -> list[str] | None:
    """base부터 HEAD까지 바뀐 파일. 비교하지 못하면 None."""
    result = subprocess.run(
        # 이름만 바꾼 파일도 옛 경로가 나와야 한다. 한글 경로는 -z로 그대로 읽는다.
        ["git", "diff", "--name-only", "--no-renames", "-z", base, "HEAD"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    if result.returncode != 0:
        print(f"비교하지 못해 모두 돌린다: {result.stderr.strip()}")
        return None
    return [name for name in result.stdout.split("\0") if name]


def needs_frontend(files: list[str] | None) -> bool:
    return not files or any(FRONTEND.match(name) for name in files)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="")
    base = parser.parse_args().base
    files = changed_files(base) if base else None
    for name in files or []:
        print(name)
    line = f"frontend={'true' if needs_frontend(files) else 'false'}"
    print(line)
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as stream:
            stream.write(line + "\n")


if __name__ == "__main__":
    main()
