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
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "_common"))
from ci_changed_paths import changed_or_none as changed_files

FRONTEND = re.compile(
    r"packages/kor-travel-weather-admin/"
    r"|packages/kor-travel-weather-api/openapi\.json$"
    r"|\.github/|deploy/"
    r"|scripts/(build-images|weather-build-contract|ci_scope)\.py$"
    r"|scripts/_common/"
    r"|\.nvmrc$|\.dockerignore$|\.gitattributes$|package(-lock)?\.json$"
    r"|kor-travel-common\.(policy\.toml|lock\.json|vendored\.json)$"
)


def needs_frontend(files: list[str] | None) -> bool:
    return not files or any(FRONTEND.match(name) for name in files)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="")
    base = parser.parse_args().base
    files = changed_files(base) if base else None
    for name in files or []:
        print(repr(name))
    line = f"frontend={'true' if needs_frontend(files) else 'false'}"
    print(line)
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as stream:
            stream.write(line + "\n")


if __name__ == "__main__":
    main()
