"""수집 실행이 남긴 오래된 로그 파일을 code server의 상태 볼륨에서 지운다.

구현은 ``kortravelcommon.dagster_compute_log_retention``이 정본이고 여기에는 weather의 정책만 둔다.
Manager의 유지보수 실행기가
``python -I -m kortravelweather.compute_log_retention --dry-run|--apply``로 부른다. ``-I``는
이미지의 ``PYTHONPATH``를 읽지 않으므로 설치된 패키지인 여기에 둔다. 상태가 전용 볼륨에 있지 않으면 아무것도
지우지 않고 실패한다.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta

from kortravelcommon.dagster_compute_log_retention import RetentionPolicy, run_cli

POLICY = RetentionPolicy(
    location="kortravelweather_dagster.definitions",
    project="weather",
    hold_tag="kortravelweather/compute-log-retention-hold",
    retention=timedelta(days=7),
    write_grace=timedelta(hours=1),
)


def main(argv: Sequence[str] | None = None) -> int:
    return run_cli(POLICY, argv)


if __name__ == "__main__":
    raise SystemExit(main())
