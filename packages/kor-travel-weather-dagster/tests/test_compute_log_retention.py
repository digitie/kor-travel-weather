"""실행 로그 정리 정책. 무엇을 지우는지의 시험은 common에 있다."""

import json
import subprocess
import sys

from kortravelcommon.dagster import PROJECT_TAG
from kortravelweather_dagster import definitions
from kortravelweather_dagster.location_schedules import LOCATION_NAME

from kortravelweather.compute_log_retention import POLICY


def test_the_policy_owns_every_job_of_this_location():
    """소유 표시가 다른 실행의 로그는 지우지 않으므로, 하나라도 어긋나면 그 로그가 계속 쌓인다."""
    assert POLICY.location == LOCATION_NAME
    jobs = [
        job for job in definitions.defs.get_repository_def().get_all_jobs()
        if not job.name.startswith("__")
    ]
    assert jobs
    assert {job.name: job.run_tags.get(PROJECT_TAG) for job in jobs} == {
        job.name: POLICY.project for job in jobs
    }
    assert str(POLICY.state_root) == "/opt/dagster/state"


def test_the_runner_command_reports_json_and_refuses_without_the_volume():
    """Manager는 JSON 한 줄과 종료 코드를 본다. 전용 볼륨이 없으면 성공으로 보이지 않는다."""
    done = subprocess.run(
        [sys.executable, "-I", "-m", "kortravelweather.compute_log_retention", "--dry-run"],
        capture_output=True, text=True, timeout=60, check=False,
    )
    report = json.loads(done.stdout)
    assert done.returncode == 1
    assert (report["mode"], report["ok"], report["removed_files"]) == ("dry-run", False, 0)
    assert "dedicated state mount is absent" in done.stderr
