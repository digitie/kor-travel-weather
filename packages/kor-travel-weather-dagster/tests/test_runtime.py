"""weather 배선: 모든 job이 run 하나 = 프로세스 하나이고 재시도 대기를 executor에 맡기지 않는다.

executor 선택·op 안 재시도 대기의 일반 계약(종료 요청 재현 포함)은 kortravelcommon
(``dagster_runtime``·``dagster_retry``) 시험이 소유한다.
"""

from __future__ import annotations

import ast
from pathlib import Path

import kortravelweather_dagster
from kortravelcommon.dagster_runtime import SINGLE_PROCESS_EXECUTOR, executor_for
from kortravelweather_dagster.definitions import defs


def test_every_weather_job_runs_in_one_process() -> None:
    """이름 붙은 job·asset graph Materialize(__ASSET_JOB)·common address_refresh_job 모두."""
    jobs = defs.get_repository_def().get_all_jobs()
    names = {job.name for job in jobs}
    assert {"__ASSET_JOB", "address_refresh_job", "kma_regional_alert_events_job"} <= names
    multi = sorted(job.name for job in jobs if job.executor_def.name != "in_process")
    assert multi == []


def test_no_weather_op_waits_in_a_retry_policy() -> None:
    """RetryPolicy 대기는 in-process에서 종료 요청을 막는다. 생기면 executor_for가 바꿔야 한다."""
    ops = [
        op_def
        for job in defs.get_repository_def().get_all_jobs()
        for op_def in job.graph.iterate_op_defs()
    ]
    assert ops
    assert executor_for(*ops) is SINGLE_PROCESS_EXECUTOR


def test_no_weather_job_sets_a_waiting_default_retry_policy() -> None:
    for job in defs.get_repository_def().get_all_jobs():
        policy = getattr(job, "op_retry_policy", None)
        assert executor_for(op_retry_policy=policy) is SINGLE_PROCESS_EXECUTOR, job.name


def _retry_waits_in_source() -> list[str]:
    """``RetryRequested(seconds_to_wait=<0 아님>)``·``RetryPolicy(delay=...)``를 쓰는 곳."""
    roots = [
        Path(kortravelweather_dagster.__file__).resolve().parent,
        Path(kortravelweather_dagster.__file__).resolve().parents[4] / "src" / "kortravelweather",
    ]
    found = []
    for root in roots:
        for path in sorted(root.rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
                for keyword in node.keywords:
                    waits = (
                        name == "RetryRequested" and keyword.arg == "seconds_to_wait"
                        and not (isinstance(keyword.value, ast.Constant)
                                 and keyword.value.value in (0, 0.0, None))
                    ) or (name == "RetryPolicy" and keyword.arg == "delay")
                    if waits:
                        found.append(f"{path.name}:{node.lineno}")
    return found


def test_no_weather_code_asks_the_executor_to_wait_before_a_retry() -> None:
    """executor의 재시도 대기는 in-process에서 종료 요청을 막는다. 대기는 op 안에서 한다."""
    assert _retry_waits_in_source() == []
