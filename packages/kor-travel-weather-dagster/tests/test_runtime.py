"""run 하나 = 프로세스 하나(runtime)와 재시도 대기 중 종료 요청."""

from __future__ import annotations

import ast
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import kortravelweather_dagster
import pytest
from dagster import RetryPolicy, op
from kortravelweather_dagster.definitions import defs
from kortravelweather_dagster.runtime import (
    RETRY_WAIT_EXECUTOR,
    SINGLE_PROCESS_EXECUTOR,
    executor_for,
    single_process_job,
)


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


def test_executor_for_and_single_process_job() -> None:
    @op
    def plain() -> None:
        return None

    @op(retry_policy=RetryPolicy(max_retries=2, delay=30))
    def waits() -> None:
        return None

    @op(retry_policy=RetryPolicy(max_retries=2))
    def immediate() -> None:
        return None

    assert executor_for(plain, immediate) is SINGLE_PROCESS_EXECUTOR
    assert executor_for(plain, waits) is RETRY_WAIT_EXECUTOR

    @single_process_job(name="probe_single_process_job")
    def probe() -> None:
        plain()

    assert probe.executor_def is SINGLE_PROCESS_EXECUTOR
    with pytest.raises(TypeError):
        single_process_job(name="x", executor_def=RETRY_WAIT_EXECUTOR)
    # job 수준 기본 재시도(op_retry_policy)의 대기도 막는다.
    waiting = RetryPolicy(max_retries=2, delay=30)
    assert executor_for(plain, op_retry_policy=waiting) is RETRY_WAIT_EXECUTOR
    assert executor_for(plain, op_retry_policy=RetryPolicy(max_retries=2)) is (
        SINGLE_PROCESS_EXECUTOR
    )
    with pytest.raises(TypeError):
        single_process_job(name="y", op_retry_policy=waiting)


PROBE = """
import socket, sys, time
from dagster import RetryRequested, asset, materialize
from dagster._utils.interrupts import capture_interrupts
from kortravelweather_dagster import transient_retry

WAIT = 8.0
mode = sys.argv[1]
transient_retry.backoff_seconds = lambda attempt, **kwargs: WAIT


def ready(seconds):
    print("READY", flush=True)
    time.sleep(seconds)


transient_retry._sleep = ready

if mode == "executor_wait":
    # 예전 방식: 대기를 executor에 맡긴다(op 밖 time.sleep).
    @asset(name="probe")
    def probe(context):
        if context.retry_number == 0:
            print("READY", flush=True)
            raise RetryRequested(max_retries=1, seconds_to_wait=WAIT)
        return 1
else:
    @asset(name="probe")
    @transient_retry.retries_transient_network
    def probe(context):
        raise socket.gaierror("dns")

# run worker처럼 SIGINT를 잡아 두었다가 Dagster가 허용한 지점에서 올린다.
with capture_interrupts():
    try:
        materialize([probe], raise_on_error=False)
    except BaseException as exc:
        print("INTERRUPTED", type(exc).__name__, flush=True)
"""


def _seconds_to_stop(tmp_path: Path, mode: str) -> float:
    script = tmp_path / "probe.py"
    script.write_text(PROBE)
    source = str(Path(kortravelweather_dagster.__file__).resolve().parents[1])
    environment = {**os.environ,
                   "PYTHONPATH": os.pathsep.join([source, os.environ.get("PYTHONPATH", "")])}
    process = subprocess.Popen(
        [sys.executable, str(script), mode], env=environment,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
    )
    try:
        assert process.stdout is not None
        for line in process.stdout:
            if line.strip() == "READY":
                break
        time.sleep(0.5)
        started = time.monotonic()
        process.send_signal(signal.SIGINT)
        process.wait(timeout=60)
        return time.monotonic() - started
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX 신호")
def test_a_termination_request_ends_the_transient_retry_wait_at_once(tmp_path: Path) -> None:
    """종료 요청(SIGINT)은 op 안의 재시도 대기를 바로 끝낸다. executor 대기는 끝까지 기다렸다."""
    assert _seconds_to_stop(tmp_path, "op_wait") < 3.0
    assert _seconds_to_stop(tmp_path, "executor_wait") > 5.0
