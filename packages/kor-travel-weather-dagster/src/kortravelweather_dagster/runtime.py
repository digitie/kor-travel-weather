"""Dagster run 하나가 띄우는 Python 프로세스를 하나로 두는 프로젝트 무관 도구.

kor-travel-transport ``backend/app/dagster/runtime.py``(PR #366)와 같은 이름·의미를 쓴다 — 둘 다
kortravelcommon(``kortravelcommon.dagster_runtime``) 이관 후보다. Dagster와 표준 라이브러리만 쓰고
weather 설정·태그 이름을 모른다.

공용 instance는 ``DefaultRunLauncher``라 run마다 code server가 run worker 프로세스를 새로
띄워 code location 전체를 다시 import한다(2026-12-11 odroid, import CPU 약 15~26초).
``multiprocess_executor``는 여기에 **step마다** 자식 프로세스를 하나 더 띄워 같은 import를
반복한다.

- ``SINGLE_PROCESS_EXECUTOR``: step을 run worker 안에서 차례로 실행한다. run 하나 = 프로세스
  하나. run 종료 요청은 op 본문 안에서 ``DagsterExecutionInterruptedError``로 받는다. 단 op
  ``RetryPolicy``의 대기(``delay``)와 ``RetryRequested(seconds_to_wait=...)``의 대기는 op 밖 실행
  loop의 ``time.sleep``이라 종료 요청을 그 대기가 끝날 때까지 보지 않는다(transport 적대 리뷰
  재현: 종료까지 40초 vs 8초). weather는 일시 오류 재시도의 대기를 op 안에서 한다
  (``transient_retry``).
- ``RETRY_WAIT_EXECUTOR``: op ``RetryPolicy`` 대기가 있는 job용. step마다 자식 프로세스를
  띄우지만 재시도 대기 중에도 종료 요청을 바로 처리한다.
- ``executor_for(*ops)``: 위 둘 중 하나를 고른다(재시도 대기가 있는 op가 하나라도 있으면
  ``RETRY_WAIT_EXECUTOR``).
- ``single_process_job``: ``@job``과 같되 executor를 ``SINGLE_PROCESS_EXECUTOR``로 고정한다.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from dagster import (
    ExecutorDefinition,
    JobDefinition,
    OpDefinition,
    in_process_executor,
    job,
    multiprocess_executor,
)

SINGLE_PROCESS_EXECUTOR = in_process_executor
RETRY_WAIT_EXECUTOR = multiprocess_executor.configured(
    {"max_concurrent": 1}, name="retry_wait_multiprocess"
)


def _waits_before_retry(node: OpDefinition) -> bool:
    policy = node.retry_policy
    return policy is not None and policy.max_retries > 0 and bool(policy.delay)


def executor_for(*ops: OpDefinition) -> ExecutorDefinition:
    """op들에 맞는 executor. 재시도 대기가 있는 op가 하나라도 있으면 ``RETRY_WAIT_EXECUTOR``."""
    if any(_waits_before_retry(node) for node in ops):
        return RETRY_WAIT_EXECUTOR
    return SINGLE_PROCESS_EXECUTOR


def single_process_job(**job_kwargs: Any) -> Callable[[Callable[..., Any]], JobDefinition]:
    """``@job``과 같되 executor를 ``SINGLE_PROCESS_EXECUTOR``로 고정한다.

    재시도 대기(``RetryPolicy.delay``)가 있는 op는 넣지 않는다(``executor_for``).
    """
    if "executor_def" in job_kwargs:
        raise TypeError("single_process_job은 executor를 고정한다(executor_def를 넘기지 않는다).")
    return job(executor_def=SINGLE_PROCESS_EXECUTOR, **job_kwargs)


__all__ = [
    "RETRY_WAIT_EXECUTOR",
    "SINGLE_PROCESS_EXECUTOR",
    "executor_for",
    "single_process_job",
]
