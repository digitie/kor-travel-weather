# SPDX-License-Identifier: GPL-3.0-or-later
"""공용 Dagster에서 Weather 저장소의 명명 읽기만 실행한다."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx
from kortravelcommon.dagster_run_scope import matches_run
from kortravelcommon.http import bounded_request
from kortravelcommon.ops.dagster_bridge import OPERATIONS as COMMON_OPERATIONS
from kortravelcommon.ops.dagster_bridge import BridgeRun, DagsterUnavailable, DeferBridgeRun

LOCATION = "kortravelweather_dagster.definitions"
REPOSITORY = "__repository__"
_REPOSITORY_TAG = {"key": ".dagster/repository", "value": f"{REPOSITORY}@{LOCATION}"}

# Common이 요구하는 cursor/event 필드와 종료 수집에 필요한 필드를 한 요청에서 읽는다.
# 예외 메시지는 전송하지 않고 class/stack으로만 서명을 만든다.
OPERATIONS = {
    "KtOpsRunsUpdatedSince": COMMON_OPERATIONS["KtOpsRunsUpdatedSince"],
    "KtOpsBridgeRunScope": COMMON_OPERATIONS["KtOpsBridgeRunScope"],
    "KtOpsRunEvents": """
query KtOpsRunEvents($runId: ID!, $filter: RunsFilter!, $afterCursor: String, $limit: Int) {
  runsOrError(filter: $filter, limit: 1) {
    __typename
    ... on Runs {
      results {
        runId jobName status startTime endTime parentRunId tags { key value }
        repositoryOrigin { repositoryLocationName repositoryName }
      }
    }
  }
  logsForRun(runId: $runId, afterCursor: $afterCursor, limit: $limit) {
    __typename
    ... on EventConnection {
      cursor hasMore
      events {
        __typename
        ... on MessageEvent { runId timestamp stepKey eventType }
        ... on ExecutionStepFailureEvent { error { ...KtWeatherError } }
        ... on RunFailureEvent { error { ...KtWeatherError } }
      }
    }
  }
}
fragment KtWeatherError on PythonError {
  className stack
  cause { className stack cause { className stack cause { className stack } } }
}
""",
}


def _weather_run(run: object, *, expected_run_id: str | None = None) -> bool:
    return matches_run(
        run, location=LOCATION, repository=REPOSITORY, expected_run_id=expected_run_id
    )


@dataclass
class RunDetail:
    run: dict[str, Any]
    cursor: str | None
    step_failure: dict[str, Any] | None = None
    run_failure: dict[str, Any] | None = None


class WeatherDagsterGraphQL:
    def __init__(self, client: httpx.AsyncClient, url: str) -> None:
        self.client = client
        self.url = url
        self._details: OrderedDict[str, RunDetail] = OrderedDict()

    async def prepare_finished(
        self, run: BridgeRun, cursor: str | None,
    ) -> Mapping[str, Any] | None:
        # 최종 로그와 함께 읽은 상세만 넘긴다. 종료 기록 중에는 조회나 캐시 재탐색을 하지 않는다.
        detail = self._details.get(run.run_id)
        if (
            detail is None
            or detail.cursor != cursor
            or run.location != LOCATION
            or not _weather_run(detail.run, expected_run_id=run.run_id)
            or detail.run.get("jobName") != run.job_name
            or detail.run.get("status") != run.status
        ):
            self._details.pop(run.run_id, None)
            return None
        return {"detail": detail}

    async def execute(self, operation: str, variables: Mapping[str, Any]) -> dict[str, Any]:
        document = OPERATIONS.get(operation)
        if document is None:
            raise ValueError("등록되지 않은 Dagster operation")
        args = dict(variables)
        run_id = args.get("runId")
        if operation == "KtOpsRunsUpdatedSince":
            args["filter"] = {**args["filter"], "tags": [_REPOSITORY_TAG]}
        else:
            if not isinstance(run_id, str) or not run_id.strip():
                raise ValueError("Dagster runId가 필요합니다.")
            if operation == "KtOpsRunEvents":
                args["filter"] = {"runIds": [run_id], "tags": [_REPOSITORY_TAG]}
        try:
            response = await bounded_request(
                self.client,
                "POST",
                self.url,
                json={"query": document, "operationName": operation, "variables": args},
                max_response_bytes=4 * 1024 * 1024,
                total_timeout_seconds=10,
            )
            if response.status_code != 200:
                raise DagsterUnavailable(f"HTTP_{response.status_code}")
            payload = response.json()
        except (httpx.HTTPError, TimeoutError, ValueError) as error:
            raise DagsterUnavailable(type(error).__name__) from None
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict) or payload.get("errors"):
            raise DagsterUnavailable("GRAPHQL_ERROR")
        if operation == "KtOpsBridgeRunScope":
            # 미완료 원장의 재확인은 로그 없이 수행한다. 작업명은 Common이 대조한다.
            assert isinstance(run_id, str)
            node = data.get("pipelineRunOrError")
            if (
                not isinstance(node, dict)
                or node.get("__typename") != "Run"
                or not _weather_run(node, expected_run_id=run_id)
            ):
                self._details.pop(run_id, None)
                return {"pipelineRunOrError": None}
            return data
        result = data.get("runsOrError") or {}
        runs = result.get("results") if isinstance(result, dict) else None
        if not isinstance(runs, list) or result.get("__typename") != "Runs":
            raise DagsterUnavailable("RUNS_UNAVAILABLE")
        if operation == "KtOpsRunsUpdatedSince":
            # 원본 페이지의 길이와 커서는 유지하고 타 저장소의 정보는 넘기지 않는다.
            masked = []
            for run in runs:
                key = run.get("runId") if isinstance(run, dict) else None
                if not isinstance(key, str) or not key.strip():
                    raise DagsterUnavailable("INVALID_RUN_ID")
                masked.append(run if _weather_run(run) else {"runId": key})
            return {**data, "runsOrError": {**result, "results": masked}}
        assert isinstance(run_id, str)
        if len(runs) != 1 or not _weather_run(runs[0], expected_run_id=run_id):
            self._details.pop(run_id, None)
            raise DeferBridgeRun
        events = data.get("logsForRun")
        rows = events.get("events") if isinstance(events, dict) else None
        if isinstance(events, dict) and events.get("__typename") == "RunNotFoundError":
            self._details.pop(run_id, None)
            raise DeferBridgeRun
        if not isinstance(rows, list) or events.get("__typename") != "EventConnection":
            raise DagsterUnavailable("EVENTS_UNAVAILABLE")
        # 한 행이라도 출처가 다르면 앞선 쪽까지 보류한다. 일부만 걸러 커서를 넘기지 않는다.
        if any(not isinstance(row, dict) or row.get("runId") != run_id for row in rows):
            self._details.pop(run_id, None)
            raise DeferBridgeRun
        previous = self._details.get(run_id)
        if previous and previous.run.get("jobName") != runs[0].get("jobName"):
            self._details.pop(run_id, None)
            raise DeferBridgeRun
        detail = RunDetail(
            run=runs[0],
            cursor=events.get("cursor") or args.get("afterCursor"),
            step_failure=previous.step_failure if previous else None,
            run_failure=previous.run_failure if previous else None,
        )
        for event in rows:
            match event.get("__typename"):
                case "ExecutionStepFailureEvent":
                    detail.step_failure = event
                case "RunFailureEvent":
                    detail.run_failure = event
        self._details[run_id] = detail
        self._details.move_to_end(run_id)
        # Keep recent open runs across overlapping reads. A finished run is committed
        # in the same poll that fetched its last page.
        while len(self._details) > 4096:
            self._details.popitem(last=False)
        return data
