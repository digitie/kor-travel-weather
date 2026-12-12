"""공용 Dagster에서 Weather 저장소의 명명 읽기만 실행한다."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx
from kortravelcommon.http import bounded_request
from kortravelcommon.ops.dagster_bridge import OPERATIONS as COMMON_OPERATIONS
from kortravelcommon.ops.dagster_bridge import DagsterUnavailable

LOCATION = "kortravelweather_dagster.definitions"
REPOSITORY = "__repository__"
_REPOSITORY_TAG = {"key": ".dagster/repository", "value": f"{REPOSITORY}@{LOCATION}"}

# Common이 요구하는 cursor/event 필드와 종료 수집에 필요한 필드를 한 요청에서 읽는다.
# 예외 메시지는 전송하지 않고 class/stack으로만 서명을 만든다.
OPERATIONS = {
    "KtOpsRunsUpdatedSince": COMMON_OPERATIONS["KtOpsRunsUpdatedSince"],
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
        ... on MessageEvent { timestamp stepKey eventType }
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


def _weather_run(run: dict[str, Any]) -> bool:
    origin = run.get("repositoryOrigin") or {}
    return (
        origin.get("repositoryLocationName") == LOCATION
        and origin.get("repositoryName") == REPOSITORY
    )


@dataclass
class RunDetail:
    run: dict[str, Any]
    step_failure: dict[str, Any] | None = None
    run_failure: dict[str, Any] | None = None


class WeatherDagsterGraphQL:
    def __init__(self, client: httpx.AsyncClient, url: str) -> None:
        self.client = client
        self.url = url
        self._details: OrderedDict[str, RunDetail] = OrderedDict()

    def detail(self, run_id: str) -> RunDetail | None:
        # Common fetches events outside the fenced transaction before calling its callback.
        return self._details.get(run_id)

    async def execute(self, operation: str, variables: Mapping[str, Any]) -> dict[str, Any]:
        document = OPERATIONS.get(operation)
        if document is None:
            raise ValueError("등록되지 않은 Dagster operation")
        args = dict(variables)
        run_id = args.get("runId")
        if operation == "KtOpsRunsUpdatedSince":
            args["filter"] = {**args["filter"], "tags": [_REPOSITORY_TAG]}
        else:
            if not isinstance(run_id, str) or not run_id:
                raise ValueError("Dagster runId가 필요합니다.")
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
        result = data.get("runsOrError") or {}
        if result.get("__typename") != "Runs":
            raise DagsterUnavailable("RUNS_UNAVAILABLE")
        runs = [run for run in result.get("results") or [] if _weather_run(run)]
        if operation == "KtOpsRunsUpdatedSince":
            # Keep the unfiltered page shape for Common's pagination, but mask other origins.
            result["results"] = [
                run if _weather_run(run) else {"runId": run["runId"]}
                for run in result.get("results") or []
            ]
            return data
        assert isinstance(run_id, str)
        if len(runs) != 1 or runs[0].get("runId") != run_id:
            # Discard unowned logs before Common can emit them. A deleted open run should
            # not prevent unrelated runs from progressing in the same polling cycle.
            self._details[run_id] = RunDetail({})
            return {
                "logsForRun": {
                    "__typename": "EventConnection",
                    "events": [],
                    "hasMore": False,
                    "cursor": args.get("afterCursor"),
                }
            }
        events = data.get("logsForRun") or {}
        if events.get("__typename") != "EventConnection":
            raise DagsterUnavailable("EVENTS_UNAVAILABLE")
        detail = self._details.get(run_id) or RunDetail(runs[0])
        detail.run = runs[0]
        for event in events.get("events") or []:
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
