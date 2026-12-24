# SPDX-License-Identifier: GPL-3.0-or-later
"""Named operations for the Weather console on the shared Dagster instance."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import httpx
from kortravelcommon.dagster_diagnostics import TICK_STATUSES
from kortravelcommon.http import bounded_request
from kortravelcommon.ops.dagster_bridge import DagsterUnavailable

from .ops_dagster import LOCATION, REPOSITORY, _weather_run

SELECTOR = {"repositoryLocationName": LOCATION, "repositoryName": REPOSITORY}
REPOSITORY_TAG = {"key": ".dagster/repository", "value": f"{REPOSITORY}@{LOCATION}"}
RUN_FIELDS = """
runId jobName status startTime endTime updateTime parentRunId
repositoryOrigin { repositoryLocationName repositoryName }
tags { key value }
"""
RUN_FRAGMENT = "fragment KtWeatherRunFields on Run {" + RUN_FIELDS + "}"
# 조회 조건이다. SUSPENDED를 모르는 옛 host는 조회 전체를 거절하므로 넣지 않는다.
ACTIVE = ("NOT_STARTED", "QUEUED", "STARTING", "STARTED", "CANCELING")
TERMINAL = ("SUCCESS", "FAILURE", "CANCELED")
# 네 상태를 모두 지정해야 Dagster가 전체 이력 순위 계산 대신 대상별 최신 한 건을 읽는다.
OPERATIONS = {
    "KtOpsWeatherCatalog": """
query KtOpsWeatherCatalog($selector: RepositorySelector!, $location: String!) {
  workspaceLocationEntryOrError(name: $location) {
    __typename ... on WorkspaceLocationEntry { name loadStatus }
  }
  repositoryOrError(repositorySelector: $selector) {
    __typename
    ... on Repository {
      name
      location { name }
      pipelines { name isJob hasLaunchExecutionPermission }
      assetNodes { id }
      schedules {
        name pipelineName cronSchedule executionTimezone defaultStatus
        scheduleState {
          id status hasStartPermission hasStopPermission
          ticks(limit: 1, statuses: [TICK_STATUSES]) {
            status timestamp runIds
          }
        }
        futureTicks(limit: 1) { results { timestamp } }
      }
      sensors {
        name defaultStatus targets { pipelineName }
        sensorState {
          id status hasStartPermission hasStopPermission
          ticks(limit: 1, statuses: [TICK_STATUSES]) {
            status timestamp runIds
          }
          nextTick { timestamp }
        }
      }
    }
  }
}
""".replace("TICK_STATUSES", ", ".join(TICK_STATUSES)),
    "KtOpsWeatherRuns": """
query KtOpsWeatherRuns($filter: RunsFilter!, $cursor: String, $limit: Int!) {
  runsOrError(filter: $filter, cursor: $cursor, limit: $limit) {
    __typename ... on Runs { results { ...KtWeatherRunFields } }
  }
}
"""
    + RUN_FRAGMENT,
    "KtOpsWeatherRun": """
query KtOpsWeatherRun($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run {
      ...KtWeatherRunFields
      canTerminate hasTerminatePermission hasReExecutePermission
      mode solidSelection stepKeysToExecute assetSelectionCount assetCheckSelectionCount
      stepStats { stepKey status startTime endTime attempts { startTime } }
    }
  }
}
"""
    + RUN_FRAGMENT,
    "KtOpsWeatherRunLogs": """
query KtOpsWeatherRunLogs($runId: ID!, $cursor: String, $limit: Int!) {
  logsForRun(runId: $runId, afterCursor: $cursor, limit: $limit) {
    __typename
    ... on EventConnection {
      cursor hasMore
      events { ... on MessageEvent { runId timestamp level eventType stepKey message } }
    }
  }
}
""",
    "KtOpsWeatherReplayConfig": """
query KtOpsWeatherReplayConfig($runId: ID!) {
  runOrError(runId: $runId) {
    __typename ... on Run { ...KtWeatherRunFields runConfig }
  }
}
"""
    + RUN_FRAGMENT,
    "KtOpsWeatherFullPlan": """
query KtOpsWeatherFullPlan($selector: PipelineSelector!, $config: RunConfigData) {
  executionPlanOrError(pipeline: $selector, mode: "default", runConfigData: $config) {
    __typename ... on ExecutionPlan { steps { key } }
  }
}
""",
    "KtOpsWeatherLaunch": """
mutation KtOpsWeatherLaunch($requestId: String!, $params: ExecutionParams!) {
  result: launchIdempotentRun(requestId: $requestId, executionParams: $params) {
    __typename ... on IdempotentLaunchRunSuccess { replayed run { runId status } }
  }
}
""",
    "KtOpsWeatherTerminate": """
mutation KtOpsWeatherTerminate($id: String!, $policy: TerminateRunPolicy!) {
  result: terminateRun(runId: $id, terminatePolicy: $policy) {
    __typename ... on TerminateRunSuccess { run { runId } }
  }
}
""",
    "KtOpsWeatherStartSchedule": """
mutation KtOpsWeatherStartSchedule($selector: ScheduleSelector!) {
  result: startSchedule(scheduleSelector: $selector) { __typename }
}
""",
    "KtOpsWeatherStopSchedule": """
mutation KtOpsWeatherStopSchedule($id: String!) {
  result: stopRunningSchedule(id: $id) { __typename }
}
""",
    "KtOpsWeatherStartSensor": """
mutation KtOpsWeatherStartSensor($selector: SensorSelector!) {
  result: startSensor(sensorSelector: $selector) { __typename }
}
""",
    "KtOpsWeatherStopSensor": """
mutation KtOpsWeatherStopSensor($id: String!) {
  result: stopSensor(id: $id) { __typename }
}
""",
}


class OpsDagster:
    def __init__(self, client: httpx.AsyncClient, origin: str | None) -> None:
        self.client = client
        self.url = origin + "/graphql" if origin else None

    async def execute(self, operation: str, variables: Mapping[str, Any]) -> dict[str, Any]:
        return await self.send(OPERATIONS[operation], variables, operation=operation)

    async def send(
        self,
        query: str,
        variables: Mapping[str, Any],
        *,
        operation: str | None = None,
        seconds: float = 8,
    ) -> dict[str, Any]:
        """``data``만 돌려준다. 일부라도 실패한 응답은 쓰지 않는다."""
        payload = await self.request(query, variables, operation=operation, seconds=seconds)
        data = payload.get("data") if not payload.get("errors") else None
        if not isinstance(data, dict):
            raise DagsterUnavailable("DAGSTER_UNAVAILABLE")
        return data

    async def request(
        self,
        query: str,
        variables: Mapping[str, Any],
        *,
        operation: str | None = None,
        seconds: float = 8,
    ) -> dict[str, Any]:
        """응답 본문 전체를 돌려준다(common ``dagster_ops.GraphQL``). 부분 실패는 받는 쪽이 가른다.

        ``operation``이 없으면 동작이 하나인 문서다.
        """
        if self.url is None:
            raise DagsterUnavailable("DAGSTER_NOT_CONFIGURED")
        try:
            response = await bounded_request(
                self.client,
                "POST",
                self.url,
                json={
                    **({"operationName": operation} if operation else {}),
                    "query": query,
                    "variables": variables,
                },
                max_response_bytes=4 * 1024 * 1024,
                total_timeout_seconds=seconds,
                # client의 기본 읽기 제한(5초)이 더 짧으면 그쪽이 먼저 끊는다.
                timeout=httpx.Timeout(seconds, connect=min(seconds, 5)),
            )
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise DagsterUnavailable("DAGSTER_UNAVAILABLE") from exc
        if not isinstance(payload, dict):
            raise DagsterUnavailable("DAGSTER_UNAVAILABLE")
        return payload

    async def catalog(self) -> tuple[dict[str, Any], dict[str, Any] | None]:
        data = await self.execute(
            "KtOpsWeatherCatalog", {"selector": SELECTOR, "location": LOCATION}
        )
        entry = data.get("workspaceLocationEntryOrError") or {}
        repo = data.get("repositoryOrError") or {}
        if repo.get("__typename") != "Repository":
            return entry, None
        if repo.get("name") != REPOSITORY or (repo.get("location") or {}).get("name") != LOCATION:
            raise DagsterUnavailable("DAGSTER_REPOSITORY_MISMATCH")
        return entry, repo

    async def runs(
        self, *, filters: Mapping[str, Any], limit: int, after: str | None = None
    ) -> tuple[list[dict[str, Any]], str | None]:
        data = await self.execute(
            "KtOpsWeatherRuns",
            {
                "filter": {**filters, "tags": [REPOSITORY_TAG, *filters.get("tags", [])]},
                "cursor": after,
                "limit": limit,
            },
        )
        result = data.get("runsOrError") or {}
        rows = result.get("results") if isinstance(result, dict) else None
        if not isinstance(rows, list) or result.get("__typename") != "Runs":
            raise DagsterUnavailable("DAGSTER_RUNS_UNAVAILABLE")
        # 범위 밖 행도 원본 페이지의 진행 기준에 포함한다.
        cursor = None
        if rows and len(rows) == limit:
            last = rows[-1]
            cursor = last.get("runId") if isinstance(last, dict) else None
            if not isinstance(cursor, str) or not cursor.strip():
                raise DagsterUnavailable("DAGSTER_RUNS_UNAVAILABLE")
        return [row for row in rows if _weather_run(row)], cursor

    async def run(self, run_id: str, *, config: bool = False) -> dict[str, Any] | None:
        operation = "KtOpsWeatherReplayConfig" if config else "KtOpsWeatherRun"
        data = await self.execute(operation, {"runId": run_id})
        row = data.get("runOrError") or {}
        kind = row.get("__typename") if isinstance(row, dict) else None
        if kind == "RunNotFoundError":
            return None
        if kind != "Run":
            raise DagsterUnavailable("DAGSTER_RUN_UNAVAILABLE")
        return row if _weather_run(row, expected_run_id=run_id) else None
