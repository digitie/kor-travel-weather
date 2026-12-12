"""Weather PR⑤ app boundaries on migrated PostgreSQL and a scoped Dagster fixture."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from kortravelweather_api import ops_graphql
from kortravelweather_api.app import create_app
from kortravelweather_api.ops_dagster import LOCATION, REPOSITORY
from sqlalchemy import text

from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

AUTH = {"x-admin-token": "local-weather-ops-admin"}
PREFIX = "/v1/ops"
_JOB = "weather_collection_job"
_ORIGIN = {"repositoryLocationName": LOCATION, "repositoryName": REPOSITORY}


@pytest.fixture
def ops_client(monkeypatch, repository):
    local, foreign = str(uuid4()), str(uuid4())
    anchor = datetime.now(UTC).timestamp()
    operations = []
    native = {
        local: {
            "__typename": "Run",
            "runId": local,
            "jobName": _JOB,
            "status": "FAILURE",
            "repositoryOrigin": _ORIGIN,
            "startTime": anchor - 90,
            "endTime": anchor,
            "hasReExecutePermission": True,
            "hasTerminatePermission": True,
            "canTerminate": False,
            "stepStats": [],
            "mode": "default",
            "tags": [],
            "solidSelection": None,
            "stepKeysToExecute": None,
            "assetSelectionCount": 0,
            "assetCheckSelectionCount": 0,
            "runConfig": {},
        },
        foreign: {
            "__typename": "Run",
            "runId": foreign,
            "jobName": _JOB,
            "status": "STARTED",
            "repositoryOrigin": {**_ORIGIN, "repositoryName": "other_repo"},
            "tags": [],
        },
    }
    state = {"unavailable": False, "schedule_status": "RUNNING", "unknown_launch": False}
    launched = {}
    repository_node = {
        "__typename": "Repository",
        "name": REPOSITORY,
        "location": {"name": LOCATION},
        "pipelines": [{"name": _JOB, "isJob": True, "hasLaunchExecutionPermission": True}],
        "sensors": [],
        "assetNodes": [{"id": "weather"}],
        "schedules": [
            {
                "name": "collect_weather",
                "pipelineName": _JOB,
                "defaultStatus": "RUNNING",
                "scheduleState": {
                    "id": "weather-only-id",
                    "status": "RUNNING",
                    "hasStopPermission": True,
                    "hasStartPermission": True,
                },
            }
        ],
    }

    async def graphql(_client, method, url, *, json, **options):
        assert method == "POST" and url == "http://127.0.0.1:9/graphql"
        operation, args = json["operationName"], json["variables"]
        assert json["query"] == ops_graphql.OPERATIONS[operation]
        assert options["max_response_bytes"] == 4 * 1024 * 1024
        operations.append((operation, args))
        request = httpx.Request(method, url)
        if state["unavailable"]:
            return httpx.Response(503, request=request)
        match operation:
            case "KtOpsWeatherCatalog":
                assert args["selector"] == ops_graphql.SELECTOR
                repository_node["schedules"][0]["scheduleState"]["status"] = state[
                    "schedule_status"
                ]
                data = {
                    "workspaceLocationEntryOrError": {"name": LOCATION, "loadStatus": "LOADED"},
                    "repositoryOrError": repository_node,
                }
            case "KtOpsWeatherRuns":
                filters = args["filter"]
                assert filters["tags"][0] == ops_graphql.REPOSITORY_TAG
                matches = list(native.values())
                for tag in filters["tags"][1:]:
                    matches = [run for run in matches if tag in run["tags"]]
                if filters.get("statuses"):
                    matches = [run for run in matches if run["status"] in filters["statuses"]]
                data = {"runsOrError": {"__typename": "Runs", "results": matches[: args["limit"]]}}
            case "KtOpsWeatherRun" | "KtOpsWeatherReplayConfig":
                data = {"runOrError": native.get(args["runId"], {"__typename": "RunNotFoundError"})}
            case "KtOpsWeatherRunLogs":
                assert args["runId"] == local
                data = {
                    "logsForRun": {
                        "__typename": "EventConnection",
                        "hasMore": False,
                        "events": [
                            {
                                "timestamp": str(anchor * 1000),
                                "level": "ERROR",
                                "stepKey": "fetch",
                                "message": "serviceKey=fixture-secret",
                                "eventType": "STEP_FAILURE",
                            }
                        ],
                    }
                }
            case "KtOpsWeatherStopSchedule":
                assert args == {"id": "weather-only-id"}
                data = {"result": {"__typename": "UnauthorizedError"}}
            case "KtOpsWeatherLaunch":
                if gate := state.get("launch_gate"):
                    started, release = gate
                    started.set()
                    assert await asyncio.to_thread(release.wait, 5)
                selector = args["params"]["selector"]
                assert selector == {**ops_graphql.SELECTOR, "pipelineName": _JOB}
                previous = args["requestId"] in launched
                child = launched.setdefault(args["requestId"], str(uuid4()))
                native.setdefault(
                    child,
                    {
                        **native[local],
                        "runId": child,
                        "status": "QUEUED",
                        "tags": args["params"]["executionMetadata"]["tags"],
                    },
                )
                if state["unknown_launch"]:
                    state["unknown_launch"] = False
                    return httpx.Response(502, request=request)
                data = {
                    "result": {
                        "__typename": "IdempotentLaunchRunSuccess",
                        "replayed": previous,
                        "run": {"runId": child},
                    }
                }
            case _:
                raise AssertionError(operation)
        return httpx.Response(200, json={"data": data}, request=request)

    monkeypatch.setattr(ops_graphql, "bounded_request", graphql)
    settings = WeatherSettings(
        environment="development",
        database_url=repository.engine.url.render_as_string(hide_password=False),
        admin_token=AUTH["x-admin-token"],
        ops_dagster_origin="http://127.0.0.1:9",
        enabled_providers=["python-kma-api"],
    )
    with TestClient(create_app(settings, repository)) as client:
        yield client, operations, native, local, foreign, state


def _action(client, action, kind, target, *, key=None, **body):
    action_key = key or str(uuid4())
    return client.post(
        f"{PREFIX}/actions",
        headers={**AUTH, "Idempotency-Key": action_key},
        json={"action": action, "target": {"kind": kind, "id": target}, **body},
    )


def test_catalog_protected_and_dagster_data_is_weather_scoped(ops_client, repository):
    client, calls, _, local, foreign, state = ops_client
    assert client.get(f"{PREFIX}/dagster/catalog").status_code == 403
    catalog = client.get(f"{PREFIX}/dagster/catalog", headers=AUTH)
    assert catalog.status_code == 200, catalog.text
    assert catalog.json()["meta"]["ledger_id"]
    assert catalog.json()["data"]["locations"][0]["jobs"][0]["job_key"] == f"{LOCATION}:{_JOB}"
    page = client.get(f"{PREFIX}/dagster/runs", headers=AUTH)
    assert [row["run_id"] for row in page.json()["data"]["items"]] == [local]
    assert client.get(f"{PREFIX}/dagster/runs/{foreign}/events", headers=AUTH).status_code == 404
    assert not any(op == "KtOpsWeatherRunLogs" for op, _ in calls)
    repository.orchestrator_run_id = local
    record = repository.start_sync_run(provider="python-kma-api", dataset_key="kma_short_forecast")
    repository.finish_sync_run(record.run_id, status="partial", values_loaded=4)
    detail = client.get(f"{PREFIX}/dagster/runs/{local}", headers=AUTH)
    assert detail.json()["data"]["weather_sync_runs"][0]["run_id"] == record.run_id
    events = client.get(f"{PREFIX}/dagster/runs/{local}/events", headers=AUTH)
    assert (
        "fixture-secret" not in events.text
        and events.json()["data"]["items"][0]["level"] == "ERROR"
    )
    state["unavailable"] = True
    catalog = client.get(f"{PREFIX}/dagster/catalog", headers=AUTH).json()
    assert catalog["meta"]["sources"][-1]["status"] == "unavailable"
    assert catalog["data"]["locations"][0]["load_status"] == "UNAVAILABLE"


def test_dagster_actions_never_treat_mutation_denial_as_accepted(ops_client):
    client, _, _, _, foreign, _ = ops_client
    response = _action(client, "run.cancel", "run", foreign, reason="maintenance window")
    assert response.status_code == 409 and response.json()["code"] == "RUN_NOT_FOUND"
    response = _action(client, "schedule.stop", "schedule", "collect_weather")
    assert response.status_code == 409 and response.json()["code"] == "DAGSTER_INSTIGATION_DENIED"
    response = _action(client, "job.launch", "job", _JOB)
    assert response.status_code == 422 and response.json()["result"] == "rejected"


def test_lost_launch_status_finalizes_without_duplicate_and_replay_preserves_status(
    ops_client, repository,
):
    client, calls, _, _, _, state = ops_client
    key = str(uuid4())
    state["unknown_launch"] = True
    body = {"reason": "scheduled maintenance"}
    first = _action(client, "job.launch", "job", f"{LOCATION}:{_JOB}", key=key, **body)
    assert first.status_code == 202 and first.json()["data"]["result"] == "unknown", first.text
    read = client.get(f"{PREFIX}/actions/{key}", headers=AUTH)
    assert read.json()["data"]["result"] == "accepted"
    with repository.engine.connect() as connection:
        audit = connection.execute(
            text("SELECT result, attempt, resolved_by, resolved_request_id "
                 "FROM ops_console.ops_action WHERE action_id = CAST(:key AS uuid)"),
            {"key": key},
        ).one()
    assert audit == ("accepted", 1, "requery", read.headers["X-Request-ID"])
    resolved = client.post(f"{PREFIX}/actions/{key}/recover", headers=AUTH)
    assert resolved.status_code == 202 and resolved.json()["data"]["result"] == "accepted"
    assert sum(op == "KtOpsWeatherLaunch" for op, _ in calls) == 1
    replay = _action(client, "job.launch", "job", f"{LOCATION}:{_JOB}", key=key, **body)
    assert replay.headers["Idempotency-Replayed"] == "true" and replay.status_code == 202
    clash = _action(
        client, "job.launch", "job", f"{LOCATION}:{_JOB}", key=key, reason="changed maintenance"
    )
    assert clash.status_code == 409 and clash.json()["code"] == "IDEMPOTENCY_KEY_MISMATCH"


def test_reexecution_keeps_one_replacement_across_distinct_action_ids(ops_client):
    client, calls, _, local, _, _ = ops_client
    first = _action(client, "run.reexecute", "run", local)
    second = _action(client, "run.reexecute", "run", local)
    assert first.status_code == 202 and first.json()["data"]["result"] == "accepted", first.text
    assert second.status_code == 200 and second.json()["data"]["result"] == "unchanged"
    assert first.json()["data"]["effect"] == second.json()["data"]["effect"]
    assert sum(op == "KtOpsWeatherLaunch" for op, _ in calls) == 1


def test_failure_ack_audit_and_signed_failure_pagination(ops_client, repository):
    client, _, _, local, _, _ = ops_client
    ids = [f"v1:{uuid4().hex}" for _ in range(2)]
    with repository.engine.begin() as conn:
        for signature in ids:
            conn.execute(
                text("""
                INSERT INTO ops_console.ops_failure_signature
                    (signature,components,job_keys,first_seen_at,last_seen_at,
                     count_total,last_run_id,state)
                VALUES (:id,'{}',:jobs,now(),now(),1,:run,'open')
            """),
                {"id": signature, "jobs": [f"{LOCATION}:{_JOB}"], "run": local},
            )
    first = client.get(f"{PREFIX}/failures", headers=AUTH, params={"page_size": 1, "state": "open"})
    assert first.status_code == 200, first.text
    cursor = first.json()["meta"]["page"]["next_cursor"]
    assert cursor
    wrong = client.get(
        f"{PREFIX}/failures", headers=AUTH, params={"cursor": cursor, "state": "acked"}
    )
    assert wrong.status_code == 422 and wrong.json()["code"] == "CURSOR_TAMPERED"
    second = client.get(
        f"{PREFIX}/failures",
        headers=AUTH,
        params={"cursor": cursor, "page_size": 1, "state": "open"},
    )
    assert second.status_code == 200, second.text
    assert (
        first.json()["data"]["items"][0]["signature"]
        != second.json()["data"]["items"][0]["signature"]
    )
    ack = _action(
        client, "failure.ack", "signature", ids[0], params={"memo": "serviceKey=fixture-secret"}
    )
    assert ack.status_code == 200 and ack.json()["data"]["result"] == "accepted", ack.text
    details = client.get(f"{PREFIX}/failures/{ids[0]}", headers=AUTH).json()["data"]
    assert details["signature"]["ack"]["memo"] == "serviceKey=[REDACTED]"
    with repository.engine.connect() as conn:
        kinds = conn.execute(
            text("""
            SELECT kind FROM ops_console.ops_event WHERE key=:id OR key=:action
        """),
            {"id": ids[0], "action": "weather-admin:" + ack.json()["data"]["action_id"]},
        )
        assert set(kinds.scalars()) == {"failure.ack", "action.accepted"}


def test_partial_values_and_terminal_sync_event(ops_client, repository):
    client, _, _, local, _, _ = ops_client
    database_url = repository.engine.url.render_as_string(hide_password=False)
    event_repo = WeatherRepository(database_url, ops_sync_events=True)
    event_repo.orchestrator_run_id = local
    try:
        run = event_repo.start_sync_run(
            provider="python-kma-api",
            dataset_key="kma_ultra_short_nowcast",
        )
        event_repo.finish_sync_run(run.run_id, status="partial", values_loaded=7)
        event_repo.finish_sync_run(run.run_id, status="success")
        response = client.get(f"{PREFIX}/datasets", headers=AUTH)
        assert response.status_code == 200, response.text
        item = next(
            item
            for item in response.json()["data"]["items"]
            if item["dataset_key"] == "kma_ultra_short_nowcast"
        )
        assert item["state"] == "unknown" and item["flags"]["partial"]
        assert item["actual"]["last_update_at"] and item["actual"]["last_success_at"] is None
        with repository.engine.connect() as conn:
            event = conn.execute(
                text("""
                SELECT key,data FROM ops_console.ops_event
                WHERE topic='x.weather.sync' AND key=:id
            """),
                {"id": run.run_id},
            ).one()
            assert event.data["status"] == "partial" and event.data["run_id"] == local
    finally:
        event_repo.engine.dispose()


def test_call_log_and_timeline_read_redacted_records(ops_client, repository):
    client, _, _, _, _, _ = ops_client
    request_id, call_id = str(uuid4()), "local-" + uuid4().hex
    with repository.engine.begin() as conn:
        conn.execute(
            text("""
            INSERT INTO ops_console.ops_call_log
              (call_id,direction,request_id,target,method,url,status,duration_ms,started_at,ended_at)
            VALUES (:id,'outbound',:rid,'fixture','GET','https://fixture.test/a?x=private',
                    503,10,now(),now())
        """),
            {"id": call_id, "rid": request_id},
        )
    call = client.get(f"{PREFIX}/calls/{call_id}", headers=AUTH)
    assert call.json()["data"]["url"] == "https://fixture.test/a"
    result = client.get(f"{PREFIX}/timeline/{request_id}", headers=AUTH)
    assert result.json()["data"]["items"][0]["ref"] == call_id
    assert client.get(f"{PREFIX}/calls/outbound", headers=AUTH).status_code == 200
    assert client.get(f"{PREFIX}/calls/inbound", headers=AUTH).status_code == 200
    assert (
        client.get(f"{PREFIX}/logs", headers=AUTH, params={"min_level": "ERROR"}).status_code == 200
    )


def test_outbound_call_list_filters_and_paginates(ops_client, repository):
    client, *_ = ops_client
    with repository.engine.begin() as conn:
        conn.execute(
            text("""
            INSERT INTO ops_console.ops_call_log
                (call_id,direction,target,method,url,duration_ms,started_at,ended_at)
            VALUES
                ('out-1','outbound','fixture-a','GET','https://example.test/path?authkey=hidden',4,
                 now()-interval '2 seconds',now()),
                ('out-2','outbound','fixture-a','GET','https://example.test/path',4,
                 now()-interval '1 second',now()),
                ('out-3','outbound','fixture-b','GET','https://example.test/path',4,now(),now())
        """)
        )
    params = {"target": "fixture-a", "page_size": 1}
    first = client.get(f"{PREFIX}/calls", params=params, headers=AUTH)
    assert first.status_code == 200 and first.json()["data"]["items"][0]["call_id"] == "out-2"
    second = client.get(
        f"{PREFIX}/calls",
        params=params | {"cursor": first.json()["meta"]["page"]["next_cursor"]},
        headers=AUTH,
    )
    assert second.status_code == 200 and second.json()["data"]["items"][0]["call_id"] == "out-1"
    assert "hidden" not in second.text


def test_named_operation_documents_match_native_dagster_schema():
    from graphql import parse, validate
    from kortravelcommon.dagster_webserver import create_schema

    schema = create_schema().graphql_schema
    for operation, document in ops_graphql.OPERATIONS.items():
        assert validate(schema, parse(document)) == [], operation


def test_same_action_in_flight_does_not_submit_again(ops_client):
    client, calls, _, _, _, state = ops_client
    key = str(uuid4())
    started, release = Event(), Event()
    state["launch_gate"] = (started, release)
    with ThreadPoolExecutor() as pool:
        first = pool.submit(
            _action, client, "job.launch", "job", _JOB, key=key, reason="controlled check"
        )
        try:
            assert started.wait(5)
            retry = _action(client, "job.launch", "job", _JOB, key=key, reason="controlled check")
            assert retry.status_code == 409 and retry.json()["code"] == "IDEMPOTENCY_IN_PROGRESS"
        finally:
            release.set()
        assert first.result(timeout=10).status_code == 202
    assert sum(op == "KtOpsWeatherLaunch" for op, _ in calls) == 1
