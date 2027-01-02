# SPDX-License-Identifier: GPL-3.0-or-later
"""Weather PR⑤ app boundaries on migrated PostgreSQL and a scoped Dagster fixture."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from kortravelweather_api import ops_graphql
from kortravelweather_api.app import create_app
from kortravelweather_api.location_sample import LocationSampler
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
                                "runId": local,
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
        len(events.json()["data"]["items"]) == 1
        and "fixture-secret" not in events.text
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


def test_action_keeps_verified_name_without_reporting_it_as_an_effect(ops_client, repository):
    client, calls, _, _, _, state = ops_client
    key = str(uuid4())
    client.headers.update({
        "x-kor-travel-weather-actor": "kim",
        "x-weather-admin-actor": "kim",
        "x-kor-travel-weather-roles": "operator",
    })
    state["unknown_launch"] = True

    def launch():
        return _action(
            client, "job.launch", "job", f"{LOCATION}:{_JOB}", key=key, reason="maintenance"
        )

    first = launch()
    assert first.status_code == 202 and first.json()["data"]["result"] == "unknown"
    with repository.engine.connect() as connection:
        row = connection.execute(
            text("SELECT actor, effect FROM ops_console.ops_action WHERE action_id = :key"),
            {"key": key},
        ).one()
    assert row == ("kim", {"actor_name": "kim"})
    assert first.json()["data"]["effect"] is None
    replay = launch()
    assert replay.headers["Idempotency-Replayed"] == "true"
    assert replay.json()["data"]["effect"] is None

    resolved = client.get(f"{PREFIX}/actions/{key}", headers=AUTH)
    assert resolved.json()["data"]["result"] == "accepted"
    assert resolved.json()["data"]["effect"]["run_id"]
    assert sum(op == "KtOpsWeatherLaunch" for op, _ in calls) == 1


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
        assert item["label"] == "초단기실황"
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


def test_call_target_mask_preserves_postgresql_boundaries(repository):
    from kortravelweather_api.ops_query import CALL_TARGET

    values = ["a", "A.0_-", "z" * 200, "z" * 201, "", None, "a/b", "a\n", "한글", "a b"]
    with repository.engine.begin() as conn:
        rows = conn.execute(
            text(f"""
                SELECT {CALL_TARGET}
                FROM unnest(CAST(:targets AS text[])) WITH ORDINALITY AS t(target, n)
                ORDER BY n
            """),
            {"targets": values},
        ).scalars().all()
    assert rows == values[:3] + ["[REDACTED]"] * (len(values) - 3)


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


def test_log_console_same_timestamp_source_cursor_and_literal_search(ops_client, repository):
    client, *_ = ops_client
    path = f"{PREFIX}/logs"
    rid = str(uuid4())
    with repository.engine.begin() as conn:
        args = {"rid": rid, "log": "l_" + uuid4().hex, "row": "r_" + uuid4().hex}
        args["message"] = "probe%_x" + rid
        conn.execute(text("""
            INSERT INTO ops_console.ops_log
              (log_id,at,level,logger,event,message,request_id,run_id)
            VALUES (:log,now(),'ERROR','weather.probe','probe.failed',:message,:rid,:rid)
        """), args)
        conn.execute(text("""
            INSERT INTO ops_console.ops_request_log
              (request_log_id,request_id,at,method,route,status,duration_ms)
            VALUES (:row,:rid,now(),'GET','/v1/weather/probe',504,123)
        """), args)
        conn.execute(text("""
            INSERT INTO ops_console.ops_log(log_id,at,level,logger,message,request_id)
            VALUES (:old,now()-interval '2 hours','ERROR','weather.probe','too old',:rid)
        """), {"old": "l_" + uuid4().hex, "rid": rid})

    params = {"source": "all", "minutes": 60, "page_size": 1, "q": rid}

    def fetch(**changes):
        response = client.get(path, headers=AUTH, params={**params, **changes})
        assert response.status_code == 200
        return response.json()

    first = fetch()
    anchor = first["data"]["first_cursor"]
    next_cursor = first["meta"]["page"]["next_cursor"]
    assert anchor and next_cursor and anchor != next_cursor
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_log(log_id,at,level,logger,message,request_id)
            VALUES (:id,now(),'DEBUG','weather.probe','newer',:rid)
        """), {"id": "l_" + uuid4().hex, "rid": rid})
    assert fetch()["data"]["items"][0]["message"] == "newer"
    assert client.get(path, headers=AUTH, params={
        **params, "cursor": next_cursor + "x",
    }).json()["code"] == "CURSOR_TAMPERED"
    assert "total" not in first["meta"]["page"]
    assert first["data"].get("counts") is None
    second = fetch(cursor=next_cursor)
    assert second["meta"]["page"].get("next_cursor") is None
    assert {page["data"]["items"][0]["source"] for page in (first, second)} == {
        "system", "request",
    }
    assert fetch(cursor=anchor)["data"]["items"] == first["data"]["items"]
    assert fetch(q="%_x" + rid)["data"]["items"][0]["log_id"] == args["log"]
    assert fetch(source="system", min_level="INFO")["data"]["items"][0]["level"] == "ERROR"
    assert fetch(min_level="CRITICAL")["data"]["items"] == []
    assert fetch(q="probe%x" + rid)["data"]["items"] == []
    assert fetch(q="prob_%_x" + rid)["data"]["items"] == []
    assert fetch(min_level="WARNING")["data"]["items"][0]["source"] == "system"
    assert fetch(source="request", min_level="ERROR")["data"]["items"] == []
    for change in (
        {"source": "system"}, {"minutes": 15}, {"min_level": "INFO"},
        {"q": rid[:-1]}, {"page_size": 2},
    ):
        response = client.get(
            path, headers=AUTH, params={**params, "cursor": next_cursor, **change},
        )
        assert response.status_code == 422
        assert response.json()["code"] == "CURSOR_TAMPERED"
    assert fetch(minutes=1440, page_size=9)["data"]["items"][-1]["message"] == "too old"
    assert client.get(path, params=params).status_code == 403
    legacy = client.get(path, headers=AUTH, params={"source": "run", "min_level": "INFO"})
    assert legacy.status_code == 422


def test_console_validates_filters_and_log_scope(ops_client, monkeypatch):
    from kortravelweather_api import ops_live

    client, *_ = ops_client
    path = f"{PREFIX}/logs"
    detail = f"{PREFIX}/timeline/{uuid4()}"
    for filters in (
        {"source": "all"},
        {"source": "other", "minutes": 60},
        {"source": "run", "minutes": 15, "run_id": str(uuid4())},
        {"minutes": 61}, {"minutes": -15}, {"minutes": 0},
        {"minutes": 60, "min_level": "TRACE"}, {"minutes": 60, "page_size": 201},
        {"minutes": 60, "q": "a" * 201}, {"minutes": 60, "q": "test\0"},
        {"minutes": 60, "cursor": "bogus"}, {"minutes": 60, "q": "bad\tquery"},
    ):
        assert client.get(path, params=filters, headers=AUTH).status_code == 422
    assert client.get(f"{PREFIX}/timeline/bad-id", headers=AUTH).status_code == 422
    assert client.get(detail).status_code == 403
    legacy = client.get(path, headers=AUTH, params={"source": "run"}).json()
    assert "first_cursor" not in legacy["data"]
    assert legacy["meta"]["ledger_id"] and "live_cursor" in legacy["meta"]
    for scopes in ({"ops:read", "ops:metrics"}, {"ops:logs"}):
        monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", frozenset(scopes))
        for url in (path, path + "?minutes=60&source=all", detail):
            assert client.get(url, headers=AUTH).status_code == 403


def test_console_searches_safe_fields_and_restricts_sources(ops_client, repository):
    client, *_ = ops_client
    rid, run, action = (str(uuid4()) for _ in range(3))
    with repository.engine.begin() as conn:
        conn.execute(
            text("""
            INSERT INTO ops_console.ops_log
              (log_id,at,level,logger,event,message,request_id,actor,detail)
            VALUES (:id,now(),'WARNING',:logger,:event,:message,:rid,'operator',
                    '{"status":"ok","error_class":{"body":"omit-me"},"params":"omit-me"}')
            """),
            {"id": "l_" + rid, "logger": "LOG." + rid, "event": "EVENT." + rid,
             "message": "한글 %_ +&?#/🙂 https://fixture.test/path?query=omit-me",
             "rid": rid},
        )
        conn.execute(
            text("""
            INSERT INTO ops_console.ops_action
              (actor,action_id,action,target_kind,target_id,tier,request_fingerprint,request_id,
               state,result,params,reason,effect)
            VALUES ('operator',:action,'rerun','run','omit-me',1,'omit-me',:rid,'done','accepted',
                    '{"id":"omit-me"}','omit-me','{"value":"omit-me"}')
            """),
            {"action": action, "rid": rid},
        )
        for topic in ("dagster.step", "log.tail"):
            conn.execute(
                text("""
                SELECT ops_console.emit_event(:topic,:key,'step.completed',
                  jsonb_build_object('run_id',CAST(:run AS text),'step_key','fetch',
                                     'request_id',CAST(:rid AS text),'raw','omit-me'))
                """),
                {"topic": topic, "key": run + ":fetch", "run": run, "rid": rid},
            )

    def search(q, source="all"):
        response = client.get(f"{PREFIX}/logs", headers=AUTH,
                              params={"source": source, "minutes": 15, "q": q})
        assert response.status_code == 200 and "omit-me" not in response.text
        assert response.headers["cache-control"] == "no-store"
        return response.json()["data"]["items"]

    rows = {item["source"]: item for item in search(rid)}
    assert set(rows) == {"run", "audit", "system"}
    assert rows["system"]["detail"] == {"status": "ok"}
    assert rows["audit"]["log_id"] == action and rows["audit"]["actor"] == "operator"
    assert rows["audit"]["detail"] == {"target_kind": "run", "result": "accepted"}
    assert rows["run"]["run_id"] == run and rows["run"]["detail"] == {"step_key": "fetch"}
    assert search(run.upper()) == [rows["run"]]
    for q in (" log." + rid + " ", "event." + rid):
        assert search(q, "system") == [rows["system"]]
    assert rows["system"] in search("한글 %_ +&?#/🙂")
    assert rows["system"] not in search("operator", "system")
    assert search("omit-me", "audit") == []
    assert search("omit-me", "system") == []
    assert search("' OR TRUE --") == []


def test_timeline_identity_partial_limits_and_request_samples(ops_client, repository):
    client, *_ = ops_client
    rid = str(uuid4())
    path = f"{PREFIX}/timeline/{rid}"

    def fetch():
        response = client.get(path, headers=AUTH)
        assert response.status_code == 200 and "omit-me" not in response.text
        result = response.json()
        assert result["meta"]["request_id"] != rid
        assert result["data"]["request_id"] == rid
        return result

    assert fetch()["data"] == {"request_id": rid, "items": []}

    def add_request():
        with repository.engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO ops_console.ops_request_log
                (request_log_id,request_id,at,method,route,status,duration_ms,client)
                VALUES (:id,:rid,now(),'GET','/forecast?part=omit-me',200,0,'omit-me')
                """), {"rid": rid, "id": "r_" + uuid4().hex})

    add_request()
    result = fetch()
    assert "http" not in result["data"]
    assert result["data"]["items"][0]["ref"] == rid
    assert result["data"]["items"][0]["summary"] == "GET /forecast 200"
    logs = client.get(f"{PREFIX}/logs", headers=AUTH,
                      params={"minutes": 60, "q": rid, "source": "request"})
    assert "omit-me" not in logs.text and logs.json()["data"]["items"][0]["level"] == "INFO"
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_log(log_id,at,level,logger,message,request_id)
            SELECT :rid || '-' || i, now() + i * interval '1 ms', 'INFO', 'worker',
                   'serviceKey=omit-me', :rid FROM generate_series(1,100) AS i
            """), {"rid": rid})
    full = fetch()
    assert len(full["data"]["items"]) == 101 and "http" not in full["data"]
    assert [s["status"] for s in full["meta"]["sources"]] == ["ok"]
    add_request()
    assert "http" not in fetch()["data"]
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_log(log_id,at,level,logger,message,request_id)
            VALUES (:rid,now()-interval '1 hour','INFO','worker','too old',:rid)
            """), {"rid": rid})
    partial = fetch()
    items = partial["data"]["items"]
    assert len(items) == 102 and "http" not in partial["data"]
    assert [x["at"] for x in items] == sorted(x["at"] for x in items)
    assert all(x["summary"] != "too old" for x in items)
    postgres, missing = partial["meta"]["sources"]
    assert postgres["status"] == "ok" and missing["name"] == "timeline.log"
    assert missing["status"] != "ok" and missing["reason"] == "TIMELINE_TRUNCATED"


def test_console_database_failure_is_not_empty_success(ops_client, monkeypatch):
    from kortravelcommon.ops.log_query import LogQueryEngine
    from sqlalchemy.exc import SQLAlchemyError

    async def fail(*args, **kwargs):
        raise SQLAlchemyError("internal-database-diagnostic")

    client, *_ = ops_client
    monkeypatch.setattr(LogQueryEngine, "read_logs", fail)
    monkeypatch.setattr(LogQueryEngine, "read_timeline", fail)
    for endpoint in ("logs?source=all&minutes=60", f"timeline/{uuid4()}"):
        response = client.get(f"{PREFIX}/{endpoint}", headers=AUTH)
        assert response.status_code == 503
        assert response.json()["code"] == "UNAVAILABLE"
        assert "internal-database-diagnostic" not in response.text


def test_console_anchor_and_late_request_refresh(ops_client, repository, monkeypatch):
    from datetime import timedelta

    from kortravelcommon.ops import log_query
    from kortravelweather_api import ops_query

    client, *_ = ops_client
    rid = str(uuid4())
    start = datetime(2030, 1, 1, 1, tzinfo=UTC)
    clock = start

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.astimezone(tz)

    monkeypatch.setattr(log_query, "datetime", Clock)
    monkeypatch.setattr(ops_query, "datetime", Clock)

    def insert(age):
        with repository.engine.begin() as conn:
            conn.execute(
                text("""
                INSERT INTO ops_console.ops_request_log
                  (request_log_id,request_id,at,method,route,status,duration_ms)
                VALUES (:id,:rid,:at,'GET','/weather',200,1)
                """),
                {"id": f"r_{rid}_{age}", "rid": rid, "at": start - timedelta(minutes=age)},
            )

    def fetch(**changes):
        params = {"source": "all", "minutes": 15, "page_size": 1, "q": rid}
        response = client.get(f"{PREFIX}/logs", headers=AUTH, params=params | changes)
        assert response.status_code == 200
        return response.json()

    insert(2)
    insert(12)
    first = fetch()
    clock += timedelta(minutes=10)
    second = fetch(cursor=first["meta"]["page"]["next_cursor"])
    back = fetch(cursor=first["data"]["first_cursor"])
    for page in (first, second, back):
        assert page["meta"]["generated_at"] == "2030-01-01T10:00:00.000+09:00"
        assert page["data"]["first_cursor"] == first["data"]["first_cursor"]
    assert second["data"]["items"][0]["log_id"] == f"r_{rid}_12"
    assert first["data"]["items"] == back["data"]["items"]
    # 비동기 저장된 요청은 삽입 순번이 없다. 커서 없이 다시 조회하면 최신 표본을 읽는다.
    insert(1)
    assert fetch(cursor=first["data"]["first_cursor"])["data"] == first["data"]
    assert fetch(cursor=second["data"]["first_cursor"])["data"] == first["data"]
    refreshed = fetch()
    assert refreshed["meta"]["generated_at"] == "2030-01-01T10:10:00.000+09:00"
    assert refreshed["data"]["items"][0]["log_id"] == f"r_{rid}_1"


def test_console_search_metadata_ignores_hidden_matches(ops_client, repository, monkeypatch):
    from base64 import urlsafe_b64decode

    from kortravelweather_api import ops_log_console

    client, *_ = ops_client
    needle = uuid4().hex
    # 같은 10행에서 숨겨진 URL 인자가 0·7·8·9건 일치하는 검색어를 각각 고른다.
    with repository.engine.begin() as conn:
        conn.execute(
            text("""
            INSERT INTO ops_console.ops_log(log_id,at,level,logger,message)
            SELECT :q || '-' || i, now() - i * interval '1 millisecond', 'CRITICAL', 'worker',
                   CASE WHEN i = 10 THEN :q || 'visible'
                        ELSE 'https://fixture.test/a?p=' || :q || 'nine'
                          || CASE WHEN i <= 8 THEN :q || 'eight' ELSE '' END
                          || CASE WHEN i <= 7 THEN :q || 'seven' ELSE '' END END
            FROM generate_series(1,10) AS i
            """),
            {"q": needle},
        )

    def fetch(suffix, **changes):
        params = {"minutes": 15, "source": "system", "min_level": "CRITICAL",
                  "q": needle + suffix, "page_size": 1}
        response = client.get(f"{PREFIX}/logs", headers=AUTH, params=params | changes)
        assert response.status_code == 200
        return response.json()

    for suffix in ("zero", "seven", "eight", "nine"):
        result = fetch(suffix)
        assert result["data"]["items"] == []
        assert result["meta"]["page"]["next_cursor"] is None
        assert [source["status"] for source in result["meta"]["sources"]] == ["ok"]

    monkeypatch.setattr(ops_log_console, "_SEARCH_LIMIT", 8)
    for suffix in ("zero", "seven", "eight", "nine", "visible"):
        page = fetch(suffix)
        assert page["data"]["items"] == []
        assert page["meta"]["sources"][-1]["reason"] == "LOG_SEARCH_LIMIT"
        cursor = page["meta"]["page"]["next_cursor"]
        assert cursor
        # 서명된 커서는 읽을 수 있다. 검색 후보의 ID나 검색어 원문은 담지 않는다.
        payload = urlsafe_b64decode(cursor.split(".")[0] + "===")
        assert needle.encode() not in payload and b"fixture.test" not in payload
        resumed = fetch(suffix, cursor=cursor)
        expected = [needle + "visible"] if suffix == "visible" else []
        assert [item["message"] for item in resumed["data"]["items"]] == expected


    # 첫 검사 영역 맨 끝과 바로 다음 두 행만 일치한다. 첫 쪽으로 돌아갈 때
    # 앞쪽의 불일치 행도 다시 검사해야 9번째 후보가 1쪽으로 밀려오지 않는다.
    with repository.engine.begin() as conn:
        conn.execute(text("""
            UPDATE ops_console.ops_log SET message = :visible
            WHERE log_id IN (:a, :b)
        """), {"visible": needle + "visible", "a": needle + "-8", "b": needle + "-9"})
    first = fetch("visible", page_size=3)
    assert len(first["data"]["items"]) == 1
    second = fetch("visible", page_size=3, cursor=first["meta"]["page"]["next_cursor"])
    assert len(second["data"]["items"]) == 2
    again = fetch("visible", page_size=3, cursor=second["data"]["first_cursor"])
    assert again["data"] == first["data"]


def test_console_run_cursor_excludes_late_ledger_commit(ops_client, repository, monkeypatch):
    from datetime import timedelta

    from kortravelcommon.ops import log_query

    client, *_ = ops_client
    run = str(uuid4())
    # 뒤늦게 커밋되는 행도 발생 시각은 첫 페이지 상한 안에 있게 한다.
    anchor = datetime.now(UTC) + timedelta(minutes=1)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return anchor.astimezone(tz)

    monkeypatch.setattr(log_query, "datetime", Clock)

    def emit(kind):
        with repository.engine.begin() as conn:
            conn.execute(
                text("SELECT ops_console.emit_event('dagster.run',:run,:kind,'{}'::jsonb)"),
                {"run": run, "kind": kind},
            )

    def fetch(**changes):
        params = {"source": "run", "minutes": 15, "q": run, "page_size": 1}
        response = client.get(f"{PREFIX}/logs", headers=AUTH, params=params | changes)
        assert response.status_code == 200
        return response.json()

    emit("run.queued")
    emit("run.started")
    first = fetch()
    assert first["data"]["items"][0]["message"] == "run.started"
    emit("run.completed")
    back = fetch(cursor=first["data"]["first_cursor"])
    assert back["data"] == first["data"]
    second = fetch(cursor=first["meta"]["page"]["next_cursor"])
    assert second["data"]["items"][0]["message"] == "run.queued"
    assert fetch()["data"]["items"][0]["message"] == "run.completed"


def test_calls_scopes_and_revocation(ops_client, monkeypatch):
    from kortravelweather_api import ops_live

    client, *_ = ops_client
    aggregates = ("/calls/outbound", "/dependencies")
    records = ("/calls/inbound", "/calls", "/calls/unknown")
    for path in (*aggregates, *records):
        response = client.get(PREFIX + path)
        assert response.status_code == 403
        assert response.headers["cache-control"] == "no-store"
    monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", frozenset({"ops:read"}))
    for path in aggregates:
        assert client.get(PREFIX + path, headers=AUTH).status_code == 200
    for path in records:
        assert client.get(PREFIX + path, headers=AUTH).status_code == 403
    for scopes in ({"ops:logs"}, set()):
        monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", frozenset(scopes))
        for path in (*aggregates, *records):
            assert client.get(PREFIX + path, headers=AUTH).status_code == 403

    session = {"session": uuid4().hex}
    check = "/v1/admin/session-revocations/check"
    revoke = "/v1/admin/session-revocations/revoke"
    for url in (check, revoke):
        assert client.post(url, json=session).status_code == 401
    assert client.post(check, json=session, headers=AUTH).json() == {"revoked": False}
    assert client.post(revoke, json=session, headers=AUTH).json() == {"revoked": True}
    assert client.post(check, json=session, headers=AUTH).json() == {"revoked": True}


def test_timeline_checks_the_full_secret_without_corrupting_request_ids(
    repository, weather_test_database_url,
):
    secret = "abcdef02-1234-4567-89ab-abcdef123456"
    settings = WeatherSettings(
        environment="development", database_url=weather_test_database_url,
        admin_token=AUTH["x-admin-token"], metrics_token="1234", service_read_token=secret,
    )
    with TestClient(create_app(settings, repository)) as client:
        for rid in ("abcdef02-1234-7567-89ab-abcdef123456", "01arz3ndektsv4ra0101234567"):
            response = client.get(f"{PREFIX}/timeline/{rid}", headers=AUTH)
            assert response.status_code == 200 and response.json()["data"]["request_id"] == rid
        denied = client.get(f"{PREFIX}/timeline/{secret}", headers=AUTH)
        assert denied.status_code == 422 and secret not in denied.text


def test_rest_masks_bracketed_aliases_in_stored_messages_and_nested_detail(
    repository, weather_test_database_url,
):
    settings = WeatherSettings(
        environment="development", database_url=weather_test_database_url,
        admin_token=AUTH["x-admin-token"], metrics_token="abc123", service_read_token="abc",
    )
    log_id = "l_" + uuid4().hex
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_log(log_id,at,level,logger,message,detail)
            VALUES (:id,now(),'INFO','fixture','[alias=abc123] alias=abc.',
                    '{"status":"{abc123}","nested":[{"request_id":"[abc] alias=abc]"}]}')
        """), {"id": log_id})
    with TestClient(create_app(settings, repository)) as client:
        for params in ({"q": "alias"}, {"minutes": 15, "q": "alias"}):
            response = client.get(f"{PREFIX}/logs", headers=AUTH, params=params)
            assert response.status_code == 200
            row = next(r for r in response.json()["data"]["items"] if r["log_id"] == log_id)
            assert row["message"] == "[alias=[REDACTED]] alias=[REDACTED]."
            assert row["detail"]["status"] == "{[REDACTED]}"
            if "minutes" not in params:
                assert row["detail"]["nested"] == [{"request_id": "[[REDACTED]] alias=[REDACTED]]"}]


def test_calls_samples_and_private_history(ops_client, repository):
    client, *_ = ops_client
    # 요청 ID에는 유선번호, 각 행 키에는 휴대전화 번호로 오인할 숫자가 있다.
    rid = "abcdef02-1234-4567-89ab-" + uuid4().hex[-12:]
    stem = uuid4().hex[:20]
    row1, row2 = ("r_" + stem + suffix + "01012345678" for suffix in ("a", "b"))
    call_id = "c_" + stem + "a01012345678"
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_request_log
              (request_log_id,request_id,at,method,route,status,duration_ms,actor,client)
            VALUES (:row1,:rid,now(),'GET','/forecast?x=hidden#hidden',200,1,'x','hidden'),
                   (:row2,:rid,now(),'GET','https://hidden.test/path',500,2,'kim','hidden')
            """), {"rid": rid, "row1": row1, "row2": row2})
        conn.execute(text("""
            INSERT INTO ops_console.ops_call_log
              (call_id,direction,request_id,target,method,url,status,
               duration_ms,started_at,ended_at)
            VALUES (:call,'outbound',:rid,'https://hidden.test/?x=hidden','GET',
                    'https://hidden:hidden@fixture.test/a?x=hidden#hidden',200,1,now(),now())
            """), {"rid": rid, "call": call_id})

    def get(path, **params):
        response = client.get(PREFIX + path, params=params, headers=AUTH)
        assert response.status_code == 200
        assert "hidden" not in response.text
        return response.json()

    first = get("/calls/inbound", page_size=1)
    assert first["meta"]["sources"][-1]["name"] == "calls.inbound"
    cursor = first["meta"]["page"]["next_cursor"]
    second = get("/calls/inbound", page_size=1, cursor=cursor)
    assert first["data"]["items"][0]["ref"] != second["data"]["items"][0]["ref"]
    # 다른 시험의 시계로 저장된 미래 표본이 이 요청보다 앞설 수 있다.
    rows = [
        row for row in get("/calls/inbound", page_size=200)["data"]["items"]
        if row["request_id"] == rid
    ]
    assert {row["route"] for row in rows} == {"/forecast", "<unmatched>"}
    assert {row["request_log_id"] for row in rows} == {row1, row2}
    assert all(row["ref"] == row["request_log_id"] for row in rows)
    assert all("client" not in row and "actor" not in row for row in rows)
    for path, size, value in (
        ("/calls/inbound", 2, cursor), ("/calls", 1, cursor), ("/calls/inbound", 1, cursor + "x"),
    ):
        bad = client.get(PREFIX + path, headers=AUTH, params={"page_size": size, "cursor": value})
        assert bad.status_code == 422 and bad.json()["code"] == "CURSOR_TAMPERED"
    for path in ("/calls/outbound", "/dependencies"):
        get(path)
    calls = get("/calls", page_size=200)["data"]["items"]
    assert any(row["call_id"] == call_id and row["request_id"] == rid for row in calls)
    call = get("/calls/" + call_id)["data"]
    assert call["url"] == "https://fixture.test/a" and call["call_id"] == call_id
    for params in ({}, {"minutes": 15, "q": rid}):
        logs = get("/logs", source="request", page_size=200, **params)["data"]["items"]
        assert {row["log_id"] for row in logs if row["request_id"] == rid} == {row1, row2}
        if params:  # 관리자는 누가 보낸 요청인지 본다.
            assert {row["log_id"]: row["actor"] for row in logs} == {row1: "x", row2: "kim"}
    timeline = get("/timeline/" + rid)["data"]
    assert timeline["request_id"] == rid
    assert sorted(row["ref"] for row in timeline["items"]) == sorted([rid, rid, call_id])
    assert get("/logs", source="request", q="hidden")["data"]["items"] == []
    assert get("/logs", source="request", minutes=15, q="hidden")["data"]["items"] == []


def test_calls_target_limit_and_time_window(ops_client, repository, monkeypatch):
    from kortravelweather_api import ops_observations

    client, *_ = ops_client
    target = "test-" + uuid4().hex
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_call_log
              (call_id,direction,target,method,url,status,error_class,
               duration_ms,started_at,ended_at)
            SELECT :target || n, direction, :target, 'GET', 'https://fixture.test/',
                   status, error_class, n, now()+age, now()+age
            FROM (VALUES (1,'outbound',200,NULL,interval '-1 minute'),
                         (2,'outbound',NULL,NULL,interval '-1 minute'),
                         (3,'outbound',200,'ReadError',interval '-1 minute'),
                         (4,'outbound',404,NULL,interval '-1 minute'),
                         (5,'inbound',500,NULL,interval '-1 minute'),
                         (6,'outbound',500,NULL,interval '1 day'),
                         (7,'outbound',500,NULL,interval '-2 days'))
            AS sample(n,direction,status,error_class,age)
            """), {"target": target})

    def get(path):
        response = client.get(PREFIX + path, headers=AUTH)
        assert response.status_code == 200
        return response.json()

    result = get("/calls/outbound")
    stats = next(row for row in result["data"]["items"] if row["target"] == target)
    assert stats["calls"] == 4 and stats["errors"] == 3 and "url" not in stats
    assert result["meta"]["sources"][-1]["status"] == "ok"
    with repository.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO ops_console.ops_call_log
              (call_id,direction,target,method,url,status,duration_ms,started_at,ended_at)
            VALUES (:id,'outbound',:id,'GET','https://fixture.test',200,1,now(),now())
            """), {"id": uuid4().hex})
    monkeypatch.setattr(ops_observations, "_TARGET_LIMIT", 1)
    for path, name in (("/calls/outbound", "calls.outbound"), ("/dependencies", "dependencies")):
        page = get(path)
        assert len(page["data"]["items"]) == 1
        source = page["meta"]["sources"][-1]
        assert source["name"] == name and source["reason"] == "CALL_TARGET_LIMIT"


@pytest.fixture
def scoped_client(monkeypatch):
    from fastapi import FastAPI
    from kortravelcommon.ops.dagster_bridge import DagsterUnavailable
    from kortravelweather_api import ops_live, ops_rest
    from kortravelweather_api.app import app as weather_app

    settings = WeatherSettings(
        environment="development", database_url="postgresql://localhost:1/isolated",
        admin_token=AUTH["x-admin-token"],
    )
    app = FastAPI()
    app.state.settings = settings
    app.add_exception_handler(
        DagsterUnavailable, weather_app.exception_handlers[DagsterUnavailable]
    )
    ops_live.install_ops_live(app, settings)
    ops = ops_rest.install_ops_rest(app, settings, LocationSampler(lambda _: {}, []))
    execute = AsyncMock()
    monkeypatch.setattr(ops.dagster, "execute", execute)
    monkeypatch.setattr(ops, "watermark", AsyncMock())
    with TestClient(app, headers=AUTH) as client:
        yield client, execute


@pytest.mark.parametrize("path", ["", "/events", "/stall"])
def test_weather_scope_denies_substituted_run_before_followup(scoped_client, path):
    client, execute = scoped_client
    execute.return_value = {
        "runOrError": {"__typename": "Run", "runId": "other", "repositoryOrigin": _ORIGIN}
    }
    result = client.get(f"{PREFIX}/dagster/runs/local{path}")
    assert result.status_code == 404
    execute.assert_awaited_once_with("KtOpsWeatherRun", {"runId": "local"})


async def test_weather_scope_keeps_raw_page_cursor_and_rejects_foreign_replay(monkeypatch):
    owned = {"__typename": "Run", "runId": "owned", "repositoryOrigin": _ORIGIN}
    foreign = {
        **owned, "runId": "other", "tags": [ops_graphql.REPOSITORY_TAG],
        "repositoryOrigin": {**_ORIGIN, "repositoryName": "other"},
    }
    execute = AsyncMock(return_value={
        "runsOrError": {"__typename": "Runs", "results": [owned, foreign]}
    })
    async with httpx.AsyncClient() as client:
        service = ops_graphql.OpsDagster(client, None)
        monkeypatch.setattr(service, "execute", execute)
        assert await service.runs(filters={}, limit=2) == ([owned], "other")
        execute.return_value = {"runsOrError": ["invalid"], "runOrError": ["invalid"]}
        with pytest.raises(ops_graphql.DagsterUnavailable):
            await service.runs(filters={}, limit=2)
        with pytest.raises(ops_graphql.DagsterUnavailable):
            await service.run("other")
        for node in (foreign, owned, {**owned, "runId": 4}):
            execute.return_value = {"runOrError": node}
            assert await service.run("other", config=True) is None
            execute.assert_awaited_with("KtOpsWeatherReplayConfig", {"runId": "other"})


def _event_page(events, **fields):
    return {"logsForRun": {"__typename": "EventConnection", "events": events, **fields}}


def _owned():
    return {"runOrError": {"__typename": "Run", "runId": "local", "repositoryOrigin": _ORIGIN}}


@pytest.mark.parametrize(
    "page",
    [
        _event_page([]),
        _event_page([], hasMore="false", cursor="private"),
        _event_page([], hasMore=True),
        _event_page([], hasMore=True, cursor="  "),
        _event_page([], hasMore=True, cursor=2),
        _event_page(None, hasMore=False),
        _event_page([None], hasMore=False),
        _event_page([{"level": "ERROR"}], hasMore=False),
        _event_page([{"runId": "local", "level": "ERROR", "timestamp": "private"}], hasMore=False),
        _event_page([{"runId": "local", "level": ["ERROR"]}], hasMore=False),
        {"logsForRun": ["private"]},
    ],
)
def test_event_page_rejects_malformed_upstream(scoped_client, page):
    client, execute = scoped_client
    execute.side_effect = [_owned(), page]
    response = client.get(f"{PREFIX}/dagster/runs/local/events")
    assert response.status_code == 503
    assert response.json()["code"] == "DAGSTER_UNAVAILABLE"
    assert "private" not in response.text


@pytest.mark.parametrize("ending", ["last", "loop", "foreign", "mixed"])
def test_event_page_scoped_progress_after_empty_filter(scoped_client, ending):
    client, execute = scoped_client
    path = f"{PREFIX}/dagster/runs/local/events"
    params = {"errors_only": "true", "step_key": "fetch"}
    first = _event_page(
        [{"runId": "local", "level": "INFO", "stepKey": "fetch"}], hasMore=True, cursor="p+1"
    )
    row = {"level": "ERROR", "stepKey": "fetch", "timestamp": "1000", "runId": "local"}
    last = _event_page([
        {**row, "message": "one"}, {**row, "message": "two"},
        {**row, "level": "UNKNOWN"}, {**row, "stepKey": "other"},
    ], hasMore=ending == "loop", cursor="p+1")
    if ending == "mixed":
        last["logsForRun"]["events"].append({**row, "runId": "foreign", "message": "private"})
    second = _owned()
    if ending == "foreign":
        second["runOrError"]["repositoryOrigin"] = {**_ORIGIN, "repositoryName": "other"}
    execute.side_effect = [_owned(), first, second, last]
    page = client.get(path, params=params).json()
    assert not page["data"]["items"]
    params["cursor"] = page["meta"]["page"]["next_cursor"]
    assert params["cursor"] and params["cursor"] != "p+1"
    for url, query in (
        (path.replace("local", "other"), params), (path, params | {"step_key": "x"}),
    ):
        assert client.get(url, params=query).status_code == 422
    assert execute.await_count == 2
    result = client.get(path, params=params)
    if ending == "foreign":
        assert result.status_code == 404
        assert execute.await_count == 3
        return
    assert execute.await_args.args[1]["cursor"] == "p+1"
    if ending in ("loop", "mixed"):
        assert result.status_code == 503
        assert "private" not in result.text
        return
    body = result.json()
    assert body["meta"]["page"]["next_cursor"] is None
    assert [line["message"] for line in body["data"]["items"]] == ["one", "two"]
    assert body["data"]["step_counts"] == body["data"]["error_counts"] == {"fetch": 2}


def test_event_page_checks_signed_cursor_length_before_returning_it(scoped_client):
    client, execute = scoped_client
    path = f"{PREFIX}/dagster/runs/local/events"
    # Weather v1의 events 서명에서 ASCII 1436자는 정확히 2048자가 된다.
    raw = "x" * 1436
    execute.side_effect = [
        _owned(), _event_page([], hasMore=True, cursor=raw),
        _owned(), _event_page([], hasMore=True, cursor=raw + "y"),
    ]
    page = client.get(path)
    assert page.status_code == 200
    cursor = page.json()["meta"]["page"]["next_cursor"]
    assert len(cursor) == 2048
    response = client.get(path, params={"cursor": cursor})
    assert execute.await_args.args[1]["cursor"] == raw
    assert response.status_code == 503
    assert response.json()["code"] == "DAGSTER_UNAVAILABLE"
    assert raw not in response.text and "next_cursor" not in response.text


def test_datasets_count_delayed_locations(ops_client, repository, tmp_path, monkeypatch):
    from datetime import timedelta

    from kortravelweather_api import location_sample
    from sqlalchemy import text, update
    from sqlalchemy.exc import OperationalError
    from test_frozen_service_exports import _collect

    from kortravelweather import export_location_times
    from kortravelweather.export_artifacts import ExportArtifactError
    from kortravelweather.export_heads import ExportHeads
    from kortravelweather.export_inventory import export_inventory_table
    from kortravelweather.export_location_times import UNLOCATED_DATASETS
    from kortravelweather.sync_catalog import SCHEDULED_DATASETS

    client = ops_client[0]

    def locations():
        response = client.get(f"{PREFIX}/datasets?refresh=true", headers=AUTH)
        assert response.status_code == 200, response.text
        items = response.json()["data"]["items"]
        for item in items:
            for index, group in enumerate((item["locations"] or {}).get("groups", ())):
                assert all(row["name"] and row["collected_at"] for row in group["locations"])
                item["locations"]["groups"][index] = (
                    group["state"], group["count"], [r["location_id"] for r in group["locations"]],
                )
        return {item["dataset_key"]: item["locations"] for item in items}

    _collect(repository, tmp_path)
    table = export_inventory_table(ExportHeads(repository).metadata)
    with repository.engine.begin() as connection:
        connection.execute(update(table).values(source_collected_at=datetime.now(UTC)))
    def counts(total, delayed=0, lost=0):
        return {
            "status": "ok", "total": total, "delayed": delayed, "lost": lost, "unsupplied": 0,
            "received": total - delayed - lost, "shrunk": False,
            "groups": [
                (state, 1, ["a"]) for state, n in (("lost", lost), ("delayed", delayed)) if n
            ],
        }

    before = locations()
    total = before["kma_ultra_short_nowcast"]["total"]
    assert total > 1 and before["kma_ultra_short_nowcast"] == counts(total)
    assert before["kma_short_forecast"] == counts(0)
    # 지점별로 세지 않는 자료는 모름이 아니라 해당 없음이다.
    unlocated = {key for key, value in before.items() if value is None}
    assert unlocated == UNLOCATED_DATASETS & before.keys() != set()
    assert {entry.dataset for entry in SCHEDULED_DATASETS} >= UNLOCATED_DATASETS
    with repository.engine.begin() as connection:
        connection.execute(update(table).where(table.c.location_id == "a").values(
            source_collected_at=datetime.now(UTC) - timedelta(hours=9),
        ))
    assert locations()["kma_ultra_short_nowcast"] == counts(total, delayed=1)
    # 하루 넘게 끊긴 지점은 전체 수에서 사라지지 않는다.
    with repository.engine.begin() as connection:
        connection.execute(update(table).where(table.c.location_id == "a").values(
            source_collected_at=datetime.now(UTC) - timedelta(hours=30),
        ))
    assert locations()["kma_ultra_short_nowcast"] == counts(total, lost=1)

    def over_limit(*args, **kwargs):
        raise ExportArtifactError("sample")

    def slow(connection, *args, before_statement, **kwargs):
        before_statement()
        connection.execute(text("SELECT pg_sleep(3)"))

    for failure, error in ((slow, OperationalError), (over_limit, ExportArtifactError)):
        monkeypatch.setattr(export_location_times, "read_location_counts", failure)
        with pytest.raises(error):
            repository.location_counts([("python-kma-api", "kma_ultra_short_nowcast")])
    # 세지 못해도 나머지 화면은 그대로 보인다. 마지막 수가 오래되면 0곳이 아니라 모름이다.
    assert locations()["kma_ultra_short_nowcast"] == counts(total, lost=1)
    monkeypatch.setattr(location_sample, "STALE_SECONDS", -1)
    unknown = dict.fromkeys(before["kma_short_forecast"]) | {"status": "unknown", "groups": []}
    assert locations() == {key: None if key in unlocated else unknown for key in before}
