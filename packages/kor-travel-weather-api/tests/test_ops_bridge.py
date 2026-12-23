# SPDX-License-Identifier: GPL-3.0-or-later
"""명명 GraphQL, PostgreSQL fencing과 offline 경보 전달을 검증한다."""

from __future__ import annotations

import asyncio
import json
import time
from uuid import uuid4

import httpx
import pytest
from dagster_graphql.schema import create_schema
from graphql import parse, validate
from kortravelcommon.ops.dagster_bridge import BridgeRun, DagsterBridge, DeferBridgeRun
from kortravelweather_api import ops_bridge
from kortravelweather_api.ops_bridge import TelegramDelivery
from kortravelweather_api.ops_dagster import LOCATION, OPERATIONS, REPOSITORY, WeatherDagsterGraphQL
from kortravelweather_api.ops_failures import RunRecorder
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

from kortravelweather.ops_telemetry import LEDGER, telemetry_engine
from kortravelweather.settings import WeatherSettings


def test_named_operations_match_installed_dagster() -> None:
    schema = create_schema().graphql_schema
    for name, query in OPERATIONS.items():
        document = parse(query)
        assert document.definitions[0].name.value == name
        assert validate(schema, document) == []
    # 실패 진단과 단계 이벤트는 같은 쿼리를 사용하므로 모든 MessageEvent의 출처가 필요하다.
    assert "... on MessageEvent { runId " in " ".join(OPERATIONS["KtOpsRunEvents"].split())


@pytest.mark.asyncio
async def test_bridge_leader_records_only_weather_and_retries_telegram(
    weather_test_database_url: str,
) -> None:
    suffix = uuid4().hex
    now = time.time()
    request_id, action_id = str(uuid4()), str(uuid4())
    failure_id, success_id, foreign_id = (f"{kind}-{suffix}" for kind in ("fail", "ok", "foreign"))
    origin = {"repositoryLocationName": LOCATION, "repositoryName": REPOSITORY}
    failure = {
        "runId": failure_id,
        "jobName": f"fixture_{suffix}",
        "status": "FAILURE",
        "updateTime": now - 1,
        "startTime": now - 11,
        "endTime": now - 1,
        "repositoryOrigin": origin,
        "tags": [
            {"key": "dagster/schedule_name", "value": "fixture_schedule"},
            {"key": "kortravel/request_id", "value": request_id},
            {"key": "kortravel/action_id", "value": action_id},
        ],
    }
    success = {
        **failure,
        "runId": success_id,
        "status": "SUCCESS",
        "updateTime": now,
        "endTime": now,
    }
    foreign = {
        **failure,
        "runId": foreign_id,
        "repositoryOrigin": {**origin, "repositoryName": "another-repository"},
    }
    offered = [foreign, failure]
    success_events = []
    errors = [
        {
            "__typename": "ExecutionStepFailureEvent",
            "runId": failure_id,
            "eventType": "STEP_FAILURE",
            "stepKey": "collect[3]",
            "timestamp": str(int((now - 1) * 1000)),
            "error": {"className": "ValueError", "stack": [], "message": "must-never-be-persisted"},
        }
    ]
    sent: list[dict[str, str]] = []

    def dagster(request: httpx.Request) -> httpx.Response:
        data = json.loads(request.content)
        operation = data["operationName"]
        assert data["query"] == OPERATIONS[operation]
        variables = data["variables"]
        if operation == "KtOpsBridgeRunScope":
            node = failure if variables["runId"] == failure_id else success
            return httpx.Response(200, json={"data": {
                "pipelineRunOrError": {**node, "__typename": "Run"},
            }})
        assert variables["filter"]["tags"] == [
            {"key": ".dagster/repository", "value": f"{REPOSITORY}@{LOCATION}"}
        ]
        if operation == "KtOpsRunsUpdatedSince":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "runsOrError": {"__typename": "Runs", "results": offered},
                    }
                },
            )
        run_id = variables["runId"]
        assert variables["filter"]["runIds"] == [run_id]
        assert run_id != foreign_id
        return httpx.Response(
            200,
            json={
                "data": {
                    "runsOrError": {
                        "__typename": "Runs",
                        "results": [failure if run_id == failure_id else success],
                    },
                    "logsForRun": {
                        "__typename": "EventConnection",
                        "cursor": "offline-cursor",
                        "hasMore": False,
                        "events": errors if run_id == failure_id else success_events,
                    },
                }
            },
        )

    def telegram(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.telegram.org"
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"ok": len(sent) > 1})

    engine = telemetry_engine(weather_test_database_url)
    leader_engine = create_async_engine(engine.url, poolclass=NullPool)
    state = text("""
        UPDATE ops_console.ops_bridge_state SET runs_updated_after = NULL, leader = NULL
        WHERE id = 1
    """)
    clear = text("""
        TRUNCATE ops_console.ops_bridge_run, ops_console.ops_run_summary,
            ops_console.ops_failure_signature, ops_console.ops_failure_occurrence,
            ops_console.ops_alert_delivery
    """)
    try:
        async with engine.begin() as connection:
            await connection.execute(clear)
            await connection.execute(state)
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(dagster)) as client,
            httpx.AsyncClient(transport=httpx.MockTransport(telegram)) as telegram_client,
        ):
            graphql = WeatherDagsterGraphQL(client, "http://fixture.test/graphql")
            with pytest.raises(ValueError, match="operation"):
                await graphql.execute("arbitrary", {})
            recorder = RunRecorder(telegram_enabled=True)
            bridge = DagsterBridge(
                engine=engine,
                leader_engine=leader_engine,
                cfg=LEDGER,
                graphql=graphql,
                code_locations=(LOCATION,),
                repositories={LOCATION: REPOSITORY},
                prepare_finished=graphql.prepare_finished,
                on_run_finished=recorder,
            )
            follower = DagsterBridge(
                engine=engine,
                leader_engine=leader_engine,
                cfg=LEDGER,
                graphql=graphql,
                code_locations=(LOCATION,),
                repositories={LOCATION: REPOSITORY},
                prepare_finished=graphql.prepare_finished,
                on_run_finished=recorder,
            )
            try:
                # 두 번째 종료 콜백이 실패하면 첫 실행의 기록과 전송 예약도 롤백한다.
                recorded = []

                async def fail_second(conn: AsyncConnection, run: BridgeRun) -> None:
                    await recorder(conn, run)
                    recorded.append(run.run_id)
                    if len(recorded) == 2:
                        raise RuntimeError("rollback fixture")

                offered.insert(0, success)
                bridge.on_run_finished = fail_second
                with pytest.raises(RuntimeError, match="rollback fixture"):
                    await bridge.poll_once()
                assert set(recorded) == {success_id, failure_id}
                async with engine.connect() as conn:
                    assert not await conn.scalar(
                        text("SELECT count(*) FROM ops_console.ops_run_summary")
                    )
                    assert not await conn.scalar(
                        text("SELECT count(*) FROM ops_console.ops_alert_delivery")
                    )
                bridge.on_run_finished = recorder
                # 성공 실행의 응답에 타 실행이 섞이면 정상 실패 실행만 기록한다.
                success_events.extend([{**errors[0], "runId": success_id}, errors[0]])
                stats = await bridge.poll_once()
                assert stats and stats.finished == 1 and stats.step_events == 1
                assert await follower.poll_once() is None
                # 후속 조회에서도 ID가 누락된 실패 이벤트 때문에 앞선 정상 행을 확정하면 안 된다.
                success_events[-1] = {"__typename": "RunFailureEvent"}
                deferred = await bridge.poll_once()
                assert deferred and deferred.finished == 0 and deferred.step_events == 0
                async with engine.connect() as conn:
                    assert not await conn.scalar(
                        text("""
                            SELECT EXISTS (
                                SELECT 1 FROM ops_console.ops_bridge_run WHERE run_id = :id
                                UNION ALL
                                SELECT 1 FROM ops_console.ops_run_summary WHERE run_id = :id
                                UNION ALL
                                SELECT 1 FROM ops_console.ops_event WHERE data->>'run_id' = :id
                            )
                        """),
                        {"id": success_id},
                    )
                    summary = (
                        await conn.execute(
                            text("""
                        SELECT run_id, trigger_kind, duration_ms, request_id, action_id
                        FROM ops_console.ops_run_summary
                    """)
                        )
                    ).one()
                    assert (summary.run_id, summary.trigger_kind, summary.duration_ms) == (
                        failure_id,
                        "schedule",
                        10_000,
                    )
                    assert (
                        await conn.scalar(
                            text("SELECT count_total FROM ops_console.ops_failure_signature")
                        )
                        == 1
                    )
                    assert (summary.request_id, summary.action_id) == (request_id, action_id)
                    observed = await conn.scalar(
                        text("""
                        SELECT data->>'last_seen_at' FROM ops_console.ops_event
                        WHERE topic = 'failure.signature' AND data->>'run_id' = :run_id
                    """),
                        {"run_id": failure_id},
                    )
                    assert observed and observed.endswith("+09:00")
                    assert "must-never-be-persisted" not in str(
                        (
                            await conn.execute(
                                text(
                                    "SELECT components, sample_message "
                                    "FROM ops_console.ops_failure_signature"
                                )
                            )
                        ).one()
                    )
                    assert (
                        await conn.scalar(text("SELECT status FROM ops_console.ops_alert_delivery"))
                        == "pending"
                    )

                delivery = TelegramDelivery(telegram_client, "fake-token", "fake-chat", "weather")
                await delivery.send_due(engine, epoch=stats.epoch - 1)
                assert not sent
                await delivery.send_due(engine, epoch=stats.epoch)
                await delivery.send_due(engine, epoch=stats.epoch)
                assert len(sent) == 1 and "fixture_" in sent[0]["text"]
                async with engine.begin() as conn:
                    assert (
                        await conn.execute(
                            text("SELECT status, attempts FROM ops_console.ops_alert_delivery")
                        )
                    ).one() == ("failed", 1)
                    await conn.execute(
                        text("UPDATE ops_console.ops_alert_delivery SET next_attempt_at = now()")
                    )
                await delivery.send_due(engine, epoch=stats.epoch)

                success_events.clear()
                offered[:] = [success, failure]
                retried = await bridge.poll_once()
                assert retried and retried.finished == 1
                async with engine.connect() as conn:
                    assert (
                        await conn.execute(
                            text("SELECT status, attempts FROM ops_console.ops_alert_delivery")
                        )
                    ).one() == ("sent", 2)
                    assert (
                        await conn.scalar(
                            text("SELECT state FROM ops_console.ops_failure_signature")
                        )
                        == "resolved"
                    )
                await bridge.step_down()
                assert await follower.ensure_leader()
                assert follower.epoch is not None and follower.epoch > stats.epoch
            finally:
                await bridge.step_down()
                await follower.step_down()
    finally:
        async with engine.begin() as connection:
            await connection.execute(clear)
            await connection.execute(state)
            await connection.execute(
                text("""
                DELETE FROM ops_console.ops_event
                WHERE key = ANY(:keys) OR data->>'run_id' = ANY(:runs)
            """),
                {"keys": [failure_id, success_id], "runs": [failure_id, success_id]},
            )
        await leader_engine.dispose()
        await engine.dispose()


@pytest.mark.asyncio
async def test_bridge_keeps_weather_store_and_isolates_telegram(
    monkeypatch: pytest.MonkeyPatch,
    weather_test_database_url: str,
) -> None:
    started = asyncio.Event()
    observed = []

    async def capture(bridge: DagsterBridge, delivery: TelegramDelivery | None, _) -> None:
        observed.append((bridge, delivery))
        started.set()

    monkeypatch.setattr(ops_bridge, "_poll", capture)
    settings = WeatherSettings(
        environment="development",
        database_url=weather_test_database_url,
        ops_dagster_origin="http://127.0.0.1:3000",
        ops_telegram_enabled=True,
        ops_telegram_bot_token="fixture",
        ops_telegram_chat_id="fixture",
    )
    async with ops_bridge.ops_bridge_lifespan(settings, enabled=True):
        await asyncio.wait_for(started.wait(), timeout=3)
        bridge, delivery = observed[0]
        assert isinstance(bridge.on_run_finished, RunRecorder)
        assert bridge.prepare_finished == bridge.graphql.prepare_finished
        assert bridge.failure_app_prefixes is None
        assert delivery is not None and delivery.client is not bridge.graphql.client
        assert not any(delivery.client.event_hooks.values())
        assert not delivery.client.follow_redirects and not delivery.client.trust_env
    assert delivery.client.is_closed and bridge.graphql.client.is_closed


@pytest.mark.parametrize(
    "mismatch", ["missing", "repository", "id", "event", "no_event_id", "null_row", "no_rows"],
)
async def test_weather_scope_defers_unverified_page_and_discards_cached_detail(mismatch):
    origin = {"repositoryLocationName": LOCATION, "repositoryName": REPOSITORY}
    node = {
        "__typename": "Run", "jobName": "weather", "runId": "local",
        "repositoryOrigin": origin, "status": "FAILURE",
    }
    run = BridgeRun("local", LOCATION, "weather", "FAILURE", None, None, None)
    event = {"__typename": "RunFailureEvent", "runId": "local"}
    results = [node]
    rows = [event]
    operations = []

    def response(request):
        body = json.loads(request.content)
        operation = body["operationName"]
        operations.append(operation)
        if operation == "KtOpsBridgeRunScope":
            assert body["variables"] == {"runId": "local"}
            data = {"pipelineRunOrError": {**node, "repositoryOrigin": None}}
        else:
            assert operation == "KtOpsRunEvents"
            data = {
                "runsOrError": {"__typename": "Runs", "results": results},
                "logsForRun": {
                    "__typename": "EventConnection", "events": rows,
                    "cursor": "final", "hasMore": False,
                },
            }
        return httpx.Response(200, json={"data": data})

    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        graphql = WeatherDagsterGraphQL(client, "http://fixture.test/graphql")
        await graphql.execute("KtOpsRunEvents", {"runId": "local"})
        payload = await graphql.prepare_finished(run, "final")
        assert payload and payload["detail"].run_failure == event
        if mismatch == "missing":
            results.clear()
        elif mismatch == "repository":
            results[0] = {**node, "repositoryOrigin": {**origin, "repositoryName": "other"}}
        elif mismatch == "id":
            results[0] = {**node, "runId": "other"}
        elif mismatch == "event":
            rows.append({**event, "runId": "other"})
        elif mismatch == "no_event_id":
            rows.append({"__typename": "RunFailureEvent"})
        elif mismatch == "null_row":
            rows.append(None)
        else:
            rows = None
        with pytest.raises(DeferBridgeRun):
            await graphql.execute("KtOpsRunEvents", {"runId": "local"})
        assert await graphql.prepare_finished(run, "final") is None
        assert await graphql.execute("KtOpsBridgeRunScope", {"runId": "local"}) == {
            "pipelineRunOrError": None,
        }
        assert operations == ["KtOpsRunEvents", "KtOpsRunEvents", "KtOpsBridgeRunScope"]


@pytest.mark.parametrize("job,cursor", [("different", "final"), ("weather", "stale")])
async def test_weather_scope_requires_matching_job_and_final_cursor(job, cursor):
    node = {
        "jobName": "weather", "runId": "local", "status": "SUCCESS",
        "repositoryOrigin": {"repositoryLocationName": LOCATION, "repositoryName": REPOSITORY},
    }
    data = {
        "runsOrError": {"__typename": "Runs", "results": [node]},
        "logsForRun": {
            "__typename": "EventConnection", "events": [], "hasMore": False, "cursor": "final",
        },
    }
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"data": data}))
    async with httpx.AsyncClient(transport=transport) as client:
        graphql = WeatherDagsterGraphQL(client, "http://fixture.test/graphql")
        await graphql.execute("KtOpsRunEvents", {"runId": "local"})
        run = BridgeRun("local", LOCATION, job, "SUCCESS", None, None, None)
        assert await graphql.prepare_finished(run, cursor) is None
