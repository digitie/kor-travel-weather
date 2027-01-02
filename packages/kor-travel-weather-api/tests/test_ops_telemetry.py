# SPDX-License-Identifier: GPL-3.0-or-later
"""Regression coverage for the Operations Console boundaries installed by the Weather API."""

from __future__ import annotations

import logging
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from kortravelcommon.ops.calllog import bind_call_context
from kortravelcommon.ops.log_handler import ops_log_writer
from kortravelweather_api.app import create_app
from kortravelweather_api.ops_telemetry import WeatherOpsLogHandler
from psycopg.errors import UniqueViolation
from sqlalchemy import text
from sqlalchemy.exc import StatementError

from kortravelweather import ops_calllog
from kortravelweather.ops_calllog import (
    WeatherCallSink,
    _LoggedAsyncClient,
    bind_sink,
    provider_http_client,
)
from kortravelweather.ops_telemetry import LEDGER, telemetry_engine
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings


class _BrokenBody(httpx.SyncByteStream):
    def __iter__(self):
        yield b"first"
        raise httpx.ReadTimeout("private upstream detail")


class _Capture:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def submit(self, record: dict[str, Any]) -> None:
        self.rows.append(record)


def test_untrusted_request_id_does_not_enter_error_response(repository: WeatherRepository) -> None:
    api = create_app(WeatherSettings(environment="development"), repository)

    @api.get("/test-error")
    async def fail() -> None:
        raise RuntimeError("internal data")

    with TestClient(api, raise_server_exceptions=False) as client:
        forged = str(uuid4())
        response = client.get("/test-error", headers={"x-request-id": forged})
    rid = response.headers["x-request-id"]
    assert response.status_code == 500
    assert UUID(rid).version == 4 and rid != forged
    assert response.json()["request_id"] == rid
    assert "internal data" not in response.text


def test_configured_peer_can_pass_valid_id(repository: WeatherRepository) -> None:
    settings = WeatherSettings(
        environment="development", ops_request_id_peer_cidrs=["192.0.2.0/24"]
    )
    api = create_app(settings, repository)
    with TestClient(api, client=("192.0.2.3", 1234)) as client:
        incoming = str(uuid4())
        assert (
            client.get("/health", headers={"x-request-id": incoming}).headers["x-request-id"]
            == incoming
        )
        invalid = client.get("/health", headers={"x-request-id": "arbitrary"})
        assert UUID(invalid.headers["x-request-id"]).version == 4


def test_streamed_response_failure_is_recorded_once_without_secret() -> None:
    sink = _Capture()
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, stream=_BrokenBody()),
    )
    with (
        bind_sink(sink),
        provider_http_client("weather-test", transport=transport) as client,
        client.stream("GET", "https://example.test/forecast?serviceKey=secret") as response,
    ):
        assert sink.rows == []
        chunks = iter(response.iter_bytes())
        assert next(chunks) == b"first"
        with pytest.raises(httpx.ReadTimeout):
            next(chunks)
    assert len(sink.rows) == 1
    row = sink.rows[0]
    assert row["status"] is None and row["result_code"] == "body_read_failed"
    assert row["bytes_in"] == 5
    assert row["url"] == "https://example.test/forecast"
    assert "secret" not in str(row) and "private upstream detail" not in str(row)


@pytest.mark.asyncio
async def test_async_body_is_logged_at_eof() -> None:
    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"forecast"

    sink = _Capture()
    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=Body()))
    async with (
        _LoggedAsyncClient(sink, "weather-test", transport=transport) as client,
        client.stream("GET", "https://example.test/forecast") as response,
    ):
        assert sink.rows == []
        assert await response.aread() == b"forecast"
    assert [(r["status"], r["bytes_in"]) for r in sink.rows] == [(200, 8)]


def test_active_sinks_persist_correlated_error_and_provider_call(
    repository: WeatherRepository, weather_test_database_url: str
) -> None:
    settings = WeatherSettings(
        environment="development",
        database_url=weather_test_database_url,
        ops_telemetry_active=True,
    )
    app = create_app(settings, repository)

    @app.get("/test-active-sinks")
    def fail() -> None:
        transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"ok": True}))
        with provider_http_client("weather-test", transport=transport) as upstream:
            upstream.get("https://example.test/forecast?serviceKey=discarded")
        raise RuntimeError("internal data")

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/test-active-sinks")
    assert response.status_code == 500
    parameters = {"rid": response.headers["x-request-id"]}
    with repository.engine.connect() as connection:
        request = connection.execute(
            text(
                "SELECT status, error_code FROM ops_console.ops_request_log WHERE request_id=:rid"
            ),
            parameters,
        ).one()
        call = connection.execute(
            text("SELECT status, url FROM ops_console.ops_call_log WHERE request_id=:rid"),
            parameters,
        ).one()
        logged = connection.execute(
            # 시험 기계가 느리면 같은 요청에 느린 요청 경고(WARNING)가 더 남는다.
            text(
                "SELECT message FROM ops_console.ops_log WHERE request_id=:rid AND level='ERROR'"
            ),
            parameters,
        ).scalar_one()
    assert tuple(request) == (500, "INTERNAL_ERROR")
    assert tuple(call) == (200, "https://example.test/forecast")
    assert parameters["rid"] in logged
    assert "internal data" not in logged


@pytest.mark.asyncio
async def test_system_log_strips_provider_urls_before_persisting(
    weather_test_database_url: str,
) -> None:
    endpoint = "https://api.openweathermap.org/data/2.5/weather"
    app_id = "0123456789abcdef0123456789abcdef"
    url = f"{endpoint}?appid={app_id}&lat=37.511111&lon=127.011111#private-fragment"
    transport = httpx.MockTransport(lambda _: httpx.Response(401))
    async with httpx.AsyncClient(transport=transport) as client:
        response = await client.get(url)
    with pytest.raises(httpx.HTTPStatusError) as raised:
        response.raise_for_status()

    logger_name = f"weather.test.provider.{uuid4().hex}"
    exc = raised.value
    record = logging.LogRecord(
        logger_name, logging.ERROR, "test", 1, "provider fetch failed: %s", (url,),
        (type(exc), exc, exc.__traceback__),
    )
    record.ops_detail = {"upstream": [{"url": url.replace("://", "://user:private-pass@")}]}

    engine = telemetry_engine(weather_test_database_url)
    handler = WeatherOpsLogHandler()
    request_id = "abcdef02-1234-4567-89ab-abcdef123456"
    try:
        handler.start(ops_log_writer(engine, LEDGER))
        with bind_call_context(request_id=request_id):
            handler.handle(record)
        await handler.stop()
        async with engine.connect() as connection:
            row = (await connection.execute(
                text("SELECT log_id, message, detail FROM ops_console.ops_log WHERE logger=:name"),
                {"name": logger_name},
            )).one()
            event = (await connection.execute(
                text("SELECT data FROM ops_console.ops_event "
                     "WHERE topic='log.tail' AND data->>'log_id'=:id"),
                {"id": row.log_id},
            )).scalar_one()
    finally:
        await engine.dispose()

    assert row.message == event["message"]
    assert event["request_id"] == request_id
    assert "provider fetch failed" in row.message
    assert "httpx.HTTPStatusError" in row.message and "401 Unauthorized" in row.message
    assert endpoint in row.message
    assert row.detail == {"upstream": [{"url": endpoint}]}
    for value in (app_id, "37.511111", "127.011111", "private-fragment", "private-pass"):
        assert value not in row.message
    assert app_id in record.getMessage()


def test_system_log_omits_statement_and_bind_values() -> None:
    handler = WeatherOpsLogHandler()
    cause = StatementError("DB failure", "SELECT :token", {"token": "secret"}, RuntimeError())
    record = logging.LogRecord(
        "weather.test",
        logging.ERROR,
        "test",
        1,
        "failed %s",
        (cause,),
        (StatementError, cause, None),
    )
    output = handler.build_record(record)
    assert "StatementError" in output["message"]
    assert "SELECT" not in output["message"] and "secret" not in output["message"]


@pytest.mark.parametrize("mode", ["driver", "wrapped", "formatted"])
def test_system_log_omits_driver_diagnostics(mode: str) -> None:
    error = UniqueViolation("unique violation\nDETAIL: Key (location)=(private value) exists.")
    if mode == "formatted":
        msg, args, info = f"{error}\n[SQL: INSERT INTO table]", (), None
    else:
        cause = RuntimeError("wrapped private value") if mode == "wrapped" else error
        if mode == "wrapped":
            cause.__cause__ = error
        msg, args, info = "failed %s", (cause,), (type(cause), cause, None)
    handler = WeatherOpsLogHandler()
    record = logging.LogRecord("weather.test", logging.ERROR, "test", 1, msg, args, info)
    record.ops_detail = {"key": "private value"}
    output = handler.build_record(record)
    assert "Database operation failed" in output["message"]
    assert "private value" not in str(output)
    assert "INSERT" not in output["message"]


@pytest.mark.asyncio
async def test_failed_call_writer_counts_drops_without_breaking_collection(monkeypatch) -> None:
    async def unavailable(_: list[dict[str, Any]]) -> None:
        raise RuntimeError("store unavailable")

    drops = []

    def observe(process: str, count: int) -> None:
        drops.append((process, count))

    monkeypatch.setattr(ops_calllog, "note_ops_call_records_dropped", observe)
    sink = WeatherCallSink(unavailable, process="dagster")
    sink.submit({"call_id": "test"})
    await sink.flush()
    await sink.flush()
    assert drops == [("dagster", 1)]


def test_secret_guard_runs_before_log_storage_and_preserves_generic_masking():
    settings = WeatherSettings(
        environment="development", database_url="postgresql://user:p@db/test",
        ops_live_ticket_secret="sample-ticket-secret", metrics_token="sample-metrics-secret",
        service_read_token="sample-read-secret",
    )
    record = logging.LogRecord(
        "weather.test", logging.ERROR, "test", 1, "password=hidden", (), None,
    )
    record.ops_detail = {"values": [
        "sample-ticket-secret", "other=sample-metrics-secret", "sample-read-secret",
        "password=hidden", "DETAIL: private", {"pwd": "hidden"},
    ]}
    output = WeatherOpsLogHandler(settings).build_record(record)
    assert output["message"] == "password=[REDACTED]"
    assert output["detail"]["values"][:3] == ["[REDACTED]"] * 3
    assert "hidden" not in str(output) and "private" not in str(output)


def test_log_storage_masks_punctuation_but_preserves_valid_context_ids():
    settings = WeatherSettings(
        environment="development", database_url="postgresql://user:abc123@db/test",
        metrics_token="abc", service_read_token="1234",
    )
    rid = "abcdef12-1234-4567-89ab-abcdef123456"
    record = logging.LogRecord(
        "fixture", logging.ERROR, "test", 1, "[alias=abc123] alias=abc. [abc]", (), None,
    )
    record.ops_detail = {"nested": [{"alias": "{abc123}", "request_id": rid}]}
    with bind_call_context(request_id=rid, run_id=rid):
        output = WeatherOpsLogHandler(settings).build_record(record)
    assert output["request_id"] == output["run_id"] == rid
    assert output["message"] == "[alias=[REDACTED]] alias=[REDACTED]. [[REDACTED]]"
    nested = output["detail"]["nested"][0]
    assert nested["alias"] == "{[REDACTED]}"
    assert nested["request_id"] == rid.replace("1234-", "[REDACTED]-", 1)


@pytest.mark.parametrize("bridge", [False, True])
async def test_weather_retention_order_budget_and_done_only(monkeypatch, bridge):
    from unittest.mock import AsyncMock, MagicMock

    from kortravelcommon.ops import events, purge

    from kortravelweather import ops_telemetry

    engine = MagicMock()
    engine.dispose = AsyncMock()
    calls = []
    budgets = []

    async def table(db, name, field, keep, *, budget_seconds):
        assert db is engine and not name.endswith("ops_action")
        calls.append(name.split(".")[-1])
        budgets.append(budget_seconds)
        return 2

    async def ledger(db, schema, *, budget_seconds):
        assert db is engine and schema == LEDGER.schema
        calls.append("ops_event")
        budgets.append(budget_seconds)
        return 12, 3

    async def done(sql):
        statement = str(sql)
        assert statement.count("state='done'") == 2
        assert "400 days" in statement and "LIMIT 5000" in statement
        calls.append("ops_action")
        return MagicMock(rowcount=5000 if calls.count("ops_action") == 1 else 4)

    conn = engine.begin.return_value.__aenter__.return_value
    conn.execute = done
    monkeypatch.setattr(ops_telemetry, "telemetry_engine", lambda _: engine)
    monkeypatch.setattr(purge, "purge_older_than", table)
    monkeypatch.setattr(events, "purge_ledger", ledger)
    result = await ops_telemetry.purge_operational_telemetry(
        "fixture", budget_seconds=30, include_bridge=bridge,
    )
    expected = ["ops_log", "ops_request_log", "ops_call_log"]
    if bridge:
        expected += ["ops_run_summary", "ops_failure_occurrence",
                     "ops_alert_delivery", "ops_failure_signature"]
    assert calls == [*expected, "ops_event", "ops_action", "ops_action"]
    assert result == {**dict.fromkeys(expected, 2), "ops_event": 3, "ops_action": 5004}
    assert 30 >= budgets[0] >= budgets[-1] > 0 and budgets == sorted(budgets, reverse=True)
    engine.dispose.assert_awaited_once()
    calls.clear()
    assert await ops_telemetry.purge_operational_telemetry("fixture", budget_seconds=0) == {}
    assert calls == [] and engine.dispose.await_count == 2
