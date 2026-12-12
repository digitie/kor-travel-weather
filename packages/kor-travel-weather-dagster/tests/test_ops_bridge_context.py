"""Dagster 실행의 DB application_name과 provider 호출 상관 키를 검증한다."""

from __future__ import annotations

from uuid import uuid4

import httpx
from dagster import job, op
from kortravelweather_dagster.resources import WeatherRepositoryResource
from sqlalchemy import create_engine, text

from kortravelweather.ops_calllog import provider_http_client


def test_run_context_labels_db_and_provider_call(weather_test_database_url, monkeypatch) -> None:
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_OPS_TELEMETRY_ACTIVE", "true")
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_ENV", "production")
    request_id = str(uuid4())

    @op(required_resource_keys={"weather_repository"})
    def fetch_weather(context):
        repository = context.resources.weather_repository.create_repository()
        try:
            with repository.engine.connect() as conn:
                assert conn.scalar(text("SELECT current_setting('application_name')")) == (
                    f"dagster-run:{context.run_id[:8]}"
                )
            assert repository.orchestrator_run_id == context.run_id
            transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"ok": True}))
            with provider_http_client("fixture", transport=transport) as client:
                assert client.get("https://example.test/fixture").status_code == 200
        finally:
            repository.engine.dispose()

    @job(
        resource_defs={
            "weather_repository": WeatherRepositoryResource(database_url=weather_test_database_url),
        }
    )
    def collector():
        fetch_weather()

    result = collector.execute_in_process(tags={"kortravel/request_id": request_id})
    assert result.success
    engine = create_engine(weather_test_database_url)
    try:
        with engine.begin() as conn:
            row = conn.execute(
                text("""
                SELECT request_id, run_id, step_key FROM ops_console.ops_call_log
                WHERE run_id = :run_id
            """),
                {"run_id": result.run_id},
            ).one()
            assert row == (request_id, result.run_id, "fetch_weather")
            conn.execute(
                text("DELETE FROM ops_console.ops_call_log WHERE run_id = :run_id"),
                {"run_id": result.run_id},
            )
    finally:
        engine.dispose()
