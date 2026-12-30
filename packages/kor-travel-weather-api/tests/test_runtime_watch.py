"""이벤트 루프 지연·전체 GC 시간·느린 요청 기록."""

from __future__ import annotations

import asyncio
import gc
import logging
import re
import sys
import time
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from kortravelweather_api.app import create_app
from kortravelweather_api.runtime_watch import RuntimeWatch
from weather_reader import reader_client

from kortravelweather import metrics
from kortravelweather.settings import WeatherSettings


def _sample(name: str) -> float:
    found = re.search(rf'^{name}{{process="api"}} (\S+)$', metrics.metrics_payload().decode(), re.M)
    return float(found[1]) if found else 0.0


def test_blocked_event_loop_is_measured_and_logged_with_its_cause(caplog):
    before = _sample("ktw_event_loop_lag_seconds_sum")
    blocked_at = datetime.now(UTC)

    async def scenario() -> None:
        watch = RuntimeWatch(in_flight=lambda: 3, interval=0.01, stall_seconds=0.2)
        async with watch.lifespan():
            await asyncio.sleep(0.05)
            nonlocal blocked_at
            blocked_at = datetime.now(UTC)
            time.sleep(0.3)  # noqa: ASYNC251 - 이벤트 루프를 일부러 막는다.
            await asyncio.sleep(0.05)

    with caplog.at_level(logging.WARNING, logger="kortravelweather_api.runtime_watch"):
        asyncio.run(scenario())

    assert _sample("ktw_event_loop_lag_seconds_sum") - before >= 0.25
    [line] = [r.getMessage() for r in caplog.records if "event_loop_stall" in r.getMessage()]
    assert re.fullmatch(
        r"event_loop_stall start=\S+Z lag_ms=\d+ gc_ms=\d+ cpu_ms=\d+ major_faults=\d+ inflight=3",
        line,
    )
    started = datetime.fromisoformat(re.search(r"start=(\S+)", line)[1])
    assert blocked_at - timedelta(seconds=0.1) <= started < blocked_at + timedelta(seconds=0.1)
    assert int(re.search(r"lag_ms=(\d+)", line)[1]) >= 250


def test_only_full_collections_are_timed_and_the_hook_is_removed():
    hooks = len(gc.callbacks)

    async def scenario() -> tuple[float, float]:
        async with RuntimeWatch(in_flight=lambda: 0, interval=0.01).lifespan():
            gc.collect(0)
            gc.collect(1)
            await asyncio.sleep(0.05)
            young = _sample("ktw_full_gc_seconds_count")
            gc.collect()
            await asyncio.sleep(0.05)
            return young, _sample("ktw_full_gc_seconds_count")

    before = _sample("ktw_full_gc_seconds_count")
    young, full = asyncio.run(scenario())
    assert young == before
    assert full == before + 1
    assert len(gc.callbacks) == hooks


class _NoDatabase:
    def create_schema(self) -> None: ...


def test_running_app_measures_its_own_event_loop():
    before = _sample("ktw_event_loop_lag_seconds_count")
    app = create_app(WeatherSettings(environment="development"), _NoDatabase())
    with TestClient(app) as client:
        deadline = time.monotonic() + 10
        while _sample("ktw_event_loop_lag_seconds_count") == before:
            assert time.monotonic() < deadline, "앱이 이벤트 루프 감시를 켜지 않았다"
            client.get("/health")
            time.sleep(0.05)


@pytest.fixture
def slow_everything(monkeypatch):
    # 패키지의 ``app`` 속성은 앱 객체라 module은 sys.modules에서 찾는다.
    app_module = sys.modules["kortravelweather_api.app"]
    monkeypatch.setattr(app_module, "SLOW_REQUEST_MS", 0)
    monkeypatch.setattr(app_module, "SLOW_EXPORT_REQUEST_MS", 0)


def test_slow_request_line_has_route_template_and_costs_but_no_values(slow_everything, caplog):
    client = reader_client(create_app())
    with caplog.at_level(logging.WARNING, logger="kortravelcommon.web.timing"):
        client.get("/v1/weather/locations/private-place/latest?limit=7&secret=private-query")
        client.get("/v1/weather/markers?location_id=private-place")
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("slow_request")]
    assert len(lines) == 2
    assert "route=/v1/weather/locations/{location_id}/latest " in lines[0]
    assert "route=/v1/weather/markers " in lines[1]
    assert "queue_ms=" in lines[1]
    for line in lines:
        assert "private" not in line
        assert re.search(r"duration_ms=[\d.]+ sql_count=[1-9]\d* sql_ms=[\d.]+", line)
        assert "pool_ms=" in line


def test_fast_requests_are_not_logged(caplog):
    with caplog.at_level(logging.WARNING, logger="kortravelcommon.web.timing"):
        assert TestClient(create_app()).get("/health").status_code == 200
    assert not caplog.records


@pytest.mark.parametrize("path", ["/v1/service/weather/markers", "/ready"])
def test_registered_routes_without_parameters_keep_their_metric_label(path):
    # 새 경로를 고정 목록에 더하지 않으면 지표가 ``unmatched``로 합쳐져 어느 경로가 느린지 몰랐다.
    client = TestClient(create_app())
    client.get(path)
    client.get("/v1/not-a-route/private-place")
    text = metrics.metrics_payload().decode()
    assert f'route="{path}"' in text
    assert "private-place" not in text
