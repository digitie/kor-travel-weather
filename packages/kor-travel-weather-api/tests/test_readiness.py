"""``/readyz``: DB와 시작 warmup을 함께 본다."""

from __future__ import annotations

import asyncio
from threading import Event
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.web.warmup import WarmupState
from kortravelweather_api import readiness
from kortravelweather_api.app import create_app
from kortravelweather_api.readiness import DependencyReadiness
from sqlalchemy.exc import OperationalError

from kortravelweather.settings import WeatherSettings


@pytest.fixture
def app(repository, weather_test_database_url):
    return create_app(
        WeatherSettings(
            _env_file=None, environment="development", database_url=weather_test_database_url,
        ),
        repository,
    )


def _components(body: dict) -> dict[str, str]:
    return {item["name"]: item["status"] for item in body["components"]}


def test_ready_when_database_answers_and_warmup_is_over(app) -> None:
    response = TestClient(app).get("/readyz")
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert "retry-after" not in response.headers
    body = response.json()
    assert (body["status"], body["ready"]) == ("ok", True)
    assert _components(body) == {"db": "ok", "warmup": "ok"}


def test_running_warmup_is_not_ready(app) -> None:
    app.state.prewarm.status = "running"
    response = TestClient(app).get("/readyz")
    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"
    assert _components(response.json()) == {"db": "ok", "warmup": "running"}


def test_database_failure_is_reported_without_details(app, repository, monkeypatch) -> None:
    def refuse():
        raise OperationalError("SELECT private", {}, Exception("db.internal refused"))

    monkeypatch.setattr(repository.engine, "connect", refuse)
    client = TestClient(app)
    response = client.get("/readyz")
    assert response.status_code == 503
    assert response.json()["status"] == "degraded"
    assert _components(response.json()) == {"db": "error", "warmup": "ok"}
    assert "private" not in response.text and "internal" not in response.text
    # 생존 확인과 옛 경로는 DB를 보지 않는다.
    assert client.get("/health").status_code == client.get("/ready").status_code == 200


def test_slow_database_times_out_and_overlapping_requests_share_one_check(monkeypatch) -> None:
    monkeypatch.setattr(readiness, "PROBE_SECONDS", 0.05)
    release, calls = Event(), []

    def connect():
        calls.append(1)
        assert release.wait(10)
        raise OSError("closed")

    repository = SimpleNamespace(engine=SimpleNamespace(connect=connect))
    check = DependencyReadiness(repository, WarmupState())

    async def scenario() -> None:
        try:
            results = await asyncio.gather(*(check.read() for _ in range(5)))
            results.append(await check.read())
            assert {item.components[0].status for item in results} == {"timeout"}
            assert len(calls) == 1
        finally:
            release.set()
        await asyncio.wait([check._running])
        assert (await check.read()).components[0].status == "error"
        assert len(calls) == 2

    asyncio.run(scenario())
