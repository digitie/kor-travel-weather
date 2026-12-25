"""관리자 자원 화면의 인증, 조회 범위, 부분 장애와 캐시 경계를 검증한다."""

from __future__ import annotations

import asyncio
import json
from time import time
from unittest.mock import AsyncMock
from urllib.parse import parse_qs

import httpx
import pytest
from fastapi.testclient import TestClient
from kortravelcommon.ops import resource_reader, resource_snapshot
from kortravelcommon.ops.live import Principal
from kortravelcommon.ops.models import OpsDatabase
from kortravelweather_api import ops_resources
from kortravelweather_api.app import create_app
from kortravelweather_api.ops_live import require_ops_admin
from pydantic import SecretStr

from kortravelweather.detail_store import make_client
from kortravelweather.settings import WeatherSettings

PATH = "/v1/ops/resources"
AUTH = {"X-Admin-Token": "fixture-admin"}
DAGSTER = "http://dagster.test"
PROMETHEUS = "http://gateway.test:9090"


@pytest.fixture
def settings(weather_test_database_url):
    return WeatherSettings(
        environment="development",
        database_url=weather_test_database_url,
        admin_token=AUTH["X-Admin-Token"],
        metrics_token="fixture-scraper",
        ops_prometheus_url=None,
        ops_dagster_origin=DAGSTER,
        valkey_url=None,
        valkey_password=None,
    )


def test_prometheus_origin_is_server_only(monkeypatch):
    monkeypatch.setenv("KT_OPS_PROMETHEUS_URL", PROMETHEUS + "/")
    settings = WeatherSettings(environment="development")
    assert settings.ops_prometheus_url == PROMETHEUS
    assert PROMETHEUS not in repr(settings)
    assert "ops_prometheus_url" not in settings.model_dump()
    for invalid in ("file:///etc", "http://user@host", "http://host/query", "http://host?q=1"):
        monkeypatch.setenv("KT_OPS_PROMETHEUS_URL", invalid)
        settings = WeatherSettings(environment="development")
        assert settings.ops_prometheus_url is None
        assert invalid not in repr(settings)


def test_only_metrics_admin_can_read_resources(settings, repository, monkeypatch):
    read = AsyncMock()
    monkeypatch.setattr(ops_resources.WeatherResources, "read", read)
    app = create_app(settings, repository)
    with TestClient(app) as client:
        for headers in (
            {},
            {"X-Admin-Token": "fixture-scraper"},
            {"Authorization": "Bearer fixture-scraper"},
        ):
            response = client.get(PATH, headers=headers)
            assert response.status_code == 403
            assert response.headers["cache-control"] == "no-store"
        invalid = client.get(PATH + "?query=injected&url=http://injected", headers=AUTH)
        assert invalid.status_code == 422
        assert invalid.json()["code"] == "INVALID_QUERY"
        app.dependency_overrides[require_ops_admin] = lambda: Principal(
            sub="viewer", scopes=frozenset({"ops:read"})
        )
        assert client.get(PATH, headers=AUTH).status_code == 403
        caps = client.get("/v1/ops/capabilities", headers=AUTH).json()["data"]
        assert "resources" not in caps["capabilities"]
    read.assert_not_awaited()
    operation = app.openapi()["paths"][PATH]["get"]
    assert operation["security"] == [{"AdminProxySecret": []}, {"AdminToken": []}]
    assert not operation.get("parameters")


def test_without_prometheus_keeps_dagster_and_db_and_caches_only_snapshot(
    settings, repository, monkeypatch
):
    requests = []

    async def handle(self, request):
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "data": {
                    "instance": {
                        "concurrencyLimits": [],
                        "runQueueConfig": {"maxConcurrentRuns": 4},
                    },
                    "queued": {"count": 2},
                    "active": {"count": 1},
                }
            },
        )

    database = AsyncMock(
        return_value=OpsDatabase(
            long_transactions=[], dead_tuple_top=[], lock_waits=0, size_bytes=123
        )
    )
    monkeypatch.setattr(resource_snapshot, "read_database", database)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)
    monkeypatch.setattr(resource_reader, "monotonic", lambda: 10.0)
    with TestClient(create_app(settings, repository)) as client:
        capabilities = client.get("/v1/ops/capabilities", headers=AUTH)
        assert "resources" in capabilities.json()["data"]["capabilities"]
        response = client.get(PATH, headers=AUTH)
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        first = response.json()
        assert client.get(PATH).status_code == 403
        repeat = client.get(PATH, headers=AUTH).json()
        assert repeat["meta"]["request_id"] != first["meta"]["request_id"]
        assert repeat["meta"]["generated_at"] == first["meta"]["generated_at"]
        assert repeat["data"] == first["data"]
        database.assert_awaited_once()
        # API가 뜰 때 수집 화면의 값을 미리 읽는 요청은 세지 않는다.
        reads = [
            item for item in requests
            if json.loads(item.content).get("operationName") == "KtOpsResources"
        ]
        assert len(reads) == 1
        assert reads[0].url == DAGSTER + "/graphql"
        sources = {s["name"]: s for s in first["meta"]["sources"]}
        assert set(sources) == {"prometheus", "postgres", "dagster"}
        assert sources["prometheus"]["reason"] == "NOT_CONFIGURED"
        assert sources["postgres"]["status"] == sources["dagster"]["status"] == "ok"
        assert first["data"]["hosts"] is first["data"]["valkey"] is None
        assert first["data"]["db"]["size_bytes"] == 123
        assert first["data"]["run_queue"]["queued"] == 2
        monkeypatch.setattr(resource_reader, "monotonic", lambda: 15.0)
        assert client.get(PATH, headers=AUTH).status_code == 200
        assert database.await_count == 2


@pytest.mark.parametrize("complete", [True, False])
def test_host_network_targets_and_valkey_survive_other_source_failures(
    settings, repository, monkeypatch, complete
):
    settings.ops_prometheus_url = PROMETHEUS
    settings.valkey_url = SecretStr("redis://cache.test/0")
    # 부분 장애에서도 남은 값이 보이는지를 본다.
    # 시험 프로세스가 잠깐 멈춰도 시간 초과로 읽지 않게 한다.
    monkeypatch.setattr(ops_resources, "VALKEY_MAX_SECONDS", 30)
    settings.valkey_timeout_seconds = 10
    requests = []
    now = time()

    async def handle(self, request):
        requests.append(request)
        if request.url.host == "dagster.test":
            return httpx.Response(503, text="private-upstream-detail")
        samples = []

        def add(host, fields, **labels):
            for field, value in fields.items():
                samples.append(
                    {
                        "metric": {"host": host, "field": field, **labels},
                        "value": [now, str(value)],
                    }
                )

        for host in ("odroid", "n150"):
            add(host, dict(sample=now, cpu=10, load=1, memory=1024, available=256))
            add(host, dict(disk=100, free=60, avail=50), mountpoint="/")
        add("n150", dict(cpu_wait=1, mem_wait=1, io_wait=1, io_full=1))
        if complete:
            add("odroid", dict(disk=200, free=50, avail=30), mountpoint="/mnt/media")
        for host, name in ops_resources._SHARED_TARGETS:
            add(host, dict(seen=now, cpu=12, working_set=300), name=name)
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {"resultType": "vector", "result": samples},
            },
        )

    info = AsyncMock(
        return_value={
            "used_memory": 234,
            "connected_clients": 4,
            "other": "private-upstream-detail",
        }
    )
    monkeypatch.setattr(ops_resources.Redis, "info", info)
    monkeypatch.setattr(
        resource_snapshot,
        "read_database",
        AsyncMock(side_effect=PermissionError("private-upstream-detail")),
    )
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)
    with TestClient(create_app(settings, repository)) as client:
        response = client.get(PATH, headers=AUTH)
    assert response.status_code == 200
    assert {str(r.url) for r in requests} == {DAGSTER + "/graphql", PROMETHEUS + "/api/v1/query"}
    assert all(
        r.method == "POST" and not {"x-admin-token", "cookie", "authorization"} & set(r.headers)
        for r in requests
    )
    query = parse_qs(next(r for r in requests if r.url.host == "gateway.test").content.decode())[
        "query"
    ][0]
    assert "container_network_" not in query
    assert "kor-travel-weather-api-latest" in query
    assert "kor-travel-weather-dagster-code-server-latest" in query
    assert "kor-travel-weather-web-latest" in query
    assert "kor-travel-weather-valkey" in query
    for private in ("private-upstream-detail", "cache.test", "gateway.test", "dagster.test"):
        assert private not in response.text
    payload = response.json()
    data = payload["data"]
    hosts = {h["host"]: h for h in data["hosts"]}
    assert hosts["odroid"]["psi"] is None and hosts["n150"]["psi"] is not None
    assert [d["mount"] for d in hosts["n150"]["disks"]] == ["/"]
    assert [d["mount"] for d in hosts["odroid"]["disks"]] == ["/", "/mnt/media"]
    assert data["containers"] and all(
        c["shared_network"] and c["host"] == "odroid" for c in data["containers"]
    )
    info.assert_awaited_once_with("memory", "clients")
    assert data["valkey"] == {"used_memory": 234, "connected_clients": 4}
    assert data["db"] is data["run_queue"] is None
    sources = {s["name"]: s for s in payload["meta"]["sources"]}
    if complete:
        assert sources["prometheus"]["status"] == "ok"
        assert hosts["odroid"]["disks"][1]["used_bytes"] == 150
    else:
        assert sources["prometheus"]["reason"] == "INCOMPLETE_SAMPLES"
    assert sources["dagster"]["reason"] == sources["postgres"]["reason"] == "UPSTREAM_UNAVAILABLE"
    assert sources["valkey"]["status"] == "ok"


def test_valkey_failure_and_gateway_rate_limit_are_safe(settings, repository, monkeypatch):
    settings.ops_prometheus_url = PROMETHEUS
    settings.ops_dagster_origin = None
    settings.valkey_url = SecretStr("redis://cache.test/0")
    monkeypatch.setattr(
        ops_resources.Redis, "info", AsyncMock(side_effect=TimeoutError("private-detail"))
    )
    monkeypatch.setattr(
        httpx.AsyncHTTPTransport,
        "handle_async_request",
        AsyncMock(return_value=httpx.Response(429, text="private-detail")),
    )
    with TestClient(create_app(settings, repository)) as client:
        response = client.get(PATH, headers=AUTH)
    assert response.status_code == 200
    assert "private-detail" not in response.text
    payload = response.json()
    sources = {s["name"]: s for s in payload["meta"]["sources"]}
    assert sources["prometheus"]["reason"] == "RATE_LIMITED"
    assert sources["valkey"]["reason"] == "UPSTREAM_UNAVAILABLE"
    assert payload["data"]["valkey"] is payload["data"]["hosts"] is None


async def test_explicit_password_wins_for_detail_and_resource_clients(settings, monkeypatch):
    settings.valkey_url = SecretStr("redis://user:old@cache.test/0")
    settings.valkey_password = SecretStr("rotated")
    client = make_client(settings)
    assert client is not None
    with client:
        assert client.connection_pool.connection_kwargs["password"] == "rotated"

    async def info(self, *args):
        assert self.connection_pool.connection_kwargs["password"] == "rotated"
        return {"used_memory": 12, "connected_clients": 2}

    monkeypatch.setattr(ops_resources.Redis, "info", info)
    data, status = await ops_resources._read_valkey(settings)
    assert data and status and status.status == "ok"


def test_resources_timeout_bounds_wait_and_returns_safe_error(settings, repository, monkeypatch):
    async def blocked(*args, **kwargs):
        await asyncio.Event().wait()

    monkeypatch.setattr(ops_resources, "READ_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(resource_snapshot, "read_resources", blocked)
    with TestClient(create_app(settings, repository)) as client:
        response = client.get(PATH, headers=AUTH)
    assert response.status_code == 503
    assert response.json()["code"] == "RESOURCES_TIMEOUT"
