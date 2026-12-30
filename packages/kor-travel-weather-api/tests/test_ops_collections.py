# SPDX-License-Identifier: GPL-3.0-or-later
"""수집 화면의 조회와 주기 저장을 migration된 PostgreSQL과 가짜 Dagster로 확인한다."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from kortravelcommon.dagster_schedule_settings import SOURCE_KEY, load_schedule_settings
from kortravelcommon.ops.collection_console import CollectionConsole
from kortravelweather_api import ops_bridge, ops_graphql
from kortravelweather_api.app import create_app
from kortravelweather_api.ops_collections import _address_targets
from kortravelweather_api.ops_dagster import LOCATION, REPOSITORY
from kortravelweather_api.roles import ADMIN_ROLES_HEADER
from sqlalchemy import text

from kortravelweather.address_refresh import address_source
from kortravelweather.collection_catalog import ADDRESS_REFRESH, DEFAULT_CRONS, collection_catalog
from kortravelweather.models import WeatherLocation
from kortravelweather.settings import WeatherSettings

AUTH = {"x-admin-token": "local-weather-ops-admin"}
PREFIX = "/v1/ops"
NAME = "three_hourly_open_meteo_current_weather"
LOCKED = "hourly_kma_ultra_short_nowcast"
SLOWER = "47 0,6,12,18 * * *"


@pytest.fixture
def collections(monkeypatch, repository):
    """다시 읽으라고 하면 저장한 값을 싣는 Dagster. ``reload``를 거짓으로 두면 읽지 못한다."""
    with repository.engine.begin() as connection:
        connection.execute(text("TRUNCATE dagster_schedule_settings"))
    state = {"reload": True, "unavailable": False, "reloads": 0}

    def load_location():
        # 실제 코드 서버처럼 로드할 때만 DB를 읽는다. 복원한 판도 번호는 남지만 출처는 default다.
        def read():
            if state.get("read_error"):
                raise ConnectionError("fixture")
            return repository.schedule_settings()

        snapshot = load_schedule_settings(
            read, collection_catalog(settings).specs, attempts=1, is_code_server=lambda: True,
        )
        schedules = []
        for name, default in DEFAULT_CRONS.items():
            cron = snapshot.cron(name, default)
            metadata = snapshot.metadata(name)
            if name == NAME and state.get("wrong_source"):
                metadata[SOURCE_KEY] = "setting"
            schedules.append({
                "name": name, "cronSchedule": cron, "executionTimezone": "Asia/Seoul",
                "pipelineName": f"{name}_job", "scheduleState": {"status": "RUNNING"},
                "metadataEntries": [
                    {"label": key, "text": value} for key, value in metadata.items()
                ],
            })
        return schedules

    async def graphql(_client, method, url, *, json, **options):
        nonlocal loaded
        request, query = httpx.Request(method, url), json["query"]
        if state["unavailable"]:
            return httpx.Response(503, request=request)
        if "reloadRepositoryLocation" in query:
            assert json["variables"] == {"name": LOCATION} and "operationName" not in json
            assert options["total_timeout_seconds"] == 25
            state["reloads"] += 1
            if state["reload"]:
                loaded = load_location()
            kind = "RepositoryLocation" if state["reload"] else "PythonError"
            data = {"change": {
                "__typename": "WorkspaceLocationEntry", "name": LOCATION,
                "locationOrLoadError": {"__typename": kind},
            }}
        elif "repositoriesOrError" in query:
            assert options["total_timeout_seconds"] == 8
            data = {"repositoriesOrError": {"__typename": "RepositoryConnection", "nodes": [{
                "name": REPOSITORY, "location": {"name": LOCATION},
                "schedules": loaded,
                "sensors": [
                    {"name": "weather_address_refresh", "sensorState": {"status": "RUNNING"}},
                ],
            }]}}
        else:
            data = {name: {"__typename": "Runs", "results": []} for name in json["variables"]}
            data = {name.replace("f", "r", 1): value for name, value in data.items()}
            data["runs"] = {"__typename": "Runs", "results": []}
        return httpx.Response(200, json={"data": data}, request=request)

    monkeypatch.setattr(ops_graphql, "bounded_request", graphql)
    settings = WeatherSettings(
        environment="development",
        database_url=repository.engine.url.render_as_string(hide_password=False),
        admin_token=AUTH["x-admin-token"],
        ops_dagster_origin="http://127.0.0.1:9",
        enabled_providers=["open_meteo"],
        provider_location_caps={"open_meteo": 10},
        vworld_api_key="fixture",
    )
    loaded = load_location()
    with TestClient(create_app(settings, repository)) as client:
        yield client, state
    with repository.engine.begin() as connection:
        connection.execute(text("TRUNCATE dagster_schedule_settings"))


def _change(client, name=NAME, cron=SLOWER, *, revision=0, shown=None, role="admin", **extra):
    action = "schedule.clear_cron" if cron is None else "schedule.set_cron"
    return client.post(
        f"{PREFIX}/actions",
        headers={**AUTH, ADMIN_ROLES_HEADER: role, "Idempotency-Key": str(uuid4())},
        json={
            "action": action, "target": {"kind": "schedule", "id": name}, "reason": "호출 수 조절",
            "params": {
                "expected_revision": revision, "expected_cron": shown or DEFAULT_CRONS[name],
                **({} if cron is None else {"cron": cron}), **extra,
            },
        },
    )


def _item(client, name=NAME):
    page = client.get(f"{PREFIX}/collections", headers=AUTH)
    assert page.status_code == 200, page.text
    return next(row for row in page.json()["data"]["items"] if row["schedule"] == name)


@pytest.mark.parametrize("origin", ["http://127.0.0.1:9", None])
def test_startup_reads_ahead_without_waiting(monkeypatch, repository, origin):
    """값을 미리 읽는 일이 끝나지 않아도 API는 뜨고 꺼진다. Dagster 주소가 없으면 읽지 않는다."""
    seen = []

    async def warm(_console):
        seen.append("시작")
        try:
            await asyncio.Event().wait()
        finally:
            seen.append("멈춤")

    monkeypatch.setattr(CollectionConsole, "warm", warm)
    settings = WeatherSettings(
        environment="development",
        database_url=repository.engine.url.render_as_string(hide_password=False),
        admin_token=AUTH["x-admin-token"],
        ops_dagster_origin=origin,
    )
    with TestClient(create_app(settings, repository)) as client:
        assert client.get("/health").status_code == 200
        assert seen == (["시작"] if origin else [])
    assert seen == (["시작", "멈춤"] if origin else [])


def test_screens_describe_every_collection_and_need_the_admin_token(collections):
    client, _ = collections
    assert client.get(f"{PREFIX}/collections").status_code == 403
    page = client.get(f"{PREFIX}/collections", headers=AUTH).json()["data"]["items"]
    assert {row["schedule"] for row in page} == {*DEFAULT_CRONS, ADDRESS_REFRESH}
    assert _item(client)["applied"] and _item(client, LOCKED)["edit"]["locked_reason"]
    for path in (NAME, "timeline", "live"):
        found = client.get(f"{PREFIX}/collections/{path}", headers=AUTH)
        assert found.status_code == 200, found.text
    shown = client.get(
        f"{PREFIX}/collections/{NAME}/preview", headers=AUTH, params={"cron": SLOWER}
    )
    assert shown.status_code == 200, shown.text
    assert client.get(f"{PREFIX}/collections/none", headers=AUTH).status_code == 404


def test_address_refresh_is_shown_with_its_targets_and_cannot_be_changed(collections, repository):
    client, state = collections
    enabled = sum(row.enabled for row in repository.list_locations())
    item = _item(client, ADDRESS_REFRESH)
    assert item["enabled"] is True and item["targets"]["count"] == enabled
    assert 0 <= item["targets"]["due"] <= enabled
    assert client.get(f"{PREFIX}/collections/{ADDRESS_REFRESH}", headers=AUTH).status_code == 200
    refused = client.post(
        f"{PREFIX}/actions", headers={**AUTH, "Idempotency-Key": str(uuid4())},
        json={
            "action": "schedule.set_cron", "target": {"kind": "schedule", "id": ADDRESS_REFRESH},
            "reason": "시험", "params": {"expected_revision": 0, "expected_cron": "0 * * * *",
                                       "cron": "0 * * * *"},
        },
    )
    assert refused.json()["code"] == "INVALID_ACTION_TARGET" and state["reloads"] == 0


def test_address_targets_are_zero_when_the_sensor_would_not_start(repository):
    """화면의 대상 수는 감지기와 같은 조건을 쓴다. 키가 없거나 자동 갱신을 끄면 0이다."""
    repository.upsert_location(WeatherLocation(
        location_id="address-target", name="주소 대상", latitude=37.5, longitude=127.0,
    ))
    settings = WeatherSettings(
        _env_file=None, environment="development",
        database_url=repository.engine.url.render_as_string(hide_password=False),
        vworld_api_key="fixture", kakao_rest_api_key=None, address_refresh_auto_enabled=True,
    )
    shown = _address_targets(settings)
    assert shown.count >= 1 and shown.due >= 1
    assert shown.none_reason is None
    for change, reason in (
        ({"vworld_api_key": None}, "인증키를 넣지 않음"),
        ({"address_refresh_auto_enabled": False}, "자동 갱신을 꺼 둠"),
    ):
        stopped = _address_targets(settings.model_copy(update=change))
        assert (stopped.count, stopped.due, stopped.none_reason) == (0, 0, reason), change

    # 자동 갱신을 꺼도 손으로 시작한 전체 갱신이 남아 있으면 대상이 있고 까닭은 없다.
    store, now = address_source(repository).store, datetime.now(UTC)
    assert store.claim("manual", now)
    store.prepare("manual", True, now)
    store.release("manual")
    manual = _address_targets(settings.model_copy(update={"address_refresh_auto_enabled": False}))
    assert manual.count >= 1 and manual.none_reason is None


def test_saved_cron_is_applied_judged_and_restored(collections, repository):
    client, state = collections
    saved = _change(client)
    assert saved.status_code == 200, saved.text
    assert saved.json()["data"]["effect"]["applied"] is True and state["reloads"] == 1
    setting = repository.schedule_settings()[NAME]
    assert (setting.applied_cron, setting.applied_revision) == (SLOWER, 1)
    assert _item(client)["revision"] == 1

    def interval():
        rows = client.get(f"{PREFIX}/datasets", headers=AUTH).json()["data"]["items"]
        return {row["dataset_key"]: row["policy"]["expected_interval_ms"] for row in rows}

    # 지연 판정이 새 간격을 쓴다. 바꾸지 않은 예보는 그대로다.
    hour = 3_600_000
    assert interval()["open_meteo_current"] == 6 * hour
    assert interval()["open_meteo_forecast"] == 3 * hour
    # 화면이 오래된 값을 보고 저장하면 막는다.
    assert _change(client, revision=0).json()["code"] == "REVISION_CONFLICT"
    restored = _change(client, cron=None, revision=1, shown=SLOWER)
    assert restored.status_code == 200, restored.text
    assert restored.json()["data"]["effect"]["applied"] is True and state["reloads"] == 2
    setting = repository.schedule_settings()[NAME]
    assert (setting.cron, setting.revision) == (None, 2)
    assert (setting.applied_cron, setting.applied_revision) == (DEFAULT_CRONS[NAME], 2)
    assert interval()["open_meteo_current"] == 3 * hour


def test_restore_with_wrong_source_is_not_marked_applied(collections, repository):
    """주기와 판이 같아도 기본값 복원을 저장값으로 보고하면 확인되지 않은 상태다."""
    client, state = collections
    assert _change(client).status_code == 200
    state["wrong_source"] = True
    restored = _change(client, cron=None, revision=1, shown=SLOWER)
    assert restored.status_code == 202
    assert restored.json()["data"]["effect"]["applied"] is False
    setting = repository.schedule_settings()[NAME]
    assert (setting.cron, setting.revision) == (None, 2)
    assert (setting.applied_cron, setting.applied_revision) == (SLOWER, 1)
    assert not _item(client)["applied"]


@pytest.mark.parametrize(
    ("change", "status", "code"),
    [
        ({"name": LOCKED, "cron": "25 * * * *"}, 409, "SCHEDULE_LOCKED"),
        ({"name": NAME, "cron": "47 * * * *"}, 409, None),
        ({"name": NAME, "cron": "47 9 * * *"}, 409, None),
        ({"name": NAME, "cron": "매일"}, 409, "PARAM_INVALID_CRON"),
        ({"name": NAME, "cron": ""}, 422, "PARAM_INVALID_CRON"),
        ({"name": NAME, "extra": 1}, 422, "INVALID_ACTION_PARAMETERS"),
        ({"name": NAME, "role": "operator"}, 403, "FORBIDDEN"),
        ({"name": NAME, "role": "viewer"}, 403, "FORBIDDEN"),
    ],
)
def test_changes_outside_the_rules_are_refused(collections, repository, change, status, code):
    client, state = collections
    refused = _change(client, **change)
    assert refused.status_code == status, refused.text
    assert code is None or refused.json()["code"] == code
    assert repository.schedule_settings() == {} and state["reloads"] == 0


def test_unknown_schedule_is_a_bad_target(collections):
    client, _ = collections
    answer = client.post(
        f"{PREFIX}/actions", headers={**AUTH, "Idempotency-Key": str(uuid4())},
        json={
            "action": "schedule.set_cron", "target": {"kind": "schedule", "id": "none"},
            "reason": "시험", "params": {"expected_revision": 0, "expected_cron": "0 * * * *",
                                       "cron": "0 * * * *"},
        },
    )
    assert (answer.status_code, answer.json()["code"]) == (422, "INVALID_ACTION_TARGET")


def test_failed_reload_keeps_the_change_and_dagster_outage_refuses_new_ones(
    collections, repository
):
    client, state = collections
    state["reload"] = False
    saved = _change(client)
    assert saved.status_code == 202, saved.text
    assert saved.json()["data"]["effect"]["applied"] is False
    assert repository.schedule_settings()[NAME].applied_cron is None
    item = _item(client)
    assert not item["applied"] and item["current"]["cron"] == DEFAULT_CRONS[NAME]
    state["unavailable"] = True
    # 화면은 저장했지만 아직 반영하지 못한 값 대신 실제로 돌던 주기를 보낸다.
    refused = _change(
        client, cron="47 0,12 * * *", revision=item["revision"], shown=item["current"]["cron"],
    )
    assert (refused.status_code, refused.json()["code"]) == (409, "LOCATION_LOAD_FAILED")
    assert state["reloads"] == 1 and repository.schedule_settings()[NAME].cron == SLOWER
    # Dagster가 멈춰도 설명과 저장한 값은 보인다.
    assert _item(client)["revision"] == 1


def test_unverified_location_refuses_stale_cron_before_new_change(collections, repository):
    """코드 서버가 저장값을 못 읽으면 기본값으로 뜬다. 저장값을 현재값으로 보내면 충돌이다."""
    client, state = collections
    state["read_error"] = True
    assert _change(client).status_code == 202
    item = _item(client)
    assert item["revision"] == 1 and item["current"]["cron"] == DEFAULT_CRONS[NAME]
    assert not item["applied"]
    for shown, code in (
        (SLOWER, "REVISION_CONFLICT"), (DEFAULT_CRONS[NAME], "LOCATION_LOAD_FAILED"),
    ):
        refused = _change(client, cron="47 0,12 * * *", revision=1, shown=shown)
        assert (refused.status_code, refused.json()["code"]) == (409, code)
    setting = repository.schedule_settings()[NAME]
    assert (setting.cron, setting.revision, setting.applied_revision) == (SLOWER, 1, None)
    assert state["reloads"] == 1


async def test_slow_reload_is_not_cut_by_the_client_default():
    """client의 기본 읽기 제한이 짧아도 호출이 정한 시간까지 기다린다."""

    async def answer(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        await asyncio.sleep(0.4)
        body = b'{"data": {"change": null}}'
        writer.write(b"HTTP/1.1 200 OK\r\ncontent-length: %d\r\n\r\n" % len(body) + body)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server, httpx.AsyncClient(timeout=0.05, trust_env=False) as client:
        dagster = ops_graphql.OpsDagster(client, f"http://127.0.0.1:{port}")
        assert await dagster.send("mutation", {}, seconds=5) == {"change": None}
        with pytest.raises(ops_graphql.DagsterUnavailable):
            await dagster.send("mutation", {}, seconds=0.1)


async def test_bridge_checks_saved_settings_once_a_minute(monkeypatch):
    """leader일 때만 부르고, 실패해도 실행 관찰은 이어진다."""
    ticks = iter([0.0, 0.0, 10.0, 61.0, 61.0])
    monkeypatch.setattr(ops_bridge, "monotonic", lambda: next(ticks))
    applier = SimpleNamespace(reconcile=AsyncMock(side_effect=[RuntimeError("x"), None]))
    stats = SimpleNamespace(open_runs=0, epoch=1)
    bridge = SimpleNamespace(
        election_interval=0, active_interval=0, idle_interval=0,
        poll_once=AsyncMock(side_effect=[None, stats, stats, stats, KeyboardInterrupt]),
    )
    with pytest.raises(KeyboardInterrupt):
        await ops_bridge._poll(bridge, None, applier)
    assert applier.reconcile.await_count == 2


def test_saving_twice_at_once_does_not_block_reads(collections, repository):
    """저장은 표를 잠그고 하나씩 처리한다. 잠겨 있으면 저장하지 않고 모른다고 답한다."""
    client, _ = collections
    with repository.engine.begin() as connection:
        connection.execute(
            text("LOCK TABLE dagster_schedule_settings IN SHARE ROW EXCLUSIVE MODE")
        )
        waiting = _change(client)
        assert waiting.status_code == 202 and waiting.json()["data"]["result"] == "unknown"
    assert repository.schedule_settings() == {}
