"""관리 화면 계정마다의 권한과 기록의 이름."""

from __future__ import annotations

from collections.abc import Iterator
from uuid import uuid4

import pytest
from fastapi import Depends, Request
from fastapi.testclient import TestClient
from kortravelcommon.ops.context import actor_var
from kortravelweather_api import auth, roles
from kortravelweather_api.ops_live import require_ops_access
from sqlalchemy import text
from test_admin_roles import ADMIN_TOKEN, LOCATION, _client

AUDIT = "/v1/admin/audit-events"

# 운영자가 쓸 수 있는 쓰기. 새 쓰기 API는 여기에 적거나 관리자만 쓰게 한다.
# 자료를 지우는 것은 적지 않는다.
OPERATOR_WRITES = {
    ("POST", "/v1/admin/locations"),
    ("PATCH", "/v1/admin/locations/{location_id}"),
    # 동작마다 필요한 권한은 capabilities가 가른다(test_admin_roles).
    ("POST", "/v1/ops/actions"),
    ("POST", "/v1/ops/actions/{action_id}/recover"),
}
# 관리 웹 서버만 부르는 로그인 경계. 브라우저의 요청은 BFF가 막는다.
SERVER_WRITES = {
    ("POST", "/v1/admin/auth-events"),
    ("POST", "/v1/admin/session-revocations/revoke"),
    ("POST", "/v1/admin/session-revocations/check"),
    ("POST", "/v1/admin/login-rate-limit/network/check"),
    ("POST", "/v1/admin/login-rate-limit/network/failure"),
    ("POST", "/v1/admin/login-rate-limit/check"),
    ("POST", "/v1/admin/login-rate-limit/failure"),
    ("POST", "/v1/admin/login-rate-limit/success"),
}


def _as(actor: str, role: str) -> dict[str, str]:
    return {auth.ADMIN_ACTOR_HEADER: actor, roles.ADMIN_ROLES_HEADER: role}


@pytest.fixture
def client() -> Iterator[TestClient]:
    client = _client(production=True)
    with client.app.state.repository.engine.begin() as connection:
        connection.execute(text("DELETE FROM weather_locations WHERE location_id LIKE 'account-%'"))
    yield client


def _calls(dependant) -> set[object]:
    found = {dependant.call}
    for child in dependant.dependencies:
        found |= _calls(child)
    return found


def _routes(routes) -> Iterator:
    """붙인 router까지 풀어 놓은 API 경로. FastAPI는 붙인 router를 한 항목으로 둔다."""
    for route in routes:
        if hasattr(route, "effective_candidates"):
            yield from _routes(route.effective_candidates())
        elif getattr(route, "dependant", None) is not None:
            yield route


def test_every_write_is_admin_only_or_listed(client) -> None:
    by_guard: dict[str, set[tuple[str, str]]] = {"operator": set(), "server": set(), "open": set()}
    for route in _routes(client.app.routes):
        writes = {(method, route.path) for method in route.methods - {"GET", "HEAD"}}
        calls = _calls(route.dependant)
        if not writes or roles.require_admin_role in calls or auth.require_service_reader in calls:
            continue
        if calls & {roles.require_operator, require_ops_access}:
            by_guard["operator"] |= writes
        elif auth.require_admin in calls:
            by_guard["server"] |= writes
        else:
            by_guard["open"] |= writes
    assert by_guard == {"operator": OPERATOR_WRITES, "server": SERVER_WRITES, "open": set()}


JOB = {"kind": "job", "id": "kma_short_forecast_job"}
CRON = {"expected_revision": 0, "expected_cron": "20 * * * *", "cron": "* * * * *"}


@pytest.mark.parametrize(
    ("body", "status", "code"),
    [
        # 작업 시작에 실행 설정, 강제 옵션, 태그를 끼워 넣지 못한다.
        ({"params": {"force": True}}, 422, "INVALID_ACTION_PARAMETERS"),
        ({"params": {"run_config": {"ops": {}}}}, 422, "INVALID_ACTION_PARAMETERS"),
        ({"params": {"tags": {"dagster/priority": "9"}}}, 422, "INVALID_ACTION_PARAMETERS"),
        ({"run_config": {"ops": {}}}, 422, None),
        # 작업자 이름은 본문으로 받지 않는다.
        ({"actor": "lee"}, 422, None),
        ({"params": {"actor": "lee"}}, 422, "INVALID_ACTION_PARAMETERS"),
        # 수집 간격과 강제 종료는 관리자만 바꾼다.
        (
            {"action": "schedule.set_cron", "target": {"kind": "schedule", "id": "x"},
             "params": CRON},
            403, "FORBIDDEN",
        ),
        (
            {"action": "schedule.clear_cron", "target": {"kind": "schedule", "id": "x"}},
            403, "FORBIDDEN",
        ),
        (
            {"action": "run.force_terminate", "target": {"kind": "run", "id": str(uuid4())}},
            403, "FORBIDDEN",
        ),
    ],
)
def test_operator_cannot_widen_an_action_through_the_body(client, body, status, code) -> None:
    response = client.post(
        "/v1/ops/actions",
        json={"action": "job.launch", "target": JOB, "reason": "operator check", **body},
        headers={**_as("kim", "operator"), "Idempotency-Key": str(uuid4())},
    )
    assert response.status_code == status, response.text
    assert code is None or response.json()["code"] == code


def test_location_body_cannot_name_the_actor(client) -> None:
    location = {**LOCATION, "location_id": f"account-{uuid4().hex[:8]}"}
    kim = _as("kim", "operator")
    refused = client.post("/v1/admin/locations", json={**location, "actor": "lee"}, headers=kim)
    assert refused.status_code == 422
    assert client.post("/v1/admin/locations", json=location, headers=kim).status_code == 201
    path = f"/v1/admin/locations/{location['location_id']}"
    refused = client.patch(path, json={"enabled": False, "actor": "lee"}, headers=kim)
    assert refused.status_code == 422


def test_location_changes_name_each_account(client) -> None:
    location = {**LOCATION, "location_id": f"account-{uuid4().hex[:8]}"}
    path = f"/v1/admin/locations/{location['location_id']}"
    created = client.post("/v1/admin/locations", json=location, headers=_as("kim", "operator"))
    assert created.status_code == 201, created.text
    for body, headers in (
        ({"enabled": False}, _as("lee", "admin")),
        ({"enabled": False}, _as("lee", "admin")),  # 바뀐 것이 없으면 남기지 않는다.
        ({"enabled": True}, _as("kim", "operator")),
        ({"name": "서울 새 이름", "enabled": False}, _as("lee", "admin")),
        ({"name": "서울"}, {roles.ADMIN_ROLES_HEADER: "admin"}),
    ):
        assert client.patch(path, json=body, headers=headers).status_code == 200
    page = client.get(AUDIT, headers=_as("lee", "admin")).json()
    assert [(row["action"], row["actor"]) for row in page["data"]] == [
        ("location.update", "admin-token"),
        ("location.update", "lee"),
        ("location.enable", "kim"),
        ("location.disable", "lee"),
        ("location.create", "kim"),
    ]
    assert {row["target"] for row in page["data"]} == {location["location_id"]}
    assert page["meta"]["page"]["total"] == 5


def test_failed_location_change_leaves_no_record(client) -> None:
    location = {**LOCATION, "location_id": f"account-{uuid4().hex[:8]}"}
    for expected in (201, 409):
        response = client.post(
            "/v1/admin/locations", json=location, headers=_as("kim", "operator")
        )
        assert response.status_code == expected
    assert client.get(AUDIT, headers=_as("lee", "admin")).json()["meta"]["page"]["total"] == 1


def test_only_admin_reads_the_records(client) -> None:
    assert client.get(AUDIT, headers=_as("kim", "operator")).status_code == 403
    keys = {"provider_keys": {"weatherapi": "example-provider-key-value"}}
    saved = client.patch("/v1/admin/settings", json=keys, headers=_as("lee", "admin"))
    assert saved.status_code == 200, saved.text
    response = client.get(AUDIT, headers=_as("park", "admin"))
    assert response.json()["data"][0]["actor"] == "lee"
    assert "example-provider-key-value" not in response.text


@pytest.mark.parametrize("name", ["", " ", " kim", "kim lee", "kim\tlee", "a" * 65, "<b>"])
def test_unreadable_account_name_is_refused(client, name) -> None:
    """다른 이름으로 바꾸어 기록하지 않는다."""
    for path in ("/v1/admin/me", "/v1/admin/locations", "/v1/ops/capabilities"):
        assert client.get(path, headers=_as(name, "admin")).status_code == 403


def test_account_name_needs_the_server_token(client) -> None:
    client.headers["x-admin-token"] = "wrong-token-wrong-token-wrong"
    assert client.get("/v1/admin/me", headers=_as("kim", "admin")).status_code == 401
    assert client.get("/v1/ops/capabilities", headers=_as("kim", "admin")).status_code == 403
    client.headers["x-admin-token"] = ADMIN_TOKEN
    # 계정 없이 부르는 서버의 요청은 그대로 통한다.
    server = {roles.ADMIN_ROLES_HEADER: "viewer"}
    assert client.get("/v1/admin/me", headers=server).json()["data"]["actor"] == "admin-token"
    assert client.get("/v1/ops/capabilities", headers=server).status_code == 200


def test_name_reaches_request_log_and_does_not_leak_to_the_next_request(client) -> None:
    seen: list[tuple[str | None, str | None]] = []

    @client.app.get("/v1/admin/test-seen", dependencies=[Depends(roles.require_viewer)])
    async def seen_name(request: Request) -> None:
        seen.append((getattr(request.state, "actor", None), actor_var.get()))

    for headers in (_as("kim", "operator"), {roles.ADMIN_ROLES_HEADER: "admin"}):
        assert client.get("/v1/admin/test-seen", headers=headers).status_code == 200
    assert seen == [("kim", "kim"), (None, None)]
