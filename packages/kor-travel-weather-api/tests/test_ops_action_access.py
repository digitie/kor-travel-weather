# SPDX-License-Identifier: GPL-3.0-or-later
"""실제 HTTP 라우터의 권한 회수와 조회·복구 차단을 외부 연결 없이 확인한다."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from kortravelcommon.ops.action_store import ActionBegin, ActionStore
from kortravelcommon.ops.live import Principal
from kortravelweather_api import ops_live, ops_rest
from kortravelweather_api.auth import ADMIN_ACTOR_HEADER, LEGACY_ADMIN_ACTOR_HEADER
from kortravelweather_api.location_sample import LocationSampler
from kortravelweather_api.ops_access import ACTION_SCOPES, ACTION_SPECS, ADMIN_ACTOR, action_access
from kortravelweather_api.ops_actions import (
    Decision,
    WeatherActionRequest,
    cancel_block,
    run_allowed,
    validate,
)
from kortravelweather_api.ops_views import catalog_job, failure_item, schedule_items

from kortravelweather.settings import WeatherSettings

KEY = str(uuid4())
URL = "/v1/ops/actions"
AUTH = {"X-Admin-Token": "fixture-secret", "Idempotency-Key": KEY}
BODY = {"action": "failure.ack", "target": {"kind": "signature", "id": "example"}}


def _record(**overrides):
    return SimpleNamespace(
        **{
            "action_id": KEY,
            "actor": ADMIN_ACTOR,
            "action": "failure.ack",
            "tier": 0,
            "target_kind": "signature",
            "target_id": "example",
            "dry_run": False,
            "result": "unknown",
            "http_status": 202,
            "effect": None,
            "reason_code": None,
            **overrides,
        }
    )


@pytest.fixture
def api(monkeypatch):
    settings = WeatherSettings(
        environment="development",
        database_url="postgresql://localhost:1/isolated",
        admin_token=AUTH["X-Admin-Token"],
    )
    app = FastAPI()
    app.state.settings = settings
    ops_live.install_ops_live(
        app, settings, rest_capabilities=ops_rest.CAPABILITIES, actions=tuple(ACTION_SPECS)
    )
    service = MagicMock()
    service.store = AsyncMock()
    service.observed = AsyncMock(return_value=None)
    service.decide = AsyncMock(return_value=Decision("accepted"))
    service.store.get.return_value = _record()
    service.collections = None
    rest = MagicMock(actions=service)
    rest.collections.console.readers.return_value = {}
    monkeypatch.setattr(ops_rest, "WeatherOpsRest", lambda *_: rest)
    ops_rest.install_ops_rest(app, settings, LocationSampler(lambda _: {}, []))
    with TestClient(app, headers=AUTH) as client:
        yield client, service


def _grants(*actions):
    return frozenset({"ops:read", *(ACTION_SCOPES[name] for name in actions)})


def test_capabilities_and_same_key_revocation(api, monkeypatch):
    client, service = api
    service.store.begin.return_value = ActionBegin("replay", _record(), None)
    assert client.get("/v1/ops/capabilities").json()["data"]["actions"] == list(ACTION_SPECS)
    assert client.post(URL, json=BODY).headers["Idempotency-Replayed"] == "true"
    assert client.get(f"{URL}/{KEY}").status_code == 200
    service.observed.assert_awaited_once()
    service.observed.reset_mock()
    service.store.reset_mock()
    monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", _grants("failure.mute", "run.cancel"))
    assert client.get("/v1/ops/capabilities").json()["data"]["actions"] == [
        "run.cancel",
        "failure.mute",
    ]
    assert client.post(URL, json=BODY).status_code == 403
    assert client.get(f"{URL}/{KEY}").status_code == 404
    assert client.post(f"{URL}/{KEY}/recover").status_code == 404
    assert service.store.get.await_count == 2
    for call in service.store.get.await_args_list:
        assert call.args == (ADMIN_ACTOR, KEY)
        assert call.kwargs == {"allowed_actions": frozenset({"failure.mute", "run.cancel"})}
    service.engine.connect.assert_not_called()
    service.store.begin.assert_not_awaited()
    service.store.resolve_unknown.assert_not_awaited()
    service.store.reopen_for_recover.assert_not_awaited()
    service.store.complete.assert_not_awaited()
    service.observed.assert_not_awaited()
    service.decide.assert_not_awaited()


@pytest.mark.parametrize("scopes", [frozenset(), _grants(), frozenset(ACTION_SCOPES.values())])
def test_read_and_action_grants_are_both_required(api, monkeypatch, scopes):
    client, service = api
    monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", scopes)
    response = client.get("/v1/ops/capabilities")
    if "ops:read" in scopes:
        assert response.json()["data"]["actions"] == []
    else:
        assert response.status_code == 403
        assert client.get("/v1/ops/dagster/catalog").status_code == 403
    assert (
        client.post(
            URL, json=BODY, headers={"X-Actor": ADMIN_ACTOR, "X-Scopes": "ops:read"}
        ).status_code
        == 403
    )
    assert client.get(f"{URL}/{KEY}").status_code == 403
    assert client.post(f"{URL}/{KEY}/recover").status_code == 403
    assert not service.store.mock_calls
    service.engine.connect.assert_not_called()


def test_unknown_actor_and_foreign_record_are_denied(api):
    client, service = api
    assert not action_access(Principal(" ", ops_live.ADMIN_OPS_SCOPES)).actions
    assert not action_access(Principal("viewer", frozenset({"ops:read"}))).actions
    row = _record(actor="other")
    service.store.get.return_value = row
    service.store.begin.return_value = ActionBegin("replay", row, None)
    assert client.post(URL, json=BODY).status_code == 404
    assert client.get(f"{URL}/{KEY}").status_code == 404
    assert client.post(f"{URL}/{KEY}/recover").status_code == 404
    service.store.reopen_for_recover.assert_not_awaited()
    service.observed.assert_not_awaited()


def test_new_action_keeps_weather_target_and_authenticated_actor(api):
    client, service = api
    service.store.begin.return_value = ActionBegin("new", None, "lease")
    service.store.complete.return_value = _record(result="accepted", http_status=200)
    response = client.post(URL, json={**BODY, "params": {"memo": None}})
    assert response.status_code == 200
    assert service.store.begin.await_args.kwargs["body"]["target"] == BODY["target"]
    assert service.store.begin.await_args.kwargs["actor"] == ADMIN_ACTOR
    assert service.store.begin.await_args.kwargs["actor_name"] is None
    assert service.store.complete.await_args.kwargs["actor"] == ADMIN_ACTOR
    service.decide.assert_awaited_once_with(service.store.get.return_value, recover=False)


def test_each_account_owns_its_actions(api):
    client, service = api
    service.store.begin.return_value = ActionBegin("new", None, "lease")
    service.store.complete.return_value = _record(result="accepted", http_status=200)
    for name in ("kim", "lee"):
        service.store.get.return_value = _record(actor=name)
        response = client.post(URL, json=BODY, headers={ADMIN_ACTOR_HEADER: name})
        assert response.status_code == 200
        assert service.store.begin.await_args.kwargs["actor"] == name
        assert service.store.begin.await_args.kwargs["actor_name"] == name
        assert service.store.get.await_args.args == (name, KEY)
    # 다른 계정이 시작한 동작은 이어서 다시 실행하지 못한다.
    kim = {ADMIN_ACTOR_HEADER: "kim"}
    assert client.get(f"{URL}/{KEY}", headers=kim).status_code == 404
    assert client.post(f"{URL}/{KEY}/recover", headers=kim).status_code == 404
    service.store.reopen_for_recover.assert_not_awaited()


@pytest.mark.parametrize(
    "headers",
    [
        {ADMIN_ACTOR_HEADER: "kim", "X-Admin-Token": "wrong"},
        {ADMIN_ACTOR_HEADER: "kim", LEGACY_ADMIN_ACTOR_HEADER: "lee"},
        {ADMIN_ACTOR_HEADER: "bad name"},
        {ADMIN_ACTOR_HEADER: "kim", "x-kor-travel-weather-roles": "viewer"},
    ],
)
def test_untrusted_or_unauthorized_actor_cannot_start_action(api, headers):
    client, service = api
    assert client.post(URL, headers=headers, json=BODY).status_code == 403
    service.store.begin.assert_not_awaited()


def test_legacy_account_name_alone_is_not_an_action_effect(api):
    client, service = api
    headers = {LEGACY_ADMIN_ACTOR_HEADER: "kim"}
    row = _record(actor="kim", result="accepted", http_status=200, effect={"actor_name": "kim"})
    service.store.get.return_value = row
    service.store.begin.return_value = ActionBegin("replay", row, None)
    replay = client.post(URL, json=BODY, headers=headers)
    assert service.store.begin.await_args.kwargs["actor_name"] == "kim"
    read = client.get(f"{URL}/{KEY}", headers=headers)
    recover = client.post(f"{URL}/{KEY}/recover", headers=headers)
    for response in (replay, read, recover):
        assert response.status_code == 200
        assert response.json()["data"]["effect"] is None
    service.store.reopen_for_recover.assert_not_awaited()


def test_recover_requires_new_confirmation_before_reopen(api):
    client, service = api
    service.store.get.return_value = _record(action="failure.mute", tier=2)
    url = f"{URL}/{KEY}/recover"
    assert client.post(url).json()["code"] == "REASON_REQUIRED"
    service.store.reopen_for_recover.assert_not_awaited()
    service.store.reopen_for_recover.return_value = "lease"
    service.store.complete.return_value = _record(action="failure.mute", tier=2)
    service.decide.return_value = Decision("blocked", "RECOVERY_NEEDS_OPERATOR")
    assert client.post(url, json={"reason": "check again"}).status_code == 409
    assert service.store.complete.await_args.kwargs["result"] == "unknown"
    service.decide.assert_awaited_once_with(service.store.get.return_value, recover=True)


def test_target_lists_keep_domain_guards_and_filter_individual_actions():
    access = action_access(
        Principal(
            ADMIN_ACTOR,
            _grants(
                "run.force_terminate",
                "sensor.start",
                "failure.mute",
                "failure.unmute",
            ),
        )
    )
    run = {"runId": KEY, "status": "CANCELING", "hasTerminatePermission": False}
    [force] = run_allowed(access, run)
    assert (force.action, force.confirm_phrase, force.disabled_reason) == (
        "run.force_terminate",
        KEY[:8],
        "DAGSTER_PERMISSION_DENIED",
    )
    # 외부 작업을 기다리며 멈춘 실행도 끝나지 않았으므로 취소할 수 있다.
    suspended = {
        "runId": KEY, "status": "SUSPENDED", "canTerminate": True, "hasTerminatePermission": True,
    }
    assert cancel_block(suspended, force=False) is None
    assert cancel_block({**suspended, "status": "SUCCESS"}, force=False) == "RUN_NOT_ACTIVE"
    items = schedule_items(
        {
            "schedules": [{"name": "daily"}],
            "sensors": [{"name": "alerts", "defaultStatus": "RUNNING"}],
        },
        access,
    )
    assert not items[0].allowed_actions
    [start] = items[1].allowed_actions
    assert (start.action, start.disabled_reason) == ("sensor.start", "ALREADY_RUNNING")
    assert not catalog_job({"name": "job"}, items, [], {}, 0, access).allowed_actions
    now = datetime.now(UTC)
    failure = failure_item(
        {
            "signature": "example",
            "state": "acked",
            "mute_until": now + timedelta(hours=1),
            "job_keys": [],
            "first_seen_at": now,
            "last_seen_at": now,
            "count_total": 1,
            "last_run_id": KEY,
        },
        access,
    )
    assert [(a.action, a.disabled_reason) for a in failure.allowed_actions] == [
        ("failure.mute", None),
        ("failure.unmute", None),
    ]


@pytest.mark.parametrize(
    ("action", "kind", "target", "params", "code"),
    [
        ("run.cancel", "run", "bad", {}, "INVALID_ACTION_TARGET"),
        ("sensor.stop", "sensor", "s", {"extra": 1}, "INVALID_ACTION_PARAMETERS"),
        ("failure.ack", "failure_signature", "s", {}, "INVALID_ACTION_TARGET"),
        ("failure.mute", "signature", "s", {"hours": True}, "INVALID_ACTION_PARAMETERS"),
        ("failure.unmute", "signature", "s", {"hours": 1}, "INVALID_ACTION_PARAMETERS"),
    ],
)
def test_common_validation_preserves_weather_contract(action, kind, target, params, code):
    request = WeatherActionRequest(
        action=action, target={"kind": kind, "id": target}, params=params, reason="operator check"
    )
    with pytest.raises(ops_live.OpsHttpError) as exc:
        validate(request, KEY)
    assert exc.value.code == code


@pytest.mark.parametrize("action", list(ACTION_SPECS))
def test_removing_one_grant_denies_only_that_submission(api, monkeypatch, action):
    client, service = api
    monkeypatch.setattr(
        ops_live, "ADMIN_OPS_SCOPES", ops_live.ADMIN_OPS_SCOPES - {ACTION_SCOPES[action]}
    )
    expected = [name for name in ACTION_SPECS if name != action]
    assert client.get("/v1/ops/capabilities").json()["data"]["actions"] == expected
    kind, _ = ACTION_SPECS[action]
    request = {"action": action, "target": {"kind": kind, "id": KEY}}
    response = client.post(URL, json=request)
    assert response.status_code == 403
    assert response.json()["code"] == "FORBIDDEN"
    service.store.begin.assert_not_awaited()
    service.decide.assert_not_awaited()


def test_changed_tier_is_never_observed_or_reopened(api):
    client, service = api
    service.store.get.return_value = _record(tier=3)
    for response in (client.get(f"{URL}/{KEY}"), client.post(f"{URL}/{KEY}/recover")):
        assert response.status_code == 403
        assert response.json()["code"] == "ACTION_POLICY_CHANGED"
    service.observed.assert_not_awaited()
    service.store.resolve_unknown.assert_not_awaited()
    service.store.reopen_for_recover.assert_not_awaited()


def test_resolution_uses_authenticated_owner(api):
    client, service = api
    service.observed.return_value = Decision("accepted")
    service.store.resolve_unknown.return_value = _record(result="accepted", http_status=200)
    response = client.get(f"{URL}/{KEY}")
    assert response.json()["data"]["result"] == "accepted"
    assert service.store.resolve_unknown.await_args.args == (ADMIN_ACTOR, KEY)
    service.decide.assert_not_awaited()


@pytest.mark.asyncio
async def test_mute_keeps_ack_and_original_deadline_and_recovery_never_reapplies(monkeypatch):
    from kortravelweather_api import ops_actions

    created = datetime.now(UTC) - timedelta(hours=1)
    expected = created + timedelta(hours=3)
    record = _record(action="failure.mute", tier=2, created_at=created, params={"hours": 3})
    engine = MagicMock()
    conn = engine.begin.return_value.__aenter__.return_value
    locked, saved = MagicMock(), MagicMock()
    locked.mappings.return_value.one_or_none.return_value = {"state": "acked", "mute_until": None}
    saved.mappings.return_value.one.return_value = {"state": "acked", "mute_until": expected}
    conn.execute = AsyncMock(side_effect=[locked, saved])
    event = AsyncMock()
    monkeypatch.setattr(ops_actions, "emit_event", event)
    service = ops_actions.WeatherActions(engine, MagicMock(), b"x" * 32)
    decision = await service.decide(record, recover=False)
    assert decision.result == "accepted"
    select, update = conn.execute.await_args_list
    assert "FOR UPDATE" in str(select.args[0])
    assert "SET mute_until=:until WHERE" in str(update.args[0])
    assert update.args[1] == {"id": "example", "until": expected}
    assert event.await_args.kwargs["dedupe_key"] == f"weather:failure-action:{KEY}"
    lookup = engine.connect.return_value.__aenter__.return_value
    lookup.scalar = AsyncMock(side_effect=[1, None])
    assert (await service.decide(record, recover=True)).result == "accepted"
    assert (await service.decide(record, recover=True)).code == "RECOVERY_NEEDS_OPERATOR"
    engine.begin.assert_called_once()
    event.assert_awaited_once()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("", []),
        ("  , ", []),
        ("*,job.unknown", []),
        ("failure.ack, run.cancel,unknown, failure.ack", ["run.cancel", "failure.ack"]),
    ],
)
def test_server_role_limits_even_with_forged_headers(api, monkeypatch, raw, expected):
    client, service = api
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_OPS_ACTION_GRANTS", raw)
    client.app.state.settings = WeatherSettings(
        environment="development", admin_token=AUTH["X-Admin-Token"]
    )
    headers = {"X-Actor": "another", "X-Scopes": "ops:read,ops:action:job.launch"}
    assert client.get("/v1/ops/capabilities", headers=headers).json()["data"]["actions"] == expected
    result = client.post(
        URL,
        headers=headers,
        json={
            "action": "job.launch",
            "target": {"kind": "job", "id": "test"},
            "reason": "operator",
        },
    )
    assert result.status_code == 403
    service.store.begin.assert_not_awaited()


def test_configured_revocation_filters_expired_lease_before_lookup(api):
    client, service = api
    settings = client.app.state.settings
    client.app.state.settings = settings.model_copy(
        update={"ops_action_grants": frozenset({"run.cancel"})}
    )
    # 실제 공용 조회를 사용하고 DB 연결만 대체한다. 허용 목록에 없는 행은 잠그지 않는다.
    store = MagicMock(table="ops_console.ops_action")
    connection = store._tx.return_value.__aenter__.return_value
    connection.execute = AsyncMock(return_value=MagicMock())
    connection.execute.return_value.first.return_value = None
    service.store.get = AsyncMock(wraps=ActionStore.get.__get__(store))
    assert client.get(f"{URL}/{KEY}").status_code == 404
    assert client.post(f"{URL}/{KEY}/recover").status_code == 404
    assert connection.execute.await_count == 2
    for statement in connection.execute.await_args_list:
        assert statement.args[1]["allowed_actions"] == ["run.cancel"]
    store._mark_unknown.assert_not_called()
    service.store.get.assert_awaited_with(
        ADMIN_ACTOR, KEY, allowed_actions=frozenset({"run.cancel"})
    )
    service.store.resolve_unknown.assert_not_awaited()
    service.store.reopen_for_recover.assert_not_awaited()
    service.observed.assert_not_awaited()


@pytest.mark.parametrize(
    ("action", "params", "valid"),
    [
        ("failure.ack", {}, True),
        ("failure.ack", {"memo": None}, True),
        ("failure.ack", {"memo": "가" * 500}, True),
        ("failure.ack", {"memo": "가" * 501}, False),
        ("failure.ack", {"memo": None, "other": 1}, False),
        ("failure.mute", {}, True),
        ("failure.mute", {"hours": 1}, True),
        ("failure.mute", {"hours": 168}, True),
        ("failure.mute", {"hours": True}, False),
        ("failure.mute", {"hours": 0}, False),
        ("failure.mute", {"hours": 169}, False),
    ],
)
def test_failure_alias_does_not_change_audit_payload(action, params, valid):
    request = WeatherActionRequest(
        action=action, target=BODY["target"], params=params, reason="operator check"
    )
    before = request.model_dump_json()
    if valid:
        validate(request, KEY)
    else:
        with pytest.raises(ops_live.OpsHttpError) as exc:
            validate(request, KEY)
        assert exc.value.code == "INVALID_ACTION_PARAMETERS"
    assert request.model_dump_json() == before


def test_confirmation_precedes_invalid_mute_parameters():
    request = WeatherActionRequest(
        action="failure.mute", target=BODY["target"], params={"hours": False},
    )
    with pytest.raises(ops_live.OpsHttpError) as exc:
        validate(request, KEY)
    assert exc.value.code == "REASON_REQUIRED"
