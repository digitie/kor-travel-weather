# SPDX-License-Identifier: GPL-3.0-or-later
"""Weather app boundary tests for Common ops live, using the migrated PostgreSQL ledger."""

from __future__ import annotations

import base64
import json
import logging
import time
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.ops.live import LIVE_SUBPROTOCOL
from kortravelcommon.ops.ticket import issue_ticket
from kortravelweather_api.app import create_app
from kortravelweather_api.ops_actions import ACTION_SPECS
from kortravelweather_api.ops_rest import CAPABILITIES
from pydantic import SecretStr, ValidationError
from sqlalchemy import text
from starlette.testclient import WebSocketDenialResponse
from starlette.websockets import WebSocketDisconnect

from kortravelweather.ops_console import reset_ops_console_after_restore
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

ORIGIN = "https://weather.test"
OTHER_ORIGIN = "https://weather-other.test"
ADMIN_TOKEN = "weather-test-admin"
SIGNING_KEY = "weather-test-ticket-signing-secret"
AUTH = {"X-Admin-Token": ADMIN_TOKEN}
OPS = "/v1/ops"
WATCH_PATH = f"{OPS}/live"
LOG = logging.getLogger("weather.test.ops_live")


@pytest.fixture
def live_settings(weather_test_database_url: str) -> WeatherSettings:
    return WeatherSettings(
        environment="development",
        database_url=weather_test_database_url,
        admin_token=ADMIN_TOKEN,
        ops_live_allowed_origins=(ORIGIN, OTHER_ORIGIN),
        ops_live_ticket_secret=SIGNING_KEY,
    )


def _ticket(
    *,
    origin: str = ORIGIN,
    audience: str = "weather-ops-live",
    scopes: tuple[str, ...] = ("ops:read", "ops:logs", "ops:audit"),
    timestamp: int | None = None,
) -> str:
    return issue_ticket(
        SIGNING_KEY,
        aud=audience,
        origin=origin,
        sub="u_test",
        scopes=scopes,
        now=timestamp,
    )


def _connect(client: TestClient, ticket: str, origin: str = ORIGIN):
    return client.websocket_connect(
        WATCH_PATH, headers={"Origin": origin}, subprotocols=[LIVE_SUBPROTOCOL, ticket]
    )


def _subscribe(since: str) -> list[dict[str, object]]:
    return [{"sub_id": "logs", "topic": "log.tail", "since": since, "filter": {"source": "system"}}]


def test_viewer_does_not_receive_action_or_logs(monkeypatch) -> None:
    from fastapi import FastAPI
    from kortravelweather_api import ops_live

    settings = WeatherSettings(
        environment="development", database_url="postgresql://localhost:1/isolated",
        admin_token=ADMIN_TOKEN, ops_live_allowed_origins=(ORIGIN,),
        ops_live_ticket_secret=SIGNING_KEY,
    )
    app = FastAPI()
    app.state.settings = settings
    ops_live.install_ops_live(
        app, settings, rest_capabilities=CAPABILITIES, actions=tuple(ACTION_SPECS),
    )
    monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", frozenset({"ops:read"}))
    with TestClient(app) as client:
        data = client.get(f"{OPS}/capabilities", headers=AUTH).json()["data"]
        assert "logs" not in data["capabilities"]
        assert "failure.signature" in data["topics"]
        assert {"action", "log.tail", "dagster.run_log"}.isdisjoint(data["topics"])


def test_origin_settings_use_manager_names_and_browser_serialization(monkeypatch) -> None:
    monkeypatch.setenv("KT_OPS_APP", "weather-stage")
    monkeypatch.setenv(
        "KT_OPS_LIVE_ALLOWED_ORIGINS",
        " HTTPS://Weather.TEST:443/, https://weather.test, http://[::1]:8080 ",
    )
    monkeypatch.setenv("KT_OPS_LIVE_TICKET_SECRET", SIGNING_KEY)
    settings = WeatherSettings(environment="development")
    assert settings.ops_app == "weather-stage"
    assert settings.ops_live_allowed_origins == (ORIGIN, "http://[::1]:8080")
    assert settings.ops_live_ticket_secret is not None
    assert "weather-test-ticket" not in repr(settings)


@pytest.mark.parametrize("origin", ["*", "null", "https://weather.test/path", "https://u@weather.test"])
def test_unsafe_origin_config_is_rejected(origin: str) -> None:
    with pytest.raises(ValidationError, match="ops live origin"):
        WeatherSettings(environment="development", ops_live_allowed_origins=(origin,))


def test_short_or_reused_ticket_key_is_rejected(live_settings, repository) -> None:
    with pytest.raises(ValueError, match="32") as invalid:
        create_app(live_settings.model_copy(update={
            "ops_live_ticket_secret": SecretStr("test-short-key"),
        }), repository)
    assert "test-short-key" not in str(invalid.value)
    with pytest.raises(ValueError, match="must differ"):
        create_app(live_settings.model_copy(update={
            "admin_token": live_settings.ops_live_ticket_secret,
        }), repository)


@pytest.mark.parametrize("missing", ["origin", "key"])
def test_disabled_live_and_token_required_even_in_development(
    live_settings, repository, missing: str
) -> None:
    settings = live_settings.model_copy(
        update={"ops_live_allowed_origins": ()} if missing == "origin"
        else {"ops_live_ticket_secret": None}
    )
    with TestClient(create_app(settings, repository)) as client:
        forbidden = client.get(f"{OPS}/capabilities")
        assert forbidden.status_code == 403
        assert forbidden.headers["content-type"] == "application/problem+json"
        assert forbidden.json()["request_id"] == forbidden.headers["x-request-id"]
        enabled = client.get(f"{OPS}/capabilities", headers=AUTH)
        assert enabled.json()["data"] == {
            "ops_contract": 1, "capabilities": list(CAPABILITIES), "topics": [],
            "actions": list(ACTION_SPECS),
        }
        assert client.get(f"{OPS}/live/events", headers=AUTH).json()["code"] == "NOT_FOUND"
        with pytest.raises(WebSocketDenialResponse) as denied, _connect(client, _ticket()):
            pytest.fail("disabled live route accepted a WebSocket")
        assert denied.value.status_code == 403
    anonymous = settings.model_copy(update={"admin_token": None})
    with TestClient(create_app(anonymous, repository)) as client:
        assert client.get(f"{OPS}/capabilities").status_code == 403


def test_origin_ticket_binding_and_nonce_across_replicas(live_settings, repository) -> None:
    with (
        TestClient(create_app(live_settings, repository)) as client,
        TestClient(create_app(live_settings, repository)) as replica,
    ):
        ticket = _ticket()
        for headers in ({}, {"Origin": "https://other.test"}, {"Origin": "null"}):
            with (
                pytest.raises(WebSocketDenialResponse) as denied,
                client.websocket_connect(
                    WATCH_PATH, headers=headers, subprotocols=[LIVE_SUBPROTOCOL, ticket]
                ),
            ):
                pytest.fail("disallowed origin accepted")
            assert denied.value.status_code == 403

        for bad_ticket, origin, code in (
            (ticket, OTHER_ORIGIN, 4401),
            (_ticket(audience="geo-ops-live"), ORIGIN, 4401),
            (_ticket(timestamp=int(time.time()) - 90), ORIGIN, 4408),
            (_ticket(scopes=()), ORIGIN, 4403),
        ):
            with _connect(client, bad_ticket, origin) as ws:
                with pytest.raises(WebSocketDisconnect) as closed:
                    ws.receive_json()
                assert closed.value.code == code
        # 운영자의 ticket(기록 권한 없음)으로 동작을 신청하면 받아 주되 이벤트는 보내지 않는다
        # (아래 test_operator_reads_only_its_own_actions). 로그 권한도 없으면 거절한다.
        for scopes, allowed, answer in (
            (("ops:read",), ["failure.signature"], ("error", "SCOPE_DENIED")),
            (("ops:read", "ops:logs"), ["failure.signature", "log.tail"], ("subscribed", None)),
        ):
            with _connect(client, _ticket(scopes=scopes)) as ws:
                assert ws.receive_json()["topics_allowed"] == allowed
                ws.send_json({"type": "subscribe", "id": "audit", "subs": [
                    {"topic": "action", "sub_id": "a", "since": "0"},
                ]})
                reply = ws.receive_json()
                assert (reply["type"], reply.get("code")) == answer
        with _connect(client, ticket) as ws:
            assert ws.accepted_subprotocol == LIVE_SUBPROTOCOL
            assert ws.receive_json()["topics_allowed"] == [
                "action", "failure.signature", "log.tail",
            ]
        with _connect(replica, ticket) as ws:
            with pytest.raises(WebSocketDisconnect) as replay:
                ws.receive_json()
            assert replay.value.code == 4401


def _cursor(repository: WeatherRepository) -> str:
    with repository.engine.connect() as conn:
        return str(conn.scalar(text("""
            SELECT greatest(purged_through, (SELECT max(seq) FROM ops_console.ops_event))
            FROM ops_console.ops_event_watermark
        """)))


def test_subscribed_client_disconnect_closes_stream_and_allows_fresh_subscription(
    live_settings, repository: WeatherRepository,
) -> None:
    def subscribe(ws) -> str:
        assert ws.accepted_subprotocol == LIVE_SUBPROTOCOL
        hello = ws.receive_json()
        assert hello["type"] == "hello"
        assert hello["disconnect_supported"] is True
        ws.send_json({"type": "subscribe", "id": "tail", "subs": _subscribe(_cursor(repository))})
        ack = ws.receive_json()
        assert (ack["type"], ack["id"]) == ("subscribed", "tail")
        assert [(sub["sub_id"], sub["topic"]) for sub in ack["subs"]] == [("logs", "log.tail")]
        return hello["conn_id"]

    with TestClient(create_app(live_settings, repository)) as client:
        with _connect(client, _ticket()) as ws:
            previous = subscribe(ws)
            ws.send_json({"type": "disconnect", "id": "r1"})
            assert ws.receive_json() == {"type": "bye", "code": 1000, "reason": "client"}
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_json()
            assert closed.value.code == 1000

        with _connect(client, _ticket()) as fresh:
            assert subscribe(fresh) != previous


def test_telemetry_commit_stream_reconnect_then_poll(
    monkeypatch, live_settings, repository: WeatherRepository,
):
    # 같은 세션의 Alembic fileConfig가 이미 있던 logger를 끈다. 꺼져 있으면 로그를 끝없이 기다린다.
    monkeypatch.setattr(LOG, "disabled", False)
    since = _cursor(repository)
    marker = f"ops-live {uuid4().hex}"
    settings = live_settings.model_copy(update={"ops_telemetry_active": True})
    with TestClient(create_app(settings, repository)) as client:
        capabilities = client.get(f"{OPS}/capabilities", headers=AUTH)
        assert capabilities.json()["data"] == {
            "ops_contract": 1, "capabilities": [*CAPABILITIES, "live"],
            "topics": ["failure.signature", "action", "log.tail"], "actions": list(ACTION_SPECS),
        }
        assert capabilities.headers["cache-control"] == "no-store"
        assert client.post(f"{OPS}/live/ticket", headers=AUTH).status_code == 404
        assert client.get(f"{OPS}/live/events").status_code == 403
        assert client.get(f"{OPS}/live/events", headers=AUTH).json()["code"] == "BAD_SUBS"

        with _connect(client, _ticket()) as ws:
            hello = ws.receive_json()
            assert hello["type"] == "hello"
            ws.send_json({"type": "subscribe", "id": "tail", "subs": _subscribe(since)})
            assert ws.receive_json()["type"] == "subscribed"
            LOG.warning("%s serviceKey=private", marker)
            while True:
                event = ws.receive_json()
                if event["type"] == "event" and marker in event["data"]["message"]:
                    break
            assert event["sub_ids"] == ["logs"]
            assert int(event["seq"]) > int(since)
            assert "private" not in event["data"]["message"]

        with _connect(client, _ticket()) as ws:
            assert ws.receive_json()["ledger_id"] == hello["ledger_id"]
            ws.send_json({"type": "subscribe", "id": "resume", "subs": _subscribe(since)})
            assert ws.receive_json()["type"] == "subscribed"
            while True:
                replayed = ws.receive_json()
                if replayed["type"] == "event" and replayed["seq"] == event["seq"]:
                    break
            assert replayed == event

        subs = base64.urlsafe_b64encode(json.dumps(_subscribe(since)).encode()).decode().rstrip("=")
        response = client.get(f"{OPS}/live/events", headers=AUTH, params={"subs": subs})
        assert response.status_code == 200
        payload = response.json()["data"]
        assert payload["ledger_id"] == hello["ledger_id"]
        assert event in payload["events"]
        assert int(payload["delivered_through"]["logs"]) >= int(event["seq"])


def test_restore_closes_subscribed_connections_and_reconnect_uses_new_ledger(
    live_settings, repository,
) -> None:
    with TestClient(create_app(live_settings, repository)) as client:
        with _connect(client, _ticket()) as ws:
            previous = ws.receive_json()["ledger_id"]
            since = _cursor(repository)
            ws.send_json({"type": "subscribe", "id": "tail", "subs": _subscribe(since)})
            assert ws.receive_json()["type"] == "subscribed"
            assert reset_ops_console_after_restore(repository.engine)
            bye = ws.receive_json()
            assert (bye["type"], bye["code"], bye["reason"]) == ("bye", 1012, "ledger_reset")
            assert 0 <= bye["reconnect_after_ms"] <= 5000
            with pytest.raises(WebSocketDisconnect) as changed:
                ws.receive_json()
            assert changed.value.code == 1012
        with _connect(client, _ticket()) as fresh:
            assert fresh.receive_json()["ledger_id"] != previous
            fresh.send_json({
                "type": "subscribe", "id": "tail", "subs": _subscribe(_cursor(repository)),
            })
            assert fresh.receive_json()["type"] == "subscribed"


@pytest.mark.parametrize("live", [False, True])
def test_weather_capabilities_separate_read_live_and_actions(monkeypatch, live):
    from fastapi import FastAPI
    from kortravelweather_api import ops_live

    settings = WeatherSettings(
        environment="development", database_url="postgresql://localhost:1/isolated",
        admin_token=ADMIN_TOKEN, ops_live_allowed_origins=(ORIGIN,) if live else (),
        ops_live_ticket_secret=SIGNING_KEY if live else None,
    )
    app = FastAPI()
    app.state.settings = settings
    ops_live.install_ops_live(
        app, settings, rest_capabilities=CAPABILITIES, actions=tuple(ACTION_SPECS),
    )
    with TestClient(app) as client:
        for scope, screen, topics in (
            ("ops:logs", "logs", ["failure.signature", "log.tail"]),
            ("ops:metrics", "resources", ["failure.signature"]),
        ):
            monkeypatch.setattr(ops_live, "ADMIN_OPS_SCOPES", frozenset({"ops:read", scope}))
            response = client.get(f"{OPS}/capabilities", headers=AUTH)
            assert response.headers["Cache-Control"] == "no-store"
            assert response.json()["data"] == {
                "ops_contract": 1,
                "capabilities": [*CAPABILITIES[:5], screen] + (["live"] if live else []),
                "topics": topics if live else [],
                "actions": [],
            }


def test_expired_action_reads_as_unknown_without_changing_the_record(
    live_settings, repository
) -> None:
    """끊긴 동작이 계속 "처리 중"으로 보이지 않는다. 읽기만 하고 기록은 그대로 둔다."""
    settings = live_settings.model_copy(update={"ops_telemetry_active": True})
    late, busy = f"late-{uuid4().hex[:8]}", f"busy-{uuid4().hex[:8]}"
    rid = str(uuid4())
    headers = {
        **AUTH, "x-weather-admin-actor": "viewer-admin", "x-kor-travel-weather-roles": "admin",
    }
    stored = text(
        "SELECT target_id,state,result FROM ops_console.ops_action WHERE target_id=ANY(:targets)"
    )
    with repository.engine.begin() as conn:
        for target, lease in ((late, "-1 minute"), (busy, "1 hour")):
            conn.execute(text("""
                INSERT INTO ops_console.ops_action
                  (actor,action_id,action,target_kind,target_id,tier,request_fingerprint,
                   state,lease_until,attempt_token,request_id)
                VALUES ('someone-else',gen_random_uuid(),'failure.ack','signature',:target,1,
                        'fixture','in_progress',now()+CAST(:lease AS interval),gen_random_uuid(),
                        :rid)
            """), {"target": target, "lease": lease, "rid": rid})
        before = sorted(map(tuple, conn.execute(stored, {"targets": [late, busy]})))
    with TestClient(create_app(settings, repository)) as client:

        def read(path: str, **params: object):
            response = client.get(f"{OPS}/{path}", headers=headers, params=params)
            assert response.status_code == 200, response.text
            return response.json()["data"]

        overview = read("overview")
        recent = read("logs", source="audit", minutes=15)["items"]
        records = read("logs", source="audit")["items"]
        timeline = read(f"timeline/{rid}")["items"]
    rows = {row["target_id"]: row for row in overview["recent_actions"]}
    assert (rows[late]["result"], rows[busy]["result"]) == ("unknown", None)
    assert (rows[late]["actor"], rows[late]["action_id"]) == ("someone-else", None)
    # 로그 화면과 요청 추적도 운영 개요와 같게 읽는다.
    mine = [row for row in recent if row["request_id"] == rid]
    assert {(row["message"], row["detail"].get("result")) for row in mine} == {
        ("failure.ack unknown", "unknown"), ("failure.ack", None),
    }
    assert {row["target_id"]: row["result"] for row in records if row["request_id"] == rid} == {
        late: "unknown", busy: None,
    }
    assert sorted(row["summary"] for row in timeline if row["kind"] == "action") == [
        "failure.ack in_progress", "failure.ack unknown",
    ]
    with repository.engine.connect() as conn:
        assert sorted(map(tuple, conn.execute(stored, {"targets": [late, busy]}))) == before


def test_operator_reads_only_its_own_actions(live_settings, repository) -> None:
    settings = live_settings.model_copy(update={"ops_telemetry_active": True})
    names = {role: f"{role}-{uuid4().hex[:8]}" for role in ("operator", "admin")}
    headers = {
        role: {**AUTH, "x-weather-admin-actor": name, "x-kor-travel-weather-roles": role}
        for role, name in names.items()
    }
    since = _cursor(repository)
    with TestClient(create_app(settings, repository)) as client:

        def act(role: str, body: dict[str, object]):
            return client.post(
                f"{OPS}/actions", json={"reason": "시험 동작", **body},
                headers={**headers[role], "Idempotency-Key": str(uuid4())},
            )

        rids = {}
        for role in names:
            # 없는 장애를 확인 처리하면 막히지만 누가 했는지는 남는다.
            done = act(role, {
                "action": "failure.ack", "target": {"kind": "signature", "id": f"none-{role}"},
            })
            assert done.json()["code"] == "SIGNATURE_NOT_FOUND"
            rids[role] = done.headers["x-request-id"]
        refused = {}
        for role, action, target, status in (
            ("operator", "run.force_terminate", {"kind": "run", "id": str(uuid4())}, 403),
            ("admin", "sensor.stop", {"kind": "sensor", "id": "빈 칸"}, 422),
        ):
            response = act(role, {"action": action, "target": target})
            assert response.status_code == status
            refused[role] = response.headers["x-request-id"]

        def logs(viewer: str, **params: object) -> list[dict[str, object]]:
            response = client.get(f"{OPS}/logs", headers=headers[viewer], params=params)
            assert response.status_code == 200, response.text
            return response.json()["data"]["items"]

        everyone, own = set(names.values()), {names["operator"]}
        for viewer, seen in (("operator", own), ("admin", everyone)):
            for params in ({"minutes": 15}, {}):
                actors = {row["actor"] for row in logs(viewer, source="audit", **params)}
                assert actors & everyone == seen
                assert viewer == "admin" or actors == own
            overview = client.get(f"{OPS}/overview", headers=headers[viewer]).json()["data"]
            assert {row["actor"] for row in overview["recent_actions"]} & everyone == seen
            assert overview["recent_actions_scope"] == ("all" if viewer == "admin" else "own")
            timeline = client.get(f"{OPS}/timeline/{rids['admin']}", headers=headers[viewer])
            kinds = {row["kind"] for row in timeline.json()["data"]["items"]}
            assert ("action" in kinds) == (viewer == "admin")

        # 거절된 동작은 요청 기록에 계정 이름이 남고, 운영자에게는 남의 이름을 가린다.
        deadline = time.monotonic() + 15
        for role, rid in refused.items():
            while not (found := logs("admin", source="request", minutes=15, q=rid)):
                assert time.monotonic() < deadline, "요청 기록이 저장되지 않았다"
                time.sleep(0.2)
            assert [row["actor"] for row in found] == [names[role]]
            [shown] = logs("operator", source="request", minutes=15, q=rid)
            assert shown["actor"] == (names[role] if role == "operator" else None)

        subs = base64.urlsafe_b64encode(json.dumps(
            [{"sub_id": "a", "topic": "action", "since": since}]
        ).encode()).decode().rstrip("=")
        for role, seen in (("operator", False), ("admin", True)):
            topics = client.get(f"{OPS}/capabilities", headers=headers[role]).json()["data"]
            assert ("action" in topics["topics"]) is seen
        hidden = client.get(
            f"{OPS}/live/events", headers=headers["operator"], params={"subs": subs}
        )
        assert hidden.status_code == 200 and hidden.json()["data"]["events"] == []
        events = client.get(f"{OPS}/live/events", headers=headers["admin"], params={"subs": subs})
        assert {row["data"]["actor"] for row in events.json()["data"]["events"]} >= everyone
