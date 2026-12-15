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
    scopes: tuple[str, ...] = ("ops:read", "ops:logs"),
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
        with _connect(client, _ticket(scopes=("ops:read",))) as ws:
            assert ws.receive_json()["topics_allowed"] == ["failure.signature"]
            ws.send_json({"type": "subscribe", "id": "audit", "subs": [
                {"topic": "action", "sub_id": "a", "since": "0"},
            ]})
            assert ws.receive_json()["code"] == "SCOPE_DENIED"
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


def test_telemetry_commit_stream_reconnect_then_poll(live_settings, repository: WeatherRepository):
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
            ("ops:logs", "logs", ["failure.signature", "action", "log.tail"]),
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
