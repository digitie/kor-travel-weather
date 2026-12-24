"""기간 조회가 허용한 표시 값만 검색하는지 검증한다."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi import Request
from kortravelcommon.ops.cursor import CursorCodec, query_fingerprint
from kortravelweather_api import ops_log_console
from kortravelweather_api.ops_live import OpsHttpError
from kortravelweather_api.ops_log_console import _KIND, _branch, _LogCursor, _project
from kortravelweather_api.ops_query import ReadQuery, safe_call_url
from kortravelweather_api.ops_redaction import WeatherRedaction
from sqlalchemy.ext.asyncio import AsyncConnection

from kortravelweather.settings import WeatherSettings


def test_project_only_displayed_text():
    record = {
        "log_id": "l_1",
        "source": "system",
        "at": datetime.now(UTC),
        "level": "DEBUG",
        "message": "한글 Weather%_ https://fixture.test/a?x=discarded",
        "request_id": None,
        "run_id": None,
        "event": "started",
        "logger": "service",
        "actor": "operator",
        "detail": {
            "status": "complete\nhidden",
            "step_key": ["hidden"],
            "error_code": "password=hidden " + "x" * 5000 + "\nhidden",
            "attempt": 2,
        },
    }
    item = _project(record, "weather", WeatherRedaction())
    assert item.detail == {
        "status": "complete", "attempt": 2,
        "error_code": ("password=[REDACTED] " + "x" * 5000)[:4096],
    }
    assert item.request_id is None and item.run_id is None
    assert item.message == "한글 Weather%_ https://fixture.test/a"
    assert item.actor == "operator"


def test_log_branch_rejects_arbitrary_source():
    with pytest.raises(KeyError):
        _branch("ops_console.ops_call_log")


def test_legacy_log_position_is_signed_and_bound_to_ledger():
    codec = CursorCodec({"test": bytes(32)}, "test")
    query = ReadQuery(Request({"type": "http"}), codec)
    filters = {"ledger": "original", "page_size": 1}
    anchor = datetime.now(UTC).isoformat()
    previous = codec.encode(
        kind=_KIND, fingerprint=query_fingerprint(_KIND, filters),
        key=[anchor, "17", anchor, "system", "old-id"],
    )
    adapter = _LogCursor(query, filters)
    position = adapter.decode(previous, kind="ops.logs", fingerprint="fp")
    assert position == {"anchor": anchor, "at": anchor, "log_id": "system:old-id"}
    assert adapter.seq == 17 and adapter.legacy
    renewed = adapter.sign(position)
    replaced = _LogCursor(query, filters | {"ledger": "new"})
    with pytest.raises(OpsHttpError, match="CURSOR_TAMPERED"):
        replaced.decode(renewed, kind="ops.logs", fingerprint="fp")


@pytest.mark.parametrize("url", [
    "//hidden.test/a", "ftp://hidden/a", "https://[hidden", "bad",
    "https://user:hidden?x@fixture.test/path", "https://fixture.test:70000/path",
])
def test_untrusted_call_url_is_hidden(url):
    assert safe_call_url(url) == "[REDACTED]"

@pytest.mark.asyncio
async def test_resume_uses_snapshot_and_signed_sequence_before_binding(monkeypatch):
    monkeypatch.setattr(ops_log_console, "_SEARCH_LIMIT", 1)
    codec = CursorCodec({"test": bytes(32)}, "test")
    conn = Mock(spec=AsyncConnection)
    at = datetime.now(UTC)
    bindings = []

    @asynccontextmanager
    async def stream(sql, params):
        bindings.append(params)

        async def rows():
            for key in ("b", "a"):
                if key >= params.get("log_id", "z"):
                    continue
                fields = {
                    "at": at, "source": "system", "level": "INFO", "detail": {},
                    "log_id": key, "message": "hit" if key == "a" else "miss",
                    "logger": None, "event": None, "actor": None, "request_id": None,
                    "run_id": None,
                }
                yield SimpleNamespace(_mapping=fields, log_id=key, display_id=f"shown-{key}")

        yield rows()

    conn.stream = stream

    async def read(seq, cursor=None):
        query = ReadQuery(Request({"type": "http"}), codec)
        query.meta.live_cursor = seq
        data = await ops_log_console.read_console_logs(
            query, conn, app_name="weather", source="system", minutes=15, levels=["INFO"],
            q="hit", page_size=2, cursor=cursor, redaction=WeatherRedaction(), audit_actor=None,
        )
        return data, query.meta

    first, meta = await read("17")
    assert not first.items and meta.sources[-1].reason == "LOG_SEARCH_LIMIT"
    second, later = await read("49", meta.page.next_cursor)
    assert [item.log_id for item in second.items] == ["shown-a"]
    assert later.generated_at == meta.generated_at and later.page.next_cursor is None
    assert bindings[1]["event_seq"] == 17 and bindings[1]["log_id"] == "b"
    assert first.first_cursor == second.first_cursor
    conn.close.assert_not_called()


@pytest.mark.parametrize("rid", [
    "abcdef02-1234-4567-89ab-abcdef123456",
    "abcdef02-1234-7567-89ab-abcdef123456",
    "01arz3ndektsv4ra0101234567",
])
def test_short_secrets_do_not_break_ids_or_secret_assignments(rid):
    redaction = WeatherRedaction(WeatherSettings(
        environment="development", admin_token="a", metrics_token="Bearer",
        database_url="postgresql://user:p@db/test",
    ))
    row = redaction.observation({
        "source": "audit", "request_id": rid, "run_id": rid, "ref": rid,
        "message": "password=hidden", "detail": [{"note": "password=hidden", "pwd": "hidden"}],
    })
    assert row["source"] == "audit"
    assert redaction.protect(rid) == row["request_id"] == row["run_id"] == row["ref"] == rid
    assert "hidden" not in str(row)
    assert redaction.message("password=hidden", 4096) == "password=[REDACTED]"
    assert redaction.message("alias=p", 4096) == "alias=[REDACTED]"
    assert redaction.message("p error", 4096) == "[REDACTED] error"
    assert "hidden" not in redaction.message("Bearer hidden", 4096)


def test_only_top_level_observation_ids_get_the_pii_exception():
    rid = "abcdef02-1234-4567-89ab-abcdef123456"
    row_id = "l_aaaaaaaabbbb4abc9aaaa01012345678"
    redaction = WeatherRedaction()
    row = redaction.observation({
        "request_id": rid, "log_id": row_id, "message": rid,
        "detail": [{"request_id": rid, "log_id": row_id, "plain": row_id, "note": "[SQL: private]",
                    "url": "https://user:private@fixture.test/a?x=private#private"}],
    })
    assert row["request_id"] == rid and row["log_id"] == row_id
    # 예외는 최상위 관측 id뿐: 중첩된 같은 꼴의 id는 일반 필드와 같은 가림을 받는다(가림 결과 자체는
    # common 규칙이 정한다 — 1.8.0부터 UUID 안 숫자열은 전화번호로 보지 않는다).
    assert row["detail"][0]["request_id"] == row["message"]
    assert row["detail"][0]["log_id"] == row["detail"][0]["plain"]
    assert "private" not in str(row)
    assert row["detail"][0]["url"] == "https://fixture.test/a"


def test_explicit_secrets_win_even_for_valid_ids_and_nested_aliases():
    rid = "abcdef02-1234-4567-89ab-abcdef123456"
    redaction = WeatherRedaction(WeatherSettings(
        environment="development", database_url="postgresql+psycopg://user:db%40pa%20ss@db/test",
        metrics_token=rid, service_read_token="sample-read-secret",
        ops_live_ticket_secret="sample-ticket-secret", valkey_url="redis://:cache-pass@host/0",
        data_go_kr_service_key="sample-provider-secret", admin_token="sample-admin-secret",
    ))
    for secret in (
        rid, "sample-read-secret", "sample-ticket-secret", "sample-provider-secret",
        "sample-admin-secret", "db@pa ss", "db%40pa%20ss", "db%40pa+ss", "cache-pass",
    ):
        for value in (secret, f"other={secret}"):
            row = redaction.observation({
                "request_id": value, "ref": value, "message": value,
                "detail": [{"other": value, "list": [value]}],
            })
            assert row["message"] == row["request_id"] == row["ref"] == "[REDACTED]"
            assert row["detail"] == [{"other": "[REDACTED]", "list": ["[REDACTED]"]}]
            assert redaction.message(value, 4096) == "[REDACTED]"


def test_short_secrets_inside_id_fields_only_survive_in_valid_top_level_ids():
    redaction = WeatherRedaction(WeatherSettings(
        environment="development", database_url="postgresql://user:abcd@db/test",
        metrics_token="r",
    ))
    rid = "00000000-abcd-4567-89ab-abcdef123456"
    key = "r_aaaaaaaabbbb4abc9aaaa01012345678"
    row = redaction.observation({
        "request_id": rid, "ref": rid, "run_id": rid, "request_log_id": key,
        "call_id": "alias-abcd", "message": "xabcd abcd4 _abcd_",
        "detail": {"request_id": rid},
    })
    assert row["request_id"] == row["run_id"] == row["ref"] == rid
    assert row["request_log_id"] == key
    assert row["call_id"] == "alias-[REDACTED]"
    assert row["message"] == "xabcd abcd4 _[REDACTED]_"
    assert row["detail"]["request_id"] == rid.replace("-abcd-", "-[REDACTED]-")
