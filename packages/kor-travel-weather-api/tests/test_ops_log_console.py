"""기간 조회가 허용한 표시 값만 검색하는지 검증한다."""

from datetime import UTC, datetime

import pytest
from fastapi import Request
from kortravelcommon.ops.cursor import CursorCodec, query_fingerprint
from kortravelweather_api.ops_live import OpsHttpError
from kortravelweather_api.ops_log_console import _KIND, _branch, _LogCursor, _project
from kortravelweather_api.ops_query import ReadQuery, safe_call_url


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
        "detail": {"status": "complete", "step_key": ["hidden"]},
    }
    item = _project(record, "weather", lambda value, limit: value[:limit])
    assert item.detail == {"status": "complete"}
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
