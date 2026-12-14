"""기간 조회가 허용한 표시 값만 검색하는지 검증한다."""

from datetime import UTC, datetime

import pytest
from kortravelweather_api.ops_log_console import _branch, _matches, _project


def test_project_and_search_only_displayed_text():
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
    assert _matches(item, "한글 weather%_")
    for hidden in ("discarded", "operator", "hidden", "complete", "weather_x"):
        assert not _matches(item, hidden)


def test_log_branch_rejects_arbitrary_source():
    with pytest.raises(KeyError):
        _branch("ops_console.ops_call_log")
