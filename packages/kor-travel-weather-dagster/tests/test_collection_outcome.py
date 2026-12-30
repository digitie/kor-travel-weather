# SPDX-License-Identifier: GPL-3.0-or-later
# SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
# Origin: kor-travel-weather@49547bc3 tests/test_collection_outcome_tags.py
"""정의 모듈 없이 경고 태그의 쓰기 범위와 오류 가림을 확인한다."""

from types import SimpleNamespace
from unittest.mock import Mock

from kortravelcommon.dagster_runtime import escalate_run_tag
from kortravelweather_dagster import collection_outcome
from kortravelweather_dagster.collection_outcome import record_collection_outcome


def test_only_escalate_own_warning_and_hide_storage_errors():
    key = "kortravel/collection-outcome"
    context = Mock(run_id="own")
    instance = context.instance
    record_collection_outcome(context, "success")
    record_collection_outcome(context, "failed")
    instance.get_run_by_id.assert_not_called()
    run = SimpleNamespace(tags={key: "partial"})
    instance.get_run_by_id.return_value = run
    record_collection_outcome(context, "deferred")
    instance.add_run_tags.assert_not_called()
    run.tags[key] = "deferred"
    instance.add_run_tags.side_effect = RuntimeError("private")
    record_collection_outcome(context, "partial")
    instance.get_run_by_id.assert_called_with("own")
    instance.add_run_tags.assert_called_once_with("own", {key: "partial"})
    context.log.warning.assert_called_once_with("COLLECTION_OUTCOME_TAG_DEFERRED")


def test_weather_delegates_only_warning_tags_to_common(monkeypatch):
    assert collection_outcome.escalate_run_tag is escalate_run_tag
    delegate = Mock(wraps=escalate_run_tag)
    monkeypatch.setattr(collection_outcome, "escalate_run_tag", delegate)
    context = Mock(run_id="own")
    context.instance.get_run_by_id.return_value = SimpleNamespace(tags={})
    for outcome in ("success", "failed", "unknown", "deferred", "partial"):
        record_collection_outcome(context, outcome)
    assert delegate.call_count == 2
    for call, outcome in zip(delegate.call_args_list, ("deferred", "partial"), strict=True):
        assert call.args == (
            context, "kortravel/collection-outcome", outcome,
            {"success": 0, "deferred": 1, "partial": 2},
        )
        assert call.kwargs == {"deferred_warning": "COLLECTION_OUTCOME_TAG_DEFERRED"}
