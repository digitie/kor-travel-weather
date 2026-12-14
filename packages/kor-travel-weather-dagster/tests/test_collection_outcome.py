# SPDX-License-Identifier: GPL-3.0-or-later
# SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
# Origin: kor-travel-weather@49547bc3 tests/test_collection_outcome_tags.py
"""정의 모듈 없이 경고 태그의 쓰기 범위와 오류 가림을 확인한다."""

from types import SimpleNamespace
from unittest.mock import Mock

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
