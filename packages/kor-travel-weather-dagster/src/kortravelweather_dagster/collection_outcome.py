# SPDX-License-Identifier: GPL-3.0-or-later
# SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
# Origin: kor-travel-weather@49547bc3
# Source: packages/kor-travel-weather-dagster/src/kortravelweather_dagster/definitions.py
# Derived-From: _record_collection_outcome
# Modified: 2026-12-14 — 공통 실행 태그 상향 도우미를 사용한다.
"""수집 결과 경고를 자기 실행에만 기록한다."""

from typing import Any

from kortravelcommon.dagster_runtime import escalate_run_tag

#: 수집 결과(success·partial·deferred)를 적는 run tag.
COLLECTION_OUTCOME_TAG = "kortravel/collection-outcome"


def record_collection_outcome(context: Any, outcome: str) -> None:
    if outcome in {"partial", "deferred"}:
        escalate_run_tag(
            context,
            COLLECTION_OUTCOME_TAG,
            outcome,
            {"success": 0, "deferred": 1, "partial": 2},
            deferred_warning="COLLECTION_OUTCOME_TAG_DEFERRED",
        )
