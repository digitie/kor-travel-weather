# SPDX-License-Identifier: GPL-3.0-or-later
# SPDX-FileCopyrightText: 2026 Youn-sok Choi (digitie)
# Origin: kor-travel-transport@1c52b06a scripts/dagster-transport-quiesce.py
# Derived-From: kor-travel-docker-manager@824083ee0a00b8e96f47a910b63f92780683ca61
#   backend/src/kor_travel_docker_manager/services/service_release_core_candidate.py (_quiet)
# Modified: 2026-12-15 — 배포 전 전체 활성 실행의 완전성과 위치 판정을 분리했다.
"""전체 위치를 조회한 배포 도구 전용 판정. 조회 권한을 부여하는 근거로 쓰지 않는다."""

from typing import Literal

_Verdict = Literal["target", "other", "ambiguous"]


class IncompleteActiveRuns(ValueError):
    """전체 활성 실행을 확인할 수 없다."""


def _identifier(value: object) -> bool:
    return isinstance(value, str) and bool(value) and not any(c.isspace() for c in value)


def _classify(row: dict, location: str) -> _Verdict:
    tags = row.get("tags")
    if not isinstance(tags, list):
        raise IncompleteActiveRuns
    locations = []
    for tag in tags:
        if not isinstance(tag, dict) or not _identifier(tag.get("key")):
            raise IncompleteActiveRuns
        if not isinstance(tag.get("value"), str):
            raise IncompleteActiveRuns
        if tag["key"] == "dagster/code_location":
            locations.append(tag["value"])

    origin = row.get("repositoryOrigin")
    name = None
    if origin is not None:
        if not isinstance(origin, dict):
            return "ambiguous"
        name = origin.get("repositoryLocationName")
        if not _identifier(name):
            return "ambiguous"

    if len(locations) > 1 or (locations and not _identifier(locations[0])):
        return "ambiguous"
    tagged = locations[0] if locations else None
    if name is not None and tagged is not None and name != tagged:
        return "ambiguous"
    owner = name or tagged
    if owner is None:
        return "ambiguous"
    return "target" if owner == location else "other"


def assess_active_runs(result: object, *, location: str, limit: int) -> tuple[_Verdict, ...]:
    """상위 GraphQL 오류를 거절한 뒤 runsOrError를 순서대로 판정한다."""
    if (
        not _identifier(location)
        or type(limit) is not int
        or not 1 <= limit <= 1000
        or not isinstance(result, dict)
        or result.get("__typename") != "Runs"
    ):
        raise IncompleteActiveRuns
    rows = result.get("results")
    if not isinstance(rows, list) or len(rows) >= limit:
        raise IncompleteActiveRuns
    seen = set()
    verdicts = []
    for row in rows:
        if not isinstance(row, dict) or not _identifier(row.get("runId")) or row["runId"] in seen:
            raise IncompleteActiveRuns
        seen.add(row["runId"])
        verdicts.append(_classify(row, location))
    return tuple(verdicts)
