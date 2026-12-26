"""구역별 발표 이력에서 현재 상태를 만든다. DB·벽시계와 무관한 계산이다."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

from pydantic import BaseModel

from .alert_events import AlertEvent

AlertDisplayState = Literal["active", "scheduled", "released", "unknown", "unconfirmed"]


class AlertState(Protocol):
    status: str
    starts_at: datetime | None
    ends_at: datetime | None
    last_issued_at: datetime | None
    needs_review: bool
    issue_history: list[dict[str, Any]]


@dataclass(frozen=True)
class Observation:
    event: AlertEvent
    first_seen_at: datetime
    source_record_key: str = ""


class AlertIssue(BaseModel):
    """한 발표의 표시 정보. ends_at만 후속 해제나 다음 발효에서 온다."""

    event: dict[str, Any]
    event_id: str
    issued_at: datetime | None
    first_seen_at: datetime
    source_record_key: str
    starts_at: datetime | None
    ends_at: datetime | None

    @classmethod
    def from_observation(cls, item: Observation) -> AlertIssue:
        event = item.event
        return cls(
            event=event.model_dump(mode="json"),
            event_id=event.event_id,
            issued_at=event.issued_at,
            first_seen_at=item.first_seen_at,
            source_record_key=item.source_record_key,
            starts_at=event.starts_at,
            ends_at=None,
        )


@dataclass(frozen=True)
class FoldedAlert:
    latest: Observation
    issue: AlertEvent | None
    release: AlertEvent | None
    needs_review: bool
    periods: tuple[AlertIssue, ...]
    release_ids: frozenset[str]

    def evidence_ids(self) -> set[str]:
        return {self.latest.event.event_id, *self.release_ids, *(p.event_id for p in self.periods)}


def _order(item: Observation) -> tuple[datetime, int, datetime, str]:
    event = item.event
    # 다른 발표끼리는 같은 발표시각의 변경해제를 먼저 적용한다. 수신 순서와 무관하다.
    priority = {"changed_release": 0, "released": 2, "unknown": 3}.get(event.action, 1)
    return event.issued_at or item.first_seen_at, priority, item.first_seen_at, event.event_id


def _announcements(observations: Iterable[Observation]) -> list[Observation]:
    revisions: dict[str, Observation] = {}
    cancelled: set[str] = set()
    for item in observations:
        key = item.event.announcement_id
        if item.event.action == "cancelled":
            cancelled.add(key)
            continue
        # 같은 발표의 발효시각 정정은 나중에 관측한 값이 이긴다.
        prev = revisions.get(key)
        if prev is None or (item.first_seen_at, item.event.event_id) > (
            prev.first_seen_at,
            prev.event.event_id,
        ):
            revisions[key] = item
    return sorted((v for k, v in revisions.items() if k not in cancelled), key=_order)


def fold_alert_events(observations: Iterable[Observation]) -> FoldedAlert | None:
    """한 (area_code, warn_var)의 관측을 접는다. 취소는 같은 발표에만 적용한다."""
    issue = release = latest = None
    periods: list[AlertIssue] = []
    release_ids: set[str] = set()
    review = False
    for item in _announcements(observations):
        event = item.event
        latest = item
        review = event.action == "unknown"
        if review:
            continue
        if event.action in ("released", "changed_release"):
            if event.ends_at is None:
                review = True
                continue
            release = event
            release_ids.add(event.event_id)
            # 새 등급의 발효 시각보다 앞선 해제는 예약뿐 아니라 현재 구간도 닫는다.
            for period in reversed(periods):
                if period.ends_at is not None and period.ends_at <= event.ends_at:
                    break
                period.ends_at = event.ends_at
            continue

        issue = event
        release = None
        start = event.starts_at
        if start is None or (event.issued_at is not None and start <= event.issued_at):
            # 즉시 발효한 새 발표 앞의 과거 구간은 현재 상태에 필요 없다.
            periods.clear()
            release_ids.clear()
        else:
            # 미래 변경은 기존 효력을 시작 경계까지만 유지한다. 더 늦은 옛 예약은 덮는다.
            while periods and periods[-1].starts_at and periods[-1].starts_at >= start:
                periods.pop()
            if periods:
                prev = periods[-1]
                prev.ends_at = min(prev.ends_at, start) if prev.ends_at else start
        periods.append(AlertIssue.from_observation(item))
    if latest is None:
        return None
    if not periods:
        periods.append(AlertIssue.from_observation(latest))
        periods[-1].ends_at = release.ends_at if release else None
    return FoldedAlert(latest, issue, release, review, tuple(periods), frozenset(release_ids))


def alert_issue_at(row: AlertState, now: datetime) -> AlertIssue:
    """현재 발효 중인 발표, 다음 예약, 마지막 종료 발표 순으로 고른다."""
    if now.utcoffset() is None:
        raise ValueError("ALERT_NAIVE_TIME")
    for payload in row.issue_history:
        issue = AlertIssue.model_validate(payload)
        if issue.ends_at is None or now < issue.ends_at:
            return issue
    return AlertIssue.model_validate(row.issue_history[-1])


def alert_state_at(row: AlertState, now: datetime) -> AlertDisplayState:
    """시작은 포함하고 종료는 제외한다. 수집 지연은 별도 축이다."""
    if now.utcoffset() is None:
        raise ValueError("ALERT_NAIVE_TIME")
    if row.needs_review or row.status == "unknown":
        return "unknown"
    start, end = row.starts_at, row.ends_at
    if row.issue_history:
        visible = alert_issue_at(row, now)
        start, end = visible.starts_at, visible.ends_at
    if row.status == "released" or (end is not None and end <= now):
        return "released"
    if row.last_issued_at is None:
        return "unknown"
    if now >= row.last_issued_at + timedelta(days=7):
        return "unconfirmed"
    if start is not None and now < start:
        return "scheduled"
    return "active"
