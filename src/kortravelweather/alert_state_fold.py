"""구역별 발표 이력에서 현재 상태를 만든다. DB·벽시계와 무관한 계산이다."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, Protocol

from .alert_events import AlertEvent

AlertDisplayState = Literal["active", "scheduled", "released", "unknown", "unconfirmed"]


class AlertState(Protocol):
    status: str
    starts_at: datetime | None
    ends_at: datetime | None
    last_issued_at: datetime | None
    needs_review: bool


@dataclass(frozen=True)
class Observation:
    event: AlertEvent
    first_seen_at: datetime


@dataclass(frozen=True)
class FoldedAlert:
    latest: Observation
    issue: AlertEvent | None
    release: AlertEvent | None
    needs_review: bool

    def evidence_ids(self) -> set[str]:
        return {
            event.event_id
            for event in (self.latest.event, self.issue, self.release)
            if event is not None
        }


def _order(item: Observation) -> tuple[datetime, datetime, int, str]:
    event = item.event
    # 같은 시각의 변경해제와 변경발표는 새 등급을 남긴다. 회차를 추정하지 않는다.
    priority = {
        "released": 2,
        "changed_release": 0,
        "unknown": 3,
    }.get(event.action, 1)
    return event.issued_at or item.first_seen_at, item.first_seen_at, priority, event.event_id


def fold_alert_events(observations: Iterable[Observation]) -> FoldedAlert | None:
    """한 (area_code, warn_var)의 관측을 접는다. 취소는 같은 발표에만 적용한다."""
    revisions: dict[str, Observation] = {}
    cancelled: set[str] = set()
    for item in observations:
        key = item.event.announcement_id
        if item.event.action == "cancelled":
            # 취소가 먼저 도착해도 뒤늦은 원 발표로 다시 발효시키지 않는다.
            cancelled.add(key)
            continue
        previous = revisions.get(key)
        if previous is None or _order(previous) < _order(item):
            revisions[key] = item

    issue = release = latest = None
    review = False
    for item in sorted(revisions.values(), key=_order):
        event = item.event
        if event.announcement_id in cancelled:
            continue
        latest = item
        review = event.action == "unknown"
        if review:
            continue
        if event.action in ("released", "changed_release"):
            if event.ends_at is None:
                review = True
                continue
            release = event
        else:
            issue = event
            release = None
    if latest is None:
        return None
    return FoldedAlert(latest, issue, release, review)


def alert_state_at(row: AlertState, now: datetime) -> AlertDisplayState:
    """시작은 포함하고 종료는 제외한다. 수집 지연은 별도 축이다."""
    if now.utcoffset() is None:
        raise ValueError("ALERT_NAIVE_TIME")
    if row.needs_review or row.status == "unknown":
        return "unknown"
    if row.status == "released" or (row.ends_at is not None and row.ends_at <= now):
        return "released"
    if row.last_issued_at is None:
        return "unknown"
    if now >= row.last_issued_at + timedelta(days=7):
        return "unconfirmed"
    if row.starts_at is not None and now < row.starts_at:
        return "scheduled"
    return "active"
