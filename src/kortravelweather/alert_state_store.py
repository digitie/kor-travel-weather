"""발표 게시·재구성·보존 정리가 공유하는 구역별 파생 상태."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from itertools import batched

from sqlalchemy import delete, select, text
from sqlalchemy.orm import Session

from .alert_events import AlertEvent
from .alert_state_fold import FoldedAlert, Observation, fold_alert_events
from .repository import WeatherAlertEventRow, WeatherAlertStateRow

Key = tuple[str, str]


def lock_alert_states(session: Session) -> None:
    # 발표는 전국 한 묶음이다. 빈 키의 첫 INSERT와 전체 재구성도 같은 순서로 직렬화한다.
    session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended('weather.alert.states',0))")
    )


def _history(session: Session, keys: set[Key] | None) -> dict[Key, list[Observation]]:
    stmt = select(WeatherAlertEventRow.first_seen_at, WeatherAlertEventRow.event)
    if keys is not None:
        stmt = stmt.where(WeatherAlertEventRow.area_code.in_({area for area, _ in keys}))
    grouped: dict[Key, list[Observation]] = defaultdict(list)
    for seen, payload in session.execute(stmt):
        key = payload["area_code"], payload["warn_var"]
        # 알 수 없는 원천 코드는 원문 이력에 남기되 비정상 길이로 게시 전체를 막지 않는다.
        if not all(0 < len(code) <= 32 for code in key):
            continue
        if keys is None or key in keys:
            grouped[key].append(Observation(AlertEvent.model_validate(payload), seen))
    return grouped


def _write(row: WeatherAlertStateRow, state: FoldedAlert) -> None:
    last = state.latest.event
    display = state.issue or state.release or last
    row.warn_stress = display.warn_stress if display.stress_name is not None else None
    row.status = "active" if state.issue else "released" if state.release else "unknown"
    row.starts_at = state.issue.starts_at if state.issue else None
    row.ends_at = state.release.ends_at if state.release else None
    row.last_issued_at = last.issued_at
    row.last_first_seen_at = state.latest.first_seen_at
    row.last_event_id = last.event_id
    row.needs_review = state.needs_review
    row.event = display.model_dump(mode="json")


def project_alert_states(session: Session, keys: set[Key] | None = None) -> int:
    """호출자가 writer 잠금을 보유한다. None은 전체, 빈 집합은 재수집이다."""
    if keys is not None and not keys:
        return 0
    grouped = _history(session, keys)
    stmt = select(WeatherAlertStateRow).execution_options(populate_existing=True)
    if keys is not None:
        stmt = stmt.where(WeatherAlertStateRow.area_code.in_({area for area, _ in keys}))
    existing = {(r.area_code, r.warn_var): r for r in session.scalars(stmt)}
    count = 0
    for key in sorted(keys if keys is not None else grouped.keys() | existing.keys()):
        state = fold_alert_events(grouped.get(key, ()))
        row = existing.get(key)
        if state is None:
            if row is not None:
                session.delete(row)
            continue
        if row is None:
            row = WeatherAlertStateRow(area_code=key[0], warn_var=key[1])
            session.add(row)
        _write(row, state)
        count += 1
    session.flush()
    return count


def rebuild_alert_states(session: Session) -> int:
    """초기 적재·복구에 사용한다. commit은 호출자가 맡는다."""
    from .location_alert_areas import refresh_location_alert_areas

    lock_alert_states(session)
    count = project_alert_states(session)
    refresh_location_alert_areas(session)
    return count


def purge_expired_observations(session: Session, cutoff: datetime, now: datetime) -> int:
    """열린 상태의 근거와 최근 이력을 남긴다. 정리로 취소된 발표가 되살아나면 안 된다."""
    lock_alert_states(session)
    old = WeatherAlertEventRow.first_seen_at < cutoff
    expired = set(session.scalars(select(WeatherAlertEventRow.event_id).where(old)))
    if not expired:
        return 0
    for observations in _history(session, None).values():
        if not any(o.event.event_id in expired for o in observations):
            continue
        state = fold_alert_events(observations)
        recent = [o for o in observations if o.event.event_id not in expired]
        if state is not None:
            end = state.release.ends_at if state.release else None
            opened = state.issue is not None and (end is None or end > now)
            if opened or state.needs_review or recent:
                expired.difference_update(state.evidence_ids())
        kept = [o for o in observations if o.event.event_id not in expired]
        # 늦게 온 원 발표만 남고 취소가 사라지는 등 모호한 경계는 다음 정리까지 보류한다.
        if kept and fold_alert_events(kept) != state:
            expired.difference_update(o.event.event_id for o in observations)
    for ids in batched(sorted(expired), 1000, strict=False):
        session.execute(delete(WeatherAlertEventRow).where(WeatherAlertEventRow.event_id.in_(ids)))
    return len(expired)
