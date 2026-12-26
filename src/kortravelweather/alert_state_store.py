"""발표 게시·재구성·보존 정리가 공유하는 구역별 파생 상태."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from itertools import batched

from sqlalchemy import delete, select, text, tuple_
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
    table = WeatherAlertEventRow
    stmt = select(table.first_seen_at, table.event, table.source_record_key)
    if keys is not None:
        stmt = stmt.where(
            tuple_(table.area_code, table.event["warn_var"].as_string()).in_(sorted(keys))
        )
    grouped: dict[Key, list[Observation]] = defaultdict(list)
    for seen, payload, source in session.execute(stmt):
        key = payload["area_code"], payload["warn_var"]
        grouped[key].append(Observation(AlertEvent.model_validate(payload), seen, source))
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
    row.issue_history = [period.model_dump(mode="json") for period in state.periods]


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
        # 비정상 코드는 원문 보존 후 GC 대상으로만 취급한다.
        if not all(0 < len(code) <= 32 for code in key):
            continue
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
    refresh_location_alert_areas(session, rebuild=True)
    return count


def _expired_ids(observations: list[Observation], cutoff: datetime, now: datetime) -> set[str]:
    # 지금은 B가 최신이어도 훗날 B가 취소되면 A의 관측 전체가 다시 필요하다.
    # 발표별로 한 관측이라도 남기면 같은 발표의 취소·시각 정정도 함께 남긴다.
    retained = {o.event.announcement_id for o in observations if o.first_seen_at >= cutoff}
    # 늦게 관측한 옛 발표가 남으면 그 뒤의 해제 및 해제 취소도 한 묶음이다.
    # 최신 발표가 취소돼도 이미 해제된 특보가 다시 열리지 않아야 한다.
    if retained:
        first = min(
            o.event.issued_at or o.first_seen_at
            for o in observations if o.event.announcement_id in retained
        )
        retained.update(
            o.event.announcement_id for o in observations
            if o.event.action in ("released", "changed_release")
            and (o.event.issued_at or o.first_seen_at) >= first
        )
    state = fold_alert_events(observations)
    if state is not None:
        end = state.release.ends_at if state.release else None
        opened = state.issue is not None and (end is None or end > now)
        if opened or state.needs_review or retained:
            proof = state.evidence_ids()
            retained.update(
                o.event.announcement_id for o in observations if o.event.event_id in proof
            )
    return {o.event.event_id for o in observations if o.event.announcement_id not in retained}


def purge_expired_observations(session: Session, cutoff: datetime, now: datetime) -> int:
    """만료 관측이 있는 구역·종류의 이력만 묶어서 읽는다."""
    lock_alert_states(session)
    table = WeatherAlertEventRow
    targets = (
        select(table.area_code, table.event["warn_var"].as_string())
        .where(table.first_seen_at < cutoff)
        .distinct()
    )
    count = 0
    for batch in batched(session.execute(targets), 128, strict=False):
        keys = {(area, warn) for area, warn in batch}
        expired = set()
        for key, observations in _history(session, keys).items():
            if not all(0 < len(code) <= 32 for code in key):
                expired.update(o.event.event_id for o in observations if o.first_seen_at < cutoff)
            else:
                expired.update(_expired_ids(observations, cutoff, now))
        for ids in batched(sorted(expired), 1000, strict=False):
            session.execute(delete(table).where(table.event_id.in_(ids)))
        count += len(expired)
    return count
