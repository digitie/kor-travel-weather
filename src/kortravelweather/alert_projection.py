"""위치 묶음을 구역에 연결한다. 같은 구역의 상태와 원천 키는 한 번만 읽는다."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select, text, true

from .alert_area_mapping import area_mapping, scope_at
from .alert_events import ALERT_DATASET, ALERT_PROVIDER, ALERT_VERSION
from .alert_state_fold import AlertIssue, alert_issue_at, alert_state_at
from .repository import (
    _OTHER_ALERT_PREDICATE,
    SyncRunRow,
    WeatherAlertStateRow,
    WeatherCurrentValueRow,
    WeatherLocationAlertAreaRow,
    WeatherRepository,
)


class AlertContext(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mapping_status: Literal["exact", "partial", "unknown"]
    collection_status: Literal["fresh", "delayed", "unavailable"]
    last_success_at: datetime | None
    evaluated_at: datetime
    marine_coverage: Literal["not_checked"] = "not_checked"
    total_count: int
    truncated: bool


@dataclass(frozen=True)
class AlertProjection:
    context: AlertContext
    items: list[dict[str, Any]]
    extended: bool = True
    has_other_providers: bool = False
    # 일부 구역의 특보나 응답에서 뺀 특보가 끝나지 않았다. 기본 응답은 이 표시로만 알린다.
    open_unconfirmed: bool = False

    @property
    def public_context(self) -> AlertContext | None:
        return self.context if self.extended else None

    @property
    def unverified(self) -> bool:
        return (
            self.context.mapping_status == "unknown"
            or self.context.collection_status != "fresh"
            or (self.context.mapping_status == "partial" and self.open_unconfirmed)
        )


def _fields(issue: AlertIssue, area_name: str, state: str) -> dict[str, Any]:
    event = issue.event
    warning = event.get("warning_name") or "기상특보"
    stress = event.get("stress_name")
    return dict(
        value_id=issue.event_id, event_id=issue.event_id,
        area_code=event["area_code"], area_name=area_name,
        alert_state=state, provider=ALERT_PROVIDER, dataset_key=ALERT_DATASET,
        weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
        metric_name=warning, value_text=warning + (stress or ""), severity=stress,
        issued_at=issue.issued_at, valid_from=issue.starts_at, valid_until=issue.ends_at,
        target_at=issue.starts_at or issue.issued_at or issue.first_seen_at,
        known_at=issue.first_seen_at, collected_at=issue.first_seen_at,
        normalization_version=event.get("normalization_version", ALERT_VERSION),
        source_record_key=issue.source_record_key,
    )


def read_alerts(
    repo: WeatherRepository, location_ids: Sequence[str], *, include_partial: bool, now: datetime,
    limit: int = 80,
) -> dict[str, AlertProjection] | None:
    """한 문장에서 같은 시점의 수집·대응·상태를 읽는다. None은 지역 수집 전이다."""
    if not location_ids:
        return {}
    if include_partial:
        limit = min(3, limit)
    detailed: set[str] = set()
    run = SyncRunRow
    area = WeatherLocationAlertAreaRow
    state = WeatherAlertStateRow
    filters = (run.provider == ALERT_PROVIDER, run.dataset_key == ALERT_DATASET)
    latest = select(run.status).where(*filters).order_by(
        run.started_at.desc(), run.run_id.desc(),
    ).limit(1)
    success = select(run.finished_at).where(
        *filters, run.status == "success", run.finished_at.is_not(None),
    ).order_by(run.finished_at.desc()).limit(1)
    # 0070 부분 색인의 조건을 그대로 쓴다. 후보가 없으면 타 공급자 본문 조회를 생략한다.
    other = select(WeatherCurrentValueRow.location_id).where(
        WeatherCurrentValueRow.location_id.in_(location_ids), text(_OTHER_ALERT_PREDICATE),
    ).exists()
    info = select(
        latest.scalar_subquery().label("last_status"),
        success.scalar_subquery().label("last_success"),
        select(state.area_code).exists().label("has_state"),
        other.label("has_other"),
    ).subquery()
    # 위치별로 상태 JSON을 복제하지 않도록 구역·범위별로 먼저 묶는다.
    groups = select(
        area.area_code, area.scope, func.array_agg(area.location_id).label("locations"),
    ).where(
        area.location_id.in_(location_ids), area.mapping_version == area_mapping()["version"],
    ).group_by(area.area_code, area.scope).subquery()
    statement = select(info, groups, state).select_from(info).outerjoin(
        groups, true(),
    ).outerjoin(state, state.area_code == groups.c.area_code)
    scopes: dict[str, set[str]] = defaultdict(set)
    open_unconfirmed: set[str] = set()
    values: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with repo._session_factory() as session:
        records = session.execute(statement).all()
    # 왼쪽은 설치 전체의 수집 상태 한 행이다. 대응이 전혀 없어도 결과가 있다.
    status, last, has_state, has_other = records[0][:4]
    if status is None and not has_state:
        return None
    for *_, code, scope, ids, row in records:
        if code is None:
            continue
        current = scope_at(code, now, include_partial=True)
        if not current:
            continue
        if current["scope_status"] != "verified":
            scope = "partial"
        if any(len(prefix) >= 5 for prefix in current["bjd_prefixes"]):
            detailed.update(ids)
        for loc in ids:
            scopes[loc].add(scope)
        if row is None:
            continue
        display = alert_state_at(row, now)
        if display == "released":
            continue
        dated = scope_at(code, row.last_issued_at, include_partial=True) is not None
        shown = dated and (include_partial or (scope == "exact" and display == "active"))
        if scope != "exact" or not shown:
            open_unconfirmed.update(ids)
        if not shown:
            continue
        issue = alert_issue_at(row, now)
        area_info = scope_at(code, issue.issued_at, include_partial=True)
        if area_info is None:
            continue
        label = {"unknown": "needs_review", "unconfirmed": "expiry_unconfirmed"}.get(
            display, display,
        )
        fields = _fields(issue, area_info["area_name"], label)
        for loc in ids:
            values[loc].append(dict(fields, location_id=loc, scope=scope))
    fresh = (last is not None and now - timedelta(minutes=15) <= last <= now
             and status in {"success", "running"})
    result = {}
    for loc in location_ids:
        items = values[loc]
        items.sort(key=lambda item: (
            item["alert_state"] != "active", item["scope"] != "exact",
            -(item["issued_at"] or item["known_at"]).timestamp(), item["event_id"],
        ))
        context = AlertContext(
            mapping_status="unknown" if loc not in detailed else (
                "partial" if "partial" in scopes[loc] else "exact"
            ),
            collection_status="unavailable" if last is None else "fresh" if fresh else "delayed",
            last_success_at=last, evaluated_at=now, total_count=len(items),
            truncated=len(items) > limit,
        )
        result[loc] = AlertProjection(
            context, items[:limit], has_other_providers=has_other,
            open_unconfirmed=loc in open_unconfirmed,
        )
    return result
