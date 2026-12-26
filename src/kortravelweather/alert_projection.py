"""위치 묶음을 구역에 연결한다. 같은 구역의 상태와 원천 키는 한 번만 읽는다."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict
from sqlalchemy import select

from .alert_area_mapping import area_mapping, scope_at
from .alert_events import ALERT_DATASET, ALERT_PROVIDER, ALERT_VERSION
from .alert_state_fold import AlertIssue, alert_issue_at, alert_state_at
from .repository import (
    SyncRunRow,
    WeatherAlertStateRow,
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

    @property
    def public_context(self) -> AlertContext | None:
        return self.context if self.extended else None

    @property
    def unverified(self) -> bool:
        return self.context.mapping_status != "exact" or self.context.collection_status != "fresh"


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
    """최대 세 번의 일괄 조회. None은 지역 수집을 시작하지 않은 기존 설치에만 허용한다."""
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
    links: dict[str, list[tuple[str, str]]] = defaultdict(list)
    values: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with repo._session_factory() as session:
        status, last = session.execute(
            select(latest.scalar_subquery(), success.scalar_subquery()),
        ).one()
        # 초기 대응표만 설치된 시점도 있다. 요청에 들어온 이웃의 주소에 따라
        # 같은 위치가 복제 특보와 구역별 상태 사이를 오가지 않도록 설치 단위로 정한다.
        if (not include_partial and status is None
                and not session.scalar(select(select(state.area_code).exists()))):
            return None
        for loc, code, scope in session.execute(select(
            area.location_id, area.area_code, area.scope,
        ).where(
            area.location_id.in_(location_ids), area.mapping_version == area_mapping()["version"],
        )):
            current = scope_at(code, now, include_partial=True)
            if current:
                if current["scope_status"] != "verified":
                    scope = "partial"
                if any(len(prefix) >= 5 for prefix in current["bjd_prefixes"]):
                    detailed.add(loc)
                links[loc].append((code, scope))
        codes = {code for pairs in links.values() for code, scope in pairs
                 if include_partial or scope == "exact"}
        if codes:
            # 마지막 관측은 해제·예약일 수 있다. 표시하는 발표의 근거는 한 벌로 고른다.
            for row in session.scalars(select(state).where(state.area_code.in_(codes))):
                if scope_at(row.area_code, row.last_issued_at, include_partial=True) is None:
                    continue
                issue = alert_issue_at(row, now)
                area_info = scope_at(row.area_code, issue.issued_at, include_partial=True)
                if area_info is None:
                    continue
                display = alert_state_at(row, now)
                if display == "released" or (not include_partial and display != "active"):
                    continue
                label = {"unknown": "needs_review", "unconfirmed": "expiry_unconfirmed"}.get(
                    display, display,
                )
                values[row.area_code].append(_fields(issue, area_info["area_name"], label))
    fresh = (last is not None and now - timedelta(minutes=15) <= last <= now
             and status in {"success", "running"})
    result = {}
    for loc in location_ids:
        pairs = links[loc]
        items = [
            dict(item, location_id=loc, scope=scope)
            for code, scope in pairs if include_partial or scope == "exact"
            for item in values[code]
        ]
        items.sort(key=lambda item: (
            item["alert_state"] != "active", item["scope"] != "exact",
            -(item["issued_at"] or item["known_at"]).timestamp(), item["event_id"],
        ))
        context = AlertContext(
            mapping_status="unknown" if loc not in detailed else (
                "partial" if any(scope == "partial" for _, scope in pairs) else "exact"
            ),
            collection_status="unavailable" if last is None else "fresh" if fresh else "delayed",
            last_success_at=last, evaluated_at=now, total_count=len(items),
            truncated=len(items) > limit,
        )
        result[loc] = AlertProjection(context, items[:limit])
    return result
