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
from .alert_state_fold import alert_state_at
from .repository import (
    SyncRunRow,
    WeatherAlertEventRow,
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


def _fields(row: WeatherAlertStateRow, state: str, source: str) -> dict[str, Any]:
    event = row.event
    warning = event.get("warning_name") or "기상특보"
    stress = event.get("stress_name")
    return dict(
        value_id=row.last_event_id, event_id=row.last_event_id,
        area_code=row.area_code, area_name=event.get("area_name") or row.area_code,
        alert_state=state, provider=ALERT_PROVIDER, dataset_key=ALERT_DATASET,
        weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
        metric_name=warning, value_text=warning + (stress or ""), severity=stress,
        issued_at=row.last_issued_at, valid_from=row.starts_at, valid_until=row.ends_at,
        target_at=row.starts_at or row.last_issued_at or row.last_first_seen_at,
        known_at=row.last_first_seen_at, collected_at=row.last_first_seen_at,
        normalization_version=ALERT_VERSION, source_record_key=source,
    )


def read_alerts(
    repo: WeatherRepository, location_ids: Sequence[str], *, include_partial: bool, now: datetime,
    limit: int = 3,
) -> dict[str, AlertProjection] | None:
    """최대 세 번의 일괄 조회. None은 지역 수집을 시작하지 않은 기존 설치에만 허용한다."""
    if not location_ids:
        return {}
    run = SyncRunRow
    area = WeatherLocationAlertAreaRow
    state = WeatherAlertStateRow
    event = WeatherAlertEventRow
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
        for loc, code, scope in session.execute(select(
            area.location_id, area.area_code, area.scope,
        ).where(
            area.location_id.in_(location_ids), area.mapping_version == area_mapping()["version"],
        )):
            current = scope_at(code, now, include_partial=True)
            if current:
                if current["scope_status"] != "verified":
                    scope = "partial"
                links[loc].append((code, scope))
        # 미가동 설치에만 기존의 구역 검증을 유지한다. 빈 상태를 복제행으로 대체하지 않는다.
        if (status is None and not links and not include_partial
                and not session.scalar(select(select(state.area_code).exists()))):
            return None
        codes = {code for pairs in links.values() for code, scope in pairs
                 if include_partial or scope == "exact"}
        if codes:
            query = select(state, event.source_record_key).join(
                event, event.event_id == state.last_event_id,
            ).where(state.area_code.in_(codes)).order_by(
                state.last_issued_at.desc().nulls_last(), state.last_event_id,
            )
            for row, source in session.execute(query):
                # 현재 주소 대응을 공식 확인 전 발표에 소급하지 않는다.
                area_info = scope_at(row.area_code, row.last_issued_at, include_partial=True)
                if area_info is None:
                    continue
                effective = row.event.get("issued_at")
                if effective and not scope_at(
                    row.area_code, datetime.fromisoformat(effective), include_partial=True,
                ):
                    continue
                display = alert_state_at(row, now)
                if display == "released" or (not include_partial and display != "active"):
                    continue
                label = {"unknown": "needs_review", "unconfirmed": "expiry_unconfirmed"}.get(
                    display, display,
                )
                fields = _fields(row, label, source)
                fields["area_name"] = area_info["area_name"]
                values[row.area_code].append(fields)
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
            mapping_status="unknown" if not pairs else (
                "partial" if any(scope == "partial" for _, scope in pairs) else "exact"
            ),
            collection_status="unavailable" if last is None else "fresh" if fresh else "delayed",
            last_success_at=last, evaluated_at=now, total_count=len(items),
            truncated=len(items) > limit,
        )
        result[loc] = AlertProjection(context, items[:limit])
    return result
