"""Small, provider-neutral helpers for projecting active weather alerts.

KMA's warning-list endpoint is an event feed: a row can announce a warning or
announce that a warning was lifted.  Persisting both events is important for
the append-only lineage, but consumers must not render a lifted/expired event
as an active warning.  This module keeps that projection in the core package
so the repository and API use exactly the same policy.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from .models import WeatherLocation, WeatherValue

_RELEASE_RE = re.compile(r"(?:해제|취소|종료|소멸|cancel(?:led)?|expired|ended)", re.IGNORECASE)
_ACTION_RE = re.compile(
    r"(?:발표|발령|변경|연장|재발표|해제|취소|종료|소멸|cancel(?:led)?|expired|ended)",
    re.IGNORECASE,
)
_SPLIT_RE = re.compile(r"[·,/、+]+|\s+및\s+")
_NOISE_RE = re.compile(
    r"(?:^\s*\[?특보\]?\s*)|(?:제\s*\d+[-‐‑–]\d+호\s*[:：]?\s*)|"
    r"(?:\d{4}[.\-/]\d{1,2}[.\-/]\d{1,2}[.\s-]*\d{1,2}:?\d{0,2})|"
    r"(?:\([^)]*\))",
    re.IGNORECASE,
)
ALERT_MAX_AGE = timedelta(days=3)
"""How long an announcement without an explicit ``valid_until`` stays active.

Readers that bound a query by time before handing rows to
``active_alert_values`` must reach at least this far back, or they drop
announcements this module would still report as active.
"""

_DEFAULT_ALERT_MAX_AGE = ALERT_MAX_AGE


def alert_location_scope(row: WeatherValue, location: WeatherLocation) -> str:
    """발표 관서·중기예보 코드 대신 확인된 특보구역의 정확한 일치만 사용한다.

    기존 KMA 목록은 발표 관서별로 여러 위치에 복제됐다. location_id 자체나
    구역 필드의 부재는 적용 근거가 아니다. 구역 확인이 없으면 지점 특보로 쓰지 않는다.
    """
    return alert_scope_of(row.provider, row.location_id, row.payload, location)


KMA_ALERT_PROVIDERS = frozenset({"python-kma-api", "kma"})


def has_alert_area_codes(location: WeatherLocation) -> bool:
    """위치에 확인된 KMA 특보구역이 있는가. 없으면 모든 KMA 특보 행은 ``unverified``다."""
    expected = location.metadata.get("kma_alert_area_codes")
    return isinstance(expected, list) and bool(expected) and all(
        isinstance(code, str) and code.strip() for code in expected
    )


def alert_scope_of(
    provider: str, row_location_id: str, payload: Any, location: WeatherLocation,
) -> str:
    """``alert_location_scope``와 같은 판정을 전체 모델 없이 필드만으로 한다.

    마커 조회는 이 판정으로 다른 구역 특보를 모델로 만들기 전에 거른다.
    """
    if provider not in KMA_ALERT_PROVIDERS:
        return "matched" if row_location_id == location.location_id else "different"
    if not has_alert_area_codes(location):
        return "unverified"
    expected = location.metadata["kma_alert_area_codes"]
    if not isinstance(payload, dict):
        payload = {}
    raw = payload.get("raw")
    fields = (payload, raw) if isinstance(raw, dict) else (payload,)
    returned = {
        str(value).strip()
        for values in fields
        for key in ("reg_id", "regId", "area_code", "areaCode", "zone_code", "zoneCode")
        if (value := values.get(key)) not in (None, "") and isinstance(value, (str, int))
    }
    if len(returned) != 1:
        return "unverified"
    return "matched" if returned.intersection(code.strip() for code in expected) else "different"


def _payload_value(row: WeatherValue, *names: str) -> Any:
    for name in names:
        value = row.payload.get(name)
        if value not in (None, ""):
            return value
    return None


def _title(row: WeatherValue) -> str:
    value = row.value_text or _payload_value(row, "title", "message", "msg")
    return str(value or "기상특보").strip()


def _station(row: WeatherValue) -> str:
    value = _payload_value(row, "stn_id", "stnId", "station_id", "stationId")
    return str(value).strip() if value not in (None, "") else "unknown"


def _warning_names(title: str) -> tuple[str, ...]:
    """Extract stable warning names from a human-readable KMA title."""
    cleaned = _NOISE_RE.sub(" ", title)
    # The part before the action is the warning identity (for example,
    # ``호우주의보·강풍주의보``).  If no action is present, retain the whole
    # title so custom providers still get deterministic event semantics.
    action_match = _ACTION_RE.search(cleaned)
    if action_match:
        cleaned = cleaned[: action_match.start()]
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" :：-*_")
    names = [part.strip() for part in _SPLIT_RE.split(cleaned) if part.strip()]
    return tuple(dict.fromkeys(names)) or ("__all__",)


def _is_release(row: WeatherValue) -> bool:
    action = _payload_value(row, "alert_action", "action", "status")
    if isinstance(action, str) and action.strip().lower() in {
        "release",
        "released",
        "cancel",
        "cancelled",
        "expired",
        "해제",
        "취소",
        "종료",
    }:
        return True
    return bool(_RELEASE_RE.search(_title(row)))


def active_alert_values(
    rows: Iterable[WeatherValue],
    *,
    now: datetime | None = None,
    max_age: timedelta | None = _DEFAULT_ALERT_MAX_AGE,
) -> list[WeatherValue]:
    """Return only currently active warning facts from an event projection.

    Rows are evaluated newest-first per issuing station and warning name.  A
    newer release therefore suppresses all older announcements while a newer
    announcement re-activates the warning.  Explicit ``valid_until`` values
    are also honoured.  Announcement events without an explicit end time are
    bounded by ``max_age`` so a rolling provider feed cannot leave a warning
    active forever.  Release events are retained during state reduction even
    when their own validity has elapsed because they are tombstones for older
    announcements.  Pass ``max_age=None`` only for an intentionally unbounded
    historical projection.  The returned list is deterministic and contains
    at most one latest announcement for each active warning identity.
    """
    return _select_alerts(rows, now or datetime.now(UTC), max_age, scheduled=False)


def scheduled_alert_values(
    rows: Iterable[WeatherValue], *, now: datetime,
) -> list[WeatherValue]:
    """예정 발표는 현재 발효 상태와 따로 접어 기존 발령을 가리지 않는다."""
    return _select_alerts(rows, now, _DEFAULT_ALERT_MAX_AGE, scheduled=True)


def _select_alerts(
    rows: Iterable[WeatherValue], instant: datetime, max_age: timedelta | None, *, scheduled: bool,
) -> list[WeatherValue]:
    prepared: list[WeatherValue] = []
    for row in rows:
        future = row.valid_from is not None and row.valid_from > instant
        release = _is_release(row)
        # 즉시 해제는 이미 발표된 예약도 닫는다. 미래 해제는 현재 발효에 적용하지 않는다.
        if future != scheduled and not (scheduled and release):
            continue
        event_at = row.target_at or row.issued_at or row.observed_at or row.collected_at
        expired = row.valid_until is not None and row.valid_until <= instant
        stale = (
            max_age is not None
            and event_at is not None
            and row.valid_until is None
            and event_at < instant - max_age
        )
        # Do not discard releases before reduction: an expired release still
        # needs to suppress the older announcement it cancels.
        if (expired or stale) and not release:
            continue
        prepared.append(row)
    def value_id(row: WeatherValue) -> str:
        return row.identity_key()

    # 예약의 target_at은 발효 예정 시각일 수 있다. 발표 뒤 즉시 취소된
    # 예약이 발효 시각 순서 때문에 취소보다 앞서지 않게 한다.
    prepared.sort(
        key=lambda row: (
            row.issued_at or row.observed_at or (
                row.known_at if row.valid_from is not None else None
            ) or row.target_at or row.collected_at,
            row.known_at or datetime.min.replace(tzinfo=UTC),
            row.source_record_key,
            value_id(row),
        ),
        reverse=True,
    )

    state: dict[tuple[str, str, str], bool] = {}
    selected: dict[tuple[str, str, str], WeatherValue] = {}
    for row in prepared:
        action_release = _is_release(row)
        for name in _warning_names(_title(row)):
            identity = (row.provider, _station(row), name)
            if identity in state:
                continue
            state[identity] = not action_release
            if not action_release:
                selected[identity] = row

    # A provider may put several warning names in one announcement title
    # (for example ``강풍주의보·풍랑주의보 발표``).  That single immutable fact
    # must produce one API/marker row, even though it updates multiple warning
    # identities during state reduction.
    unique_selected = {value_id(row): row for row in selected.values()}
    return sorted(
        unique_selected.values(),
        key=lambda row: (
            row.target_at or row.issued_at or row.observed_at or row.collected_at,
            row.known_at or datetime.min.replace(tzinfo=UTC),
            value_id(row),
        ),
        reverse=True,
    )
