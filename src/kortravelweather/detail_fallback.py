"""ADR-107 상세 상태의 DB 읽기 경로 — Valkey가 없거나 writer가 늦을 때.

Valkey 값과 **같은 모델**(:mod:`kortravelweather.detail_state`)을 DB에서 요청 위치만큼만 만든다.
값의 출처는 공개 조회(``/v1/weather/*``)가 쓰는 지금 projection과 사전 계산 일별 요약이다.
Valkey 값(서비스 export의 승인 집합)과의 차이는 설계 문서 "DB 경로" 절이 정본이다:

- 관측은 위치×provider×metric 최신 한 값이다(export W2와 같은 dataset 범위만).
- 예보는 위치×style×provider 묶음 하나로 모으며, 지금 projection이라 서로 다른 발표의 값이
  한 묶음에 섞일 수 있다. ``known_at``·``published_at``은 묶음 안의 가장 늦은 값이다.
- 일별 요약은 export W5와 같은 사전 계산 표를 읽는다.
- 관측·예보는 ``enabled``(활성 provider)로 export 선택(``select_export_sources``)과
  같은 범위만 낸다.

모든 함수는 동기이며 API가 worker thread에서 공개 읽기 마감 안에서 부른다.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import MetaData, select

from .detail_state import (
    DAILY_SLOT_HOURS,
    DetailAddress,
    DetailCoordinate,
    DetailCurrent,
    DetailDailySlot,
    DetailDailySummary,
    DetailForecast,
    DetailForecastGroup,
    DetailLocation,
    DetailObservation,
    ForecastStyle,
    daily_window,
    is_station,
)
from .export_source_registry import CURRENT, FORECASTS
from .models import WeatherLocation, WeatherValue

#: 위치 하나의 관측 행 상한. 위치×provider×metric 하나씩이라 수십 행이다.
CURRENT_ROWS_PER_LOCATION = 300
#: 위치 하나의 예보 행 상한. 가까운 시각부터 읽어 넘치면 먼 미래부터 빠진다.
FORECAST_ROWS_PER_LOCATION = 4000

def current_sources(enabled: Iterable[str] | None = None) -> set[tuple[str, str]]:
    """W2 범위의 ``(provider, dataset)``. ``enabled``가 있으면 그 provider만(export 선택과 같다)."""
    allowed = None if enabled is None else set(enabled)
    return {
        (p, d) for p, datasets in CURRENT.items() for d in datasets
        if allowed is None or p in allowed
    }


def forecast_sources(
    enabled: Iterable[str] | None = None,
) -> dict[tuple[str, str], ForecastStyle]:
    """W3 범위의 ``(provider, dataset) → style``. ``enabled``가 있으면 그 provider만.

    ``select_export_sources``처럼 비활성 provider는 범위에서 빼고, KMA 전용 style은 KMA만 남는다.
    """
    allowed = None if enabled is None else set(enabled)
    return {
        (provider, dataset): style  # type: ignore[misc]
        for style, providers in FORECASTS.items()
        for provider, datasets in providers.items()
        for dataset in datasets
        if allowed is None or provider in allowed
    }


def _number(value: WeatherValue) -> float | str | None:
    if value.value_number is not None:
        return float(Decimal(value.value_number))
    return value.value_text


def _is_alert(value: WeatherValue) -> bool:
    marker = f"{value.dataset_key} {value.weather_domain}".lower()
    return "alert" in marker or "warning" in marker or value.metric_key == "ALERT"


def _address_rows(repository: Any, rows: Sequence[WeatherLocation]) -> dict[str, dict[str, Any]]:
    """W1과 같은 규칙: 지금 좌표와 일치하는 저장 역주소만."""
    if not rows:
        return {}
    from kortravelcommon.address_providers import VworldKakaoAddressResolver
    from kortravelcommon.reverse_address import AddressTarget

    from .read_scope import read_connection
    from .repository import Base

    entries = Base.metadata.tables["reverse_address_entries"]
    targets = {
        r.location_id: AddressTarget(r.location_id, r.longitude, r.latitude).coordinate_key
        for r in rows
    }
    with read_connection(repository.engine) as connection:
        found = connection.execute(select(
            entries.c.target_key, entries.c.coordinate_key,
            entries.c.payload["address"]["legal_dong_code"].as_string().label("code"),
            entries.c.payload["region"]["sido"].as_string().label("sido"),
            entries.c.payload["region"]["sigungu"].as_string().label("sigungu"),
        ).where(
            entries.c.provider_id == VworldKakaoAddressResolver.provider_id,
            entries.c.status.in_(["ok", "error"]),
            entries.c.target_key.in_(list(targets)),
        )).mappings().all()
    return {
        r["target_key"]: dict(r) for r in found
        if r["coordinate_key"] == targets[r["target_key"]]
    }


def location_states(
    repository: Any, rows: Sequence[WeatherLocation],
) -> dict[str, DetailLocation]:
    addresses = _address_rows(repository, rows)
    out: dict[str, DetailLocation] = {}
    for row in rows:
        address = addresses.get(row.location_id) or {}
        code = address.get("code")
        out[row.location_id] = DetailLocation(
            location_id=row.location_id,
            name=row.name.strip() or row.location_id,
            coord=DetailCoordinate(lon=row.longitude, lat=row.latitude),
            station=is_station(row.metadata),
            address=DetailAddress(
                sido_name=address.get("sido"), sigungu_name=address.get("sigungu"),
                bjd_code=code if isinstance(code, str) and re.fullmatch(r"[0-9]{10}", code)
                else None,
            ),
        )
    return out


def fallback_locations(repository: Any, ids: Sequence[str]) -> dict[str, DetailLocation]:
    """활성 위치만. 없거나 비활성인 id는 결과에 없다."""
    return location_states(repository, repository.get_locations_by_ids(ids, enabled_only=True))


def fallback_nearest(
    repository: Any, *, lat: float, lon: float, radius_m: float, count: int,
) -> list[tuple[DetailLocation, float]]:
    rows = repository.nearest_locations(lat, lon, radius_km=radius_m / 1000.0, limit=count)
    states = location_states(repository, [row for row, _ in rows])
    return [(states[row.location_id], round(distance * 1000.0, 1)) for row, distance in rows]


def current_states(
    values_by_location: dict[str, list[WeatherValue]], *, enabled: Iterable[str] | None = None,
) -> dict[str, DetailCurrent]:
    sources = current_sources(enabled)
    out: dict[str, DetailCurrent] = {}
    for location_id, rows in values_by_location.items():
        chosen: dict[tuple[str, str], tuple[datetime, DetailObservation]] = {}
        for row in rows:
            if (row.provider, row.dataset_key) not in sources or _is_alert(row):
                continue
            if row.forecast_style.value not in {"observed", "nowcast"}:
                continue
            target = row.target_at or row.observed_at or row.valid_at
            known = row.known_at or row.collected_at
            if target is None:
                continue
            key = (row.provider, row.metric_key)
            previous = chosen.get(key)
            if previous is not None and previous[0] >= target:
                continue
            chosen[key] = (target, DetailObservation(
                provider=row.provider, metric_key=row.metric_key, value=_number(row),
                unit=row.unit, target_at=target, known_at=known,
                forecast_style=row.forecast_style.value,  # type: ignore[arg-type]
            ))
        if chosen:
            out[location_id] = DetailCurrent(
                location_id=location_id,
                observations=[state for _, state in sorted(chosen.values(),
                                                           key=lambda item: item[1].metric_key)],
            )
    return out


def fallback_current(
    repository: Any, ids: Sequence[str], *, rows_per_location: int = CURRENT_ROWS_PER_LOCATION,
    enabled: Iterable[str] | None = None,
) -> dict[str, DetailCurrent]:
    if not ids:
        return {}
    return current_states(
        repository.latest_values_many(list(ids), limit_per_location=rows_per_location),
        enabled=enabled,
    )


def forecast_states(
    values_by_location: dict[str, list[WeatherValue]], *, enabled: Iterable[str] | None = None,
) -> dict[ForecastStyle, dict[str, DetailForecast]]:
    sources = forecast_sources(enabled)
    grouped: dict[tuple[ForecastStyle, str, str], list[WeatherValue]] = defaultdict(list)
    for location_id, rows in values_by_location.items():
        for row in rows:
            style = sources.get((row.provider, row.dataset_key))
            if style is None or _is_alert(row):
                continue
            if row.forecast_style.value not in {"ultra_short", "short", "mid"}:
                continue
            if (row.target_at or row.valid_at) is None:
                continue
            grouped[(style, location_id, row.provider)].append(row)
    out: dict[ForecastStyle, dict[str, DetailForecast]] = defaultdict(dict)
    groups: dict[tuple[ForecastStyle, str], list[DetailForecastGroup]] = defaultdict(list)
    for (style, location_id, provider), rows in sorted(grouped.items()):
        targets = sorted({row.target_at or row.valid_at for row in rows})  # type: ignore[type-var]
        position = {target: index for index, target in enumerate(targets)}
        metrics: dict[str, list[float | str | None]] = {}
        for row in rows:
            column = metrics.setdefault(row.metric_key, [None] * len(targets))
            column[position[row.target_at or row.valid_at]] = _number(row)
        known = [row.known_at or row.collected_at for row in rows]
        published = [row.issued_at or row.known_at or row.collected_at for row in rows]
        groups[(style, location_id)].append(DetailForecastGroup(
            provider=provider, known_at=max(known), published_at=max(published),
            target_at=targets, metrics=dict(sorted(metrics.items())),
        ))
    for (style, location_id), items in groups.items():
        out[style][location_id] = DetailForecast(
            location_id=location_id, forecast_style=style, groups=items,
        )
    return dict(out)


def fallback_forecasts(
    repository: Any, ids: Sequence[str], *, since: datetime,
    rows_per_location: int = FORECAST_ROWS_PER_LOCATION, enabled: Iterable[str] | None = None,
) -> dict[ForecastStyle, dict[str, DetailForecast]]:
    if not ids:
        return {}
    return forecast_states(repository.forecast_many(
        list(ids), from_at=since, limit_per_location=rows_per_location,
    ), enabled=enabled)


def _daily_tables() -> Any:
    from .export_daily_store import daily_summary_tables

    return daily_summary_tables(MetaData())[0]


def daily_states(
    rows: Iterable[tuple[str, Any, str, dict[str, Any]]], ids: Sequence[str], *,
    days: int, now: datetime,
) -> dict[str, DetailDailySummary]:
    """``(location_id, date, slot, summary)`` 행 → 위치별 최근 ``days``일 전체 구간.

    빈 구간은 export W5처럼 ``sample_count=0`` 요약으로 채운다. 요약 행이 하나도 없는 위치는 뺀다.
    """
    from .export_daily import summarize

    first, last = daily_window(days, now)
    by_location: dict[str, dict[tuple[str, str], dict[str, Any]]] = defaultdict(dict)
    for location_id, day, slot, summary in rows:
        key_day = day.isoformat() if hasattr(day, "isoformat") else str(day)
        by_location[location_id][(key_day, slot)] = summary
    out: dict[str, DetailDailySummary] = {}
    for location_id in ids:
        stored = by_location.get(location_id)
        if not stored:
            continue
        slots = []
        for offset in range((last - first).days + 1):
            day = (first + timedelta(days=offset)).isoformat()
            for slot in DAILY_SLOT_HOURS:
                item = dict(stored.get((day, slot)) or summarize(location_id, day, slot, {},
                                                                  now=now))
                item.pop("location_id", None)
                slots.append(DetailDailySlot.model_validate(item))
        out[location_id] = DetailDailySummary(location_id=location_id, slots=slots)
    return out


def fallback_daily(
    repository: Any, ids: Sequence[str], *, days: int, now: datetime,
) -> dict[str, DetailDailySummary]:
    if not ids:
        return {}
    from .read_scope import read_connection

    table = _daily_tables()
    first, last = daily_window(days, now)
    with read_connection(repository.engine) as connection:
        rows = connection.execute(select(
            table.c.location_id, table.c.date, table.c.slot, table.c.summary,
        ).where(
            table.c.location_id.in_(list(ids)), table.c.date >= first, table.c.date <= last,
        )).all()
    return daily_states(((r[0], r[1], r[2], r[3]) for r in rows), ids, days=days, now=now)


def daily_progress_at(repository: Any) -> datetime | None:
    """일별 요약 사전 계산 checkpoint의 원천 수집 시각(export W5의 신선도 기준과 같은 행)."""
    from .export_daily_store import daily_summary_tables
    from .read_scope import read_connection

    progress = daily_summary_tables(MetaData())[1]
    with read_connection(repository.engine) as connection:
        value = connection.execute(
            select(progress.c.source_collected_at).limit(1)
        ).scalar_one_or_none()
    return value if isinstance(value, datetime) else None
