"""위치에 붙지 않는 구역·지점 예보의 게시와 읽기.

산불위험예보는 시군구마다 한 줄이다. ``weather_values``에 넣으면 구역마다 가짜 위치가 생기고
같은 값이 위치 수만큼 늘어난다. 그래서 최신 수집분만 작은 표에 두고, 읽을 때 법정동 시군구
코드로 찾는다. 원문은 다른 자료처럼 ``weather_source_records``에 남는다.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from typing import Any, Literal

from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from sqlalchemy import and_, delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from .metrics import observe_sync_finished
from .models import KST, SyncRun, kst_now
from .providers.krforest_wildfire import (
    KRFOREST_PROVIDER,
    KRFOREST_WILDFIRE_DATASET,
    WildfireRegions,
)
from .repository import (
    Base,
    SyncRunRow,
    SyncRunSourceRow,
    WeatherLocationRow,
    WeatherRepository,
    WildfireRiskRow,
)

#: 하루 두 번(05·17시) 받고 3시간 뒤까지 다시 시도한다. 한 회차를 통째로 놓치면 오래된 값이다.
STALE_AFTER = timedelta(hours=18)

#: 분석과 예보는 3~4시간 간격이다. 이보다 지난 값은 지금 값으로 보이지 않는다.
CURRENT_WITHIN = timedelta(hours=6)

RegionMatch = Literal["exact", "parent_city"]


def _publish(
    repo: WeatherRepository, *, run_id: str, provider: str, dataset_key: str,
    source_record: Mapping[str, Any], requests: int, write: Callable[[Session, str], int],
) -> tuple[int, SyncRun]:
    """원문, 표, 성공 기록을 한 transaction에 쓴다. 중간에 실패하면 이전 값이 그대로 남는다."""

    def step() -> tuple[int, SyncRun]:
        with repo._session_factory.begin() as session:
            repo._set_ingest_write_limits(session)
            run = session.scalar(
                select(SyncRunRow).where(SyncRunRow.run_id == run_id).with_for_update()
            )
            if run is None or run.status != "running":
                raise ValueError("AREA_FORECAST_RUN_OWNERSHIP_LOST")
            if (run.provider, run.dataset_key) != (provider, dataset_key):
                raise ValueError("AREA_FORECAST_RUN_SCOPE")
            key, _ = repo._record_source_session(session, source_record)
            session.flush()
            session.add(
                SyncRunSourceRow(run_id=run_id, source_record_key=key, recorded_at=kst_now())
            )
            loaded = write(session, key)
            run.status = "success"
            run.finished_at = kst_now()
            run.requests_fetched = requests
            run.values_loaded = loaded
            return loaded, repo._sync_model(run)

    loaded, finished = repo._retry_lock_race(step)
    observe_sync_finished(
        provider, dataset_key, status="success", requests=requests, sources=1, values=loaded,
    )
    return loaded, finished


def publish_wildfire_risk(
    repo: WeatherRepository, *, run_id: str, regions: WildfireRegions,
    source_record: Mapping[str, Any], requests: int, collected_at: datetime,
) -> tuple[int, SyncRun]:
    """받은 시군구를 바꿔 쓴다. 이번에 빠진 시군구는 예보 기간이 끝날 때까지 옛 값을 둔다."""
    table = WildfireRiskRow.__table__

    def write(session: Session, key: str) -> int:
        statement = insert(table)
        session.execute(
            statement.on_conflict_do_update(
                index_elements=["sigungu_code"],
                set_={
                    column.name: statement.excluded[column.name]
                    for column in table.columns if not column.primary_key
                },
            ),
            [
                {
                    "sigungu_code": region.sigungu_code,
                    "sigungu_name": region.sigungu_name,
                    "sido_name": region.sido_name,
                    "analysis_at": regions.analysis_at,
                    "collected_at": collected_at,
                    "forecasts": region.forecasts,
                    "source_record_key": key,
                }
                for region in regions.regions
            ],
        )
        session.execute(
            delete(WildfireRiskRow).where(
                WildfireRiskRow.collected_at < collected_at - timedelta(days=5)
            )
        )
        return sum(len(region.forecasts) for region in regions.regions)

    return _publish(
        repo, run_id=run_id, provider=KRFOREST_PROVIDER, dataset_key=KRFOREST_WILDFIRE_DATASET,
        source_record=source_record, requests=requests, write=write,
    )


def match_region(code: str, names: Mapping[str, str]) -> tuple[str, RegionMatch] | None:
    """법정동 코드를 산불위험예보의 시군구에 잇는다.

    예보는 일반구를 나누지 않고 시 하나로 준다(수원시 장안구 41111 → 수원시 41110). 이웃 군의
    코드도 같은 모양일 수 있어(증평군 43745와 영동군 43740) 이름이 "시"인 곳에만 잇는다.
    """
    sigungu = code[:5]
    if sigungu in names:
        return sigungu, "exact"
    parent = sigungu[:4] + "0"
    if names.get(parent, "").endswith("시"):
        return parent, "parent_city"
    return None


def _located_codes() -> Any:
    """켜진 위치마다 좌표와 저장된 주소의 법정동 코드."""
    entries = Base.metadata.tables["reverse_address_entries"]
    return (
        select(
            WeatherLocationRow.location_id,
            WeatherLocationRow.longitude,
            WeatherLocationRow.latitude,
            entries.c.coordinate_key,
            entries.c.payload["address"]["legal_dong_code"].as_string().label("bjd"),
        )
        .outerjoin(
            entries,
            and_(
                entries.c.provider_id == VworldKakaoAddressResolver.provider_id,
                entries.c.target_key == WeatherLocationRow.location_id,
                entries.c.status.in_(["ok", "error"]),
            ),
        )
        .where(WeatherLocationRow.enabled.is_(True))
    )


def _code_of(row: Any) -> str | None:
    """좌표를 옮긴 뒤 주소를 아직 다시 받지 않은 위치는 옛 주소를 쓰지 않는다."""
    target = AddressTarget(row.location_id, row.longitude, row.latitude)
    return row.bjd if row.coordinate_key == target.coordinate_key else None


def wildfire_location_coverage(repo: WeatherRepository) -> dict[str, int]:
    """켜진 위치가 산불위험예보의 시군구에 이어지는 수. 못 이은 수도 함께 남긴다."""
    with repo._session_factory() as session:
        names = _region_names(session)
        counts: Counter[str] = Counter()
        for row in session.execute(_located_codes()):
            code = _code_of(row)
            match = match_region(code, names) if code else None
            counts[match[1] if match else "no_region" if code else "no_address"] += 1
    return {
        "locations_matched": counts["exact"] + counts["parent_city"],
        "locations_without_address_code": counts["no_address"],
        "locations_without_region": counts["no_region"],
    }


def _region_names(session: Session) -> dict[str, str]:
    return {
        code: name
        for code, name in session.execute(
            select(WildfireRiskRow.sigungu_code, WildfireRiskRow.sigungu_name)
        )
    }


def location_bjd_code(repo: WeatherRepository, location_id: str) -> tuple[bool, str | None]:
    """(공개된 위치인가, 저장된 주소의 법정동 코드)."""
    with repo._session_factory() as session:
        row = session.execute(
            _located_codes().where(WeatherLocationRow.location_id == location_id)
        ).first()
    return (False, None) if row is None else (True, _code_of(row))


_CLASSES = ("low", "somewhat_high", "high", "very_high")


def _risk_entry(entry: Mapping[str, Any], *, analysis_at: datetime) -> dict[str, Any]:
    target = datetime.fromisoformat(entry["target_at"])
    shares = {name: entry[name] for name in _CLASSES}
    return {
        "target_at": target,
        "is_forecast": target > analysis_at,
        **{name: entry[name] for name in ("mean", "maximum", "minimum", "standard_deviation")},
        "class_percent": shares,
        # 비율이 같으면 더 위험한 등급을 고른다.
        "leading_class": max(reversed(_CLASSES), key=shares.__getitem__),
    }


def read_wildfire_risk(
    repo: WeatherRepository, *, bjd_code: str, now: datetime | None = None,
) -> dict[str, Any]:
    now = now or kst_now()
    with repo._session_factory() as session:
        names = _region_names(session)
        match = match_region(bjd_code, names)
        row = session.get(WildfireRiskRow, match[0]) if match else None
        if row is None or match is None:
            return {
                "bjd_code": bjd_code,
                "status": "unknown_region" if names else "not_collected",
            }
        entries = [_risk_entry(item, analysis_at=row.analysis_at) for item in row.forecasts]
        past = [item for item in entries if now - CURRENT_WITHIN < item["target_at"] <= now]
        return {
            "bjd_code": bjd_code,
            "status": "known",
            "region": {
                "sigungu_code": row.sigungu_code,
                "name": row.sigungu_name,
                "sido_name": row.sido_name,
                "match": match[1],
            },
            "analysis_at": row.analysis_at.astimezone(KST),
            "collected_at": row.collected_at.astimezone(KST),
            "stale": now - row.collected_at > STALE_AFTER,
            "current": past[-1] if past else None,
            "forecast": [item for item in entries if item["target_at"] > now],
            "source_record_key": row.source_record_key,
        }
