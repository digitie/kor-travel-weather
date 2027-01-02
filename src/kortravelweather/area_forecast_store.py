"""위치에 붙지 않는 구역·지점 예보의 게시와 읽기.

산불위험예보는 시군구마다 한 줄이다. ``weather_values``에 넣으면 구역마다 가짜 위치가 생기고
같은 값이 위치 수만큼 늘어난다. 그래서 최신 수집분만 작은 표에 두고, 읽을 때 법정동 시군구
코드나 이름으로 찾는다. 원문은 다른 자료처럼 ``weather_source_records``에 남는다.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from sqlalchemy import and_, delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from .location_regions import location_region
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
#: 분석의 기준 시각으로 잰다. 방금 받았어도 원천이 멈춰 옛 분석을 주면 오래된 값이다.
STALE_AFTER = timedelta(hours=18)

#: 분석과 예보는 3~4시간 간격이다. 이보다 지난 값은 지금 값으로 보이지 않는다.
CURRENT_WITHIN = timedelta(hours=6)

#: 이번에 오지 않은 시군구의 옛 행을 두는 기간. 예보가 닿는 가장 먼 날보다 길다.
KEEP_MISSING = timedelta(days=5)

RegionMatch = Literal["exact", "parent_city"]


def _publish(
    repo: WeatherRepository, *, run_id: str, provider: str, dataset_key: str,
    source_record: Mapping[str, Any], requests: int, write: Callable[[Session, str], int],
    note: str | None = None,
) -> tuple[int, SyncRun]:
    """원문, 표, 성공 기록을 한 transaction에 쓴다. 중간에 실패하면 이전 값이 그대로 남는다.

    ``note``: 게시했지만 일부를 받지 못했을 때 그 내용. 성공한 run의 ``error``에 남긴다.
    """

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
            run.error = note
            return loaded, repo._sync_model(run)

    loaded, finished = repo._retry_lock_race(step)
    observe_sync_finished(
        provider, dataset_key, status="success", requests=requests, sources=1, values=loaded,
    )
    return loaded, finished


def publish_wildfire_risk(
    repo: WeatherRepository, *, run_id: str, regions: WildfireRegions,
    source_record: Mapping[str, Any], requests: int, collected_at: datetime,
    note: str | None = None,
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
                    "analysis_at": region.analysis_at,
                    "collected_at": collected_at,
                    "forecasts": region.forecasts,
                    "source_record_key": key,
                }
                for region in regions.regions
            ],
        )
        session.execute(
            delete(WildfireRiskRow).where(
                WildfireRiskRow.collected_at < collected_at - KEEP_MISSING
            )
        )
        return sum(len(region.forecasts) for region in regions.regions)

    return _publish(
        repo, run_id=run_id, provider=KRFOREST_PROVIDER, dataset_key=KRFOREST_WILDFIRE_DATASET,
        source_record=source_record, requests=requests, write=write, note=note,
    )


def stored_wildfire_regions(repo: WeatherRepository, *, now: datetime) -> set[str]:
    """응답에 있어야 할 시군구. 오래 받지 못한 행은 세지 않는다.

    행정구역이 크게 바뀌면 옛 코드 때문에 전국을 거절하게 된다. 기간이 지나면 저절로 풀린다.
    """
    with repo._session_factory() as session:
        return set(session.scalars(
            select(WildfireRiskRow.sigungu_code).where(
                WildfireRiskRow.collected_at >= now - KEEP_MISSING
            )
        ))


#: 시군구 코드 → (시도 이름, 시군구 이름).
RegionNames = Mapping[str, tuple[str | None, str]]


def match_region(code: str, names: RegionNames) -> tuple[str, RegionMatch] | None:
    """법정동 코드를 산불위험예보의 시군구에 잇는다.

    예보는 일반구를 나누지 않고 시 하나로 준다(수원시 장안구 41111 → 수원시 41110). 이웃 군의
    코드도 같은 모양일 수 있어(증평군 43745와 영동군 43740) 이름이 "시"인 곳에만 잇는다.
    """
    sigungu = code[:5]
    if sigungu in names:
        return sigungu, "exact"
    parent = sigungu[:4] + "0"
    if parent in names and names[parent][1].endswith("시"):
        return parent, "parent_city"
    return None


def match_region_name(
    sido: str | None, sigungu: str | None, names: RegionNames,
) -> tuple[str, RegionMatch] | None:
    """주소의 시도와 시군구 이름이 둘 다 같은 곳에만 잇는다(고성군은 강원과 경남에 있다)."""
    if not sido:
        return None
    # 세종시는 시군구가 없고 예보도 시도 이름을 시군구 이름으로 쓴다.
    name = sigungu or sido
    codes = {value: code for code, value in names.items()}
    if (code := codes.get((sido, name))) is not None:
        return code, "exact"
    city, _, district = name.partition(" ")
    if district and city.endswith("시") and (code := codes.get((sido, city))) is not None:
        return code, "parent_city"
    return None


def _located_addresses() -> Any:
    """켜진 위치마다 좌표와 원천 주소, 저장된 주소의 법정동 코드, 시도와 시군구 이름."""
    entries = Base.metadata.tables["reverse_address_entries"]
    payload = entries.c.payload
    return (
        select(
            WeatherLocationRow.location_id,
            WeatherLocationRow.longitude,
            WeatherLocationRow.latitude,
            WeatherLocationRow.metadata_json["measurement_point"]["address"].as_string()
            .label("source_address"),
            entries.c.coordinate_key,
            payload["address"]["legal_dong_code"].as_string().label("bjd"),
            payload["region"]["sido"].as_string().label("sido"),
            payload["region"]["sigungu"].as_string().label("sigungu"),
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


@dataclass(frozen=True, slots=True)
class _Address:
    bjd_code: str | None
    sido: str | None
    sigungu: str | None
    #: 좌표로 찾은 주소가 아니라 원천 주소나 확인된 표에서 온 시군구인가.
    from_region: bool = False

    def match(self, names: RegionNames) -> tuple[str, RegionMatch] | None:
        if self.bjd_code:
            return match_region(self.bjd_code, names)
        return match_region_name(self.sido, self.sigungu, names)


def _address_of(row: Any) -> _Address | None:
    """저장된 주소. 없으면 원천 주소나 확인된 표의 시군구다.

    좌표를 옮긴 뒤 아직 다시 받지 않은 위치는 옛 주소를 쓰지 않는다.

    도로명 주소가 있으면 법정동 코드 칸에 7자리 도로명 코드가 들어 있다. 10자리일 때만 코드로 쓴다.
    """
    target = AddressTarget(row.location_id, row.longitude, row.latitude)
    if row.coordinate_key == target.coordinate_key:
        code = row.bjd if re.fullmatch(r"[0-9]{10}", row.bjd or "") else None
        if code or row.sido:
            return _Address(code, row.sido, row.sigungu)
    region = location_region(
        row.location_id, float(row.latitude), float(row.longitude), row.source_address
    )
    return _Address(region.bjd_code, None, None, from_region=True) if region else None


def wildfire_location_coverage(repo: WeatherRepository) -> dict[str, int]:
    """켜진 위치가 산불위험예보의 시군구에 이어지는 수. 못 이은 수도 함께 남긴다."""
    with repo._session_factory() as session:
        names = _region_names(session)
        counts: Counter[str] = Counter()
        for row in session.execute(_located_addresses()):
            address = _address_of(row)
            if address is None:
                counts["no_address"] += 1
            elif address.match(names) is None:
                counts["no_region"] += 1
            elif address.from_region:
                counts["by_region"] += 1
            else:
                counts["by_code" if address.bjd_code else "by_name"] += 1
    return {
        "locations_matched": counts["by_code"] + counts["by_name"] + counts["by_region"],
        "locations_matched_by_name": counts["by_name"],
        "locations_matched_by_region": counts["by_region"],
        "locations_without_address": counts["no_address"],
        "locations_without_region": counts["no_region"],
    }


def _region_names(session: Session) -> dict[str, tuple[str | None, str]]:
    return {
        code: (sido, name)
        for code, sido, name in session.execute(
            select(
                WildfireRiskRow.sigungu_code,
                WildfireRiskRow.sido_name,
                WildfireRiskRow.sigungu_name,
            )
        )
    }


_CLASSES = ("low", "somewhat_high", "high", "very_high")


def _risk_entry(entry: Mapping[str, Any], *, analysis_at: datetime | None) -> dict[str, Any]:
    target = datetime.fromisoformat(entry["target_at"])
    shares = {name: entry[name] for name in _CLASSES}
    return {
        "target_at": target,
        "is_forecast": analysis_at is None or target > analysis_at,
        **{name: entry[name] for name in ("mean", "maximum", "minimum", "standard_deviation")},
        "class_percent": shares,
        # 비율이 같으면 더 위험한 등급을 고른다.
        "leading_class": max(reversed(_CLASSES), key=shares.__getitem__),
    }


def read_wildfire_risk(
    repo: WeatherRepository, *, bjd_code: str | None = None, location_id: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """법정동 코드나 위치 하나의 예보. 공개된 위치가 아니면 ``None``이다."""
    now = now or kst_now()
    with repo._session_factory() as session:
        address: _Address | None = _Address(bjd_code, None, None)
        if location_id is not None:
            located = session.execute(
                _located_addresses().where(WeatherLocationRow.location_id == location_id)
            ).first()
            if located is None:
                return None
            address = _address_of(located)
        if address is None:
            return {"bjd_code": None, "status": "address_unknown"}
        names = _region_names(session)
        match = address.match(names)
        row = session.get(WildfireRiskRow, match[0]) if match else None
        if row is None or match is None:
            return {
                "bjd_code": address.bjd_code,
                "status": "unknown_region" if names else "not_collected",
            }
        analysis_at = row.analysis_at
        entries = [_risk_entry(item, analysis_at=analysis_at) for item in row.forecasts]
        past = [item for item in entries if now - CURRENT_WITHIN < item["target_at"] <= now]
        return {
            "bjd_code": address.bjd_code,
            "status": "known",
            "region": {
                "sigungu_code": row.sigungu_code,
                "name": row.sigungu_name,
                "sido_name": row.sido_name,
                "match": match[1],
            },
            "analysis_at": analysis_at.astimezone(KST) if analysis_at else None,
            "collected_at": row.collected_at.astimezone(KST),
            "stale": analysis_at is None or now - analysis_at > STALE_AFTER,
            "current": past[-1] if past else None,
            "forecast": [item for item in entries if item["target_at"] > now],
            "source_record_key": row.source_record_key,
        }
