"""산림청 국립산림과학원 산불위험예보(``15084817``) adapter.

시군구마다 지금 분석과 약 나흘치 예보가 3시간 간격으로 한 줄씩 온다. 좌표가 없는 구역 자료라
위치를 만들지 않고 시군구 표에 저장한다(``kortravelweather.area_forecast_store``).

실제 응답에서 확인한 것(2027-01):

- ``analdate``는 발표 시각이 아니라 그 줄이 말하는 **대상 시각**이다. 시군구마다 첫 시각이 그
  시군구의 분석이고 나머지는 예보다.
- ``d1``~``d4``는 네 등급이 차지하는 비율(%)이고 더하면 100이다. 명세는 이름만 적는다.
- 몇 달 지난 옛 줄이 그대로 섞여 온다(울릉군).
- 같은 시군구·시각이 두 번 올 수 있다.

거절하는 범위를 둘로 나눈다.

- **시군구만 뺀다**: 값이 명세와 다르거나, 이름·시각이 없거나, 전국에 있는 시각이 빠진 시군구.
  저장된 이전 값은 그대로 두고 뺀 까닭을 수집 결과에 적는다.
- **전국을 거절한다**: 줄 수가 ``totalCount``와 다르거나, 어느 시군구인지 모르는 줄이 있거나,
  뺀 시군구가 열에 하나를 넘을 때. 한 곳의 이상이 아니라 형식이 바뀐 것으로 본다.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from krforest import ForestClient

from kortravelweather.models import KST
from kortravelweather.ops_calllog import provider_client
from kortravelweather.providers.base import (
    jsonable,
    make_source_record,
    schema_drift_mode,
)

KRFOREST_PROVIDER = "python-krforest-api"
KRFOREST_WILDFIRE_DATASET = "krforest_wildfire_risk"
WILDFIRE_ENDPOINT = "/forestPointV2/forestPointListSigunguSearchV2"

#: 대상 시각이 이보다 지난 줄은 저장하지 않는다.
KEEP_PAST = timedelta(hours=12)
#: 네 비율을 따로 반올림하면 합이 100에서 이만큼 벗어날 수 있다.
SHARE_ROUNDING = 2
#: 뺀 시군구가 이 비율을 넘으면 전국을 거절한다.
MAX_REJECTED_SHARE = 0.1
#: 지금은 약 7,800줄(8쪽)이다. 끝없이 부르지 않게 막는 상한이다.
MAX_PAGES = 20
PAGE_SIZE = 1000


class WildfireResponseError(RuntimeError):
    """응답 전체를 믿을 수 없다. 저장된 값을 그대로 둔다."""

    failure_kind = "parse"


class WildfireNothingCurrent(RuntimeError):
    """지금이나 앞으로의 값이 한 줄도 없다."""

    failure_kind = "nothing_published"


@dataclass(frozen=True, slots=True)
class WildfireFetch:
    rows: list[Any]
    requests: int


@dataclass(frozen=True, slots=True)
class WildfireRegion:
    """시군구 하나의 저장 행. ``forecasts``는 대상 시각 순서다."""

    sigungu_code: str
    sigungu_name: str
    sido_name: str | None
    #: 이 시군구의 첫 대상 시각. 오래됐거나 앞날일 수 있다. 읽을 때 가린다.
    analysis_at: datetime
    forecasts: list[dict[str, Any]]


@dataclass(frozen=True, slots=True)
class WildfireRegions:
    regions: list[WildfireRegion]
    rows_outdated: int
    #: 옛 줄만 와서 저장하지 못한 시군구.
    regions_outdated: list[str]
    #: 이번에 뺀 시군구 코드 → 까닭.
    regions_rejected: dict[str, str]
    #: 같은 시각이 두 번 왔고 값이 달라 더 위험한 쪽을 고른 수.
    rows_conflicting: int


def fetch_wildfire_risk(*, api_key: str, timeout: float | None = None) -> WildfireFetch:
    return asyncio.run(_fetch_wildfire_risk(api_key=api_key, client_timeout=timeout))


async def _fetch_wildfire_risk(*, api_key: str, client_timeout: float | None) -> WildfireFetch:
    async with provider_client(
        ForestClient,
        KRFOREST_PROVIDER,
        follow_redirects=True,
        user_agent=(
            "Mozilla/5.0 (compatible; krforest/0.1; "
            "+https://github.com/digitie/python-krforest-api)"
        ),
        api_key=api_key, timeout=client_timeout, schema_drift=schema_drift_mode(),
    ) as client:
        rows: list[Any] = []
        for page_no in range(1, MAX_PAGES + 1):
            page = await client.safety.wildfire_risk_forecast_sigungu(
                page_no=page_no, num_of_rows=PAGE_SIZE,
            )
            rows.extend(page.items)
            if not page.items or not page.has_next_page:
                break
        if len(rows) != page.total_count:
            raise WildfireResponseError(
                f"산불위험예보 {len(rows)}줄을 받았지만 totalCount는 {page.total_count}입니다."
            )
        return WildfireFetch(rows, page_no)


_SHARES = ("low", "somewhat_high", "high", "very_high")


class _RegionRejected(ValueError):
    """이 시군구만 뺀다."""


def _entry(row: Any) -> dict[str, Any]:
    numbers = {
        "mean": row.mean_average,
        "maximum": row.maximum,
        "minimum": row.minimum,
        "standard_deviation": row.standard_deviation,
        "low": row.d1,
        "somewhat_high": row.d2,
        "high": row.d3,
        "very_high": row.d4,
    }
    if any(value is None for value in numbers.values()):
        raise _RegionRejected("빈 값")
    if not 0 <= row.minimum <= row.mean_average <= row.maximum <= 100:
        raise _RegionRejected("지수 범위")
    shares = [numbers[name] for name in _SHARES]
    if min(shares) < 0 or abs(sum(shares) - 100) > SHARE_ROUNDING:
        raise _RegionRejected("등급 비율의 합")
    return {"target_at": row.analysis_at.isoformat(), **numbers}


def _riskier(entry: Mapping[str, Any]) -> tuple[float, ...]:
    return (entry["mean"], entry["maximum"], *(entry[name] for name in reversed(_SHARES)))


def _missing_times(times: frozenset[datetime], common: frozenset[datetime]) -> bool:
    """전국에 있는 시각이 이 시군구에만 빠졌는가(쪽 사이에서 잃은 줄).

    갱신이 이르거나 늦은 시군구는 시각이 한쪽으로 밀려 있다. 밀린 쪽 끝은 빠진 것으로 보지 않는다.
    """
    start = min(times) if max(times) > max(common) else min(common)
    end = max(times) if min(times) < min(common) else max(common)
    return any(start <= at <= end for at in common - times)


def wildfire_regions(rows: Sequence[Any], *, now: datetime) -> WildfireRegions:
    """응답 줄을 시군구별로 묶는다. 시군구만 뺄 이상과 전국을 거절할 이상은 모듈 설명을 본다."""
    cutoff = now - KEEP_PAST
    grouped: dict[str, list[Any]] = {}
    for row in rows:
        code = (row.region_code or "").strip()
        if len(code) != 5 or not code.isdigit():
            raise WildfireResponseError("산불위험예보 줄에 시군구 코드가 없습니다.")
        grouped.setdefault(code, []).append(row)

    times = {
        code: frozenset(row.analysis_at for row in group if row.analysis_at is not None)
        for code, group in grouped.items()
    }
    outdated = sorted(code for code, found in times.items() if found and max(found) < cutoff)
    current = {code: found for code, found in times.items() if code not in outdated}
    counted = Counter(found for found in current.values() if found)
    if not counted:
        raise WildfireNothingCurrent("산불위험예보에 지금이나 앞으로의 값이 없습니다.")
    common = max(counted, key=lambda found: (counted[found], len(found), max(found)))

    regions: list[WildfireRegion] = []
    rejected: dict[str, str] = {}
    conflicts = 0
    for code in sorted(current):
        try:
            region, conflicting = _region(code, grouped[code], common, cutoff=cutoff)
        except _RegionRejected as exc:
            rejected[code] = str(exc)
        else:
            regions.append(region)
            conflicts += conflicting
    if len(rejected) > len(current) * MAX_REJECTED_SHARE:
        raise WildfireResponseError(
            f"산불위험예보 시군구 {len(current)}곳 가운데 {len(rejected)}곳이 명세와 다릅니다: "
            + ", ".join(f"{code} {reason}" for code, reason in list(rejected.items())[:5])
        )
    return WildfireRegions(
        regions=regions,
        rows_outdated=sum(
            1 for row in rows if row.analysis_at is not None and row.analysis_at < cutoff
        ),
        regions_outdated=outdated,
        regions_rejected=rejected,
        rows_conflicting=conflicts,
    )


def _region(
    code: str, rows: Sequence[Any], common: frozenset[datetime], *, cutoff: datetime,
) -> tuple[WildfireRegion, int]:
    if any(row.analysis_at is None for row in rows):
        raise _RegionRejected("시각 없음")
    times = frozenset(row.analysis_at for row in rows)
    if _missing_times(times, common):
        raise _RegionRejected("빠진 시각")
    # 라이브러리는 ``sigun``이 비면 시도 이름을 시군구 이름으로 준다. 세종시는 두 이름이 원래 같아
    # 값끼리 비교해서는 가릴 수 없다.
    names = {str(row.raw.get("sigun") or "").strip() for row in rows}
    parents = {row.upper_region_name for row in rows}
    if len(names) != 1 or len(parents) != 1 or "" in names:
        raise _RegionRejected("시군구 이름")
    entries: dict[datetime, dict[str, Any]] = {}
    conflicts = 0
    for row in rows:
        if row.analysis_at < cutoff:
            continue
        entry = _entry(row)
        previous = entries.setdefault(row.analysis_at, entry)
        if previous != entry:
            conflicts += 1
            entries[row.analysis_at] = max(previous, entry, key=_riskier)
    # 첫 시각은 옛 줄을 버리기 전에 본다. 버린 뒤에 보면 며칠 전에 만든 예보가 분석이 된다.
    # 다른 시군구와 같은 시각을 모두 갖고 더 옛 줄이 남아 있을 뿐이면 전국의 첫 시각이 분석이다.
    first = min(common) if common <= times else min(times)
    [name], [parent] = names, parents
    return WildfireRegion(
        sigungu_code=code,
        sigungu_name=name,
        sido_name=parent,
        analysis_at=first.astimezone(KST),
        forecasts=[entries[at] for at in sorted(entries)],
    ), conflicts


def wildfire_source_record(fetched: WildfireFetch, *, fetched_at: datetime) -> dict[str, Any]:
    """받은 줄 전체를 원문 그대로 한 건으로 남긴다. 항목 이름은 한 번만 적는다."""
    raws: list[Mapping[str, Any]] = [row.raw for row in fetched.rows]
    columns = sorted({key for raw in raws for key in raw})
    return make_source_record(
        provider=KRFOREST_PROVIDER,
        dataset_key=KRFOREST_WILDFIRE_DATASET,
        location_id="nationwide",
        payload={
            "columns": columns,
            "items": [jsonable([raw.get(key) for key in columns]) for raw in raws],
        },
        endpoint=WILDFIRE_ENDPOINT,
        request_params={"numOfRows": PAGE_SIZE, "pages": fetched.requests},
        fetched_at=fetched_at,
    )
