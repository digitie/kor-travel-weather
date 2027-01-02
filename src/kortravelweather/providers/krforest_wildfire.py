"""산림청 국립산림과학원 산불위험예보(``15084817``) adapter.

시군구마다 지금 분석과 약 나흘치 예보가 3시간 간격으로 한 줄씩 온다. 좌표가 없는 구역 자료라
위치를 만들지 않고 시군구 표에 저장한다(``kortravelweather.area_forecast_store``).

실제 응답에서 확인한 것(2027-01):

- ``analdate``는 발표 시각이 아니라 그 줄이 말하는 **대상 시각**이다. 어느 줄이 분석인지는 줄에
  적혀 있지 않다. 예보를 뺀 응답(``excludeForecast=1``)을 따로 받아 가린다. 시각만 보고는 알 수 없다
  (08시 분석 다음이 12시 예보이고, 15시 분석도 있었다).
- ``d1``~``d4``는 네 등급이 차지하는 비율(%)이고 더하면 100이다. 명세는 이름만 적는다.
- 몇 달 지난 옛 줄이 그대로 섞여 온다(울릉군).
- 같은 시군구·시각이 두 번 올 수 있다.

거절하는 범위를 둘로 나눈다.

- **시군구만 뺀다**: 값이 명세와 다르거나, 이름·시각이 없거나, 전국에 있는 예보 시각이 빠진 시군구.
  저장된 이전 값은 그대로 두고 뺀 까닭을 수집 결과에 적는다.
- **전국을 거절한다**: 줄 수가 ``totalCount``와 다르거나, 어느 시군구인지 모르는 줄이 있거나,
  이번에 쓰지 못할 시군구가 열에 하나를 넘을 때. 뺀 곳, 옛 줄만 온 곳, 저장돼 있는데 오지 않은
  곳을 모두 센다. 분석을 정하지 못한 시군구가 절반을 넘을 때도 거절한다.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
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
#: 쓰지 못할 시군구가 이 비율을 넘으면 전국을 거절한다.
MAX_UNUSABLE_SHARE = 0.1
#: 분석을 정하지 못한 시군구가 이 비율을 넘으면 전국을 거절한다. 정상 응답에서는 지금 값이 있는
#: 229곳이 모두 분석 한 줄을 받았고(0%), 예보를 빼 달라는 요청이 통하지 않으면 모두 정하지
#: 못한다(100%). 몇 곳만 모르는 것은 그곳을 예보로 두면 되므로 가운데를 잡는다.
MAX_UNANALYZED_SHARE = 0.5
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
    #: 분석과 예보.
    rows: list[Any]
    #: 예보를 뺀 응답. 시군구마다 분석 한 줄이다.
    analyses: list[Any]
    requests: int


@dataclass(frozen=True, slots=True)
class WildfireRegion:
    """시군구 하나의 저장 행. ``forecasts``는 대상 시각 순서다."""

    sigungu_code: str
    sigungu_name: str
    sido_name: str | None
    #: 분석 줄의 시각. 오래됐을 수 있다. 어느 줄이 분석인지 모르면 비운다.
    analysis_at: datetime | None
    forecasts: list[dict[str, Any]]


@dataclass(frozen=True, slots=True)
class WildfireRegions:
    regions: list[WildfireRegion]
    rows_outdated: int
    #: 옛 줄만 와서 저장하지 못한 시군구.
    regions_outdated: list[str]
    #: 그 가운데 저장돼 있는 곳. 받던 값이 새로 멈춘 것이다.
    regions_stopped: list[str]
    #: 이번에 뺀 시군구 코드 → 까닭.
    regions_rejected: dict[str, str]
    #: 저장돼 있는데 이번에 한 줄도 오지 않은 시군구.
    regions_absent: list[str]
    #: 같은 시각에 다른 값이 와서 더 위험한 쪽을 고른 시각의 수.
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
        analyses, first = await _every_page(client, exclude_forecast=True)
        rows, second = await _every_page(client, exclude_forecast=False)
        return WildfireFetch(rows, analyses, first + second)


async def _every_page(client: Any, *, exclude_forecast: bool) -> tuple[list[Any], int]:
    rows: list[Any] = []
    for page_no in range(1, MAX_PAGES + 1):
        page = await client.safety.wildfire_risk_forecast_sigungu(
            exclude_forecast=exclude_forecast, page_no=page_no, num_of_rows=PAGE_SIZE,
        )
        rows.extend(page.items)
        if not page.items or not page.has_next_page:
            break
    if len(rows) != page.total_count:
        raise WildfireResponseError(
            f"산불위험예보 {len(rows)}줄을 받았지만 totalCount는 {page.total_count}입니다."
        )
    return rows, page_no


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


def _missing_times(times: Collection[datetime], common: Collection[datetime]) -> bool:
    """전국에 있는 예보 시각이 이 시군구에만 빠졌는가(쪽 사이에서 잃은 줄).

    갱신이 이르거나 늦은 시군구는 예보가 한쪽으로 밀려 있다. 그때는 자기 기간 안만 견준다.
    """
    missing = set(common) - set(times)
    if not missing or not times:
        return bool(missing)
    if min(times) < min(common) or max(times) > max(common):
        return any(min(times) <= at <= max(times) for at in missing)
    return True


def _analysis_time(rows: Sequence[Any], *, now: datetime) -> datetime | None:
    """예보를 뺀 응답이 준 시각. 여러 개이거나 앞날이면 어느 것이 분석인지 알 수 없다."""
    times = {row.analysis_at for row in rows}
    if len(times) != 1 or None in times:
        return None
    [at] = times
    return at if at <= now else None


def wildfire_regions(
    rows: Sequence[Any], analyses: Sequence[Any], *, now: datetime, stored: Collection[str] = (),
) -> WildfireRegions:
    """응답 줄을 시군구별로 묶는다. 시군구만 뺄 이상과 전국을 거절할 이상은 모듈 설명을 본다.

    ``stored``는 지금 저장돼 있는 시군구다. 줄 수가 맞아도 나라의 일부만 온 응답을 가린다.
    """
    cutoff = now - KEEP_PAST
    grouped: dict[str, list[Any]] = {}
    marks: dict[str, list[Any]] = {}
    for row in (*rows, *analyses):
        code = (row.region_code or "").strip()
        if len(code) != 5 or not code.isdigit():
            raise WildfireResponseError("산불위험예보 줄에 시군구 코드가 없습니다.")
        grouped.setdefault(code, []).append(row)
    for row in analyses:
        marks.setdefault(row.region_code.strip(), []).append(row)

    outdated: list[str] = []
    analysis: dict[str, datetime | None] = {}
    forecasts: dict[str, frozenset[datetime]] = {}
    for code in sorted(grouped):
        times = {row.analysis_at for row in grouped[code] if row.analysis_at is not None}
        if times and max(times) < cutoff:
            outdated.append(code)
            continue
        at = analysis[code] = _analysis_time(marks.get(code, ()), now=now)
        forecasts[code] = frozenset(
            time for time in times if time >= cutoff and (at is None or time > at)
        )
    if not analysis:
        raise WildfireNothingCurrent("산불위험예보에 지금이나 앞으로의 값이 없습니다.")
    counted = Counter(forecasts.values())
    common = max(counted, key=lambda times: (counted[times], sorted(times)))

    regions: list[WildfireRegion] = []
    rejected: dict[str, str] = {}
    conflicts = 0
    for code, at in analysis.items():
        try:
            if _missing_times(forecasts[code], common):
                raise _RegionRejected("빠진 시각")
            region, conflicting = _region(
                code, grouped[code], marks.get(code, ()), analysis_at=at, cutoff=cutoff,
            )
        except _RegionRejected as exc:
            rejected[code] = str(exc)
        else:
            regions.append(region)
            conflicts += conflicting
    absent = sorted(set(stored) - set(grouped))
    expected = len(grouped) + len(absent)
    if len(rejected) + len(outdated) + len(absent) > expected * MAX_UNUSABLE_SHARE:
        raise WildfireResponseError(
            f"산불위험예보 시군구 {expected}곳 가운데 명세와 다른 곳 {len(rejected)}, "
            f"옛 줄뿐인 곳 {len(outdated)}, 오지 않은 곳 {len(absent)}입니다. "
            + ", ".join(f"{code} {reason}" for code, reason in list(rejected.items())[:5])
        )
    unanalyzed = sum(1 for region in regions if region.analysis_at is None)
    if unanalyzed > len(regions) * MAX_UNANALYZED_SHARE:
        raise WildfireResponseError(
            f"산불위험예보 시군구 {len(regions)}곳 가운데 {unanalyzed}곳의 분석을 "
            "정하지 못했습니다. 예보를 뺀 응답이 예보를 담았거나 비어 있습니다."
        )
    return WildfireRegions(
        regions=regions,
        rows_outdated=sum(
            1 for row in rows if row.analysis_at is not None and row.analysis_at < cutoff
        ),
        regions_outdated=outdated,
        regions_stopped=sorted(set(outdated) & set(stored)),
        regions_rejected=rejected,
        regions_absent=absent,
        rows_conflicting=conflicts,
    )


def _region(
    code: str, rows: Sequence[Any], analyses: Sequence[Any], *,
    analysis_at: datetime | None, cutoff: datetime,
) -> tuple[WildfireRegion, int]:
    """``rows``에는 ``analyses``도 들어 있다."""
    if any(row.analysis_at is None for row in rows):
        raise _RegionRejected("시각 없음")
    # 라이브러리는 ``sigun``이 비면 시도 이름을 시군구 이름으로 준다. 세종시는 두 이름이 원래 같아
    # 값끼리 비교해서는 가릴 수 없다.
    names = {str(row.raw.get("sigun") or "").strip() for row in rows}
    parents = {row.upper_region_name for row in rows}
    if len(names) != 1 or len(parents) != 1 or "" in names:
        raise _RegionRejected("시군구 이름")
    entries: dict[datetime, dict[str, Any]] = {}
    conflicts: set[datetime] = set()
    for row in rows:
        if row.analysis_at < cutoff:
            continue
        entry = _entry(row)
        previous = entries.setdefault(row.analysis_at, entry)
        if previous != entry:
            conflicts.add(row.analysis_at)
            entries[row.analysis_at] = max(previous, entry, key=_riskier)
    if analysis_at in entries:
        # 같은 시각의 예보 줄이 더 위험해도 분석이라고 하지 않는다.
        entries[analysis_at] = max(map(_entry, analyses), key=_riskier)
    [name], [parent] = names, parents
    return WildfireRegion(
        sigungu_code=code,
        sigungu_name=name,
        sido_name=parent,
        analysis_at=analysis_at.astimezone(KST) if analysis_at else None,
        forecasts=[entries[at] for at in sorted(entries)],
    ), len(conflicts)


def wildfire_source_record(fetched: WildfireFetch, *, fetched_at: datetime) -> dict[str, Any]:
    """받은 줄 전체를 원문 그대로 한 건으로 남긴다. 항목 이름은 한 번만 적는다."""
    received = {"items": fetched.rows, "analyses": fetched.analyses}
    columns = sorted({key for rows in received.values() for row in rows for key in row.raw})
    return make_source_record(
        provider=KRFOREST_PROVIDER,
        dataset_key=KRFOREST_WILDFIRE_DATASET,
        location_id="nationwide",
        payload={
            "columns": columns,
            **{
                name: [jsonable([row.raw.get(key) for key in columns]) for row in rows]
                for name, rows in received.items()
            },
        },
        endpoint=WILDFIRE_ENDPOINT,
        request_params={"numOfRows": PAGE_SIZE, "pages": fetched.requests},
        fetched_at=fetched_at,
    )
