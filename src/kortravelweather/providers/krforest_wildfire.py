"""산림청 국립산림과학원 산불위험예보(``15084817``) adapter.

시군구마다 지금 분석과 약 나흘치 예보가 3시간 간격으로 한 줄씩 온다. 좌표가 없는 구역 자료라
위치를 만들지 않고 시군구 표에 저장한다(``kortravelweather.area_forecast_store``).

실제 응답에서 확인한 것(2027-01):

- ``analdate``는 발표 시각이 아니라 그 줄이 말하는 **대상 시각**이다. 첫 시각이 현재 분석이다.
- ``d1``~``d4``는 네 등급이 차지하는 비율(%)이고 더하면 100이다. 명세는 이름만 적는다.
- 몇 달 지난 옛 줄이 그대로 섞여 온다(울릉군). 대상 시각이 지난 줄은 쓰지 않는다.
- 같은 시군구·시각이 두 번 올 수 있다.
"""

from __future__ import annotations

import asyncio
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

#: 분석은 3시간마다 나온다. 몇 회 늦어도 받되, 몇 달 전 값은 현재로 보이지 않게 버린다.
ANALYSIS_MAX_AGE = timedelta(hours=12)
#: 지금은 약 7,800줄(8쪽)이다. 끝없이 부르지 않게 막는 상한이다.
MAX_PAGES = 20
PAGE_SIZE = 1000


class WildfireResponseError(RuntimeError):
    """줄 수가 ``totalCount``와 다르거나 줄의 값이 명세와 다르다. 저장된 값을 그대로 둔다."""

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
    forecasts: list[dict[str, Any]]


@dataclass(frozen=True, slots=True)
class WildfireRegions:
    regions: list[WildfireRegion]
    analysis_at: datetime
    rows_outdated: int
    #: 옛 줄만 와서 저장하지 못한 시군구.
    regions_outdated: list[str]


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
    missing = [name for name, value in numbers.items() if value is None]
    shares = [numbers[name] for name in ("low", "somewhat_high", "high", "very_high")]
    if missing or not all(0 <= value <= 100 for value in shares):
        raise WildfireResponseError(
            f"산불위험예보 줄의 값이 명세와 다릅니다: 빈 항목 {missing}, 비율 {shares}"
        )
    return {"target_at": row.analysis_at.isoformat(), **numbers}


def wildfire_regions(rows: Sequence[Any], *, now: datetime) -> WildfireRegions:
    """응답 줄을 시군구별로 묶는다. 코드·시각·값이 없는 줄이 있으면 전체를 거절한다."""
    cutoff = now - ANALYSIS_MAX_AGE
    grouped: dict[str, dict[datetime, dict[str, Any]]] = {}
    names: dict[str, tuple[str, str | None]] = {}
    outdated: set[str] = set()
    rows_outdated = 0
    for row in rows:
        code = (row.region_code or "").strip()
        name = (row.region_name or "").strip()
        if len(code) != 5 or not code.isdigit() or not name or row.analysis_at is None:
            raise WildfireResponseError("산불위험예보 줄에 시군구 코드, 이름, 시각이 없습니다.")
        if row.analysis_at < cutoff:
            rows_outdated += 1
            outdated.add(code)
            continue
        entry = _entry(row)
        previous = grouped.setdefault(code, {}).setdefault(row.analysis_at, entry)
        if previous != entry:
            raise WildfireResponseError(
                f"산불위험예보가 {code}의 {entry['target_at']}에 서로 다른 값을 주었습니다."
            )
        names[code] = (name, str(row.raw.get("doname") or "").strip() or None)
    if not grouped:
        raise WildfireNothingCurrent("산불위험예보에 지금이나 앞으로의 값이 없습니다.")
    return WildfireRegions(
        regions=[
            WildfireRegion(
                sigungu_code=code,
                sigungu_name=names[code][0],
                sido_name=names[code][1],
                forecasts=[grouped[code][at] for at in sorted(grouped[code])],
            )
            for code in sorted(grouped)
        ],
        analysis_at=min(at for by_time in grouped.values() for at in by_time).astimezone(KST),
        rows_outdated=rows_outdated,
        regions_outdated=sorted(outdated - set(grouped)),
    )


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
