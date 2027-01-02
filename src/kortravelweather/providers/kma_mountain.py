"""기상청 API허브 산악예보(``typ08/getMountainWeather``, 공공데이터포털 15139481) adapter.

산 정상과 고개 153곳의 시간별 예보다. data.go.kr 키가 아니라 API허브 키를 쓰고, 그 키로 산악예보
활용신청을 따로 해야 한다. 지점 하나마다 한 번 부른다.

아직 실제 응답을 보지 못했다. 해석은 python-kma-api의 ``kma.mountain``이 공식 명세서와
활용가이드로 한다. 일출·일몰은 값의 형식이 문서에 없어 원문에만 남긴다.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from kma import MOUNTAIN_FORECAST_POINTS, ApiHubClient, MountainForecastItem
from kma.exceptions import KmaAuthError, KmaError
from kma.time_utils import format_base, latest_vilage_base, parse_kma_datetime

from kortravelweather.models import KST
from kortravelweather.ops_calllog import provider_client
from kortravelweather.providers.base import jsonable, make_source_record

KMA_APIHUB_PROVIDER = "kma-apihub"
KMA_MOUNTAIN_DATASET = "kma_mountain_forecast"
MOUNTAIN_ENDPOINT = "/typ08/getMountainWeather"
APPLY_URL = "https://apihub.kma.go.kr/apiList.do?seqApi=971&seqApiSub=987"

#: 산악예보가 언제 올라오는지는 문서에 없다. 막 나온 발표를 153곳에 헛되이 묻지 않게 한 시간 둔다.
PUBLISH_MARGIN = timedelta(hours=1)
PUBLISH_STEP = timedelta(hours=3)
#: 지점이 이만큼 잇따라 실패하면 원천의 문제로 보고 나머지를 부르지 않는다.
MAX_CONSECUTIVE_FAILURES = 5

_NUMBERS = {
    "TMP": "temperature",
    "STA": "apparent_temperature",
    "REH": "humidity",
    "POP": "precipitation_probability",
    "WSD": "wind_speed",
    "VEC": "wind_direction",
}
_TEXTS = {"PCP": "precipitation", "SNO": "snow"}
_HOUR_FIELDS = (*_NUMBERS.values(), *_TEXTS.values(), "sky", "wind_strength")


class MountainForecastNotApproved(RuntimeError):
    """키는 맞지만 산악예보 활용신청을 하지 않았다. 고장이 아니라 신청할 일이다."""


class MountainForecastEmpty(RuntimeError):
    """어느 지점도 예보를 주지 않았다."""

    failure_kind = "nothing_published"


@dataclass(frozen=True, slots=True)
class MountainForecast:
    mountain_num: int
    base_at: datetime
    items: list[MountainForecastItem]


@dataclass(slots=True)
class MountainFetchResult:
    forecasts: list[MountainForecast] = field(default_factory=list)
    requests: int = 0
    #: 지점번호 → 못 받은 까닭.
    failures: dict[int, str] = field(default_factory=dict)


def fetch_mountain_forecasts(
    *, api_key: str, timeout: float, retries: int, now: datetime | None = None,
) -> MountainFetchResult:
    return asyncio.run(_fetch(
        api_key=api_key, client_timeout=timeout, retries=retries, now=now or datetime.now(KST),
    ))


async def _fetch(
    *, api_key: str, client_timeout: float, retries: int, now: datetime
) -> MountainFetchResult:
    result = MountainFetchResult()
    async with provider_client(
        ApiHubClient, KMA_APIHUB_PROVIDER, api_key,
        follow_redirects=True, timeout=client_timeout, retries=retries,
    ) as client:
        base = parse_kma_datetime(*latest_vilage_base(now - PUBLISH_MARGIN))
        consecutive = 0
        error: KmaError | None = None
        for point in MOUNTAIN_FORECAST_POINTS:
            number = point.mountain_num
            try:
                items = await _call(client, result, number, base)
                if not items and not result.forecasts and result.requests == 1:
                    # 첫 지점이 비면 아직 올라오지 않은 발표로 보고 앞 발표를 쓴다.
                    base -= PUBLISH_STEP
                    items = await _call(client, result, number, base)
            except KmaAuthError as exc:
                if exc.status_code == 403:
                    raise MountainForecastNotApproved(
                        f"기상청 API허브에서 산악예보 활용신청이 필요합니다: {APPLY_URL}"
                    ) from exc
                raise
            except KmaError as exc:
                error = exc
                result.failures[number] = exc.failure_kind or type(exc).__name__
            else:
                if items:
                    result.forecasts.append(MountainForecast(number, base, items))
                    consecutive = 0
                    continue
                result.failures[number] = "empty"
            consecutive += 1
            if consecutive >= MAX_CONSECUTIVE_FAILURES:
                break
    if not result.forecasts:
        if error is not None:
            raise error
        raise MountainForecastEmpty("산악예보를 준 지점이 없습니다.")
    return result


async def _call(
    client: ApiHubClient, result: MountainFetchResult, number: int, base: datetime
) -> list[MountainForecastItem]:
    base_date, base_time = format_base(base)
    result.requests += 1
    return await client.mountain_forecast(number, base_date=base_date, base_time=base_time)


def forecast_hours(items: Sequence[MountainForecastItem]) -> list[dict[str, Any]]:
    """자료 구분마다 한 줄인 응답을 예보 시각마다 한 묶음으로 바꾼다."""
    hours: dict[datetime, dict[str, Any]] = {}
    for item in items:
        name = _NUMBERS.get(item.category) or _TEXTS.get(item.category)
        if name is None and item.category != "SKY":
            continue
        hour = hours.setdefault(item.forecast_at, dict.fromkeys(_HOUR_FIELDS))
        if item.category == "SKY":
            hour["sky"] = item.label
        elif item.qualitative:
            # 뒤쪽 3시간 간격 구간의 1·2·3은 양이 아니라 세기다.
            hour["wind_strength" if item.category == "WSD" else name] = item.label
        elif item.category in _NUMBERS:
            hour[name] = None if item.value is None else float(item.value)
        else:
            hour[name] = item.value
    return [
        {"target_at": at.isoformat(), **hours[at]} for at in sorted(hours)
    ]


def mountain_source_record(forecast: MountainForecast, *, fetched_at: datetime) -> dict[str, Any]:
    """지점의 응답을 원문 그대로 남긴다. 모든 줄이 같은 항목은 한 번만 적는다."""
    raws = [item.raw for item in forecast.items]
    keys = sorted({key for raw in raws for key in raw})
    columns = {key: jsonable([raw.get(key) for raw in raws]) for key in keys}
    common = {
        key: values[0] for key, values in columns.items()
        if len(values) > 1 and all(value == values[0] for value in values)
    }
    return make_source_record(
        provider=KMA_APIHUB_PROVIDER,
        dataset_key=KMA_MOUNTAIN_DATASET,
        location_id=f"mountain:{forecast.mountain_num}",
        payload={
            "common": common,
            "columns": {key: values for key, values in columns.items() if key not in common},
        },
        endpoint=MOUNTAIN_ENDPOINT,
        request_params={
            "mountainNum": forecast.mountain_num, "base_at": forecast.base_at.isoformat(),
        },
        fetched_at=fetched_at,
    )
