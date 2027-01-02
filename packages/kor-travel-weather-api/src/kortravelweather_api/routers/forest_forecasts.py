"""산에 갈 때 보는 예보. 위치마다의 날씨와 달리 시군구나 산악 지점으로 찾는다."""

from datetime import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from kortravelweather.area_forecast_store import (
    list_mountain_forecasts,
    location_bjd_code,
    read_mountain_forecast,
    read_wildfire_risk,
)
from kortravelweather.repository import WeatherRepository

from ..public_response import PublicRequest, Rendered, render, respond
from ..response import Envelope
from .weather import repository

router = APIRouter(prefix="/v1/weather", tags=["weather"])

RiskClass = Literal["low", "somewhat_high", "high", "very_high"]


class _Out(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceOut(_Out):
    """화면에 함께 적을 출처와 이용 조건."""

    provider: str
    name: str
    url: str
    terms: str


WILDFIRE_SOURCE = SourceOut(
    provider="산림청 국립산림과학원",
    name="산불위험예보정보",
    url="https://www.data.go.kr/data/15084817/openapi.do",
    terms="이용허락범위 제한 없음",
)


class RiskClassPercentOut(_Out):
    """시군구 안에서 각 등급이 차지하는 비율(%). 낮음, 다소높음, 높음, 매우높음 순서다."""

    low: float
    somewhat_high: float
    high: float
    very_high: float


class WildfireRiskEntryOut(_Out):
    target_at: datetime = Field(description="이 값이 말하는 시각")
    is_forecast: bool = Field(description="false면 그 시각의 분석, true면 예보")
    mean: float = Field(description="산불위험예보지수 평균")
    maximum: float = Field(description="산불위험예보지수 최댓값")
    minimum: float = Field(description="산불위험예보지수 최솟값")
    standard_deviation: float
    class_percent: RiskClassPercentOut
    leading_class: RiskClass = Field(
        description="비율이 가장 큰 등급. 비율이 같으면 더 위험한 쪽이다"
    )


class WildfireRegionOut(_Out):
    sigungu_code: str
    name: str
    sido_name: str | None
    match: Literal["exact", "parent_city"] = Field(
        description="parent_city는 일반구를 시 전체의 값에 이은 것"
    )


class WildfireRiskOut(_Out):
    status: Literal["known", "unknown_region", "address_unknown", "not_collected"]
    bjd_code: str | None
    region: WildfireRegionOut | None = None
    analysis_at: datetime | None = Field(default=None, description="분석 기준 시각")
    collected_at: datetime | None = None
    stale: bool = Field(default=True, description="마지막 수집이 오래됐거나 값이 없다")
    current: WildfireRiskEntryOut | None = None
    forecast: list[WildfireRiskEntryOut] = []
    source_record_key: str | None = None
    source: SourceOut = WILDFIRE_SOURCE


WildfireRiskResponse = Envelope[WildfireRiskOut]


@router.head("/wildfire-risk", include_in_schema=False)
@router.get(
    "/wildfire-risk",
    response_model=WildfireRiskResponse,
    summary="시군구 산불위험예보 조회",
    description=(
        "법정동 코드(bjd_code) 또는 위치(location_id) 하나로 그 시군구의 산불위험예보를 읽는다. "
        "current는 지금 시각의 값, forecast는 앞으로 약 나흘의 예보다. 예보는 바뀔 수 있다. "
        "값이 없거나 낮다고 입산이 허용된다는 뜻은 아니며, 입산통제 정보는 담지 않는다."
    ),
)
async def wildfire_risk(
    request: Request,
    repo: Annotated[WeatherRepository, Depends(repository)],
    bjd_code: Annotated[
        str | None, Query(pattern=r"^(?:[0-9]{5}|[0-9]{10})$", max_length=10)
    ] = None,
    location_id: Annotated[str | None, Query(min_length=1, max_length=120)] = None,
) -> Response:
    public = PublicRequest.of(request)
    if (bjd_code is None) == (location_id is None):
        raise HTTPException(422, detail="bjd_code와 location_id 중 하나만 보냅니다.")

    def build() -> Rendered:
        code = bjd_code
        if location_id is not None:
            found, code = location_bjd_code(repo, location_id)
            if not found:
                raise HTTPException(404, detail="위치를 찾을 수 없습니다.")
        data = (
            read_wildfire_risk(repo, bjd_code=code)
            if code else {"bjd_code": None, "status": "address_unknown"}
        )
        return render(
            public, WildfireRiskResponse, WildfireRiskOut.model_validate(data), public.meta()
        )

    return await respond(build)


MOUNTAIN_SOURCE = SourceOut(
    provider="기상청",
    name="산악예보",
    url="https://www.data.go.kr/data/15139481/openapi.do",
    terms="공공누리 제1유형(출처표시)",
)


class MountainPointOut(_Out):
    mountain_num: int = Field(description="기상청 산악예보 지점번호")
    name: str
    latitude: float
    longitude: float
    altitude_m: float
    base_at: datetime | None = Field(description="예보 발표 시각. 받은 적이 없으면 null")
    collected_at: datetime | None
    stale: bool = Field(description="마지막 수집이 오래됐거나 값이 없다")


class MountainPointListItemOut(MountainPointOut):
    distance_km: float | None = Field(description="요청한 좌표에서의 수평 거리")


class MountainPointsOut(_Out):
    points: list[MountainPointListItemOut]
    source: SourceOut = MOUNTAIN_SOURCE


class MountainHourOut(_Out):
    target_at: datetime
    temperature: float | None = Field(description="기온(℃)")
    apparent_temperature: float | None = Field(description="체감온도(℃). 원천이 줄 때만 있다")
    humidity: float | None = Field(description="습도(%)")
    precipitation_probability: float | None = Field(description="강수확률(%)")
    precipitation: str | None = Field(
        description="강수량 범주(예: 1.0mm 미만)나 세기(예: 약한 비). 숫자로 바꾸지 않는다"
    )
    snow: str | None = Field(description="눈의 양 범주나 세기")
    sky: str | None = Field(description="맑음, 구름많음, 흐림")
    wind_speed: float | None = Field(
        description="풍속(m/s). 뒤쪽 3시간 간격 예보에는 없고 wind_strength만 있다"
    )
    wind_strength: str | None = Field(description="약한 바람, 약간 강한 바람, 강한 바람")
    wind_direction: float | None = Field(description="풍향(도)")


class MountainForecastOut(MountainPointOut):
    status: Literal["known", "not_collected"]
    hours: list[MountainHourOut]
    source_record_key: str | None
    source: SourceOut = MOUNTAIN_SOURCE


MountainPointsResponse = Envelope[MountainPointsOut]
MountainForecastResponse = Envelope[MountainForecastOut]


@router.head("/mountain-forecasts", include_in_schema=False)
@router.get(
    "/mountain-forecasts",
    response_model=MountainPointsResponse,
    summary="산악예보 지점 목록",
    description=(
        "기상청 산악예보 153개 지점. lat과 lon을 함께 주면 가까운 순서다. "
        "거리는 수평 거리라 높이가 다를 수 있으니 altitude_m을 함께 본다."
    ),
)
async def mountain_points(
    request: Request,
    repo: Annotated[WeatherRepository, Depends(repository)],
    lat: Annotated[float | None, Query(ge=33, le=43)] = None,
    lon: Annotated[float | None, Query(ge=124, le=132)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 200,
) -> Response:
    public = PublicRequest.of(request)
    if (lat is None) != (lon is None):
        raise HTTPException(422, detail="lat과 lon을 함께 보냅니다.")

    def build() -> Rendered:
        near = None if lat is None or lon is None else (lat, lon)
        points = list_mountain_forecasts(repo, near=near, limit=limit)
        body = MountainPointsOut.model_validate({"points": points})
        return render(public, MountainPointsResponse, body, public.meta())

    return await respond(build)


@router.head("/mountain-forecasts/{mountain_num}", include_in_schema=False)
@router.get(
    "/mountain-forecasts/{mountain_num}",
    response_model=MountainForecastResponse,
    summary="산악예보 지점의 시간별 예보",
    description=(
        "지금부터의 예보를 시각 순서로 준다. 앞쪽은 1시간, 뒤쪽은 3시간 간격이고 예보는 바뀔 수 "
        "있다. 입산통제 정보는 담지 않는다."
    ),
)
async def mountain_forecast(
    request: Request,
    repo: Annotated[WeatherRepository, Depends(repository)],
    mountain_num: int,
) -> Response:
    public = PublicRequest.of(request)

    def build() -> Rendered:
        data = read_mountain_forecast(repo, mountain_num)
        if data is None:
            raise HTTPException(404, detail="산악예보 지점을 찾을 수 없습니다.")
        return render(
            public, MountainForecastResponse, MountainForecastOut.model_validate(data),
            public.meta(),
        )

    return await respond(build)
