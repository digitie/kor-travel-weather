"""``/v1/service/weather/*`` — 소비자(PinVi 서버) 상세 읽기 (ADR-107).

PinVi가 기본 화면(좌표 묶음·마커)과 상세 화면(예보·일별 요약·특보)을 위해 weather를
직접 부른다(Map ADR-135, PinVi ADR-086). 값은 Dagster writer가 서비스 export 승인 집합을 Valkey
세대로 옮겨 둔 것(:mod:`kortravelweather.detail_store`)이고, 데이터셋마다 다음 순서로 고른다.

1. Valkey 세대가 있고 writer 지연(``checked_at``)이 그 데이터셋 상한 안이면 Valkey.
2. 아니면(미설정·연결 실패·적재 전·writer 지연) DB(:mod:`kortravelweather.detail_fallback`).
3. DB도 실패하면, 늦었더라도 Valkey 세대가 있으면 그것(``writer_lag_seconds``로 드러난다).
4. 둘 다 없으면 그 부분은 ``unavailable``. 위치 자체를 못 읽으면 503.

응답 모양은 Map ``/v1/service/weather/*``(Map ADR-114 W7) 묶음을 따르고 Map 전용 ``feature_id``만
없다. 부분마다 ``freshness.served_from``이 값의 출처(valkey·database)를 알린다. 특보(``alerts``)는
요청했을 때만 DB에서 읽는다(캐시하지 않는다).

인증은 :func:`~kortravelweather_api.auth.require_service_reader`(전용 읽기 token, admin token 불가).
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from time import monotonic, perf_counter
from typing import Annotated, Any, Final, Literal

from anyio import to_thread
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import Response
from kortravelcommon.feature import GeoPoint
from kortravelcommon.feature.markers import WEATHER_LOCATION, WeatherFeatureFields
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator
from sqlalchemy.exc import SQLAlchemyError

from kortravelweather.alert_projection import AlertContext
from kortravelweather.detail_fallback import (
    daily_progress_at,
    fallback_current,
    fallback_daily,
    fallback_forecasts,
    fallback_locations,
    fallback_nearest,
)
from kortravelweather.detail_state import (
    DAILY_SUMMARY_DAYS,
    DATASET_CURRENT,
    DATASET_DAILY,
    DATASET_FORECASTS,
    DATASET_LOCATIONS,
    DETAIL_DATASETS,
    FORECAST_STYLES,
    DetailCoordinate,
    DetailCurrent,
    DetailDailySlotOut,
    DetailDailySummary,
    DetailDataset,
    DetailForecast,
    DetailForecastGroup,
    DetailLocation,
    DetailObservation,
    ForecastStyle,
    LocationSource,
    future_groups,
    load_location_sources,
    usable_daily_slots,
)
from kortravelweather.detail_store import DetailStateStore, DetailStoreError, GenerationMeta
from kortravelweather.models import WeatherLocation, kst_now
from kortravelweather.repository import WeatherRepository

from ..auth import require_service_reader
from ..public_response import accepts_gzip, record_queue_wait
from ..read_limits import PublicReadTimeout, public_read_deadline
from ..response import Problem, request_id
from .weather import (
    WeatherValueOut,
    _area_alerts,
    _split_weather_values,
    _unverified_alert_scope,
    value_out,
)

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/v1/service/weather",
    tags=["service weather detail"],
    dependencies=[Depends(require_service_reader)],
)

MAX_BATCH: Final = 50
"""좌표와 ``POST /locations/batch``의 location_ids 상한(Map ``MAX_BATCH``와 같다)."""
NEAREST_CANDIDATES: Final = 10
"""``/resolve``가 관측·세 구간 요약을 찾아 보는 가까운 위치 수."""
FORECAST_CANDIDATES: Final = 50
"""``/resolve``가 예보를 찾아 보는 가까운 위치 수(대기질 측정소가 몰린 도심 대비)."""
DEFAULT_RADIUS_M: Final = 20_000.0
MAX_RADIUS_M: Final = 100_000.0
MAX_FORECAST_HORIZON: Final = timedelta(days=15)
"""``forecast_to`` 상한(지금부터). 어느 provider 예보 범위보다 길다 — 실수로 큰 창을 막는다."""
ALERT_ROWS_PER_LOCATION: Final = 20
_PICK_CHUNK: Final = 5
_LOCATION_ID_PATTERN: Final = r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$"

Section = Literal["current", "forecasts", "daily_summaries", "alerts"]
SectionStatus = Literal["ok", "not_loaded", "unavailable", "no_data"]
ServedFrom = Literal["valkey", "database"]
DelayStatus = Literal["ok", "delayed", "unknown"]
_DELAY_DOC: Final = "이 위치가 쓰는 측정소와 격자만 본 지연. `freshness`는 묶음 전체의 상태다."
_DEFAULT_SECTIONS: Final[tuple[Section, ...]] = ("current", "forecasts", "daily_summaries")
_STATUS_DOC = (
    "ok · not_loaded(Valkey 세대가 아직 없고 DB 경로도 쓸 수 없음) · unavailable(읽지 못했거나 "
    "저장 값이 깨짐) · no_data(읽었으나 이 위치에 항목이 없음)."
)


# -- 응답 모델 -------------------------------------------------------------------


class DetailFreshness(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset: str
    served_from: ServedFrom = Field(description="이 부분 값의 출처.")
    generation: str | None = Field(description="Valkey 세대 id. database면 null.")
    source_collected_at: AwareDatetime | None = Field(
        description=(
            "valkey: export 원천 수집 시각(페이지 중 가장 이른 값). database: 이 위치 값의 가장 "
            "늦은 known_at(일별 요약은 사전 계산 checkpoint). 위치 목록은 null."
        ),
    )
    source_status: Literal["ok", "stale"] | None = Field(
        description="export 집합 상태. database·위치 목록은 null(해당 없음).",
    )
    loaded_at: AwareDatetime = Field(
        description="valkey: 이 세대로 교체한 시각. database: 이 요청이 DB를 읽은 시각.",
    )
    checked_at: AwareDatetime | None = Field(
        description=(
            "writer가 이 세대를 마지막으로 확인한 시각(바뀌지 않았어도 갱신). database는 null."
        ),
    )
    writer_lag_seconds: int | None = Field(
        description="지금 − checked_at. 데이터셋 상한을 넘으면 DB에서 읽는다. database는 null.",
    )
    age_seconds: int = Field(
        description=(
            "source_collected_at(없으면 checked_at·loaded_at)부터 지금까지. database는 이 위치 "
            "값의 가장 늦은 known_at(일별 요약은 사전 계산 checkpoint)부터."
        ),
    )
    max_age_seconds: int = Field(description=(
        "이 묶음을 지연으로 보는 나이. 원천마다 상한이 달라, 가장 먼저 상한에 닿는 "
        "원천에 맞춘 값이다. "
        "모르면 데이터셋의 고정 상한이다."
    ))
    stale: bool = Field(description=(
        "age_seconds > max_age_seconds. stale이어도 값은 준다. 받은 시각만 본다. 원천이 옛 관측을 "
        "계속 주는 것은 source_status와 delay로 본다."
    ))
    item_count: int | None = Field(description="Valkey 세대 항목 수. database는 null.")


class DetailSourceDelay(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: str
    dataset_key: str | None = Field(description="원천 데이터셋. status가 unknown이면 null.")
    collected_at: AwareDatetime | None = Field(
        description="이 위치의 측정소나 격자를 마지막으로 성공해 받은 시각. 모르면 null.",
    )
    data_revision_at: AwareDatetime | None = Field(
        description="받은 값의 기준 시각(관측·발표). 원천이 옛 값을 계속 주면 이 시각만 늙는다.",
    )
    max_age_seconds: int | None = Field(description=(
        "이 원천을 지연으로 보는 나이. 두 시각 가운데 이른 쪽에 적용한다. 모르면 null."
    ))
    status: DelayStatus


class DetailDelay(BaseModel):
    """이 위치만의 지연. 묶음 전체의 상태인 `freshness`와 따로 본다."""

    model_config = ConfigDict(extra="forbid")

    status: DelayStatus = Field(description=(
        "ok: 이 부분의 값을 낸 원천을 모두 제때 받음 · delayed: 하나라도 늦음 · "
        "unknown: 늦은 것은 없지만 받은 시각을 모르는 원천이 있음"
        "(값이 없을 때와 DB에서 읽은 때 포함). "
        "unknown을 정상으로 읽지 않는다."
    ))
    sources: list[DetailSourceDelay] = Field(description="이 부분의 값을 낸 원천별 판단.")


class DetailLocationOut(DetailLocation):
    distance_m: float | None = Field(default=None, description="/resolve일 때 요청 좌표와의 거리.")


class DetailSectionSource(BaseModel):
    model_config = ConfigDict(extra="forbid")

    location_id: str
    distance_m: float | None = Field(description="/resolve일 때 요청 좌표에서의 거리.")


class DetailCurrentSection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: SectionStatus = Field(description=_STATUS_DOC)
    source: DetailSectionSource | None
    freshness: DetailFreshness | None
    observations: list[DetailObservation]
    delay: DetailDelay = Field(description=_DELAY_DOC)


class DetailForecastSection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: SectionStatus = Field(description=_STATUS_DOC)
    source: DetailSectionSource | None
    freshness: DetailFreshness | None
    groups: list[DetailForecastGroup] = Field(
        description=(
            "provider별 묶음. forecast_from(기본 지금)보다 이른·forecast_to 뒤 시각은 뗐다."
        ),
    )
    delay: DetailDelay = Field(description=_DELAY_DOC)


class DetailForecastSections(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ultra_short: DetailForecastSection | None = None
    short: DetailForecastSection | None = None
    mid: DetailForecastSection | None = None
    external: DetailForecastSection | None = None


class DetailDailySection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: SectionStatus = Field(description=_STATUS_DOC)
    source: DetailSectionSource | None
    freshness: DetailFreshness | None
    slots: list[DetailDailySlotOut] = Field(
        description="최근 daily_days일의 (date, slot) 오름차순.",
    )
    delay: DetailDelay = Field(description=_DELAY_DOC)


class DetailAlertSection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["ok", "unavailable"]
    served_from: Literal["database"] = "database"
    alert_context: AlertContext | None = Field(default=None, exclude_if=lambda v: v is None)
    alert_scope_unverified: bool = Field(
        description="행정구역 근거를 확인하지 못한 특보가 있어 빈 목록을 해제로 읽으면 안 된다.",
    )
    items: list[WeatherValueOut] = Field(
        description="이 위치에 지금 유효한 특보(/markers와 같은 투영).",
    )


class DetailBundle(BaseModel):
    model_config = ConfigDict(extra="forbid")

    location: DetailLocationOut
    location_freshness: DetailFreshness
    current: DetailCurrentSection | None = Field(description="sections에 없으면 null.")
    forecasts: DetailForecastSections = Field(description="forecast_styles에 든 style만 채운다.")
    daily_summaries: DetailDailySection | None = Field(description="sections에 없으면 null.")
    alerts: DetailAlertSection | None = Field(
        default=None, description="sections에 alerts가 있을 때만.",
    )


class DetailBatchMissing(BaseModel):
    model_config = ConfigDict(extra="forbid")

    location_id: str
    feature_id: None = Field(
        default=None,
        description="언제나 null. Map 묶음 parser(MapWeatherBatchMissing) 호환용 자리다.",
    )


class DetailBatchData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[DetailBundle] = Field(description="요청 순서(중복 없음). 없는 id는 missing.")
    missing: list[DetailBatchMissing] = Field(description="활성 위치에 없는 id(요청 순서).")


class DetailMeta(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str
    generated_at: str
    duration_ms: int
    served_from: Literal["valkey", "database", "mixed"] = Field(
        description="응답 부분들의 출처 요약(위치 포함).",
    )
    valkey: Literal["ok", "not_configured", "unavailable"] = Field(
        description="이 요청에서 본 Valkey 상태.",
    )


class DetailBatchResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    data: DetailBatchData
    meta: DetailMeta


LocationIdItem = Annotated[str, Field(min_length=1, max_length=120, pattern=_LOCATION_ID_PATTERN)]


class DetailBatchRequest(BaseModel):
    """위치 최대 50곳의 상세 묶음. 시각은 timezone이 있어야 한다."""

    model_config = ConfigDict(extra="forbid")

    location_ids: list[LocationIdItem] = Field(min_length=1, max_length=MAX_BATCH)
    sections: list[Section] | None = Field(
        default=None, min_length=1,
        description="담을 부분. 없으면 current·forecasts·daily_summaries(alerts 제외).",
    )
    forecast_styles: list[ForecastStyle] | None = Field(
        default=None, min_length=1,
        description="담을 예보 style. 생략하면 네 가지 전부(빈 목록은 422).",
    )
    forecast_from: AwareDatetime | None = Field(
        default=None, description="예보 target_at 하한(지금보다 이르면 지금, 지금부터 15일 이내).",
    )
    forecast_to: AwareDatetime | None = Field(
        default=None, description="예보 target_at 상한(지금부터 15일 이내).",
    )
    daily_days: int = Field(
        default=DAILY_SUMMARY_DAYS, ge=1, le=DAILY_SUMMARY_DAYS,
        description="세 구간 요약 일수(오늘 포함 최근 N일).",
    )

    @model_validator(mode="after")
    def _valid(self) -> DetailBatchRequest:
        if len(set(self.location_ids)) != len(self.location_ids):
            raise ValueError("같은 location_id가 두 번 있다.")
        _check_window(self.forecast_from, self.forecast_to)
        return self


def _check_window(since: datetime | None, until: datetime | None) -> None:
    now = datetime.now(UTC)
    if since is not None and until is not None and since > until:
        raise ValueError("forecast_from은 forecast_to보다 늦을 수 없다.")
    if until is not None and until < now:
        raise ValueError("forecast_to가 이미 지났다 — 지난 예보는 주지 않는다.")
    if until is not None and until > now + MAX_FORECAST_HORIZON:
        raise ValueError("forecast_to는 지금부터 15일 이내여야 한다.")
    if since is not None and since > now + MAX_FORECAST_HORIZON:
        raise ValueError("forecast_from은 지금부터 15일 이내여야 한다.")


class DetailResolvePick(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: SectionStatus = Field(description=_STATUS_DOC)
    source: DetailSectionSource | None = Field(
        description="이 부분을 읽을 위치(가장 가까운 쓸 수 있는 곳).",
    )
    freshness: DetailFreshness | None


class DetailResolveForecastPicks(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ultra_short: DetailResolvePick
    short: DetailResolvePick
    mid: DetailResolvePick
    external: DetailResolvePick


class DetailResolveRequested(BaseModel):
    model_config = ConfigDict(extra="forbid")

    latitude: float
    longitude: float
    radius_m: float


class DetailResolveData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    requested: DetailResolveRequested
    anchor: DetailLocationOut = Field(
        description=(
            "공개 /resolve와 같은 기준: 반경 안 가장 가까운 측정소(없으면 가장 가까운 위치)."
        ),
    )
    sources: list[DetailSectionSource] = Field(
        description=(
            "공개 /resolve의 source_locations와 같은 원천 집합: anchor + 요청 좌표에서 "
            "max(5 km, anchor 거리 + 5 km) 안의 측정소가 아닌 위치(거리·id 순)."
        ),
    )
    location_freshness: DetailFreshness
    current: DetailResolvePick = Field(
        description="관측이 있는 가장 가까운 위치(가까운 10곳). 측정소 값은 sources에도 있다.",
    )
    forecasts: DetailResolveForecastPicks
    daily_summaries: DetailResolvePick
    source_location_ids: list[str] = Field(
        description=(
            "sources(anchor 먼저)와 부분별 위치를 순서 보존 dedupe한 목록. "
            "POST /locations/batch에 그대로 넣고 provider별로 합친다."
        ),
    )


class DetailResolveResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    data: DetailResolveData
    meta: DetailMeta


class ResolvePoint(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    lat: float = Field(strict=True, ge=33, le=43)
    lon: float = Field(strict=True, ge=124, le=132)


class ResolveBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    coordinates: list[ResolvePoint] = Field(min_length=1, max_length=MAX_BATCH)
    radius_m: float = Field(default=DEFAULT_RADIUS_M, strict=True, gt=0, le=MAX_RADIUS_M)


class ResolveBatchData(BaseModel):
    items: list[DetailResolveData | None] = Field(
        description="요청 순서. 반경 내 위치가 없으면 null.",
    )


class ResolveBatchResponse(BaseModel):
    data: ResolveBatchData
    meta: DetailMeta


class WeatherMarker(WeatherFeatureFields):
    location_id: str
    name: str
    coord: DetailCoordinate
    observations: list[DetailObservation]
    delay: DetailDelay = Field(description=_DELAY_DOC)


class MarkerData(BaseModel):
    items: list[WeatherMarker]
    truncated: bool
    freshness: DetailFreshness
    current_freshness: DetailFreshness | None


class MarkerResponse(BaseModel):
    data: MarkerData
    meta: DetailMeta


class DetailDatasetStatus(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset: str
    loaded: bool
    lagging: bool = Field(description="writer 지연이 상한을 넘어 API가 DB에서 읽는다.")
    freshness: DetailFreshness | None


class DetailStatusData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    valkey: Literal["ok", "not_configured", "unavailable"]
    datasets: list[DetailDatasetStatus]


class DetailStatusResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    data: DetailStatusData
    meta: DetailMeta


_PROBLEM_RESPONSES: dict[int | str, dict[str, Any]] = {
    503: {
        "model": Problem,
        "description": (
            "code=DETAIL_UNAVAILABLE: 위치를 Valkey·DB 어느 쪽에서도 읽지 못했다. "
            "Retry-After 뒤 다시."
        ),
    },
}


# -- 공통 ------------------------------------------------------------------------


@dataclass
class _Dataset:
    """한 요청에서 데이터셋 하나의 출처 판정과 값."""

    dataset: DetailDataset
    served_from: ServedFrom | None = None
    meta: GenerationMeta | None = None
    status: Literal["ok", "not_loaded", "unavailable"] = "not_loaded"
    values: dict[str, Any] = field(default_factory=dict)
    #: Valkey 세대의 위치별 원천 시각. 없는 위치는 모름이다.
    sources: dict[str, list[LocationSource]] = field(default_factory=dict)
    read_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    #: DB 경로 일별 요약의 사전 계산 checkpoint 시각(신선도 기준).
    source_at: datetime | None = None
    backup: tuple[GenerationMeta, dict[str, Any]] | None = None


class _Broken:
    """저장 값이 모델과 맞지 않는다 — ``unavailable``(없음과 구분)."""


_BROKEN: Final = _Broken()
_MODELS: Final[dict[str, type[BaseModel]]] = {
    DATASET_LOCATIONS.name: DetailLocation,
    DATASET_CURRENT.name: DetailCurrent,
    DATASET_DAILY.name: DetailDailySummary,
    **{d.name: DetailForecast for d in DATASET_FORECASTS.values()},
}


def _parse(dataset: DetailDataset, raw: bytes | None) -> Any:
    if raw is None:
        return None
    try:
        return _MODELS[dataset.name].model_validate_json(raw)
    except ValidationError:
        logger.warning("weather_detail_value_invalid dataset=%s", dataset.name)
        return _BROKEN


def _lagging(dataset: DetailDataset, meta: GenerationMeta, now: datetime) -> bool:
    return now - meta.checked_at > dataset.max_lag


def _db_source_at(entry: _Dataset, value: Any) -> datetime | None:
    """DB 경로 값의 원천 시각 — 이 위치 값의 가장 늦은 known_at(일별 요약은 checkpoint)."""
    if isinstance(value, DetailCurrent) and value.observations:
        return max(o.known_at for o in value.observations)
    if isinstance(value, DetailForecast) and value.groups:
        return max(g.known_at for g in value.groups)
    if isinstance(value, DetailDailySummary):
        return entry.source_at
    return None


def _freshness(entry: _Dataset, now: datetime, value: Any = None) -> DetailFreshness | None:
    """부분 신선도. DB 경로에서 원천 시각을 알 수 없으면(값 없음) None — stale을 꾸미지 않는다."""
    dataset = entry.dataset
    max_age = int(dataset.max_age.total_seconds())
    if entry.served_from == "valkey" and entry.meta is not None:
        meta = entry.meta
        reference = meta.source_collected_at or meta.checked_at
        age = max(0, int((now - reference).total_seconds()))
        if meta.max_age_seconds is not None and meta.source_collected_at is not None:
            max_age = meta.max_age_seconds
        return DetailFreshness(
            dataset=dataset.name, served_from="valkey", generation=meta.generation,
            source_collected_at=meta.source_collected_at if dataset.reports_source_status else None,
            source_status=meta.source_status if dataset.reports_source_status else None,
            loaded_at=meta.loaded_at, checked_at=meta.checked_at,
            writer_lag_seconds=max(0, int((now - meta.checked_at).total_seconds())),
            age_seconds=age, max_age_seconds=max_age, stale=age > max_age, item_count=meta.count,
        )
    if dataset is DATASET_LOCATIONS:
        # 위치 목록은 원천 수집 시각이 없는 catalog다(Valkey 쪽도 source_status null).
        return DetailFreshness(
            dataset=dataset.name, served_from="database", generation=None,
            source_collected_at=None, source_status=None, loaded_at=entry.read_at,
            checked_at=None, writer_lag_seconds=None, age_seconds=0, max_age_seconds=max_age,
            stale=False, item_count=None,
        )
    source = _db_source_at(entry, value)
    if source is None:
        return None
    age = max(0, int((now - source).total_seconds()))
    return DetailFreshness(
        dataset=dataset.name, served_from="database", generation=None,
        source_collected_at=source, source_status=None, loaded_at=entry.read_at,
        checked_at=None, writer_lag_seconds=None, age_seconds=age, max_age_seconds=max_age,
        stale=age > max_age, item_count=None,
    )


def _delay(
    entry: _Dataset, location_id: str, providers: Iterable[str], now: datetime,
) -> DetailDelay:
    """값을 낸 원천마다 이 위치의 시각으로 판단한다. 시각이 없는 원천은 모름이다."""
    # DB 경로의 값은 Valkey 세대와 다른 회차일 수 있어 그 시각을 붙이지 않는다.
    known = entry.sources.get(location_id, []) if entry.served_from == "valkey" else []
    sources: list[DetailSourceDelay] = []
    for provider in sorted(set(providers)):
        matched = [source for source in known if source.provider == provider]
        sources.extend(DetailSourceDelay(
            provider=provider, dataset_key=source.dataset_key, collected_at=source.collected_at,
            data_revision_at=source.revised_at,
            max_age_seconds=int(source.max_age.total_seconds()),
            status="delayed" if source.delayed(now) else "ok",
        ) for source in matched)
        if not matched:
            sources.append(DetailSourceDelay(
                provider=provider, dataset_key=None, collected_at=None, data_revision_at=None,
                max_age_seconds=None, status="unknown",
            ))
    statuses = {source.status for source in sources}
    status: DelayStatus = (
        "delayed" if "delayed" in statuses else "ok" if statuses == {"ok"} else "unknown"
    )
    return DetailDelay(status=status, sources=sources)


@dataclass
class _Plan:
    """요청 하나의 데이터셋 판정. Valkey 단계 → (필요하면) DB 단계."""

    entries: dict[str, _Dataset]
    valkey: Literal["ok", "not_configured", "unavailable"]

    def need_db(self) -> list[_Dataset]:
        return [e for e in self.entries.values() if e.served_from is None]

    def served(self) -> Literal["valkey", "database", "mixed"]:
        kinds = {e.served_from for e in self.entries.values() if e.served_from is not None}
        if kinds == {"valkey"}:
            return "valkey"
        if kinds == {"database"} or not kinds:
            return "database"
        return "mixed"


def _store(request: Request) -> DetailStateStore | None:
    return getattr(request.app.state, "detail_store", None)


def _valkey_phase(
    store: DetailStateStore | None, datasets: Sequence[DetailDataset], ids: Sequence[str],
) -> _Plan:
    """Valkey에서 읽고 데이터셋마다 Valkey를 쓸지 판정한다(DB는 건드리지 않는다)."""
    now = datetime.now(UTC)
    entries = {d.name: _Dataset(d) for d in datasets}
    if store is None:
        return _Plan(entries, "not_configured")
    try:
        reads = store.read_many([(d.name, list(ids)) for d in datasets])
    except DetailStoreError as exc:
        logger.warning("weather_detail_valkey_unavailable reason=%s", exc.failure_kind)
        return _Plan(entries, "unavailable")
    for dataset, read in zip(datasets, reads, strict=True):
        entry = entries[dataset.name]
        if read.status != "ok" or read.meta is None:
            continue
        values = {
            location_id: parsed
            for location_id, raw in zip(ids, read.values, strict=True)
            if (parsed := _parse(dataset, raw)) is not None
        }
        entry.sources = {
            location_id: sources
            for location_id, raw in zip(ids, read.sources, strict=True)
            if (sources := load_location_sources(raw)) is not None
        }
        if _lagging(dataset, read.meta, now):
            entry.backup = (read.meta, values)
            continue
        entry.served_from, entry.meta = "valkey", read.meta
        entry.status, entry.values = "ok", values
    return _Plan(entries, "ok")


def _use_backup(entry: _Dataset) -> None:
    if entry.backup is not None:
        entry.meta, entry.values = entry.backup
        entry.served_from, entry.status = "valkey", "ok"
    else:
        entry.status = "unavailable"


def _db_phase(
    repository: Any, plan: _Plan, ids: Sequence[str], *, timeout: float,
    since: datetime, days: int, enabled: Sequence[str],
) -> None:
    """Valkey로 못 채운 데이터셋을 DB에서 읽는다. 실패는 그 데이터셋만 막는다."""
    from kortravelweather.read_scope import shared_read

    pending = plan.need_db()
    if not pending or not ids:
        for entry in pending:
            entry.served_from, entry.status = "database", "ok"
        return
    now = datetime.now(UTC)
    # 예보 네 style은 DB 한 번(forecast_many)으로 읽는다. 그 읽기가 실패하면 네 style 모두 실패다.
    forecasts: dict[ForecastStyle, dict[str, DetailForecast]] | None = None
    forecast_failed = False
    with public_read_deadline(timeout), shared_read(repository.engine):
        for entry in pending:
            if entry.dataset.style is not None and forecast_failed:
                _use_backup(entry)
                continue
            try:
                if entry.dataset is DATASET_LOCATIONS:
                    values: dict[str, Any] = dict(fallback_locations(repository, ids))
                elif entry.dataset is DATASET_CURRENT:
                    values = dict(fallback_current(repository, ids, enabled=enabled))
                elif entry.dataset is DATASET_DAILY:
                    values = dict(fallback_daily(repository, ids, days=days, now=now))
                    entry.source_at = daily_progress_at(repository)
                else:
                    if forecasts is None:
                        forecasts = fallback_forecasts(
                            repository, ids, since=since, enabled=enabled,
                        )
                    assert entry.dataset.style is not None
                    values = dict(forecasts.get(entry.dataset.style, {}))
            except (SQLAlchemyError, PublicReadTimeout) as exc:
                logger.warning("weather_detail_db_unavailable dataset=%s reason=%s",
                               entry.dataset.name, type(exc).__name__)
                forecast_failed = forecast_failed or entry.dataset.style is not None
                _use_backup(entry)
                continue
            entry.served_from, entry.status, entry.values = "database", "ok", values
            entry.read_at = datetime.now(UTC)


def _etag(data: dict[str, Any]) -> str:
    """시간이 지나며만 바뀌는 필드를 뺀 본문의 약한 ETag.

    나이(``age_seconds``·``writer_lag_seconds``)와 DB 경로의 읽은 시각(``loaded_at``)은 값이 같아도
    요청마다 다르다. ``stale``·세대·값·``checked_at``이 바뀌면 ETag도 바뀐다.
    """

    def strip(value: Any) -> Any:
        if isinstance(value, dict):
            database = value.get("served_from") == "database"
            return {k: strip(v) for k, v in value.items()
                    if k not in {"age_seconds", "writer_lag_seconds", "evaluated_at"}
                    and not (database and k == "loaded_at")}
        if isinstance(value, list):
            return [strip(v) for v in value]
        return value

    body = json.dumps(strip(data), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return 'W/"' + hashlib.sha256(body.encode()).hexdigest()[:32] + '"'


def _render(
    model: type[BaseModel], data: BaseModel, plan: _Plan, *, request_id_value: str,
    started: float, accept_encoding: str, if_none_match: str | None,
) -> Response:
    data_json = json.loads(data.model_dump_json())
    etag = _etag(data_json)
    headers = {
        "etag": etag,
        "cache-control": "private, no-cache",
        "vary": "Accept-Encoding",
        "x-weather-detail-source": plan.served(),
        "x-weather-detail-valkey": plan.valkey,
    }
    if if_none_match is not None and etag in {tag.strip() for tag in if_none_match.split(",")}:
        return Response(status_code=304, headers=headers)
    meta = DetailMeta(
        request_id=request_id_value, generated_at=kst_now().isoformat(),
        duration_ms=max(0, int((perf_counter() - started) * 1000)),
        served_from=plan.served(), valkey=plan.valkey,
    )
    payload = model.model_validate({"data": data, "meta": meta}).model_dump_json().encode()
    if len(payload) >= 1024 and accepts_gzip(accept_encoding):
        payload = gzip.compress(payload, compresslevel=4, mtime=0)
        headers["content-encoding"] = "gzip"
    return Response(payload, media_type="application/json", headers=headers)


def _unavailable(request: Request) -> Response:
    body = Problem(
        title="상세 날씨 일시 불가", status=503,
        detail="위치를 Valkey·DB 어느 쪽에서도 읽지 못했습니다. 잠시 후 다시 요청하세요.",
        code="DETAIL_UNAVAILABLE", request_id=request_id(request),
    )
    return Response(
        body.model_dump_json().encode(), status_code=503, media_type="application/problem+json",
        headers={"retry-after": "5", "cache-control": "no-store"},
    )


async def _run[Result](request: Request, work: Callable[[], Result], *, db: bool = False) -> Result:
    limiter = (
        request.app.state.service_weather_db_limiter if db
        else request.app.state.service_weather_limiter
    )
    queued = monotonic()

    def started() -> Result:
        record_queue_wait(monotonic() - queued)
        return work()

    return await to_thread.run_sync(started, limiter=limiter)


# -- 묶음 ------------------------------------------------------------------------


def _section_source(location_id: str, status: str) -> DetailSectionSource | None:
    return DetailSectionSource(location_id=location_id, distance_m=None) if status == "ok" else None


def _section_status(entry: _Dataset, value: Any, usable: Any) -> SectionStatus:
    if entry.status == "not_loaded":
        return "not_loaded"
    if entry.status != "ok" or isinstance(value, _Broken):
        return "unavailable"
    return "ok" if usable else "no_data"


def _bundle(
    location: DetailLocation, plan: _Plan, *, sections: set[Section], styles: set[ForecastStyle],
    since: datetime, until: datetime | None, days: int, now: datetime,
    alerts: dict[str, DetailAlertSection] | None,
) -> DetailBundle:
    location_id = location.location_id
    current = None
    if "current" in sections:
        entry = plan.entries[DATASET_CURRENT.name]
        value = entry.values.get(location_id)
        observations = list(value.observations) if isinstance(value, DetailCurrent) else []
        status = _section_status(entry, value, observations)
        current = DetailCurrentSection(
            status=status, source=_section_source(location_id, status),
            freshness=_freshness(entry, now, value) if entry.served_from else None,
            observations=observations,
            delay=_delay(entry, location_id, (o.provider for o in observations), now),
        )
    forecast_sections: dict[str, DetailForecastSection] = {}
    if "forecasts" in sections:
        for style in FORECAST_STYLES:
            if style not in styles:
                continue
            entry = plan.entries[DATASET_FORECASTS[style].name]
            value = entry.values.get(location_id)
            groups = (
                future_groups(value.groups, since, until=until)
                if isinstance(value, DetailForecast) else []
            )
            status = _section_status(entry, value, groups)
            forecast_sections[style] = DetailForecastSection(
                status=status, source=_section_source(location_id, status),
                freshness=_freshness(entry, now, value) if entry.served_from else None,
                groups=groups,
                delay=_delay(entry, location_id, (g.provider for g in groups), now),
            )
    daily = None
    if "daily_summaries" in sections:
        entry = plan.entries[DATASET_DAILY.name]
        value = entry.values.get(location_id)
        slots = (
            usable_daily_slots(value.slots, now, days=days)
            if isinstance(value, DetailDailySummary) else []
        )
        status = _section_status(entry, value, slots)
        daily = DetailDailySection(
            status=status, source=_section_source(location_id, status),
            freshness=_freshness(entry, now, value) if entry.served_from else None,
            slots=slots,
            # 가장 최근 날의 요약을 만든 원천만 본다. 지난날의 원천이 지금 늦었는지는 상관없다.
            delay=_delay(entry, location_id, (
                provider for slot in slots if slot.date == slots[-1].date
                for provider in slot.source_providers
            ), now),
        )
    location_freshness = _freshness(plan.entries[DATASET_LOCATIONS.name], now)
    assert location_freshness is not None
    return DetailBundle(
        location=DetailLocationOut(**location.model_dump()),
        location_freshness=location_freshness,
        current=current,
        forecasts=DetailForecastSections(**forecast_sections),
        daily_summaries=daily,
        alerts=None if alerts is None else alerts.get(location_id),
    )


def _alerts(
    repository: Any, ids: Sequence[str], *, timeout: float,
    include_partial: bool = False,
) -> dict[str, DetailAlertSection]:
    """요청 위치의 지금 유효한 특보(``/markers``·``/resolve``와 같은 투영). 캐시하지 않는다."""
    from kortravelweather.read_scope import shared_read

    try:
        with public_read_deadline(timeout), shared_read(repository.engine):
            locations = {
                row.location_id: row
                for row in repository.get_locations_by_ids(list(ids), enabled_only=True)
            }
            areas = _area_alerts(
                repository, list(locations), include_partial, limit=ALERT_ROWS_PER_LOCATION,
            )
            if areas is not None:
                return {
                    key: DetailAlertSection(
                        status="ok", alert_scope_unverified=projection.unverified,
                        alert_context=projection.public_context,
                        items=[WeatherValueOut(**item) for item in projection.items],
                    )
                    for key, projection in areas.items()
                }
            rows = repository.alert_values_many(
                list(locations), limit_per_location=ALERT_ROWS_PER_LOCATION,
                locations=locations,
            ) if locations else {}
    except (SQLAlchemyError, PublicReadTimeout) as exc:
        logger.warning("weather_detail_alerts_unavailable reason=%s", type(exc).__name__)
        return {
            location_id: DetailAlertSection(
                status="unavailable", alert_scope_unverified=True, items=[],
            )
            for location_id in ids
        }
    out: dict[str, DetailAlertSection] = {}
    for location_id, location in locations.items():
        values = rows.get(location_id, [])
        _, _, active = _split_weather_values(values, location)
        out[location_id] = DetailAlertSection(
            status="ok", alert_scope_unverified=_unverified_alert_scope(values, location),
            items=[value_out(row) for row in active],
        )
    return out


@router.post(
    "/locations/batch",
    response_model=DetailBatchResponse,
    summary="weather 위치 최대 50곳의 상세 묶음(관측·예보·세 구간 요약·선택적 특보)",
    responses=_PROBLEM_RESPONSES,
)
async def detail_batch(
    request: Request, body: DetailBatchRequest, include_partial: bool = False,
) -> Response:
    started = perf_counter()
    settings = request.app.state.settings
    repository = request.app.state.repository
    sections = set(body.sections or _DEFAULT_SECTIONS)
    styles = set(body.forecast_styles or FORECAST_STYLES)
    now = datetime.now(UTC)
    since = max(now, body.forecast_from) if body.forecast_from is not None else now
    datasets: list[DetailDataset] = [DATASET_LOCATIONS]
    if "current" in sections:
        datasets.append(DATASET_CURRENT)
    if "forecasts" in sections:
        datasets.extend(DATASET_FORECASTS[s] for s in FORECAST_STYLES if s in styles)
    if "daily_summaries" in sections:
        datasets.append(DATASET_DAILY)
    ids = list(body.location_ids)
    store = _store(request)
    plan = await _run(request, lambda: _valkey_phase(store, datasets, ids))
    if plan.need_db():
        await _run(request, lambda: _db_phase(
            repository, plan, ids, timeout=settings.public_read_timeout_seconds,
            since=since, days=body.daily_days, enabled=settings.enabled_providers,
        ), db=True)
    locations_entry = plan.entries[DATASET_LOCATIONS.name]
    if locations_entry.status != "ok":
        return _unavailable(request)
    alerts = None
    if "alerts" in sections:
        found = [i for i in ids if isinstance(locations_entry.values.get(i), DetailLocation)]
        alerts = await _run(request, lambda: _alerts(
            repository, found, timeout=settings.public_read_timeout_seconds,
            include_partial=include_partial,
        ), db=True)

    def build() -> Response:
        rendered_now = datetime.now(UTC)
        items, missing = [], []
        for location_id in ids:
            location = locations_entry.values.get(location_id)
            if not isinstance(location, DetailLocation):
                missing.append(DetailBatchMissing(location_id=location_id))
                continue
            items.append(_bundle(
                location, plan, sections=sections, styles=styles, since=since,
                until=body.forecast_to, days=body.daily_days, now=rendered_now, alerts=alerts,
            ))
        return _render(
            DetailBatchResponse, DetailBatchData(items=items, missing=missing), plan,
            request_id_value=request_id(request), started=started,
            accept_encoding=request.headers.get("accept-encoding", ""), if_none_match=None,
        )

    return await _run(request, build)


# -- 좌표 해석 --------------------------------------------------------------------
#
# 공개 ``/v1/weather/resolve``와 같은 **원천 집합**을 먼저 만든다: 반경 안 가장 가까운 측정소(없으면
# 가장 가까운 위치)가 기준(anchor)이고, 요청 좌표에서 ``max(5 km, 기준 거리 + 5 km)`` 안의 측정소가
# 아닌 위치가 함께 온다(``repository.resolve_locations``). 그래서 KMA 격자가 측정소보다 가까워도
# 측정소(AirKorea PM10·PM2.5)가 빠지지 않는다. 그 위에 부분(관측·예보 style·세 구간 요약)마다 값이
# 실제로 있는 가장 가까운 위치를 더 고른다(Map ``/nearest``와 같은 규칙).

#: 공개 /resolve의 원천 반경 규칙(km).
SOURCE_RADIUS_FLOOR_M: Final = 5_000.0
SOURCE_RADIUS_EXTRA_M: Final = 5_000.0
#: 원천 집합 GEO 검색 상한(측정소가 아닌 위치). 공개 경로는 상한이 없지만 5~수십 km 안이라 넉넉하다.
SOURCE_SET_CAP: Final = 200
#: Valkey 단계 전체 시간 상한(초). 넘으면 Valkey 결과를 버리고 DB 경로로 간다.
RESOLVE_VALKEY_BUDGET_SECONDS: Final = 1.0


@dataclass(frozen=True)
class _Candidate:
    location: DetailLocation
    distance_m: float


def _usable(dataset: DetailDataset, value: Any, now: datetime) -> bool:
    if isinstance(value, DetailCurrent):
        return bool(value.observations)
    if isinstance(value, DetailForecast):
        return bool(future_groups(value.groups, now))
    if isinstance(value, DetailDailySummary):
        return bool(usable_daily_slots(value.slots, now))
    return False


def _section_datasets() -> list[DetailDataset]:
    return [DATASET_CURRENT, *DATASET_FORECASTS.values(), DATASET_DAILY]


def _candidates_for(dataset: DetailDataset, candidates: Sequence[_Candidate]) -> list[_Candidate]:
    return list(candidates if dataset.style is not None else candidates[:NEAREST_CANDIDATES])


Pick = tuple[SectionStatus, _Candidate | None, Any]


@dataclass
class _Resolution:
    plan: _Plan
    candidates: list[_Candidate]
    sources: list[_Candidate] = field(default_factory=list)
    picks: dict[str, Pick] = field(default_factory=dict)


class _ResolveBudgetExceeded(RuntimeError):
    pass


def _source_set(
    anchor: _Candidate, around: Sequence[_Candidate], *, source_radius_m: float,
) -> list[_Candidate]:
    """기준 + 원천 반경 안의 측정소가 아닌 다른 위치(거리·id 순) — 공개 /resolve와 같은 규칙."""
    others = sorted(
        (c for c in around
         if c.location.location_id != anchor.location.location_id
         and not c.location.station and c.distance_m <= source_radius_m),
        key=lambda c: (c.distance_m, c.location.location_id),
    )
    return [anchor, *others]


def _resolve_valkey(
    store: DetailStateStore | None, coordinates: Sequence[GeoPoint], *,
    radius_m: float, budget: float | None = None,
) -> list[_Resolution]:
    """Valkey 단계. 시간 상한을 넘거나 Valkey가 실패하면 모두 DB 경로로 넘긴다."""
    limit = RESOLVE_VALKEY_BUDGET_SECONDS if budget is None else budget
    datasets = [DATASET_LOCATIONS, *_section_datasets()]

    def everything_to_db(
        valkey: Literal["ok", "not_configured", "unavailable"],
    ) -> list[_Resolution]:
        plan = _Plan({d.name: _Dataset(d) for d in datasets}, valkey)
        return [_Resolution(plan, []) for _ in coordinates]

    if store is None:
        return everything_to_db("not_configured")
    started = perf_counter()

    def check() -> None:
        if perf_counter() - started > limit:
            raise _ResolveBudgetExceeded

    now = datetime.now(UTC)
    try:
        metas = store.current_meta([d.name for d in datasets])
        plan = _Plan({d.name: _Dataset(d) for d in datasets}, "ok")
        for dataset in datasets:
            meta = metas.get(dataset.name)
            if meta is not None and not _lagging(dataset, meta, now):
                entry = plan.entries[dataset.name]
                entry.served_from, entry.meta, entry.status = "valkey", meta, "ok"
        location_meta = plan.entries[DATASET_LOCATIONS.name].meta
        if location_meta is None:
            # 위치를 DB에서 찾으면 부분 판정도 그 후보로 DB에서 한다(Valkey 후보와 섞지 않는다).
            return everything_to_db("ok")
        generation = location_meta.generation
        check()
        hits = store.nearby_many(DATASET_LOCATIONS.name, generation, [
            (point.lat, point.lon, radius_m, count, part) for point in coordinates
            for count, part in ((1, "geo_station"), (FORECAST_CANDIDATES, "geo"))
        ], require_geo=location_meta.has_geo)
        check()
        searches = []
        for point, stations, nearest in zip(coordinates, hits[::2], hits[1::2], strict=True):
            if stations or nearest:
                distance = (stations or nearest)[0][1]
                radius = min(radius_m, max(SOURCE_RADIUS_FLOOR_M, distance + SOURCE_RADIUS_EXTRA_M))
                searches.append((point.lat, point.lon, radius, SOURCE_SET_CAP, "geo"))
        around = store.nearby_many(
            DATASET_LOCATIONS.name, generation, searches, require_geo=location_meta.has_geo,
        )
        check()
        ids = list(dict.fromkeys(key for group in (*hits, *around) for key, _ in group))
        raws = store.get_values(DATASET_LOCATIONS.name, generation, ids)
        states = {
            location_id: value
            for location_id, raw in zip(ids, raws, strict=True)
            if isinstance(value := _parse(DATASET_LOCATIONS, raw), DetailLocation)
        }

        if len(states) != len(ids):
            raise DetailStoreError("위치 세대 값이 없습니다.")
        results = []
        sources = iter(zip(searches, around, strict=True))
        for stations, nearest in zip(hits[::2], hits[1::2], strict=True):
            resolution = _Resolution(plan, [
                _Candidate(states[key], round(distance, 1)) for key, distance in nearest
            ])
            results.append(resolution)
            if stations or nearest:
                key, distance = (stations or nearest)[0]
                search, group = next(sources)
                resolution.sources = _source_set(
                    _Candidate(states[key], round(distance, 1)),
                    [_Candidate(states[k], round(d, 1)) for k, d in group],
                    source_radius_m=search[2],
                )
        _pick_valkey(store, results, now, check)
        check()
    except _ResolveBudgetExceeded:
        logger.warning("weather_detail_valkey_unavailable reason=resolve_budget")
        return everything_to_db("unavailable")
    except DetailStoreError as exc:
        logger.warning("weather_detail_valkey_unavailable reason=%s", exc.failure_kind)
        return everything_to_db("unavailable")
    return results


def _pick_valkey(
    store: DetailStateStore, results: Sequence[_Resolution], now: datetime,
    check: Callable[[], None],
) -> None:
    """세대별로 중복 id를 한 번만 읽고 각 좌표의 거리 순서는 따로 유지한다."""
    entries = results[0].plan.entries
    sections = [d for d in _section_datasets() if entries[d.name].served_from == "valkey"]
    if not sections or not any(r.candidates for r in results):
        return
    ids = {
        d.name: list(dict.fromkeys(c.location.location_id for r in results
                                  for c in _candidates_for(d, r.candidates)))
        for d in sections
    }

    def requests(keys: dict[str, list[str]]) -> list[tuple[str, str, list[str]]]:
        out = []
        for name, keys_for_dataset in keys.items():
            meta = entries[name].meta
            assert meta is not None
            out.append((name, meta.generation, keys_for_dataset))
        return out

    present = store.exists_many(requests(ids))
    queues = []
    for dataset, flags in zip(sections, present, strict=True):
        available = {k for k, flag in zip(ids[dataset.name], flags, strict=True) if flag}
        for result in results:
            candidates = [c for c in _candidates_for(dataset, result.candidates)
                          if c.location.location_id in available]
            queues.append((dataset, result, candidates, False))
    while queues:
        check()
        wanted: dict[str, list[str]] = {}
        for dataset, _, candidates, _ in queues:
            cache = entries[dataset.name].values
            wanted.setdefault(dataset.name, []).extend(
                c.location.location_id for c in candidates[:_PICK_CHUNK]
                if c.location.location_id not in cache
            )
        keys = {name: list(dict.fromkeys(group)) for name, group in wanted.items()}
        for name, raws in zip(keys, store.get_values_many(requests(keys)), strict=True):
            entry = entries[name]
            for key, raw in zip(keys[name], raws, strict=True):
                entry.values[key] = _parse(entry.dataset, raw)
        remaining = []
        for dataset, result, candidates, broken in queues:
            for candidate in candidates[:_PICK_CHUNK]:
                value = entries[dataset.name].values[candidate.location.location_id]
                broken = broken or isinstance(value, _Broken)
                if _usable(dataset, value, now):
                    result.picks[dataset.name] = ("ok", candidate, value)
                    break
            else:
                if len(candidates) > _PICK_CHUNK:
                    remaining.append((dataset, result, candidates[_PICK_CHUNK:], broken))
                else:
                    status: SectionStatus = "unavailable" if broken else "no_data"
                    result.picks[dataset.name] = (status, None, None)
        queues = remaining


def _resolve_db(
    repository: Any, resolution: _Resolution, *, lat: float, lon: float, radius_m: float,
    timeout: float, enabled: Sequence[str],
) -> None:
    """DB 단계: Valkey로 못 한 원천 집합·후보·부분 선택. 원천 집합은 공개 /resolve 함수 그대로다."""
    from kortravelweather.detail_fallback import location_states
    from kortravelweather.read_scope import shared_read

    from .weather import _resolve_anchor

    plan = resolution.plan
    now = datetime.now(UTC)
    with public_read_deadline(timeout), shared_read(repository.engine):
        locations = plan.entries[DATASET_LOCATIONS.name]
        if locations.served_from is None:
            try:
                resolved = _resolve_anchor(repository, lat, lon, radius_km=radius_m / 1000.0)
                rows = fallback_nearest(repository, lat=lat, lon=lon, radius_m=radius_m,
                                        count=FORECAST_CANDIDATES)
                source_states = location_states(repository, (
                    [] if resolved is None else [resolved[0][0], *(r for r, _ in resolved[1])]
                ))
            except (SQLAlchemyError, PublicReadTimeout) as exc:
                logger.warning("weather_detail_db_unavailable dataset=locations reason=%s",
                               type(exc).__name__)
                locations.status = "unavailable"
                return
            locations.served_from, locations.status = "database", "ok"
            locations.read_at = datetime.now(UTC)
            resolution.candidates = [_Candidate(state, distance) for state, distance in rows]
            if resolved is not None:
                (anchor, anchor_km), others = resolved
                resolution.sources = [
                    _Candidate(source_states[row.location_id], round(km * 1000.0, 1))
                    for row, km in [(anchor, anchor_km), *others]
                ]
        _pick_db(repository, [resolution], now, enabled)


def _pick_db(
    repository: Any, results: Sequence[_Resolution], now: datetime, enabled: Sequence[str],
) -> None:
    """같은 위치 값은 묶음 전체에서 한 번만 읽는다. 큰 예보 원문은 50곳씩 처리한다."""
    plan = results[0].plan
    pending = [d for d in _section_datasets() if plan.entries[d.name].served_from is None]
    for dataset in pending:
        entry = plan.entries[dataset.name]
        entry.read_at = now
        entry.served_from, entry.status = "database", "ok"
    forecasts = [d for d in pending if d.style is not None]
    groups = [[d] for d in pending if d.style is None]
    if forecasts:
        groups.append(forecasts)
    for group in groups:
        first = group[0]
        candidates = [_candidates_for(first, r.candidates) for r in results]
        ids = list(dict.fromkeys(c.location.location_id for row in candidates for c in row))
        if not ids:
            continue
        try:
            if first is DATASET_DAILY:
                plan.entries[first.name].source_at = daily_progress_at(repository)
            for offset in range(0, len(ids), MAX_BATCH):
                chunk = ids[offset:offset + MAX_BATCH]
                by_name: dict[str, dict[str, Any]]
                if first is DATASET_CURRENT:
                    by_name = {first.name: fallback_current(repository, chunk, enabled=enabled)}
                elif first is DATASET_DAILY:
                    by_name = {first.name: fallback_daily(
                        repository, chunk, days=DAILY_SUMMARY_DAYS, now=now,
                    )}
                else:
                    forecasts_by_style = fallback_forecasts(
                        repository, chunk, since=now, rows_per_location=200, enabled=enabled,
                    )
                    by_name = {d.name: forecasts_by_style.get(d.style, {}) for d in group
                               if d.style is not None}
                for dataset in group:
                    values = by_name[dataset.name]
                    for result, row in zip(results, candidates, strict=True):
                        previous = result.picks.get(dataset.name)
                        for candidate in row:
                            if previous and previous[1] is candidate:
                                break
                            value = values.get(candidate.location.location_id)
                            if _usable(dataset, value, now):
                                result.picks[dataset.name] = ("ok", candidate, value)
                                break
        except (SQLAlchemyError, PublicReadTimeout) as exc:
            logger.warning("weather_detail_db_unavailable dataset=%s reason=%s",
                           first.name, type(exc).__name__)
            for dataset in group:
                entry = plan.entries[dataset.name]
                entry.served_from, entry.status = None, "unavailable"


def _resolve_batch_db(
    repository: Any, results: Sequence[_Resolution], coordinates: Sequence[GeoPoint],
    radius_m: float, timeout: float, enabled: Sequence[str],
) -> None:
    from kortravelweather.read_scope import shared_read

    locations = results[0].plan.entries[DATASET_LOCATIONS.name]
    with public_read_deadline(timeout), shared_read(repository.engine):
        if locations.served_from is None:
            rows = repository.resolve_candidates_many(
                [(point.lat, point.lon) for point in coordinates],
                radius_km=radius_m / 1000, count=FORECAST_CANDIDATES,
            )
            ids = list(dict.fromkeys(key for group in rows for key, *_ in group))
            states = fallback_locations(repository, ids) if ids else {}
            if len(states) != len(ids):
                locations.status = "unavailable"
                return
            for result, group in zip(results, rows, strict=True):
                for key, km, anchor, included in group:
                    candidate = _Candidate(states[key], round(km * 1000, 1))
                    if len(result.candidates) < FORECAST_CANDIDATES:
                        result.candidates.append(candidate)
                    if anchor:
                        result.sources.insert(0, candidate)
                    elif included:
                        result.sources.append(candidate)
            locations.served_from, locations.status = "database", "ok"
            locations.read_at = datetime.now(UTC)
        _pick_db(repository, results, datetime.now(UTC), enabled)


@router.get(
    "/resolve",
    response_model=DetailResolveResponse,
    summary="좌표 → 공개 /resolve와 같은 원천 위치 집합과 부분별 위치 id",
    responses={
        **_PROBLEM_RESPONSES,
        304: {"description": "If-None-Match가 지금 ETag와 같음(본문 없음)."},
        404: {"model": Problem, "description": "반경 안에 활성 위치가 없다."},
    },
)
async def resolve(
    request: Request,
    lat: Annotated[float, Query(ge=33, le=43, description="위도.")],
    lon: Annotated[float, Query(ge=124, le=132, description="경도.")],
    radius_m: Annotated[
        float, Query(gt=0, le=MAX_RADIUS_M, description="찾는 반경(m, 기본 20 km, 최대 100 km)."),
    ] = DEFAULT_RADIUS_M,
) -> Response:
    started = perf_counter()
    settings = request.app.state.settings
    repository = request.app.state.repository
    store = _store(request)
    (resolution,) = await _run(
        request, lambda: _resolve_valkey(store, [GeoPoint(lat=lat, lon=lon)], radius_m=radius_m),
    )
    if resolution.plan.need_db():
        await _run(request, lambda: _resolve_db(
            repository, resolution, lat=lat, lon=lon, radius_m=radius_m,
            timeout=settings.public_read_timeout_seconds, enabled=settings.enabled_providers,
        ), db=True)
    plan = resolution.plan
    if plan.entries[DATASET_LOCATIONS.name].status != "ok":
        return _unavailable(request)
    if not resolution.sources:
        raise HTTPException(status_code=404, detail="요청 좌표 반경 안에 활성 위치가 없습니다.")

    def build() -> Response:
        data = _resolve_data(resolution, lat, lon, radius_m, datetime.now(UTC))
        return _render(
            DetailResolveResponse, data, plan, request_id_value=request_id(request),
            started=started,
            accept_encoding=request.headers.get("accept-encoding", ""),
            if_none_match=request.headers.get("if-none-match"),
        )

    return await _run(request, build)


def _resolve_data(
    resolution: _Resolution, lat: float, lon: float, radius_m: float, now: datetime,
) -> DetailResolveData:
    plan = resolution.plan
    anchor = resolution.sources[0]

    def pick(dataset: DetailDataset) -> DetailResolvePick:
        entry = plan.entries[dataset.name]
        if entry.status != "ok":
            return DetailResolvePick(
                status="unavailable" if entry.status == "unavailable" else "not_loaded",
                source=None, freshness=None,
            )
        status, chosen, value = resolution.picks.get(dataset.name, ("no_data", None, None))
        return DetailResolvePick(
            status=status,
            source=DetailSectionSource(location_id=chosen.location.location_id,
                                       distance_m=chosen.distance_m) if chosen else None,
            freshness=(
                _freshness(entry, now, value)
                if entry.served_from == "valkey" or value is not None else None
            ),
        )

    current, daily = pick(DATASET_CURRENT), pick(DATASET_DAILY)
    forecast_picks = {style: pick(DATASET_FORECASTS[style]) for style in FORECAST_STYLES}
    ids = [c.location.location_id for c in resolution.sources]
    for item in (current, *forecast_picks.values(), daily):
        if item.source is not None:
            ids.append(item.source.location_id)
    location_freshness = _freshness(plan.entries[DATASET_LOCATIONS.name], now)
    assert location_freshness is not None
    return DetailResolveData(
        requested=DetailResolveRequested(latitude=lat, longitude=lon, radius_m=radius_m),
        anchor=DetailLocationOut(**anchor.location.model_dump(), distance_m=anchor.distance_m),
        sources=[
            DetailSectionSource(location_id=c.location.location_id, distance_m=c.distance_m)
            for c in resolution.sources
        ],
        location_freshness=location_freshness,
        current=current, forecasts=DetailResolveForecastPicks(**forecast_picks),
        daily_summaries=daily,
        source_location_ids=list(dict.fromkeys(ids)),
    )


@router.post(
    "/resolve/batch", response_model=ResolveBatchResponse, responses=_PROBLEM_RESPONSES,
    summary="좌표 1~50개를 입력 순서대로 원천 위치 집합으로 변환",
)
async def resolve_batch(request: Request, body: ResolveBatchRequest) -> Response:
    started = perf_counter()
    settings = request.app.state.settings
    points = [GeoPoint(lat=point.lat, lon=point.lon) for point in body.coordinates]
    coordinates = list(dict.fromkeys(points))
    results = await _run(request, lambda: _resolve_valkey(
        _store(request), coordinates, radius_m=body.radius_m,
    ))
    plan = results[0].plan
    if plan.need_db():
        try:
            await _run(request, lambda: _resolve_batch_db(
                request.app.state.repository, results, coordinates, body.radius_m,
                settings.public_read_timeout_seconds, settings.enabled_providers,
            ), db=True)
        except (SQLAlchemyError, PublicReadTimeout):
            return _unavailable(request)
    if plan.entries[DATASET_LOCATIONS.name].status != "ok":
        return _unavailable(request)

    def build() -> Response:
        now = datetime.now(UTC)
        items = {
            point: _resolve_data(result, point.lat, point.lon, body.radius_m, now)
            if result.sources else None
            for point, result in zip(coordinates, results, strict=True)
        }
        return _render(
            ResolveBatchResponse, ResolveBatchData(items=[items[p] for p in points]), plan,
            request_id_value=request_id(request), started=started,
            accept_encoding=request.headers.get("accept-encoding", ""), if_none_match=None,
        )

    return await _run(request, build)


@router.get(
    "/markers", response_model=MarkerResponse, summary="지도 사각형 안의 활성 위치와 최신 관측",
    responses={
        **_PROBLEM_RESPONSES,
        304: {"description": "이전 응답과 동일."},
        400: {"model": Problem, "description": "범위 네 값과 bbox를 함께 보냈다."},
    },
)
async def markers(
    request: Request,
    min_lon: Annotated[float | None, Query(description="서쪽 경도. 네 값을 모두 보낸다.")] = None,
    min_lat: Annotated[float | None, Query(description="남쪽 위도")] = None,
    max_lon: Annotated[float | None, Query(description="동쪽 경도")] = None,
    max_lat: Annotated[float | None, Query(description="북쪽 위도")] = None,
    bbox: Annotated[str | None, Query(
        max_length=128,
        description="서,남,동,북 순서의 경위도. 전부터 쓰던 형식이며 네 값과 함께 보낼 수 없다.",
    )] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 100,
) -> Response:
    from kortravelweather.read_scope import shared_read

    started = perf_counter()
    edges = (min_lon, min_lat, max_lon, max_lat)
    if bbox is not None and any(edge is not None for edge in edges):
        raise HTTPException(400, "지도 범위는 네 값이나 bbox 가운데 하나로만 보내세요.")
    try:
        west, south, east, north = (
            (float(part) for part in bbox.split(","))
            if bbox is not None else (float(edge) for edge in edges if edge is not None)
        )
        southwest = GeoPoint(lon=west, lat=south)
        northeast = GeoPoint(lon=east, lat=north)
        if west >= east or south >= north or not all(
            corner.in_bounds(west=124, south=33, east=132, north=43)
            for corner in (southwest, northeast)
        ):
            raise ValueError
    except ValueError:
        raise HTTPException(422, "지도 범위의 네 값과 순서를 확인하세요.") from None

    repository: WeatherRepository = request.app.state.repository
    settings = request.app.state.settings
    timeout = settings.public_read_timeout_seconds

    def read() -> list[WeatherLocation]:
        with public_read_deadline(timeout), shared_read(repository.engine):
            return repository.marker_locations(west, south, east, north, limit + 1)

    try:
        rows = await _run(request, read, db=True)
    except (SQLAlchemyError, PublicReadTimeout):
        return _unavailable(request)
    ids = [row.location_id for row in rows[:limit]]
    try:
        fields: list[dict[str, Any]] = [WEATHER_LOCATION.fields(key) for key in ids]
    except ValueError:
        # 식별자를 바꾸거나 일부 위치만 누락한 정상 응답을 만들지 않는다.
        return _unavailable(request)
    locations = _Dataset(DATASET_LOCATIONS, served_from="database", status="ok")
    plan = await _run(request, lambda: _valkey_phase(_store(request), [DATASET_CURRENT], ids))
    plan.entries[DATASET_LOCATIONS.name] = locations
    if plan.need_db():
        await _run(request, lambda: _db_phase(
            repository, plan, ids, timeout=timeout, since=datetime.now(UTC),
            days=DAILY_SUMMARY_DAYS, enabled=settings.enabled_providers,
        ), db=True)
    current = plan.entries[DATASET_CURRENT.name]
    values = current.values
    if current.status != "ok" or any(isinstance(v, _Broken) for v in values.values()):
        return _unavailable(request)
    now = datetime.now(UTC)
    freshness = _freshness(locations, now)
    assert freshness is not None
    # DB는 위치별 최신 관측의 원천 시각 중 가장 오래된 것을 대표로 삼는다.
    observed = [_freshness(current, now, value) for value in values.values()]
    data = MarkerData(
        items=[WeatherMarker(
            **marker_fields,
            location_id=row.location_id, name=row.name.strip() or row.location_id,
            coord=DetailCoordinate(lon=row.longitude, lat=row.latitude),
            observations=(observations := (
                values[row.location_id].observations if row.location_id in values else []
            )),
            delay=_delay(current, row.location_id, (o.provider for o in observations), now),
        ) for row, marker_fields in zip(rows[:limit], fields, strict=True)],
        truncated=len(rows) > limit, freshness=freshness,
        current_freshness=max((f for f in observed if f), key=lambda f: f.age_seconds,
                              default=_freshness(current, now)),
    )
    return await _run(request, lambda: _render(
        MarkerResponse, data, plan, request_id_value=request_id(request), started=started,
        accept_encoding=request.headers.get("accept-encoding", ""),
        if_none_match=request.headers.get("if-none-match"),
    ))


# -- 상태 ------------------------------------------------------------------------


@router.get(
    "/status",
    response_model=DetailStatusResponse,
    summary="Valkey 연결과 데이터셋별 세대·writer 지연(DB는 읽지 않는다)",
)
async def detail_status(request: Request) -> Response:
    started = perf_counter()
    store = _store(request)

    def work() -> Response:
        now = datetime.now(UTC)
        entries = {d.name: _Dataset(d) for d in DETAIL_DATASETS}
        valkey: Literal["ok", "not_configured", "unavailable"] = "not_configured"
        metas: dict[str, GenerationMeta | None] = {}
        if store is not None:
            try:
                store.ping()
                metas = store.current_meta([d.name for d in DETAIL_DATASETS])
                valkey = "ok"
            except DetailStoreError as exc:
                logger.warning("weather_detail_valkey_unavailable reason=%s", exc.failure_kind)
                valkey = "unavailable"
        statuses = []
        for dataset in DETAIL_DATASETS:
            meta = metas.get(dataset.name)
            entry = entries[dataset.name]
            if meta is not None:
                entry.served_from, entry.meta, entry.status = "valkey", meta, "ok"
            statuses.append(DetailDatasetStatus(
                dataset=dataset.name, loaded=meta is not None,
                lagging=meta is None or _lagging(dataset, meta, now),
                freshness=_freshness(entry, now) if meta is not None else None,
            ))
        plan = _Plan(entries, valkey)
        return _render(
            DetailStatusResponse, DetailStatusData(valkey=valkey, datasets=statuses), plan,
            request_id_value=request_id(request), started=started,
            accept_encoding=request.headers.get("accept-encoding", ""),
            if_none_match=request.headers.get("if-none-match"),
        )

    return await _run(request, work)
