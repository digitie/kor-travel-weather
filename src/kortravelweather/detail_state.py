"""소비자 상세 상태(ADR-107)의 값 모델과 읽는 시각의 규칙.

PinVi 서버가 상세 화면(예보 팝업·"+N" 펼침·지난 날의 아침/점심/저녁·관리 weather-values)을 위해
weather를 직접 부를 때 쓰는 값이다. Dagster writer(:mod:`kortravelweather.detail_builder`)가
서비스 export(W1~W5)의 승인 페이지를 이 모델로 묶어 Valkey 세대에 쓰고, API는 같은 모델로 읽는다.
Valkey가 없거나 늦으면 API는 DB(:mod:`kortravelweather.detail_fallback`)에서 같은 모델을 만든다.

- **값 하나 = weather 위치 하나**다. 모든 데이터셋이 ``location_id``를 키로 쓴다.
- 모양은 Map ``dto.weather_state``(Map ADR-114 W1·W2)를 따르되 Map 전용 ``feature_id``는 없다.
  PinVi가 Map 묶음 parser를 거의 그대로 쓰게 하려는 선택이다(ADR-107).
- 모양을 바꾸면 :data:`DETAIL_KEY_PREFIX`의 스키마 버전을 올린다. 옛 버전 키는 writer가 지운다.
- 이 모듈은 I/O를 하지 않는다.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Final, Literal
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

DETAIL_KEY_NAMESPACE: Final = "ktw:detail"
"""모든 스키마 버전이 공유하는 Valkey 이름공간. 다른 버전 정리의 범위다."""

DETAIL_KEY_PREFIX: Final = f"{DETAIL_KEY_NAMESPACE}:v1"
"""지금 값 스키마 버전의 키 접두사."""

KST: Final = ZoneInfo("Asia/Seoul")

ForecastStyle = Literal["ultra_short", "short", "mid", "external"]
FORECAST_STYLES: Final[tuple[ForecastStyle, ...]] = ("ultra_short", "short", "mid", "external")
DailySlot = Literal["morning", "noon", "evening"]
DAILY_SLOT_HOURS: Final[dict[str, tuple[int, int]]] = {
    "morning": (5, 11),
    "noon": (11, 17),
    "evening": (17, 23),
}
"""KST 구간 ``[시작, 끝)``. ``export_daily.SLOTS``와 같은 경계다(시험이 대조한다)."""
_SLOT_ORDER: Final = {"morning": 0, "noon": 1, "evening": 2}

DAILY_SUMMARY_DAYS: Final = 14
"""writer가 담는 최근 일수(오늘 포함). Map ``weather_daily_summary_days`` 기본값과 같다."""

MetricValue = float | str | None


@dataclass(frozen=True, slots=True)
class DetailDataset:
    """Valkey 상세 상태 데이터셋 하나.

    ``max_age``는 원천 수집 시각 기준 신선도(응답의 ``stale``)다. ``max_lag``는 writer가 마지막으로
    이 세대를 확인한 시각(``checked_at``) 기준 상한이다 — 넘으면 writer가 멈춘 것으로 보고 API가
    DB에서 읽는다. KMA 격자는 여러 회차에 나눠 한 바퀴를 돌므로 정상으로 돌아도 원천 나이가 한
    바퀴까지 늘어난다. 그래서 writer는 원천마다의 상한에서 이 세대의 상한을 구해 meta에 담고
    (:func:`.export_location_times.bundle_max_age`), ``max_age``는 그 값이 없을 때만 쓴다.
    """

    name: str
    resource: Literal["locations", "current", "forecasts", "daily-summaries"]
    max_age: timedelta
    max_lag: timedelta
    style: ForecastStyle | None = None
    reports_source_status: bool = True


DATASET_LOCATIONS: Final = DetailDataset(
    "locations", "locations", max_age=timedelta(days=8), max_lag=timedelta(hours=3),
    reports_source_status=False,
)
DATASET_CURRENT: Final = DetailDataset(
    "current", "current", max_age=timedelta(hours=3), max_lag=timedelta(hours=3),
)
DATASET_FORECASTS: Final[dict[str, DetailDataset]] = {
    "ultra_short": DetailDataset(
        "forecast_ultra_short", "forecasts", max_age=timedelta(hours=3),
        max_lag=timedelta(hours=3), style="ultra_short",
    ),
    "short": DetailDataset(
        "forecast_short", "forecasts", max_age=timedelta(hours=12),
        max_lag=timedelta(hours=3), style="short",
    ),
    "mid": DetailDataset(
        "forecast_mid", "forecasts", max_age=timedelta(hours=36),
        max_lag=timedelta(hours=3), style="mid",
    ),
    "external": DetailDataset(
        "forecast_external", "forecasts", max_age=timedelta(hours=12),
        max_lag=timedelta(hours=3), style="external",
    ),
}
DATASET_DAILY: Final = DetailDataset(
    "daily_summaries", "daily-summaries", max_age=timedelta(hours=6),
    max_lag=timedelta(hours=3),
)
DETAIL_DATASETS: Final[tuple[DetailDataset, ...]] = (
    DATASET_LOCATIONS, DATASET_CURRENT, *DATASET_FORECASTS.values(), DATASET_DAILY,
)
DATASETS_BY_NAME: Final[dict[str, DetailDataset]] = {d.name: d for d in DETAIL_DATASETS}


# -- 값 모델 -------------------------------------------------------------------


class _State(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DetailCoordinate(_State):
    lon: float
    lat: float


class DetailAddress(_State):
    """weather가 저장한 역주소(W1 ``legal_dong_code``·시도·시군구)."""

    sido_name: str | None = None
    sigungu_name: str | None = None
    bjd_code: str | None = Field(default=None, pattern=r"^[0-9]{10}$")


class DetailLocation(_State):
    location_id: str
    name: str
    coord: DetailCoordinate | None
    address: DetailAddress
    station: bool = Field(
        default=False,
        description=(
            "측정소 위치(``metadata.measurement_point.station_name``이 비어 있지 않음, "
            "AirKorea 등). "
            "공개 ``/v1/weather/resolve``의 기준 위치 규칙과 같은 판정이다."
        ),
    )


def is_station(metadata: Mapping[str, Any] | None) -> bool:
    """공개 ``measurement_point_out``·``repository.resolve_locations``와 같은 측정소 판정."""
    point = (metadata or {}).get("measurement_point")
    if not isinstance(point, Mapping):
        return False
    name = point.get("station_name")
    return isinstance(name, str) and bool(name.strip())


class DetailObservation(_State):
    """위치×provider×metric 최신 관측 1값(W2)."""

    provider: str
    metric_key: str
    value: MetricValue
    unit: str | None = None
    target_at: AwareDatetime
    known_at: AwareDatetime
    forecast_style: Literal["observed", "nowcast"]


class DetailCurrent(_State):
    location_id: str
    observations: list[DetailObservation]


class DetailForecastGroup(_State):
    """위치×provider 예보 묶음(W3). ``metrics``의 배열은 ``target_at``과 길이가 같다."""

    provider: str
    known_at: AwareDatetime
    published_at: AwareDatetime
    target_at: list[AwareDatetime]
    metrics: dict[str, list[MetricValue]]


class DetailForecast(_State):
    location_id: str
    forecast_style: ForecastStyle
    groups: list[DetailForecastGroup]


class DetailDailySlot(_State):
    date: dt.date
    slot: DailySlot
    temp_min: float | None = None
    temp_max: float | None = None
    temp_avg: float | None = None
    humidity_avg: float | None = None
    precip_sum_mm: float | None = None
    precip_occurred: bool | None = None
    sky_code: int | None = None
    wind_speed_avg: float | None = None
    sample_count: int = Field(ge=0, le=6)
    source_providers: list[str]
    partial: bool


class DetailDailySummary(_State):
    location_id: str
    slots: list[DetailDailySlot]


# -- export 행 → 상태 ----------------------------------------------------------


def location_state(item: Mapping[str, Any], *, station: bool = False) -> DetailLocation:
    """W1 ``ExportLocation`` 한 행. W1에는 측정소 여부가 없어 writer가 catalog에서 채운다."""
    lat, lon = item.get("latitude"), item.get("longitude")
    location_id = str(item["location_id"])
    return DetailLocation(
        station=station,
        location_id=location_id,
        name=(str(item.get("name") or "").strip() or location_id),
        coord=DetailCoordinate(lon=lon, lat=lat) if lat is not None and lon is not None else None,
        address=DetailAddress(
            sido_name=item.get("sido_name"),
            sigungu_name=item.get("sigungu_name"),
            bjd_code=item.get("legal_dong_code"),
        ),
    )


@dataclass
class CurrentGrouper:
    """W2 행을 위치별 :class:`DetailCurrent`로 묶는다. ``(provider, metric_key)``당 첫 행."""

    duplicates: int = 0
    _rows: dict[str, dict[tuple[str, str], DetailObservation]] = field(default_factory=dict)

    def add(self, item: Mapping[str, Any]) -> None:
        bucket = self._rows.setdefault(str(item["location_id"]), {})
        key = (str(item["provider"]), str(item["metric_key"]))
        if key in bucket:
            self.duplicates += 1
            return
        bucket[key] = DetailObservation(
            provider=key[0], metric_key=key[1], value=item.get("value"), unit=item.get("unit"),
            target_at=item["target_at"], known_at=item["known_at"],
            forecast_style=item["forecast_style"],
        )

    def states(self) -> dict[str, DetailCurrent]:
        return {
            location_id: DetailCurrent(location_id=location_id, observations=list(rows.values()))
            for location_id, rows in self._rows.items()
        }


@dataclass
class ForecastGrouper:
    """W3 묶음을 위치별 :class:`DetailForecast`로 묶는다(provider당 묶음 하나)."""

    style: ForecastStyle
    duplicates: int = 0
    _groups: dict[str, dict[str, DetailForecastGroup]] = field(default_factory=dict)

    def add(self, item: Mapping[str, Any]) -> None:
        bucket = self._groups.setdefault(str(item["location_id"]), {})
        provider = str(item["provider"])
        if provider in bucket:
            self.duplicates += 1
            return
        bucket[provider] = DetailForecastGroup(
            provider=provider, known_at=item["known_at"], published_at=item["published_at"],
            target_at=list(item["target_at"]),
            metrics={str(k): list(v) for k, v in dict(item["metrics"]).items()},
        )

    def drain_encoded(self) -> dict[str, bytes]:
        """writer 전용. 위치별로 직렬화하며 원본 그룹을 비워 두 벌을 함께 두지 않는다."""
        values = {}
        for key in list(self._groups):
            state = DetailForecast(
                location_id=key, forecast_style=self.style,
                groups=list(self._groups.pop(key).values()),
            )
            values[key] = state.model_dump_json().encode()
        return values

    def states(self) -> dict[str, DetailForecast]:
        return {
            location_id: DetailForecast(
                location_id=location_id, forecast_style=self.style, groups=list(groups.values()),
            )
            for location_id, groups in self._groups.items()
        }


@dataclass
class DailyGrouper:
    """W5 행을 위치별 :class:`DetailDailySummary`로 묶는다(``(date, slot)`` 오름차순)."""

    duplicates: int = 0
    _slots: dict[str, dict[tuple[str, str], DetailDailySlot]] = field(default_factory=dict)

    def add(self, item: Mapping[str, Any]) -> None:
        bucket = self._slots.setdefault(str(item["location_id"]), {})
        slot = DetailDailySlot.model_validate(
            {key: value for key, value in item.items() if key != "location_id"}
        )
        key = (slot.date.isoformat(), slot.slot)
        if key in bucket:
            self.duplicates += 1
            return
        bucket[key] = slot

    def states(self) -> dict[str, DetailDailySummary]:
        return {
            location_id: DetailDailySummary(
                location_id=location_id,
                slots=sorted(slots.values(), key=lambda s: (s.date, _SLOT_ORDER[s.slot])),
            )
            for location_id, slots in self._slots.items()
        }


# -- 지점마다의 원천 시각 ---------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LocationSource:
    """한 위치가 쓰는 원천 하나를 마지막으로 받은 시각과 신선도 상한."""

    provider: str
    dataset_key: str
    collected_at: dt.datetime
    max_age: timedelta
    #: 받은 값의 기준 시각(관측·발표). 원천이 옛 값을 계속 주면 이 시각만 늙는다.
    revised_at: dt.datetime

    def delayed(self, now: dt.datetime) -> bool:
        return now - min(self.collected_at, self.revised_at) > self.max_age


def dump_location_sources(sources: Sequence[LocationSource]) -> bytes:
    return json.dumps([
        [s.provider, s.dataset_key, int(s.collected_at.timestamp()),
         int(s.max_age.total_seconds()), int(s.revised_at.timestamp())]
        for s in sources
    ], separators=(",", ":")).encode()


def load_location_sources(raw: bytes | None) -> list[LocationSource] | None:
    """없거나 읽을 수 없으면 ``None``(모름). 정상으로 꾸미지 않는다."""
    if raw is None:
        return None
    try:
        return [LocationSource(
            str(provider), str(dataset), dt.datetime.fromtimestamp(int(at), dt.UTC),
            timedelta(seconds=int(limit)), dt.datetime.fromtimestamp(int(revised), dt.UTC),
        ) for provider, dataset, at, limit, revised in json.loads(raw)]
    except (ValueError, TypeError, OverflowError, OSError):
        return None


# -- 읽는 시각의 규칙 -----------------------------------------------------------


def daily_slot_bounds(date: dt.date, slot: str) -> tuple[dt.datetime, dt.datetime]:
    start_hour, end_hour = DAILY_SLOT_HOURS[slot]
    return (
        dt.datetime.combine(date, dt.time(start_hour), tzinfo=KST),
        dt.datetime.combine(date, dt.time(end_hour), tzinfo=KST),
    )


def future_groups(
    groups: Sequence[DetailForecastGroup], since: dt.datetime, *, until: dt.datetime | None = None,
) -> list[DetailForecastGroup]:
    """``since``보다 이른·``until``보다 늦은 ``target_at``과 그 자리 값을 뗀다. 빈 묶음은 뺀다."""
    kept: list[DetailForecastGroup] = []
    for group in groups:
        keep = [
            index for index, target in enumerate(group.target_at)
            if target >= since and (until is None or target <= until)
        ]
        if not keep:
            continue
        if len(keep) == len(group.target_at):
            kept.append(group)
            continue
        kept.append(group.model_copy(update={
            "target_at": [group.target_at[i] for i in keep],
            "metrics": {name: [values[i] for i in keep] for name, values in group.metrics.items()},
        }))
    return kept


def slot_is_partial(slot: DetailDailySlot, now: dt.datetime) -> bool:
    """아직 끝나지 않은 구간이거나 writer가 구간 도중에 받은 값이면 partial이다."""
    _, end = daily_slot_bounds(slot.date, slot.slot)
    return now < end or slot.partial


class DetailSlotDelta(_State):
    """전날 같은 구간 대비 차이(이쪽 − 전날). 둘 중 하나가 없으면 null."""

    previous_date: dt.date
    temp_min_delta: float | None
    temp_max_delta: float | None
    temp_avg_delta: float | None
    humidity_avg_delta: float | None


class DetailDailySlotOut(DetailDailySlot):
    vs_previous_day: DetailSlotDelta | None = Field(
        default=None,
        description=(
            "전날 같은 구간과 비교. 전날 구간이 없거나 둘 중 하나가 sample_count=0이거나 "
            "partial이면 null. partial은 읽는 시각으로 다시 계산한 값이다."
        ),
    )


def _delta(current: float | None, previous: float | None) -> float | None:
    if current is None or previous is None:
        return None
    return round(current - previous, 2)


def daily_window(days: int, now: dt.datetime) -> tuple[dt.date, dt.date]:
    """오늘(KST) 포함 최근 ``days``일의 ``[첫날, 마지막날]``."""
    today = now.astimezone(KST).date()
    return today - timedelta(days=days - 1), today


def usable_daily_slots(
    slots: Sequence[DetailDailySlot], now: dt.datetime, *, days: int = DAILY_SUMMARY_DAYS,
) -> list[DetailDailySlotOut]:
    """요청 창(최근 ``days``일) 구간에 partial·전날 비교를 붙인다.

    실제 표본·출처·값이 하나도 없으면 빈 목록이다 — 빈 구간 목록만으로 "데이터 있음"이라 하지
    않는다(Map ``usable_daily_slots``와 같은 판정).
    """
    first, last = daily_window(days, now)
    window = [slot for slot in slots if first <= slot.date <= last]
    if not any(
        slot.sample_count > 0 and slot.source_providers and any(
            value is not None for value in (
                slot.temp_min, slot.temp_max, slot.temp_avg, slot.humidity_avg,
                slot.precip_sum_mm, slot.precip_occurred, slot.sky_code, slot.wind_speed_avg,
            )
        )
        for slot in window
    ):
        return []
    partial = {(s.date, s.slot): slot_is_partial(s, now) for s in slots}
    by_key = {(s.date, s.slot): s for s in slots}
    out: list[DetailDailySlotOut] = []
    for slot in window:
        previous_date = slot.date - timedelta(days=1)
        previous = by_key.get((previous_date, slot.slot))
        delta = None
        if (
            previous is not None and previous.sample_count > 0 and slot.sample_count > 0
            and not partial[(slot.date, slot.slot)] and not partial[(previous_date, slot.slot)]
        ):
            delta = DetailSlotDelta(
                previous_date=previous_date,
                temp_min_delta=_delta(slot.temp_min, previous.temp_min),
                temp_max_delta=_delta(slot.temp_max, previous.temp_max),
                temp_avg_delta=_delta(slot.temp_avg, previous.temp_avg),
                humidity_avg_delta=_delta(slot.humidity_avg, previous.humidity_avg),
            )
        fields = {**slot.model_dump(), "partial": partial[(slot.date, slot.slot)]}
        out.append(DetailDailySlotOut(**fields, vs_previous_day=delta))
    return out


def earliest_or_none(values: Iterable[dt.datetime | None]) -> dt.datetime | None:
    """페이지들의 원천 수집 시각 — 하나라도 없으면 없음, 아니면 가장 이른 값."""
    seen: list[dt.datetime] = []
    for value in values:
        if value is None:
            return None
        seen.append(value)
    return min(seen) if seen else None
