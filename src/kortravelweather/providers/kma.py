"""`python-kma-api` row → :class:`WeatherValue` 변환.

KMA client 자체를 감싸지 않고 입력 Protocol만 정의한다. 이 방식은 원본
`kor-travel-map`의 provider 경계(ADR-006)를 그대로 따르며, Dagster가
`kma.KmaClient`를 직접 생성한다. camelCase raw payload도 payload에 함께
보존해 장애 분석과 재처리를 가능하게 한다.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from typing import Any, Protocol

from kma import is_missing

from kortravelweather.models import (
    KST,
    ForecastStyle,
    TimelineBucket,
    WeatherValue,
    value_range_error,
)
from kortravelweather.providers.base import check_schema_drift

logger = logging.getLogger(__name__)

#: With a run counter, only the first this-many skips are logged one by one;
#: the run logs the per-reason totals once at the end.
KMA_SKIP_LOG_DETAILS = 20

KMA_PROVIDER_NAME = "python-kma-api"

# KMA 단기예보 조회서비스(초단기실황/초단기예보/단기예보) 활용가이드: +900 이상,
# -900 이하 값은 Missing(관측장비 없음·결측)이다. 실제 응답은 -998, -998.9, -999
# (2026-10-05 격자 35,106). 측정값이 아니므로 그 metric만 건너뛴다 -- 범위 검사를
# 통과해 버리는 T1H/UUU/VVV(-999 °C 등)도 같다. 판정 정본은 python-kma-api의
# ``kma.is_missing``이다(빈 값·공백 포함, NaN/Infinity는 센티널이 아니다).

#: 초단기·단기 행에서 읽는 category와 단위. 표에 없는 새 category는 실패가 아니라 그 metric만
#: ``"{dataset}:unknown_category:{code}"``로 세고 경고 로그를 남긴 뒤 건너뛴다(2026-12-02부터,
#: 이전에는 ValueError로 run 전체 실패). 코드 체계가 통째로 바뀌는 것은 python-kma-api가 형식
#: 변경(``KmaSchemaDriftError``)으로 잡는다.
KMA_METRIC_UNITS: dict[str, str] = {
    "T1H": "deg_c",
    "TMP": "deg_c",
    "TMN": "deg_c",
    "TMX": "deg_c",
    "T3H": "deg_c",
    "REH": "%",
    "WSD": "m/s",
    "WSDM": "m/s",
    "VEC": "deg",
    "RN1": "mm",
    "PCP": "mm",
    "SNO": "cm",
    "PTY": "code",
    "SKY": "code",
    "POP": "%",
    "WAV": "m",
    "UUU": "m/s",
    "VVV": "m/s",
    "LGT": "code",
}
KMA_METRIC_NAMES: dict[str, str] = {
    "T1H": "현재 기온",
    "TMP": "기온",
    "TMN": "일 최저기온",
    "TMX": "일 최고기온",
    "TMN_LOW": "일 최저기온 범위 하한",
    "TMN_HIGH": "일 최저기온 범위 상한",
    "TMX_LOW": "일 최고기온 범위 하한",
    "TMX_HIGH": "일 최고기온 범위 상한",
    "T3H": "3시간 기온",
    "REH": "상대습도",
    "WSD": "풍속",
    "WSDM": "평균 풍속",
    "VEC": "풍향",
    "RN1": "1시간 강수량",
    "PCP": "강수량",
    "SNO": "적설",
    "PTY": "강수형태",
    "SKY": "하늘상태",
    "POP": "강수확률",
    "WAV": "파고",
    "UUU": "동서바람성분",
    "VVV": "남북바람성분",
    "LGT": "낙뢰",
    "ALERT": "기상특보",
}


def parse_weather_extra_points(value: str | None) -> list[tuple[float, float]]:
    """Parse ``lon,lat;lon,lat`` bootstrap coordinates with Korean bounds."""
    if value is None or not value.strip():
        return []
    points: list[tuple[float, float]] = []
    for chunk in value.split(";"):
        part = chunk.strip()
        if not part:
            continue
        pieces = [piece.strip() for piece in part.split(",")]
        if len(pieces) != 2:
            raise ValueError(f"좌표는 'lon,lat' 형식이어야 합니다: {part!r}")
        try:
            lon, lat = float(pieces[0]), float(pieces[1])
        except ValueError as exc:
            raise ValueError(f"좌표 숫자 변환 실패: {part!r}") from exc
        if not (124.0 <= lon <= 132.0 and 33.0 <= lat <= 43.0):
            raise ValueError(f"좌표가 한국 bbox 밖입니다: {part!r}")
        points.append((lon, lat))
    return points


class KmaForecastLike(Protocol):
    base_date: str
    base_time: str
    fcst_date: str
    fcst_time: str
    nx: int
    ny: int
    category: str
    fcst_value: str


class KmaNowcastLike(Protocol):
    base_date: str
    base_time: str
    nx: int
    ny: int
    category: str
    obsr_value: str


class KmaWarningLike(Protocol):
    stn_id: str | None
    tm_fc: str | None
    seq: str | None
    title: str | None


@dataclass(frozen=True, slots=True)
class KmaForecastRow:
    base_date: str
    base_time: str
    fcst_date: str
    fcst_time: str
    nx: int
    ny: int
    category: str
    fcst_value: str

    @classmethod
    def from_raw(cls, raw: Mapping[str, Any] | Any) -> KmaForecastRow:
        source = getattr(raw, "raw", None)
        if isinstance(source, Mapping):
            raw = source

        if isinstance(raw, Mapping):
            # 응답 행 dict(SDK ``raw``·저장 payload rows): 없는 key와 None을 같은 결측으로 본다.
            get = raw.get

            def read(*names: str) -> Any:
                for name in names:
                    value = get(name)
                    if value is not None:
                        return value
                raise ValueError(f"KMA forecast row 필수 필드 누락: {names[0]}")
        else:
            def read(*names: str) -> Any:
                for name in names:
                    if hasattr(raw, name):
                        value = getattr(raw, name)
                        if value is not None:
                            return value
                raise ValueError(f"KMA forecast row 필수 필드 누락: {names[0]}")

        return cls(
            base_date=str(read("base_date", "baseDate")),
            base_time=str(read("base_time", "baseTime")),
            fcst_date=str(read("fcst_date", "fcstDate")),
            fcst_time=str(read("fcst_time", "fcstTime")),
            nx=int(read("nx")),
            ny=int(read("ny")),
            category=str(read("category")),
            fcst_value=str(read("fcst_value", "fcstValue")),
        )


@dataclass(frozen=True, slots=True)
class KmaNowcastRow:
    base_date: str
    base_time: str
    nx: int
    ny: int
    category: str
    obsr_value: str

    @classmethod
    def from_raw(cls, raw: Mapping[str, Any] | Any) -> KmaNowcastRow:
        source = getattr(raw, "raw", None)
        if isinstance(source, Mapping):
            raw = source

        if isinstance(raw, Mapping):
            # 응답 행 dict(SDK ``raw``·저장 payload rows): 없는 key와 None을 같은 결측으로 본다.
            get = raw.get

            def read(*names: str) -> Any:
                for name in names:
                    value = get(name)
                    if value is not None:
                        return value
                raise ValueError(f"KMA nowcast row 필수 필드 누락: {names[0]}")
        else:
            def read(*names: str) -> Any:
                for name in names:
                    if hasattr(raw, name):
                        value = getattr(raw, name)
                        if value is not None:
                            return value
                raise ValueError(f"KMA nowcast row 필수 필드 누락: {names[0]}")

        return cls(
            base_date=str(read("base_date", "baseDate")),
            base_time=str(read("base_time", "baseTime")),
            nx=int(read("nx")),
            ny=int(read("ny")),
            category=str(read("category")),
            obsr_value=str(read("obsr_value", "obsrValue")),
        )


@lru_cache(maxsize=4096)
def _parse_datetime(date_text: str, time_text: str) -> datetime:
    """KMA 날짜·시각 문자열 → KST aware datetime(불변). 한 응답의 row마다 같은 발표·대상
    시각이 되풀이되어(단기예보 격자 하나에 약 900 row, 서로 다른 값은 수십 개) 결과를 기억한다.
    ``strptime``이 정규화 CPU의 큰 몫이었다. 형식 오류는 기억하지 않고 매번 올린다."""
    if len(date_text) != 8 or len(time_text) != 4:
        raise ValueError(f"KMA datetime 형식 오류: {date_text!r} {time_text!r}")
    return datetime.strptime(f"{date_text} {time_text}", "%Y%m%d %H%M").replace(tzinfo=KST)


def _value(raw: str, category: str) -> tuple[Decimal | None, str | None]:
    text = str(raw).strip()
    if not text:
        return None, None
    if category in {"RN1", "PCP", "SNO"}:
        if text in {"강수없음", "적설없음", "0", "0.0"}:
            return Decimal("0"), text
        if "미만" in text:
            # KMA의 "1mm 미만"은 지도/PinVi의 numeric 집계에서 0으로
            # 취급해 온 기존 계약이다. 원문 qualifier도 value_text에 남긴다.
            return Decimal("0"), text
    try:
        return Decimal(text), None
    except (InvalidOperation, ValueError):
        return None, text


def _derived_source_key(dataset_key: str, location_id: str, payload: Mapping[str, Any]) -> str:
    """row fixture에서도 재실행마다 같은 source key를 만들도록 한다."""
    canonical = json.dumps(
        [KMA_PROVIDER_NAME, dataset_key, location_id, payload],
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return "sr_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:48]


def _skip(
    skipped: Counter[str] | None,
    *,
    dataset_key: str,
    reason: str,
    row: KmaForecastLike | KmaForecastRow | KmaNowcastLike | KmaNowcastRow,
    raw_value: str,
    detail: str = "",
) -> None:
    """Count and log one skipped metric; the rest of the response still publishes."""
    if skipped is not None:
        skipped[f"{dataset_key}:{reason}:{row.category}"] += 1
        if skipped.total() > KMA_SKIP_LOG_DETAILS:
            return
    logger.warning(
        "%s: skipped %s %s value %r at grid (%s,%s) base %s %s%s",
        dataset_key,
        reason,
        row.category,
        raw_value,
        row.nx,
        row.ny,
        row.base_date,
        row.base_time,
        f": {detail}" if detail else "",
    )


def _validated(
    fields: dict[str, Any],
    skipped: Counter[str] | None,
    *,
    dataset_key: str,
    row: KmaForecastLike | KmaForecastRow | KmaNowcastLike | KmaNowcastRow,
    raw_value: str,
) -> WeatherValue | None:
    """Build one fact; an impossible value (out of range, NaN/Infinity) skips only
    this metric.  Any other validation error is a broken row and still raises."""
    error = value_range_error(fields["metric_key"], fields["value_number"])
    if error is not None:
        _skip(
            skipped,
            dataset_key=dataset_key,
            reason="invalid",
            row=row,
            raw_value=raw_value,
            detail=error,
        )
        return None
    return WeatherValue(**fields)


def _forecast_value(
    row: KmaForecastLike | KmaForecastRow,
    *,
    location_id: str,
    dataset_key: str,
    style: ForecastStyle,
    bucket: TimelineBucket | None,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    skipped: Counter[str] | None = None,
) -> WeatherValue | None:
    if row.category not in KMA_METRIC_UNITS:
        _skip(
            skipped, dataset_key=dataset_key, reason="unknown_category", row=row,
            raw_value=row.fcst_value,
        )
        return None
    issued = _parse_datetime(row.base_date, row.base_time)
    valid = _parse_datetime(row.fcst_date, row.fcst_time)
    # NaN/Infinity are not sentinels (is_missing is False); value_range_error
    # reports them invalid in _validated.
    if is_missing(row.fcst_value):
        _skip(
            skipped, dataset_key=dataset_key, reason="missing", row=row, raw_value=row.fcst_value
        )
        return None
    number, text = _value(row.fcst_value, row.category)
    payload = {
        "base_date": row.base_date,
        "base_time": row.base_time,
        "fcst_date": row.fcst_date,
        "fcst_time": row.fcst_time,
        "nx": row.nx,
        "ny": row.ny,
        "category": row.category,
        "fcst_value": row.fcst_value,
    }
    source_key = source_record_key or _derived_source_key(dataset_key, location_id, payload)
    return _validated(
        {
            "location_id": location_id,
            "provider": KMA_PROVIDER_NAME,
            "dataset_key": dataset_key,
            "weather_domain": dataset_key,
            "forecast_style": style,
            "timeline_bucket": bucket,
            "metric_key": row.category,
            "source_metric_key": row.category,
            "metric_name": KMA_METRIC_NAMES.get(row.category),
            "unit": KMA_METRIC_UNITS.get(row.category),
            "issued_at": issued,
            "valid_at": valid,
            "target_at": valid,
            "known_at": known_at or datetime.now(KST),
            "value_number": number,
            "value_text": text,
            "payload": payload,
            "source_record_key": source_key,
        },
        skipped,
        dataset_key=dataset_key,
        row=row,
        raw_value=row.fcst_value,
    )


def _nowcast_value(
    row: KmaNowcastLike | KmaNowcastRow,
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    skipped: Counter[str] | None = None,
) -> WeatherValue | None:
    if row.category not in KMA_METRIC_UNITS:
        _skip(
            skipped, dataset_key="kma_ultra_short_nowcast", reason="unknown_category", row=row,
            raw_value=row.obsr_value,
        )
        return None
    observed = _parse_datetime(row.base_date, row.base_time)
    if is_missing(row.obsr_value):
        _skip(
            skipped,
            dataset_key="kma_ultra_short_nowcast",
            reason="missing",
            row=row,
            raw_value=row.obsr_value,
        )
        return None
    number, text = _value(row.obsr_value, row.category)
    payload = {
        "base_date": row.base_date,
        "base_time": row.base_time,
        "nx": row.nx,
        "ny": row.ny,
        "category": row.category,
        "obsr_value": row.obsr_value,
    }
    source_key = source_record_key or _derived_source_key(
        "kma_ultra_short_nowcast", location_id, payload
    )
    return _validated(
        {
            "location_id": location_id,
            "provider": KMA_PROVIDER_NAME,
            "dataset_key": "kma_ultra_short_nowcast",
            "weather_domain": "kma_ultra_short_nowcast",
            "forecast_style": ForecastStyle.NOWCAST,
            "timeline_bucket": TimelineBucket.ULTRA_SHORT,
            "metric_key": row.category,
            "source_metric_key": row.category,
            "metric_name": KMA_METRIC_NAMES.get(row.category),
            "unit": KMA_METRIC_UNITS.get(row.category),
            "observed_at": observed,
            "target_at": observed,
            "known_at": known_at or datetime.now(KST),
            "value_number": number,
            "value_text": text,
            "payload": payload,
            "source_record_key": source_key,
        },
        skipped,
        dataset_key="kma_ultra_short_nowcast",
        row=row,
        raw_value=row.obsr_value,
    )


def _rows(items: Iterable[Any], *, kind: str) -> list[Any]:
    if kind == "nowcast":
        return [KmaNowcastRow.from_raw(item) for item in items]
    return [KmaForecastRow.from_raw(item) for item in items]


def ultra_short_nowcast_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    skipped: Counter[str] | None = None,
) -> list[WeatherValue]:
    """KMA Missing 센티널(|v| >= 900)과 범위 밖 값은 그 metric만 건너뛰고
    ``skipped``에 ``"{dataset}:{missing|invalid}:{category}"``로 센다."""
    values = (
        _nowcast_value(
            row,
            location_id=location_id,
            source_record_key=source_record_key,
            known_at=known_at,
            skipped=skipped,
        )
        for row in _rows(items, kind="nowcast")
    )
    return [value for value in values if value is not None]


def ultra_short_forecast_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    skipped: Counter[str] | None = None,
) -> list[WeatherValue]:
    """KMA Missing 센티널(|v| >= 900)과 범위 밖 값은 그 metric만 건너뛰고
    ``skipped``에 ``"{dataset}:{missing|invalid}:{category}"``로 센다."""
    values = (
        _forecast_value(
            row,
            location_id=location_id,
            dataset_key="kma_ultra_short_forecast",
            style=ForecastStyle.ULTRA_SHORT,
            bucket=TimelineBucket.ULTRA_SHORT,
            source_record_key=source_record_key,
            known_at=known_at,
            skipped=skipped,
        )
        for row in _rows(items, kind="forecast")
    )
    return [value for value in values if value is not None]


def short_forecast_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    skipped: Counter[str] | None = None,
) -> list[WeatherValue]:
    """KMA Missing 센티널(|v| >= 900)과 범위 밖 값은 그 metric만 건너뛰고
    ``skipped``에 ``"{dataset}:{missing|invalid}:{category}"``로 센다."""
    values = (
        _forecast_value(
            row,
            location_id=location_id,
            dataset_key="kma_short_forecast",
            style=ForecastStyle.SHORT,
            bucket=TimelineBucket.SHORT,
            source_record_key=source_record_key,
            known_at=known_at,
            skipped=skipped,
        )
        for row in _rows(items, kind="forecast")
    )
    return [value for value in values if value is not None]


_MID_LAND_PERIODS: tuple[tuple[int, str | None, int, int], ...] = (
    (3, "am", 0, 12),
    (3, "pm", 12, 24),
    (4, "am", 0, 12),
    (4, "pm", 12, 24),
    (5, "am", 0, 12),
    (5, "pm", 12, 24),
    (6, "am", 0, 12),
    (6, "pm", 12, 24),
    (7, "am", 0, 12),
    (7, "pm", 12, 24),
    (8, None, 0, 24),
    (9, None, 0, 24),
    (10, None, 0, 24),
)
_MID_TEMP_DAYS = (3, 4, 5, 6, 7, 8, 9, 10)
#: getMidTa 범위 키(2026-12 실측 ``taMin5Low`` 등)의 metric.
#: 중기 export는 증명하되 필수 구간으로 요구하지 않는다.
MID_TEMPERATURE_RANGE_METRICS = frozenset({"TMN_LOW", "TMN_HIGH", "TMX_LOW", "TMX_HIGH"})

#: 중기예보 형식 검사는 날짜별 키가 아니라 **키 묶음**(``wf*``·``rnSt*``·``taMin*``·``taMax*``)
#: 단위다. 원천이 싣는 날짜 범위는 발표 체계에 따라 바뀐다 — 2026-11-27부터 18시 1회 발표이고
#: 그 발표는 5일 뒤부터만 싣는다(2026-12-02 실측: ``wf5Am``~``wf10``, ``taMin5``~``taMin10``,
#: 3·4일 키 없음). 날짜가 줄어든 것은 형식 변경이 아니지만, 묶음 전체가 사라지면(이름 변경)
#: 값이 하나도 나오지 않으므로 형식 변경이다.
def _mid_suffixes(day: int, period: str | None) -> tuple[str, str]:
    camel = f"{day}{period.capitalize()}" if period else str(day)
    snake = f"{day}_{period}" if period else str(day)
    return camel, snake


def _mid_land_spec() -> dict[str, tuple[str, ...]]:
    weather: list[str] = []
    rain: list[str] = []
    for day, period, _start, _end in _MID_LAND_PERIODS:
        camel, snake = _mid_suffixes(day, period)
        weather += [f"wf{camel}", f"wf_{snake}"]
        rain += [f"rnSt{camel}", f"rn_st_{snake}"]
    return {"regId": ("regId", "reg_id"), "wf*": tuple(weather), "rnSt*": tuple(rain)}


def _mid_temperature_spec() -> dict[str, tuple[str, ...]]:
    low = [name for day in _MID_TEMP_DAYS for name in (f"taMin{day}", f"ta_min_{day}")]
    high = [name for day in _MID_TEMP_DAYS for name in (f"taMax{day}", f"ta_max_{day}")]
    return {"regId": ("regId", "reg_id"), "taMin*": tuple(low), "taMax*": tuple(high)}


MID_LAND_SCHEMA = _mid_land_spec()
MID_TEMPERATURE_SCHEMA = _mid_temperature_spec()
#: 기상특보 목록(getWthrWrnList) 행. 제목이 사라지면 모든 특보가 "기상특보"·advisory로,
#: 발표 시각이 사라지면 수집 시각으로 조용히 찍힌다.
WEATHER_WARNING_SCHEMA: dict[str, tuple[str, ...]] = {
    "title": ("title", "msg", "warning", "content"),
    "tmFc": ("tmFc", "tm_fc"),
    "stnId": ("stnId", "stn_id"),
    "tmSeq": ("tmSeq", "seq"),
}


def check_weather_warning_schema(items: Iterable[Any]) -> None:
    """기상특보 목록 응답 하나(발표관서 하나)의 형식 변경 검사."""
    _check_kma_schema(
        items,
        WEATHER_WARNING_SCHEMA,
        dataset_key="kma_weather_alerts",
        endpoint="WthrWrnInfoService/getWthrWrnList",
    )


def _raw_rows(items: Iterable[Any]) -> list[Mapping[str, Any]]:
    """원천 raw가 있는 행만. 속성만 있는 typed fixture는 키 존재를 판정할 수 없다."""
    return [raw for raw in (_mapping_for(item) for item in items) if raw]


def _check_kma_schema(
    items: Iterable[Any],
    spec: Mapping[str, tuple[str, ...]],
    *,
    dataset_key: str,
    endpoint: str,
    optional: frozenset[str] = frozenset(),
) -> None:
    check_schema_drift(
        _raw_rows(items),
        spec,
        provider=KMA_PROVIDER_NAME,
        dataset_key=dataset_key,
        endpoint=endpoint,
        optional=optional,
    )


def _mapping_for(item: Any) -> Mapping[str, Any]:
    raw = getattr(item, "raw", None)
    if isinstance(raw, Mapping):
        return raw
    if isinstance(item, Mapping):
        return item
    return {}


def _field(item: Any, *names: str) -> Any:
    raw = _mapping_for(item)
    for name in names:
        if name in raw:
            return raw[name]
        if hasattr(item, name):
            return getattr(item, name)
    return None


def _mid_announce(tm_fc: str) -> datetime:
    if len(tm_fc) != 12:
        raise ValueError(f"중기예보 tm_fc 형식 오류: {tm_fc!r} (YYYYMMDDHHMM 필요)")
    return datetime.strptime(tm_fc, "%Y%m%d%H%M").replace(tzinfo=KST)


def _mid_window(
    issued: datetime, day: int, start_hour: int, end_hour: int
) -> tuple[datetime, datetime]:
    midnight = issued.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight + timedelta(days=day, hours=start_hour), midnight + timedelta(
        days=day, hours=end_hour
    )


def _mid_source_key(dataset_key: str, location_id: str, item: Any, explicit: str | None) -> str:
    if explicit:
        return explicit
    raw = _mapping_for(item)
    return _derived_source_key(dataset_key, location_id, raw or {"repr": repr(item)})


def mid_land_forecast_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
) -> list[WeatherValue]:
    """``getMidLandFcst`` flat ``wf3Am``/``rnSt3Am`` 필드를 day-period로 fan-out."""
    items = list(items)
    _check_kma_schema(
        items,
        MID_LAND_SCHEMA,
        dataset_key="kma_mid_forecast",
        endpoint="MidFcstInfoService/getMidLandFcst",
    )
    values: list[WeatherValue] = []
    for item in items:
        tm_fc = str(_field(item, "tm_fc", "tmFc") or "")
        issued = _mid_announce(tm_fc)
        source_key = _mid_source_key("kma_mid_forecast", location_id, item, source_record_key)
        for day, period, start, end in _MID_LAND_PERIODS:
            camel_suffix = f"{day}{period.capitalize()}" if period else str(day)
            snake_suffix = f"{day}_{period}" if period else str(day)
            weather = _field(item, f"wf_{snake_suffix}", f"wf{camel_suffix}")
            pop = _field(item, f"rn_st_{snake_suffix}", f"rnSt{camel_suffix}")
            valid_from, valid_until = _mid_window(issued, day, start, end)
            payload = {
                "reg_id": _field(item, "reg_id", "regId"),
                "tm_fc": tm_fc,
                "day_offset": day,
                "period": period,
                "wf": weather,
                "rn_st": pop,
            }
            if weather is not None and str(weather).strip():
                values.append(
                    WeatherValue(
                        location_id=location_id,
                        provider=KMA_PROVIDER_NAME,
                        dataset_key="kma_mid_forecast",
                        weather_domain="kma_mid_forecast",
                        forecast_style=ForecastStyle.MID,
                        timeline_bucket=TimelineBucket.MID,
                        metric_key="SKY",
                        metric_name=KMA_METRIC_NAMES["SKY"],
                        source_metric_key=f"wf{camel_suffix}",
                        issued_at=issued,
                        valid_at=valid_from,
                        target_at=valid_from,
                        valid_from=valid_from,
                        valid_until=valid_until,
                        value_text=str(weather).strip(),
                        payload=payload,
                        known_at=known_at or datetime.now(KST),
                        source_record_key=source_key,
                    )
                )
            if pop is not None and str(pop).strip() != "":
                number, text = _value(str(pop), "POP")
                values.append(
                    WeatherValue(
                        location_id=location_id,
                        provider=KMA_PROVIDER_NAME,
                        dataset_key="kma_mid_forecast",
                        weather_domain="kma_mid_forecast",
                        forecast_style=ForecastStyle.MID,
                        timeline_bucket=TimelineBucket.MID,
                        metric_key="POP",
                        metric_name=KMA_METRIC_NAMES["POP"],
                        unit="%",
                        source_metric_key=f"rnSt{camel_suffix}",
                        issued_at=issued,
                        valid_at=valid_from,
                        target_at=valid_from,
                        valid_from=valid_from,
                        valid_until=valid_until,
                        value_number=number,
                        value_text=text,
                        payload=payload,
                        known_at=known_at or datetime.now(KST),
                        source_record_key=source_key,
                    )
                )
    return values


#: 범위 하한 0이 자리표시인지 가르는 기준값 거리. 기준값이 이보다 0에서 멀면 하한 0은 값이 아니다.
_MID_RANGE_ZERO_TOLERANCE = Decimal("1")


def _mid_number(item: Any, *names: str) -> Decimal | None:
    raw = _field(item, *names)
    if raw is None or str(raw).strip() == "":
        return None
    number, _ = _value(str(raw), "TMN")
    return number if number is not None and number.is_finite() else None


def _mid_valid_ranges(item: Any, day: int, *, skipped: Counter[str] | None) -> set[str]:
    """그날 범위 fact를 낼 수 있는 기준 metric(``TMN``/``TMX``) 집합."""
    triples = {
        "TMN": (
            _mid_number(item, f"ta_min_{day}_low", f"taMin{day}Low"),
            _mid_number(item, f"ta_min_{day}", f"taMin{day}"),
            _mid_number(item, f"ta_min_{day}_high", f"taMin{day}High"),
        ),
        "TMX": (
            _mid_number(item, f"ta_max_{day}_low", f"taMax{day}Low"),
            _mid_number(item, f"ta_max_{day}", f"taMax{day}"),
            _mid_number(item, f"ta_max_{day}_high", f"taMax{day}High"),
        ),
    }
    present = {
        key for key, (low, _, high) in triples.items() if low is not None or high is not None
    }
    placeholder_day = any(
        low == 0 and base is not None and abs(base) > _MID_RANGE_ZERO_TOLERANCE
        for low, base, _ in triples.values()
    )
    valid = {
        key
        for key, (low, base, high) in triples.items()
        if not placeholder_day
        and low is not None and base is not None and high is not None
        and low <= base <= high
    }
    for key in sorted(present - valid):
        if skipped is not None:
            skipped[f"kma_mid_forecast:range_placeholder:{key}"] += 1
        logger.debug("kma_mid_forecast: skipped %s range for day %s", key, day)
    return valid


def mid_temperature_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    skipped: Counter[str] | None = None,
) -> list[WeatherValue]:
    """``getMidTa``의 ``taMin3``/``taMax3``를 일별 TMN/TMX로 fan-out.

    범위 키(``taMin5Low``/``taMin5High``/``taMax5Low``/``taMax5High``)가 있으면 같은 날의
    ``TMN_LOW``/``TMN_HIGH``/``TMX_LOW``/``TMX_HIGH`` fact로 함께 낸다(없는 옛 응답은 건너뛴다).
    TMN/TMX fact 자체(payload 포함)는 바뀌지 않는다 — 같은 응답 재수집의 immutable 충돌을 피한다.
    범위는 ``low <= 기준값 <= high``이고 자리표시 0이 아닐 때만 낸다. 2026-12-02 실측에서 8~10일의
    ``Low``가 기준값과 무관하게 0이었다(예: ``taMax8Low=0, taMax8=8``). 그날 어느 한쪽이라도
    자리표시면 그날 범위 넷을 모두 건너뛰고
    ``"kma_mid_forecast:range_placeholder:{TMN|TMX}"``로 센다.
    """
    items = list(items)
    _check_kma_schema(
        items,
        MID_TEMPERATURE_SCHEMA,
        dataset_key="kma_mid_forecast",
        endpoint="MidFcstInfoService/getMidTa",
    )
    values: list[WeatherValue] = []
    for item in items:
        tm_fc = str(_field(item, "tm_fc", "tmFc") or "")
        issued = _mid_announce(tm_fc)
        source_key = _mid_source_key("kma_mid_forecast", location_id, item, source_record_key)
        for day in _MID_TEMP_DAYS:
            valid_from, valid_until = _mid_window(issued, day, 0, 24)
            ranges = _mid_valid_ranges(item, day, skipped=skipped)
            for metric, camel, snake in (
                ("TMN", f"taMin{day}", f"ta_min_{day}"),
                ("TMX", f"taMax{day}", f"ta_max_{day}"),
                ("TMN_LOW", f"taMin{day}Low", f"ta_min_{day}_low"),
                ("TMN_HIGH", f"taMin{day}High", f"ta_min_{day}_high"),
                ("TMX_LOW", f"taMax{day}Low", f"ta_max_{day}_low"),
                ("TMX_HIGH", f"taMax{day}High", f"ta_max_{day}_high"),
            ):
                if metric in MID_TEMPERATURE_RANGE_METRICS and metric[:3] not in ranges:
                    continue
                raw_value = _field(item, snake, camel)
                if raw_value is None or str(raw_value).strip() == "":
                    continue
                number, text = _value(str(raw_value), metric)
                values.append(
                    WeatherValue(
                        location_id=location_id,
                        provider=KMA_PROVIDER_NAME,
                        dataset_key="kma_mid_forecast",
                        weather_domain="kma_mid_forecast",
                        forecast_style=ForecastStyle.MID,
                        timeline_bucket=TimelineBucket.MID,
                        metric_key=metric,
                        metric_name=KMA_METRIC_NAMES[metric],
                        unit="deg_c",
                        source_metric_key=camel,
                        issued_at=issued,
                        valid_at=valid_from,
                        target_at=valid_from,
                        valid_from=valid_from,
                        valid_until=valid_until,
                        value_number=number,
                        value_text=text,
                        payload={
                            "reg_id": _field(item, "reg_id", "regId"),
                            "tm_fc": tm_fc,
                            "day_offset": day,
                            "source_metric": camel,
                            "raw_value": raw_value,
                        },
                        known_at=known_at or datetime.now(KST),
                        source_record_key=source_key,
                    )
                )
    return values


def mid_forecast_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
) -> list[WeatherValue]:
    """중기육상/기온 typed rows를 자동 식별해 정규화한다."""
    materialized = list(items)
    if not materialized:
        return []
    first = materialized[0]
    if any(_field(first, f"wf_{day}_am", f"wf{day}Am") is not None for day in range(3, 8)):
        return mid_land_forecast_to_weather_values(
            materialized,
            location_id=location_id,
            source_record_key=source_record_key,
            known_at=known_at,
        )
    return mid_temperature_to_weather_values(
        materialized,
        location_id=location_id,
        source_record_key=source_record_key,
        known_at=known_at,
    )


def _warning_issued_at(item: Any, fallback: datetime) -> datetime:
    value = _field(item, "tm_fc", "tmFc", "issue_time", "issueTime")
    text = str(value or "").strip()
    for fmt in ("%Y%m%d%H%M", "%Y%m%d%H", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=KST)
        except ValueError:
            continue
    return fallback


def _warning_valid_until(item: Any, issued: datetime) -> datetime | None:
    """Read optional end/validity timestamps exposed by service revisions."""
    value = _field(
        item,
        "valid_until",
        "validUntil",
        "end_time",
        "endTime",
        "tm_ed",
        "tmEd",
        "ed_tm",
        "edTm",
    )
    text = str(value or "").strip()
    for fmt in ("%Y%m%d%H%M", "%Y%m%d%H", "%Y-%m-%d %H:%M"):
        try:
            parsed = datetime.strptime(text, fmt).replace(tzinfo=KST)
        except ValueError:
            continue
        if parsed >= issued:
            return parsed
    return None


def _warning_severity(text: str) -> str:
    normalized = text.lower()
    if "경보" in normalized or "warning" in normalized:
        return "warning"
    if "주의" in normalized or "watch" in normalized:
        return "watch"
    return "advisory"


def weather_warning_to_weather_values(
    items: Iterable[Any],
    *,
    location_id: str,
    source_record_key: str | None = None,
    known_at: datetime | None = None,
    check_schema: bool = True,
) -> list[WeatherValue]:
    """Convert ``WthrWrnInfoService`` rows to marker-friendly alert facts.

    ``check_schema=False``는 호출부가 응답 전체로 ``check_weather_warning_schema``를 이미 했을 때다
    (행 하나씩 변환하는 수집 경로).
    """
    fetched = known_at or datetime.now(KST)
    items = list(items)
    if check_schema:
        check_weather_warning_schema(items)
    values: list[WeatherValue] = []
    for index, item in enumerate(items):
        raw = _mapping_for(item)
        # KMA's JSON/XML adapters are allowed to expose identifiers as either
        # numbers or strings.  The normalized fact payload is immutable, so
        # keep the identity fields in one representation across re-fetches;
        # otherwise the same warning can collide with an older row merely
        # because ``tmSeq`` changed from ``22`` to ``"22"``.
        station_id = _field(item, "stn_id", "stnId")
        issue_value = _field(item, "tm_fc", "tmFc")
        sequence_value = _field(item, "seq", "tmSeq")
        canonical_station = None if station_id in (None, "") else str(station_id).strip()
        canonical_issue = None if issue_value in (None, "") else str(issue_value).strip()
        canonical_sequence = (
            str(sequence_value).strip() if sequence_value not in (None, "") else str(index)
        )
        canonical_raw = dict(raw)
        for raw_name in (
            "stn_id",
            "stnId",
            "tm_fc",
            "tmFc",
            "seq",
            "tmSeq",
        ):
            if raw_name in canonical_raw and canonical_raw[raw_name] not in (None, ""):
                canonical_raw[raw_name] = str(canonical_raw[raw_name]).strip()
        issued = _warning_issued_at(item, fetched)
        title = _field(item, "title", "msg", "warning", "content", "tm_fc", "tmFc")
        text = str(title or "기상특보").strip()
        released = any(
            token in text.lower()
            for token in ("해제", "취소", "종료", "cancel", "expired")
        )
        payload = {
            "stn_id": canonical_station,
            "tm_fc": canonical_issue,
            "seq": canonical_sequence,
            "title": text,
            "alert_action": "release" if released else "active",
            "raw": canonical_raw,
        }
        # A warning response can contain several notices with the same issue
        # minute.  Facts therefore need a row-level revision key; callers can
        # still retain the response-level key in the source payload/metadata.
        source_key = _derived_source_key(
            "kma_weather_alerts",
            location_id,
            {"response_key": source_record_key, **payload},
        )
        values.append(
            WeatherValue(
                location_id=location_id,
                provider=KMA_PROVIDER_NAME,
                dataset_key="kma_weather_alerts",
                weather_domain="weather_alert",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key="ALERT",
                metric_name=KMA_METRIC_NAMES["ALERT"],
                value_text=text,
                severity=_warning_severity(text),
                issued_at=issued,
                valid_until=_warning_valid_until(item, issued),
                observed_at=issued,
                target_at=issued,
                known_at=fetched,
                payload=payload,
                source_record_key=source_key,
            )
        )
    return values
