"""공용 날씨 도메인 모델.

원본 ``kor-travel-map``의 ``WeatherValue`` 계약을 weather-only 저장소에
독립시켰다. ``forecast_style``와 ``timeline_bucket``을 분리하고, provider
원문을 payload에 보존하는 규칙은 그대로 유지한다.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

#: ``json.dumps(..., ensure_ascii=False)``가 문자열에 쓰는 escape 함수(C 구현).
_encode_json_text = json.encoder.encode_basestring

KST = timezone(timedelta(hours=9))


class ForecastStyle(StrEnum):
    NOWCAST = "nowcast"
    ULTRA_SHORT = "ultra_short"
    SHORT = "short"
    MID = "mid"
    OBSERVED = "observed"


class WeatherKind(StrEnum):
    """지도 종류. 특보는 forecast_style과 별도로 판정한다."""

    ALERT = "alert"
    NOWCAST = "nowcast"
    ULTRA_SHORT = "ultra_short"
    SHORT = "short"
    MID = "mid"
    OBSERVED = "observed"


class TimelineBucket(StrEnum):
    ULTRA_SHORT = "ultra_short"
    SHORT = "short"
    MID = "mid"


class WeatherLocation(BaseModel):
    """KMA 격자와 API 소비자용 위치 카탈로그 항목."""

    model_config = ConfigDict(extra="forbid")

    location_id: str = Field(min_length=1, max_length=120, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")
    name: str = Field(min_length=1, max_length=200)
    latitude: float = Field(ge=33.0, le=43.0)
    longitude: float = Field(ge=124.0, le=132.0)
    nx: int | None = Field(default=None, ge=1, le=300)
    ny: int | None = Field(default=None, ge=1, le=300)
    region_code: str | None = Field(default=None, max_length=32)
    enabled: bool = True
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("latitude", "longitude", mode="after")
    @classmethod
    def _database_precision(cls, value: float) -> float:
        """Normalize coordinates to the six decimals used by Numeric(9, 6).

        KMA anchors are persisted with six fractional digits.  Normalizing at
        the DTO boundary keeps a value loaded from SQLAlchemy equal to the
        original configuration, so the immutable-anchor guard does not treat
        database rounding as a coordinate mutation on every sync.
        """
        if not math.isfinite(value):
            raise ValueError("좌표는 유한한 숫자여야 합니다.")
        return float(Decimal(str(value)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP))


#: Physical bounds per metric, inclusive; ``None`` means unbounded on that side.
METRIC_VALUE_RANGES: dict[str, tuple[Decimal | None, Decimal | None]] = {
    "REH": (Decimal("0"), Decimal("100")),
    "POP": (Decimal("0"), Decimal("100")),
    "VEC": (Decimal("0"), Decimal("360")),
    "WSD": (Decimal("0"), None),
    "WSDM": (Decimal("0"), None),
    "RN1": (Decimal("0"), None),
    "PCP": (Decimal("0"), None),
    "SNO": (Decimal("0"), None),
}


def value_range_error(metric_key: str, value: Decimal | None) -> str | None:
    """Why ``value`` is impossible for ``metric_key``, or ``None`` when it is not.

    The single rule ``WeatherValue`` enforces; providers call it first to skip
    one impossible measurement instead of failing a whole response.
    """
    if value is None:
        return None
    if not value.is_finite():
        return "value_number는 유한한 숫자여야 합니다."
    # Compare at the NUMERIC(14, 4) precision WeatherValue stores.
    value = value.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    lower, upper = METRIC_VALUE_RANGES.get(metric_key, (None, None))
    if lower is not None and value < lower:
        return f"{metric_key} 값은 {lower} 이상이어야 합니다."
    if upper is not None and value > upper:
        return f"{metric_key} 값은 {upper} 이하여야 합니다."
    return None


class WeatherValue(BaseModel):
    """한 위치·metric·시각의 immutable weather fact."""

    model_config = ConfigDict(extra="forbid")

    location_id: str = Field(min_length=1, max_length=120)
    provider: str = Field(min_length=1, max_length=120)
    dataset_key: str = Field(min_length=1, max_length=160)
    weather_domain: str = Field(min_length=1, max_length=120)
    forecast_style: ForecastStyle
    timeline_bucket: TimelineBucket | None = None
    metric_key: str = Field(min_length=1, max_length=80)
    metric_name: str | None = Field(default=None, max_length=200)
    source_metric_key: str | None = Field(default=None, max_length=80)
    source_metric_name: str | None = Field(default=None, max_length=200)
    value_number: Decimal | None = None
    value_text: str | None = Field(default=None, max_length=1000)
    unit: str | None = Field(default=None, max_length=32)
    severity: str | None = Field(default=None, max_length=64)
    issued_at: datetime | None = None
    valid_at: datetime | None = None
    valid_from: datetime | None = None
    valid_until: datetime | None = None
    observed_at: datetime | None = None
    target_at: datetime | None = None
    known_at: datetime | None = None
    normalization_version: str = "kma-v1"
    payload: dict[str, Any] = Field(default_factory=dict)
    collected_at: datetime = Field(default_factory=lambda: datetime.now(KST))
    source_record_key: str | None = Field(default=None, max_length=255)

    @field_validator(
        "issued_at",
        "valid_at",
        "valid_from",
        "valid_until",
        "observed_at",
        "target_at",
        "known_at",
        "collected_at",
    )
    @classmethod
    def _aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("datetime은 timezone-aware여야 합니다.")
        return value

    @field_validator("value_number", mode="after")
    @classmethod
    def _database_value_precision(cls, value: Decimal | None) -> Decimal | None:
        """Match the NUMERIC(14, 4) storage contract before identity checks."""
        if value is None:
            return None
        if not value.is_finite():
            raise ValueError("value_number는 유한한 숫자여야 합니다.")
        return value.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)

    @model_validator(mode="after")
    def _valid_value(self) -> WeatherValue:
        if self.value_number is None and self.value_text is None:
            raise ValueError("value_number 또는 value_text 중 하나는 필요합니다.")
        if self.valid_from and self.valid_until and self.valid_until < self.valid_from:
            raise ValueError("valid_until은 valid_from보다 빠를 수 없습니다.")
        error = value_range_error(self.metric_key, self.value_number)
        if error is not None:
            raise ValueError(error)
        return self

    def identity(
        self,
    ) -> tuple[
        str,
        str,
        str,
        str,
        str,
        str,
        datetime | None,
        str | None,
    ]:
        """ADR-089 fact identity의 논리 축.

        ``issued_at``/``valid_at``/``observed_at``/``known_at``은 원천·bitemporal
        부가 시각이고, 수정 응답은 ``source_record_key``가 다른 append-only
        revision으로 보존된다. ``target_at``은 forecast/observation을 공통으로
        조회하는 canonical target 축이다.
        """
        return (
            self.location_id,
            self.provider,
            self.dataset_key,
            self.weather_domain,
            self.forecast_style.value,
            self.metric_key,
            self.target_at,
            self.source_record_key,
        )

    def identity_key(
        self,
        source_record_key: str | None = None,
        *,
        target_at: datetime | None = None,
    ) -> str:
        """immutable fact id.

        A source response key is a revision discriminator, not a temporal
        observation. Passing it explicitly lets the repository create a stable
        lineage key for legacy/custom values that omitted one.
        """
        revision_key = (
            source_record_key if source_record_key is not None else self.source_record_key
        )
        canonical_target = target_at if target_at is not None else self.target_at
        if canonical_target is not None:
            if canonical_target.tzinfo is None:
                raise ValueError("target_at은 timezone-aware여야 합니다.")
            # PostgreSQL drivers may return a different equivalent offset.
            # Hash the instant, never its presentation offset, so value_id
            # survives a DB round-trip.
            canonical_target_text = canonical_target.astimezone(UTC).isoformat()
        else:
            canonical_target_text = None
        parts = [
            self.location_id,
            self.provider,
            self.dataset_key,
            self.weather_domain,
            self.forecast_style.value,
            self.metric_key,
            canonical_target_text,
            revision_key,
        ]
        if all(part is None or type(part) is str for part in parts):
            # ``json.dumps(parts, ensure_ascii=False, separators=(",", ":"))``와 같은 문자열을 같은
            # escape 함수로 바로 잇는다(fact마다 불려 범용 encoder 호출 비용이 컸다). 값이 저장
            # 기본키라 bytes가 같아야 한다 — 시험이 대조한다.
            encoded = "[" + ",".join(
                "null" if part is None else _encode_json_text(part) for part in parts
            ) + "]"
        else:
            encoded = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
        return "wv_" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:32]


class SyncRun(BaseModel):
    """provider sync 실행 이력."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    provider: str
    dataset_key: str
    status: str
    started_at: datetime
    heartbeat_at: datetime | None = None
    finished_at: datetime | None = None
    locations_total: int = 0
    grids_fetched: int = 0
    mid_groups_fetched: int = 0
    requests_fetched: int = 0
    values_loaded: int = 0
    error: str | None = None


class PurgeReport(BaseModel):
    """What one retention run removed."""

    model_config = ConfigDict(extra="forbid")

    cutoff: datetime
    #: Forward partitions this run created.
    partitions_created: tuple[str, ...] = ()
    #: Names rather than a count: which day went is the useful fact when a run
    #: drops nothing, and a zero says nothing about whether that was correct.
    partitions_dropped: tuple[str, ...] = ()
    #: 오래된 known_at에도 최근6시간/미래 단기예보가 있어 보존한 partition.
    partitions_retained_short_forecast: tuple[str, ...] = ()
    #: Forward days whose creation lost its lock race every attempt; the next
    #: run tries again, and ``forward_partition_days`` says how much slack is left.
    partitions_not_created: tuple[str, ...] = ()
    #: Expired days whose detach or drop lost its lock race every attempt;
    #: the next run tries again.  One night's miss is not a failure.
    partitions_deferred: tuple[str, ...] = ()
    #: Deferred days that an earlier run had missed too -- tried and lost, or
    #: skipped by the circuit breaker: the second miss in a row, which is what
    #: makes a run partial or failed.  A night the job did not run, or a day
    #: held back behind a waiting drop, is not a miss.
    partitions_overdue: tuple[str, ...] = ()
    #: Missed days whose deferral mark (a table comment) kept losing its lock
    #: race.  The next run is handed this list (``prior_unmarked``) so their
    #: second miss is still overdue.
    partitions_unmarked: tuple[str, ...] = ()
    #: The run stopped trying after consecutive deferred steps of one kind
    #: (forward creation, or detach/drop -- a circuit breaker each); whatever
    #: was left is reported as deferred / not created.
    partition_ddl_stopped: bool = False
    #: 끝내 진 detach/drop마다 한 줄: ``"<partition>: <sqlstate> | <진 문장> | <차단자 종류>"``.
    #: 2026-12-03·04 odroid의 연기는 이유 없이 이름만 남아 서버 log를 뒤져야 했다.
    partition_ddl_losses: tuple[str, ...] = ()
    #: The projection's foreign key is still ``NOT VALID`` after this run (new
    #: rows are checked; old ones are validated by the next run).
    foreign_key_validation_deferred: bool = False
    #: Current-value pointers into the dropped days.  A location that stops
    #: reporting loses its current value once its last reading ages out.
    pointers_deleted: int = 0
    #: 포인터 정리 batch가 재시도 끝에도 lock/문장 상한에 져 끝내지 못했다. 이번 실행은 만료
    #: 일자를 떼지 않고(``partitions_deferred``) 다음 실행에 맡긴다.
    pointers_deferred: bool = False
    sources_deleted: int = 0
    #: 원천 기록 정리 batch가 재시도 끝에도 져서 나머지를 다음 실행에 맡겼다.
    sources_deferred: bool = False
    #: 이번 실행의 원천 정리가 읽은 후보(``fetched_at < cutoff``) 수. run에 연결된 원천은 지우지
    #: 않으므로 지운 수보다 훨씬 클 수 있다.
    sources_scanned: int = 0
    #: 원천 정리가 시간 예산이나 연기로 멈춘 keyset 위치. 다음 실행이 이 키 뒤부터 이어 읽는다
    #: (Dagster asset이 실행 기록으로 넘긴다). None이면 끝까지 읽었거나 첫 batch에서 연기돼
    #: 다음 실행이 처음부터 읽는다.
    sources_resume_after: str | None = None
    alert_events_deleted: int = 0
    #: Rows that landed outside every dated partition, so retention will never
    #: reach them.  Non-zero means a partition was missing when something
    #: inserted -- silent growth is exactly what partitioning was meant to end.
    rows_outside_any_partition: int = 0
    #: DEFAULT's validated floor (``known_at < floor``).  ``None`` means DEFAULT
    #: holds rows and has no floor, so no forward partition could be created
    #: without scanning it -- run ``scripts/weather_values_forward_partitions.py``.
    default_floor: datetime | None = None
    #: Whole days of dated partitions ahead of today.  At 0 tomorrow's facts
    #: have nowhere to go; ``None`` means there is no dated partition at all.
    forward_partition_days: int | None = None


def kst_now() -> datetime:
    return datetime.now(KST)
