"""성공한 단일 원천의 불변 artifact를 독립 head로 승격한다.

원천 current를 다시 읽지 않는다. 기존 bytes를 참조하며 공개 API/GC 활성화는 별도다.
"""

from __future__ import annotations

import hashlib
import json
import threading
from collections import Counter, OrderedDict
from collections.abc import Callable, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from typing import Any, Literal
from uuid import uuid4

from kortravelcommon.snapshot_shrink import check_snapshot_shrink
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import (
    JSON,
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    func,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import insert

from .export_artifacts import (
    MAX_CHUNK_POINTS,
    ExportArtifactError,
    ExportArtifactStore,
    canonical_export_number,
)
from .export_lifecycle import ExportLifecycle, _current_owners
from .export_page_liveness import register_page_liveness
from .export_receipts import (
    ATTEMPTS_FILLFACTOR,
    ExportAttempt,
    create_export_attempt,
    source_scope_key,
)
from .models import KST, WeatherValue

NOWCAST_REQUIRED_CATEGORIES = frozenset({"T1H", "RN1", "UUU", "VVV", "REH", "PTY", "VEC", "WSD"})

MAX_PROMOTION_CHUNKS = 64
MAX_PROMOTION_BYTES = 128 * 1024 * 1024
MAX_FORECAST_POINTS = 100_000

_NON_SEMANTIC_POINT_FIELDS = {
    "value_id", "source_record_key", "known_at", "collected_at",
    "payload", "observation_evidence",
}


#: ``json.dumps(..., ensure_ascii=False)``가 문자열에 쓰는 escape 함수(C 구현).
_encode_text = json.encoder.encode_basestring


def _flat_json_text(value: Any) -> str | None:
    """문자열·None만 담은 평평한 dict(문자열 key)·list·tuple의 ``_digest`` JSON. 그 밖이면 None.

    ``json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=False)``와 같은 문자열을 같은
    escape 함수로 바로 잇는다(key 정렬도 같다). semantic point·logical key가 이 모양이고 단기예보
    run과 승격 한 번에 수십만 번 불린다 — 범용 encoder의 호출 비용을 없앤다.
    """
    if type(value) is dict:
        parts = []
        for key, item in sorted(value.items()):
            if type(key) is not str:
                return None
            if item is None:
                parts.append(_encode_text(key) + ":null")
            elif type(item) is str:
                parts.append(_encode_text(key) + ":" + _encode_text(item))
            else:
                return None
        return "{" + ",".join(parts) + "}"
    if type(value) is list or type(value) is tuple:
        parts = []
        for item in value:
            if item is None:
                parts.append("null")
            elif type(item) is str:
                parts.append(_encode_text(item))
            else:
                return None
        return "[" + ",".join(parts) + "]"
    return None


def _digest(value: Any) -> str:
    text = _flat_json_text(value)
    if text is None:
        text = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
            default=str,
        )
    return hashlib.sha256(text.encode()).hexdigest()


#: 한 freeze가 같은 descriptor의 namespace를 여러 번 묻는다(2026-11-02 운영 실측: 외부 예보 첫
#: 페이지 하나에 descriptor 약 780개, namespace 계산 6,081번·3.5초). descriptor는 frozen이라 필드
#: 값이 같으면 namespace도 같다. 그래서 필드 값(hash·eq)을 key로 기억한다.
#: ``model_copy(update=…)``로 만든 descriptor는 필드가 달라 key도 달라진다.
_NAMESPACE_CACHE_SIZE = 65_536


@lru_cache(maxsize=_NAMESPACE_CACHE_SIZE)
def _cached_namespace(descriptor: BaseModel) -> str:
    return _digest(descriptor.model_dump(mode="json"))


def descriptor_namespace(descriptor: BaseModel) -> str:
    """frozen scope descriptor의 head namespace(정규 JSON의 sha256)."""
    try:
        return _cached_namespace(descriptor)
    except TypeError:
        # hash할 수 없는 필드 값이 있으면 기억하지 않고 계산한다(결과는 같다).
        return _digest(descriptor.model_dump(mode="json"))


def _utc_isoformat(at: datetime) -> str:
    if at.tzinfo is None or at.utcoffset() is None:
        raise ExportArtifactError("semantic point 시각에는 timezone이 필요합니다.")
    return at.astimezone(UTC).isoformat()


@lru_cache(maxsize=4096)
def _utc_isoformat_text(value: str) -> str:
    """ISO 문자열 시각 → UTC ISO 문자열. 한 원천의 point들은 발표·대상 시각이 되풀이되어(단기예보
    격자 하나에 약 900 point, 서로 다른 시각은 수십 개) 결과를 기억한다. 오류는 기억하지 않는다."""
    return _utc_isoformat(datetime.fromisoformat(value))


@lru_cache(maxsize=65_536)
def _canonical_number_text(value: str) -> str:
    """정규 수 표현. 한 원천의 값은 몇십 가지가 되풀이된다. 잘못된 수의 오류는 기억하지 않는다."""
    return canonical_export_number(Decimal(value))


_LOGICAL_KEY_FIELDS = (
    "location_id", "provider", "dataset_key", "weather_domain", "forecast_style", "metric_key",
    "target_at",
)


def _logical_key(point: Mapping[str, Any]) -> tuple[str | None, ...] | str:
    """한 snapshot 안에서 point 하나를 가리키는 값.

    문자열과 None뿐이면 값 묶음 그대로 견준다. 두 묶음이 같은 것과 그 JSON이 같은 것은 같은 뜻이라
    hash를 셈하지 않는다. 다른 형이 섞이면 ``1 == True``처럼 JSON과 판정이 갈리므로 예전처럼
    digest로 견준다.
    """
    key = tuple(map(point.get, _LOGICAL_KEY_FIELDS))
    if all(item is None or type(item) is str for item in key):
        return key
    return _digest(list(key))


def semantic_point_digest(point: Mapping[str, Any]) -> str:
    result = {
        k: v
        for k, v in point.items()
        if k not in _NON_SEMANTIC_POINT_FIELDS
    }
    if result.get("value_number") is not None:
        result["value_number"] = _canonical_number_text(str(result["value_number"]))
    for key in ("issued_at", "valid_at", "valid_from", "valid_until", "observed_at", "target_at"):
        if result.get(key) is not None:
            value = result[key]
            result[key] = (
                _utc_isoformat_text(value) if isinstance(value, str) else _utc_isoformat(value)
            )
    return _digest(result)


#: ``bind_kma_response``가 원천 전체(선언한 위치 모두)를 정규화해 얻은 semantic point digest 집합을
#: ``(attempt_id, normalization_digest)``로 기억한다. 같은 프로세스의 capture 검증
#: (``validate_head_capture``)이 원천을 다시 정규화하지 않고 이 집합과 대조한다. key의 digest는
#: 집합을 만든 목록의 ``_digest(sorted(...))``라 승격 계획(plan)의 ``normalization_digest``와 같을
#: 때만 찾아진다 — 계획이 확정한 바로 그 집합이다. 없으면(다른 프로세스·밀려남) 전처럼
#: 다시 계산한다.
#: 기억하는 digest 수의 합 상한(entry 수가 아니라 point 수). digest 하나는 64자 str(약 113 B)과
#: frozenset 칸이라 약 2만 개에 3~4 MB다. 단기예보 격자 하나는 약 900~3,600 point다(위치 1~4곳).
#: 상한보다 큰 집합 하나는 기억하지 않는다(검증이 다시 정규화한다).
_EXPECTED_POINTS_MAX_DIGESTS = 20_000
_expected_points: OrderedDict[tuple[str, str], frozenset[str]] = OrderedDict()
_expected_points_size = [0]
_expected_points_lock = threading.Lock()


def _remember_expected_points(attempt_id: str, normalization_digest: str, expected) -> None:
    points = frozenset(expected)
    if len(points) > _EXPECTED_POINTS_MAX_DIGESTS:
        return
    key = (attempt_id, normalization_digest)
    with _expected_points_lock:
        previous = _expected_points.pop(key, None)
        if previous is not None:
            _expected_points_size[0] -= len(previous)
        _expected_points[key] = points
        _expected_points_size[0] += len(points)
        while _expected_points_size[0] > _EXPECTED_POINTS_MAX_DIGESTS:
            _, evicted = _expected_points.popitem(last=False)
            _expected_points_size[0] -= len(evicted)


def _forget_expected_points() -> None:
    with _expected_points_lock:
        _expected_points.clear()
        _expected_points_size[0] = 0


def _recall_expected_points(attempt_id: str, normalization_digest: str | None):
    if normalization_digest is None:
        return None
    with _expected_points_lock:
        return _expected_points.get((attempt_id, normalization_digest))


#: semantic digest에 들어가는 ``WeatherValue`` 필드(선언 순서). 시각 필드는 UTC ISO 문자열이 된다.
_SEMANTIC_VALUE_FIELDS = tuple(
    name for name in WeatherValue.model_fields if name not in _NON_SEMANTIC_POINT_FIELDS
)
_SEMANTIC_TIME_FIELDS = frozenset(
    {"issued_at", "valid_at", "valid_from", "valid_until", "observed_at", "target_at"}
)
#: (필드, 정규 JSON key 머리) — ``sort_keys``와 같은 순서.
_SEMANTIC_SORTED_PREFIXES = tuple(
    (name, _encode_text(name) + ":") for name in sorted(_SEMANTIC_VALUE_FIELDS)
)


@lru_cache(maxsize=4096)
def _utc_isoformat_cached(at: datetime, offset: timedelta | None) -> str:
    return _utc_isoformat(at)


def _utc_isoformat_instant(at: datetime) -> str:
    """aware 시각 → UTC ISO 문자열. 한 원천의 point들은 발표·대상 시각이 되풀이되어 결과를 기억한다.

    key에 ``utcoffset()``을 함께 둔다. 같은 tzinfo의 두 시각은 ``==``·hash가 벽시계로 비교되고
    ``fold``를 무시하므로(DST가 끝나는 한 시간의 fold=0/1), 시각만 key로 쓰면 다른 순간이 같은
    결과를 받는다. offset이 같으면 벽시계가 같은 두 시각은 같은 순간이다. 오류는 기억하지 않는다.
    """
    return _utc_isoformat_cached(at, at.utcoffset())


def _semantic_model_point_digest(point: BaseModel) -> str:
    """정규 WeatherValue만 선제 제외하고 다른 모델은 emitted key 의미를 보존한다.

    ``WeatherValue``는 ``model_dump(mode="json")`` → ``semantic_point_digest``와 **같은 digest**를
    속성에서 바로 만든다. JSON 직렬화한 시각 문자열을 다시 해석하고 Decimal을 문자열로 돌렸다
    되읽는 왕복을 하지 않는다(단기예보 run 한 번에 약 74만 번 — bind와 capture 검증). 필드는
    문자열·None·Enum·Decimal·aware datetime뿐이다(시험이 두 경로의 digest를 대조한다).
    """
    if type(point) is not WeatherValue:
        return semantic_point_digest(point.model_dump(mode="json"))
    fields = point.__dict__
    result: dict[str, Any] = {}
    parts = []
    flat = True
    # key 정렬 순서로 돌며 ``_flat_json_text``와 같은 문자열을 바로 잇는다(dict 정렬을 건너뛴다).
    for name, prefix in _SEMANTIC_SORTED_PREFIXES:
        value = fields[name]
        if value is None:
            parts.append(prefix + "null")
        else:
            if name in _SEMANTIC_TIME_FIELDS:
                value = _utc_isoformat_instant(value)
            elif name == "value_number":
                value = canonical_export_number(
                    value if type(value) is Decimal else Decimal(str(value))
                )
            elif isinstance(value, Enum):
                value = value.value
            if type(value) is str:
                parts.append(prefix + _encode_text(value))
            else:
                flat = False
        result[name] = value
    if not flat:
        return _digest(result)
    return hashlib.sha256(("{" + ",".join(parts) + "}").encode()).hexdigest()


class ScopeDescriptor(BaseModel):
    """수집 전에 고정하는 해석 정책. 정책 변경은 별도 head namespace다."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    provider: Literal["python-kma-api"] = "python-kma-api"
    dataset_key: Literal[
        "kma_ultra_short_nowcast", "kma_ultra_short_forecast", "kma_short_forecast"
    ] = "kma_ultra_short_nowcast"
    entity_type: str = Field(min_length=1, max_length=120)
    entity_id: str = Field(min_length=1, max_length=240)
    forecast_style: Literal["nowcast", "ultra_short", "short"] = "nowcast"
    nx: int = Field(ge=1, le=300)
    ny: int = Field(ge=1, le=300)
    location_ids: tuple[str, ...] = Field(min_length=1, max_length=1000)
    normalizer_revision: str = Field(min_length=1, max_length=64)
    winner_policy_revision: str = Field(min_length=1, max_length=64)
    coverage_contract: Literal[
        "kma-grid-nonempty-v1", "kma-grid-nowcast-v1", "kma-grid-forecast-v1"
    ] = "kma-grid-nonempty-v1"

    @model_validator(mode="after")
    def _canonical_selection(self):
        styles = {
            "kma_ultra_short_nowcast": "nowcast",
            "kma_ultra_short_forecast": "ultra_short",
            "kma_short_forecast": "short",
        }
        if styles[self.dataset_key] != self.forecast_style:
            raise ValueError("KMA dataset과 forecast style이 다릅니다.")
        if (self.coverage_contract == "kma-grid-forecast-v1") != (self.forecast_style != "nowcast"):
            raise ValueError("예보는 전용 coverage 계약이 필요합니다.")
        if self.forecast_style != "nowcast" and len(self.location_ids) > 50:
            raise ValueError("예보 공개 원천은 한 번에 50개 위치까지 허용합니다.")
        if tuple(sorted(set(self.location_ids))) != self.location_ids:
            raise ValueError("선택 location은 중복 없는 정렬 목록이어야 합니다.")
        if any(not key or len(key) > 120 for key in self.location_ids):
            raise ValueError("선택 location 식별자가 올바르지 않습니다.")
        return self

    @property
    def source_scope(self) -> str:
        return source_scope_key(self.provider, self.dataset_key, self.entity_type, self.entity_id)

    @property
    def namespace(self) -> str:
        return descriptor_namespace(self)


def parse_scope_descriptor(value):
    if value.get("coverage_contract") == "kma-mid-region-v1":
        from .export_mid import MidScopeDescriptor

        return MidScopeDescriptor.model_validate(value)
    if value.get("provider", "python-kma-api") == "python-kma-api":
        return ScopeDescriptor.model_validate(value)
    if value.get("coverage_contract") == "sdk-location-v1":
        from .export_sdk import SdkScopeDescriptor

        return SdkScopeDescriptor.model_validate(value)
    from .export_external import RetrievalScopeDescriptor

    return RetrievalScopeDescriptor.model_validate(value)


def export_head_tables(metadata: MetaData) -> tuple[Table, Table, Table, Table, Table]:
    names = (
        "weather_export_scope_plans",
        "weather_export_generations",
        "weather_export_heads",
        "weather_export_generation_chunks",
        "weather_export_pending_refs",
    )
    if names[0] in metadata.tables:
        register_page_liveness(metadata, [metadata.tables[name] for name in names[:3]])
        return tuple(metadata.tables[name] for name in names)
    plans = Table(
        names[0],
        metadata,
        Column("attempt_id", String(36), primary_key=True),
        Column("source_scope", String(64), nullable=False),
        Column("namespace", String(64), nullable=False),
        Column("descriptor", JSON, nullable=False),
        Column("bound_at", DateTime(timezone=True), nullable=False),
        Column("data_revision_at", DateTime(timezone=True)),
        Column("source_input_digest", String(64)),
        Column("source_collected_at", DateTime(timezone=True)),
        Column("expected_point_count", Integer),
        Column("normalization_digest", String(64)),
        Column("normalization_evidence", JSON),
        # 선언(INSERT) 뒤 응답 bind가 한 번 UPDATE한다(색인 열 없음). 새 판이 같은 page에 들어갈
        # 자리를 남긴다(HOT, migration 0057).
        postgresql_with={"fillfactor": ATTEMPTS_FILLFACTOR},
    )
    generations = Table(
        names[1],
        metadata,
        Column("generation_id", String(36), primary_key=True),
        # run/attempt 이력 정리가 공개 성공 증거를 cascade 삭제하면 안 된다.
        Column("attempt_id", String(36), nullable=False, unique=True),
        Column("owner_id", String(36), nullable=False),
        Column("seal_digest", String(64), nullable=False),
        Column("namespace", String(64), nullable=False, index=True),
        Column("parent_generation_id", String(36)),
        Column("data_revision_at", DateTime(timezone=True), nullable=False),
        Column("source_collected_at", DateTime(timezone=True), nullable=False),
        Column("content_digest", String(64), nullable=False),
        Column("point_count", Integer, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        CheckConstraint("point_count > 0", name="ck_weather_generation_nonempty"),
        Index("ix_weather_export_generations_publication", "created_at", "generation_id"),
    )
    heads = Table(
        names[2],
        metadata,
        Column("namespace", String(64), primary_key=True),
        Column("source_scope", String(64), nullable=False, index=True),
        Column(
            "generation_id", String(36), ForeignKey(names[1] + ".generation_id"),
            nullable=False, index=True,
        ),
        Column("version", BigInteger, nullable=False),
        Column("data_revision_at", DateTime(timezone=True), nullable=False),
        Column("content_digest", String(64), nullable=False),
        Column("source_collected_at", DateTime(timezone=True), nullable=False),
        CheckConstraint("version > 0", name="ck_weather_head_version"),
    )
    chunks = Table(
        names[3],
        metadata,
        Column(
            "generation_id", String(36), ForeignKey(names[1] + ".generation_id"), primary_key=True
        ),
        Column("ordinal", Integer, primary_key=True),
        Column("artifact_digest", String(64), nullable=False, index=True),
        Column("byte_count", Integer, nullable=False),
        Column("point_count", Integer, nullable=False),
        Column("location_ids", JSON),
        UniqueConstraint("generation_id", "artifact_digest", name="uq_weather_generation_artifact"),
    )
    pins = Table(
        names[4],
        metadata,
        Column("attempt_id", String(36), primary_key=True),
        Column("chunk_key", String(64), primary_key=True),
        Column("artifact_digest", String(64), nullable=False, index=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    Table(
        "weather_export_publication_clock",
        metadata,
        Column("clock_id", Integer, primary_key=True),
        Column("published_at", DateTime(timezone=True), nullable=False),
    )
    register_page_liveness(metadata, [plans, generations, heads])
    return plans, generations, heads, chunks, pins


def source_input_digest(record: Mapping[str, Any]) -> str:
    return _digest(
        [
            record[k]
            for k in (
                "provider",
                "dataset_key",
                "source_entity_type",
                "source_entity_id",
                "payload",
            )
        ]
    )


def _normalize(descriptor, record, locations, *, skipped=None):
    """기존 normalizer만 사용하며 한 위치의 값만 메모리에 유지한다."""
    from .export_mid import MidScopeDescriptor, normalize_mid_source

    if isinstance(descriptor, MidScopeDescriptor):
        # 검증도 한 위치씩 순회하도록 공개 pure replay의 iterator 계약을 따른다.
        narrowed = descriptor.model_copy(update={"location_ids": tuple(sorted(locations))})
        yield from normalize_mid_source(narrowed, record)
        return
    if not isinstance(descriptor, ScopeDescriptor):
        from .export_sdk import SdkScopeDescriptor, normalize_sdk_source

        if isinstance(descriptor, SdkScopeDescriptor):
            yield from normalize_sdk_source(descriptor, record)
            return
        from .export_external import normalize_external_source

        yield from normalize_external_source(descriptor, record)
        return
    from .providers.kma import (
        short_forecast_to_weather_values,
        ultra_short_forecast_to_weather_values,
        ultra_short_nowcast_to_weather_values,
    )

    normalizer = {
        "nowcast": ultra_short_nowcast_to_weather_values,
        "ultra_short": ultra_short_forecast_to_weather_values,
        "short": short_forecast_to_weather_values,
    }[descriptor.forecast_style]
    template = None
    skipped_per_location = None
    for location in locations:
        if template is None:
            # 첫 위치만 정규화한다. 빈 template도 완결된 결과이며 다시 해석하지 않는다.
            before = skipped.copy() if skipped is not None else None
            template = normalizer(
                record["payload"]["rows"],
                location_id=location,
                source_record_key=record["source_record_key"],
                known_at=record["fetched_at"],
                skipped=skipped,
            )
            if skipped is not None:
                skipped_per_location = skipped - before
        elif skipped is not None:
            # 빈 결과·결측·범위 오류도 기존처럼 소비된 위치 수만큼 집계한다.
            skipped.update(skipped_per_location)
        # collector와 같은 위치 복제를 사용하며 전체 fanout 목록은 만들지 않는다.
        yield from (value.model_copy(update={"location_id": location}) for value in template)


def _announced_kma_base(dataset_key, meta, rows) -> tuple[str, str]:
    """rows가 함께 밝힌 발표 base를 revision으로 묶는다. 요청 base와의 대응도 증명한다.

    모든 row는 같은 baseDate/baseTime이어야 한다. 그 값은 SDK가 요청한 base와 같아야 하며,
    초단기예보만 예외로 KMA가 HH30 요청에 같은 날짜·시각의 HH00을 발표 base로 돌려주는
    대응을 허용한다(운영 실측 2026-10-27: 요청 0730, 모든 row baseTime 0700).
    """
    announced = {(str(r.get("baseDate")), str(r.get("baseTime"))) for r in rows}
    if len(announced) != 1:
        raise ExportArtifactError("KMA 원천 rows의 발표 base가 하나가 아닙니다.")
    ((base_date, base_time),) = announced
    requested_date, requested_time = str(meta["base_date"]), str(meta["base_time"])
    if (base_date, base_time) == (requested_date, requested_time):
        return base_date, base_time
    if (
        dataset_key == "kma_ultra_short_forecast"
        and base_date == requested_date
        and len(requested_time) == 4
        and requested_time.isdigit()
        and requested_time.endswith("30")
        and base_time == requested_time[:2] + "00"
    ):
        return base_date, base_time
    raise ExportArtifactError("KMA 원천의 발표 base가 metadata와 다릅니다.")


#: KMA 단기예보가 1시간 간격으로 공개하는 마지막 정시(발표일 0시 기준 일수). 2024-11-28
#: 기간 확대 뒤 02~14시 발표는 D+3 0시(모레 24시), 17~23시 발표는 D+4 0시(글피 24시)까지
#: 1시간 간격이고 그 뒤 하루는 3시간 간격이다(운영 실측: 2026-10-26 08시 64개·20시 76개,
#: 2026-10-27 05시 67개의 1시간 간격 정시 뒤 3시간 간격 8개).
_SHORT_HOURLY_DAYS = {False: 3, True: 4}
_SHORT_LATE_BASE_HOUR = 17


def _short_hourly_slots(revision: datetime) -> int:
    """그 발표 base가 1시간 간격으로 공개하는 정시 수. 첫 예보 정시와 마지막 정시를 포함한다."""
    base = revision.astimezone(KST)
    days = _SHORT_HOURLY_DAYS[base.hour >= _SHORT_LATE_BASE_HOUR]
    end = base.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=days)
    first = base.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    return int((end - first).total_seconds() // 3600) + 1


@lru_cache(maxsize=4096)
def _kma_target_utc(date_text: str, time_text: str) -> datetime:
    """SDK ``parse_kma_datetime``의 UTC 결과(불변). 한 응답의 row마다 같은 대상 시각이 되풀이되어
    (단기예보 격자 하나에 약 900 row, 서로 다른 값은 수십 개) ``strptime``을 다시 하지 않는다.
    형식 오류는 기억하지 않고 매번 올린다."""
    from kma.time_utils import parse_kma_datetime

    return parse_kma_datetime(date_text, time_text).astimezone(UTC)


def _forecast_coverage(descriptor, rows, revision):
    """public pagination에 더해 최소 예보 시간대/필수 category를 확인한다.

    발표 시각 선택과 grid 계산은 SDK에 맡긴다. 확장 기간의 3시간 간격과
    정성형 강수/적설을 1시간 숫자로 재해석하지 않는다. 단기예보는 그 발표 base가
    1시간 간격으로 공개하는 구간 전체가 연속·완결이어야 한다(고정 72시간이 아니다).
    """
    groups = {}
    for row in rows:
        at = _kma_target_utc(str(row["fcstDate"]), str(row["fcstTime"]))
        if at <= revision:
            raise ExportArtifactError("예보 대상 시각이 발표 이후가 아닙니다.")
        groups.setdefault(at, set()).add(str(row["category"]))
    _require_forecast_hours(descriptor, groups, revision)


def _require_forecast_hours(descriptor, groups, revision):
    required = (
        {"T1H", "RN1", "REH", "PTY", "SKY", "VEC", "WSD"}
        if descriptor.forecast_style == "ultra_short"
        else {"TMP", "PCP", "REH", "PTY", "POP", "SKY", "VEC", "WSD"}
    )
    minimum = 6 if descriptor.forecast_style == "ultra_short" else _short_hourly_slots(revision)
    complete = sorted(at for at, categories in groups.items() if required.issubset(categories))
    # metadata의 SDK 선택 base를 그대로 사용한다. 이미 선택된 회차의 첫 예보
    # 정시를 묶는 검사이며 발표 회차 선택/지연시간 계산을 재구현하지 않는다.
    first_target = revision.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    if (
        not complete
        or complete[0] != first_target
        or len(complete) < minimum
        or any(
            (right - left).total_seconds() != 3600
            for left, right in zip(complete[:minimum], complete[1:minimum], strict=False)
        )
    ):
        raise ExportArtifactError("예보의 최소 연속 시간대·필수 category 증거가 없습니다.")


def validate_head_capture(session, metadata, attempt, records, values, observed) -> None:
    """3B를 선택한 capture만 추가 검증한다. 기존 receipt 계약은 보존한다."""
    plans, *_ = export_head_tables(metadata)
    plan = (
        session.execute(
            select(plans).where(
                plans.c.attempt_id == attempt.attempt_id,
            )
        )
        .mappings()
        .one_or_none()
    )
    if plan is None:
        return
    descriptor = parse_scope_descriptor(plan["descriptor"])
    if (
        plan["data_revision_at"] is None
        or len(records) != 1
        or source_input_digest(records[0]) != plan["source_input_digest"]
        or plan["source_collected_at"] is None
        or records[0].get("fetched_at") != plan["source_collected_at"]
        or observed != {str(records[0]["source_record_key"]): plan["source_collected_at"]}
        or any(
            v.provider != descriptor.provider
            or v.dataset_key != descriptor.dataset_key
            or v.forecast_style.value != descriptor.forecast_style
            or v.location_id not in descriptor.location_ids
            or v.weather_domain
            != (
                descriptor.dataset_key if descriptor.provider == "python-kma-api"
                else getattr(descriptor, "weather_domain", "weather")
            )
            or v.normalization_version != (
                "kma-v1" if descriptor.coverage_contract == "kma-mid-region-v1"
                else descriptor.normalizer_revision
            )
            or (descriptor.forecast_style == "nowcast" and v.target_at != plan["data_revision_at"])
            for v in values
        )
    ):
        raise ExportArtifactError("승격 계획의 원천·정책과 실제 capture가 다릅니다.")
    if descriptor.forecast_style != "nowcast":
        # 위치별 bounded capture를 허용한다. 빠진 위치/metric, 중복 chunk는 승격 시
        # 전체 정규화 digest와 대조하므로 부분 성공 head가 될 수 없다.
        wanted = {_semantic_model_point_digest(v) for v in values}
        if not wanted or len(wanted) != len(values):
            raise ExportArtifactError("예보 capture가 원천 normalizer 결과와 다릅니다.")
        # bind가 같은 원천(위 source_input_digest 대조)을 선언 위치 전부로 정규화한 집합이다.
        # point digest는 location을 포함하고 capture 위치는 선언 위치의 부분집합이라, capture
        # 위치만 다시 정규화한 집합과의 포함 관계가 같다.
        expected = (
            _recall_expected_points(attempt.attempt_id, plan.get("normalization_digest"))
            if isinstance(descriptor, ScopeDescriptor) else None
        )
        if expected is None:
            expected = {
                _semantic_model_point_digest(v)
                for v in _normalize(
                    descriptor, records[0], sorted({v.location_id for v in values}),
                )
            }
        if not wanted.issubset(expected):
            raise ExportArtifactError("예보 capture가 원천 normalizer 결과와 다릅니다.")
        return
    if (
        len(values) != plan["expected_point_count"]
        or _digest(sorted(_semantic_model_point_digest(v) for v in values))
        != plan["normalization_digest"]
    ):
        raise ExportArtifactError("공개 normalizer가 검증한 전체 point와 capture가 다릅니다.")


def seal_head_plan(session, metadata, attempt_id):
    plans, *_ = export_head_tables(metadata)
    row = (
        session.execute(select(plans).where(plans.c.attempt_id == attempt_id))
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    if (
        row["data_revision_at"] is None
        or row["source_input_digest"] is None
        or row["source_collected_at"] is None
    ):
        raise ExportArtifactError("원천 publication 계획이 완결되지 않았습니다.")
    return {k: v.isoformat() if isinstance(v, datetime) else v for k, v in row.items()}


class ExportHeads:
    def __init__(self, repository):
        self.lifecycle = ExportLifecycle(repository)
        self.repository = repository
        self.metadata = self.lifecycle.metadata
        self.plans, self.generations, self.heads, self.refs, self.pins = export_head_tables(
            self.metadata
        )

    @contextmanager
    def _transaction(self):
        with self.lifecycle._transaction() as session:
            session.execute(text("SET LOCAL statement_timeout = '5s'"))
            yield session

    def declare(self, identity: ExportAttempt, descriptor) -> None:
        """실제 요청 전에 선언한다. 응답을 본 뒤 새 ownership을 붙이지 않는다."""
        with self._transaction() as session:
            run, attempt = self.lifecycle._locked(session, identity)
            _current_owners(session, self.metadata, attempt)
            if (
                run["status"] != "running"
                or attempt["status"] != "preparing"
                or (attempt["planned_sources"] != [descriptor.source_scope])
            ):
                raise ExportArtifactError("단일 source의 진행 중 계획만 선언할 수 있습니다.")
            existing = (
                session.execute(
                    select(self.plans).where(
                        self.plans.c.attempt_id == identity.attempt_id,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if existing is not None:
                if existing["descriptor"] != descriptor.model_dump(mode="json"):
                    raise ExportArtifactError("원천 해석 정책은 변경할 수 없습니다.")
                return
            if (
                session.scalar(
                    select(self.lifecycle.expected.c.chunk_key)
                    .where(
                        self.lifecycle.expected.c.attempt_id == identity.attempt_id,
                    )
                    .limit(1)
                )
                is not None
            ):
                raise ExportArtifactError("응답 계획 전에 descriptor를 선언해야 합니다.")
            self._insert_plan(session, identity, descriptor)

    def begin_declared(self, *, run_id: str, descriptor, execution_mode) -> ExportAttempt:
        """attempt 생성·scope 예약(``claim``)·선언(``declare``)을 한 transaction으로 한다.

        세 단계를 따로 commit하던 것과 같은 검사·기록이다. 같은 transaction에서 방금 만든
        attempt라 ``claim``·``declare``가 다시 확인하던 것(진행 중 run·preparing·receipt/계획
        없음·planned source 하나·방금 올린 owner epoch)은 이미 참이다. run 행은
        ``create_export_attempt``가, owner 행은 upsert가 commit까지 잠근다. 어느 단계가
        실패하면 셋 다 rollback되어 attempt도 owner epoch 변경도 남지 않는다.
        """
        with self._transaction() as session:
            identity = create_export_attempt(
                session,
                metadata=self.metadata,
                run_id=run_id,
                scope_key=descriptor.namespace,
                planned_sources=[descriptor.source_scope],
                execution_mode=execution_mode,
                orchestrator_run_id=self.repository.orchestrator_run_id,
                claim=True,
            )
            self._insert_plan(session, identity, descriptor)
        self.lifecycle.remember_run(identity, run_id)
        return identity

    def _insert_plan(self, session, identity: ExportAttempt, descriptor) -> None:
        catalog = self.metadata.tables["weather_locations"]
        selection = select(catalog.c.location_id).where(
            catalog.c.location_id.in_(descriptor.location_ids), catalog.c.enabled.is_(True)
        )
        if isinstance(descriptor, ScopeDescriptor):
            selection = selection.where(
                catalog.c.nx == descriptor.nx, catalog.c.ny == descriptor.ny
            )
        elif descriptor.coverage_contract == "kma-mid-region-v1":
            from .export_mid_anchor import mid_region_expression

            selection = selection.where(
                mid_region_expression(catalog, descriptor.source_part) == descriptor.region_code
            )
        else:
            selection = selection.where(
                catalog.c.latitude == descriptor.latitude,
                catalog.c.longitude == descriptor.longitude,
            )
        targets = session.execute(selection).scalars().all()
        if set(targets) != set(descriptor.location_ids):
            raise ExportArtifactError("선택 위치의 catalog/grid가 선언과 다릅니다.")
        session.execute(
            self.plans.insert().values(
                attempt_id=identity.attempt_id,
                source_scope=descriptor.source_scope,
                namespace=descriptor.namespace,
                descriptor=descriptor.model_dump(mode="json"),
                bound_at=datetime.now(UTC),
            )
        )

    def _below_point_floor(self, session, namespace: str, count: int) -> bool:
        """같은 namespace의 직전 성공 head가 있을 때만 절반 미만을 거부한다."""
        previous = session.scalar(
            select(self.generations.c.point_count)
            .join(self.heads, self.heads.c.generation_id == self.generations.c.generation_id)
            .where(self.heads.c.namespace == namespace)
        )
        return check_snapshot_shrink(
            previous, count, min_previous=1, max_drop_ratio=0.5
        ).below_floor

    def bind_kma_response(self, identity: ExportAttempt, record: Mapping[str, Any]) -> None:
        """public KMA metadata와 실제 rows의 동일 grid/base·완결을 확인한다."""
        from kma import PaginationReceipt
        from kma.time_utils import parse_kma_datetime

        payload = record["payload"]
        rows, meta = payload["rows"], payload["response_metadata"]
        receipt = PaginationReceipt.model_validate(meta["pagination"], strict=True)
        if not receipt.complete or receipt.received_item_count != len(rows) or not rows:
            raise ExportArtifactError("KMA source 전체 페이지의 nonempty 증거가 필요합니다.")
        revision = parse_kma_datetime(
            *_announced_kma_base(record["dataset_key"], meta, rows)
        ).astimezone(UTC)
        request = meta["request_params"]
        if any(
            str(r.get("nx")) != str(request["nx"]) or str(r.get("ny")) != str(request["ny"])
            for r in rows
        ):
            raise ExportArtifactError("KMA 원천 grid가 요청과 다릅니다.")
        semantic = [(r.get("category"), r.get("fcstDate"), r.get("fcstTime")) for r in rows]
        if len(set(semantic)) != len(semantic):
            raise ExportArtifactError("KMA 원천 semantic identity가 중복됐습니다.")
        with self._transaction() as session:
            run, attempt = self.lifecycle._locked(session, identity)
            _current_owners(session, self.metadata, attempt)
            plan = (
                session.execute(
                    select(self.plans).where(
                        self.plans.c.attempt_id == identity.attempt_id,
                    )
                )
                .mappings()
                .one()
            )
            descriptor = parse_scope_descriptor(plan["descriptor"])
            fetched = record["fetched_at"]
            if (
                run["status"] != "running"
                or attempt["status"] != "preparing"
                or (
                    fetched.tzinfo is None
                    or fetched < plan["bound_at"]
                    or fetched > datetime.now(UTC)
                    or str(request["nx"]) != str(descriptor.nx)
                    or str(request["ny"]) != str(descriptor.ny)
                    or record["dataset_key"] != descriptor.dataset_key
                    or descriptor.source_scope
                    != source_scope_key(
                        record["provider"],
                        record["dataset_key"],
                        record["source_entity_type"],
                        record["source_entity_id"],
                    )
                )
            ):
                raise ExportArtifactError("선언 이전의 응답이나 다른 scope를 연결할 수 없습니다.")
            if (
                descriptor.coverage_contract == "kma-grid-nowcast-v1"
                and not NOWCAST_REQUIRED_CATEGORIES.issubset({str(r.get("category")) for r in rows})
            ):
                raise ExportArtifactError("공개 실황 source의 필수 category 전체 증거가 없습니다.")
            if descriptor.forecast_style != "nowcast":
                _forecast_coverage(descriptor, rows, revision)
            limit = (
                MAX_CHUNK_POINTS if descriptor.forecast_style == "nowcast" else MAX_FORECAST_POINTS
            )
            if len(rows) * len(descriptor.location_ids) > limit:
                raise ExportArtifactError("단일 원천의 정규화 point 상한을 넘었습니다.")
            # 원천 normalizer의 명시 결측/이상값 분류도 함께 보존한다.
            expected, skipped = [], Counter()
            # raw에 category가 있어도 결측·범위 오류는 정규화 후 사라진다. 한 격자는
            # 모든 위치가 같은 template을 쓰므로 첫 위치의 시각별 필수값만 대조한다.
            groups: dict[datetime, set[str]] = {}
            for value in _normalize(descriptor, record, descriptor.location_ids, skipped=skipped):
                if value.location_id == descriptor.location_ids[0] and value.target_at is not None:
                    groups.setdefault(value.target_at, set()).add(value.metric_key)
                expected.append(_semantic_model_point_digest(value))
            if not expected:
                raise ExportArtifactError("nonempty 정상 point 증거가 없습니다.")
            if (
                descriptor.coverage_contract == "kma-grid-nowcast-v1"
                and not NOWCAST_REQUIRED_CATEGORIES.issubset(groups.get(revision, set()))
            ):
                raise ExportArtifactError("정규화한 실황에 필수 category가 없습니다.")
            if descriptor.coverage_contract == "kma-grid-forecast-v1":
                _require_forecast_hours(descriptor, groups, revision)
            if self._below_point_floor(session, plan["namespace"], len(expected)):
                raise ExportArtifactError(
                    "이전 성공 대비 절반 미만으로 축소된 원천은 재확인이 필요합니다."
                )
            normalization_digest = _digest(sorted(expected))
            if descriptor.forecast_style != "nowcast":
                # capture 검증이 이 집합을 다시 쓰는 것은 예보뿐이다(실황은 전체 digest와 대조한다).
                _remember_expected_points(identity.attempt_id, normalization_digest, expected)
            digest = source_input_digest(record)
            if revision > fetched.astimezone(UTC):
                raise ExportArtifactError("발표 revision이 실제 조회 이후 시각입니다.")
            if plan["source_input_digest"] is not None:
                if (
                    plan["source_input_digest"] != digest
                    or plan["data_revision_at"] != revision
                    or plan["source_collected_at"] != fetched
                ):
                    raise ExportArtifactError("완결 응답 계획은 변경할 수 없습니다.")
                return
            if (
                session.scalar(
                    select(self.lifecycle.expected.c.chunk_key)
                    .where(
                        self.lifecycle.expected.c.attempt_id == identity.attempt_id,
                    )
                    .limit(1)
                )
                is not None
            ):
                raise ExportArtifactError("예상 chunk 전에 원천 완결 증거를 고정해야 합니다.")
            session.execute(
                update(self.plans)
                .where(
                    self.plans.c.attempt_id == identity.attempt_id,
                )
                .values(
                    data_revision_at=revision,
                    source_input_digest=digest,
                    source_collected_at=fetched,
                    expected_point_count=len(expected),
                    normalization_digest=normalization_digest,
                    normalization_evidence={str(key): count for key, count in skipped.items()},
                )
            )

    def bind_external_response(self, identity: ExportAttempt, record: Mapping[str, Any]) -> None:
        """저장 raw를 기존 adapter로 독립 재검증하고 실제 조회 시각을 revision으로 쓴다."""
        with self._transaction() as session:
            plan = (
                session.execute(
                    select(self.plans).where(self.plans.c.attempt_id == identity.attempt_id)
                )
                .mappings()
                .one()
            )
            descriptor = parse_scope_descriptor(plan["descriptor"])
            if isinstance(descriptor, ScopeDescriptor):
                raise ExportArtifactError("KMA 응답은 별도 발표 revision 증명이 필요합니다.")
            if descriptor.coverage_contract == "kma-mid-region-v1":
                raise ExportArtifactError("중기는 별도 발표 revision 증명이 필요합니다.")
        # 원천 정규화 CPU 작업 동안 PG 연결과 잠금을 보유하지 않는다.
        self._bind_replayed_response(
            identity, record, descriptor,
            values=_normalize(descriptor, record, descriptor.location_ids),
            revision=record["fetched_at"], policy="latest-retrieval-v1",
        )

    def bind_mid_response(self, identity: ExportAttempt, record: Mapping[str, Any]) -> None:
        """SDK가 증명한 중기 발표 시각을 조회 시각과 분리해 고정한다."""
        from .export_mid import MidScopeDescriptor, normalize_mid_source, prove_mid_template

        with self._transaction() as session:
            descriptor = parse_scope_descriptor(session.scalar(
                select(self.plans.c.descriptor).where(
                    self.plans.c.attempt_id == identity.attempt_id,
                )
            ))
        if not isinstance(descriptor, MidScopeDescriptor):
            raise ExportArtifactError("중기 지역 source 계획이 필요합니다.")
        proof = prove_mid_template(descriptor, record)
        self._bind_replayed_response(
            identity, record, descriptor, values=normalize_mid_source(descriptor, record),
            revision=proof.revision, policy="latest-issued-mid-v1",
        )

    def _bind_replayed_response(self, identity, record, descriptor, *, values, revision, policy):
        expected = []
        for value in values:
            expected.append(_semantic_model_point_digest(value))
            if len(expected) > MAX_FORECAST_POINTS:
                raise ExportArtifactError("원천 정규화 point 상한을 넘었습니다.")
        if not expected:
            raise ExportArtifactError("원천의 정상 nonempty point가 필요합니다.")
        fetched, digest = record["fetched_at"], source_input_digest(record)
        if revision > fetched:
            raise ExportArtifactError("발표 시각이 실제 조회 이후입니다.")
        with self._transaction() as session:
            run, attempt = self.lifecycle._locked(session, identity)
            _current_owners(session, self.metadata, attempt)
            current = (
                session.execute(
                    select(self.plans).where(self.plans.c.attempt_id == identity.attempt_id)
                )
                .mappings()
                .one()
            )
            if (
                current["descriptor"] != descriptor.model_dump(mode="json")
                or run["status"] != "running"
                or attempt["status"] != "preparing"
                or fetched < current["bound_at"]
                or fetched > datetime.now(UTC)
                or descriptor.source_scope
                != source_scope_key(
                    record["provider"],
                    record["dataset_key"],
                    record["source_entity_type"],
                    record["source_entity_id"],
                )
            ):
                raise ExportArtifactError("실제 응답의 원천/조회 시각이 사전 선언과 다릅니다.")
            if self._below_point_floor(session, current["namespace"], len(expected)):
                raise ExportArtifactError("직전 성공 대비 비정상 축소 원천은 재확인이 필요합니다.")
            if current["source_input_digest"] is not None:
                if (
                    current["source_input_digest"] != digest
                    or current["source_collected_at"] != fetched
                    or current["data_revision_at"] != revision
                ):
                    raise ExportArtifactError("완결 응답 계획은 변경할 수 없습니다.")
                return
            if (
                session.scalar(
                    select(self.lifecycle.expected.c.chunk_key)
                    .where(self.lifecycle.expected.c.attempt_id == identity.attempt_id)
                    .limit(1)
                )
                is not None
            ):
                raise ExportArtifactError("예상 chunk 전에 독립 원천 증거를 고정해야 합니다.")
            session.execute(
                update(self.plans)
                .where(self.plans.c.attempt_id == identity.attempt_id)
                .values(
                    data_revision_at=revision,
                    source_input_digest=digest,
                    source_collected_at=fetched,
                    expected_point_count=len(expected),
                    normalization_digest=_digest(sorted(expected)),
                    normalization_evidence={"policy": policy},
                )
            )

    def promote(self, identity, artifacts, *, dagster_status=None) -> str:
        """검증(hash·해석·digest)은 guard 밖, GC guard는 최종 head CAS에만 잡는다.

        검증 중 파일은 GC가 지우지 않는다: 후보는 미공개 attempt의 receipt가, 후보·직전 head
        파일은 두 번째 transaction이 commit한 승격 pin이 지킨다(export_gc). 그래서 reader를
        막는 구간은 파일 존재 확인과 작은 metadata transaction뿐이다. DB 불변 payload는
        읽기와 공존하는 공유 guard, 파일은 기존 배타 guard를 쓴다. 2026-11-03 운영:
        승격 전체를 배타로 잡아 reader 503(``ExportGuardTimeout``)이 12시간 190건 났다.
        """
        with artifacts.verifying():
            return self._promote(identity, artifacts, dagster_status=dagster_status)

    def _promote(
        self,
        identity: ExportAttempt,
        artifacts: ExportArtifactStore,
        *,
        dagster_status: Callable[[str], str | None] | None = None,
    ) -> str:
        """파일 검증은 DB 반환 후, 최종 run/owner/head CAS는 한 transaction이다."""
        with self._transaction() as session:
            committed = (
                session.execute(
                    select(self.generations).where(
                        self.generations.c.attempt_id == identity.attempt_id,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if committed is not None:
                if committed["owner_id"] != identity.owner_id:
                    raise ExportArtifactError("이미 확정된 generation의 소유권이 다릅니다.")
                return "ALREADY_COMMITTED"
        readiness = self.lifecycle.reconcile(
            identity, artifacts, dagster_status=dagster_status, max_chunks=8
        )
        if readiness != "ELIGIBLE":
            return readiness
        with self._transaction() as session:
            run, attempt = self.lifecycle._locked(session, identity)
            _current_owners(session, self.metadata, attempt)
            plan = (
                session.execute(
                    select(self.plans).where(
                        self.plans.c.attempt_id == identity.attempt_id,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if (
                plan is None
                or plan["data_revision_at"] is None
                or plan["source_collected_at"] is None
            ):
                raise ExportArtifactError("승격할 원천 revision 계획이 없습니다.")
            receipts = [
                dict(r)
                for r in session.execute(
                    select(self.lifecycle.chunks)
                    .where(
                        self.lifecycle.chunks.c.attempt_id == identity.attempt_id,
                    )
                    .order_by(self.lifecycle.chunks.c.chunk_key)
                    .limit(MAX_PROMOTION_CHUNKS + 1)
                ).mappings()
            ]
            if (
                len(receipts) > MAX_PROMOTION_CHUNKS
                or sum(r["byte_count"] for r in receipts) > MAX_PROMOTION_BYTES
            ):
                raise ExportArtifactError("성공 head 승격의 chunk/byte 상한을 넘었습니다.")
            if not receipts or any(
                r["covered_sources"] != [plan["source_scope"]]
                or r["source_collected_at"] != plan["source_collected_at"]
                for r in receipts
            ):
                raise ExportArtifactError("혼합 source chunk를 승격할 수 없습니다.")
            parent = (
                session.execute(
                    select(self.heads).where(
                        self.heads.c.namespace == plan["namespace"],
                    )
                )
                .mappings()
                .one_or_none()
            )
            token = attempt["seal_digest"]
            parent_refs = (
                [
                    dict(r)
                    for r in session.execute(
                        select(self.refs)
                        .where(
                            self.refs.c.generation_id == parent["generation_id"],
                        )
                        .order_by(self.refs.c.ordinal)
                    ).mappings()
                ]
                if parent
                else []
            )
            for kind, rows in [("candidate", receipts), ("parent", parent_refs)]:
                for i, r in enumerate(rows):
                    session.execute(
                        insert(self.pins)
                        .values(
                            attempt_id=identity.attempt_id,
                            chunk_key=_digest([kind, i]),
                            artifact_digest=r["artifact_digest"],
                            created_at=datetime.now(UTC),
                        )
                        .on_conflict_do_nothing()
                    )
        semantic, seen, count, locations = [], set(), 0, set()
        descriptor = parse_scope_descriptor(plan["descriptor"])
        for r in receipts:
            chunk_locations = set()
            for point in artifacts.read(
                r["artifact_digest"], byte_count=r["byte_count"], point_count=r["point_count"],
                copied=False,
            ):
                if (
                    point.get("provider") != descriptor.provider
                    or point.get("dataset_key") != descriptor.dataset_key
                    or point.get("forecast_style") != descriptor.forecast_style
                ):
                    raise ExportArtifactError("artifact의 해석 정책이 선언과 다릅니다.")
                key = _logical_key(point)
                if key in seen:
                    raise ExportArtifactError("성공 snapshot의 logical point가 중복됐습니다.")
                seen.add(key)
                semantic.append(semantic_point_digest(point))
                locations.add(point["location_id"])
                chunk_locations.add(point["location_id"])
                count += 1
            r["location_ids"] = sorted(chunk_locations)
        if (
            count != plan["expected_point_count"]
            or not count
            or locations != set(descriptor.location_ids)
        ):
            raise ExportArtifactError("선택한 위치의 nonempty 전체 집합이 아닙니다.")
        content = _digest(sorted(semantic))
        if content != plan["normalization_digest"]:
            raise ExportArtifactError("모든 chunk의 합집합이 검증한 전체 원천과 다릅니다.")
        # 내용이 같은 직전 성공 파일만 재사용한다. 기존 known_at/PK를 변조하지 않는다.
        reuse = parent is not None and parent["content_digest"] == content
        if reuse:
            if (
                len(parent_refs) > MAX_PROMOTION_CHUNKS
                or sum(r["byte_count"] for r in parent_refs) > MAX_PROMOTION_BYTES
            ):
                raise ExportArtifactError("직전 성공 manifest 상한이 다릅니다.")
            for r in parent_refs:
                parent_locations = set()
                for point in artifacts.read(
                    r["artifact_digest"], byte_count=r["byte_count"], point_count=r["point_count"],
                    copied=False,
                ):
                    if (
                        point["location_id"] not in descriptor.location_ids
                        or point["provider"] != descriptor.provider
                        or point["forecast_style"] != descriptor.forecast_style
                    ):
                        raise ExportArtifactError("직전 성공 artifact의 위치·정책이 다릅니다.")
                    parent_locations.add(point["location_id"])
                # 0026에서 승인된 파일은 위치 index가 NULL이다. 같은 bytes를
                # 재사용하면서 실제 파일에서 index만 복구해 재수집 후 공개가 재개된다.
                r["location_ids"] = sorted(parent_locations)
        # DB payload는 불변이며 owner/head/공개 clock 행 잠금이 CAS를 조정한다.
        # 읽기와 공존하면서 GC의 삭제는 metadata commit 뒤까지 막는다.
        publication_guard = (
            artifacts.guard(shared=True, holder="promotion_cas")
            if getattr(artifacts, "is_database", False)
            else artifacts.exclusive(holder="promotion_cas")
        )
        with publication_guard, self._transaction() as session:
            committed = (
                session.execute(
                    select(self.generations).where(
                        self.generations.c.attempt_id == identity.attempt_id,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if committed is not None:
                if committed["owner_id"] != identity.owner_id or committed["seal_digest"] != token:
                    raise ExportArtifactError("확정 원장의 실행·봉인 증거가 다릅니다.")
                return "ALREADY_COMMITTED"
            run, attempt = self.lifecycle._locked(session, identity)
            # Shared guard에서는 위 조회 뒤 같은 시도의 다른 publisher가 commit할 수 있다.
            # 시도 행 잠금을 얻은 뒤 그 성공을 확인해 기존 멱등 결과를 유지한다.
            if attempt["published_at"] is not None:
                committed = session.execute(select(self.generations).where(
                    self.generations.c.attempt_id == identity.attempt_id,
                )).mappings().one_or_none()
                if committed is not None:
                    if (committed["owner_id"] != identity.owner_id
                            or committed["seal_digest"] != token):
                        raise ExportArtifactError("확정 원장의 실행·봉인 증거가 다릅니다.")
                    return "ALREADY_COMMITTED"
            _current_owners(session, self.metadata, attempt)
            if (
                run["publication_status"] != "success"
                or attempt["status"] != "sealed"
                or attempt["seal_digest"] != token
            ):
                return "CONFLICT"
            old = (
                session.execute(
                    select(self.heads)
                    .where(
                        self.heads.c.namespace == plan["namespace"],
                    )
                    .with_for_update()
                )
                .mappings()
                .one_or_none()
            )
            if (old or {}).get("generation_id") != (parent or {}).get("generation_id"):
                return "CONFLICT"
            revision = plan["data_revision_at"]
            collected = plan["source_collected_at"]
            if old is not None and revision < old["data_revision_at"]:
                return "SUPERSEDED"
            if (
                old is not None
                and revision == old["data_revision_at"]
                and old["content_digest"] != content
            ):
                return "CONFLICT"
            # 검증은 guard 밖이었다. 새 generation이 가리킬 파일이 그대로인지 CAS 판정 뒤
            # (경쟁 결과를 먼저 돌려준다) 배타 guard 안에서 크기만 다시 본다.
            refs = parent_refs if reuse else receipts
            present_many = getattr(artifacts, "present_many", None)
            if callable(present_many):
                present_many(refs)
            else:
                for ref in refs:
                    artifacts.present(ref["artifact_digest"], byte_count=ref["byte_count"])
            generation = str(uuid4())
            clock = self.metadata.tables["weather_export_publication_clock"]
            # fact/원천 known_at과 별도인 공개 watermark다. 파일 IO 후의 작은
            # 최종 metadata TX만 직렬화하며 reader는 같은 RR snapshot으로 읽는다.
            clock_statement = insert(clock).values(
                clock_id=1,
                published_at=func.greatest(
                    func.clock_timestamp(),
                    select(func.max(self.generations.c.created_at)).scalar_subquery()
                    + text("interval '1 microsecond'"),
                ),
            )
            published_at = session.scalar(
                clock_statement.on_conflict_do_update(
                    index_elements=["clock_id"],
                    set_={
                        "published_at": func.greatest(
                            clock.c.published_at + text("interval '1 microsecond'"),
                            clock_statement.excluded.published_at,
                        )
                    },
                ).returning(clock.c.published_at)
            )
            session.execute(
                self.generations.insert().values(
                    generation_id=generation,
                    attempt_id=identity.attempt_id,
                    owner_id=identity.owner_id,
                    seal_digest=token,
                    namespace=plan["namespace"],
                    parent_generation_id=old["generation_id"] if old else None,
                    data_revision_at=revision,
                    source_collected_at=collected,
                    content_digest=content,
                    point_count=count,
                    created_at=published_at,
                )
            )
            session.execute(
                self.refs.insert(),
                [
                    dict(
                        generation_id=generation,
                        ordinal=i,
                        artifact_digest=r["artifact_digest"],
                        byte_count=r["byte_count"],
                        point_count=r["point_count"],
                        location_ids=r.get("location_ids"),
                    )
                    for i, r in enumerate(parent_refs if reuse else receipts)
                ],
            )
            values = dict(
                generation_id=generation,
                version=old["version"] + 1 if old else 1,
                data_revision_at=revision,
                content_digest=content,
                source_collected_at=max(collected, old["source_collected_at"])
                if old
                else collected,
            )
            if old is None:
                result = session.execute(
                    insert(self.heads)
                    .values(
                        namespace=plan["namespace"],
                        source_scope=plan["source_scope"],
                        **values,
                    )
                    .on_conflict_do_nothing()
                    .returning(self.heads.c.namespace)
                )
                if result.scalar_one_or_none() is None:
                    raise ExportArtifactError(
                        "동시에 최초 성공 head가 확정됐습니다. 다시 확인하세요."
                    )
            else:
                session.execute(
                    update(self.heads)
                    .where(self.heads.c.namespace == plan["namespace"])
                    .values(**values)
                )
            from .export_inventory import record_approved_locations

            record_approved_locations(
                session, self.metadata,
                descriptor=parse_scope_descriptor(plan["descriptor"]), generation_id=generation,
            )
            session.execute(update(self.lifecycle.attempts).where(
                self.lifecycle.attempts.c.attempt_id == identity.attempt_id,
                self.lifecycle.attempts.c.owner_id == identity.owner_id,
            ).values(published_at=published_at))
            session.execute(self.pins.delete().where(self.pins.c.attempt_id == identity.attempt_id))
            return "PUBLISHED"
