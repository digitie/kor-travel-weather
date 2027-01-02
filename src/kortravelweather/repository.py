"""SQLAlchemy 기반 weather repository.

원본의 ``infra/*_repo.py`` raw SQL 경계를 단순화해, 도메인 model과 저장소를
분리했다. 저장소는 PostgreSQL을 유일한 지원 데이터베이스로 사용한다.
weather fact는 ``value_id``(identity hash)를 primary key로 사용하므로
재수집은 멱등 append-only insert가 된다.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import time
import uuid
from collections import Counter
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from functools import partial
from itertools import groupby
from typing import TYPE_CHECKING, Any, Literal, TypeVar

from kma.exceptions import KmaError
from kortravelcommon.backoff import exponential_delay
from kortravelcommon.collection_load import collection_load_tables
from kortravelcommon.external_keys.store import public_api_key_tables
from kortravelcommon.pg_errors import original_sqlstate
from kortravelcommon.provider_keys import provider_key_table
from kortravelcommon.reverse_address import reverse_address_tables
from kortravelcommon.schedule_settings import (
    ScheduleSetting,
    read_settings,
    schedule_settings_table,
)
from kortravelcommon.sync_freshness import SyncFreshness, SyncStateSnapshot
from psycopg.types.json import Json as PsycopgJson
from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Identity,
    Index,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    Text,
    UniqueConstraint,
    and_,
    bindparam,
    case,
    column,
    create_engine,
    delete,
    desc,
    event,
    false,
    func,
    insert,
    literal,
    literal_column,
    not_,
    nullslast,
    or_,
    select,
    text,
    true,
    tuple_,
    union_all,
    update,
    values,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError, OperationalError, ProgrammingError, SQLAlchemyError
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    Session,
    aliased,
    defer,
    mapped_column,
)
from sqlalchemy.types import TypeDecorator

from . import guc
from .alerts import (
    ALERT_MAX_AGE,
    KMA_ALERT_PROVIDERS,
    active_alert_values,
    alert_scope_of,
    has_alert_area_codes,
    scheduled_alert_values,
)
from .export_artifacts import (
    MAX_CHUNK_POINTS,
    ExportArtifactError,
    PreparedExportChunk,
    canonical_export_number,
    prepare_export_chunk,
)
from .export_daily_store import daily_summary_tables
from .export_database_artifacts import export_artifact_table, install_artifact_immutability
from .export_external_cohorts import external_cohort_table
from .export_heads import export_head_tables, validate_head_capture
from .export_inventory import export_inventory_table
from .export_lifecycle import export_lifecycle_tables, normalization_input_digest
from .export_receipts import (
    ExportAttempt,
    ExportCapture,
    create_export_attempt,
    export_receipt_tables,
    record_export_chunk,
    source_scope_key,
)
from .export_snapshots import export_snapshot_tables
from .export_status import (
    TERMINALS,
    ExportSourceStatuses,
    SourceKey,
    export_fetch_clock_table,
    export_status_table,
    status_transaction,
)
from .export_status_scopes import dataset_scopes, status_scopes
from .metrics import (
    observe_history_purged,
    observe_stale_recovered,
    observe_sync_finished,
    observe_sync_started,
)
from .models import (
    KST,
    ForecastStyle,
    PurgeReport,
    SyncRun,
    TimelineBucket,
    WeatherKind,
    WeatherLocation,
    WeatherValue,
    kst_now,
)
from .partitions import (
    BRIEF_DDL_LOCK_TIMEOUT_MS,
    DEFAULT_PARTITION,
    DETACHED_DEFAULT,
    VALUES_TABLE,
    add_default_floor,
    dated_partition_bounds,
    default_partition_floor,
    default_partition_is_empty,
    default_partition_rows,
    deferral_marked,
    detach_partition,
    detached_default_present,
    detached_leftovers,
    drop_detached_partition,
    drop_foreign_keys_into_facts,
    drop_unvalidated_floor,
    ensure_default_partition,
    ensure_partitions,
    existing_partitions,
    expired_partitions,
    floor_constraint_present,
    forward_partition_days,
    is_lock_conflict,
    kst_midnight,
    lock_for_detached_drop,
    lock_for_partition_ddl,
    lock_table,
    missing_forward_days,
    oldest_partition_age_days,
    other_sessions_locking,
    partition_name,
    readd_foreign_keys_not_valid,
    set_ddl_timeouts,
    unvalidated_foreign_keys_into_facts,
    validate_default_floor,
    validate_foreign_keys_into_facts,
    write_deferral_mark,
)
from .read_deadline import ReadDeadlineQueuePool
from .read_scope import ReadScopedSessionmaker, read_connection, shared_read
from .retention import (
    SHORT_FORECAST_PREDICATE,
    ShortForecastPartitionRetained,
    expired_short_forecast,
    retained_short_forecast,
    short_forecast_cutoff,
)
from .settings import WeatherSettings, get_settings
from .sync_catalog import FIRST_RUN_WINDOW_HOURS


class Base(DeclarativeBase):
    pass


# 파생 주소는 원천 주소·좌표와 분리해 같은 소비자 DB에 저장한다.
reverse_address_tables(Base.metadata)
export_artifact_table(Base.metadata)
export_receipt_tables(Base.metadata)
export_lifecycle_tables(Base.metadata)
export_head_tables(Base.metadata)
export_snapshot_tables(Base.metadata)
export_status_table(Base.metadata)
export_fetch_clock_table(Base.metadata)
daily_summary_tables(Base.metadata)
external_cohort_table(Base.metadata)
export_inventory_table(Base.metadata)

if TYPE_CHECKING:
    from .export_location_times import LocationCounts

logger = logging.getLogger(__name__)


def _capture_failure_diagnostics(exc: Exception) -> tuple[str, str, str, str]:
    """원문 없이 타입·DB/SDK 코드만 읽는다. 고장난 속성·순환 cause도 원래 처리를 막지 않는다."""
    pending, seen = [exc], set()
    error_type, cause_type, sqlstate, provider_code = "Exception", "-", "-", "-"
    for _ in range(8):
        if not pending:
            break
        current = pending.pop(0)
        if id(current) in seen:
            continue
        seen.add(id(current))
        name = type(current).__name__
        safe_name = name if type(name) is str and re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]{0,79}", name,
        ) else "Exception"
        if current is exc:
            error_type = safe_name
        else:
            cause_type = safe_name
        fields = {}
        for field in ("sqlstate", "result_code", "orig", "__cause__"):
            try:
                fields[field] = getattr(current, field, None)
            except Exception:
                # 진단용 property의 실패로 cleanup/원본 예외를 바꾸지 않는다.
                continue
        state = fields.get("sqlstate")
        if sqlstate == "-" and type(state) is str and re.fullmatch(r"[0-9A-Z]{5}", state):
            sqlstate = state
        code = fields.get("result_code")
        if (provider_code == "-" and isinstance(current, KmaError)
                and type(code) is str and re.fullmatch(r"[0-9]{2}", code)):
            provider_code = code
        pending.extend(
            fields[field] for field in ("orig", "__cause__")
            if isinstance(fields.get(field), Exception)
        )
    return error_type, cause_type, sqlstate, provider_code


class AwareDateTime(TypeDecorator[datetime]):
    """PostgreSQL ``timestamptz``를 애플리케이션의 aware datetime으로 노출한다."""

    impl = DateTime
    cache_ok = True

    def load_dialect_impl(self, dialect: Any) -> Any:
        return dialect.type_descriptor(DateTime(timezone=True))

    def process_bind_param(self, value: datetime | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError("datetime은 timezone-aware여야 합니다.")
        return value

    def process_result_value(self, value: datetime | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


class WeatherLocationRow(Base):
    __tablename__ = "weather_locations"
    __table_args__ = (
        Index("ix_weather_locations_enabled_region", "enabled", "region_code"),
        Index("ix_weather_locations_coordinates", "latitude", "longitude"),
        # 공개 목록의 DB 기본 정렬 순서를 보존하며 매 요청의 locale sort를 피한다.
        Index(
            "ix_weather_locations_enabled_name_id",
            "name",
            "location_id",
            postgresql_where=text("enabled IS TRUE"),
            postgresql_include=["latitude", "longitude", "nx", "ny", "region_code", "enabled"],
        ),
        CheckConstraint("latitude >= 33 AND latitude <= 43", name="ck_weather_locations_latitude"),
        CheckConstraint(
            "longitude >= 124 AND longitude <= 132", name="ck_weather_locations_longitude"
        ),
        CheckConstraint("nx IS NULL OR (nx >= 1 AND nx <= 300)", name="ck_weather_locations_nx"),
        CheckConstraint("ny IS NULL OR (ny >= 1 AND ny <= 300)", name="ck_weather_locations_ny"),
    )

    location_id: Mapped[str] = mapped_column(String(120), primary_key=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    latitude: Mapped[float] = mapped_column(Numeric(9, 6), nullable=False)
    longitude: Mapped[float] = mapped_column(Numeric(9, 6), nullable=False)
    nx: Mapped[int | None] = mapped_column(Integer)
    ny: Mapped[int | None] = mapped_column(Integer)
    region_code: Mapped[str | None] = mapped_column(String(32))
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=true()
    )
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSON, nullable=False, default=dict, server_default=text("'{}'")
    )
    created_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)


class WeatherRegionLocationRow(Base):
    """대표 지점 참조만 저장하는 재생성 가능한 읽기 모델. 기상 원본은 복제하지 않는다."""

    __tablename__ = "weather_region_locations"
    __table_args__ = (
        CheckConstraint("level IN ('sido', 'sigungu')", name="ck_weather_region_level"),
        CheckConstraint("member_count > 0", name="ck_weather_region_members"),
    )
    level: Mapped[str] = mapped_column(String(8), primary_key=True)
    region_key: Mapped[str] = mapped_column(Text, primary_key=True)
    label: Mapped[str] = mapped_column(Text, nullable=False)
    sido_name: Mapped[str] = mapped_column(Text, nullable=False)
    sigungu_name: Mapped[str | None] = mapped_column(Text)
    location_id: Mapped[str] = mapped_column(
        String(120), ForeignKey("weather_locations.location_id", ondelete="CASCADE"), nullable=False
    )
    location_updated_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    coordinate_key: Mapped[str] = mapped_column(Text, nullable=False)
    member_count: Mapped[int] = mapped_column(Integer, nullable=False)


class WeatherRegionProjectionStateRow(Base):
    __tablename__ = "weather_region_projection_states"
    __table_args__ = (CheckConstraint("row_count >= 0", name="ck_weather_region_projection_count"),)
    projection_key: Mapped[str] = mapped_column(String(32), primary_key=True)
    calculated_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    row_count: Mapped[int] = mapped_column(Integer, nullable=False)


class SourceRecordRow(Base):
    """provider raw response lineage."""

    __tablename__ = "weather_source_records"
    __table_args__ = (
        UniqueConstraint(
            "provider",
            "dataset_key",
            "source_entity_type",
            "source_entity_id",
            "raw_payload_hash",
            name="uq_weather_source_records_identity",
        ),
        Index("ix_weather_source_records_dataset_fetched", "dataset_key", "fetched_at"),
    )

    source_record_key: Mapped[str] = mapped_column(String(255), primary_key=True)
    provider: Mapped[str] = mapped_column(String(120), nullable=False)
    dataset_key: Mapped[str] = mapped_column(String(160), nullable=False)
    source_entity_type: Mapped[str] = mapped_column(String(80), nullable=False)
    source_entity_id: Mapped[str] = mapped_column(String(200), nullable=False)
    raw_payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=dict, server_default=text("'{}'")
    )
    fetched_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    imported_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)


class WeatherAlertEventRow(Base):
    """공식 발표 관측. 원천이 없는 경보 회차를 생성하지 않는다."""

    __tablename__ = "weather_alert_events"
    __table_args__ = (
        Index("ix_weather_alert_events_area_seen", "area_code", "first_seen_at", "event_id"),
        Index("ix_weather_alert_events_source", "source_record_key"),
        Index("ix_weather_alert_events_seen", "first_seen_at"),
        Index("ix_weather_alert_events_announcement", "announcement_id", "first_seen_at"),
    )

    event_id: Mapped[str] = mapped_column(String(68), primary_key=True)
    announcement_id: Mapped[str] = mapped_column(String(68), nullable=False)
    area_code: Mapped[str] = mapped_column(String(32), nullable=False)
    issued_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    first_seen_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    event: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    source_record_key: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("weather_source_records.source_record_key", ondelete="RESTRICT"),
        nullable=False,
    )


class WeatherAlertAreaPendingRow(Base):
    """NULL이면 대기 중이다. 매칭할 수 없는 위치도 처리한 판을 기록한다."""

    __tablename__ = "weather_alert_area_pending"
    location_id: Mapped[str] = mapped_column(
        String(120), ForeignKey("weather_locations.location_id", ondelete="CASCADE"),
        primary_key=True,
    )
    mapping_version: Mapped[str | None] = mapped_column(String(128), index=True)


class WeatherLocationAlertAreaRow(Base):
    """확인된 대응만 저장한다. 대응을 모르는 위치는 행이 없다."""

    __tablename__ = "weather_location_alert_areas"
    __table_args__ = (
        CheckConstraint("scope IN ('exact', 'partial')", name="ck_weather_alert_area_scope"),
        Index("ix_weather_alert_area_locations", "area_code", "location_id"),
    )

    location_id: Mapped[str] = mapped_column(
        String(120), ForeignKey("weather_locations.location_id", ondelete="CASCADE"),
        primary_key=True,
    )
    area_code: Mapped[str] = mapped_column(String(32), primary_key=True)
    scope: Mapped[str] = mapped_column(String(12), nullable=False)
    evidence: Mapped[str] = mapped_column(Text, nullable=False)
    mapping_version: Mapped[str] = mapped_column(String(128), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(AwareDateTime(), default=kst_now, nullable=False)


class WeatherAlertStateRow(Base):
    """구역·종류별 파생 상태. 마지막 관측과 화면에 쓸 유효 발표는 다를 수 있다."""

    __tablename__ = "weather_alert_states"
    __table_args__ = (
        CheckConstraint(
            "status IN ('active', 'released', 'unknown')", name="ck_weather_alert_state_status",
        ),
    )

    area_code: Mapped[str] = mapped_column(String(32), primary_key=True)
    warn_var: Mapped[str] = mapped_column(String(32), primary_key=True)
    warn_stress: Mapped[str | None] = mapped_column(String(32))
    status: Mapped[str] = mapped_column(String(12), nullable=False)
    starts_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    ends_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    last_issued_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    last_first_seen_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    last_event_id: Mapped[str] = mapped_column(
        String(68), ForeignKey("weather_alert_events.event_id", ondelete="CASCADE"), nullable=False,
    )
    needs_review: Mapped[bool] = mapped_column(Boolean, nullable=False)
    event: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    issue_history: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False)


class WildfireRiskRow(Base):
    """시군구별 산불위험예보의 최신 수집분. 위치가 아니라 법정동 시군구 코드로 읽는다."""

    __tablename__ = "weather_wildfire_risks"

    sigungu_code: Mapped[str] = mapped_column(String(5), primary_key=True)
    sigungu_name: Mapped[str] = mapped_column(String(64), nullable=False)
    sido_name: Mapped[str | None] = mapped_column(String(64))
    analysis_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    collected_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    #: 대상 시각 순서의 [{target_at, mean, maximum, …}].
    forecasts: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False)
    source_record_key: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("weather_source_records.source_record_key", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )


class MountainForecastRow(Base):
    """산악예보 지점의 최신 발표. 지점 이름과 좌표는 ``kma.MOUNTAIN_FORECAST_POINTS``에 있다."""

    __tablename__ = "weather_mountain_forecasts"

    mountain_num: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    base_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    collected_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    #: 예보 시각 순서의 [{target_at, temperature, …}].
    hours: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False)
    source_record_key: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("weather_source_records.source_record_key", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )


#: Observed and nowcast rows describe now; forecast rows describe later.  A
#: bundle's ``latest`` wants the former first, and the index that serves that
#: ordering must spell the expression exactly as the query does.  The query
#: builds it with SQLAlchemy's ``case()`` rather than this string, so the two
#: are held together by ``test_the_bundle_ordering_is_served_by_its_index``,
#: which plans the real statement and fails if PostgreSQL has to sort.
_CURRENT_PREFERENCE_EXPRESSION = (
    "(CASE WHEN forecast_style IN ('observed', 'nowcast') THEN 0 ELSE 1 END)"
)

#: The one definition of "this row is a warning" used by the current-value
#: projection.  The alert read and the partial index that serves it must apply
#: the same expression, or PostgreSQL cannot prove the index covers the query
#: and falls back to walking the whole per-location slice.
_ALERT_PROJECTION_PREDICATE = (
    "metric_key = 'ALERT'"
    " OR weather_domain ILIKE '%alert%'"
    " OR weather_domain ILIKE '%warning%'"
    " OR dataset_key ILIKE '%alert%'"
    " OR dataset_key ILIKE '%warning%'"
)
#: KMA 밖 특보. KMA 행은 위치마다 복제돼 수백 개까지 늘지만 구역이 없는 위치에서는 한 행만 쓴다.
#: 질의(``_current_value_models_many``의 ``excluded_providers``)도 같은 목록을 literal로 낸다.
_OTHER_ALERT_PREDICATE = (
    f"({_ALERT_PROJECTION_PREDICATE}) AND provider NOT IN ("
    + ", ".join(f"'{provider}'" for provider in sorted(KMA_ALERT_PROVIDERS)) + ")"
)


class WeatherValueRow(Base):
    __tablename__ = "weather_values"
    __table_args__ = (
        # identity 열의 unique 제약은 두지 않는다(0050이 지웠다, ADR-108). 기본키
        # ``(value_id, known_at)``의 ``value_id``가 같은 identity 열의 sha256
        # (``WeatherValue.identity_key``)이고 fact는 ``_resolve_fact_session``이 hash에 넣은
        # 값 그대로만 쓰므로, identity가 같은 두 행은 기본키에서 거부된다. 운영에서 한 번도
        # 읽히지 않으면서 파티션마다 가장 큰 색인이었다.
        Index("ix_weather_values_location_target_known", "location_id", "target_at", "known_at"),
        # (dataset_key, metric_key) 색인은 운영 파티션 16개 모두 ``idx_scan`` 0이었고 fact COPY마다
        # 쓰였다(2026-12-11 odroid). 0052가 지웠다.
        # The marker lookups read in descending revision order.  Declaring the
        # trailing columns as plain ascending names built an index the marker
        # query cannot walk: it had to read every revision for a location and
        # top-N sort them (measured 3.4 ms vs 132 ms on the same data).  Keep
        # these expressions byte-identical to the alembic definitions, because
        # ``create_all`` and ``alembic upgrade`` both claim this index name and
        # whichever runs first wins.
        Index(
            "ix_weather_values_marker_lookup",
            text("location_id"),
            text("metric_key"),
            text("known_at DESC NULLS LAST"),
            text("source_record_key DESC NULLS LAST"),
            text("value_id DESC"),
            postgresql_where=text(
                "metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY')"
            ),
        ),
        # The marker observed pass also filters ``forecast_style``.  Leaving
        # that column out of the index above forces a heap lookup and a
        # per-candidate filter: a location with months of forecast revisions
        # discards hundreds of newer rows before reaching an observation.
        # Repeating the predicate here keeps the observed lookup index-only.
        Index(
            "ix_weather_values_marker_observed",
            text("location_id"),
            text("metric_key"),
            text("known_at DESC NULLS LAST"),
            text("source_record_key DESC NULLS LAST"),
            text("value_id DESC"),
            postgresql_where=text(
                "metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY')"
                " AND forecast_style IN ('observed', 'nowcast')"
            ),
        ),
        # ``marker_values_many`` ranks alert revisions on every marker batch.
        # Nothing covered its ``weather_domain``/``metric_key`` predicate, so
        # the planner fell back to a parallel sequential scan of the whole
        # append-only table -- ~20 GB and 66 s cold on production -- to find
        # the few thousand alert rows a batch needs.  That scan, not the
        # observed lookup, is what pushed a marker batch past the gateway
        # timeout.
        Index(
            "ix_weather_values_alert_lookup",
            text("location_id"),
            text("target_at DESC"),
            postgresql_where=text(
                "weather_domain = 'weather_alert' OR metric_key = 'ALERT'"
            ),
        ),
        # ``purge_expired_history`` checks "does any fact still cite this
        # source record" before deleting it. ``source_record_key`` only ever
        # appears as a trailing column elsewhere in this table, so that lookup
        # forced a full scan per candidate row -- the query that once held the
        # whole purge transaction, and with it every lock the transaction had
        # taken, for as long as the scan ran.
        Index("ix_weather_values_source_record_key", "source_record_key"),
        # 야간 partition 정리가 "이 날에 아직 지나지 않은 단기예보가 남았나"를 묻는 부분 색인
        # (``_preserve_short_forecast_partition``, ADR-105). 단기예보 행 정리(ADR-110이 걷어냈다)의
        # keyset 색인 ``(valid_at, known_at, value_id)``는 운영 파티션마다 약 400 MB였다. 대상 시각
        # 하나만 두면 같은 값이 많아 btree 중복 제거로 작아진다.
        Index(
            "ix_weather_values_short_forecast_valid",
            "valid_at",
            postgresql_where=text(SHORT_FORECAST_PREDICATE),
        ),
        CheckConstraint(
            "value_number IS NOT NULL OR value_text IS NOT NULL",
            name="ck_weather_values_has_value",
        ),
        CheckConstraint(
            "valid_until IS NULL OR valid_from IS NULL OR valid_until >= valid_from",
            name="ck_weather_values_valid_window",
        ),
        # Retention drops a day rather than deleting three million rows; see
        # ``kortravelweather.partitions``.
        {"postgresql_partition_by": "RANGE (known_at)"},
    )

    value_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    location_id: Mapped[str] = mapped_column(
        String(120),
        ForeignKey("weather_locations.location_id", ondelete="RESTRICT"),
        nullable=False,
    )
    provider: Mapped[str] = mapped_column(String(120), nullable=False)
    dataset_key: Mapped[str] = mapped_column(String(160), nullable=False)
    weather_domain: Mapped[str] = mapped_column(String(120), nullable=False)
    forecast_style: Mapped[str] = mapped_column(String(40), nullable=False)
    timeline_bucket: Mapped[str | None] = mapped_column(String(40))
    metric_key: Mapped[str] = mapped_column(String(80), nullable=False)
    metric_name: Mapped[str | None] = mapped_column(String(200))
    source_metric_key: Mapped[str | None] = mapped_column(String(80))
    source_metric_name: Mapped[str | None] = mapped_column(String(200))
    value_number: Mapped[Any | None] = mapped_column(Numeric(14, 4))
    value_text: Mapped[str | None] = mapped_column(Text)
    unit: Mapped[str | None] = mapped_column(String(32))
    severity: Mapped[str | None] = mapped_column(String(64))
    issued_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    valid_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    valid_from: Mapped[datetime | None] = mapped_column(AwareDateTime())
    valid_until: Mapped[datetime | None] = mapped_column(AwareDateTime())
    observed_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    target_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    # Part of the primary key because it is the partition key, and PostgreSQL
    # requires that.  Never null in practice or in principle: the insert path
    # falls back to ``collected_at``, which the model defaults.
    known_at: Mapped[datetime] = mapped_column(
        AwareDateTime(), primary_key=True, nullable=False
    )
    normalization_version: Mapped[str] = mapped_column(String(40), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=dict, server_default=text("'{}'")
    )
    collected_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    source_record_key: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("weather_source_records.source_record_key", ondelete="RESTRICT"),
        nullable=False,
    )


#: ``latest_sync_states``가 보는 창(시간). 가장 드문 정규 수집(지역 원천 하루 두 번)보다 넉넉하다.
SYNC_STATE_WINDOW_HOURS = 48
#: ``sync_state_snapshot``의 문장 전부를 합친 상한(초). Prometheus scrape timeout(10초) 안이다.
SYNC_STATE_BUDGET_SECONDS = 5.0
#: 지점 수 조회 전체의 상한. 위 조회와 합쳐도 scrape timeout(10초)에 닿지 않는다.
LOCATION_COUNTS_BUDGET_SECONDS = 2.0


def _latest_sync_states(
    connection: Connection, since: datetime
) -> list[tuple[str, str, str, str | None]]:
    rows = connection.execute(
        select(
            SyncRunRow.provider,
            SyncRunRow.dataset_key,
            SyncRunRow.status,
            SyncRunRow.error,
        )
        .where(
            SyncRunRow.started_at >= since,
            SyncRunRow.status != "running",
            SyncRunRow.finished_at.is_not(None),
        )
        .distinct(SyncRunRow.provider, SyncRunRow.dataset_key)
        .order_by(
            SyncRunRow.provider,
            SyncRunRow.dataset_key,
            SyncRunRow.finished_at.desc(),
            SyncRunRow.run_id.desc(),
        )
    ).all()
    return [(row[0], row[1], row[2], row[3]) for row in rows]

_MARKER_METRIC_KEYS = ("TEMP", "T1H", "TMP", "WEATHER_CODE", "SKY", "PTY")
_PROVIDER_MARKER_PREDICATE = "metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY')"
_MARKER_CURRENT_PREDICATE = (
    _PROVIDER_MARKER_PREDICATE + " AND forecast_style IN ('observed', 'nowcast')"
)
_MARKER_FORECAST_PREDICATE = (
    _PROVIDER_MARKER_PREDICATE + " AND forecast_style IN ('ultra_short', 'short', 'mid')"
)


#: 포인터 표의 fillfactor(%). 포인터 이동이 HOT이 되려면 새 판이 같은 page에 들어가야 한다.
#: 한 수집 transaction은 같은 위치·같은 수집 묶음의 행(삽입 때 같은 page에 모인다)을 한꺼번에
#: 옮기고, 같은 transaction이 만든 옛 판은 commit 전까지 정리(prune)할 수 없다. 그래서 page의
#: 행 전부가 한 번씩 새 판을 쓸 자리가 있어야 한다 — 절반을 비운다. 다음 수집이 그 page에 오면
#: 앞 판들이 정리되어 자리가 돌아온다. 값을 고른 근거는 0052 migration 문서와 PR의 측정이다.
CURRENT_VALUES_FILLFACTOR = 50


class WeatherCurrentValueRow(Base):
    """Mutable pointer to the newest revision of one logical weather point.

    ``weather_values`` is intentionally append-only.  Ranking every revision
    in that table for a map bundle is therefore the wrong read path once a
    location has months of observations.  This table contains one pointer per
    logical point and is updated in the same transaction as a fact insert;
    the immutable fact remains the source of truth for the response payload.

    포인터가 옮겨질 때 바뀌는 열은 ``value_id``·``known_at``·``source_record_key`` 셋이다. 이
    셋은 어떤 색인에도(키·INCLUDE·부분 조건 모두) 넣지 않는다 — 그래야 포인터 이동이 HOT
    update가 되어 색인에 아무것도 쓰지 않는다(ADR-109).
    기본키는 논리 지점이고, fact를 가리키는 FK는 두지 않는다(같은 ADR). 정렬의 동률 깨기
    (``known_at``·``source_record_key``·``value_id``)는 색인 앞부분이 같은 행 묶음(한 위치의 같은
    대상 시각) 안에서 Incremental Sort가 맡는다.
    """

    __tablename__ = "weather_current_values"
    __table_args__ = (
        PrimaryKeyConstraint(
            "location_id",
            "provider",
            "dataset_key",
            "weather_domain",
            "forecast_style",
            "metric_key",
            "target_at",
            name="weather_current_values_pkey",
        ),
        # 시간순 읽기(``timeline``·``forecast_many``)와 위치별 존재 확인.
        Index(
            "ix_weather_current_values_location_target",
            "location_id",
            "target_at",
        ),
        # (위치, 형식, 대상 시각) 색인은 운영에서 한 번도 읽히지 않아 0049가 지웠다.
        # 야간 포인터 정리는 ``known_at`` 색인 없이 heap을 TID 범위로 훑는다(0052,
        # ``pointer_purge_sql``).
        # Warnings are read on their own budget, and their ``target_at`` is the
        # announcement time -- older than the forecast rows that sit at the top
        # of a location's slice.  Without this index the alert read walks the
        # whole slice backwards and returns nothing for a location that has
        # never carried a warning, at a cost that grows with retention
        # (measured 913 ms / 229,918 buffers for 60 alert-free locations).
        # The predicate is written to match ``_ALERT_PROJECTION_PREDICATE``
        # exactly so the planner can prove it applies.
        Index(
            "ix_weather_current_values_alert_lookup",
            text("location_id"),
            text("target_at DESC"),
            postgresql_where=text(_ALERT_PROJECTION_PREDICATE),
        ),
        # 구역이 없는 위치는 KMA 특보를 건너뛰고 다른 제공처의 특보만 읽는다. 위 색인만으로는 그
        # 답이 0건이어도 복제된 KMA 행을 모두 지나가야 한다(0070).
        Index(
            "ix_weather_current_values_alert_other",
            text("location_id"),
            text("target_at DESC"),
            postgresql_where=text(_OTHER_ALERT_PREDICATE),
        ),
        # The bundle's current-value read sorts observed/nowcast ahead of
        # forecast rows and then by recency.  Spelling that expression into an
        # index lets the per-location LIMIT stop early instead of ranking the
        # location's whole slice.  Keep it byte-identical to
        # ``_CURRENT_PREFERENCE_EXPRESSION`` or PostgreSQL will not match it.
        # 대상 시각 뒤의 revision 동률 깨기 열은 넣지 않는다(위 docstring, 0052).
        Index(
            "ix_weather_current_values_location_current",
            text("location_id"),
            text(_CURRENT_PREFERENCE_EXPRESSION),
            text("target_at DESC"),
        ),
        # 제공처 전용 마커 색인 셋(provider_marker·marker_provider_current/forecast)은 0051이
        # 지웠다(소유자 결정 2026-12-04). 쓰는 곳이 관리 지도 소스 필터뿐이고 운영에서 읽힌 적이
        # 없는데 마커 행의 포인터 이동마다 쓰였다. 제공처 필터 마커(종류 지정·미지정 모두)는 아래
        # 두 색인(INCLUDE provider)으로 같은 결과를 내고 (위치, metric)의 그 종류 범위를 읽는다.
        # 종류별 마커는 제공처 미지정도 metric/target prefix에서 바로 대표를 찾는다.
        # 현재값은 최신 target, 예보는 가까운 target을 쓰므로 방향을 분리한다.
        Index(
            "ix_weather_current_values_marker_current",
            text("location_id"), text("metric_key"), text("target_at DESC"),
            postgresql_where=text(_MARKER_CURRENT_PREDICATE),
            postgresql_include=["provider", "forecast_style", "weather_domain", "dataset_key"],
        ),
        Index(
            "ix_weather_current_values_marker_forecast",
            text("location_id"), text("metric_key"), text("target_at ASC"),
            postgresql_where=text(_MARKER_FORECAST_PREDICATE),
            postgresql_include=["provider", "forecast_style", "weather_domain", "dataset_key"],
        ),
        # 같은 page 안에 새 판을 쓸 자리를 남긴다(HOT). 한 수집 transaction이 같은 위치의 행을
        # 한꺼번에 옮기므로, 한 page의 행 전부가 같은 transaction에서 새 판을 쓸 수 있어야
        # 한다(``CURRENT_VALUES_FILLFACTOR``의 이유).
        {"postgresql_with": {"fillfactor": CURRENT_VALUES_FILLFACTOR}},
    )

    location_id: Mapped[str] = mapped_column(
        String(120),
        ForeignKey("weather_locations.location_id", ondelete="RESTRICT"),
        nullable=False,
    )
    provider: Mapped[str] = mapped_column(String(120), nullable=False)
    dataset_key: Mapped[str] = mapped_column(String(160), nullable=False)
    weather_domain: Mapped[str] = mapped_column(String(120), nullable=False)
    forecast_style: Mapped[str] = mapped_column(String(40), nullable=False)
    metric_key: Mapped[str] = mapped_column(String(80), nullable=False)
    target_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    # 아래 셋이 포인터 이동 때 바뀌는 열이다. 색인에 넣지 않는다(HOT, ADR-109).
    value_id: Mapped[str] = mapped_column(String(64), nullable=False)
    # Denormalised tie-breakers, carried so a bundle read can order a location's
    # slice without joining the fact table first.  Ordering that mixed these two
    # columns with projection columns forced the join ahead of the sort, so a
    # per-location LIMIT could not bound the work: reading 60 rows cost the same
    # as reading 200 because both first joined every projected row for that
    # location (measured on production, 4,284 rows per location and 425,263 PK
    # lookups into a 28 GB table for a 100-location bundle).  These are written
    # from the fact the pointer names and move with it.  0052가 남은 NULL을 fact에서
    # 채우고 NOT NULL로 올렸다(그 전에는 배포 중 옛 release의 INSERT 때문에 nullable이었다).
    known_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    source_record_key: Mapped[str] = mapped_column(String(255), nullable=False)


_MARKER_CANDIDATE_LIMIT = 4


class SyncRunRow(Base):
    __tablename__ = "weather_sync_runs"
    __table_args__ = (
        Index("ix_weather_sync_runs_started", "started_at"),
        # 데이터셋마다 최근 run과 이어진 실패를 읽는 순서(migration 0071). 바뀌는 열이 없어
        # heartbeat UPDATE는 그대로 HOT이다.
        Index(
            "ix_weather_sync_runs_dataset_started", "provider", "dataset_key",
            text("started_at DESC"), text("run_id DESC"),
        ),
        # heartbeat 조건은 모두 ``coalesce(heartbeat_at, started_at)``라 heartbeat_at 색인은 두지
        # 않는다. 색인이 있으면 heartbeat UPDATE가 HOT이 되지 못한다(migration 0048이 지웠다).
        Index(
            "ix_weather_sync_runs_success_finished", "provider", "dataset_key",
            text("finished_at DESC"), postgresql_where=text("status = 'success'"),
        ),
        # export fresh 조회(``export_collector._fresh_run_window``)가 최신 SUCCESS run부터 읽는
        # 순서(migration 0048).
        Index(
            "ix_weather_sync_runs_success_recent", text("finished_at DESC"), text("run_id DESC"),
            postgresql_where=text("status = 'success' AND finished_at IS NOT NULL"),
        ),
        # 수집 정지 경보의 "마지막 살아 있는 run 시작"(migration 0046).
        Index(
            "ix_weather_sync_runs_alive_started", "provider", "dataset_key",
            text("started_at DESC"), postgresql_where=text("status IN ('success', 'partial')"),
        ),
        Index(
            "ix_weather_sync_runs_export_pending", "provider", "started_at", "run_id",
            postgresql_where=text("export_status_pending = true"),
        ),
        Index(
            "ix_weather_sync_runs_export_cohort", "provider", "dataset_key", "started_at", "run_id",
            postgresql_where=text("export_cohort_required IS TRUE"),
        ),
        # A provider/dataset may have at most one live run.  The application
        # checks first for a useful error message, while this partial unique
        # index closes the check-then-insert race between workers.
        Index(
            "uq_weather_sync_runs_active",
            "provider",
            "dataset_key",
            unique=True,
            postgresql_where=text("status = 'running'"),
        ),
    )

    run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    provider: Mapped[str] = mapped_column(String(120), nullable=False)
    dataset_key: Mapped[str] = mapped_column(String(160), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    started_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    heartbeat_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(AwareDateTime())
    locations_total: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    grids_fetched: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    mid_groups_fetched: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    requests_fetched: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    values_loaded: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    error: Mapped[str | None] = mapped_column(Text)

    # REST DTO에는 노출하지 않는 worker 소유권. lease만으로 생사를 추측하지 않는다.
    orchestrator_run_id: Mapped[str | None] = mapped_column(String(64), index=True)
    export_status_scopes: Mapped[list[dict[str, str]] | None] = mapped_column(
        JSON(none_as_null=True),
    )
    export_status_pending: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false"),
    )
    # 수집 상태는 partial 그대로 두고, 이 실행에서 검증을 마친 KMA 격자만 승격할 수 있다.
    allow_partial_grid_export: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false"),
    )
    export_cohort_required: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false"),
    )


class SyncSkipRow(Base):
    """provider/dataset마다 마지막 의도된 건너뜀(run 행 없이 끝난 tick) 하나(migration 0047).

    수집 정지 경보만 읽는다. 감사 기록이 아니라 덮어쓰는 한 행이다.
    """

    __tablename__ = "weather_sync_skips"

    provider: Mapped[str] = mapped_column(String(120), primary_key=True)
    dataset_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    skipped_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)


class SyncRunSourceRow(Base):
    """한 실행이 관측한 immutable source response association."""

    __tablename__ = "weather_sync_run_sources"
    __table_args__ = (
        # The same purge lookup this table's other half of the "still cited?"
        # check. The primary key leads with ``run_id``, which this check does
        # not have, so it could not use it either.
        Index(
            "ix_weather_sync_run_sources_source_record_key", "source_record_key"
        ),
    )

    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("weather_sync_runs.run_id", ondelete="RESTRICT"), primary_key=True
    )
    source_record_key: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("weather_source_records.source_record_key", ondelete="RESTRICT"),
        primary_key=True,
    )
    recorded_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)


#: 관리 화면에서 저장한 외부 API 키. 열과 읽기·쓰기 규칙은 common ``provider_keys``가 갖는다.
PUBLIC_API_KEY_TABLES = public_api_key_tables(Base.metadata, name="weather_public_api_keys")
PROVIDER_KEYS_TABLE = provider_key_table(Base.metadata, name="weather_provider_keys")

#: 관리 화면에서 바꾼 수집 주기와, 실행마다 잰 CPU·메모리·DB 사용. 열과 규칙은 common이 갖는다.
SCHEDULE_SETTINGS_TABLE = schedule_settings_table(Base.metadata)
COLLECTION_LOAD_TABLES = collection_load_tables(Base.metadata)


class OutboundRateRow(Base):
    """외부 호출의 하루 횟수. 열은 common ``rate_state_ddl``과 같고 ``PgRateLimiter``가 쓴다."""

    __tablename__ = "weather_outbound_rate"

    key: Mapped[str] = mapped_column(Text, primary_key=True)
    minute_start: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    minute_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    minute_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    day: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("''"))
    day_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))


class AdminAuthEventRow(Base):
    """관리자 웹 로그인·로그아웃 기록(설정 화면의 "로그인 기록").

    Next.js 서버가 admin token 경로로만 남긴다. 비밀번호·세션 값은 담지 않는다.
    """

    __tablename__ = "weather_admin_auth_events"
    __table_args__ = (
        CheckConstraint(
            "event_type IN ('login', 'logout')", name="ck_weather_admin_auth_events_type"
        ),
        CheckConstraint(
            "outcome IN ('success', 'failure')", name="ck_weather_admin_auth_events_outcome"
        ),
        Index("ix_weather_admin_auth_events_at", "at", "id"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True
    )
    at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    event_type: Mapped[str] = mapped_column(String(16), nullable=False)
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)
    username: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    client: Mapped[str | None] = mapped_column(String(64), nullable=True)


class AdminAuditEventRow(Base):
    """관리자 설정 변경 감사 기록. 비밀값은 저장 전에 ``"***"``로 가린다."""

    __tablename__ = "weather_admin_audit_events"
    __table_args__ = (Index("ix_weather_admin_audit_events_at", "at", "id"),)

    id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True
    )
    at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    actor: Mapped[str] = mapped_column(String(64), nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    target: Mapped[str | None] = mapped_column(String(120), nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=dict, server_default=text("'{}'")
    )


class AdminSessionRevocationRow(Base):
    """Durable logout markers for signed admin UI sessions.

    The browser session value itself is never stored.  A SHA-256 digest is
    sufficient for an exact lookup and keeps database dumps free of bearer
    tokens.  Expired markers are removed on lookup/write.
    """

    __tablename__ = "weather_admin_session_revocations"

    session_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    expires_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    created_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)


class AdminLoginRateLimitRow(Base):
    """Shared login-failure bucket for every web replica.

    Only a SHA-256 bucket identifier is retained.  The source IP and attempted
    username never cross the API boundary, while the row makes the five-failure
    window survive a Next.js restart or a request landing on another replica.
    """

    __tablename__ = "weather_admin_login_rate_limits"
    __table_args__ = (Index("ix_weather_admin_login_rate_limits_updated", "updated_at"),)

    bucket_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    failure_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    window_started_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(AwareDateTime(), nullable=False)


#: 로그인 기록 보존 기간(일). 새 기록을 남길 때 이보다 오래된 행을 지운다.
ADMIN_AUTH_EVENT_RETENTION_DAYS = 365


def _payload_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(
            payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()


def _canonical_datetime(value: datetime | None) -> datetime | None:
    """Normalize equivalent aware instants before DB comparison/identity."""
    if value is None:
        return None
    if value.tzinfo is None:
        raise ValueError("datetime은 timezone-aware여야 합니다.")
    return value.astimezone(UTC)


def _canonical_row_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        return value
    return _canonical_datetime(value)


def _metric_source_key(value: WeatherValue) -> str:
    """Legacy/custom DTO도 안정적인 local lineage를 갖도록 한다.

    Dagster는 실제 KMA response hash를 명시적으로 전달한다. 이 fallback은
    수동 fixture나 API 테스트에서만 사용하며 전체 response인 것처럼 가장하지
    않도록 ``metric_row`` entity type으로 기록한다.
    """
    identity = list(value.identity())
    if identity[6] is not None:
        identity[6] = identity[6].astimezone(UTC).isoformat()
    canonical = json.dumps(
        [value.provider, value.dataset_key, value.location_id, identity, value.payload],
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return "sr_local_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:48]


#: Transaction-local opt-in that lets retention delete expired history.
#:
#: History is append-only because a fact must never be quietly rewritten, and
#: that is why the trigger exists.  Ageing rows out is a different operation: it
#: removes whole rows that are past the retention window, and it never alters a
#: row that stays.  Rather than dropping the trigger for the duration -- which
#: would open UPDATE as well, on every session, for as long as the purge runs --
#: the guard reads a setting that only the purge sets, only for DELETE, and only
#: inside its own transaction.  ``SET LOCAL`` means an error or a rollback takes
#: the permission with it.
#: ``create_schema`` builds a small window and leans on the DEFAULT partition
#: for the rest.  Fixtures date facts years out on purpose, and covering that
#: range literally meant 800 partitions per schema build -- paid by nearly every
#: test, to exercise nothing.  Anything outside the window still inserts; it
#: simply lands in DEFAULT, which the partition tests target directly.
SCHEMA_PARTITION_PAST_DAYS = 3
SCHEMA_PARTITION_FUTURE_DAYS = 3

#: Attempts for one partition-DDL step (one day created, one day detached,
#: one detached day dropped) before it is deferred to the next nightly run.
PARTITION_DDL_ATTEMPTS = 6
#: The longest pause before an attempt.  It is spent watching for a moment
#: when no other session holds the fact table or its source records
#: (``_await_quiet_tables``), and ends as soon as one comes: an attempt made
#: then usually succeeds at once, while one made blind queues behind every
#: open ingest transaction and makes each newcomer queue behind it for a
#: whole lock timeout.  2026-10-02..05 the blind attempts, twenty in two
#: minutes, all lost; collectors publish in overlapping transactions of up to
#: about a minute, with quiet gaps of seconds between bursts.
#: 2026-11-24(L3)부터 첫 시도 앞에서도 기다린다. 그 전에는 첫 시도만 눈먼 채로 해서
#: 수집 뒤에 lock 상한만큼 줄을 서고 그 뒤에 지도 reader를 세웠다.
PARTITION_DDL_RETRY_SECONDS = 30.0
#: 단기예보 보존 검사(``_preserve_short_forecast_partition``)의 문장 상한(ms).
#: 2026-11-24(L1·L2)부터 표 lock 없이 먼저 실행하므로 이 시간 동안 누구도 막지 않는다.
PARTITION_GUARD_STATEMENT_TIMEOUT_MS = 5000
#: ACCESS EXCLUSIVE를 쥔 뒤 같은 보존 검사를 다시 할 때의 문장 상한(ms).
#: 이미 한 번 읽은 부분 인덱스의 머리를 다시 확인할 뿐이라 짧다. 넘기면 지도 reader를
#: lock 뒤에 더 세우지 않고 lock 경합에 진 시도처럼 rollback한다(``PartitionRecheckTimedOut``).
PARTITION_RECHECK_STATEMENT_TIMEOUT_MS = 300
#: How often ``_await_quiet_tables`` looks at ``pg_locks``.
PARTITION_DDL_QUIET_POLL_SECONDS = 0.2
#: What a partition-DDL step waits to find unlocked by anyone else: every
#: ingest transaction holds both for its whole length.
_PARTITION_DDL_HOT_TABLES = (VALUES_TABLE, "weather_source_records")
#: The drop of a detached day also needs ACCESS EXCLUSIVE on the locations the
#: API reads, so only that step waits for them too.  Create and detach take
#: SHARE ROW EXCLUSIVE there, which readers do not block: waiting on them
#: would only slow every retry and trip the circuit breaker sooner.
_DETACHED_DROP_HOT_TABLES = (*_PARTITION_DDL_HOT_TABLES, "weather_locations")
#: Consecutive deferred steps after which a run stops trying (and reports the
#: rest as deferred), so a backlog of lost races cannot eat the run's 2h cap.
#: Counted per breaker (``PARTITION_DDL_BREAKERS``): forward creation runs
#: first, and with one shared count three lost forward days stopped the run
#: before any expired day was tried -- retention starved, unmarked, and green.
PARTITION_DDL_DEFERRAL_LIMIT = 3
PARTITION_DDL_BREAKERS = ("forward", "retention")
#: The deferral mark (``COMMENT ON TABLE``) gets a few short tries: it needs
#: SHARE UPDATE EXCLUSIVE on the expired day, which only autovacuum or other
#: DDL hold.  The timeout is deliberately below ``deadlock_timeout`` (unlike
#: ``ddl_lock_timeout_ms``): a longer autovacuum on that day wins all three
#: tries rather than being cancelled for a comment.  A mark that still loses
#: is reported (``partitions_unmarked``) and handed to the next run instead.
DEFERRAL_MARK_ATTEMPTS = 3
DEFERRAL_MARK_LOCK_TIMEOUT_MS = 500
DEFERRAL_MARK_RETRY_SECONDS = 1.0

#: Lock-race retries for one ingest transaction.  Every ingest runs under
#: ``ddl_lock_timeout_ms`` (three ``deadlock_timeout``s), the same bound the
#: partition DDL uses: a writer behind another writer's short publish waits it
#: out, but a writer behind a pathological holder gives up, rolls back and
#: retries instead of queueing for hours (2026-10-02: three KMA jobs waited
#: 2h+ behind one 4h publish).  About a minute in all, like the DDL.
INGEST_LOCK_ATTEMPTS = 20
INGEST_LOCK_RETRY_SECONDS = 3.0

#: 수집 writer transaction의 문장 하나 상한(ms, 2026-11-24 Map 호출 검토 L5). 보고서 권고(30초)가
#: 아니라 300초인 이유: odroid KMA 단기예보 게시는 run당 384~441천 fact에 5,539~7,881초(weather
#: PR #286의 14일 운영 조회, 2,500 fact chunk 약 160개 → chunk 하나 평균 약 45초)이고, n150
#: 디스크 대기 때는 chunk 하나가 수 분이었다(``docs/architecture/dagster-boundary.md``). 문장
#: 하나가 정상 chunk 전체 평균을 넘는 일은 드물지만, 30초 상한은 디스크가 밀릴 때 정상 문장을 거짓
#: 실패시켜 몇 시간짜리 run 전체를 버린다. 300초는 그 최악 chunk 평균(약 150초)의 두 배이며, 계획
#: 회귀로 fact 표를 훑는 문장이 location lock을 몇 시간 쥐는 일(2026-10-02)을 5분으로 끊는다.
#: 수집 경로에서만 걸고 넘기면 재시도하지 않고 그 chunk를 실패시킨다(같은 문장은 다시 느리다).
INGEST_STATEMENT_TIMEOUT_MS = 300_000
#: 수집 writer transaction이 문장 사이에서 쉬는 상한(ms, L5). transaction 안의 Python 일(원천
#: 정규화 묶음, export chunk 준비)은 보통 1초 미만이고, provider HTTP와 재시도 휴지는 transaction
#: 밖이다. 프로세스가 멈추거나 연결이 끊긴 채 lock을 쥔 writer를 서버가 60초 뒤 끊는다. 공개 읽기와
#: export 읽기 transaction에는 걸지 않는다.
INGEST_IDLE_IN_TRANSACTION_TIMEOUT_MS = 60_000

#: Rows per set-based projection upsert statement (10 array parameters each).
PROJECTION_UPSERT_ROWS = 1000
#: 새 fact 배치의 행 수(완전한 psycopg 배치는 COPY, 그 밖은 executemany).
_FACT_INSERT_ROWS = 1000


def _fact_copy_target(cursor, context) -> str | None:
    """표시한 fact INSERT를 대신할 ``COPY`` 문장. 그럴 수 없는 문맥이면 None."""
    compiled = context.compiled
    table = WeatherValueRow.__table__
    if (
        context.dialect.name != "postgresql" or context.dialect.driver != "psycopg"
        or compiled is None or not compiled.isinsert or compiled.statement.table is not table
        or compiled.returning
    ):
        return None
    if cursor.connection.pgconn.pipeline_status:
        return None  # 명시 pipeline 안에서는 기존 executemany를 유지한다.
    translation = context.execution_options.get("schema_translate_map") or {}
    schema = translation.get(table.schema, table.schema)
    if table.schema in translation and not schema:
        return None  # 명시적 기본 schema 번역은 dialect의 해석을 그대로 사용한다.
    quote = context.dialect.identifier_preparer
    target = quote.quote(table.name)
    if schema is not None:
        target = quote.quote_schema(schema) + "." + target
    names = ",".join(quote.quote(name) for name in _FACT_COPY_COLUMNS)
    return "COPY " + target + " (" + names + ") FROM STDIN"


def _copy_weather_fact_rows(cursor, _statement, _parameters, context):
    """``_insert_pending_facts_session``이 열 순서 tuple로 미리 만든 행을 COPY한다.

    행은 execution option ``weather_fact_copy_rows``로 온다. SQLAlchemy는 첫 행 하나만 bind 처리한
    단건 INSERT 문맥으로 부르므로(``do_execute``) 오류 변환·disconnect·문장 hook은 기존 경계
    그대로이고, 행·열별 bind 처리 비용만 없다.
    """
    rows = context.execution_options.get("weather_fact_copy_rows")
    if rows is None:
        return None
    statement = _fact_copy_target(cursor, context)
    if statement is None:
        # 첫 행만 INSERT되는 일이 없게 멈춘다. 호출자가 COPY 가능한 문맥에서만 표시한다.
        raise RuntimeError("weather fact COPY 행 묶음을 보낼 수 없는 문맥입니다.")
    with cursor.copy(statement) as copy:
        for row in rows:
            copy.write_row(row)
    return True


def _copy_weather_facts(cursor, _statement, parameters, context):
    """표시한 완전한 fact 배치만 COPY로 보낸다. SQLAlchemy의 오류·계측 경계 안이다."""
    if context.execution_options.get("weather_fact_copy") is not True:
        return None
    if not parameters or len(parameters) > _FACT_INSERT_ROWS:
        return None
    columns = tuple(WeatherValueRow.__table__.columns.keys())
    expected = set(columns)
    if any(not isinstance(row, Mapping) or row.keys() != expected for row in parameters):
        return None  # default/부분 INSERT는 기존 dialect가 처리한다.
    statement = _fact_copy_target(cursor, context)
    if statement is None:
        return None
    # parameters는 SQLAlchemy가 timezone·JSON 등의 bind processor를 적용한 결과다.
    # commit/rollback/예외 변환·disconnect 처리는 호출한 Engine/Session에 남긴다.
    with cursor.copy(statement) as copy:
        for row in parameters:
            copy.write_row(tuple(row[name] for name in columns))
    return True

#: 새 fact COPY의 열 순서·문장과 bind 처리가 있는 열(``_insert_pending_facts_session``).
_FACT_COPY_COLUMNS: tuple[str, ...] = tuple(WeatherValueRow.__table__.columns.keys())
_FACT_COPY_COLUMN_SET = frozenset(_FACT_COPY_COLUMNS)
_FACT_AWARE_COLUMNS = frozenset(
    column.key for column in WeatherValueRow.__table__.columns
    if isinstance(column.type, AwareDateTime)
)
_FACT_JSON_COLUMNS = frozenset(
    column.key for column in WeatherValueRow.__table__.columns if isinstance(column.type, JSON)
)


def _fact_copy_row(row: Mapping[str, Any], columns: tuple[str, ...]) -> tuple[Any, ...] | None:
    """COPY 열 순서 tuple. 열 형의 bind 처리(aware 시각 확인·JSON 감싸기)를 같게 한다.

    naive 시각이면 None — 호출자가 그 묶음을 기존 경로로 보내 SQLAlchemy가 같은 오류
    (``StatementError``)를 내게 한다. JSON 열은 None도 SQLAlchemy ``JSON``(``none_as_null``
    꺼짐)처럼
    JSON ``null``로 감싼다(SQL NULL이 아니다 — 열이 NOT NULL이다).
    """
    values = []
    for name in columns:
        value = row[name]
        if name in _FACT_JSON_COLUMNS:
            value = PsycopgJson(value)
        elif value is not None and name in _FACT_AWARE_COLUMNS and value.tzinfo is None:
            return None
        values.append(value)
    return tuple(values)


_T = TypeVar("_T")

#: A running sync row whose heartbeat is older than this is presumed dead:
#: the reconcilers recover it, and an overlapping start fails rather than
#: skips (see ``SyncRunAlreadyActive``).
SYNC_RUN_LEASE_MINUTES = 180

#: 예산 있는 회수 순회(``reconcile_interrupted_sync_runs_within``)가 새 page를 시작하려면
#: 남아 있어야 하는 초. page 읽기 1건과 CAS 쓰기 1건(각 statement_timeout 10초)에 뒤따르는
#: 정체 행 조회 1건(10초)까지 들어가는 값이다. 연결 획득(pool/connect timeout)과 orchestrator
#: 조회 시간은 넣지 않았다 -- 그것까지 길어지면 tick이 예산을 넘어 ``DeadlineExceeded``로
#: 기록되고, 그것이 이어지면 정체 경보가 된다. 예비 시간은 상한이 아니라 보통의 여유다.
RECONCILE_PAGE_RESERVE_SECONDS = 30.0
#: 행 하나를 더 분류하려면 남아 있어야 하는 초. 이미 분류한 행의 CAS 쓰기와 정체 행
#: 조회가 예산 안에서 끝나도록 남긴다.
RECONCILE_ROW_RESERVE_SECONDS = 20.0


@dataclass(frozen=True)
class InterruptedReconcileProgress:
    """예산 안에서 멈춘 회수 순회의 결과.

    ``resume_after``는 다음 순회가 이어 갈 keyset 위치이며 None이면 처음부터다. 끝까지
    돌았거나 첫 page도 시작하지 못한 경우가 None이다. 위치 뒤의 행은 다음 순회가, 위치
    앞에 늦게 끼어든 행은 처음으로 되돌아간 순회가 본다 -- 빠지는 행은 없다.
    """

    recovered: int
    resume_after: tuple[datetime, str] | None
    pages_checked: int = 0


@dataclass(frozen=True)
class StuckSyncRun:
    """lease가 지난 running 행. 회수 뒤에도 남아 있으면 worker가 살아서 멈춘 것이다."""

    run_id: str
    provider: str
    dataset_key: str
    orchestrator_run_id: str | None
    heartbeat_at: datetime


class PartitionRecheckTimedOut(RuntimeError):
    """ACCESS EXCLUSIVE를 쥔 뒤의 짧은 단기예보 보존 재확인이 상한을 넘었다.

    보존 여부를 확정하지 못했으므로 DDL은 하지 않는다. 지도 reader를 lock 뒤에 더 세워 두지
    않고, lock 경합에 진 시도처럼 rollback한 뒤 조용한 순간에 다시 시도하거나 다음 실행으로
    연기한다(``WeatherRepository._attempt_partition_ddl``). ``error``는 원래의 57014다.
    """

    def __init__(self, name: str, error: OperationalError) -> None:
        super().__init__(f"{name}: 단기예보 보존 재확인이 상한을 넘었습니다.")
        self.name = name
        self.error = error


def _ddl_loss_reason(error: BaseException | None) -> str:
    """진 partition-DDL 시도 하나를 운영자가 읽을 한 줄로: sqlstate, 진 문장, 차단자 종류.

    2026-12-03·04 odroid의 보존 실패는 run 기록에 "deferred"만 남아, 진 lock이
    ``weather_current_values``의 ACCESS EXCLUSIVE였다는 것을 PostgreSQL 서버 log에서 찾아야 했다.
    """
    if error is None:
        return "unknown"
    sqlstate = original_sqlstate(error) or "-"
    statement = " ".join(str(getattr(error, "statement", "") or "").split())[:120]
    notes = "; ".join(getattr(error, "__notes__", ()) or ())
    return " | ".join(part for part in (sqlstate, statement, notes) if part)


class SyncRunAlreadyActive(RuntimeError):
    """A live run of the same provider/dataset holds the slot.

    Raised by ``start_sync_run`` when the running row's heartbeat is inside
    the lease: the earlier run is doing the work, so the new one has nothing
    to add and the Dagster boundary ends it as a recorded skip.  A row whose
    lease has expired raises a plain ``RuntimeError`` instead -- that run is
    not doing the work any more, which is a failure somebody should see.
    Still a ``RuntimeError``, so a caller that knows only that one stops as
    before.
    """

    def __init__(
        self,
        *,
        provider: str,
        dataset_key: str,
        active_run_id: str | None,
        heartbeat_at: datetime | None,
    ) -> None:
        self.provider = provider
        self.dataset_key = dataset_key
        self.active_run_id = active_run_id
        self.heartbeat_at = heartbeat_at
        super().__init__(
            "동일 provider/dataset 실행이 이미 진행 중입니다: "
            f"{active_run_id or '(concurrent insert)'}"
        )



def _iso_or_none(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


_EXPORT_NUMBER_STEP = Decimal("0.0001")


def _export_point_model(row: Any) -> WeatherValue:
    """저장된(또는 이번 배치가 넣는) fact 행의 export point 모델 — ``_value_model``과 같은 dump.

    행은 저장 전에 ``WeatherValue`` 검증을 지난 값이다. 검증을 다시 돌리지 않고(``model_construct``)
    검증이 바꾸는 것(``forecast_style``·``timeline_bucket`` Enum, ``value_number``의 NUMERIC(14,4)
    반올림)만 같게 맞춘다. payload는 export point에 들어가지 않아 싣지 않는다. 단기예보 run 한 번에
    약 37만 번 불린다(시험이 ``_value_model`` dump와 대조한다).
    """
    number = row.value_number
    return WeatherValue.model_construct(
        location_id=row.location_id,
        provider=row.provider,
        dataset_key=row.dataset_key,
        weather_domain=row.weather_domain,
        forecast_style=ForecastStyle(row.forecast_style),
        timeline_bucket=(
            TimelineBucket(row.timeline_bucket) if row.timeline_bucket is not None else None
        ),
        metric_key=row.metric_key,
        metric_name=row.metric_name,
        source_metric_key=row.source_metric_key,
        source_metric_name=row.source_metric_name,
        value_number=(
            Decimal(number).quantize(_EXPORT_NUMBER_STEP, rounding=ROUND_HALF_UP)
            if number is not None else None
        ),
        value_text=row.value_text,
        unit=row.unit,
        severity=row.severity,
        issued_at=row.issued_at,
        valid_at=row.valid_at,
        valid_from=row.valid_from,
        valid_until=row.valid_until,
        observed_at=row.observed_at,
        target_at=row.target_at,
        known_at=row.known_at,
        normalization_version=row.normalization_version,
        payload={},
        collected_at=row.collected_at,
        source_record_key=row.source_record_key,
    )


def _digest_or_raise(value: str | Exception | None, facts: Sequence[WeatherValue]) -> str:
    if value is None:
        return normalization_input_digest(facts)
    if isinstance(value, Exception):
        raise value
    return value


@dataclass(frozen=True, slots=True)
class _NewFactRow:
    """이번 배치가 새로 넣는 fact의 열 값(``WeatherValueRow``와 같은 속성 이름).

    배치 안 재수집 비교(``_insert_value_session``)와 export point
    (``_value_model``)는 속성만 읽으므로 ORM 계측 객체 대신 이것을 쓴다.
    저장은 bulk Core INSERT 한 번이다.
    """

    value_id: str
    location_id: str
    provider: str
    dataset_key: str
    weather_domain: str
    forecast_style: str
    timeline_bucket: str | None
    metric_key: str
    metric_name: str | None
    source_metric_key: str | None
    source_metric_name: str | None
    value_number: Any
    value_text: str | None
    unit: str | None
    severity: str | None
    issued_at: datetime | None
    valid_at: datetime | None
    valid_from: datetime | None
    valid_until: datetime | None
    observed_at: datetime | None
    target_at: datetime | None
    known_at: datetime | None
    normalization_version: str
    payload: dict[str, Any]
    collected_at: datetime | None
    source_record_key: str


@dataclass(frozen=True, slots=True)
class _ResolvedFact:
    """A fact with its canonical identity, resolved against its source record."""

    value: WeatherValue
    source_key: str
    value_id: str
    target_at: datetime | None
    known_at: datetime | None
    collected_at: datetime | None
    #: The source record existed before this batch: the fact is a replay of
    #: a response seen earlier, dated by that first fetch (see
    #: ``_redate_forgotten_replays_session``).  ``False`` for a source this
    #: batch inserted, however old its ``fetched_at``.
    replayed: bool = False
    #: 원천 행이 저장된 시각(``imported_at``). 그 원천을 인용하는 fact의 재입장 시각은 이보다
    #: 이를 수 없다(``_readmit_retained_short_session``의 조회 하한).
    source_imported_at: datetime | None = None

    @property
    def logical_key(self) -> tuple[Any, ...]:
        value = self.value
        return (
            value.location_id,
            value.provider,
            value.dataset_key,
            value.weather_domain,
            value.forecast_style.value,
            value.metric_key,
            self.target_at,
        )

    @property
    def revision_order(self) -> tuple[datetime, str, str]:
        # Python compares ``str`` by code point, which is UTF-8 byte order:
        # the projection upsert compares the same keys under COLLATE "C".
        return (
            self.known_at or datetime.min.replace(tzinfo=UTC),
            self.source_key,
            self.value_id,
        )


#: Point the projection at the newest revision of each logical point.  The
#: compare-and-set is in the statement itself, so it is atomic per row: an
#: older revision arriving late never replaces a newer pointer, whatever the
#: interleaving.  The ordering is ``_ResolvedFact.revision_order`` --
#: ``known_at``, then ``source_record_key``, then ``value_id`` -- with the
#: strings compared bytewise (COLLATE "C") as Python compares them.  같은 판(또는 옛 판)이
#: 다시 오면 조건이 거짓이라 행을 쓰지 않는다(값이 같은 재수집은 쓰기 0).
#: 충돌 판정은 기본키(논리 지점)이고, 바뀌는 세 열은 색인에 없으므로 갱신은 HOT이다(ADR-109).
#: 0052 전에는 ``source_record_key``가 NULL인 옛 포인터를 위해 fact를 다시 읽는 부속 조회가
#: 있었다. 0052가 NULL을 채우고 NOT NULL로 올려 그 조회를 지웠다.
PROJECTION_UPSERT_SQL = """
INSERT INTO weather_current_values AS cv (
    value_id, location_id, provider, dataset_key, weather_domain,
    forecast_style, metric_key, target_at, known_at, source_record_key
)
SELECT r->>0, r->>1, r->>2, r->>3, r->>4, r->>5, r->>6,
       CAST(r->>7 AS timestamptz), CAST(r->>8 AS timestamptz), r->>9
FROM json_array_elements(CAST(:rows AS json)) AS r
ON CONFLICT ON CONSTRAINT weather_current_values_pkey DO UPDATE
SET value_id = EXCLUDED.value_id,
    known_at = EXCLUDED.known_at,
    source_record_key = EXCLUDED.source_record_key
WHERE (
    EXCLUDED.known_at,
    EXCLUDED.source_record_key COLLATE "C",
    EXCLUDED.value_id COLLATE "C"
) > (
    cv.known_at,
    cv.source_record_key COLLATE "C",
    cv.value_id COLLATE "C"
)
"""

PURGE_GUC = "kortravelweather.purge"

#: 야간 정리 batch를 실패 대신 연기하는 SQLSTATE: 문장 timeout/취소(57014),
#: 잠금 timeout(55P03), deadlock(40P01). 그 batch만 rollback되고 앞 commit은 유효하다.
_PURGE_DEFERRABLE = frozenset({"57014", "55P03", "40P01"})

#: Delete a source record once nothing still cites it. Three ``NOT EXISTS``
#: subqueries key on ``source_record_key``, served by
#: ``ix_weather_values_source_record_key`` and
#: ``ix_weather_sync_run_sources_source_record_key``; a test binds this exact
#: string to those indexes so a future edit cannot silently reintroduce the
#: full scan those indexes exist to avoid. Regional events use
#: ix_weather_alert_events_source as their third lineage reference.
PURGE_SOURCE_RECORDS_SQL = (
    "DELETE FROM weather_source_records sr "
    "WHERE sr.fetched_at < :cutoff "
    "  AND NOT EXISTS ("
    "    SELECT 1 FROM weather_values wv "
    "    WHERE wv.source_record_key = sr.source_record_key) "
    "  AND NOT EXISTS ("
    "    SELECT 1 FROM weather_sync_run_sources rs "
    "    WHERE rs.source_record_key = sr.source_record_key) "
    "  AND NOT EXISTS ("
    "    SELECT 1 FROM weather_alert_events ae "
    "    WHERE ae.source_record_key = sr.source_record_key)"
)

#: 야간 이력 정리의 현재값 포인터·원천 기록 삭제를 나누는 batch(2026-11-24 Map 호출 검토 L4).
#: 예전에는 둘 다 상한 없는 단일 DELETE였다. 밀린 뒤 첫 실행이면 수백만 행의 WAL·bloat가 한
#: transaction에 몰리고, 그동안 같은 포인터 행을 쓰는 수집 CAS가 그 행 lock 뒤에 줄을 섰다.
#: 지금은 기본키 순서의 keyset batch마다 commit하고, batch마다 아래 문장·lock 상한을 건다.
#: 1,000행은 옛 단기예보 행 정리(ADR-110이 걷어냈다)와 같은 크기였다. 그쪽 운영 실측
#: (약 3초/1,000행)이 10초 문장 상한 안에 들었다.
HISTORY_PURGE_BATCH_ROWS = 1000
HISTORY_PURGE_STATEMENT_TIMEOUT_MS = 10_000
HISTORY_PURGE_LOCK_TIMEOUT_MS = 1_000
#: batch 하나가 lock/statement timeout·deadlock에 지면 rollback한 뒤 같은 위치에서 다시 시도하는
#: 횟수와 첫 휴지(초, 시도마다 두 배). 모두 지면 그 단계의 나머지는 다음 실행에 맡긴다.
HISTORY_PURGE_BATCH_ATTEMPTS = 4
HISTORY_PURGE_RETRY_SECONDS = 2.0
#: 원천 정리 한 실행의 시간 예산(초). 수집 run에 연결된 원천(``weather_sync_run_sources``)은
#: 지우지 않고 그 연결 행을 지우는 코드도 없다. Dagster 수집기는 모든 원천에 run을 붙이므로
#: ``fetched_at < cutoff`` 후보는 보존 기간보다 오래된 원천 이력 거의 전부이고 날마다 늘지만
#: 거의 지워지지 않는다. 그래서 한 실행이 이력 전체를 훑지 않고 이 예산만큼 읽은 뒤 keyset
#: 위치(``PurgeReport.sources_resume_after``)를 남기고, 다음 실행이 거기서 이어 읽는다(끝에
#: 닿으면 처음부터). 1,800초는 ``weather_retention_job`` 실행 상한 7,200초의 1/4로, 앞 단계
#: (파티션 DDL 재시도·FK 검증)에 나머지를 남긴다. 운영 원천 수와 batch 시간은 재지 않았다.
HISTORY_SOURCE_PURGE_BUDGET_SECONDS = 1800.0

#: ``SHORT_FORECAST_PREDICATE``를 fact 별칭 ``wv``로 한정한 형태(포인터 정리의 보존 조건).
_QUALIFIED_SHORT_FORECAST_PREDICATE = (
    SHORT_FORECAST_PREDICATE.replace("provider =", "wv.provider =")
    .replace("dataset_key =", "wv.dataset_key =")
    .replace("weather_domain =", "wv.weather_domain =")
    .replace("forecast_style =", "wv.forecast_style =")
    .replace("valid_at IS", "wv.valid_at IS")
)


def _keyset_purge_sql(
    *, table: str, alias: str, key: str, cutoff_column: str, resume: bool, delete_where: str
) -> str:
    """keyset batch 한 번: 후보를 고르고, 그중 ``delete_where``를 만족하는 행만 지운다.

    후보는 ``cutoff_column < :cutoff``인 행을 기본키 ``key`` 순서로 ``HISTORY_PURGE_BATCH_ROWS``개
    (``resume``이면 ``:after`` 뒤부터)다. 결과 한 행은 (후보 수, 마지막 후보 키, 지운 수)다. 후보
    수가 batch보다 적으면 남은 후보가 없다. 지우지 않은 후보(보존·인용 중)도 위치를 넘기므로
    다음 batch가 같은 행을 다시 읽지 않는다. LIMIT은 상수로 넣는다(prepared 문장의 generic
    plan이 매개변수 LIMIT을 행의 10%로 추정해 기본키 순서 대신 전체 정렬을 고르지 않게).
    DELETE는 후보 키 배열(``= ANY``)로 기본키를 찾아간다. ``IN (SELECT ...)`` semi-join은 후보
    추정이 작을 때 표를 훑는 hash join으로 갈 수 있다.
    """
    after = f" AND c.{key} > :after" if resume else ""
    return (
        "WITH candidates AS MATERIALIZED ("
        f" SELECT c.{key} AS candidate_key FROM {table} c"
        f" WHERE c.{cutoff_column} < :cutoff{after}"
        f" ORDER BY c.{key} LIMIT {int(HISTORY_PURGE_BATCH_ROWS)}"
        "), deleted AS ("
        f"{delete_where} AND {alias}.{key} = ANY(ARRAY(SELECT candidate_key FROM candidates))"
        " RETURNING 1"
        ") SELECT (SELECT count(*) FROM candidates),"
        " (SELECT max(candidate_key) FROM candidates),"
        " (SELECT count(*) FROM deleted)"
    )


#: 포인터 정리 batch 하나가 읽는 heap page 수(8 KiB page, 16 MiB). 포인터 표에는 ``known_at``
#: 색인이 없다(HOT, ADR-109). fillfactor 50에서 page당 약 15행이라 batch 하나가 약 3만 행을
#: 읽고, 운영 크기(약 900만 행)는 약 300 batch다. batch 문장 상한(10초)에 순차 읽기 16 MiB가
#: 넉넉히 든다.
POINTER_PURGE_BATCH_BLOCKS = 2048


#: 단기예보 포인터(fact의 ``SHORT_FORECAST_PREDICATE``와 같은 상수)를 포인터 별칭 ``cv``로 고른다.
_POINTER_SHORT_FORECAST = (
    "cv.provider = 'python-kma-api' AND cv.dataset_key = 'kma_short_forecast' "
    "AND cv.weather_domain = 'kma_short_forecast' AND cv.forecast_style = 'short'"
)


def pointer_purge_sql() -> str:
    """현재값 포인터 정리 한 batch: heap page 범위 하나에서 둘을 지운다.

    1. **만료 포인터**: ``known_at < :cutoff``인 포인터. 지운 뒤 그 일자 partition을 떼어낼
       수 있다. 오래된 known_at이어도 최근 6시간·미래 valid_at의 단기예보를 가리키는 포인터는
       남긴다(그 partition도 보존된다). 수집 CAS가 batch 사이에 포인터를 더 새 판으로 옮겼으면
       DELETE의 known_at 조건을 다시 평가해 지우지 않는다.
    2. **지난 대상시각의 단기예보 포인터**: 대상시각이 6시간 넘게 지난 단기예보 포인터(fact는
       partition과 함께 남는다, ADR-110). 단기예보 행 정리가 fact와 함께 지우던 포인터다 — 남겨
       두면 현재값 읽기(``prefer_current`` fallback·위치별 LIMIT 꼬리·지난 구간 timeline)가 지난
       예보를 고를 수 있고 포인터 표가 위치마다 하루 수백 행씩 는다. 포인터만 보는 조건이라 fact
       조회가 없다. 밤마다 돌므로 지난 예보 포인터는 길어야 하루 남짓 남는다.

    fact는 partition 단위로만 사라지므로 그 partition을 가리키는 포인터는 떼기 전에 1로 지워지고,
    fact 없는 포인터는 생기지 않는다(ADR-109의 불변식).

    범위는 ``[:low_tid, :high_tid)`` page의 TID 범위 읽기(TID Range Scan)다. 0052 전에는
    ``(known_at, value_id)`` 색인 keyset으로 만료 포인터만 읽었지만, 그 색인이 포인터 이동마다
    새 항목을 쓰게 해(HOT 불가) 수집 쓰기 비용이 훨씬 컸다. heap을 한 번 순서대로 읽는 비용은
    밤마다 표 크기(운영 약 5 GB)만큼이다. 결과 한 행은 (지운 수, 표의 지금 page 수)다.
    """
    return (
        "WITH deleted AS ("
        "DELETE FROM weather_current_values cv"
        " WHERE cv.ctid >= CAST(:low_tid AS tid) AND cv.ctid < CAST(:high_tid AS tid)"
        " AND ((cv.known_at < :cutoff "
        "AND NOT EXISTS (SELECT 1 FROM weather_values wv "
        "WHERE wv.value_id = cv.value_id AND wv.known_at = cv.known_at AND "
        + _QUALIFIED_SHORT_FORECAST_PREDICATE
        + " AND wv.valid_at >= :short_cutoff))"
        " OR (" + _POINTER_SHORT_FORECAST + " AND cv.target_at < :short_cutoff))"
        " RETURNING 1"
        ") SELECT (SELECT count(*) FROM deleted),"
        " pg_relation_size('weather_current_values') / current_setting('block_size')::int"
    )


def source_purge_sql(*, resume: bool, held: str = "") -> str:
    """아무것도 인용하지 않는 만료 원천 기록 한 batch를 지운다(``PURGE_SOURCE_RECORDS_SQL``).

    ``held``는 떼어 두고 아직 지우지 못한 표의 인용을 막는 ``NOT EXISTS`` 조건들이다.
    """
    return _keyset_purge_sql(
        table="weather_source_records",
        alias="sr",
        key="source_record_key",
        cutoff_column="fetched_at",
        resume=resume,
        delete_where=PURGE_SOURCE_RECORDS_SQL + held,
    )


@dataclass(frozen=True)
class _HistoryPurgeProgress:
    """keyset batch로 나눈 정리 한 단계의 결과(``WeatherRepository._run_history_purge_batches``).

    ``complete``이면 끝까지 읽었고 ``resume_after``는 None이다. 아니면 예산이 다했거나
    (``deferred=False``) batch가 재시도 끝에도 상한에 졌다(``deferred=True``). 어느 쪽이든
    ``resume_after``에서 다음 실행이 이어 읽는다(None이면 처음부터). 위치는 단계의 keyset
    모양 그대로다(원천은 ``source_record_key`` 문자열, 포인터는 ``(known_at, value_id)``).
    """

    deleted: int
    scanned: int
    complete: bool
    deferred: bool
    resume_after: Any

#: Kept as one string because both schema paths must install it byte-identically
#: -- ``create_schema`` here and the alembic revision -- and
#: ``test_alembic_postgresql_schema_has_shared_safety_contract`` compares them.
IMMUTABLE_ROW_FUNCTION_SQL = f"""
CREATE OR REPLACE FUNCTION weather_immutable_row() RETURNS trigger
LANGUAGE plpgsql AS $$ BEGIN
  IF TG_OP = 'DELETE'
     AND current_setting('{PURGE_GUC}', true) = 'on' THEN
    RETURN OLD;
  END IF;
  RAISE EXCEPTION '% is immutable', TG_TABLE_NAME;
END; $$;
"""


def install_immutability_triggers(engine: Engine) -> None:
    """Block direct UPDATE/DELETE of source and weather fact history."""
    if engine.dialect.name != "postgresql":
        raise RuntimeError("weather repository는 PostgreSQL만 지원합니다.")
    with engine.begin() as connection:
        # Not ``exec_driver_sql``: psycopg reads ``%`` in a driver-level string
        # as a placeholder, and the function body needs a literal one for
        # ``RAISE``.  Going through ``text()`` with no parameters keeps the body
        # byte-identical to the alembic revision's, which a test asserts.
        connection.execute(text(IMMUTABLE_ROW_FUNCTION_SQL))
        for table in ("weather_source_records", "weather_values", "weather_alert_events"):
            connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS {table}_immutable ON {table}")
            connection.exec_driver_sql(
                f"CREATE TRIGGER {table}_immutable BEFORE UPDATE OR DELETE ON {table} "
                "FOR EACH ROW EXECUTE FUNCTION weather_immutable_row()"
            )


#: 특보 후보를 다른 구역 복제가 채웠을 때 넓혀 읽는 위치당 후보 상한.
_ALERT_SCAN_MAX = 2048
#: 마커 특보 후보의 첫 조회 배수(예산 × 이 값). 운영 KMA 복제는 위치당 약 27행이었다.
_ALERT_FIRST_SCAN_FACTOR = 4

#: 배치 prefetch의 IN 목록 단위(파일의 다른 묶음 조회와 같은 1000).
_IN_CHUNK = 1000
#: 재입장 조회 상한의 여유. fact의 ``known_at``은 이 저장소가 안 시각이라 이번 배치 시각보다 늦을 수
#: 없지만, 원천 ``fetched_at``은 다른 수집 프로세스의 시계일 수 있다.
_READMIT_CLOCK_SKEW = timedelta(hours=1)
#: 재수집 확인(``_existing_facts_session``)이 한 문장에 묻는 ``(원천, known_at)`` 쌍 수. 쌍마다
#: 원천 하나의 행(단기예보 약 1,500행)을 읽으므로 fact 키 묶음(1,000)보다 작게 둔다.
_SOURCE_PROBE_CHUNK = 100

#: Python ``str.isspace()``가 참인 문자 전부(U+3000이 가장 큼). PostgreSQL ``btrim``은 공백만
#: 지우므로, API ``measurement_point_out``의 ``station_name.strip()`` 판정을 SQL 정규식
#: (이 문자가 아닌 글자가 하나라도 있음)으로 그대로 옮긴다.
_PY_WHITESPACE = "".join(chr(code) for code in range(0x3001) if chr(code).isspace())
_NON_BLANK_PATTERN = f"[^{_PY_WHITESPACE}]"
#: JSON 원문의 NUL 이스케이프와 그 대체값. 길이가 같고 둘 다 공백이 아니다.
_JSON_NUL_ESCAPE = "\\u0000"
_JSON_NUL_STAND_IN = "\\u0001"


def _nul_safe_json(document):
    """``json`` 값에서 ``->``·``->>``를 써도 22P05로 실패하지 않는 같은 모양의 값.

    PostgreSQL ``json``의 ``->``는 문서 전체를 파싱하며 어느 문자열에든 ``\\u0000``이 있으면
    text로 풀 수 없다며 실패한다(관리 API의 임의 ``metadata``로 넣을 수 있다). 그런 행만
    원문 텍스트의 ``\\u0000``을 ``\\u0001``로 바꿔 다시 파싱한다. 앞 글자가 백슬래시
    이스케이프의 짝이어서 바뀐 것이 글자 그대로의 ``u0000``이어도 결과는 유효한 JSON이다. 두
    값 모두 Python ``str.isspace()``가 거짓이므로 공백만인지 판정은 바뀌지 않는다. 다른
    행은 CASE의 else 쪽이라 예전 값을 그대로 쓴다.
    """
    raw = document.cast(Text)
    return case(
        (
            func.strpos(raw, _JSON_NUL_ESCAPE) > 0,
            func.replace(raw, _JSON_NUL_ESCAPE, _JSON_NUL_STAND_IN).cast(JSON),
        ),
        else_=document,
    )


class WeatherRepository:
    """동기 SQLAlchemy repository.

    API의 짧은 read/write와 Dagster의 batch upsert만 수행하므로 호출 경계는
    작고 명시적이다. 장시간 provider I/O는 repository 밖 Dagster가 소유한다.
    """

    def public_location_regions(self, locations: list) -> dict:
        """현재 좌표와 일치하는 저장 역주소의 행정구역만 공개한다."""
        from kortravelcommon.address_providers import VworldKakaoAddressResolver
        from kortravelcommon.reverse_address import AddressTarget
        entries = Base.metadata.tables["reverse_address_entries"]
        if not locations:
            return {}
        targets = {
            r.location_id: AddressTarget(r.location_id, r.longitude, r.latitude).coordinate_key
            for r in locations
        }
        with read_connection(self.engine) as connection:
            rows = connection.execute(select(entries.c.target_key, entries.c.coordinate_key,
                entries.c.payload["region"]["sido"].as_string().label("sido"),
                entries.c.payload["region"]["sigungu"].as_string().label("sigungu"),
            ).where(entries.c.provider_id == VworldKakaoAddressResolver.provider_id,
                    entries.c.status.in_(["ok", "error"]),
                    entries.c.target_key.in_(targets))).mappings()
            return {r["target_key"]: {"sido_name": r["sido"], "sigungu_name": r["sigungu"]}
                    for r in rows if r["coordinate_key"] == targets[r["target_key"]]}

    def refresh_region_locations(self) -> bool:
        """저장 주소로 대표 위치 참조를 원자 갱신한다. 외부 API를 호출하지 않는다."""
        from kortravelcommon.address_providers import VworldKakaoAddressResolver
        from kortravelcommon.reverse_address import AddressTarget

        from .regional_locations import representative_locations

        addresses = Base.metadata.tables["reverse_address_entries"]
        location = WeatherLocationRow.__table__
        with self.engine.begin() as connection:
            # 이 캐시의 writer끼리만 합치며, 원천 수집 writer를 기다리게 하지 않는다.
            acquired = connection.scalar(text("SELECT pg_try_advisory_xact_lock(1465017671, 1)"))
            if not acquired:
                return False
            connection.execute(text("SET LOCAL lock_timeout = '5s'"))
            rows = connection.execute(
                select(
                    location.c.location_id,
                    location.c.longitude,
                    location.c.latitude,
                    location.c.updated_at,
                    addresses.c.coordinate_key,
                    addresses.c.payload["region"]["sido"].as_string().label("sido_name"),
                        addresses.c.payload["region"]["sigungu"].as_string().label("sigungu_name"),
                )
                .join(
                    addresses,
                    and_(
                        addresses.c.target_key == location.c.location_id,
                        addresses.c.provider_id == VworldKakaoAddressResolver.provider_id,
                        addresses.c.status.in_(["ok", "error"]),
                    ),
                )
                .where(location.c.enabled.is_(True))
            ).mappings()
            candidates = [
                row
                for row in rows
                if row["coordinate_key"]
                == AddressTarget(
                    row["location_id"], float(row["longitude"]), float(row["latitude"])
                ).coordinate_key
            ]
            representatives = representative_locations(candidates)
            if len(representatives) > 1000:
                raise ValueError("대표 행정구역 수가 읽기 모델 상한을 넘었습니다")
            # 두 DELETE/INSERT와 상태 publication은 같은 transaction이다.
            # 원본·영구 통계는 건드리지 않는다.
            connection.execute(delete(WeatherRegionLocationRow))
            if representatives:
                connection.execute(insert(WeatherRegionLocationRow), representatives)
            connection.execute(
                delete(WeatherRegionProjectionStateRow).where(
                    WeatherRegionProjectionStateRow.projection_key == "global"
                )
            )
            connection.execute(
                insert(WeatherRegionProjectionStateRow).values(
                    projection_key="global", calculated_at=kst_now(), row_count=len(representatives)
                )
            )
        return True

    def region_locations(self) -> dict[str, Any]:
        """대표 참조와 현재 위치/주소를 읽고 불일치는 전체 catalog fallback으로 돌린다."""
        from kortravelcommon.address_providers import VworldKakaoAddressResolver

        region = WeatherRegionLocationRow.__table__
        location = WeatherLocationRow.__table__
        addresses = Base.metadata.tables["reverse_address_entries"]
        with self.engine.connect().execution_options(
            isolation_level="REPEATABLE READ"
        ) as connection:
            state = (
                connection.execute(
                    select(WeatherRegionProjectionStateRow.__table__).where(
                        WeatherRegionProjectionStateRow.projection_key == "global"
                    )
                )
                .mappings()
                .first()
            )
            if state is None or state["row_count"] == 0 or state["row_count"] > 1000:
                return {"ready": False, "calculated_at": None, "items": []}
            rows = (
                connection.execute(
                    select(
                        region.c.level,
                        region.c.region_key,
                        region.c.label,
                        region.c.sido_name,
                    addresses.c.payload["region"]["sigungu"].as_string().label("sigungu_name"),
                        region.c.member_count,
                        location.c.location_id,
                        location.c.name,
                        location.c.latitude,
                        location.c.longitude,
                        location.c.nx,
                        location.c.ny,
                        location.c.region_code,
                        location.c.enabled,
                    )
                    .join(
                        location,
                        and_(
                            location.c.location_id == region.c.location_id,
                            location.c.updated_at == region.c.location_updated_at,
                            location.c.enabled.is_(True),
                        ),
                    )
                    .join(
                        addresses,
                        and_(
                            addresses.c.target_key == region.c.location_id,
                            addresses.c.provider_id == VworldKakaoAddressResolver.provider_id,
                            addresses.c.status.in_(["ok", "error"]),
                            addresses.c.coordinate_key == region.c.coordinate_key,
                            addresses.c.payload["region"]["sido"].as_string() == region.c.sido_name,
                            or_(
                                region.c.level == "sido",
                                addresses.c.payload["region"]["sigungu"].as_string()
                                == region.c.sigungu_name,
                            ),
                        ),
                    )
                    .order_by(region.c.level, region.c.region_key)
                    .limit(1001)
                )
                .mappings()
                .all()
            )
            if len(rows) != state["row_count"]:
                return {"ready": False, "calculated_at": state["calculated_at"], "items": []}
            items = [
                {
                    "level": row["level"],
                    "region_key": row["region_key"],
                    "label": row["label"],
                    "member_count": row["member_count"],
                    "location": {
                        key: row[key]
                        for key in (
                            "location_id",
                            "name",
                            "latitude",
                            "longitude",
                            "nx",
                            "ny",
                            "region_code",
                            "enabled",
                            "sido_name",
                            "sigungu_name",
                        )
                    }
                    | {"metadata": {}},
                }
                for row in rows
            ]
            return {"ready": True, "calculated_at": state["calculated_at"], "items": items}

    def __init__(
        self, database_url: str, *, export_status_enabled: bool = False,
        application_name: str | None = None,
        ops_sync_events: bool = False,
        pool: tuple[int, int] = (5, 7),
    ) -> None:
        self.orchestrator_run_id: str | None = None
        self._ops_sync_events = ops_sync_events
        self.export_status_enabled = export_status_enabled
        if not database_url.startswith(("postgresql://", "postgresql+psycopg://")):
            raise ValueError("WeatherRepository는 PostgreSQL DSN만 지원합니다.")
        normalized_url = database_url
        if normalized_url.startswith("postgresql://"):
            normalized_url = "postgresql+psycopg://" + normalized_url.removeprefix("postgresql://")
        # Concurrent map/detail reads must not serialize behind one another, and
        # each process must keep a bound on its connections.  ``pool`` is
        # (kept open, extra under load); the API and the collection runs pass
        # their own (``api_db_pool``/``run_db_pool``).
        self.engine: Engine = create_engine(
            normalized_url,
            future=True,
            pool_size=pool[0],
            max_overflow=pool[1],
            pool_timeout=15,
            poolclass=ReadDeadlineQueuePool,
            pool_pre_ping=True,
            # 오류 메시지에 조회 값(좌표, 검색어)을 싣지 않는다.
            hide_parameters=True,
            connect_args={
                "connect_timeout": 10,
                **guc.startup_options(normalized_url, guc.APP_STARTUP_OPTIONS),
                **({"application_name": application_name} if application_name else {}),
            },
        )

        event.listen(self.engine, "do_executemany", _copy_weather_facts)
        event.listen(self.engine, "do_execute", _copy_weather_fact_rows)
        # 공개 읽기 묶음(read_scope) 안의 읽기 세션은 그 연결 하나를 함께 쓴다.
        self._session_factory = ReadScopedSessionmaker(self.engine, expire_on_commit=False)

    def read_scope(self):
        """이 블록 안의 읽기 함수가 연결·transaction 하나를 함께 쓴다(호출 검토 B9).

        공개 API handler가 한 요청의 읽기를 묶을 때 쓴다. 쓰기 함수에는 쓰지 않는다.
        """
        return shared_read(self.engine)

    def create_schema(self) -> None:
        """Build the schema the way ``alembic upgrade head`` would.

        The fact table is partitioned, so creating it is not enough: without
        partitions every insert fails, and a DEFAULT partition alone would mean
        tests never exercise a real one.  The window is deliberately wide --
        fixtures date facts years out.
        """
        from .location_alert_areas import install_area_tracking

        with self.engine.begin() as connection:
            # Alembic 관리 DB에서는 0073이 키 표와 PUBLIC 권한 회수를 함께 적용한다.
            tables = None
            if connection.scalar(text("SELECT to_regclass('public.alembic_version') IS NOT NULL")):
                keys = PUBLIC_API_KEY_TABLES
                managed = {keys.keys, keys.counters, keys.usage}
                tables = [table for table in Base.metadata.tables.values() if table not in managed]
            Base.metadata.create_all(connection, tables=tables)
            install_area_tracking(connection)
        install_immutability_triggers(self.engine)
        today = kst_now().date()
        with self.engine.begin() as connection:
            install_artifact_immutability(connection)
            ensure_default_partition(connection)
            ensure_partitions(
                connection,
                start=today - timedelta(days=SCHEMA_PARTITION_PAST_DAYS),
                end=today + timedelta(days=SCHEMA_PARTITION_FUTURE_DAYS),
            )
        # 공용 운영 콘솔 원장·저장 표(alembic 0059와 같은 현재 DDL). import는 여기서 — 이 모듈을
        # 읽는 모든 프로세스가 DDL 상수를 들고 다닐 이유가 없다.
        from .ops_console import ensure_ops_console_schema

        ensure_ops_console_schema(self.engine)

    def _location_model(self, row: WeatherLocationRow) -> WeatherLocation:
        return WeatherLocation(
            location_id=row.location_id,
            name=row.name,
            latitude=float(row.latitude),
            longitude=float(row.longitude),
            nx=row.nx,
            ny=row.ny,
            region_code=row.region_code,
            enabled=row.enabled,
            metadata=dict(row.metadata_json or {}),
        )

    def _value_model(self, row: WeatherValueRow) -> WeatherValue:
        return WeatherValue(
            location_id=row.location_id,
            provider=row.provider,
            dataset_key=row.dataset_key,
            weather_domain=row.weather_domain,
            forecast_style=row.forecast_style,
            timeline_bucket=row.timeline_bucket,
            metric_key=row.metric_key,
            metric_name=row.metric_name,
            source_metric_key=row.source_metric_key,
            source_metric_name=row.source_metric_name,
            value_number=row.value_number,
            value_text=row.value_text,
            unit=row.unit,
            severity=row.severity,
            issued_at=row.issued_at,
            valid_at=row.valid_at,
            valid_from=row.valid_from,
            valid_until=row.valid_until,
            observed_at=row.observed_at,
            target_at=row.target_at,
            known_at=row.known_at,
            normalization_version=row.normalization_version,
            payload=dict(row.payload or {}),
            collected_at=row.collected_at,
            source_record_key=row.source_record_key,
        )

    def _sync_model(self, row: SyncRunRow) -> SyncRun:
        return SyncRun(
            run_id=row.run_id,
            provider=row.provider,
            dataset_key=row.dataset_key,
            status=row.status,
            started_at=row.started_at,
            heartbeat_at=row.heartbeat_at,
            finished_at=row.finished_at,
            locations_total=row.locations_total,
            grids_fetched=row.grids_fetched,
            mid_groups_fetched=row.mid_groups_fetched,
            requests_fetched=row.requests_fetched,
            values_loaded=row.values_loaded,
            error=row.error,
        )

    @staticmethod
    def _advisory_xact_lock_once(
        session: Session, scope: str, *, shared: bool = False
    ) -> bool:
        """같은 transaction의 advisory scope와 shared/exclusive 모드를 기록한다.

        반복 fact마다 왕복하지 않지만, shared 캐시로 exclusive 승격을 생략하지 않는다.
        이번 호출에서 새 잠금을 얻거나 승격했으면 True다.
        """
        held = WeatherRepository._held_advisory_scopes(session)
        mode = held.get(scope)
        if mode == "exclusive" or (shared and mode == "shared"):
            return False
        lock = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
        session.execute(
            text(f"SELECT {lock}(hashtext(:scope))"), {"scope": scope}
        )
        held[scope] = "shared" if shared else "exclusive"
        return True

    @staticmethod
    def _held_advisory_scopes(session: Session) -> dict[str, str]:
        """The advisory scopes the session's current transaction holds."""
        transaction = session.get_transaction()
        held = session.info.get("advisory_xact_scopes")
        if held is None or held[0] is not transaction:
            held = (transaction, {})
            session.info["advisory_xact_scopes"] = held
        return held[1]

    def _try_lock_location_session(
        self, session: Session, location_id: str, *, shared: bool = False
    ) -> bool:
        """``_lock_location_session`` that only tries the advisory lock.

        Returns whether the transaction holds the location afterwards.  The
        advisory try never waits, so it cannot be the waiting edge of a
        deadlock and a caller taking these in sorted order keeps the ingest's
        lock order.  The location row's lock after it can still
        wait (bounded by the ingest ``lock_timeout``): every writer of that
        row takes the advisory lock first, so it waits only on a writer that
        does not.
        """
        scope = f"location:{location_id}"
        held = self._held_advisory_scopes(session)
        mode = held.get(scope)
        if mode == "exclusive" or (shared and mode == "shared"):
            return True
        lock = "pg_try_advisory_xact_lock_shared" if shared else "pg_try_advisory_xact_lock"
        if not session.execute(
            text(f"SELECT {lock}(hashtext(:scope))"), {"scope": scope}
        ).scalar_one():
            return False
        held[scope] = "shared" if shared else "exclusive"
        session.execute(
            select(WeatherLocationRow.location_id)
            .where(WeatherLocationRow.location_id == location_id)
            .with_for_update(read=shared, key_share=shared)
        ).scalar_one_or_none()
        return True

    def _lock_location_session(
        self, session: Session, location_id: str, *, shared: bool = False
    ) -> None:
        """게시끼리는 anchor를 공유하고 catalog 변경은 배타적으로 직렬화한다."""
        if not self._advisory_xact_lock_once(session, f"location:{location_id}", shared=shared):
            return
        session.execute(
            select(WeatherLocationRow.location_id)
            .where(WeatherLocationRow.location_id == location_id)
            .with_for_update(read=shared, key_share=shared)
        ).scalar_one_or_none()

    def _lock_locations_shared_session(self, session: Session, location_ids: list[str]) -> None:
        """여러 anchor의 공유 잠금. 공유 advisory를 정렬 순서대로 모두 잡은 뒤 row KEY SHARE를
        한 문장(1000개 단위)으로 잡는다.

        ``_lock_location_session(shared=True)``를 위치마다 부르던 것과 같은 잠금 집합이다(예전에는
        위치마다 advisory·row를 번갈아 잡았다). location row를 배타로 잠그는 경로는 모두 배타
        advisory를 먼저 잡으므로, 공유 advisory를 쥔 동안에는 충돌하는 row 잠금이 없어 순환
        대기가 생기지 않는다.
        """
        fresh = [
            location_id
            for location_id in sorted(location_ids)
            if self._advisory_xact_lock_once(session, f"location:{location_id}", shared=True)
        ]
        for offset in range(0, len(fresh), _IN_CHUNK):
            session.execute(
                select(WeatherLocationRow.location_id)
                .where(WeatherLocationRow.location_id.in_(fresh[offset : offset + _IN_CHUNK]))
                .order_by(WeatherLocationRow.location_id)
                .with_for_update(read=True, key_share=True)
            ).all()

    def upsert_location(self, location: WeatherLocation) -> WeatherLocation:
        now = kst_now()
        with self._session_factory.begin() as session:
            self._lock_location_session(session, location.location_id)
            row = session.get(WeatherLocationRow, location.location_id)
            if row is None:
                row = WeatherLocationRow(
                    location_id=location.location_id, created_at=now, updated_at=now
                )
                session.add(row)
            else:
                coordinate_changed = any(
                    current != incoming
                    for current, incoming in (
                        (float(row.latitude), location.latitude),
                        (float(row.longitude), location.longitude),
                        (row.nx, location.nx),
                        (row.ny, location.ny),
                    )
                )
                if (
                    coordinate_changed
                    and session.scalar(
                        select(WeatherValueRow.value_id)
                        .where(WeatherValueRow.location_id == location.location_id)
                        .limit(1)
                    )
                    is not None
                ):
                    raise ValueError(
                        "fact가 있는 location의 좌표/grid는 변경할 수 없습니다. "
                        "새 location_id를 사용하세요."
                    )
            row.name = location.name
            row.latitude = location.latitude
            row.longitude = location.longitude
            row.nx = location.nx
            row.ny = location.ny
            row.region_code = location.region_code
            row.enabled = location.enabled
            row.metadata_json = location.metadata
            row.updated_at = now
        return location

    def create_location(
        self, location: WeatherLocation, *, actor: str | None = None
    ) -> WeatherLocation:
        """Insert a new catalog row without an update-on-conflict path.

        ``actor``를 주면 같은 트랜잭션에서 작업 기록을 남긴다.
        """
        now = kst_now()
        try:
            with self._session_factory.begin() as session:
                self._lock_location_session(session, location.location_id)
                if session.get(WeatherLocationRow, location.location_id) is not None:
                    raise ValueError(f"location_id가 이미 존재합니다: {location.location_id}")
                session.add(
                    WeatherLocationRow(
                        location_id=location.location_id,
                        name=location.name,
                        latitude=location.latitude,
                        longitude=location.longitude,
                        nx=location.nx,
                        ny=location.ny,
                        region_code=location.region_code,
                        enabled=location.enabled,
                        metadata_json=location.metadata,
                        created_at=now,
                        updated_at=now,
                    )
                )
                self._audit_location(session, actor, "create", location.location_id)
        except IntegrityError as exc:
            raise ValueError(f"location_id가 이미 존재합니다: {location.location_id}") from exc
        return location

    @staticmethod
    def _audit_location(
        session: Session, actor: str | None, action: str, location_id: str,
        fields: Iterable[str] = (),
    ) -> None:
        if actor is not None:
            session.add(AdminAuditEventRow(
                at=kst_now().astimezone(UTC), actor=actor, action=f"location.{action}",
                target=location_id, payload={"fields": sorted(fields)},
            ))

    def patch_location(
        self, location_id: str, changes: Mapping[str, Any], *, actor: str | None = None
    ) -> WeatherLocation:
        """Apply an admin patch atomically without overwriting concurrent fields."""
        with self._session_factory.begin() as session:
            self._lock_location_session(session, location_id)
            row = session.get(WeatherLocationRow, location_id)
            if row is None:
                raise KeyError(location_id)
            current = self._location_model(row)
            patch = dict(changes)
            if patch.get("metadata") is None and "metadata" in patch:
                patch["metadata"] = {}
            updated = WeatherLocation.model_validate({**current.model_dump(), **patch})
            coordinate_changed = any(
                getattr(current, field) != getattr(updated, field)
                for field in ("latitude", "longitude", "nx", "ny")
            )
            if (
                coordinate_changed
                and session.scalar(
                    select(WeatherValueRow.value_id)
                    .where(WeatherValueRow.location_id == location_id)
                    .limit(1)
                )
                is not None
            ):
                raise ValueError(
                    "fact가 있는 location의 좌표/grid는 변경할 수 없습니다. "
                    "새 location_id를 사용하세요."
                )
            row.name = updated.name
            row.latitude = updated.latitude
            row.longitude = updated.longitude
            row.nx = updated.nx
            row.ny = updated.ny
            row.region_code = updated.region_code
            row.enabled = updated.enabled
            row.metadata_json = updated.metadata
            row.updated_at = kst_now()
            changed = [name for name in patch if getattr(current, name) != getattr(updated, name)]
            if changed:
                action = "update"
                if changed == ["enabled"]:
                    action = "enable" if updated.enabled else "disable"
                self._audit_location(session, actor, action, location_id, changed)
            return updated

    def ensure_location_grid(
        self,
        location_id: str,
        *,
        nx: int,
        ny: int,
        latitude: float | None = None,
        longitude: float | None = None,
    ) -> WeatherLocation:
        """Persist a derived KMA grid without replaying a stale catalog row."""
        with self._session_factory.begin() as session:
            self._lock_location_session(session, location_id)
            row = session.get(WeatherLocationRow, location_id)
            if row is None:
                raise KeyError(location_id)
            if latitude is not None and float(row.latitude) != latitude:
                raise ValueError("location 좌표가 변경되어 grid 계산 결과를 적용할 수 없습니다.")
            if longitude is not None and float(row.longitude) != longitude:
                raise ValueError("location 좌표가 변경되어 grid 계산 결과를 적용할 수 없습니다.")
            if (row.nx, row.ny) == (nx, ny):
                return self._location_model(row)
            if row.nx is not None and row.nx != nx:
                raise ValueError("location의 기존 KMA grid는 변경할 수 없습니다.")
            if row.ny is not None and row.ny != ny:
                raise ValueError("location의 기존 KMA grid는 변경할 수 없습니다.")
            # Legacy/admin rows may have only one half of the optional pair.
            # Fill the missing coordinate while preserving the existing half.
            row.nx = nx if row.nx is None else row.nx
            row.ny = ny if row.ny is None else row.ny
            row.updated_at = kst_now()
            return self._location_model(row)

    def get_location(self, location_id: str) -> WeatherLocation | None:
        with self._session_factory() as session:
            row = session.get(WeatherLocationRow, location_id)
            return self._location_model(row) if row else None

    def get_locations_by_ids(
        self,
        location_ids: Sequence[str],
        *,
        enabled_only: bool = False,
    ) -> list[WeatherLocation]:
        """Load only the requested anchors using the location primary key.

        The map marker endpoint receives a small batch of IDs.  Reading the
        complete enabled catalog for every batch is needlessly expensive and
        becomes visible as the catalog grows.  Preserve caller order so the
        response remains deterministic while filtering disabled/missing
        anchors at the repository boundary.
        """
        unique_ids = list(dict.fromkeys(location_ids))
        if not unique_ids:
            return []
        with self._session_factory() as session:
            stmt = select(WeatherLocationRow).where(
                WeatherLocationRow.location_id.in_(unique_ids)
            )
            if enabled_only:
                stmt = stmt.where(WeatherLocationRow.enabled.is_(True))
            rows = session.scalars(stmt).all()
            by_id = {row.location_id: row for row in rows}
            return [
                self._location_model(by_id[location_id])
                for location_id in unique_ids
                if location_id in by_id
            ]

    def has_values(self, location_id: str) -> bool:
        """위치 anchor를 변경해도 되는지 확인하는 최소 projection."""
        with self._session_factory() as session:
            return (
                session.scalar(
                    select(WeatherValueRow.value_id)
                    .where(WeatherValueRow.location_id == location_id)
                    .limit(1)
                )
                is not None
            )

    def list_locations(
        self,
        *,
        enabled_only: bool = False,
        search: str | None = None,
        providers: Sequence[str] | None = None,
        weather_only: bool = False,
        kinds: Sequence[WeatherKind] | None = None,
        limit: int | None = 100,
        offset: int = 0,
        include_metadata: bool = True,
    ) -> list[WeatherLocation]:
        with self._session_factory() as session:
            # 카탈로그는 읽기 전용 DTO로 반환하므로 ORM identity map과 전체 행
            # 복사본을 만들지 않는다. 수집 경로에는 metadata를 그대로 포함한다.
            columns = [
                WeatherLocationRow.location_id,
                WeatherLocationRow.name,
                WeatherLocationRow.latitude,
                WeatherLocationRow.longitude,
                WeatherLocationRow.nx,
                WeatherLocationRow.ny,
                WeatherLocationRow.region_code,
                WeatherLocationRow.enabled,
            ]
            if include_metadata:
                columns.append(WeatherLocationRow.metadata_json.label("metadata"))
            stmt = select(*columns).order_by(
                WeatherLocationRow.name, WeatherLocationRow.location_id
            )
            if enabled_only:
                stmt = stmt.where(WeatherLocationRow.enabled.is_(True))
            if providers is not None or weather_only or kinds is not None:
                stmt = stmt.where(self._catalog_values_exist(providers, weather_only, kinds))
            if search:
                needle = f"%{search.strip()}%"
                stmt = stmt.where(
                    WeatherLocationRow.name.ilike(needle)
                    | WeatherLocationRow.location_id.ilike(needle)
                )
            if limit is not None:
                stmt = stmt.limit(limit)
            if offset:
                stmt = stmt.offset(offset)
            return [
                WeatherLocation.model_validate(
                    {**row, "metadata": dict(row["metadata"] or {})} if include_metadata else row
                )
                for row in session.execute(stmt).mappings()
            ]

    def count_locations(
        self,
        *,
        enabled_only: bool = False,
        search: str | None = None,
        providers: Sequence[str] | None = None,
        weather_only: bool = False,
        kinds: Sequence[WeatherKind] | None = None,
    ) -> int:
        with self._session_factory() as session:
            stmt = select(func.count()).select_from(WeatherLocationRow)
            if enabled_only:
                stmt = stmt.where(WeatherLocationRow.enabled.is_(True))
            if providers is not None or weather_only or kinds is not None:
                stmt = stmt.where(self._catalog_values_exist(providers, weather_only, kinds))
            if search:
                needle = f"%{search.strip()}%"
                stmt = stmt.where(
                    WeatherLocationRow.name.ilike(needle)
                    | WeatherLocationRow.location_id.ilike(needle)
                )
            return int(session.scalar(stmt) or 0)

    @staticmethod
    def _kind_predicate(row, kinds: Sequence[WeatherKind]):
        # 특보는 observed로도 저장된다. 관측/실황/예보와 배타적으로 구분한다.
        # 요청값이 아닌 고정 특보 정의는 generic plan도 부분 인덱스와 대조할 수 있어야 한다.
        alert = or_(
            row.metric_key == literal("ALERT", literal_execute=True),
            row.weather_domain.ilike(literal("%alert%", literal_execute=True)),
            row.weather_domain.ilike(literal("%warning%", literal_execute=True)),
            row.dataset_key.ilike(literal("%alert%", literal_execute=True)),
            row.dataset_key.ilike(literal("%warning%", literal_execute=True)),
        )
        normal = row.forecast_style.in_(tuple(kind for kind in kinds if kind != "alert"))
        return or_(alert if "alert" in kinds else false(), and_(not_(alert), normal))

    @staticmethod
    def _catalog_values_exist(
        providers: Sequence[str] | None, weather_only: bool,
        kinds: Sequence[WeatherKind] | None = None,
    ):
        # 제공처와 일반값은 동일 행에서 판정한다. 다른 제공처의 TEMP 때문에
        # KMA 특보 전용 위치가 KMA 일반 날씨에 섞이면 안 된다.
        stmt = select(WeatherCurrentValueRow.location_id).where(
            WeatherCurrentValueRow.location_id == WeatherLocationRow.location_id,
        )
        if providers is not None:
            stmt = stmt.where(
                WeatherCurrentValueRow.provider.in_(tuple(dict.fromkeys(providers))),
            )
        if weather_only:
            stmt = stmt.where(not_(or_(
                WeatherCurrentValueRow.metric_key == "ALERT",
                WeatherCurrentValueRow.weather_domain.ilike("%alert%"),
                WeatherCurrentValueRow.weather_domain.ilike("%warning%"),
                WeatherCurrentValueRow.dataset_key.ilike("%alert%"),
                WeatherCurrentValueRow.dataset_key.ilike("%warning%"),
            )))
        if kinds is not None:
            stmt = stmt.where(WeatherRepository._kind_predicate(WeatherCurrentValueRow, kinds))
        return stmt.exists()

    def _record_source_session(
        self, session: Session, record: Mapping[str, Any], *,
        payload_hash: str | None = None,
    ) -> tuple[str, bool]:
        """Insert a source response; return its canonical primary key and
        whether this call inserted it (``False``: a replay of a stored one).

        The immutable source identity constraint is intentionally independent
        of ``source_record_key``.  Provider adapters can change the way that
        key is derived between releases (for example, from response-level to
        row-level alert keys) while the raw response remains the same.  Treat
        an existing identity as an idempotent replay and reuse its primary key
        so a scheduled retry cannot fail with a duplicate-key error.
        """
        source_record_key = str(record["source_record_key"])
        provider = str(record["provider"])
        dataset_key = str(record["dataset_key"])
        source_entity_type = str(record["source_entity_type"])
        source_entity_id = str(record["source_entity_id"])
        payload = dict(record["payload"])
        fetched = record.get("fetched_at") or kst_now()
        # 배치 identity에서 계산한 동일 raw hash만 내부 인자로 재사용한다.
        raw_hash = _payload_hash(payload) if payload_hash is None else payload_hash
        self._advisory_xact_lock_once(session, source_record_key)
        # A pending source row in the same batch must not be autoflushed while
        # checking the alternate identity; otherwise PostgreSQL raises the
        # unique constraint before we can fold the replay into that row.
        # 재수집 판정은 identity 열만 본다. 원문 payload(최대 8MiB)를 읽어 identity map에 두지
        # 않는다(2026-11-24 L6). 같은 batch의 다른 조회도 payload를 쓰지 않는다.
        with session.no_autoflush:
            row = session.get(
                SourceRecordRow, source_record_key, options=[defer(SourceRecordRow.payload)]
            )
            if row is None:
                row = session.scalar(
                    select(SourceRecordRow)
                    .options(defer(SourceRecordRow.payload))
                    .where(
                        SourceRecordRow.provider == provider,
                        SourceRecordRow.dataset_key == dataset_key,
                        SourceRecordRow.source_entity_type == source_entity_type,
                        SourceRecordRow.source_entity_id == source_entity_id,
                        SourceRecordRow.raw_payload_hash == raw_hash,
                    )
                    .limit(1)
                )
        if row is not None and (
            row.provider != provider
            or row.dataset_key != dataset_key
            or row.source_entity_type != source_entity_type
            or row.source_entity_id != source_entity_id
            or row.raw_payload_hash != raw_hash
        ):
            raise ValueError(f"immutable source record 충돌: {source_record_key}")
        if row is None:
            session.add(
                SourceRecordRow(
                    source_record_key=source_record_key,
                    provider=provider,
                    dataset_key=dataset_key,
                    source_entity_type=source_entity_type,
                    source_entity_id=source_entity_id,
                    raw_payload_hash=raw_hash,
                    payload=payload,
                    fetched_at=fetched,
                    imported_at=kst_now(),
                )
            )
            return source_record_key, True
        return row.source_record_key, False

    @staticmethod
    def _validate_source_lineage(
        session: Session,
        source: SourceRecordRow,
        value: WeatherValue,
        location_grids: dict[str, tuple[int | None, int | None] | None],
    ) -> None:
        """Ensure a known KMA response entity can serve this location.

        A grid response is intentionally fanned out to every catalog anchor on
        that grid.  Other response entities are location-scoped and must name
        the same anchor; unknown generic entity types remain extensible.
        """
        if source.source_entity_type not in {
            "weather_response",
            "kma_grid",
            "airkorea_station",
        }:
            return
        entity_id = source.source_entity_id
        if entity_id == value.location_id:
            return
        if entity_id.startswith("kma-alert:"):
            expected_station = entity_id.split(":", 1)[1]
            payload_station = value.payload.get("stn_id", value.payload.get("stnId"))
            if payload_station is not None and str(payload_station).strip() == expected_station:
                return
            raise ValueError(
                f"source record 특보 관측소가 fact와 일치하지 않습니다: "
                f"{entity_id} -> {payload_station!r}"
            )
        if entity_id.startswith(("mid-land:", "mid-temperature:")):
            expected_region = entity_id.split(":", 1)[1]
            payload_region = value.payload.get("reg_id", value.payload.get("regId"))
            if payload_region is not None and str(payload_region).strip() == expected_region:
                return
            raise ValueError(
                f"source record 중기 지역이 fact와 일치하지 않습니다: "
                f"{entity_id} -> {payload_region!r}"
            )
        if entity_id.startswith("grid:"):
            parts = entity_id.split(":")
            if len(parts) >= 3:
                try:
                    source_nx, source_ny = int(parts[1]), int(parts[2])
                except ValueError:
                    source_nx = source_ny = -1
                if value.location_id not in location_grids:
                    row = session.execute(
                        select(WeatherLocationRow.nx, WeatherLocationRow.ny).where(
                            WeatherLocationRow.location_id == value.location_id
                        )
                    ).one_or_none()
                    location_grids[value.location_id] = None if row is None else (row.nx, row.ny)
                if location_grids[value.location_id] == (source_nx, source_ny):
                    return
        raise ValueError(
            f"source record entity가 location과 일치하지 않습니다: "
            f"{source.source_entity_id} -> {value.location_id}"
        )

    def _resolve_fact_session(
        self,
        session: Session,
        value: WeatherValue,
        source_rows: dict[str, SourceRecordRow],
        inserted_sources: set[str],
        location_grids: dict[str, tuple[int | None, int | None] | None],
    ) -> _ResolvedFact:
        """Validate a fact against its source record and fix its canonical identity.

        ``source_rows`` is the batch's source cache.  The session's identity
        map holds rows only weakly, so without it a response cited by every
        fact of a batch was read back once per fact.
        """
        self._lock_location_session(session, value.location_id, shared=True)
        source_key = value.source_record_key or _metric_source_key(value)
        canonical_target = _canonical_datetime(
            value.target_at
            or value.valid_at
            or value.observed_at
            or value.issued_at
            or value.collected_at
        )
        value_id = value.identity_key(source_key, target_at=canonical_target)
        self._advisory_xact_lock_once(session, source_key)
        explicit_source = value.source_record_key is not None
        source = source_rows.get(source_key)
        if source is None:
            source = session.get(
                SourceRecordRow, source_key, options=[defer(SourceRecordRow.payload)]
            )
            if source is not None:
                source_rows[source_key] = source
        if source is None:
            if explicit_source:
                raise ValueError(f"source record를 먼저 기록해야 합니다: {source_key}")
            # Explicit response records should be inserted by Dagster first;
            # this fallback keeps hand-authored fixtures usable without claiming
            # their row payload is the full provider response.
            fallback = SourceRecordRow(
                source_record_key=source_key,
                provider=value.provider,
                dataset_key=value.dataset_key,
                source_entity_type="metric_row",
                source_entity_id=value.location_id,
                raw_payload_hash=_payload_hash(value.payload),
                payload=value.payload,
                fetched_at=value.known_at or value.collected_at,
                imported_at=kst_now(),
            )
            session.add(fallback)
            # Cached so a second fact citing the same fallback source finds
            # it instead of adding it twice -- and is not taken for a replay.
            source_rows[source_key] = fallback
            inserted_sources.add(source_key)
            canonical_known = _canonical_datetime(value.known_at or value.collected_at)
            canonical_collected = _canonical_datetime(value.collected_at)
        elif source.provider != value.provider or source.dataset_key != value.dataset_key:
            raise ValueError(f"immutable source record 충돌: {source_key}")
        else:
            self._validate_source_lineage(session, source, value, location_grids)
            # A response key is stable across re-fetches. Preserve the first
            # source observation clock so a later transport timestamp cannot
            # turn an identical response into a false immutable conflict.
            # Once retention has dropped that clock's day the batch re-dates
            # the fact instead (``_redate_forgotten_replays_session``).
            canonical_known = _canonical_datetime(source.fetched_at)
            canonical_collected = _canonical_datetime(source.fetched_at)
        return _ResolvedFact(
            value=value,
            source_key=source_key,
            value_id=value_id,
            target_at=canonical_target,
            known_at=canonical_known,
            collected_at=canonical_collected,
            replayed=source is not None and source_key not in inserted_sources,
            source_imported_at=(
                _canonical_datetime(source.imported_at) if source is not None
                else _canonical_datetime(fallback.imported_at)
            ),
        )

    @staticmethod
    def _existing_facts_session(
        session: Session, facts: Sequence[_ResolvedFact]
    ) -> dict[tuple[str, datetime | None], WeatherValueRow]:
        """재수집 fact의 저장 행을 원천 단위로 찾는다(정확한 복합 키만 돌려준다).

        재수집 fact의 ``known_at``은 원천의 첫 수신 시각이고 ``value_id``는 원천 키를 hash에
        넣는다. ADR-108 불변식 1(hash 입력 = 저장 열)로 ``(value_id, known_at)`` 행은 늘 그
        원천 키를 ``source_record_key`` 열에 갖는다. 그래서 fact마다 기본키를 찾지 않고
        ``(원천, known_at)`` 쌍마다 원천 색인을 한 번 읽어 그 원천·clock의 행을 모두 가져온 뒤
        요청한 키만 남긴다.

        기본키 ``value_id``는 무작위 hash라 fact마다 서로 다른 색인 leaf를 읽는다. 운영 파티션
        기본키(파티션마다 약 450 MB)는 shared_buffers보다 커서 키 200개 조회가 leaf 200~370개를
        디스크에서 읽었다(2026-11-17~12-12 odroid 18만 번, 평균 222~309 ms, 약 44,600초). 원천
        색인은 한 원천의 행이 이웃하고(파티션마다 약 55 MB) heap도 원천 단위로 함께 쓰여, 같은
        조회가 몇십 쪽으로 끝난다.

        같은 원천을 다른 위치 chunk가 함께 쓰면 그 위치의 행도 읽힌다(운영 단기예보 원천당 평균
        1.6위치). 이번 transaction의 새 원천은 FK상 기존 fact가 없고, NULL clock은 NOT NULL PK와
        일치하지 않는다. 쌍은 clock 순으로 묶어 묶음마다 ``known_at`` 범위가 좁고, 범위 밖
        partition은 계획에서 빠진다.
        """
        wanted = {
            (fact.value_id, fact.known_at)
            for fact in facts
            if fact.replayed and fact.known_at is not None
        }
        pair_ids: dict[tuple[datetime, str], set[str]] = {}
        for fact in facts:
            if fact.replayed and fact.known_at is not None:
                pair_ids.setdefault((fact.known_at, fact.source_key), set()).add(fact.value_id)
        found: dict[tuple[str, datetime | None], WeatherValueRow] = {}
        for batch, ids in WeatherRepository._source_probe_batches(pair_ids):
            pairs = sorted(set(batch))
            lower = pairs[0][0]
            upper = pairs[-1][0]
            table = WeatherValueRow.__table__
            if lower == upper:
                candidates = select(table).where(
                    table.c.known_at == lower,
                    table.c.source_record_key.in_([key for _, key in pairs]),
                )
            else:
                requested = values(
                    column("source_record_key", table.c.source_record_key.type),
                    column("known_at", table.c.known_at.type),
                    name="requested_fact_sources",
                ).data([(key, clock) for clock, key in pairs])
                candidates = (
                    select(table)
                    .join(
                        requested,
                        (table.c.source_record_key == requested.c.source_record_key)
                        & (table.c.known_at == requested.c.known_at),
                    )
                    .where(table.c.known_at >= lower, table.c.known_at <= upper)
                )
            # MATERIALIZED는 아래 ``value_id`` 조건이 원천 조회 안으로 내려가 무작위 기본키 탐색으로
            # 바뀌지 않게 막는다. 그 조건은 다른 위치 chunk의 행을 DB에서 걸러 ORM으로 펼치지 않는다
            # (운영 단기예보 원천 하나는 약 1,500행이다).
            source_rows = candidates.cte("fact_source_rows").prefix_with(
                "MATERIALIZED", dialect="postgresql"
            )
            row = aliased(WeatherValueRow, source_rows)
            for stored in session.scalars(select(row).where(source_rows.c.value_id.in_(ids))):
                key = (stored.value_id, _canonical_row_datetime(stored.known_at))
                if key in wanted:
                    found[key] = stored
        return found

    @staticmethod
    def _source_probe_batches(
        pair_ids: Mapping[tuple[datetime, str], set[str]],
    ) -> Iterator[tuple[list[tuple[datetime, str]], list[str]]]:
        """``(원천, known_at)`` 쌍을 clock 순으로 묶는다: 묶음마다 쌍 100개·요청 id 1,000개 이하.

        id 상한은 이전 기본키 조회의 1,000개 묶음과 같은 bind 수 경계다(psycopg 한 문장 65,535개).
        id가 1,000개를 넘는 쌍(큰 ``upsert_values`` 직접 호출)은 그 쌍만 id를 나눠 여러 번 묻는다.
        """
        batch: list[tuple[datetime, str]] = []
        ids: list[str] = []
        for pair in sorted(pair_ids):
            pair_list = sorted(pair_ids[pair])
            for offset in range(0, len(pair_list), _IN_CHUNK):
                piece = pair_list[offset : offset + _IN_CHUNK]
                if batch and (
                    len(batch) >= _SOURCE_PROBE_CHUNK or len(ids) + len(piece) > _IN_CHUNK
                ):
                    yield batch, ids
                    batch, ids = [], []
                batch.append(pair)
                ids.extend(piece)
        if batch:
            yield batch, ids

    def _insert_value_session(
        self,
        session: Session,
        fact: _ResolvedFact,
        existing: dict[tuple[str, datetime | None], WeatherValueRow],
        *,
        allow_replay_payload_mismatch: bool = False,
        expired_window: tuple[datetime, datetime] | None = None,
        short_cutoff: datetime | None = None,
        pending: list[dict[str, Any]] | None = None,
    ) -> bool | None:
        """Insert one fact: ``True`` inserted, ``False`` replayed, ``None`` expired.

        ``existing`` is the batch's preloaded rows.  A row this call inserts is
        added to it, so a duplicate later in the same batch replays against it.
        With ``pending`` the new row's columns are appended there for one bulk
        Core INSERT (``_insert_pending_facts_session``) instead of an ORM add.
        """
        value = fact.value
        value_id = fact.value_id
        canonical_known = fact.known_at
        canonical_target = fact.target_at
        canonical_collected = fact.collected_at
        source_key = fact.source_key
        if (
            expired_window is not None
            and canonical_known is not None
            and expired_window[0] <= canonical_known < expired_window[1]
            and not (
                short_cutoff is not None and retained_short_forecast(value, short_cutoff)
            )
        ):
            # Already past retention on arrival: see ``_retention_bounds``.
            return None
        # The primary key is composite now that the table is partitioned by
        # ``known_at``; ``value_id`` alone no longer identifies a row.
        row = existing.get((value_id, canonical_known))
        if row is not None:
            expected = {
                "location_id": value.location_id,
                "provider": value.provider,
                "dataset_key": value.dataset_key,
                "weather_domain": value.weather_domain,
                "forecast_style": value.forecast_style.value,
                "timeline_bucket": value.timeline_bucket.value if value.timeline_bucket else None,
                "metric_key": value.metric_key,
                "metric_name": value.metric_name,
                "source_metric_key": value.source_metric_key,
                "source_metric_name": value.source_metric_name,
                "value_number": value.value_number,
                "value_text": value.value_text,
                "unit": value.unit,
                "severity": value.severity,
                "issued_at": _canonical_datetime(value.issued_at),
                "valid_at": _canonical_datetime(value.valid_at),
                "valid_from": _canonical_datetime(value.valid_from),
                "valid_until": _canonical_datetime(value.valid_until),
                "observed_at": _canonical_datetime(value.observed_at),
                "target_at": canonical_target,
                "known_at": canonical_known,
                "normalization_version": value.normalization_version,
                "payload": value.payload,
                "collected_at": canonical_collected,
                "source_record_key": source_key,
            }
            actual = {
                key: (
                    _canonical_row_datetime(getattr(row, key))
                    if key in {
                        "issued_at",
                        "valid_at",
                        "valid_from",
                        "valid_until",
                        "observed_at",
                        "target_at",
                        "known_at",
                        "collected_at",
                    }
                    else getattr(row, key if key != "payload" else "payload")
                )
                for key in expected
            }
            if actual != expected:
                changed = sorted(key for key in expected if actual[key] != expected[key])
                # A provider may normalize the same immutable response into a
                # richer payload after a deploy (for example, adding the
                # explicit ``alert_action`` field).  When source identity was
                # folded to an existing legacy key, retain the first stored
                # representation rather than turning a harmless replay into a
                # failed sync.  All typed identity/value fields remain strict.
                if allow_replay_payload_mismatch and changed == ["payload"]:
                    return None if short_cutoff is not None and expired_short_forecast(
                        value, short_cutoff
                    ) else False
                raise ValueError(f"immutable weather fact 충돌: {value_id} ({', '.join(changed)})")
            return None if short_cutoff is not None and expired_short_forecast(
                value, short_cutoff
            ) else False
        fields: dict[str, Any] = {
            "value_id": value_id,
            "location_id": value.location_id,
            "provider": value.provider,
            "dataset_key": value.dataset_key,
            "weather_domain": value.weather_domain,
            "forecast_style": value.forecast_style.value,
            "timeline_bucket": value.timeline_bucket.value if value.timeline_bucket else None,
            "metric_key": value.metric_key,
            "metric_name": value.metric_name,
            "source_metric_key": value.source_metric_key,
            "source_metric_name": value.source_metric_name,
            "value_number": value.value_number,
            "value_text": value.value_text,
            "unit": value.unit,
            "severity": value.severity,
            "issued_at": _canonical_datetime(value.issued_at),
            "valid_at": _canonical_datetime(value.valid_at),
            "valid_from": _canonical_datetime(value.valid_from),
            "valid_until": _canonical_datetime(value.valid_until),
            "observed_at": _canonical_datetime(value.observed_at),
            "target_at": canonical_target,
            "known_at": canonical_known,
            "normalization_version": value.normalization_version,
            "payload": value.payload,
            "collected_at": canonical_collected,
            "source_record_key": source_key,
        }
        # 배치 안 재수집 비교와 export point는 속성만 읽는다. ORM 계측 객체를
        # 만들지 않는다(2026-11-11: 격자 ingest Python 시간의 큰 몫이 ORM이었다).
        existing[(value_id, canonical_known)] = _NewFactRow(**fields)  # type: ignore[assignment]
        # 만료 fact도 배치 내 충돌 검증용 transient row만 보관하고 DB에는 추가하지 않는다.
        if short_cutoff is not None and expired_short_forecast(value, short_cutoff):
            return None
        if pending is None:
            session.add(WeatherValueRow(**fields))
        else:
            pending.append(fields)
        return True

    def _ingest_batch_session(
        self,
        session: Session,
        records: list[Mapping[str, Any]],
        facts: list[WeatherValue],
        *,
        skipped: set[str] | None = None,
        export_capture: ExportCapture | None = None,
        prepared: list[PreparedExportChunk] | None = None,
        input_digest: str | Exception | None = None,
    ) -> int:
        """Publish ``records`` and ``facts``; see ``ingest_batch``.

        ``input_digest``: ``normalization_input_digest(facts)``를 transaction 밖에서 미리
        계산한 값(또는 그 계산이 낸 예외). 없으면 여기서 계산한다.

        With ``skipped`` the location locks are only tried: a location whose
        lock another transaction holds is added to ``skipped`` and its facts
        are left out (``ingest_skip_locked``).
        """
        # Lock and validate every referenced run before source/fact work.
        # Reconciliation and finish use the same row-level lock/conditional
        # transition, so a terminal run cannot publish after ownership loss.
        run_rows: dict[str, SyncRunRow] = {}
        for record in records:
            run_id = record.get("run_id")
            if run_id is None:
                continue
            run_key = str(run_id)
            if run_key in run_rows:
                continue
            run = session.execute(
                select(SyncRunRow)
                .where(SyncRunRow.run_id == run_key)
                .with_for_update()
            ).scalar_one_or_none()
            if run is None:
                raise ValueError(f"sync run을 찾을 수 없습니다: {run_id}")
            if run.status != "running":
                raise ValueError(f"sync run이 이미 종료되었습니다: {run_id}")
            run_rows[run_key] = run
        self._capture_export_fetch_clocks(session, records)
        # Normalize source-key aliases before values are inserted.  This keeps
        # foreign keys and WeatherValue identity stable when a provider emits a
        # new deterministic key for a raw payload already stored in the DB.
        source_aliases: dict[str, str] = {}
        inserted_sources: set[str] = set()
        identity_aliases: dict[tuple[str, str, str, str, str], str] = {}
        normalized_records: list[Mapping[str, Any]] = []
        for record in records:
            original_key = str(record["source_record_key"])
            provider = str(record["provider"])
            dataset_key = str(record["dataset_key"])
            entity_type = str(record["source_entity_type"])
            entity_id = str(record["source_entity_id"])
            payload = dict(record["payload"])
            identity = (
                provider,
                dataset_key,
                entity_type,
                entity_id,
                _payload_hash(payload),
            )
            canonical_key = identity_aliases.get(identity)
            if canonical_key is None:
                canonical_key, inserted = self._record_source_session(
                    session, record, payload_hash=identity[-1]
                )
                if inserted:
                    inserted_sources.add(canonical_key)
                identity_aliases[identity] = canonical_key
            source_aliases[original_key] = canonical_key
            if canonical_key == original_key:
                normalized_records.append(record)
            else:
                normalized = dict(record)
                normalized["source_record_key"] = canonical_key
                normalized_records.append(normalized)
        records = normalized_records
        replay_source_keys = {
            canonical_key
            for original_key, canonical_key in source_aliases.items()
            if original_key != canonical_key
        }
        if source_aliases:
            facts = [
                fact.model_copy(
                    update={
                        "source_record_key": source_aliases.get(
                            fact.source_record_key or "", fact.source_record_key
                        )
                    }
                )
                if fact.source_record_key in source_aliases
                and source_aliases[fact.source_record_key] != fact.source_record_key
                else fact
                for fact in facts
            ]
        # pending source rows must be visible to FK checks/value lookup.
        session.flush()
        # no_autoflush 중 session.get은 pending row를 찾지 못하므로 같은 배치의
        # canonical 복합 키를 별도로 기록한다. ORM identity map을 캐시로 쓰지 않는다.
        linked_sources: set[tuple[str, str]] = set()
        # run 행은 위에서 FOR UPDATE로 잠갔으므로 같은 run의 link를 다른 transaction이 더할 수
        # 없다. 기존 link를 한 문장으로 읽어 레코드마다 왕복하지 않는다.
        wanted_links = {
            (str(record["run_id"]), str(record["source_record_key"]))
            for record in records
            if record.get("run_id") is not None
        }
        existing_links: set[tuple[str, str]] = set()
        link_runs = sorted({run for run, _ in wanted_links})
        link_keys = sorted({key for _, key in wanted_links})
        with session.no_autoflush:
            for offset in range(0, len(link_keys), _IN_CHUNK):
                existing_links.update(
                    (str(run_id), str(source_key))
                    for run_id, source_key in session.execute(
                        select(SyncRunSourceRow.run_id, SyncRunSourceRow.source_record_key).where(
                            SyncRunSourceRow.run_id.in_(link_runs),
                            SyncRunSourceRow.source_record_key.in_(
                                link_keys[offset : offset + _IN_CHUNK]
                            ),
                        )
                    )
                )
        for record in records:
            run_id = record.get("run_id")
            if run_id is not None:
                source_key = str(record["source_record_key"])
                run = run_rows[str(run_id)]
                source_provider = str(record["provider"])
                source_dataset = str(record["dataset_key"])
                dataset_matches = run.dataset_key == source_dataset or (
                    run.dataset_key == "kma_weather_bundle" and source_dataset.startswith("kma_")
                )
                if run.provider != source_provider or not dataset_matches:
                    raise ValueError(
                        "sync run과 source record의 provider/dataset이 일치하지 않습니다."
                    )
                link = (str(run_id), source_key)
                if link in linked_sources:
                    continue
                linked_sources.add(link)
                if link not in existing_links:
                    session.add(
                        SyncRunSourceRow(
                            run_id=str(run_id),
                            source_record_key=source_key,
                            recorded_at=kst_now(),
                        )
                    )
        # Acquire location locks in a stable order before inserting facts;
        # concurrent batches that touch several anchors cannot deadlock by
        # taking the same advisory/row locks in opposite orders.  Each lock is
        # taken once per transaction (``_advisory_xact_lock_once``), not once
        # per fact.
        locations = sorted({value.location_id for value in facts})
        if skipped is None:
            self._lock_locations_shared_session(session, locations)
        else:
            for location_id in locations:
                if not self._try_lock_location_session(session, location_id, shared=True):
                    skipped.add(location_id)
        if skipped:
            facts = [value for value in facts if value.location_id not in skipped]
        catalog = self._retention_catalog(session) if facts else (None, [])
        expired_window, horizon = self._retention_bounds(session, catalog=catalog)
        admitted_at = kst_now()
        short_cutoff = short_forecast_cutoff(admitted_at)
        source_rows: dict[str, SourceRecordRow] = {}
        cited = sorted({value.source_record_key for value in facts if value.source_record_key})
        # 원천 행은 commit 뒤 바뀌지 않는다. 있는 것만 미리 읽고(검증에 쓰지 않는 원문
        # payload는 빼고), 없는 키는 기존처럼 fact 단계에서 advisory 잠금 뒤 다시 찾는다.
        with session.no_autoflush:
            for offset in range(0, len(cited), _IN_CHUNK):
                for row in session.scalars(
                    select(SourceRecordRow)
                    .options(defer(SourceRecordRow.payload))
                    .where(
                        SourceRecordRow.source_record_key.in_(cited[offset : offset + _IN_CHUNK])
                    )
                ):
                    source_rows[row.source_record_key] = row
        # 위치 잠금으로 보호된 배치 안에서만 격자 두 값을 재사용한다. ORM row나
        # session/global 캐시를 보관하지 않아 메모리와 다음 배치의 정합성을 지킨다.
        location_grids: dict[str, tuple[int | None, int | None] | None] = {}
        resolved = [
            self._resolve_fact_session(
                session, value, source_rows, inserted_sources, location_grids
            )
            for value in facts
        ]
        stored_facts = self._existing_facts_session(session, resolved)
        resolved = self._readmit_retained_short_session(
            session, resolved, stored_facts, catalog=catalog,
            admitted_at=admitted_at, short_cutoff=short_cutoff,
        )
        if horizon is not None:
            resolved = self._redate_forgotten_replays_session(
                session, resolved, stored_facts, horizon, short_cutoff=short_cutoff,
            )
        loaded = 0
        candidates: list[_ResolvedFact] = []
        pending: list[dict[str, Any]] = []
        for fact in resolved:
            outcome = self._insert_value_session(
                session,
                fact,
                stored_facts,
                allow_replay_payload_mismatch=fact.source_key in replay_source_keys,
                expired_window=expired_window,
                short_cutoff=short_cutoff,
                pending=pending,
            )
            if outcome is None:
                continue
            loaded += int(outcome)
            candidates.append(fact)
        self._insert_pending_facts_session(session, pending)
        # Keep the mutable current projection in the same transaction as the
        # append-only facts.  A batch may contain several revisions of one
        # logical point, so refresh after all inserts and keep only its newest
        # candidate.
        self._refresh_current_projection_session(session, candidates)
        if export_capture is not None:
            try:
                # export 후보 오류가 기존 fact 저장을 되돌리지 않도록 별도 savepoint를 쓴다.
                with session.begin_nested():
                    if (
                        len(run_rows) != 1
                        or len(candidates) > MAX_CHUNK_POINTS
                        or any(record.get("run_id") not in run_rows for record in records)
                    ):
                        raise ExportArtifactError(
                            "export 후보에는 단일 run·제한된 chunk가 필요합니다."
                        )
                    observed: dict[str, datetime] = {}
                    for key, at in export_capture.source_observed_at.items():
                        canonical_key = source_aliases.get(key, key)
                        if at.tzinfo is None or at.utcoffset() is None:
                            raise ExportArtifactError("원천 재관측 시각에는 timezone이 필요합니다.")
                        observed[canonical_key] = min(observed.get(canonical_key, at), at)
                    validate_head_capture(
                        session, Base.metadata, export_capture.attempt, records, facts, observed,
                    )
                    required = {str(record["source_record_key"]) for record in records}
                    if not required or not required.issubset(observed):
                        raise ExportArtifactError("이번 원천 fetch의 실제 시각이 누락됐습니다.")
                    if any(fact.source_key not in required for fact in candidates):
                        raise ExportArtifactError("검증된 원천과 point lineage가 다릅니다.")
                    points: dict[tuple[str, datetime | None], dict[str, Any]] = {}
                    source_scopes = {str(record["source_record_key"]): source_scope_key(
                        str(record["provider"]), str(record["dataset_key"]),
                        str(record["source_entity_type"]), str(record["source_entity_id"]),
                    ) for record in records}
                    source_points: dict[str, set[tuple[str, datetime | None]]] = {
                        scope: set() for scope in source_scopes.values()
                    }
                    for fact in candidates:
                        key = (fact.value_id, fact.known_at)
                        row = stored_facts[key]
                        source_points[source_scopes[row.source_record_key]].add(key)
                        # 입력 alias가 아니라 실제 persisted row·canonical 복합 PK를 보존한다.
                        point = _export_point_model(row).model_dump(
                            mode="json", exclude={"payload"},
                        )
                        point["value_id"] = row.value_id
                        if row.value_number is not None:
                            point["value_number"] = canonical_export_number(row.value_number)
                        point["observation_evidence"] = {
                            name: row.payload[name] for name in (
                                "obsr_value", "obsrValue", "category", "base_date",
                                "base_time", "nx", "ny",
                            ) if name in (row.payload or {})
                        }
                        points[key] = point
                    chunk = prepare_export_chunk(
                        (points[key] for key in sorted(points)),
                        source_collected_at=min(observed[key] for key in required),
                    )
                    (run_id,) = run_rows
                    covered = [
                        source_scope_key(str(record["provider"]), str(record["dataset_key"]),
                                         str(record["source_entity_type"]),
                                         str(record["source_entity_id"]))
                        for record in records
                    ]
                    record_export_chunk(session, metadata=Base.metadata, capture=export_capture,
                                        run_id=run_id, covered_sources=covered, chunk=chunk,
                                        input_point_count=len(facts),
                                        input_digest=_digest_or_raise(input_digest, facts),
                                        source_point_counts={
                                            key: len(keys) for key, keys in source_points.items()
                                        })
                    persist = getattr(export_capture.artifacts, "record_in_transaction", None)
                    if persist is not None:
                        persist(session, chunk)
                if prepared is not None:
                    prepared.append(chunk)
            except Exception as exc:
                try:
                    attempt_id = export_capture.attempt.attempt_id
                    run_id = next(iter(run_rows)) if len(run_rows) == 1 else "-"
                    logger.warning(
                        "weather_export_capture_failed attempt_id=%s run_id=%s "
                        "error_type=%s cause_type=%s sqlstate=%s provider_result_code=%s",
                        attempt_id if type(attempt_id) is str and re.fullmatch(
                            r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", attempt_id,
                        ) else "-",
                        run_id if type(run_id) is str and re.fullmatch(r"run_[0-9a-f]{32}", run_id)
                        else "-",
                        *_capture_failure_diagnostics(exc),
                    )
                except Exception:
                    # 진단 실패는 원본 예외·실패 표시·fact commit을 바꾸지 않는다.
                    pass
                if not session.is_active:
                    raise
                try:
                    # 실패 표시도 같은 export row 잠금과 경합할 수 있다. 원본
                    # transaction을 취소하지 않도록 이 보조 UPDATE 역시 격리한다.
                    with session.begin_nested():
                        self._fail_export_capture(session, export_capture, "capture_failed")
                except Exception:
                    if not session.is_active:
                        raise
                    logger.warning("weather_export_failure_record_unavailable attempt_id=%s",
                                   export_capture.attempt.attempt_id)
        # The run row is locked above, so its count moves with the facts in
        # the same commit.  A run published in chunks then reports what it
        # loaded even when something else terminalizes it -- the stale-run
        # reaper, whose conditional UPDATE makes the collector's own failed
        # finish a no-op.
        if loaded and len(run_rows) == 1:
            (run,) = run_rows.values()
            run.values_loaded = (run.values_loaded or 0) + loaded
        return loaded

    @staticmethod
    def _insert_pending_facts_session(session: Session, rows: list[dict[str, Any]]) -> None:
        """새 fact를 Core INSERT(executemany)로 저장한다.

        ORM ``session.add``와 같은 행·같은 transaction이다. 원천 FK가 보이도록
        pending 원천/link 행을 먼저 flush한다. 같은 배치의 같은 키는
        ``existing``이 이미 재수집으로 걸러 중복 행은 없다.
        """
        if not rows:
            return
        session.flush()
        connection = session.connection()
        direct = (
            connection.dialect.name == "postgresql" and connection.dialect.driver == "psycopg"
            and not connection.get_execution_options().get("schema_translate_map")
            and all(row.keys() == _FACT_COPY_COLUMN_SET for row in rows)
        )
        for offset in range(0, len(rows), _FACT_INSERT_ROWS):
            chunk = rows[offset : offset + _FACT_INSERT_ROWS]
            copy_rows = (
                [_fact_copy_row(row, _FACT_COPY_COLUMNS) for row in chunk]
                if direct and len(chunk) > 1 else None
            )
            if copy_rows is not None and None not in copy_rows:
                # 열 bind 처리는 aware 시각 확인(``AwareDateTime``)과 JSON 감싸기뿐이라 위에서 바로
                # 했다. SQLAlchemy에는 첫 행 하나로 단건 INSERT 문맥(오류 변환·hook)만 만들게 하고
                # COPY는 ``_copy_weather_fact_rows``가 이 tuple로 보낸다 — executemany가 행·열마다
                # bind processor를 돌리던 비용(1,000행에 약 10 ms)이 없다.
                # 행 묶음은 실행마다의 option으로 넘긴다. 문장 객체에 실으면 compiled cache가 그
                # 문장(과 첫 묶음 1,000행)을 cache 수명 동안 붙잡는다.
                session.execute(
                    insert(WeatherValueRow.__table__).execution_options(  # type: ignore[arg-type]
                        weather_fact_copy=True,
                    ),
                    chunk[0],
                    execution_options={"weather_fact_copy_rows": copy_rows},
                )
                continue
            session.execute(
                insert(WeatherValueRow.__table__).execution_options(  # type: ignore[arg-type]
                    weather_fact_copy=True,
                ),
                chunk,
            )

    @staticmethod
    def _set_ingest_lock_timeout(session: Session) -> None:
        """Bound every lock wait of this ingest transaction (see ``INGEST_LOCK_ATTEMPTS``)."""
        guc.set_local_ddl_lock_timeout(session)

    def _set_ingest_write_limits(self, session: Session) -> None:
        """원천·fact를 게시하는 수집 transaction의 lock·문장·유휴 상한(2026-11-24 L5).

        lock 대기는 ``_set_ingest_lock_timeout``과 같다. 문장(``INGEST_STATEMENT_TIMEOUT_MS``)과
        문장 사이 유휴(``INGEST_IDLE_IN_TRANSACTION_TIMEOUT_MS``)는 이 transaction에만
        ``set_config(..., true)``로 걸어 끝나면 연결 설정으로 돌아간다. 연결·role에 이미 더 엄격한
        값이 있으면 그 값을 둔다. ``_set_ingest_lock_timeout``을 쓰는 export 읽기·lifecycle
        transaction에는 걸지 않는다(writer 경로만).
        """
        self._set_ingest_lock_timeout(session)
        guc.set_local_statement_limits(
            session,
            statement_cap_ms=INGEST_STATEMENT_TIMEOUT_MS,
            idle_cap_ms=INGEST_IDLE_IN_TRANSACTION_TIMEOUT_MS,
        )

    def _retry_lock_race(self, step: Callable[[], _T]) -> _T:
        """Run one ingest transaction, retrying a lost lock race from scratch.

        The transaction is rolled back before the pause, so a retrying writer
        holds nothing while it waits.  Facts are immutable and the projection
        update is a compare-and-set, so a replayed attempt is idempotent.

        The pause is a blocking ``time.sleep``: the repository is synchronous.
        Collectors that publish from an event loop (KMA, AirKorea) call it
        through ``asyncio.to_thread`` so a retry never stalls the loop; the
        external and regional collectors are synchronous throughout.
        """
        for attempt in range(1, INGEST_LOCK_ATTEMPTS + 1):
            try:
                return step()
            except OperationalError as exc:
                if not is_lock_conflict(exc) or attempt == INGEST_LOCK_ATTEMPTS:
                    raise
                time.sleep(INGEST_LOCK_RETRY_SECONDS)
        raise AssertionError("unreachable")

    @staticmethod
    def _fail_export_capture(session: Session, capture: ExportCapture, code: str) -> None:
        attempts, _ = export_receipt_tables(Base.metadata)
        session.execute(update(attempts).where(
            attempts.c.attempt_id == capture.attempt.attempt_id,
            attempts.c.owner_id == capture.attempt.owner_id,
            attempts.c.status == "preparing",
        ).values(status="failed", error_code=code, failed_at=func.now()))

    def begin_export_attempt(
        self, *, run_id: str, scope_key: str, planned_sources: Sequence[str],
        execution_mode: Literal["native", "dagster"],
    ) -> ExportAttempt:
        with self._session_factory.begin() as session:
            self._set_ingest_lock_timeout(session)
            return create_export_attempt(
                session, metadata=Base.metadata, run_id=run_id, scope_key=scope_key,
                planned_sources=planned_sources, execution_mode=execution_mode,
                orchestrator_run_id=self.orchestrator_run_id,
            )

    def ingest_batch(
        self,
        *,
        source_records: list[Mapping[str, Any]] | None = None,
        values: list[WeatherValue] | None = None,
        export_capture: ExportCapture | None = None,
        input_digest: str | None = None,
    ) -> int:
        """원천·fact를 원자적으로 저장한다. export는 명시적으로 선택할 때만 기록한다.

        ``input_digest``: 호출자가 같은 ``values``로 이미 계산한 ``normalization_input_digest``
        (예상 chunk 계획에 넘긴 값). capture가 있을 때만 쓰고, 없으면 여기서 계산한다.
        """
        records = source_records or []
        facts = values or []
        if not records and not facts:
            return 0
        if export_capture is None:
            def ordinary_step() -> int:
                with self._session_factory.begin() as session:
                    self._set_ingest_write_limits(session)
                    return self._ingest_batch_session(session, records, facts)
            return self._retry_lock_race(ordinary_step)

        # 입력 증거 digest는 입력 fact만으로 정해진다(payload·source key 제외).
        # 잠금을 쥔 transaction 밖에서 한 번 계산하고 실패도 capture에 넘긴다.
        digest: str | Exception
        if input_digest is not None:
            digest = input_digest
        else:
            try:
                digest = normalization_input_digest(facts)
            except Exception as exc:
                digest = exc

        def step() -> tuple[int, PreparedExportChunk | None]:
            prepared: list[PreparedExportChunk] = []
            with self._session_factory.begin() as session:
                self._set_ingest_write_limits(session)
                loaded = self._ingest_batch_session(
                    session, records, facts, export_capture=export_capture, prepared=prepared,
                    input_digest=digest,
                )
            return loaded, prepared[0] if prepared else None

        loaded, chunk = self._retry_lock_race(step)
        if (export_capture is not None and chunk is not None
                and not hasattr(export_capture.artifacts, "record_in_transaction")):
            try:
                # DB 저장소는 fact·receipt와 같은 transaction에서 이미 확정했다.
                # 직접 파일 저장소를 쓰는 이전 도구·시험의 호환 경로다.
                # DB commit 뒤 파일을 쓴다. publisher는 receipt와 파일 digest 둘 다 확인해야 한다.
                export_capture.artifacts.publish(chunk)
            except (OSError, ExportArtifactError):
                try:
                    with self._session_factory.begin() as session:
                        self._set_ingest_lock_timeout(session)
                        self._fail_export_capture(session, export_capture, "artifact_write_failed")
                except Exception:
                    logger.warning("weather_export_failure_record_unavailable attempt_id=%s",
                                   export_capture.attempt.attempt_id)
                logger.warning("weather_export_artifact_write_failed attempt_id=%s",
                               export_capture.attempt.attempt_id)
        return loaded

    def ingest_skip_locked(
        self,
        *,
        source_records: list[Mapping[str, Any]] | None = None,
        values: list[WeatherValue] | None = None,
    ) -> tuple[int, list[str]]:
        """``ingest_batch`` that skips a location another writer holds.

        Returns what it loaded and the skipped location IDs, sorted.  Their
        facts are not published; the source records still are (an idempotent
        replay when the caller publishes the skipped facts later).  It never
        waits on a location's advisory lock, so a held location is skipped,
        never given up on; every other lock wait -- the location row's
        ``FOR UPDATE`` included -- is bounded and retried as in
        ``ingest_batch``.  For a
        collector whose next run republishes the same facts -- the alerts
        fan-out, where waiting out another job's publish failed the run.
        """
        records = source_records or []
        facts = values or []
        if not records and not facts:
            return 0, []

        def step() -> tuple[int, list[str]]:
            skipped: set[str] = set()
            with self._session_factory.begin() as session:
                self._set_ingest_write_limits(session)
                loaded = self._ingest_batch_session(session, records, facts, skipped=skipped)
            return loaded, sorted(skipped)

        return self._retry_lock_race(step)

    def stored_source_locations(
        self, source_records: Sequence[Mapping[str, Any]],
    ) -> dict[str, frozenset[str]]:
        """원천 기록마다 그 원천의 fact가 이미 있는 위치. 키는 넘겨받은 ``source_record_key``다.

        같은 원천을 여러 위치에 복제하는 수집이 이미 넣은 위치를 다시 처리하지 않게 한다. 저장된
        원천은 ``_record_source_session``과 같은 신원(제공처·dataset·entity·원문 hash)으로 찾으므로
        원문이 한 글자라도 바뀐 응답은 새 원천이고 결과에 없다. 저장된 fact의 ``known_at``은 원천을
        처음 받은 시각보다 이르지 않으므로 그 앞의 partition은 읽지 않는다.
        """
        wanted: dict[tuple[str, str, str, str, str], list[str]] = {}
        for record in source_records:
            wanted.setdefault((
                str(record["provider"]), str(record["dataset_key"]),
                str(record["source_entity_type"]), str(record["source_entity_id"]),
                _payload_hash(dict(record["payload"])),
            ), []).append(str(record["source_record_key"]))
        if not wanted:
            return {}
        source, fact = SourceRecordRow, WeatherValueRow
        with self._session_factory() as session:
            stored = {
                row.source_record_key: (tuple(row[:5]), row.fetched_at)
                for row in session.execute(select(
                    source.provider, source.dataset_key, source.source_entity_type,
                    source.source_entity_id, source.raw_payload_hash,
                    source.source_record_key, source.fetched_at,
                ).where(tuple_(
                    source.provider, source.dataset_key, source.source_entity_type,
                    source.source_entity_id, source.raw_payload_hash,
                ).in_(list(wanted))))
            }
            if not stored:
                return {}
            located = session.execute(select(
                fact.source_record_key, func.array_agg(fact.location_id.distinct()),
            ).where(
                fact.source_record_key.in_(list(stored)),
                fact.known_at >= min(fetched for _, fetched in stored.values()),
            ).group_by(fact.source_record_key)).all()
        return {
            original: frozenset(locations)
            for key, locations in located for original in wanted[stored[key][0]]
        }

    def publish_and_finish(
        self,
        *,
        run_id: str,
        source_records: list[Mapping[str, Any]],
        values: list[WeatherValue],
        grids_fetched: int,
        mid_groups_fetched: int = 0,
        requests_fetched: int = 0,
        status: str = "success",
        error: str | None = None,
        values_loaded_offset: int | None = 0,
        allow_partial_grid_export: bool = False,
    ) -> tuple[int, SyncRun]:
        """Publish facts and terminalize their run in one transaction.

        Keeping the run row lock until the conditional terminal transition
        prevents stale-run recovery from observing a half-published success.

        ``values_loaded_offset`` is what a caller already published in earlier
        batches of the same run. Without it the run row would record only this
        final batch, and a sweep that published 400,000 values across ten
        batches would report the last 50,000 -- the count operators read on the
        수집 실행 page to tell a working provider from a broken one.

        ``None``이면 각 ingest transaction이 run 행에 누적한 DB 계수를 유지한다.
        다중 chunk 게시의 중간 commit 뒤 응답이 끊겨 호출자가 반환값을 받지 못한
        경우에도 계수를 덮어쓰지 않는다. 조건부 UPDATE 자체의 행 잠금 안에서
        현재 계수를 읽으므로 동시 ingest의 확정 값도 유실하지 않는다.
        """

        def step() -> tuple[int, SyncRun, int]:
            with self._session_factory.begin() as session:
                self._set_ingest_write_limits(session)
                loaded = self._ingest_batch_session(session, source_records, values)
                if values_loaded_offset is not None:
                    loaded += values_loaded_offset
                result = session.execute(
                    update(SyncRunRow)
                    .where(SyncRunRow.run_id == run_id, SyncRunRow.status == "running")
                    .values(
                        allow_partial_grid_export=allow_partial_grid_export,
                        status=status,
                        export_status_pending=SyncRunRow.export_status_scopes.is_not(None),
                        finished_at=kst_now(),
                        grids_fetched=grids_fetched,
                        mid_groups_fetched=mid_groups_fetched,
                        requests_fetched=requests_fetched,
                        values_loaded=(
                            func.coalesce(SyncRunRow.values_loaded, 0)
                            if values_loaded_offset is None else loaded
                        ),
                        error=error,
                    )
                )
                if result.rowcount != 1:
                    raise RuntimeError("sync run ownership was lost before publish completion")
                row = session.get(SyncRunRow, run_id)
                if row is None:
                    raise KeyError(run_id)
                if values_loaded_offset is None:
                    loaded = row.values_loaded or 0
                self._project_export_terminal(session, row)
                # Every source the run published, read from its lineage rows:
                # collectors publish in location chunks, so ``source_records``
                # here is only what no fact cited.  The primary key leads with
                # ``run_id``.
                sources = int(
                    session.scalar(
                        select(func.count())
                        .select_from(SyncRunSourceRow)
                        .where(SyncRunSourceRow.run_id == run_id)
                    )
                    or 0
                )
                return loaded, self._sync_model(row), sources

        loaded, finished, sources = self._retry_lock_race(step)
        observe_sync_finished(
            finished.provider,
            finished.dataset_key,
            status=finished.status,
            requests=requests_fetched,
            sources=sources,
            values=loaded,
        )
        return loaded, finished

    def publish_alert_events(
        self, *, run_id: str, source_records: list[Mapping[str, Any]],
        requests_fetched: int,
    ) -> tuple[int, SyncRun]:
        from .alert_event_store import publish_alert_events

        return publish_alert_events(
            self, run_id=run_id, source_records=source_records,
            requests_fetched=requests_fetched,
        )

    def read_alert_events(
        self, *, bjd_code: str, since: datetime, include_partial: bool = False,
    ) -> dict[str, Any]:
        from .alert_event_store import read_alert_events

        return read_alert_events(
            self, bjd_code=bjd_code, since=since, include_partial=include_partial,
        )

    def upsert_values(self, values: list[WeatherValue]) -> int:
        # Historical method name is retained for callers; semantics are now
        # append-only insert/no-op replay, never an UPDATE.
        return self.ingest_batch(values=values)

    def record_source(
        self,
        *,
        source_record_key: str,
        provider: str,
        dataset_key: str,
        source_entity_type: str,
        source_entity_id: str,
        payload: dict[str, Any],
        fetched_at: datetime | None = None,
    ) -> None:
        """원천 응답을 보존해 weather fact와 raw lineage를 연결한다."""
        self.ingest_batch(
            source_records=[
                {
                    "source_record_key": source_record_key,
                    "provider": provider,
                    "dataset_key": dataset_key,
                    "source_entity_type": source_entity_type,
                    "source_entity_id": source_entity_id,
                    "payload": payload,
                    "fetched_at": fetched_at or kst_now(),
                }
            ]
        )

    @staticmethod
    def _retention_bounds(
        session: Session, *,
        catalog: tuple[datetime | None, list[tuple[datetime, datetime]]] | None = None,
    ) -> tuple[tuple[datetime, datetime] | None, datetime | None]:
        """``(expired window, horizon)`` from the partition catalog.

        The **horizon** is the lower bound of the oldest dated partition at or
        after DEFAULT's floor: below it, retention has dropped the day (or the
        operator purged DEFAULT), so a fact dated there may be gone.  ``None``
        without a floor (a fresh database: nothing is ever dropped).

        The **expired window** is ``[floor, horizon)`` when it is not empty:
        no partition takes a fact dated there and DEFAULT's floor refuses it.
        A fact that still arrives dated there -- a response fetched before
        retention dropped its day and only now published -- is past retention
        on arrival, so it is skipped like an idempotent replay (``False``: not
        loaded) instead of failing the batch; resurrecting it would also put an
        expired value back in the projection.

        A *replay* -- a response the store already holds, fetched again now --
        is different: it is dated by its first fetch (``_resolve_fact_session``)
        and is re-dated to this fetch when that first date is below the
        horizon and its fact is gone (``_redate_forgotten_replays_session``).
        Two catalog reads per batch.
        """
        floor, bounds = catalog if catalog is not None else WeatherRepository._retention_catalog(
            session
        )
        if floor is None:
            return None, None
        lowers = [lower for lower, _ in bounds if lower >= floor]
        if not lowers:
            return None, None
        horizon = min(lowers)
        window = (floor, horizon) if horizon > floor else None
        return window, horizon

    @staticmethod
    def _retention_catalog(
        session: Session,
    ) -> tuple[datetime | None, list[tuple[datetime, datetime]]]:
        """배치당 기존 catalog 두 조회를 일반 보존과 미래 재입장에서 공유한다."""
        connection = session.connection()
        floor = default_partition_floor(connection)
        return floor, dated_partition_bounds(connection) if floor is not None else []

    @staticmethod
    def _readmit_retained_short_session(
        session: Session, facts: list[_ResolvedFact],
        stored: dict[tuple[str, datetime | None], WeatherValueRow], *,
        catalog: tuple[datetime | None, list[tuple[datetime, datetime]]],
        admitted_at: datetime, short_cutoff: datetime,
    ) -> list[_ResolvedFact]:
        """원 clock이 사용 불가한 보존 대상만 새 known_at으로 재입장시킨다."""
        protected = [
            fact for fact in facts if fact.known_at is not None
            and retained_short_forecast(fact.value, short_cutoff)
            and (fact.value_id, fact.known_at) not in stored
        ]
        if not protected:
            return facts
        # 원 source가 새 것이면 FK상 기존 fact가 없다. 기존 source의 잊힌 clock만
        # value_id별 최초 retained row를 최대1000개씩 조회해 재입장 clock을 재사용한다.
        #
        # ``known_at`` 범위로 partition을 좁힌다. ``value_id``는 원천 키를 hash에 넣으므로 같은
        # ``value_id``의 행은 모두 그 원천을 인용한다. 그 ``known_at``은 원천의 첫 수신 시각
        # (``fact.known_at``)이거나 그 원천이 저장된 뒤 어느 배치의 재입장·재수집 시각이다. 그래서
        # 하한은 둘 중 이른 쪽이다 — 첫 수신 시각이 마지막 날짜 partition보다 뒤라 재입장한 행은
        # 첫 수신보다 이르다(배치 시각 < ``fetched_at``). 상한은 이번 배치 시각(+시계 여유)이다.
        # 범위가 없으면 ``value_id IN (...)``이 날짜 partition 전부(운영 16개)의 기본키를 1,000번씩
        # 찾았다(2026-11-17~12-11 odroid 8,812번, 평균 6.3초, 블록 2억 2,577만, 결과는 늘 0행 —
        # 대개 한 원천을 여러 위치 chunk가 나눠 쓸 때 뒤 chunk의 새 fact다). 하한 순서로 정렬해
        # chunk마다 범위를 좁게 둔다.
        clocks: dict[str, datetime] = {}
        for fact in protected:
            if fact.replayed and fact.known_at is not None:
                lower = fact.known_at
                if fact.source_imported_at is not None:
                    lower = min(lower, fact.source_imported_at)
                lower -= _READMIT_CLOCK_SKEW
                clock = clocks.get(fact.value_id)
                clocks[fact.value_id] = lower if clock is None else min(clock, lower)
        ids = sorted(clocks, key=lambda value_id: (clocks[value_id], value_id))
        latest = admitted_at + _READMIT_CLOCK_SKEW
        prior: dict[str, WeatherValueRow] = {}
        for offset in range(0, len(ids), 1000):
            chunk = ids[offset:offset + 1000]
            earliest = min(clocks[value_id] for value_id in chunk)
            requested_ids = and_(
                WeatherValueRow.value_id.in_(chunk),
                WeatherValueRow.known_at >= earliest,
                WeatherValueRow.known_at <= latest,
            )
            # 먼저 좁은 PK만 정렬한다. 전체 fact/payload는 earliest winner만 읽으며,
            # 같은 SQL snapshot에서 결합해 보존 정리와의 두 문장 사이 경합을 만들지 않는다.
            first_keys = (
                select(WeatherValueRow.value_id, WeatherValueRow.known_at)
                .where(requested_ids)
                .distinct(WeatherValueRow.value_id)
                .order_by(WeatherValueRow.value_id, WeatherValueRow.known_at)
                .cte("retained_short_first_keys")
                .prefix_with("MATERIALIZED", dialect="postgresql")
            )
            rows = session.scalars(
                select(WeatherValueRow)
                .join(first_keys, (WeatherValueRow.value_id == first_keys.c.value_id)
                      & (WeatherValueRow.known_at == first_keys.c.known_at))
                .where(requested_ids)
                .order_by(WeatherValueRow.value_id, WeatherValueRow.known_at)
            ).all()
            for row in rows:
                prior[row.value_id] = row
                stored[(row.value_id, _canonical_row_datetime(row.known_at))] = row
        floor, bounds = catalog

        def routable(clock: datetime) -> bool:
            return floor is None or clock < floor or any(
                lower <= clock < upper for lower, upper in bounds
            )

        result = []
        for fact in facts:
            if not retained_short_forecast(fact.value, short_cutoff) or fact.known_at is None:
                result.append(fact)
                continue
            row = prior.get(fact.value_id)
            if (fact.value_id, fact.known_at) in stored:
                result.append(fact)
            elif row is not None:
                result.append(replace(
                    fact, known_at=_canonical_row_datetime(row.known_at),
                    collected_at=_canonical_row_datetime(row.collected_at),
                ))
            elif routable(fact.known_at):
                # 정상 첫 입장/DEFAULT 수용이면 원 source clock을 그대로 보존한다.
                result.append(fact)
            else:
                if not routable(admitted_at):
                    raise ValueError("현재 재입장시각의 fact partition이 없습니다.")
                # source.fetched_at에 원 known_at이 남는다. collected/raw/target은 불변이다.
                result.append(replace(fact, known_at=_canonical_datetime(admitted_at)))
        return result

    @staticmethod
    def _redate_forgotten_replays_session(
        session: Session,
        facts: list[_ResolvedFact],
        stored: dict[tuple[str, datetime | None], WeatherValueRow],
        horizon: datetime, *, short_cutoff: datetime | None = None,
    ) -> list[_ResolvedFact]:
        """Re-date replays whose first fetch retention has already forgotten.

        A replayed response keeps its first fetch time as ``known_at`` so an
        identical re-fetch is a no-op rather than a new row.  Retention drops
        days, not responses: a response the provider still serves -- an alert
        still in force, a forecast nobody revised -- outlives the partition of
        its first fetch, and its source record outlives it too (every run that
        fetches it cites it in ``weather_sync_run_sources``).  Dated by that
        first fetch, the re-fetched fact would be skipped as expired (or sunk
        into DEFAULT, below the floor) and the value would vanish from the
        projection although the provider still serves it.

        So a replayed fact (``_ResolvedFact.replayed``) dated below ``horizon``
        whose stored row is gone is dated by *this* fetch
        (``WeatherValue.known_at``, else ``collected_at``) for both ``known_at``
        and ``collected_at``, as a first fetch would be.  Bitemporally that is
        exact: ``known_at`` is when this store knew the fact, and the earliest
        knowledge it still holds is this fetch.  Facts stay append-only (a new
        row; the source record is untouched) and ``known_at`` only moves
        forward for a ``value_id``.  The next replay finds that row here -- the
        earliest at or above the horizon -- and replays against it, so a
        response re-fetched every hour makes one new row per retention period,
        not one per fetch.

        Not re-dated: a fact whose stored row still exists (it replays as
        before) and a source this batch inserted (an old response arriving late
        is past retention, see ``_retention_bounds``).  A replay whose own fetch
        time is below the horizon too (an old batch published again) is past
        retention and dropped from the batch -- below the floor it would
        otherwise go back into DEFAULT, where retention never reaches it.
        """
        stale = [
            index
            for index, fact in enumerate(facts)
            if fact.replayed
            and fact.known_at is not None
            and fact.known_at < horizon
            and (fact.value_id, fact.known_at) not in stored
            and not (
                short_cutoff is not None and retained_short_forecast(fact.value, short_cutoff)
            )
        ]
        if not stale:
            return facts
        value_ids = list(dict.fromkeys(facts[index].value_id for index in stale))
        redated: dict[str, tuple[datetime, datetime | None]] = {}
        for offset in range(0, len(value_ids), 1000):
            rows = session.scalars(
                select(WeatherValueRow)
                .where(
                    WeatherValueRow.value_id.in_(value_ids[offset : offset + 1000]),
                    WeatherValueRow.known_at >= horizon,
                )
                .order_by(WeatherValueRow.known_at)
            ).all()
            for row in rows:
                known = _canonical_row_datetime(row.known_at)
                assert known is not None
                stored[(row.value_id, known)] = row
                redated.setdefault(
                    row.value_id, (known, _canonical_row_datetime(row.collected_at))
                )
        result: list[_ResolvedFact | None] = list(facts)
        for index in stale:
            fact = facts[index]
            clock = redated.get(fact.value_id)
            if clock is None:
                fetched = _canonical_datetime(fact.value.known_at or fact.value.collected_at)
                if fetched is None or fetched < horizon:
                    result[index] = None
                    continue
                clock = (fetched, fetched)
                # A duplicate later in the batch replays against this one.
                redated[fact.value_id] = clock
            result[index] = replace(fact, known_at=clock[0], collected_at=clock[1])
        return [fact for fact in result if fact is not None]

    def _refresh_current_projection_session(
        self, session: Session, facts: Sequence[_ResolvedFact]
    ) -> None:
        """Publish newest fact pointers with one set-based upsert per thousand.

        The candidates come from the insert step, which already knows each
        fact's identity -- nothing is read back from the fact table.  Several
        source revisions for one target can occur in a single KMA response
        batch; only the newest goes into the statement (an upsert cannot touch
        one row twice).  The compare-and-set is in ``PROJECTION_UPSERT_SQL``,
        atomic per row; the location locks ``_ingest_batch_session`` holds
        additionally serialize it with anchor edits.

        This used to be one ORM ``UPDATE`` per changed pointer after reading
        every candidate and every current fact back: on 2026-10-02 a short-
        forecast run spent four hours in it, row by row, holding 1,103
        location locks.
        """
        if not facts:
            return
        session.flush()
        newest_by_key: dict[tuple[Any, ...], _ResolvedFact] = {}
        for fact in facts:
            key = fact.logical_key
            previous = newest_by_key.get(key)
            if previous is None or fact.revision_order > previous.revision_order:
                newest_by_key[key] = fact
        winners = list(newest_by_key.values())
        # 예전에는 partitioned fact로 가는 FK 검사의 행별 custom plan을 피하려고
        # ``plan_cache_mode``를 바꿨다. 0052가 그 FK를 지워 필요 없다(ADR-109).
        for offset in range(0, len(winners), PROJECTION_UPSERT_ROWS):
            chunk = winners[offset : offset + PROJECTION_UPSERT_ROWS]
            # 행 묶음은 JSON 문자열 하나로 보낸다. 열마다 배열 10개를 보내면 psycopg가 원소마다
            # Python dumper를 불러(1,000행에 약 10 ms CPU) JSON 한 번(약 3 ms)보다 비쌌다.
            session.execute(
                text(PROJECTION_UPSERT_SQL),
                {"rows": json.dumps([
                    [
                        fact.value_id, fact.value.location_id, fact.value.provider,
                        fact.value.dataset_key, fact.value.weather_domain,
                        fact.value.forecast_style.value, fact.value.metric_key,
                        _iso_or_none(fact.target_at), _iso_or_none(fact.known_at),
                        fact.source_key,
                    ]
                    for fact in chunk
                ], ensure_ascii=False, separators=(",", ":"))},
            )

    def _current_value_models_many(
        self,
        session: Session,
        location_ids: Sequence[str],
        *,
        limit_per_location: int,
        prefer_current: bool,
        newest_first: bool = True,
        now: datetime | None = None,
        from_at: datetime | None = None,
        to_at: datetime | None = None,
        providers: Sequence[str] | None = None,
        kinds: Sequence[WeatherKind] | None = None,
        dataset_key: str | None = None,
        metric_key: str | None = None,
        weather_domain: str | None = None,
        metric_keys: Sequence[str] | None = None,
        per_metric: bool = False,
        exclude_alerts: bool = False,
        alerts_only: bool = False,
        alert_active_at: datetime | None = None,
        alert_locations: Mapping[str, WeatherLocation] | None = None,
        alert_budget: int | None = None,
        excluded_providers: frozenset[str] = frozenset(),
    ) -> dict[str, list[WeatherValue]]:
        """Read bounded per-location rows from the current-value projection.

        ``alert_locations`` (alert reads only) drops candidates whose warning area
        is another location's before they are hydrated, and applies the per-location
        budget to the location's own alerts; see ``_scope_alert_pairs``.
        ``alert_budget`` is internal: the original budget while a widened read runs.
        """
        if exclude_alerts and alerts_only:
            # Otherwise the branch below silently answers the opposite of what
            # ``exclude_alerts`` asked for.
            raise ValueError("exclude_alerts와 alerts_only는 함께 쓸 수 없습니다.")
        unique_ids = tuple(dict.fromkeys(location_ids))
        result: dict[str, list[WeatherValue]] = {location_id: [] for location_id in unique_ids}
        if not unique_ids:
            return result
        if alert_locations is not None:
            # 확인된 특보구역이 없는 위치의 KMA 행은 내용과 상관없이 모두 "미확인"이고, 응답에는
            # 표식 하나만 쓴다(``_scope_alert_pairs``). 위치마다 수십 행의 fact를 읽지 않고
            # 가장 앞선 한 행만 읽는다. 다른 제공처의 특보는 예산까지 그대로 읽는다.
            uncoded = [
                location_id for location_id in unique_ids
                if location_id in alert_locations
                and not has_alert_area_codes(alert_locations[location_id])
            ]
            if uncoded:
                kma = [
                    provider for provider in sorted(KMA_ALERT_PROVIDERS)
                    if providers is None or provider in providers
                ]
                read = partial(
                    self._current_value_models_many, session,
                    prefer_current=prefer_current, newest_first=newest_first, now=now,
                    from_at=from_at, to_at=to_at, kinds=kinds, dataset_key=dataset_key,
                    metric_key=metric_key, weather_domain=weather_domain,
                    metric_keys=metric_keys, per_metric=per_metric,
                    exclude_alerts=exclude_alerts, alerts_only=alerts_only,
                    alert_active_at=alert_active_at,
                )
                result.update(read(
                    uncoded, limit_per_location=alert_budget or limit_per_location,
                    providers=providers,
                    excluded_providers=excluded_providers | KMA_ALERT_PROVIDERS,
                ))
                if kma:
                    marks = read(
                        uncoded, limit_per_location=1, providers=kma,
                        excluded_providers=excluded_providers,
                    )
                    for location_id, found in marks.items():
                        result[location_id].extend(found)
                skipped = set(uncoded)
                coded = [key for key in unique_ids if key not in skipped]
                if coded:
                    result.update(read(
                        coded, limit_per_location=limit_per_location, providers=providers,
                        excluded_providers=excluded_providers, alert_budget=alert_budget,
                        alert_locations=alert_locations,
                    ))
                return result

        requested_locations = (
            select(func.unnest(bindparam(
                "current_location_ids", list(unique_ids), type_=ARRAY(String),
            )).label("location_id"))
            .subquery("current_value_locations")
        )
        if per_metric:
            if not metric_keys:
                return result
            metrics = select(func.unnest(bindparam(
                "current_metric_keys", list(metric_keys), type_=ARRAY(String),
            )).label("metric_key")).subquery("current_value_metrics")
            requested_locations = select(
                requested_locations.c.location_id, metrics.c.metric_key,
            ).select_from(requested_locations.join(metrics, true())).subquery(
                "current_value_location_metrics",
            )
        # 고정 정렬식은 generic plan에서도 기존 expression index와 일치해야 한다.
        current_styles = tuple(literal(style, literal_execute=True)
                               for style in ("observed", "nowcast"))
        timestamp = WeatherCurrentValueRow.target_at
        order: list[Any] = []
        current_marker = per_metric and kinds is not None and set(kinds) <= {"observed", "nowcast"}
        forecast_marker = per_metric and kinds is not None and set(kinds) <= {
            "ultra_short", "short", "mid",
        }
        if prefer_current and not current_marker:
            order.append(
                case(
                    (
                        WeatherCurrentValueRow.forecast_style.in_(current_styles),
                        literal(0, literal_execute=True),
                    ),
                    else_=literal(1, literal_execute=True),
                )
            )
        # Every sort key is a projection column, so the LIMIT can be applied
        # before the fact table is touched.  Ordering on ``weather_values``
        # columns forced the join ahead of the sort, which made the per-location
        # cap meaningless: the read joined a location's whole slice either way.
        if newest_first:
            order.extend(
                [
                    desc(timestamp),
                    nullslast(desc(WeatherCurrentValueRow.known_at)),
                    nullslast(desc(WeatherCurrentValueRow.source_record_key)),
                    desc(WeatherCurrentValueRow.value_id),
                ]
            )
        else:
            # ``timeline`` historically exposes chronological rows with the
            # metric key as the tie-breaker.  Keep that public ordering while
            # reading through the projection.
            order.extend(
                [
                    timestamp,
                    WeatherCurrentValueRow.metric_key,
                    nullslast(desc(WeatherCurrentValueRow.known_at)),
                    nullslast(desc(WeatherCurrentValueRow.source_record_key)),
                    desc(WeatherCurrentValueRow.value_id),
                ]
            )
        candidate = (
            select(
                WeatherCurrentValueRow.value_id.label("value_id"),
                WeatherCurrentValueRow.known_at.label("known_at"),
            )
            .where(WeatherCurrentValueRow.location_id == requested_locations.c.location_id)
            .order_by(*order)
            .limit(limit_per_location)
        )
        if per_metric:
            candidate = candidate.where(
                WeatherCurrentValueRow.metric_key == requested_locations.c.metric_key,
            )
            if current_marker or forecast_marker:
                # 고정 부분 인덱스 조건만 literal이다. 실제 요청 필터와 시각은 계속
                # bind로 유지해 prepared generic plan에서도 인덱스를 증명한다.
                styles = ("observed", "nowcast") if current_marker else (
                    "ultra_short", "short", "mid",
                )
                candidate = candidate.where(
                    WeatherCurrentValueRow.metric_key.in_(tuple(
                        literal(key, literal_execute=True) for key in _MARKER_METRIC_KEYS
                    )),
                    WeatherCurrentValueRow.forecast_style.in_(tuple(
                        literal(style, literal_execute=True) for style in styles
                    )),
                )
        if prefer_current:
            # "현재 날씨" falls back to a forecast only once observed/nowcast is
            # exhausted, and the fallback must be the nearest slot that has
            # already started -- not the nearest slot yet to come. Sorting by
            # ``target_at DESC`` alone always prefers the furthest-future row,
            # so a sparse nowcast let a same-metric mid-range forecast days out
            # outrank an ultra-short-forecast slot minutes away. Bounding the
            # fallback to ``target_at <= now`` keeps the existing DESC index
            # fully servable (a static index cannot be built against ``now()``,
            # so ordering by closeness would have forced a per-location scan);
            # observed/nowcast rows are exempt since an observation is never of
            # the future to begin with.
            candidate = candidate.where(
                or_(
                    WeatherCurrentValueRow.forecast_style.in_(current_styles),
                    WeatherCurrentValueRow.target_at <= (now or kst_now()),
                )
            )
        if providers is not None:
            candidate = candidate.where(
                WeatherCurrentValueRow.provider.in_(tuple(dict.fromkeys(providers)))
            )
        if excluded_providers:
            candidate = candidate.where(
                WeatherCurrentValueRow.provider.not_in([
                    literal(provider, literal_execute=True)
                    for provider in sorted(excluded_providers)
                ])
            )
        if kinds is not None:
            candidate = candidate.where(self._kind_predicate(WeatherCurrentValueRow, kinds))
        if from_at is not None:
            candidate = candidate.where(WeatherCurrentValueRow.target_at >= from_at)
        if to_at is not None:
            candidate = candidate.where(WeatherCurrentValueRow.target_at <= to_at)
        if dataset_key is not None:
            candidate = candidate.where(WeatherCurrentValueRow.dataset_key == dataset_key)
        if metric_key is not None:
            candidate = candidate.where(WeatherCurrentValueRow.metric_key == metric_key)
        if weather_domain is not None:
            candidate = candidate.where(WeatherCurrentValueRow.weather_domain == weather_domain)
        if metric_keys is not None:
            normalized_metric_keys = tuple(dict.fromkeys(metric_keys))
            if not normalized_metric_keys:
                return result
            candidate = candidate.where(
                WeatherCurrentValueRow.metric_key.in_(normalized_metric_keys)
            )
        if exclude_alerts or alerts_only:
            alert_filter = or_(
                WeatherCurrentValueRow.metric_key == "ALERT",
                WeatherCurrentValueRow.weather_domain.ilike("%alert%"),
                WeatherCurrentValueRow.weather_domain.ilike("%warning%"),
                WeatherCurrentValueRow.dataset_key.ilike("%alert%"),
                WeatherCurrentValueRow.dataset_key.ilike("%warning%"),
            )
            candidate = candidate.where(
                alert_filter if alerts_only else not_(alert_filter)
            )
        if alert_active_at is not None:
            # 오래된 특보의 명시 종료시각은 같은 복합 fact 키에서 LIMIT 전에 판정한다.
            # 최근 행은 명시 만료·해제도 기존처럼 후보에 남겨 최종 reducer가 처리한다.
            # 후보를 512행씩 읽는 동안 별도 fact 검산을 반복하지 않는다.
            cutoff = alert_active_at - ALERT_MAX_AGE
            # PG16이 유효 fact 전체를 hash하는 ANY로 바꾸지 않도록 상관 계획을 유지한다.
            # OFFSET 0은 결과를 줄이지 않으며 복합 키의 실행 시 파티션 제거를 보존한다.
            active_fact = select(1).where(
                WeatherValueRow.value_id == WeatherCurrentValueRow.value_id,
                WeatherValueRow.known_at == WeatherCurrentValueRow.known_at,
                WeatherValueRow.valid_until > alert_active_at,
            ).correlate(WeatherCurrentValueRow).offset(0).exists()
            if newest_first and not prefer_current and not per_metric and limit_per_location > 0:
                # target 내림차순에서 최근 적격 행이 예산을 채우면 옛 행은 이길 수
                # 없다. LIMIT 전 Sort/Bitmap 계획도 CASE 밖의 fact 검산은 하지 않는다.
                recent_prefix_full = candidate.where(
                    WeatherCurrentValueRow.target_at >= cutoff,
                ).order_by(None).offset(limit_per_location - 1).limit(1).correlate(
                    requested_locations,
                ).exists()
                active_fact = case((recent_prefix_full, false()), else_=active_fact)
            # Hash Join보다 fact 검산이 먼저 계획되어도 요청 밖 위치를 읽지 않는다.
            # 기존 Python 문자열 비교와 같은 순서로 LIMIT 경계의 동률을 고른다.
            # DB locale의 대소문자/문자 정렬이 다르면 prefix 구성원이 바뀔 수 있다.
            alert_order: list[Any] = []
            if prefer_current and not current_marker:
                alert_order.append(order[0])
            alert_order.extend([desc(timestamp)] if newest_first else [
                timestamp, WeatherCurrentValueRow.metric_key.collate("C"),
            ])
            alert_order.extend([
                nullslast(desc(WeatherCurrentValueRow.known_at)),
                nullslast(desc(WeatherCurrentValueRow.source_record_key.collate("C"))),
                desc(WeatherCurrentValueRow.value_id.collate("C")),
            ])
            candidate = candidate.order_by(None).order_by(*alert_order)
            # 적격 판정 뒤 같은 전체 정렬의 위치별 prefix만 읽는다. 최근 후보가
            # 예산을 채우면 더 오래된 행의 fact 검산은 최종 순위를 바꿀 수 없다.
            alert_candidates = candidate.where(
                WeatherCurrentValueRow.location_id == func.any(bindparam(
                    "current_location_ids", list(unique_ids), type_=ARRAY(String),
                )), or_(
                WeatherCurrentValueRow.target_at >= cutoff, active_fact,
            )).add_columns(
                WeatherCurrentValueRow.target_at.label("target_at"),
                WeatherCurrentValueRow.source_record_key.label("source_record_key"),
                WeatherCurrentValueRow.forecast_style.label("forecast_style"),
                WeatherCurrentValueRow.metric_key.label("metric_key"),
            ).lateral("active_alert_candidates")
            pointer_rows = session.execute(select(
                requested_locations.c.location_id.label("location_id"),
                alert_candidates.c.value_id, alert_candidates.c.known_at,
                alert_candidates.c.target_at, alert_candidates.c.source_record_key,
                alert_candidates.c.forecast_style, alert_candidates.c.metric_key,
            ).select_from(requested_locations.join(
                alert_candidates, true(),
            )).execution_options(yield_per=512))
            winners: dict[str, list[Any]] = {}
            for pointers in pointer_rows.partitions(512):
                for pointer in pointers:
                    winners.setdefault(pointer.location_id, []).append(pointer)
                for key, choices in winners.items():
                    choices.sort(key=lambda p: (
                        p.known_at, p.source_record_key is not None,
                        p.source_record_key or "", p.value_id,
                    ), reverse=True)
                    if newest_first:
                        choices.sort(key=lambda p: p.target_at, reverse=True)
                    else:
                        choices.sort(key=lambda p: (p.target_at, p.metric_key))
                    if prefer_current:
                        choices.sort(key=lambda p: p.forecast_style not in ("observed", "nowcast"))
                    winners[key] = choices[:limit_per_location]
            pairs = [(p.location_id, p.value_id, p.known_at)
                     for choices in winners.values() for p in choices]
            if alert_locations is not None:
                budget = alert_budget or limit_per_location
                raw = Counter(location_id for location_id, _, _ in pairs)
                pairs, matched = self._scope_alert_pairs(
                    session, pairs, alert_locations, budget=budget,
                )
                # 다른 구역의 복제 특보가 후보 예산을 채웠다면 이 위치의 특보가 그 뒤에 있을
                # 수 있다. 후보가 예산만큼 꽉 찼는데 자기 구역 특보가 예산보다 적으면 더 넓게
                # 다시 읽는다(구역을 거른 뒤 예산을 적용하는 것과 같다).
                crowded = sorted(
                    location_id for location_id in unique_ids
                    if raw[location_id] >= limit_per_location
                    and matched[location_id] < budget
                )
                if crowded and limit_per_location >= _ALERT_SCAN_MAX:
                    logger.warning(
                        "weather_marker_alert_scan_cap locations=%d limit=%d",
                        len(crowded), limit_per_location,
                    )
                elif crowded:
                    result.update(self._current_value_models_many(
                        session, crowded,
                        limit_per_location=min(limit_per_location * 4, _ALERT_SCAN_MAX),
                        prefer_current=prefer_current, newest_first=newest_first, now=now,
                        from_at=from_at, to_at=to_at, providers=providers, kinds=kinds,
                        dataset_key=dataset_key, metric_key=metric_key,
                        weather_domain=weather_domain, metric_keys=metric_keys,
                        per_metric=per_metric, exclude_alerts=exclude_alerts,
                        alerts_only=alerts_only, alert_active_at=alert_active_at,
                        alert_locations=alert_locations, alert_budget=budget,
                        excluded_providers=excluded_providers,
                    ))
                    # 넓혀 읽은 위치는 넓힌 결과가 대신한다.
                    widened = set(crowded)
                    pairs = [pair for pair in pairs if pair[0] not in widened]
        else:
            if per_metric and providers is not None and len(set(providers)) > 1:
                # 다중 제공처도 각각의 정렬된 prefix에서 대표만 읽은 뒤 병합한다.
                # IN 전체 이력을 먼저 정렬하면 generic plan의 비용이 다시 커진다.
                per_provider = union_all(*[
                    candidate.add_columns(
                        WeatherCurrentValueRow.target_at.label("target_at"),
                        WeatherCurrentValueRow.source_record_key.label("source_record_key"),
                    ).where(WeatherCurrentValueRow.provider == provider).correlate(
                        requested_locations,
                    ) for provider in dict.fromkeys(providers)
                ]).subquery("marker_provider_candidates")
                candidate = select(per_provider.c.value_id, per_provider.c.known_at).order_by(
                    per_provider.c.target_at.desc() if newest_first else per_provider.c.target_at,
                    per_provider.c.known_at.desc().nullslast(),
                    per_provider.c.source_record_key.desc().nullslast(),
                    per_provider.c.value_id.desc(),
                ).limit(limit_per_location)
            candidate = candidate.lateral().alias("current_value_candidates")
            pairs = session.execute(
                select(
                    requested_locations.c.location_id, candidate.c.value_id, candidate.c.known_at,
                ).select_from(requested_locations.join(candidate, true()))
            ).all()
        if not pairs:
            return result
        return self._hydrate_current_pairs(session, pairs, result)

    def _hydrate_current_pairs(
        self, session: Session, pairs: Sequence[Any], result: dict[str, list[WeatherValue]],
    ) -> dict[str, list[WeatherValue]]:
        if not pairs:
            return result
        # UUID만 조회하면 모든 날짜 partition을 탐색하고 다른 revision도 섞인다.
        # 배열의 같은 인덱스가 정확한 복합 키이며, 범위 조건은 partition을 제거한다.
        keys = func.unnest(
            bindparam("current_value_ids", [value_id for _, value_id, _ in pairs],
                      type_=ARRAY(String)),
            bindparam("current_known_ats", [known_at for _, _, known_at in pairs],
                      type_=ARRAY(AwareDateTime())),
        ).table_valued("value_id", "known_at").render_derived(name="current_fact_keys")
        clocks = [known_at for _, _, known_at in pairs]
        rows = session.scalars(
            select(WeatherValueRow).join(keys, and_(
                WeatherValueRow.value_id == keys.c.value_id,
                WeatherValueRow.known_at == keys.c.known_at,
            )).where(
                WeatherValueRow.known_at >= min(clocks),
                WeatherValueRow.known_at <= max(clocks),
            )
        ).all()
        by_key = {(row.value_id, row.known_at): row for row in rows}
        for location_id, value_id, known_at in pairs:
            row = by_key.get((value_id, known_at))
            if row is not None:
                result[location_id].append(self._value_model(row))
        return result

    @staticmethod
    def _classify_alert_rows(
        rows: Sequence[Any],
        locations: Mapping[str, WeatherLocation],
        *,
        budget: int,
    ) -> tuple[
        list[tuple[str, str, datetime]], Counter[str],
        set[tuple[str, str, datetime]], Counter[str],
    ]:
        """구역 판정·위치별 상한(이 위치 특보에 적용)·미확인 표식 1건. 행은 순위 순서다.

        각 행은 location_id·value_id·known_at·provider·payload를 갖는다. 순위는 위치별로
        나뉘므로 fact의 위치는 location_id와 같다. 위치 정보가 없으면 matched로 센다.
        """
        kept: list[tuple[str, str, datetime]] = []
        matched: Counter[str] = Counter()
        raw: Counter[str] = Counter()
        unverified: set[tuple[str, str, datetime]] = set()
        unverified_seen: set[str] = set()
        for row in rows:
            pair = (row.location_id, row.value_id, row.known_at)
            raw[row.location_id] += 1
            location = locations.get(row.location_id)
            scope = "matched" if location is None else alert_scope_of(
                row.provider, row.location_id, row.payload, location,
            )
            if scope == "matched":
                if matched[row.location_id] < budget:
                    matched[row.location_id] += 1
                    kept.append(pair)
            elif scope == "unverified" and row.location_id not in unverified_seen:
                unverified_seen.add(row.location_id)
                unverified.add(pair)
                kept.append(pair)
        return kept, matched, unverified, raw

    @staticmethod
    def _scope_alert_pairs(
        session: Session,
        pairs: list[tuple[str, str, datetime]],
        locations: Mapping[str, WeatherLocation],
        *,
        budget: int,
    ) -> tuple[list[tuple[str, str, datetime]], Counter[str]]:
        """다른 특보구역의 후보를 전체 모델로 만들기 전에 거른다.

        KMA 특보 목록은 발표 관서 단위로 여러 위치에 복제돼, 60개 위치 마커 한 묶음이
        1,620행을 모델로 만든 뒤 구역 판정에서 전부 버렸다(odroid 2026-11-10: 9~16초,
        대부분 ORM·Pydantic 수화). 같은 판정(``alert_scope_of``)을 provider·payload만
        읽어 먼저 한다.

        - matched: 그대로 둔다. 해제(tombstone)도 같은 구역이므로 함께 남는다.
        - unverified: 위치마다 하나만 남긴다. 응답에 쓰이지 않고 ``alert_scope_unverified``
          ("미확인 행이 하나라도 있는가")에만 쓰이므로 결과가 같다.
        - different: 응답·표식 어디에도 쓰이지 않으므로 버린다.
        위치 정보가 없으면(요청 밖 ID) 거르지 않는다.
        위치별 예산(``budget``)은 남은(이 위치에 해당하는) 행에 적용한다. 반환하는
        Counter는 위치별로 남긴 matched(·미확인 위치 정보 없음) 행 수다.
        """
        matched: Counter[str] = Counter()
        if not pairs:
            return pairs, matched
        keys = func.unnest(
            bindparam("scope_value_ids", [value_id for _, value_id, _ in pairs],
                      type_=ARRAY(String)),
            bindparam("scope_known_ats", [known_at for _, _, known_at in pairs],
                      type_=ARRAY(AwareDateTime())),
        ).table_valued("value_id", "known_at").render_derived(name="scope_fact_keys")
        clocks = [known_at for _, _, known_at in pairs]
        facts = {
            (row.value_id, row.known_at): row
            for row in session.execute(
                select(
                    WeatherValueRow.value_id, WeatherValueRow.known_at,
                    WeatherValueRow.provider, WeatherValueRow.location_id,
                    WeatherValueRow.payload,
                ).join(keys, and_(
                    WeatherValueRow.value_id == keys.c.value_id,
                    WeatherValueRow.known_at == keys.c.known_at,
                )).where(
                    WeatherValueRow.known_at >= min(clocks),
                    WeatherValueRow.known_at <= max(clocks),
                )
            )
        }
        kept: list[tuple[str, str, datetime]] = []
        unverified_kept: set[str] = set()
        for location_id, value_id, known_at in pairs:
            location = locations.get(location_id)
            fact = facts.get((value_id, known_at))
            scope = "matched" if location is None or fact is None else alert_scope_of(
                fact.provider, fact.location_id, fact.payload, location,
            )
            if scope == "matched":
                if matched[location_id] < budget:
                    matched[location_id] += 1
                    kept.append((location_id, value_id, known_at))
            elif scope == "unverified" and location_id not in unverified_kept:
                unverified_kept.add(location_id)
                kept.append((location_id, value_id, known_at))
        return kept, matched

    @staticmethod
    def _ranked_current_ids(session: Session, stmt: Any) -> Any:
        """logical weather point별 최신 known/source revision id를 반환한다."""
        ranked = select(
            WeatherValueRow.value_id.label("value_id"),
            func.row_number()
            .over(
                partition_by=(
                    WeatherValueRow.location_id,
                    WeatherValueRow.provider,
                    WeatherValueRow.dataset_key,
                    WeatherValueRow.weather_domain,
                    WeatherValueRow.forecast_style,
                    WeatherValueRow.metric_key,
                    WeatherValueRow.target_at,
                ),
                order_by=(
                    nullslast(desc(WeatherValueRow.known_at)),
                    nullslast(desc(WeatherValueRow.source_record_key)),
                    desc(WeatherValueRow.value_id),
                ),
            )
            .label("revision_rank"),
        ).select_from(WeatherValueRow)
        # ``stmt`` is a select(WeatherValueRow) with all public filters applied.
        return ranked.where(*stmt._where_criteria).subquery("current_weather_revision")

    def latest_values(
        self, location_id: str, *, limit: int = 100, now: datetime | None = None,
        exclude_alerts: bool = False,
        providers: Sequence[str] | None = None,
        kinds: Sequence[WeatherKind] | None = None,
    ) -> list[WeatherValue]:
        with self._session_factory() as session:
            return self._current_value_models_many(
                session,
                [location_id],
                limit_per_location=limit,
                prefer_current=True,
                exclude_alerts=exclude_alerts,
                now=now,
                providers=providers,
                kinds=kinds,
            ).get(location_id, [])

    def latest_values_many(
        self,
        location_ids: Sequence[str],
        *,
        limit_per_location: int = 100,
        exclude_alerts: bool = False,
        providers: Sequence[str] | None = None,
        weather_domain: str | None = None,
        metric_keys: Sequence[str] | None = None,
        now: datetime | None = None,
    ) -> dict[str, list[WeatherValue]]:
        """Fetch current projections for several locations in one query."""
        if limit_per_location <= 0:
            raise ValueError("limit_per_location은 양수여야 합니다.")
        with self._session_factory() as session:
            return self._current_value_models_many(
                session,
                location_ids,
                now=now,
                providers=providers,
                limit_per_location=limit_per_location,
                prefer_current=True,
                exclude_alerts=exclude_alerts,
                weather_domain=weather_domain,
                metric_keys=metric_keys,
            )

    def locations_without_value_at(
        self, location_ids: Sequence[str], *, provider: str, dataset_key: str, target_at: datetime
    ) -> list[str]:
        """``target_at``의 값이 하나도 없는 위치. 받은 순서를 지킨다."""
        if not location_ids:
            return []
        with self._session_factory() as session:
            stored = set(session.scalars(
                select(WeatherCurrentValueRow.location_id)
                .where(
                    WeatherCurrentValueRow.location_id.in_(location_ids),
                    WeatherCurrentValueRow.provider == provider,
                    WeatherCurrentValueRow.dataset_key == dataset_key,
                    WeatherCurrentValueRow.target_at == target_at,
                )
                .distinct()
            ))
        return [location_id for location_id in location_ids if location_id not in stored]

    def source_entities_fetched(
        self, *, provider: str, dataset_key: str, start: datetime, end: datetime
    ) -> set[str]:
        """``start`` 이상 ``end`` 전에 시작한 실행이 응답을 받아 저장한 원천 대상(격자)."""
        with self._session_factory() as session:
            return set(session.scalars(
                select(SourceRecordRow.source_entity_id)
                .join(
                    SyncRunSourceRow,
                    SyncRunSourceRow.source_record_key == SourceRecordRow.source_record_key,
                )
                .join(SyncRunRow, SyncRunRow.run_id == SyncRunSourceRow.run_id)
                .where(
                    SyncRunRow.provider == provider,
                    SyncRunRow.started_at >= start,
                    SyncRunRow.started_at < end,
                    SourceRecordRow.dataset_key == dataset_key,
                )
            ))

    def sync_runs_started_since(self, run: SyncRun, since: datetime) -> int:
        """``run``과 같은 수집이 ``since`` 뒤에 시작한 횟수. 실패한 것과 ``run``도 센다."""
        with self._session_factory() as session:
            return session.scalar(
                select(func.count()).select_from(SyncRunRow).where(
                    SyncRunRow.provider == run.provider,
                    SyncRunRow.dataset_key == run.dataset_key,
                    SyncRunRow.started_at >= since,
                )
            ) or 0

    @asynccontextmanager
    async def daily_calls(self, key: str, *, limit: int) -> AsyncIterator[
        Callable[[], Awaitable[bool]]
    ]:
        """외부 호출 직전마다 하루(KST) 횟수를 하나 쓴다. 남은 것이 없으면 ``False``다.

        횟수는 부르기 전에 DB에 남으므로 프로세스가 다시 떠도 이어진다.
        """
        from kortravelcommon.outbound_rate import PgRateLimiter, RateExhausted, RateLimits
        from sqlalchemy.ext.asyncio import async_sessionmaker

        from .ops_telemetry import telemetry_engine

        engine = telemetry_engine(self.engine.url.render_as_string(hide_password=False))
        # 1분 한도는 쓰지 않는다. 초당 속도는 라이브러리가 지킨다.
        limiter = PgRateLimiter(
            async_sessionmaker(engine), table=OutboundRateRow.__tablename__,
            limits=RateLimits(rpm=limit, tpm=1, rpd=limit, day_tz=KST),
        )

        async def take() -> bool:
            try:
                await limiter.acquire(key)
            except RateExhausted:
                return False
            return True

        try:
            yield take
        finally:
            await engine.dispose()

    def marker_values_many(
        self,
        location_ids: Sequence[str],
        *,
        limit_per_location: int = 80,
        now: datetime | None = None,
        exclude_alerts: bool = False,
        providers: Sequence[str] | None = None,
        kinds: Sequence[WeatherKind] | None = None,
        locations: Mapping[str, WeatherLocation] | None = None,
    ) -> dict[str, list[WeatherValue]]:
        """Return the small current projection needed to render map markers.

        ``locations``: the caller's already-loaded anchors. The alert prefilter uses
        them so its area check sees the same catalog the caller will apply.

        A marker only needs a weather condition/temperature and advisories;
        loading every air-quality and forecast metric makes a nationwide map
        refresh scan millions of append-only revisions.  Keep this allowlist
        in one repository boundary so the API cannot accidentally turn a
        marker request into a full fact-history query.
        """
        if not location_ids:
            return {}
        if limit_per_location <= 0:
            raise ValueError("limit_per_location은 양수여야 합니다.")
        marker_instant = now or kst_now()
        if kinds is not None:
            # 종류 미지정은 기존 최적화 경로를 유지한다. 명시한 종류는 LIMIT 전에
            # 선택하고 현재값/가까운 예보/특보가 서로의 행 예산을 소모하지 않게 한다.
            groups = [
                [kind for kind in kinds if kind in ("observed", "nowcast")],
                [kind for kind in kinds if kind in ("ultra_short", "short", "mid")],
                [kind for kind in kinds if kind == "alert" and not exclude_alerts],
            ]
            groups = [group for group in groups if group]
            result: dict[str, list[WeatherValue]] = {key: [] for key in location_ids}
            if not groups:
                return result
            budget = max(1, limit_per_location // len(groups))
            alert_locations = None
            if any(group[0] == "alert" for group in groups):
                alert_locations = dict(locations) if locations is not None else {
                    location.location_id: location
                    for location in self.get_locations_by_ids(location_ids)
                }
            with self._session_factory() as session:
                for group in groups:
                    is_forecast = group[0] in ("ultra_short", "short", "mid")
                    is_alert = group[0] == "alert"
                    rows = self._current_value_models_many(
                        # 특보는 구역을 거른 뒤 예산을 적용한다. 다른 구역 복제가 흔하므로 처음부터
                        # 후보를 예산의 4배까지 읽어 대개 한 번에 끝낸다(모자랄 때만 더 넓힌다).
                        session, location_ids,
                        limit_per_location=budget * _ALERT_FIRST_SCAN_FACTOR if is_alert else 1,
                        alert_budget=budget if is_alert else None,
                        prefer_current=not is_forecast and not is_alert,
                        newest_first=not is_forecast, now=marker_instant,
                        from_at=marker_instant.replace(minute=0, second=0, microsecond=0)
                        if is_forecast else None,
                        providers=providers, kinds=group,
                        metric_keys=None if is_alert else _MARKER_METRIC_KEYS[:budget],
                        per_metric=not is_alert,
                        alert_active_at=marker_instant if is_alert else None,
                        alert_locations=alert_locations if is_alert else None,
                    )
                    for key, found in rows.items():
                        result[key].extend(found)
            return result
        # PostgreSQL's DISTINCT ON can use the marker lookup index to read
        # one recent row per location/metric without ranking all append-only
        # revisions.  Keep the generic window-query fallback for SQLite and
        # other test dialects.
        # 호출자가 준 위치(API는 같은 catalog를 넘긴다)가 없으면 특보 행이 있을 때만 같은
        # 세션에서 읽는다(연결 하나·특보 없는 묶음은 조회 없음).
        alert_locations: dict[str, WeatherLocation] | None = (
            dict(locations) if locations is not None else None
        )
        with self._session_factory() as session:
            if session.get_bind().dialect.name != "postgresql":
                return self.latest_values_many(
                    location_ids,
                    limit_per_location=limit_per_location,
                    metric_keys=(
                        _MARKER_METRIC_KEYS if exclude_alerts else (*_MARKER_METRIC_KEYS, "ALERT")
                    ),
                    providers=providers,
                )

            # A forecast response can be ingested after the current response
            # and therefore have a larger ``known_at``.  Selecting the newest
            # row by that column alone would make a future forecast appear as
            # the marker's current condition.  Keep one value per provider /
            # metric (across current/forecast datasets), preferring
            # A forecast response can be ingested after the current response
            # and therefore have a larger ``known_at``.  Selecting the newest
            # row by that column alone would make a future forecast appear as
            # the marker's current condition.  The marker only needs one
            # representative row per location/metric; the full all-provider
            # bundle remains available from ``/resolve``.  Fetch a handful of
            # observed/nowcast candidates through a LATERAL index-only lookup,
            # then choose the newest candidate in Python.  The explicit metric
            # predicate is intentionally repeated inside the lateral query so
            # PostgreSQL can prove the partial marker index predicate even
            # though the metric value is supplied by a VALUES row.
            # VALUES.data()는 요청마다 전체 SQL을 다시 컴파일한다. 배열 bind로
            # 위치 개수와 무관한 구조를 유지해 엔진의 제한된 statement cache를 쓴다.
            requested_locations = (
                select(func.unnest(bindparam(
                    "marker_location_ids", list(location_ids), type_=ARRAY(String)
                )).label("location_id"))
                .subquery("marker_locations")
            )
            requested_metrics = (
                select(func.unnest(bindparam(
                    "marker_metric_keys", list(_MARKER_METRIC_KEYS), type_=ARRAY(String)
                )).label("metric_key"))
                .subquery("marker_metrics")
            )

            # 고정 부분 인덱스 조건은 generic plan에서도 증명할 수 있어야 한다.
            # 요청 위치/시각과 VALUES의 pair는 계속 bind parameter로 유지한다.
            marker_metric_literals = tuple(
                literal(key, literal_execute=True) for key in _MARKER_METRIC_KEYS
            )

            def candidate_ids(*, observed_only: bool) -> Any:
                predicates = [
                    WeatherValueRow.location_id == requested_locations.c.location_id,
                    WeatherValueRow.metric_key == requested_metrics.c.metric_key,
                    WeatherValueRow.metric_key.in_(marker_metric_literals),
                ]
                if providers is not None:
                    predicates.append(WeatherValueRow.provider.in_(tuple(dict.fromkeys(providers))))
                if observed_only:
                    predicates.append(
                        WeatherValueRow.forecast_style.in_(
                            (
                                literal("observed", literal_execute=True),
                                literal("nowcast", literal_execute=True),
                            )
                        )
                    )
                candidates = (
                    select(
                        WeatherValueRow.location_id.label("location_id"),
                        WeatherValueRow.metric_key.label("metric_key"),
                        WeatherValueRow.known_at.label("known_at"),
                        WeatherValueRow.source_record_key.label("source_record_key"),
                        WeatherValueRow.value_id.label("value_id"),
                    )
                    .where(*predicates)
                    .order_by(
                        nullslast(desc(WeatherValueRow.known_at)),
                        nullslast(desc(WeatherValueRow.source_record_key)),
                        desc(WeatherValueRow.value_id),
                    )
                    .limit(_MARKER_CANDIDATE_LIMIT)
                    .lateral()
                    .alias("marker_candidates")
                )
                return select(candidates).select_from(
                    requested_locations.join(requested_metrics, true()).join(
                        candidates, true()
                    )
                )

            def fetch_candidates(candidate_query: Any) -> list[Any]:
                # 후보의 index scalar만 직접 받는다. 같은 fact의 PK 재조회는
                # 최종 승자 수화 때만 수행하고 후보 top4/정렬 의미는 유지한다.
                return list(session.execute(candidate_query).all())

            if providers is None:
                observed_rows = fetch_candidates(candidate_ids(observed_only=True))
            else:
                # (위치, metric)마다 관측·실황 우선, 그다음 revision 순서로 대표 1개를 고른다
                # (선택 제공처들 사이에서도 같다). 제공처 전용 색인은 0051이 지웠다(소유자 결정
                # 2026-12-04). 위치·제공처 prefix(``uq_..._logical_point``)로 읽으면 lateral마다
                # 그 제공처의 위치 행 전체(모든 metric·시각)를 읽으므로, 관측·실황과 예보를 따로
                # 찾아 각각 종류별 마커 부분 색인(``marker_current``·``marker_forecast``, INCLUDE
                # ``provider``)의 (위치, metric) 범위만 읽는다. forecast_style은 이 두 묶음뿐이라
                # 둘의 합집합에서 (선호, revision) 최소를 고르면 예전 한 정렬의 승자와 같다.
                projection = WeatherCurrentValueRow
                selected_providers = tuple(dict.fromkeys(providers))
                styles = (
                    (0, ("observed", "nowcast")),
                    (1, ("ultra_short", "short", "mid")),
                )

                def provider_candidate(preference_rank: int, group: tuple[str, ...]) -> Any:
                    return (
                        select(projection.value_id, projection.known_at, projection.location_id,
                               projection.metric_key, projection.source_record_key,
                               literal(preference_rank, literal_execute=True).label("preference"))
                        .where(
                            projection.location_id == requested_locations.c.location_id,
                            projection.metric_key == requested_metrics.c.metric_key,
                            projection.metric_key.in_(marker_metric_literals),
                            projection.forecast_style.in_(tuple(
                                literal(style, literal_execute=True) for style in group
                            )),
                            projection.provider.in_(selected_providers),
                        )
                        .order_by(nullslast(desc(projection.known_at)),
                                  nullslast(desc(projection.source_record_key)),
                                  desc(projection.value_id))
                        .limit(1).lateral().alias(f"provider_marker_candidate_{preference_rank}")
                    )

                candidates = union_all(*(
                    select(lateral_row).select_from(
                        requested_locations.join(requested_metrics, true())
                        .join(lateral_row, true())
                    )
                    for lateral_row in (
                        provider_candidate(rank, group) for rank, group in styles
                    )
                )).subquery("provider_marker_representatives")
                provider_candidates = (
                    select(candidates)
                    .distinct(candidates.c.location_id, candidates.c.metric_key)
                    .order_by(candidates.c.location_id, candidates.c.metric_key,
                              candidates.c.preference, nullslast(desc(candidates.c.known_at)),
                              nullslast(desc(candidates.c.source_record_key)),
                              desc(candidates.c.value_id))
                )
                observed_rows = list(session.execute(provider_candidates).all())
            selected: dict[tuple[str, str], Any] = {}
            for row in observed_rows:
                pair = (row.location_id, row.metric_key)
                previous = selected.get(pair)
                if previous is None or (
                    row.known_at or datetime.min.replace(tzinfo=UTC),
                    row.source_record_key,
                    row.value_id,
                ) > (
                    previous.known_at or datetime.min.replace(tzinfo=UTC),
                    previous.source_record_key,
                    previous.value_id,
                ):
                    selected[pair] = row

            # Forecast-only anchors are uncommon, but still need an icon.  Do
            # a bounded fallback only for missing location/metric pairs so the
            # normal observed path never scans their long forecast history.
            missing_pairs = [
                (location_id, metric_key)
                for location_id in location_ids
                for metric_key in _MARKER_METRIC_KEYS
                if (location_id, metric_key) not in selected
            ]
            if missing_pairs and providers is None:
                # PostgreSQL의 다중 unnest는 같은 인덱스의 두 배열을 한 pair로
                # 묶는다. 각 pair를 보존하고 위치×metric의 추가 조합은 만들지 않는다.
                missing_locations = (
                    func.unnest(
                        bindparam("marker_missing_locations",
                                  [pair[0] for pair in missing_pairs], type_=ARRAY(String)),
                        bindparam("marker_missing_metrics",
                                  [pair[1] for pair in missing_pairs], type_=ARRAY(String)),
                    )
                    .table_valued("location_id", "metric_key")
                    .render_derived(name="marker_missing_pairs")
                )
                fallback_candidates = (
                    select(
                        WeatherValueRow.location_id.label("location_id"),
                        WeatherValueRow.metric_key.label("metric_key"),
                        WeatherValueRow.known_at.label("known_at"),
                        WeatherValueRow.source_record_key.label("source_record_key"),
                        WeatherValueRow.value_id.label("value_id"),
                    )
                    .where(
                        WeatherValueRow.location_id
                        == missing_locations.c.location_id,
                        WeatherValueRow.metric_key == missing_locations.c.metric_key,
                        WeatherValueRow.metric_key.in_(marker_metric_literals),
                        true() if providers is None else WeatherValueRow.provider.in_(
                            tuple(dict.fromkeys(providers)),
                        ),
                    )
                    .order_by(
                        nullslast(desc(WeatherValueRow.known_at)),
                        nullslast(desc(WeatherValueRow.source_record_key)),
                        desc(WeatherValueRow.value_id),
                    )
                    .limit(_MARKER_CANDIDATE_LIMIT)
                    .lateral()
                    .alias("marker_fallback_candidates")
                )
                fallback_query = select(fallback_candidates).select_from(
                    missing_locations.join(fallback_candidates, true())
                )
                for row in fetch_candidates(fallback_query):
                    pair = (row.location_id, row.metric_key)
                    previous = selected.get(pair)
                    if previous is None or (
                        row.known_at or datetime.min.replace(tzinfo=UTC),
                        row.source_record_key,
                        row.value_id,
                    ) > (
                        previous.known_at or datetime.min.replace(tzinfo=UTC),
                        previous.source_record_key,
                        previous.value_id,
                    ):
                        selected[pair] = row

            # 기존 top4 안에서 같은 Python 비교로 고른 승자만 전체 fact로 읽는다.
            # 두 배열은 같은 위치의 (value_id, known_at)이며 곱집합이 아니다.
            current_rows = []
            if selected:
                selected_keys = list(selected.values())
                winner_keys = (
                    func.unnest(
                        bindparam(
                            "marker_winner_value_ids",
                            [row.value_id for row in selected_keys],
                            type_=ARRAY(String),
                        ),
                        bindparam(
                            "marker_winner_known_ats",
                            [row.known_at for row in selected_keys],
                            type_=ARRAY(AwareDateTime()),
                        ),
                    )
                    .table_valued("value_id", "known_at")
                    .render_derived(name="marker_winner_keys")
                )
                winner_query = select(WeatherValueRow).join(
                        winner_keys,
                        and_(
                            WeatherValueRow.value_id == winner_keys.c.value_id,
                            WeatherValueRow.known_at == winner_keys.c.known_at,
                        ),
                    )
                if providers is not None:
                    winner_query = winner_query.where(
                        WeatherValueRow.known_at >= min(row.known_at for row in selected_keys),
                        WeatherValueRow.known_at <= max(row.known_at for row in selected_keys),
                    )
                winners = session.scalars(winner_query).all()
                by_key = {(row.value_id, row.known_at): row for row in winners}
                # READ COMMITTED의 다음 읽기 전에 retention으로 사라진 fact를
                # 다른 partition이나 차순위 fact로 대신하지 않는다.
                current_rows = [
                    by_key[(row.value_id, row.known_at)]
                    for row in selected_keys
                    if (row.value_id, row.known_at) in by_key
                ]
            if exclude_alerts:
                current: dict[str, list[WeatherValue]] = {key: [] for key in location_ids}
                for row in current_rows:
                    current[row.location_id].append(self._value_model(row))
                return current
            alert_station = func.coalesce(
                WeatherValueRow.payload["stn_id"].as_string(),
                WeatherValueRow.payload["stnId"].as_string(),
                WeatherValueRow.value_id,
            )
            alert_sequence = func.coalesce(
                WeatherValueRow.payload["seq"].as_string(),
                WeatherValueRow.payload["tmSeq"].as_string(),
                WeatherValueRow.value_id,
            )
            # 구역 판정(alert_scope_of)이 읽는 필드만 순위 행에 싣는다. payload 전체를
            # 두 window 정렬에 싣지 않는다(큰 묶음에서 정렬이 디스크로 넘친다).
            # 없는 키·객체가 아닌 payload/raw의 -> 는 null이라 판정은 전체 payload와 같다.
            area_keys = ("reg_id", "regId", "area_code", "areaCode", "zone_code", "zoneCode")

            def area_object(source: Any) -> Any:
                return func.json_build_object(*(
                    part for key in area_keys
                    for part in (literal_column(f"'{key}'"), source[key])
                ))

            alert_area_payload = func.json_build_object(
                *(part for key in area_keys
                  for part in (literal_column(f"'{key}'"), WeatherValueRow.payload[key])),
                literal_column("'raw'"), area_object(WeatherValueRow.payload["raw"]),
            )

            def build_alert_limited(*, exclude_kma: bool = False) -> Any:
                return _limited(_ranked(exclude_kma))

            def _ranked(exclude_kma: bool) -> Any:
                return (
                select(
                    WeatherValueRow.value_id.label("value_id"),
                    WeatherValueRow.location_id.label("location_id"),
                    WeatherValueRow.target_at.label("target_at"),
                    WeatherValueRow.known_at.label("known_at"),
                    WeatherValueRow.provider.label("provider"),
                    alert_area_payload.label("payload"),
                    func.row_number()
                    .over(
                        partition_by=(
                            WeatherValueRow.location_id,
                            WeatherValueRow.provider,
                            WeatherValueRow.dataset_key,
                            WeatherValueRow.weather_domain,
                            WeatherValueRow.metric_key,
                            WeatherValueRow.target_at,
                            alert_station,
                            alert_sequence,
                        ),
                        order_by=(
                            nullslast(desc(WeatherValueRow.known_at)),
                            desc(WeatherValueRow.target_at),
                            nullslast(desc(WeatherValueRow.source_record_key)),
                            desc(WeatherValueRow.value_id),
                        ),
                    )
                    .label("revision_rank"),
                )
                .where(
                    WeatherValueRow.location_id.in_(location_ids),
                    true() if providers is None else WeatherValueRow.provider.in_(
                        tuple(dict.fromkeys(providers)),
                    ),
                    WeatherValueRow.provider.not_in(tuple(sorted(KMA_ALERT_PROVIDERS)))
                    if exclude_kma else true(),
                    or_(
                        WeatherValueRow.weather_domain
                        == literal("weather_alert", literal_execute=True),
                        WeatherValueRow.metric_key == literal("ALERT", literal_execute=True),
                    ),
                    # Rank only what could still be active. Warnings accumulate
                    # in this append-only table, so ranking the whole history
                    # makes every marker batch sort more rows each month. The
                    # bound is the same one ``active_alert_values`` applies, so
                    # /markers and /nearby cannot disagree about a coordinate.
                    or_(
                        WeatherValueRow.target_at >= marker_instant - ALERT_MAX_AGE,
                        WeatherValueRow.valid_until > marker_instant,
                    ),
                )
                .subquery("marker_alert_values")
                )

            def _limited(alert_ranked: Any) -> Any:
                return (
                select(
                    alert_ranked.c.location_id,
                    alert_ranked.c.value_id,
                    alert_ranked.c.known_at,
                    alert_ranked.c.provider,
                    alert_ranked.c.payload,
                    func.row_number()
                    .over(
                        partition_by=alert_ranked.c.location_id,
                        order_by=(
                            desc(alert_ranked.c.target_at),
                            nullslast(desc(alert_ranked.c.known_at)),
                            desc(alert_ranked.c.value_id),
                        ),
                    )
                    .label("location_rank"),
                )
                .where(alert_ranked.c.revision_rank == 1)
                .subquery("limited_marker_alert_values")
                )

            alert_limited = build_alert_limited()
            result: dict[str, list[WeatherValue]] = {
                location_id: [] for location_id in location_ids
            }
            for row in current_rows:
                result.setdefault(row.location_id, []).append(self._value_model(row))
            # 다른 구역 복제 특보가 위치별 상한을 채워 이 구역 특보를 밀어내지 않도록, 순위 행을
            # 받아 구역을 먼저 판정하고 상한은 이 위치 특보에 적용한다(kind 지정 경로와 같은 의미,
            # #216·#219). 첫 조회는 상한의 4배, 모자란 위치만 _ALERT_SCAN_MAX까지 넓힌다.
            alert_budget = min(limit_per_location, 100)

            def ranked_alerts(
                cap: int, only: Sequence[str] | None = None, limited: Any = None,
            ) -> tuple[
                list[tuple[str, str, datetime]], Counter[str],
                set[tuple[str, str, datetime]], Counter[str],
            ]:
                source = alert_limited if limited is None else limited
                query = select(
                    source.c.location_id, source.c.value_id,
                    source.c.known_at, source.c.provider,
                    source.c.payload,
                ).where(source.c.location_rank <= cap)
                if only is not None:
                    query = query.where(source.c.location_id.in_(only))
                rows = session.execute(query.order_by(
                    source.c.location_id, source.c.location_rank,
                )).all()
                return self._classify_alert_rows(rows, alert_catalog(rows), budget=alert_budget)

            def alert_catalog(rows: Sequence[Any]) -> dict[str, WeatherLocation]:
                nonlocal alert_locations
                if alert_locations is None:
                    if not rows:
                        return {}
                    alert_locations = {
                        row.location_id: self._location_model(row)
                        for row in session.scalars(select(WeatherLocationRow).where(
                            WeatherLocationRow.location_id.in_(sorted(set(location_ids))),
                        )).all()
                    }
                return alert_locations

            first_cap = alert_budget * _ALERT_FIRST_SCAN_FACTOR
            kept, matched, unverified, raw = ranked_alerts(first_cap)
            crowded = sorted(
                location_id for location_id in raw
                if raw[location_id] >= first_cap and matched[location_id] < alert_budget
            )
            catalog = alert_locations or {}
            # 구역 정보가 없는 위치의 KMA 행은 모두 미확인이라 넓혀도 matched가 될 수
            # 없다. 그 위치는 KMA 밖 제공처만 넓혀 읽고 첫 조회의 미확인 표식은 둔다
            # (kind 지정 경로와 같다).
            uncoded = [
                location_id for location_id in crowded
                if location_id in catalog and not has_alert_area_codes(catalog[location_id])
            ]
            uncoded_set = set(uncoded)
            coded = [location_id for location_id in crowded if location_id not in uncoded_set]
            capped = False
            if coded:
                wide = ranked_alerts(_ALERT_SCAN_MAX, coded)
                coded_set = set(coded)
                kept = [pair for pair in kept if pair[0] not in coded_set] + wide[0]
                unverified = {pair for pair in unverified if pair[0] not in coded_set} | wide[2]
                capped |= any(wide[3][location_id] >= _ALERT_SCAN_MAX
                              and wide[1][location_id] < alert_budget for location_id in coded)
            if uncoded:
                wide = ranked_alerts(
                    _ALERT_SCAN_MAX, uncoded, build_alert_limited(exclude_kma=True),
                )
                kept = [
                    pair for pair in kept if pair[0] not in uncoded_set or pair in unverified
                ] + wide[0]
                capped |= any(wide[3][location_id] >= _ALERT_SCAN_MAX
                              and wide[1][location_id] < alert_budget for location_id in uncoded)
            if capped:
                logger.warning(
                    "weather_marker_alert_scan_cap locations=%d limit=%d",
                    len(crowded), _ALERT_SCAN_MAX,
                )
            alert_rows = []
            if kept:
                keys = (
                    func.unnest(
                        bindparam("provider_alert_value_ids",
                                  [value_id for _, value_id, _ in kept],
                                  type_=ARRAY(String)),
                        bindparam("provider_alert_known_ats",
                                  [known_at for _, _, known_at in kept],
                                  type_=ARRAY(AwareDateTime())),
                    ).table_valued("value_id", "known_at")
                    .render_derived(name="provider_alert_keys")
                )
                fact = select(WeatherValueRow).where(
                    WeatherValueRow.value_id == keys.c.value_id,
                    WeatherValueRow.known_at == keys.c.known_at,
                    WeatherValueRow.known_at >= min(known_at for _, _, known_at in kept),
                    WeatherValueRow.known_at <= max(known_at for _, _, known_at in kept),
                ).limit(1).lateral("provider_alert_fact")
                fact_row = aliased(WeatherValueRow, fact)
                # key당 PK lookup을 강제해 큰 fact 전체와 hash JOIN하지 않는다.
                alert_rows = session.scalars(select(fact_row).select_from(
                    keys.join(fact, true()),
                ).order_by(fact_row.location_id, desc(fact_row.target_at))).all()

            scoped: dict[str, list[WeatherValue]] = {}
            markers: dict[str, list[WeatherValue]] = {}
            for row in alert_rows:
                # 미확인 표식 행은 활성 판정(같은 관서·이름 축약)에 섞지 않는다. 섞이면 이 구역
                # 특보를 지우거나 표식이 사라진다(kind 지정 경로와 같다).
                key = (row.location_id, row.value_id, row.known_at)
                target = markers if key in unverified else scoped
                target.setdefault(row.location_id, []).append(self._value_model(row))
            for location_id, alert_values in scoped.items():
                result.setdefault(location_id, []).extend(active_alert_values(alert_values))
            for location_id, alert_values in markers.items():
                result.setdefault(location_id, []).extend(alert_values)
            return result

    def timeline_many(
        self, location_ids: Sequence[str], *, limit_per_location: int = 500,
        exclude_alerts: bool = False,
    ) -> dict[str, list[WeatherValue]]:
        """Return current projections for forecast/alert bundle queries in one SQL read.

        Rows are ordered newest-first, so ``limit_per_location`` keeps the far
        end of the horizon.  Bundles that need upcoming values should use
        :meth:`forecast_many`, which anchors the window instead.
        """
        if limit_per_location <= 0:
            raise ValueError("limit_per_location은 양수여야 합니다.")
        with self._session_factory() as session:
            return self._current_value_models_many(
                session,
                location_ids,
                limit_per_location=limit_per_location,
                exclude_alerts=exclude_alerts,
                prefer_current=False,
            )

    def forecast_many(
        self,
        location_ids: Sequence[str],
        *,
        from_at: datetime,
        limit_per_location: int = 500,
    ) -> dict[str, list[WeatherValue]]:
        """Return upcoming forecast rows per location, nearest target first.

        ``timeline_many`` orders newest-first, so bounding it keeps the far end
        of the horizon and drops everything between now and then.  Reading
        ascending from ``from_at`` makes the row limit cut the distant future
        instead, which is the half a bundle can afford to lose.  Alerts are
        excluded because they carry past ``target_at`` values and would
        otherwise consume the window; read them with :meth:`alert_values_many`.
        """
        if limit_per_location <= 0:
            raise ValueError("limit_per_location은 양수여야 합니다.")
        with self._session_factory() as session:
            return self._current_value_models_many(
                session,
                location_ids,
                limit_per_location=limit_per_location,
                prefer_current=False,
                newest_first=False,
                from_at=from_at,
                exclude_alerts=True,
            )

    def other_alerts_many(
        self, location_ids: Sequence[str], *, now: datetime, providers: Sequence[str] | None,
        include_scheduled: bool,
    ) -> dict[str, list[WeatherValue]]:
        """관측·현재값 색인에서 타 제공처 후보를 읽고 위치별 해제·발효를 접는다.

        원본 행 수로 자르면 해제·만료·중복이 다른 특보의 자리를 차지한다.
        장기 특보의 과거 해제도 필요하므로 보존 중인 타 제공처 특보만 위치별로 접는다.
        """
        result = {}
        for loc, rows in self._other_alert_groups(location_ids, providers=providers):
            selected = active_alert_values(rows, now=now)
            if include_scheduled:
                selected.extend(scheduled_alert_values(rows, now=now))
            result[loc] = selected
        return result

    def legacy_kma_alerts_many(
        self, location_ids: Sequence[str], *, providers: Sequence[str] | None,
        locations: Mapping[str, WeatherLocation] | None = None,
    ) -> dict[str, list[WeatherValue]]:
        """구역 수집 전의 복제 자료도 구역과 해제를 판정하기 전에 자르지 않는다."""
        kma = sorted(KMA_ALERT_PROVIDERS.intersection(
            providers if providers is not None else KMA_ALERT_PROVIDERS,
        ))
        if not location_ids or not kma:
            return {}
        # 미확인 위치는 구역과 일치할 수 없어 표식용 한 행만 읽는다.
        uncoded = {
            key for key in location_ids if locations is not None and key in locations
            and not has_alert_area_codes(locations[key])
        }
        result = self.alert_values_many(
            sorted(uncoded), limit_per_location=1, providers=kma,
        ) if uncoded else {}
        coded = sorted(set(location_ids) - uncoded)
        if not coded:
            return result
        current = WeatherCurrentValueRow
        stmt = select(current.location_id, current.value_id, current.known_at).where(
            current.location_id.in_(coded), current.provider.in_(kma),
            text(f"({_ALERT_PROJECTION_PREDICATE})"),
        )
        with self._session_factory() as session:
            pairs = [(k, v, t) for k, v, t in session.execute(stmt)]
            if locations and pairs:
                pairs, _ = self._scope_alert_pairs(session, pairs, locations, budget=len(pairs))
            result.update({key: [] for key in coded})
            return self._hydrate_current_pairs(session, pairs, result)

    def _other_alert_groups(
        self, location_ids: Sequence[str], *, providers: Sequence[str] | None,
    ) -> Iterator[tuple[str, list[WeatherValue]]]:
        if not location_ids:
            return
        current = WeatherCurrentValueRow
        fact = WeatherValueRow
        # 같은 시각의 서로 다른 관서·발표 순번은 현재 포인터 하나에 합쳐진다.
        # 표준 특보는 관측 색인에서 발표별 최신 수정본을, 그 밖의 형식은 포인터에서 읽는다.
        canonical = text("(weather_domain = 'weather_alert' OR metric_key = 'ALERT')")
        revisions = select(
            fact.location_id, fact.value_id, fact.known_at,
            func.row_number().over(
                partition_by=(
                    fact.location_id, fact.provider, fact.dataset_key, fact.weather_domain,
                    fact.metric_key, fact.target_at,
                    func.coalesce(
                        fact.payload["stn_id"].as_string(), fact.payload["stnId"].as_string(),
                        fact.value_id,
                    ),
                    func.coalesce(
                        fact.payload["seq"].as_string(), fact.payload["tmSeq"].as_string(),
                        fact.value_id,
                    ),
                ),
                order_by=(
                    fact.known_at.desc(), fact.source_record_key.desc(), fact.value_id.desc(),
                ),
            ).label("revision_rank"),
        ).where(
            fact.location_id.in_(location_ids), canonical,
            fact.provider.not_in(sorted(KMA_ALERT_PROVIDERS)),
        )
        candidates = select(
            current.location_id, current.value_id, current.known_at,
        ).where(
            current.location_id.in_(location_ids), text(_OTHER_ALERT_PREDICATE),
            text("NOT (weather_domain = 'weather_alert' OR metric_key = 'ALERT')"),
        )
        if providers is not None:
            revisions = revisions.where(fact.provider.in_(providers))
            candidates = candidates.where(current.provider.in_(providers))
        ranked = revisions.subquery()
        keys = union_all(
            candidates,
            select(ranked.c.location_id, ranked.c.value_id, ranked.c.known_at).where(
                ranked.c.revision_rank == 1,
            ),
        ).subquery()
        value = select(fact).where(
            fact.value_id == keys.c.value_id, fact.known_at == keys.c.known_at,
        ).limit(1).lateral()
        row = aliased(WeatherValueRow, value)
        query = select(row).select_from(keys.join(value, true())).order_by(
            keys.c.location_id,
        ).execution_options(yield_per=512)
        with self._session_factory() as session:
            for loc, group in groupby(session.scalars(query), key=lambda r: r.location_id):
                yield loc, [self._value_model(item) for item in group]

    def alert_values_many(
        self,
        location_ids: Sequence[str],
        *,
        limit_per_location: int = 20,
        now: datetime | None = None,
        providers: Sequence[str] | None = None,
        exclude_kma: bool = False,
        locations: Mapping[str, WeatherLocation] | None = None,
    ) -> dict[str, list[WeatherValue]]:
        """Return the newest alert rows per location, independent of any bundle budget.

        ``locations``: the caller's already-loaded anchors. Rows of another warning area
        are then dropped before they are hydrated and before the budget is applied, and a
        location without a confirmed area gets one KMA row (enough for the caller's
        ``alert_scope_unverified``); see ``_scope_alert_pairs``.

        A warning is announced once and stays active for as long as its
        validity window says.  Sharing a row budget with current values
        therefore drops warnings as soon as enough observations arrive after
        the announcement, which is the opposite of what a map needs.

        The read is bounded by the same rule ``active_alert_values`` applies, so
        it cannot hide a warning the reducer would still call active: recent
        announcements, plus anything whose ``valid_until`` is still ahead.
        ``ix_weather_current_values_alert_lookup`` keeps the walk on alert rows
        alone; without it a location that never carried a warning reads its
        whole projection slice to answer nothing.
        """
        if limit_per_location <= 0:
            raise ValueError("limit_per_location은 양수여야 합니다.")
        with self._session_factory() as session:
            return self._current_value_models_many(
                session,
                location_ids,
                limit_per_location=limit_per_location,
                prefer_current=False,
                providers=providers,
                excluded_providers=KMA_ALERT_PROVIDERS if exclude_kma else frozenset(),
                alerts_only=True,
                alert_active_at=now or kst_now(),
                alert_locations=locations,
            )

    def timeline(
        self,
        location_id: str,
        *,
        from_at: datetime | None = None,
        to_at: datetime | None = None,
        providers: Sequence[str] | None = None,
        kinds: Sequence[WeatherKind] | None = None,
        dataset_key: str | None = None,
        metric_key: str | None = None,
        limit: int = 500,
        include_revisions: bool = False,
        exclude_alerts: bool = False,
    ) -> list[WeatherValue]:
        if not include_revisions:
            with self._session_factory() as session:
                return self._current_value_models_many(
                    session,
                    [location_id],
                    limit_per_location=limit,
                    prefer_current=False,
                    newest_first=False,
                    from_at=from_at,
                    to_at=to_at,
                    providers=providers,
                    kinds=kinds,
                    dataset_key=dataset_key,
                    metric_key=metric_key,
                    exclude_alerts=exclude_alerts,
                ).get(location_id, [])
        with self._session_factory() as session:
            timestamp = func.coalesce(
                WeatherValueRow.target_at,
                WeatherValueRow.valid_at,
                WeatherValueRow.observed_at,
                WeatherValueRow.issued_at,
            )
            stmt = select(WeatherValueRow).where(WeatherValueRow.location_id == location_id)
            if providers is not None:
                stmt = stmt.where(
                    WeatherValueRow.provider.in_(tuple(dict.fromkeys(providers)))
                )
            if kinds is not None:
                stmt = stmt.where(self._kind_predicate(WeatherValueRow, kinds))
            if from_at is not None:
                stmt = stmt.where(timestamp >= from_at)
            if to_at is not None:
                stmt = stmt.where(timestamp <= to_at)
            if dataset_key:
                stmt = stmt.where(WeatherValueRow.dataset_key == dataset_key)
            if metric_key:
                stmt = stmt.where(WeatherValueRow.metric_key == metric_key)
            if exclude_alerts:
                alert_filter = or_(
                    WeatherValueRow.metric_key == "ALERT",
                    WeatherValueRow.weather_domain.ilike("%alert%"),
                    WeatherValueRow.weather_domain.ilike("%warning%"),
                    WeatherValueRow.dataset_key.ilike("%alert%"),
                    WeatherValueRow.dataset_key.ilike("%warning%"),
                )
                # Apply the event filter before revision ranking and LIMIT so
                # an old alert feed cannot consume the entire forecast page.
                stmt = stmt.where(not_(alert_filter))
            if not include_revisions:
                ranked = self._ranked_current_ids(session, stmt)
                stmt = stmt.join(ranked, WeatherValueRow.value_id == ranked.c.value_id).where(
                    ranked.c.revision_rank == 1
                )
            stmt = stmt.order_by(timestamp, WeatherValueRow.metric_key).limit(limit)
            return [self._value_model(row) for row in session.scalars(stmt).all()]

    def nearest_locations(
        self, latitude: float, longitude: float, *, radius_km: float, limit: int = 20
    ) -> list[tuple[WeatherLocation, float]]:
        """Return nearest enabled anchors using a bounded PostgreSQL query.

        The latitude/longitude index removes the overwhelming majority of the
        catalog before PostgreSQL evaluates the exact Haversine distance.  The
        exact distance and ordering stay in SQL, so a nationwide catalog is
        never materialized and sorted by Python.
        """
        if limit <= 0:
            raise ValueError("limit은 양수여야 합니다.")
        circle = self._nearest_circle(latitude, longitude, radius_km)
        if circle is None:
            return []
        predicates, distance_km = circle
        with self._session_factory() as session:
            stmt = (
                select(WeatherLocationRow, distance_km.label("distance_km"))
                .where(*predicates)
                .order_by(distance_km, WeatherLocationRow.location_id)
                .limit(limit)
            )
            return [
                (self._location_model(row), float(distance))
                for row, distance in session.execute(stmt).all()
            ]

    def resolve_locations(
        self, latitude: float, longitude: float, *, radius_km: float,
    ) -> tuple[tuple[WeatherLocation, float], list[tuple[WeatherLocation, float]]] | None:
        """``/v1/weather/resolve``의 기준 위치와 같은 지점의 원천 후보를 SQL에서 고른다.

        기준은 반경 안에서 가장 가까운 측정점(``metadata.measurement_point``가 객체이고
        ``station_name``이 공백만이 아닌 문자열), 측정점이 없으면 가장 가까운 위치다. 후보는
        요청 좌표에서 ``max(5, 기준 거리 + 5)``km(요청 반경 이하) 안의 측정점이 아닌 다른
        위치이며 거리·``location_id`` 순이다. 반경 안의 위치가 없으면 None이다.

        예전에는 반경 안 최대 1만 행을 ORM으로 읽어 Python에서 골랐다(호출 검토 B10). 판정
        규칙은 API의 ``measurement_point_out``과 같다(공백은 Python ``str.strip()`` 기준).
        """
        circle = self._nearest_circle(latitude, longitude, radius_km)
        if circle is None:
            return None
        predicates, distance_km = circle
        is_station = self._station_expression()
        anchor = (
            select(
                WeatherLocationRow.location_id.label("location_id"),
                distance_km.label("distance_km"),
            )
            .where(*predicates)
            .order_by(is_station.desc(), distance_km, WeatherLocationRow.location_id)
            .limit(1)
            .cte("resolve_anchor")
        )
        is_anchor = WeatherLocationRow.location_id == anchor.c.location_id
        stmt = (
            select(WeatherLocationRow, distance_km.label("distance_km"))
            .join(anchor, true())
            .where(
                *predicates,
                or_(
                    is_anchor,
                    and_(
                        distance_km <= func.greatest(5.0, anchor.c.distance_km + 5.0),
                        not_(is_station),
                    ),
                ),
            )
            .order_by(is_anchor.desc(), distance_km, WeatherLocationRow.location_id)
        )
        with self._session_factory() as session:
            rows = [
                (self._location_model(row), float(distance))
                for row, distance in session.execute(stmt).all()
            ]
        if not rows:
            return None
        return rows[0], rows[1:]

    @staticmethod
    def _nearest_circle(
        latitude: float, longitude: float, radius_km: float,
    ) -> tuple[list[Any], Any] | None:
        """반경 원의 SQL 조건(활성·위경도 상자·정확한 거리)과 거리식. 상자가 비면 None."""
        bounds = WeatherRepository._circle_bounds(latitude, longitude, radius_km)
        if bounds is None:
            return None
        min_latitude, max_latitude, min_longitude, max_longitude = bounds
        distance_km = WeatherRepository._distance_km(latitude, longitude)
        return [
            WeatherLocationRow.enabled.is_(True),
            WeatherLocationRow.latitude >= min_latitude,
            WeatherLocationRow.latitude <= max_latitude,
            WeatherLocationRow.longitude >= min_longitude,
            WeatherLocationRow.longitude <= max_longitude,
            distance_km <= radius_km,
        ], distance_km

    @staticmethod
    def _station_expression() -> Any:
        point = _nul_safe_json(WeatherLocationRow.metadata_json)["measurement_point"]
        station_name = point["station_name"]
        return func.coalesce(
            and_(
                func.json_typeof(point) == "object",
                func.json_typeof(station_name) == "string",
                station_name.as_string().regexp_match(_NON_BLANK_PATTERN),
            ),
            false(),
        )

    @staticmethod
    def _circle_bounds(
        latitude: float, longitude: float, radius_km: float,
    ) -> tuple[float, float, float, float] | None:
        if not all(math.isfinite(value) for value in (latitude, longitude, radius_km)):
            raise ValueError("좌표와 반경은 유한한 숫자여야 합니다.")
        if radius_km <= 0:
            raise ValueError("radius_km은 양수여야 합니다.")

        earth_km = 6371.0088
        # Haversine uses radians while the catalog stores degrees.
        degrees_per_radian = 180.0 / math.pi
        angular_radius = radius_km / earth_km
        latitude_delta = angular_radius * degrees_per_radian
        cosine = abs(math.cos(math.radians(latitude)))
        # 선형 각도/cos 근사는 동·서 끝을 작게 잡는다. 최종 거리 검사 전에
        # 실제 원 안의 지점을 버리지 않도록 구면 원의 경도 극값을 사용한다.
        longitude_delta = (
            180.0
            if abs(latitude) + latitude_delta >= 90.0
            else math.asin(min(1.0, math.sin(angular_radius) / max(cosine, 1e-12)))
            * degrees_per_radian
        )
        # Catalog constraints are Korea-specific.  Clamping the box to those
        # bounds keeps the composite coordinate index selective at edge
        # coordinates and avoids an unnecessary antimeridian branch.
        min_latitude = max(33.0, latitude - latitude_delta)
        max_latitude = min(43.0, latitude + latitude_delta)
        min_longitude = max(124.0, longitude - longitude_delta)
        max_longitude = min(132.0, longitude + longitude_delta)
        if min_latitude > max_latitude or min_longitude > max_longitude:
            return None

        return min_latitude, max_latitude, min_longitude, max_longitude

    @staticmethod
    def _distance_km(latitude: Any, longitude: Any) -> Any:
        earth_km = 6371.0088
        lat1 = func.radians(latitude)
        lat2 = func.radians(WeatherLocationRow.latitude)
        delta_lat = func.radians(WeatherLocationRow.latitude - latitude)
        delta_lon = func.radians(WeatherLocationRow.longitude - longitude)
        haversine_a = (
            func.pow(func.sin(delta_lat / 2), 2)
            + func.cos(lat1)
            * func.cos(lat2)
            * func.pow(func.sin(delta_lon / 2), 2)
        )
        return (
            2
            * earth_km
            * func.asin(func.sqrt(func.least(haversine_a, 1.0)))
        )

    def resolve_candidates_many(
        self, coordinates: Sequence[tuple[float, float]], *, radius_km: float, count: int,
    ) -> list[list[tuple[str, float, bool, bool]]]:
        """좌표별 (id, km, 기준 여부, 원천 여부). 단건과 같은 원·정렬로 후보까지 한 번에."""
        groups: list[list[tuple[str, float, bool, bool]]] = [[] for _ in coordinates]
        rows = [
            (i, lat, lon, *bounds) for i, (lat, lon) in enumerate(coordinates)
            if (bounds := self._circle_bounds(lat, lon, radius_km)) is not None
        ]
        if not rows:
            return groups
        points = values(
            column("idx", Integer), column("lat", Float), column("lon", Float),
            column("south", Float), column("north", Float),
            column("west", Float), column("east", Float), name="points",
        ).data(rows)
        q = points.c
        loc = WeatherLocationRow
        distance = self._distance_km(q.lat, q.lon)
        station = self._station_expression()
        order = [distance, loc.location_id]
        ranked = select(
            q.idx, loc.location_id, distance.label("km"), station.label("station"),
            func.row_number().over(partition_by=q.idx, order_by=order).label("rank"),
            func.first_value(loc.location_id).over(
                partition_by=q.idx, order_by=[station.desc(), *order],
            ).label("anchor"),
            func.first_value(distance).over(
                partition_by=q.idx, order_by=[station.desc(), *order],
            ).label("anchor_km"),
        ).select_from(points).join(loc, and_(
            loc.enabled.is_(True), loc.latitude.between(q.south, q.north),
            loc.longitude.between(q.west, q.east), distance <= radius_km,
        )).subquery().c
        anchor = ranked.location_id == ranked.anchor
        source = or_(anchor, and_(not_(ranked.station), ranked.km <= ranked.anchor_km + 5.0))
        stmt = select(ranked.idx, ranked.location_id, ranked.km, anchor, source).where(
            or_(ranked.rank <= count, source),
        ).order_by(ranked.idx, ranked.rank)
        with self._session_factory() as session:
            for idx, key, km, primary, included in session.execute(stmt):
                groups[idx].append((key, float(km), primary, included))
        return groups

    def marker_locations(
        self, west: float, south: float, east: float, north: float, limit: int,
    ) -> list[WeatherLocation]:
        """경계 포함, 사각형 안에서만 중심 거리·id 순으로 제한한다."""
        loc = WeatherLocationRow
        distance = self._distance_km((south + north) / 2, (west + east) / 2)
        stmt = select(loc).where(
            loc.enabled.is_(True), loc.latitude.between(south, north),
            loc.longitude.between(west, east),
        ).order_by(distance, loc.location_id).limit(limit)
        with self._session_factory() as session:
            return [self._location_model(row) for row in session.scalars(stmt)]

    @staticmethod
    def _status_scope_dict(key: SourceKey) -> dict[str, str]:
        return {
            "provider": key.provider, "dataset_key": key.dataset_key,
            "forecast_style": key.forecast_style,
        }

    def _capture_export_fetch_clocks(
        self, session: Session, records: list[Mapping[str, Any]],
    ) -> None:
        if not self.export_status_enabled:
            return
        # canonical raw의 옛 fetched_at으로 대체하기 전 실제 이번 응답 시각을 보존한다.
        grouped: dict[tuple[str, str, str], tuple[datetime, datetime]] = {}
        allowed = {(key.provider, key.dataset_key) for key in status_scopes()}
        try:
            for record in records:
                fetched = record.get("fetched_at")
                run_id = record.get("run_id")
                if run_id is None or not isinstance(fetched, datetime):
                    continue
                if fetched.tzinfo is None or fetched.utcoffset() is None:
                    continue
                identity = (str(run_id), str(record["provider"]), str(record["dataset_key"]))
                if (identity[1], identity[2]) not in allowed:
                    continue
                previous = grouped.get(identity, (fetched, fetched))
                grouped[identity] = (min(previous[0], fetched), max(previous[1], fetched))
                if len(grouped) > 128:
                    raise ValueError("상태 fetch scope 상한을 초과했습니다.")
            if not grouped:
                return
            with status_transaction(session.connection()):
                statuses = ExportSourceStatuses(Base.metadata)
                for (run_id, provider, dataset), (first, last) in grouped.items():
                    statuses.record_fetch_clock(
                        session.connection(), run_id=run_id, provider=provider,
                        dataset_key=dataset, fetched_at=first, last_fetched_at=last,
                    )
        except (SQLAlchemyError, ValueError):
            logger.warning("export 실제 수집 시각을 저장하지 못했습니다.")

    @staticmethod
    def _still_known_status_scopes(row: SyncRunRow) -> tuple[SourceKey, ...]:
        """저장된 실행 계획 중 현재 catalog가 같은 provider로 아직 아는 scope만 남긴다."""
        parsed: set[SourceKey] = set()
        stored = row.export_status_scopes
        for item in stored if isinstance(stored, list) else []:
            try:
                if isinstance(item, Mapping):
                    parsed.add(SourceKey(**item))
            except (TypeError, ValueError):
                continue
        allowed = set(dataset_scopes(row.provider, {key.dataset_key for key in parsed}))
        return tuple(sorted(parsed & allowed))[:128]

    def _project_export_terminal(self, session: Session, row: SyncRunRow) -> None:
        """성공한 native CAS의 소유권 아래에서만 파생 terminal을 기록한다."""
        if not self.export_status_enabled or not row.export_status_scopes:
            return
        repaired = None
        try:
            scopes = tuple(SourceKey(**item) for item in row.export_status_scopes)
            allowed = set(dataset_scopes(row.provider, {key.dataset_key for key in scopes}))
            if len(scopes) > 128 or len(set(scopes)) != len(scopes) or set(scopes) != allowed:
                raise ValueError("native 실행의 상태 scope가 올바르지 않습니다.")
        except (TypeError, ValueError) as exc:
            # dataset 개명·제거나 SourceKey 모양 변경 뒤 남은 옛 계획은 재시도해도 같다.
            # 아직 유효한 scope만 기록하고 pending을 풀어 W4가 영구503으로 막히지 않게 한다.
            scopes, repaired = self._still_known_status_scopes(row), type(exc).__name__
        try:
            with status_transaction(session.connection()):
                statuses = ExportSourceStatuses(Base.metadata)
                for key in scopes:
                    fetched = statuses.fetch_clock(
                        session.connection(), run_id=row.run_id,
                        provider=key.provider, dataset_key=key.dataset_key,
                    )
                    statuses.record_terminal(
                        session.connection(), key, run_id=row.run_id,
                        started_at=row.started_at, finished_at=row.finished_at,
                        status=row.status if row.status in TERMINALS else "failed",
                        source_collected_at=fetched,
                    )
                session.execute(update(SyncRunRow).where(
                    SyncRunRow.run_id == row.run_id,
                ).values(export_status_pending=False))
        except (SQLAlchemyError, TypeError, ValueError):
            # 잠금·기록 실패는 pending을 남겨 다음 조회가 다시 시도한다.
            logger.warning("export terminal 상태를 저장하지 못했습니다.")
            return
        if repaired is not None:
            logger.warning(
                "weather_export_status_scope_repaired run_id=%s reason=%s kept=%d",
                row.run_id, repaired, len(scopes),
            )

    def reconcile_export_status(self, providers: set[str], *, limit: int = 1) -> int:
        """native terminal과 원자적으로 남긴 pending 부분 인덱스로 재투영한다.

        API는 한 실행까지만 복구를 시도한다. 상태 행 lock 경합은 최대 1초에서
        미루며, 아직 pending이 있으면 reader가 빈/옛 정상 응답을 내보내지 않는다.
        """
        if not self.export_status_enabled:
            return 0
        if not 1 <= limit <= 8:
            raise ValueError("상태 재투영은 한 번에 1~8개 실행까지 허용합니다.")
        with self._session_factory.begin() as session, status_transaction(session.connection()):
            rows = session.scalars(select(SyncRunRow).where(
                SyncRunRow.export_status_pending == true(), SyncRunRow.provider.in_(providers),
            ).order_by(SyncRunRow.started_at, SyncRunRow.run_id).limit(limit).with_for_update(
                skip_locked=True,
            )).all()
            for row in rows:
                if row.status != "running":
                    self._project_export_terminal(session, row)
            return len(rows)

    def start_sync_run(
        self, *, provider: str, dataset_key: str, locations_total: int = 0,
        export_status_datasets: set[str] | None = None,
        export_cohort_required: bool = False,
    ) -> SyncRun:
        if self.export_status_enabled and dataset_key == "kma_weather_bundle" and (
            export_status_datasets is None
        ):
            raise ValueError("복합 KMA 실행에는 실제 요청 데이터셋 계획이 필요합니다.")
        requested = {dataset_key} if export_status_datasets is None else export_status_datasets
        scopes = dataset_scopes(provider, requested) if (
            self.export_status_enabled
        ) else ()
        if self.export_status_enabled and export_status_datasets is not None and (
            requested != {key.dataset_key for key in scopes}
        ):
            raise ValueError("상태 계획에 지원하지 않는 데이터셋이 있습니다.")
        started_at = kst_now()
        run = SyncRun(
            run_id=f"run_{uuid.uuid4().hex}",
            provider=provider,
            dataset_key=dataset_key,
            status="running",
            started_at=started_at,
            heartbeat_at=started_at,
            locations_total=locations_total,
        )
        try:
            with self._session_factory.begin() as session:
                session.execute(text("SET LOCAL lock_timeout = '5s'"))
                session.execute(text("SET LOCAL statement_timeout = '10s'"))
                session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:run_scope))"),
                    {"run_scope": f"{provider}:{dataset_key}"},
                )
                self._reconcile_stale_sync_runs_session(session)
                active = session.execute(
                    select(
                        SyncRunRow.run_id,
                        func.coalesce(SyncRunRow.heartbeat_at, SyncRunRow.started_at),
                    )
                    .where(
                        SyncRunRow.provider == provider,
                        SyncRunRow.dataset_key == dataset_key,
                        SyncRunRow.status == "running",
                    )
                    .limit(1)
                ).first()
                if active is not None:
                    active_id, heartbeat = active
                    if heartbeat >= kst_now() - timedelta(minutes=SYNC_RUN_LEASE_MINUTES):
                        raise SyncRunAlreadyActive(
                            provider=provider,
                            dataset_key=dataset_key,
                            active_run_id=active_id,
                            heartbeat_at=heartbeat,
                        )
                    raise RuntimeError(
                        "동일 provider/dataset 실행이 이미 진행 중입니다 "
                        f"(lease 만료, 회수 대기): {active_id}"
                    )
                session.add(SyncRunRow(
                    **run.model_dump(), orchestrator_run_id=self.orchestrator_run_id,
                    export_status_scopes=[self._status_scope_dict(key) for key in scopes] or None,
                    export_cohort_required=export_cohort_required,
                ))
        except IntegrityError as exc:
            # The partial unique index on running rows: another start of the
            # same provider/dataset committed between the check and the insert,
            # so that run is as live as a run can be.
            raise SyncRunAlreadyActive(
                provider=provider, dataset_key=dataset_key, active_run_id=None, heartbeat_at=None
            ) from exc
        observe_sync_started(provider, dataset_key)
        return run

    def set_sync_run_locations_total(self, run_id: str, total: int) -> None:
        """bulk 응답 뒤에 알게 된 대상 수만 소유 native 실행에 기록한다."""
        if total < 0:
            raise ValueError("대상 수는 음수일 수 없습니다.")
        with self._session_factory.begin() as session:
            updated = session.execute(update(SyncRunRow).where(
                SyncRunRow.run_id == run_id, SyncRunRow.status == "running",
            ).values(locations_total=total))
            if updated.rowcount != 1:
                raise RuntimeError("대상 수 기록 전에 sync run 소유권을 잃었습니다.")

    def reconcile_stale_sync_runs(self, *, max_age_minutes: int = SYNC_RUN_LEASE_MINUTES) -> int:
        """orchestrator 소유권이 없는 기존 running row를 lease 기준으로 회수한다."""
        with self._session_factory.begin() as session:
            session.execute(text("SET LOCAL lock_timeout = '5s'"))
            session.execute(text("SET LOCAL statement_timeout = '10s'"))
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext('weather_sync_reconcile'))")
            )
            recovered = self._reconcile_stale_sync_runs_session(
                session, max_age_minutes=max_age_minutes
            )
        observe_stale_recovered(recovered)
        return recovered

    def reconcile_interrupted_sync_runs(
        self, is_terminal: Callable[[str], bool | None], *, limit: int = 100
    ) -> int:
        """bounded page를 keyset으로 순회하여 생존 첫 페이지 뒤의 중단 행도 회수한다."""
        if type(limit) is not int or limit <= 0:
            raise ValueError("limit은 양의 정수여야 합니다.")
        after = None
        recovered = 0
        while True:
            count, after, _stopped = self._reconcile_interrupted_sync_runs_page(
                is_terminal, limit=limit, after=after
            )
            recovered += count
            if after is None:
                return recovered

    def reconcile_interrupted_sync_runs_within(
        self,
        is_terminal: Callable[[str], bool | None],
        *,
        remaining: Callable[[], float],
        after: tuple[datetime, str] | None = None,
        limit: int = 100,
    ) -> InterruptedReconcileProgress:
        """``remaining()``초 예산 안에서만 keyset을 순회하고 멈춘 위치를 돌려준다.

        새 page는 ``RECONCILE_PAGE_RESERVE_SECONDS``가 남아 있을 때만 시작하고, 시작한 page의
        첫 행은 반드시 분류한다(진행 보장). 둘째 행부터는 ``RECONCILE_ROW_RESERVE_SECONDS``가
        남아 있을 때만 분류한다. 행 사이에서 멈추면
        이미 분류한 행까지만 CAS로 회수하고 그 행 바로 뒤를 이어 갈 위치로 돌려준다.
        끝에 닿으면 위치는 None(처음부터)이다. 회수 조건·조회 장애 처리는
        ``reconcile_interrupted_sync_runs``와 같다.
        """
        if type(limit) is not int or limit <= 0:
            raise ValueError("limit은 양의 정수여야 합니다.")
        recovered = 0
        pages_checked = 0
        while remaining() >= RECONCILE_PAGE_RESERVE_SECONDS:
            count, next_after, stopped = self._reconcile_interrupted_sync_runs_page(
                is_terminal,
                limit=limit,
                after=after,
                should_stop=lambda: remaining() < RECONCILE_ROW_RESERVE_SECONDS,
            )
            pages_checked += 1
            recovered += count
            if stopped:
                return InterruptedReconcileProgress(recovered, next_after, pages_checked)
            after = next_after
            if after is None:
                break
        return InterruptedReconcileProgress(recovered, after, pages_checked)

    def stuck_sync_runs(
        self, *, max_age_minutes: int = SYNC_RUN_LEASE_MINUTES, limit: int = 20
    ) -> list[StuckSyncRun]:
        """heartbeat가 lease보다 오래된 running 행을 오래된 순으로 최대 ``limit``건 읽는다.

        회수 sensor가 두 회수를 마친 뒤 부른다. 그때 남은 행은 대개 orchestrator가 아직
        끝나지 않았다고 답하는 실행, 즉 프로세스는 살아 있는데 socket read 등에서 멈춘
        worker다. run_monitoring은 프로세스가 사라진 run만 실패시키므로 이 상태를 보지
        못하고, 쌓이면 ``max_concurrent_runs``를 채워 모든 schedule을 멈춘다.
        """
        cutoff = kst_now() - timedelta(minutes=max_age_minutes)
        heartbeat = func.coalesce(SyncRunRow.heartbeat_at, SyncRunRow.started_at)
        with self._session_factory.begin() as session:
            session.execute(text("SET LOCAL statement_timeout = '10s'"))
            rows = session.execute(
                select(
                    SyncRunRow.run_id,
                    SyncRunRow.provider,
                    SyncRunRow.dataset_key,
                    SyncRunRow.orchestrator_run_id,
                    heartbeat,
                )
                .where(SyncRunRow.status == "running", heartbeat < cutoff)
                .order_by(heartbeat, SyncRunRow.run_id)
                .limit(limit)
            ).all()
        return [StuckSyncRun(*row) for row in rows]

    def _reconcile_interrupted_sync_runs_page(
        self, is_terminal: Callable[[str], bool | None], *, limit: int,
        after: tuple[datetime, str] | None,
        should_stop: Callable[[], bool] | None = None,
    ) -> tuple[int, tuple[datetime, str] | None, bool]:
        """terminal worker 또는 metadata 유실 뒤 lease가 만료된 행을 CAS로 회수한다.

        orchestrator 조회는 DB 트랜잭션 밖에서 한다. 조회 장애는 호출자에게 전달하며
        살아 있는 실행은 회수하지 않는다. 없는 ID는 lease까지 만료되어야 회수한다.
        무소유 기존 행은 lease
        reconciler가 처리한다. 늦게 돌아온 worker는 기존 heartbeat/publish CAS에 막힌다.

        ``should_stop``이 둘째 행부터 분류 전에 참이 되면 분류한 행까지만 회수하고, 마지막으로
        분류한 행을 위치로 하여 세 번째 값 True로 돌려준다.
        """
        with self._session_factory.begin() as session:
            session.execute(text("SET LOCAL statement_timeout = '10s'"))
            query = (
                select(
                    SyncRunRow.run_id,
                    SyncRunRow.orchestrator_run_id,
                    func.coalesce(SyncRunRow.heartbeat_at, SyncRunRow.started_at),
                    SyncRunRow.started_at,
                )
                .where(
                    SyncRunRow.status == "running",
                    SyncRunRow.orchestrator_run_id.is_not(None),
                )
                .order_by(SyncRunRow.started_at, SyncRunRow.run_id)
                .limit(limit)
            )
            if after is not None:
                query = query.where(or_(
                    SyncRunRow.started_at > after[0],
                    (SyncRunRow.started_at == after[0]) & (SyncRunRow.run_id > after[1]),
                ))
            candidates = session.execute(query).all()
        next_cursor = (candidates[-1][3], candidates[-1][0]) if len(candidates) == limit else None
        stopped = False
        cutoff = kst_now() - timedelta(minutes=SYNC_RUN_LEASE_MINUTES)
        terminal_ids = []
        missing_ids = []
        for index, (run_id, owner, heartbeat, _started_at) in enumerate(candidates):
            # 시작한 page는 첫 행을 반드시 분류한다. 그래야 예산이 빠듯한 tick이 이어져도
            # 위치가 앞으로 간다.
            if index and should_stop is not None and should_stop():
                stopped = True
                next_cursor = (candidates[index - 1][3], candidates[index - 1][0])
                break
            state = is_terminal(owner)
            # 누락된 metadata만으로 회수하지 않는다. heartbeat lease도 만료된 경우
            # CAS로 소유권을 끊어, 기록 유실 뒤 영구 running이 되는 것을 막는다.
            if state is True:
                terminal_ids.append(run_id)
            elif state is None and heartbeat < cutoff:
                missing_ids.append(run_id)
        if not terminal_ids and not missing_ids:
            return 0, next_cursor, stopped
        with self._session_factory.begin() as session:
            session.execute(text("SET LOCAL lock_timeout = '5s'"))
            session.execute(text("SET LOCAL statement_timeout = '10s'"))
            rows = session.execute(
                update(SyncRunRow)
                .where(
                    SyncRunRow.status == "running",
                    or_(
                        SyncRunRow.run_id.in_(terminal_ids),
                        (
                            SyncRunRow.run_id.in_(missing_ids)
                            & (
                                func.coalesce(SyncRunRow.heartbeat_at, SyncRunRow.started_at)
                                < cutoff
                            )
                        ),
                    ),
                )
                .values(
                    status="failed",
                    export_status_pending=SyncRunRow.export_status_scopes.is_not(None),
                    finished_at=kst_now(),
                    error="worker 종료 또는 metadata 유실·lease 만료로 중단된 실행 회수",
                )
                .returning(SyncRunRow)
            ).scalars().all()
            for row in rows:
                self._project_export_terminal(session, row)
        for row in rows:
            observe_sync_finished(row.provider, row.dataset_key, status="failed")
        observe_stale_recovered(len(rows))
        return len(rows), next_cursor, stopped

    def _reconcile_stale_sync_runs_session(
        self, session: Session, *, max_age_minutes: int = SYNC_RUN_LEASE_MINUTES
    ) -> int:
        cutoff = kst_now() - timedelta(minutes=max_age_minutes)
        result = session.execute(
            update(SyncRunRow)
            .where(
                SyncRunRow.status == "running",
                SyncRunRow.orchestrator_run_id.is_(None),
                func.coalesce(SyncRunRow.heartbeat_at, SyncRunRow.started_at) < cutoff,
            )
            .values(
                status="failed",
                export_status_pending=SyncRunRow.export_status_scopes.is_not(None),
                finished_at=kst_now(),
                error="stale sync run recovered after worker interruption",
            )
            .returning(SyncRunRow)
        )
        rows = result.scalars().all()
        recovered = len(rows)
        for row in rows:
            self._project_export_terminal(session, row)
            observe_sync_finished(row.provider, row.dataset_key, status="failed")
        return recovered

    def purge_expired_history(
        self,
        *,
        retention_days: int,
        ahead_days: int = 7,
        prior_unmarked: Sequence[str] = (),
        sources_after: str | None = None,
        sources_budget_seconds: float | None = None,
        purge_sources: bool = True,
    ) -> PurgeReport:
        """Drop the days that have fallen out of the window, and make new ones.

        The fact table is partitioned by ``known_at``, so removing a day is a
        catalog change: no scan, no WAL for the rows, no vacuum, and the space
        comes back at once.  The batched ``DELETE`` this replaces wrote a
        tombstone and a WAL record per row and then needed a vacuum -- hours
        every night on this disk to remove data nobody wanted.

        Ingestion never pauses, so every step that needs the fact table
        exclusively is one short transaction for one day, takes its locks up
        front in the ingest's order, waits for a quiet moment before each of a
        few attempts and gives up a lock wait after ``BRIEF_DDL_LOCK_TIMEOUT_MS``
        unless only autovacuum is in the way (``_try_partition_ddl``,
        ``lock_table``) -- and when it still loses, is
        *deferred*: named in the report and retried by the next run, while the
        rest of this run carries on.  Until 2026-10-05 one lost race failed the
        whole run, night after night, and retention stopped without anybody
        seeing it; the report's ``partitions_overdue`` and the
        ``ktw_oldest_partition_age_days`` gauge are what make that visible now.

        1. Create the forward partitions, one day per transaction -- tomorrow's
           before yesterday's go, because a missing partition is an insert that
           fails.  Only days at or after DEFAULT's floor are created, so DEFAULT
           is never scanned.  The window is ``ahead_days`` long, so a night
           that creates nothing still leaves days of slack.
        2. Delete the projection's pointers into the expiring days.  Its
           foreign key is ``ON DELETE RESTRICT``, so a pointer left behind makes
           step 3 refuse -- a fact must never vanish from under one.  A location
           that stopped reporting therefore loses its current value once its
           last reading ages out, which is what "we keep N days" means.
           keyset batch(``HISTORY_PURGE_BATCH_ROWS``)마다 commit한다(2026-11-24 L4,
           ``_run_history_purge_batches``). batch가 끝내 lock/문장 상한에 지면
           (``pointers_deferred``) 이번 실행은 만료 일자를 떼지 않고 연기한다.
        3. Detach the expired dated partitions, oldest first, one per
           transaction, and drop each in a transaction of its own (the drop
           locks the source-record and location tables exclusively; see
           ``lock_for_detached_drop``).  The projection's foreign key is
           dropped and re-added ``NOT VALID`` around each detach -- otherwise
           the detach checks every projection row while holding the whole
           tree -- and validated once afterwards under SHARE UPDATE EXCLUSIVE,
           while writers carry on.  A detached table whose drop was deferred
           is found again by name (``detached_leftovers``).
        4. Delete the source records nothing cites any more.  They are not
           partitioned -- they are small -- so they are still deleted, in the
           same keyset batches as step 2; a batch that keeps losing leaves the
           rest to the next run (``sources_deferred``).
           run에 연결된 원천은 지우지 않으므로 후보는 오래된 원천 이력 거의 전부다. 한 실행은
           ``sources_after`` 뒤부터 ``sources_budget_seconds``(기본
           ``HISTORY_SOURCE_PURGE_BUDGET_SECONDS``)만큼 읽고, 다음 실행이 이어 읽을 위치를
           ``sources_resume_after``로 돌려준다(끝까지 읽었으면 None).
           ``purge_sources=False``면 이 단계를 읽지 않고 건너뛴다(지운·읽은 수 0, 위치는
           ``sources_after`` 그대로).

        ``prior_unmarked`` is the previous run's ``partitions_unmarked``: days
        it missed but could not mark.  They count as marked, so a second miss
        is still overdue (the Dagster asset reads them back from that run's
        record).  ``sources_after``도 같은 기록에서 앞 실행의
        ``sources_resume_after``를 읽어 넘긴다.
        """
        if retention_days <= 0:
            raise ValueError("retention_days는 1 이상이어야 합니다.")
        if sources_after is not None and (not isinstance(sources_after, str) or not sources_after):
            raise ValueError("sources_after는 비어 있지 않은 원천 키여야 합니다.")
        if sources_budget_seconds is None:
            sources_budget_seconds = HISTORY_SOURCE_PURGE_BUDGET_SECONDS
        cutoff = kst_now() - timedelta(days=retention_days)
        today = kst_now().date()
        self._deferrals_in_a_row = dict.fromkeys(PARTITION_DDL_BREAKERS, 0)
        self._ddl_losses: list[str] = []
        created, not_created, floor = self._extend_forward_window(
            start=today, end=today + timedelta(days=ahead_days)
        )
        with self.engine.connect() as connection:
            forward_days = forward_partition_days(connection, today=today)
        pointers, pointers_complete = self._purge_expired_pointers(cutoff)
        # 남은 포인터가 가리키는 fact를 떼어 내면 그 포인터가 fact 없이 남는다(FK가 없다, ADR-109).
        # 포인터 정리를 끝내지 못한 밤에는 만료 일자를 떼지 않고 다음 실행에 맡긴다(이미 떼어 둔
        # 표의 DROP은 계속한다). 정리와 detach 사이에 그 일자로 쓰인 포인터는 다음 밤 정리가 지운다.
        dropped, deferred, overdue, unmarked, retained = self._drop_expired_partitions(
            cutoff.date(), prior_unmarked=frozenset(prior_unmarked), detach=pointers_complete
        )
        validation_deferred = not self._validate_fact_foreign_keys()
        with self._session_factory.begin() as session:
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext('weather_history_purge'))")
            )
            # Only for this transaction, and only DELETE: see PURGE_GUC.
            session.execute(text(f"SET LOCAL {PURGE_GUC} = 'on'"))
            from .alert_event_store import purge_alert_events

            alert_events_deleted = purge_alert_events(session, cutoff=cutoff)
            # 공용 purge_public_api_key_usage의 동기식 등가 조건. 날씨 이력 기간과 독립이다.
            usage = PUBLIC_API_KEY_TABLES.usage
            session.execute(delete(usage).where(usage.c.day < today - timedelta(days=90)))
        sources = (
            self._purge_unreferenced_sources(
                cutoff, after=sources_after, budget_seconds=sources_budget_seconds
            )
            if purge_sources
            else _HistoryPurgeProgress(
                deleted=0, scanned=0, complete=False, deferred=False, resume_after=sources_after,
            )
        )
        with self.engine.connect() as connection:
            stranded = default_partition_rows(connection)
        report = PurgeReport(
            cutoff=cutoff,
            partitions_created=tuple(created),
            partitions_not_created=tuple(not_created),
            partitions_dropped=tuple(dropped),
            partitions_retained_short_forecast=tuple(retained),
            partitions_deferred=tuple(deferred),
            partitions_overdue=tuple(overdue),
            partitions_unmarked=tuple(unmarked),
            foreign_key_validation_deferred=validation_deferred,
            partition_ddl_stopped=self._ddl_stopped(),
            partition_ddl_losses=tuple(self._ddl_losses),
            pointers_deleted=pointers,
            pointers_deferred=not pointers_complete,
            sources_deleted=sources.deleted,
            sources_deferred=sources.deferred,
            sources_scanned=sources.scanned,
            sources_resume_after=sources.resume_after,
            alert_events_deleted=alert_events_deleted,
            rows_outside_any_partition=stranded,
            default_floor=floor,
            forward_partition_days=forward_days,
        )
        observe_history_purged(len(dropped), report.sources_deleted)
        return report

    def _purge_expired_pointers(self, cutoff: datetime) -> tuple[int, bool]:
        """만료 일자를 가리키는 현재값 포인터를 heap page 범위 batch로 지운다.

        한 batch는 ``pointer_purge_sql``이다.

        ``(지운 수, 끝까지 했는지)``를 돌려준다. 보존 기준 시각(최근 6시간)은 실행 동안 고정한다.
        위치는 다음 batch의 첫 page다. 표 끝(batch마다 다시 읽는 page 수)에 닿으면 끝이다. 정리
        중에 새로 붙은 page는 새 포인터라 만료 대상이 아니다.
        """
        short_cutoff = short_forecast_cutoff(kst_now())
        step = POINTER_PURGE_BATCH_BLOCKS

        def batch(session: Session, after: int | None) -> tuple[int, int | None, int]:
            low = after or 0
            removed, pages = session.execute(
                text(pointer_purge_sql()),
                {
                    "cutoff": cutoff, "short_cutoff": short_cutoff,
                    "low_tid": f"({low},0)", "high_tid": f"({low + step},0)",
                },
            ).one()
            more = low + step < int(pages)
            # ``_run_history_purge_batches``는 "후보 수 < batch"를 끝으로 본다. 남은 page가 있으면
            # 가득 찬 batch로, 없으면 빈 batch로 알린다.
            return (HISTORY_PURGE_BATCH_ROWS if more else 0), low + step, int(removed)

        progress = self._run_history_purge_batches("pointers", batch)
        return progress.deleted, progress.complete

    def _purge_unreferenced_sources(
        self, cutoff: datetime, *, after: str | None = None, budget_seconds: float | None = None
    ) -> _HistoryPurgeProgress:
        """아무것도 인용하지 않는 만료 원천 기록을 keyset batch로 지운다(``source_purge_sql``).

        ``after`` 뒤부터 읽고, ``budget_seconds``가 지나면 batch 경계에서 멈춰 다음 실행이 이어
        읽을 위치를 돌려준다(``HISTORY_SOURCE_PURGE_BUDGET_SECONDS``의 이유). 못 지운 나머지는
        다음 실행이 지운다.
        """

        def batch(session: Session, after: str | None) -> tuple[int, str | None, int]:
            connection = session.connection()
            # A detached table whose drop was deferred still holds facts that
            # cite source records (ON DELETE RESTRICT), and the purge looks
            # only at weather_values: those sources wait for the run that
            # drops the table; every other expired source goes now.  The names
            # come from the catalog and match weather_values_[0-9]{8}.  The
            # operator swap's old DEFAULT, left detached when its drop did not
            # commit, holds its sources the same way until the script is re-run.
            # batch마다 advisory lock 아래에서 다시 읽는다. batch 사이에 운영자 교체가
            # 끼어들 수 있다.
            holding = [name for name, _ in detached_leftovers(connection)]
            if detached_default_present(connection):
                holding.append(DETACHED_DEFAULT)
            held = "".join(
                f' AND NOT EXISTS (SELECT 1 FROM "{name}" lv '
                "WHERE lv.source_record_key = sr.source_record_key)"
                for name in holding
            )
            # Only for this transaction, and only DELETE: see PURGE_GUC.
            session.execute(text(f"SET LOCAL {PURGE_GUC} = 'on'"))
            params: dict[str, Any] = {"cutoff": cutoff}
            if after is not None:
                params["after"] = after
            matched, last, removed = session.execute(
                text(source_purge_sql(resume=after is not None, held=held)), params
            ).one()
            return int(matched), last, int(removed)

        deadline = None if budget_seconds is None else time.monotonic() + budget_seconds
        return self._run_history_purge_batches("sources", batch, after=after, deadline=deadline)

    def _run_history_purge_batches(
        self,
        step: str,
        batch: Callable[[Session, Any], tuple[int, Any, int]],
        *,
        after: Any = None,
        deadline: float | None = None,
    ) -> _HistoryPurgeProgress:
        """``batch``를 keyset 위치를 넘기며 batch마다 짧은 transaction으로 돌린다(L4).

        각 transaction은 예전처럼 ``weather_history_purge`` advisory lock을 먼저 기다려
        잡고(운영자 DEFAULT 교체와 겹치지 않게), 그 뒤에만 문장 10초·lock 1초
        상한을 건다. lock 대기에 상한을 먼저 걸면 advisory lock 대기까지 1초에 끊긴다. batch는
        ``(후보 수, 마지막 후보 키, 지운 수)``를 돌려준다. lock/statement timeout·deadlock
        (``_PURGE_DEFERRABLE``)에 진 batch는 rollback되고 같은 위치에서
        ``HISTORY_PURGE_BATCH_ATTEMPTS``번까지 다시 한다. 그래도 지면 앞 batch의 commit은 그대로
        두고 ``deferred``로 멈춘다. 다른 오류는 전파한다.

        ``after``에서 읽기 시작한다. ``deadline``(``time.monotonic()`` 기준)이 지나면 batch
        하나를 commit한 경계에서 멈춘다(한 실행에 batch 하나는 늘 한다). 멈춘 경우
        ``resume_after``가 다음 실행이 이어 읽을 위치다. 연기면 진 batch의 시작 위치라 다음
        실행이 그 batch부터 다시 한다.
        """
        deleted = 0
        scanned = 0
        batches = 0
        while True:
            outcome: tuple[int, Any, int] | None = None
            statement_limit = f"{int(HISTORY_PURGE_STATEMENT_TIMEOUT_MS)}ms"
            lock_limit = f"{int(HISTORY_PURGE_LOCK_TIMEOUT_MS)}ms"
            for attempt in range(1, HISTORY_PURGE_BATCH_ATTEMPTS + 1):
                try:
                    with self._session_factory.begin() as session:
                        session.execute(text(
                            "SELECT pg_advisory_xact_lock(hashtext('weather_history_purge'))"
                        ))
                        session.execute(text(f"SET LOCAL statement_timeout = '{statement_limit}'"))
                        session.execute(text(f"SET LOCAL lock_timeout = '{lock_limit}'"))
                        outcome = batch(session, after)
                    break
                except OperationalError as exc:
                    sqlstate = original_sqlstate(exc)
                    if sqlstate not in _PURGE_DEFERRABLE:
                        raise
                    if attempt == HISTORY_PURGE_BATCH_ATTEMPTS:
                        logger.warning(
                            "weather_history_purge_deferred step=%s batches=%s deleted=%s "
                            "sqlstate=%s",
                            step, batches, deleted, sqlstate,
                        )
                        return _HistoryPurgeProgress(
                            deleted=deleted, scanned=scanned, complete=False, deferred=True,
                            resume_after=after,
                        )
                    time.sleep(exponential_delay(HISTORY_PURGE_RETRY_SECONDS, attempt - 1))
            assert outcome is not None
            matched, last, removed = outcome
            batches += 1
            deleted += removed
            scanned += matched
            if matched < HISTORY_PURGE_BATCH_ROWS or last is None:
                return _HistoryPurgeProgress(
                    deleted=deleted, scanned=scanned, complete=True, deferred=False,
                    resume_after=None,
                )
            after = last
            if deadline is not None and time.monotonic() >= deadline:
                logger.info(
                    "weather_history_purge_budget_reached step=%s batches=%s deleted=%s",
                    step, batches, deleted,
                )
                return _HistoryPurgeProgress(
                    deleted=deleted, scanned=scanned, complete=False, deferred=False,
                    resume_after=after,
                )

    def _partition_ddl(self, step: Callable[[Connection], _T]) -> _T:
        """Run one partition-DDL transaction, retrying a lost lock race.

        ``step`` takes its locks through ``lock_for_partition_ddl``, which gives
        up after ``ddl_lock_timeout_ms``.  Losing that race is normal on a busy
        table -- an ingest holding the fact table for a few seconds -- so it is
        retried, with the transaction rolled back in between so nothing is
        held while waiting.  The last loss is raised; ``_try_partition_ddl`` is
        the variant that defers instead.
        """
        done, result, error = self._attempt_partition_ddl(step)
        if not done:
            assert error is not None
            raise error
        return result  # type: ignore[return-value]

    def _try_partition_ddl(
        self,
        step: Callable[[Connection], _T],
        *,
        breaker: str,
        quiet_on: tuple[str, ...] = _PARTITION_DDL_HOT_TABLES,
        quiet_first: bool = True,
    ) -> tuple[bool, _T | None]:
        """``_partition_ddl`` that returns ``(False, None)`` instead of raising
        when every attempt lost its lock race: the step is deferred.

        After ``PARTITION_DDL_DEFERRAL_LIMIT`` deferrals in a row on one
        ``breaker`` (``PARTITION_DDL_BREAKERS``) the run stops trying that
        kind of step: every later one is deferred without an attempt.  The
        other breaker's steps carry on.

        ``quiet_first=False``는 수집·reader와 충돌하는 lock을 보통 잡지 않는 단계(이미 floor가
        있는 DEFAULT 확인, SHARE UPDATE EXCLUSIVE의 VALIDATE)에서 첫 시도 앞의 대기를 건너뛴다.
        """
        if self._ddl_stopped(breaker):
            return False, None
        done, result, _ = self._attempt_partition_ddl(
            step, quiet_on=quiet_on, quiet_first=quiet_first
        )
        counts: dict[str, int] = self.__dict__.setdefault("_deferrals_in_a_row", {})
        counts[breaker] = 0 if done else counts.get(breaker, 0) + 1
        return done, result

    def _escalated_partition_ddl(
        self,
        step: Callable[[Connection], _T],
        *,
        quiet_on: tuple[str, ...] = _PARTITION_DDL_HOT_TABLES,
    ) -> tuple[bool, _T | None]:
        """이미 앞 실행이 놓친 만료 일자에 한 번 더: lock마다 ``ddl_lock_timeout_ms``까지 기다린다.

        짧은 상한(``BRIEF_DDL_LOCK_TIMEOUT_MS``)은 지도 reader를 지키려는 것이지만, 그 상한에 매일
        지면 디스크가 하루 한 partition(운영 약 5 GB)씩 찬다(2026-12-03·04 odroid). 두 번째 밤에는
        lock마다 deadlock_timeout의 세 배(기본 3초)까지 기다리는 시도 하나를 더 한다. 그 사이
        reader는 그만큼 줄을 서지만, 하루 한 번·놓친 날에만이다. 차단기가 이미 끊겼으면 하지 않는다.
        """
        if self._ddl_stopped("retention"):
            return False, None
        done, result, _ = self._attempt_partition_ddl(step, quiet_on=quiet_on, attempts=1)
        if done:
            counts: dict[str, int] = self.__dict__.setdefault("_deferrals_in_a_row", {})
            counts["retention"] = 0
        logger.warning(
            "partition_ddl_escalated outcome=%s reason=%s",
            "done" if done else "lost",
            "-" if done else getattr(self, "_last_ddl_loss", "unknown"),
        )
        return done, result

    def _ddl_stopped(self, breaker: str | None = None) -> bool:
        """Whether ``breaker`` tripped this run (``None``: either one)."""
        counts: dict[str, int] = self.__dict__.get("_deferrals_in_a_row", {})
        names = PARTITION_DDL_BREAKERS if breaker is None else (breaker,)
        return any(counts.get(name, 0) >= PARTITION_DDL_DEFERRAL_LIMIT for name in names)

    def _attempt_partition_ddl(
        self,
        step: Callable[[Connection], _T],
        *,
        quiet_on: tuple[str, ...] = _PARTITION_DDL_HOT_TABLES,
        quiet_first: bool = True,
        attempts: int | None = None,
    ) -> tuple[bool, _T | None, OperationalError | None]:
        last: OperationalError | None = None
        # 기본값을 정의 시점에 묶지 않는다(시험이 모듈 상수를 바꾼다).
        for attempt in range(1, (PARTITION_DDL_ATTEMPTS if attempts is None else attempts) + 1):
            # 첫 시도 앞에서도 조용한 순간을 기다린다(L3): 눈먼 첫 시도는 열린 수집 뒤에
            # 줄을 서고, 그동안 뒤에 온 지도 reader를 자기 뒤에 세운다.
            if attempt > 1 or quiet_first:
                self._await_quiet_tables(PARTITION_DDL_RETRY_SECONDS, quiet_on)
            try:
                with self.engine.begin() as connection:
                    connection.execute(
                        text("SELECT pg_advisory_xact_lock(hashtext('weather_history_purge'))")
                    )
                    return True, step(connection), None
            except PartitionRecheckTimedOut as exc:
                last = exc.error
            except OperationalError as exc:
                if not is_lock_conflict(exc):
                    raise
                last = exc
        self._last_ddl_loss = _ddl_loss_reason(last)
        return False, None, last

    def _await_quiet_tables(
        self, max_seconds: float, tables: tuple[str, ...] = _PARTITION_DDL_HOT_TABLES
    ) -> None:
        """Wait, up to ``max_seconds``, for no other session to lock the hot tables.

        Polls ``pg_locks`` on its own connection, holding no table lock, so the
        wait itself blocks no writer.
        """
        deadline = time.monotonic() + max_seconds
        with self.engine.connect() as connection:
            while True:
                busy = other_sessions_locking(connection, tables)
                connection.rollback()
                if not busy or time.monotonic() >= deadline:
                    return
                time.sleep(PARTITION_DDL_QUIET_POLL_SECONDS)

    def _extend_forward_window(
        self, *, start: date, end: date
    ) -> tuple[list[str], list[str], datetime | None]:
        """Create ``[start, end]``'s missing partitions, one day per transaction.

        Returns ``(created, not_created, floor)``.  A day that loses its lock
        race is ``not_created`` and left to the next run; the window is days
        long, so that costs slack, not facts.
        """
        done, floor = self._try_partition_ddl(
            lambda connection: self._forward_floor(connection, start=start),
            breaker="forward",
            # floor가 있으면 표 lock 없는 catalog 읽기다(없는 새 DB에서만 lock을 잡는다).
            quiet_first=False,
        )
        if not done:
            # Only reachable while DEFAULT has no floor yet (a fresh database):
            # once it has one, reading it takes no table lock at all.
            days: list[str] = []
            day = start
            while day <= end:
                days.append(partition_name(day))
                day += timedelta(days=1)
            return [], days, None
        if floor is None:
            return [], [], None
        with self.engine.connect() as connection:
            missing = missing_forward_days(connection, floor=floor, start=start, end=end)
        created: list[str] = []
        not_created: list[str] = []
        for day in missing:
            done, _ = self._try_partition_ddl(
                lambda connection, day=day: self._create_forward_day(connection, day),
                breaker="forward",
            )
            (created if done else not_created).append(partition_name(day))
        return created, not_created, floor

    @staticmethod
    def _forward_floor(connection: Connection, *, start: date) -> datetime | None:
        """DEFAULT's validated floor, establishing it on an empty DEFAULT.

        A DEFAULT with no floor gets one only while it is empty, where
        validating it reads nothing.  A non-empty DEFAULT without a floor is
        left alone and reported (``None``): validating it is a full scan,
        which is an operator's call, not a nightly job's --
        ``scripts/weather_values_forward_partitions.py`` does it.
        """
        ensure_default_partition(connection)
        floor = default_partition_floor(connection)
        if floor is not None:
            return floor
        # An unvalidated floor here is a leftover: the operator script that
        # adds one holds this job's advisory lock for as long as it runs, so
        # while this transaction holds it no script is mid-way.  Left in place
        # it would refuse every fact from its date on.
        if floor_constraint_present(connection):
            lock_for_partition_ddl(connection)
            drop_unvalidated_floor(connection)
        if not default_partition_is_empty(connection):
            return None
        lock_for_partition_ddl(connection)
        add_default_floor(connection, kst_midnight(start))
        validate_default_floor(connection)
        floor = default_partition_floor(connection)
        assert floor is not None
        return floor

    @staticmethod
    def _create_forward_day(connection: Connection, day: date) -> list[str]:
        lock_for_partition_ddl(connection, brief=True)
        return ensure_partitions(connection, start=day, end=day)

    @staticmethod
    def _ensure_forward_window(
        connection: Connection, *, start: date, end: date
    ) -> tuple[list[str], datetime | None]:
        """Create ``[start, end]``'s missing partitions in one transaction.

        The nightly job uses ``_extend_forward_window`` (a transaction per
        day); this is the same work for a caller that already holds one.
        """
        floor = WeatherRepository._forward_floor(connection, start=start)
        if floor is None:
            return [], None
        missing = missing_forward_days(connection, floor=floor, start=start, end=end)
        if not missing:
            return [], floor
        lock_for_partition_ddl(connection)
        created: list[str] = []
        for day in missing:
            created.extend(ensure_partitions(connection, start=day, end=day))
        return created, floor

    def _drop_expired_partitions(
        self, cutoff: date, *, prior_unmarked: frozenset[str] = frozenset(), detach: bool = True
    ) -> tuple[list[str], list[str], list[str], list[str], list[str]]:
        """Detach and drop each expired day.

        Returns ``(dropped, deferred, overdue, unmarked, retained)``.  Oldest first.  A
        detached table whose drop was deferred (this run or an earlier one)
        is retried first, and while one is left no further day is detached:
        at most one detached table ever waits, and the rest stay attached
        where the staleness gauge and the queries see them.  Days held back
        that way are deferred without a mark -- the waiting drop in front of
        them is the miss.  Every other deferred day was due: tried and lost,
        or skipped by the circuit breaker.  It is marked (``_mark_deferred``)
        and is *overdue* when an earlier run had marked it or listed it in
        ``prior_unmarked``; a mark that could not be written is returned in
        ``unmarked`` for the next run.

        ``detach=False``(포인터 정리를 끝내지 못한 실행)이면 이미 떼어 둔 표의 DROP만 하고 만료
        일자는 떼지 않는다. 그 날들은 할 일이었으므로 표시되고 다음 실행도 놓치면 overdue다.
        """
        with self.engine.connect() as connection:
            leftovers = [
                name
                for name, day in detached_leftovers(connection)
                if day + timedelta(days=1) <= cutoff
            ]
            expired = [name for name, _ in expired_partitions(connection, cutoff)]
        dropped: list[str] = []
        deferred: list[str] = []
        overdue: list[str] = []
        unmarked: list[str] = []
        retained: list[str] = []
        held = False

        def missed(name: str, *, due: bool = True) -> None:
            deferred.append(name)
            if not due:
                return
            marked_before, written = self._mark_deferred(name)
            if marked_before or name in prior_unmarked:
                overdue.append(name)
            if not written:
                unmarked.append(name)

        def overdue_if_missed(name: str) -> bool:
            """오늘 또 놓치면 overdue인 날: 앞 실행이 표시했거나 표시를 넘겼다."""
            if name in prior_unmarked:
                return True
            with self.engine.connect() as connection:
                return bool(deferral_marked(connection, name))

        def lost(name: str) -> None:
            losses: list[str] = self.__dict__.setdefault("_ddl_losses", [])
            losses.append(f"{name}: {getattr(self, '_last_ddl_loss', 'unknown')}")

        def drop(name: str) -> bool:
            done, _ = self._try_partition_ddl(
                lambda connection: self._drop_detached(connection, name),
                breaker="retention",
                quiet_on=_DETACHED_DROP_HOT_TABLES,
            )
            if not done and overdue_if_missed(name):
                done, _ = self._escalated_partition_ddl(
                    lambda connection: self._drop_detached(connection, name, brief=False),
                    quiet_on=_DETACHED_DROP_HOT_TABLES,
                )
            if not done:
                lost(name)
            return done

        for name in leftovers:
            try:
                if drop(name):
                    dropped.append(name)
                else:
                    missed(name)
                    held = True
            except ShortForecastPartitionRetained:
                retained.append(name)
                held = True
        for name in expired:
            if held:
                missed(name, due=False)
                continue
            if not detach:
                # 포인터 정리를 끝내지 못했다(``pointers_deferred``). 그 날은 할 일이었고 못 했다.
                missed(name)
                continue
            try:
                done, detached = self._try_partition_ddl(
                    lambda connection, name=name: self._detach_expired(connection, name),
                    breaker="retention",
                )
                if not done and overdue_if_missed(name):
                    done, detached = self._escalated_partition_ddl(
                        lambda connection, name=name: self._detach_expired(
                            connection, name, brief=False
                        ),
                    )
            except ShortForecastPartitionRetained:
                retained.append(name)
                continue
            if done and not detached:
                continue  # gone already: not this run's to report
            if not done:
                lost(name)
                missed(name)
                continue
            if drop(name):
                dropped.append(name)
            else:
                missed(name)
                held = True
        return dropped, deferred, overdue, unmarked, retained

    def _mark_deferred(self, name: str) -> tuple[bool, bool]:
        """Mark ``name`` deferred; return ``(marked before, written)``.

        The earlier mark is read without a table lock.  The write gets a few
        short tries (``DEFERRAL_MARK_*``), each its own transaction; when all
        lose, ``written`` is ``False`` and the caller reports the day so the
        next run is handed it.  A day another run dropped meanwhile is
        ``(False, True)``: nothing left to mark, and no reason to fail.
        """
        with self.engine.connect() as connection:
            marked_before = deferral_marked(connection, name)
            connection.rollback()
        if marked_before is None:
            return False, True
        for attempt in range(DEFERRAL_MARK_ATTEMPTS):
            if attempt:
                time.sleep(DEFERRAL_MARK_RETRY_SECONDS)
            try:
                with self.engine.begin() as connection:
                    write_deferral_mark(
                        connection, name, lock_timeout_ms=DEFERRAL_MARK_LOCK_TIMEOUT_MS
                    )
                return marked_before, True
            except OperationalError as exc:
                if not is_lock_conflict(exc):
                    raise
            except ProgrammingError as exc:
                # UndefinedTable: another run dropped the day meanwhile.
                if original_sqlstate(exc) != "42P01":
                    raise
                return marked_before, True
        return marked_before, False

    @staticmethod
    def _preserve_short_forecast_partition(
        connection: Connection,
        name: str,
        *,
        cap_ms: int = PARTITION_GUARD_STATEMENT_TIMEOUT_MS,
    ) -> None:
        """보존할 valid_at이 있거나 조회가 실패하면 partition을 삭제하지 않는다.

        문장 상한은 기존 ``statement_timeout``과 ``cap_ms`` 중 작은 쪽이다.
        """
        # catalog 날짜 이름과 정본 DEFAULT 이름 이외의 식별자는 허용하지 않는다.
        dated = (
            name.startswith("weather_values_")
            and name.removeprefix("weather_values_").isdigit()
            and len(name) == len("weather_values_") + 8
        )
        if not dated and name not in {DEFAULT_PARTITION, DETACHED_DEFAULT}:
            raise ValueError("정본 weather partition 이름이 아닙니다.")
        previous = connection.scalar(text("SHOW statement_timeout"))
        # ``pg_settings``는 GUC 전체를 펼친다(``guc`` 모듈 문서). 이름 하나만 읽는다.
        milliseconds = guc.settings_ms(connection, "statement_timeout").get("statement_timeout")
        if (
            not isinstance(previous, str) or type(milliseconds) is not int or milliseconds < 0
        ):
            raise RuntimeError("기존 statement_timeout을 확인할 수 없습니다.")
        # 0은 무제한이다. 이미 cap_ms보다 작은 예산이면 그 예산도 늘리지 않는다.
        cap = min(milliseconds, int(cap_ms)) if milliseconds else int(cap_ms)
        connection.execute(text(f"SET LOCAL statement_timeout = '{cap}ms'"))
        retained = connection.scalar(
            text(
                f'SELECT EXISTS (SELECT 1 FROM "{name}" WHERE '
                + SHORT_FORECAST_PREDICATE + " AND valid_at >= :short_cutoff)"
            ),
            {"short_cutoff": short_forecast_cutoff(kst_now())},
        )
        if retained is not False:
            # unknown/NULL·오류는 호출자의 transaction rollback으로 전파한다.
            raise ShortForecastPartitionRetained(name)
        # 성공 조회 뒤에는 후속 DDL의 원래 세션별 예산을 원문 그대로 복원한다.
        connection.execute(
            text("SELECT set_config('statement_timeout', :previous, true)"),
            {"previous": previous},
        )

    @staticmethod
    def _detach_expired(connection: Connection, name: str, *, brief: bool = True) -> bool:
        """Detach one expired day; ``False`` if another run already did.

        단기예보 보존 검사는 ACCESS EXCLUSIVE 전에 한다(2026-11-24 L1). 그 전에는 부모·
        projection을 잡은 채 상한 5초의 EXISTS를 돌려 지도 읽기를 그만큼 세웠다. 이 검사는
        그 날 파티션의 ACCESS SHARE만 잡으므로 수집·reader 누구도 막지 않고, 보존 대상이면
        표 lock 없이 끝난다(``ShortForecastPartitionRetained``).

        검사와 lock 사이에 그 날짜로 새 단기예보가 들어올 수 있으므로(늦은 재수집) lock 뒤에
        같은 검사를 짧은 상한으로 한 번 더 한다. lock을 쥔 뒤에는 새 행이 들어올 수 없어 이
        재확인 결과가 DETACH까지 유지된다.
        """
        if name not in {partition for partition, _ in existing_partitions(connection)}:
            return False  # another run got there first
        WeatherRepository._preserve_short_forecast_partition(connection, name)
        lock_for_partition_ddl(connection, drop_foreign_keys=True, brief=brief)
        WeatherRepository._recheck_short_forecast_partition(connection, name)
        keys = drop_foreign_keys_into_facts(connection)
        detach_partition(connection, name)
        readd_foreign_keys_not_valid(connection, keys)
        return True

    @staticmethod
    def _recheck_short_forecast_partition(connection: Connection, name: str) -> None:
        """lock을 쥔 뒤의 보존 재확인. 상한을 넘기면 ``PartitionRecheckTimedOut``."""
        try:
            WeatherRepository._preserve_short_forecast_partition(
                connection, name, cap_ms=PARTITION_RECHECK_STATEMENT_TIMEOUT_MS
            )
        except OperationalError as exc:
            if original_sqlstate(exc) != "57014":
                raise
            raise PartitionRecheckTimedOut(name, exc) from exc

    @staticmethod
    def _drop_detached(connection: Connection, name: str, *, brief: bool = True) -> bool:
        """Drop one detached day; ``False`` if it is gone already.

        보존 검사는 참조 표(``weather_source_records``·``weather_locations``)의 ACCESS
        EXCLUSIVE 전에 한다(2026-11-24 L2). 그 전에는 지도 API가 읽는 ``weather_locations``까지
        잡은 채 상한 5초의 EXISTS를 돌렸다. 떼어낸 표에는 수집이 쓰지 않지만, 검사 전에 그 표만
        SHARE로 잠가 쓰기를 막아 검사 결과가 DROP까지 유지되게 한다. SHARE는 읽기와 FK 검사의
        KEY SHARE를 막지 않고 API는 떼어낸 표를 읽지 않는다. 그 표를 autovacuum이 처리 중이면
        여기서(뜨거운 lock 없이) 기다린다.
        """
        if name not in {table for table, _ in detached_leftovers(connection)}:
            return False
        set_ddl_timeouts(
            connection, lock_timeout_ms=BRIEF_DDL_LOCK_TIMEOUT_MS if brief else None
        )
        lock_table(connection, name, "SHARE", brief=brief)
        WeatherRepository._preserve_short_forecast_partition(connection, name)
        lock_for_detached_drop(connection, brief=brief)
        lock_table(connection, name, "ACCESS EXCLUSIVE", brief=brief)
        drop_detached_partition(connection, name)
        return True

    def _validate_fact_foreign_keys(self) -> bool:
        """Validate the keys ``_detach_expired`` re-added; ``False`` if deferred.

        SHARE UPDATE EXCLUSIVE on the projection: writers carry on.  A
        validation that keeps losing its lock race is left to the next run --
        new rows are checked by the ``NOT VALID`` key meanwhile.  0052 뒤에는 fact를
        참조하는 FK가 없어 바로 True다(ADR-109).
        """
        with self.engine.connect() as connection:
            if not unvalidated_foreign_keys_into_facts(connection):
                return True
        for _ in range(2):
            try:
                done, _validated = self._try_partition_ddl(
                    validate_foreign_keys_into_facts,
                    breaker="retention",
                    # SHARE UPDATE EXCLUSIVE: 수집·reader와 충돌하지 않아 기다릴 이유가 없다.
                    quiet_first=False,
                )
                return done
            except OperationalError as exc:
                # VALIDATE_STATEMENT_TIMEOUT: the key stays NOT VALID (new rows
                # are still checked) and the next run validates it.
                if original_sqlstate(exc) == "57014":
                    return False
                raise
        return False

    def oldest_partition_age_days(self) -> int | None:
        """Days since the oldest dated partition's first day (see ``partitions``).

        The retention staleness signal, read on every metrics scrape and
        bounded like ``forward_partition_days``.
        """
        with self.engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            return oldest_partition_age_days(connection, today=kst_now().date())

    def forward_partition_days(self) -> int | None:
        """Days of dated partitions ahead of today (see ``partitions``).

        Read on every metrics scrape, so it is bounded: a catalog read that
        cannot finish in a few seconds is cancelled rather than holding the
        scrape (the caller counts the failure and the absent-sample alert
        fires).
        """
        with self.engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            return forward_partition_days(connection, today=kst_now().date())

    def latest_sync_states(
        self, *, window_hours: int = SYNC_STATE_WINDOW_HOURS
    ) -> list[tuple[str, str, str, str | None]]:
        """provider/dataset마다 가장 최근에 끝난 run의 ``(provider, dataset, status, error)``.

        ``ktw_sync_failing`` 상태 gauge의 원천이다. metrics scrape마다 읽으므로 최근
        ``window_hours`` 안에 시작한 run만 본다(``ix_weather_sync_runs_started``) — 그보다 오래
        run이 없는 dataset은 빠진다. 수집이 아예 멈춘 것(run이 생기지 않음)은 창 없는
        ``sync_state_snapshot``(수집 정지 경보)이 잡는다. 지역 원천은 실패마다 failed run을
        남기므로, 실패가 이어지는 동안은 창 밖으로 밀려나지 않는다.
        5초 안에 못 끝내면 취소하고, 호출부가 실패를 센다.
        """
        since = kst_now() - timedelta(hours=window_hours)
        with self.engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            return _latest_sync_states(connection, since)

    def location_counts(
        self, pairs: Sequence[tuple[str, str]],
    ) -> dict[tuple[str, str], LocationCounts]:
        """원천마다 제때 받은·늦은·끊긴 지점 수. ``ktw_collection_locations``의 원천이다."""
        from .export_location_times import UNLOCATED_DATASETS, read_location_counts

        deadline = time.monotonic() + LOCATION_COUNTS_BUDGET_SECONDS
        with self.engine.begin() as connection:

            def bound() -> None:
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    raise TimeoutError("location counts budget exhausted")
                connection.execute(text(f"SET LOCAL statement_timeout = {remaining_ms}"))

            return read_location_counts(connection, Base.metadata, {
                pair for pair in pairs if pair[1] not in UNLOCATED_DATASETS
            }, before_statement=bound)

    def sync_state_snapshot(
        self,
        pairs: Sequence[tuple[str, str]],
        *,
        window_hours: int = SYNC_STATE_WINDOW_HOURS,
        first_run_window_hours: int = FIRST_RUN_WINDOW_HOURS,
        budget_seconds: float = SYNC_STATE_BUDGET_SECONDS,
    ) -> SyncStateSnapshot:
        """한 scrape의 상태 gauge 원천(``latest_sync_states``)과 수집 정지 원천을 함께 읽는다.

        돌려주는 ``now``·``window_start``는 조회에 쓴 그 값이다 — 호출부가 다시 계산하면 창 경계가
        조회와 어긋난다(창 안이라고 첫 run을 읽지 않은 pair를 창 밖으로 볼 수 있다).

        한 transaction에서 문장마다 남은 시간을 ``statement_timeout``으로 걸어, 모두 합쳐
        ``budget_seconds``(5초) 안에 끝나거나 실패한다 — 조회가 둘이라도 scrape timeout(10초)을
        넘지 않는다.

        ``pairs``(켜진 정규 수집)마다 :class:`~kortravelcommon.sync_freshness.SyncFreshness`:

        - 마지막 살아 있는 run(``success``·``partial``)의 **시작** 시각. 창 없이 pair마다
          ``ix_weather_sync_runs_alive_started`` 맨 앞 한 행이다. 시작 시각이라 긴 run(단기예보
          최대 4시간)이 임계 여유를 먹지 않는다. partial은 수집이 돌고 있다는 뜻이다 — 실패 쪽은
          ``KorTravelWeatherSyncFailed``가 말한다.
        - 그 건너뜀 뒤에 시작한 마지막 run(상태 무관) — 건너뜀이 아직 현재 상태인지 가린다.
        - 마지막 의도된 건너뜀(``weather_sync_skips``, credential 없는 외부 provider·중기 지역
          target 없음). run 행을 남기지 않는 tick도 schedule이 돌았다는 증거다.
        - 살아 있는 run·건너뜀이 ``first_run_window_hours`` 안에 없는 pair가 있을 때만, 그 창 안에서
          시작한 첫 run(상태 무관). 없으면 이 문장은 돌지 않는다.
        """
        deadline = time.monotonic() + budget_seconds
        now = kst_now()
        window_start = now - timedelta(hours=first_run_window_hours)

        def bound(connection: Connection) -> None:
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                raise TimeoutError("sync state snapshot budget exhausted")
            connection.execute(text(f"SET LOCAL statement_timeout = {remaining_ms}"))

        providers = [provider for provider, _ in pairs]
        datasets = [dataset for _, dataset in pairs]
        with self.engine.begin() as connection:
            bound(connection)
            states = _latest_sync_states(connection, now - timedelta(hours=window_hours))
            if not pairs:
                return SyncStateSnapshot(states, [], now, window_start)
            bound(connection)
            alive_rows = connection.execute(
                text(
                    """
                    SELECT p.provider, p.dataset_key,
                        (
                            SELECT r.started_at
                            FROM weather_sync_runs AS r
                            WHERE r.provider = p.provider
                              AND r.dataset_key = p.dataset_key
                              AND r.status IN ('success', 'partial')
                            ORDER BY r.started_at DESC
                            LIMIT 1
                        ) AS last_alive_at,
                        s.skipped_at,
                        s.reason,
                        (
                            -- 건너뜀 뒤에 시작한 run(상태 무관). key를 넣었는데 틀려 실패만
                            -- 이어지면 새 건너뜀이 없다 — 그때 "credential 없음"이라 말하지 않는다.
                            -- ix_weather_sync_runs_started를 건너뜀 시각부터 지금까지만 훑는다.
                            SELECT max(r.started_at)
                            FROM weather_sync_runs AS r
                            WHERE r.provider = p.provider
                              AND r.dataset_key = p.dataset_key
                              AND r.started_at > s.skipped_at
                        ) AS run_after_skip_at
                    FROM unnest(CAST(:providers AS varchar[]), CAST(:datasets AS varchar[]))
                        AS p(provider, dataset_key)
                    LEFT JOIN weather_sync_skips AS s
                      ON s.provider = p.provider AND s.dataset_key = p.dataset_key
                    """
                ),
                {"providers": providers, "datasets": datasets},
            ).all()
            stale = []
            for row in alive_rows:
                alive = max((t for t in (row[2], row[3]) if t is not None), default=None)
                if alive is None or alive < window_start:
                    stale.append((row[0], row[1]))
            first_runs: dict[tuple[str, str], datetime] = {}
            if stale:
                bound(connection)
                first_runs = {
                    (row[0], row[1]): row[2]
                    for row in connection.execute(
                        text(
                            """
                            SELECT r.provider, r.dataset_key, min(r.started_at)
                            FROM weather_sync_runs AS r
                            JOIN unnest(CAST(:providers AS varchar[]), CAST(:datasets AS varchar[]))
                                AS p(provider, dataset_key)
                              ON r.provider = p.provider AND r.dataset_key = p.dataset_key
                            WHERE r.started_at >= :since
                            GROUP BY r.provider, r.dataset_key
                            """
                        ),
                        {
                            "providers": [provider for provider, _ in stale],
                            "datasets": [dataset for _, dataset in stale],
                            "since": window_start,
                        },
                    ).all()
                }
        freshness = [
            SyncFreshness(
                provider=row[0],
                dataset=row[1],
                last_alive_at=row[2],
                last_skipped_at=row[3],
                skip_reason=row[4],
                run_after_skip_at=row[5],
                first_run_at=first_runs.get((row[0], row[1])),
            )
            for row in alive_rows
        ]
        return SyncStateSnapshot(states, freshness, now, window_start)

    def schedule_settings(self) -> dict[str, ScheduleSetting]:
        """화면에서 바꾼 수집 주기. 지연 판정이 실제로 반영된 주기를 쓴다."""
        with self.engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout = '2s'"))
            return read_settings(connection, SCHEDULE_SETTINGS_TABLE)

    def record_sync_skip(self, provider: str, dataset_keys: Iterable[str], reason: str) -> None:
        """의도된 건너뜀(run 행 없이 끝난 tick)을 pair마다 한 행으로 덮어쓴다.

        credential 없는 외부 provider, 중기 지역 target이 없는 중기예보처럼 "꺼진 것이지 고장이
        아닌" 수집은 run 행을 남기지 않는다. 수집 정지 경보가 그것을 정지로 읽지 않게 schedule이
        돌았다는 시각만 남긴다. run 행이 아니므로 export·상태 조회에는 보이지 않는다.
        """
        keys = sorted(set(dataset_keys))
        if not keys:
            return
        with self.engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            connection.execute(
                text(
                    """
                    INSERT INTO weather_sync_skips (provider, dataset_key, skipped_at, reason)
                    SELECT :provider, d, :now, :reason
                    FROM unnest(CAST(:datasets AS varchar[])) AS d
                    ON CONFLICT (provider, dataset_key)
                    DO UPDATE SET skipped_at = EXCLUDED.skipped_at, reason = EXCLUDED.reason
                    """
                ),
                {"provider": provider, "datasets": keys, "now": kst_now(), "reason": reason[:500]},
            )

    def heartbeat_sync_run(self, run_id: str) -> bool:
        """Refresh a running sync lease using an atomic status check."""
        with self._session_factory.begin() as session:
            result = session.execute(
                update(SyncRunRow)
                .where(SyncRunRow.run_id == run_id, SyncRunRow.status == "running")
                .values(heartbeat_at=kst_now())
            )
            return result.rowcount == 1

    def finish_sync_run(
        self,
        run_id: str,
        *,
        status: str,
        grids_fetched: int = 0,
        mid_groups_fetched: int = 0,
        requests_fetched: int = 0,
        values_loaded: int | None = None,
        error: str | None = None,
        timeout_ms: int | None = None,
    ) -> SyncRun:
        """Terminalize a running run; a no-op on one already terminal.

        ``values_loaded=None`` keeps the count the run's publishes recorded
        (``_ingest_batch_session`` adds each committed batch to it).
        """
        if timeout_ms is not None and (
            isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int)
            or not 1 <= timeout_ms <= 30000
        ):
            raise ValueError("sync run 종결 timeout_ms는1..30000 정수여야 합니다.")
        transitioned = False
        counts: dict[str, Any] = {}
        if values_loaded is not None:
            counts["values_loaded"] = values_loaded
        with self._session_factory.begin() as session:
            if timeout_ms is not None:
                # 특보 cleanup만 제한하며 기존 호출자의 더 엄격한 설정은 유지한다.
                self._limit_transaction_waits(session, timeout_ms)
            result = session.execute(
                update(SyncRunRow)
                .where(SyncRunRow.run_id == run_id, SyncRunRow.status == "running")
                .values(
                    status=status,
                    export_status_pending=SyncRunRow.export_status_scopes.is_not(None),
                    finished_at=kst_now(),
                    grids_fetched=grids_fetched,
                    mid_groups_fetched=mid_groups_fetched,
                    requests_fetched=requests_fetched,
                    error=error,
                    **counts,
                )
            )
            transitioned = result.rowcount == 1
            row = session.get(SyncRunRow, run_id)
            if row is None:
                raise KeyError(run_id)
            if transitioned:
                self._project_export_terminal(session, row)
                if self._ops_sync_events:
                    # Fact batches committed separately. Publish only the terminal sync transition.
                    from .ops_console import SYNC_CONSOLE_TOPIC

                    session.execute(
                        text("""SELECT ops_console.emit_event(
                            :topic, :run_id, 'sync.finished', CAST(:payload AS jsonb), :dedupe
                        )"""),
                        {"topic": SYNC_CONSOLE_TOPIC, "run_id": run_id,
                         "dedupe": f"weather:sync.finished:{run_id}",
                         "payload": json.dumps({
                             "sync_run_id": run_id, "run_id": row.orchestrator_run_id,
                             "provider": row.provider, "dataset_key": row.dataset_key,
                             "status": row.status, "values_loaded": row.values_loaded,
                         })},
                    )
            # Conditional UPDATE is the ownership/CAS boundary. If another
            # worker reconciled this run first, return its terminal row intact.
            finished = self._sync_model(row)
        if transitioned:
            observe_sync_finished(
                finished.provider,
                finished.dataset_key,
                status=finished.status,
                requests=requests_fetched,
                values=finished.values_loaded,
            )
        return finished

    @staticmethod
    def _limit_transaction_waits(session: Session, timeout_ms: int) -> None:
        """이 transaction의 lock·statement 대기를 ``timeout_ms`` 안으로 묶는다.

        ``set_config(..., true)``는 transaction 범위라 끝나면 원래 값으로 돌아간다. 이미 더
        엄격한 session 설정은 그대로 둔다.
        """
        limits = guc.settings_ms(session, "lock_timeout", "statement_timeout")
        for name, inherited in limits.items():
            limit = min(inherited or timeout_ms, timeout_ms)
            session.execute(
                text("SELECT set_config(:name,:value,true)"),
                {"name": name, "value": f"{limit}ms"},
            )

    def list_sync_runs(
        self,
        *,
        limit: int = 50,
        provider: str | None = None,
        dataset_key: str | None = None,
        timeout_ms: int | None = None,
    ) -> list[SyncRun]:
        """Newest first, optionally one provider/dataset's runs only.

        ``timeout_ms``를 주면 조회의 lock·statement 대기를 그 안으로 묶는다. schedule 평가처럼
        멈추면 안 되는 호출자가 잠금 대기를 예외로 받게 한다.
        """
        if timeout_ms is not None and (
            isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int)
            or not 1 <= timeout_ms <= 30000
        ):
            raise ValueError("sync run 조회 timeout_ms는1..30000 정수여야 합니다.")
        with self._session_factory() as session:
            if timeout_ms is not None:
                self._limit_transaction_waits(session, timeout_ms)
            stmt = select(SyncRunRow)
            if provider is not None:
                stmt = stmt.where(SyncRunRow.provider == provider)
            if dataset_key is not None:
                stmt = stmt.where(SyncRunRow.dataset_key == dataset_key)
            stmt = stmt.order_by(desc(SyncRunRow.started_at)).limit(limit)
            return [self._sync_model(row) for row in session.scalars(stmt).all()]

    def get_sync_run(self, run_id: str) -> SyncRun | None:
        with self._session_factory() as session:
            row = session.get(SyncRunRow, run_id)
            return self._sync_model(row) if row else None

    def list_sync_run_sources(self, run_id: str) -> list[str]:
        with self._session_factory() as session:
            stmt = (
                select(SyncRunSourceRow.source_record_key)
                .where(SyncRunSourceRow.run_id == run_id)
                .order_by(SyncRunSourceRow.source_record_key)
            )
            return list(session.scalars(stmt).all())

    def list_sync_run_source_summaries(self, run_id: str) -> list[dict[str, Any]]:
        """run의 원천 응답 메타를 한 문장으로 읽는다(관리 화면 목록용).

        원문 ``rows``는 보내지 않는다. 행 수와 ``response_metadata``만 DB에서 뽑아
        큰 원문 JSON을 키마다 왕복·전송하지 않는다. 순서는 기존 키 순서와 같다.
        """
        payload = SourceRecordRow.payload
        rows = payload.op("->")("rows")
        with self._session_factory() as session:
            stmt = (
                select(
                    SourceRecordRow.source_record_key,
                    SourceRecordRow.provider,
                    SourceRecordRow.dataset_key,
                    SourceRecordRow.source_entity_type,
                    SourceRecordRow.source_entity_id,
                    SourceRecordRow.raw_payload_hash,
                    SourceRecordRow.fetched_at,
                    SourceRecordRow.imported_at,
                    case(
                        (func.json_typeof(rows) == "array", func.json_array_length(rows)),
                        else_=None,
                    ).label("row_count"),
                    payload.op("->")("response_metadata").label("response_metadata"),
                )
                .join(
                    SyncRunSourceRow,
                    SyncRunSourceRow.source_record_key == SourceRecordRow.source_record_key,
                )
                .where(SyncRunSourceRow.run_id == run_id)
                .order_by(SourceRecordRow.source_record_key)
            )
            return [dict(row) for row in session.execute(stmt).mappings()]

    def get_source_record(self, source_record_key: str) -> dict[str, Any] | None:
        """관리자/재처리 경계에서 immutable 원천 응답을 읽는다."""
        with self._session_factory() as session:
            row = session.get(SourceRecordRow, source_record_key)
            if row is None:
                return None
            return {
                "source_record_key": row.source_record_key,
                "provider": row.provider,
                "dataset_key": row.dataset_key,
                "source_entity_type": row.source_entity_type,
                "source_entity_id": row.source_entity_id,
                "raw_payload_hash": row.raw_payload_hash,
                "payload": dict(row.payload or {}),
                "fetched_at": row.fetched_at,
                "imported_at": row.imported_at,
            }

    def record_admin_auth_event(
        self,
        *,
        event_type: str,
        outcome: str,
        username: str | None,
        reason: str | None,
        client: str | None,
        retention_days: int = ADMIN_AUTH_EVENT_RETENTION_DAYS,
    ) -> dict[str, Any]:
        """로그인·로그아웃 한 건을 남기고 보존 기간이 지난 기록을 함께 정리한다."""
        now = kst_now().astimezone(UTC)
        with self._session_factory.begin() as session:
            session.execute(
                delete(AdminAuthEventRow).where(
                    AdminAuthEventRow.at < now - timedelta(days=retention_days)
                )
            )
            row = AdminAuthEventRow(
                at=now,
                event_type=event_type,
                outcome=outcome,
                username=username,
                reason=reason,
                client=client,
            )
            session.add(row)
            session.flush()
            return self._admin_auth_event(row)

    @staticmethod
    def _admin_auth_event(row: AdminAuthEventRow) -> dict[str, Any]:
        return {
            "id": row.id,
            "at": row.at,
            "type": row.event_type,
            "outcome": row.outcome,
            "username": row.username,
            "reason": row.reason,
            "client": row.client,
        }

    def list_admin_auth_events(
        self, *, limit: int = 50, offset: int = 0
    ) -> tuple[list[dict[str, Any]], int]:
        """로그인 기록을 최신순으로 한 쪽 읽고 전체 건수를 함께 돌려준다."""
        with self._session_factory() as session:
            rows = session.scalars(
                select(AdminAuthEventRow)
                .order_by(AdminAuthEventRow.at.desc(), AdminAuthEventRow.id.desc())
                .limit(limit)
                .offset(offset)
            ).all()
            total = session.scalar(select(func.count()).select_from(AdminAuthEventRow)) or 0
            return [self._admin_auth_event(row) for row in rows], int(total)

    def list_admin_audit_events(
        self, *, limit: int = 50, offset: int = 0
    ) -> tuple[list[dict[str, Any]], int]:
        """관리자 작업 기록을 최신순으로 한 쪽 읽고 전체 건수를 함께 돌려준다."""
        with self._session_factory() as session:
            rows = session.scalars(
                select(AdminAuditEventRow)
                .order_by(AdminAuditEventRow.at.desc(), AdminAuditEventRow.id.desc())
                .limit(limit)
                .offset(offset)
            ).all()
            total = session.scalar(select(func.count()).select_from(AdminAuditEventRow)) or 0
            return [
                {"id": row.id, "at": row.at.astimezone(UTC), "actor": row.actor,
                 "action": row.action, "target": row.target}
                for row in rows
            ], int(total)

    @staticmethod
    def _session_digest(session_value: str) -> str:
        if not session_value or len(session_value) > 4096:
            raise ValueError("admin session 값이 올바르지 않습니다.")
        return hashlib.sha256(session_value.encode("utf-8")).hexdigest()

    def revoke_admin_session(self, session_value: str, *, ttl_seconds: int = 8 * 60 * 60) -> None:
        """Persist a logout marker without storing the signed bearer token."""
        digest = self._session_digest(session_value)
        now = kst_now().astimezone(UTC)
        expires_at = now + timedelta(seconds=max(1, min(ttl_seconds, 24 * 60 * 60)))
        with self._session_factory.begin() as session:
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:scope))"),
                {"scope": f"admin-session-revocation:{digest}"},
            )
            session.execute(
                delete(AdminSessionRevocationRow).where(
                    AdminSessionRevocationRow.expires_at <= now
                )
            )
            row = session.get(AdminSessionRevocationRow, digest)
            if row is None:
                session.add(
                    AdminSessionRevocationRow(
                        session_digest=digest,
                        expires_at=expires_at,
                        created_at=now,
                    )
                )
            elif row.expires_at < expires_at:
                row.expires_at = expires_at

    def is_admin_session_revoked(self, session_value: str) -> bool:
        """Check and lazily remove one durable logout marker."""
        digest = self._session_digest(session_value)
        now = kst_now().astimezone(UTC)
        with self._session_factory.begin() as session:
            row = session.get(AdminSessionRevocationRow, digest)
            if row is None:
                return False
            if row.expires_at <= now:
                session.delete(row)
                return False
            return True

    @staticmethod
    def _login_bucket_hash(bucket_hash: str) -> str:
        """Validate the already-hashed login bucket supplied by the web tier."""
        normalized = bucket_hash.strip().lower()
        if len(normalized) != 64 or any(char not in "0123456789abcdef" for char in normalized):
            raise ValueError("login rate-limit bucket이 올바르지 않습니다.")
        return normalized

    @staticmethod
    def _login_rate_limit_retry_after(
        row: AdminLoginRateLimitRow | None,
        now: datetime,
        *,
        max_attempts: int,
        window_seconds: int,
    ) -> int | None:
        if row is None or row.window_started_at + timedelta(seconds=window_seconds) <= now:
            return None
        if row.failure_count < max_attempts:
            return None
        return max(
            1,
            int(
                (row.window_started_at + timedelta(seconds=window_seconds) - now).total_seconds()
            ),
        )

    def check_admin_login_rate_limit(
        self,
        bucket_hash: str,
        *,
        max_attempts: int = 5,
        window_seconds: int = 10 * 60,
    ) -> int | None:
        """Return retry-after seconds when a shared failure bucket is blocked."""
        bucket = self._login_bucket_hash(bucket_hash)
        now = kst_now().astimezone(UTC)
        with self._session_factory.begin() as session:
            row = session.get(AdminLoginRateLimitRow, bucket, with_for_update=True)
            if row is not None and row.window_started_at + timedelta(seconds=window_seconds) <= now:
                session.delete(row)
                row = None
            return self._login_rate_limit_retry_after(
                row,
                now,
                max_attempts=max_attempts,
                window_seconds=window_seconds,
            )

    def record_admin_login_failure(
        self,
        bucket_hash: str,
        *,
        max_attempts: int = 5,
        window_seconds: int = 10 * 60,
    ) -> int | None:
        """Atomically add one failed attempt and return a resulting retry delay."""
        bucket = self._login_bucket_hash(bucket_hash)
        now = kst_now().astimezone(UTC)
        with self._session_factory.begin() as session:
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:scope))"),
                {"scope": f"admin-login-rate-limit:{bucket}"},
            )
            row = session.get(AdminLoginRateLimitRow, bucket, with_for_update=True)
            if row is None or row.window_started_at + timedelta(seconds=window_seconds) <= now:
                row = AdminLoginRateLimitRow(
                    bucket_hash=bucket,
                    failure_count=1,
                    window_started_at=now,
                    updated_at=now,
                )
                session.merge(row)
            else:
                row.failure_count += 1
                row.updated_at = now
            return self._login_rate_limit_retry_after(
                row,
                now,
                max_attempts=max_attempts,
                window_seconds=window_seconds,
            )

    def clear_admin_login_rate_limit(self, bucket_hash: str) -> None:
        """Clear failures after a successful login."""
        bucket = self._login_bucket_hash(bucket_hash)
        with self._session_factory.begin() as session:
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:scope))"),
                {"scope": f"admin-login-rate-limit:{bucket}"},
            )
            session.execute(
                delete(AdminLoginRateLimitRow).where(AdminLoginRateLimitRow.bucket_hash == bucket)
            )


def repository_from_settings(settings: WeatherSettings | None = None) -> WeatherRepository:
    runtime = settings or get_settings()
    return WeatherRepository(
        runtime.database_url, export_status_enabled=runtime.service_exports_enabled,
        application_name="weather-api", pool=runtime.api_db_pool,
    )
