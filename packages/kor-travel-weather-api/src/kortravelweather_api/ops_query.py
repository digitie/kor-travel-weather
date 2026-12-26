"""Bounded PostgreSQL snapshots, signed pagination and Weather freshness."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from time import monotonic
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

from kortravelcommon.ops.cursor import CursorCodec, CursorTampered, query_fingerprint
from kortravelcommon.ops.events import read_live_position
from kortravelcommon.ops.models import OpsMeta, OpsPageMeta, OpsSourceStatus, to_kst_iso
from kortravelcommon.ops.redaction import redact_url
from kortravelcommon.schedule_settings import read_settings
from kortravelcommon.sync_freshness import FreshnessInputs, freshness_state, scheduled_datasets
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine

from kortravelweather.collection_catalog import applied_times, with_applied_crons
from kortravelweather.export_artifacts import ExportArtifactError
from kortravelweather.export_location_times import (
    UNLOCATED_DATASETS,
    LocationCounts,
    read_location_counts,
)
from kortravelweather.ops_telemetry import LEDGER
from kortravelweather.providers.catalog import dataset_label
from kortravelweather.repository import SCHEDULE_SETTINGS_TABLE, Base
from kortravelweather.sync_catalog import SCHEDULED_DATASETS

from .ops_live import OpsHttpError
from .ops_models import OpsDataset, OpsDatasetLocations, OpsLocationGroup, OpsLocationSample
from .response import request_id

if TYPE_CHECKING:
    from fastapi import Request
    from kortravelcommon.sync_freshness import ScheduledDataset
    from sqlalchemy import Connection
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from kortravelweather.settings import WeatherSettings

logger = logging.getLogger(__name__)


def ops_read_engine(database_url: str) -> AsyncEngine:
    from sqlalchemy.engine import make_url

    return create_async_engine(
        make_url(database_url).set(drivername="postgresql+psycopg"),
        pool_size=3,
        max_overflow=2,
        pool_timeout=2,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={
            "connect_timeout": 3,
            "application_name": "weather-ops-rest",
            "options": "-c statement_timeout=4500 -c lock_timeout=1000",
        },
    )


async def rows(
    conn: AsyncConnection, sql: str, params: Mapping[str, Any] | None = None
) -> list[dict[str, Any]]:
    return [dict(row) for row in (await conn.execute(text(sql), params)).mappings()]


def instant(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromtimestamp(float(value), UTC)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def iso(value: Any) -> str | None:
    parsed = instant(value)
    return to_kst_iso(parsed) if parsed else None


def source(name: str, reason: str | None = None) -> OpsSourceStatus:
    return OpsSourceStatus(
        name=name,
        status="unavailable" if reason else "ok",
        reason=reason,
        checked_at=datetime.now(UTC),
    )


class ReadQuery:
    def __init__(self, request: Request, codec: CursorCodec) -> None:
        self.codec = codec
        self.started = monotonic()
        self.meta = OpsMeta(
            request_id=request_id(request),
            duration_ms=0,
            generated_at=datetime.now(UTC),
            sources=[],
        )

    @asynccontextmanager
    async def snapshot(self, engine: AsyncEngine) -> AsyncIterator[AsyncConnection]:
        async with engine.connect() as conn:
            conn = await conn.execution_options(
                isolation_level="REPEATABLE READ", postgresql_readonly=True
            )
            async with conn.begin():
                self.meta.live_cursor, self.meta.ledger_id = await read_live_position(
                    conn, LEDGER.schema
                )
                self.add_source("postgres")
                yield conn

    def add_source(self, name: str, reason: str | None = None) -> None:
        self.meta.sources = [*(self.meta.sources or ()), source(name, reason)]

    def decode(self, kind: str, filters: Mapping[str, Any], cursor: str | None) -> Any:
        if cursor is None:
            return None
        try:
            return self.codec.decode(
                cursor, kind=kind, fingerprint=query_fingerprint(kind, filters)
            )
        except CursorTampered as exc:
            raise OpsHttpError(422, "CURSOR_TAMPERED", "Invalid cursor") from exc

    def page(self, kind: str, filters: Mapping[str, Any], size: int, key: Any) -> None:
        cursor = (
            None
            if key is None
            else self.codec.encode(
                kind=kind,
                fingerprint=query_fingerprint(kind, filters),
                key=key,
            )
        )
        self.meta.page = OpsPageMeta(page_size=size, next_cursor=cursor)

    def response(self, data: Any) -> dict[str, Any]:
        self.meta.duration_ms = int((monotonic() - self.started) * 1000)
        return {"data": data, "meta": self.meta}


DATASETS = """
SELECT key.dataset, attempt.status, attempt.started_at, attempt.finished_at, attempt.values_loaded,
       updated.finished_at AS updated_at, complete.finished_at AS complete_at,
       skip.skipped_at, skip.reason, failures.consecutive
FROM unnest(CAST(:providers AS text[]), CAST(:entries AS text[])) key(provider,dataset)
LEFT JOIN LATERAL (
  SELECT status, started_at, finished_at, values_loaded
  FROM weather_sync_runs
  WHERE provider=key.provider AND dataset_key=key.dataset
  ORDER BY started_at DESC, run_id DESC LIMIT 1
) attempt ON true
LEFT JOIN LATERAL (
  SELECT finished_at FROM weather_sync_runs
  WHERE provider=key.provider AND dataset_key=key.dataset
    AND status IN ('success','partial') AND finished_at IS NOT NULL AND values_loaded > 0
    AND started_at > now() - interval '14 days'
  ORDER BY finished_at DESC LIMIT 1
) updated ON true
LEFT JOIN LATERAL (
  SELECT finished_at FROM weather_sync_runs
  WHERE provider=key.provider AND dataset_key=key.dataset
    AND status='success' AND finished_at IS NOT NULL AND values_loaded > 0
  ORDER BY finished_at DESC LIMIT 1
) complete ON true
LEFT JOIN LATERAL (
  SELECT count(*) AS consecutive FROM (
    SELECT status, count(*) FILTER (WHERE status NOT IN ('failed','abandoned','canceled'))
      OVER (ORDER BY started_at DESC,run_id DESC) AS interruptions
    FROM (
      SELECT status,started_at,run_id FROM weather_sync_runs
      WHERE provider=key.provider AND dataset_key=key.dataset AND status<>'running'
      ORDER BY started_at DESC,run_id DESC LIMIT 25
    ) recent
  ) numbered WHERE interruptions=0
) failures ON true
LEFT JOIN weather_sync_skips skip ON skip.provider=key.provider AND skip.dataset_key=key.dataset
"""


OpsDatasetState = Literal["fresh", "due", "stale", "failing", "unknown"]
#: common ``freshness_state``의 값 중 Weather 운영 콘솔 계약(``OpsDataset.state``)에 있는 다섯 값.
_OPS_STATES: dict[str, OpsDatasetState] = {
    "fresh": "fresh",
    "due": "due",
    "stale": "stale",
    "failing": "failing",
    "unknown": "unknown",
}


def _location_counts(
    sync: Connection, keys: set[tuple[str, str]], now: datetime,
) -> dict[tuple[str, str], LocationCounts] | None:
    """원천마다의 지점 수. 읽지 못하면 None(모름)이고 나머지 화면은 그대로 보인다."""
    try:
        with sync.begin_nested():
            limit = sync.scalar(text("SELECT current_setting('statement_timeout')"))
            sync.execute(text("SET LOCAL statement_timeout = '1s'"))
            counts = read_location_counts(sync, Base.metadata, keys, now=now)
            # savepoint를 끝내도 SET LOCAL은 남는다. 뒤 조회의 상한을 되돌린다.
            sync.execute(
                text("SELECT set_config('statement_timeout', :limit, true)"), {"limit": limit},
            )
            return counts
    except (ExportArtifactError, SQLAlchemyError) as exc:
        logger.warning("ops_dataset_locations_unavailable reason=%s", type(exc).__name__)
        return None


def _dataset_locations(
    entry: ScheduledDataset, counts: dict[tuple[str, str], LocationCounts] | None,
) -> OpsDatasetLocations | None:
    if entry.dataset in UNLOCATED_DATASETS:
        return None
    if counts is None:
        return OpsDatasetLocations(
            status="unknown", total=None, delayed=None, lost=None,
            unsupplied=None, received=None, shrunk=None,
        )
    found = counts.get((entry.provider, entry.dataset)) or LocationCounts()
    return OpsDatasetLocations(
        status="ok", total=found.total, delayed=found.delayed, lost=found.lost,
        unsupplied=found.unsupplied, received=found.received, shrunk=found.shrunk,
        groups=[OpsLocationGroup(
            state=group.state, count=group.count,
            locations=[
                OpsLocationSample(location_id=key, name=name, collected_at=iso(at))
                for key, name, at in group.locations
            ],
        ) for group in found.groups],
    )


async def datasets(
    conn: AsyncConnection, settings: WeatherSettings, *, locations: bool = False,
) -> list[OpsDataset]:
    """``locations``일 때만 지점별 지연을 센다(승인표를 읽으므로 개요에서는 세지 않는다)."""
    now = datetime.now(UTC)
    saved = await conn.run_sync(lambda sync: read_settings(sync, SCHEDULE_SETTINGS_TABLE))
    applied = applied_times(saved)
    entries = with_applied_crons(
        scheduled_datasets(SCHEDULED_DATASETS, settings.enabled_providers), saved
    )
    evidence = {
        row["dataset"]: row
        for row in await rows(
            conn,
            DATASETS,
            {
                "providers": [entry.provider for entry in entries],
                "entries": [entry.dataset for entry in entries],
            },
        )
    }
    keys = {(entry.provider, entry.dataset) for entry in entries}
    counts = await conn.run_sync(_location_counts, keys, now) if locations else None
    values = []
    for entry in entries:
        current = evidence[entry.dataset]
        skipped = bool(current["skipped_at"]) and (
            current["started_at"] is None or current["skipped_at"] > current["started_at"]
        )
        complete = current["complete_at"]
        interval = entry.interval_seconds
        sla = entry.stall_threshold_seconds
        status = current["status"]
        failed = status in {"failed", "abandoned", "canceled"}
        updated = current["updated_at"]
        # 주기를 줄인 직후 지난 성공이 오래돼 보이지 않게, 반영한 때보다 앞선 성공은 그때로 센다.
        since = applied.get((entry.provider, entry.dataset))
        counted = max(complete, since) if complete and since else complete
        partial = status == "partial" or bool(updated and (complete is None or updated > complete))
        # common 판정(enabled·ever_attempted를 넘기지 않으므로 never_run·disabled는 나오지 않는다 —
        # 나오면 _OPS_STATES가 KeyError로 드러낸다).
        state = _OPS_STATES[
            freshness_state(
                FreshnessInputs(
                    last_success_at=counted, failed=failed, partial=partial, skipped=skipped
                ),
                now=now,
                interval_seconds=interval,
                sla_seconds=sla,
            )
        ]
        values.append(
            OpsDataset(
                dataset_key=entry.dataset,
                label=dataset_label(entry.provider, entry.dataset),
                consecutive_failures=current["consecutive"],
                state=state,
                flags={"partial": partial, "skipped": bool(skipped)},
                policy={"expected_interval_ms": interval * 1000, "sla_ms": sla * 1000},
                actual={
                    "last_success_at": iso(complete),
                    "last_update_at": iso(
                        max(
                            (value for value in (complete, current["updated_at"]) if value),
                            default=None,
                        )
                    ),
                    "last_attempt_at": iso(current["started_at"]),
                    "latest_status": status,
                    "skip_reason": current["reason"] if skipped else None,
                },
                locations=_dataset_locations(entry, counts) if locations else None,
            )
        )
    return values

# 처리할 시간이 지난 동작은 결과를 모르는 것으로 읽기만 한다. 저장된 상태는 그대로 두고,
# 확정은 공용 저장소가 그 동작을 다시 조회할 때 한다.
ACTION_RESULT_SQL = (
    "CASE WHEN state='in_progress' AND lease_until<now() THEN 'unknown' ELSE result END"
)

# 요청 원천은 서버의 상대 경로 템플릿만 공개한다. 과거 절대 URL과 쿼리도
# 로그·타임라인·호출 표본에서 같은 방식으로 제외한다.
REQUEST_ROUTE = """
CASE WHEN route LIKE '/%' AND route NOT LIKE '//%' AND strpos(route, chr(92)) = 0
     THEN split_part(split_part(route,'?',1),'#',1) ELSE '<unmatched>' END
"""
# 반복 횟수가 큰 정규식은 일별 집계의 모든 행에서 비용이 크므로 길이를 별도로 제한한다.
CALL_TARGET = """CASE WHEN char_length(target) <= 200 AND target ~ '^[a-zA-Z0-9_.-]+$'
                      THEN target ELSE '[REDACTED]' END"""


def safe_call_url(value: str) -> str:
    # 기존 URL 필드에는 HTTP 원점과 경로만 남긴다. 해석할 수 없는 과거 값은 숨긴다.
    try:
        url = urlsplit(value)
        if (
            url.scheme in ("http", "https")
            and url.hostname
            and (url.port is None or url.port > 0)
            and not any(ch.isspace() or ch == "\\" for ch in value)
        ):
            host = url.netloc.rsplit("@", 1)[-1]
            return redact_url(f"{url.scheme}://{host}{url.path}")
    except ValueError:
        pass
    return "[REDACTED]"
