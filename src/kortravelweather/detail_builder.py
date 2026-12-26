"""ADR-107 상세 상태 writer — 서비스 export의 승인 페이지를 Valkey 세대로 옮긴다.

Map이 HTTP로 받는 W1~W5와 **같은 reader**
(:func:`~kortravelweather.export_reader_factory.build_export_reader`)를 같은 프로세스 안에서
끝까지 순회한다. 그래서 Valkey 값은 Map이 받는 승인 집합(ADR-104:
성공한 수집만 승격)과 같고, Map 기본 화면과 PinVi 상세가 서로 다른 값을 보이지 않는다.

데이터셋 하나가 실패해도 다른 데이터셋은 계속한다. 실패·미준비 데이터셋은 직전 세대를 그대로 둔다
(API는 writer 지연 상한을 넘기면 DB에서 읽는다). DB가 정본이며 Valkey를 잃으면 다음 run이
다시 만든다.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from .detail_state import (
    DAILY_SUMMARY_DAYS,
    DATASET_CURRENT,
    DATASET_DAILY,
    DATASET_FORECASTS,
    DATASET_LOCATIONS,
    CurrentGrouper,
    DailyGrouper,
    DetailDataset,
    ForecastGrouper,
    ForecastStyle,
    LocationSource,
    dump_location_sources,
    earliest_or_none,
    is_station,
    location_state,
)
from .detail_store import DetailStateStore, DetailStoreError
from .read_performance import MeasuredArtifacts, ReadTrace, read_trace

logger = logging.getLogger(__name__)

#: writer가 export 페이지 하나에 받는 항목 수(Map 기본과 같다).
PAGE_LIMIT = 2000
#: 한 데이터셋 순회의 페이지 상한. 넘으면 그 데이터셋은 실패로 둔다(무한 cursor 방지).
MAX_PAGES = 500
#: 일시 경합(503 EXPORT_TEMPORARILY_UNAVAILABLE에 해당) 재시도 횟수와 간격(초).
TRANSIENT_RETRIES = 3
TRANSIENT_RETRY_SECONDS = 5.0

CURRENT_GROUP: tuple[DetailDataset, ...] = (DATASET_LOCATIONS, DATASET_CURRENT, DATASET_DAILY)
FORECAST_GROUP: tuple[DetailDataset, ...] = tuple(DATASET_FORECASTS.values())


class ExportNotReady(RuntimeError):
    """승인된 완결 export가 아직 없다(API의 503 EXPORT_NOT_READY에 해당)."""


@dataclass
class ExportTraversal:
    items: list[dict[str, Any]] = field(default_factory=list)
    metas: list[dict[str, Any]] = field(default_factory=list)
    forecasts: ForecastGrouper | None = None
    rows: int = 0

    @property
    def source_status(self) -> str:
        return "stale" if any(m.get("source_status") != "ok" for m in self.metas) else "ok"

    @property
    def source_collected_at(self) -> datetime | None:
        return earliest_or_none(
            datetime.fromisoformat(m["source_collected_at"]) if m.get("source_collected_at")
            else None
            for m in self.metas
        )

    @property
    def snapshot_ids(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(str(m["snapshot_id"]) for m in self.metas
                                   if m.get("snapshot_id")))


def _transient(exc: Exception) -> bool:
    """API가 503 EXPORT_TEMPORARILY_UNAVAILABLE로 답할 읽기 경합이면 참이다."""
    from kortravelcommon.web.db_errors import is_transient_db_error

    from .export_artifacts import ExportGuardTimeout
    from .export_status_reader import ExportStatusPending

    return isinstance(exc, ExportGuardTimeout | ExportStatusPending) or is_transient_db_error(exc)


@dataclass
class TraversalStats:
    """재시도·폐기한 순회까지 센다. 페이지별 trace는 합산 직후 버린다."""

    progress: Callable[[str], None] = logger.info
    retries: int = 0
    restarts: int = 0
    input_bytes: int = 0
    input_refs: int = 0
    max_page_seconds: float = 0
    stages: dict[str, float] = field(default_factory=dict)

    def record(self, trace: ReadTrace, seconds: float) -> None:
        self.max_page_seconds = max(self.max_page_seconds, seconds)
        self.input_bytes += trace.forecast_input_bytes
        self.input_refs += trace.forecast_input_refs
        for name, elapsed in trace.timings:
            if name in {"artifact", "freeze", "metadata"}:
                self.stages[name] = self.stages.get(name, 0) + elapsed

    def report(self) -> dict[str, int | float]:
        return {
            "retries": self.retries, "restarts": self.restarts,
            "input_bytes": self.input_bytes, "input_refs": self.input_refs,
            "max_page_seconds": round(self.max_page_seconds, 3),
            **{f"{k}_seconds": round(v, 3) for k, v in self.stages.items()},
        }


def traverse_export(
    repository: Any, settings: Any, resource: str, *, style: ForecastStyle | None = None,
    days: int = DAILY_SUMMARY_DAYS, limit: int = PAGE_LIMIT,
    sleep: Callable[[float], None] = time.sleep,
    group_forecasts: bool = False, stats: TraversalStats | None = None,
) -> ExportTraversal:
    """``resource`` export를 첫 페이지부터 끝까지 읽는다(API route와 같은 reader 규칙)."""
    from .export_artifacts import ExportArtifactError
    from .export_database_artifacts import export_artifact_store
    from .export_read_cache import SnapshotMetadataCache
    from .export_reader_factory import SHARED_SELECTION_RESOURCES, build_export_reader
    from .export_selection_cache import ExportSelectionCache
    from .export_snapshots import ExportSnapshotExpired, ExportSnapshotUnavailable
    from .export_source_registry import select_export_sources

    if not settings.service_exports_enabled or settings.service_export_artifact_root is None:
        raise ExportNotReady("서비스 export가 꺼져 있습니다.")
    selection = None
    if resource in SHARED_SELECTION_RESOURCES:
        try:
            selection = select_export_sources(
                settings.enabled_providers, resource=resource, style=style,
            )
        except ExportArtifactError as exc:
            raise ExportNotReady("활성 provider의 export 계약이 준비되지 않았습니다.") from exc
    stats = stats or TraversalStats()
    artifacts = MeasuredArtifacts(export_artifact_store(
        repository, settings.service_export_artifact_root,
        cache_projections=resource != "forecasts",
    ))
    snapshot_cache = SnapshotMetadataCache()
    selection_cache = ExportSelectionCache(serial_traversal=resource == "forecasts")
    # cursor 서명은 이 순회 안에서만 쓴다(만들고 바로 읽는다).
    signing_key = "weather-detail-state-writer"
    for _restart in range(2):
        traversal, cursor = ExportTraversal(), None
        if group_forecasts and style is not None:
            traversal.forecasts = ForecastGrouper(style)
        try:
            for _page in range(MAX_PAGES):
                page = _read_page(
                    build_export_reader, repository, artifacts, resource, settings,
                    signing_key=signing_key, snapshot_cache=snapshot_cache,
                    selection_cache=selection_cache, selection=selection, style=style,
                    days=days, limit=limit, cursor=cursor, sleep=sleep, stats=stats,
                )
                traversal.rows += len(page["items"])
                if traversal.forecasts is None:
                    traversal.items.extend(page["items"])
                else:
                    for item in page["items"]:
                        traversal.forecasts.add(item)
                traversal.metas.append(page["meta"])
                if resource == "forecasts" and (_page == 0 or (_page + 1) % 10 == 0):
                    stats.progress(
                        f"weather_detail_progress style={style} pages={_page + 1} "
                        f"rows={traversal.rows} stats={stats.report()}"
                    )
                if not page["meta"].get("has_more"):
                    return traversal
                cursor = page["meta"].get("next_cursor")
                if not cursor:
                    raise ExportArtifactError("has_more인데 next_cursor가 없습니다.")
            raise ExportArtifactError(f"{resource} 페이지가 {MAX_PAGES}개를 넘었습니다.")
        except ExportSnapshotExpired:
            # 앞선 페이지와 그룹을 폐기하고 처음부터 한 번 더 읽는다.
            if _restart == 0:
                stats.restarts += 1
                stats.progress(f"weather_detail_restart resource={resource} style={style}")
            continue
        except ExportSnapshotUnavailable as exc:
            raise ExportNotReady(str(exc)) from exc
    raise ExportNotReady(f"{resource} 순회 중 snapshot이 두 번 만료됐습니다.")


def _read_page(
    factory: Callable[..., Any], repository: Any, artifacts: Any, resource: str, settings: Any,
    *, signing_key: str, snapshot_cache: Any, selection_cache: Any, selection: Any,
    style: str | None, days: int, limit: int, cursor: str | None,
    sleep: Callable[[float], None], stats: TraversalStats,
) -> dict[str, Any]:
    from .export_reader_factory import SHARED_SELECTION_RESOURCES

    for attempt in range(TRANSIENT_RETRIES + 1):
        reader = factory(
            repository, artifacts, resource, signing_key=signing_key,
            snapshot_cache=snapshot_cache, selection_cache=selection_cache, selection=selection,
            style=style, days=days,
        )
        reader.if_none_match = ""
        reader.revalidate_first_page = resource == "forecasts" and cursor is None
        if resource == "forecasts":
            reader.keep_current_hour = True
        reader.selection_min_remaining = None if cursor is None else 30.0
        trace = ReadTrace(resource, "cursor" if cursor else "first")
        started = time.monotonic()
        try:
            with read_trace(trace):
                if resource in SHARED_SELECTION_RESOURCES:
                    reader.begin_page_reuse()
                if resource in {"forecasts", "daily-summaries"}:
                    page, _etag = reader.page(limit=limit, cursor=cursor)
                else:
                    page, _etag = reader.page(resource, limit=limit, cursor=cursor)
                reader.require_current_selection()
                return dict(page)
        except Exception as exc:
            if attempt >= TRANSIENT_RETRIES or not _transient(exc):
                raise
            stats.retries += 1
            from .export_collector import failure_reason

            stats.progress(
                f"weather_detail_retry resource={resource} style={style} "
                f"attempt={attempt + 1} reason={failure_reason(exc)}"
            )
        finally:
            stats.record(trace, time.monotonic() - started)
        sleep(TRANSIENT_RETRY_SECONDS)
    raise AssertionError("unreachable")


def _encode(states: Mapping[str, Any]) -> dict[str, bytes]:
    return {key: state.model_dump_json().encode() for key, state in states.items()}


def station_ids(repository: Any, ids: Iterable[str]) -> set[str]:
    """catalog의 측정소 위치(공개 /resolve 기준점 규칙). W1에는 이 표지가 없다."""
    wanted = list(dict.fromkeys(ids))
    out: set[str] = set()
    for start in range(0, len(wanted), 1000):
        for row in repository.get_locations_by_ids(wanted[start:start + 1000]):
            if is_station(row.metadata):
                out.add(row.location_id)
    return out


def build_dataset_items(
    dataset: DetailDataset, items: Iterable[Mapping[str, Any]], *,
    stations: set[str] | None = None,
) -> tuple[dict[str, bytes], dict[str, dict[str, tuple[float, float]]] | None, int]:
    """export 행 → ``(값, GEO 키별 좌표, 중복 수)``."""
    if dataset is DATASET_LOCATIONS:
        states = {}
        geo: dict[str, dict[str, tuple[float, float]]] = {"geo": {}, "geo_station": {}}
        duplicates = 0
        for item in items:
            state = location_state(item, station=str(item["location_id"]) in (stations or set()))
            if state.location_id in states:
                duplicates += 1
                continue
            states[state.location_id] = state
            if state.coord is not None:
                point = (state.coord.lon, state.coord.lat)
                geo["geo"][state.location_id] = point
                if state.station:
                    geo["geo_station"][state.location_id] = point
        return _encode(states), geo, duplicates
    grouper: Any
    if dataset is DATASET_CURRENT:
        grouper = CurrentGrouper()
    elif dataset is DATASET_DAILY:
        grouper = DailyGrouper()
    else:
        assert dataset.style is not None
        grouper = ForecastGrouper(dataset.style)
    for item in items:
        grouper.add(item)
    return _encode(grouper.states()), None, grouper.duplicates


def location_sources(
    repository: Any, settings: Any, dataset: DetailDataset, snapshot_ids: Sequence[str],
    source_collected_at: datetime | None,
) -> tuple[dict[str, bytes], timedelta | None]:
    """값을 읽은 snapshot의 위치별 원천 시각과, 묶음의 ``source_collected_at``에 적용할 상한.

    읽지 못하면 모름(빈 값과 None)이고 값 게시는 막지 않는다. 일별 요약 snapshot에는 위치별 시각이
    없어 요약을 계산한 원천의 시각을 읽는다. 승인 시각을 쓰면 요약이 멈춰도 정상으로 보인다.
    """
    from .export_artifacts import ExportArtifactError
    from .export_location_times import bundle_max_age, read_daily_times, read_snapshot_times
    from .export_source_registry import select_export_sources
    from .repository import Base

    if dataset is DATASET_LOCATIONS:
        return {}, None
    try:
        with repository.engine.connect() as connection, connection.begin():
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            if dataset is DATASET_DAILY:
                times = read_daily_times(connection, Base.metadata, select_export_sources(
                    settings.enabled_providers, resource=dataset.resource,
                ).expected)
                max_age = None
            else:
                times = read_snapshot_times(connection, Base.metadata, snapshot_ids)
                max_age = bundle_max_age(times.values(), source_collected_at)
    except (ExportArtifactError, SQLAlchemyError) as exc:
        logger.warning("weather_detail_sources_unavailable dataset=%s reason=%s",
                       dataset.name, type(exc).__name__)
        return {}, None
    found: dict[str, list[LocationSource]] = {}
    for (provider, dataset_key), source in sorted(times.items()):
        for location_id, at in source.locations.items():
            found.setdefault(location_id, []).append(LocationSource(
                provider, dataset_key, at.collected_at, at.max_age, at.revised_at,
            ))
    return {key: dump_location_sources(sources) for key, sources in found.items()}, max_age


def refresh_dataset(
    repository: Any, settings: Any, store: DetailStateStore, dataset: DetailDataset,
    *, sleep: Callable[[float], None] = time.sleep,
    stats: TraversalStats | None = None,
) -> dict[str, Any]:
    """데이터셋 하나를 다시 만든다. 결과 ``outcome``: swapped·unchanged·refused·locked·not_ready."""
    started = time.monotonic()
    report: dict[str, Any] = {"dataset": dataset.name}
    stats = stats or TraversalStats()
    try:
        traversal = traverse_export(
            repository, settings, dataset.resource, style=dataset.style, sleep=sleep,
            group_forecasts=True, stats=stats,
        )
    except ExportNotReady as exc:
        logger.info("weather_detail_not_ready dataset=%s reason=%s", dataset.name,
                    type(exc.__cause__).__name__ if exc.__cause__ else "export")
        return {**report, "outcome": "not_ready", **stats.report()}
    read_end = time.monotonic()
    stations = (
        station_ids(repository, (str(i["location_id"]) for i in traversal.items))
        if dataset is DATASET_LOCATIONS else None
    )
    if traversal.forecasts is not None:
        values = traversal.forecasts.drain_encoded()
        geo, duplicates = None, traversal.forecasts.duplicates
    else:
        values, geo, duplicates = build_dataset_items(dataset, traversal.items, stations=stations)
    sources, max_age = location_sources(
        repository, settings, dataset, traversal.snapshot_ids, traversal.source_collected_at,
    )
    encoded = time.monotonic()
    result = store.write_generation(
        dataset, values,
        source_collected_at=traversal.source_collected_at,
        source_status="stale" if traversal.source_status == "stale" else "ok",
        snapshot_ids=traversal.snapshot_ids,
        geo=geo, sources=sources, max_age=max_age,
        # 외부 예보처럼 활성 provider가 없으면 정상 0건일 수 있다. 나머지는 빈 집합이 기존 세대를
        # 지우지 않게 한다.
        allow_empty=dataset.style == "external",
    )
    return {
        **report, "outcome": result.outcome, "generation": result.generation,
        "items": result.count, "bytes": result.bytes, "pages": len(traversal.metas),
        "rows": traversal.rows, "duplicates": duplicates,
        **stats.report(), "read_seconds": round(read_end - started, 3),
        "encode_seconds": round(encoded - read_end, 3),
        "write_seconds": round(time.monotonic() - encoded, 3),
        "source_status": traversal.source_status,
        "source_collected_at": (
            traversal.source_collected_at.isoformat() if traversal.source_collected_at else None
        ),
        "retired": result.retired, "swept_keys": result.swept_keys,
        "seconds": round(time.monotonic() - started, 3),
    }


def refresh_detail_state(
    repository: Any, settings: Any, store: DetailStateStore,
    datasets: Iterable[DetailDataset], *, sleep: Callable[[float], None] = time.sleep,
    progress: Callable[[str], None] = logger.info,
) -> list[dict[str, Any]]:
    """데이터셋마다 :func:`refresh_dataset`. 하나가 실패해도 나머지는 한다.

    실패 항목은 ``outcome="failed"``와 분류·측정값만 싣는다(원문 메시지·SQL·URL은 없다).
    """
    from sqlalchemy.exc import SQLAlchemyError

    from .export_artifacts import ExportArtifactError
    from .export_collector import failure_reason

    try:
        store.retire_other_versions()
    except DetailStoreError as exc:
        return [{"dataset": d.name, "outcome": "failed", "reason": exc.failure_kind}
                for d in datasets]
    reports = []
    for dataset in datasets:
        stats = TraversalStats(progress=progress)
        if dataset.style is not None:
            progress(f"weather_detail_start dataset={dataset.name}")
        try:
            reports.append(refresh_dataset(
                repository, settings, store, dataset, sleep=sleep, stats=stats,
            ))
        except DetailStoreError as exc:
            reports.append({"dataset": dataset.name, "outcome": "failed",
                            "reason": exc.failure_kind})
        except SQLAlchemyError as exc:
            reports.append({"dataset": dataset.name, "outcome": "failed",
                            "reason": failure_reason(exc)})
        except (ExportArtifactError, OSError, ValueError) as exc:
            reports.append({"dataset": dataset.name, "outcome": "failed",
                            "reason": type(exc).__name__})
        if reports[-1]["outcome"] == "failed":
            reports[-1].update(stats.report())
        progress(
            "weather_detail_refresh "
            + " ".join(f"{key}={value}" for key, value in sorted(reports[-1].items()))
        )
    return reports
