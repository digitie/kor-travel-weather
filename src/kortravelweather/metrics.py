"""Low-cardinality Prometheus instrumentation shared by API and workers.

The weather catalog contains user-controlled identifiers (location ids, run
ids, source keys and provider URLs).  None of those values are ever labels in
this module.  Provider and dataset labels are reduced to a small catalog
allow-list so a malformed request cannot turn the metrics endpoint into an
unbounded in-memory store.
"""

from __future__ import annotations

import atexit
import glob
import os
import re
import signal
import struct
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime
from threading import Lock
from time import perf_counter
from typing import Any, Protocol

from kortravelcommon.prometheus_http import metric_method
from kortravelcommon.prometheus_multiprocess import (
    SingleFlightRegistry,
    compact_dead_multiprocess_files,
    multiprocess_read_lock,
    valid_metric_key,
)
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    multiprocess,
    start_http_server,
)
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.mmap_dict import MmapedDict
from prometheus_client.multiprocess import MultiProcessCollector

from kortravelcommon.failure_cause import CAUSE_NONE
from kortravelcommon.sync_freshness import (
    ScheduledDataset,
    SyncFreshness,
    last_alive_age_seconds,
    skipping_reason,
)

from kortravelweather.sync_catalog import SKIP_REASONS, WEATHER_CAUSES

_MULTIPROCESS_DIR = os.getenv("PROMETHEUS_MULTIPROC_DIR", "").strip()
_LIVE_GAUGE_FILE = re.compile(
    r"^gauge_live(?:min|max|sum|mostrecent|all)_(?P<pid>[0-9]+)\.db$"
)
_PROCESS_FILE = re.compile(r"^(?:counter|histogram|summary)_(?P<pid>[0-9]+)\.db$")
_GAUGE_FILE = re.compile(r"^gauge_[^_]+_(?P<pid>[0-9]+)\.db$")
_KNOWN_PROCESS_FILE = re.compile(r"^(?:counter|histogram|summary|gauge)_.+\.db$")
# 한 preflight 안에서만 정상 raw key를 보존한다. 상한 초과는 원 검증으로 돌아간다.
_VALIDATED_KEYS_MAX_ENTRIES = 4096
_VALIDATED_KEYS_MAX_CHARS = 256 * 1024
_MALFORMED_FILE_ERRORS = (
    OSError,
    OverflowError,
    RuntimeError,
    ValueError,
    UnicodeError,
    struct.error,
)


#: 읽기 preflight와 압축이 같은 규칙을 쓴다(압축이 받아들인 key를 scrape가 거절하면 archive 전체가
#: 조용히 사라진다).
_valid_metric_key = valid_metric_key


def cleanup_dead_multiprocess_gauges() -> int:
    """Remove live-gauge files whose writer process no longer exists.

    ``atexit``/signal hooks cannot run after SIGKILL or an OOM kill.  The
    multiprocess collector would otherwise keep those samples forever.  A
    scrape-time liveness check is safe because only the live gauge files are
    touched and files owned by a still-running PID are left alone.
    """
    if not _MULTIPROCESS_DIR:
        return 0
    removed = 0
    try:
        entries = list(os.scandir(_MULTIPROCESS_DIR))
    except OSError:
        return 0
    for entry in entries:
        match = _LIVE_GAUGE_FILE.fullmatch(entry.name)
        if match is None:
            continue
        try:
            pid = int(match.group("pid"))
        except ValueError:
            # A corrupted filename must not make the scrape endpoint fail.
            with suppress(FileNotFoundError, OSError):
                os.unlink(entry.path)
                removed += 1
            continue
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            with suppress(FileNotFoundError, OSError):
                os.unlink(entry.path)
                removed += 1
        except OverflowError:
            # The value cannot be a PID on this host.  Remove the invalid
            # file so the collector does not try to parse it below.
            with suppress(FileNotFoundError, OSError):
                os.unlink(entry.path)
                removed += 1
            continue
        except (PermissionError, OSError):
            # A permission error means the process may still be alive.  Do
            # not delete a gauge we cannot positively identify as stale.
            continue
    return removed


def _readable_multiprocess_files(path: str) -> list[str]:
    """Return collector files while isolating malformed mmap files.

    ``prometheus_client`` raises while parsing a truncated mmap file.  A
    worker can be killed while any metric file is being initialized, so a
    single bad file must not turn every scrape into a 500.  Valid files are
    handed to the upstream merge implementation unchanged; malformed files
    are skipped for this scrape and removed when their writer is not alive.
    """
    files = glob.glob(os.path.join(path, "*.db"))
    readable: list[str] = []
    validated_keys: set[str] = set()
    validated_key_chars = 0
    # prometheus_client의 mmap 판독기에는 타입 표기가 없다.
    read_values: Callable[[str], Iterable[tuple[str, float, float, int]]] = (
        MmapedDict.read_all_values_from_file
    )
    for filename in files:
        basename = os.path.basename(filename)
        gauge_match = _GAUGE_FILE.fullmatch(basename)
        if basename.startswith("gauge_") and gauge_match is None:
            # The upstream collector indexes gauge_<mode>_<pid>.db by
            # position, so a valid payload with a malformed filename would
            # otherwise raise IndexError and fail the whole scrape.
            with suppress(FileNotFoundError, OSError):
                os.unlink(filename)
            continue
        try:
            # The parser is lazy, so consume it to validate every mmap entry.
            for key, _, _, _ in read_values(filename):
                # ``MultiProcessCollector`` decodes this JSON later.  Decode
                # it during preflight so one torn key cannot blank a scrape.
                if not isinstance(key, str) or key not in validated_keys:
                    if not _valid_metric_key(key):
                        raise ValueError("invalid multiprocess metric key")
                    if (
                        isinstance(key, str)
                        and len(validated_keys) < _VALIDATED_KEYS_MAX_ENTRIES
                        and len(key) <= _VALIDATED_KEYS_MAX_CHARS - validated_key_chars
                    ):
                        validated_keys.add(key)
                        validated_key_chars += len(key)
        except FileNotFoundError:
            continue
        except _MALFORMED_FILE_ERRORS:
            match = gauge_match or _PROCESS_FILE.fullmatch(basename)
            try:
                pid = int(match.group("pid")) if match else -1
            except (ValueError, OverflowError):
                pid = -1
            if pid < 0:
                with suppress(FileNotFoundError, OSError):
                    os.unlink(filename)
            else:
                try:
                    os.kill(pid, 0)
                except (ProcessLookupError, OverflowError):
                    with suppress(FileNotFoundError, OSError):
                        os.unlink(filename)
                except (PermissionError, OSError):
                    pass
            if _KNOWN_PROCESS_FILE.fullmatch(basename) is None:
                with suppress(FileNotFoundError, OSError):
                    os.unlink(filename)
            # Keep this scrape healthy even if a live writer is still active.
            continue
        readable.append(filename)
    return readable


class _CleaningMultiProcessCollector(MultiProcessCollector):
    """Run dead-worker cleanup before the built-in collector reads files."""

    def describe(self) -> list[object]:
        # ``CollectorRegistry(auto_describe=True)``는 describe가 없는 collector를 등록할 때
        # ``collect()``를 한 번 불러 이름을 얻는다. 그러면 이 모듈을 import하는 모든 프로세스 —
        # Dagster run worker 하나하나 — 가 multiprocess 디렉터리 전체를 병합했다(2026-12-11 odroid,
        # 파일 4,604개에서 import 한 번 CPU 8초). 이름 충돌을 검사할 series가 없으니 빈 목록이다.
        return []

    def collect(self) -> Iterator[object]:
        cleanup_dead_multiprocess_gauges()
        # 끝난 run worker의 counter·histogram 파일을 archive 하나로 접는다. 접지 않으면
        # scrape가 읽는 파일 수가 run 수만큼 늘어 수집이 scrape 간격보다 길어진다
        # (kortravelcommon.prometheus_multiprocess 설명).
        try:
            compact_dead_multiprocess_files(
                self._path,
                on_skip=lambda reason: observe_metric_error("multiprocess_compaction_skip"),
            )
        except Exception:
            observe_metric_error("multiprocess_compaction")
        # 압축(배타 잠금)의 archive 교체와 원본 삭제 사이를 읽으면 같은 값을 두 번 센다. 나열·병합을
        # 공유 잠금 안에서 끝내고 결과만 내보낸다.
        with multiprocess_read_lock(self._path):
            files = _readable_multiprocess_files(self._path)
            merge: Callable[[list[str]], Iterable[object]] = self.merge
            try:
                families = list(merge(files))
            except _MALFORMED_FILE_ERRORS:
                # A writer may race the validation pass.  Retry with a fresh file
                # list; if it is still malformed, return an empty scrape rather
                # than propagating parser errors as HTTP 500.
                try:
                    families = list(merge(_readable_multiprocess_files(self._path)))
                except _MALFORMED_FILE_ERRORS:
                    families = []
        yield from families


def _registries() -> tuple[CollectorRegistry, CollectorRegistry]:
    """Build scrape/instrumentation registries with Dagster multiprocess support."""
    multiprocess_dir = _MULTIPROCESS_DIR
    if not multiprocess_dir:
        registry = CollectorRegistry(auto_describe=True)
        return registry, registry
    if not os.path.isdir(multiprocess_dir):
        raise RuntimeError(
            "PROMETHEUS_MULTIPROC_DIR가 존재하는 디렉터리를 가리켜야 합니다."
        )
    cleanup_dead_multiprocess_gauges()
    scrape_registry = CollectorRegistry(auto_describe=True)
    register: Callable[[CollectorRegistry, str], _CleaningMultiProcessCollector] = (
        _CleaningMultiProcessCollector
    )
    register(scrape_registry, multiprocess_dir)
    instrumentation_registry = CollectorRegistry(auto_describe=True)
    return scrape_registry, instrumentation_registry


REGISTRY, _INSTRUMENTATION_REGISTRY = _registries()


def _cleanup_multiprocess_gauges() -> None:
    """Remove this process's live gauges during normal worker shutdown."""
    if _MULTIPROCESS_DIR:
        with suppress(Exception):
            mark_dead: Callable[[int], None] = multiprocess.mark_process_dead
            mark_dead(os.getpid())


if _MULTIPROCESS_DIR:
    atexit.register(_cleanup_multiprocess_gauges)

    _previous_signal_handlers: dict[int, object] = {}

    def _cleanup_on_signal(signum: int, frame: object) -> None:
        _cleanup_multiprocess_gauges()
        previous = _previous_signal_handlers.get(signum, signal.SIG_DFL)
        if previous is signal.SIG_IGN:
            return
        if callable(previous):
            previous(signum, frame)
            return
        if signum == signal.SIGINT:
            raise KeyboardInterrupt
        raise SystemExit(128 + signum)

    for _signal_number in (signal.SIGTERM, signal.SIGINT):
        try:
            _previous_signal_handlers[_signal_number] = signal.getsignal(_signal_number)
            signal.signal(_signal_number, _cleanup_on_signal)
        except (OSError, RuntimeError, ValueError):
            # Worker imports can occur outside the main thread.  Normal
            # atexit cleanup still applies in that case.
            pass

HTTP_REQUESTS = Counter(
    "ktw_http_requests_total",
    "HTTP requests observed by the weather API.",
    ("method", "route", "status_class"),
    registry=_INSTRUMENTATION_REGISTRY,
)
HTTP_DURATION = Histogram(
    "ktw_http_request_duration_seconds",
    "HTTP request duration in seconds.",
    ("method", "route"),
    buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 1200),
    registry=_INSTRUMENTATION_REGISTRY,
)
READ_STAGE_DURATION = Histogram(
    "ktw_read_stage_duration_seconds",
    "Bounded read stages; nested timings must not be summed as wall time.",
    ("resource", "page", "stage", "outcome"),
    buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 1200),
    registry=_INSTRUMENTATION_REGISTRY,
)
#: API 시작 warmup 단계별 소요 시간. 프로세스 기동마다 단계당 한 번만 관측한다.
API_PREWARM_STEP_DURATION = Histogram(
    "ktw_api_prewarm_step_duration_seconds",
    "One-time API startup warmup step duration by step and outcome (ok, failed, skipped).",
    ("step", "outcome"),
    buckets=(.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30),
    registry=_INSTRUMENTATION_REGISTRY,
)

#: current 첫 페이지의 사전 구성 판정(응답 header ``x-export-prebuilt``와 같은 값)과 사전 구성
#: 본문을 쓴 페이지 수. 적중률은 ``hit`` / 전체 판정이다(호출 검토 A3, export_prebuilt).
EXPORT_PREBUILT_DECISIONS = Counter(
    "ktw_export_prebuilt_decisions_total",
    "Prebuilt current first-page decisions by outcome (hit, none, changed, selection, ...).",
    ("outcome",), registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_PREBUILT_PAGES = Counter(
    "ktw_export_prebuilt_pages_total",
    "Current export pages whose body came from a prebuilt page (first or cursor).",
    ("page",), registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_DATABASE_PAYLOAD_READS = Counter(
    "ktw_export_database_payload_reads_total", "Actual database payload SELECT calls.",
    ("mode",), registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_DATABASE_PAYLOAD_CHUNKS = Counter(
    "ktw_export_database_payload_chunks_total", "Actual payload rows fetched before validation.",
    ("mode",), registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_DATABASE_PAYLOAD_BYTES = Counter(
    "ktw_export_database_payload_bytes_total", "Actual canonical payload bytes fetched.",
    ("mode",), registry=_INSTRUMENTATION_REGISTRY,
)

HTTP_IN_FLIGHT = Gauge(
    "ktw_http_requests_in_flight",
    "HTTP requests currently being processed.",
    ("method",),
    multiprocess_mode="livesum",
    registry=_INSTRUMENTATION_REGISTRY,
)

OPS_CALL_RECORDS_DROPPED = Counter(
    "ktw_ops_call_records_dropped_total",
    "Provider call records discarded by the operational telemetry queue.",
    ("process",),
    registry=_INSTRUMENTATION_REGISTRY,
)

PROVIDER_REQUESTS = Counter(
    "ktw_provider_requests_total",
    "Logical provider requests performed by a sync worker.",
    ("provider", "dataset", "outcome"),
    registry=_INSTRUMENTATION_REGISTRY,
)
#: 원천 응답 형식 변경(schema drift) 감지 횟수. 응답 하나에서 선언 필드가 모든 행에서 키째 사라졌을
#: 때 1 증가한다 — 그 응답이 실패로 격리됐든, run을 실패시켰든, warn 모드라 게시됐든 같다.
PROVIDER_SCHEMA_DRIFT = Counter(
    "ktw_provider_schema_drift_total",
    "Provider responses whose declared fields vanished from every row (schema drift).",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_GUARD_HOLD = Histogram(
    "ktw_export_guard_exclusive_hold_seconds",
    "Exclusive export artifact guard hold time by holder.",
    ("holder",),
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0),
    registry=_INSTRUMENTATION_REGISTRY,
)

PROVIDER_DURATION = Histogram(
    "ktw_provider_request_duration_seconds",
    "Provider request duration in seconds.",
    ("provider", "dataset"),
    buckets=(0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0),
    registry=_INSTRUMENTATION_REGISTRY,
)

ALERT_CLEANUP_FAILURES = Counter(
    "ktw_alert_cleanup_failures_total",
    "Deferred alert run terminalization or client cleanup failures.",
    ("stage",),
    registry=_INSTRUMENTATION_REGISTRY,
)

#: 특보 발표 관측 수집이 한 응답 안에서 정리한 원천 행. merged는 모든 필드가 같은 반복 행
#: (하나만 게시), quarantined는 같은 event_id에 내용이 다른 행(게시하지 않고 원천 기록에 격리).
ALERT_ROWS_RECONCILED = Counter(
    "ktw_alert_rows_reconciled_total",
    "Alert event source rows merged as exact duplicates or quarantined as conflicting.",
    ("outcome",),
    registry=_INSTRUMENTATION_REGISTRY,
)
#: 특보 발표 관측 schedule의 연속 실패 차단기. 같은 오류 코드로 연속 실패한 실행 수와,
#: 그 수가 문턱을 넘어 tick을 건너뛰는(간격을 늘린) 상태인지. schedule 평가 때 갱신한다.
ALERT_COLLECTION_FAILURE_STREAK = Gauge(
    "ktw_alert_collection_failure_streak",
    "Consecutive regional alert event runs that failed with the same error code.",
    multiprocess_mode="livemax",
    registry=_INSTRUMENTATION_REGISTRY,
)
ALERT_COLLECTION_BREAKER_OPEN = Gauge(
    "ktw_alert_collection_breaker_open",
    "1 while the regional alert event schedule backs off after repeated identical failures.",
    multiprocess_mode="livemax",
    registry=_INSTRUMENTATION_REGISTRY,
)

SYNC_STARTED = Counter(
    "ktw_sync_runs_started_total",
    "Weather sync runs successfully opened.",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_FINISHED = Counter(
    "ktw_sync_runs_finished_total",
    "Weather sync runs terminalized by status.",
    ("provider", "dataset", "status"),
    registry=_INSTRUMENTATION_REGISTRY,
)
#: Starts that found a live run of the same provider/dataset and ended as a
#: skip.  Not a failure and not in ``ktw_sync_runs_finished_total``: the live
#: run is doing the work.  A steady rate means runs outlast their schedule.
SYNC_OVERLAP_SKIPPED = Counter(
    "ktw_sync_runs_overlap_skipped_total",
    "Weather sync starts skipped because a live run of the same dataset was in progress.",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_ACTIVE = Gauge(
    "ktw_sync_runs_active",
    "Currently running weather sync runs.",
    ("provider", "dataset"),
    multiprocess_mode="livesum",
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_REQUESTS = Counter(
    "ktw_sync_requests_total",
    "Provider requests attributed to completed sync runs.",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_SOURCES = Counter(
    "ktw_sync_source_records_total",
    "Immutable source records published by completed sync runs.",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_VALUES = Counter(
    "ktw_sync_values_total",
    "Normalized weather facts published by completed sync runs.",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_LOCATIONS_SKIPPED = Counter(
    "ktw_sync_locations_skipped_total",
    "Locations a sync run left to its next run because another writer held them.",
    ("provider", "dataset"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_VALUES_SKIPPED = Counter(
    "ktw_sync_values_skipped_total",
    "Provider values a sync run dropped: reason=missing (KMA Missing sentinel) "
    "or invalid (out of range / non-finite).",
    ("provider", "dataset", "reason"),
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_STALE_RECOVERED = Counter(
    "ktw_sync_stale_recovered_total",
    "Running sync rows recovered after a worker interruption.",
    registry=_INSTRUMENTATION_REGISTRY,
)
SYNC_RECOVERY_STALLED = Gauge(
    "ktw_sync_recovery_stalled",
    "1 after the weather_sync_recovery sensor raised a stall alert, until its next clean tick.",
    multiprocess_mode="livemax",
    registry=_INSTRUMENTATION_REGISTRY,
)
HISTORY_PURGED_VALUES = Counter(
    "ktw_history_purged_values_total",
    "Weather facts deleted by the retention purge.",
    registry=_INSTRUMENTATION_REGISTRY,
)
HISTORY_PURGED_SOURCES = Counter(
    "ktw_history_purged_sources_total",
    "Source records deleted by the retention purge.",
    registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_ARTIFACT_CACHE = Counter(
    "ktw_export_artifact_decode_cache_total",
    "Decoded export artifact cache lookups (hit: same file identity, no read/hash; "
    "miss: read+hash+decode; evict: entries dropped for the size bound).",
    ("outcome",),
    registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_GC_DELETED_FILES = Counter(
    "ktw_export_artifact_gc_deleted_files_total",
    "Unreferenced export artifact files deleted by the publisher GC.",
    registry=_INSTRUMENTATION_REGISTRY,
)
EXPORT_GC_DELETED_BYTES = Counter(
    "ktw_export_artifact_gc_deleted_bytes_total",
    "Bytes of unreferenced export artifact files deleted by the publisher GC.",
    registry=_INSTRUMENTATION_REGISTRY,
)
# 정리 job(``weather_export_maintenance_job``)은 run이 끝나면 사라지는 run worker에서 돈다.
# live 모드 gauge는 그 process가 끝나면 scrape에서 빠지므로, 끝난 process의 값도 가장 최근
# 기록으로 남는 mostrecent를 쓴다. 이 모드의 파일은 process가 끝나도 지우지 않으므로, import만
# 하는 모든 process가 파일을 남기지 않도록 처음 기록할 때 만든다.
_EXPORT_GC_RECLAIMABLE_BYTES: Gauge | None = None
_EXPORT_GC_RECLAIMABLE_LOCK = Lock()


def _export_gc_reclaimable_bytes() -> Gauge:
    global _EXPORT_GC_RECLAIMABLE_BYTES
    with _EXPORT_GC_RECLAIMABLE_LOCK:
        if _EXPORT_GC_RECLAIMABLE_BYTES is None:
            _EXPORT_GC_RECLAIMABLE_BYTES = Gauge(
                "ktw_export_artifact_gc_reclaimable_bytes",
                "Bytes the last export maintenance GC run found unreferenced and past the "
                "grace period that are still stored (all of them in dry_run, the undeleted "
                "rest in delete mode).",
                multiprocess_mode="mostrecent",
                registry=_INSTRUMENTATION_REGISTRY,
            )
        return _EXPORT_GC_RECLAIMABLE_BYTES
METRIC_ERRORS = Counter(
    "ktw_metrics_errors_total",
    "Instrumentation errors swallowed to keep the data path healthy.",
    ("operation",),
    registry=_INSTRUMENTATION_REGISTRY,
)
METRICS_SERVER_UP = Gauge(
    "ktw_metrics_server_up",
    "Whether this process successfully bound its worker metrics listener.",
    multiprocess_mode="livemax",
    registry=_INSTRUMENTATION_REGISTRY,
)
METRICS_SERVER_BIND_FAILURES = Counter(
    "ktw_metrics_server_bind_failures_total",
    "Metrics listener bind conflicts or failures.",
    registry=_INSTRUMENTATION_REGISTRY,
)

_KNOWN_PROVIDERS = frozenset(
    {
        "python-kma-api",
        "python-airkorea-api",
        "weatherapi",
        "openweathermap",
        "open_meteo",
        "visual_crossing",
        "tomorrow_io",
        "weatherbit",
        "weatherstack",
        "accuweather",
        "wttr_in",
        # The nationwide observation networks.  Before these were listed every
        # one of them reported as provider="other", so no rule could say which
        # network failed or was blocked.
        "python-khoa-api",
        "python-krforest-api",
        "python-krex-api",
    }
)
_KNOWN_DATASETS = frozenset(
    {
        "kma_weather_bundle",
        "kma_ultra_short_nowcast",
        "kma_ultra_short_forecast",
        "kma_short_forecast",
        "kma_mid_forecast",
        "kma_weather_alerts",
        "kma_regional_alert_events",
        "airkorea_station_catalog",
        "airkorea_measurement",
        "airkorea_realtime_measurement",
        "weatherapi_current",
        "weatherapi_forecast",
        "openweathermap_current",
        "openweathermap_forecast",
        "open_meteo_current",
        "open_meteo_forecast",
        "visual_crossing_timeline",
        "tomorrow_io_realtime",
        "tomorrow_io_forecast",
        "weatherbit_current",
        "weatherbit_forecast",
        "weatherstack_current",
        "accuweather_current",
        "accuweather_forecast",
        "wttr_in_current",
        "wttr_in_forecast",
        "khoa_beach_index",
        "krforest_mountain_weather",
        "krforest_dust",
        "krex_restarea_weather",
    }
)
_SAFE_LABEL = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_FIXED_ROUTES = frozenset(
    {
        "/health",
        "/version",
        "/metrics",
        "/v1/service/exports/current",
        "/v1/service/exports/locations",
        "/v1/service/exports/forecasts",
        "/v1/service/exports/daily-summaries",
        "/v1/weather/locations",
        "/v1/weather/alert-events",
        "/v1/weather/nearby",
        "/v1/weather/resolve",
        "/v1/weather/markers",
        "/v1/admin/locations",
        "/v1/admin/providers",
        "/v1/admin/provider-credentials",
        "/v1/admin/session-revocations/revoke",
        "/v1/admin/session-revocations/check",
        "/v1/admin/login-rate-limit/check",
        "/v1/admin/login-rate-limit/failure",
        "/v1/admin/login-rate-limit/success",
        "/v1/admin/sync-runs",
    }
)
_state_lock = Lock()
_active_sync_counts: dict[tuple[str, str], int] = {}


def _label(value: object, known: frozenset[str]) -> str:
    """Return a bounded catalog label; never expose arbitrary identifiers."""
    text = str(value).strip().lower()
    return text if text in known and _SAFE_LABEL.fullmatch(text) else "other"


def provider_label(provider: object) -> str:
    return _label(provider, _KNOWN_PROVIDERS)


def dataset_label(dataset: object) -> str:
    return _label(dataset, _KNOWN_DATASETS)


def route_label(route: object) -> str:
    """Use a registered route template and collapse arbitrary paths."""
    text = str(route) if route else "unmatched"
    if len(text) > 160 or not text.startswith("/"):
        return "unmatched"
    # Starlette supplies templates (``{location_id}``) after routing.  A raw
    # path with no template is only safe for a small fixed system endpoint.
    if "{" not in text and text not in _FIXED_ROUTES:
        return "unmatched"
    return text


def status_class(status_code: int) -> str:
    return f"{status_code // 100}xx" if 100 <= status_code <= 599 else "other"


def note_ops_call_records_dropped(process: str, count: int) -> None:
    _safe("ops_call_records_dropped", lambda: OPS_CALL_RECORDS_DROPPED.labels(process).inc(count))


def _safe(operation: str, callback: Callable[[], None]) -> None:
    try:
        callback()
    except Exception:
        # Metrics must never turn a successful ingest/API response into a
        # failed request.  Keep a bounded diagnostic counter for operators.
        with suppress(Exception):
            METRIC_ERRORS.labels(operation=operation).inc()


def observe_metric_error(operation: str) -> None:
    """Count an instrumentation failure that was swallowed (see ``_safe``)."""
    with suppress(Exception):
        METRIC_ERRORS.labels(operation=operation).inc()


def observe_alert_cleanup_failure(stage: str) -> None:
    safe_stage = stage if stage in {"terminalize", "client_close"} else "other"
    _safe("alert_cleanup", lambda: ALERT_CLEANUP_FAILURES.labels(stage=safe_stage).inc())


def observe_http_request(
    *, method: str, route: object, status_code: int, duration_seconds: float
) -> None:
    safe_method = metric_method(str(method))
    safe_route = route_label(route)
    def observe() -> None:
        HTTP_REQUESTS.labels(
            method=safe_method,
            route=safe_route,
            status_class=status_class(status_code),
        ).inc()
        HTTP_DURATION.labels(method=safe_method, route=safe_route).observe(
            max(0.0, duration_seconds)
        )

    _safe("http", observe)


def observe_export_artifact_cache(outcome: str, count: int = 1) -> None:
    safe = outcome if outcome in {"hit", "miss", "evict"} else "other"
    _safe("export_artifact_cache",
          lambda: EXPORT_ARTIFACT_CACHE.labels(outcome=safe).inc(max(0, count)))


def observe_export_guard_hold(holder: str, seconds: float) -> None:
    def observe() -> None:
        EXPORT_GUARD_HOLD.labels(holder=holder).observe(max(0.0, seconds))

    _safe("export_guard", observe)


def change_http_in_flight(method: str, delta: float) -> None:
    safe_method = metric_method(str(method))
    _safe("http_in_flight", lambda: HTTP_IN_FLIGHT.labels(method=safe_method).inc(delta))


#: ``blocked``: the provider's edge refused the request before it reached the
#: API (a WAF page, not an API error).  Still a failed request and a failed
#: step; the separate outcome only says which kind of failure it was.
PROVIDER_OUTCOMES = ("success", "error", "blocked")


def observe_provider_request(
    provider: object, dataset: object, *, outcome: str, duration_seconds: float
) -> None:
    safe_provider = provider_label(provider)
    safe_dataset = dataset_label(dataset)
    safe_outcome = outcome if outcome in PROVIDER_OUTCOMES else "error"

    def observe() -> None:
        PROVIDER_REQUESTS.labels(
            provider=safe_provider, dataset=safe_dataset, outcome=safe_outcome
        ).inc()
        PROVIDER_DURATION.labels(provider=safe_provider, dataset=safe_dataset).observe(
            max(0.0, duration_seconds)
        )

    _safe("provider", observe)


def observe_schema_drift(provider: object, dataset: object) -> None:
    safe_provider, safe_dataset = provider_label(provider), dataset_label(dataset)
    _safe(
        "schema_drift",
        lambda: PROVIDER_SCHEMA_DRIFT.labels(provider=safe_provider, dataset=safe_dataset).inc(),
    )


def initialize_schema_drift(pairs: Iterable[tuple[object, object]]) -> None:
    """Export the schema drift children at 0 before the first drift.

    ``KorTravelWeatherProviderSchemaDrift`` reads ``increase()`` over 30
    minutes.  A child created by its first increment appears at 1 with no
    earlier sample, which ``increase()`` reads as no increase -- the first
    drift since a Dagster restart would never page.  Same mechanism as
    ``initialize_sync_values_skipped``.
    """
    safe = sorted(
        {(provider_label(provider), dataset_label(dataset)) for provider, dataset in pairs}
    )

    def create() -> None:
        for provider, dataset in safe:
            PROVIDER_SCHEMA_DRIFT.labels(provider=provider, dataset=dataset)

    _safe("schema_drift", create)


def observe_sync_started(provider: object, dataset: object) -> None:
    safe_provider, safe_dataset = provider_label(provider), dataset_label(dataset)

    def update() -> None:
        SYNC_STARTED.labels(provider=safe_provider, dataset=safe_dataset).inc()
        key = (safe_provider, safe_dataset)
        with _state_lock:
            current = _active_sync_counts.get(key, 0) + 1
            _active_sync_counts[key] = current
        SYNC_ACTIVE.labels(provider=safe_provider, dataset=safe_dataset).set(current)

    _safe("sync_started", update)


def observe_sync_finished(
    provider: object,
    dataset: object,
    *,
    status: str,
    requests: int = 0,
    sources: int = 0,
    values: int = 0,
) -> None:
    safe_provider, safe_dataset = provider_label(provider), dataset_label(dataset)
    safe_status = (
        status if status in {"success", "failed", "partial", "running", "cancelled"} else "other"
    )
    request_count, source_count, value_count = (
        max(0, int(requests)),
        max(0, int(sources)),
        max(0, int(values)),
    )

    def update() -> None:
        SYNC_FINISHED.labels(
            provider=safe_provider, dataset=safe_dataset, status=safe_status
        ).inc()
        key = (safe_provider, safe_dataset)
        with _state_lock:
            current = max(0, _active_sync_counts.get(key, 0) - 1)
            _active_sync_counts[key] = current
        SYNC_ACTIVE.labels(provider=safe_provider, dataset=safe_dataset).set(current)
        if request_count:
            SYNC_REQUESTS.labels(provider=safe_provider, dataset=safe_dataset).inc(request_count)
        if source_count:
            SYNC_SOURCES.labels(provider=safe_provider, dataset=safe_dataset).inc(source_count)
        if value_count:
            SYNC_VALUES.labels(provider=safe_provider, dataset=safe_dataset).inc(value_count)

    _safe("sync_finished", update)


def observe_sync_overlap_skipped(provider: object, dataset: object) -> None:
    safe_provider, safe_dataset = provider_label(provider), dataset_label(dataset)
    _safe(
        "sync_overlap_skipped",
        lambda: SYNC_OVERLAP_SKIPPED.labels(provider=safe_provider, dataset=safe_dataset).inc(),
    )


def observe_sync_locations_skipped(provider: object, dataset: object, count: int) -> None:
    if count > 0:
        safe_provider, safe_dataset = provider_label(provider), dataset_label(dataset)
        _safe(
            "sync_locations_skipped",
            lambda: SYNC_LOCATIONS_SKIPPED.labels(
                provider=safe_provider, dataset=safe_dataset
            ).inc(count),
        )


SYNC_VALUES_SKIPPED_REASONS = ("missing", "invalid", "other")


def initialize_sync_values_skipped(provider: object, datasets: Iterable[object]) -> None:
    """Export every skip child at 0 before the first skip.

    The alert rules compare the counter with its value an hour (3h30m) ago.
    A child created by its first increment has no earlier value, so that
    first increment would never page.  Under ``PROMETHEUS_MULTIPROC_DIR`` the
    child's 0 is written to this process's counter file, so the scrape
    listener exports it too.
    """
    safe_provider = provider_label(provider)
    safe_datasets = sorted({dataset_label(dataset) for dataset in datasets})

    def create() -> None:
        for dataset in safe_datasets:
            for reason in SYNC_VALUES_SKIPPED_REASONS:
                SYNC_VALUES_SKIPPED.labels(provider=safe_provider, dataset=dataset, reason=reason)

    _safe("sync_values_skipped", create)


def observe_sync_values_skipped(
    provider: object, dataset: object, reason: object, count: int
) -> None:
    if count > 0:
        safe_provider, safe_dataset = provider_label(provider), dataset_label(dataset)
        safe_reason = reason if reason in SYNC_VALUES_SKIPPED_REASONS[:2] else "other"
        _safe(
            "sync_values_skipped",
            lambda: SYNC_VALUES_SKIPPED.labels(
                provider=safe_provider, dataset=safe_dataset, reason=safe_reason
            ).inc(count),
        )


def observe_stale_recovered(count: int) -> None:
    if count > 0:
        _safe("sync_stale", lambda: SYNC_STALE_RECOVERED.inc(max(0, count)))


def set_sync_recovery_stalled(stalled: bool) -> None:
    _safe("sync_recovery_stalled", lambda: SYNC_RECOVERY_STALLED.set(1 if stalled else 0))


def observe_alert_rows_reconciled(*, merged: int, quarantined: int) -> None:
    def update() -> None:
        if merged > 0:
            ALERT_ROWS_RECONCILED.labels(outcome="merged").inc(merged)
        if quarantined > 0:
            ALERT_ROWS_RECONCILED.labels(outcome="quarantined").inc(quarantined)

    if merged > 0 or quarantined > 0:
        _safe("alert_rows_reconciled", update)


def set_alert_collection_breaker(*, streak: int, open_: bool) -> None:
    def update() -> None:
        ALERT_COLLECTION_FAILURE_STREAK.set(max(0, streak))
        ALERT_COLLECTION_BREAKER_OPEN.set(1 if open_ else 0)

    _safe("alert_collection_breaker", update)


def observe_history_purged(values: int, sources: int) -> None:
    def update() -> None:
        if values > 0:
            HISTORY_PURGED_VALUES.inc(values)
        if sources > 0:
            HISTORY_PURGED_SOURCES.inc(sources)

    if values > 0 or sources > 0:
        _safe("history_purged", update)


def observe_export_artifact_gc(report: Mapping[str, Any]) -> None:
    """정리 job GC 한 run의 합계. reclaimable은 대상 중 아직 저장소에 남은 byte다."""

    def update() -> None:
        deleted, size = int(report.get("deleted", 0)), int(report.get("deleted_bytes", 0))
        remaining = int(report.get("eligible_bytes", 0)) - size
        _export_gc_reclaimable_bytes().set(max(0, remaining))
        if deleted > 0:
            EXPORT_GC_DELETED_FILES.inc(deleted)
        if size > 0:
            EXPORT_GC_DELETED_BYTES.inc(size)

    _safe("export_artifact_gc", update)


FORWARD_PARTITION_DAYS_METRIC = "ktw_forward_partition_days"


def forward_partition_days_exposition(days: int | None) -> bytes:
    """One scrape's ``ktw_forward_partition_days`` sample, for the API only.

    Deliberately not a ``Gauge`` on the shared registry.  Every process that
    imports this module exports a registered unlabelled gauge -- at 0 until
    something sets it -- and in multiprocess mode even a gauge on a private
    registry is written to the shared value files.  The Dagster code-server
    imports this module but never computes the value, so it exported 0, which
    an alert on ``<= 3`` reads as "the window has run out".  A collector-built
    family is serialised here and nowhere else: only the scrape that computed
    the value carries it.  ``-1`` means no dated partition exists.
    """
    registry = CollectorRegistry(auto_describe=False)
    value = -1 if days is None else days

    class _ForwardPartitionDays:
        def collect(self) -> Iterator[GaugeMetricFamily]:
            yield GaugeMetricFamily(
                FORWARD_PARTITION_DAYS_METRIC,
                "Whole days of dated weather_values partitions ahead of today (-1: none).",
                value=value,
            )

    registry.register(_ForwardPartitionDays())
    return generate_latest(registry)


OLDEST_PARTITION_AGE_METRIC = "ktw_oldest_partition_age_days"


def oldest_partition_age_exposition(days: int | None) -> bytes:
    """One scrape's ``ktw_oldest_partition_age_days`` sample, for the API only.

    Retention's staleness signal: right after a nightly drop it equals the
    retention window, and it grows by one for every night nothing is dropped.
    Built per scrape like ``forward_partition_days_exposition`` and for the same
    reason (a shared-registry gauge would be exported as 0 by the code-server).
    ``-1`` means no dated partition exists.
    """
    registry = CollectorRegistry(auto_describe=False)
    value = -1 if days is None else days

    class _OldestPartitionAge:
        def collect(self) -> Iterator[GaugeMetricFamily]:
            yield GaugeMetricFamily(
                OLDEST_PARTITION_AGE_METRIC,
                "Days since the oldest dated weather_values partition's first day (-1: none).",
                value=value,
            )

    registry.register(_OldestPartitionAge())
    return generate_latest(registry)


SYNC_FAILING_METRIC = "ktw_sync_failing"
SYNC_STATE_PAIRS_METRIC = "ktw_sync_state_pairs"
_FAILING_STATUSES = frozenset({"failed", "partial"})


def sync_failing_exposition(
    states: Iterable[tuple[str, str, str, str | None]],
) -> bytes:
    """One scrape's ``ktw_sync_failing{provider,dataset,cause}``, for the API only.

    상태 gauge다: provider/dataset의 가장 최근에 끝난 run이 failed·partial이면 1, 아니면 0.
    같은 원인으로 실패가 이어지는 동안 1로 머물러 경보가 한 번 울리고 계속 켜져 있으며, 성공
    run이 끝나면 0이 되어 풀린다. ``cause``는 run 오류 앞의 닫힌 어휘 원인 라벨
    (:data:`kortravelweather.sync_catalog.WEATHER_CAUSES`, common ``failure_cause``)이라 원인이
    바뀌면 다른 series — 새 경보 — 가 된다. 라벨 없는 failed run은 ``unclassified``, partial은
    ``partial``, 정상은 ``none``이다. common 1.8.1 이전의 ``[클래스:종류]`` 서명 행은 옛 서명
    해석(``weather_legacy_cause``)으로 같은 라벨이 된다.
    run 행(DB)에서 매 scrape 계산하므로 Dagster 재시작·worker 교체와 무관하다.
    ``forward_partition_days_exposition``과 같은 이유로 공유 registry의 Gauge가 아니다.
    ``ktw_sync_state_pairs``는 읽은 provider/dataset 수로, 조회가 실패해 둘 다 빠지면
    ``absent()`` 경보가 잡는다.
    """
    merged: dict[tuple[str, str, str], int] = {}
    pairs = 0
    for provider, dataset, status, error in states:
        pairs += 1
        if status in _FAILING_STATUSES:
            cause = WEATHER_CAUSES.failing_cause(error, partial=status == "partial")
            value = 1
        else:
            cause, value = CAUSE_NONE, 0
        key = (provider_label(provider), dataset_label(dataset), cause)
        merged[key] = max(merged.get(key, 0), value)
    registry = CollectorRegistry(auto_describe=False)

    class _SyncFailing:
        def collect(self) -> Iterator[GaugeMetricFamily]:
            family = GaugeMetricFamily(
                SYNC_FAILING_METRIC,
                "1 while the latest finished sync run of a provider/dataset failed or was "
                "partial, labelled with its failure cause label; 0 after a success.",
                labels=("provider", "dataset", "cause"),
            )
            for (provider, dataset, cause), value in sorted(merged.items()):
                family.add_metric((provider, dataset, cause), value)
            yield family
            yield GaugeMetricFamily(
                SYNC_STATE_PAIRS_METRIC,
                "Provider/dataset pairs read for ktw_sync_failing in this scrape.",
                value=pairs,
            )

    registry.register(_SyncFailing())
    return generate_latest(registry)


SYNC_LAST_SUCCESS_AGE_METRIC = "ktw_sync_last_success_age_seconds"
SYNC_STALL_THRESHOLD_METRIC = "ktw_sync_stall_threshold_seconds"
SYNC_SKIPPED_METRIC = "ktw_sync_skipped"


def sync_freshness_exposition(
    scheduled: Iterable[ScheduledDataset],
    rows: Iterable[SyncFreshness],
    *,
    now: datetime,
    window_start: datetime,
    observed_since: datetime,
) -> bytes:
    """One scrape's ``ktw_sync_last_success_age_seconds``·``ktw_sync_stall_threshold_seconds``.

    ``scheduled``는 켜진 정규 수집(``SCHEDULED_DATASETS`` 중 켜진 provider —
    :func:`kortravelcommon.sync_freshness.scheduled_datasets`),
    ``rows``는 그 pair들의 원천(``WeatherRepository.sync_state_snapshot``)이다. 나이는 마지막으로
    살아 있던 때 — ``success``·``partial`` run 시작 또는 의도된 건너뜀 — 뒤 지난 초다. 그 시각이
    ``window_start``보다 오래됐거나 없으면 "켠 시각"부터 센다
    (:func:`kortravelcommon.sync_freshness.stalled_since`).
    임계 gauge는 표의 값을 그대로 싣는다 — 경보 규칙은 둘을 비교만 하고 숫자를 갖지 않는다.
    ``sync_failing_exposition``과 같은 이유로 공유 registry의 Gauge가 아니다.

    ``ktw_sync_skipped{provider,dataset,reason}``: 마지막 생존 신호가 의도된 건너뜀이면 1(reason은
    ``credential_missing``·``mid_targets_missing``), 아니면 0(``reason="none"``). 정지 경보는
    건너뜀을 살아 있음으로 세므로, 운영 key를 잃어 run 없이 건너뛰는 상태가 조용하지 않게 따로
    낸다.
    """
    found = {(row.provider, row.dataset): row for row in rows}
    skipped: dict[tuple[str, str, str], int] = {}
    ages: dict[tuple[str, str], float] = {}
    thresholds: dict[tuple[str, str], float] = {}
    for entry in scheduled:
        row = found.get((entry.provider, entry.dataset))
        age_seconds = last_alive_age_seconds(
            row, now=now, window_start=window_start, observed_since=observed_since
        )
        key = (provider_label(entry.provider), dataset_label(entry.dataset))
        ages[key] = max(ages.get(key, 0.0), age_seconds)
        thresholds[key] = float(entry.stall_threshold_seconds)
        reason = skipping_reason(row, reasons=SKIP_REASONS)
        skip_key = (*key, reason or "none")
        skipped[skip_key] = max(skipped.get(skip_key, 0), 1 if reason else 0)
    registry = CollectorRegistry(auto_describe=False)

    class _SyncFreshness:
        def collect(self) -> Iterator[GaugeMetricFamily]:
            age = GaugeMetricFamily(
                SYNC_LAST_SUCCESS_AGE_METRIC,
                "Seconds since a scheduled, enabled provider/dataset was last alive: the start "
                "of its latest success or partial sync run, or its latest intended skip "
                "(none within the window: since enable, approximated).",
                labels=("provider", "dataset"),
            )
            threshold = GaugeMetricFamily(
                SYNC_STALL_THRESHOLD_METRIC,
                "Collection stall threshold of a scheduled, enabled provider/dataset: 3x its "
                "longest regular schedule gap, at least 90 minutes.",
                labels=("provider", "dataset"),
            )
            for key in sorted(ages):
                age.add_metric(key, ages[key])
                threshold.add_metric(key, thresholds[key])
            yield age
            yield threshold
            skipping = GaugeMetricFamily(
                SYNC_SKIPPED_METRIC,
                "1 while a scheduled, enabled provider/dataset's latest sign of life is an "
                "intended skip (no run: credential_missing, mid_targets_missing); 0 otherwise.",
                labels=("provider", "dataset", "reason"),
            )
            for skip_key in sorted(skipped):
                skipping.add_metric(skip_key, skipped[skip_key])
            yield skipping

    registry.register(_SyncFreshness())
    return generate_latest(registry)


def metrics_payload() -> bytes:
    """Serialize the isolated registry for an HTTP scrape."""
    cleanup_dead_multiprocess_gauges()
    return generate_latest(REGISTRY)


def metrics_content_type() -> str:
    return CONTENT_TYPE_LATEST


_server_lock = Lock()
_server_ports: set[int] = set()
#: Dagster code server listener용. scrape 간격(30초)보다 짧게 재사용하고 Prometheus
#: ``scrape_timeout``(10초)보다 짧게 기다린다.
_SCRAPE_REGISTRY = SingleFlightRegistry(REGISTRY, max_age_seconds=10.0, wait_seconds=5.0)


def start_metrics_server(port: int, *, address: str = "0.0.0.0") -> bool:
    """Start a worker metrics listener once and expose bind failures in metrics."""
    if not 1024 <= port <= 65535:
        raise ValueError("metrics port는 1024~65535 범위여야 합니다.")
    with _server_lock:
        if port in _server_ports:
            return True
        try:
            # 요청마다 thread를 만드는 listener라, 겹친 scrape가 수집을 각자 다시 하지 않게 한다.
            start_http_server(port, addr=address, registry=_SCRAPE_REGISTRY)
        except OSError:
            _safe("metrics_server_bind", lambda: METRICS_SERVER_BIND_FAILURES.inc())
            _safe("metrics_server_state", lambda: METRICS_SERVER_UP.set(0))
            return False
        _server_ports.add(port)
        _safe("metrics_server_state", lambda: METRICS_SERVER_UP.set(1))
        return True


@contextmanager
def provider_request(
    provider: object,
    dataset: object,
    *,
    blocked: Callable[[BaseException], bool] | None = None,
) -> Iterator[None]:
    """Observe one logical provider call without changing its exception path.

    ``blocked`` lets a caller that can recognise its provider's edge refusal
    count it as ``outcome="blocked"`` instead of ``error``.  The exception is
    re-raised either way; what to do about it is the caller's decision.
    """
    started = perf_counter()
    try:
        yield
    except Exception as exc:
        outcome = "blocked" if blocked is not None and _is_blocked(blocked, exc) else "error"
        observe_provider_request(
            provider, dataset, outcome=outcome, duration_seconds=perf_counter() - started
        )
        raise
    else:
        observe_provider_request(
            provider, dataset, outcome="success", duration_seconds=perf_counter() - started
        )


def _is_blocked(blocked: Callable[[BaseException], bool], exc: BaseException) -> bool:
    # A classifier bug must not replace the provider's own exception.
    try:
        return bool(blocked(exc))
    except Exception:
        observe_metric_error("provider_blocked_classifier")
        return False


__all__ = [
    "SYNC_FAILING_METRIC",
    "SYNC_STATE_PAIRS_METRIC",
    "SYNC_LAST_SUCCESS_AGE_METRIC",
    "SYNC_STALL_THRESHOLD_METRIC",
    "SYNC_SKIPPED_METRIC",
    "sync_failing_exposition",
    "sync_freshness_exposition",
    "PROVIDER_OUTCOMES",
    "REGISTRY",
    "change_http_in_flight",
    "initialize_schema_drift",
    "initialize_sync_values_skipped",
    "metrics_content_type",
    "metrics_payload",
    "observe_alert_rows_reconciled",
    "observe_http_request",
    "observe_provider_request",
    "observe_schema_drift",
    "observe_stale_recovered",
    "observe_sync_finished",
    "observe_sync_locations_skipped",
    "observe_sync_started",
    "observe_sync_values_skipped",
    "provider_request",
    "set_alert_collection_breaker",
    "set_sync_recovery_stalled",
    "start_metrics_server",
]


def observe_read_stage(
    resource: str, page: str, stage: str, outcome: str, duration: float,
) -> None:
    resources = {"public", "current", "locations", "forecasts", "daily-summaries", "status"}
    stages = {"worker_queue", "pool_admission", "sql", "freeze", "metadata", "artifact", "render"}
    labels = (
        resource if resource in resources else "other",
        page if page in {"first", "cursor", "304", "public"} else "other",
        stage if stage in stages else "other",
        # cancelled: 요청자가 연결을 끊어 export worker가 멈췄다(499).
        outcome if outcome in {"ok", "timeout", "error", "cancelled"} else "other",
    )
    _safe("read_stage", lambda: READ_STAGE_DURATION.labels(*labels).observe(max(0, duration)))


#: 사전 구성 첫 페이지 판정 값(``export_prebuilt.prebuilt_first_page``). 밖의 값은 other.
EXPORT_PREBUILT_OUTCOMES = frozenset({
    "hit", "none", "changed", "missing", "artifacts", "selection", "error", "off",
})


def observe_export_prebuilt(outcome: str, page: str, pages: int) -> None:
    """판정이 있는 요청(``outcome``이 ``-``가 아님)만 판정으로 세고, 쓴 본문 수는 늘 더한다."""
    page = page if page in {"first", "cursor"} else "other"

    def observe() -> None:
        if outcome != "-":
            EXPORT_PREBUILT_DECISIONS.labels(
                outcome if outcome in EXPORT_PREBUILT_OUTCOMES else "other",
            ).inc()
        if pages > 0:
            EXPORT_PREBUILT_PAGES.labels(page).inc(pages)

    _safe("export_prebuilt", observe)


class _PayloadRow(Protocol):
    @property
    def payload(self) -> bytes: ...


def observe_database_payload_read(mode: str, rows: Sequence[_PayloadRow]) -> None:
    mode = mode if mode in {"single", "batch"} else "other"

    def observe() -> None:
        EXPORT_DATABASE_PAYLOAD_READS.labels(mode=mode).inc()
        EXPORT_DATABASE_PAYLOAD_CHUNKS.labels(mode=mode).inc(len(rows))
        EXPORT_DATABASE_PAYLOAD_BYTES.labels(mode=mode).inc(sum(len(row.payload) for row in rows))

    _safe("database_payload_read", observe)


#: API warmup 단계 이름(``kortravelweather_api.prewarm.STEP_NAMES``와 같다). 밖의 값은 other.
API_PREWARM_STEPS = frozenset({
    "connections", "session_check", "regions", "locations", "markers", "location_detail",
})


def observe_api_prewarm_step(step: str, outcome: str, duration: float) -> None:
    labels = (
        step if step in API_PREWARM_STEPS else "other",
        outcome if outcome in {"ok", "failed", "skipped"} else "other",
    )
    _safe(
        "api_prewarm_step",
        lambda: API_PREWARM_STEP_DURATION.labels(*labels).observe(max(0, duration)),
    )
