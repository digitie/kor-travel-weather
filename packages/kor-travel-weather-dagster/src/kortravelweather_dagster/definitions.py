"""Dagster Definitions and hourly KMA sync schedule."""

import logging
import os
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from types import MappingProxyType
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetObservation,
    DefaultScheduleStatus,
    Definitions,
    Failure,
    MetadataValue,
    asset,
)
from kma.exceptions import KmaError
from kortravelcommon.collection_load import delete_old_loads
from kortravelcommon.collection_sampler import start_collection_sampler
from kortravelcommon.dagster import RecoveryPolicy
from kortravelcommon.dagster_catch_up import (
    CATCH_UP_SUFFIX,
    CatchUpCron,
    catch_up_schedule,
    scheduled_tick,
)
from kortravelcommon.dagster_jobs import JobFactory, asset_job_resolver
from kortravelcommon.dagster_runtime import SINGLE_PROCESS_EXECUTOR
from kortravelcommon.deadline import DeadlineExceeded
from kortravelcommon.process_role import is_code_server_process
from kortravelcommon.scheduling import staggered_cron
from kortravelcommon.secrets import SecretCipher
from sqlalchemy import text

from kortravelweather.export_inventory_selection import rotation_outlives_expiry
from kortravelweather.metrics import start_metrics_server
from kortravelweather.models import kst_now
from kortravelweather.ops_telemetry import purge_operational_telemetry
from kortravelweather.providers import (
    PROVIDER_CATALOG,
    CredentialError,
    ProviderError,
    ProviderLocation,
    create_configured_provider,
    provider_spec,
    redact_secrets,
)
from kortravelweather.providers.khoa import KHOA_BEACH_INDEX_DATASET, KHOA_PROVIDER
from kortravelweather.providers.krex import KREX_PROVIDER, KREX_RESTAREA_DATASET, UpstreamBlocked
from kortravelweather.providers.kma_mountain import KMA_APIHUB_PROVIDER, KMA_MOUNTAIN_DATASET
from kortravelweather.providers.krforest import KRFOREST_MOUNTAIN_DATASET, KRFOREST_PROVIDER
from kortravelweather.providers.krforest_dust import KRFOREST_DUST_DATASET
from kortravelweather.providers.krforest_wildfire import KRFOREST_WILDFIRE_DATASET
from kortravelweather.providers.sampling import spatially_even_subset
from kortravelweather.repository import (
    COLLECTION_LOAD_TABLES,
    SyncRunAlreadyActive,
    WeatherRepository,
)
from kortravelweather.settings import CREDENTIAL_KEY_ENV, WeatherSettings
from kortravelweather.sync_catalog import (
    SKIP_APPLICATION_REQUIRED,
    SKIP_CREDENTIAL_MISSING,
    SKIP_MID_TARGETS_MISSING,
)

from .address_refresh import address_refresh_job, address_refresh_sensor
from .airkorea_weather import run_airkorea_weather_sync
from .alert_events import AlertCollectionError, run_alert_event_sync
from .alert_schedule import build_regional_alert_events_schedule
from .capacity import capacity_tags
from .collection_outcome import COLLECTION_OUTCOME_TAG
from .collection_outcome import record_collection_outcome as _record_collection_outcome
from .detail_state import (
    DETAIL_STATE_JOBS,
    DETAIL_STATE_SCHEDULES,
    detail_state_policy,
)
from .export_maintenance import (
    maintenance_policy,
    weather_export_maintenance_job,
    weather_export_maintenance_schedule,
)
from .export_publisher import weather_export_publisher_sensor
from .external_weather import run_external_weather_sync
from .kma_weather import (
    ALERT_SKIP_LOG_IDS,
    ALERT_STARVED_RUNS,
    KMA_SHORT_FORECAST,
    KMA_ULTRA_SHORT_FORECAST,
    KMA_ULTRA_SHORT_NOWCAST,
    KmaAllGridsFailedError,
    KmaAllValuesSkippedError,
    WeatherTarget,
    run_weather_sync,
    targets_from_settings,
)
from .location_schedules import (
    CODE_SERVER_NAME,
    LOCATION_NAME,
    SCHEDULE_SETTINGS,
    console_engine,
    saved_schedule,
)
from .overlap import log_overlap_skip, overlap_skip_result, skips_live_overlap
from .recovery import optional_recovery_sensors
from .regional_sources import (
    run_khoa_beach_index_sync,
    run_krex_restarea_sync,
    run_kma_mountain_forecast_sync,
    run_krforest_dust_sync,
    run_krforest_mountain_sync,
    run_krforest_wildfire_sync,
    skipped_when_disabled,
)
from .resources import (
    AirKoreaResource,
    ExternalWeatherProviderResource,
    KhoaResource,
    KmaApiHubResource,
    KmaClientResource,
    KrexResource,
    KrforestResource,
    WeatherRepositoryResource,
)
from .retention import (
    FORWARD_PARTITION_ALERT_DAYS,
    export_attempt_prune_budget,
    run_export_attempt_prune,
    run_weather_retention_purge,
)
from .sync_recovery import terminal_worker, weather_sync_recovery_sensor
from .transient_retry import retries_transient_network

logger = logging.getLogger(__name__)

KMA_ROTATION_SLOT_TAG = "kortravelweather/kma_rotation_slot"
#: 단기예보 3시간 slot의 epoch 위상. 발표 시각 KST 02시 = UTC 17시 ≡ UTC 2시 (mod 3시간).
KMA_SHORT_FORECAST_SLOT_PHASE_SECONDS = 2 * 3600


def _start_metrics_server_from_env() -> None:
    """Expose worker metrics on the internal compose network when enabled."""
    raw_port = os.getenv("KOR_TRAVEL_WEATHER_METRICS_PORT", "").strip()
    if not raw_port:
        return
    if not is_code_server_process():
        # run worker·executor forkserver(이 module을 preload한다)는 listener를 띄우지 않는다. port는
        # code server가 이미 쥐고 있어 bind가 늘 실패했고, 그 실패 counter·상태 gauge가 run마다
        # multiprocess 파일을 새로 남겼다. worker 값은 PROMETHEUS_MULTIPROC_DIR로 모인다.
        return
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise RuntimeError("KOR_TRAVEL_WEATHER_METRICS_PORT가 정수가 아닙니다.") from exc
    if not start_metrics_server(port, retry_seconds=5.0):
        logger.warning(
            "Dagster metrics listener port %s is already bound; retrying until it is free. "
            "worker samples use PROMETHEUS_MULTIPROC_DIR aggregation",
            port,
        )


_start_metrics_server_from_env()
# 수집 실행의 CPU·메모리·디스크·DB 사용을 잰다. code server가 아니면 아무 일도 하지 않는다.
start_collection_sampler(console_engine, COLLECTION_LOAD_TABLES)


def _check_credential_key_from_env() -> None:
    """provider 키 암호화 key 형식을 code location 적재 때 확인한다(API 시작 검사와 같은 규칙).

    틀린 key는 DB 키가 없어도 provider 생성(``credential_cipher()``)에서 터진다. 적재 때 보지 않으면
    배포는 멀쩡해 보이고 첫 run이 resource 설정에서 실패한다. 오류에는 변수 이름과 항목 순번만 있다.
    값은 compose가 env로 넘긴다(``.env`` 파일만 쓰는 개발 실행은 run 시점 검사가 같은 일을 한다).
    """
    SecretCipher.from_value(
        os.environ.get(CREDENTIAL_KEY_ENV), required=False, env_name=CREDENTIAL_KEY_ENV
    )


_check_credential_key_from_env()


def _is_kma_target_location(location: object) -> bool:
    """Keep measurement-station anchors out of KMA's explicit target set.

    The station catalog (AirKorea, KRForest, KREX, KHOA) is intentionally the
    anchor source for external providers.  Treating every station as a KMA
    target would turn a 1,400-anchor catalog into well over a thousand KMA grid
    calls and make the KMA budget fail.  An administrator can opt a shared
    anchor into KMA explicitly with ``metadata.kma_opt_in=true``; the rest are
    sampled into whatever grid budget the explicit targets leave over (see
    ``_station_grid_fill``).
    """
    metadata = getattr(location, "metadata", None)
    if not isinstance(metadata, Mapping):
        return True
    return not (
        isinstance(metadata.get("measurement_point"), Mapping)
        and metadata.get("kma_opt_in") is not True
    )


def _load_all_kma_locations(repository: WeatherRepository) -> list[object]:
    db_locations = []
    catalog_offset = 0
    catalog_page_size = 5000
    while True:
        page = repository.list_locations(
            enabled_only=False, limit=catalog_page_size, offset=catalog_offset
        )
        db_locations.extend(page)
        if len(page) < catalog_page_size:
            break
        catalog_offset += len(page)
    return db_locations


def _provider_codes(metadata: dict[str, object]) -> dict[str, object]:
    """Read canonical and pre-ADR alias keys from persisted anchors."""
    legacy = metadata.get("mid_region_code")
    land = metadata.get("mid_land_region_code") or metadata.get("mid_land_reg_id") or legacy
    temperature = (
        metadata.get("mid_temperature_region_code") or metadata.get("mid_ta_reg_id") or legacy
    )
    return {
        "mid_region_code": legacy,
        "mid_land_region_code": land,
        "mid_temperature_region_code": temperature,
    }


def _merge_env_targets(
    rows: dict[str, dict[str, object]],
    settings: WeatherSettings,
    disabled_ids: set[str],
) -> dict[str, dict[str, object]]:
    """Layer env-configured targets over the DB catalog snapshot.

    DB anchor coordinates/lifecycle are canonical; env rows may only add
    provider-specific fields (mid region codes) to an existing row, or
    bootstrap a brand new one.
    """
    merged = dict(rows)
    for row in settings.targets:
        location_id = row.get("location_id")
        if not isinstance(location_id, str) or location_id in disabled_ids:
            continue
        if location_id in merged:
            for key in (
                "mid_region_code",
                "mid_land_region_code",
                "mid_temperature_region_code",
                "mid_land_reg_id",
                "mid_ta_reg_id",
            ):
                if row.get(key):
                    merged[location_id][key] = row[key]
        elif row.get("enabled", True):
            merged[location_id] = dict(row)
    return merged


def _kma_grid_targets(
    repository: WeatherRepository,
    settings: WeatherSettings,
    *,
    station_fill: bool,
    rotation_slot: int = 0,
) -> tuple[list[WeatherTarget], dict[str, dict[str, object]], set[str], StationFill | None]:
    """Build the validated target set every base-grid/mid-forecast KMA job shares.

    Admin-managed enabled locations opted into KMA (see
    ``_is_kma_target_location``) are the canonical source; env targets are an
    additive/override layer for bootstrap and provider-specific fields.  With
    ``station_fill`` (the base-grid jobs only -- mid and alerts read nothing a
    station grid adds) part of the grid budget they leave unused is filled from
    the station catalog (``_station_grid_fill``), so a catalog with no explicit
    target still collects KMA instead of failing every run.
    """
    db_locations = _load_all_kma_locations(repository)
    disabled_ids = {location.location_id for location in db_locations if not location.enabled}
    db_targets = {
        location.location_id: {**location.model_dump(), **_provider_codes(location.metadata)}
        for location in db_locations
        if location.enabled and _is_kma_target_location(location)
    }
    merged = _merge_env_targets(db_targets, settings, disabled_ids)
    targets = targets_from_settings(
        merged.values(),
        extra_points=settings.extra_points,
        disabled_location_ids=disabled_ids,
    )
    fill = None
    if station_fill:
        fill = _station_grid_fill(
            db_locations,
            targets,
            max_grids=settings.max_grids_per_run,
            fill_max_grids=settings.kma_station_fill_max_grids,
            disabled_ids=disabled_ids,
            rotation_slot=rotation_slot,
        )
        targets.extend(fill.targets)
    return targets, merged, disabled_ids, fill


@dataclass(frozen=True, slots=True)
class StationFill:
    """What ``_station_grid_fill`` took, for the run log's coverage line."""

    targets: list[WeatherTarget]
    #: Grids taken from the fill budget.
    grids_filled: int
    #: Explicit-target grids that also carry stations; they cost no budget.
    grids_shared: int
    #: Enabled station anchors, and the grids they sit on.
    stations_total: int
    grids_total: int
    rotation_slot: int = 0
    rotation_runs: int | None = 1
    #: 나눠 도는 측정소. 직접 지정한 격자와 거기 함께 오는 측정소는 매 회차 받으므로 없다.
    rotating_ids: frozenset[str] = frozenset()

    def cycle_runs(self) -> dict[str, int]:
        """나눠 도는 위치 → 한 바퀴 회차 수. 한 회차에 다 받으면 비어 있다."""
        runs = self.rotation_runs or 0
        return dict.fromkeys(self.rotating_ids, runs) if runs > 1 else {}

    def coverage_line(self) -> str:
        return (
            f"station fill: {len(self.targets)} of {self.stations_total} stations "
            f"on {self.grids_filled + self.grids_shared} of {self.grids_total} grids "
            f"({self.grids_shared} shared with explicit targets)"
        )


def _station_grid_fill(
    db_locations: list[object],
    targets: list[WeatherTarget],
    *,
    max_grids: int,
    fill_max_grids: int,
    disabled_ids: set[str],
    rotation_slot: int = 0,
) -> StationFill:
    """Spend a bounded grid budget on station anchors no explicit target covers.

    Explicit KMA targets (non-station anchors, opted-in stations, env
    ``TARGETS``/``EXTRA_POINTS``) used to be the only source.  A fresh catalog
    has none of them -- only the station anchors the AirKorea and regional
    syncs create -- so every KMA grid job failed on every run with an empty
    target set.  The station catalog already covers the country, so a sample
    of it is collected instead.

    The sample has its own budget, ``fill_max_grids``
    (``KMA_STATION_FILL_MAX_GRIDS``), because grids are what cost a KMA call
    and the data.go.kr key is shared: ``max_grids_per_run`` is a ceiling, not a
    spend target.  The fill takes at most ``fill_max_grids`` grids and never
    more than the explicit targets leave under ``max_grids_per_run``.

    Grids are ranked by their own KMA grid-cell centre with the same
    limit-independent ``spatially_even_subset`` order the external providers'
    caps use.  Ranking the grid rather than a station on it keeps the choice
    stable when stations come and go: AirKorea re-keys a station on any
    address edit.  Every station on a chosen grid rides along, since one
    response already fans out to all anchors on its grid -- and so does every
    station on a grid an explicit target already requests, at no budget cost.
    """
    covered = {(target.location.nx, target.location.ny) for target in targets}
    taken = {target.location.location_id for target in targets}
    stations = targets_from_settings(
        (
            location.model_dump()
            for location in db_locations
            if location.enabled
            and not _is_kma_target_location(location)
            and location.location_id not in taken
        ),
        disabled_location_ids=disabled_ids,
    )
    # Stations on a grid an explicit target already requests ride along on
    # that response for free: it is fetched anyway, and the fan-out reaches
    # every anchor on the grid.  Dropping them -- the first version did --
    # left a station without KMA whenever an explicit target shared its cell.
    # Only the uncovered grids compete for the fill budget.
    on_covered: list[WeatherTarget] = []
    by_grid: dict[tuple[int, int], list[WeatherTarget]] = {}
    for station in sorted(stations, key=lambda item: item.location.location_id):
        grid = (station.location.nx, station.location.ny)
        if grid in covered:
            on_covered.append(station)
        else:
            by_grid.setdefault(grid, []).append(station)
    covered_station_grids = len({(s.location.nx, s.location.ny) for s in on_covered})
    budget = min(fill_max_grids, max_grids - len(covered))
    chosen: list[ProviderLocation] = []
    cells: dict[str, tuple[tuple[int, int], ProviderLocation]] = {}
    if budget > 0 and by_grid:
        from kma import to_latlon

        for nx, ny in by_grid:
            latitude, longitude = to_latlon(nx, ny)
            cells[f"grid-{nx}-{ny}"] = (nx, ny), ProviderLocation(
                location_id=f"grid-{nx}-{ny}", latitude=latitude, longitude=longitude
            )
        # 같은 앞부분만 영구 수집하지 않는다. 실행에 고정한 슬롯으로 전체
        # 공간 분산 순서의 연속 구간을 방문하고 끝에서는 처음으로 돌아간다.
        ordered = spatially_even_subset([cell for _, cell in cells.values()], len(cells))
        take = min(budget, len(ordered))
        start = (rotation_slot * take) % len(ordered)
        chosen = [ordered[(start + index) % len(ordered)] for index in range(take)]
    rotating = [
        station for picked in chosen for station in by_grid[cells[picked.location_id][0]]
    ]
    return StationFill(
        [*on_covered, *rotating],
        grids_filled=len(chosen),
        grids_shared=covered_station_grids,
        stations_total=len(stations),
        grids_total=len(by_grid) + covered_station_grids,
        rotation_slot=rotation_slot,
        rotation_runs=((len(by_grid) + budget - 1) // budget if budget > 0
                       else None if by_grid else 0),
        rotating_ids=frozenset(station.location.location_id for station in rotating),
    )


def _kma_rotation_slot(context: AssetExecutionContext, dataset_key: str) -> int:
    """대기·재실행이 시간 경계를 넘어도 최초 run의 예약 구간을 유지한다."""
    if context.run_id == "EPHEMERAL":
        # build_asset_context의 직접 호출에는 저장된 Dagster run이 없다.
        basis = kst_now()
    else:
        run = context.run
        record = context.instance.get_run_record_by_id(run.root_run_id or run.run_id)
        if record is None:
            raise RuntimeError("KMA 순환 기준 run을 찾지 못했습니다.")
        # 관리자 재수집도 동일 cohort를 지정할 수 있다. 재시도에서는 root의
        # tag만 읽어 후속 run이 다른 구간으로 바뀌지 않도록 한다.
        override = record.dagster_run.tags.get(KMA_ROTATION_SLOT_TAG)
        if override is not None:
            if not (override.isascii() and override.isdigit() and len(override) <= 12):
                raise ValueError("KMA 순환 slot tag는 12자리 이하 비음수 정수여야 합니다.")
            return int(override)
        # 04:15 보충 run이 05:00 이후 생성돼도 02:15 정규 tick의 구간이다.
        basis = scheduled_tick(record) or record.create_timestamp
    if not isinstance(basis, datetime) or basis.tzinfo is None:
        raise ValueError("KMA 순환 기준 시각은 timezone-aware datetime이어야 합니다.")
    if dataset_key != KMA_SHORT_FORECAST:
        return int(basis.timestamp() // 3600)
    # 단기예보 slot 경계는 발표 시각(KST 02·05·…·23시 = UTC 17·20·…·14시)이다. 정규 tick(:15)과
    # 그 보충 tick(+1·+2시간, ``MISSED_TICK_CATCH_UPS``)이 한 slot에 든다. 예전 UTC 00·03·…시
    # 경계에서는 보충 tick이 다음 정규 tick과 같은 slot이 되어 한 구간을 두 번 걷고 자기 구간은
    # 건너뛰었다(2026-12-12 odroid 03:17·05:16 run이 같은 slot).
    return int((basis.timestamp() - KMA_SHORT_FORECAST_SLOT_PHASE_SECONDS) // (3 * 3600))


def _kma_alert_targets(
    repository: WeatherRepository, settings: WeatherSettings, disabled_ids: set[str]
) -> list[object]:
    """Every enabled location, KMA-opted-in or not.

    Measurement anchors are excluded from base-grid fetches to keep the grid
    budget bounded, but KMA advisories must still be visible on their map
    markers, so the alert target snapshot is not filtered by
    ``_is_kma_target_location``.
    """
    db_locations = _load_all_kma_locations(repository)
    alert_rows = {
        location.location_id: {**location.model_dump(), **_provider_codes(location.metadata)}
        for location in db_locations
        if location.enabled
    }
    merged = _merge_env_targets(alert_rows, settings, disabled_ids)
    return targets_from_settings(merged.values(), disabled_location_ids=disabled_ids)


def _make_kma_dataset_asset(
    *,
    name: str,
    dataset_key: str,
    description: str,
    base_datasets: frozenset[str] | None,
    include_base: bool,
    include_mid: bool,
    include_alerts: bool,
    needs_data_client: bool,
):
    """Build one independently-scheduled asset for a single KMA dataset.

    KMA's five datasets (초단기실황/초단기예보/단기예보/중기예보/특보) each publish on a
    different real cadence and used to share one bundled asset and one
    ``weather_sync_runs`` row -- a single dataset's failure or backlog was
    invisible next to four others succeeding, and every run paid for all five
    even when only one had new data available.  One asset per dataset keeps
    each schedule, quota accounting and sync-run status honest about what it
    actually fetched.
    """

    @asset(
        name=name,
        required_resource_keys={"kma_client", "weather_repository"},
        description=description,
    )
    @skips_live_overlap
    def _kma_dataset_sync(context: AssetExecutionContext) -> dict[str, object]:
        settings = WeatherSettings()
        client_resource = context.resources.kma_client
        repository = _run_repository(context)
        targets, merged, disabled_ids, fill = _kma_grid_targets(
            repository, settings, station_fill=include_base,
            rotation_slot=_kma_rotation_slot(context, dataset_key) if include_base else 0,
        )
        if fill is not None:
            context.log.info(fill.coverage_line())
            if fill.rotation_runs is None:
                context.log.info("station rotation disabled: no grid budget for remaining stations")
            else:
                context.log.info(
                    "station rotation: slot %s, full sweep needs %s consecutive successful slots",
                    fill.rotation_slot, fill.rotation_runs,
                )
                if rotation_outlives_expiry(dataset_key, fill.rotation_runs):
                    context.log.warning(
                        "한 바퀴가 승인 만료 전에 끝나지 않습니다. 정상으로 돌아도 지연이나 "
                        "끊김으로 보이는 격자가 생깁니다. KMA_STATION_FILL_MAX_GRIDS를 늘리거나 "
                        "지점을 줄이세요."
                    )
        if include_mid and not any(target.has_mid for target in targets):
            # Mid-forecast regions are configuration (env TARGETS or admin
            # metadata); stations carry none.  An unconfigured source is
            # switched off, not broken -- the same rule as a keyless external
            # provider -- so this is a recorded skip rather than a red run.
            skipped = {
                "provider": "python-kma-api",
                "dataset_key": dataset_key,
                "skipped": True,
                "reason": (
                    "중기예보 지역 코드(mid_land_region_code/"
                    "mid_temperature_region_code)가 설정된 target이 없습니다."
                ),
                "locations_total": len(targets),
            }
            context.add_output_metadata(skipped)
            _record_collection_outcome(context, "deferred")
            _record_sync_skip(
                context, repository, "python-kma-api", (dataset_key,), SKIP_MID_TARGETS_MISSING
            )
            return skipped
        alert_targets = (
            _kma_alert_targets(repository, settings, disabled_ids) if include_alerts else None
        )
        run = None
        sync_started = False
        try:
            run = repository.start_sync_run(
                provider="python-kma-api",
                dataset_key=dataset_key,
                locations_total=len(alert_targets) if alert_targets is not None else len(targets),
                **({"export_cohort_required": True} if (
                    settings.service_exports_enabled and settings.service_export_artifact_root
                    and include_base != include_mid and not include_alerts
                ) else {}),
            )
            client = client_resource.create_client(settings=settings, repository=repository)
            data_client = (
                client_resource.create_data_client(settings=settings, repository=repository)
                if needs_data_client
                else None
            )
            sync_started = True
            result = run_weather_sync(
                repository=repository,
                client=client,
                targets=targets,
                max_grids=settings.max_grids_per_run,
                max_targets=settings.max_targets_per_run,
                max_response_rows=settings.max_response_rows_per_run,
                max_values=settings.max_values_per_run,
                include_base=include_base,
                base_datasets=base_datasets,
                include_mid=include_mid,
                include_alerts=include_alerts,
                alert_station_id=settings.kma_alert_station_id,
                alert_targets=alert_targets,
                data_client=data_client,
                # python-kma-api owns the transport retry boundary through the
                # resource above.  Do not retry the same client call a second
                # time here; otherwise one configured retry can multiply
                # network attempts per endpoint.
                retries=0,
                sync_run=run,
                **(
                    {
                        "export_artifact_root": settings.service_export_artifact_root,
                        "rotation_runs": fill.cycle_runs() if fill is not None else None,
                    }
                    if (
                        settings.service_exports_enabled and settings.service_export_artifact_root
                        and include_base != include_mid
                        and not include_alerts
                    )
                    else {}
                ),
            )
            # 기상 publication 뒤 참조 캐시를 별도로 갱신한다. 캐시 실패로 이미
            # 저장된 기상 성공을 failed로 뒤집거나 외부 재수집을 시작하지 않는다.
            refresh_regions = getattr(repository, "refresh_region_locations", None)
            if (
                result.get("status") == "success"
                and not include_alerts
                and callable(refresh_regions)
            ):
                try:
                    result["region_locations_updated"] = refresh_regions()
                except Exception as exc:
                    result["region_locations_updated"] = False
                    context.log.warning(f"대표 위치 읽기 모델 갱신 지연: {type(exc).__name__}")
            if result.get("values_skipped"):
                # KMA reports a station without an observation as Missing
                # sentinels (|v| >= 900); those metrics are skipped, not failed.
                context.log.warning(
                    f"KMA 값 {result['values_skipped']}건을 건너뜀(Missing 센티널/범위 밖): "
                    f"{result['values_skipped_by_reason']}"
                )
            if result.get("alert_locations_skipped"):
                # Also in the run's own log: the module logger reaches only
                # the compute log's stderr.
                context.log.warning(
                    f"특보 location {result['alert_locations_skipped']}곳을 lock 경합으로 "
                    f"건너뜀(다음 tick에 재시도): {result['alert_locations_skipped_sample']}"
                )
            if result.get("alert_locations_starved"):
                context.log.warning(
                    f"특보 location {len(result['alert_locations_starved'])}곳이 연속 "
                    f"{ALERT_STARVED_RUNS}회 건너뛰어짐(lock starvation): "
                    f"{result['alert_locations_starved'][:ALERT_SKIP_LOG_IDS]}"
                )
            result["collection_outcome"] = (
                "deferred" if result.get("status") == "skipped" else result.get("status", "unknown")
            )
            context.add_output_metadata(result)
            _record_collection_outcome(context, result["collection_outcome"])
            return result
        except SyncRunAlreadyActive:
            # Nothing was opened, so nothing to finish; see overlap.py.
            raise
        except Exception as exc:
            if run is None:
                # Target parsing failed before a normal run could be opened.
                # Keep the setup failure visible in the sync-run catalog too.
                run = repository.start_sync_run(
                    provider="python-kma-api",
                    dataset_key=dataset_key,
                    locations_total=len(merged),
                )
            if not sync_started:
                repository.finish_sync_run(run.run_id, status="failed", error="asset setup failed")
            counts = getattr(exc, "kma_diagnostics", None)
            if isinstance(counts, dict):
                metadata = {
                    key: counts[key]
                    for key in (
                        "fetch_ms", "normalize_ms", "publish_ms",
                        "published_values", "completed_grids", "requests_fetched",
                        "planned_grids", "failed_grids", "deferred_grids",
                        "nowcast_empty_responses", "nowcast_fallbacks", "nowcast_backfilled",
                        "nowcast_backfill_skipped",
                    )
                    if type(counts.get(key)) is int and counts[key] >= 0
                }
                stage = getattr(exc, "kma_stage", "collection")
                metadata["stage"] = stage if stage in {
                    "provider_fetch", "publication", "collection",
                } else "collection"
                metadata["error_type"] = type(exc).__name__
                description = "KMA_COLLECTION_FAILED"
                if isinstance(exc, KmaAllGridsFailedError):
                    description = exc.code
                    metadata.update({
                        "error_code": exc.code, "retryable": True,
                        "recovery_hint": "RETRY_AFTER_BACKOFF",
                        "grid_failure_counts": exc.grid_failure_counts,
                    })
                elif isinstance(exc, KmaAllValuesSkippedError):
                    metadata["error_code"] = exc.code
                    metadata.update({
                        key: value for key, value in exc.value_counts.items()
                        if type(value) is int and value >= 0
                    })
                    description = exc.public_description
                elif isinstance(exc, KmaError):
                    if type(exc.status_code) is int and 100 <= exc.status_code <= 599:
                        metadata["http_status"] = exc.status_code
                    if exc.failure_kind == "auth":
                        description = "PROVIDER_AUTH"
                        metadata.update({
                            "error_code": description, "retryable": False,
                            "recovery_hint": "CHECK_RUN_DETAIL",
                        })
                    elif exc.failure_kind in {"quota", "rate_limit"} or exc.status_code == 429:
                        description = "PROVIDER_RATE_LIMIT"
                        daily = exc.failure_kind == "quota"
                        metadata.update({
                            "error_code": description, "retryable": not daily,
                            "rate_limit_scope": "daily" if daily else "per_second",
                            "recovery_hint": (
                                "WAIT_QUOTA_RESET" if daily else "RETRY_AFTER_BACKOFF"
                            ),
                        })
                raise Failure(description=description, metadata=metadata) from None
            raise
        # No `finally: client.close()` here -- KmaClient/DataGoKrClient are
        # async-only now, and run_weather_sync closes both itself, inside the
        # same asyncio.run() that used them (see kma_weather.py).

    return _kma_dataset_sync


kma_ultra_short_nowcast_sync = _make_kma_dataset_asset(
    name="kma_ultra_short_nowcast_sync",
    dataset_key=KMA_ULTRA_SHORT_NOWCAST,
    description="KMA 초단기실황(관측)을 매시 publish한다.",
    base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}),
    include_base=True,
    include_mid=False,
    include_alerts=False,
    needs_data_client=False,
)

kma_ultra_short_forecast_sync = _make_kma_dataset_asset(
    name="kma_ultra_short_forecast_sync",
    dataset_key=KMA_ULTRA_SHORT_FORECAST,
    description="KMA 초단기예보(6시간)를 매시 publish한다.",
    base_datasets=frozenset({KMA_ULTRA_SHORT_FORECAST}),
    include_base=True,
    include_mid=False,
    include_alerts=False,
    needs_data_client=False,
)

kma_short_forecast_sync = _make_kma_dataset_asset(
    name="kma_short_forecast_sync",
    dataset_key=KMA_SHORT_FORECAST,
    description=("KMA 단기예보(3일)를 발표시각(02/05/08/11/14/17/20/23시)마다 publish한다."),
    base_datasets=frozenset({KMA_SHORT_FORECAST}),
    include_base=True,
    include_mid=False,
    include_alerts=False,
    needs_data_client=False,
)

kma_mid_forecast_sync = _make_kma_dataset_asset(
    name="kma_mid_forecast_sync",
    dataset_key="kma_mid_forecast",
    description="KMA 중기예보(3~10일)를 발표시각(18시)마다 publish한다.",
    base_datasets=None,
    include_base=False,
    include_mid=True,
    include_alerts=False,
    needs_data_client=True,
)

kma_weather_alerts_sync = _make_kma_dataset_asset(
    name="kma_weather_alerts_sync",
    dataset_key="kma_weather_alerts",
    description="KMA 기상특보를 매시 publish한다.",
    base_datasets=None,
    include_base=False,
    include_mid=False,
    include_alerts=True,
    needs_data_client=True,
)


@asset(
    name="kma_regional_alert_events_sync",
    required_resource_keys={"kma_client", "weather_repository"},
    description="공식 getPwnCd의 명시적 지역별 발표 관측을 수집한다.",
)
@skips_live_overlap
def kma_regional_alert_events_sync(context: AssetExecutionContext) -> dict[str, object]:
    repository = _run_repository(context)
    try:
        client = context.resources.kma_client.create_data_client(
            settings=WeatherSettings(), repository=repository,
        )
        result = run_alert_event_sync(repository=repository, client=client)
        result["collection_outcome"] = (
            "deferred" if result.get("status") == "skipped" else result.get("status", "unknown")
        )
        if result.get("quarantined_rows"):
            context.log.warning(
                f"ALERT_ROWS_QUARANTINED events={result['quarantined_events']} "
                f"rows={result['quarantined_rows']} areas={result['quarantined_area_codes']}"
            )
        context.add_output_metadata(result)
        _record_collection_outcome(context, result["collection_outcome"])
        return result
    except AlertCollectionError as exc:
        raise Failure(description=exc.code, metadata=exc.diagnostics) from None
    finally:
        repository.engine.dispose()


@asset(
    name="airkorea_weather_sync",
    required_resource_keys={"airkorea_client", "weather_repository"},
    description="AirKorea 측정소 catalog와 최신 대기질 관측을 hourly publish한다.",
)
@skips_live_overlap
def airkorea_weather_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    repository = _run_repository(context)
    client = context.resources.airkorea_client.create_client(
        settings=runtime, repository=repository
    )
    # No `client.close()` here -- AirKoreaClient is async-only now, and
    # run_airkorea_weather_sync closes it itself, inside the same
    # asyncio.run() that used it.
    result = run_airkorea_weather_sync(
        repository=repository,
        client=client,
        max_stations=runtime.airkorea_max_stations,
        max_values=runtime.max_values_per_run,
        **(
            {"export_artifact_root": runtime.service_export_artifact_root}
            if runtime.service_exports_enabled and runtime.service_export_artifact_root else {}
        ),
    )
    # 일부 측정소를 못 받은 run은 SUCCESS로 끝나되(받은 측정소는 승격) 결과·run tag에
    # partial로 드러낸다. 사유별 개수는 station_failure_reasons에 있다.
    result["collection_outcome"] = result.get("status", "unknown")
    if result.get("stations_failed"):
        context.log.warning(
            f"AirKorea 측정소 {result['stations_failed']}곳 수집 실패 "
            f"(일시 {result.get('stations_failed_transient', 0)}, "
            f"결정적 {result.get('stations_failed_deterministic', 0)}): "
            f"{result.get('station_failure_reasons', {})} "
            f"sample={result.get('failed_station_sample', [])}"
        )
    context.add_output_metadata(result)
    _record_collection_outcome(context, result["collection_outcome"])
    return result


#: Providers that own a dedicated asset already.  Everything else in the
#: catalog is an external HTTP source and gets one generated below.
_DEDICATED_PROVIDER_KEYS = frozenset(
    {
        "python-kma-api",
        "python-airkorea-api",
        "python-khoa-api",
        "python-krforest-api",
        "python-krex-api",
        "kma-apihub",
    }
)

EXTERNAL_PROVIDER_KEYS = tuple(
    spec.key for spec in PROVIDER_CATALOG if spec.key not in _DEDICATED_PROVIDER_KEYS
)

#: Runs of the generated jobs carry this tag so ``tag_concurrency_limits`` in
#: deploy/dagster.yaml can cap how many providers fetch at the same time.
EXTERNAL_RUN_GROUP_TAG = "kortravelweather/run_group"
EXTERNAL_RUN_GROUP = "external_weather"
#: 같은 태그 키의 두 번째 값. 실제로 location sweep을 하는 provider만 여기에 둔다.
#: 한 그룹에 묶여 있으면 instance가 CPU 때문에 상한을 1로 낮췄을 때, 기본 설정에서
#: 몇 초 만에 끝나는 run(credential 없음 skip 등)이 73~90분짜리 open_meteo 뒤에서
#: 한 시간 가까이 기다린다. 값을 나누면 instance는 slow를 1로, 나머지는 따로 제한한다.
EXTERNAL_SLOW_RUN_GROUP = "external_weather_slow"

#: 소속은 실행 시간 측정이 아니라 코드가 정하는 요청 수로 정한다. 한 run의 요청 수는
#: ``provider_location_caps`` 기본값 × catalog dataset 수(각 2)다.
#:
#: - ``open_meteo``: 380곳 × 2 = 760 요청.
#: - ``openweathermap``: 350곳 × 2 = 700 요청, 그리고 요청 사이 1.25초 간격
#:   (``provider_min_request_interval_seconds``)만으로 최소 약 14.6분.
#: - ``weatherapi``: 150곳 × 2 = 300 요청. 앞의 둘보다 작지만 같은 종류의 일(위치마다
#:   HTTP 호출과 DB publish)이라, fast 쪽에 두면 CPU가 포화된 호스트에서 sweep 둘이
#:   동시에 도는 것을 다시 허용하게 된다. 3시간 주기 안의 phase가 weatherapi +7분,
#:   openweathermap +27분, open_meteo +47분이라 weatherapi가 가장 먼저 시작하고
#:   (2026-10-21 관측 약 9분), 늦어지면 openweathermap이 그 뒤에서 기다린다. 세 sweep의
#:   관측 합(약 9 + 30 + 73~90분)은 3시간 주기 안이다.
#:
#: 나머지 provider는 기본 location 상한이 없다. 그들은 schedule이 없다
#: (``SCHEDULED_EXTERNAL_COLLECTIONS``) — 예전에는 schedule이 있어 꺼져 있거나
#: (visual_crossing, wttr_in) credential이 없어 skip하는 run만 3시간마다 만들었고, admin UI에
#: DB credential을 넣기만 해도 catalog 전체(약 1,400곳)를 상한 없이 sweep할 수 있었다.
#: 태그는 정의 시점에 정해지므로 런타임 credential로 분류할 수 없다: **켜기 전에** 이 집합에
#: 추가하는 변경이 먼저 배포돼야 하고, 그 변경이 schedule도 만든다(runbook
#: docs/runbooks/dagster-recovery.md). 위치 상한을 env로 풀 때도 같다.
#: tests/test_definitions.py가 기본 상한이 있는 provider는 모두 여기 있음을 고정한다.
SLOW_EXTERNAL_PROVIDER_KEYS = frozenset({"open_meteo", "openweathermap", "weatherapi"})
if not set(EXTERNAL_PROVIDER_KEYS) >= SLOW_EXTERNAL_PROVIDER_KEYS:
    raise RuntimeError(
        "SLOW_EXTERNAL_PROVIDER_KEYS에 외부 provider가 아닌 key가 있습니다: "
        f"{sorted(SLOW_EXTERNAL_PROVIDER_KEYS - set(EXTERNAL_PROVIDER_KEYS))}"
    )


#: W-EXP-SPLIT-01(소유자 결정 2026-10-27): 실제 sweep을 하는 provider는 현재값(current)과
#: 예보(forecast)를 **별도 job·schedule**로 받는다. 한 run이 둘 다 받으면 export 승격이 run
#: 전체 SUCCESS를 기다리는 동안 current가 forecast sweep만큼(약 1시간) 늦게 공개되고,
#: forecast 실패가 current 승격까지 막는다. "run SUCCESS 뒤에만 승격" 규칙은 그대로 두고
#: (step 단위 승격 없음) run을 나눈다.
#:
#: - 두 part 모두 slow 그룹(instance 상한 1)이다. sweep은 분리 전처럼 한 번에 하나만 돌아
#:   CPU 몫이 그대로이고, 같은 provider의 두 run도 겹치지 않는다 — 요청 간격(openweathermap
#:   1.25초, 무료 등급 분당 60회 안)은 프로세스 안에서만 지켜지므로 겹치면 분당 호출이 두 배가
#:   된다. current는 앞 sweep이 끝나면 바로 돌고 자기 run이 끝나면 곧 공개된다.
#: - forecast schedule은 current보다 ``split_forecast_offset_minutes`` 늦게 시작한다.
#: - 하루 호출 수는 그대로다: 각 dataset이 3시간마다 한 번씩, 같은 위치 상한으로 돈다.
#:
#: 기본 위치 상한이 있는(실제로 sweep하는) provider 집합과 같다. 다른 provider를 켜려면
#: 먼저 SLOW 집합에 넣는 변경이 배포돼야 하고(위 주석), 그러면 분리도 따라온다.
SPLIT_EXTERNAL_PROVIDER_KEYS = SLOW_EXTERNAL_PROVIDER_KEYS
EXTERNAL_PART_CURRENT = "current"
EXTERNAL_PART_FORECAST = "forecast"
#: 같은 provider의 current 시작 뒤 forecast가 시작하기까지의 분. 3시간 주기의 절반으로,
#: 기존 provider phase(20분 간격) 사이의 빈 10분 자리에 forecast가 들어간다.
SPLIT_FORECAST_PHASE_OFFSET_MINUTES = 90
#: 위 90분과 다르게 정한 provider. openweathermap forecast는 0시부터 3시간마다 :57이다(소유자 승인
#: 2026-12-23, common #321). 90분이면 01:57·04:57…이라 여덟 회차 모두 18분 뒤에 단기예보(02:15·
#: 05:15…, 중앙값 33분)가 시작해 겹쳤다. forecast sweep은 중앙값 16분·최대 49분이라 이제 단기예보
#: 전에 끝난다. 30분은 같은 provider current sweep(중앙값 7분·최대 16분)보다 길고, 넘겨도 slow
#: 그룹 상한 1이 뒤 run을 큐에서 기다리게 해 분당 호출은 늘지 않는다. 하루 8회는 그대로다.
#: 지금 꺼 둔 open_meteo를 다시 켜면 current(:47)가 이 시각과 10분 차이로 겹치므로 시각을
#: 다시 정한다.
SPLIT_FORECAST_PHASE_OFFSET_OVERRIDES = {"openweathermap": 30}


def split_forecast_offset_minutes(provider_key: str) -> int:
    return SPLIT_FORECAST_PHASE_OFFSET_OVERRIDES.get(
        provider_key, SPLIT_FORECAST_PHASE_OFFSET_MINUTES,
    )


@dataclass(frozen=True, slots=True)
class ExternalCollection:
    """외부 provider 수집 단위 하나 — asset·job·schedule이 한 벌씩 붙는다.

    ``part``가 None이면 provider의 모든 dataset을 한 run에서 받는다(분리 안 함).
    """

    provider_key: str
    part: str | None = None

    @property
    def slug(self) -> str:
        base = _external_slug(self.provider_key)
        return f"{base}_{self.part}" if self.part else base

    @property
    def asset_name(self) -> str:
        return f"{self.slug}_weather_sync"

    @property
    def job_name(self) -> str:
        return f"{self.slug}_weather_job"

    @property
    def schedule_name(self) -> str:
        return f"three_hourly_{self.slug}_weather"

    @property
    def run_group(self) -> str:
        # 분리한 두 part 모두 provider의 그룹(slow) 그대로다 — 아래 주석.
        return external_run_group(self.provider_key)

    @property
    def phase_minutes(self) -> int:
        phase = _EXTERNAL_PHASE_MINUTES[self.provider_key]
        if self.part == EXTERNAL_PART_FORECAST:
            phase += split_forecast_offset_minutes(self.provider_key)
        return phase

    def dataset_keys(self) -> tuple[str, ...]:
        datasets = provider_spec(self.provider_key).datasets
        if self.part == EXTERNAL_PART_CURRENT:
            return tuple(dataset.key for dataset in datasets if not dataset.forecast)
        if self.part == EXTERNAL_PART_FORECAST:
            return tuple(dataset.key for dataset in datasets if dataset.forecast)
        return tuple(dataset.key for dataset in datasets)


def _external_collections() -> tuple[ExternalCollection, ...]:
    collections: list[ExternalCollection] = []
    for key in EXTERNAL_PROVIDER_KEYS:
        if key in SPLIT_EXTERNAL_PROVIDER_KEYS:
            collections.append(ExternalCollection(key, EXTERNAL_PART_CURRENT))
            collections.append(ExternalCollection(key, EXTERNAL_PART_FORECAST))
        else:
            collections.append(ExternalCollection(key))
    return tuple(collections)


def external_run_group(provider_key: str) -> str:
    """분리하지 않은 외부 provider job이 받을 ``EXTERNAL_RUN_GROUP_TAG`` 값."""
    if provider_key in SLOW_EXTERNAL_PROVIDER_KEYS:
        return EXTERNAL_SLOW_RUN_GROUP
    return EXTERNAL_RUN_GROUP


#: Dagster's per-run override of ``run_monitoring.max_runtime_seconds``.
RUN_MAX_RUNTIME_TAG = "dagster/max_runtime"
#: The wall-clock bound every run of this project has today, carried on the
#: runs themselves instead of only in deploy/dagster.yaml.  That file's
#: ``max_runtime_seconds`` is instance-wide: on a Dagster instance shared with
#: other projects there is one value for all of them, and it is not ours to
#: size -- the measured ~13h weatherapi sweeps that set 57600 (see the comment
#: there) would be cancelled by a bound chosen for someone else's jobs.  With
#: the tag, every weather run keeps exactly this bound under either instance.
#: tests/test_dagster_location_scope.py binds this to deploy/dagster.yaml.
RUN_MAX_RUNTIME_SECONDS = 57600


def _job_policy(job_name: str) -> RecoveryPolicy:
    if job_name == weather_export_maintenance_job.name:
        # 정리 job의 상한·태그는 그 모듈이 정한다(job 정의의 tags와 같은 객체).
        return maintenance_policy()
    # 외부 provider의 실측 13시간 sweep 상한은 유지하고 최신성 작업은 더 일찍 회수한다.
    seconds = (
        RUN_MAX_RUNTIME_SECONDS
        if job_name.startswith(tuple(_external_slug(key) for key in EXTERNAL_PROVIDER_KEYS))
        else 7200
    )
    if job_name == "kma_short_forecast_job":
        # 300격자 단기예보 한 회차는 2026-10-24..26 50~70분이었으나 CPU가 포화된 odroid에서
        # 10-27부터 2시간을 넘겨 7200초 상한에 거의 매번 회수됐다(10-29 07:13 뒤 성공 0).
        # 2026-11-09..23(14일) 성공 75회 step p50 8,165초·p90 9,665초·최대 10,736초로 10800초에
        # 붙어 있고, 실패 11회 중 6회가 상한 회수(DagsterExecutionInterruptedError, run 10,955~
        # 11,432초)였다 — 3시간 일을 다 하고 승격 없이 버렸다. 시간의 약 90%는 fact
        # 게시(timed_publish, 384~441천 fact)다(docs/archive/kma-short-forecast-runtime.md).
        # 상한을 4시간으로 둔다. 3시간을 넘긴 회차 동안 다음 tick은 coalescing으로
        # 합쳐지고 작업별 동시 1 제한도 그대로라 겹치지 않는다. 넘긴 회차는 회수 대신
        # 끝까지 게시되어 다음 회차보다 먼저 최신이 된다.
        seconds = 14400
    if job_name == "kma_regional_alert_events_job":
        seconds = 300
    if job_name == "address_refresh_job":
        seconds = 120
    if job_name in {job.name for job in DETAIL_STATE_JOBS}:
        # 상세 상태 writer(ADR-107)도 상한·태그를 그 모듈이 정한다.
        return detail_state_policy()
    return RecoveryPolicy(seconds, idempotent=True, infrastructure_retries=1)


def _extra_job_tags(job_name: str) -> dict[str, str]:
    try:
        priority = JOB_PRIORITIES[job_name]
    except KeyError:
        # 분류 없이 job을 추가하면 import가 실패한다(공용 queue에서 조용히 0이 되지 않게).
        raise RuntimeError(
            f"{job_name}의 {RUN_PRIORITY_TAG} 분류가 없습니다. JOB_PRIORITIES에 추가합니다."
        ) from None
    return {
        RUN_PRIORITY_TAG: str(priority),
        # 예약 job(5분 특보 등)이 아니면 batch 상한을 받는다(capacity.py).
        **capacity_tags(job_name),
    }


_jobs = JobFactory("weather", _job_policy, extra_tags=_extra_job_tags)
_job_tags = _jobs.tags

_KMA_STATUS_DATASETS = {
    "kma_ultra_short_nowcast_job": "kma_ultra_short_nowcast",
    "kma_ultra_short_forecast_job": "kma_ultra_short_forecast",
    "kma_short_forecast_job": "kma_short_forecast",
    "kma_mid_forecast_job": "kma_mid_forecast",
}


def schedule_status_sources(job_name: str, settings: WeatherSettings):
    """schedule이 /status의 다음 예정 시각을 기록할 dataset 범위.

    분리한 job(W-EXP-SPLIT-01)은 자기 part의 dataset만 기록한다.
    """
    from kortravelweather.export_status_scopes import dataset_scopes, status_scopes

    if not settings.service_exports_enabled:
        return ()
    enabled = set(settings.enabled_providers)
    if job_name in _KMA_STATUS_DATASETS:
        return dataset_scopes("python-kma-api", {_KMA_STATUS_DATASETS[job_name]}) if (
            "python-kma-api" in enabled
        ) else ()
    if job_name == "airkorea_weather_job":
        return status_scopes(enabled & {"python-airkorea-api"})
    regional = _REGIONAL_COLLECTIONS_BY_JOB.get(job_name)
    if regional is not None:
        return dataset_scopes(regional.provider_key, {regional.dataset_key}) if (
            regional.provider_key in enabled
        ) else ()
    collection = _EXTERNAL_COLLECTIONS_BY_JOB.get(job_name)
    if collection is None or collection.provider_key not in enabled:
        return ()
    return dataset_scopes(collection.provider_key, set(collection.dataset_keys()))


def _weather_schedule(**kwargs):
    from .export_schedule_status import schedule_with_export_status

    job_name = kwargs["job"].name

    def sources(_context):
        return schedule_status_sources(job_name, WeatherSettings())

    def repository_factory(_context):
        settings = WeatherSettings()
        return WeatherRepository(
            settings.database_url, export_status_enabled=True,
            application_name=CODE_SERVER_NAME, pool=settings.run_db_pool,
        )

    return saved_schedule(
        partial(
            schedule_with_export_status,
            project="weather", location_name=LOCATION_NAME,
            source_keys=sources, repository_factory=repository_factory,
        ),
        **kwargs,
    )


def _run_repository(context) -> WeatherRepository:
    repository = context.resources.weather_repository.create_repository()
    repository.orchestrator_run_id = context.run_id
    reconcile = getattr(repository, "reconcile_interrupted_sync_runs", None)
    if callable(reconcile):
        reconcile(lambda run_id: terminal_worker(context.instance, run_id))
    return repository


def _external_slug(provider_key: str) -> str:
    return provider_key.replace("-", "_").replace(".", "_")


def _external_targets(repository: WeatherRepository) -> list[ProviderLocation]:
    """External APIs are intentionally anchored to the AirKorea measurement
    catalog.  This keeps hourly quota predictable and gives consumers a station
    identity/distance alongside every provider bundle.
    """
    return [
        ProviderLocation(
            location_id=location.location_id,
            latitude=location.latitude,
            longitude=location.longitude,
            metadata=location.metadata,
        )
        for location in repository.list_locations(enabled_only=True, limit=None)
        if isinstance(location.metadata.get("measurement_point"), dict)
    ]


def _record_sync_skip(
    context: AssetExecutionContext,
    repository: Any,
    provider: str,
    dataset_keys: Any,
    reason: str,
) -> None:
    """run 행 없이 끝나는 의도된 건너뜀을 수집 정지 경보에 알린다(best effort).

    "꺼진 것이지 고장이 아닌" 수집(credential 없는 외부 provider, 중기 지역 target 없음)은 run을
    남기지 않는다. 그대로면 ``KorTravelWeatherCollectionStalled``가 영영 울린다. 기록이 실패해도
    건너뜀 자체는 바꾸지 않는다 — 정지 경보가 늦게 알 뿐이다.
    """
    record = getattr(repository, "record_sync_skip", None)
    if not callable(record):
        return
    try:
        record(provider, dataset_keys, reason)
    except Exception as exc:
        context.log.warning(f"수집 건너뜀 기록 실패({provider}): {type(exc).__name__}")


def _fetch_deadline_seconds(runtime: WeatherSettings) -> float:
    """Wall-clock ceiling for a single provider call.

    Derived from the provider's own retry budget rather than configured
    separately, so raising the timeout or the retry count cannot silently
    push a legitimate call past its own deadline.
    """
    attempts = runtime.provider_retries + 1
    return runtime.provider_http_timeout_seconds * attempts + 60.0


def _make_external_provider_asset(collection: ExternalCollection):
    """Build the collection asset for one external provider (or one part of it).

    One asset per provider, rather than the single asset that looped over all
    of them: that shape meant the slowest source set the pace for every other,
    and a source that stopped responding stalled all nine at once.  A run that
    wedged this way held a concurrency slot until somebody noticed -- which
    took eighteen hours the last time, with every other schedule queued behind
    it.  Split, a wedged provider costs one slot and one source.  Providers in
    ``SPLIT_EXTERNAL_PROVIDER_KEYS`` get one asset per part (current/forecast).
    """
    provider_key = collection.provider_key
    spec = provider_spec(provider_key)
    dataset_keys = set(collection.dataset_keys())
    datasets = tuple(dataset for dataset in spec.datasets if dataset.key in dataset_keys)
    part_label = {EXTERNAL_PART_CURRENT: " 현재값", EXTERNAL_PART_FORECAST: " 예보"}.get(
        collection.part or "", ""
    )

    @asset(
        name=collection.asset_name,
        required_resource_keys={"weather_repository"},
        description=f"{spec.label}{part_label}의 응답을 atomic publish한다.",
    )
    @skips_live_overlap
    def _external_provider_sync(context: AssetExecutionContext) -> dict[str, object]:
        runtime = WeatherSettings()
        skipped = skipped_when_disabled(provider_key, runtime)
        if skipped is not None:
            context.add_output_metadata(skipped)
            return skipped
        repository = _run_repository(context)
        catalog_targets = _external_targets(repository)
        cap = runtime.provider_location_caps.get(provider_key)
        targets = (
            spatially_even_subset(catalog_targets, cap) if cap is not None else catalog_targets
        )
        if cap is not None and len(catalog_targets) > len(targets):
            # Worth a line in the run log: the difference between "this provider
            # covers the country" and "this provider covers a 55-point sample of
            # it" is invisible in the published values themselves.
            context.log.info(
                "%s: free-tier 범위 제한으로 %s곳 중 %s곳만 수집합니다",
                provider_key,
                len(catalog_targets),
                len(targets),
            )
        try:
            provider = create_configured_provider(
                provider_key, settings=runtime, repository=repository
            )
        except Exception as exc:
            # A paid provider without a key is switched off, not broken, and a
            # schedule that goes red for it trains people to ignore red.
            # 형식으로만 본다: 암호화 key가 없거나 틀리거나(SecretKeyMissing·SecretKeyInvalid)
            # 저장 키를 못 읽는(SecretDecryptError) 것은 "키 없음"이 아니라 고장이다(AC-16) — run을
            # 실패시켜 SyncFailed가 말하게 한다. 메시지 문구로 판정하면 변수 이름의 "CREDENTIAL"에
            # 걸려 건너뜀으로 숨는다.
            if spec.auth_required and isinstance(exc, CredentialError):
                missing = {
                    "provider": provider_key,
                    "skipped": True,
                    "reason": "credential이 설정되지 않았습니다.",
                    "locations_total": len(targets),
                }
                context.add_output_metadata(missing)
                _record_sync_skip(
                    context, repository, provider_key, tuple(sorted(dataset_keys)),
                    SKIP_CREDENTIAL_MISSING,
                )
                return missing
            raise
        results: list[dict[str, object]] = []
        failed: list[dict[str, object]] = []
        skipped_datasets: list[dict[str, object]] = []
        rate_limited: list[dict[str, object]] = []
        abandoned = False
        try:
            for dataset in datasets:
                if rate_limited:
                    # 같은 provider·key의 다음 dataset도 같은 한도에 걸린다. 한도를 더
                    # 쓰지 않고 다음 주기(3시간 뒤)에 맡긴다.
                    skipped_datasets.append({
                        "provider": provider_key, "dataset_key": dataset.key,
                        "skipped": True, "reason": "rate_limited",
                    })
                    continue
                try:
                    results.append(
                        run_external_weather_sync(
                            repository=repository,
                            provider=provider,
                            targets=targets,
                            dataset_key=dataset.key,
                            max_targets=runtime.max_targets_per_run,
                            max_response_rows=runtime.max_response_rows_per_run,
                            max_values=runtime.max_values_per_run,
                            max_payload_bytes=runtime.max_payload_bytes_per_run,
                            fetch_timeout_seconds=_fetch_deadline_seconds(runtime),
                            min_request_interval_seconds=(
                                runtime.provider_min_request_interval_seconds.get(provider_key, 0.0)
                            ),
                            **(
                                {"export_artifact_root": runtime.service_export_artifact_root}
                                if runtime.service_exports_enabled
                                and runtime.service_export_artifact_root
                                else {}
                            ),
                        )
                    )
                except SyncRunAlreadyActive as overlap:
                    skip = overlap_skip_result(overlap)
                    log_overlap_skip(context, skip)
                    skipped_datasets.append(skip)
                except DeadlineExceeded:
                    # timeout의 daemon thread는 아직 client를 사용 중일 수 있다.
                    # 다음 dataset/close와 경합시키지 않고 이 worker 실행을 끝낸다.
                    abandoned = True
                    raise
                except ProviderError as exc:
                    if exc.code != "rate_limit":
                        failed.append(_external_failure(provider_key, dataset.key, exc))
                        continue
                    # 429는 provider가 지금 그만 물으라는 뜻이다. sweep이 그 앞까지 받은 응답은
                    # 모두 게시된다(external_weather가 쌓인 batch도 닫기 전에 게시한다). 그러나
                    # 수집 기록(weather_sync_runs)은 failed로 닫히고, 그 run의 export cohort·
                    # attempt는 승인되지 않고 퇴역한다. 그래서 그 dataset을 쓰는 Map export
                    # (``*_current``는 current·daily, ``*_forecast``는 external 예보)는 다음 성공
                    # sweep까지 이전 승인 값을 source_status=stale로 낸다. Dagster run은 빨간
                    # 실패가 아니라 "갱신 대기"(deferred)로 남기고 다음 주기에 다시 묻는다.
                    rate_limited.append({
                        "provider": provider_key,
                        "dataset_key": dataset.key,
                        "retry_after_seconds": exc.retry_after_seconds,
                    })
                    context.log.warning(
                        f"{provider_key}/{dataset.key}: provider rate limit(429)으로 이번 주기 "
                        f"수집을 멈춥니다(Retry-After {exc.retry_after_seconds})"
                    )
                except Exception as exc:
                    failed.append(_external_failure(provider_key, dataset.key, exc))
        finally:
            close = getattr(provider, "close", None)
            if callable(close) and not abandoned:
                close()
        if failed or any(entry.get("locations_failed") for entry in results):
            # 한 위치의 응답 실패는 그 위치만 건너뛰었다(external_weather). 부분 완료로 드러낸다.
            # 사실값과 native run은 success지만, 건너뛴 위치 때문에 이 run의 export cohort는
            # 승인 조건을 채우지 못해 Map export는 다음 완전 sweep까지 stale이다.
            status = "partial"
        elif rate_limited:
            status = "deferred"
        elif skipped_datasets and not results:
            status = "skipped"
        else:
            status = "success"
        result = {
            "provider": provider_key,
            "status": status,
            "datasets": results,
            "failed_datasets": failed,
            "rate_limited_datasets": rate_limited,
            "skipped_datasets": skipped_datasets,
            "locations_total": len(targets),
            "locations_available": len(catalog_targets),
        }
        context.add_output_metadata(result)
        if status in {"partial", "deferred"}:
            _record_collection_outcome(context, status)
        if failed and not results:
            # Nothing was collected. The old shared asset reported this as a
            # green "partial" because some *other* provider had succeeded;
            # alone, a provider that published nothing is simply a failure and
            # its own schedule is now the honest place to say so.
            raise RuntimeError(
                f"{provider_key}의 모든 dataset 수집이 실패했습니다: "
                f"{[entry['dataset_key'] for entry in failed]}"
            )
        return result

    return _external_provider_sync


def _external_failure(provider_key: str, dataset_key: str, exc: Exception) -> dict[str, object]:
    return {
        "provider": provider_key,
        "dataset_key": dataset_key,
        "error": f"{type(exc).__name__}: {redact_secrets(str(exc))[:500]}",
    }


EXTERNAL_COLLECTIONS = _external_collections()
_EXTERNAL_COLLECTIONS_BY_JOB = {
    collection.job_name: collection for collection in EXTERNAL_COLLECTIONS
}
_EXTERNAL_PROVIDER_ASSETS = tuple(
    _make_external_provider_asset(collection) for collection in EXTERNAL_COLLECTIONS
)
# schedule은 실제로 sweep하는(slow 그룹의) provider에만 만든다. 나머지 여섯(visual_crossing·
# tomorrow_io·weatherbit·weatherstack·accuweather·wttr_in)은 운영에서 credential이 없거나
# 기본 비활성이라 3시간마다 3~4초짜리 skip run만 만들었다(14일 약 635 run, 감사 §2.5 P2·§4 #12).
# 켜려면 위 SLOW 집합에 먼저 넣어야 하고(위치 상한 없는 전국 sweep 방지), 그 변경이 schedule도
# 만든다. job은 그대로 두어 관리자 수동 실행은 가능하다. wttr_in은 key가 필요 없지만
# 자원봉사 서비스라 기본 비활성이다(settings.enabled_providers 주석).
SCHEDULED_EXTERNAL_COLLECTIONS = tuple(
    collection
    for collection in EXTERNAL_COLLECTIONS
    if collection.provider_key in SLOW_EXTERNAL_PROVIDER_KEYS
)


@asset(
    name="khoa_beach_index_sync",
    required_resource_keys={"khoa_client", "weather_repository"},
    description="국립해양조사원 해수욕장 해양지수(파고·수온·기온·풍속)를 publish한다.",
)
@retries_transient_network
@skips_live_overlap
def khoa_beach_index_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    skipped = skipped_when_disabled(KHOA_PROVIDER, runtime)
    if skipped is not None:
        # Before the resource is built: constructing the client is
        # what demands the credential, and a provider switched off
        # on purpose must not need one.
        context.add_output_metadata(skipped)
        return skipped
    repository = _run_repository(context)
    result = run_khoa_beach_index_sync(
        repository=repository,
        api_key=context.resources.khoa_client.api_key(
            settings=runtime, repository=repository
        ),
        max_places=runtime.regional_max_records,
        max_values=runtime.max_values_per_run,
        retries=runtime.provider_retries,
        timeout=runtime.provider_http_timeout_seconds,
        settings=runtime,
    )
    if result.get("produced_nothing"):
        # Distinguishable from a healthy run only here: the counts
        # alone cannot tell an empty upstream from a broken adapter.
        context.log.warning(
            "%s fetched %s records and published nothing",
            result["provider"],
            result["records_fetched"],
        )
    context.add_output_metadata(result)
    return result


@asset(
    name="krforest_mountain_sync",
    required_resource_keys={"krforest_client", "weather_repository"},
    description="산림청 산악기상관측망 관측값을 publish한다.",
)
@retries_transient_network
@skips_live_overlap
def krforest_mountain_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    skipped = skipped_when_disabled(KRFOREST_PROVIDER, runtime)
    if skipped is not None:
        context.add_output_metadata(skipped)
        return skipped
    repository = _run_repository(context)
    result = run_krforest_mountain_sync(
        repository=repository,
        api_key=context.resources.krforest_client.api_key(
            settings=runtime, repository=repository
        ),
        max_records=runtime.regional_max_records,
        max_values=runtime.max_values_per_run,
        settings=runtime,
        timeout=runtime.provider_http_timeout_seconds,
    )
    if result.get("request_failures"):
        # 받은 값은 게시했다. 보충 회차가 나머지를 다시 받게 한다(``_regional_catch_up_gate``).
        _record_collection_outcome(context, "partial")
    context.add_output_metadata(result)
    return result


@asset(
    name="krforest_dust_sync",
    required_resource_keys={"krforest_client", "weather_repository"},
    description="산림 청정넷(AICAN) 미세먼지 PM10·PM2.5·PM1.0과 기상값을 publish한다.",
)
@retries_transient_network
@skips_live_overlap
def krforest_dust_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    skipped = skipped_when_disabled(KRFOREST_PROVIDER, runtime)
    if skipped is not None:
        context.add_output_metadata(skipped)
        return skipped
    repository = _run_repository(context)
    result = run_krforest_dust_sync(
        repository=repository,
        api_key=context.resources.krforest_client.api_key(
            settings=runtime, repository=repository
        ),
        hours=runtime.regional_dust_hours,
        max_records=runtime.regional_dust_max_records,
        max_values=runtime.max_values_per_run,
        timeout=runtime.provider_http_timeout_seconds,
        settings=runtime,
    )
    if result.get("skipped"):
        # Not a failure: the readings are fine and the catalog is a separate
        # data.go.kr approval, so nothing here can fix it this morning.
        context.log.warning("청정넷 수집을 건너뜁니다: %s", result.get("reason"))
    elif result.get("produced_nothing"):
        context.log.warning(
            "%s fetched %s readings and published nothing",
            result["provider"],
            result["records_fetched"],
        )
    context.add_output_metadata(result)
    return result


@asset(
    name="krforest_wildfire_sync",
    required_resource_keys={"krforest_client", "weather_repository"},
    description="시군구별 산불위험예보의 지금 분석과 약 나흘치 예보를 publish한다.",
)
@retries_transient_network
@skips_live_overlap
def krforest_wildfire_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    skipped = skipped_when_disabled(KRFOREST_PROVIDER, runtime)
    if skipped is not None:
        context.add_output_metadata(skipped)
        return skipped
    repository = _run_repository(context)
    result = run_krforest_wildfire_sync(
        repository=repository,
        api_key=context.resources.krforest_client.api_key(
            settings=runtime, repository=repository
        ),
        timeout=runtime.provider_http_timeout_seconds,
        settings=runtime,
    )
    context.add_output_metadata(result)
    return result


@asset(
    name="kma_mountain_forecast_sync",
    required_resource_keys={"kma_apihub_client", "weather_repository"},
    description="기상청 API허브 산악예보 153개 지점의 시간별 예보를 publish한다.",
)
@retries_transient_network
@skips_live_overlap
def kma_mountain_forecast_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    skipped = skipped_when_disabled(KMA_APIHUB_PROVIDER, runtime)
    if skipped is not None:
        context.add_output_metadata(skipped)
        return skipped
    repository = _run_repository(context)
    api_key = context.resources.kma_apihub_client.api_key(settings=runtime, repository=repository)
    if api_key:
        result = run_kma_mountain_forecast_sync(
            repository=repository, api_key=api_key,
            timeout=runtime.provider_http_timeout_seconds, retries=runtime.provider_retries,
            settings=runtime,
        )
    else:
        result = {
            "provider": KMA_APIHUB_PROVIDER, "dataset_key": KMA_MOUNTAIN_DATASET,
            "skipped": True, "reason": "기상청 API허브 키가 없습니다.",
            "records_fetched": 0, "values_loaded": 0,
        }
    if result.get("skipped"):
        # 신청이나 키를 기다리는 상태다. 실패로 쌓지 않고 왜 건너뛰었는지 남긴다.
        context.log.warning("산악예보 수집을 건너뜁니다: %s", result["reason"])
        _record_sync_skip(
            context, repository, KMA_APIHUB_PROVIDER, (KMA_MOUNTAIN_DATASET,),
            SKIP_APPLICATION_REQUIRED if api_key else SKIP_CREDENTIAL_MISSING,
        )
    elif result.get("request_failures"):
        _record_collection_outcome(context, "partial")
    context.add_output_metadata(result)
    return result


@asset(
    name="krex_restarea_sync",
    required_resource_keys={"krex_client", "weather_repository"},
    description="한국도로공사 고속도로 휴게소 기상 관측값을 publish한다.",
)
@retries_transient_network
@skips_live_overlap
def krex_restarea_sync(context: AssetExecutionContext) -> dict[str, object]:
    runtime = WeatherSettings()
    skipped = skipped_when_disabled(KREX_PROVIDER, runtime)
    if skipped is not None:
        # Before the resource is built: constructing the client is
        # what demands the credential, and a provider switched off
        # on purpose must not need one.
        context.add_output_metadata(skipped)
        return skipped
    repository = _run_repository(context)
    client = context.resources.krex_client.create_client(settings=runtime, repository=repository)
    # No `client.close()` here -- KrexClient is async-only now, and
    # run_krex_restarea_sync closes it itself, inside the same asyncio.run()
    # that used it.
    try:
        result = run_krex_restarea_sync(
            repository=repository,
            client=client,
            max_records=runtime.regional_max_records,
            max_values=runtime.max_values_per_run,
            settings=runtime,
        )
    except UpstreamBlocked as blocked:
        # The step fails -- nothing was collected, and a block can last days
        # -- but with failure_kind in its error and metadata rather than a
        # bare HTML page.  The other regional assets are separate steps and
        # are not affected.
        context.log.error(str(blocked))
        raise Failure(description=str(blocked), metadata=blocked.metadata) from blocked
    if result.get("produced_nothing"):
        # Distinguishable from a healthy run only here: the counts
        # alone cannot tell an empty upstream from a broken adapter.
        context.log.warning(
            "%s fetched %s records and published nothing",
            result["provider"],
            result["records_fetched"],
        )
    context.add_output_metadata(result)
    return result


#: 지역 수집의 정규 시각(KST). 하루 두 번이면 충분하다(아래 schedule 주석).
REGIONAL_REGULAR_HOURS = (5, 17)
#: 정규 tick 뒤 보충 tick까지의 시간. 보충 tick은 정규 tick 뒤로 그 job의 SUCCESS run이
#: 없을 때만 run을 만든다. 정규 run이 실패하면 다음 기회가 12시간 뒤가 아니라 1·3시간 뒤다.
REGIONAL_CATCH_UP_DELAYS_HOURS = (1, 3)
#: 지역 원천 job 네 개가 함께 받는 ``EXTERNAL_RUN_GROUP_TAG`` 값. deploy/dagster.yaml이 이
#: 값을 ``limit: 1``로 묶는다 — 아래 ``RegionalCollection`` 설명.
REGIONAL_RUN_GROUP = "regional_weather"


@dataclass(frozen=True, slots=True)
class RegionalCollection:
    """지역 원천 하나 — asset·job·schedule이 한 벌씩 붙는다.

    네 원천은 한 job(``regional_weather_job``)의 네 step이었다. export 승격은 run 전체가
    SUCCESS일 때만 일어나므로(W-EXP-SPLIT-01과 같은 규칙, step 단위 승격 없음) 한 원천의
    실패가 나머지 셋의 승격까지 막았다 — 2026-11-22 20:30Z krex DNS 오류 하나로 해수욕장·
    산악·청정넷이 성공했는데도 24시간 공개되지 못했다. 그래서 외부 provider처럼 run을 나눈다.

    분리 전 묶음 job은 run 하나(``max_concurrent=1``)로 네 step을 차례로 돌아 weather run
    슬롯(deploy/dagster.yaml ``kortravelcommon/project=weather`` limit 6)을 하나만 썼다.
    나눈 네 job은 각자 run이라, 그대로 두면 05·17시대에 실측 최대 시간 기준으로 둘~셋이
    겹치고(산악 :30 최대 1110초가 :40·:45 시작과 겹침) 일시 네트워크 오류 재시도 대기
    (``transient_retry``, 시도마다 30~240초) 동안에도 run이 STARTED로 슬롯을 쥔다. 이 창은
    KMA 단기예보(:15)·AirKorea(:35)·매 정시 초단기예보·외부 sweep과 겹친다. 그래서 네 job에
    같은 run group(``REGIONAL_RUN_GROUP``)을 달아 instance가 한 번에 하나만 돌린다. 슬롯 점유는
    분리 전과 같은 1개이고, 원천별 run SUCCESS(=승격 단위)는 그대로 독립이다. 상한에 걸린
    run은 QUEUED로 기다릴 뿐 슬롯을 잡지 않으며 다른 job의 dequeue를 막지 않는다.
    """

    asset: Any
    provider_key: str
    dataset_key: str
    #: 정규·보충 tick의 분. 네 원천의 시작을 흩어 CPU가 포화된 호스트에 한꺼번에 몰리지
    #: 않게 한다. 실측(2026-11-09..23) step p50/최대: 산악 646/1110초, 청정넷 345/478초,
    #: 휴게소 371/599초, 해수욕장 129/221초 — 가장 긴 산악을 먼저 띄운다.
    minute: int

    @property
    def slug(self) -> str:
        return self.asset.key.path[-1].removesuffix("_sync")

    @property
    def job_name(self) -> str:
        return f"{self.slug}_job"

    @property
    def schedule_name(self) -> str:
        return f"twice_daily_{self.slug}"

    @property
    def regular_cron_schedule(self) -> str:
        hours = ",".join(str(hour) for hour in REGIONAL_REGULAR_HOURS)
        return f"{self.minute} {hours} * * *"

    @property
    def cron_schedule(self) -> str:
        hours = sorted(
            {*REGIONAL_REGULAR_HOURS}
            | {
                (hour + delay) % 24
                for hour in REGIONAL_REGULAR_HOURS
                for delay in REGIONAL_CATCH_UP_DELAYS_HOURS
            }
        )
        return f"{self.minute} {','.join(str(hour) for hour in hours)} * * *"


REGIONAL_COLLECTIONS = (
    RegionalCollection(
        krforest_mountain_sync, KRFOREST_PROVIDER, KRFOREST_MOUNTAIN_DATASET, minute=30
    ),
    RegionalCollection(khoa_beach_index_sync, KHOA_PROVIDER, KHOA_BEACH_INDEX_DATASET, minute=40),
    RegionalCollection(krex_restarea_sync, KREX_PROVIDER, KREX_RESTAREA_DATASET, minute=45),
    RegionalCollection(krforest_dust_sync, KRFOREST_PROVIDER, KRFOREST_DUST_DATASET, minute=50),
    RegionalCollection(
        krforest_wildfire_sync, KRFOREST_PROVIDER, KRFOREST_WILDFIRE_DATASET, minute=54
    ),
    RegionalCollection(
        kma_mountain_forecast_sync, KMA_APIHUB_PROVIDER, KMA_MOUNTAIN_DATASET, minute=56
    ),
)
_REGIONAL_COLLECTIONS_BY_JOB = {
    collection.job_name: collection for collection in REGIONAL_COLLECTIONS
}


def last_regular_tick(local: datetime, minute: int) -> datetime:
    """``local``(KST, aware) 이전·같은 가장 최근 정규 tick 시각."""
    candidates = [
        (local - timedelta(days=days)).replace(hour=hour, minute=minute, second=0, microsecond=0)
        for days in (0, 1)
        for hour in REGIONAL_REGULAR_HOURS
    ]
    return max(candidate for candidate in candidates if candidate <= local)


def _regional_catch_up_gate(collection: RegionalCollection):
    """정규 tick은 항상, 보충 tick은 정규 tick 뒤 온전히 성공한 run이 없을 때만 실행한다."""
    from zoneinfo import ZoneInfo

    from dagster import DagsterRunStatus, RunsFilter

    seoul = ZoneInfo("Asia/Seoul")

    def should_execute(context) -> bool:
        try:
            scheduled = context.scheduled_execution_time
        except Exception:
            scheduled = None
        if scheduled is None:
            # 시각 없는 수동 평가는 정규 tick처럼 다룬다.
            return True
        local = scheduled.astimezone(seoul)
        if local.hour in REGIONAL_REGULAR_HOURS:
            return True
        regular = last_regular_tick(local, collection.minute)
        succeeded = context.instance.get_runs(
            filters=RunsFilter(
                job_name=collection.job_name,
                statuses=[DagsterRunStatus.SUCCESS],
                # 정규 tick의 run은 tick 시각 직후에 만들어진다. 앞선 주기의 run을
                # 섞지 않도록 정규 tick 시각부터 센다.
                created_after=regular.astimezone(UTC),
            ),
            limit=5,
        )
        # 일부만 받은 성공(partial)은 나머지를 다시 받아야 하므로 성공으로 세지 않는다.
        if any(run.tags.get(COLLECTION_OUTCOME_TAG) != "partial" for run in succeeded):
            return False
        context.log.info(
            "%s: 정규 실행(%s) 뒤 성공한 run이 없어 보충 실행합니다",
            collection.job_name, regular.isoformat(),
        )
        return True

    return should_execute


#: Days a retention run missed but could not mark on their table (the
#: ``COMMENT`` kept losing its lock race).  Kept in the run's own Dagster
#: record -- an asset observation, which needs no table lock and no migration
#: and is written even when the run then fails -- and handed to the next run.
_UNMARKED_KEY = "partitions_unmarked"
#: 원천 정리가 멈춘 keyset 위치와 연기가 이어진 실행 수(2026-11-24 L4). 같은 observation에
#: 남겨 다음 실행이 이어 읽고 연기를 센다.
_SOURCES_RESUME_KEY = "sources_resume_after"
_SOURCES_DEFERRED_RUNS_KEY = "sources_deferred_runs"
#: 끝난 export attempt 정리가 멈춘 run 위치(``[iso 시각, run_id]``, 끝까지 걸었으면 null).
_EXPORT_ATTEMPTS_RESUME_KEY = "export_attempts_resume_after"


def _previous_retention_record(context: AssetExecutionContext) -> dict[str, object]:
    """The previous retention run's observation metadata, as plain values."""
    records = context.instance.fetch_observations(context.asset_key, limit=1).records
    observation = records[0].asset_observation if records else None
    if observation is None:
        return {}
    return {key: getattr(value, "value", value) for key, value in observation.metadata.items()}


def _previous_unmarked(previous: dict[str, object]) -> tuple[str, ...]:
    """The previous retention run's ``partitions_unmarked``, from its observation."""
    value = previous.get(_UNMARKED_KEY) or ()
    return tuple(str(name) for name in value) if isinstance(value, list | tuple) else ()


def _previous_sources_after(previous: dict[str, object]) -> str | None:
    """앞 실행의 원천 정리 위치. 형식이 맞지 않으면 처음부터 읽는다(위치는 성능 힌트일 뿐)."""
    value = previous.get(_SOURCES_RESUME_KEY)
    return value if isinstance(value, str) and value else None


def _previous_sources_deferred_runs(previous: dict[str, object]) -> int:
    value = previous.get(_SOURCES_DEFERRED_RUNS_KEY)
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


@asset(
    name="weather_retention_purge",
    required_resource_keys={"weather_repository"},
    description="보존 기간이 지난 fact/source 이력과 끝난 export attempt(7일)를 매일 정리한다.",
)
def weather_retention_purge(context: AssetExecutionContext) -> dict[str, object]:
    started = time.monotonic()
    runtime = WeatherSettings()
    repository = _run_repository(context)
    previous = _previous_retention_record(context)
    result = run_weather_retention_purge(
        repository=repository,
        retention_days=runtime.retention_days,
        ahead_days=runtime.retention_ahead_days,
        prior_unmarked=_previous_unmarked(previous),
        sources_after=_previous_sources_after(previous),
        prior_sources_deferred_runs=_previous_sources_deferred_runs(previous),
    )
    resume = result[_SOURCES_RESUME_KEY]
    observed = {
        _UNMARKED_KEY: MetadataValue.json(list(result[_UNMARKED_KEY])),
        _SOURCES_RESUME_KEY: (
            MetadataValue.text(str(resume)) if resume else MetadataValue.null()
        ),
        _SOURCES_DEFERRED_RUNS_KEY: MetadataValue.int(
            int(result[_SOURCES_DEFERRED_RUNS_KEY])
        ),
        _EXPORT_ATTEMPTS_RESUME_KEY: MetadataValue.json(
            previous.get(_EXPORT_ATTEMPTS_RESUME_KEY)
        ),
    }
    # Recorded before any Failure below: a failed run materializes nothing,
    # and its lost marks must still reach the next run.  Recorded before the
    # export attempt prune too, so a run cut off in it keeps the fact state.
    context.log_event(AssetObservation(asset_key=context.asset_key, metadata=observed))
    # 끝난 export attempt 정리(7일). fact 보존 결과와 독립이며 실패해도 run을 실패시키지 않는다.
    # 예산은 run 상한(dagster/max_runtime)에서 지금까지 쓴 시간과 여유를 뺀 만큼을 넘지 않는다.
    result["export_attempts"] = run_export_attempt_prune(
        repository=repository,
        budget_seconds=export_attempt_prune_budget(
            max_runtime_seconds=_job_policy(weather_retention_job.name).max_runtime_seconds,
            elapsed_seconds=time.monotonic() - started,
        ),
        resume_after=previous.get(_EXPORT_ATTEMPTS_RESUME_KEY),
    )
    if result["export_attempts"].get("error"):
        context.log.warning(
            "export attempt prune failed: %s", result["export_attempts"]["error"],
        )
    # 다음 실행의 정리 시작 위치. 끝까지 걸었으면 null — 다음 실행은 처음 run부터 다시 걷는다.
    observed[_EXPORT_ATTEMPTS_RESUME_KEY] = MetadataValue.json(
        result["export_attempts"].get("resume_after")
    )
    context.log_event(AssetObservation(asset_key=context.asset_key, metadata=observed))
    try:
        # 하루에 쌓이는 행은 한 번에 지우는 양보다 훨씬 적다. 남으면 다음 날 이어서 지운다.
        for _ in range(5):
            with repository.engine.begin() as connection:
                connection.execute(text("SET LOCAL statement_timeout = '10s'"))
                if not delete_old_loads(connection, COLLECTION_LOAD_TABLES):
                    break
    except Exception as error:
        context.log.warning("collection load purge failed: %s", type(error).__name__)
    if runtime.ops_telemetry_active or runtime.ops_bridge_enabled:
        remaining = _job_policy(weather_retention_job.name).max_runtime_seconds
        budget = min(30.0, remaining - (time.monotonic() - started) - 600.0)
        if budget > 0:
            import asyncio

            try:
                result["operational_telemetry"] = asyncio.run(
                    purge_operational_telemetry(
                        runtime.database_url, budget_seconds=budget,
                        include_bridge=runtime.ops_bridge_enabled,
                    )
                )
            except Exception as error:
                context.log.warning("operational telemetry purge failed: %s", type(error).__name__)
    if result["default_floor"] is None:
        # No forward partition could be created: DEFAULT holds rows and has no
        # floor, and proving one is a full scan this job does not run.
        context.log.warning(
            "DEFAULT partition has rows and no known_at floor; no forward "
            "partition was created. Run scripts/weather_values_forward_partitions.py"
        )
    elif result["rows_outside_any_partition"]:
        # With a floor every DEFAULT row is dated before it: a backfill into a
        # day nobody partitioned, or what predates the floor.  Expected, not an
        # anomaly -- but retention never drops them; the purge script does.
        context.log.info(
            "%s rows (counted up to the cap) are in DEFAULT, all before the floor; "
            "scripts/weather_values_purge_default.py removes them",
            result["rows_outside_any_partition"],
        )
    days = result["forward_partition_days"]
    if days is None or days <= FORWARD_PARTITION_ALERT_DAYS:
        context.log.warning(
            "only %s day(s) of forward partitions remain; facts dated past them are refused",
            days,
        )
    if result["partitions_deferred"] or result["partitions_not_created"]:
        # Lost lock races against ingestion, which never pauses: retried by
        # the next run.  One night of it is normal; see ``retention_status``.
        context.log.warning(
            "retention %s: deferred to the next run -- not dropped %s (overdue %s), "
            "not created %s; lost to %s",
            result["status"],
            result["partitions_deferred"],
            result["partitions_overdue"],
            result["partitions_not_created"],
            result["partition_ddl_losses"],
        )
    if result["pointers_deferred"] or result["sources_deferred"]:
        # 정리 batch가 재시도 끝에도 문장/lock 상한에 졌다. 포인터면 그 밤 만료 일자를 떼지
        # 않았고, 원천이면 진 batch 위치를 다음 실행에 넘겼다(연속이면 partial).
        context.log.warning(
            "retention %s: purge batch deferred -- pointers %s (deleted %s), "
            "sources %s (deleted %s, %s run(s) in a row, resume after %s)",
            result["status"],
            result["pointers_deferred"],
            result["pointers_deleted"],
            result["sources_deferred"],
            result["sources_deleted"],
            result["sources_deferred_runs"],
            result["sources_resume_after"],
        )
    if result["status"] == "failed":
        raise Failure(
            description=(
                "retention made no progress on work already missed on an earlier run: "
                f"overdue {result['partitions_overdue']}, "
                f"not created {result['partitions_not_created']} "
                f"(forward window {days} day(s)); lost to {result['partition_ddl_losses']}"
                + (
                    "; the current-value pointer purge was deferred, so no expired "
                    "day was detached"
                    if result["pointers_deferred"]
                    else ""
                )
            ),
            metadata=result,
        )
    context.add_output_metadata(result)
    return result


#: Dagster ``QueuedRunCoordinatorDaemon``의 dequeue 순서 tag(정수 문자열, 클수록 먼저, 없으면
#: 0, 같은 값은 FIFO). 공용 Dagster(odroid: transport·weather·geo가 instance queue 하나를
#: 나눠 쓴다)에서는 instance 전체의 순서라 다른 테넌트와 같은 척도로 비교된다.
RUN_PRIORITY_TAG = "dagster/priority"
#: 공통 규칙(소유자 결정 2026-11-24, 정본 kor-travel-docker-manager
#: ``docs/dagster-tenant-fairness.md``). 음수·10 초과는 두지 않는다(다른 테넌트를 굶기지 않는다).
#:
#: - 10: 현황(관측·상태)을 1시간 미만 주기로 갱신하는 정기 수집·상태 적재.
#: - 5: 시간 단위로 바뀌는 값(예보·관측 등)을 하루 미만 주기로 갱신하는 정기 수집(1시간 미만
#:   주기여도 현황이 아니면 5).
#: - 0: 그 밖 전부 — 기준 자료(주기와 무관), 하루 이상 주기, backfill·전체 재적재,
#:   정리·유지보수·검증·export, 수동·관리자 일괄 실행.
PRIORITY_REALTIME = 10
PRIORITY_HOURLY = 5
PRIORITY_BATCH = 0
#: 정의한 모든 job의 분류 — 이 표가 정본이다. 값은 job tags에 실려 schedule·sensor·Launchpad·
#: 재실행(native·infra retry) 모든 경로의 run tag가 된다 — 정기 수집 job을 사람이 다시 띄운 run도
#: 그 job의 값이다. ``_job_tags``는 분류 없는 job을 import 시점에 거부하고,
#: tests/test_run_priority.py가 정의된 모든 job과 표, 실제 schedule 주기와 값을 대조한다.
JOB_PRIORITIES: Mapping[str, int] = MappingProxyType({
    # 10 — 지역별 특보 발표 관측, 5분(*/5). 연속 실패 차단기가 열리면 간격만 늘어난다.
    "kma_regional_alert_events_job": PRIORITY_REALTIME,
    # 5 — 매시: 초단기예보(:00)·특보(:05)·초단기실황(:20)·AirKorea(:35).
    "kma_ultra_short_forecast_job": PRIORITY_HOURLY,
    "kma_weather_alerts_job": PRIORITY_HOURLY,
    "kma_ultra_short_nowcast_job": PRIORITY_HOURLY,
    "airkorea_weather_job": PRIORITY_HOURLY,
    # 5 — 단기예보 3시간(발표 8회/일).
    "kma_short_forecast_job": PRIORITY_HOURLY,
    # 0 — 중기예보 하루 1회(18시, 2026-11-27부터 — 그 전 06/18 12시간 주기는 5). 하루 이상 주기다.
    "kma_mid_forecast_job": PRIORITY_BATCH,
    # 5 — 지역 원천 넷, 12시간(05/17 정규 + 실패 때만 보충 tick).
    **{collection.job_name: PRIORITY_HOURLY for collection in REGIONAL_COLLECTIONS},
    # 외부 provider: schedule이 있는(sweep하는) 것은 3시간 → 5, schedule 없는 나머지는 관리자
    # 수동 실행만 가능하므로 0. slow 집합에 넣어 schedule이 생기면 함께 5가 된다.
    **{
        collection.job_name: (
            PRIORITY_HOURLY
            if collection in SCHEDULED_EXTERNAL_COLLECTIONS
            else PRIORITY_BATCH
        )
        for collection in EXTERNAL_COLLECTIONS
    },
    # 0 — 정리: 일별 보존(01:45), 단기예보 정리(10분 주기지만 수집이 아닌 정리).
    "weather_retention_job": PRIORITY_BATCH,
    # 0 — export 일괄 퇴역·artifact GC(매시 :52지만 정리). tag는 export_maintenance가 job 정의에
    # 직접 단다(이 모듈을 import할 수 없다) — 이 값과의 일치는 시험이 본다.
    weather_export_maintenance_job.name: PRIORITY_BATCH,
    # 상세 상태 Valkey 적재(ADR-107). tag는 detail_state가 job 정의에 직접 단다.
    # 10 — 위치·관측·요약(:26·:41): 1시간 미만 주기 상태 적재(공통 규칙).
    "weather_detail_state_current_job": PRIORITY_REALTIME,
    # 5 — 예보(매시 :28).
    "weather_detail_state_forecast_job": PRIORITY_HOURLY,
    # 0 — 6개월 주소 갱신(10분 sensor가 대상 유무만 본다). job·sensor는 common
    # ``address_refresh_definitions``가 만들어 여기서 tag를 달 수 없다 — tag 생략 = 0이다.
    "address_refresh_job": PRIORITY_BATCH,
})
#: tag를 이 저장소가 달지 않는 job(common 소유). 표 값은 생략과 같은 0이어야 한다.
COMMON_OWNED_JOBS = frozenset({"address_refresh_job"})
if not set(JOB_PRIORITIES.values()) <= {PRIORITY_BATCH, PRIORITY_HOURLY, PRIORITY_REALTIME}:
    raise RuntimeError(f"{RUN_PRIORITY_TAG}는 0·5·10만 씁니다: {dict(JOB_PRIORITIES)}")
if any(JOB_PRIORITIES[name] != PRIORITY_BATCH for name in COMMON_OWNED_JOBS):
    raise RuntimeError("common 소유 job은 tag를 달 수 없으므로 0으로만 분류합니다.")
if weather_export_maintenance_job.tags.get(RUN_PRIORITY_TAG) != str(
    JOB_PRIORITIES[weather_export_maintenance_job.name]
):
    raise RuntimeError("export 정리 job의 dagster/priority가 JOB_PRIORITIES와 다릅니다.")
if any(
    job.tags.get(RUN_PRIORITY_TAG) != str(JOB_PRIORITIES[job.name]) for job in DETAIL_STATE_JOBS
):
    raise RuntimeError("상세 상태 job의 dagster/priority가 JOB_PRIORITIES와 다릅니다.")


#: 모든 작업이 같은 asset graph를 사용하도록 자산을 한 번만 선언한다.
_ASSETS = [
    kma_ultra_short_nowcast_sync,
    kma_ultra_short_forecast_sync,
    kma_short_forecast_sync,
    kma_mid_forecast_sync,
    kma_weather_alerts_sync,
    kma_regional_alert_events_sync,
    airkorea_weather_sync,
    *_EXTERNAL_PROVIDER_ASSETS,
    khoa_beach_index_sync,
    krforest_mountain_sync,
    krforest_dust_sync,
    krforest_wildfire_sync,
    kma_mountain_forecast_sync,
    krex_restarea_sync,
    weather_retention_purge,
]

_unresolved_kma_ultra_short_nowcast_job = _jobs.asset_job(
    "kma_ultra_short_nowcast_job",
    selection=[kma_ultra_short_nowcast_sync],
)
_unresolved_kma_ultra_short_forecast_job = _jobs.asset_job(
    "kma_ultra_short_forecast_job",
    selection=[kma_ultra_short_forecast_sync],
)
_unresolved_kma_short_forecast_job = _jobs.asset_job(
    "kma_short_forecast_job",
    selection=[kma_short_forecast_sync],
)
_unresolved_kma_mid_forecast_job = _jobs.asset_job(
    "kma_mid_forecast_job",
    selection=[kma_mid_forecast_sync],
)
_unresolved_kma_weather_alerts_job = _jobs.asset_job(
    "kma_weather_alerts_job",
    selection=[kma_weather_alerts_sync],
)
_unresolved_kma_regional_alert_events_job = _jobs.asset_job(
    "kma_regional_alert_events_job",
    selection=[kma_regional_alert_events_sync],
)
_unresolved_airkorea_job = _jobs.asset_job(
    "airkorea_weather_job",
    selection=[airkorea_weather_sync],
)
_unresolved_external_jobs = {
    collection.slug: _jobs.asset_job(
        collection.job_name,
        selection=[asset_def],
        tags={EXTERNAL_RUN_GROUP_TAG: collection.run_group},
    )
    for collection, asset_def in zip(EXTERNAL_COLLECTIONS, _EXTERNAL_PROVIDER_ASSETS, strict=True)
}
_unresolved_retention_job = _jobs.asset_job(
    "weather_retention_job",
    selection=[weather_retention_purge],
)
_unresolved_regional_jobs = {
    collection.job_name: _jobs.asset_job(
        collection.job_name,
        selection=[collection.asset],
        tags={EXTERNAL_RUN_GROUP_TAG: REGIONAL_RUN_GROUP},
    )
    for collection in REGIONAL_COLLECTIONS
}

# Resolve the asset job before exposing it from ``Definitions``.  Passing an
# ``UnresolvedAssetJobDefinition`` directly emits a deprecation warning today
# and becomes an error in newer Dagster releases.
_resources = {
    "kma_client": KmaClientResource(),
    "khoa_client": KhoaResource(),
    "krex_client": KrexResource(),
    "kma_apihub_client": KmaApiHubResource(),
    "krforest_client": KrforestResource(),
    "weather_repository": WeatherRepositoryResource(),
    "airkorea_client": AirKoreaResource(),
    "external_weather": ExternalWeatherProviderResource(),
}


_resolve_job = asset_job_resolver(
    assets=_ASSETS, resources=_resources, executor_def=SINGLE_PROCESS_EXECUTOR
)


kma_ultra_short_nowcast_job = _resolve_job(_unresolved_kma_ultra_short_nowcast_job)
kma_ultra_short_forecast_job = _resolve_job(_unresolved_kma_ultra_short_forecast_job)
kma_short_forecast_job = _resolve_job(_unresolved_kma_short_forecast_job)
kma_mid_forecast_job = _resolve_job(_unresolved_kma_mid_forecast_job)
kma_weather_alerts_job = _resolve_job(_unresolved_kma_weather_alerts_job)
kma_regional_alert_events_job = _resolve_job(_unresolved_kma_regional_alert_events_job)
airkorea_job = _resolve_job(_unresolved_airkorea_job)
external_weather_jobs = {
    key: _resolve_job(unresolved) for key, unresolved in _unresolved_external_jobs.items()
}
weather_retention_job = _resolve_job(_unresolved_retention_job)
regional_weather_jobs = {
    name: _resolve_job(unresolved) for name, unresolved in _unresolved_regional_jobs.items()
}

# The three hourly jobs that publish into the AirKorea station anchors run one
# after another, not together: 초단기예보 at :00, 초단기실황 at :20, AirKorea at
# :35.  They take the same ``location:<id>`` advisory locks, and the KMA two
# also walk the same targets in the same order -- started on one tick, the
# second ran a few seconds behind the first and lost a lock wait on the same
# station.  Shared Dagster 2026-10-08..12 (96 runs each): all 13 nowcast
# failures were that ``LockNotAvailable`` with the ultra-short forecast still
# running, and both AirKorea lock failures were inside its tail.  The owner
# chose on 2026-10-06 not to add per-location skip to more jobs, so the jobs
# are kept apart instead of taught to skip.
#
# Measured then (start to end, success): ultra-short forecast p50 6.4 /
# p95 13.9 / max 24.3 min, ended past :20 once in 95 runs; nowcast p50 2.5 /
# p95 7.1 / max 12.5 min; AirKorea p50 1.7 / p95 12.0 / max 18.4 min.
#
# :20 gives the nowcast this hour's observation.  python-kma-api serves
# 초단기실황 base HH:00 from HH:15 (ULTRA_SRT_NCST_DELAY; KMA posts it around
# HH:10), so the tick asks for the HH:00 reading twenty minutes after it was
# taken instead of the previous hour's.  When KMA is late the run falls back to
# the previous hour after a few empty grids (``kma_weather.NowcastBase``).
hourly_kma_ultra_short_nowcast_schedule = _weather_schedule(
    name="hourly_kma_ultra_short_nowcast",
    cron_schedule="20 * * * *",
    job=kma_ultra_short_nowcast_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

hourly_kma_ultra_short_forecast_schedule = _weather_schedule(
    name="hourly_kma_ultra_short_forecast",
    cron_schedule="0 * * * *",
    job=kma_ultra_short_forecast_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

# python-kma-api's VILAGE_PUBLISH_HOURS: 단기예보 only actually publishes eight
# times a day (KST 02/05/08/11/14/17/20/23), each covering the next ~3 days.
# Fetching it hourly like the other two datasets bought nothing but 3x the
# quota spend -- 16 of every 24 hourly calls would have returned a response
# identical to the one already staged. :15 clears VILAGE_FCST_DELAY (10min).
kma_short_forecast_schedule = _weather_schedule(
    name="kma_short_forecast_publish_hours",
    cron_schedule="15 2,5,8,11,14,17,20,23 * * *",
    job=kma_short_forecast_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

# python-kma-api's MID_FCST_PUBLISH_HOURS: 중기예보 publishes once a day at
# 18 KST since 2026-11-27 (06/18 until 2026-11-26; data.go.kr: "2026.11.26. 이후
# 18시 1회 발표" -- the 06:30 run then fetched an empty 06 issuance).  Until
# some target carries mid region codes (env TARGETS or admin metadata) the run
# records a skip with that reason rather than failing -- kept scheduled so
# configuring a region later needs no code change.
kma_mid_forecast_schedule = _weather_schedule(
    name="kma_mid_forecast_publish_hours",
    cron_schedule="30 18 * * *",
    job=kma_mid_forecast_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Advisories can be issued at any time, so this stays hourly like the two
# ultra-short datasets; offset five minutes past the ultra-short forecast so
# the two do not start on the same tick.  It still overlaps that run's tail;
# its station publishes skip a held location (ingest_skip_locked) instead of
# waiting on it.
hourly_kma_weather_alerts_schedule = _weather_schedule(
    name="hourly_kma_weather_alerts",
    cron_schedule="5 * * * *",
    job=kma_weather_alerts_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

# 발표 관측은 WeatherValue export가 아니므로 별도 schedule을 사용한다. 이전 실행이 남아 있으면
# tick을 합치고, 같은 오류로 연속 실패하면 간격을 늘린다(alert_schedule).
regional_alert_events_schedule = build_regional_alert_events_schedule(
    kma_regional_alert_events_job
)

# :35, after the nowcast (see the ultra-short schedules above).  It is also
# fresher than the old :10: AirKorea posts a station's HH:00 reading somewhere
# around HH:10-HH:13, and on 2026-10-11..12 a :10-:11 fetch got the previous
# hour for about half the sampled stations while a :13-:14 fetch got the
# current hour for all of them.  Of the :30 jobs, the mid forecast (18)
# took at most 1.4 min and the regional sweep (05/17) writes its own
# khoa-/krforest-/krex- anchors, not stations.
hourly_airkorea_weather_schedule = _weather_schedule(
    name="hourly_airkorea_weather",
    cron_schedule="35 * * * *",
    job=airkorea_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Every three hours, not hourly. Free-tier quotas are a budget per month, and
# these providers are supplementary to KMA: spending that budget on eight sweeps
# a day instead of twenty-four is what lets each sweep still cover the country
# rather than a thin sample of it. Hourly is also what the throughput could not
# sustain -- a sweep that is throttled into taking hours cannot usefully be
# asked for again sixty minutes later.
#
# 동일 분에 아홉 작업의 시작 비용이 몰리지 않도록 3시간 주기 안에서 분산한다.
# provider 순서나 활성화 여부가 바뀌어도 다른 provider의 phase는 움직이지 않는다.
# 각 provider의 하루 8회 예약과 run-group 제한·중복 예약 병합은 유지한다.
_EXTERNAL_PHASE_MINUTES = {
    "weatherapi": 7,
    "openweathermap": 27,
    "open_meteo": 47,
    "visual_crossing": 67,
    "tomorrow_io": 87,
    "weatherbit": 107,
    "weatherstack": 127,
    "accuweather": 147,
    "wttr_in": 167,
}
# 분리한 provider(W-EXP-SPLIT-01)의 current는 provider phase 그대로, forecast는
# ``split_forecast_offset_minutes`` 뒤(기존 20분 간격 phase 사이의 빈 10분 자리)다.
# schedule은 ``SCHEDULED_EXTERNAL_COLLECTIONS``(slow 그룹)에만 만든다 — 정의부 주석.
external_weather_schedules = [
    _weather_schedule(
        name=collection.schedule_name,
        cron_schedule=staggered_cron(
            interval_minutes=180, phase_minutes=collection.phase_minutes
        ),
        job=external_weather_jobs[collection.slug],
        execution_timezone="Asia/Seoul",
        default_status=DefaultScheduleStatus.RUNNING,
    )
    for collection in SCHEDULED_EXTERNAL_COLLECTIONS
]


# Twice a day.  These three sources publish a few times a day at most; asking
# hourly would multiply an already 3M-fact-per-day pipeline for readings that
# have not changed.  Each source is its own job (see ``RegionalCollection``):
# one source's failure no longer holds back the others' promotion.  The
# catch-up hours run only when the regular tick left no SUCCESS behind.
regional_weather_schedules = [
    _weather_schedule(
        name=collection.schedule_name,
        cron_schedule=collection.cron_schedule,
        status_cron_schedule=collection.regular_cron_schedule,
        job=regional_weather_jobs[collection.job_name],
        should_execute=_regional_catch_up_gate(collection),
        execution_timezone="Asia/Seoul",
        default_status=DefaultScheduleStatus.RUNNING,
    )
    for collection in REGIONAL_COLLECTIONS
]

# 01:45 KST는 기존 실측(2026-10-04..07)의 저부하 시각으로 유지한다.
# 외부 수집의 phase 분산 후에는 이 시간에도 실행이 시작될 수 있다.
# retention의 짧은 lock/재시도·다음 실행으로 연기하는 계약을 유지하고,
# 새 시간표의 실제 부하를 측정한 뒤 필요할 때 별도로 조정한다.
daily_weather_retention_schedule = _weather_schedule(
    name="daily_weather_retention",
    cron_schedule="45 1 * * *",
    job=weather_retention_job,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)


# 놓친 정규 tick 보충(common ``kortravelcommon.dagster_catch_up``, 원천은 옛 ``schedule_catch_up``).
# 배포 중 Weather schedule pause처럼 정규 tick이
# 아예 평가되지 않았을 때만 보충 schedule이 run을 만든다. 정규 schedule의 cron은 그대로 둔다 —
# Manager plane watchdog이 "k주기 동안 성공 없음"의 창을 cron 최대 간격으로 잡으므로, 단기예보
# cron에 보충 시각을 섞으면 그 창이 9.5시간에서 3.5시간으로 줄어 실패 한 번에 경보가 난다.
# 3시간 이상 주기 schedule만 둔다. 매시·더 잦은 schedule은 다음 tick이 한 시간 안에 오고, 지난
# 시각 실황은 늦게 돌려도 되찾지 못한다. 외부 provider sweep(3시간)은 provider마다 하루 8회
# 예약을 유지하는 결정이 있어 넣지 않았다. 보충 시각은 다음 정규 tick 전까지다: 단기예보는 3시간
# 간격이라 +1·+2시간, 하루 1회인 중기예보는 빠지면 다음 날 18:30까지 갱신이 없어 19:30~00:30 매시,
# 보존 정리는 저부하 시간대 안인 02:45~04:45 매시.
MISSED_TICK_CATCH_UPS = {
    schedule.name: CatchUpCron.from_regular(
        schedule.cron_schedule, delays, timezone=schedule.execution_timezone
    )
    for schedule, delays in (
        (kma_short_forecast_schedule, (1, 2)),
        (kma_mid_forecast_schedule, (1, 2, 3, 4, 5, 6)),
        (daily_weather_retention_schedule, (1, 2, 3)),
    )
}


def _catch_up_metadata(regular_name: str) -> dict[str, str]:
    """수집 화면이 읽는 표시. 보충 일정은 화면에서 바꿀 수 없어 cron은 계산한 값 그대로다."""
    name = f"{regular_name}{CATCH_UP_SUFFIX}"
    SCHEDULE_SETTINGS.cron(name, MISSED_TICK_CATCH_UPS[regular_name].catch_up_cron)
    return SCHEDULE_SETTINGS.metadata(name)


missed_tick_catch_up_schedules = [
    catch_up_schedule(
        regular=schedule,
        catch_up=MISSED_TICK_CATCH_UPS[schedule.name],
        project="weather",
        location_name=LOCATION_NAME,
        default_status=DefaultScheduleStatus.RUNNING,
        metadata=_catch_up_metadata(schedule.name),
    )
    for schedule in (
        kma_short_forecast_schedule, kma_mid_forecast_schedule, daily_weather_retention_schedule,
    )
]


_COLLECTION_JOBS = [
    kma_ultra_short_nowcast_job,
    kma_ultra_short_forecast_job,
    kma_short_forecast_job,
    kma_mid_forecast_job,
    kma_weather_alerts_job,
    kma_regional_alert_events_job,
    airkorea_job,
    *external_weather_jobs.values(),
    *regional_weather_jobs.values(),
    weather_retention_job,
]


defs = Definitions(
    assets=_ASSETS,
    jobs=[*_COLLECTION_JOBS, address_refresh_job, weather_export_maintenance_job],
    schedules=[
        hourly_kma_ultra_short_nowcast_schedule,
        hourly_kma_ultra_short_forecast_schedule,
        kma_short_forecast_schedule,
        kma_mid_forecast_schedule,
        hourly_kma_weather_alerts_schedule,
        regional_alert_events_schedule,
        hourly_airkorea_weather_schedule,
        # job은 이 schedule로 등록된다(ADR-107 상세 상태 Valkey 적재).
        *DETAIL_STATE_SCHEDULES,
        *external_weather_schedules,
        *regional_weather_schedules,
        daily_weather_retention_schedule,
        weather_export_maintenance_schedule,
        *missed_tick_catch_up_schedules,
    ],
    resources=_resources,
    # 이름 붙은 job은 모두 자기 executor를 SINGLE_PROCESS_EXECUTOR로 정한다. 이 기본값은 그 밖의
    # job — asset graph의 Materialize(``__ASSET_JOB``)와 common ``address_refresh_job`` — 에 쓰인다.
    # 예전 기본값(multiprocess, max_concurrent 1)은 직렬이면서 step마다 자식 프로세스를 띄웠다
    # (``runtime`` 설명). 일시 오류 재시도 대기는 op 안에서 하므로 종료 요청을 막지 않는다.
    executor=SINGLE_PROCESS_EXECUTOR,
    sensors=[
        address_refresh_sensor,
        weather_sync_recovery_sensor,
        weather_export_publisher_sensor,
        *optional_recovery_sensors(
            {job.name: (job, _job_policy(job.name)) for job in _COLLECTION_JOBS}
        ),
    ],
)
