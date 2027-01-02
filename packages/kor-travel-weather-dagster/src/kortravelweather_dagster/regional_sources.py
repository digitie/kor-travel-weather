"""전국 단위 관측망(해양·산악·고속도로) 수집.

These three sources share a shape that none of the existing ones have: one call
returns every station in the country, and each row carries its own coordinates.
There is no catalog dataset to refresh separately and no per-location fan-out,
so the run is a bounded fetch followed by short publication transactions. That is
why they share :func:`publish_regional_records` instead of each growing its own
copy of the anchor-creation and publish protocol.

They are collected on their own low-frequency schedule.  The hourly path
already produces about three million facts a day; these add stations rather
than replacing any, and a source that updates a few times a day does not become
more accurate by being asked every hour.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from functools import wraps
from typing import Any

from kortravelweather.area_forecast_store import (
    publish_mountain_forecasts,
    publish_wildfire_risk,
    wildfire_location_coverage,
)
from kortravelweather.metrics import (
    initialize_schema_drift,
    observe_schema_drift,
    provider_request,
)
from kortravelweather.models import WeatherLocation, WeatherValue, kst_now
from kortravelweather.providers import is_schema_drift, redact_secrets
from kortravelweather.providers.khoa import (
    KHOA_BEACH_INDEX_DATASET,
    KHOA_PROVIDER,
    beach_index_source_record,
    beach_index_to_weather_values,
    beach_location,
    fetch_beach_index,
)
from kortravelweather.providers.kma_mountain import (
    KMA_APIHUB_PROVIDER,
    KMA_MOUNTAIN_DATASET,
    MountainForecastNotApproved,
    fetch_mountain_forecasts,
)
from kortravelweather.providers.krex import (
    KREX_PROVIDER,
    KREX_RESTAREA_DATASET,
    UpstreamBlocked,
    fetch_restarea_weather,
    restarea_location,
    restarea_source_record,
    restarea_weather_to_weather_values,
    upstream_block,
)
from kortravelweather.providers.krforest import (
    KRFOREST_MOUNTAIN_DATASET,
    KRFOREST_PROVIDER,
    fetch_mountain_weather,
    mountain_source_record,
    mountain_weather_to_weather_values,
)
from kortravelweather.providers.krforest import (
    station_location as mountain_station_location,
)
from kortravelweather.providers.krforest_dust import (
    KRFOREST_DUST_DATASET,
    DustCatalogUnavailable,
    dust_source_record,
    dust_to_weather_values,
    fetch_dust,
    pair_with_stations,
)
from kortravelweather.providers.krforest_dust import (
    station_location as dust_station_location,
)
from kortravelweather.providers.krforest_wildfire import (
    KRFOREST_WILDFIRE_DATASET,
    fetch_wildfire_risk,
    wildfire_regions,
    wildfire_source_record,
)
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings
from kortravelweather.sync_catalog import WEATHER_CAUSES

from . import chunked_publish
from .transient_retry import FINAL_TRANSIENT_ATTEMPT, is_transient_network_error

logger = logging.getLogger(__name__)

# 형식 변경 counter를 0으로 먼저 내보낸다(``initialize_schema_drift``). 청정넷은 warn 모드라 run이
# 성공하고 이 counter가 유일한 신호다 — 첫 증가가 1로 나타나면 ``increase()``가 보지 못한다.
initialize_schema_drift(
    (
        (KHOA_PROVIDER, KHOA_BEACH_INDEX_DATASET),
        (KREX_PROVIDER, KREX_RESTAREA_DATASET),
        (KRFOREST_PROVIDER, KRFOREST_MOUNTAIN_DATASET),
        (KRFOREST_PROVIDER, KRFOREST_DUST_DATASET),
        (KRFOREST_PROVIDER, KRFOREST_WILDFIRE_DATASET),
        (KMA_APIHUB_PROVIDER, KMA_MOUNTAIN_DATASET),
    )
)


def _failed_run_error(exc: BaseException) -> str:
    """failed run의 ``error``: ``[원인 라벨] 가린 메시지``(1000자 상한)."""
    return WEATHER_CAUSES.with_prefix(exc, str(redact_secrets(str(exc))))[:1000]


def _record_fetch_failure(
    repository: WeatherRepository, provider: str, dataset: str, exc: BaseException
) -> None:
    """sync run 행을 만들기 전(전국 bulk fetch)에 실패한 수집도 failed run으로 남긴다.

    W4 opt-in이 꺼진 배포에서는 run 행을 게시 단계(``publish_regional_records``)에서야 만든다.
    그 앞의 fetch에서 원천 형식 변경(``*SchemaDriftError``)·해석 실패·네트워크 오류가 나면 예전에는
    Dagster 실패와 provider 요청 metric에만 남고 ``weather_sync_runs``·
    ``ktw_sync_runs_finished_total{status="failed"}``·그 경보에는 드러나지 않았다. 기록 실패가
    원래 오류를 가리지 않게 한다. DNS·연결·timeout 같은 일시 오류는 Dagster가 다시 시도하므로
    (``transient_retry``) 마지막 시도에서만 남긴다.

    실패마다 failed run을 하나씩 남긴다(감사 기록). 같은 원인이 이어져도 다시 울리지 않게 하는 것은
    상태 경보(``ktw_sync_failing``, API가 최신 run에서 계산)의 몫이다 — 여기서 같은 원인을 건너뛰면
    최근 48시간 창 밖으로 마지막 failed run이 밀려나 성공 없이 경보가 풀린다. 오류는
    ``[원인 라벨] 가린 메시지``로 남는다(:data:`kortravelweather.sync_catalog.WEATHER_CAUSES`).
    """
    error = _failed_run_error(exc)
    try:
        run = repository.start_sync_run(provider=provider, dataset_key=dataset)
        repository.finish_sync_run(run.run_id, status="failed", error=error)
    except Exception as record_error:
        logger.warning(
            "regional_fetch_failure_record_failed provider=%s dataset=%s error=%s",
            provider, dataset, type(record_error).__name__,
        )


def _regional_source_attempt(provider: str, dataset: str, *, location_values: bool = True):
    """W4 opt-in일 때 bulk fetch 실패도 원래 native 수집 시도로 남긴다.

    라이브러리 형식 변경(``*SchemaDriftError``, krex ``ENVELOPE_DRIFT`` 포함)으로 실패하면
    ``ktw_provider_schema_drift_total``도 센다. 라이브러리 검사는 weather의
    ``report_schema_drift``를 거치지 않아 이 자리에서 세지 않으면 경보가 울리지 않는다.

    ``location_values=False``는 구역·지점 표에만 저장하는 자료다. 위치별 내보내기에 들어가지
    않으므로 상태·내보내기용 run을 미리 만들지 않는다.
    """
    def decorate(function):
        attempt = _attempt(function, provider, dataset, location_values)

        @wraps(function)
        def execute(*args, **kwargs):
            try:
                return attempt(*args, **kwargs)
            except Exception as exc:
                if is_schema_drift(exc):
                    observe_schema_drift(provider, dataset)
                raise
        return execute
    return decorate


def _attempt(function, provider: str, dataset: str, location_values: bool):
    """수집 시도 본체: run 행을 만들고, 실패하면 failed로 닫는다."""
    def execute(*args, **kwargs):
        repository = kwargs["repository"]
        settings = kwargs.get("settings") or WeatherSettings()
        exports = settings.service_exports_enabled and settings.service_export_artifact_root
        # 실제 repository의 명시 opt-in만 사용한다. 기본 OFF 시험/호출에서
        # duck-typed repository의 __getattr__까지 호출하지 않는다.
        if (
            not location_values
            or not isinstance(repository, WeatherRepository)
            or not (repository.export_status_enabled or exports)
            or provider not in settings.enabled_providers
        ):
            try:
                return function(*args, **kwargs)
            except Exception as exc:
                if (
                    isinstance(repository, WeatherRepository)
                    and provider in settings.enabled_providers
                    and not getattr(exc, "weather_sync_run_recorded", False)
                    and (
                        not is_transient_network_error(exc)
                        or FINAL_TRANSIENT_ATTEMPT.get()
                    )
                ):
                    _record_fetch_failure(repository, provider, dataset, exc)
                raise
        run = repository.start_sync_run(
            provider=provider, dataset_key=dataset,
            **({"export_cohort_required": True} if exports else {}),
        )
        try:
            extra = {}
            if exports:
                from kortravelweather.export_sdk_collection import prepare_sdk_collection

                extra["_source_export"] = prepare_sdk_collection(
                    repository, run_id=run.run_id, provider=provider, dataset_key=dataset,
                    artifact_root=settings.service_export_artifact_root,
                )
            result = function(*args, **kwargs, _status_run=run, **extra)
            if result.get("skipped"):
                repository.finish_sync_run(
                    run.run_id, status="failed",
                    error="원천 수집이 자료 확보 없이 생략되었습니다.",
                )
            return result
        except Exception as exc:
            repository.finish_sync_run(
                run.run_id, status="failed", error=_failed_run_error(exc),
            )
            raise
    return execute


def skipped_when_disabled(provider: str, settings: WeatherSettings) -> dict[str, Any] | None:
    """Return a skip result when the operator has not enabled this provider.

    The dedicated Korean-source assets historically ran on their schedule alone
    and ignored ``enabled_providers``, which only gated the external HTTP
    adapters.  These three appear in that list, so an operator who removes one
    expects collection to stop -- a list called "enabled providers" that does
    not disable anything is worse than no list.

    Skipping is reported rather than raising: a provider that is off on purpose
    is not a failed run, and a red schedule every twelve hours trains people to
    ignore it.
    """
    if provider in settings.enabled_providers:
        return None
    return {
        "provider": provider,
        "skipped": True,
        "reason": "provider가 KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS에 없습니다.",
        "records_fetched": 0,
        "values_loaded": 0,
    }


class NothingPublished(RuntimeError):
    """수집이 값을 하나도 게시하지 못했다(``fail_if_nothing``).

    ``failure_kind``는 ``nothing_published``이고 원인 라벨은 ``upstream_empty``다
    (:data:`kortravelweather.sync_catalog.WEATHER_CAUSES`).
    """

    failure_kind = "nothing_published"


def publish_regional_records(
    *,
    repository: WeatherRepository,
    provider: str,
    dataset_key: str,
    records: Sequence[Any],
    to_location: Callable[[Any], WeatherLocation | None],
    to_values: Callable[..., list[WeatherValue]],
    build_source_record: Callable[..., dict[str, Any]],
    max_values: int,
    sync_run: Any | None = None,
    source_export: Any | None = None,
    fail_if_nothing: bool = False,
    requests_fetched: int = 1,
    note: str | None = None,
) -> dict[str, Any]:
    """Create any missing anchors, then publish one run's worth of values.

    ``fail_if_nothing``: 게시한 값이 하나도 없으면 run을 success 대신 failed로 닫는다
    (:class:`NothingPublished`). 청정넷처럼 원천 검사를 warn으로 둔 수집이 빈 결과를 성공으로
    보고하지 않게 한다.

    ``note``: 값은 게시했지만 원천 요청 일부가 실패했을 때 그 내용. 성공한 run의 ``error``에
    남는다. ``partial``로 닫지 않는 것은 그러면 받은 값도 승인되지 않기 때문이다.

    Anchors are insert-only, matching the AirKorea catalog path: an
    administrator may disable or annotate a station without the next collection
    silently restoring it.
    """
    if max_values <= 0:
        raise ValueError("max_values는 양수여야 합니다.")

    fetched_at = datetime.now(UTC)
    run = sync_run or repository.start_sync_run(
        provider=provider, dataset_key=dataset_key, locations_total=len(records)
    )
    try:
        if sync_run is not None:
            repository.set_sync_run_locations_total(run.run_id, len(records))
        sources: list[dict[str, Any]] = []
        values: list[WeatherValue] = []
        chunk_locations: set[str] = set()
        source_count = 0
        value_count = 0
        published = 0
        anchored = 0
        skipped_without_coordinates = 0
        skipped_without_values = 0
        disabled = 0
        truncated = False
        latest_sources = {}
        if source_export is not None and source_export.complete:
            # 청정넷처럼 시간별 관측이 여러 개인 source도 native 이력은 모두 저장한다.
            # 승인 current에는 최신 원천 한 건만 사용하며 임의로 관측 시각을 만들지 않는다.
            try:
                for record in records:
                    candidate = to_location(record)
                    if candidate is not None:
                        if (
                            candidate.location_id not in source_export.plans
                            and candidate.location_id not in source_export.ignored_ids
                        ):
                            # 처음 발견한 station은 먼저 canonical catalog에 남긴다.
                            # 다음 수집의 사전 roster로 승인하기 전에는 과거 전체 집합을 유지한다.
                            source_export.invalidate("unknown_station")
                            latest_sources.clear()
                            break
                        observed = getattr(record[0] if isinstance(record, tuple) else record,
                                           "observed_at", None)
                        previous = latest_sources.get(candidate.location_id)
                        if observed is not None and (previous is None or observed > previous[0]):
                            latest_sources[candidate.location_id] = (observed, record)
            except Exception:
                # 선행 export 검사 때문에 원래 native chunk의 commit 시점을 앞당겨
                # 실패시키지 않는다. 본래 순회에서 같은 원천에 도달할 때 실패한다.
                source_export.invalidate("precheck_error")
                latest_sources.clear()

        def flush() -> None:
            nonlocal published
            if not values:
                return
            published += repository.ingest_batch(source_records=sources, values=values)
            sources.clear()
            values.clear()
            chunk_locations.clear()

        for record in records:
            location = to_location(record)
            if location is None:
                skipped_without_coordinates += 1
                continue
            existing = repository.get_location(location.location_id)
            if existing is None:
                try:
                    existing = repository.create_location(location)
                except ValueError:
                    # Another worker inserted the same deterministic id; read
                    # its canonical row rather than overwriting it.
                    existing = repository.get_location(location.location_id)
            if existing is None:
                continue
            if not existing.enabled:
                disabled += 1
                continue
            anchored += 1
            # The lineage record is built first because every value has to name
            # it; a value cannot be created and then re-pointed, since its own
            # identity is derived from the source key.
            source = {
                **build_source_record(
                    record, location_id=existing.location_id, fetched_at=fetched_at
                ),
                "run_id": run.run_id,
            }
            station_values = to_values(
                record,
                location_id=existing.location_id,
                source_record_key=source["source_record_key"],
                known_at=fetched_at,
            )
            if not station_values:
                skipped_without_values += 1
                # A station that reported nothing usable leaves no lineage
                # record either, or the run would publish provenance for facts
                # that do not exist.
                continue
            # The budget cuts between stations, never inside one: half a
            # station's readings, published as if complete, is worse than
            # fewer stations.
            if value_count + len(station_values) > max_values:
                truncated = True
                break
            export_latest = latest_sources.get(existing.location_id)
            if (
                source_export is not None and source_export.complete
                and existing.location_id in source_export.plans
                and (dataset_key == KHOA_BEACH_INDEX_DATASET
                     or (export_latest is not None and export_latest[1] is record))
            ):
                # 기존 native batch와 동일한 source/fact를 한 번만 ingest한다.
                flush()
                published += source_export.collector.ingest(
                    source_export.plans.pop(existing.location_id),
                    record=source, values=station_values,
                )
                source_count += 1
                value_count += len(station_values)
                continue
            # 전체 원천의 정규화 결과를 쌓지 않고 현재 chunk만 보관한다.
            # 하나의 원천 관측과 그 metric set은 같은 transaction에 둔다.
            if values and (
                (
                    existing.location_id not in chunk_locations
                    and len(chunk_locations) >= chunked_publish.PUBLISH_CHUNK_LOCATIONS
                )
                or len(values) + len(station_values) > chunked_publish.PUBLISH_CHUNK_VALUES
            ):
                flush()
            sources.append(source)
            values.extend(station_values)
            chunk_locations.add(existing.location_id)
            source_count += 1
            value_count += len(station_values)

        # 늦은 원천 변환/게시 실패 뒤에도 이전 chunk와 그 저장량은 남는다.
        # 모든 source는 위에서 facts와 함께 게시했으므로 finish에는 빈 묶음만 전달한다.
        flush()
        if fail_if_nothing and value_count == 0:
            raise NothingPublished(
                f"{provider}/{dataset_key}: {len(records)}건을 받았지만 게시한 값이 없습니다."
            )
        if source_export is not None:
            source_export.finish()
        loaded, finished = repository.publish_and_finish(
            run_id=run.run_id,
            source_records=[],
            values=[],
            grids_fetched=0,
            requests_fetched=requests_fetched,
            values_loaded_offset=published,
            error=note,
        )
        if finished.status != "success":
            raise RuntimeError(f"{provider} run ownership을 잃었습니다.")
    except Exception as exc:
        repository.finish_sync_run(
            run.run_id, status="failed", error=_failed_run_error(exc)
        )
        # 바깥 ``_regional_source_attempt``가 같은 실패를 run 행으로 두 번 남기지 않게 한다.
        exc.weather_sync_run_recorded = True
        raise
    return {
        "provider": provider,
        "dataset_key": dataset_key,
        # A run that fetched rows and anchored none looked exactly like a
        # healthy run: krforest returned 513 stations with no coordinates and
        # reported success three times before anyone noticed it had never
        # written a value.
        "produced_nothing": value_count == 0,
        "records_fetched": len(records),
        "locations_anchored": anchored,
        "locations_disabled": disabled,
        "skipped_without_coordinates": skipped_without_coordinates,
        "skipped_without_values": skipped_without_values,
        "values_loaded": loaded,
        "values_truncated": truncated,
        "source_records": source_count,
        "requests_fetched": requests_fetched,
        **({"request_failures": note} if note else {}),
    }


@_regional_source_attempt(KHOA_PROVIDER, KHOA_BEACH_INDEX_DATASET)
def run_khoa_beach_index_sync(
    *,
    repository: WeatherRepository,
    api_key: str,
    max_places: int,
    max_values: int,
    retries: int = 3,
    timeout: float | None = None,
    settings: WeatherSettings | None = None,
    _status_run: Any | None = None,
    _source_export: Any | None = None,
) -> dict[str, Any]:
    skipped = skipped_when_disabled(KHOA_PROVIDER, settings or WeatherSettings())
    if skipped is not None:
        return skipped
    with provider_request(KHOA_PROVIDER, KHOA_BEACH_INDEX_DATASET):
        assembly = None
        if _source_export is not None:
            from kortravelweather.export_sdk_pages import BeachPageAssembly

            assembly = BeachPageAssembly()
        places = fetch_beach_index(
            api_key=api_key, max_places=max_places, retries=retries, timeout=timeout,
            **({"export_assembly": assembly} if assembly is not None else {}),
        )
    if assembly is not None and not assembly.receipt.complete:
        _source_export.invalidate("page_incomplete")
    return publish_regional_records(
        repository=repository,
        provider=KHOA_PROVIDER,
        dataset_key=KHOA_BEACH_INDEX_DATASET,
        records=places,
        to_location=beach_location,
        to_values=beach_index_to_weather_values,
        build_source_record=beach_index_source_record,
        max_values=max_values,
        sync_run=_status_run,
        source_export=_source_export,
    )


@_regional_source_attempt(KRFOREST_PROVIDER, KRFOREST_MOUNTAIN_DATASET)
def run_krforest_mountain_sync(
    *,
    repository: WeatherRepository,
    api_key: str,
    max_records: int,
    max_values: int,
    timeout: float | None = None,
    settings: WeatherSettings | None = None,
    _status_run: Any | None = None,
    _source_export: Any | None = None,
) -> dict[str, Any]:
    skipped = skipped_when_disabled(KRFOREST_PROVIDER, settings or WeatherSettings())
    if skipped is not None:
        return skipped
    with provider_request(KRFOREST_PROVIDER, KRFOREST_MOUNTAIN_DATASET):
        fetched = fetch_mountain_weather(
            api_key=api_key, max_records=max_records, timeout=timeout
        )
    note = None
    if fetched.failures:
        note = "관측 시각 일부를 받지 못했습니다. " + "; ".join(
            f"{stamp}: {_failed_run_error(exc)[:200]}" for stamp, exc in fetched.failures
        )
        logger.warning("regional_mark_fetch_failed dataset=%s %s", KRFOREST_MOUNTAIN_DATASET, note)
    return publish_regional_records(
        repository=repository,
        provider=KRFOREST_PROVIDER,
        dataset_key=KRFOREST_MOUNTAIN_DATASET,
        records=fetched.records,
        to_location=mountain_station_location,
        to_values=mountain_weather_to_weather_values,
        build_source_record=mountain_source_record,
        max_values=max_values,
        sync_run=_status_run,
        source_export=_source_export,
        requests_fetched=fetched.requests,
        note=note,
    )


@_regional_source_attempt(KRFOREST_PROVIDER, KRFOREST_DUST_DATASET)
def run_krforest_dust_sync(
    *,
    repository: WeatherRepository,
    api_key: str,
    hours: int,
    max_records: int,
    max_values: int,
    timeout: float | None = None,
    settings: WeatherSettings | None = None,
    _status_run: Any | None = None,
    _source_export: Any | None = None,
) -> dict[str, Any]:
    """Publish 청정넷 readings, or say why it could not.

    The readings and the station catalog are separately approved data.go.kr
    datasets, so a key can hold one and not the other.  Without the catalog a
    reading has a station code and no coordinates, which is not something to
    guess at -- and not something a nightly red schedule helps with either,
    since the remedy is an application that takes days.
    """
    runtime = settings or WeatherSettings()
    skipped = skipped_when_disabled(KRFOREST_PROVIDER, runtime)
    if skipped is not None:
        return skipped
    with provider_request(KRFOREST_PROVIDER, KRFOREST_DUST_DATASET):
        try:
            stations, measurements = fetch_dust(
                api_key=api_key,
                hours=hours,
                max_records=max_records,
                timeout=timeout,
            )
            if not measurements and _source_export is not None:
                stations, measurements = fetch_dust(
                    api_key=api_key, hours=hours, max_records=max_records, timeout=timeout,
                )
        except DustCatalogUnavailable as exc:
            return {
                "provider": KRFOREST_PROVIDER,
                "dataset_key": KRFOREST_DUST_DATASET,
                "skipped": True,
                "reason": str(exc),
                "records_fetched": 0,
                "values_loaded": 0,
            }
    paired = pair_with_stations(measurements, stations)
    # The station is what carries the coordinates, so the record handed to the
    # publish path is the pair; the reading alone cannot be anchored.
    return publish_regional_records(
        repository=repository,
        provider=KRFOREST_PROVIDER,
        dataset_key=KRFOREST_DUST_DATASET,
        records=paired,
        to_location=lambda pair: dust_station_location(pair[1]),
        to_values=lambda pair, **kwargs: dust_to_weather_values(pair[0], **kwargs),
        build_source_record=lambda pair, **kwargs: dust_source_record(pair[0], **kwargs),
        max_values=max_values,
        sync_run=_status_run,
        source_export=_source_export,
        # 청정넷 client는 형식 검사를 warn으로 두므로, 아무것도 게시하지 못한 run은 실패로 닫는다.
        fail_if_nothing=True,
    )


@contextmanager
def _area_run(repository: WeatherRepository, provider: str, dataset: str) -> Iterator[str]:
    """게시할 run. 게시가 실패하면 failed로 닫고, 같은 실패를 한 번 더 적지 않게 표시한다."""
    run = repository.start_sync_run(provider=provider, dataset_key=dataset)
    try:
        yield run.run_id
    except Exception as exc:
        repository.finish_sync_run(run.run_id, status="failed", error=_failed_run_error(exc))
        exc.weather_sync_run_recorded = True  # type: ignore[attr-defined]
        raise


@_regional_source_attempt(KRFOREST_PROVIDER, KRFOREST_WILDFIRE_DATASET, location_values=False)
def run_krforest_wildfire_sync(
    *,
    repository: WeatherRepository,
    api_key: str,
    timeout: float | None = None,
    settings: WeatherSettings | None = None,
) -> dict[str, Any]:
    """산불위험예보 전체를 받아 시군구 표를 한 번에 바꾼다. 위치는 만들지 않는다."""
    skipped = skipped_when_disabled(KRFOREST_PROVIDER, settings or WeatherSettings())
    if skipped is not None:
        return skipped
    with provider_request(KRFOREST_PROVIDER, KRFOREST_WILDFIRE_DATASET):
        fetched = fetch_wildfire_risk(api_key=api_key, timeout=timeout)
    collected_at = kst_now()
    regions = wildfire_regions(fetched.rows, now=collected_at)
    with _area_run(repository, KRFOREST_PROVIDER, KRFOREST_WILDFIRE_DATASET) as run_id:
        loaded, _ = publish_wildfire_risk(
            repository, run_id=run_id, regions=regions,
            source_record=wildfire_source_record(fetched, fetched_at=collected_at),
            requests=fetched.requests, collected_at=collected_at,
        )
    return {
        "provider": KRFOREST_PROVIDER,
        "dataset_key": KRFOREST_WILDFIRE_DATASET,
        "records_fetched": len(fetched.rows),
        "requests_fetched": fetched.requests,
        "values_loaded": loaded,
        "regions_loaded": len(regions.regions),
        "analysis_at": regions.analysis_at.isoformat(),
        "rows_outdated": regions.rows_outdated,
        "regions_outdated": ", ".join(regions.regions_outdated),
        **wildfire_location_coverage(repository),
    }


@_regional_source_attempt(KMA_APIHUB_PROVIDER, KMA_MOUNTAIN_DATASET, location_values=False)
def run_kma_mountain_forecast_sync(
    *,
    repository: WeatherRepository,
    api_key: str,
    timeout: float,
    retries: int,
    settings: WeatherSettings | None = None,
) -> dict[str, Any]:
    """산악예보 지점을 모두 받아 지점 표를 바꾼다. 활용신청 전이면 실패가 아니라 건너뛴다."""
    skipped = skipped_when_disabled(KMA_APIHUB_PROVIDER, settings or WeatherSettings())
    if skipped is not None:
        return skipped
    with provider_request(KMA_APIHUB_PROVIDER, KMA_MOUNTAIN_DATASET):
        try:
            fetched = fetch_mountain_forecasts(api_key=api_key, timeout=timeout, retries=retries)
        except MountainForecastNotApproved as exc:
            return {
                "provider": KMA_APIHUB_PROVIDER,
                "dataset_key": KMA_MOUNTAIN_DATASET,
                "skipped": True,
                "reason": str(exc),
                "records_fetched": 0,
                "values_loaded": 0,
            }
    with _area_run(repository, KMA_APIHUB_PROVIDER, KMA_MOUNTAIN_DATASET) as run_id:
        loaded, _ = publish_mountain_forecasts(
            repository, run_id=run_id, fetched=fetched, collected_at=kst_now(),
        )
    return {
        "provider": KMA_APIHUB_PROVIDER,
        "dataset_key": KMA_MOUNTAIN_DATASET,
        "records_fetched": sum(len(forecast.items) for forecast in fetched.forecasts),
        "requests_fetched": fetched.requests,
        "values_loaded": loaded,
        "points_loaded": len(fetched.forecasts),
        "base_at": fetched.forecasts[0].base_at.isoformat(),
        "request_failures": ", ".join(
            f"{number}: {reason}" for number, reason in fetched.failures.items()
        )[:1000] or None,
    }


@_regional_source_attempt(KREX_PROVIDER, KREX_RESTAREA_DATASET)
def run_krex_restarea_sync(
    *,
    repository: WeatherRepository,
    client: Any,
    max_records: int,
    max_values: int,
    lookback_hours: int = 24,
    settings: WeatherSettings | None = None,
    _status_run: Any | None = None,
    _source_export: Any | None = None,
) -> dict[str, Any]:
    """Fetch and publish, owning the event loop ``KrexClient`` now requires.

    The client is constructed by the caller (so a disabled provider never
    demands its credential) but entered and closed here: ``async with
    client:`` is what calls ``aclose()``, and doing that inside the same
    ``asyncio.run()`` that makes the one fetch call is what
    ``python-krex-api``'s shared rate limiter requires -- it binds to
    whichever event loop first calls ``acquire()`` and raises if a later
    call arrives from a different one, which a second, separate
    ``asyncio.run()`` always would be.
    """
    skipped = skipped_when_disabled(KREX_PROVIDER, settings or WeatherSettings())
    if skipped is not None:
        return skipped
    try:
        records = asyncio.run(
            _fetch_restarea_weather(
                client, max_records=max_records, lookback_hours=lookback_hours,
                **({"export_page_observer": _source_export.observe_krex_page}
                   if _source_export is not None else {}),
            )
        )
    except Exception as exc:
        block = upstream_block(exc)
        if block is None:
            raise
        # Still a failure -- the step goes red, as it should while nothing is
        # collected -- but one that says what it is.
        raise UpstreamBlocked(KREX_PROVIDER, KREX_RESTAREA_DATASET, block) from exc
    return publish_regional_records(
        repository=repository,
        provider=KREX_PROVIDER,
        dataset_key=KREX_RESTAREA_DATASET,
        records=records,
        to_location=restarea_location,
        to_values=restarea_weather_to_weather_values,
        build_source_record=restarea_source_record,
        max_values=max_values,
        sync_run=_status_run,
        source_export=_source_export,
    )


def _is_upstream_block(exc: BaseException) -> bool:
    return upstream_block(exc) is not None


async def _fetch_restarea_weather(
    client: Any, *, max_records: int, lookback_hours: int, export_page_observer=None,
) -> list[Any]:
    async with client:
        with provider_request(
            KREX_PROVIDER, KREX_RESTAREA_DATASET, blocked=_is_upstream_block
        ):
            return await fetch_restarea_weather(
                client, max_records=max_records, lookback_hours=lookback_hours,
                **({"export_page_observer": export_page_observer}
                   if export_page_observer is not None else {}),
            )
