"""Atomic KMA weather ingestion helpers and Dagster-independent test seams."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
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
from contextlib import AsyncExitStack, aclosing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

from kma import PaginationReceipt
from kma.exceptions import KmaError
from kortravelcommon.backoff import exponential_delay
from kortravelcommon.pg_errors import original_sqlstate
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError, SQLAlchemyError

from kortravelweather.metrics import (
    initialize_sync_values_skipped,
    observe_sync_locations_skipped,
    observe_sync_values_skipped,
    provider_request,
)
from kortravelweather.models import KST, WeatherLocation, WeatherValue, kst_now
from kortravelweather.partitions import is_lock_conflict
from kortravelweather.providers.base import ProviderSchemaDriftError, is_schema_drift
from kortravelweather.providers.kma import (
    KMA_PROVIDER_NAME,
    KmaForecastRow,
    KmaNowcastRow,
    check_weather_warning_schema,
    mid_land_forecast_to_weather_values,
    mid_temperature_to_weather_values,
    parse_weather_extra_points,
    short_forecast_to_weather_values,
    ultra_short_forecast_to_weather_values,
    ultra_short_nowcast_to_weather_values,
    weather_warning_to_weather_values,
)
from kortravelweather.repository import WeatherRepository

from .chunked_publish import (
    PUBLISH_CHUNK_LOCATIONS,
    chunk_publications,
    uncited_sources,
)

KMA_ULTRA_SHORT_NOWCAST = "kma_ultra_short_nowcast"
KMA_ULTRA_SHORT_FORECAST = "kma_ultra_short_forecast"
KMA_SHORT_FORECAST = "kma_short_forecast"

# 특보 staging 상한은 유지한다. 격자 예보에는 GRID_STAGE_VALUES를 적용한다.
KMA_STAGE_VALUES = 5_000
KMA_STAGE_SOURCES = 25

#: The three grid-based datasets ``stage_grid`` can fetch per call. Every
#: caller that does not name a subset gets all three, matching the original
#: bundled behavior; a caller building one job per dataset (see
#: ``definitions.py``) narrows this to a single entry so that job's requests
#: and ``weather_sync_runs`` tracking reflect only what it actually fetched.
BASE_GRID_DATASETS = frozenset(
    {KMA_ULTRA_SHORT_NOWCAST, KMA_ULTRA_SHORT_FORECAST, KMA_SHORT_FORECAST}
)

# The skip-value alert rules subtract the counter's value an hour (3h30m)
# ago; a child that only appears on its first skip has no such value, so
# every worker exports the children at 0 from import on.
initialize_sync_values_skipped(KMA_PROVIDER_NAME, BASE_GRID_DATASETS)

#: Locations per alert publish transaction.  Each transaction holds the
#: advisory locks of only these locations, so an ingest for any other location
#: never waits on an alerts publish; 50 of production's 1,450 is 29 short
#: transactions instead of one that held every location.
ALERT_PUBLISH_LOCATIONS = 50

#: An alert location whose lock another writer holds is skipped for the tick
#: (``WeatherRepository.ingest_skip_locked``) instead of waited on: on
#: 2026-10-03 other jobs' publish chunks held one for longer than the whole
#: ingest retry budget (~2 minutes), and that failed most hourly alerts runs.
#: The skipped locations get this many more rounds, this far apart, before the
#: run leaves them to the next hourly tick.
ALERT_SKIP_RETRY_ROUNDS = 2
ALERT_SKIP_RETRY_SECONDS = 15.0

#: A location skipped this many alerts runs in a row is reported as starved.
ALERT_STARVED_RUNS = 3

#: A run that skipped at least ``ALERT_PARTIAL_MIN_SKIPPED`` locations and
#: more than ``ALERT_PARTIAL_SKIP_SHARE`` of its alert locations, or any
#: starved one, finishes ``partial`` rather than ``success``:
#: KorTravelWeatherSyncFailed pages on failed|partial, so chronic skipping
#: is not hidden behind green runs.  The minimum keeps a quiet hour -- one
#: regional notice for a handful of locations -- from paging on one routine
#: skip; a location held tick after tick is still caught as starved.  The
#: same minimum decides whether skipping *every* location fails the run.
ALERT_PARTIAL_SKIP_SHARE = 0.10
ALERT_PARTIAL_MIN_SKIPPED = 5

#: Grid values dropped as KMA Missing sentinels finish a run ``partial`` once
#: there are at least ``VALUE_PARTIAL_MIN_SKIPPED`` of them *and* they exceed
#: ``VALUE_PARTIAL_SKIP_SHARE`` of the values attempted.  At prod size the
#: share is what binds: a nowcast run attempts ~1,368 values (171 grids x 8
#: categories), so it pages past ~137 skips -- roughly 17 to 34 offline
#: stations, depending on how many categories each loses (7 of 8 on
#: 2026-10-05).  The minimum (two stations' worth) only matters for small
#: runs, where it keeps one routine outage from paging.  Any out-of-range
#: value (``invalid``) is a contract surprise and always finishes ``partial``;
#: a run whose every value was skipped fails.
VALUE_PARTIAL_SKIP_SHARE = 0.10
VALUE_PARTIAL_MIN_SKIPPED = 16

#: Skipped location IDs listed in the run's note, sorted and percent-escaped,
#: up to this many characters (the rest is counted, not listed).  A failed
#: run keeps 2,000 characters of its error, and a run that skipped every
#: location carries the note there, so the list must fit in that.  The note
#: is what the starvation check reads back: an ID past the limit cannot be
#: reported as starved.
ALERT_SKIP_NOTE_CHARS = 1_500
ALERT_SKIP_LOG_IDS = 5

_ALERT_SKIP_NOTE = re.compile(r"^lock 경합으로 특보 location (\d+)곳 건너뜀: \[([^\]]*)\]")

logger = logging.getLogger(__name__)

#: Grid and mid facts publish in location chunks too (``chunked_publish``):
#: at most this many locations, and at most ``GRID_PUBLISH_VALUES`` facts, per
#: transaction.  On 2026-10-02 the whole run went out in one transaction
#: instead: 4h03m holding 1,103 location locks, with three other KMA jobs
#: queued 2h+ behind it.
GRID_PUBLISH_LOCATIONS = PUBLISH_CHUNK_LOCATIONS
# 격자·중기 지역예보는 작은 batch + 한 location의 응답만 유지한다.
# 한 위치의 facts가 상한보다 크면 해당 위치를 나누지 않는다.
GRID_STAGE_VALUES = 2_500
GRID_PUBLISH_VALUES = 2_500
# 실패한 run이 ingest하지 못한 export attempt를 닫는 데 쓰는 시간 상한.
LEFTOVER_REJECT_SECONDS = 10

# HTTP 응답은 순서대로 소비하고 네 격자까지만 선행 요청한다. DB 게시자는 하나다.
# 대기 응답은 합계 raw JSON 32MiB·정규화 fact 20,000개 이내다.
GRID_FETCH_CONCURRENCY = 4
GRID_RESPONSE_ROWS = 5_000
#: 형식 변경을 격자 하나의 이상으로 보고 미루는 상한. 서로 다른 격자 이만큼에서 나오면 run 실패.
#: 외부 provider의 위치 상한(``external_weather.MAX_CONSECUTIVE_LOCATION_FAILURES``)과 같은 5.
MAX_SCHEMA_DRIFT_GRIDS = 5
GRID_RESPONSE_VALUES = 5_000
GRID_RESPONSE_BYTES = 8 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class GridFetchFailure:
    """SDK 재시도 후에도 조회하지 못한 한 격자. 원문·traceback은 보관하지 않는다."""

    source_entity_id: str
    code: str


class KmaAllGridsFailedError(RuntimeError):
    code = "KMA_ALL_GRIDS_FAILED"

    def __init__(self, failures: Mapping[str, int]) -> None:
        super().__init__(self.code)
        self.kma_stage = (
            "publication" if "DB_LOCK_CONTENTION" in failures else "provider_fetch"
        )
        self.grid_failure_counts = dict(failures)


class KmaGridNoDataError(ValueError):
    """정상 응답이지만 현재 격자에 게시할 관측값이 없는 경우."""


#: 이만큼 확인하면 그 시각의 초단기실황이 아직 없는 것(또는 원천에 자료가 없는 것)으로 본다.
NOWCAST_PROBE_GRIDS = 3
#: 자료가 늦을 때 한 실행이 격자 수보다 더 부르는 최대 횟수. 정하지 못한 격자와 함께 보낸 격자다.
NOWCAST_EXTRA_CALLS = 2 * NOWCAST_PROBE_GRIDS - 1 + GRID_FETCH_CONCURRENCY - 1
#: 보충 호출의 하루 상한. 정기 수집의 몫을 먼저 빼고 남는 만큼만 보충한다.
NOWCAST_DAILY_CALLS = 9000
NOWCAST_BACKFILL_KEY = "kma-ultra-short-nowcast-backfill"


@dataclass(slots=True)
class NowcastBase:
    """한 실행에서 초단기실황을 이번 시각으로 받을지, 직전 시각으로 받을지 정한다.

    자료는 보통 정시 10분 뒤에 나오지만 늦을 때가 있다. 이번 시각이 비면 직전 시각을 한 번 더
    부르되, 격자마다 두 번씩 부르지 않도록 몇 격자만 확인하고 정한다.

    - 직전 시각은 있는 격자가 이어지면 아직 올라오지 않은 것이다. 남은 격자는 직전 시각만 부른다.
    - 직전 시각도 빈 격자가 이어지면 시각 문제가 아니다. 남은 격자는 이번 시각만 부른다.
    - 이번 시각을 한 번이라도 받았으면 빈 격자만 자료가 없는 것이다. 더 부르지 않는다.

    둘 다 비면 전과 같이 그 격자만 미완료로 남고 저장한 값은 그대로다.
    """

    published: bool = False
    empty_responses: int = 0
    fallbacks: int = 0
    _late: int = 0
    _missing: int = 0

    async def fetch(self, call: Callable[[datetime | None], Awaitable[Any]]) -> Any:
        """``call(None)``은 이번 시각, ``call(시각)``은 그때 기준의 최신 시각을 부른다."""
        if self.published or self._late < NOWCAST_PROBE_GRIDS:
            latest = await call(None)
            if _snapshot_items(latest):
                self.published = True
                return latest
            self.empty_responses += 1
            if self.published or self._missing >= NOWCAST_PROBE_GRIDS:
                return latest
        previous = await call(kst_now() - timedelta(hours=1))
        if _snapshot_items(previous):
            self.fallbacks += 1
            self._late += 1
        else:
            self._missing += 1
        return previous


@dataclass(frozen=True, slots=True)
class _NowcastAt:
    """정한 시각의 초단기실황만 한 번 부른다. 비면 빈 채로 끝난다."""

    when: datetime

    async def fetch(self, call: Callable[[datetime | None], Awaitable[Any]]) -> Any:
        return await call(self.when)


def nowcast_backfill_limit(*, grids: int, runs_today: int, now: datetime) -> int:
    """오늘 보충에 쓸 수 있는 호출 수. 오늘 시작한 실행과 남은 매시 실행의 몫을 뺀 나머지다."""
    # 이 시각의 정기 실행 앞에 손으로 돌린 것일 수 있어 이번 시각도 남은 것으로 센다.
    runs = runs_today + 24 - now.astimezone(KST).hour
    return max(0, NOWCAST_DAILY_CALLS - runs * (grids + NOWCAST_EXTRA_CALLS))


@contextmanager
def _single_attempt(client: Any) -> Iterator[None]:
    """이 블록의 호출은 라이브러리가 다시 보내지 않는다. 하루 횟수를 정확히 세기 위해서다."""
    retries = getattr(client, "retries", None)
    if retries is None:
        yield
        return
    client.retries = 0
    try:
        yield
    finally:
        client.retries = retries


def _snapshot_items(snapshot: Any) -> Any:
    raw = getattr(snapshot, "raw", None)
    return raw.get("items", []) if isinstance(raw, Mapping) else []


class KmaAllValuesSkippedError(RuntimeError):
    """전부 결측/범위 밖인 응답은 정상 수집과 구분해 실패로 남긴다."""

    code = "KMA_ALL_VALUES_SKIPPED"
    public_description = "KMA 값을 모두 건너뛰어 수집에 실패했습니다."

    def __init__(
        self, message: str, *, values_attempted: int, values_skipped: int,
        missing_values: int, invalid_values: int,
    ) -> None:
        super().__init__(message)
        self.value_counts = {
            "values_attempted": values_attempted, "values_skipped": values_skipped,
            "missing_values": missing_values, "invalid_values": invalid_values,
        }


async def _prefetch_grids(
    calls: Iterable[Callable[[], Awaitable[Any]]],
) -> AsyncIterator[Any]:
    """대기 응답 수를 제한하고 소비자 오류·취소 시 선행 요청을 모두 회수한다."""
    pending: list[asyncio.Task[Any]] = []
    iterator = iter(calls)
    try:
        while True:
            while len(pending) < GRID_FETCH_CONCURRENCY:
                call = next(iterator, None)
                if call is None:
                    break
                pending.append(asyncio.create_task(call()))
            if not pending:
                break
            # 먼저 요청한 격자부터 소비해 lineage와 부분 성공 순서를 유지한다.
            task = pending[0]
            result = await task
            pending.pop(0)
            yield result
            del result, task
    finally:
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


#: 게시 중 sync run lease 갱신 간격(초). lease 상한(``SYNC_RUN_LEASE_MINUTES``)보다 훨씬 짧다.
HEARTBEAT_INTERVAL_SECONDS = 15.0


@dataclass(frozen=True, slots=True)
class WeatherTarget:
    location: WeatherLocation
    mid_region_code: str | None = None
    mid_land_region_code: str | None = None
    mid_temperature_region_code: str | None = None

    @property
    def land_region_code(self) -> str | None:
        return self.mid_land_region_code or self.mid_region_code

    @property
    def temperature_region_code(self) -> str | None:
        return self.mid_temperature_region_code or self.mid_region_code

    @property
    def has_mid(self) -> bool:
        return self.land_region_code is not None or self.temperature_region_code is not None


@dataclass(frozen=True, slots=True)
class StagedResponse:
    source_record: dict[str, Any]
    values: list[WeatherValue]


async def _kma_provider_call(
    call: Any, *, dataset: str, retries: int, timings: Counter[str] | None = None,
) -> Any:
    """Observe one logical KMA/DataGo.kr call across the retry boundary."""
    started = time.monotonic()
    try:
        with provider_request(KMA_PROVIDER_NAME, dataset):
            result = await _retry_call(call, retries=retries)
        # SDK 메서드의 정상 반환 1회다(빈 정상 응답 포함). 내부 HTTP 재시도·
        # 페이지 수가 아니며, 뒤 정규화·게시의 성공 여부와 독립적으로 보존한다.
        if timings is not None and dataset in BASE_GRID_DATASETS:
            timings["base_requests_fetched"] += 1
        return result
    except Exception as exc:
        exc.kma_stage = "provider_fetch"
        raise
    finally:
        if timings is not None:
            timings["fetch_ms"] += max(0, int((time.monotonic() - started) * 1000))


def targets_from_settings(
    raw_targets: Iterable[Mapping[str, Any]],
    *,
    extra_points: str | None = None,
    disabled_location_ids: set[str] | frozenset[str] = frozenset(),
) -> list[WeatherTarget]:
    """Validate targets while preserving every location sharing a grid.

    Grid request deduplication happens in :func:`run_weather_sync`; the target
    catalog itself must retain all location ids so one KMA response can fan out
    to every consumer anchor on that grid.
    """
    result: list[WeatherTarget] = []
    seen_location_ids: set[str] = set()
    for raw in raw_targets:
        # Mid region codes belong to the provider target, not the generic
        # location DTO (which intentionally uses extra='forbid').
        provider_fields = {
            "mid_region_code",
            "mid_land_region_code",
            "mid_temperature_region_code",
            "mid_land_reg_id",
            "mid_ta_reg_id",
        }
        location_payload = {key: value for key, value in raw.items() if key not in provider_fields}
        location = WeatherLocation.model_validate(location_payload)
        legacy_mid = raw.get("mid_region_code")
        land_mid = raw.get("mid_land_region_code") or raw.get("mid_land_reg_id") or legacy_mid
        temperature_mid = (
            raw.get("mid_temperature_region_code") or raw.get("mid_ta_reg_id") or legacy_mid
        )

        def normalize_region(value: Any, field_name: str) -> str | None:
            if value is None:
                return None
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name}가 올바르지 않습니다: {value!r}")
            return value.strip()

        mid_region_code = normalize_region(legacy_mid, "mid_region_code")
        land_mid = normalize_region(land_mid, "mid_land_region_code")
        temperature_mid = normalize_region(temperature_mid, "mid_temperature_region_code")
        if (land_mid is None) != (temperature_mid is None):
            raise ValueError(
                "mid_land_region_code와 mid_temperature_region_code를 함께 설정해야 합니다."
            )
        if location.location_id in seen_location_ids:
            raise ValueError(f"target location_id가 중복됩니다: {location.location_id}")
        seen_location_ids.add(location.location_id)
        if not location.enabled:
            continue
        if location.nx is None or location.ny is None:
            # Match kor-travel-map's KMA grid conversion so an admin-created
            # lat/lon anchor is ingestible without manually entering nx/ny.
            from kma import to_grid

            nx, ny = to_grid(location.latitude, location.longitude)
            location = WeatherLocation.model_validate({**location.model_dump(), "nx": nx, "ny": ny})
        result.append(
            WeatherTarget(
                location,
                mid_region_code=mid_region_code,
                mid_land_region_code=land_mid,
                mid_temperature_region_code=temperature_mid,
            )
        )
    for longitude, latitude in parse_weather_extra_points(extra_points):
        from kma import to_grid

        nx, ny = to_grid(latitude, longitude)
        location_id = f"extra-grid-{nx}-{ny}"
        if location_id in disabled_location_ids:
            continue
        if any(target.location.location_id == location_id for target in result):
            continue
        result.append(
            WeatherTarget(
                WeatherLocation(
                    location_id=location_id,
                    name=f"KMA extra grid ({nx},{ny})",
                    latitude=latitude,
                    longitude=longitude,
                    nx=nx,
                    ny=ny,
                    metadata={"extra_point": True},
                )
            )
        )
    return result


def _json_row(row: Any) -> dict[str, Any]:
    raw = getattr(row, "raw", None)
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(row, Mapping):
        return dict(row)
    model_dump = getattr(row, "model_dump", None)
    if callable(model_dump):
        value = model_dump(mode="json")
        if isinstance(value, dict):
            return value
    if hasattr(row, "__dict__"):
        return dict(row.__dict__)
    raise TypeError(f"KMA row을 JSON으로 변환할 수 없습니다: {type(row).__name__}")


def _response_payload(
    dataset_key: str,
    location_id: str,
    rows: Sequence[Any],
    response_metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """원천 응답 record의 payload(행 JSON·정리한 metadata). key hash와 저장이 같은 dict를 쓴다."""
    canonical_metadata = (
        _metadata_dict(response_metadata)
        if response_metadata is not None
        else _response_metadata(rows)
    )
    return {
        "dataset_key": dataset_key,
        "location_id": location_id,
        "rows": [_json_row(row) for row in rows],
        "response_metadata": canonical_metadata,
    }


def _payload_source_key(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")
    )
    return "sr_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:48]


def response_source_key(
    dataset_key: str,
    location_id: str,
    rows: Sequence[Any],
    response_metadata: Mapping[str, Any] | None = None,
) -> str:
    return _payload_source_key(
        _response_payload(dataset_key, location_id, rows, response_metadata)
    )


def _source_spec(
    dataset_key: str,
    location_id: str,
    rows: Sequence[Any],
    fetched_at: datetime,
    response_metadata: Mapping[str, Any] | None = None,
    *,
    payload: dict[str, Any] | None = None,
    source_record_key: str | None = None,
) -> dict[str, Any]:
    """``payload``·``source_record_key``를 이미 만든 호출자(``stage_grid``)는 넘겨 행 JSON 변환과
    정규 JSON hash를 다시 하지 않는다(단기예보 격자 하나에 약 900행)."""
    if payload is None:
        payload = _response_payload(dataset_key, location_id, rows, response_metadata)
    return {
        "source_record_key": source_record_key or _payload_source_key(payload),
        "provider": KMA_PROVIDER_NAME,
        "dataset_key": dataset_key,
        "source_entity_type": "weather_response",
        "source_entity_id": location_id,
        "payload": payload,
        "fetched_at": fetched_at,
    }


def _response_metadata(rows: Sequence[Any]) -> dict[str, Any]:
    """Preserve python-kma-api endpoint/request metadata when available."""
    if not rows:
        return {}
    metadata = getattr(rows[0], "metadata", None)
    return _metadata_dict(metadata)


def _metadata_dict(metadata: Any) -> dict[str, Any]:
    if metadata is None:
        return {}
    dumped = getattr(metadata, "model_dump", None)
    if callable(dumped):
        value = dumped(mode="json")
        if not isinstance(value, dict):
            return {}
    elif isinstance(metadata, Mapping):
        value = metadata
    else:
        value = {
            key: getattr(metadata, key)
            for key in (
                "provider",
                "service_name",
                "endpoint",
                "request_params",
                "base_date",
                "base_time",
                "pagination",
            )
            if hasattr(metadata, key)
        }
    # 실제 조회 clock은 identity가 아니다. 페이지 증거는 원천 응답의
    # 완결성을 구분하므로 안정적인 count/complete 필드만 함께 보존한다.
    cleaned = {
        key: item
        for key, item in value.items()
        if key
        in {
            "provider",
            "service_name",
            "endpoint",
            "request_params",
            "base_date",
            "base_time",
            "status",
        }
    }
    pagination = value.get("pagination")
    if isinstance(pagination, PaginationReceipt):
        pagination = pagination.model_dump(mode="json")
    if isinstance(pagination, Mapping):
        try:
            receipt = PaginationReceipt.model_validate(dict(pagination), strict=True)
        except ValidationError:
            # 기존/외부 metadata를 완결 증거로 오인하지 않는다.
            pass
        else:
            cleaned["pagination"] = receipt.model_dump(mode="json")
    return _redact_metadata(cleaned)


def _redact_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    """Remove credentials from request metadata before hashing/persistence."""
    # Provider metadata is allowed to contain arbitrary nested request
    # structures.  Redact recursively so aliases such as ``authKey`` and
    # nested ``token`` values can never leak through the admin source view.
    secret_names = {
        "servicekey",
        "service_key",
        "apikey",
        "api_key",
        "x_api_key",
        "token",
        "access_token",
        "authkey",
        "auth_key",
        "authorization",
        "password",
        "secret",
        "client_secret",
        "appkey",
        "app_key",
        "key",
    }

    def normalized_key(key: Any) -> str:
        return re.sub(r"(?<!^)(?=[A-Z])", "_", str(key)).lower().replace("-", "_")

    def redact(value: Any) -> Any:
        if isinstance(value, Mapping):
            redacted: dict[Any, Any] = {}
            for key, item in value.items():
                key_name = normalized_key(key)
                redacted[key] = "[REDACTED]" if key_name in secret_names else redact(item)
            return redacted
        if isinstance(value, list):
            return [redact(item) for item in value]
        if isinstance(value, tuple):
            return tuple(redact(item) for item in value)
        if isinstance(value, str):
            return re.sub(
                r"(?i)(service[_-]?key|api[_-]?key|auth[_-]?key|access[_-]?token|token|password|secret|key)(=|:)([^&\s,;]+)",
                r"\1\2[REDACTED]",
                value,
            )
        return value

    return redact(metadata)


def _forecast_grid(rows: Sequence[Any], nx: int, ny: int) -> None:
    if not rows:
        raise KmaGridNoDataError("KMA 응답이 비어 있습니다.")
    for row in rows:
        parsed = KmaForecastRow.from_raw(row)
        if parsed.nx != nx or parsed.ny != ny:
            raise ValueError(
                f"KMA 응답 격자 불일치: expected=({nx},{ny}) got=({parsed.nx},{parsed.ny})"
            )


def _nowcast_grid(rows: Sequence[Any], nx: int, ny: int) -> None:
    if not rows:
        raise KmaGridNoDataError("KMA 초단기실황 응답이 비어 있습니다.")
    for row in rows:
        parsed = KmaNowcastRow.from_raw(row)
        if parsed.nx != nx or parsed.ny != ny:
            raise ValueError(
                f"KMA 응답 격자 불일치: expected=({nx},{ny}) got=({parsed.nx},{parsed.ny})"
            )


def _mid_region(rows: Sequence[Any], region_code: str) -> None:
    for row in rows:
        raw = getattr(row, "raw", None)
        source = raw if isinstance(raw, Mapping) else row
        returned = None
        for name in ("reg_id", "regId"):
            if isinstance(source, Mapping) and name in source:
                returned = source[name]
                break
            if hasattr(row, name):
                returned = getattr(row, name)
                break
        if returned is None or str(returned).strip() != region_code:
            raise ValueError(f"중기예보 지역 불일치: expected={region_code} got={returned!r}")


def _bounded_rows(items: Iterable[Any], *, limit: int | None, label: str) -> list[Any]:
    """Materialize at most ``limit`` provider rows, failing before overflow."""
    if limit is not None and limit <= 0:
        raise ValueError(f"{label} 응답 row 예산이 소진되었습니다.")
    rows: list[Any] = []
    for item in items:
        if limit is not None and len(rows) >= limit:
            raise ValueError(f"{label} 응답 row 수가 상한을 초과했습니다: {limit}")
        rows.append(item)
    return rows


def _bounded_conversion(
    rows: Sequence[Any],
    converter: Any,
    *,
    max_values: int | None,
    **kwargs: Any,
) -> list[WeatherValue]:
    """Convert one row at a time so fan-out cannot allocate an unbounded list."""
    values: list[WeatherValue] = []
    for row in rows:
        converted = converter([row], **kwargs)
        if max_values is not None and len(values) + len(converted) > max_values:
            raise ValueError(
                f"normalized fact 수가 상한을 초과했습니다: "
                f"{len(values) + len(converted)} > {max_values}"
            )
        values.extend(converted)
    return values


def _warning_matches_target(item: Any, target: WeatherTarget) -> bool:
    """Keep a regional warning from being fanned out to another region.

    KMA warning rows are not completely uniform across service revisions.  If
    a row carries an area/region identifier, compare it with the target's
    configured ``region_code``.  Rows without that optional field are treated
    as national-scope notices and remain eligible for every target in the
    requested issuing-office group.
    """
    expected = target.location.region_code
    if not expected:
        return True
    raw = _json_row(item)
    aliases = (
        "reg_id",
        "regId",
        "area_code",
        "areaCode",
        "zone_code",
        "zoneCode",
        "area_name",
        "areaName",
        "zone",
        "area",
    )
    returned = next((raw.get(key) for key in aliases if raw.get(key) not in (None, "")), None)
    if returned is None:
        return True
    expected_text = str(expected).strip().lower()
    returned_text = str(returned).strip().lower()
    return expected_text == returned_text or expected_text in returned_text


async def stage_grid(
    *,
    client: Any,
    target: WeatherTarget,
    fetched_at: datetime | None = None,
    include_mid: bool = False,
    include_base: bool = True,
    base_datasets: frozenset[str] | None = None,
    data_client: Any | None = None,
    retries: int = 0,
    source_entity_id: str | None = None,
    max_response_rows: int | None = None,
    max_normalized_values: int | None = None,
    skipped: Counter[str] | None = None,
    timings: Counter[str] | None = None,
    nowcast_base: NowcastBase | _NowcastAt | None = None,
) -> list[StagedResponse]:
    """Fetch one grid with bounded row/value materialization.

    Provider iterables are consumed only up to the remaining run budget.  Each
    row is normalized independently so a single malformed or fan-out-heavy
    response cannot allocate an unbounded list before the cap is enforced.
    A KMA Missing sentinel or out-of-range value drops only that metric and is
    counted in ``skipped``; it no longer aborts the whole run.
    """
    location = target.location
    assert location.nx is not None and location.ny is not None
    fetched = fetched_at or kst_now()
    entity_id = source_entity_id or location.location_id
    staged: list[StagedResponse] = []
    skipped_before = skipped.total() if skipped is not None else 0
    rows_budget = max_response_rows
    values_budget = max_normalized_values
    if rows_budget is not None and rows_budget <= 0:
        raise ValueError("provider response row 예산이 소진되었습니다.")
    if values_budget is not None and values_budget <= 0:
        raise ValueError("normalized fact 예산이 소진되었습니다.")

    def require_remaining() -> None:
        # 정확히 상한만큼 받은 마지막 dataset은 성공이다. 추가 요청 직전에만 거절한다.
        if rows_budget is not None and rows_budget <= 0:
            raise ValueError("provider response row 수가 상한을 초과했습니다.")
        if values_budget is not None and values_budget <= 0:
            raise ValueError("normalized fact 수가 상한을 초과했습니다.")

    def row_limit(multiplier: int = 1) -> int | None:
        if rows_budget is None:
            return None
        limit = rows_budget
        if values_budget is not None:
            limit = min(limit, max(1, values_budget // multiplier))
        return limit

    active_base_datasets = base_datasets if base_datasets is not None else BASE_GRID_DATASETS
    if include_base and KMA_ULTRA_SHORT_NOWCAST in active_base_datasets:
        require_remaining()

        async def fetch_now(when: datetime | None) -> Any:
            return await _kma_provider_call(
                lambda: client.now(
                    nx=location.nx, ny=location.ny, **({} if when is None else {"when": when})
                ),
                dataset="kma_ultra_short_nowcast",
                retries=retries,
                timings=timings,
            )

        snapshot = await (nowcast_base or NowcastBase()).fetch(fetch_now)
        now_items = _bounded_rows(_snapshot_items(snapshot), limit=row_limit(), label="초단기실황")
        _nowcast_grid(now_items, location.nx, location.ny)
        if rows_budget is not None:
            rows_budget -= len(now_items)
        now_metadata = _metadata_dict(getattr(snapshot, "metadata", None))
        now_payload = _response_payload(
            "kma_ultra_short_nowcast", entity_id, now_items, now_metadata
        )
        now_key = _payload_source_key(now_payload)
        now_values = _bounded_conversion(
            now_items,
            ultra_short_nowcast_to_weather_values,
            max_values=values_budget,
            location_id=location.location_id,
            source_record_key=now_key,
            known_at=fetched,
            skipped=skipped,
        )
        if values_budget is not None:
            values_budget -= len(now_values)
        staged.append(
            StagedResponse(
                _source_spec(
                    "kma_ultra_short_nowcast", entity_id, now_items, fetched,
                    payload=now_payload, source_record_key=now_key,
                ),
                now_values,
            )
        )
    if include_base and KMA_ULTRA_SHORT_FORECAST in active_base_datasets:
        require_remaining()
        ultra_rows = _bounded_rows(
            await _kma_provider_call(
                lambda: client.forecast.short(nx=location.nx, ny=location.ny),
                dataset="kma_ultra_short_forecast",
                retries=retries,
                timings=timings,
            ),
            limit=row_limit(),
            label="초단기예보",
        )
        _forecast_grid(ultra_rows, location.nx, location.ny)
        if rows_budget is not None:
            rows_budget -= len(ultra_rows)
        ultra_payload = _response_payload("kma_ultra_short_forecast", entity_id, ultra_rows)
        ultra_key = _payload_source_key(ultra_payload)
        ultra_values = _bounded_conversion(
            ultra_rows,
            ultra_short_forecast_to_weather_values,
            max_values=values_budget,
            location_id=location.location_id,
            source_record_key=ultra_key,
            known_at=fetched,
            skipped=skipped,
        )
        if values_budget is not None:
            values_budget -= len(ultra_values)
        staged.append(
            StagedResponse(
                _source_spec(
                    "kma_ultra_short_forecast", entity_id, ultra_rows, fetched,
                    payload=ultra_payload, source_record_key=ultra_key,
                ),
                ultra_values,
            )
        )
    if include_base and KMA_SHORT_FORECAST in active_base_datasets:
        require_remaining()
        short_rows = _bounded_rows(
            await _kma_provider_call(
                lambda: client.forecast.vilage(nx=location.nx, ny=location.ny),
                dataset="kma_short_forecast",
                retries=retries,
                timings=timings,
            ),
            limit=row_limit(),
            label="단기예보",
        )
        _forecast_grid(short_rows, location.nx, location.ny)
        if rows_budget is not None:
            rows_budget -= len(short_rows)
        short_payload = _response_payload("kma_short_forecast", entity_id, short_rows)
        short_key = _payload_source_key(short_payload)
        short_values = _bounded_conversion(
            short_rows,
            short_forecast_to_weather_values,
            max_values=values_budget,
            location_id=location.location_id,
            source_record_key=short_key,
            known_at=fetched,
            skipped=skipped,
        )
        staged.append(
            StagedResponse(
                _source_spec(
                    "kma_short_forecast", entity_id, short_rows, fetched,
                    payload=short_payload, source_record_key=short_key,
                ),
                short_values,
            )
        )
        if values_budget is not None:
            values_budget -= len(short_values)
    if include_mid and target.has_mid:
        require_remaining()
        if data_client is None:
            raise ValueError("중기예보에는 DataGoKrClient가 필요합니다.")
        land_region_code = target.land_region_code
        temperature_region_code = target.temperature_region_code
        if land_region_code is None or temperature_region_code is None:
            raise ValueError(
                "중기예보에는 mid_land_region_code와 mid_temperature_region_code가 모두 필요합니다."
            )
        land_rows = _bounded_rows(
            await _kma_provider_call(
                lambda: data_client.mid_land_forecast(reg_id=land_region_code),
                dataset="kma_mid_forecast",
                retries=retries,
                timings=timings,
            ),
            limit=row_limit(26),
            label="중기육상예보",
        )
        if rows_budget is not None:
            rows_budget -= len(land_rows)
        if not land_rows:
            raise ValueError("중기예보 응답이 비어 있습니다.")
        _mid_region(land_rows, land_region_code)
        land_key = response_source_key(
            "kma_mid_forecast", f"mid-land:{land_region_code}", land_rows
        )
        land_values = _bounded_conversion(
            land_rows,
            mid_land_forecast_to_weather_values,
            max_values=values_budget,
            location_id=location.location_id,
            source_record_key=land_key,
            known_at=fetched,
        )
        if values_budget is not None:
            values_budget -= len(land_values)
        staged.append(
            StagedResponse(
                _source_spec(
                    "kma_mid_forecast", f"mid-land:{land_region_code}", land_rows, fetched
                ),
                land_values,
            )
        )
        require_remaining()
        temp_rows = _bounded_rows(
            await _kma_provider_call(
                lambda: data_client.mid_temperature_forecast(reg_id=temperature_region_code),
                dataset="kma_mid_forecast",
                retries=retries,
                timings=timings,
            ),
            limit=row_limit(16),
            label="중기기온예보",
        )
        if rows_budget is not None:
            rows_budget -= len(temp_rows)
        if not temp_rows:
            raise ValueError("중기예보 응답이 비어 있습니다.")
        _mid_region(temp_rows, temperature_region_code)
        temp_key = response_source_key(
            "kma_mid_forecast", f"mid-temperature:{temperature_region_code}", temp_rows
        )
        temp_values = _bounded_conversion(
            temp_rows,
            mid_temperature_to_weather_values,
            max_values=values_budget,
            location_id=location.location_id,
            source_record_key=temp_key,
            known_at=fetched,
            skipped=skipped,
        )
        staged.append(
            StagedResponse(
                _source_spec(
                    "kma_mid_forecast",
                    f"mid-temperature:{temperature_region_code}",
                    temp_rows,
                    fetched,
                ),
                temp_values,
            )
        )
    skipped_here = (skipped.total() if skipped is not None else 0) - skipped_before
    if not any(response.values for response in staged) and not skipped_here:
        # 결측 sentinel은 기존 값별 계수로 남긴다. 정상 빈 응답은 이 격자를
        # 미완료로 두고 다른 격자 수집을 이어 가되, 정상 최신 값으로 만들지 않는다.
        raise KmaGridNoDataError("KMA 응답에서 normalized weather fact가 생성되지 않았습니다.")
    return staged


def run_weather_sync(
    *,
    repository: WeatherRepository,
    client: Any,
    targets: Sequence[WeatherTarget],
    alert_targets: Sequence[WeatherTarget] | None = None,
    max_grids: int = 300,
    max_mid_groups: int | None = None,
    max_targets: int = 10_000,
    max_response_rows: int = 1_000_000,
    max_values: int = 500_000,
    include_base: bool = True,
    base_datasets: frozenset[str] | None = None,
    include_mid: bool = False,
    include_alerts: bool = False,
    alert_station_id: str | int | None = None,
    data_client: Any | None = None,
    retries: int = 0,
    sync_run: Any | None = None,
    export_artifact_root: Path | None = None,
    rotation_runs: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Own the event loop KmaClient/DataGoKrClient now require for the run.

    Both clients are constructed by the caller -- so a disabled provider
    never demands its credential -- but entered and closed here, in the same
    ``asyncio.run()`` that stages every grid.  Each client's shared rate
    limiter binds to whichever event loop first calls ``acquire()`` and
    raises if a later call arrives from a different one, and a run stages up
    to ``max_grids`` grids and ``max_mid_groups`` region pairs against the
    same client -- a separate ``asyncio.run()`` per grid, the obvious
    alternative, would trip that on the second one.

    ``include_base``/``base_datasets`` let a caller build one job per KMA
    dataset (nowcast, ultra-short forecast, short forecast, mid forecast,
    alerts) instead of fetching the whole bundle every run -- each dataset
    has its own real publish cadence, and a run that only wants one no
    longer has to pay for (or track sync-run status against) the others.
    """
    return asyncio.run(
        _run_weather_sync(
            repository=repository,
            client=client,
            targets=targets,
            alert_targets=alert_targets,
            max_grids=max_grids,
            max_mid_groups=max_mid_groups,
            max_targets=max_targets,
            max_response_rows=max_response_rows,
            max_values=max_values,
            include_base=include_base,
            base_datasets=base_datasets,
            include_mid=include_mid,
            include_alerts=include_alerts,
            alert_station_id=alert_station_id,
            data_client=data_client,
            retries=retries,
            sync_run=sync_run,
            export_artifact_root=export_artifact_root,
            rotation_runs=rotation_runs,
        )
    )


async def _run_weather_sync(
    *,
    repository: WeatherRepository,
    client: Any,
    targets: Sequence[WeatherTarget],
    alert_targets: Sequence[WeatherTarget] | None = None,
    max_grids: int = 300,
    max_mid_groups: int | None = None,
    max_targets: int = 10_000,
    max_response_rows: int = 1_000_000,
    max_values: int = 500_000,
    include_base: bool = True,
    base_datasets: frozenset[str] | None = None,
    include_mid: bool = False,
    include_alerts: bool = False,
    alert_station_id: str | int | None = None,
    data_client: Any | None = None,
    retries: int = 0,
    sync_run: Any | None = None,
    export_artifact_root: Path | None = None,
    rotation_runs: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """두 격자까지 선행 요청하고 한 게시자가 제한된 배치로 저장한다."""
    async with AsyncExitStack() as clients:
        await clients.enter_async_context(client)
        if data_client is not None:
            await clients.enter_async_context(data_client)
        return await _stage_and_publish_weather(
            repository=repository,
            client=client,
            targets=targets,
            alert_targets=alert_targets,
            max_grids=max_grids,
            max_mid_groups=max_mid_groups,
            max_targets=max_targets,
            max_response_rows=max_response_rows,
            max_values=max_values,
            include_base=include_base,
            base_datasets=base_datasets,
            include_mid=include_mid,
            include_alerts=include_alerts,
            alert_station_id=alert_station_id,
            data_client=data_client,
            retries=retries,
            sync_run=sync_run,
            export_artifact_root=export_artifact_root,
            rotation_runs=rotation_runs,
        )


async def _stage_and_publish_weather(
    *,
    repository: WeatherRepository,
    client: Any,
    targets: Sequence[WeatherTarget],
    alert_targets: Sequence[WeatherTarget] | None = None,
    max_grids: int = 300,
    max_mid_groups: int | None = None,
    max_targets: int = 10_000,
    max_response_rows: int = 1_000_000,
    max_values: int = 500_000,
    include_base: bool = True,
    base_datasets: frozenset[str] | None = None,
    include_mid: bool = False,
    include_alerts: bool = False,
    alert_station_id: str | int | None = None,
    data_client: Any | None = None,
    retries: int = 0,
    sync_run: Any | None = None,
    export_artifact_root: Path | None = None,
    rotation_runs: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    planned = set(base_datasets if base_datasets is not None else BASE_GRID_DATASETS)
    if not include_base:
        planned.clear()
    if include_mid:
        planned.add("kma_mid_forecast")
    mid_export_mode = (
        export_artifact_root is not None and include_mid and not include_base and not include_alerts
    )
    status_kwargs = {"export_status_datasets": planned} if getattr(
        repository, "export_status_enabled", False,
    ) else {}
    base_export_mode = (
        export_artifact_root is not None and include_base and not include_mid and not include_alerts
        and base_datasets is not None and len(base_datasets) == 1
        and base_datasets.issubset(BASE_GRID_DATASETS)
    )
    run = sync_run or repository.start_sync_run(
        provider=KMA_PROVIDER_NAME,
        dataset_key=(
            "kma_mid_forecast" if mid_export_mode
            else next(iter(base_datasets)) if base_export_mode else "kma_weather_bundle"
        ),
        locations_total=len(targets),
        **({"export_cohort_required": True} if mid_export_mode or base_export_mode else {}),
        **status_kwargs,
    )
    #: Alert chunks already committed; reported even when the run fails.
    published_values = 0
    timings: Counter[str] = Counter()
    grid_failures: Counter[str] = Counter()
    nowcast_base = NowcastBase()
    deferred_grid_ids: list[str] = []
    grid_failure_codes: dict[str, str] = {}
    completed_grid_with_values = False
    authoritative_count_required = False
    last_progress_log = time.monotonic()

    def diagnostic_counts() -> dict[str, int]:
        return {
            "fetch_ms": timings["fetch_ms"], "normalize_ms": timings["normalize_ms"],
            "publish_ms": timings["publish_ms"], "published_values": published_values,
            "completed_grids": timings["completed_grids"],
            "requests_fetched": timings["base_requests_fetched"],
            "planned_grids": timings["planned_grids"],
            "failed_grids": grid_failures.total(),
            "deferred_grids": grid_failures.total(),
            "nowcast_empty_responses": nowcast_base.empty_responses,
            "nowcast_fallbacks": nowcast_base.fallbacks,
            "nowcast_backfilled": timings["nowcast_backfilled"],
            "nowcast_backfill_skipped": timings["nowcast_backfill_skipped"],
        }

    async def timed_publish(call: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        started = time.monotonic()
        try:
            return await asyncio.to_thread(call, *args, **kwargs)
        except Exception as exc:
            exc.kma_stage = "publication"
            raise
        finally:
            timings["publish_ms"] += max(0, int((time.monotonic() - started) * 1000))

    try:
        alert_target_list = list(alert_targets) if alert_targets is not None else list(targets)
        # Check each dataset against the targets it actually reads.  A single
        # grid-target check failed the alerts job -- which reads only
        # alert_targets -- on every run while the grid set was empty, and let a
        # mid job with no region-coded target succeed having fetched nothing.
        if include_base and not targets:
            raise ValueError("weather target이 비어 있습니다.")
        if include_mid and not any(target.has_mid for target in targets):
            raise ValueError("중기예보 지역 코드가 설정된 weather target이 없습니다.")
        if include_alerts and not alert_target_list:
            raise ValueError("weather alert target이 비어 있습니다.")
        if len(targets) > max_targets:
            raise ValueError(
                f"weather target 수가 상한을 초과했습니다: {len(targets)} > {max_targets}"
            )
        if len(alert_target_list) > max_targets:
            raise ValueError(
                f"weather alert target 수가 상한을 초과했습니다: "
                f"{len(alert_target_list)} > {max_targets}"
            )
        unique_grid_count = len({(target.location.nx, target.location.ny) for target in targets})
        if unique_grid_count > max_grids:
            raise ValueError(
                f"weather grid 수가 상한을 초과했습니다: {unique_grid_count} > {max_grids}"
            )
        get_location = getattr(repository, "get_location", None)
        create_location = getattr(repository, "create_location", None)
        ensure_location_grid = getattr(repository, "ensure_location_grid", None)
        upsert_location = getattr(repository, "upsert_location", None)
        if callable(create_location) or callable(upsert_location):
            for target in targets:
                location = target.location
                if target.has_mid:
                    location = WeatherLocation.model_validate(
                        {
                            **location.model_dump(),
                            "metadata": {
                                **location.metadata,
                                "mid_region_code": target.mid_region_code,
                                "mid_land_region_code": target.land_region_code,
                                "mid_temperature_region_code": target.temperature_region_code,
                            },
                        }
                    )
                # Existing catalog rows are owned by the admin/API.  A sync
                # may bootstrap a missing anchor, but must never write a
                # stale target snapshot back over an intervening edit or
                # disabled row.
                current_location = (
                    get_location(location.location_id) if callable(get_location) else None
                )
                if current_location is not None:
                    if (
                        callable(ensure_location_grid)
                        and (current_location.nx is None or current_location.ny is None)
                        and location.nx is not None
                        and location.ny is not None
                    ):
                        ensure_location_grid(
                            location.location_id,
                            nx=location.nx,
                            ny=location.ny,
                            latitude=location.latitude,
                            longitude=location.longitude,
                        )
                    continue
                if callable(create_location):
                    try:
                        create_location(location)
                    except ValueError:
                        # Another worker/admin created the anchor meanwhile;
                        # retain that canonical row and continue ingesting.
                        continue
                elif callable(upsert_location):
                    upsert_location(location)
        grid_groups: dict[tuple[int, int], list[WeatherTarget]] = {}
        mid_groups: dict[tuple[str, str], list[WeatherTarget]] = {}
        for target in targets:
            assert target.location.nx is not None and target.location.ny is not None
            grid_key = (target.location.nx, target.location.ny)
            grid_groups.setdefault(grid_key, []).append(target)
            if include_mid and target.has_mid:
                land_region_code = target.land_region_code
                temperature_region_code = target.temperature_region_code
                if land_region_code is None or temperature_region_code is None:
                    raise ValueError("중기예보에는 land/temperature region code가 모두 필요합니다.")
                mid_key = (land_region_code, temperature_region_code)
                mid_groups.setdefault(mid_key, []).append(target)
        mid_limit = max_mid_groups if max_mid_groups is not None else max_grids
        if len(mid_groups) > mid_limit:
            raise ValueError(
                f"중기예보 지역 조합 수가 상한을 초과했습니다: {len(mid_groups)} > {mid_limit}"
            )
        timings["planned_grids"] = len(grid_groups) if include_base else 0
        export_collector = None
        prepared_exports = {}
        if export_artifact_root is not None and not mid_export_mode:
            # 기존 혼합 batch를 명시 단일 KMA grid dataset에서만 분리한다.
            # OFF인 기존 경로의 chunk/메모리/성공 의미를 그대로 둔다.
            if (
                not include_base
                or base_datasets is None
                or len(base_datasets) != 1
                or not base_datasets.issubset(
                    {
                        KMA_ULTRA_SHORT_NOWCAST,
                        KMA_ULTRA_SHORT_FORECAST,
                        KMA_SHORT_FORECAST,
                    }
                )
                or include_mid
                or include_alerts
            ):
                raise ValueError("export opt-in은 단일 KMA 격자 실황/예보 job만 지원합니다.")
            from kortravelweather.export_collector import KmaNowcastExportCollector

            export_collector = KmaNowcastExportCollector(
                repository, run_id=run.run_id, artifact_root=export_artifact_root
            )
            try:
                from kortravelweather.export_kma_cohort import declare_kma_grid_cohort

                declare_kma_grid_cohort(
                    repository, run_id=run.run_id, dataset_key=next(iter(base_datasets)),
                    grid_groups=grid_groups, rotation_runs=rotation_runs,
                )
            except Exception:
                # export metadata 불가용은 원래 격자 수집을 실패시키지 않는다.
                logger.warning("kma_export_cohort_deferred run_id=%s", run.run_id)
        sources: list[dict[str, Any]] = []
        values: list[WeatherValue] = []
        alert_sources: list[dict[str, Any]] = []
        alert_values: list[WeatherValue] = []
        response_rows_total = 0
        normalized_values_total = 0
        #: Metrics dropped as KMA Missing sentinels or out-of-range values,
        #: keyed ``"{dataset}:{missing|invalid}:{category}"`` (per response).
        values_skipped: Counter[str] = Counter()
        #: Values the grid/mid responses yielded, before fan-out to locations.
        values_accepted = 0
        alert_locations_seen: set[str] = set()
        #: 이번에 넣을 발표가 있던 위치. 이미 다 들어간 위치는 게시에 성공한 것으로 세지 않는다.
        alert_locations_pending: set[str] = set()
        alert_locations_published: set[str] = set()
        alert_skipped_locations: set[str] = set()
        heartbeat = getattr(repository, "heartbeat_sync_run", None)
        last_heartbeat = [-HEARTBEAT_INTERVAL_SECONDS]

        def keep_alive() -> None:
            nonlocal last_progress_log
            # 격자·chunk마다 불리지만 lease(``SYNC_RUN_LEASE_MINUTES``)는 수 시간이다.
            # 갱신 transaction은 간격마다 한 번만 연다(전에는 단기예보 run 한 번에 약 900번).
            # 그래서 취소·회수로 run이 끝난 것을 여기서는 최대 간격만큼 늦게 본다. 게시 자체는 늦지
            # 않는다: ``WeatherRepository._ingest_batch_session``이 batch마다 run 행을 FOR UPDATE로
            # 잠그고 ``running``이 아니면 거절하며, export 쪽은 ``ExportLifecycle._locked``로 잠근
            # run 행의 상태를 ``expect_chunk``·close 경로가 다시 본다.
            now = time.monotonic()
            if callable(heartbeat) and now - last_heartbeat[0] >= HEARTBEAT_INTERVAL_SECONDS:
                if heartbeat(run.run_id) is False:
                    raise RuntimeError("sync run lease가 만료되어 publish를 중단했습니다.")
                last_heartbeat[0] = now
            if time.monotonic() - last_progress_log >= 60:
                # 고빈도 행별 로그·DB 쓰기 없이 장기 작업의 실제 진행을 관측한다.
                logger.info("kma_collection_progress run_id=%s counts=%s", run.run_id,
                            diagnostic_counts())
                last_progress_log = time.monotonic()

        async def flush_alert_batch() -> None:
            nonlocal published_values
            batch_locations = {value.location_id for value in alert_values}
            loaded, skipped = await _publish_alerts(
                repository, alert_sources, alert_values, keep_alive
            )
            published_values += loaded
            alert_skipped_locations.update(skipped)
            alert_locations_published.update(batch_locations - set(skipped))
            empty = uncited_sources(alert_sources, alert_values)
            if empty:
                await asyncio.to_thread(repository.ingest_batch, source_records=empty, values=[])
            alert_sources.clear()
            alert_values.clear()

        async def flush_grid_batch() -> None:
            nonlocal published_values
            for chunk_sources, chunk in chunk_publications(
                sources,
                values,
                max_locations=GRID_PUBLISH_LOCATIONS,
                max_values=GRID_PUBLISH_VALUES,
            ):
                keep_alive()
                published_values += await timed_publish(
                    repository.ingest_batch, source_records=chunk_sources, values=chunk
                )
            empty = uncited_sources(sources, values)
            if empty:
                await timed_publish(repository.ingest_batch, source_records=empty, values=[])
            sources.clear()
            values.clear()

        drift_grids: set[str] = set()

        async def fetch_group(
            group_targets: Sequence[WeatherTarget],
            include_mid_for_group: bool,
            source_entity_id: str,
            nowcast_at: _NowcastAt | None = None,
        ) -> tuple[Sequence[WeatherTarget], list[StagedResponse], Counter[str]] | GridFetchFailure:
            remaining_rows = min(GRID_RESPONSE_ROWS, max_response_rows - response_rows_total)
            remaining_values = max_values - normalized_values_total
            if remaining_rows <= 0:
                raise ValueError("provider response row 예산이 소진되었습니다.")
            if remaining_values < len(group_targets):
                raise ValueError("normalized fact 예산이 target fan-out을 수용하지 못합니다.")
            skipped: Counter[str] = Counter()
            phase_timings: Counter[str] = Counter()
            started = time.monotonic()
            try:
                responses = await stage_grid(
                    client=client,
                    target=group_targets[0],
                    include_mid=include_mid_for_group,
                    include_base=include_base and not include_mid_for_group,
                    base_datasets=(
                        frozenset({KMA_ULTRA_SHORT_NOWCAST}) if nowcast_at else base_datasets
                    ),
                    data_client=data_client,
                    retries=retries,
                    source_entity_id=source_entity_id,
                    max_response_rows=remaining_rows,
                    max_normalized_values=min(
                        GRID_RESPONSE_VALUES, max(1, remaining_values // len(group_targets))
                ),
                skipped=skipped,
                timings=phase_timings,
                nowcast_base=nowcast_at or nowcast_base,
                )
            except (KmaError, KmaGridNoDataError, ProviderSchemaDriftError) as exc:
                # SDK의 유한 재시도가 끝난 한 격자만 격리한다. 인증·할당량·요청
                # 오류 및 모르는 예외는 전체 원인이므로 후속 요청을 중단한다.
                # 형식 변경(라이브러리 ``*SchemaDriftError``·weather 중기 검사)은 응답 하나
                # 단위라 격자 하나의 이상일 수도 있다. 그 격자만 PROVIDER_SCHEMA_DRIFT로
                # 미루고 세다가, 서로 다른 격자 MAX_SCHEMA_DRIFT_GRIDS개에서 나오면 원천
                # 형식이 바뀐 것으로 보고 run을 failed로 닫는다. 격자가 아닌 중기 묶음은 바로 실패.
                if is_schema_drift(exc):
                    drift_grids.add(source_entity_id)
                    if (
                        not source_entity_id.startswith("grid:")
                        or len(drift_grids) >= MAX_SCHEMA_DRIFT_GRIDS
                    ):
                        raise
                    logger.warning(
                        "kma_grid_schema_drift_isolated grid=%s count=%d",
                        source_entity_id, len(drift_grids),
                    )
                    return GridFetchFailure(source_entity_id, "PROVIDER_SCHEMA_DRIFT")
                code = (
                    "PROVIDER_NO_DATA" if isinstance(exc, KmaGridNoDataError)
                    else {
                        "network": "PROVIDER_NETWORK",
                        "server": "PROVIDER_SERVER",
                        "parse": "PROVIDER_PARSE",
                    }.get(exc.failure_kind)
                )
                if (
                    not source_entity_id.startswith("grid:") or code is None
                    or (isinstance(exc, KmaError) and exc.status_code in {401, 403, 429})
                ):
                    raise
                return GridFetchFailure(source_entity_id, code)
            finally:
                timings["fetch_ms"] += phase_timings["fetch_ms"]
                timings["base_requests_fetched"] += phase_timings["base_requests_fetched"]
                timings["normalize_ms"] += max(
                    0, int((time.monotonic() - started) * 1000) - phase_timings["fetch_ms"],
                )
            # provider 내부의 일시적 할당은 라이브러리가 소유한다. 대기열에는
            # 격자당 raw JSON 8MiB·정규화 fact 5,000개 이내만 진입시킨다.
            size = sum(
                len(
                    json.dumps(response.source_record, ensure_ascii=False, default=str).encode(
                        "utf-8"
                    )
                )
                for response in responses
            )
            if size > GRID_RESPONSE_BYTES:
                raise ValueError("격자 응답 바이트 상한을 초과했습니다.")
            return group_targets, responses, skipped

        async def append_group(
            group_targets: Sequence[WeatherTarget],
            responses: list[StagedResponse],
            skipped: Counter[str],
        ) -> None:
            nonlocal response_rows_total, normalized_values_total, values_accepted, published_values
            if len(sources) >= KMA_STAGE_SOURCES:
                await flush_grid_batch()
            keep_alive()
            # 선행 요청은 이전 격자의 예산 차감을 기다리지 않으므로 소비 시 재검사한다.
            rows = sum(
                len((response.source_record.get("payload") or {}).get("rows", []))
                for response in responses
            )
            facts = sum(len(response.values) for response in responses) * len(group_targets)
            if response_rows_total + rows > max_response_rows:
                raise ValueError("provider response row 수가 상한을 초과했습니다.")
            if normalized_values_total + facts > max_values:
                raise ValueError("normalized fact 수가 상한을 초과했습니다.")
            values_skipped.update(skipped)
            values_accepted += sum(len(response.values) for response in responses)
            for response in responses:
                payload = response.source_record.get("payload") or {}
                row_count = len(payload.get("rows", [])) if isinstance(payload, Mapping) else 0
                response_rows_total += row_count
                if response_rows_total > max_response_rows:
                    raise ValueError(
                        f"provider response row 수가 상한을 초과했습니다: "
                        f"{response_rows_total} > {max_response_rows}"
                    )
                if export_collector is not None:
                    record = {**response.source_record, "run_id": run.run_id}
                    if record["dataset_key"] != KMA_ULTRA_SHORT_NOWCAST:
                        published_values += await timed_publish(
                            export_collector.ingest_fanout,
                            prepared_exports.get(record["source_entity_id"]),
                            record=record,
                            values=response.values,
                            location_ids=[target.location.location_id for target in group_targets],
                            max_values=GRID_PUBLISH_VALUES,
                            max_locations=GRID_PUBLISH_LOCATIONS,
                            heartbeat=keep_alive,
                        )
                        prepared_exports.pop(record["source_entity_id"], None)
                        normalized_values_total += len(response.values) * len(group_targets)
                        continue
                    # 원래 게시 상한 안에서만 whole-grid capture를 시도한다.
                    # 큰 grid도 원본 저장은 기존 bounded batch로 계속한다.
                    group_count = len(response.values) * len(group_targets)
                    if (
                        0 < group_count <= GRID_PUBLISH_VALUES
                        and len(group_targets) <= GRID_PUBLISH_LOCATIONS
                    ):
                        group_values = [
                            value.model_copy(update={"location_id": target.location.location_id})
                            for target in group_targets
                            for value in response.values
                        ]
                        published = await timed_publish(
                            export_collector.ingest,
                            prepared_exports.get(record["source_entity_id"]),
                            record=record,
                            values=group_values,
                        )
                        prepared_exports.pop(record["source_entity_id"], None)
                        published_values += published
                        normalized_values_total += group_count
                        continue
                    # export capture로 가지 않는 응답(전부 결측 등)의 준비된 attempt는
                    # 승인될 수 없다. preparing으로 남기지 않고 바로 실패로 닫는다.
                    unrouted = prepared_exports.pop(record["source_entity_id"], None)
                    if unrouted is not None:
                        code = ("NO_NORMALIZED_POINTS" if group_count == 0
                                else "PUBLISH_LIMIT_EXCEEDED")
                        await asyncio.to_thread(export_collector._reject, unrouted.identity, code)
                sources.append({**response.source_record, "run_id": run.run_id})
                # One immutable response is fanned out to every catalog anchor
                # sharing its grid/region. Append one fact at a time so the
                # aggregate cap is enforced before another object is retained.
                for target_row in group_targets:
                    # 다음 위치를 더하기 전에 비워 staging 초과와 잔여 소형 publish를
                    # 피한다. 한 위치가 상한보다 커도 위치의 facts는 나누지 않는다.
                    if values and len(values) + len(response.values) > GRID_STAGE_VALUES:
                        await flush_grid_batch()
                    # 이전 target에서 flush한 경우 현재 response의 lineage를 다시 넣는다.
                    if not any(
                        source["source_record_key"] == response.source_record["source_record_key"]
                        for source in sources
                    ):
                        sources.append({**response.source_record, "run_id": run.run_id})
                    for value in response.values:
                        if normalized_values_total >= max_values:
                            raise ValueError(
                                f"normalized fact 수가 상한을 초과했습니다: >= {max_values}"
                            )
                        values.append(
                            value.model_copy(
                                update={"location_id": target_row.location.location_id}
                            )
                        )
                        normalized_values_total += 1
                    if len(values) >= GRID_STAGE_VALUES:
                        await flush_grid_batch()
            keep_alive()

        async def backfill_nowcast(hour: datetime) -> None:
            """앞 회차가 직전 시각으로 물러나 비어 있는 한 시간을 한 번 더 받는다.

            ``hour``는 이번에 받은 관측 시각이다. 앞 회차가 받았는데도 그 한 시간 전 값이 없는
            격자만 한 번씩 부른다. 순환으로 새로 온 격자는 앞 회차가 부르지 않았으므로 빈 시간으로
            세지 않는다.
            다음 회차는 그다음 시각을 보므로 같은 시각을 다시 부르지 않는다. 이번 수집은 이미
            끝났으므로 원천이나 저장이 실패하면 보충만 그만둔다.
            """
            nonlocal normalized_values_total, published_values, response_rows_total
            lookup = getattr(repository, "locations_without_value_at", None)
            if not callable(lookup):
                return
            previous = hour - timedelta(hours=1)
            fetched = await asyncio.to_thread(
                repository.source_entities_fetched, provider=KMA_PROVIDER_NAME,
                dataset_key=KMA_ULTRA_SHORT_NOWCAST, start=previous, end=hour,
            )
            representatives = {
                group[0].location.location_id: (key, group)
                for key, group in grid_groups.items() if f"grid:{key[0]}:{key[1]}" in fetched
            }
            missing = await asyncio.to_thread(
                lookup, list(representatives), provider=KMA_PROVIDER_NAME,
                dataset_key=KMA_ULTRA_SHORT_NOWCAST, target_at=previous,
            )
            if not missing:
                return
            now = kst_now()
            runs_today = await asyncio.to_thread(
                repository.sync_runs_started_since, run,
                now.replace(hour=0, minute=0, second=0, microsecond=0),
            )
            limit = nowcast_backfill_limit(
                grids=len(grid_groups), runs_today=runs_today, now=now
            )
            if not limit:
                timings["nowcast_backfill_skipped"] += len(missing)
                return
            # 다음 자료가 나오기 1분 전을 기준으로 부르면 라이브러리가 바로 그 시각을 고른다.
            at = _NowcastAt(hour - timedelta(minutes=1))

            async def fetch_missing(location_id: str) -> Any:
                if not await take():
                    timings["nowcast_backfill_skipped"] += 1
                    return None
                key, group = representatives[location_id]
                return await fetch_group(group, False, f"grid:{key[0]}:{key[1]}", at)

            pending = [
                (lambda location_id=location_id: fetch_missing(location_id))
                for location_id in missing
            ]
            async with (
                repository.daily_calls(NOWCAST_BACKFILL_KEY, limit=limit) as take,
                aclosing(_prefetch_grids(pending)) as prefetched,
            ):
                async for frame in prefetched:
                    if frame is None:
                        continue
                    if isinstance(frame, GridFetchFailure):
                        if frame.code == "PROVIDER_NO_DATA":
                            continue
                        return
                    group_targets, responses, _ = frame
                    records = [
                        {**response.source_record, "run_id": run.run_id} for response in responses
                    ]
                    late = [
                        value.model_copy(update={"location_id": target.location.location_id})
                        for response in responses
                        for target in group_targets
                        for value in response.values
                        if value.observed_at == previous
                    ]
                    rows = sum(len(record["payload"].get("rows", [])) for record in records)
                    if (
                        normalized_values_total + len(late) > max_values
                        or response_rows_total + rows > max_response_rows
                    ):
                        return
                    normalized_values_total += len(late)
                    response_rows_total += rows
                    for chunk_sources, chunk in chunk_publications(
                        records, late,
                        max_locations=GRID_PUBLISH_LOCATIONS, max_values=GRID_PUBLISH_VALUES,
                    ):
                        keep_alive()
                        published_values += await timed_publish(
                            repository.ingest_batch, source_records=chunk_sources, values=chunk
                        )
                    timings["nowcast_backfilled"] += bool(late)

        if export_collector is not None:
            # 모든 격자의 export를 HTTP·ingest 파이프라인 전에 준비한다(중기·SDK·AirKorea와
            # 같은 방식). 준비(begin/claim/declare)는 run 행을 FOR UPDATE로 잡는다. 파이프라인
            # 안에서 준비하면 다음 격자 준비가 앞 격자 ingest(행을 잡은 채 정규화·검증)와 늘
            # 겹쳐 잠금 예산을 다 쓰고 격자를 거절한다(운영 2026-10-26: short 142건,
            # ultra_short 39건 PREPARE_FAILED). 재시도 정책은 남은 경합의 안전망이다.
            dataset_key = next(iter(base_datasets))
            collector = export_collector

            def prepare_grids() -> dict[str, Any]:
                prepared: dict[str, Any] = {}
                for (nx, ny), group in grid_groups.items():
                    if len(group) > GRID_PUBLISH_LOCATIONS:
                        continue
                    location = group[0].location
                    prepared[f"grid:{nx}:{ny}"] = collector.prepare(
                        entity_id=f"grid:{nx}:{ny}",
                        nx=location.nx,
                        ny=location.ny,
                        location_ids=[target.location.location_id for target in group],
                        dataset_key=dataset_key,
                    )
                return prepared

            prepared_exports.update(await timed_publish(prepare_grids))
        calls = []
        if include_base:
            calls.extend(
                (
                    lambda group=group_targets, key=grid_key: fetch_group(
                        group, False, f"grid:{key[0]}:{key[1]}"
                    )
                )
                for grid_key, group_targets in grid_groups.items()
            )
        mid_requests_fetched = len(mid_groups) * 2
        calls.extend(
            (
                lambda group=group_targets, key=mid_region_codes: fetch_group(
                    group, True, f"mid-region:{key[0]}:{key[1]}"
                )
            )
            for mid_region_codes, group_targets in mid_groups.items() if not mid_export_mode
        )
        nowcast_hours: set[datetime] = set()
        # aclosing은 append/DB 실패 시에도 generator의 finally를 즉시 실행한다.
        keep_alive()
        try:
            async with aclosing(_prefetch_grids(calls)) as prefetched:
                async for frame in prefetched:
                    if isinstance(frame, GridFetchFailure):
                        grid_failures[frame.code] += 1
                        deferred_grid_ids.append(frame.source_entity_id)
                        grid_failure_codes[frame.source_entity_id] = frame.code
                        # 준비된 export attempt는 finally가 실패로 닫는다. 이전 head를
                        # 빈 값으로 덮거나 불완전 cohort를 최신으로 승격하지 않는다.
                        del frame
                        continue
                    group_targets, responses, skipped = frame
                    del frame
                    nowcast_hours.update(
                        value.observed_at
                        for response in responses
                        if response.source_record["dataset_key"] == KMA_ULTRA_SHORT_NOWCAST
                        for value in response.values
                        if value.observed_at is not None
                    )
                    started = time.monotonic()
                    publish_before = timings["publish_ms"]
                    facts_before = normalized_values_total
                    try:
                        await append_group(group_targets, responses, skipped)
                        if any(str(response.source_record.get("source_entity_id", "")).startswith(
                            "grid:",
                        ) for response in responses):
                            timings["completed_grids"] += 1
                            if any(response.values for response in responses):
                                completed_grid_with_values = True
                    except OperationalError as exc:
                        state = original_sqlstate(exc)
                        # 여러 격자가 섞인 staging batch는 격자 단위로
                        # 분리할 수 없다. export 직접 게시 경로의 잠금 재시도 소진만
                        # 격리하고 연결/디스크/권한/소유권 오류는 원래대로 실패한다.
                        direct_export = export_collector is not None and all(
                            response.source_record["dataset_key"] != KMA_ULTRA_SHORT_NOWCAST
                            or (
                                0 < len(response.values) * len(group_targets) <= GRID_PUBLISH_VALUES
                                and len(group_targets) <= GRID_PUBLISH_LOCATIONS
                            ) for response in responses
                        )
                        if not direct_export or state not in {"55P03", "40P01", "40001"}:
                            raise
                        authoritative_count_required = True
                        grid_failures["DB_LOCK_CONTENTION"] += 1
                        deferred_grid_ids.append(str(responses[0].source_record["source_entity_id"]))
                        # 어느 chunk까지 commit됐는지 추측하지 않는다. 이 격자의
                        # 전체 예상 fact를 예산에서 차감해 뒤 격자가 상한을 넘지 않는다.
                        normalized_values_total = max(
                            normalized_values_total,
                            facts_before
                            + sum(len(r.values) for r in responses) * len(group_targets),
                        )
                    finally:
                        timings["normalize_ms"] += max(
                            0, int((time.monotonic() - started) * 1000)
                            - (timings["publish_ms"] - publish_before),
                        )
                    del group_targets, responses, skipped
        finally:
            # 소비 실패·취소로 ingest하지 못한 준비 attempt는 다음 claim까지 preparing으로
            # 남아 publisher가 계속 재시도한다. 남은 것만 실패로 닫는다(best-effort).
            leftovers = [
                (key, item) for key, item in prepared_exports.items() if item is not None
            ]
            prepared_exports.clear()
            if export_collector is not None and leftovers:
                collector = export_collector

                def reject_leftovers() -> None:
                    # DB 장애로 실패가 길어지면 남은 것은 다음 claim/publisher에 맡긴다.
                    deadline = time.monotonic() + LEFTOVER_REJECT_SECONDS
                    for index, (key, item) in enumerate(leftovers):
                        if time.monotonic() > deadline:
                            logger.warning(
                                "kma_export_leftover_reject_deferred run_id=%s remaining=%d",
                                run.run_id, len(leftovers) - index,
                            )
                            return
                        # 원천이 빈 응답을 준 격자는 까닭을 남긴다. 지점 수가 수집이 끊긴 것과
                        # 가른다(``export_location_times``).
                        collector._reject(
                            item.identity, "NOT_INGESTED", reason=grid_failure_codes.get(key),
                        )

                await asyncio.to_thread(reject_leftovers)
        if nowcast_base.published and nowcast_hours:
            try:
                with _single_attempt(client):
                    await backfill_nowcast(max(nowcast_hours))
            except (KmaError, ProviderSchemaDriftError, SQLAlchemyError, ValueError) as exc:
                logger.warning(
                    "kma_nowcast_backfill_stopped run_id=%s error=%s",
                    run.run_id, type(exc).__name__,
                )
        if mid_export_mode:
            from .mid_export import collect_mid_exports

            mid_result = await collect_mid_exports(
                repository=repository, run_id=run.run_id, targets=targets,
                data_client=data_client, artifact_root=export_artifact_root,
                max_response_rows=max_response_rows, max_values=max_values,
                retries=retries, heartbeat=keep_alive,
            )
            published_values += mid_result["loaded"]
            response_rows_total += mid_result["response_rows"]
            normalized_values_total += mid_result["normalized_values"]
            values_accepted += mid_result["values_accepted"]
            mid_requests_fetched = mid_result["requests_fetched"]
        alert_groups = 0
        alert_rows_total = 0
        alert_values_stored = 0
        if include_alerts:
            if data_client is None:
                raise ValueError("특보에는 DataGoKrClient가 필요합니다.")
            alert_targets: dict[str, list[WeatherTarget]] = {}
            for target in alert_target_list:
                configured = target.location.metadata.get("kma_alert_station_id")
                station = str(configured or alert_station_id or "108").strip()
                if not station:
                    raise ValueError("KMA 특보 관측소 ID가 비어 있습니다.")
                alert_targets.setdefault(station, []).append(target)
            # The warning API accepts date/datetime values. Keep a short,
            # deterministic window so hourly runs do not repeatedly fetch an
            # unbounded historical response. Each target group is tied to its
            # configured issuing office; Seoul warnings are never fanned out to
            # a target configured for another office.
            alert_drift_stations: set[str] = set()
            for station, station_targets in alert_targets.items():
                keep_alive()
                alert_to = kst_now()
                alert_from = alert_to - timedelta(days=3)

                def fetch_warnings(
                    station_id: str = station,
                    from_at: datetime = alert_from,
                    to_at: datetime = alert_to,
                ) -> Any:
                    return data_client.weather_warning_list(
                        stn_id=station_id,
                        from_tm_fc=from_at,
                        to_tm_fc=to_at,
                        num_of_rows=min(100, max_response_rows),
                    )

                try:
                    warning_items = _bounded_rows(
                        await _kma_provider_call(
                            fetch_warnings,
                            dataset="kma_weather_alerts",
                            retries=retries,
                        ),
                        limit=max_response_rows - response_rows_total,
                        label="기상특보",
                    )
                    # 형식 검사는 발표관서 응답 하나 단위로 한다(행마다가 아니다).
                    check_weather_warning_schema(warning_items)
                except Exception as exc:
                    # 형식 변경은 한 발표관서 응답의 이상일 수도 있다. 그 관서만 건너뛰고 세다가
                    # 서로 다른 관서 MAX_SCHEMA_DRIFT_GRIDS곳에서 나오면 run을 실패시킨다.
                    if not is_schema_drift(exc):
                        raise
                    alert_drift_stations.add(station)
                    if len(alert_drift_stations) >= MAX_SCHEMA_DRIFT_GRIDS:
                        raise
                    logger.warning(
                        "kma_alert_schema_drift_isolated station=%s count=%d",
                        station, len(alert_drift_stations),
                    )
                    continue
                alert_groups += 1
                alert_rows_total += len(warning_items)
                response_rows_total += len(warning_items)
                # One source row per notice keeps the immutable fact identity
                # unique even when several notices share the same issue time.
                entity_id = f"kma-alert:{station}"
                notices: list[tuple[Any, WeatherValue, dict[str, Any]]] = []
                for item in warning_items:
                    template = weather_warning_to_weather_values(
                        [item], location_id=entity_id, known_at=alert_to, check_schema=False
                    )
                    if not template:
                        continue
                    notices.append((item, template[0], {
                        "source_record_key": template[0].source_record_key,
                        "provider": KMA_PROVIDER_NAME,
                        "dataset_key": "kma_weather_alerts",
                        "source_entity_type": "weather_response",
                        "source_entity_id": entity_id,
                        "payload": {
                            "dataset_key": "kma_weather_alerts",
                            "location_id": entity_id,
                            "rows": [_json_row(item)],
                            "response_metadata": {},
                        },
                        "fetched_at": alert_to,
                        "run_id": run.run_id,
                    }))
                # 목록은 사흘 치라 같은 발표가 매시 다시 온다. 발표마다 아직 없는 위치만 넣는다.
                # 원문이 바뀐 발표, 앞 실행이 일부만 넣은 발표, 새로 생긴 위치는 여기서 남는다.
                stored = await _stored_alert_locations(
                    repository, [source for _, _, source in notices]
                )
                for item, notice, source in notices:
                    if len(alert_sources) >= KMA_STAGE_SOURCES:
                        await flush_alert_batch()
                    # 넣을 위치가 없어도 이번 실행이 받은 원천으로 남긴다(``uncited_sources``).
                    alert_sources.append(source)
                    present = stored.get(str(source["source_record_key"]), frozenset())
                    for target in station_targets:
                        if not _warning_matches_target(item, target):
                            continue
                        location_id = target.location.location_id
                        alert_locations_seen.add(location_id)
                        if location_id in present:
                            alert_values_stored += 1
                            continue
                        alert_locations_pending.add(location_id)
                        if normalized_values_total >= max_values:
                            raise ValueError("normalized fact 수가 상한을 초과했습니다.")
                        if not alert_sources:
                            alert_sources.append(source)
                        alert_values.append(
                            notice.model_copy(update={"location_id": location_id})
                        )
                        normalized_values_total += 1
                        if len(alert_values) >= KMA_STAGE_VALUES:
                            await flush_alert_batch()
                keep_alive()
        grids_fetched = timings["completed_grids"] if include_base else 0
        # 결측뿐인 격자도 조회 완료로 센다. 잠금 실패 격자는 일부 chunk가 commit됐거나
        # 정규화 값이 있어도 게시를 끝낸 격자가 아니므로 이것만으로 성공 처리하지 않는다.
        if (grid_failures and not grids_fetched) or (
            "DB_LOCK_CONTENTION" in grid_failures and not completed_grid_with_values
        ):
            raise KmaAllGridsFailedError(grid_failures)
        base_requests_fetched = timings["base_requests_fetched"]
        # Every fact publishes in location chunks, each its own short
        # transaction holding only its own locations' locks.  One transaction
        # for the run held every location it touched for as long as the
        # insert took: alerts (fanned out to all 1,450 locations) for over an
        # hour on 2026-10-01, a short-forecast run for 4h03m on 2026-10-02,
        # with every other writer queued behind them.
        #
        # 메모리 상한에 도달한 grid batch는 수집 도중에 게시한다. 이후 provider/DB
        # 실패 시 이미 commit된 fact는 유지하며 다음 실행이 unique key로 멱등 재수집한다.
        # Each
        # published chunk is every fact of whole responses for its locations,
        # and the next run replays the rest (published facts are an
        # idempotent no-op).  Every chunk carries the source records its facts
        # cite, so each one re-checks that the run still owns its lease.
        # 특보도 제한된 batch 안에서만 skip 재시도한다. source 인용을 먼저 검사하고
        # chunk 목록은 하나씩 생성한다.
        #
        # Alerts skip a location another writer holds (``_publish_alerts``):
        # the next hourly run fetches the same notices, so a held location
        # costs one tick of freshness instead of the whole run.  The run fails
        # only when none of the locations with a notice left to add could be published.
        grid_publications = chunk_publications(
            sources,
            values,
            max_locations=GRID_PUBLISH_LOCATIONS,
            max_values=GRID_PUBLISH_VALUES,
        )
        await flush_alert_batch()
        # 하나라도 notice 게시가 누락된 location은 이후 batch 성공에도 incomplete다.
        alerts_skipped = sorted(alert_skipped_locations)
        alerts_starved: list[str] = []
        skip_note: str | None = None
        # 수집 상태는 운영 콘솔·경보의 원천이다. 정상 격자의 공개 허용은 종결 시 따로 기록한다.
        status = "success"
        if grid_failures:
            status = "partial"
            skip_note = "KMA_GRID_DEFERRED " + json.dumps(
                dict(sorted(grid_failures.items())), separators=(",", ":"),
            )
        if alerts_skipped:
            alert_locations = len(alert_locations_seen)
            observe_sync_locations_skipped(
                KMA_PROVIDER_NAME, "kma_weather_alerts", len(alerts_skipped)
            )
            alert_note = _alert_skip_note(alerts_skipped)
            skip_note = f"{alert_note}; {skip_note}" if skip_note else alert_note
            pending = len(alert_locations_pending)
            if not alert_locations_published and pending >= ALERT_PARTIAL_MIN_SKIPPED:
                # The note leads the error so the starvation check reads this
                # run's skips back like any other's.
                raise RuntimeError(
                    f"{skip_note}; 특보 location {pending}곳 모두 publish하지 못했습니다."
                )
            logger.warning(
                "kma_weather_alerts: %d/%d locations skipped on lock contention, "
                "left to the next tick: %s",
                len(alerts_skipped),
                alert_locations,
                ", ".join(alerts_skipped[:ALERT_SKIP_LOG_IDS]),
            )
            alerts_starved = _starved_alert_locations(repository, run, alerts_skipped)
            if alerts_starved:
                logger.warning(
                    "kma_weather_alerts: %d locations skipped %d runs in a row "
                    "(lock starvation): %s",
                    len(alerts_starved),
                    ALERT_STARVED_RUNS,
                    ", ".join(alerts_starved[:ALERT_SKIP_LOG_IDS]),
                )
            if alerts_starved or (
                len(alerts_skipped) >= ALERT_PARTIAL_MIN_SKIPPED
                and len(alerts_skipped) > ALERT_PARTIAL_SKIP_SHARE * alert_locations
            ):
                status = "partial"
        values_missing = sum(n for key, n in values_skipped.items() if ":missing:" in key)
        values_invalid = values_skipped.total() - values_missing
        values_attempted = values_accepted + values_skipped.total()
        if values_skipped:
            for key, count in values_skipped.items():
                dataset_key, reason, _category = key.split(":", 2)
                observe_sync_values_skipped(KMA_PROVIDER_NAME, dataset_key, reason, count)
            logger.warning(
                "KMA run %s skipped %d of %d values (missing sentinel / out of range): %s",
                run.run_id,
                values_skipped.total(),
                values_attempted,
                dict(values_skipped.most_common()),
            )
            if values_accepted == 0:
                raise KmaAllValuesSkippedError(
                    f"KMA 값 {values_attempted}건을 모두 건너뛰었습니다: "
                    f"{dict(values_skipped.most_common())}",
                    values_attempted=values_attempted, values_skipped=values_skipped.total(),
                    missing_values=values_missing, invalid_values=values_invalid,
                )
            if values_invalid or (
                values_missing >= VALUE_PARTIAL_MIN_SKIPPED
                and values_missing > VALUE_PARTIAL_SKIP_SHARE * values_attempted
            ):
                status = "partial"
                value_note = (
                    f"KMA 값 {values_skipped.total()}/{values_attempted}건 건너뜀 "
                    f"(missing {values_missing}, invalid {values_invalid})"
                )
                # The alert note, when present, must lead: the starvation
                # check reads it back from the start of the error.
                skip_note = f"{skip_note}; {value_note}" if skip_note else value_note
        for chunk_sources, chunk in grid_publications:
            keep_alive()
            # Off the event loop: a lock race retries with a blocking pause
            # (``WeatherRepository._retry_lock_race``).
            published_values += await timed_publish(
                repository.ingest_batch, source_records=chunk_sources, values=chunk
            )
        # Responses no fact cites -- notices that matched no location -- are
        # still fetched responses; they are recorded with the run's finish.
        final_sources = [
            *uncited_sources(sources, values),
            *uncited_sources(alert_sources, alert_values),
        ]
        publish_and_finish = getattr(repository, "publish_and_finish", None)
        if callable(publish_and_finish):
            loaded, finished = await timed_publish(
                publish_and_finish,
                run_id=run.run_id,
                source_records=final_sources,
                values=[],
                grids_fetched=grids_fetched,
                mid_groups_fetched=len(mid_groups),
                requests_fetched=base_requests_fetched + mid_requests_fetched + alert_groups,
                values_loaded_offset=(None if authoritative_count_required else published_values),
                allow_partial_grid_export=(
                    base_export_mode and status == "partial" and completed_grid_with_values
                ),
                status=status,
                error=skip_note,
            )
        else:
            loaded = (
                await timed_publish(
                    repository.ingest_batch, source_records=final_sources, values=[]
                )
                + published_values
            )
            finished = repository.finish_sync_run(
                run.run_id,
                status=status,
                grids_fetched=grids_fetched,
                mid_groups_fetched=len(mid_groups),
                requests_fetched=base_requests_fetched + mid_requests_fetched + alert_groups,
                values_loaded=loaded,
                error=skip_note,
            )
        if finished.status != status:
            raise RuntimeError(
                f"sync run ownership was lost before publish completion: {finished.status}"
            )
        if authoritative_count_required:
            published_values = loaded
        return {
            **diagnostic_counts(),
            "grid_failure_counts": dict(grid_failures),
            "deferred_grid_ids": deferred_grid_ids,
            "previous_data_preserved": bool(grid_failures),
            "values_attempted": values_attempted,
            "values_skipped": values_skipped.total(),
            "values_skipped_by_reason": dict(values_skipped.most_common()),
            "run_id": finished.run_id,
            "status": finished.status,
            "grids_fetched": grids_fetched,
            "mid_groups_fetched": len(mid_groups),
            "requests_fetched": base_requests_fetched + mid_requests_fetched + alert_groups,
            "alerts_fetched": alert_rows_total,
            "alert_values_already_stored": alert_values_stored,
            "values_loaded": loaded,
            "alert_locations_skipped": len(alerts_skipped),
            "alert_locations_skipped_sample": alerts_skipped[:ALERT_SKIP_LOG_IDS],
            "alert_locations_starved": alerts_starved,
        }
    except (Exception, asyncio.CancelledError) as exc:
        exc.kma_diagnostics = diagnostic_counts()
        failed_run = repository.finish_sync_run(
            run.run_id,
            status="failed",
            grids_fetched=0,
            requests_fetched=timings["base_requests_fetched"],
            # None keeps the count each committed chunk recorded on the run
            # row; ``published_values`` misses a chunk whose COMMIT landed
            # but whose reply did not.
            values_loaded=None,
            error=(
                "collection cancelled"
                if isinstance(exc, asyncio.CancelledError)
                else str(exc)[:2000]
            ),
        )
        recorded = getattr(failed_run, "values_loaded", None)
        if type(recorded) is int and recorded >= 0:
            exc.kma_diagnostics["published_values"] = recorded
        raise


def _alert_skip_note(skipped: Sequence[str]) -> str:
    """The run's note for skipped alert locations; ``_alert_skips_in`` reads it.

    IDs are percent-escaped, so a comma or bracket in one cannot break the
    list, and listed only up to ``ALERT_SKIP_NOTE_CHARS``.
    """
    listed: list[str] = []
    size = 0
    for location in skipped:
        escaped = quote(location, safe="-_.:~")
        if size + len(escaped) + 1 > ALERT_SKIP_NOTE_CHARS:
            break
        listed.append(escaped)
        size += len(escaped) + 1
    rest = len(skipped) - len(listed)
    note = f"lock 경합으로 특보 location {len(skipped)}곳 건너뜀: [{','.join(listed)}]"
    return note + (f" 외 {rest}곳" if rest else "") + " (다음 tick에 재시도)"


def _alert_skips_in(note: str | None) -> set[str]:
    """The location IDs a run's note says it skipped (none for any other note)."""
    match = _ALERT_SKIP_NOTE.match(note or "")
    if match is None:
        return set()
    return {unquote(location) for location in match.group(2).split(",") if location}


async def _stored_alert_locations(
    repository: Any, sources: Sequence[Mapping[str, Any]],
) -> Mapping[str, frozenset[str]]:
    """발표마다 이미 넣은 위치. 읽지 못하면 비어 있고, 그때는 예전처럼 모두 다시 넣는다."""
    read = getattr(repository, "stored_source_locations", None)
    if not callable(read) or not sources:
        return {}
    try:
        return await asyncio.to_thread(read, sources)
    except SQLAlchemyError as exc:
        logger.warning("kma_alert_stored_locations_unavailable error=%s", type(exc).__name__)
        return {}


async def _publish_alerts(
    repository: Any,
    alert_sources: Sequence[Mapping[str, Any]],
    alert_values: Sequence[WeatherValue],
    keep_alive: Any,
) -> tuple[int, list[str]]:
    """Publish alert facts in location chunks, skipping held locations.

    A skipped location's facts are left to the next hourly run, which fetches
    the same notices again; each fact is that location's whole notice, so the
    rest is never half a notice.  Only those locations go to the retry
    rounds.  Location advisory locks are only tried, in the repository's
    sorted order, so the lock order every ingest relies on is unchanged.

    A chunk whose transaction still spends its lock-race budget waited on
    some other lock -- partition DDL, the nightly drop, the run row -- and
    every later chunk would spend ~2 minutes the same way, so that fails the
    run at once, as before skipping, with an error that says so.  Any other
    error propagates too.  Returns what was published and the locations
    still skipped, sorted.
    """
    published = 0
    pending: Sequence[WeatherValue] = alert_values
    skipped: set[str] = set()
    for round_ in range(ALERT_SKIP_RETRY_ROUNDS + 1):
        if round_:
            if not skipped:
                break
            await asyncio.sleep(ALERT_SKIP_RETRY_SECONDS)
            pending = [value for value in alert_values if value.location_id in skipped]
            skipped = set()
        for chunk_sources, chunk in chunk_publications(
            alert_sources,
            pending,
            max_locations=ALERT_PUBLISH_LOCATIONS,
            max_values=max(1, len(pending)),
        ):
            keep_alive()
            try:
                # Off the event loop: a lock race retries with a blocking
                # pause (``WeatherRepository._retry_lock_race``).
                loaded, held = await asyncio.to_thread(
                    repository.ingest_skip_locked, source_records=chunk_sources, values=chunk
                )
            except OperationalError as exc:
                if not is_lock_conflict(exc):
                    raise
                raise RuntimeError(
                    "특보 publish chunk가 location lock이 아닌 lock(partition DDL·run row 등)을 "
                    "기다리다 재시도 예산을 다 썼습니다."
                ) from exc
            published += loaded
            skipped.update(held)
    return published, sorted(skipped)


def _starved_alert_locations(repository: Any, run: Any, skipped: Sequence[str]) -> list[str]:
    """Locations this run and the ``ALERT_STARVED_RUNS - 1`` runs before it all skipped.

    A failed run counts when its error carries the skip note (it skipped every
    location); one that failed for any other reason published nothing it
    could have skipped, so it neither counts nor breaks the streak.
    """
    provider = getattr(run, "provider", None)
    dataset_key = getattr(run, "dataset_key", None)
    if not skipped or provider is None or dataset_key is None:
        return []
    previous = [
        prior
        for prior in repository.list_sync_runs(
            limit=ALERT_STARVED_RUNS + 10, provider=provider, dataset_key=dataset_key
        )
        if prior.run_id != run.run_id
        and prior.status != "running"
        and (prior.status != "failed" or _ALERT_SKIP_NOTE.match(prior.error or ""))
    ][: ALERT_STARVED_RUNS - 1]
    if len(previous) < ALERT_STARVED_RUNS - 1:
        return []
    starved = set(skipped)
    for prior in previous:
        starved &= _alert_skips_in(prior.error)
    return sorted(starved)


async def _retry_call(call: Any, *, retries: int) -> Any:
    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            return await call()
        except (AssertionError, TypeError, ValueError):
            # Contract/parse failures are deterministic and must not spend
            # additional provider quota. The python-kma-api client already
            # retries its transport boundary; this loop is only a final guard
            # for transient connection-like exceptions from custom clients.
            raise
        except Exception as exc:
            retryable = getattr(exc, "retryable", None)
            if retryable is not None and retryable is not True:
                # python-kma-api marks auth, request and parse failures as
                # deterministic. Retrying them only burns quota and obscures
                # the actionable error.
                raise
            if retryable is None and not isinstance(exc, (ConnectionError, TimeoutError, OSError)):
                # Unknown application exceptions are treated as contract
                # failures. Only explicit provider retryable errors and
                # transport exceptions may consume the retry budget.
                raise
            last_error = exc
            if attempt >= retries:
                break
            await asyncio.sleep(exponential_delay(0.25, attempt, cap=5.0))
    assert last_error is not None
    raise last_error
