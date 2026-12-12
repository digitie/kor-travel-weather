"""산림청 국립산림과학원 청정넷(AICAN) 미세먼지 adapter.

Two data.go.kr datasets, and they are approved separately:

- ``15078005`` 측정데이터 -- PM10/PM2.5/PM1.0 plus temperature, humidity and
  wind, at ten-minute marks.  This is the one that carries the readings.
- ``15078013`` 운영현황 -- the station catalog, and the *only* place the
  coordinates live.  A measurement row names a ``station_code`` and nothing
  else, so without this dataset a reading cannot be placed anywhere.

That split is why this source can be half-available: a key approved for the
first and not the second fetches perfectly good numbers that cannot be
anchored.  :func:`fetch_dust` reports that as a skip naming the dataset to
apply for, rather than as a failure -- approval takes days, and a schedule that
goes red every morning for something nobody can fix that morning is noise.

The date filter is exclusive at both ends: ``start_date`` and ``end_date`` set
to the same day return nothing at all, which is why the window is widened by a
day on each side and then trimmed here.
"""

from __future__ import annotations

import asyncio
import logging
import re
import threading
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from krforest import ForestClient, ForestDustMeasurement, ForestDustStation
from krforest.exceptions import ForestAuthError

from kortravelweather.metrics import observe_schema_drift
from kortravelweather.models import KST, ForecastStyle, WeatherLocation, WeatherValue
from kortravelweather.ops_calllog import provider_client
from kortravelweather.providers.base import (
    jsonable,
    make_source_record,
    safe_location_suffix,
)

KRFOREST_PROVIDER = "python-krforest-api"
#: 청정넷 client의 형식 검사 모드. 이유는 ``_fetch_dust`` 주석.
DUST_SCHEMA_DRIFT_MODE = "warn"
KRFOREST_DUST_DATASET = "krforest_dust"

#: The station catalog this source cannot work without.
STATION_DATASET_ID = "15078013"

_METRIC_FIELDS: tuple[tuple[str, str, str | None, str], ...] = (
    ("PM10", "pm10", "㎍/㎥", "미세먼지 PM10"),
    ("PM25", "pm25", "㎍/㎥", "초미세먼지 PM2.5"),
    ("PM01", "pm01", "㎍/㎥", "극초미세먼지 PM1.0"),
    ("TEMP", "temperature", "℃", "기온"),
    ("HUMIDITY", "humidity", "%", "상대습도"),
    ("WIND_SPEED", "wind_speed", "m/s", "풍속"),
    ("WIND_DIRECTION", "wind_direction", "deg", "풍향"),
)


class DustCatalogUnavailable(RuntimeError):
    """The station catalog is not approved for this service key.

    Distinct from an outage on purpose: the caller reports this as a skip and
    keeps running, because the remedy is a 활용신청 that takes days.
    """


class DustPageEmpty(RuntimeError):
    """청정넷 응답이 있어야 할 행 없이 비었다 — run을 실패시킨다.

    client를 warn으로 두면 라이브러리의 빈 page(envelope) 검사도 경고로 낮아진다. 그래서 이 fetch가
    직접 본다: 관측소 목록이 비었거나, 이어지는 page가 비었거나, ``totalCount>0``인데 측정 page가
    비었으면 조용히 빈 결과로 끝내지 않는다(빈 결과는 success·게시 0건으로 보였다 — krforest 513개
    관측소가 좌표 없이 success였던 사고와 같은 모양). ``failure_kind``는 원인 서명에 쓰인다.
    """

    failure_kind = "empty_page"


def station_location(station: ForestDustStation) -> WeatherLocation | None:
    """Convert a 청정넷 station into an anchor, or ``None`` without coordinates."""
    if station.latitude is None or station.longitude is None:
        return None
    code = (station.station_code or "").strip()
    name = (station.description or "").strip() or f"청정넷 {code or '관측소'}"
    address = (station.address or "").strip()
    suffix = safe_location_suffix(
        code, discriminator=f"{code}|{name}|{station.latitude}|{station.longitude}"
    )
    return WeatherLocation(
        location_id=f"krforest-dust-{suffix}",
        name=name[:200],
        latitude=station.latitude,
        longitude=station.longitude,
        region_code=address[:32] or None,
        metadata={
            "measurement_point": {
                "provider": KRFOREST_PROVIDER,
                "station_id": code or None,
                "station_name": name,
                "address": address or None,
                "elevation": station.elevation,
                "network": "청정넷(AICAN)",
            }
        },
    )


def dust_source_record(
    measurement: ForestDustMeasurement, *, location_id: str, fetched_at: datetime
) -> dict[str, Any]:
    """One lineage record per reading.

    Ten-minute marks mean many readings per station per run, and each is its own
    fact; digesting the row keeps a replayed fetch on the record it already
    wrote instead of creating one per run.
    """
    return make_source_record(
        provider=KRFOREST_PROVIDER,
        dataset_key=KRFOREST_DUST_DATASET,
        location_id=location_id,
        payload=jsonable(measurement.raw),
        endpoint="/AicanDustData/dustData",
        fetched_at=fetched_at,
    )


def dust_to_weather_values(
    measurement: ForestDustMeasurement,
    *,
    location_id: str,
    source_record_key: str,
    known_at: datetime,
) -> list[WeatherValue]:
    observed_at = measurement.observed_at or known_at
    values: list[WeatherValue] = []
    for metric, attribute, unit, metric_name in _METRIC_FIELDS:
        raw_value = getattr(measurement, attribute)
        if raw_value is None:
            continue
        values.append(
            WeatherValue(
                location_id=location_id,
                provider=KRFOREST_PROVIDER,
                dataset_key=KRFOREST_DUST_DATASET,
                weather_domain="air_quality",
                forecast_style=ForecastStyle.OBSERVED,
                metric_key=metric,
                metric_name=metric_name,
                source_metric_key=attribute,
                value_number=Decimal(str(raw_value)),
                unit=unit,
                observed_at=observed_at,
                target_at=observed_at,
                known_at=known_at,
                collected_at=known_at,
                payload={
                    "station_code": measurement.station_code,
                    "observed_at": observed_at.isoformat(),
                    "raw_metric": attribute,
                },
                source_record_key=source_record_key,
            )
        )
    return values


def fetch_dust(
    *,
    api_key: str,
    hours: int = 3,
    max_records: int = 20_000,
    page_size: int = 1000,
    timeout: float | None = None,
    now: datetime | None = None,
) -> tuple[dict[str, ForestDustStation], list[ForestDustMeasurement]]:
    """Return the station catalog and the readings from the last ``hours``.

    Raises :class:`DustCatalogUnavailable` when the key is not approved for the
    catalog dataset, because the readings are useless without it.
    """
    return asyncio.run(
        _fetch_dust(
            api_key=api_key,
            hours=hours,
            max_records=max_records,
            page_size=page_size,
            client_timeout=timeout,
            now=now or datetime.now(KST),
        )
    )


async def _fetch_dust(
    *,
    api_key: str,
    hours: int,
    max_records: int,
    page_size: int,
    client_timeout: float | None,
    now: datetime,
) -> tuple[dict[str, ForestDustStation], list[ForestDustMeasurement]]:
    # 청정넷은 라이브러리 형식 검사를 늘 warn으로 둔다(KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE와 무관).
    # 측정값 key는 값이 비면 key째 빠지는데(라이브러리 표 주석, 1행 page 실측), 검증 표본은 page 1
    # 20행뿐이다. 이 fetch는 가장 최근 시각만 담긴 마지막 page(행 수 1~page_size)부터 읽으므로,
    # 그 page의 3행 이상이 모두 같은 측정값(pm01·avoc_* 등)을 비우면 raise에선 run 전체가 실패한다.
    # 원천 형식 변경은 krforest logger WARNING으로 남고, 사라진 값은 게시되지 않는다
    # (None은 값 없음).
    # 라이브러리가 측정값 key를 미검증으로 내리면 다시 schema_drift_mode()로 되돌린다.
    # 그 WARNING은 ktw_provider_schema_drift_total로도 센다(``counting_dust_schema_drift``) —
    # run은 성공하므로 KorTravelWeatherProviderSchemaDrift가 유일한 신호다.
    with counting_dust_schema_drift():
        return await _fetch_dust_with_client(
            api_key=api_key,
            hours=hours,
            max_records=max_records,
            page_size=page_size,
            client_timeout=client_timeout,
            now=now,
        )


#: python-krforest-api ``_drift.check_schema_drift``가 ``krforest`` logger에 남기는 메시지 머리.
#: 청정넷 endpoint(``forest_dust_measurements``·``forest_dust_stations``)만 센다.
_DUST_DRIFT_MESSAGE = re.compile(r"^krforest (forest_dust_[a-z_]+) schema drift: ")
_KRFOREST_LOGGER = "krforest"


class _DustDriftCounter(logging.Handler):
    """청정넷 형식 변경 WARNING 하나마다 ``ktw_provider_schema_drift_total``을 1 올린다.

    WARNING만 센다: raise 모드의 라이브러리는 ERROR를 남기고 예외를 내며, 그 예외는 run 실패
    경로(``_regional_source_attempt``)가 따로 센다 — 둘 다 세면 두 번이 된다.
    """

    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.count = 0

    def emit(self, record: logging.LogRecord) -> None:
        if record.levelno != logging.WARNING:
            return
        try:
            message = record.getMessage()
        except Exception:
            return
        if _DUST_DRIFT_MESSAGE.match(message):
            self.count += 1
            observe_schema_drift(KRFOREST_PROVIDER, KRFOREST_DUST_DATASET)


#: 한 프로세스에서 청정넷 fetch가 겹쳐도(스레드) handler는 하나만 달아 WARNING을 한 번씩 센다.
_COUNTER_LOCK = threading.Lock()
_counter_users = 0
_shared_counter: _DustDriftCounter | None = None
_saved_logger_state: tuple[bool, int, bool] | None = None


@contextmanager
def counting_dust_schema_drift() -> Iterator[_DustDriftCounter]:
    """청정넷 client를 쓰는 동안 라이브러리 형식 변경 경고를 metric으로 센다.

    warn 모드의 라이브러리는 형식 변경을 ``krforest`` logger WARNING으로만 알린다(raise 모드처럼
    예외가 없고 counter hook도 없다). 측정값 key 하나가 모든 행에서 사라져도 run은 success로
    끝나 상태 경보가 보지 못하므로, 이 handler가 그 WARNING을 원천 형식 변경 counter로 옮긴다.
    메시지 머리로 청정넷 endpoint만 고른다 — 같은 프로세스의 다른 krforest 호출(산악기상)은 세지
    않는다.

    logging 설정(``dictConfig``/``fileConfig``의 ``disable_existing_loggers``, 높은 level)이
    ``krforest`` logger를 꺼 두었으면 record가 아예 만들어지지 않아 셀 수 없다. 그래서 그
    동안만 logger를 켜고 WARNING을 통과시키되, 원래 꺼져 있던 경우에는 상위로 전파하지 않아
    설정이 숨기려던 출력은 여전히 나가지 않는다. 끝나면 원래 상태로 되돌린다.
    ``logging.disable()`` 전역 차단은 넘지 않는다.

    동시 사용: 겹치는 fetch는 같은 handler 하나를 공유하고(참조 수), 마지막이 나갈 때 떼고 logger를
    되돌린다. 그래서 겹친 동안의 ``count``는 모든 fetch의 합이다 — metric은 한 번씩만 오른다.
    """
    global _counter_users, _shared_counter, _saved_logger_state
    logger = logging.getLogger(_KRFOREST_LOGGER)
    with _COUNTER_LOCK:
        if _counter_users == 0:
            _shared_counter = _DustDriftCounter()
            _saved_logger_state = None
            if logger.disabled or not logger.isEnabledFor(logging.WARNING):
                _saved_logger_state = (logger.disabled, logger.level, logger.propagate)
                logger.disabled = False
                logger.setLevel(logging.WARNING)
                logger.propagate = False
            logger.addHandler(_shared_counter)
        _counter_users += 1
        handler = _shared_counter
    assert handler is not None
    try:
        yield handler
    finally:
        with _COUNTER_LOCK:
            _counter_users -= 1
            if _counter_users == 0:
                logger.removeHandler(handler)
                if _saved_logger_state is not None:
                    disabled, level, propagate = _saved_logger_state
                    logger.disabled, logger.propagate = disabled, propagate
                    logger.setLevel(level)
                _shared_counter, _saved_logger_state = None, None


async def _fetch_dust_with_client(
    *,
    api_key: str,
    hours: int,
    max_records: int,
    page_size: int,
    client_timeout: float | None,
    now: datetime,
) -> tuple[dict[str, ForestDustStation], list[ForestDustMeasurement]]:
    async with provider_client(
        ForestClient,
        "python-krforest-api",
        follow_redirects=True,
        user_agent=(
            "Mozilla/5.0 (compatible; krforest/0.1; "
            "+https://github.com/digitie/python-krforest-api)"
        ),
        api_key=api_key, timeout=client_timeout, schema_drift=DUST_SCHEMA_DRIFT_MODE
    ) as client:
        try:
            stations = await _fetch_stations(client, page_size=page_size)
        except ForestAuthError as exc:
            raise DustCatalogUnavailable(
                f"청정넷 운영현황({STATION_DATASET_ID}) 활용신청이 필요합니다. "
                "측정데이터는 조회되지만 관측소 좌표가 없어 앵커를 만들 수 없습니다."
            ) from exc
        cutoff = now - timedelta(hours=hours)
        measurements = await _fetch_measurements(
            client,
            # Both bounds are exclusive, so widen by a day and trim below.
            start_date=(cutoff - timedelta(days=1)).strftime("%Y%m%d"),
            end_date=(now + timedelta(days=1)).strftime("%Y%m%d"),
            max_records=max_records,
            page_size=page_size,
        )
    recent = [
        row
        for row in measurements
        if row.observed_at is not None and row.observed_at >= cutoff
    ]
    return stations, recent


async def _fetch_stations(
    client: ForestClient, *, page_size: int
) -> dict[str, ForestDustStation]:
    stations: dict[str, ForestDustStation] = {}
    page_no = 1
    while True:
        page = await client.safety.dust_stations(page_no=page_no, num_of_rows=page_size)
        items = list(page.items)
        if not items:
            # 첫 page가 비었거나, 앞 page가 다음 page가 있다고 했는데 비었다.
            raise DustPageEmpty(
                f"청정넷 운영현황({STATION_DATASET_ID}) page {page_no}가 비었습니다."
            )
        for station in items:
            code = (station.station_code or "").strip()
            if code:
                stations[code] = station
        if not getattr(page, "has_next_page", False):
            break
        page_no += 1
    return stations


async def _fetch_measurements(
    client: ForestClient,
    *,
    start_date: str,
    end_date: str,
    max_records: int,
    page_size: int,
) -> list[ForestDustMeasurement]:
    """Page **backwards** from the newest rows.

    The vendor returns the window in ascending time order, so paging forward and
    stopping at ``max_records`` collects the oldest rows in it -- which the
    caller then trims against a recent cutoff, leaving nothing.  That is not
    hypothetical: the first run against an approved catalog fetched 3,000 rows
    from three days ago and published zero.

    ``total_count`` gives the last page directly, so the walk starts there and
    stops as soon as a page is entirely older than what the caller wants.
    """
    first = await client.safety.dust_measurements(
        start_date=start_date, end_date=end_date, page_no=1, num_of_rows=1
    )
    total = int(getattr(first, "total_count", 0) or 0)
    if total == 0:
        return []
    collected: list[ForestDustMeasurement] = []
    page_no = max(1, (total + page_size - 1) // page_size)
    while page_no >= 1 and len(collected) < max_records:
        page = await client.safety.dust_measurements(
            start_date=start_date,
            end_date=end_date,
            page_no=page_no,
            num_of_rows=page_size,
        )
        items = list(page.items)
        if not items:
            # totalCount 안의 page가 비면 더 오래된 시각을 조용히 잘라 먹지 않는다(중간 page 포함).
            raise DustPageEmpty(
                f"청정넷 측정 page {page_no}(totalCount={total})가 비었습니다."
            )
        collected.extend(items)
        page_no -= 1
    return collected[:max_records]


def measurement_point_metadata(location: WeatherLocation) -> Mapping[str, Any] | None:
    point = location.metadata.get("measurement_point")
    return point if isinstance(point, Mapping) else None


def pair_with_stations(
    measurements: Sequence[ForestDustMeasurement],
    stations: Mapping[str, ForestDustStation],
) -> list[tuple[ForestDustMeasurement, ForestDustStation]]:
    """Drop readings whose station is not in the catalog.

    A reading with no station cannot be placed on the map, and guessing a
    location for it would be worse than losing it.
    """
    paired: list[tuple[ForestDustMeasurement, ForestDustStation]] = []
    for row in measurements:
        code = (row.station_code or "").strip()
        station = stations.get(code)
        if station is not None:
            paired.append((row, station))
    return paired
