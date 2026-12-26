"""해양·산악·고속도로 관측망 adapter와 publish 경로."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from kortravelweather_dagster.regional_sources import publish_regional_records
from krforest import (
    ForestAuthError,
    ForestNoDataError,
    ForestSchemaDriftError,
    MountainWeather,
)
from sqlalchemy import text

from kortravelweather.models import ForecastStyle, WeatherLocation
from kortravelweather.providers import khoa, krex, krforest
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)
KNOWN_AT = datetime(2026, 3, 1, 9, tzinfo=UTC)


class _Row:
    """A stand-in for a library model: attribute access plus ``raw``."""

    def __init__(self, **fields: Any) -> None:
        self.__dict__.update(fields)
        self.raw = dict(fields)


def _mountain(**overrides: Any) -> Any:
    fields: dict[str, Any] = {
        "obs_id": "M001",
        "obs_name": "지리산",
        "local_area": "경상남도 함양군",
        "observed_at": datetime(2026, 3, 1, 8, tzinfo=UTC),
        "temperature_2m": 3.5,
        "temperature_10m": 3.1,
        "humidity_2m": 71.0,
        "humidity_10m": None,
        "pressure": 902.4,
        "rainfall_tipping": 0.0,
        "rainfall_weight": None,
        "ground_temperature": 5.2,
        "wind_direction_2m": 270.0,
        "wind_direction_2m_name": "서",
        "wind_direction_10m": None,
        "wind_direction_10m_name": None,
        "wind_speed_2m": 1.8,
        "wind_speed_10m": 2.4,
        "latitude": 35.337,
        "longitude": 127.730,
    }
    fields.update(overrides)
    return _Row(**fields)


def _restarea(**overrides: Any) -> Any:
    fields: dict[str, Any] = {
        "observed_at": datetime(2026, 3, 1, 8, tzinfo=UTC),
        "sdate": "20260301",
        "std_hour": "08",
        "unit_code": "000001",
        "unit_name": "안성휴게소",
        "route_no": "0010",
        "route_name": "경부선",
        "direction_code": "1",
        "lat": 37.02,
        "lon": 127.25,
        "address": "경기도 안성시",
        "measurement_station": "안성",
        "weather": "맑음",
        "temperature": 7.4,
        "humidity": 44.0,
        "wind_speed": 2.1,
        "wind_direction_code": "W",
        "rainfall": 0.0,
        "rainfall_strength": None,
        "new_snow": None,
        "snow": None,
        "cloud": 2.0,
        "dew_point": -4.1,
    }
    fields.update(overrides)
    return _Row(**fields)


class _Forecast:
    def __init__(self, **fields: Any) -> None:
        self.__dict__.update(fields)
        self.raw = dict(fields)


def _beach(**overrides: Any) -> Any:
    from datetime import date

    fields: dict[str, Any] = {
        "id": "BCH110",
        "name": "38(기사문)해수욕장",
        "latitude": 38.005,
        "longitude": 128.731,
        "road_address": None,
        "parcel_address": "강원특별자치도 양양군 현북면 잔교리 41-9",
        "forecasts": (
            _Forecast(
                predicted_on=date(2026, 3, 2),
                forecast_period="D+1",
                max_wave_height_m=0.8,
                average_water_temperature_c=11.2,
                average_air_temperature_c=9.4,
                max_wind_speed_m_s=5.1,
                open_status="개장",
                total_index=72,
            ),
        ),
    }
    fields.update(overrides)
    return _Row(**fields)


def test_mountain_rows_become_observed_values_with_units() -> None:
    values = krforest.mountain_weather_to_weather_values(
        _mountain(), location_id="krforest-M001", source_record_key="s", known_at=KNOWN_AT
    )
    by_metric = {value.metric_key: value for value in values}
    # Only the fields that were present; a null reading must not become a zero.
    assert "HUMIDITY_10M" not in by_metric
    assert "RAINFALL_WEIGHT" not in by_metric
    assert by_metric["TEMP"].unit == "℃"
    assert float(by_metric["TEMP"].value_number) == 3.5
    assert by_metric["WIND_SPEED_10M"].source_metric_key == "wind_speed_10m"
    assert all(value.forecast_style is ForecastStyle.OBSERVED for value in values)
    # target_at follows the observation, not the collection time, or every
    # station would appear to have reported at the moment of the fetch.
    assert by_metric["TEMP"].target_at == datetime(2026, 3, 1, 8, tzinfo=UTC)


def test_rest_area_text_condition_rides_as_its_own_value() -> None:
    values = krex.restarea_weather_to_weather_values(
        _restarea(), location_id="krex-000001", source_record_key="s", known_at=KNOWN_AT
    )
    by_metric = {value.metric_key: value for value in values}
    assert by_metric["WEATHER_TEXT"].value_text == "맑음"
    assert by_metric["WEATHER_TEXT"].value_number is None
    assert float(by_metric["DEW_POINT"].value_number) == -4.1
    # A blank condition must not produce an empty-string value.
    blank = krex.restarea_weather_to_weather_values(
        _restarea(weather="  "), location_id="l", source_record_key="s", known_at=KNOWN_AT
    )
    assert "WEATHER_TEXT" not in {value.metric_key for value in blank}


def test_beach_index_rows_are_recorded_as_forecasts() -> None:
    """These are next-day outlooks, and filing them as observations would make
    a bundle read present tomorrow's wave height as the current sea state."""
    values = khoa.beach_index_to_weather_values(
        _beach(), location_id="khoa-BCH110", source_record_key="s", known_at=KNOWN_AT
    )
    assert values, "no values produced"
    assert all(value.forecast_style is ForecastStyle.SHORT for value in values)
    assert all(value.target_at.date().isoformat() == "2026-03-02" for value in values)
    by_metric = {value.metric_key: value for value in values}
    assert float(by_metric["WAVE_HEIGHT"].value_number) == 0.8
    assert by_metric["BEACH_OPEN_STATUS"].value_text == "개장"


def test_a_forecast_without_a_date_is_dropped_not_dated_now() -> None:
    from datetime import date

    place = _beach(
        forecasts=(
            _Forecast(
                predicted_on=None,
                forecast_period=None,
                max_wave_height_m=1.0,
                average_water_temperature_c=None,
                average_air_temperature_c=None,
                max_wind_speed_m_s=None,
                open_status=None,
                total_index=None,
            ),
            _Forecast(
                predicted_on=date(2026, 3, 3),
                forecast_period="D+2",
                max_wave_height_m=1.4,
                average_water_temperature_c=None,
                average_air_temperature_c=None,
                max_wind_speed_m_s=None,
                open_status=None,
                total_index=None,
            ),
        )
    )
    values = khoa.beach_index_to_weather_values(
        place, location_id="khoa-BCH110", source_record_key="s", known_at=KNOWN_AT
    )
    assert [float(value.value_number) for value in values] == [1.4], (
        "a forecast with no date was kept; it would be filed at the collection "
        "time and read as if it described now"
    )


@pytest.mark.parametrize(
    ("module", "factory", "to_location", "prefix"),
    [
        (krforest, _mountain, "station_location", "krforest-M001"),
        (krex, _restarea, "restarea_location", "krex-000001"),
        (khoa, _beach, "beach_location", "khoa-BCH110"),
    ],
)
def test_rows_without_coordinates_are_dropped(
    module: Any, factory: Any, to_location: str, prefix: str
) -> None:
    """An anchor at (0, 0) is worse than no anchor: it is on the map, in the
    sea off Ghana, and every nearest-anchor read can reach it."""
    convert = getattr(module, to_location)
    assert convert(factory()).location_id == prefix
    for missing in ({"latitude": None}, {"longitude": None}, {"lat": None}, {"lon": None}):
        row = factory()
        if not all(hasattr(row, key) for key in missing):
            continue
        assert convert(factory(**missing)) is None


def test_source_record_key_is_stable_for_identical_readings() -> None:
    """The key digests the reading, so an unchanged fetch replays onto the same
    source record instead of creating one every run."""
    first = krforest.mountain_source_record(
        _mountain(), location_id="krforest-M001", fetched_at=KNOWN_AT
    )
    second = krforest.mountain_source_record(
        _mountain(),
        location_id="krforest-M001",
        fetched_at=datetime(2026, 3, 1, 10, tzinfo=UTC),
    )
    assert first["source_record_key"] == second["source_record_key"], (
        "the fetch time leaked into the key, so every run would create a new "
        "source record for identical data"
    )
    changed = krforest.mountain_source_record(
        _mountain(temperature_2m=3.6), location_id="krforest-M001", fetched_at=KNOWN_AT
    )
    assert changed["source_record_key"] != first["source_record_key"]
    # The entity has to be the location, which is what the repository's lineage
    # check compares a fact against.
    assert first["source_entity_id"] == "krforest-M001"


def test_publish_creates_anchors_and_publishes_atomically() -> None:
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()

    result = publish_regional_records(
        repository=repository,
        provider=krforest.KRFOREST_PROVIDER,
        dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET,
        records=[_mountain(), _mountain(obs_id="M002", obs_name="설악산", latitude=None)],
        to_location=krforest.station_location,
        to_values=krforest.mountain_weather_to_weather_values,
        build_source_record=krforest.mountain_source_record,
        max_values=1000,
    )

    assert result["locations_anchored"] == 1
    assert result["skipped_without_coordinates"] == 1
    assert result["values_loaded"] > 0
    assert result["values_truncated"] is False
    anchor = repository.get_location("krforest-M001")
    assert anchor is not None
    assert anchor.name == "지리산"
    point = krforest.measurement_point_metadata(anchor)
    assert point is not None
    assert point["network"] == "산악기상관측망"


def _publish_mountains(records: list[Any], *, max_values: int) -> dict[str, Any]:
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    return publish_regional_records(
        repository=repository,
        provider=krforest.KRFOREST_PROVIDER,
        dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET,
        records=records,
        to_location=krforest.station_location,
        to_values=krforest.mountain_weather_to_weather_values,
        build_source_record=krforest.mountain_source_record,
        max_values=max_values,
    )


def test_publish_cuts_between_stations_and_reports_the_cut() -> None:
    """The budget must never split one station's readings.

    Half a station's metrics, published as though complete, is worse than
    fewer stations: a reader cannot tell an absent measurement from one the
    budget dropped.  So the cut lands between stations, and it is reported --
    a silent cap is indistinguishable from a quiet upstream.
    """
    one_station = len(
        krforest.mountain_weather_to_weather_values(
            _mountain(), location_id="l", source_record_key="s", known_at=KNOWN_AT
        )
    )
    assert one_station > 1, "fixture produces too few values to test a cut"

    exact = _publish_mountains(
        [_mountain(), _mountain(obs_id="M003", obs_name="덕유산")],
        max_values=one_station,
    )
    assert exact["values_loaded"] == one_station
    assert exact["source_records"] == 1
    assert exact["values_truncated"] is True

    # A budget below a single station admits nothing at all, rather than a
    # partial reading set.  That is a real outcome an operator has to be able
    # to see, so it must be reported rather than looking like an empty fetch.
    too_small = _publish_mountains([_mountain()], max_values=one_station - 1)
    assert too_small["values_loaded"] == 0
    assert too_small["source_records"] == 0
    assert too_small["values_truncated"] is True


def test_regional_publish_flushes_before_normalizing_the_whole_input(monkeypatch) -> None:
    from kortravelweather_dagster import chunked_publish

    monkeypatch.setattr(chunked_publish, "PUBLISH_CHUNK_LOCATIONS", 1)
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    normalized = 0
    publishes = 0
    original_ingest = repository.ingest_batch

    def normalize(record, **kwargs):
        nonlocal normalized
        normalized += 1
        return krforest.mountain_weather_to_weather_values(record, **kwargs)

    def ingest(**kwargs):
        nonlocal publishes
        if publishes == 0:
            assert normalized <= 2, "첫 chunk 전에 전체 원천을 정규화해 보관했습니다."
        publishes += 1
        return original_ingest(**kwargs)

    monkeypatch.setattr(repository, "ingest_batch", ingest)
    result = publish_regional_records(
        repository=repository, provider=krforest.KRFOREST_PROVIDER,
        dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET,
        records=[_mountain(obs_id=f"M{i}") for i in range(6)],
        to_location=krforest.station_location, to_values=normalize,
        build_source_record=krforest.mountain_source_record, max_values=1000,
    )
    assert normalized == 6 and publishes == 6
    assert result["source_records"] == 6 and result["values_loaded"] > 0


def test_regional_duplicate_location_and_partial_retry_preserve_lineage(monkeypatch) -> None:
    from kortravelweather_dagster import chunked_publish

    monkeypatch.setattr(chunked_publish, "PUBLISH_CHUNK_LOCATIONS", 1)
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    records = [_mountain(), _mountain(obs_id="M002"), _mountain(temperature_2m=9.0)]
    original_ingest = repository.ingest_batch
    chunks = []

    def ingest(**kwargs):
        chunks.append((list(kwargs["source_records"]), list(kwargs["values"])))
        return original_ingest(**kwargs)

    def fail_late(record, **kwargs):
        if record is records[2]:
            raise RuntimeError("모형의 늦은 원천 변환 실패")
        return krforest.mountain_weather_to_weather_values(record, **kwargs)

    def publish(normalize):
        return publish_regional_records(
            repository=repository, provider=krforest.KRFOREST_PROVIDER,
            dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET, records=records,
            to_location=krforest.station_location, to_values=normalize,
            build_source_record=krforest.mountain_source_record, max_values=1000,
        )

    monkeypatch.setattr(repository, "ingest_batch", ingest)
    with pytest.raises(RuntimeError, match="늦은 원천"):
        publish(fail_late)
    one_station = len(krforest.mountain_weather_to_weather_values(
        records[0], location_id="krforest-M001", source_record_key="s", known_at=KNOWN_AT
    ))
    failed = repository.list_sync_runs()[0]
    assert failed.status == "failed" and failed.values_loaded == one_station
    assert len(chunks) == 1

    result = publish(krforest.mountain_weather_to_weather_values)
    assert result["source_records"] == 3 and result["values_truncated"] is False
    assert [chunk[1][0].location_id for chunk in chunks[1:]] == [
        "krforest-M001", "krforest-M002", "krforest-M001"
    ]
    for sources, values in chunks:
        assert len(sources) == 1 and len(values) == one_station
        assert {value.source_record_key for value in values} == {sources[0]["source_record_key"]}
    with repository.engine.connect() as connection:
        source_count = connection.execute(
            text("SELECT count(*) FROM weather_source_records")
        ).scalar_one()
        assert source_count == 3
        # 재실행한 첫 관측은 중복되지 않고, 같은 위치의 다른 raw 관측은 별도 lineage다.
        value_count = connection.execute(text("SELECT count(*) FROM weather_values")).scalar_one()
        assert value_count == 3 * one_station


def test_a_provider_removed_from_the_enabled_list_is_not_collected() -> None:
    """The operator's list has to actually disable something.

    These assets run on a schedule rather than through the external-provider
    factory, so nothing consulted `enabled_providers` for them.  A list named
    "enabled providers" that silently keeps collecting is worse than no list --
    an operator who removes a source and sees data keep arriving has no way to
    tell the switch from a no-op.
    """
    from kortravelweather_dagster.regional_sources import skipped_when_disabled

    from kortravelweather.settings import WeatherSettings

    off = WeatherSettings.model_construct(enabled_providers=["python-kma-api"])
    result = skipped_when_disabled(krforest.KRFOREST_PROVIDER, off)
    assert result is not None
    assert result["skipped"] is True
    assert result["values_loaded"] == 0

    on = WeatherSettings.model_construct(
        enabled_providers=["python-kma-api", krforest.KRFOREST_PROVIDER]
    )
    assert skipped_when_disabled(krforest.KRFOREST_PROVIDER, on) is None


def test_a_disabled_provider_is_skipped_before_any_request_is_made() -> None:
    """Skipping after the fetch would still spend the quota it was meant to save.

    ``api_key`` is a plain string now that KhoaClient is async-only and cannot
    be constructed ahead of time and handed in -- there is no object left to
    make explode, so the request itself has to be what we prove never ran.
    That is what the ``fetch_beach_index`` patch below stands in for.
    """
    from kortravelweather_dagster import regional_sources
    from kortravelweather_dagster.regional_sources import run_khoa_beach_index_sync

    from kortravelweather.settings import WeatherSettings

    def _exploding_fetch(**_: Any) -> Any:  # pragma: no cover - must not run
        raise AssertionError("the provider was called despite being disabled")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(regional_sources, "fetch_beach_index", _exploding_fetch)
        result = run_khoa_beach_index_sync(
            repository=None,  # type: ignore[arg-type]
            api_key="k",
            max_places=10,
            max_values=10,
            settings=WeatherSettings.model_construct(enabled_providers=[]),
        )
    assert result["skipped"] is True


@pytest.mark.parametrize(
    ("module", "factory", "converter", "code_field"),
    [
        (khoa, _beach, "beach_location", "id"),
        (krforest, _mountain, "station_location", "obs_id"),
        (krex, _restarea, "restarea_location", "unit_code"),
    ],
)
def test_a_non_ascii_station_code_still_yields_a_usable_location_id(
    module: Any, factory: Any, converter: str, code_field: str
) -> None:
    """A "code" is only a code until it is not.

    KHOA's published catalog uses ``BCH###``; its live beach index returns the
    Korean beach name in the same field, and the first production run died on
    ``location_id`` validation.  Every one of these adapters reads a station id
    it does not control, so none of them may assume it is ASCII.
    """
    convert = getattr(module, converter)
    location = convert(factory(**{code_field: "상주해수욕장"}))
    assert location is not None
    # Validating the model is the assertion: WeatherLocation is what rejected
    # the raw Korean id in production.
    WeatherLocation.model_validate(location.model_dump())

    # Two stations sharing an unusable code must not collapse into one anchor.
    other = convert(factory(**{code_field: "상주해수욕장", "latitude": 35.0, "lat": 35.0}))
    if other is not None and other.latitude != location.latitude:
        assert other.location_id != location.location_id


def test_a_usable_code_is_kept_verbatim() -> None:
    """The digest is a fallback, not a rename: a good code stays readable."""
    assert krforest.station_location(_mountain()).location_id == "krforest-M001"
    assert krex.restarea_location(_restarea()).location_id == "krex-000001"
    assert khoa.beach_location(_beach()).location_id == "khoa-BCH110"


def test_a_disabled_asset_skips_before_its_credential_is_needed(monkeypatch) -> None:
    """The gate has to sit in the asset, not only in the run function.

    The first production run failed here: the asset built its client -- which
    is what demands the credential -- before anything consulted the enabled
    list, so a provider that was switched off raised "credential이 설정되지
    않았습니다" instead of skipping.  Calling the run function directly, as the
    other test does, cannot see that ordering.
    """
    from dagster import build_asset_context

    # Set explicitly rather than relying on whatever the ambient environment
    # happens to enable: the assertion is about ordering, and a test that
    # passes because the provider was off anyway proves nothing.
    monkeypatch.setenv(
        "KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS", '["python-kma-api"]'
    )
    from kortravelweather_dagster.definitions import krex_restarea_sync

    class _Client:
        @staticmethod
        def create_client(**_: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("the credential was demanded despite being disabled")

    class _Repository:
        @staticmethod
        def create_repository(**_: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("the repository was built despite being disabled")

    context = build_asset_context(
        resources={"krex_client": _Client(), "weather_repository": _Repository()}
    )
    result = krex_restarea_sync(context)
    assert result["skipped"] is True


def test_khoa_asset_skips_before_its_credential_is_needed(monkeypatch) -> None:
    """Same ordering bug, same fix, for the provider whose client is async-only.

    KhoaResource no longer builds a KhoaClient at all (it cannot -- the client
    is only ever entered inside an ``async with``), but resolving the api key
    still touches the admin-managed credential store, so the gate has to sit
    ahead of that call too.
    """
    from dagster import build_asset_context

    monkeypatch.setenv(
        "KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS", '["python-kma-api"]'
    )
    from kortravelweather_dagster.definitions import khoa_beach_index_sync

    class _Client:
        @staticmethod
        def api_key(**_: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("the credential was demanded despite being disabled")

    class _Repository:
        @staticmethod
        def create_repository(**_: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("the repository was built despite being disabled")

    context = build_asset_context(
        resources={"khoa_client": _Client(), "weather_repository": _Repository()}
    )
    result = khoa_beach_index_sync(context)
    assert result["skipped"] is True


def test_the_two_daily_outlooks_are_separate_facts() -> None:
    """KHOA issues a morning and an afternoon outlook for the same day.

    Both were dated at midnight, which made them one fact with two different
    wave heights.  The append-only table refused it -- "immutable weather fact
    충돌" -- and the first live run died there.  Observed values:

        predicted_on=2026-09-09 period='오전' wave=0.2 air=23.1
        predicted_on=2026-09-09 period='오후' wave=0.1 air=25.3
    """
    from datetime import date

    place = _beach(
        forecasts=(
            _Forecast(
                predicted_on=date(2026, 9, 9),
                forecast_period="오전",
                max_wave_height_m=0.2,
                average_water_temperature_c=25.8,
                average_air_temperature_c=23.1,
                max_wind_speed_m_s=6.1,
                open_status="폐장",
                total_index=None,
            ),
            _Forecast(
                predicted_on=date(2026, 9, 9),
                forecast_period="오후",
                max_wave_height_m=0.1,
                average_water_temperature_c=25.8,
                average_air_temperature_c=25.3,
                max_wind_speed_m_s=6.6,
                open_status="폐장",
                total_index=None,
            ),
        )
    )
    values = khoa.beach_index_to_weather_values(
        place, location_id="khoa-BCH014", source_record_key="s", known_at=KNOWN_AT
    )
    waves = [v for v in values if v.metric_key == "WAVE_HEIGHT"]
    assert len(waves) == 2
    assert len({v.target_at for v in waves}) == 2, (
        "morning and afternoon share a target time, so they are the same fact "
        "with two different values -- which the fact table rejects"
    )
    assert sorted(v.target_at.hour for v in waves) == [9, 15]
    # The identity the repository derives must differ, which is the real claim.
    assert len({v.identity_key() for v in waves}) == 2


def test_a_run_that_publishes_nothing_says_so() -> None:
    """Silence here is what let a broken source look healthy three times.

    krforest returned 513 stations with no coordinates; every one was dropped,
    nothing was published, and the run reported success with no signal that
    distinguished it from a quiet upstream.
    """
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()

    empty = publish_regional_records(
        repository=repository,
        provider=krforest.KRFOREST_PROVIDER,
        dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET,
        records=[_mountain(latitude=None), _mountain(obs_id="M9", longitude=None)],
        to_location=krforest.station_location,
        to_values=krforest.mountain_weather_to_weather_values,
        build_source_record=krforest.mountain_source_record,
        max_values=1000,
    )
    assert empty["records_fetched"] == 2
    assert empty["values_loaded"] == 0
    assert empty["produced_nothing"] is True

    healthy = _publish_mountains([_mountain()], max_values=1000)
    assert healthy["produced_nothing"] is False


def _dust(**overrides: Any) -> Any:
    fields: dict[str, Any] = {
        "station_code": "0011",
        "observed_at": datetime(2026, 9, 10, 0, 0, tzinfo=UTC),
        "temperature": 20.9,
        "humidity": 46.5,
        "wind_direction": 180.0,
        "wind_speed": 1.2,
        "pm10": 3.6,
        "pm25": 3.5,
        "pm01": 3.3,
        "avoc_pm10": 3.2,
        "avoc_pm25": 3.1,
        "avoc_pm01": 3.0,
    }
    fields.update(overrides)
    return _Row(**fields)


def _dust_station(**overrides: Any) -> Any:
    fields: dict[str, Any] = {
        "station_code": "0011",
        "station_group_code": "00",
        "description": "홍릉시험림",
        "address": "서울특별시 동대문구",
        "installed_at": "20190801",
        "equipment_name": None,
        "equipment_model": None,
        "equipment_maker": None,
        "equipment_reference_number": None,
        "elevation": 90.0,
        "latitude": 37.59,
        "longitude": 127.04,
    }
    fields.update(overrides)
    return _Row(**fields)


def test_dust_readings_become_air_quality_values() -> None:
    from kortravelweather.providers import krforest_dust

    values = krforest_dust.dust_to_weather_values(
        _dust(), location_id="krforest-dust-0011", source_record_key="s", known_at=KNOWN_AT
    )
    by_metric = {value.metric_key: value for value in values}
    assert set(by_metric) == {
        "PM10", "PM25", "PM01", "TEMP", "HUMIDITY", "WIND_SPEED", "WIND_DIRECTION"
    }
    assert by_metric["PM25"].unit == "㎍/㎥"
    assert by_metric["PM25"].weather_domain == "air_quality"
    assert all(v.forecast_style is ForecastStyle.OBSERVED for v in values)
    # target_at follows the reading, not the fetch: ten-minute marks are the
    # whole point of this feed.
    assert by_metric["PM10"].target_at == datetime(2026, 9, 10, 0, 0, tzinfo=UTC)
    # A null metric must not become a zero reading.
    partial = krforest_dust.dust_to_weather_values(
        _dust(pm01=None, wind_speed=None),
        location_id="l", source_record_key="s", known_at=KNOWN_AT,
    )
    assert "PM01" not in {v.metric_key for v in partial}
    assert "WIND_SPEED" not in {v.metric_key for v in partial}


def test_a_reading_whose_station_is_unknown_is_dropped() -> None:
    """The station carries the only coordinates there are.

    A measurement names a station code and nothing else, so a reading whose
    station is missing from the catalog cannot be placed anywhere. Guessing
    would put air-quality numbers on the wrong mountain.
    """
    from kortravelweather.providers import krforest_dust

    stations = {"0011": _dust_station()}
    paired = krforest_dust.pair_with_stations(
        [_dust(), _dust(station_code="9999"), _dust(station_code=None)], stations
    )
    assert len(paired) == 1
    assert paired[0][1].station_code == "0011"


def test_the_dust_station_becomes_an_anchor_with_its_network_named() -> None:
    from kortravelweather.providers import krforest_dust

    location = krforest_dust.station_location(_dust_station())
    assert location is not None
    WeatherLocation.model_validate(location.model_dump())
    assert location.location_id == "krforest-dust-0011"
    point = krforest_dust.measurement_point_metadata(location)
    assert point is not None
    assert point["network"] == "청정넷(AICAN)"
    assert point["elevation"] == 90.0
    assert krforest_dust.station_location(_dust_station(latitude=None)) is None


#: 09:04에 도는 회차가 읽는 최근 관측 시각.
_RECENT = ["202609100900", "202609100850", "202609100840"]


class _FakePage:
    def __init__(self, items: list[Any], has_next: bool = False) -> None:
        self.items = tuple(items)
        self.has_next_page = has_next


class _FakeForestClient:
    """Records the observation times asked for, and answers from a script."""

    def __init__(self, marks: dict[str, Any]) -> None:
        self._marks = marks
        self.asked: list[str] = []
        self.travel = self

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def mountain_weather(
        self, *, observation_time: str | None = None, page_no: int = 1, num_of_rows: int = 10
    ) -> Any:
        self.asked.append(observation_time or "")
        answer = self._marks.get(observation_time or "", [])
        if isinstance(answer, Exception):
            raise answer
        return _FakePage(answer)


def test_the_mountain_fetch_names_an_observation_time() -> None:
    """Without one the vendor returns a station list with every reading "-".

    That is exactly what shipped: three production runs reported success while
    publishing nothing, because a row per station arrived and none of them
    carried a temperature.
    """
    from kortravelweather.providers import krforest

    now = datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
    fake = _FakeForestClient({"202609100900": [_mountain()]})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest, "ForestClient", lambda **_: fake)
        rows = krforest.fetch_mountain_weather(api_key="k", now=now).records
    assert [r.obs_id for r in rows] == ["M001"]
    assert fake.asked == _RECENT, (
        "the fetch did not name a ten-minute mark, so the readings come back empty"
    )


@pytest.mark.parametrize("mode", ["raise", "warn", None])
def test_the_forest_clients_take_the_schema_drift_switch(monkeypatch, mode: str | None) -> None:
    """``KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE`` reaches python-krforest-api's own check.

    Both forest sources build their own ``ForestClient``.  Mountain weather
    follows the emergency switch (default ``raise``); 청정넷 dust always passes
    ``warn`` because its value keys vanish when a reading is empty and the
    fetch reads the newest, possibly short, last page.
    """
    from kortravelweather.providers import krforest, krforest_dust

    # None = 변수 없음: 기본은 raise다.
    if mode is None:
        monkeypatch.delenv("KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE", raising=False)
    else:
        monkeypatch.setenv("KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE", mode)
    seen: list[dict[str, Any]] = []

    class _Stop(Exception):
        pass

    def _client(**kwargs: Any) -> Any:
        seen.append(kwargs)
        raise _Stop

    monkeypatch.setattr(krforest, "ForestClient", _client)
    monkeypatch.setattr(krforest_dust, "ForestClient", _client)
    now = datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
    with pytest.raises(_Stop):
        krforest.fetch_mountain_weather(api_key="k", now=now)
    with pytest.raises(_Stop):
        krforest_dust.fetch_dust(api_key="k", now=now)
    # 산악기상은 끄개를 따르고(기본 raise), 청정넷은 늘 warn이다(krforest_dust 주석).
    assert [kwargs["schema_drift"] for kwargs in seen] == [mode or "raise", "warn"]


def test_the_mountain_fetch_walks_back_past_marks_with_no_readings() -> None:
    """A mark that exists but carries no readings is the same as no mark.

    Publishing it would anchor several hundred stations and no facts, which is
    indistinguishable from a healthy run once the counts are the only signal.
    """
    from kortravelweather.providers import krforest

    now = datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
    fake = _FakeForestClient(
        {
            "202609100900": [
                _mountain(**{attribute: None for _, attribute, _, _ in krforest._METRIC_FIELDS})
            ],
            "202609100850": [_mountain(obs_id="M050")],
        }
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest, "ForestClient", lambda **_: fake)
        rows = krforest.fetch_mountain_weather(api_key="k", now=now).records
    assert {r.obs_id: krforest._has_reading(r) for r in rows} == {"M001": False, "M050": True}
    assert fake.asked == _RECENT


def _fetch_marks(marks: dict[str, Any]) -> tuple[Any, list[str]]:
    fake = _FakeForestClient(marks)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest, "ForestClient", lambda **_: fake)
        return krforest.fetch_mountain_weather(
            api_key="k", now=datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
        ), fake.asked


def _at(minute: int, hour: int = 9, **overrides: Any) -> Any:
    return _mountain(observed_at=datetime(2026, 9, 10, hour, minute, tzinfo=UTC), **overrides)


def test_each_mountain_station_keeps_its_own_newest_reading() -> None:
    """방금 지난 시각에는 몇 곳만 올라와 있다. 나머지는 앞 시각의 값을 자기 관측 시각으로 쓴다."""
    empty = {field: None for _, field, _, _ in krforest._METRIC_FIELDS}
    fetched, asked = _fetch_marks({
        "202609100900": [_at(0, obs_id="A"), _at(0, obs_id="B", **empty)],
        "202609100850": [_at(50, 8, obs_id="A"), _at(50, 8, obs_id="B")],
        "202609100840": [_at(40, 8, obs_id="B"), _at(40, 8, obs_id="C")],
    })
    assert {r.obs_id: (r.observed_at.hour, r.observed_at.minute) for r in fetched.records} == {
        "A": (9, 0), "B": (8, 50), "C": (8, 40),
    }
    assert (fetched.requests, fetched.failures, asked) == (3, (), _RECENT)


def test_a_failed_mountain_mark_is_reported_beside_the_others() -> None:
    timeout = TimeoutError("late")
    fetched, asked = _fetch_marks({
        "202609100900": timeout, "202609100850": [_at(50, 8)],
        "202609100840": ForestNoDataError("none"),
    })
    assert [r.obs_id for r in fetched.records] == ["M001"]
    assert fetched.failures == (("202609100900", timeout),)
    # 실패한 시각만 그 자리에서 한 번 더 묻는다.
    assert asked == [_RECENT[0], *_RECENT]


def test_a_mountain_mark_that_recovers_leaves_no_failure() -> None:
    answers = iter([TimeoutError("late"), [_at(0)]])

    class Once(dict):
        def get(self, key, default=None):
            return next(answers) if key == "202609100900" else default

    fetched, asked = _fetch_marks(Once())
    assert (len(fetched.records), fetched.requests, fetched.failures) == (1, 4, ())
    assert asked == [_RECENT[0], *_RECENT]


@pytest.mark.parametrize("error,asked", [
    # 값이 하나도 없으면 더 거슬러 가지 않고 실패다.
    (TimeoutError("late"), 4),
    # 인증과 형식 변경은 다른 시각의 값이 있어도 숨기지 않는다.
    (ForestAuthError("key"), 1), (ForestSchemaDriftError("shape", missing_fields={}), 1),
])
def test_a_mountain_failure_is_raised_when_nothing_can_be_used(error, asked) -> None:
    marks = {"202609100900": error}
    if asked == 1:
        marks["202609100850"] = [_at(50, 8)]
    fake = _FakeForestClient(marks)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest, "ForestClient", lambda **_: fake)
        with pytest.raises(type(error)):
            krforest.fetch_mountain_weather(
                api_key="k", now=datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
            )
    assert len(fake.asked) == asked


def test_a_row_without_its_time_takes_the_requested_mark() -> None:
    """받은 시각으로 채우면 앞 시각의 값이 지금 값으로 보인다."""
    row = MountainWeather(obs_id="M001", obs_name="지리산", temperature_2m=3.5, raw={})
    fetched, _ = _fetch_marks({"202609100840": [row]})
    assert fetched.records[0].observed_at == datetime(2026, 9, 10, 8, 40, tzinfo=UTC)


def test_a_partly_failed_mountain_run_publishes_and_records_the_failure() -> None:
    from kortravelweather_dagster import regional_sources

    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    fetched = krforest.MountainFetch(
        [_mountain()], 3, (("202609100900", TimeoutError("serviceKey=SECRET late")),),
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(regional_sources, "fetch_mountain_weather", lambda **_: fetched)
        result = regional_sources.run_krforest_mountain_sync(
            repository=repository, api_key="k", max_records=10, max_values=100,
            settings=WeatherSettings.model_construct(
                enabled_providers=[krforest.KRFOREST_PROVIDER],
                service_exports_enabled=False, service_export_artifact_root=None,
            ),
        )
    run = repository.list_sync_runs(
        provider=krforest.KRFOREST_PROVIDER, dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET,
    )[0]
    assert result["values_loaded"] > 0 and result["request_failures"] == run.error
    assert (run.status, run.requests_fetched) == ("success", 3)
    assert "202609100900" in run.error and "timeout" in run.error
    assert "SECRET" not in run.error


@pytest.mark.parametrize(
    ("attribute", "reading", "metric"),
    [
        ("wind_speed_2m", 1.8, "WIND_SPEED"),
        ("humidity_2m", 71.0, "HUMIDITY"),
        ("temperature_10m", 0.0, "TEMP_10M"),
        ("rainfall_tipping", 0.0, "RAINFALL"),
        ("temperature_2m", 0.0, "TEMP"),
    ],
)
def test_mountain_fetch_keeps_the_latest_mark_with_any_supported_reading(
    monkeypatch, attribute: str, reading: float, metric: str
) -> None:
    empty = {field: None for _, field, _, _ in krforest._METRIC_FIELDS}
    latest = _mountain(**{**empty, attribute: reading})
    fake = _FakeForestClient({"202609100900": [latest], "202609100850": [_mountain()]})
    monkeypatch.setattr(krforest, "ForestClient", lambda **_: fake)
    rows = krforest.fetch_mountain_weather(
        api_key="k", now=datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
    ).records
    assert rows == [latest]
    values = krforest.mountain_weather_to_weather_values(
        rows[0], location_id="krforest-M001", source_record_key="latest", known_at=KNOWN_AT
    )
    assert [(value.metric_key, float(value.value_number)) for value in values] == [
        (metric, reading)
    ]


def test_the_walk_back_reaches_no_further_than_a_couple_of_hours() -> None:
    """An outage must not turn one run into an unbounded series of requests.

    Asserted from the marks actually requested, not from the loop counter:
    comparing against ``_MAX_LOOKBACK_STEPS`` would pass for any value of it,
    which is what the first version of this test did.
    """
    from kortravelweather.providers import krforest

    fake = _FakeForestClient({})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest, "ForestClient", lambda **_: fake)
        rows = krforest.fetch_mountain_weather(
            api_key="k", now=datetime(2026, 9, 10, 9, 4, tzinfo=UTC)
        ).records
    assert rows == []
    asked = [datetime.strptime(stamp, "%Y%m%d%H%M") for stamp in fake.asked]
    assert asked, "nothing was requested at all"
    reach = max(asked) - min(asked)
    assert reach <= timedelta(hours=2), (
        f"the walk reached {reach} into the past; an outage would spend that "
        "many requests finding nothing"
    )


class _FakeRestareaService:
    def __init__(self, items: list[Any]) -> None:
        self._items = items
        self.asked: list[int] = []

    async def latest_weather(self, *, lookback_hours: int = 24) -> Any:
        self.asked.append(lookback_hours)
        return _FakePage(self._items)


class _FakeKrexClient:
    """``KrexClient`` became async-only; this stands in for the whole object.

    ``fetch_restarea_weather`` receives the client as a parameter rather than
    constructing it -- the resource builds it so a disabled provider never
    demands its credential -- so a fake here needs no monkeypatching, unlike
    KHOA/krforest above.
    """

    def __init__(self, items: list[Any]) -> None:
        self.restarea = _FakeRestareaService(items)
        self.entered = False
        self.closed = False

    async def __aenter__(self) -> Any:
        self.entered = True
        return self

    async def __aexit__(self, *_exc: object) -> None:
        self.closed = True


def test_the_restarea_fetch_awaits_the_async_client_and_bounds_the_page() -> None:
    """``python-krex-api``'s unification removed every sync method from
    ``KrexClient``; calling ``restarea.latest_weather`` without awaiting it
    would hand back a coroutine object, not readings, and this is the only
    thing that would notice."""
    import asyncio

    from kortravelweather.providers import krex

    fake = _FakeKrexClient([_restarea(), _restarea(unit_code="000002")])
    rows = asyncio.run(
        krex.fetch_restarea_weather(fake, max_records=1, lookback_hours=6)
    )
    assert [row.unit_code for row in rows] == ["000001"], (
        "max_records did not bound the page"
    )
    assert fake.restarea.asked == [6]


def test_krex_restarea_sync_enters_and_closes_the_client_in_one_event_loop() -> None:
    """The shared rate limiter binds to whichever loop first calls
    ``acquire()`` and raises if a later call comes from a different one, so
    the whole run -- entering the client, fetching, closing it -- has to
    happen inside the single ``asyncio.run()`` this wraps."""
    from kortravelweather_dagster.regional_sources import run_krex_restarea_sync

    fake = _FakeKrexClient([_restarea()])
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    result = run_krex_restarea_sync(
        repository=repository,
        client=fake,
        max_records=10,
        max_values=1000,
        # off by default: it needs a data.ex.co.kr key most deployments lack.
        settings=WeatherSettings(enabled_providers=["python-krex-api"]),
    )
    assert fake.entered is True
    assert fake.closed is True
    assert result["records_fetched"] == 1


def test_a_missing_station_catalog_is_a_skip_not_a_failure() -> None:
    """The readings and the catalog are separately approved datasets.

    A key can hold one and not the other, and the remedy is an application that
    takes days -- so a schedule that goes red every morning helps nobody. It
    still has to say which dataset, or the message is unactionable.
    """
    from kortravelweather_dagster.regional_sources import run_krforest_dust_sync
    from krforest.exceptions import ForestAuthError

    from kortravelweather.providers import krforest_dust

    class _Unapproved:
        """Answers the catalog call the way data.go.kr does before approval."""

        def __init__(self) -> None:
            self.safety = self

        async def __aenter__(self) -> Any:
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        async def dust_stations(self, **_: Any) -> Any:
            raise ForestAuthError("HTTP 403: SERVICE_KEY_IS_NOT_REGISTERED_ERROR")

    # Patched at the client, so the message under test is the one the adapter
    # builds. Raising a hand-written message here would assert nothing about
    # what an operator actually reads.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest_dust, "ForestClient", lambda **_: _Unapproved())
        result = run_krforest_dust_sync(
            repository=None,  # type: ignore[arg-type]
            api_key="k",
            hours=1,
            max_records=10,
            max_values=10,
            settings=WeatherSettings.model_construct(
                enabled_providers=[krforest_dust.KRFOREST_PROVIDER]
            ),
        )
    assert result["skipped"] is True
    assert krforest_dust.STATION_DATASET_ID in result["reason"]
    assert result["values_loaded"] == 0


class _PagedDustClient:
    """Serves a window in ascending time order across pages, like the vendor."""

    def __init__(self, rows: list[Any], stations: list[Any]) -> None:
        self._rows = rows
        self._stations = stations
        self.safety = self
        self.pages_asked: list[int] = []

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def dust_stations(self, *, page_no: int = 1, num_of_rows: int = 10) -> Any:
        start = (page_no - 1) * num_of_rows
        chunk = self._stations[start : start + num_of_rows]
        return _FakePage(chunk, has_next=start + num_of_rows < len(self._stations))

    async def dust_measurements(
        self,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        page_no: int = 1,
        num_of_rows: int = 10,
    ) -> Any:
        self.pages_asked.append(page_no)
        start = (page_no - 1) * num_of_rows
        page = _FakePage(self._rows[start : start + num_of_rows])
        page.total_count = len(self._rows)
        return page


def test_the_dust_fetch_reaches_the_newest_rows_not_the_oldest() -> None:
    """The vendor returns the window oldest-first, and the window is days wide.

    Paging forward and stopping at the record cap collects the oldest rows in
    it, which the cutoff then discards -- so the run publishes nothing. That is
    what the first run against an approved catalog did: 3,000 rows from three
    days ago, zero values.
    """
    from kortravelweather.providers import krforest_dust

    now = datetime(2026, 9, 10, 12, 40, tzinfo=UTC)
    # Three days of ten-minute marks, ascending: only the tail is recent.
    rows = [
        _dust(observed_at=now - timedelta(minutes=10 * i), station_code="0011")
        for i in reversed(range(432))
    ]
    client = _PagedDustClient(rows, [_dust_station()])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest_dust, "ForestClient", lambda **_: client)
        stations, recent = krforest_dust.fetch_dust(
            api_key="k", hours=3, max_records=60, page_size=20, now=now
        )
    assert stations, "the catalog did not load"
    assert recent, (
        "no recent readings survived the cutoff; the fetch collected the oldest "
        "rows in the window"
    )
    assert all(row.observed_at >= now - timedelta(hours=3) for row in recent)
    # And it must not have walked the whole archive to get there.
    assert len(client.pages_asked) <= 6, (
        f"asked for {len(client.pages_asked)} pages to reach the newest rows"
    )


def test_the_dust_fetch_is_bounded_by_its_record_budget() -> None:
    from kortravelweather.providers import krforest_dust

    now = datetime(2026, 9, 10, 12, 40, tzinfo=UTC)
    rows = [
        _dust(observed_at=now - timedelta(minutes=i), station_code="0011")
        for i in reversed(range(500))
    ]
    client = _PagedDustClient(rows, [_dust_station()])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest_dust, "ForestClient", lambda **_: client)
        _, recent = krforest_dust.fetch_dust(
            api_key="k", hours=24, max_records=40, page_size=20, now=now
        )
    assert len(recent) <= 40


class _FakeAsyncKhoaClient:
    """Answers ``abeach_index`` the way khoa's async-only client does.

    KhoaClient's ``feat!: khoa를 asyncio 전용 라이브러리로 전환`` release deleted
    every sync method, so a caller that forgets to ``await`` gets back a bare
    coroutine object instead of a ``Page`` -- ``list(page.items)`` then raises
    ``AttributeError`` rather than silently doing the wrong thing.  Nothing in
    this suite exercised that plumbing before: the pure-function tests never
    call ``fetch_beach_index``, and the disabled-provider tests return before
    reaching it.
    """

    def __init__(self, pages: list[list[Any]]) -> None:
        self._pages = pages
        self.page_nos_asked: list[int] = []

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def abeach_index(self, *, page_no: int = 1, num_of_rows: int = 10) -> Any:
        self.page_nos_asked.append(page_no)
        items = self._pages[page_no - 1] if page_no <= len(self._pages) else []
        return _FakePage(items, has_next=page_no < len(self._pages))


def test_fetch_beach_index_awaits_and_pages_through_the_async_client() -> None:
    """The plumbing a live run exercises, reproduced with a fake client.

    Verified separately, live, against the real API (49 beaches, 2500 values);
    this is what pins that behaviour in the automated suite so a regression
    -- an un-awaited coroutine, a client never entered via ``async with`` --
    fails ``pytest`` instead of only a manual smoke test.
    """
    fake = _FakeAsyncKhoaClient([[_beach(id="BCH001")], [_beach(id="BCH002")]])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(khoa, "KhoaClient", lambda **_: fake)
        places = khoa.fetch_beach_index(api_key="k", max_places=10, page_size=1)
    assert [p.id for p in places] == ["BCH001", "BCH002"]
    assert fake.page_nos_asked == [1, 2]


def test_fetch_beach_index_is_bounded_by_its_record_budget() -> None:
    fake = _FakeAsyncKhoaClient([[_beach(id=f"BCH{i:03d}")] for i in range(1, 6)])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(khoa, "KhoaClient", lambda **_: fake)
        places = khoa.fetch_beach_index(api_key="k", max_places=3, page_size=1)
    assert len(places) == 3


def test_regional_missing_values_are_distinct_from_missing_coordinates() -> None:
    """좌표가 있어도 관측값이 없는 지점을 별도 집계하고 빈 원천은 게시하지 않는다."""
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    records = [
        _mountain(obs_id="valid"),
        _mountain(obs_id="no-coordinates", latitude=None),
        _mountain(obs_id="no-values"),
    ]

    def convert(record: Any, **kwargs: Any) -> list[Any]:
        if record.obs_id == "no-values":
            return []
        return krforest.mountain_weather_to_weather_values(record, **kwargs)

    result = publish_regional_records(
        repository=repository,
        provider=krforest.KRFOREST_PROVIDER,
        dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET,
        records=records,
        to_location=krforest.station_location,
        to_values=convert,
        build_source_record=krforest.mountain_source_record,
        max_values=1000,
    )
    assert result["records_fetched"] == 3
    assert result["locations_anchored"] == 2
    assert result["skipped_without_coordinates"] == 1
    assert result["skipped_without_values"] == 1
    assert result["source_records"] == 1
    assert result["values_loaded"] > 0
    assert result["produced_nothing"] is False


@pytest.mark.parametrize(
    ("kind", "final_attempt", "expected_rows"),
    [
        ("drift", False, 2),  # 결정적 실패는 시도와 무관하게 tick마다 남는다
        ("network", False, 0),  # 일시 오류는 재시도가 남아 있으면 남기지 않는다
        ("network", True, 2),  # 재시도를 다 쓴 마지막 시도면 남긴다
    ],
)
def test_fetch_failure_before_the_run_row_is_still_a_failed_run(
    kind: str, final_attempt: bool, expected_rows: int
) -> None:
    """W4 opt-in이 꺼진 배포에서도 전국 fetch 실패(형식 변경 등)는 failed run으로 남는다.

    예전에는 run 행을 게시 단계에서야 만들어 fetch 실패가 Dagster에만 남았다. 같은 원인이
    이어져도 tick마다 남긴다(감사 기록) — 다시 울리지 않게 하는 것은 상태 경보의 몫이다.
    """
    from kortravelweather_dagster import regional_sources
    from kortravelweather_dagster.transient_retry import FINAL_TRANSIENT_ATTEMPT

    class ForestSchemaDriftError(ValueError):
        pass

    def _exploding_fetch(**_: Any) -> Any:
        if kind == "drift":
            raise ForestSchemaDriftError("mountListSearch: tm2m 없음")
        raise ConnectionResetError("reset")

    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    settings = WeatherSettings.model_construct(
        enabled_providers=[krforest.KRFOREST_PROVIDER],
        service_exports_enabled=False,
        service_export_artifact_root=None,
    )
    token = FINAL_TRANSIENT_ATTEMPT.set(final_attempt)
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(regional_sources, "fetch_mountain_weather", _exploding_fetch)
            for _ in range(2):  # 같은 실패가 두 tick 이어진다
                with pytest.raises((ForestSchemaDriftError, ConnectionResetError)):
                    regional_sources.run_krforest_mountain_sync(
                        repository=repository, api_key="k", max_records=10, max_values=10,
                        settings=settings,
                    )
    finally:
        FINAL_TRANSIENT_ATTEMPT.reset(token)
    runs = [
        run for run in repository.list_sync_runs(limit=10)
        if run.provider == krforest.KRFOREST_PROVIDER
    ]
    assert len(runs) == expected_rows
    assert all(run.status == "failed" for run in runs)
    if kind == "drift":
        assert "tm2m" in (runs[0].error or "")


def test_a_persistent_cause_alerts_once_a_new_cause_again_and_success_clears(
    monkeypatch,
) -> None:
    """같은 원인이 이어지면 상태 gauge가 같은 cause의 1에 머문다(failed run은 tick마다 남는다).

    krforest envelope 메시지는 ``totalCount``·page가 매 run 달라도 원인 라벨은 같다.
    원인이 바뀌면 새 cause, 성공하면 0.
    라이브러리 형식 변경(krex ``ENVELOPE_DRIFT`` 포함)은 ``ktw_provider_schema_drift_total``도 센다.
    """
    from kortravelweather_dagster import regional_sources
    from krex.exceptions import KrexSchemaDriftError
    from krforest.exceptions import ForestParseError

    from kortravelweather.metrics import sync_failing_exposition

    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    settings = WeatherSettings.model_construct(
        enabled_providers=[krforest.KRFOREST_PROVIDER],
        service_exports_enabled=False,
        service_export_artifact_root=None,
    )
    counted: list[tuple[str, str]] = []
    monkeypatch.setattr(
        regional_sources, "observe_schema_drift", lambda p, d: counted.append((p, d))
    )
    failures = iter([
        ForestParseError("envelope: totalCount=40 page 1 empty", failure_kind="envelope"),
        ForestParseError("envelope: totalCount=41 page 1 empty", failure_kind="envelope"),
        KrexSchemaDriftError(
            "count=187 but page 1 has no rows", endpoint="/x",
            missing_fields={"items": ("list",)}, code="ENVELOPE_DRIFT",
        ),
        KrexSchemaDriftError(
            "count=190 but page 1 has no rows", endpoint="/x",
            missing_fields={"items": ("list",)}, code="ENVELOPE_DRIFT",
        ),
    ])

    def _failing_fetch(**_: Any) -> Any:
        raise next(failures)

    def _states() -> dict[str, float]:
        """cause → 값(산악기상 series만)."""
        exposition = sync_failing_exposition(repository.latest_sync_states()).decode()
        states: dict[str, float] = {}
        for line in exposition.splitlines():
            if line.startswith("ktw_sync_failing{") and "krforest_mountain_weather" in line:
                labels, value = line.rsplit(" ", 1)
                cause = labels.split('cause="', 1)[1].split('"', 1)[0]
                states[cause] = float(value)
        return states

    monkeypatch.setattr(regional_sources, "fetch_mountain_weather", _failing_fetch)
    for _ in range(2):
        with pytest.raises(ForestParseError):
            regional_sources.run_krforest_mountain_sync(
                repository=repository, api_key="k", max_records=10, max_values=10,
                settings=settings,
            )
    runs = repository.list_sync_runs(limit=10, provider=krforest.KRFOREST_PROVIDER)
    assert len(runs) == 2, "every failed tick is an audit record"
    assert (runs[0].error or "").startswith("[parse] ")
    assert "totalCount=41" in (runs[0].error or ""), "the last message stays visible"
    assert _states() == {"parse": 1.0}
    assert counted == [], "an envelope ForestParseError is not schema drift"

    for _ in range(2):
        with pytest.raises(KrexSchemaDriftError):
            regional_sources.run_krforest_mountain_sync(
                repository=repository, api_key="k", max_records=10, max_values=10,
                settings=settings,
            )
    runs = repository.list_sync_runs(limit=10, provider=krforest.KRFOREST_PROVIDER)
    assert len(runs) == 4
    assert _states() == {"schema_drift": 1.0}
    assert counted == [(krforest.KRFOREST_PROVIDER, krforest.KRFOREST_MOUNTAIN_DATASET)] * 2

    run = repository.start_sync_run(
        provider=krforest.KRFOREST_PROVIDER, dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET
    )
    repository.finish_sync_run(run.run_id, status="success")
    assert _states() == {"none": 0.0}


def test_a_failure_older_than_the_state_window_still_reads_as_failing(monkeypatch) -> None:
    """같은 원인의 failed run이 48시간 창 밖에만 있어도, 지금 실패가 새 행을 남겨 상태가 1이다.

    원인 서명으로 행을 건너뛰면 마지막 failed run이 창 밖으로 밀려나 ``ktw_sync_failing``이
    사라지고, 성공 없이 경보가 풀렸다(델타 리뷰 High).
    """
    from kortravelweather_dagster import regional_sources
    from krforest.exceptions import ForestParseError

    from kortravelweather.metrics import sync_failing_exposition

    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    old = repository.start_sync_run(
        provider=krforest.KRFOREST_PROVIDER, dataset_key=krforest.KRFOREST_MOUNTAIN_DATASET
    )
    repository.finish_sync_run(
        old.run_id, status="failed", error="[ForestParseError:envelope] totalCount=40"
    )
    with repository.engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE weather_sync_runs SET started_at = now() - interval '49 hours', "
                "finished_at = now() - interval '49 hours' WHERE run_id = :run_id"
            ),
            {"run_id": old.run_id},
        )
    assert "krforest_mountain_weather" not in sync_failing_exposition(
        repository.latest_sync_states()
    ).decode()

    def _failing_fetch(**_: Any) -> Any:
        raise ForestParseError("envelope: totalCount=42 page 1 empty", failure_kind="envelope")

    monkeypatch.setattr(regional_sources, "fetch_mountain_weather", _failing_fetch)
    settings = WeatherSettings.model_construct(
        enabled_providers=[krforest.KRFOREST_PROVIDER],
        service_exports_enabled=False,
        service_export_artifact_root=None,
    )
    with pytest.raises(ForestParseError):
        regional_sources.run_krforest_mountain_sync(
            repository=repository, api_key="k", max_records=10, max_values=10,
            settings=settings,
        )
    exposition = sync_failing_exposition(repository.latest_sync_states()).decode()
    assert (
        'ktw_sync_failing{cause="parse",dataset="krforest_mountain_weather",'
        'provider="python-krforest-api"} 1.0'
    ) in exposition


class _EmptyPageDustClient(_PagedDustClient):
    """``totalCount``는 행이 있다는데 지정한 page가 비어 온다(warn이면 라이브러리가 경고만 낸다)."""

    def __init__(self, rows: list[Any], stations: list[Any], empty_pages: set[int]) -> None:
        super().__init__(rows, stations)
        self._empty = empty_pages

    async def dust_measurements(self, *, page_no: int = 1, num_of_rows: int = 10, **kw: Any) -> Any:
        page = await super().dust_measurements(page_no=page_no, num_of_rows=num_of_rows, **kw)
        if page_no in self._empty and num_of_rows > 1:
            page.items = ()
        return page


@pytest.mark.parametrize(
    "empty_pages",
    [{3}, {2}],
    ids=["newest-page-empty", "middle-page-empty"],
)
def test_an_empty_dust_page_inside_total_count_fails_the_fetch(empty_pages: set[int]) -> None:
    """warn client는 빈 envelope을 경고로 넘기므로 weather가 직접 실패시킨다.

    가장 최근 page가 비면 측정이 0건으로, 중간 page가 비면 더 오래된 시각이 조용히 잘린 채
    success로 끝났다.
    """
    from kortravelweather.providers import krforest_dust

    now = datetime(2026, 9, 10, 12, 40, tzinfo=UTC)
    rows = [
        _dust(observed_at=now - timedelta(minutes=i), station_code="0011")
        for i in reversed(range(50))
    ]
    client = _EmptyPageDustClient(rows, [_dust_station()], empty_pages)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest_dust, "ForestClient", lambda **_: client)
        with pytest.raises(krforest_dust.DustPageEmpty):
            krforest_dust.fetch_dust(api_key="k", hours=24, max_records=50, page_size=20, now=now)


def test_an_empty_dust_station_catalog_fails_the_fetch() -> None:
    from kortravelweather.providers import krforest_dust

    now = datetime(2026, 9, 10, 12, 40, tzinfo=UTC)
    client = _PagedDustClient([_dust(observed_at=now, station_code="0011")], [])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(krforest_dust, "ForestClient", lambda **_: client)
        with pytest.raises(krforest_dust.DustPageEmpty):
            krforest_dust.fetch_dust(api_key="k", hours=3, max_records=10, page_size=20, now=now)


def test_a_dust_run_that_publishes_nothing_is_a_failed_run(monkeypatch) -> None:
    """측정이 왔지만 관측소와 하나도 짝이 안 맞으면(게시 0건) success가 아니라 failed다."""
    from kortravelweather_dagster import regional_sources

    from kortravelweather.providers import krforest_dust

    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    now = datetime.now(UTC)
    monkeypatch.setattr(
        regional_sources,
        "fetch_dust",
        lambda **_: ({}, [_dust(observed_at=now, station_code="0011")]),
    )
    with pytest.raises(regional_sources.NothingPublished):
        regional_sources.run_krforest_dust_sync(
            repository=repository, api_key="k", hours=3, max_records=10, max_values=10,
            settings=WeatherSettings.model_construct(
                enabled_providers=[krforest_dust.KRFOREST_PROVIDER],
                service_exports_enabled=False,
                service_export_artifact_root=None,
            ),
        )
    runs = repository.list_sync_runs(limit=5, provider=krforest_dust.KRFOREST_PROVIDER)
    assert [run.status for run in runs] == ["failed"]
    assert (runs[0].error or "").startswith("[upstream_empty] ")
