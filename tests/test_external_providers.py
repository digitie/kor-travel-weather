from __future__ import annotations

import json
import os
from datetime import UTC
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from kortravelweather_dagster.external_weather import run_external_weather_sync

from kortravelweather.models import WeatherLocation, WeatherValue
from kortravelweather.providers import (
    AccuWeatherProvider,
    OpenMeteoProvider,
    OpenWeatherMapProvider,
    ProviderError,
    ProviderLocation,
    TomorrowIoProvider,
    VisualCrossingProvider,
    WeatherApiProvider,
    WeatherbitProvider,
    WeatherstackProvider,
    WttrInProvider,
)
from kortravelweather.providers.base import CredentialError, make_source_record, request_json
from kortravelweather.providers.external import HttpWeatherProvider
from kortravelweather.providers.factory import create_configured_provider
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)


class FakeResponse:
    def __init__(self, payload: Any, status_code: int = 200) -> None:
        self.payload = payload
        self.status_code = status_code
        self.headers = {"content-type": "application/json"}
        self.text = "fixture"

    def json(self) -> Any:
        return self.payload


class FixtureTransport:
    def __init__(self, *responses: FakeResponse) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.responses.pop(0)


LOCATION = ProviderLocation("seoul", 37.5665, 126.978, {})
SAMPLES = Path(__file__).parent / "fixtures" / "provider_responses"


def _sample(name: str) -> Any:
    return json.loads((SAMPLES / f"{name}.json").read_text(encoding="utf-8"))


def _wapi_current(**overrides: Any) -> dict[str, Any]:
    """실제 WeatherAPI current 행에서 시각·값만 바꾼다(필드 집합은 원천 그대로)."""
    current = dict(_sample("weatherapi_current")["current"])
    current.pop("last_updated_epoch", None)
    current["last_updated"] = "2026-08-30 12:00"
    current.update(overrides)
    return current


def _wapi_hour(**overrides: Any) -> dict[str, Any]:
    hour = dict(_sample("weatherapi_forecast")["forecast"]["forecastday"][0]["hour"][0])
    hour.pop("time_epoch", None)
    hour.update(overrides)
    return hour


def _open_meteo_current() -> dict[str, Any]:
    payload = _sample("open_meteo_current")
    payload["current"]["time"] = "2026-08-30T03:00:00Z"
    return payload


#: ``_open_meteo_current`` 한 응답이 내는 값 수(현재 블록의 7개 metric).
OPEN_METEO_CURRENT_VALUES = 7


# 실제 응답 표본이 없는 provider(운영 key 없음)는 공식 문서의 필드 모양으로 둔다. 선언한 metric
# 필드가 하나라도 응답 전체에서 빠지면 형식 변경(schema drift)으로 실패하기 때문이다.
_TOMORROW_VALUES = {
    "temperature": 25, "temperatureApparent": 26, "humidity": 50, "windSpeed": 2,
    "windDirection": 180, "precipitationProbability": 0, "weatherCode": 1000,
}
_WEATHERBIT_ROW = {
    "ts": 1788091200, "ob_time": "2026-08-30 03:00", "temp": 25, "app_temp": 26, "rh": 50,
    "pres": 1010, "wind_spd": 2, "wind_dir": 180, "precip": 0, "vis": 10,
    "weather": {"code": 800},
}
_WEATHERSTACK_CURRENT = {
    "observation_time": "12:00 PM", "temperature": 25, "feelslike": 26, "humidity": 50,
    "pressure": 1010, "wind_speed": 7, "wind_degree": 180, "precip": 0, "cloudcover": 10,
    "visibility": 10, "uv_index": 3, "weather_code": 113,
}
_ACCUWEATHER_CURRENT = {
    "LocalObservationDateTime": "2026-08-30T12:00:00+09:00", "EpochTime": 1788058800,
    "WeatherIcon": 1, "Temperature": {"Metric": {"Value": 25}},
    "RealFeelTemperature": {"Metric": {"Value": 26}}, "RelativeHumidity": 50,
    "Wind": {"Speed": {"Metric": {"Value": 7}}, "Direction": {"Degrees": 180}},
    "PrecipitationSummary": {"PastHour": {"Metric": {"Value": 0}}},
}


@pytest.mark.parametrize(
    ("provider_type", "payload", "key", "metadata"),
    [
        (WeatherApiProvider, _sample("weatherapi_current"), "weather-api-secret", {}),
        (OpenWeatherMapProvider, _sample("openweathermap_current"), "owm-secret", {}),
        (OpenMeteoProvider, _sample("open_meteo_current"), None, {}),
        (VisualCrossingProvider, _sample("visual_crossing_timeline"), "vc-secret", {}),
        (
            TomorrowIoProvider,
            {"data": {"time": "2026-08-30T03:00:00Z", "values": _TOMORROW_VALUES}},
            "tomorrow-secret",
            {},
        ),
        (WeatherbitProvider, {"data": [_WEATHERBIT_ROW]}, "weatherbit-secret", {}),
        (
            WeatherstackProvider,
            {
                "location": {"timezone_id": "Asia/Seoul", "localtime": "2026-08-30 12:00"},
                "current": _WEATHERSTACK_CURRENT,
            },
            "stack-secret",
            {},
        ),
        (
            AccuWeatherProvider,
            [_ACCUWEATHER_CURRENT],
            "accu-secret",
            {"accuweather_location_key": "123"},
        ),
        (WttrInProvider, _sample("wttr_in"), None, {}),
    ],
)
def test_external_fixture_adapters_return_common_values(
    provider_type: type[HttpWeatherProvider],
    payload: Any,
    key: str | None,
    metadata: dict[str, Any],
) -> None:
    transport = FixtureTransport(FakeResponse(payload))
    response = provider_type(api_key=key, transport=transport).fetch(
        ProviderLocation(LOCATION.location_id, LOCATION.latitude, LOCATION.longitude, metadata)
    )
    assert response.values
    assert all(value.provider == response.provider for value in response.values)
    assert all(
        value.target_at is not None and value.target_at.tzinfo == UTC for value in response.values
    )
    assert response.source_record["source_record_key"].startswith("sr_")
    assert key is None or key not in str(response.source_record)


def test_common_unit_conversion_and_weather_value_round_trip() -> None:
    transport = FixtureTransport(
        FakeResponse(
            {"location": {"tz_id": "Asia/Seoul"}, "current": _wapi_current(wind_kph=36)}
        )
    )
    result = WeatherApiProvider(api_key="secret", transport=transport).fetch(LOCATION)
    wind = next(value for value in result.values if value.metric_key == "WIND_SPEED")
    assert wind.value_number == Decimal("10.0000")
    assert wind.unit == "m/s"
    restored = WeatherValue.model_validate(wind.model_dump())
    assert restored.identity_key() == wind.identity_key()


def test_forecast_overlap_prefers_hourly_row_without_duplicate_identity() -> None:
    payload = {
        "location": {"tz_id": "Asia/Seoul"},
        "current": _wapi_current(temp_c=25),
        "forecast": {
            "forecastday": [
                {
                    "date": "2026-08-30",
                    "hour": [_wapi_hour(time="2026-08-30 12:00", temp_c=26)],
                }
            ]
        },
    }
    response = WeatherApiProvider(
        api_key="secret", transport=FixtureTransport(FakeResponse(payload))
    ).fetch(LOCATION, dataset_key="weatherapi_forecast")
    temperatures = [value for value in response.values if value.metric_key == "TEMP"]
    assert len(temperatures) == 1
    assert temperatures[0].value_number == Decimal("26.0000")


def test_missing_credential_is_non_network_error() -> None:
    transport = FixtureTransport()
    with pytest.raises(CredentialError) as error:
        WeatherApiProvider(transport=transport).fetch(LOCATION)
    assert error.value.code == "credential_missing"
    assert transport.calls == []


def test_source_endpoint_query_is_redacted() -> None:
    source = make_source_record(
        provider="fixture",
        dataset_key="fixture_current",
        location_id="seoul",
        payload={"temperature": 25},
        endpoint="https://example.test/weather?api_key=REAL_SECRET&city=seoul",
    )
    metadata = source["payload"]["response_metadata"]
    assert "REAL_SECRET" not in metadata["endpoint"]
    assert "api_key=[REDACTED]" in metadata["endpoint"]


def test_dataset_contract_rejects_unknown_before_transport() -> None:
    transport = FixtureTransport()
    with pytest.raises(ProviderError, match="지원하지 않는 dataset"):
        OpenMeteoProvider(transport=transport).fetch(LOCATION, dataset_key="not_a_catalog_dataset")
    assert transport.calls == []


def test_httpx_connect_error_is_retried() -> None:
    import httpx

    class FailingTransport:
        def __init__(self) -> None:
            self.calls = 0

        def request(self, method: str, url: str, **kwargs: Any) -> Any:
            self.calls += 1
            raise httpx.ConnectError("dns down")

    transport = FailingTransport()
    with pytest.raises(ProviderError) as error:
        request_json(transport, "GET", "https://example.test", retries=2)
    assert error.value.code == "network"
    assert error.value.retryable is True
    assert transport.calls == 3


def test_http_payload_limit_is_checked_before_json_parsing() -> None:
    class HugeResponse:
        status_code = 200
        headers = {"content-length": "10"}
        content = b"0123456789"

        def __init__(self) -> None:
            self.json_calls = 0

        @property
        def text(self) -> str:
            return self.content.decode()

        def json(self) -> Any:
            self.json_calls += 1
            raise AssertionError("JSON must not be parsed after the size check")

    class HugeTransport:
        def __init__(self) -> None:
            self.response = HugeResponse()

        def request(self, method: str, url: str, **kwargs: Any) -> HugeResponse:
            return self.response

    transport = HugeTransport()
    with pytest.raises(ProviderError) as error:
        request_json(
            transport,
            "GET",
            "https://example.test",
            max_bytes=5,
        )
    assert error.value.code == "payload_too_large"
    assert transport.response.json_calls == 0


def test_retry_only_retries_transient_http_status() -> None:
    transport = FixtureTransport(
        FakeResponse({}, status_code=500),
        FakeResponse(
            {
                "location": {"tz_id": "Asia/Seoul"},
                "current": _wapi_current(),
            }
        ),
    )
    result = WeatherApiProvider(api_key="secret", transport=transport, retries=1).fetch(LOCATION)
    assert result.values
    assert len(transport.calls) == 2

    non_retryable = FixtureTransport(FakeResponse({}, status_code=401), FakeResponse({}))
    with pytest.raises(ProviderError) as error:
        WeatherApiProvider(api_key="secret", transport=non_retryable, retries=1).fetch(LOCATION)
    assert error.value.code == "auth"
    assert len(non_retryable.calls) == 1


def _limited(retry_after: str | None = None) -> FakeResponse:
    response = FakeResponse({}, status_code=429)
    if retry_after is not None:
        response.headers = {**response.headers, "Retry-After": retry_after}
    return response


_OK = {"location": {"tz_id": "Asia/Seoul"}, "current": _wapi_current()}


def test_rate_limit_waits_once_for_a_short_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    from kortravelweather.providers import base

    sleeps: list[float] = []
    monkeypatch.setattr(base.time, "sleep", sleeps.append)
    transport = FixtureTransport(_limited("7"), FakeResponse(_OK))
    result = WeatherApiProvider(api_key="secret", transport=transport, retries=3).fetch(LOCATION)
    assert result.values
    assert sleeps == [7.0]
    assert len(transport.calls) == 2

    # 두 번째 429는 다시 기다리지 않는다 — 다음 주기로 넘긴다.
    sleeps.clear()
    twice = FixtureTransport(_limited("1"), _limited("1"), FakeResponse(_OK))
    with pytest.raises(ProviderError) as error:
        WeatherApiProvider(api_key="secret", transport=twice, retries=3).fetch(LOCATION)
    assert error.value.code == "rate_limit"
    assert error.value.retry_after_seconds == 1.0
    assert sleeps == [1.0]
    assert len(twice.calls) == 2


@pytest.mark.parametrize("retry_after", [None, "3600", "not-a-date"])
def test_rate_limit_without_a_short_retry_after_is_not_retried(
    monkeypatch: pytest.MonkeyPatch, retry_after: str | None
) -> None:
    from kortravelweather.providers import base

    sleeps: list[float] = []
    monkeypatch.setattr(base.time, "sleep", sleeps.append)
    transport = FixtureTransport(_limited(retry_after), FakeResponse(_OK))
    with pytest.raises(ProviderError) as error:
        WeatherApiProvider(api_key="secret", transport=transport, retries=3).fetch(LOCATION)
    assert error.value.code == "rate_limit" and error.value.status_code == 429
    assert error.value.retry_after_seconds == (3600.0 if retry_after == "3600" else None)
    assert sleeps == []
    assert len(transport.calls) == 1


def test_retry_after_reads_http_dates() -> None:
    from datetime import UTC, datetime

    from kortravelweather.providers.base import retry_after_seconds

    now = datetime(2026, 11, 24, 0, 0, 0, tzinfo=UTC)
    response = _limited("Tue, 24 Nov 2026 00:00:20 GMT")
    assert retry_after_seconds(response, now=now) == 20.0
    assert retry_after_seconds(_limited("Mon, 23 Nov 2026 23:59:00 GMT"), now=now) == 0.0
    assert retry_after_seconds(_limited(), now=now) is None


def test_settings_accepts_legacy_provider_env_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEATHER_API_KEY", "alias-secret")
    monkeypatch.setenv("WEATHER_PROVIDERS", "open_meteo,weatherapi")
    settings = WeatherSettings(_env_file=None)
    assert settings.provider_api_key("weatherapi") == "alias-secret"
    assert settings.enabled_providers == ["open_meteo", "weatherapi"]


def test_configured_factory_requires_paid_provider_credential() -> None:
    settings = WeatherSettings(
        _env_file=None, environment="development", enabled_providers=["weatherapi"]
    )
    with pytest.raises(CredentialError):
        create_configured_provider("weatherapi", settings=settings, transport=FixtureTransport())
    provider = create_configured_provider(
        "open_meteo",
        settings=WeatherSettings(
            _env_file=None, environment="development", enabled_providers=["open_meteo"]
        ),
        transport=FixtureTransport(),
    )
    assert provider.provider_key == "open_meteo"


def test_external_dagster_boundary_is_atomic_and_idempotent(tmp_path: Any) -> None:
    payload = _open_meteo_current()
    transport = FixtureTransport(FakeResponse(payload), FakeResponse(payload))
    provider = OpenMeteoProvider(transport=transport)
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    repository.upsert_location(
        WeatherLocation(
            location_id="seoul",
            name="서울",
            latitude=37.5665,
            longitude=126.978,
        )
    )
    first = run_external_weather_sync(
        repository=repository,
        provider=provider,
        targets=[LOCATION],
        dataset_key="open_meteo_current",
    )
    second = run_external_weather_sync(
        repository=repository,
        provider=provider,
        targets=[LOCATION],
        dataset_key="open_meteo_current",
    )
    assert first["values_loaded"] == OPEN_METEO_CURRENT_VALUES
    assert second["values_loaded"] == 0
    assert len(repository.timeline("seoul", include_revisions=True)) == OPEN_METEO_CURRENT_VALUES
    assert len(repository.list_sync_run_sources(first["run_id"])) == 1


def test_a_sweep_publishes_in_batches_without_holding_it_all(tmp_path: Any) -> None:
    """Memory, not atomicity, is what bounds a sweep now.

    Staging a whole sweep put 8.14 GiB in one step and drove the host into
    swap. Batching releases each chunk, and the run row must still report the
    *total* -- reporting only the final batch would make a working provider
    look like it collected almost nothing.
    """
    payload = _open_meteo_current()
    targets = [
        ProviderLocation(
            location_id=f"loc-{index}",
            latitude=37.0 + index / 100,
            longitude=127.0 + index / 100,
            metadata={},
        )
        for index in range(5)
    ]
    transport = FixtureTransport(*[FakeResponse(payload) for _ in targets])
    provider = OpenMeteoProvider(transport=transport)
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    for target in targets:
        repository.upsert_location(
            WeatherLocation(
                location_id=target.location_id,
                name=target.location_id,
                latitude=target.latitude,
                longitude=target.longitude,
            )
        )

    published: list[int] = []
    original = repository.ingest_batch

    def counting_ingest_batch(**kwargs: Any) -> int:
        loaded = original(**kwargs)
        published.append(loaded)
        return loaded

    repository.ingest_batch = counting_ingest_batch  # type: ignore[method-assign]

    # Each fixture response yields 7 values, so a threshold of 3 flushes on
    # every location.
    result = run_external_weather_sync(
        repository=repository,
        provider=provider,
        targets=targets,
        dataset_key="open_meteo_current",
        publish_batch_values=3,
    )

    expected_total = OPEN_METEO_CURRENT_VALUES * len(targets)
    run = repository.get_sync_run(result["run_id"])
    assert run is not None

    # The work was genuinely split into several short transactions, and every
    # fact went through them: the finish carries none, so it holds no
    # location lock.
    assert len([loaded for loaded in published if loaded]) > 1
    assert sum(published) == expected_total

    # And the run reports everything, not just the batch it finished with.
    assert run.values_loaded == expected_total
    assert result["values_loaded"] == expected_total
    assert len(result["source_record_keys"]) == len(targets)


def _drift_targets(count: int) -> tuple[list[ProviderLocation], WeatherRepository]:
    targets = [
        ProviderLocation(f"drift-{index}", 37.0 + index / 100, 127.0, {}) for index in range(count)
    ]
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    for target in targets:
        repository.upsert_location(
            WeatherLocation(
                location_id=target.location_id,
                name=target.location_id,
                latitude=target.latitude,
                longitude=target.longitude,
            )
        )
    return targets, repository


_DRIFTED = {"current": {"time": "2026-08-30T03:00:00Z", "temp": 25, "rh": 50}}


def test_schema_drift_on_one_location_is_isolated_and_counted() -> None:
    """응답 하나 단위 판정이라 한 위치의 이상한 응답만으로 run을 실패시키지 않는다."""
    targets, repository = _drift_targets(6)
    transport = FixtureTransport(
        FakeResponse(_DRIFTED), *[FakeResponse(_open_meteo_current()) for _ in targets[1:]]
    )
    result = run_external_weather_sync(
        repository=repository,
        provider=OpenMeteoProvider(transport=transport),
        targets=targets,
        dataset_key="open_meteo_current",
    )
    assert result["status"] == "success"
    assert result["location_failure_counts"] == {"schema_drift": 1}


def test_schema_drift_on_five_locations_stops_the_sweep_and_fails_only_this_run() -> None:
    """서로 다른 위치 5곳에서 나오면 원천 형식이 바뀐 것이다 — 멈추고 run을 failed로 닫는다."""
    from kortravelweather.providers import ProviderSchemaDriftError

    targets, repository = _drift_targets(8)
    transport = FixtureTransport(*[FakeResponse(_DRIFTED) for _ in targets])
    with pytest.raises(ProviderSchemaDriftError) as error:
        run_external_weather_sync(
            repository=repository,
            provider=OpenMeteoProvider(transport=transport),
            targets=targets,
            dataset_key="open_meteo_current",
        )
    assert len(transport.calls) == 5
    assert "TEMP(temperature_2m|temperature)" in str(error.value)
    runs = [
        run
        for run in repository.list_sync_runs(limit=10)
        if run.provider == "open_meteo" and run.dataset_key == "open_meteo_current"
    ]
    assert runs[0].status == "failed"
    assert "schema drift" in (runs[0].error or "")


def test_unverified_provider_table_only_warns() -> None:
    """표본 없이 문서로만 만든 표(weatherstack 등)는 형식 변경을 세고 경고만 한다."""
    payload = {
        "location": {"timezone_id": "Asia/Seoul", "localtime": "2026-08-30 12:00"},
        "current": {"observation_time": "12:00 PM", "temperature": 25},
    }
    response = WeatherstackProvider(
        api_key="k", transport=FixtureTransport(FakeResponse(payload))
    ).fetch(LOCATION)
    assert [value.metric_key for value in response.values] == ["TEMP"]


def test_schema_drift_mode_warn_is_the_emergency_off_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE", "warn")
    response = OpenMeteoProvider(
        transport=FixtureTransport(
            FakeResponse({"current": {"time": "2026-08-30T03:00:00Z", "temperature_2m": 25}})
        )
    ).fetch(LOCATION)
    assert [value.metric_key for value in response.values] == ["TEMP"]
    assert WeatherSettings(_env_file=None).schema_drift_mode == "warn"


def test_a_provider_that_never_answers_ends_its_own_run(tmp_path: Any) -> None:
    """A fetch that hangs must fail the run, not occupy it indefinitely.

    Every HTTP *attempt* is already bounded, but a socket that returns neither
    bytes nor an error never finishes an attempt, so no retry budget is ever
    spent. Ten runs wedged exactly this way held every concurrency slot for up
    to eighteen hours while their processes stayed alive -- which is precisely
    the state Dagster's liveness check cannot distinguish from real work.
    """
    import threading

    release = threading.Event()

    class HangingProvider:
        provider_key = "open_meteo"

        def fetch(self, target: Any, *, dataset_key: str) -> Any:
            # Blocks until the test releases it, standing in for a socket that
            # is open but will never answer.
            release.wait(timeout=30)
            raise AssertionError("fetch should have been abandoned by its deadline")

    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    repository.upsert_location(
        WeatherLocation(
            location_id="seoul",
            name="서울",
            latitude=37.5665,
            longitude=126.978,
        )
    )
    try:
        with pytest.raises(TimeoutError):
            run_external_weather_sync(
                repository=repository,
                provider=HangingProvider(),  # type: ignore[arg-type]
                targets=[LOCATION],
                dataset_key="open_meteo_current",
                fetch_timeout_seconds=0.2,
            )
        # The run is closed out as failed rather than left "running": a row that
        # stays running blocks the next tick for this provider/dataset until the
        # stale-run reconciler eventually reaps it.
        runs = [
            run
            for run in repository.list_sync_runs(limit=10)
            if run.provider == "open_meteo" and run.dataset_key == "open_meteo_current"
        ]
        assert runs, "the aborted attempt should still be recorded"
        assert runs[0].status == "failed"
    finally:
        release.set()


def test_provider_registries_agree() -> None:
    """Three lists name the same providers, and none can import the others.

    ``settings.SUPPORTED_PROVIDER_KEYS`` gates what may be enabled,
    ``providers.catalog.PROVIDER_CATALOG`` describes each provider to the admin
    UI, and ``WeatherSettings.provider_api_key`` says which credential field a
    provider reads.  ``settings`` cannot import the catalog -- the providers
    package pulls in the factory, and the factory imports settings -- so the
    duplication is unavoidable and this test is what makes it safe.

    Each way of drifting fails differently and silently: a provider missing from
    the catalog is invisible in the admin UI, one missing from the supported set
    cannot be enabled at all, and one missing from the credential map is enabled
    but authenticates as anonymous.
    """
    from pydantic import SecretStr

    from kortravelweather.providers import PROVIDER_CATALOG
    from kortravelweather.settings import SUPPORTED_PROVIDER_KEYS, WeatherSettings

    catalog_keys = {spec.key for spec in PROVIDER_CATALOG}
    assert catalog_keys == SUPPORTED_PROVIDER_KEYS, (
        "PROVIDER_CATALOG and SUPPORTED_PROVIDER_KEYS disagree: "
        f"catalog-only={sorted(catalog_keys - SUPPORTED_PROVIDER_KEYS)}, "
        f"settings-only={sorted(SUPPORTED_PROVIDER_KEYS - catalog_keys)}"
    )

    settings = WeatherSettings.model_construct()
    for spec in PROVIDER_CATALOG:
        if not spec.auth_required:
            continue
        assert spec.credential_field is not None, (
            f"{spec.key} requires auth but names no credential field"
        )
        assert hasattr(settings, spec.credential_field), (
            f"{spec.key} names credential field {spec.credential_field!r}, "
            "which is not a setting"
        )

    # The credential map is private to the method, so exercise it through the
    # method: every authenticating provider must resolve to *some* field, which
    # a provider absent from the map does not.
    configured = WeatherSettings.model_construct(
        **{
            spec.credential_field: SecretStr("k")
            for spec in PROVIDER_CATALOG
            if spec.auth_required and spec.credential_field
        }
    )
    for spec in PROVIDER_CATALOG:
        if not spec.auth_required:
            continue
        assert configured.provider_api_key(spec.key) == "k", (
            f"{spec.key} is in the catalog but not in provider_api_key's map, "
            "so it would authenticate with no key at all"
        )
