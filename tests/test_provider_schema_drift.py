"""원천 형식 변경(schema drift) 감지.

``tests/fixtures/provider_responses``는 2026-12-02에 읽기 전용 GET으로 뜬 실제 응답이다(목록은 앞
3개만 남기고 키는 그대로, credential 없음). 지금 원천 키 집합으로 파서가 drift 없이 값을 내는지,
그리고 선언 필드가 모든 행에서 사라지면 ``ProviderSchemaDriftError``로 실패하는지를 본다.
"""

from __future__ import annotations

import copy
import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from kortravelweather.providers import (
    AccuWeatherProvider,
    OpenMeteoProvider,
    OpenWeatherMapProvider,
    ProviderError,
    ProviderLocation,
    ProviderSchemaDriftError,
    VisualCrossingProvider,
    WeatherApiProvider,
    WeatherstackProvider,
    WttrInProvider,
)
from kortravelweather.providers.base import check_schema_drift, has_path
from kortravelweather.providers.kma import (
    mid_land_forecast_to_weather_values,
    mid_temperature_to_weather_values,
    weather_warning_to_weather_values,
)

SAMPLES = Path(__file__).parent / "fixtures" / "provider_responses"
LOCATION = ProviderLocation("seoul", 37.5665, 126.978, {})
METADATA = {"endpoint": "https://example.test/forecast", "status": 200}
AT = datetime(2026, 12, 2, 11, 17, tzinfo=UTC)


def _sample(name: str) -> Any:
    return json.loads((SAMPLES / f"{name}.json").read_text(encoding="utf-8"))


class _Response:
    def __init__(self, payload: Any) -> None:
        self.payload = payload
        self.status_code = 200
        self.headers = {"content-type": "application/json"}
        self.text = "fixture"

    def json(self) -> Any:
        return self.payload


class _Transport:
    def __init__(self, *payloads: Any) -> None:
        self.payloads = list(payloads)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> _Response:
        self.calls.append({"url": url, **kwargs})
        return _Response(self.payloads.pop(0))


def _metrics(response: Any) -> set[str]:
    return {value.metric_key for value in response.values}


# --- 공용 헬퍼 ---------------------------------------------------------------


def test_has_path_distinguishes_absent_key_from_null_value() -> None:
    row = {"a": {"b": None}, "list": [{"id": 1}], "dotted.key": 1}
    assert has_path(row, "a.b")
    assert not has_path(row, "a.c")
    assert has_path(row, "list.0.id")
    assert not has_path(row, "list.1.id")
    assert has_path(row, "dotted.key")


def test_sparse_field_is_not_drift_but_all_rows_missing_is() -> None:
    spec = {"TEMP": ("temp",), "RAIN": ("rain",)}
    rows = [{"temp": 1, "rain": None}, {"temp": 2}]
    check_schema_drift(rows, spec, provider="p", dataset_key="d", endpoint="e")
    check_schema_drift([], spec, provider="p", dataset_key="d", endpoint="e")

    with pytest.raises(ProviderSchemaDriftError) as error:
        check_schema_drift(
            [{"temperature": 1, "rain": "SECRET-VALUE"}, {"temperature": 2}],
            spec,
            provider="p",
            dataset_key="d",
            endpoint="https://x.test/api?key=REAL_KEY",
        )
    exc = error.value
    assert exc.code == "schema_drift"
    assert isinstance(exc, ProviderError)
    assert exc.missing_fields == {"TEMP": ("temp",)}
    assert exc.unknown_keys == ("temperature",)
    assert exc.rows == 2
    # 값·credential은 메시지에 싣지 않는다.
    assert "SECRET-VALUE" not in str(exc)
    assert "REAL_KEY" not in str(exc) and exc.endpoint == "https://x.test/api"


def test_optional_field_may_be_absent_from_every_row() -> None:
    check_schema_drift(
        [{"temp": 1}],
        {"TEMP": ("temp",), "RAIN": ("rain",)},
        provider="p",
        dataset_key="d",
        endpoint="e",
        optional=("RAIN",),
    )


# --- 실제 응답 표본: 지금 키 집합으로 drift 없이 정규화된다 -----------------------


def test_open_meteo_samples_parse_without_drift() -> None:
    provider = OpenMeteoProvider(transport=_Transport())
    current = provider.normalize_response(
        LOCATION, dataset_key="open_meteo_current", payload=_sample("open_meteo_current"),
        metadata=METADATA, at=AT,
    )
    assert _metrics(current) == {
        "TEMP", "FEELS_LIKE", "HUMIDITY", "PRECIP", "WIND_SPEED", "WIND_DIRECTION",
        "WEATHER_CODE",
    }
    forecast = provider.normalize_response(
        LOCATION, dataset_key="open_meteo_forecast", payload=_sample("open_meteo_forecast"),
        metadata=METADATA, at=AT,
    )
    assert "PRECIP_PROB" in _metrics(forecast)


def test_openweathermap_samples_parse_without_drift() -> None:
    provider = OpenWeatherMapProvider(api_key="k", transport=_Transport())
    current = provider.normalize_response(
        LOCATION, dataset_key="openweathermap_current",
        payload=_sample("openweathermap_current"), metadata=METADATA, at=AT,
    )
    # 표본은 맑은 날이라 rain 키가 없다(선택 필드).
    assert {"TEMP", "FEELS_LIKE", "HUMIDITY", "PRESSURE", "WEATHER_CODE"} <= _metrics(current)
    forecast = provider.normalize_response(
        LOCATION, dataset_key="openweathermap_forecast",
        payload=_sample("openweathermap_forecast"), metadata=METADATA, at=AT,
    )
    assert "PRECIP" in _metrics(forecast)


def test_openweathermap_current_reads_one_hour_rain() -> None:
    payload = copy.deepcopy(_sample("openweathermap_current"))
    payload["rain"] = {"1h": 0.42}
    response = OpenWeatherMapProvider(api_key="k", transport=_Transport()).normalize_response(
        LOCATION, dataset_key="openweathermap_current", payload=payload,
        metadata=METADATA, at=AT,
    )
    precip = [value for value in response.values if value.metric_key == "PRECIP"]
    assert len(precip) == 1 and str(precip[0].value_number).startswith("0.42")
    assert precip[0].source_metric_key == "rain.1h"


def test_weatherapi_samples_parse_without_drift() -> None:
    provider = WeatherApiProvider(api_key="k", transport=_Transport())
    current = provider.normalize_response(
        LOCATION, dataset_key="weatherapi_current", payload=_sample("weatherapi_current"),
        metadata=METADATA, at=AT,
    )
    assert len(_metrics(current)) == 11
    forecast = provider.normalize_response(
        LOCATION, dataset_key="weatherapi_forecast", payload=_sample("weatherapi_forecast"),
        metadata=METADATA, at=AT,
    )
    assert "PRECIP_PROB" in _metrics(forecast)


def test_visual_crossing_and_wttr_samples_parse_without_drift() -> None:
    timeline = VisualCrossingProvider(
        api_key="k", transport=_Transport(_sample("visual_crossing_timeline"))
    ).fetch(LOCATION)
    assert {"TEMP", "PRECIP_PROB", "UV_INDEX"} <= _metrics(timeline)
    wttr = WttrInProvider(transport=_Transport(_sample("wttr_in"))).fetch(
        LOCATION, dataset_key="wttr_in_forecast", at=AT
    )
    assert {"TEMP", "PRECIP_PROB"} <= _metrics(wttr)


# --- drift가 실패로 드러난다 ----------------------------------------------------


def test_renamed_metric_in_every_row_is_drift() -> None:
    payload = copy.deepcopy(_sample("weatherapi_forecast"))
    for day in payload["forecast"]["forecastday"]:
        for hour in day["hour"]:
            hour["chance_of_precip"] = hour.pop("chance_of_rain")
    with pytest.raises(ProviderSchemaDriftError) as error:
        WeatherApiProvider(api_key="k", transport=_Transport()).normalize_response(
            LOCATION, dataset_key="weatherapi_forecast", payload=payload,
            metadata=METADATA, at=AT,
        )
    assert error.value.missing_fields == {"PRECIP_PROB": ("chance_of_rain",)}
    assert "chance_of_precip" in error.value.unknown_keys
    assert error.value.provider == "weatherapi"


def test_missing_forecast_block_is_drift_not_a_current_only_publish() -> None:
    payload = copy.deepcopy(_sample("weatherapi_forecast"))
    payload.pop("forecast")
    with pytest.raises(ProviderSchemaDriftError):
        WeatherApiProvider(api_key="k", transport=_Transport()).normalize_response(
            LOCATION, dataset_key="weatherapi_forecast", payload=payload,
            metadata=METADATA, at=AT,
        )


def test_open_meteo_unit_change_is_drift() -> None:
    payload = copy.deepcopy(_sample("open_meteo_current"))
    payload["current_units"]["wind_speed_10m"] = "m/s"
    with pytest.raises(ProviderError) as error:
        OpenMeteoProvider(transport=_Transport()).normalize_response(
            LOCATION, dataset_key="open_meteo_current", payload=payload,
            metadata=METADATA, at=AT,
        )
    assert error.value.code == "schema_drift"
    assert "wind_speed_10m" in str(error.value)


def test_openweathermap_missing_main_block_is_drift() -> None:
    payload = copy.deepcopy(_sample("openweathermap_forecast"))
    for row in payload["list"]:
        row["measurements"] = row.pop("main")
    with pytest.raises(ProviderSchemaDriftError) as error:
        OpenWeatherMapProvider(api_key="k", transport=_Transport()).normalize_response(
            LOCATION, dataset_key="openweathermap_forecast", payload=payload,
            metadata=METADATA, at=AT,
        )
    assert {"TEMP", "FEELS_LIKE", "HUMIDITY", "PRESSURE"} <= set(error.value.missing_fields)


# --- 지금 이미 어긋나 있던 해석 ---------------------------------------------------


def test_observation_time_is_utc_for_wttr_and_weatherstack() -> None:
    # 2026-12-02 11:17Z에 wttr.in이 준 값이 "10:57 AM"이었다 — UTC다.
    wttr = WttrInProvider(transport=_Transport(_sample("wttr_in"))).fetch(LOCATION, at=AT)
    assert {value.target_at for value in wttr.values} == {datetime(2026, 12, 2, 10, 57, tzinfo=UTC)}

    stack = WeatherstackProvider(
        api_key="k",
        transport=_Transport(
            {
                "location": {"timezone_id": "Asia/Seoul", "localtime": "2026-12-02 20:17"},
                "current": {
                    "observation_time": "11:05 AM",
                    "temperature": 5, "feelslike": 3, "humidity": 50, "pressure": 1020,
                    "wind_speed": 7, "wind_degree": 300, "precip": 0, "cloudcover": 25,
                    "visibility": 10, "uv_index": 0, "weather_code": 116,
                },
            }
        ),
    ).fetch(LOCATION, at=AT)
    assert {value.target_at for value in stack.values} == {datetime(2026, 12, 2, 11, 5, tzinfo=UTC)}


def test_utc_clock_crossing_midnight_uses_previous_day() -> None:
    from kortravelweather.providers.external import _utc_clock

    just_after_midnight = datetime(2026, 12, 3, 0, 10, tzinfo=UTC)
    assert _utc_clock("11:50 PM", at=just_after_midnight) == datetime(
        2026, 12, 2, 23, 50, tzinfo=UTC
    )


def test_accuweather_hourly_forecast_shape_is_read() -> None:
    hourly = [
        {
            "DateTime": "2026-12-02T21:00:00+09:00",
            "EpochDateTime": 1796212800,
            "WeatherIcon": 7,
            "Temperature": {"Value": 4.1, "Unit": "C", "UnitType": 17},
            "RealFeelTemperature": {"Value": 1.2, "Unit": "C", "UnitType": 17},
            "Wind": {"Speed": {"Value": 9.3, "Unit": "km/h"}, "Direction": {"Degrees": 300}},
            "RelativeHumidity": 55,
            "PrecipitationProbability": 10,
            "TotalLiquid": {"Value": 0.0, "Unit": "mm"},
        }
    ]
    transport = _Transport(hourly)
    response = AccuWeatherProvider(api_key="k", transport=transport).fetch(
        ProviderLocation("seoul", 37.5, 127.0, {"accuweather_location_key": "226081"}),
        dataset_key="accuweather_forecast",
    )
    assert {"TEMP", "FEELS_LIKE", "WIND_SPEED", "HUMIDITY", "PRECIP"} <= _metrics(response)
    assert transport.calls[0]["params"]["details"] == "true"


# --- KMA 중기예보·특보(이 저장소가 원천 키를 직접 읽는 곳) ------------------------


def _mid_rows(name: str) -> list[dict[str, Any]]:
    rows = _sample(name)["response"]["body"]["items"]["item"]
    # 실서버 행은 tmFc를 에코하지 않는다 — SDK가 요청 tmFc를 item에 붙인다.
    return [{**row, "tmFc": "202612021800"} for row in rows]


def test_mid_forecast_samples_from_day_five_parse_without_drift() -> None:
    land = mid_land_forecast_to_weather_values(_mid_rows("kma_getMidLandFcst"), location_id="g")
    assert {value.source_metric_key for value in land} >= {"wf5Am", "rnSt10"}
    skipped: Counter[str] = Counter()
    temperature = mid_temperature_to_weather_values(
        _mid_rows("kma_getMidTa"), location_id="g", skipped=skipped
    )
    assert {value.source_metric_key for value in temperature} >= {"taMin5", "taMax10"}
    # 2026-12 새 범위 키(taMin5Low 등)도 읽는다 — 버리지 않는다. 표본의 5~7일은 정상 범위
    # (taMin5Low=8 ≤ taMin5=9 ≤ taMin5High=10), 8~10일은 Low가 자리표시 0(taMax8Low=0, taMax8=8).
    ranges = {
        (value.metric_key, value.source_metric_key)
        for value in temperature
        if value.metric_key.endswith(("_LOW", "_HIGH"))
    }
    assert ("TMN_LOW", "taMin5Low") in ranges and ("TMX_HIGH", "taMax7High") in ranges
    assert len(ranges) == 4 * 3  # 5~7일 × 네 범위 키
    assert not any(source.endswith(("8Low", "9Low", "10Low")) for _, source in ranges)
    assert skipped == Counter({
        "kma_mid_forecast:range_placeholder:TMN": 3,
        "kma_mid_forecast:range_placeholder:TMX": 3,
    })


def test_mid_forecast_renamed_keys_are_drift() -> None:
    rows = _mid_rows("kma_getMidLandFcst")
    for row in rows:
        for key in [key for key in row if key.startswith("rnSt")]:
            row[key.replace("rnSt", "pop")] = row.pop(key)
    with pytest.raises(ProviderSchemaDriftError) as error:
        mid_land_forecast_to_weather_values(rows, location_id="g")
    assert set(error.value.missing_fields) == {"rnSt*"}
    assert "pop5Am" in error.value.unknown_keys
    assert error.value.dataset_key == "kma_mid_forecast"


def test_mid_forecast_with_fewer_days_is_not_drift() -> None:
    # 발표 체계가 바뀌어 날짜 범위가 줄어든 것(3·4일 제외)은 형식 변경이 아니다.
    row = {"tmFc": "202601010600", "regId": "11B00000", "wf3Am": "맑음", "rnSt3Am": "20"}
    assert mid_land_forecast_to_weather_values([row], location_id="g")


def test_weather_warning_without_title_is_drift() -> None:
    row = {"stnId": "108", "tmFc": "202612021000", "tmSeq": "3", "title": "강풍주의보"}
    assert weather_warning_to_weather_values([row], location_id="kma-alert:108")
    renamed = {key if key != "title" else "headline": value for key, value in row.items()}
    with pytest.raises(ProviderSchemaDriftError):
        weather_warning_to_weather_values([renamed], location_id="kma-alert:108")
