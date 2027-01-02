"""WeatherAPI 계열 provider adapter 구현.

각 adapter는 provider 응답 shape만 해석하고, 저장/재시도 정책은
``providers.base``에 위임한다. live credential은 생성자 인자로만 받고 raw
lineage에는 절대 기록하지 않는다.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

from kortravelweather.models import ForecastStyle, TimelineBucket, WeatherValue

from .base import (
    CredentialError,
    HttpTransport,
    ProviderError,
    ProviderLocation,
    ProviderResponse,
    WeatherProvider,
    check_schema_drift,
    has_path,
    httpx_transport,
    make_source_record,
    make_value,
    parse_datetime,
    report_schema_drift,
    request_json,
)
from .catalog import provider_spec

#: ``(metric, 원천 경로 또는 alias tuple, 단위)``. 경로는 점으로 중첩을 쓴다.
#: alias는 앞에서부터 처음 *키가 있는* 것을 읽는다(값이 null이어도 그 키가 답이다).
Field = tuple[str, str | tuple[str, ...], str | None]
#: 시각 필드는 metric이 아니지만 사라지면 값이 "지금"으로 조용히 찍히므로 같이 검사한다.
TIME = "TIME"

TEMP = "TEMP"
FEELS_LIKE = "FEELS_LIKE"
HUMIDITY = "HUMIDITY"
PRESSURE = "PRESSURE"
WIND_SPEED = "WIND_SPEED"
WIND_DIRECTION = "WIND_DIRECTION"
PRECIP = "PRECIP"
PRECIP_PROB = "PRECIP_PROB"
CLOUD_COVER = "CLOUD_COVER"
VISIBILITY = "VISIBILITY"
UV_INDEX = "UV_INDEX"
WEATHER_CODE = "WEATHER_CODE"
SNOW = "SNOW"

METRIC_NAMES = {
    TEMP: "기온",
    FEELS_LIKE: "체감온도",
    HUMIDITY: "상대습도",
    PRESSURE: "기압",
    WIND_SPEED: "풍속",
    WIND_DIRECTION: "풍향",
    PRECIP: "강수량",
    PRECIP_PROB: "강수확률",
    CLOUD_COVER: "운량",
    VISIBILITY: "가시거리",
    UV_INDEX: "자외선 지수",
    WEATHER_CODE: "날씨 코드",
    SNOW: "강설량(물 환산)",
}

#: 누적 구간이 원천·필드마다 다른 강수 metric은 이름에 구간을 적는다(값·키·단위는 그대로).
#: ``(provider, dataset 종류, 원천 필드)`` → metric 이름. dataset 종류는 current/forecast.
PRECIP_WINDOW_NAMES: dict[tuple[str, str, str], str] = {
    ("openweathermap", "current", "rain.1h"): "강수량(직전 1시간)",
    ("openweathermap", "forecast", "rain.3h"): "강수량(3시간 누적)",
    ("openweathermap", "current", "snow.1h"): "강설량(물 환산, 직전 1시간)",
    ("openweathermap", "forecast", "snow.3h"): "강설량(물 환산, 3시간 누적)",
    ("open_meteo", "current", "precipitation"): "강수량(직전 15분)",
    ("open_meteo", "forecast", "precipitation"): "강수량(직전 1시간)",
}


def _tz(value: Any) -> ZoneInfo:
    try:
        return ZoneInfo(str(value))
    except Exception:
        return ZoneInfo("Asia/Seoul")


def _first(mapping: Mapping[str, Any], *names: str) -> Any:
    for name in names:
        if name in mapping:
            return mapping[name]
    return None


def _nested(mapping: Mapping[str, Any], *path: str) -> Any:
    value: Any = mapping
    for name in path:
        if not isinstance(value, Mapping):
            return None
        value = value.get(name)
    return value


def _read_path(mapping: Mapping[str, Any], path: str) -> Any:
    """provider별 dotted field와 nested object를 같은 방식으로 읽는다."""
    if path in mapping:
        return mapping[path]
    value: Any = mapping
    for part in path.split("."):
        if not isinstance(value, Mapping):
            return None
        value = value.get(part)
    return value


def _aliases(source: str | tuple[str, ...]) -> tuple[str, ...]:
    return (source,) if isinstance(source, str) else source


def _field_spec(
    fields: Sequence[Field], **extra: tuple[str, ...]
) -> dict[str, tuple[str, ...]]:
    """metric 표에서 drift 검사용 "필드 → alias" 표를 만든다."""
    spec = {metric: _aliases(source) for metric, source, _ in fields}
    spec.update(extra)
    return spec


_OBSERVATION_CLOCK_SKEW = timedelta(minutes=15)


def _local_obs_datetime(value: Any, *, tz: ZoneInfo) -> datetime:
    """wttr.in ``localObsDateTime``("2026-12-02 08:57 PM", 그 지역 시각)을 UTC로."""
    parsed = datetime.strptime(str(value).strip(), "%Y-%m-%d %I:%M %p")
    return parsed.replace(tzinfo=tz).astimezone(UTC)


def _utc_clock(value: Any, *, at: datetime) -> datetime:
    """``"10:57 AM"``처럼 날짜 없는 UTC 시계를 ``at``에 가장 가까운 UTC 시각으로 만든다.

    weatherstack·wttr.in의 ``observation_time``은 UTC다(지역 시각이 아니다). 날짜가 없으므로
    기준 시각의 UTC 날짜를 붙인다. 관측은 미래일 수 없으므로 결과가 기준보다 15분 넘게 뒤면
    (시계 오차 허용) 하루 전 날짜로 본다.
    """
    text = str(value).strip()
    reference = at.astimezone(UTC)
    for format_text in ("%I:%M %p", "%H:%M"):
        try:
            clock = datetime.strptime(text, format_text).time()
        except ValueError:
            continue
        candidate = datetime.combine(reference.date(), clock, tzinfo=UTC)
        if candidate - reference > _OBSERVATION_CLOCK_SKEW:
            candidate -= timedelta(days=1)
        return candidate
    raise ValueError(f"provider UTC 시계 형식 오류: {text!r}")


def _parse_or_default(value: Any, *, tz: ZoneInfo, fallback: datetime) -> datetime:
    try:
        return parse_datetime(value, tz=tz)
    except (TypeError, ValueError):
        return fallback


def _parse_local_clock(value: Any, date_text: Any, *, tz: ZoneInfo, fallback: datetime) -> datetime:
    if value is None:
        return fallback
    text = str(value).strip()
    try:
        return parse_datetime(text, tz=tz)
    except ValueError:
        date_part = str(date_text)[:10]
        for format_text in ("%Y-%m-%d %I:%M %p", "%Y-%m-%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(f"{date_part} {text}", format_text)
            except ValueError:
                continue
            return parsed.replace(tzinfo=tz).astimezone(UTC)
        return fallback


class HttpWeatherProvider:
    provider_key = ""
    default_base_url = ""
    #: 필드 표를 실제 응답 표본으로 확인했는가. False(공식 문서로만 안다)면 형식 변경을 세고
    #: 경고만 한다 — 표가 틀렸을 때 실제로 잘 되는 수집을 막지 않는다. 표본을 얻으면 True로 올린다.
    schema_verified = True

    def __init__(
        self,
        *,
        api_key: str | None = None,
        transport: HttpTransport | None = None,
        base_url: str | None = None,
        timeout: float = 15.0,
        retries: int = 1,
        max_payload_bytes: int = 16 * 1024 * 1024,
        schema_drift: str | None = None,
    ) -> None:
        if max_payload_bytes <= 0:
            raise ValueError("provider max_payload_bytes는 양수여야 합니다.")
        self.api_key = api_key.strip() if api_key and api_key.strip() else None
        self.transport = transport or httpx_transport(self.provider_key)
        self.base_url = (base_url or self.default_base_url).rstrip("/")
        self.timeout = timeout
        self.retries = retries
        self.max_payload_bytes = max_payload_bytes
        #: None이면 ``KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE``(기본 raise)를 따른다.
        self.schema_drift = schema_drift

    def close(self) -> None:
        close = getattr(self.transport, "close", None)
        if callable(close):
            close()

    def _require_key(self) -> str:
        if not self.api_key:
            raise CredentialError(self.provider_key)
        return self.api_key

    def _dataset(self, dataset_key: str | None, default: str) -> str:
        """Validate dataset against the stable provider catalog before I/O."""
        dataset = dataset_key or default
        try:
            allowed = {item.key for item in provider_spec(self.provider_key).datasets}
        except KeyError as exc:  # pragma: no cover - adapter registration bug
            raise ProviderError(
                f"provider catalog가 없습니다: {self.provider_key}", code="dataset"
            ) from exc
        if dataset not in allowed:
            raise ProviderError(
                f"{self.provider_key}가 지원하지 않는 dataset입니다: {dataset}", code="dataset"
            )
        return dataset

    def _check_drift(
        self,
        dataset_key: str,
        metadata: Mapping[str, Any],
        rows: Sequence[Any],
        spec: Mapping[str, Sequence[str]],
        *,
        optional: Sequence[str] = (),
    ) -> None:
        check_schema_drift(
            rows,
            spec,
            provider=self.provider_key,
            dataset_key=dataset_key,
            endpoint=str(metadata.get("endpoint", self.base_url)),
            optional=optional,
            mode=self._drift_mode(),
        )

    def _drift_mode(self) -> str | None:
        return "warn" if not self.schema_verified else self.schema_drift

    def _check_units(
        self,
        dataset_key: str,
        metadata: Mapping[str, Any],
        rows: Sequence[Any],
        expected: Mapping[str, str],
    ) -> None:
        """응답이 밝힌 단위가 환산 가정과 다르면 형식 변경으로 낸다(키가 없으면 보지 않는다)."""
        mismatched: dict[str, str] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            for path, unit in expected.items():
                if has_path(row, path):
                    actual = _read_path(row, path)
                    if actual is not None and str(actual) != unit:
                        mismatched[path] = f"{actual}≠{unit}"
        if mismatched:
            report_schema_drift(
                ProviderError(
                    f"{self.provider_key}/{dataset_key} 응답 단위가 바뀌었습니다(schema drift): "
                    f"{dict(sorted(mismatched.items()))}; endpoint="
                    f"{str(metadata.get('endpoint', self.base_url)).split('?', 1)[0]}",
                    code="schema_drift",
                ),
                provider=self.provider_key,
                dataset_key=dataset_key,
                mode=self._drift_mode(),
            )

    def _request(
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[Any, dict[str, Any]]:
        payload, response, metadata = request_json(
            self.transport,
            "GET",
            f"{self.base_url}/{path.lstrip('/')}",
            params=params,
            headers=headers,
            timeout=self.timeout,
            retries=self.retries,
            max_bytes=self.max_payload_bytes,
        )
        return payload, {
            **metadata,
            "response_headers": {"content_type": response.headers.get("content-type", "")},
        }

    def _finish(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str,
        payload: Mapping[str, Any],
        metadata: Mapping[str, Any],
        rows: Sequence[Mapping[str, Any]],
        values: list[tuple[Mapping[str, Any], str, Any, str | None, datetime, str | None]],
    ) -> ProviderResponse:
        source = make_source_record(
            provider=self.provider_key,
            dataset_key=dataset_key,
            location_id=location.location_id,
            payload=payload,
            endpoint=str(metadata.get("endpoint", self.base_url)),
            request_params=metadata.get("request_params"),
            status_code=metadata.get("status"),
        )
        source_key = source["source_record_key"]
        # Current and hourly/forecast sections frequently overlap at the
        # current hour.  A response has one source revision, so retaining both
        # rows would produce duplicate immutable fact identities and abort the
        # whole publish.  Keep the last row for each metric/instant; adapters
        # append forecast rows after current rows, making the forecast value
        # the authoritative winner for an overlapping instant.
        normalized_by_identity: dict[tuple[str, datetime], WeatherValue] = {}
        for row, metric, raw_value, unit, target, source_metric in values:
            if raw_value is None:
                continue
            normalized_by_identity[(metric, target.astimezone(UTC))] = make_value(
                provider=self.provider_key,
                dataset_key=dataset_key,
                location_id=location.location_id,
                metric_key=metric,
                value=raw_value,
                unit=unit,
                target_at=target,
                source_metric_key=source_metric,
                metric_name=PRECIP_WINDOW_NAMES.get(
                    (
                        self.provider_key,
                        "forecast" if "forecast" in dataset_key else "current",
                        source_metric or "",
                    ),
                    METRIC_NAMES.get(metric),
                ),
                forecast_style=ForecastStyle.SHORT
                if "forecast" in dataset_key or "timeline" in dataset_key
                else ForecastStyle.OBSERVED,
                timeline_bucket=TimelineBucket.SHORT
                if "forecast" in dataset_key or "timeline" in dataset_key
                else None,
                source_record_key=source_key,
                raw=row,
            )
        normalized = list(normalized_by_identity.values())
        if not normalized:
            raise ProviderError("provider 응답에 정규화할 weather metric이 없습니다.", code="empty")
        return ProviderResponse(
            self.provider_key,
            dataset_key,
            source,
            normalized,
            response_rows=max(1, len(rows)),
        )


def _read_alias(row: Mapping[str, Any], source: str | tuple[str, ...]) -> tuple[Any, str]:
    aliases = _aliases(source)
    for alias in aliases:
        if has_path(row, alias):
            return _read_path(row, alias), alias
    return None, aliases[0]


def _simple_values(
    row: Mapping[str, Any],
    *,
    target: datetime,
    fields: Sequence[Field],
) -> list[tuple[Mapping[str, Any], str, Any, str | None, datetime, str | None]]:
    values: list[tuple[Mapping[str, Any], str, Any, str | None, datetime, str | None]] = []
    for metric, source, unit in fields:
        value, alias = _read_alias(row, source)
        values.append((row, metric, value, unit, target, alias))
    return values


# provider별 metric 표. 응답 하나(위치 하나)의 행 전체에서 표의 필드가 키째 사라지면
# ``ProviderSchemaDriftError``다. 원천이 조건부로만 보내는 필드는 각 provider의 optional에 둔다.
WEATHERAPI_CURRENT_FIELDS: tuple[Field, ...] = (
    (TEMP, "temp_c", "deg_c"),
    (FEELS_LIKE, "feelslike_c", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (PRESSURE, "pressure_mb", "hPa"),
    (WIND_SPEED, "wind_kph", "km/h"),
    (WIND_DIRECTION, "wind_degree", "deg"),
    (PRECIP, "precip_mm", "mm"),
    (CLOUD_COVER, "cloud", "%"),
    (VISIBILITY, "vis_km", "km"),
    (UV_INDEX, "uv", "index"),
    (WEATHER_CODE, "condition.code", "code"),
)
WEATHERAPI_HOUR_FIELDS: tuple[Field, ...] = (
    (TEMP, "temp_c", "deg_c"),
    (FEELS_LIKE, "feelslike_c", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (WIND_SPEED, "wind_kph", "km/h"),
    (PRECIP, "precip_mm", "mm"),
    (PRECIP_PROB, "chance_of_rain", "%"),
    (WEATHER_CODE, "condition.code", "code"),
)
OPENWEATHERMAP_CURRENT_FIELDS: tuple[Field, ...] = (
    (TEMP, "main.temp", "deg_c"),
    (FEELS_LIKE, "main.feels_like", "deg_c"),
    (HUMIDITY, "main.humidity", "%"),
    (PRESSURE, "main.pressure", "hPa"),
    (WIND_SPEED, "wind.speed", "m/s"),
    (WIND_DIRECTION, "wind.deg", "deg"),
    (CLOUD_COVER, "clouds.all", "%"),
    # 현재 날씨(/weather)의 강수는 ``rain.1h``다. 예전에는 예보와 같은 ``rain.3h``를 읽어
    # 비가 와도 PRECIP가 한 번도 붙지 않았다.
    (PRECIP, "rain.1h", "mm"),
    (SNOW, "snow.1h", "mm"),
)
OPENWEATHERMAP_FORECAST_FIELDS: tuple[Field, ...] = (
    *OPENWEATHERMAP_CURRENT_FIELDS[:-2],
    (PRECIP, "rain.3h", "mm"),
    (SNOW, "snow.3h", "mm"),
)
#: 강수(``rain``)·적설(``snow``)은 올 때만 온다 — 맑은 날 응답에는 키째 없다(2026-12-02 실측).
OPENWEATHERMAP_OPTIONAL = (PRECIP, SNOW)
OPEN_METEO_CURRENT_FIELDS: tuple[Field, ...] = (
    # ``temperature``는 옛 ``current_weather`` 블록의 이름이다.
    (TEMP, ("temperature_2m", "temperature"), "deg_c"),
    (FEELS_LIKE, "apparent_temperature", "deg_c"),
    (HUMIDITY, "relative_humidity_2m", "%"),
    (PRECIP, "precipitation", "mm"),
    (WIND_SPEED, "wind_speed_10m", "km/h"),
    (WIND_DIRECTION, "wind_direction_10m", "deg"),
    (WEATHER_CODE, "weather_code", "code"),
)
OPEN_METEO_HOURLY_FIELDS: tuple[Field, ...] = (
    (TEMP, "temperature_2m", "deg_c"),
    (FEELS_LIKE, "apparent_temperature", "deg_c"),
    (HUMIDITY, "relative_humidity_2m", "%"),
    (PRECIP_PROB, "precipitation_probability", "%"),
    (PRECIP, "precipitation", "mm"),
    (WIND_SPEED, "wind_speed_10m", "km/h"),
    (WIND_DIRECTION, "wind_direction_10m", "deg"),
    (WEATHER_CODE, "weather_code", "code"),
)
#: Open-Meteo 단위는 요청 기본값을 믿지 않고 응답의 ``*_units``로 확인한다. 기본 풍속 단위가
#: 바뀌면 km/h→m/s 환산이 조용히 3.6배 틀린다.
OPEN_METEO_EXPECTED_UNITS = {
    "temperature_2m": "°C",
    "apparent_temperature": "°C",
    "relative_humidity_2m": "%",
    "precipitation": "mm",
    "precipitation_probability": "%",
    "wind_speed_10m": "km/h",
    "wind_direction_10m": "°",
}
VISUAL_CROSSING_FIELDS: tuple[Field, ...] = (
    (TEMP, "temp", "deg_c"),
    (FEELS_LIKE, "feelslike", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (PRESSURE, "pressure", "hPa"),
    (WIND_SPEED, "windspeed", "km/h"),
    (WIND_DIRECTION, "winddir", "deg"),
    (PRECIP, "precip", "mm"),
    (PRECIP_PROB, "precipprob", "%"),
    (CLOUD_COVER, "cloudcover", "%"),
    (VISIBILITY, "visibility", "km"),
    (UV_INDEX, "uvindex", "index"),
    (WEATHER_CODE, "conditions", "code"),
)
TOMORROW_IO_FIELDS: tuple[Field, ...] = (
    (TEMP, "temperature", "deg_c"),
    (FEELS_LIKE, "temperatureApparent", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (WIND_SPEED, "windSpeed", "m/s"),
    (WIND_DIRECTION, "windDirection", "deg"),
    (PRECIP_PROB, "precipitationProbability", "%"),
    (PRECIP, "rainAccumulation", "mm"),
    (WEATHER_CODE, "weatherCode", "code"),
)
#: realtime 응답은 누적 강수가 아니라 강도(``rainIntensity``)만 준다(공식 문서). 예보만 누적을 준다.
TOMORROW_IO_REALTIME_OPTIONAL = (PRECIP,)
WEATHERBIT_FIELDS: tuple[Field, ...] = (
    (TEMP, "temp", "deg_c"),
    (FEELS_LIKE, "app_temp", "deg_c"),
    (HUMIDITY, "rh", "%"),
    (PRESSURE, "pres", "hPa"),
    (WIND_SPEED, "wind_spd", "m/s"),
    (WIND_DIRECTION, "wind_dir", "deg"),
    (PRECIP, "precip", "mm"),
    (PRECIP_PROB, "pop", "%"),
    (VISIBILITY, "vis", "km"),
    (WEATHER_CODE, "weather.code", "code"),
)
#: 현재 관측(/current)에는 강수확률이 없다(공식 문서). 시간별 예보에만 있다.
WEATHERBIT_CURRENT_OPTIONAL = (PRECIP_PROB,)
WEATHERSTACK_FIELDS: tuple[Field, ...] = (
    (TEMP, "temperature", "deg_c"),
    (FEELS_LIKE, "feelslike", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (PRESSURE, "pressure", "hPa"),
    (WIND_SPEED, "wind_speed", "km/h"),
    (WIND_DIRECTION, "wind_degree", "deg"),
    (PRECIP, "precip", "mm"),
    (CLOUD_COVER, "cloudcover", "%"),
    (VISIBILITY, "visibility", "km"),
    (UV_INDEX, "uv_index", "index"),
    (WEATHER_CODE, "weather_code", "code"),
)
#: AccuWeather 현재 관측(details=true)은 ``Temperature.Metric.Value``처럼 단위계 아래에 값을 두고,
#: 시간별 예보는 ``Temperature.Value``처럼 바로 둔다(metric=true면 섭씨·km/h). 예전에는 예보에도
#: 현재 관측 경로만 읽어 예보의 기온·체감·풍속이 한 번도 붙지 않았다.
ACCUWEATHER_FIELDS: tuple[Field, ...] = (
    (TEMP, ("Temperature.Metric.Value", "Temperature.Value"), "deg_c"),
    (
        FEELS_LIKE,
        ("RealFeelTemperature.Metric.Value", "RealFeelTemperature.Value"),
        "deg_c",
    ),
    (HUMIDITY, "RelativeHumidity", "%"),
    (WIND_SPEED, ("Wind.Speed.Metric.Value", "Wind.Speed.Value"), "km/h"),
    (WIND_DIRECTION, "Wind.Direction.Degrees", "deg"),
    (PRECIP, ("PrecipitationSummary.PastHour.Metric.Value", "TotalLiquid.Value"), "mm"),
    (PRECIP_PROB, "PrecipitationProbability", "%"),
    (WEATHER_CODE, "WeatherIcon", "code"),
)
#: 현재 관측에는 강수확률이 없다(공식 문서). 시간별 예보에만 있다.
ACCUWEATHER_CURRENT_OPTIONAL = (PRECIP_PROB,)
ACCUWEATHER_CURRENT_UNITS = {
    "Temperature.Metric.Unit": "C",
    "Wind.Speed.Metric.Unit": "km/h",
}
ACCUWEATHER_FORECAST_UNITS = {"Temperature.Unit": "C", "Wind.Speed.Unit": "km/h"}
WTTR_IN_CURRENT_FIELDS: tuple[Field, ...] = (
    (TEMP, "temp_C", "deg_c"),
    (FEELS_LIKE, "FeelsLikeC", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (PRESSURE, "pressure", "hPa"),
    (WIND_SPEED, "windspeedKmph", "km/h"),
    (WIND_DIRECTION, "winddirDegree", "deg"),
    (PRECIP, "precipMM", "mm"),
    (VISIBILITY, "visibility", "km"),
    (UV_INDEX, "uvIndex", "index"),
    (WEATHER_CODE, "weatherCode", "code"),
)
WTTR_IN_HOURLY_FIELDS: tuple[Field, ...] = (
    (TEMP, "tempC", "deg_c"),
    (FEELS_LIKE, "FeelsLikeC", "deg_c"),
    (HUMIDITY, "humidity", "%"),
    (WIND_SPEED, "windspeedKmph", "km/h"),
    (WIND_DIRECTION, "winddirDegree", "deg"),
    (PRECIP, "precipMM", "mm"),
    (PRECIP_PROB, "chanceofrain", "%"),
    (WEATHER_CODE, "weatherCode", "code"),
)


class WeatherApiProvider(HttpWeatherProvider):
    provider_key = "weatherapi"
    default_base_url = "https://api.weatherapi.com/v1"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "weatherapi_current")
        params = {
            "key": self._require_key(),
            "q": f"{location.latitude},{location.longitude}",
            "aqi": "no",
            "alerts": "no",
        }
        if dataset.endswith("forecast"):
            params["days"] = 2
        payload, metadata = self._request(
            "forecast.json" if dataset.endswith("forecast") else "current.json", params=params
        )
        return self.normalize_response(
            location, dataset_key=dataset, payload=payload, metadata=metadata,
            at=at or datetime.now(UTC),
        )

    def normalize_response(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str,
        payload: Any,
        metadata: Mapping[str, Any],
        at: datetime,
    ) -> ProviderResponse:
        """저장된 응답을 네트워크 없이 기존 정규화로 다시 검증하는 경계."""
        if at.tzinfo is None or at.utcoffset() is None:
            raise ValueError("응답 재검증 기준 시각에는 timezone이 필요합니다.")
        dataset = self._dataset(dataset_key, "weatherapi_current")
        if not isinstance(payload, Mapping) or "current" not in payload:
            raise ProviderError("WeatherAPI current 필드가 없습니다.", code="schema")
        timezone = _tz(_nested(payload, "location", "tz_id"))
        rows: list[Mapping[str, Any]] = [payload["current"]]
        self._check_drift(
            dataset,
            metadata,
            rows,
            _field_spec(WEATHERAPI_CURRENT_FIELDS, TIME=("last_updated_epoch", "last_updated")),
        )
        values = _simple_values(
            payload["current"],
            target=_parse_or_default(
                _first(payload["current"], "last_updated_epoch", "last_updated"),
                tz=timezone,
                fallback=at or datetime.now(UTC),
            ),
            fields=WEATHERAPI_CURRENT_FIELDS,
        )
        if dataset.endswith("forecast"):
            # forecast 블록이 사라지면 current만 게시되고 예보가 조용히 빠진다.
            self._check_drift(
                dataset, metadata, [payload], {"forecast": ("forecast.forecastday",)}
            )
            days = _nested(payload, "forecast", "forecastday")
            days = [day for day in days if isinstance(day, Mapping)] if isinstance(
                days, list
            ) else []
            self._check_drift(dataset, metadata, days, {"forecastday.hour": ("hour",)})
            hours = [
                hour
                for day in days
                for hour in day.get("hour", [])
                if isinstance(hour, Mapping)
            ]
            self._check_drift(
                dataset,
                metadata,
                hours,
                _field_spec(WEATHERAPI_HOUR_FIELDS, TIME=("time", "time_epoch")),
            )
            for hour in hours:
                hour_target = parse_datetime(_first(hour, "time", "time_epoch"), tz=timezone)
                rows.append(hour)
                values.extend(
                    _simple_values(hour, target=hour_target, fields=WEATHERAPI_HOUR_FIELDS)
                )
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=values,
        )


#: OpenWeatherMap은 영하의 눈·안개에서 상대습도를 101~102%로 주기도 한다(얼음 기준 과포화).
#: 이 값까지는 100%로 적는다. 시간대 하나 때문에 그 위치의 예보 전체를 버리지 않게 한다. 넘으면
#: 잘못된 값이다.
OPENWEATHERMAP_MAX_HUMIDITY = 105


class OpenWeatherMapProvider(HttpWeatherProvider):
    provider_key = "openweathermap"
    default_base_url = "https://api.openweathermap.org/data/2.5"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "openweathermap_current")
        params = {
            "appid": self._require_key(),
            "lat": location.latitude,
            "lon": location.longitude,
            "units": "metric",
        }
        payload, metadata = self._request(
            "forecast" if dataset.endswith("forecast") else "weather", params=params
        )
        return self.normalize_response(
            location, dataset_key=dataset, payload=payload, metadata=metadata,
            at=at or datetime.now(UTC),
        )

    def normalize_response(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str,
        payload: Any,
        metadata: Mapping[str, Any],
        at: datetime,
    ) -> ProviderResponse:
        """저장된 응답을 네트워크 없이 기존 정규화로 다시 검증하는 경계."""
        if at.tzinfo is None or at.utcoffset() is None:
            raise ValueError("응답 재검증 기준 시각에는 timezone이 필요합니다.")
        dataset = self._dataset(dataset_key, "openweathermap_current")
        if not isinstance(payload, Mapping):
            raise ProviderError("OpenWeatherMap 응답이 object가 아닙니다.", code="schema")
        forecast = dataset.endswith("forecast")
        if forecast:
            self._check_drift(dataset, metadata, [payload], {"list": ("list",)})
        rows = list(payload.get("list", [])) if forecast else [payload]
        fields = OPENWEATHERMAP_FORECAST_FIELDS if forecast else OPENWEATHERMAP_CURRENT_FIELDS
        self._check_drift(
            dataset,
            metadata,
            rows,
            _field_spec(fields, TIME=("dt",), WEATHER=("weather.0.id",)),
            optional=OPENWEATHERMAP_OPTIONAL,
        )
        values: list[tuple[Mapping[str, Any], str, Any, str | None, datetime, str | None]] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            target = parse_datetime(row.get("dt", payload.get("dt")), tz=UTC)
            values.extend(_simple_values(row, target=target, fields=fields))
            for metric, path in ((WEATHER_CODE, ("weather", 0, "id")),):
                try:
                    current: Any = row
                    for part in path:
                        current = current[part]
                    values.append((row, metric, current, "code", target, "weather.id"))
                except (KeyError, IndexError, TypeError):
                    pass
        # Resolve dotted OpenWeather keys while retaining the raw row.
        resolved = []
        for row, metric, value, unit, target, source in values:
            if isinstance(value, str) and "." in value and value in row:
                value = row[value]
            elif value is None and source and "." in source:
                current: Any = row
                try:
                    for part in source.split("."):
                        current = current[part]
                    value = current
                except (KeyError, TypeError):
                    value = None
            if (
                metric == HUMIDITY and isinstance(value, (int, float))
                and 100 < value <= OPENWEATHERMAP_MAX_HUMIDITY
            ):
                value = 100
            resolved.append((row, metric, value, unit, target, source))
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=resolved,
        )


def _check_open_meteo_units(
    provider: HttpWeatherProvider,
    dataset_key: str,
    metadata: Mapping[str, Any],
    units: Any,
) -> None:
    """응답이 밝힌 단위가 이 adapter의 환산 가정과 다르면 형식 변경으로 낸다.

    ``*_units`` 블록이 없으면(옛 ``current_weather``) 검사하지 않는다. 표에 없는 변수는 보지 않는다.
    """
    if not isinstance(units, Mapping):
        return
    mismatched = {
        name: f"{units[name]}≠{expected}"
        for name, expected in OPEN_METEO_EXPECTED_UNITS.items()
        if name in units and str(units[name]) != expected
    }
    if mismatched:
        report_schema_drift(
            ProviderError(
                f"{provider.provider_key}/{dataset_key} 응답 단위가 바뀌었습니다(schema drift): "
                f"{mismatched}; endpoint="
                f"{str(metadata.get('endpoint', provider.base_url)).split('?', 1)[0]}",
                code="schema_drift",
            ),
            provider=provider.provider_key,
            dataset_key=dataset_key,
            mode=provider._drift_mode(),
        )


class OpenMeteoProvider(HttpWeatherProvider):
    provider_key = "open_meteo"
    default_base_url = "https://api.open-meteo.com/v1"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "open_meteo_current")
        params = {
            "latitude": location.latitude,
            "longitude": location.longitude,
            "timezone": "UTC",
        }
        # One block per request, never both. Open-Meteo charges
        # ``max(1, variables/10) * max(1, days/14)`` per call, and its published
        # example -- 15 variables over two weeks billed as 1.5 calls -- counts
        # variables for the request as a whole. What it does not say is whether
        # two blocks of 7 and 8 count as 15 variables (1.5 calls) or as two
        # blocks each rounded up to the 10-variable floor (2.0 calls). Asking
        # for one block of at most 10 costs exactly 1.0 under either reading, so
        # the quota arithmetic stops depending on which is right; going over is
        # not a clean failure but a throttle that stretches every request to
        # ~15s until runs outlive their own schedule.
        #
        # The current block carried by a forecast request was a duplicate of
        # what ``open_meteo_current`` already publishes -- 7 of that dataset's
        # 1,351 values -- so dropping it costs no data.
        if dataset.endswith("forecast"):
            params["hourly"] = (
                "temperature_2m,relative_humidity_2m,apparent_temperature,"
                "precipitation_probability,precipitation,"
                "wind_speed_10m,wind_direction_10m,weather_code"
            )
        else:
            params["current"] = (
                "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,"
                "wind_speed_10m,wind_direction_10m,weather_code"
            )
        payload, metadata = self._request("forecast", params=params)
        return self.normalize_response(
            location, dataset_key=dataset, payload=payload, metadata=metadata,
            at=at or datetime.now(UTC),
        )

    def normalize_response(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str,
        payload: Any,
        metadata: Mapping[str, Any],
        at: datetime,
    ) -> ProviderResponse:
        """저장된 응답을 네트워크 없이 기존 정규화로 다시 검증하는 경계."""
        if at.tzinfo is None or at.utcoffset() is None:
            raise ValueError("응답 재검증 기준 시각에는 timezone이 필요합니다.")
        dataset = self._dataset(dataset_key, "open_meteo_current")
        if not isinstance(payload, Mapping):
            raise ProviderError("Open-Meteo 응답이 object가 아닙니다.", code="schema")
        forecast = dataset.endswith("forecast")
        if not forecast:
            # 요청한 블록이 사라지면 행이 0개라 "정규화할 값 없음"으로만 보인다.
            self._check_drift(
                dataset, metadata, [payload], {"current": ("current", "current_weather")}
            )
        current = payload.get("current") or payload.get("current_weather")
        values: list[tuple[Mapping[str, Any], str, Any, str | None, datetime, str | None]] = []
        rows: list[Mapping[str, Any]] = []
        if isinstance(current, Mapping):
            rows.append(current)
            _check_open_meteo_units(self, dataset, metadata, payload.get("current_units"))
            if not forecast:
                self._check_drift(
                    dataset, metadata, rows, _field_spec(OPEN_METEO_CURRENT_FIELDS, TIME=("time",))
                )
            target = parse_datetime(current.get("time"), tz=UTC)
            values.extend(
                _simple_values(current, target=target, fields=OPEN_METEO_CURRENT_FIELDS)
            )
        if forecast:
            self._check_drift(dataset, metadata, [payload], {"hourly.time": ("hourly.time",)})
            hourly = payload.get("hourly")
            if isinstance(hourly, Mapping) and isinstance(hourly.get("time"), list):
                _check_open_meteo_units(self, dataset, metadata, payload.get("hourly_units"))
                hourly_rows: list[Mapping[str, Any]] = []
                for index, timestamp in enumerate(hourly["time"]):
                    row = {
                        key: values_at[index]
                        for key, values_at in hourly.items()
                        if isinstance(values_at, list) and index < len(values_at)
                    }
                    hourly_rows.append(row)
                    target = parse_datetime(timestamp, tz=UTC)
                    values.extend(
                        _simple_values(row, target=target, fields=OPEN_METEO_HOURLY_FIELDS)
                    )
                self._check_drift(
                    dataset, metadata, hourly_rows, _field_spec(OPEN_METEO_HOURLY_FIELDS)
                )
                rows.extend(hourly_rows)
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=values,
        )


class VisualCrossingProvider(HttpWeatherProvider):
    provider_key = "visual_crossing"
    default_base_url = "https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "visual_crossing_timeline")
        params = {
            "key": self._require_key(),
            "unitGroup": "metric",
            "include": "current,hours",
            "contentType": "json",
            "elements": (
                "datetime,datetimeEpoch,temp,feelslike,humidity,pressure,windspeed,winddir,"
                "precip,precipprob,cloudcover,visibility,uvindex,conditions"
            ),
        }
        payload, metadata = self._request(
            f"timeline/{location.latitude},{location.longitude}", params=params
        )
        if not isinstance(payload, Mapping):
            raise ProviderError("Visual Crossing 응답이 object가 아닙니다.", code="schema")
        timezone = _tz(payload.get("timezone"))
        rows: list[Mapping[str, Any]] = []
        values: list[tuple[Mapping[str, Any], str, Any, str | None, datetime, str | None]] = []
        self._check_drift(
            dataset, metadata, [payload], {"days": ("days",), "timezone": ("timezone",)}
        )
        candidates = [payload.get("currentConditions")] + [
            {"date": day.get("datetime"), **hour}
            for day in payload.get("days", [])
            if isinstance(day, Mapping)
            for hour in day.get("hours", [])
        ]
        # 시각 키가 사라지면 아래 루프가 행을 전부 건너뛰어 "값 없음"으로만 보인다.
        self._check_drift(
            dataset,
            metadata,
            [row for row in candidates if isinstance(row, Mapping)],
            _field_spec(VISUAL_CROSSING_FIELDS, TIME=("datetimeEpoch", "datetime")),
        )
        for row in candidates:
            if (
                not isinstance(row, Mapping)
                or (row.get("datetime") is None and row.get("datetimeEpoch") is None)
            ):
                continue
            rows.append(row)
            target = _parse_local_clock(
                row.get("datetimeEpoch") or row.get("datetime"),
                row.get("date"),
                tz=timezone,
                fallback=at or datetime.now(UTC),
            )
            values.extend(_simple_values(row, target=target, fields=VISUAL_CROSSING_FIELDS))
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=values,
        )


class TomorrowIoProvider(HttpWeatherProvider):
    provider_key = "tomorrow_io"
    #: 운영 key가 없어 실제 응답 표본이 없다 — 필드 표는 공식 문서 기준이라 경고만 한다.
    schema_verified = False
    default_base_url = "https://api.tomorrow.io/v4"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "tomorrow_io_realtime")
        path = "weather/forecast" if dataset.endswith("forecast") else "weather/realtime"
        params = {"location": f"{location.latitude},{location.longitude}", "timesteps": "1h"}
        payload, metadata = self._request(
            path, params=params, headers={"apikey": self._require_key()}
        )
        if not isinstance(payload, Mapping):
            raise ProviderError("Tomorrow.io 응답이 object가 아닙니다.", code="schema")
        forecast = dataset.endswith("forecast")
        self._check_drift(
            dataset,
            metadata,
            [payload],
            {"timelines": ("timelines",)} if forecast else {"data.values": ("data.values",)},
        )
        timelines = payload.get("timelines")
        if isinstance(timelines, Mapping):
            rows = [
                row
                for timeline in timelines.values()
                if isinstance(timeline, list)
                for row in timeline
                if isinstance(row, Mapping)
            ]
        else:
            rows = [payload.get("data", payload)]
        self._check_drift(dataset, metadata, rows, {TIME: ("time", "startTime")})
        values_maps = [
            row.get("values", row) for row in rows if isinstance(row.get("values", row), Mapping)
        ]
        self._check_drift(
            dataset,
            metadata,
            values_maps,
            _field_spec(TOMORROW_IO_FIELDS),
            optional=() if forecast else TOMORROW_IO_REALTIME_OPTIONAL,
        )
        values = []
        for row in rows:
            values_map = row.get("values", row)
            if not isinstance(values_map, Mapping):
                continue
            target = parse_datetime(
                row.get("time") or row.get("startTime") or values_map.get("time"), tz=UTC
            )
            values.extend(_simple_values(values_map, target=target, fields=TOMORROW_IO_FIELDS))
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=values,
        )


class WeatherbitProvider(HttpWeatherProvider):
    provider_key = "weatherbit"
    #: 운영 key가 없어 실제 응답 표본이 없다 — 필드 표는 공식 문서 기준이라 경고만 한다.
    schema_verified = False
    default_base_url = "https://api.weatherbit.io/v2.0"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "weatherbit_current")
        params = {
            "key": self._require_key(),
            "lat": location.latitude,
            "lon": location.longitude,
            "units": "M",
        }
        if dataset.endswith("forecast"):
            params["hours"] = 48
        payload, metadata = self._request(
            "forecast/hourly" if dataset.endswith("forecast") else "current", params=params
        )
        if not isinstance(payload, Mapping):
            raise ProviderError("Weatherbit 응답이 object가 아닙니다.", code="schema")
        self._check_drift(dataset, metadata, [payload], {"data": ("data",)})
        rows = payload.get("data", [])
        self._check_drift(
            dataset,
            metadata,
            rows,
            _field_spec(WEATHERBIT_FIELDS, TIME=("ts", "ob_time")),
            optional=() if dataset.endswith("forecast") else WEATHERBIT_CURRENT_OPTIONAL,
        )
        values = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            target = parse_datetime(
                row.get("ts") or row.get("ob_time"),
                tz=_tz(payload.get("timezone")),
            )
            values.extend(_simple_values(row, target=target, fields=WEATHERBIT_FIELDS))
        resolved = []
        for row, metric, value, unit, target, source in values:
            if value is None and source == "weather.code":
                value = _nested(row, "weather", "code")
            resolved.append((row, metric, value, unit, target, source))
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=resolved,
        )


class WeatherstackProvider(HttpWeatherProvider):
    provider_key = "weatherstack"
    #: 운영 key가 없어 실제 응답 표본이 없다 — 필드 표는 공식 문서 기준이라 경고만 한다.
    schema_verified = False
    # The API key is sent as a query parameter; never put it on cleartext HTTP.
    default_base_url = "https://api.weatherstack.com"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "weatherstack_current")
        params = {
            "access_key": self._require_key(),
            "query": f"{location.latitude},{location.longitude}",
            "units": "m",
        }
        payload, metadata = self._request("current", params=params)
        if not isinstance(payload, Mapping) or not isinstance(payload.get("current"), Mapping):
            raise ProviderError("Weatherstack current 필드가 없습니다.", code="schema")
        row = payload["current"]
        self._check_drift(
            dataset,
            metadata,
            [row],
            _field_spec(WEATHERSTACK_FIELDS, TIME=("observation_time",)),
        )
        # ``observation_time``("12:14 PM")은 UTC다(공식 문서). 예전에는 지역 시각으로 읽어
        # 한국 위치의 관측 시각이 9시간 이르게 찍혔다.
        try:
            target = _utc_clock(row.get("observation_time"), at=at or datetime.now(UTC))
        except ValueError as exc:
            raise ProviderError(str(exc), code="schema") from exc
        values = _simple_values(row, target=target, fields=WEATHERSTACK_FIELDS)
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=[row],
            values=values,
        )


class AccuWeatherProvider(HttpWeatherProvider):
    provider_key = "accuweather"
    #: 운영 key가 없어 실제 응답 표본이 없다 — 필드 표는 공식 문서 기준이라 경고만 한다.
    schema_verified = False
    default_base_url = "https://dataservice.accuweather.com"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "accuweather_current")
        key = self._require_key()
        configured = location.provider_metadata.get(
            "accuweather_location_key"
        ) or location.provider_metadata.get("location_key")
        if not configured:
            lookup, lookup_meta = self._request(
                "locations/v1/cities/geoposition/search",
                params={"apikey": key, "q": f"{location.latitude},{location.longitude}"},
            )
            if not isinstance(lookup, Mapping) or not lookup.get("Key"):
                raise ProviderError("AccuWeather location key를 찾지 못했습니다.", code="schema")
            configured = lookup["Key"]
        forecast = dataset.endswith("forecast")
        if forecast:
            # 체감온도·바람·습도·강수량은 details=true일 때만 온다(공식 문서).
            payload, metadata = self._request(
                f"forecasts/v1/hourly/12hour/{quote(str(configured), safe='')}",
                params={"apikey": key, "details": "true", "metric": "true"},
            )
        else:
            payload, metadata = self._request(
                f"currentconditions/v1/{quote(str(configured), safe='')}",
                params={"apikey": key, "details": "true", "metric": "true"},
            )
        rows = payload if isinstance(payload, list) else [payload]
        self._check_drift(
            dataset,
            metadata,
            rows,
            _field_spec(ACCUWEATHER_FIELDS, TIME=("DateTime", "EpochTime")),
            optional=() if forecast else ACCUWEATHER_CURRENT_OPTIONAL,
        )
        # metric=true가 빠지면 화씨·mph가 와도 키는 같다 — 단위로만 드러난다.
        self._check_units(
            dataset,
            metadata,
            rows,
            ACCUWEATHER_FORECAST_UNITS if forecast else ACCUWEATHER_CURRENT_UNITS,
        )
        values = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            target = parse_datetime(row.get("DateTime") or row.get("EpochTime"), tz=UTC)
            values.extend(_simple_values(row, target=target, fields=ACCUWEATHER_FIELDS))
        resolved = []
        for row, metric, value, unit, target, source in values:
            if value is None:
                current = row
                try:
                    for part in source.split("."):
                        current = current[part]
                    value = current
                except (KeyError, TypeError):
                    value = None
            resolved.append((row, metric, value, unit, target, source))
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload if isinstance(payload, Mapping) else {"items": payload},
            metadata=metadata,
            rows=rows,
            values=resolved,
        )


class WttrInProvider(HttpWeatherProvider):
    provider_key = "wttr_in"
    default_base_url = "https://wttr.in"

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse:
        dataset = self._dataset(dataset_key, "wttr_in_current")
        place = (
            location.provider_metadata.get("wttr_location")
            or f"{location.latitude},{location.longitude}"
        )
        payload, metadata = self._request(
            f"{quote(str(place), safe=',-')}", params={"format": "j1", "m": ""}
        )
        if not isinstance(payload, Mapping):
            raise ProviderError("wttr.in 응답이 object가 아닙니다.", code="schema")
        self._check_drift(
            dataset, metadata, [payload], {"current_condition": ("current_condition.0",)}
        )
        current = payload.get("current_condition", [{}])[0]
        # j1 응답의 ``nearest_area``에는 timezone이 없다(2026-12-02 실측) — 한국 위치는
        # Asia/Seoul 기본값이 맞다. 시간별 예보의 ``time``은 그 지역 시각이다.
        timezone = _tz(_nested(payload, "nearest_area", 0, "timezone", 0, "value"))
        rows = [current] if isinstance(current, Mapping) else []
        values = []
        if isinstance(current, Mapping):
            self._check_drift(
                dataset,
                metadata,
                rows,
                _field_spec(
                    WTTR_IN_CURRENT_FIELDS, TIME=("localObsDateTime", "observation_time")
                ),
            )
            reference = at or datetime.now(UTC)
            if current.get("localObsDateTime"):
                try:
                    target = _local_obs_datetime(current.get("localObsDateTime"), tz=timezone)
                except ValueError as exc:
                    raise ProviderError(
                        "wttr.in localObsDateTime 형식을 읽지 못했습니다.", code="schema"
                    ) from exc
            else:
                # ``observation_time``("10:57 AM")은 UTC다(2026-12-02 실측: 11:17Z에
                # "10:57 AM"). 예전에는 지역 시각으로 읽어 9시간 이르게 찍혔다.
                try:
                    target = _utc_clock(current.get("observation_time"), at=reference)
                except ValueError as exc:
                    raise ProviderError(str(exc), code="schema") from exc
            values.extend(_simple_values(current, target=target, fields=WTTR_IN_CURRENT_FIELDS))
        if dataset.endswith("forecast"):
            self._check_drift(dataset, metadata, [payload], {"weather": ("weather",)})
            days = [day for day in payload.get("weather", []) if isinstance(day, Mapping)]
            self._check_drift(
                dataset, metadata, days, {"date": ("date",), "hourly": ("hourly",)}
            )
            hourly_rows: list[Mapping[str, Any]] = []
            for day in days:
                date_text = day.get("date")
                for hour in day.get("hourly", []):
                    if not isinstance(hour, Mapping):
                        continue
                    row = {**hour, "date": date_text}
                    hourly_rows.append(row)
                    target = parse_datetime(
                        f"{date_text} {int(hour.get('time', 0)):04d}", tz=timezone
                    )
                    values.extend(
                        _simple_values(row, target=target, fields=WTTR_IN_HOURLY_FIELDS)
                    )
            self._check_drift(
                dataset,
                metadata,
                hourly_rows,
                _field_spec(WTTR_IN_HOURLY_FIELDS, TIME=("time",)),
            )
            rows.extend(hourly_rows)
        return self._finish(
            location,
            dataset_key=dataset,
            payload=payload,
            metadata=metadata,
            rows=rows,
            values=values,
        )


PROVIDER_ADAPTERS: dict[str, type[HttpWeatherProvider]] = {
    "weatherapi": WeatherApiProvider,
    "openweathermap": OpenWeatherMapProvider,
    "open_meteo": OpenMeteoProvider,
    "visual_crossing": VisualCrossingProvider,
    "tomorrow_io": TomorrowIoProvider,
    "weatherbit": WeatherbitProvider,
    "weatherstack": WeatherstackProvider,
    "accuweather": AccuWeatherProvider,
    "wttr_in": WttrInProvider,
}

# ``*Adapter`` aliases keep the boundary obvious to callers that use the
# adapter terminology while the longer provider names remain discoverable.
WeatherApiAdapter = WeatherApiProvider
OpenWeatherMapAdapter = OpenWeatherMapProvider
OpenMeteoAdapter = OpenMeteoProvider
VisualCrossingAdapter = VisualCrossingProvider
TomorrowIoAdapter = TomorrowIoProvider
WeatherbitAdapter = WeatherbitProvider
WeatherstackAdapter = WeatherstackProvider
AccuWeatherAdapter = AccuWeatherProvider
WttrInAdapter = WttrInProvider
WeatherAPIAdapter = WeatherApiProvider
TomorrowIOAdapter = TomorrowIoProvider


def create_provider(provider_key: str, **kwargs: Any) -> WeatherProvider:
    try:
        cls = PROVIDER_ADAPTERS[provider_key]
    except KeyError as exc:
        raise ValueError(f"지원하지 않는 external provider: {provider_key}") from exc
    return cls(**kwargs)
