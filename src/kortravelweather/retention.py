"""KMA 단기예보의 대상시각 보존 판정(ADR-105, ADR-110).

단기예보 fact는 다른 fact처럼 ``known_at`` 일자 partition과 함께 사라진다(ADR-110). 여기 남은 것은
"아직 지나지 않은 예보"의 판정이다.

- 수집은 이미 지난 예보를 저장하지 않는다(``expired_short_forecast``).
- 잊힌 수신 시각 때문에 미래 예보를 버리지 않는다(``retained_short_forecast``).
- 야간 partition 정리는 보존 대상이 남은 날을 떼지 않는다(``ShortForecastPartitionRetained``).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from .models import WeatherValue

SHORT_FORECAST_HOURS = 6
SHORT_FORECAST_PREDICATE = (
    "provider = 'python-kma-api' AND dataset_key = 'kma_short_forecast' "
    "AND weather_domain = 'kma_short_forecast' AND forecast_style = 'short' "
    "AND valid_at IS NOT NULL"
)


class ShortForecastPartitionRetained(RuntimeError):
    """지난 known_at partition에도 보존할 단기예보가 있어 DDL을 보류한다."""


def short_forecast_cutoff(now: datetime) -> datetime:
    """현재시각은 한 batch에 한 번만 받고 UTC의 엄격한6시간 경계를 계산한다."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("보존 기준시각은 timezone-aware여야 합니다.")
    return now.astimezone(UTC) - timedelta(hours=SHORT_FORECAST_HOURS)


def _short_forecast(value: WeatherValue) -> bool:
    return (
        value.provider == "python-kma-api"
        and value.dataset_key == "kma_short_forecast"
        and value.weather_domain == "kma_short_forecast"
        and value.forecast_style.value == "short"
    )


def expired_short_forecast(value: WeatherValue, cutoff: datetime) -> bool:
    """정확한 KMA 단기예보만 검사하며 미래/NULL·다른 원천은 보존한다."""
    return _short_forecast(value) and value.valid_at is not None and value.valid_at < cutoff


def retained_short_forecast(value: WeatherValue, cutoff: datetime) -> bool:
    """최근6시간과 미래 대상시각은 잊힌 수신 clock 때문에 제외하지 않는다."""
    return _short_forecast(value) and value.valid_at is not None and value.valid_at >= cutoff
