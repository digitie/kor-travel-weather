# SPDX-License-Identifier: GPL-3.0-or-later
"""요청 검증에 쓰는 운영 콘솔과 내부 Dagster 출처의 설정 경계."""

import pytest
from pydantic import ValidationError

from kortravelweather.settings import WeatherSettings


def test_weather_ops_origins_normalize_without_changing_http_policy() -> None:
    settings = WeatherSettings(
        environment="development",
        ops_live_allowed_origins=" HTTPS://W.test:443/,https://w.test, ,http://[::1]:8080 ",
        ops_dagster_origin=" HTTP://Dagster-Webserver:14102/ ",
    )
    assert settings.ops_live_allowed_origins == ("https://w.test", "http://[::1]:8080")
    assert settings.ops_dagster_origin == "http://dagster-webserver:14102"


@pytest.mark.parametrize(
    "origin",
    [
        "http://127.1",
        "https://weather.test:0",
        "https://weather.test:",
        "https://weather.test?",
        "https://weather.test\n",
        "http://[::1]suffix",
        "https://user@weather.test",
        "*",
    ],
)
def test_weather_ops_origins_reject_ambiguous_entries(origin: str) -> None:
    with pytest.raises(ValidationError, match="ops live origin"):
        WeatherSettings(
            environment="development", ops_live_allowed_origins=("https://good.test", origin)
        )
    with pytest.raises(ValidationError, match="ops live origin"):
        WeatherSettings(environment="development", ops_dagster_origin=origin)


def test_weather_ops_origins_invalid_prometheus_only_disables_metrics() -> None:
    settings = WeatherSettings(
        environment="development",
        ops_prometheus_url="http://127.1",
        ops_live_allowed_origins="http://console.test:80",
    )
    assert settings.ops_prometheus_url is None
    assert settings.ops_live_allowed_origins == ("http://console.test",)
