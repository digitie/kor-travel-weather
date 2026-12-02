"""형식 변경(schema drift)·envelope 예외는 일시 오류가 아니다 — 재시도하지 않는다."""

from __future__ import annotations

import pytest
from kortravelweather_dagster.transient_retry import is_transient_network_error
from krex.exceptions import KrexSchemaDriftError
from krforest.exceptions import ForestParseError, ForestSchemaDriftError


def _forest_drift() -> BaseException:
    return ForestSchemaDriftError(
        "mountain_weather: schema drift", missing_fields={"temperature_2m": ("tm2m",)}
    )


def _forest_envelope() -> BaseException:
    return ForestParseError(
        "krforest mountain_weather envelope: totalCount=40 but page 1 has no items",
        failure_kind="envelope",
    )


def _krex_envelope() -> BaseException:
    return KrexSchemaDriftError(
        "schema drift at /openapi/restinfo/restWeatherList: count=187 but page 1 has no rows",
        endpoint="/openapi/restinfo/restWeatherList",
        missing_fields={"items": ("list",)},
        code="ENVELOPE_DRIFT",
    )


@pytest.mark.parametrize(
    "make", [_forest_drift, _forest_envelope, _krex_envelope],
    ids=["forest-schema-drift", "forest-envelope", "krex-envelope-drift"],
)
def test_library_drift_and_envelope_errors_are_not_transient(make) -> None:
    assert not is_transient_network_error(make())
