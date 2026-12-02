"""원인 서명(:mod:`kortravelweather.sync_failure`)과 상태 gauge exposition."""

from __future__ import annotations

from krex.exceptions import KrexSchemaDriftError
from krforest.exceptions import ForestParseError, ForestSchemaDriftError

from kortravelweather.metrics import sync_failing_exposition
from kortravelweather.providers import is_schema_drift
from kortravelweather.sync_failure import (
    error_with_signature,
    failure_signature,
    signature_of,
)


def _krex_envelope(count: int) -> KrexSchemaDriftError:
    return KrexSchemaDriftError(
        f"count={count} but page 1 has no rows", endpoint="/x",
        missing_fields={"items": ("list",)}, code="ENVELOPE_DRIFT",
    )


def test_the_signature_ignores_the_message() -> None:
    first = ForestParseError("totalCount=40 page 1", failure_kind="envelope")
    second = ForestParseError("totalCount=41 page 2", failure_kind="envelope")
    assert failure_signature(first) == failure_signature(second) == "ForestParseError:envelope"
    assert failure_signature(_krex_envelope(1)) == "KrexSchemaDriftError:ENVELOPE_DRIFT"
    assert failure_signature(ValueError("x")) == "ValueError"


def test_the_signature_round_trips_through_the_error_text() -> None:
    exc = ForestSchemaDriftError("drift", missing_fields={"t": ("tm2m",)})
    error = error_with_signature(exc, "drift")
    assert error == "[ForestSchemaDriftError:schema_drift] drift"
    assert signature_of(error) == "ForestSchemaDriftError:schema_drift"
    assert signature_of("plain message") is None
    assert signature_of(None) is None


def test_envelope_classification_follows_the_airkorea_rule() -> None:
    """krex envelope는 ``KrexSchemaDriftError``라 형식 변경, krforest envelope는 해석 실패다.

    AirKorea의 envelope 실패(``AirKoreaParseError``)를 형식 변경으로 보지 않는 기존 규칙과 같다.
    """
    assert is_schema_drift(_krex_envelope(1))
    assert not is_schema_drift(ForestParseError("x", failure_kind="envelope"))
    assert is_schema_drift(ForestSchemaDriftError("x", missing_fields={}))


def test_the_state_gauge_holds_one_series_per_dataset_and_cause() -> None:
    exposition = sync_failing_exposition([
        ("python-krforest-api", "krforest_mountain_weather", "failed",
         "[ForestParseError:envelope] totalCount=40"),
        ("python-krex-api", "krex_restarea_weather", "success", None),
        ("python-kma-api", "kma_ultra_short_nowcast", "partial", "x"),
        ("python-airkorea-api", "airkorea_realtime_measurement", "failed", "legacy text"),
    ]).decode()
    assert (
        'ktw_sync_failing{cause="ForestParseError:envelope",dataset="krforest_mountain_weather",'
        'provider="python-krforest-api"} 1.0' in exposition
    )
    assert (
        'ktw_sync_failing{cause="none",dataset="krex_restarea_weather",'
        'provider="python-krex-api"} 0.0' in exposition
    )
    assert 'cause="partial"' in exposition
    assert 'cause="unclassified"' in exposition
    assert "ktw_sync_state_pairs 4.0" in exposition
