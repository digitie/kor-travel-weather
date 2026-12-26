"""지도 마커가 상세 상태에서 고르는 행과 DB로 돌아가는 조건."""

from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest

from kortravelweather.detail_markers import MARKER_METRICS, marker_datasets, summarize_markers
from kortravelweather.detail_store import DatasetRead, GenerationMeta
from kortravelweather.models import KST, WeatherKind
from kortravelweather.repository import _MARKER_METRIC_KEYS

NOW = datetime(2026, 12, 26, 14, 20, tzinfo=KST)
HOUR = NOW.replace(minute=0)
KMA = "python-kma-api"
ALL = list(WeatherKind)


def _meta(name, *, checked=timedelta(), max_age=None, count=1):
    return GenerationMeta(
        generation="g", dataset=name, count=count, digest="d", bytes=1, loaded_at=NOW,
        checked_at=NOW - checked, source_collected_at=NOW, source_status="ok",
        max_age_seconds=max_age,
    )


def _current(*rows):
    return json.dumps({"location_id": "a", "observations": [
        {"provider": provider, "metric_key": metric, "value": value, "unit": None,
         "target_at": (NOW - age).isoformat(), "known_at": (NOW - age).isoformat(),
         "forecast_style": style}
        for provider, metric, value, age, style in rows
    ]}).encode()


def _forecast(metrics, *, start=HOUR, known=NOW, provider=KMA):
    count = len(next(iter(metrics.values())))
    return json.dumps({"location_id": "a", "forecast_style": "short", "groups": [{
        "provider": provider, "known_at": known.isoformat(), "published_at": known.isoformat(),
        "target_at": [(start + timedelta(hours=i)).isoformat() for i in range(count)],
        "metrics": metrics,
    }]}).encode()


FRESH = _current((KMA, "T1H", 3.5, timedelta(minutes=20), "nowcast"))


def _reads(**overrides):
    values = {
        "current": FRESH, "forecast_ultra_short": None,
        "forecast_short": _forecast({"TMP": [4.0, 5.0], "SKY": [1.0, 3.0]}),
        "forecast_mid": None, "forecast_external": None,
    }
    values.update({k: v for k, v in overrides.items() if not isinstance(v, DatasetRead)})
    reads = {name: DatasetRead(name, "ok", _meta(name), [raw]) for name, raw in values.items()}
    reads.update({k: v for k, v in overrides.items() if isinstance(v, DatasetRead)})
    return reads


def _run(reads, *, kinds=ALL, providers=None):
    return summarize_markers(["a"], reads, kinds=kinds, providers=providers, now=NOW)


def test_metric_list_follows_the_database_projection():
    assert set(_MARKER_METRIC_KEYS) == MARKER_METRICS


def test_picks_the_latest_observation_and_the_nearest_forecast():
    result = _run(_reads(
        current=_current(
            (KMA, "T1H", 3.5, timedelta(minutes=20), "nowcast"),
            ("krex", "T1H", 9.0, timedelta(minutes=80), "observed"),
            (KMA, "REH", 50.0, timedelta(minutes=20), "nowcast"),
        ),
        # 지난 시간의 예보와 빈 값은 고르지 않는다.
        forecast_short=_forecast(
            {"TMP": [1.0, 4.0, 5.0], "SKY": [1.0, None, 3.0]}, start=HOUR - timedelta(hours=1),
        ),
    ))
    assert [(p.metric_key, p.value, p.target_at) for p in result.current["a"]] == [
        ("T1H", 3.5, NOW - timedelta(minutes=20)),
    ]
    assert [(p.metric_key, p.value, p.target_at) for p in result.forecast["a"]] == [
        ("SKY", 3.0, HOUR + timedelta(hours=1)), ("TMP", 4.0, HOUR),
    ]
    assert result.current_missing == result.forecast_missing == []


def test_same_hour_prefers_the_later_forecast():
    result = _run(_reads(
        forecast_ultra_short=_forecast({"SKY": [4.0]}, known=NOW),
        forecast_short=_forecast({"SKY": [1.0]}, known=NOW - timedelta(hours=2)),
    ))
    assert [p.value for p in result.forecast["a"]] == [4.0]


@pytest.mark.parametrize("current", [
    DatasetRead("current", "not_loaded", None, [None]),
    DatasetRead("current", "unavailable", None, [None]),
    DatasetRead("current", "ok", _meta("current", checked=timedelta(hours=4)), [FRESH]),
    DatasetRead("current", "ok", _meta("current", max_age=600), [FRESH]),
    None,
    b"{broken",
    b'{"observations": [{}]}',
    _current((KMA, "T1H", 3.5, timedelta(hours=4), "nowcast")),
    # 한 지표만 늦어도 옛 값을 지금 값으로 보이지 않는다.
    _current((KMA, "T1H", 3.5, timedelta(minutes=20), "nowcast"),
             (KMA, "PTY", 1.0, timedelta(hours=4), "nowcast")),
])
def test_old_missing_or_broken_observations_go_to_the_database(current):
    result = _run(_reads(current=current))
    assert result.current == {} and result.current_missing == ["a"]
    assert "a" in result.forecast and result.forecast_missing == []


@pytest.mark.parametrize("short", [
    DatasetRead("forecast_short", "not_loaded", None, [None]),
    DatasetRead("forecast_short", "ok", _meta("forecast_short", checked=timedelta(hours=4)),
                [_forecast({"TMP": [4.0]})]),
    None,
    b"{broken",
    _forecast({"TMP": [4.0, 5.0]}, start=HOUR - timedelta(hours=2)),
])
def test_missing_or_past_forecasts_go_to_the_database(short):
    result = _run(_reads(forecast_short=short))
    assert result.forecast == {} and result.forecast_missing == ["a"]
    assert "a" in result.current and result.current_missing == []


def test_nothing_read_sends_every_location_to_the_database():
    result = summarize_markers(["a", "b"], {}, kinds=ALL, providers=None, now=NOW)
    assert result.current_missing == result.forecast_missing == ["a", "b"]


def test_kind_and_provider_filters():
    assert [d.name for d in marker_datasets(["alert"])] == []
    assert [d.name for d in marker_datasets(["observed"])] == ["current"]
    assert [d.name for d in marker_datasets(["short"])] == ["forecast_short", "forecast_external"]
    # 고르지 않은 묶음은 DB에서도 읽지 않는다.
    only = _run(_reads(), kinds=["nowcast"])
    assert "a" in only.current and only.forecast_missing == [] and only.forecast == {}
    # 실황 행만 있는 위치에 관측만 물으면 DB가 답한다.
    assert _run(_reads(), kinds=["observed"]).current_missing == ["a"]
    other = _run(_reads(), providers=["krex"])
    assert other.current_missing == other.forecast_missing == ["a"]


def test_external_forecasts_are_not_mixed_into_a_partial_kind():
    external = _forecast({"TMP": [9.0]}, provider="openweathermap")
    assert _run(_reads(forecast_external=external), kinds=["short"]).forecast_missing == ["a"]
    assert _run(_reads(forecast_external=external)).forecast_missing == []
    empty = DatasetRead("forecast_external", "ok", _meta("forecast_external", count=0), [None])
    assert _run(_reads(forecast_external=empty), kinds=["short"]).forecast_missing == []
