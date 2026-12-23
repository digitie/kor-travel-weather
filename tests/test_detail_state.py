"""ADR-107 상세 상태 값 모델·읽는 시각 규칙·DB 경로 변환(순수 함수)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from kortravelweather.detail_fallback import current_states, daily_states, forecast_states
from kortravelweather.detail_state import (
    DAILY_SLOT_HOURS,
    KST,
    CurrentGrouper,
    DailyGrouper,
    DetailDailySlot,
    DetailForecastGroup,
    ForecastGrouper,
    future_groups,
    location_state,
    usable_daily_slots,
)
from kortravelweather.export_daily import SLOTS
from kortravelweather.models import ForecastStyle, WeatherValue
from kortravelweather.settings import WeatherSettings


def test_slot_hours_match_the_export_summary_definition():
    assert DAILY_SLOT_HOURS == SLOTS


def _group(targets, values):
    return DetailForecastGroup(
        provider="python-kma-api", known_at=targets[0], published_at=targets[0],
        target_at=targets, metrics={"TMP": values},
    )


def test_future_groups_trims_past_and_after_until_and_drops_empty_groups():
    now = datetime(2026, 12, 2, 12, tzinfo=UTC)
    targets = [now - timedelta(hours=1), now, now + timedelta(hours=1), now + timedelta(hours=2)]
    kept = future_groups([_group(targets, [1, 2, 3, 4])], now, until=now + timedelta(hours=1))
    assert kept[0].target_at == targets[1:3] and kept[0].metrics == {"TMP": [2, 3]}
    assert future_groups([_group(targets[:1], [1])], now) == []


def _slot(day, slot, *, temp=10.0, samples=6, partial=False):
    return DetailDailySlot(
        date=day, slot=slot, temp_min=temp, temp_max=temp + 5, temp_avg=temp + 2,
        humidity_avg=50.0, sample_count=samples,
        source_providers=["python-kma-api"] if samples else [], partial=partial,
    )


def test_usable_daily_slots_recomputes_partial_and_compares_only_finished_slots():
    today = date(2026, 12, 2)
    # 12:30 KST: 오늘 아침(05~11)은 끝났고 점심(11~17)은 진행 중이다.
    now = datetime(2026, 12, 2, 12, 30, tzinfo=KST)
    slots = [
        _slot(today - timedelta(days=1), "morning", temp=8.0),
        _slot(today - timedelta(days=1), "noon", temp=9.0),
        _slot(today, "morning", temp=10.0),
        _slot(today, "noon", temp=11.0),
    ]
    out = {(s.date, s.slot): s for s in usable_daily_slots(slots, now, days=2)}
    assert out[(today, "morning")].partial is False
    assert out[(today, "morning")].vs_previous_day.temp_min_delta == 2.0
    # 진행 중 구간은 writer가 끝난 값으로 줬어도 partial이고 전날 비교를 내지 않는다.
    assert out[(today, "noon")].partial is True
    assert out[(today, "noon")].vs_previous_day is None
    # 창 밖(사흘 전)은 빼고, 값 없는 구간만 있으면 "데이터 없음"이다.
    assert usable_daily_slots([_slot(today, "morning", samples=0)], now) == []


def test_export_groupers_keep_the_first_row_per_identity():
    at = datetime(2026, 12, 2, 3, tzinfo=UTC).isoformat()
    current = CurrentGrouper()
    row = {"location_id": "a", "provider": "p", "metric_key": "T1H", "value": 1.5,
           "unit": "deg_c", "target_at": at, "known_at": at, "forecast_style": "observed"}
    current.add(row)
    current.add({**row, "value": 9.9})
    assert current.duplicates == 1
    assert current.states()["a"].observations[0].value == 1.5
    forecast = ForecastGrouper("short")
    forecast.add({"location_id": "a", "provider": "p", "known_at": at, "published_at": at,
                  "target_at": [at], "metrics": {"TMP": [3.0]}})
    assert forecast.states()["a"].forecast_style == "short"
    daily = DailyGrouper()
    daily.add({"location_id": "a", "date": "2026-12-02", "slot": "noon", "temp_min": 1.0,
               "temp_max": 2.0, "temp_avg": 1.5, "humidity_avg": None, "precip_sum_mm": None,
               "precip_occurred": None, "sky_code": None, "wind_speed_avg": None,
               "sample_count": 2, "source_providers": ["python-kma-api"], "partial": True})
    daily.add({"location_id": "a", "date": "2026-12-02", "slot": "morning",
               "sample_count": 0, "source_providers": [], "partial": False})
    assert [s.slot for s in daily.states()["a"].slots] == ["morning", "noon"]
    location = location_state({"location_id": "x", "name": " ", "latitude": 37.5,
                               "longitude": 127.0, "legal_dong_code": "1111010100",
                               "sido_name": "서울특별시", "sigungu_name": "종로구"})
    assert location.name == "x" and location.coord.lon == 127.0
    assert location.address.bjd_code == "1111010100"


def _value(**overrides):
    at = datetime(2026, 12, 2, 3, tzinfo=UTC)
    base = dict(
        location_id="a", provider="python-kma-api", dataset_key="kma_ultra_short_nowcast",
        weather_domain="weather", forecast_style=ForecastStyle.NOWCAST, metric_key="T1H",
        value_number=Decimal("18.4"), unit="deg_c", target_at=at, known_at=at,
        source_record_key="r1",
    )
    base.update(overrides)
    return WeatherValue(**base)


def test_database_current_keeps_latest_per_metric_and_only_export_sources():
    early = datetime(2026, 12, 2, 2, tzinfo=UTC)
    rows = [
        _value(),
        _value(target_at=early, value_number=Decimal("1")),
        # export W2 범위 밖 dataset(예보)과 특보는 관측이 아니다.
        _value(dataset_key="kma_ultra_short_forecast", forecast_style=ForecastStyle.ULTRA_SHORT),
        _value(dataset_key="kma_weather_alert", metric_key="ALERT", value_number=None,
               value_text="호우주의보"),
    ]
    state = current_states({"a": rows})["a"]
    assert [(o.metric_key, o.value) for o in state.observations] == [("T1H", 18.4)]


def test_database_forecasts_group_by_style_and_provider():
    at = datetime(2026, 12, 2, 3, tzinfo=UTC)
    later = at + timedelta(hours=1)
    rows = [
        _value(dataset_key="kma_short_forecast", forecast_style=ForecastStyle.SHORT,
               metric_key="TMP", target_at=at, issued_at=at - timedelta(hours=2)),
        _value(dataset_key="kma_short_forecast", forecast_style=ForecastStyle.SHORT,
               metric_key="POP", target_at=later, value_number=Decimal("30"),
               issued_at=at - timedelta(hours=1)),
        _value(provider="open_meteo", dataset_key="open_meteo_forecast",
               forecast_style=ForecastStyle.SHORT, metric_key="TEMP", target_at=later),
        # export 범위 밖 dataset은 빼고 넣지 않는다.
        _value(provider="open_meteo", dataset_key="open_meteo_current",
               forecast_style=ForecastStyle.SHORT, metric_key="TEMP", target_at=later),
    ]
    states = forecast_states({"a": rows})
    short = states["short"]["a"].groups[0]
    assert short.target_at == [at, later]
    assert short.metrics == {"POP": [None, 30.0], "TMP": [18.4, None]}
    assert short.published_at == at - timedelta(hours=1)
    external = states["external"]["a"].groups
    assert [(g.provider, g.target_at) for g in external] == [("open_meteo", [later])]


def test_database_daily_fills_every_slot_and_skips_locations_without_rows():
    now = datetime(2026, 12, 2, 12, tzinfo=KST)
    stored = {
        "location_id": "a", "date": "2026-12-02", "slot": "morning", "temp_min": 1.0,
        "temp_max": 3.0, "temp_avg": 2.0, "humidity_avg": 40.0, "precip_sum_mm": None,
        "precip_occurred": None, "sky_code": 1, "wind_speed_avg": 1.0, "sample_count": 6,
        "source_providers": ["python-kma-api"], "partial": False,
    }
    states = daily_states([("a", date(2026, 12, 2), "morning", stored)], ["a", "b"], days=2,
                          now=now)
    assert set(states) == {"a"}
    slots = states["a"].slots
    assert len(slots) == 6 and slots[3].slot == "morning" and slots[3].sample_count == 6
    assert slots[0].sample_count == 0


def test_service_read_key_rules():
    def key(environment="production", **values):
        return WeatherSettings(environment=environment, **values).service_read_key()

    assert key("development").configured is False
    good, other = "r1" * 16, "n2" * 16
    for current, following in (("tiny1", None), (good, "tiny1"), ("changeme" * 4, None)):
        with pytest.raises(RuntimeError, match="SERVICE_READ_TOKEN") as error:
            key(service_read_token=current, service_read_token_next=following)
        assert current not in str(error.value)
    # 지금 키와 다음 키 모두 admin·metrics token과 달라야 한다.
    for values in (
        {"service_read_token": good, "admin_token": good},
        {"service_read_token": good, "service_read_token_next": other, "metrics_token": other},
    ):
        with pytest.raises(RuntimeError, match="다른 값"):
            key(**values)
    both = key(service_read_token=good, service_read_token_next=other, admin_token="a" * 32)
    assert len(both.sha256) == 2
    # 교체를 끝내고 다음 키를 비우지 않아도 뜬다.
    assert len(key(service_read_token=good, service_read_token_next=good).sha256) == 1


def test_database_path_uses_the_same_provider_scope_as_the_export_selection():
    from kortravelweather.detail_fallback import current_sources, forecast_sources
    from kortravelweather.export_source_registry import select_export_sources

    enabled = ["python-kma-api", "open_meteo"]
    current = select_export_sources(enabled, resource="current")
    assert current_sources(enabled) == set(current.expected)
    for style in ("ultra_short", "short", "mid", "external"):
        selection = select_export_sources(enabled, resource="forecasts", style=style)
        assert {k for k, s in forecast_sources(enabled).items() if s == style} == set(
            selection.expected,
        )
    at = datetime(2026, 12, 2, 3, tzinfo=UTC)
    rows = [
        _value(),
        _value(provider="open_meteo", dataset_key="open_meteo_forecast",
               forecast_style=ForecastStyle.SHORT, metric_key="TEMP", target_at=at),
    ]
    assert current_states({"a": rows}, enabled=["open_meteo"]) == {}
    assert forecast_states({"a": rows}, enabled=["python-kma-api"]) == {}
    assert set(forecast_states({"a": rows}, enabled=["open_meteo"])) == {"external"}
