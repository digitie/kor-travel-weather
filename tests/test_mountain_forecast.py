"""산악예보(15139481)의 수집, 저장, 읽기. 실제 응답은 아직 없어 명세서의 예시 모양을 쓴다."""

import json
from datetime import datetime, timedelta

import pytest
from kma import MOUNTAIN_FORECAST_POINTS
from kma.exceptions import KmaAuthError, KmaServerError
from kma.mountain import parse_mountain_forecast
from kortravelweather_dagster import definitions, regional_sources
from sqlalchemy import func, select

from kortravelweather.area_forecast_store import list_mountain_forecasts, read_mountain_forecast
from kortravelweather.models import KST, kst_now
from kortravelweather.providers import kma_mountain as mountain
from kortravelweather.repository import (
    MountainForecastRow,
    SourceRecordRow,
    SyncRunRow,
    WeatherLocationRow,
    WeatherRepository,
)
from kortravelweather.settings import WeatherSettings

NOW = datetime(2026, 8, 24, 17, 56, tzinfo=KST)


def rows(base, *entries):
    return [
        {
            "baseDate": base.strftime("%Y%m%d"), "bastTime": base.strftime("%H%M"),
            "category": category, "fcstBase": at.strftime("%Y%m%d"),
            "fcstTime": at.strftime("%H%M"), "fcstValue": value, "nx": 79, "ny": 123,
            "lat": "37.365167", "lon": "128.055611", "alt": "1288", "stn_nm": "치악산(정상)",
        }
        for category, at, value in entries
    ]


def hourly(base):
    first, late = base + timedelta(hours=1), base + timedelta(hours=4)
    return rows(
        base,
        ("TMP", first, "21"), ("TMP", late, "18"), ("PCP", first, "1.0mm 미만"),
        ("PCP", late, "2"), ("WSD", first, "3.4"), ("WSD", late, "1.0"), ("SKY", first, "3"),
        ("SRE", first, "0558"),
    )


class Hub:
    """지점번호와 발표 시각으로 답하는 가짜 API허브."""

    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def __call__(self, *_, **__):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def mountain_forecast(self, number, *, base_date, base_time):
        self.calls.append((number, base_date, base_time))
        base = datetime.strptime(base_date + base_time, "%Y%m%d%H%M").replace(tzinfo=KST)
        return parse_mountain_forecast(self.answer(number, base), mountain_num=number)


def fetch(monkeypatch, answer, now=NOW):
    hub = Hub(answer)
    monkeypatch.setattr(mountain, "ApiHubClient", hub)
    return hub, lambda: mountain.fetch_mountain_forecasts(
        api_key="k", timeout=1, retries=0, now=now
    )


def test_every_point_is_read_from_a_settled_announcement(monkeypatch):
    hub, run = fetch(monkeypatch, lambda _, base: hourly(base))
    result = run()
    assert len(result.forecasts) == result.requests == len(MOUNTAIN_FORECAST_POINTS)
    # 17시 발표는 아직 한 시간이 지나지 않았다.
    assert {call[1:] for call in hub.calls} == {("20260824", "1400")}
    assert not result.failures


def test_an_unpublished_announcement_falls_back_once(monkeypatch):
    hub, run = fetch(monkeypatch, lambda _, base: hourly(base) if base.hour == 11 else [])
    result = run()
    assert [call[2] for call in hub.calls[:3]] == ["1400", "1100", "1100"]
    assert len(result.forecasts) == len(MOUNTAIN_FORECAST_POINTS)


def _raise(exc):
    raise exc


def test_failed_points_are_counted_and_a_dead_source_stops_early(monkeypatch):
    def answer(number, base):
        return hourly(base) if number != 3 else _raise(
            KmaServerError("down", failure_kind="server")
        )

    result = fetch(monkeypatch, answer)[1]()
    assert result.failures == {3: "server"}
    assert len(result.forecasts) == len(MOUNTAIN_FORECAST_POINTS) - 1

    hub, run = fetch(monkeypatch, lambda *_: _raise(KmaServerError("down", failure_kind="server")))
    with pytest.raises(KmaServerError):
        run()
    assert len(hub.calls) == mountain.MAX_CONSECUTIVE_FAILURES
    with pytest.raises(mountain.MountainForecastEmpty):
        fetch(monkeypatch, lambda *_: [])[1]()


def test_an_unapproved_key_is_told_apart_from_a_wrong_key(monkeypatch):
    with pytest.raises(mountain.MountainForecastNotApproved, match="활용신청"):
        fetch(monkeypatch, lambda *_: _raise(KmaAuthError("x", status_code=403)))[1]()
    with pytest.raises(KmaAuthError):
        fetch(monkeypatch, lambda *_: _raise(KmaAuthError("x", status_code=401)))[1]()


def test_strength_codes_never_become_amounts():
    base = datetime(2026, 8, 24, 14, tzinfo=KST)
    first, late = mountain.forecast_hours(
        parse_mountain_forecast(hourly(base), mountain_num=5)
    )
    assert (first["temperature"], first["wind_speed"], first["wind_strength"]) == (21, 3.4, None)
    assert (first["precipitation"], first["sky"]) == ("1.0mm 미만", "구름많음")
    assert (late["wind_speed"], late["wind_strength"]) == (None, "약한 바람")
    assert late["precipitation"] == "보통 비"


def test_source_record_restores_every_row():
    base = datetime(2026, 8, 24, 14, tzinfo=KST)
    items = parse_mountain_forecast(hourly(base), mountain_num=5)
    record = mountain.mountain_source_record(
        mountain.MountainForecast(5, base, items), fetched_at=NOW
    )
    payload = record["payload"]["rows"][0]
    restored = [
        {**payload["common"], **dict(zip(payload["columns"], values, strict=True))}
        for values in zip(*payload["columns"].values(), strict=True)
    ]
    assert restored == [item.raw for item in items]
    json.dumps(record["payload"])


@pytest.fixture
def repo(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    yield repository
    repository.engine.dispose()


SETTINGS = {"environment": "development", "enabled_providers": ["kma-apihub"]}


def _collect(repo, monkeypatch, answer):
    monkeypatch.setattr(mountain, "ApiHubClient", Hub(answer))
    return regional_sources.run_kma_mountain_forecast_sync(
        repository=repo, api_key="k", timeout=1, retries=0, settings=WeatherSettings(**SETTINGS),
    )


def test_collection_stores_points_without_making_locations(repo, monkeypatch):
    result = _collect(repo, monkeypatch, lambda _, base: hourly(base))
    points = len(MOUNTAIN_FORECAST_POINTS)
    assert (result["points_loaded"], result["values_loaded"]) == (points, points * 2)
    with repo._session_factory() as session:
        def count(row):
            return session.scalar(select(func.count()).select_from(row))

        assert (count(MountainForecastRow), count(SourceRecordRow)) == (points, points)
        assert count(WeatherLocationRow) == 0
        assert list(session.scalars(select(SyncRunRow.status))) == ["success"]

    base = datetime.fromisoformat(result["base_at"])
    read = read_mountain_forecast(repo, 5, now=base + timedelta(hours=3))
    assert (read["name"], read["status"], read["base_at"]) == ("치악산(정상)", "known", base)
    # 지난 시각은 주지 않는다.
    assert [hour["target_at"] for hour in read["hours"]] == [base + timedelta(hours=4)]
    assert read_mountain_forecast(repo, 41) is None
    nearest = list_mountain_forecasts(repo, near=(37.3652, 128.0556), limit=2)
    assert nearest[0]["mountain_num"] == 5 and nearest[0]["distance_km"] < 0.1
    assert not nearest[0]["stale"]
    later = kst_now() + timedelta(days=2)
    assert read_mountain_forecast(repo, 5, now=later)["stale"]


def test_waiting_for_approval_is_a_recorded_skip_not_a_failure(
    repo, monkeypatch, weather_test_database_url
):
    from dagster import build_asset_context
    from kortravelweather_dagster.resources import KmaApiHubResource, WeatherRepositoryResource

    monkeypatch.setenv("KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS", "kma-apihub")
    monkeypatch.setattr(
        mountain, "ApiHubClient", Hub(lambda *_: _raise(KmaAuthError("x", status_code=403)))
    )
    recorded = []
    monkeypatch.setattr(
        WeatherRepository, "record_sync_skip", lambda _, *args: recorded.append(args)
    )

    def materialize():
        return definitions.kma_mountain_forecast_sync(build_asset_context(resources={
            "kma_apihub_client": KmaApiHubResource(),
            "weather_repository": WeatherRepositoryResource(
                database_url=weather_test_database_url
            ),
        }))

    monkeypatch.delenv("KOR_TRAVEL_WEATHER_KMA_APIHUB_AUTH_KEY", raising=False)
    assert materialize()["skipped"]
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_KMA_APIHUB_AUTH_KEY", "fixture-key")
    assert materialize()["skipped"]
    assert recorded == [
        ("kma-apihub", ("kma_mountain_forecast",), "credential_missing"),
        ("kma-apihub", ("kma_mountain_forecast",), "application_required"),
    ]
    with repo._session_factory() as session:
        assert session.scalar(select(func.count()).select_from(SyncRunRow)) == 0
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS", "open_meteo")
    assert materialize()["skipped"] and len(recorded) == 2


def test_it_stays_off_until_the_owner_turns_it_on(monkeypatch):
    monkeypatch.delenv("KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS", raising=False)
    assert "kma-apihub" not in WeatherSettings(_env_file=None).enabled_providers
