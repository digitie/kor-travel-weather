"""산불위험예보(15084817)의 해석, 저장, 시군구 연결.

줄 값은 2027-01-02에 받은 실제 응답에서 옮겼다.
"""

import json
from datetime import datetime, timedelta

import pytest
from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from kortravelweather_dagster import regional_sources
from krforest.parser import parse_wildfire_risk_forecast
from sqlalchemy import insert, select

from kortravelweather.area_forecast_store import (
    match_region,
    match_region_name,
    read_wildfire_risk,
)
from kortravelweather.models import KST, WeatherLocation, kst_now
from kortravelweather.providers import krforest_wildfire as wildfire
from kortravelweather.repository import Base, SyncRunRow, WeatherRepository, WildfireRiskRow
from kortravelweather.settings import WeatherSettings

NOW = datetime(2027, 1, 2, 9, 30, tzinfo=KST)


def raw(code, name, sido, at, mean=18, shares=(100, 0, 0, 0), **changes):
    row = {
        "analdate": at, "area": "112,809", "doname": sido, "maxi": 32, "meanavg": mean,
        "mini": 8, "regioncode": code, "sigucode": code, "sigun": name, "std": 5,
        "upplocalcd": int(str(code)[:2]),
    }
    return {**row, **dict(zip(("d1", "d2", "d3", "d4"), shares, strict=True)), **changes}


YEONGWOL = [
    raw(51750, "영월군", "강원특별자치도", "2027-01-02 08"),
    raw(51750, "영월군", "강원특별자치도", "2027-01-02 12", shares=(40, 40, 20, 0)),
    raw(51750, "영월군", "강원특별자치도", "2027-01-02 15"),
]
SUWON = raw(41110, "수원시", "경기도", "2027-01-02 08", mean=21)
#: 실제 응답에 섞여 온 몇 달 전 줄.
ULLEUNG_OLD = raw(47940, "울릉군", "경상북도", "2026-03-03 18", mean=20)


def parsed(*rows):
    return [parse_wildfire_risk_forecast(row, scope="sigungu") for row in rows]


def country(*times, count=20):
    """정상인 시군구들. 한 곳의 이상이 전국을 어떻게 하는지 보는 바탕이다."""
    return [
        raw(11000 + number, f"시험{number}구", "서울특별시", at)
        for at in times for number in range(count)
    ]


def one(result, code):
    return next(region for region in result.regions if region.sigungu_code == code)


def hours(region):
    return [entry["target_at"][5:13] for entry in region.forecasts]


def test_rows_are_grouped_by_region_and_outdated_rows_are_dropped():
    result = wildfire.wildfire_regions(
        parsed(*reversed(YEONGWOL), YEONGWOL[0], ULLEUNG_OLD), now=NOW
    )
    [yeongwol] = result.regions
    assert (yeongwol.sigungu_name, yeongwol.sido_name) == ("영월군", "강원특별자치도")
    assert hours(yeongwol) == ["01-02T08", "01-02T12", "01-02T15"]
    assert yeongwol.analysis_at == datetime(2027, 1, 2, 8, tzinfo=KST)
    assert (result.rows_outdated, result.regions_outdated) == (1, ["47940"])
    assert (result.regions_rejected, result.rows_conflicting) == ({}, 0)


@pytest.mark.parametrize(("bad", "reason"), [
    ({"meanavg": None}, "빈 값"),
    ({"maxi": 101}, "지수 범위"),
    ({"mini": 19}, "지수 범위"),
    ({"maxi": 17}, "지수 범위"),
    ({"d1": 0}, "등급 비율의 합"),
    ({"d1": 97}, "등급 비율의 합"),
    ({"d1": 120, "d2": -20}, "등급 비율의 합"),
    ({"sigun": ""}, "시군구 이름"),
    ({"sigun": "영동군"}, "시군구 이름"),
    ({"analdate": "?"}, "시각 없음"),
])
def test_a_broken_region_is_left_out_and_the_rest_is_kept(bad, reason):
    times = ("2027-01-02 08", "2027-01-02 12", "2027-01-02 15")
    broken = [YEONGWOL[0], {**YEONGWOL[1], "d1": 100, "d2": 0, "d3": 0, **bad}, YEONGWOL[2]]
    result = wildfire.wildfire_regions(parsed(*country(*times), *broken), now=NOW)
    assert result.regions_rejected == {"51750": reason}
    assert len(result.regions) == 20


def test_shares_may_miss_one_hundred_only_by_rounding():
    rounded = raw(41110, "수원시", "경기도", "2027-01-02 08", shares=(33, 33, 33, 0))
    assert not wildfire.wildfire_regions(parsed(rounded), now=NOW).regions_rejected


def test_what_breaks_the_whole_answer():
    times = ("2027-01-02 08", "2027-01-02 12")
    with pytest.raises(wildfire.WildfireResponseError, match="시군구 코드"):
        wildfire.wildfire_regions(
            parsed(*country(*times), {**SUWON, "sigucode": "", "regioncode": ""}), now=NOW
        )
    # 여러 시군구가 함께 어긋나면 한 곳의 이상이 아니라 형식이 바뀐 것이다.
    good = country(*times)
    broken = [{**row, "d1": 0} if row["sigucode"] < 11003 else row for row in good]
    with pytest.raises(wildfire.WildfireResponseError, match="20곳 가운데 3곳"):
        wildfire.wildfire_regions(parsed(*broken), now=NOW)
    with pytest.raises(wildfire.WildfireNothingCurrent):
        wildfire.wildfire_regions(parsed(ULLEUNG_OLD), now=NOW)


def test_the_riskier_of_two_rows_for_the_same_time_is_kept():
    low = raw(41110, "수원시", "경기도", "2027-01-02 08", mean=20)
    same_mean = {**low, "maxi": 60, "d1": 60, "d2": 40}
    high = {**low, "meanavg": 30}
    for rows, kept in (((low, high), high), ((high, low), high), ((low, same_mean), same_mean)):
        result = wildfire.wildfire_regions(parsed(*rows), now=NOW)
        [entry] = result.regions[0].forecasts
        assert (entry["mean"], entry["maximum"]) == (kept["meanavg"], kept["maxi"])
        assert result.rows_conflicting == 1


def test_a_region_that_lost_a_row_between_pages_is_left_out():
    times = ("2027-01-02 08", "2027-01-02 12", "2027-01-02 15")
    for lost in range(3):
        rows = [row for index, row in enumerate(YEONGWOL) if index != lost]
        result = wildfire.wildfire_regions(
            parsed(*country(*times), *rows, ULLEUNG_OLD), now=NOW
        )
        assert result.regions_rejected == {"51750": "빠진 시각"}
        assert result.regions_outdated == ["47940"]


def test_a_region_updated_earlier_or_later_is_not_a_lost_row():
    at = "2027-01-02 {:02d}".format
    late = [raw(47940, "울릉군", "경상북도", at(hour)) for hour in (8, 12, 15)]
    early = [raw(41110, "수원시", "경기도", at(hour)) for hour in (15, 18, 21)]
    result = wildfire.wildfire_regions(
        parsed(*country(at(12), at(15), at(18)), *late, *early),
        now=datetime(2027, 1, 2, 15, 30, tzinfo=KST),
    )
    assert not result.regions_rejected
    assert one(result, "47940").analysis_at.hour == 8
    assert one(result, "41110").analysis_at.hour == 15


def test_an_old_row_left_beside_a_full_answer_does_not_age_the_analysis():
    times = ("2027-01-02 08", "2027-01-02 12", "2027-01-02 15")
    left = raw(51750, "영월군", "강원특별자치도", "2026-03-03 18")
    result = wildfire.wildfire_regions(
        parsed(*country(*times), *YEONGWOL, left), now=NOW
    )
    yeongwol = one(result, "51750")
    assert yeongwol.analysis_at == datetime(2027, 1, 2, 8, tzinfo=KST)
    assert hours(yeongwol) == ["01-02T08", "01-02T12", "01-02T15"]


def test_source_record_keeps_every_row_as_received():
    record = wildfire.wildfire_source_record(
        wildfire.WildfireFetch(parsed(SUWON, ULLEUNG_OLD), 1), fetched_at=NOW
    )
    payload = record["payload"]["rows"][0]
    restored = [dict(zip(payload["columns"], item, strict=True)) for item in payload["items"]]
    assert restored == [SUWON, ULLEUNG_OLD]
    json.dumps(record["payload"])


@pytest.mark.parametrize(("code", "expected"), [
    ("4111010100", None),  # 예보에 없는 시
    ("48120", ("48120", "exact")),
    ("4812510100", ("48120", "parent_city")),  # 창원시 의창구
    ("43745", None),  # 증평군은 영동군(43740)이 아니다
    ("43740", ("43740", "exact")),
])
def test_region_match_never_borrows_a_neighbour(code, expected):
    names = {"48120": ("경상남도", "창원시"), "43740": ("충청북도", "영동군")}
    assert match_region(code, names) == expected


@pytest.mark.parametrize(("sido", "sigungu", "expected"), [
    ("경상남도", "고성군", ("48820", "exact")),
    ("강원특별자치도", "고성군", ("51820", "exact")),
    ("경기도", "수원시 장안구", ("41110", "parent_city")),
    ("세종특별자치시", None, ("36110", "exact")),
    ("경기", "수원시", None),  # 줄인 이름은 잇지 않는다
    ("전라남도", "고성군", None),
    ("경기도", None, None),
    (None, "수원시", None),
])
def test_region_names_match_only_with_their_province(sido, sigungu, expected):
    assert match_region_name(sido, sigungu, {
        "48820": ("경상남도", "고성군"), "51820": ("강원특별자치도", "고성군"),
        "41110": ("경기도", "수원시"), "36110": ("세종특별자치시", "세종특별자치시"),
    }) == expected


class _Page:
    def __init__(self, items, total, has_next):
        self.items, self.total_count, self.has_next_page = items, total, has_next


def _client(pages):
    class Client:
        def __init__(self, **_):
            self.safety = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return None

        async def wildfire_risk_forecast_sigungu(self, *, page_no, num_of_rows):
            return pages[page_no - 1]

    return Client


def test_fetch_reads_every_page_and_refuses_a_partial_answer(monkeypatch):
    rows = parsed(*YEONGWOL, SUWON)
    monkeypatch.setattr(
        wildfire, "ForestClient", _client([_Page(rows[:2], 4, True), _Page(rows[2:], 4, False)])
    )
    fetched = wildfire.fetch_wildfire_risk(api_key="k")
    assert (len(fetched.rows), fetched.requests) == (4, 2)
    monkeypatch.setattr(
        wildfire, "ForestClient", _client([_Page(rows[:2], 4, True), _Page([], 4, False)])
    )
    with pytest.raises(wildfire.WildfireResponseError):
        wildfire.fetch_wildfire_risk(api_key="k")


@pytest.fixture
def repo(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    yield repository
    repository.engine.dispose()


def _collect(repo, monkeypatch, *rows):
    monkeypatch.setattr(
        regional_sources, "fetch_wildfire_risk",
        lambda **_: wildfire.WildfireFetch(parsed(*rows), 1),
    )
    return regional_sources.run_krforest_wildfire_sync(
        repository=repo, api_key="k",
        settings=WeatherSettings(
            environment="development", enabled_providers=["python-krforest-api"]
        ),
    )


def _stamp(at):
    return at.astimezone(KST).strftime("%Y-%m-%d %H")


def _locate(repo, location_id, code, *, longitude=128.46, region=None):
    repo.upsert_location(WeatherLocation(
        location_id=location_id, name=location_id, latitude=37.18, longitude=128.46,
    ))
    with repo.engine.begin() as connection:
        connection.execute(insert(Base.metadata.tables["reverse_address_entries"]).values(
            provider_id=VworldKakaoAddressResolver.provider_id, target_key=location_id,
            coordinate_key=AddressTarget(location_id, longitude, 37.18).coordinate_key,
            longitude=longitude, latitude=37.18, checked_at=kst_now(), failures=0, status="ok",
            payload={"address": {"legal_dong_code": code}, "region": region or {}},
        ))


def test_collection_replaces_regions_and_keeps_one_it_did_not_receive(repo, monkeypatch):
    now = kst_now().replace(minute=0, second=0, microsecond=0)
    yeongwol = [
        raw(51750, "영월군", "강원특별자치도", _stamp(now - timedelta(hours=1))),
        raw(51750, "영월군", "강원특별자치도", _stamp(now + timedelta(hours=3)),
            shares=(40, 40, 20, 0)),
    ]
    suwon = [
        raw(41110, "수원시", "경기도", _stamp(now + timedelta(hours=hour))) for hour in (-1, 3)
    ]
    _locate(repo, "matched", "5175025021")
    _locate(repo, "moved", "5175025021", longitude=127.0)
    _locate(repo, "elsewhere", "1111010100")
    # 도로명 주소가 있는 위치에는 법정동 코드 대신 7자리 도로명 코드가 들어 있다.
    _locate(repo, "road", "4111012", region={"sido": "강원특별자치도", "sigungu": "영월군"})
    _locate(repo, "road-only", "4111012")

    result = _collect(repo, monkeypatch, *yeongwol, *suwon, ULLEUNG_OLD)
    assert (result["values_loaded"], result["regions_loaded"]) == (4, 2)
    assert result["regions_outdated"] == "47940"
    assert (result["regions_rejected"], result["rows_conflicting"]) == (0, 0)
    assert (result["locations_matched"], result["locations_matched_by_name"]) == (2, 1)
    assert result["locations_without_address"] == 2
    assert result["locations_without_region"] == 1
    for location_id in ("moved", "road-only"):
        assert read_wildfire_risk(repo, location_id=location_id)["status"] == "address_unknown"
    assert read_wildfire_risk(repo, location_id="elsewhere")["status"] == "unknown_region"
    assert read_wildfire_risk(repo, location_id="nowhere") is None
    by_name = read_wildfire_risk(repo, location_id="road")
    assert (by_name["bjd_code"], by_name["region"]["sigungu_code"]) == (None, "51750")

    read = read_wildfire_risk(repo, bjd_code="5175025021")
    assert read["region"]["match"] == "exact" and not read["stale"]
    assert not read["current"]["is_forecast"]
    [ahead] = read["forecast"]
    assert ahead["is_forecast"] and ahead["leading_class"] == "somewhat_high"
    assert read_wildfire_risk(repo, bjd_code="47940")["status"] == "unknown_region"

    # 다음 회차에 빠진 시군구는 이전 값으로 남고, 그 사실은 수집 시각으로 드러난다.
    _collect(repo, monkeypatch, *yeongwol)
    with repo._session_factory() as session:
        times = dict(session.execute(
            select(WildfireRiskRow.sigungu_code, WildfireRiskRow.collected_at)
        ).all())
    assert times["41110"] < times["51750"]
    later = read_wildfire_risk(repo, bjd_code="41110", now=now + timedelta(days=2))
    assert later["stale"] and later["current"] is None and later["forecast"] == []


def _collect_at(repo, monkeypatch, now, *rows):
    monkeypatch.setattr(regional_sources, "kst_now", lambda: now)
    return _collect(repo, monkeypatch, *rows)


def test_one_late_region_does_not_turn_the_others_into_forecasts(repo, monkeypatch):
    """울릉군은 08시 줄에 머물고 수원시는 17시 분석과 20시 예보를 받은 회차."""
    now = datetime(2027, 1, 2, 17, 54, tzinfo=KST)
    _collect_at(
        repo, monkeypatch, now,
        raw(47940, "울릉군", "경상북도", "2027-01-02 08"),
        raw(41110, "수원시", "경기도", "2027-01-02 17"),
        raw(41110, "수원시", "경기도", "2027-01-02 20"),
    )
    suwon = read_wildfire_risk(repo, bjd_code="41110", now=now)
    assert suwon["analysis_at"] == suwon["current"]["target_at"]
    assert suwon["analysis_at"] == datetime(2027, 1, 2, 17, tzinfo=KST)
    assert not suwon["current"]["is_forecast"] and not suwon["stale"]
    assert [entry["is_forecast"] for entry in suwon["forecast"]] == [True]
    ulleung = read_wildfire_risk(repo, bjd_code="47940", now=now)
    assert ulleung["analysis_at"] == datetime(2027, 1, 2, 8, tzinfo=KST)
    # 08시 값은 여섯 시간이 지나 지금 값으로 보이지 않는다.
    assert ulleung["current"] is None and ulleung["forecast"] == []


def test_a_stopped_source_never_presents_an_old_forecast_as_an_analysis(repo, monkeypatch):
    """이틀 전과 같은 응답을 다시 받은 회차. 방금 받았어도 오래된 값이다."""
    rows = [
        raw(51750, "영월군", "강원특별자치도", at)
        for at in ("2027-01-02 08", "2027-01-04 06", "2027-01-04 09", "2027-01-04 12")
    ]
    now = datetime(2027, 1, 4, 9, 30, tzinfo=KST)
    _collect_at(repo, monkeypatch, now, *rows)
    read = read_wildfire_risk(repo, bjd_code="51750", now=now)
    assert read["analysis_at"] == datetime(2027, 1, 2, 8, tzinfo=KST)
    assert read["stale"] and read["collected_at"] == now
    assert read["current"]["target_at"].hour == 9 and read["current"]["is_forecast"]


def test_a_missing_analysis_is_said_to_be_missing(repo, monkeypatch):
    """첫 줄이 아직 오지 않은 시각이면 그것은 예보다."""
    _collect_at(repo, monkeypatch, NOW, *YEONGWOL[1:])
    read = read_wildfire_risk(repo, bjd_code="51750", now=NOW)
    assert (read["status"], read["analysis_at"], read["current"]) == ("known", None, None)
    assert read["stale"] and all(entry["is_forecast"] for entry in read["forecast"])


def test_a_region_left_out_keeps_its_previous_value(repo, monkeypatch):
    times = ("2027-01-02 08", "2027-01-02 12", "2027-01-02 15")
    _collect_at(repo, monkeypatch, NOW, *country(*times), *YEONGWOL)
    result = _collect_at(
        repo, monkeypatch, NOW + timedelta(hours=1), *country(*times), *YEONGWOL[:2]
    )
    assert (result["regions_loaded"], result["regions_rejected"]) == (20, 1)
    assert result["regions_rejected_reasons"] == "51750 빠진 시각"
    kept = read_wildfire_risk(repo, bjd_code="51750", now=NOW)
    assert kept["collected_at"] == NOW and len(kept["forecast"]) == 2


def test_a_rejected_response_leaves_a_failed_run_and_the_stored_value(repo, monkeypatch):
    now = kst_now()
    good = raw(51750, "영월군", "강원특별자치도", _stamp(now))
    _collect(repo, monkeypatch, good)
    with pytest.raises(wildfire.WildfireResponseError):
        _collect(repo, monkeypatch, {**good, "meanavg": None})
    monkeypatch.setattr(
        regional_sources, "publish_wildfire_risk",
        lambda *_, **__: (_ for _ in ()).throw(ValueError("boom")),
    )
    with pytest.raises(ValueError, match="boom"):
        _collect(repo, monkeypatch, good)
    with repo._session_factory() as session:
        statuses = list(session.scalars(
            select(SyncRunRow.status).order_by(SyncRunRow.started_at)
        ))
    assert statuses == ["success", "failed", "failed"]
    assert read_wildfire_risk(repo, bjd_code="51750")["status"] == "known"


def test_empty_table_says_it_was_never_collected(repo):
    assert read_wildfire_risk(repo, bjd_code="51750")["status"] == "not_collected"
