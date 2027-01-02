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
    location_bjd_code,
    match_region,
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


def test_rows_are_grouped_by_region_and_outdated_rows_are_dropped():
    result = wildfire.wildfire_regions(
        parsed(*reversed(YEONGWOL), YEONGWOL[0], SUWON, ULLEUNG_OLD), now=NOW
    )
    assert [region.sigungu_code for region in result.regions] == ["41110", "51750"]
    yeongwol = result.regions[1]
    assert (yeongwol.sigungu_name, yeongwol.sido_name) == ("영월군", "강원특별자치도")
    assert [entry["target_at"][:13] for entry in yeongwol.forecasts] == [
        "2027-01-02T08", "2027-01-02T12", "2027-01-02T15",
    ]
    assert result.analysis_at == datetime(2027, 1, 2, 8, tzinfo=KST)
    assert (result.rows_outdated, result.regions_outdated) == (1, ["47940"])


@pytest.mark.parametrize("bad", [
    {"meanavg": None}, {"d1": 140}, {"sigucode": "", "regioncode": ""}, {"analdate": "?"},
])
def test_a_row_that_breaks_the_format_rejects_the_whole_response(bad):
    with pytest.raises(wildfire.WildfireResponseError):
        wildfire.wildfire_regions(parsed(SUWON, {**YEONGWOL[0], **bad}), now=NOW)


def test_different_values_for_the_same_time_and_only_old_rows_are_rejected():
    with pytest.raises(wildfire.WildfireResponseError):
        wildfire.wildfire_regions(parsed(SUWON, {**SUWON, "meanavg": 99}), now=NOW)
    with pytest.raises(wildfire.WildfireNothingCurrent):
        wildfire.wildfire_regions(parsed(ULLEUNG_OLD), now=NOW)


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
    assert match_region(code, {"48120": "창원시", "43740": "영동군"}) == expected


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


def _locate(repo, location_id, code, *, longitude=128.46):
    repo.upsert_location(WeatherLocation(
        location_id=location_id, name=location_id, latitude=37.18, longitude=128.46,
    ))
    with repo.engine.begin() as connection:
        connection.execute(insert(Base.metadata.tables["reverse_address_entries"]).values(
            provider_id=VworldKakaoAddressResolver.provider_id, target_key=location_id,
            coordinate_key=AddressTarget(location_id, longitude, 37.18).coordinate_key,
            longitude=longitude, latitude=37.18, checked_at=kst_now(), failures=0, status="ok",
            payload={"address": {"legal_dong_code": code}},
        ))


def test_collection_replaces_regions_and_keeps_one_it_did_not_receive(repo, monkeypatch):
    now = kst_now().replace(minute=0, second=0, microsecond=0)
    yeongwol = [
        raw(51750, "영월군", "강원특별자치도", _stamp(now - timedelta(hours=1))),
        raw(51750, "영월군", "강원특별자치도", _stamp(now + timedelta(hours=3)),
            shares=(40, 40, 20, 0)),
    ]
    suwon = raw(41110, "수원시", "경기도", _stamp(now - timedelta(hours=1)))
    _locate(repo, "matched", "5175025021")
    _locate(repo, "moved", "5175025021", longitude=127.0)
    _locate(repo, "elsewhere", "1111010100")

    result = _collect(repo, monkeypatch, *yeongwol, suwon, ULLEUNG_OLD)
    assert (result["values_loaded"], result["regions_loaded"]) == (3, 2)
    assert result["regions_outdated"] == "47940"
    assert result["locations_matched"] == 1
    assert result["locations_without_address_code"] == 1
    assert result["locations_without_region"] == 1
    assert location_bjd_code(repo, "moved") == (True, None)
    assert location_bjd_code(repo, "nowhere") == (False, None)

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
