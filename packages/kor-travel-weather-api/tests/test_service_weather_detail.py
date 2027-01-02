"""ADR-107 ``/v1/service/weather/*`` — 읽기 token, Valkey 세대 읽기, DB 경로, writer 왕복.

Valkey 시험은 ``KOR_TRAVEL_WEATHER_TEST_VALKEY_URL``(시험 전용 DB, 시험이 비운다)이 있을 때만 돈다.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from kortravelweather_api.app import create_app
from redis import Redis
from test_frozen_service_exports import _collect, _collect_forecast

from kortravelweather.detail_builder import CURRENT_GROUP, FORECAST_GROUP, refresh_detail_state
from kortravelweather.detail_state import DATASET_CURRENT
from kortravelweather.detail_store import DetailStateStore
from kortravelweather.settings import WeatherSettings

ADMIN = "private-service-token"
READ = "detail-read-token-0123456789"
HEADERS = {"x-kor-travel-weather-service-token": READ}
BATCH = "/v1/service/weather/locations/batch"
VALKEY_URL = os.environ.get("KOR_TRAVEL_WEATHER_TEST_VALKEY_URL")


def _settings(tmp_path, **overrides):
    values = {
        "environment": "development", "admin_token": ADMIN, "service_read_token": READ,
        "enabled_providers": ["python-kma-api"], "service_exports_enabled": True,
        "service_export_artifact_root": tmp_path, **overrides,
    }
    return WeatherSettings(**values)


def _client(repository, tmp_path, store=None, **overrides):
    app = create_app(_settings(tmp_path, **overrides), repository)
    app.state.detail_store = store
    return TestClient(app)


@pytest.fixture
def store():
    if not VALKEY_URL:
        pytest.skip("KOR_TRAVEL_WEATHER_TEST_VALKEY_URL이 없어 Valkey 시험을 건너뛴다.")
    client = Redis.from_url(VALKEY_URL)
    client.flushdb()
    try:
        yield DetailStateStore(client)
    finally:
        client.flushdb()
        client.close()


def test_read_token_is_required_and_admin_token_does_not_open_it(repository, tmp_path):
    client = _client(repository, tmp_path)
    url = "/v1/service/weather/status"
    assert client.get(url).status_code == 401
    assert client.get(url, headers={"x-admin-token": ADMIN}).status_code == 401
    assert client.get(url, headers={"x-kor-travel-weather-service-token": ADMIN}).status_code == 401
    body = client.get(url, headers=HEADERS).json()
    assert body["data"]["valkey"] == "not_configured"
    rotating = _client(repository, tmp_path, service_read_token_next="next-" + READ)
    for value in (READ, "next-" + READ):
        assert rotating.get(
            url, headers={"x-kor-travel-weather-service-token": value}
        ).status_code == 200
    assert {d["dataset"] for d in body["data"]["datasets"]} >= {"locations", "current"}


def test_production_without_read_token_hides_the_surface(repository, tmp_path):
    settings = WeatherSettings(
        environment="production", admin_token="a" * 32, metrics_token="m" * 32,
    )
    client = TestClient(create_app(settings, repository))
    assert client.get("/v1/service/weather/status").status_code == 404
    weak = WeatherSettings(
        environment="production", admin_token="a" * 32, metrics_token="m" * 32,
        service_read_token="a" * 32,
    )
    with pytest.raises(RuntimeError, match="SERVICE_READ_TOKEN"):
        create_app(weak, repository)


@pytest.mark.parametrize("body", [
    {"location_ids": ["a", "a"]},
    {"location_ids": [f"l{i}" for i in range(51)]},
    {"location_ids": []},
    {"location_ids": ["a"], "forecast_to": "2020-01-01T00:00:00+09:00"},
    {"location_ids": ["a"], "daily_days": 15},
    {"location_ids": ["a|b"]},
    {"location_ids": ["a"], "sections": []},
    {"location_ids": ["a"], "forecast_styles": []},
    {"location_ids": ["a"], "forecast_from": "2099-01-01T00:00:00+09:00"},
])
def test_batch_request_bounds(repository, tmp_path, body):
    assert _client(repository, tmp_path).post(BATCH, json=body, headers=HEADERS).status_code == 422


def _batch(client, **body):
    response = client.post(BATCH, json={"location_ids": ["a", "b", "zz"], **body},
                           headers=HEADERS)
    assert response.status_code == 200, response.text
    return response


def test_database_path_serves_the_bundle_without_valkey(repository, tmp_path):
    _collect(repository, tmp_path)
    _collect_forecast(repository, tmp_path)
    client = _client(repository, tmp_path)
    response = _batch(client, sections=["current", "forecasts", "alerts"],
                      forecast_styles=["ultra_short"])
    body = response.json()
    assert body["meta"]["served_from"] == "database"
    assert body["meta"]["valkey"] == "not_configured"
    assert response.headers["x-weather-detail-source"] == "database"
    # feature_id: null은 Map 묶음 parser(MapWeatherBatchMissing) 호환 자리다.
    assert body["data"]["missing"] == [{"location_id": "zz", "feature_id": None}]
    first = body["data"]["items"][0]
    assert first["location"]["location_id"] == "a"
    assert first["location_freshness"]["served_from"] == "database"
    current = first["current"]
    assert current["status"] == "ok" and current["freshness"]["served_from"] == "database"
    assert {(o["metric_key"], o["value"]) for o in current["observations"]} >= {("T1H", 18.4)}
    forecast = first["forecasts"]["ultra_short"]
    assert forecast["status"] == "ok" and forecast["groups"][0]["provider"] == "python-kma-api"
    assert first["forecasts"]["short"] is None and first["daily_summaries"] is None
    assert first["alerts"]["status"] == "ok" and first["alerts"]["items"] == []
    assert response.headers["etag"].startswith('W/"')


def _write_state(repository, tmp_path, store):
    reports = refresh_detail_state(
        repository, _settings(tmp_path), store, (*CURRENT_GROUP, *FORECAST_GROUP),
        sleep=lambda seconds: None,
    )
    return {r["dataset"]: r for r in reports}


def test_writer_copies_the_export_and_api_reads_it_from_valkey(repository, tmp_path, store):
    from kortravelweather.export_daily_store import refresh_daily_summaries
    from kortravelweather.export_database_artifacts import export_artifact_store

    _collect(repository, tmp_path)
    _collect_forecast(repository, tmp_path)
    # publisher sensor가 하는 일별 요약 사전 계산.
    refresh_daily_summaries(repository, export_artifact_store(repository, tmp_path))
    reports = _write_state(repository, tmp_path, store)
    assert reports["locations"]["outcome"] == "swapped" and reports["locations"]["items"] == 3
    assert reports["current"]["outcome"] == "swapped"
    assert reports["forecast_ultra_short"]["outcome"] == "swapped"
    assert reports["daily_summaries"]["outcome"] == "swapped", reports["daily_summaries"]
    assert all(r["outcome"] in {"swapped", "not_ready"} for r in reports.values()), reports

    client = _client(repository, tmp_path, store)
    daily = _batch(client, sections=["daily_summaries"], daily_days=2).json()
    section = daily["data"]["items"][0]["daily_summaries"]
    assert section["freshness"]["served_from"] == "valkey"
    database_daily = _batch(_client(repository, tmp_path), sections=["daily_summaries"],
                            daily_days=2).json()["data"]["items"][0]["daily_summaries"]
    assert section["status"] == database_daily["status"]
    assert section["slots"] == database_daily["slots"]
    cached = _batch(client, sections=["current", "forecasts"], forecast_styles=["ultra_short"])
    body = cached.json()
    assert body["meta"]["valkey"] == "ok"
    first = body["data"]["items"][0]
    assert first["location_freshness"]["served_from"] == "valkey"
    assert first["current"]["freshness"]["served_from"] == "valkey"
    assert first["current"]["freshness"]["generation"] == reports["current"]["generation"]
    assert first["forecasts"]["ultra_short"]["freshness"]["served_from"] == "valkey"
    # Valkey 값은 Map이 받는 W2 export와 같다.
    export = client.get("/v1/service/exports/current", params={"limit": 5000},
                        headers={"x-admin-token": ADMIN}).json()["items"]
    exported = {(r["metric_key"], r["value"]) for r in export if r["location_id"] == "a"}
    assert {(o["metric_key"], o["value"]) for o in first["current"]["observations"]} == exported
    # DB 경로도 같은 관측을 낸다(출처만 다르다).
    database = _batch(_client(repository, tmp_path), sections=["current"]).json()
    assert ({(o["metric_key"], o["value"]) for o in
             database["data"]["items"][0]["current"]["observations"]} == exported)

    # 같은 입력으로 다시 돌리면 새 세대를 만들지 않고 확인 시각만 바꾼다.
    again = _write_state(repository, tmp_path, store)
    assert again["current"]["outcome"] == "unchanged"
    assert again["current"]["generation"] == reports["current"]["generation"]


def test_each_location_reports_its_own_delay(repository, tmp_path, store):
    from datetime import UTC

    from sqlalchemy import update

    from kortravelweather.export_heads import ExportHeads, export_head_tables
    from kortravelweather.export_inventory import export_inventory_table

    _collect(repository, tmp_path)
    metadata = ExportHeads(repository).metadata
    _heads, generations, *_ = export_head_tables(metadata)

    def collected(age):
        at = datetime.now(UTC) - age
        with repository.engine.begin() as connection:
            for table in (generations, export_inventory_table(metadata)):
                connection.execute(update(table).values(source_collected_at=at))
        return at

    def delay(client):
        section = _batch(client, sections=["current"]).json()["data"]["items"][0]["current"]
        assert section["status"] == "ok"
        return section["delay"]

    collected(timedelta(minutes=10))
    reports = _write_state(repository, tmp_path, store)
    client = _client(repository, tmp_path, store)
    fresh = delay(client)
    assert fresh["status"] == "ok"
    assert {s["provider"] for s in fresh["sources"]} == {"python-kma-api"}
    assert {s["dataset_key"] for s in fresh["sources"]} == {"kma_ultra_short_nowcast"}

    # 값이 그대로라 세대는 같지만 받은 시각은 늦었다.
    at = collected(timedelta(hours=9))
    again = _write_state(repository, tmp_path, store)
    assert again["current"]["generation"] == reports["current"]["generation"]
    late = delay(client)
    assert late["status"] == "delayed"
    assert datetime.fromisoformat(late["sources"][0]["collected_at"]) == at.replace(microsecond=0)

    # 방금 받았어도 원천이 옛 관측을 주었으면 늦은 것이다.
    collected(timedelta(minutes=10))
    with repository.engine.begin() as connection:
        connection.execute(update(generations).values(
            data_revision_at=datetime.now(UTC) - timedelta(hours=9),
        ))
    _write_state(repository, tmp_path, store)
    assert delay(client)["status"] == "delayed"

    # 시각을 모르면(이전 세대·DB 경로) 정상이 아니라 모름이다.
    key = store.gen_key("current", again["current"]["generation"], "sources")
    assert store.client.delete(key) == 1
    for reader in (client, _client(repository, tmp_path)):
        unknown = delay(reader)
        assert unknown["status"] == "unknown"
        assert [s["status"] for s in unknown["sources"]] == ["unknown"]


# "c"만 매 회차 받으면 그 고정 상한이 먼저 닿는다.
@pytest.mark.parametrize(("rotating", "hours"), [("", 6), ("ab", 6), ("abc", 10)])
def test_bundle_freshness_follows_the_limits_of_its_sources(
    repository, tmp_path, store, rotating, hours,
):
    _collect(repository, tmp_path)
    _collect_forecast(repository, tmp_path, rotation_runs=dict.fromkeys(rotating, 8))
    _write_state(repository, tmp_path, store)
    data = _batch(_client(repository, tmp_path, store)).json()["data"]["items"][0]
    freshness = data["forecasts"]["ultra_short"]["freshness"]
    assert freshness["served_from"] == "valkey" and freshness["stale"] is False
    # 현재값은 나눠 돌지 않아 늘 고정 상한이다.
    assert freshness["max_age_seconds"] == hours * 3600
    assert data["current"]["freshness"]["max_age_seconds"] == 3 * 3600


def test_stopped_daily_summary_is_delayed_although_the_source_is_fresh(
    repository, tmp_path, store, monkeypatch,
):
    from datetime import UTC

    import test_frozen_service_exports
    from kortravelweather_api.routers import service_weather
    from sqlalchemy import update

    from kortravelweather.export_daily import KST
    from kortravelweather.export_daily_store import daily_coverage_table, refresh_daily_summaries
    from kortravelweather.export_database_artifacts import export_artifact_store
    from kortravelweather.export_heads import ExportHeads
    from kortravelweather.export_inventory import export_inventory_table

    # 새벽 실행에도 미래 관측이나 일별 요약에서 제외되는 23~05시 표본을 만들지 않는다.
    # 모의 KMA 요청과 Valkey 갱신, API의 지연 판정은 같은 KST 기준 시각을 쓴다.
    # 원천이 만료되지 않도록 지난 14:45 가운데 가장 가까운 때를 쓴다(만 하루를 넘지 않는다).
    now = datetime.now(KST).replace(hour=14, minute=45, second=0, microsecond=0)
    if now > datetime.now(KST):
        now -= timedelta(days=1)

    class Fixed(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz or UTC)

    monkeypatch.setattr(test_frozen_service_exports, "datetime", Fixed)
    monkeypatch.setattr(service_weather, "datetime", Fixed)
    monkeypatch.setattr(store, "clock", lambda: now.astimezone(UTC))
    _collect(repository, tmp_path)
    refresh_daily_summaries(repository, export_artifact_store(repository, tmp_path))
    metadata = ExportHeads(repository).metadata
    coverage, inventory = daily_coverage_table(metadata), export_inventory_table(metadata)

    def delay(age):
        with repository.engine.begin() as connection:
            connection.execute(update(inventory).values(source_collected_at=now))
            connection.execute(update(coverage).values(source_collected_at=now - age))
        _write_state(repository, tmp_path, store)
        body = _batch(_client(repository, tmp_path, store), sections=["daily_summaries"]).json()
        section = body["data"]["items"][0]["daily_summaries"]
        assert section["status"] == "ok"
        assert section["freshness"]["served_from"] == "valkey"
        assert any(slot["slot"] == "noon" and slot["sample_count"] > 0 for slot in section["slots"])
        return section["delay"]["status"]

    assert delay(timedelta(minutes=10)) == "ok"
    # 승인은 방금이고 요약은 스무 시간 전에 멈췄다.
    assert delay(timedelta(hours=20)) == "delayed"


def test_lagging_writer_and_unreachable_valkey_fall_back_to_the_database(
    repository, tmp_path, store,
):
    _collect(repository, tmp_path)
    _write_state(repository, tmp_path, store)
    meta = store.current_meta([DATASET_CURRENT.name])[DATASET_CURRENT.name]
    old = meta.checked_at - DATASET_CURRENT.max_lag - timedelta(minutes=1)
    store.client.set(
        store.gen_key(DATASET_CURRENT.name, meta.generation, "meta"),
        json.dumps({**json.loads(meta.dumps()), "checked_at": old.isoformat()}),
    )
    body = _batch(_client(repository, tmp_path, store), sections=["current"]).json()
    first = body["data"]["items"][0]
    assert first["current"]["freshness"]["served_from"] == "database"
    assert first["location_freshness"]["served_from"] == "valkey"
    assert body["meta"]["served_from"] == "mixed"

    dead = DetailStateStore(Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2,
                                  socket_timeout=0.2))
    body = _batch(_client(repository, tmp_path, dead), sections=["current"]).json()
    assert body["meta"]["valkey"] == "unavailable" and body["meta"]["served_from"] == "database"
    assert body["data"]["items"][0]["current"]["status"] == "ok"


@pytest.mark.parametrize("cached", [False, True])
def test_resolve_picks_a_location_per_section_and_supports_etag(
    repository, tmp_path, cached, request,
):
    _collect(repository, tmp_path)
    _collect_forecast(repository, tmp_path)
    store = None
    if cached:
        store = request.getfixturevalue("store")
        _write_state(repository, tmp_path, store)
    client = _client(repository, tmp_path, store)
    url = "/v1/service/weather/resolve"
    params = {"lat": 37.5, "lon": 127.0}
    response = client.get(url, params=params, headers=HEADERS)
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    assert data["anchor"]["location_id"] == "a" and data["anchor"]["distance_m"] < 1
    assert data["current"]["status"] == "ok"
    assert data["forecasts"]["ultra_short"]["status"] == "ok"
    assert data["forecasts"]["mid"]["status"] in {"no_data", "not_loaded"}
    assert data["source_location_ids"][0] == "a"
    served = "valkey" if cached else "database"
    assert data["current"]["freshness"]["served_from"] == served
    # 단기·중기 세대가 없어 그 부분은 DB에서 판정했고, 값이 없어 신선도를 꾸미지 않는다(null).
    assert data["forecasts"]["mid"]["freshness"] is None
    assert response.headers["x-weather-detail-source"] == ("mixed" if cached else "database")
    again = client.get(url, params=params,
                       headers={**HEADERS, "if-none-match": response.headers["etag"]})
    assert again.status_code == 304
    far = client.get(url, params={"lat": 33.2, "lon": 131.9, "radius_m": 1000}, headers=HEADERS)
    assert far.status_code == 404


def test_openapi_documents_the_read_token_and_not_the_admin_token(repository, tmp_path):
    document = _client(repository, tmp_path).get("/openapi.json").json()
    operation = document["paths"][BATCH]["post"]
    assert operation["security"] == [{"ServiceReadToken": []}]
    scheme = document["components"]["securitySchemes"]["ServiceReadToken"]
    assert scheme["name"] == "x-kor-travel-weather-service-token"
    assert operation["responses"]["503"]["content"]["application/problem+json"]["schema"] == {
        "$ref": "#/components/schemas/Problem",
    }


def test_status_reports_generations_and_lag(repository, tmp_path, store):
    _collect(repository, tmp_path)
    _write_state(repository, tmp_path, store)
    body = _client(repository, tmp_path, store).get(
        "/v1/service/weather/status", headers=HEADERS,
    ).json()["data"]
    by_name = {d["dataset"]: d for d in body["datasets"]}
    assert body["valkey"] == "ok"
    assert by_name["current"]["loaded"] and not by_name["current"]["lagging"]
    assert by_name["current"]["freshness"]["writer_lag_seconds"] < 60
    assert not by_name["forecast_mid"]["loaded"] and by_name["forecast_mid"]["lagging"]


def _station_catalog(repository):
    """KMA 격자가 AirKorea 측정소보다 가까운 좌표(리뷰 지적 재현)."""
    from kortravelweather.models import WeatherLocation

    repository.create_location(WeatherLocation(
        location_id="grid-near", name="가까운 격자", latitude=37.5, longitude=127.0, nx=60, ny=127,
    ))
    repository.create_location(WeatherLocation(
        location_id="air-station", name="종로구 측정소", latitude=37.51, longitude=127.0,
        metadata={"measurement_point": {"provider": "python-airkorea-api",
                                        "station_name": "종로구"}},
    ))
    # 원천 반경 max(5 km, 1.1 km + 5 km) 밖의 격자. 공개 /resolve 집합에 없다.
    repository.create_location(WeatherLocation(
        location_id="grid-far", name="먼 격자", latitude=37.57, longitude=127.0, nx=60, ny=128,
    ))


@pytest.mark.parametrize("cached", [False, True])
def test_resolve_keeps_the_public_station_set_when_a_grid_point_is_nearer(
    repository, tmp_path, cached, request,
):
    from kortravelweather.detail_state import DATASET_LOCATIONS

    _station_catalog(repository)
    store = None
    if cached:
        store = request.getfixturevalue("store")
        (report,) = refresh_detail_state(
            repository, _settings(tmp_path), store, (DATASET_LOCATIONS,),
            sleep=lambda seconds: None,
        )
        assert report["outcome"] == "swapped"
    client = _client(repository, tmp_path, store)
    params = {"lat": 37.5, "lon": 127.0}
    data = client.get("/v1/service/weather/resolve", params=params,
                      headers=HEADERS).json()["data"]
    public = client.get("/v1/weather/resolve", headers=HEADERS,
                        params={**params, "radius_km": 20}).json()["data"]
    public_ids = [loc["location_id"] for loc in public["source_locations"]]
    assert public_ids == ["air-station", "grid-near"]
    assert data["anchor"]["location_id"] == "air-station" and data["anchor"]["station"] is True
    assert [s["location_id"] for s in data["sources"]] == public_ids
    assert data["source_location_ids"][:2] == public_ids
    assert "grid-far" not in data["source_location_ids"]
    assert data["location_freshness"]["served_from"] == ("valkey" if cached else "database")


def test_database_path_freshness_is_real_and_scoped_to_enabled_providers(repository, tmp_path):
    _collect(repository, tmp_path)
    body = _batch(_client(repository, tmp_path), sections=["current"]).json()
    current = body["data"]["items"][0]["current"]
    freshness = current["freshness"]
    newest = max(datetime.fromisoformat(o["known_at"]) for o in current["observations"])
    assert freshness["served_from"] == "database"
    assert datetime.fromisoformat(freshness["source_collected_at"]) == newest
    assert freshness["stale"] is (freshness["age_seconds"] > freshness["max_age_seconds"])
    assert {o["provider"] for o in current["observations"]} <= {"python-kma-api"}
    # 활성 provider에서 KMA를 빼면 KMA 관측도 내지 않는다(export 선택과 같다).
    other = _client(repository, tmp_path, enabled_providers=["python-airkorea-api"])
    gone = _batch(other, sections=["current"]).json()["data"]["items"][0]["current"]
    assert gone["status"] == "no_data" and gone["observations"] == []
    assert gone["freshness"] is None


def test_resolve_falls_back_to_the_database_when_valkey_exceeds_its_budget(
    repository, tmp_path, store, monkeypatch,
):
    from kortravelweather_api.routers import service_weather

    _collect(repository, tmp_path)
    _write_state(repository, tmp_path, store)
    monkeypatch.setattr(service_weather, "RESOLVE_VALKEY_BUDGET_SECONDS", -1.0)
    response = _client(repository, tmp_path, store).get(
        "/v1/service/weather/resolve", params={"lat": 37.5, "lon": 127.0}, headers=HEADERS,
    )
    assert response.status_code == 200
    assert response.json()["meta"]["valkey"] == "unavailable"
    assert response.json()["data"]["location_freshness"]["served_from"] == "database"


def test_corrupt_meta_does_not_break_status_or_resolve(repository, tmp_path, store):
    _collect(repository, tmp_path)
    _write_state(repository, tmp_path, store)
    meta = store.current_meta(["locations"])["locations"]
    store.client.set(store.gen_key("locations", meta.generation, "meta"), "{broken")
    client = _client(repository, tmp_path, store)
    status = client.get("/v1/service/weather/status", headers=HEADERS)
    assert status.status_code == 200
    by_name = {d["dataset"]: d for d in status.json()["data"]["datasets"]}
    assert by_name["locations"]["loaded"] is False
    resolved = client.get("/v1/service/weather/resolve", params={"lat": 37.5, "lon": 127.0},
                          headers=HEADERS)
    assert resolved.status_code == 200
    assert resolved.json()["data"]["location_freshness"]["served_from"] == "database"


@pytest.mark.parametrize("delete_head", [False, True])
def test_forecast_writer_keeps_cursor_snapshot_but_rechecks_deletions(
    repository, tmp_path, monkeypatch, delete_head,
):
    from sqlalchemy import event

    from kortravelweather import detail_builder
    from kortravelweather.export_heads import ExportHeads

    _collect_forecast(repository, tmp_path)
    read = detail_builder._read_page
    queries = []

    def capture(_c, _cursor, sql, *_rest):
        if "weather_export_scope_plans" in sql or "weather_export_generations" in sql:
            queries.append(1)

    def read_page(*args, **kwargs):
        if len(pages) == 2:
            if delete_head:
                with repository.engine.begin() as connection:
                    connection.execute(ExportHeads(repository).heads.delete())
            queries.clear()
        page = read(*args, **kwargs)
        pages.append(page["meta"]["source_status"])
        return page

    pages = []
    monkeypatch.setattr(detail_builder, "_read_page", read_page)
    event.listen(repository.engine, "before_cursor_execute", capture)
    try:
        traversal = detail_builder.traverse_export(
            repository, _settings(tmp_path), "forecasts", style="ultra_short", limit=1,
        )
    finally:
        event.remove(repository.engine, "before_cursor_execute", capture)
    assert len(traversal.snapshot_ids) == 1
    assert sorted(row["location_id"] for row in traversal.items) == ["a", "b", "c"]
    assert pages == ["ok", "ok", "stale" if delete_head else "ok"]
    assert bool(queries) == delete_head


@pytest.mark.parametrize("recover", [True, False])
def test_initial_forecast_epoch_timeout_retries_and_never_reports_not_ready(
    repository, tmp_path, recover,
):
    from unittest.mock import Mock

    from psycopg.errors import QueryCanceled
    from sqlalchemy import event, select
    from sqlalchemy.exc import OperationalError

    from kortravelweather.detail_builder import TRANSIENT_RETRIES, TRANSIENT_RETRY_SECONDS
    from kortravelweather.detail_state import DATASET_FORECASTS
    from kortravelweather.export_page_liveness import TABLE_NAME
    from kortravelweather.repository import Base

    _collect_forecast(repository, tmp_path)
    snapshots = Base.metadata.tables["weather_export_snapshots"]
    with repository.engine.connect() as connection:
        assert connection.scalar(select(snapshots.c.snapshot_id)) is None

    # 이 시험의 engine에서만 실제 epoch 조회 직전에 드라이버의 57014를 재현한다.
    attempts = []

    def cancel(_connection, _cursor, sql, *_args):
        if TABLE_NAME in sql:
            attempts.append(1)
            if not recover or len(attempts) == 1:
                raise OperationalError(sql, {}, QueryCanceled("private detail"))

    store, sleeps, logs = Mock(), [], []
    store.write_generation.return_value.outcome = "swapped"
    event.listen(repository.engine, "before_cursor_execute", cancel)
    try:
        report, = refresh_detail_state(
            repository, _settings(tmp_path), store, (DATASET_FORECASTS["ultra_short"],),
            sleep=sleeps.append, progress=logs.append,
        )
    finally:
        event.remove(repository.engine, "before_cursor_execute", cancel)
    assert report["outcome"] == ("swapped" if recover else "failed")
    assert report["retries"] == (1 if recover else TRANSIENT_RETRIES)
    assert sleeps == [TRANSIENT_RETRY_SECONDS] * report["retries"]
    assert len(attempts) == report["retries"] + 1
    assert any("reason=statement_timeout" in line for line in logs)
    assert all("private detail" not in line and TABLE_NAME not in line for line in logs)
    if recover:
        store.write_generation.assert_called_once()
        assert set(store.write_generation.call_args.args[1]) == {"a", "b", "c"}
    else:
        assert report["reason"] == "statement_timeout"
        store.write_generation.assert_not_called()


RESOLVE_BATCH = "/v1/service/weather/resolve/batch"
MARKERS = "/v1/service/weather/markers"
POINT = {"lat": 37.5, "lon": 127}
BOX = "126.99,37.49,127.01,37.51"
EDGES = ("min_lon", "min_lat", "max_lon", "max_lat")


def test_pinvi_read_boundary_and_limits(repository, tmp_path):
    client = _client(repository, tmp_path)
    paths = client.get("/openapi.json").json()["paths"]
    for path, method, kwargs in (
        (RESOLVE_BATCH, "post", {"json": {"coordinates": [POINT]}}),
        (MARKERS, "get", {"params": {"bbox": BOX}}),
    ):
        assert paths[path][method]["security"] == [{"ServiceReadToken": []}]
        for headers in (
            {}, {"x-admin-token": ADMIN}, {"x-kor-travel-weather-service-token": ADMIN},
        ):
            assert client.request(method, path, headers=headers, **kwargs).status_code == 401
    for body in (
        {"coordinates": []}, {"coordinates": [POINT] * 51},
        {"coordinates": [POINT], "radius_m": True}, {"coordinates": [POINT], "radius_m": 0},
        {"coordinates": [POINT], "radius_m": 100001},
        {"coordinates": [{**POINT, "lat": "37"}]}, {"coordinates": [{**POINT, "lon": 133}]},
        {"coordinates": [{**POINT, "id": "extra"}]}, {"coordinates": [POINT], "extra": True},
    ):
        assert client.post(RESOLVE_BATCH, headers=HEADERS, json=body).status_code == 422
    for bbox in ("127,37,126,38", "127,37,127,38", "nan,37,128,38", "127,38", "1,2,3,4"):
        assert client.get(MARKERS, params={"bbox": bbox}, headers=HEADERS).status_code == 422
    edges = dict(zip(EDGES, BOX.split(","), strict=True))
    for name in EDGES:
        missing = {key: value for key, value in edges.items() if key != name}
        assert client.get(MARKERS, params=missing, headers=HEADERS).status_code == 422, name
        both = {"bbox": BOX, name: edges[name]}
        assert client.get(MARKERS, params=both, headers=HEADERS).status_code == 400, name
    assert client.get(MARKERS, headers=HEADERS).status_code == 422
    for change in ({"max_lon": "126"}, {"min_lat": "nan"}, {"max_lat": "44"}, {"min_lon": "x"}):
        assert client.get(MARKERS, params={**edges, **change}, headers=HEADERS).status_code == 422
    for limit in (0, 101):
        assert client.get(MARKERS, params={"bbox": BOX, "limit": limit},
                          headers=HEADERS).status_code == 422


@pytest.mark.parametrize("cached", [False, True])
def test_pinvi_batch_matches_single_and_loads_all_sections(repository, tmp_path, cached, request):
    from kortravelweather_api.routers.service_weather import _etag

    _collect(repository, tmp_path)
    _collect_forecast(repository, tmp_path)
    store = None
    if cached:
        store = request.getfixturevalue("store")
        _write_state(repository, tmp_path, store)
    client = _client(repository, tmp_path, store)
    points = [POINT, {"lat": 33, "lon": 132}, {"lat": 37.501, "lon": 127}, POINT]
    response = client.post(RESOLVE_BATCH, headers=HEADERS, json={"coordinates": points})
    assert response.status_code == 200
    items = response.json()["data"]["items"]
    assert len(items) == 4 and items[0] == items[-1] and items[1] is None
    for point, item in zip(points, items, strict=True):
        single = client.get("/v1/service/weather/resolve", params=point, headers=HEADERS)
        if item is None:
            assert single.status_code == 404
        else:
            assert _etag(item) == single.headers["etag"]
    batch = _batch(client, location_ids=items[0]["source_location_ids"],
                   sections=["current", "forecasts", "daily_summaries", "alerts"])
    first = batch.json()["data"]["items"][0]
    assert first["current"]["status"] == first["alerts"]["status"] == "ok"
    assert first["forecasts"]["ultra_short"]["status"] == "ok"
    assert first["daily_summaries"] is not None
    response = client.get(MARKERS, params={"bbox": BOX}, headers=HEADERS)
    data = response.json()["data"]
    assert data["current_freshness"]["served_from"] == ("valkey" if cached else "database")
    marker = next(item for item in data["items"] if item["location_id"] == "a")
    assert marker["observations"] == first["current"]["observations"]
    assert marker["coord"] == {"lon": 127, "lat": 37.5}
    named = client.get(MARKERS, params=dict(zip(EDGES, BOX.split(","), strict=True)),
                       headers=HEADERS)
    assert named.status_code == 200 and named.json()["data"]["items"] == data["items"]
    again = client.get(MARKERS, params={"bbox": BOX},
                       headers={**HEADERS, "if-none-match": response.headers["etag"]})
    assert again.status_code == 304


def test_pinvi_batch_station_priority_radius_and_constant_queries(repository, tmp_path):
    from sqlalchemy import event

    _station_catalog(repository)
    client = _client(repository, tmp_path)
    statements = []

    def observe(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("SELECT") and "set_config" not in statement:
            statements.append(statement)

    def resolve(points, radius=20000):
        statements.clear()
        response = client.post(RESOLVE_BATCH, headers=HEADERS, json={
            "coordinates": points, "radius_m": radius,
        })
        assert response.status_code == 200
        return response.json()["data"]["items"]

    event.listen(repository.engine, "before_cursor_execute", observe)
    try:
        assert resolve([POINT], 500)[0]["source_location_ids"] == ["grid-near"]
        small = resolve([POINT])
        queries = len(statements)
        items = resolve([dict(POINT, lat=37.5 + i / 100000) for i in range(50)])
        assert 0 < len(statements) == queries
        assert len(items) == 50 and items[0]["sources"] == small[0]["sources"]
        assert all(row["source_location_ids"] == ["air-station", "grid-near"] for row in items)
    finally:
        event.remove(repository.engine, "before_cursor_execute", observe)


def test_pinvi_markers_filter_before_limit_and_fail_closed(repository, tmp_path, monkeypatch):
    from sqlalchemy.exc import OperationalError

    _station_catalog(repository)
    client = _client(repository, tmp_path)

    def markers(bbox):
        return client.get(MARKERS, headers=HEADERS, params={"bbox": bbox, "limit": 1})

    empty = markers("124,33,125,34").json()["data"]
    assert empty["items"] == [] and not empty["truncated"]
    data = markers("127,37.5,127.1,37.51").json()["data"]
    assert data["truncated"] and data["items"][0]["observations"] == []
    assert data["current_freshness"] is None
    data = markers("127,37.51,127.1,37.52").json()["data"]
    assert not data["truncated"] and data["items"][0]["location_id"] == "air-station"

    def fail(*args, **kwargs):
        raise OperationalError("private-detail", {}, Exception())

    monkeypatch.setattr(repository, "latest_values_many", fail)
    assert markers(BOX).status_code == 503
    body = {"coordinates": [POINT]}
    item = client.post(RESOLVE_BATCH, json=body, headers=HEADERS).json()["data"]["items"][0]
    assert item["current"]["status"] == "unavailable"
    monkeypatch.setattr(repository, "resolve_candidates_many", fail)
    failed = client.post(RESOLVE_BATCH, json=body, headers=HEADERS)
    assert failed.status_code == 503 and "private-detail" not in failed.text


def test_pinvi_valkey_pipelines_and_shared_ids(repository, tmp_path, monkeypatch):
    """실제 Redis 명령 조립을 쓰되 execute는 격리된 합성 응답으로 대체한다."""
    from datetime import UTC

    from kortravelweather.detail_fallback import fallback_current, fallback_locations
    from kortravelweather.detail_store import GenerationMeta

    _collect(repository, tmp_path)
    now = datetime.now(UTC)
    location = fallback_locations(repository, ["a"])["a"].model_dump_json().encode()
    current = fallback_current(repository, ["a"])["a"].model_dump_json().encode()
    redis = Redis()
    store = DetailStateStore(redis)
    calls = []
    pipeline = redis.pipeline
    geo_present = in_range = True

    def fake_pipeline(**kwargs):
        pipe = pipeline(**kwargs)

        def execute():
            calls.append(len(pipe.command_stack))
            out = []
            for args, _ in pipe.command_stack:
                command, key, *rest = args
                if command == "EXISTS":
                    assert key == store.gen_key("locations", "sample", "geo")
                    out.append(int(geo_present))
                elif command == "GEOSEARCH":
                    out.append([] if not in_range or key.endswith("geo_station") else [(b"a", 2.5)])
                elif command == "HEXISTS":
                    assert rest == ["a"]
                    out.append(":current:" in key)
                else:
                    assert command == "HMGET" and rest == ["a"]
                    out.append([current])
            return out

        pipe.execute = execute
        return pipe

    def meta(names):
        return {name: GenerationMeta(
            generation="sample", dataset=name, count=1, digest="sample", bytes=1,
            loaded_at=now, checked_at=now, source_collected_at=now, source_status="ok",
            has_geo=name == "locations",
        ) for name in names}

    def locations(key, ids):
        assert ids == ["a"]
        return [location]

    monkeypatch.setattr(store, "current_meta", meta)
    monkeypatch.setattr(redis, "pipeline", fake_pipeline)
    monkeypatch.setattr(redis, "hmget", locations)
    client = _client(repository, tmp_path, store)
    points = [dict(POINT, lat=37.5 + i / 100000) for i in range(49)] + [POINT]
    response = client.post(RESOLVE_BATCH, headers=HEADERS, json={"coordinates": points})
    assert response.status_code == 200
    assert response.json()["meta"]["served_from"] == "valkey"
    items = response.json()["data"]["items"]
    assert len(items) == 50 and items[0] == items[-1]
    assert all(item["current"]["source"]["location_id"] == "a" for item in items)
    assert calls == [99, 50, 6, 1]
    monkeypatch.setattr(redis, "hmget", lambda key, ids: [None])
    retry = client.post(RESOLVE_BATCH, headers=HEADERS, json={"coordinates": [POINT]})
    assert retry.json()["meta"]["served_from"] == "database"
    assert retry.json()["data"]["items"][0]["anchor"]["location_id"] == "a"

    in_range = False
    body = {"coordinates": [POINT, POINT]}
    empty = client.post(RESOLVE_BATCH, headers=HEADERS, json=body).json()
    assert empty["data"]["items"] == [None, None]
    assert empty["meta"]["served_from"] == "valkey"

    geo_present = False
    restored = client.post(RESOLVE_BATCH, headers=HEADERS, json=body).json()
    assert restored["meta"]["served_from"] == "database"
    assert [row["anchor"]["location_id"] for row in restored["data"]["items"]] == ["a", "a"]
    single = client.get("/v1/service/weather/resolve", params=POINT, headers=HEADERS)
    assert single.json()["data"]["location_freshness"]["served_from"] == "database"

    from sqlalchemy.exc import OperationalError

    def fail(*args, **kwargs):
        raise OperationalError("private-detail", {}, Exception())

    monkeypatch.setattr(repository, "resolve_candidates_many", fail)
    failed = client.post(RESOLVE_BATCH, headers=HEADERS, json=body)
    assert failed.status_code == 503 and "private-detail" not in failed.text


def test_service_coordinates_keep_weather_limits_and_location_id(repository, tmp_path):
    """북동쪽 경계도 기존 위치 ID로 찾고, 축 순서와 잘못된 사각형은 엄격히 검사한다."""
    from kortravelweather.models import WeatherLocation

    repository.create_location(WeatherLocation(
        location_id="weather-edge", name="북동쪽 경계", latitude=43, longitude=132, nx=60, ny=127,
    ))
    client = _client(repository, tmp_path)
    edge = {"lat": 43, "lon": 132}
    single = client.get("/v1/service/weather/resolve", headers=HEADERS, params=edge)
    assert single.status_code == 200
    assert single.json()["data"]["anchor"]["location_id"] == "weather-edge"
    batch = client.post(RESOLVE_BATCH, headers=HEADERS, json={
        "coordinates": [edge, {"lat": 33, "lon": 124}, edge],
    })
    first, empty, last = batch.json()["data"]["items"]
    assert first == last
    assert first["anchor"] == single.json()["data"]["anchor"]
    assert first["requested"] == single.json()["data"]["requested"]
    assert empty is None
    markers = client.get(MARKERS, headers=HEADERS, params={"bbox": "124,33,132,43"})
    item, = markers.json()["data"]["items"]
    assert item["location_id"] == "weather-edge" and item["coord"] == edge
    for bbox in ("124,33,132,43.001", "124,33,132,33", "132,33,124,43",
                 "nan,33,132,43", "124,33,inf,43", "33,124,43,132"):
        assert client.get(MARKERS, headers=HEADERS, params={"bbox": bbox}).status_code == 422


def test_missing_geo_recovers_on_identical_publication(repository, tmp_path, store):
    _collect(repository, tmp_path)
    _write_state(repository, tmp_path, store)
    first = store.current_meta(["locations"])["locations"]
    assert first.has_geo
    assert store.client.delete(store.gen_key("locations", first.generation, "geo")) == 1
    client = _client(repository, tmp_path, store)
    single = client.get("/v1/service/weather/resolve", params=POINT, headers=HEADERS)
    assert single.json()["data"]["location_freshness"]["served_from"] == "database"
    batch = client.post(RESOLVE_BATCH, headers=HEADERS, json={"coordinates": [POINT, POINT]})
    assert [row["anchor"]["location_id"] for row in batch.json()["data"]["items"]] == ["a", "a"]
    assert batch.json()["meta"]["served_from"] == "database"
    _write_state(repository, tmp_path, store)
    second = store.current_meta(["locations"])["locations"]
    assert second.digest == first.digest and second.generation != first.generation
    assert store.client.exists(store.gen_key("locations", second.generation, "geo"))


def test_marker_legacy_feature_id_and_detail_key(repository, tmp_path, monkeypatch):
    from types import SimpleNamespace

    from kortravelcommon.feature.markers import WEATHER_LOCATION

    from kortravelweather.models import WeatherLocation

    key = "grid:60:127"
    repository.create_location(WeatherLocation(
        location_id=key, name="서울 중구", latitude=37.5636, longitude=126.9975, nx=60, ny=127,
    ))
    client = _client(repository, tmp_path)
    params = {"bbox": "126.95,37.54,127.05,37.59"}
    response = client.get(MARKERS, headers=HEADERS, params=params)
    assert response.status_code == 200
    marker, = response.json()["data"]["items"]
    # Map의 종전 weather_location_feature_id로 정한 값. 좌표·행정동과 무관하다.
    assert marker == {
        "feature_id": "f_global_w_e606421dd527f2af", "kind": "weather",
        "category": "99000000", "marker_icon": "weather", "marker_color": "P-01",
        "location_id": key, "name": "서울 중구",
        "coord": {"lat": 37.5636, "lon": 126.9975}, "observations": [],
        "delay": {"status": "unknown", "sources": []},
    }
    assert WEATHER_LOCATION.matches(key, marker)
    detail = _batch(client, location_ids=[marker["location_id"]], sections=["current"])
    assert detail.json()["data"]["items"][0]["location"]["location_id"] == key
    monkeypatch.setattr(repository, "marker_locations",
                        lambda *args: [SimpleNamespace(location_id="bad|internal")])
    failed = client.get(MARKERS, headers=HEADERS, params=params)
    assert failed.status_code == 503 and "internal" not in failed.text
