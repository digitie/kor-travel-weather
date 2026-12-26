"""공식 발표부터 PinVi 기본 계약과 관리자 확장 응답까지 PG18에서 확인한다."""

from datetime import timedelta

import pytest
from sqlalchemy import event
from test_alert_events_api import get, publish, raw, stack  # noqa: F401
from test_service_weather_detail import _batch, _client

from kortravelweather.alert_area_mapping import area_index, area_mapping
from kortravelweather.alert_projection import read_alerts
from kortravelweather.models import WeatherLocation, WeatherValue, kst_now
from kortravelweather.repository import WeatherLocationAlertAreaRow

EXACT = "L1082500"
MARKERS = "/v1/weather/markers?location_id=a"
LATEST = "/v1/weather/locations/a/latest"
NEARBY = "/v1/weather/nearby?lat=37.5&lon=127"
RESOLVE = "/v1/weather/resolve?lat=37.5&lon=127"


def _mountain():
    return next(k for k, a in area_index().items() if a["area_name"] == "강릉산지")


def _link(repo, loc="a", code=EXACT, scope="exact", version=None):
    repo.upsert_location(WeatherLocation(
        location_id=loc, name=loc, latitude=37.5, longitude=127,
        metadata={"kma_alert_area_codes": [code]},
    ))
    with repo._session_factory.begin() as session:
        session.add(WeatherLocationAlertAreaRow(
            location_id=loc, area_code=code, scope=scope, evidence="test",
            mapping_version=version or area_mapping()["version"],
        ))


def _read(client, path, extra=""):
    response = client.get(path + (("&" if "?" in path else "?") + extra if extra else ""))
    assert response.status_code == 200
    result = response.json()
    if path == LATEST:
        return result["data"], result["meta"]
    data = result["data"]
    row = data[0] if isinstance(data, list) else data
    return row["alerts"], row


def _other(repo, provider="other-provider"):
    repo.record_source(
        source_record_key="other-src", provider=provider, dataset_key="other_weather_alerts",
        source_entity_type="weather_response", source_entity_id="a", payload={"rows": []},
    )
    repo.upsert_values([WeatherValue(
        location_id="a", provider=provider, dataset_key="other_weather_alerts",
        weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
        target_at=kst_now(), value_text="강풍경보", source_record_key="other-src",
        payload={"raw": {"areaCode": EXACT}},
    )])


@pytest.mark.parametrize("path", [MARKERS, MARKERS + "&kind=alert&view=compact",
                                  LATEST, NEARBY, RESOLVE])
def test_exact_default_shape_and_non_kma_are_preserved(stack, path):  # noqa: F811
    repo, client = stack
    publish(repo, [raw()])
    _link(repo)
    _other(repo)
    rows, parent = _read(client, path)
    assert {r["value_text"] for r in rows} == {"호우주의보", "강풍경보"}
    assert "alert_context" not in parent
    assert all(not ({"scope", "alert_state", "area_name", "event_id"} & r.keys()) for r in rows)
    if "compact" in path:
        assert set(rows[0]) == {"value_id", "metric_name", "value_text", "severity"}
    rows, parent = _read(client, path, "include_partial=true")
    assert parent["alert_context"]["total_count"] == 2
    assert rows[0]["scope"] == "exact" and rows[0]["issued_at"]
    assert rows[0]["alert_state"] == "active" and rows[0]["area_name"] == "부산동부"
    assert rows[1]["value_text"] == "강풍경보"


def test_provider_filter_and_empty_projection_cannot_revive_replica(stack):  # noqa: F811
    repo, client = stack
    publish(repo, [raw(command="2")])
    _link(repo)
    _other(repo, "python-kma-api")
    for path in (MARKERS, MARKERS + "&kind=alert&view=compact", LATEST, RESOLVE, NEARBY):
        assert not _read(client, path)[0]


def test_provider_and_kind_filters(stack):  # noqa: F811
    repo, client = stack
    publish(repo, [raw()])
    _link(repo)
    _other(repo)
    for path in (MARKERS, MARKERS + "&view=compact&kind=alert", LATEST):
        rows, _ = _read(client, path, "provider=other-provider")
        assert [r["value_text"] for r in rows] == ["강풍경보"]
        rows, _ = _read(client, path, "provider=python-kma-api")
        assert [r["value_text"] for r in rows] == ["호우주의보"]
    assert not _read(client, MARKERS, "kind=observed")[0]


def test_partial_events_and_detail_require_opt_in(stack, tmp_path):  # noqa: F811
    repo, client = stack
    code = _mountain()
    publish(repo, [raw(areaCode=code)])
    _link(repo, code=code, scope="partial")
    assert not get(client, "51150").json()["data"]["events"]
    item, = get(client, "51150", include_partial=True).json()["data"]["events"]
    assert item["scope_status"] == item["scope"] == "partial"
    for path in (MARKERS, LATEST, RESOLVE, NEARBY):
        rows, info = _read(client, path)
        assert not rows and info["alert_scope_unverified"]
        rows, info = _read(client, path, "include_partial=true")
        assert rows[0]["scope"] == "partial"
        assert info["alert_context"]["mapping_status"] == "partial"
    service = _client(repo, tmp_path)
    for opt in ({}, {"include_partial": True}):
        data = _batch(service, location_ids=["a"], sections=["alerts"], **opt).json()["data"]
        section = data["items"][0]["alerts"]
        assert section["status"] == "ok" and section["alert_scope_unverified"]
        if opt:
            assert section["items"][0]["scope"] == "partial"
            assert section["alert_context"]["collection_status"] == "fresh"
        else:
            assert set(section) == {"items", "status", "served_from", "alert_scope_unverified"}
            assert section["items"] == []


def test_projection_checks_mapping_date_version_and_query_budget(stack):  # noqa: F811
    repo, _ = stack
    publish(repo, [raw(tmFc="202010010900", warnVar="1"), raw()])
    _link(repo, "old", version="stale-map")
    ids = [f"loc{i}" for i in range(8)]
    for loc in ids:
        _link(repo, loc)
    sql = []

    def record(conn, cursor, statement, parameters, context, many):
        if statement.lstrip().upper().startswith("SELECT"):
            sql.append(statement)

    event.listen(repo.engine, "before_cursor_execute", record)
    try:
        result = read_alerts(
            repo, [*ids, "old"], include_partial=True, now=kst_now() + timedelta(minutes=17),
        )
    finally:
        event.remove(repo.engine, "before_cursor_execute", record)
    assert len(sql) <= 3
    assert result["old"].context.mapping_status == "unknown"
    for loc in ids:
        assert result[loc].context.collection_status == "delayed"
        assert [r["metric_name"] for r in result[loc].items] == ["호우"]


def test_time_transitions_limit_and_coordinates(stack):  # noqa: F811
    repo, client = stack
    tomorrow = (kst_now() + timedelta(days=1)).strftime("%Y%m%d%H%M")
    publish(repo, [raw(warnVar=str(i), startTime=tomorrow) for i in range(1, 5)])
    _link(repo)
    assert not _read(client, MARKERS)[0]
    rows, info = _read(client, MARKERS, "include_partial=true")
    assert len(rows) == 3 and all(r["alert_state"] == "scheduled" for r in rows)
    assert info["alert_context"]["truncated"] and info["alert_context"]["total_count"] == 4
    rows, info = _read(client, RESOLVE.replace("37.5", "37.50001"), "include_partial=true")
    assert not rows and info["alert_context"]["mapping_status"] == "unknown"
    result = read_alerts(repo, ["a"], include_partial=True, now=kst_now() + timedelta(days=8))
    assert result["a"].items[0]["alert_state"] == "expiry_unconfirmed"


def test_openapi_default_and_opt_in_are_separate(stack):  # noqa: F811
    _, client = stack
    doc = client.get("/openapi.json").json()
    schemas = doc["components"]["schemas"]
    for name, key in (
        ("WeatherValueOut", "scope"),
        ("ScopedAlertEventOut", "scope"),
        ("WeatherMarkerAlertOut", "issued_at"),
        ("WeatherMarkerOut", "alert_context"),
        ("WeatherMarkerCompactOut", "alert_context"),
        ("DetailAlertSection", "alert_context"),
        ("NearbyOut", "alert_context"),
        ("ResolvedWeatherOut", "alert_context"),
        ("Meta", "alert_context"),
    ):
        assert key not in schemas[name]["properties"]
        assert key in schemas[f"Area{name}"]["properties"]
    assert schemas["ScopedAlertEventOut"]["properties"]["scope_status"]["const"] == "verified"
    paths = doc["paths"]
    for path in (
        "/v1/weather/alert-events", "/v1/weather/markers", "/v1/weather/nearby",
        "/v1/weather/resolve", "/v1/weather/locations/{location_id}/latest",
    ):
        operation = paths[path]["get"]
        opt, = [p for p in operation["parameters"] if p["name"] == "include_partial"]
        assert not opt["required"] and opt["schema"]["default"] is False
        assert "x-include-partial-schema" in operation["responses"]["200"]
    markers = paths["/v1/weather/markers"]["get"]["responses"]["200"]
    assert markers["x-compact-include-partial-schema"]["$ref"].endswith(
        "AreaEnvelope_list_WeatherMarkerCompactOut__"
    )
    batch = paths["/v1/service/weather/locations/batch"]["post"]["responses"]["200"]
    assert batch["x-include-partial-schema"]["$ref"].endswith("AreaDetailBatchResponse")
    assert schemas["DetailBatchRequest"]["properties"]["include_partial"]["default"] is False


def test_marker_query_count_is_independent_of_location_count(stack):  # noqa: F811
    repo, client = stack
    publish(repo, [raw()])
    ids = [f"point{i}" for i in range(8)]
    for loc in ids:
        _link(repo, loc)
    sql = []

    def record(conn, cursor, statement, parameters, context, many):
        if statement.lstrip().upper().startswith("SELECT"):
            sql.append(statement)

    def batch(locations):
        sql.clear()
        response = client.get("/v1/weather/markers", params={
            "location_id": locations, "view": "compact", "kind": "alert", "include_partial": True,
        })
        assert response.status_code == 200
        assert [item["alerts"][0]["scope"] for item in response.json()["data"]] == [
            "exact"
        ] * len(locations)
        assert sum("weather_alert_states" in stmt for stmt in sql) == 1
        assert sum("weather_location_alert_areas" in stmt for stmt in sql) == 1
        assert not any("provider_alert_keys" in stmt for stmt in sql)
        return len(sql)

    event.listen(repo.engine, "before_cursor_execute", record)
    try:
        assert batch(ids[:1]) == batch(ids)
    finally:
        event.remove(repo.engine, "before_cursor_execute", record)


def test_explicit_future_release_is_evaluated_at_read_time(stack):  # noqa: F811
    repo, _ = stack
    now = kst_now().replace(second=0, microsecond=0)
    end = now + timedelta(hours=1)
    publish(repo, [
        raw(tmFc=(now - timedelta(hours=1)).strftime("%Y%m%d%H%M")),
        raw(tmSeq="2", command="2", endTime=end.strftime("%Y%m%d%H%M")),
    ])
    _link(repo)
    before = read_alerts(repo, ["a"], include_partial=False, now=end - timedelta(seconds=1))
    after = read_alerts(repo, ["a"], include_partial=True, now=end)
    assert before["a"].items[0]["valid_until"] == end
    assert after["a"].items == []
