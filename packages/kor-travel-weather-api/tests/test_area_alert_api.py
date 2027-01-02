"""공식 발표부터 PinVi 기본 계약과 관리자 확장 응답까지 PG18에서 확인한다."""

from datetime import timedelta

import pytest
from sqlalchemy import event
from test_alert_events_api import get, publish, raw, stack  # noqa: F401
from test_service_weather_detail import BATCH, HEADERS, _client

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
    if path.partition("?")[0] == LATEST:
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
        response = service.post(
            BATCH, json={"location_ids": ["a"], "sections": ["alerts"]},
            params=opt, headers=HEADERS,
        )
        assert response.status_code == 200
        data = response.json()["data"]
        section = data["items"][0]["alerts"]
        assert section["status"] == "ok" and section["alert_scope_unverified"]
        if opt:
            assert section["items"][0]["scope"] == "partial"
            assert section["alert_context"]["collection_status"] == "fresh"
        else:
            assert set(section) == {"items", "status", "served_from", "alert_scope_unverified"}
            assert section["items"] == []


YEOSU = "L1180600"


def _unverified(repo, client, tmp_path, bjd="1213010100"):
    """기본 응답을 읽는 모든 경로. 위치 경로의 표시가 서로 같은지도 본다."""
    data = get(client, bjd).json()["data"]
    assert data["region_status"] == "known" and data["fresh"]
    flags, names = set(), set()
    for path in (MARKERS, MARKERS + "&kind=alert&view=compact", LATEST, RESOLVE, NEARBY):
        rows, info = _read(client, path)
        flags.add(info["alert_scope_unverified"])
        names.add(tuple(r["value_text"] for r in rows))
    section = _client(repo, tmp_path).post(
        BATCH, json={"location_ids": ["a"], "sections": ["alerts"]}, headers=HEADERS,
    ).json()["data"]["items"][0]["alerts"]
    flags.add(section["alert_scope_unverified"])
    names.add(tuple(r["value_text"] for r in section["items"]))
    flag, = flags
    shown, = names
    return data, flag, list(shown)


@pytest.mark.parametrize("bjd", ["1213010100", "1213000000", "12130", "46130", "12"])
@pytest.mark.parametrize("starts_in_days", [0, 1])
def test_open_partial_alert_is_not_reported_as_empty(
    stack, tmp_path, bjd, starts_in_days,  # noqa: F811
):
    repo, client = stack
    start = (kst_now() + timedelta(days=starts_in_days)).strftime("%Y%m%d%H%M")
    publish(repo, [raw(areaCode=YEOSU, areaName="여수", startTime=start)])
    _link(repo, code=YEOSU, scope="partial")
    data, flag, shown = _unverified(repo, client, tmp_path, bjd)
    assert data["events"] == [] and not data["events_complete"]
    assert data["unverified_scope_count"] == 1
    assert flag and shown == []
    data = get(client, bjd, include_partial=True).json()["data"]
    assert data["events_complete"] and data["unverified_scope_count"] == 0
    event_, = data["events"]
    assert event_["area_code"] == YEOSU and event_["scope"] == "partial"
    for path in (MARKERS, LATEST, RESOLVE, NEARBY):
        row, = _read(client, path, "include_partial=true")[0]
        assert row["scope"] == "partial"
        assert row["alert_state"] == ("scheduled" if starts_in_days else "active")


@pytest.mark.parametrize("case", ["none", "released", "elsewhere"])
def test_partial_mapping_without_open_alert_is_plainly_empty(stack, tmp_path, case):  # noqa: F811
    repo, client = stack
    issued, ended = ((kst_now() - timedelta(minutes=m)).strftime("%Y%m%d%H%M") for m in (30, 5))
    publish(repo, {
        "none": [],
        "released": [
            raw(areaCode=YEOSU, tmFc=issued, startTime=issued),
            raw(areaCode=YEOSU, tmFc=ended, command="2", endTime=ended),
        ],
        "elsewhere": [raw(areaCode="L1182400", areaName="무안")],
    }[case])
    _link(repo, code=YEOSU, scope="partial")
    data, flag, shown = _unverified(repo, client, tmp_path)
    assert data["events"] == [] and data["events_complete"]
    assert data["unverified_scope_count"] == 0
    assert not flag and shown == []


@pytest.mark.parametrize("command", ["1", "2"])
def test_open_partial_alert_survives_outside_the_history_window(stack, command):  # noqa: F811
    """조회 기간 밖에서 발표했거나 종료 시각을 모르는 해제도 끝난 특보로 보지 않는다."""
    repo, client = stack
    publish(repo, [raw(areaCode=YEOSU, command=command)])
    data = get(client, "12130", since=kst_now().isoformat()).json()["data"]
    assert data["events"] == [] and not data["events_complete"]


def test_undated_row_does_not_hide_an_open_partial_alert(stack, tmp_path):  # noqa: F811
    repo, client = stack
    publish(repo, [raw(areaCode=YEOSU), raw(areaCode=YEOSU, tmFc="", tmSeq="2")])
    _link(repo, code=YEOSU, scope="partial")
    data, flag, shown = _unverified(repo, client, tmp_path)
    assert data["events"] == [] and not data["events_complete"]
    assert flag and shown == []


def _link_gangneung(repo):
    _link(repo, code="L1022500")
    with repo._session_factory.begin() as session:
        session.add(WeatherLocationAlertAreaRow(
            location_id="a", area_code=_mountain(), scope="partial", evidence="test",
            mapping_version=area_mapping()["version"],
        ))


def test_scheduled_verified_alert_keeps_the_flag_on_a_split_district(stack, tmp_path):  # noqa: F811
    repo, client = stack
    tomorrow = (kst_now() + timedelta(days=1)).strftime("%Y%m%d%H%M")
    publish(repo, [raw(areaCode="L1022500", areaName="강릉", startTime=tomorrow)])
    _link_gangneung(repo)
    data, flag, shown = _unverified(repo, client, tmp_path, "51150")
    assert len(data["events"]) == 1 and data["events_complete"]
    assert flag and shown == []


def test_verified_alert_is_delivered_next_to_an_open_partial_alert(stack, tmp_path):  # noqa: F811
    repo, client = stack
    publish(repo, [
        raw(areaCode="L1022500", areaName="강릉"),
        raw(areaCode=_mountain(), areaName="강릉산지", warnVar="1"),
    ])
    _link_gangneung(repo)
    data, flag, shown = _unverified(repo, client, tmp_path, "51150")
    # 불완전으로 답하면 소비자가 확인된 시 전체 특보까지 버린다.
    assert [e["area_code"] for e in data["events"]] == ["L1022500"]
    assert data["events_complete"] and data["unverified_scope_count"] == 1
    assert flag and shown == ["호우주의보"]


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
    assert "include_partial" not in schemas["DetailBatchRequest"]["properties"]
    params = paths["/v1/service/weather/locations/batch"]["post"]["parameters"]
    assert any(p["name"] == "include_partial" and not p["schema"]["default"] for p in params)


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


@pytest.mark.parametrize("province", ["L1010000", "L1070000"])
def test_province_announcement_is_exact_but_district_coverage_unknown(stack, province):  # noqa: F811
    repo, client = stack
    assert all(len(prefix) == 2 for prefix in area_index()[province]["bjd_prefixes"])
    publish(repo, [raw(areaCode=province)])
    _link(repo, code=province)
    for path in (MARKERS, LATEST, RESOLVE, NEARBY):
        plain, parent = _read(client, path)
        assert len(plain) == 1 and parent["alert_scope_unverified"]
        alerts, info = _read(client, path, "include_partial=true")
        assert alerts[0]["scope"] == "exact"
        assert info["alert_context"]["mapping_status"] == "unknown"


def test_before_first_regional_run_batch_neighbour_cannot_change_legacy_row(stack):  # noqa: F811
    repo, client = stack
    _link(repo, loc="b")
    repo.upsert_location(WeatherLocation(
        location_id="a", name="a", latitude=37.6, longitude=127,
        metadata={"kma_alert_area_codes": [EXACT]},
    ))
    _other(repo, "python-kma-api")
    for suffix in ("", "&kind=alert&view=compact"):
        alone, _ = _read(client, MARKERS + suffix)
        assert [item["value_text"] for item in alone] == ["강풍경보"]
        together, _ = _read(client, MARKERS + suffix + "&location_id=b")
        assert together == alone
    # 수집을 시작한 뒤에는 대응도 상태도 비어 있어도 기존 행이 부활하지 않는다.
    publish(repo, [])
    assert _read(client, MARKERS)[0] == []
    assert _read(client, MARKERS + "&location_id=b")[0] == []


def test_four_active_alerts_are_not_truncated_for_pinvi(stack, tmp_path):  # noqa: F811
    repo, client = stack
    publish(repo, [raw(warnVar=str(i)) for i in range(1, 5)])
    _link(repo)
    for path in (MARKERS, MARKERS + "&kind=alert&view=compact", LATEST, RESOLVE, NEARBY):
        plain, info = _read(client, path)
        assert len(plain) == 4 and "alert_context" not in info
        rows, parent = _read(client, path, "include_partial=true")
        assert len(rows) == 3
        assert parent["alert_context"]["total_count"] == 4
        assert parent["alert_context"]["truncated"]
    assert len(_read(client, LATEST, "limit=2")[0]) == 2
    service = _client(repo, tmp_path)
    for params, expected in (({}, 4), ({"include_partial": "true"}, 3)):
        response = service.post(
            BATCH, json={"location_ids": ["a"], "sections": ["alerts"]},
            params=params, headers=HEADERS,
        )
        assert response.status_code == 200
        section = response.json()["data"]["items"][0]["alerts"]
        assert len(section["items"]) == expected
        if params:
            assert section["alert_context"]["total_count"] == 4
            assert section["alert_context"]["truncated"]
        else:
            assert "alert_context" not in section


@pytest.mark.parametrize("command", ["2", "7"])
def test_visible_identity_survives_future_release_or_upgrade(stack, command):  # noqa: F811
    from datetime import datetime

    repo, client = stack
    now = kst_now().replace(second=0, microsecond=0)
    transition = now + timedelta(hours=1)
    first = (now - timedelta(hours=1)).strftime("%Y%m%d%H%M")
    stamp = transition.strftime("%Y%m%d%H%M")
    publish(repo, [raw(tmFc=first, startTime=first)])
    change = {"endTime": stamp} if command == "2" else {"startTime": stamp, "warnStress": "1"}
    publish(repo, [raw(tmSeq="2", command=command, **change)])
    _link(repo)
    events = get(client).json()["data"]["events"]
    issued = next(item for item in events if item["action"] == "issued")
    changed = next(item for item in events if item["action"] != "issued")
    assert issued["source_record_key"] != changed["source_record_key"]

    def check(item, evidence):
        assert item["value_id"] == item["event_id"] == evidence["event_id"]
        assert item["source_record_key"] == evidence["source_record_key"]
        assert item["issued_at"] == datetime.fromisoformat(evidence["issued_at"])
        assert item["known_at"] == item["collected_at"] == datetime.fromisoformat(
            evidence["first_seen_at"]
        )
        assert item["severity"] == evidence["stress_name"]

    before = read_alerts(repo, ["a"], include_partial=True, now=transition - timedelta(seconds=1))
    check(before["a"].items[0], issued)
    after = read_alerts(repo, ["a"], include_partial=True, now=transition)
    if command == "2":
        assert after["a"].items == []
    else:
        check(after["a"].items[0], changed)


def test_before_first_run_admin_keeps_matched_legacy_kma(stack, tmp_path):  # noqa: F811
    repo, client = stack
    _link(repo)
    _other(repo, "python-kma-api")
    for path in (MARKERS, MARKERS + "&kind=alert&view=compact", LATEST + "?kind=alert",
                 RESOLVE, NEARBY):
        alerts, parent = _read(client, path, "include_partial=true")
        assert [r["value_text"] for r in alerts] == ["강풍경보"]
        assert parent["alert_context"]["collection_status"] == "unavailable"
    response = _client(repo, tmp_path).post(
        BATCH, json={"location_ids": ["a"], "sections": ["alerts"]},
        params={"include_partial": True}, headers=HEADERS,
    )
    assert response.status_code == 200
    assert response.json()["data"]["items"][0]["alerts"]["items"][0]["value_text"] == "강풍경보"
    publish(repo, [])
    assert not _read(client, MARKERS, "include_partial=true")[0]


def test_other_active_precedes_three_scheduled_regional_alerts(stack):  # noqa: F811
    repo, client = stack
    tomorrow = (kst_now() + timedelta(days=1)).strftime("%Y%m%d%H%M")
    publish(repo, [raw(warnVar=str(i), startTime=tomorrow) for i in (2, 3, 4)])
    _link(repo)
    _other(repo)
    for path in (MARKERS, MARKERS + "&kind=alert&view=compact", LATEST, NEARBY, RESOLVE):
        rows, parent = _read(client, path, "include_partial=true")
        assert rows[0]["value_text"] == "강풍경보"
        assert [r["alert_state"] for r in rows[1:]] == ["scheduled", "scheduled"]
        assert parent["alert_context"]["total_count"] == 4
        assert parent["alert_context"]["truncated"]
    limited, _ = _read(client, LATEST, "include_partial=true&limit=1")
    assert limited[0]["provider"] == "other-provider"


def test_latest_alert_only_skips_regular_values_and_batches_sql(stack, monkeypatch):  # noqa: F811
    repo, client = stack
    publish(repo, [raw()])
    _link(repo)

    def forbidden(*args, **kwargs):
        pytest.fail("alert-only request must not scan regular facts")

    monkeypatch.setattr(repo, "latest_values", forbidden)
    sql = []

    def record(conn, cursor, statement, parameters, context, many):
        if statement.lstrip().upper().startswith(("SELECT", "WITH")):
            sql.append(statement)

    event.listen(repo.engine, "before_cursor_execute", record)
    try:
        for opt in ("", "&include_partial=true"):
            sql.clear()
            rows, _ = _read(client, LATEST, "kind=alert" + opt)
            assert [r["value_text"] for r in rows] == ["호우주의보"]
            assert len(sql) <= 2
    finally:
        event.remove(repo.engine, "before_cursor_execute", record)


def _other_history(repo, titles, *, future=None, provider="other-provider"):
    now = kst_now()
    repo.record_source(
        source_record_key="history-src", provider=provider,
        dataset_key="other_weather_alerts", source_entity_type="weather_response",
        source_entity_id="a", payload={"rows": []},
    )
    repo.upsert_values([WeatherValue(
        location_id="a", provider=provider, dataset_key="other_weather_alerts",
        weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
        target_at=now - timedelta(minutes=i), value_text=title, source_record_key="history-src",
        valid_from=now + timedelta(hours=1) if i == future else None,
        payload={"raw": {"areaCode": EXACT}},
    ) for i, title in enumerate(titles)])


@pytest.mark.parametrize("started", [True, False])
def test_other_limit_applies_after_release_and_count(stack, started):  # noqa: F811
    repo, client = stack
    if started:
        publish(repo, [])
    _link(repo)
    _other_history(repo, ["강풍주의보 해제"] * 25 + ["강풍주의보 발표", "호우경보", "대설주의보"])
    for mode in ("", "&include_partial=true"):
        rows, info = _read(client, LATEST, "kind=alert&limit=1" + mode)
        assert [item["value_text"] for item in rows] == ["호우경보"]
        if mode:
            assert info["alert_context"]["total_count"] == 2
            assert info["alert_context"]["truncated"]
    for path in (LATEST, MARKERS + "&kind=alert&view=compact", NEARBY):
        rows, info = _read(client, path, "include_partial=true")
        assert [item["value_text"] for item in rows] == ["호우경보", "대설주의보"]
        assert info["alert_context"]["total_count"] == 2
        assert not info["alert_context"]["truncated"]


@pytest.mark.parametrize("started", [True, False])
def test_other_future_is_scheduled_and_cannot_hide_active(stack, started):  # noqa: F811
    repo, client = stack
    if started:
        publish(repo, [])
    _link(repo)
    _other_history(repo, ["강풍경보", "폭염주의보"], future=0)
    for path in (MARKERS, MARKERS + "&kind=alert&view=compact", LATEST, NEARBY, RESOLVE):
        rows, _ = _read(client, path)
        assert [item["value_text"] for item in rows] == ["폭염주의보"]
        rows, info = _read(client, path, "include_partial=true")
        assert [item["value_text"] for item in rows] == ["폭염주의보", "강풍경보"]
        assert rows[1]["alert_state"] == "scheduled" and rows[1]["valid_from"]
        assert info["alert_context"]["total_count"] == 2
        assert not info["alert_context"]["truncated"]
    rows, info = _read(client, LATEST, "kind=alert&limit=1&include_partial=true")
    assert rows[0]["value_text"] == "폭염주의보"
    assert info["alert_context"]["total_count"] == 2 and info["alert_context"]["truncated"]


@pytest.mark.parametrize("provider", ["other-provider", "python-kma-api"])
@pytest.mark.parametrize("surface", [
    NEARBY, RESOLVE, MARKERS, MARKERS + "&kind=alert&view=compact", LATEST, "pinvi",
])
def test_before_collection_releases_do_not_consume_default_budget(
    stack, tmp_path, surface, provider,  # noqa: F811
):
    repo, client = stack
    _link(repo)
    _other_history(
        repo, ["강풍주의보 해제"] * 101 + ["강풍주의보 발표", "호우경보", "대설주의보"],
        provider=provider,
    )
    if surface != "pinvi":
        alerts, parent = _read(client, surface)
    else:
        response = _client(repo, tmp_path).post(
            BATCH, json={"location_ids": ["a"], "sections": ["alerts"]}, headers=HEADERS,
        )
        assert response.status_code == 200
        parent = response.json()["data"]["items"][0]["alerts"]
        assert parent["status"] == "ok"
        alerts = parent["items"]
    assert [alert["value_text"] for alert in alerts] == ["호우경보", "대설주의보"]
    assert "alert_context" not in parent
    assert all("alert_state" not in alert for alert in alerts)


def test_before_collection_long_lived_release_and_limit(stack):  # noqa: F811
    repo, client = stack
    _link(repo)
    now = kst_now()
    provider = "python-kma-api"
    _other_history(repo, ["강풍주의보 해제"] * 21, provider=provider)
    repo.upsert_values([WeatherValue(
        location_id="a", provider=provider, dataset_key="other_weather_alerts",
        weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
        target_at=now - timedelta(days=days), value_text=title, source_record_key="history-src",
        valid_until=now + timedelta(days=1) if days >= 6 else None,
        payload={"raw": {"areaCode": area}},
    ) for days, title, area in [
        (4, "호우경보 해제", EXACT), (5, "대설주의보 해제", "elsewhere"),
        (6, "호우경보 발표", EXACT), (7, "대설주의보 발표", EXACT), (8, "한파경보", EXACT),
    ]])
    for path in (RESOLVE, MARKERS, NEARBY):
        alerts, _ = _read(client, path)
        assert [row["value_text"] for row in alerts] == ["대설주의보 발표", "한파경보"]
    for extra in ("", "&include_partial=true"):
        alerts, meta = _read(client, LATEST, "kind=alert&limit=1&provider=" + provider + extra)
        assert [row["value_text"] for row in alerts] == ["대설주의보 발표"]
        if extra:
            assert meta["alert_context"]["total_count"] == 2
            assert meta["alert_context"]["truncated"] is True
    assert not _read(client, LATEST, "kind=alert&provider=other-provider")[0]
