"""마커 특보 조회는 다른 구역 특보를 모델로 만들기 전에 거르되, 응답은 그대로다.

odroid(2026-11-10): 60개 위치 마커 한 묶음의 특보 그룹이 발표 관서 단위로 복제된 1,620행을
전부 모델로 만든 뒤 구역 판정에서 버려 9~16초가 걸렸다.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue


def _alert(
    location_id: str, index: int, area: str | None, at: datetime, title: str,
) -> WeatherValue:
    raw = {"areaCode": area} if area else {}
    return WeatherValue(
        location_id=location_id, provider="python-kma-api", dataset_key="kma_weather_alerts",
        weather_domain="weather_alert", forecast_style=ForecastStyle.OBSERVED, metric_key="ALERT",
        target_at=at - timedelta(minutes=index), value_text=title,
        payload={"stn_id": "108", "raw": raw, "n": index},
        source_record_key=f"alert-src-{location_id}",
    )


def _seed(api_client: TestClient) -> datetime:
    repo = api_client.app.state.repository
    now = datetime.now(UTC).replace(microsecond=0)
    repo.upsert_location(WeatherLocation(
        location_id="coded", name="구역 있음", latitude=37.5, longitude=127,
        metadata={"kma_alert_area_codes": ["land-a"]},
    ))
    repo.upsert_location(WeatherLocation(
        location_id="uncoded", name="구역 없음", latitude=37.6, longitude=127.1,
    ))
    values = []
    for location_id in ("coded", "uncoded"):
        repo.record_source(
            source_record_key=f"alert-src-{location_id}", provider="python-kma-api",
            dataset_key="kma_weather_alerts", source_entity_type="weather_response",
            source_entity_id=location_id, payload={"rows": []},
        )
        values += [
            # 같은 관서 목록이 위치마다 복제된다: 다른 구역 5건, 이 구역 발표·해제 각 1건.
            *(_alert(location_id, i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(5)),
            _alert(location_id, 10, "land-a", now, "강풍주의보 발표"),
            _alert(location_id, 11, "land-a", now - timedelta(hours=1), "호우주의보 해제"),
            _alert(location_id, 12, "land-a", now - timedelta(hours=2), "호우주의보 발표"),
        ]
    repo.upsert_values(values)
    return now


def test_alert_candidates_of_other_areas_are_not_hydrated(api_client: TestClient) -> None:
    _seed(api_client)
    repo = api_client.app.state.repository
    rows = repo.marker_values_many(["coded", "uncoded"], limit_per_location=80, kinds=["alert"])
    areas = {key: sorted(v.payload["raw"].get("areaCode", "") for v in vals)
             for key, vals in rows.items()}
    # 구역이 있는 위치: 이 구역 행(발표 2·해제 1)만 남고 다른 구역 5건은 모델이 되지 않는다.
    assert areas["coded"] == ["land-a", "land-a", "land-a"]
    # 구역 미확인 위치: 응답에 쓰이지 않으므로 표식용 1건만 남는다.
    assert len(rows["uncoded"]) == 1


def test_marker_alerts_and_unverified_flag_are_unchanged(api_client: TestClient) -> None:
    _seed(api_client)
    response = api_client.get(
        "/v1/weather/markers?location_id=coded&location_id=uncoded&kind=alert"
    )
    assert response.status_code == 200, response.text
    data = {item["location_id"]: item for item in response.json()["data"]}
    # 이 구역의 활성 특보만: 강풍주의보(발표). 호우주의보는 더 새 해제가 지운다.
    assert [alert["value_text"] for alert in data["coded"]["alerts"]] == ["강풍주의보 발표"]
    assert data["coded"]["alert_scope_unverified"] is False
    assert data["uncoded"]["alerts"] == []
    assert data["uncoded"]["alert_scope_unverified"] is True


def test_mixed_and_ordering_cases_keep_matched_alerts_and_flag(api_client: TestClient) -> None:
    """구역이 있는 위치에 구역 없는 행이 섞여도 matched는 남고 표식은 참이다.

    미확인 행이 matched보다 먼저 정렬돼도(더 최근) matched를 버리지 않는다.
    다른 제공처의 특보는 위치 일치로 matched다.
    """
    repo = api_client.app.state.repository
    now = datetime.now(UTC).replace(microsecond=0)
    repo.upsert_location(WeatherLocation(
        location_id="mixed", name="혼합", latitude=37.5, longitude=127,
        metadata={"kma_alert_area_codes": ["land-a"]},
    ))
    repo.record_source(
        source_record_key="alert-src-mixed", provider="python-kma-api",
        dataset_key="kma_weather_alerts", source_entity_type="weather_response",
        source_entity_id="mixed", payload={"rows": []},
    )
    repo.record_source(
        source_record_key="other-alert-src", provider="other-provider",
        dataset_key="other_weather_alerts", source_entity_type="weather_response",
        source_entity_id="mixed", payload={"rows": []},
    )
    repo.upsert_values([
        _alert("mixed", 0, None, now, "건조주의보 발표"),  # 가장 최근, 구역 없음
        _alert("mixed", 5, "land-a", now, "강풍주의보 발표"),
        *(_alert("mixed", 10 + i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(3)),
        WeatherValue(
            location_id="mixed", provider="other-provider", dataset_key="other_weather_alerts",
            weather_domain="weather_alert", forecast_style=ForecastStyle.OBSERVED,
            metric_key="ALERT", target_at=now - timedelta(minutes=2), value_text="폭염경보",
            payload={"stn_id": "x"}, source_record_key="other-alert-src",
        ),
    ])
    response = api_client.get("/v1/weather/markers?location_id=mixed&kind=alert")
    assert response.status_code == 200, response.text
    item = response.json()["data"][0]
    texts = sorted(alert["value_text"] for alert in item["alerts"])
    assert texts == ["강풍주의보 발표", "폭염경보"]
    assert item["alert_scope_unverified"] is True


def test_own_area_alert_is_not_crowded_out_by_newer_fanned_alerts(api_client: TestClient) -> None:
    """위치별 특보 예산은 구역을 거른 뒤에 적용한다(2026-11-10, 안전성 수정).

    예전에는 다른 구역의 더 최근 복제 특보 26건이 후보 예산(80 // 3종류 그룹)을 채워,
    그보다 오래된 이 구역의 활성 특보가 마커에서 사라졌다.
    """
    repo = api_client.app.state.repository
    now = datetime.now(UTC).replace(microsecond=0)
    repo.upsert_location(WeatherLocation(
        location_id="crowded", name="밀린 위치", latitude=37.5, longitude=127,
        metadata={"kma_alert_area_codes": ["land-a"]},
    ))
    repo.record_source(
        source_record_key="alert-src-crowded", provider="python-kma-api",
        dataset_key="kma_weather_alerts", source_entity_type="weather_response",
        source_entity_id="crowded", payload={"rows": []},
    )
    repo.upsert_values([
        *(_alert("crowded", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(40)),
        # 복제 특보 40건보다 오래됐지만 아직 활성인 이 구역 특보
        _alert("crowded", 60, "land-a", now, "한파주의보 발표"),
    ])
    six = "&".join(f"kind={kind}" for kind in (
        "observed", "nowcast", "ultra_short", "short", "mid", "alert",
    ))
    response = api_client.get(f"/v1/weather/markers?location_id=crowded&{six}")
    assert response.status_code == 200, response.text
    alerts = response.json()["data"][0]["alerts"]
    assert [alert["value_text"] for alert in alerts] == ["한파주의보 발표"]


def _crowd_location(repo, key: str, *, coded: bool) -> datetime:
    now = datetime.now(UTC).replace(microsecond=0)
    repo.upsert_location(WeatherLocation(
        location_id=key, name=key, latitude=37.5, longitude=127,
        metadata={"kma_alert_area_codes": ["land-a"]} if coded else {},
    ))
    repo.record_source(
        source_record_key=f"alert-src-{key}", provider="python-kma-api",
        dataset_key="kma_weather_alerts", source_entity_type="weather_response",
        source_entity_id=key, payload={"rows": []},
    )
    return now


_SIX = "&".join(f"kind={kind}" for kind in (
    "observed", "nowcast", "ultra_short", "short", "mid", "alert",
))


def test_old_but_valid_own_alert_behind_two_levels_of_fanned_alerts(api_client: TestClient) -> None:
    """3일보다 오래됐지만 valid_until이 남은 이 구역 특보가 복제 특보 120건 뒤에 있어도 보인다.

    첫 후보 조회(예산 26 × 4 = 104)로는 닿지 않아 한 번 넓혀야(416) 하고, 오래된 행은 활성
    fact 검산 경로로 들어온다.
    """
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "deep", coded=True)
    old = _alert("deep", 0, "land-a", now - timedelta(days=4), "대설경보 발표")
    repo.upsert_values([
        *(_alert("deep", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(120)),
        old.model_copy(update={"valid_until": now + timedelta(days=1)}),
    ])
    response = api_client.get(f"/v1/weather/markers?location_id=deep&{_SIX}")
    assert response.status_code == 200, response.text
    assert [a["value_text"] for a in response.json()["data"][0]["alerts"]] == ["대설경보 발표"]


def test_own_alerts_are_capped_at_the_budget_after_filtering(api_client: TestClient) -> None:
    """예산은 이 위치 특보에 적용된다: 이 구역 특보 30건 중 최신 26건만 후보가 된다."""
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "many", coded=True)
    repo.upsert_values([
        *(_alert("many", 2 * i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(30)),
        *(_alert("many", 2 * i + 1, "land-a", now, f"강풍주의보{i} 발표") for i in range(30)),
    ])
    rows = repo.marker_values_many(
        ["many"], limit_per_location=80,
        kinds=["observed", "nowcast", "ultra_short", "short", "mid", "alert"],
    )
    own = [r for r in rows["many"] if r.metric_key == "ALERT"]
    assert len(own) == 26
    assert all(r.payload["raw"]["areaCode"] == "land-a" for r in own)
    assert [r.value_text for r in own] == [f"강풍주의보{i} 발표" for i in range(26)]


def test_uncoded_location_does_not_widen_kma_reads(api_client: TestClient) -> None:
    """구역 정보가 없는 위치의 KMA 행은 모두 미확인이라 넓혀 읽어도 matched가 될 수 없다.

    넓게 읽기는 KMA 밖 제공처만 하고(여기서는 없음) 미확인 표식은 그대로다.
    """
    from sqlalchemy import event

    repo = api_client.app.state.repository
    now = _crowd_location(repo, "nocode", coded=False)
    repo.upsert_values([
        _alert("nocode", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(130)
    ])
    statements: list[tuple[str, dict]] = []

    def before(_conn, _cursor, statement, parameters, _context, _many):  # noqa: ANN001
        statements.append((statement, parameters))

    event.listen(repo.engine, "before_cursor_execute", before)
    try:
        response = api_client.get(f"/v1/weather/markers?location_id=nocode&{_SIX}")
    finally:
        event.remove(repo.engine, "before_cursor_execute", before)
    assert response.status_code == 200, response.text
    item = response.json()["data"][0]
    assert item["alerts"] == [] and item["alert_scope_unverified"] is True
    kma = [
        statement for statement, parameters in statements
        if "active_alert_candidates" in statement and "NOT IN" not in statement.upper()
    ]
    assert len(kma) == 1  # 표식 조회 하나뿐, KMA를 포함한 넓은 재조회는 없다
    # 130건이 있어도 fact는 표식 한 행만 읽는다. 구역 판정용 payload 조회도 없다.
    facts = [
        parameters["current_value_ids"] for statement, parameters in statements
        if "current_fact_keys" in statement
    ]
    assert [len(found) for found in facts] == [1]
    assert not any("scope_fact_keys" in statement for statement, _ in statements)


def _other_alert(key: str, at: datetime) -> WeatherValue:
    return WeatherValue(
        location_id=key, provider="other-provider", dataset_key="other_weather_alerts",
        weather_domain="weather_alert", forecast_style=ForecastStyle.OBSERVED,
        metric_key="ALERT", target_at=at, value_text="폭염경보", payload={"stn_id": "x"},
        source_record_key=f"other-src-{key}",
    )


def test_dedicated_alert_read_keeps_scope_and_reads_one_mark(api_client: TestClient) -> None:
    """``/nearby``와 서비스 상세의 특보 조회도 위치를 받으면 같은 규칙으로 거른다.

    구역이 있는 위치, 없는 위치, 특보가 없는 위치를 한 번에 묻는다.
    """
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "d-coded", coded=True)
    _crowd_location(repo, "d-uncoded", coded=False)
    _crowd_location(repo, "d-quiet", coded=False)
    repo.record_source(
        source_record_key="other-src-d-uncoded", provider="other-provider",
        dataset_key="other_weather_alerts", source_entity_type="weather_response",
        source_entity_id="d-uncoded", payload={"rows": []},
    )
    repo.upsert_values([
        *(_alert("d-coded", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(30)),
        _alert("d-coded", 40, "land-a", now, "한파주의보 발표"),
        *(_alert("d-uncoded", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(30)),
        _other_alert("d-uncoded", now - timedelta(minutes=50)),
    ])
    ids = ["d-coded", "d-uncoded", "d-quiet"]
    locations = {row.location_id: row for row in repo.get_locations_by_ids(ids)}
    rows = repo.alert_values_many(ids, limit_per_location=20, now=now, locations=locations)
    assert [row.value_text for row in rows["d-coded"]] == ["한파주의보 발표"]
    assert sorted(row.provider for row in rows["d-uncoded"]) == ["other-provider", "python-kma-api"]
    assert rows["d-quiet"] == []

    response = api_client.get("/v1/weather/nearby?lat=37.5&lon=127&limit=10")
    assert response.status_code == 200, response.text
    items = {item["location_id"]: item for item in response.json()["data"]}
    assert [a["value_text"] for a in items["d-coded"]["alerts"]] == ["한파주의보 발표"]
    assert items["d-coded"]["alert_scope_unverified"] is False
    assert [a["value_text"] for a in items["d-uncoded"]["alerts"]] == ["폭염경보"]
    assert items["d-uncoded"]["alert_scope_unverified"] is True
    assert items["d-quiet"]["alert_scope_unverified"] is False


def test_kindless_markers_scope_alerts_before_the_budget(api_client: TestClient) -> None:
    """kind 없는 마커(PinVi가 쓰는 경로)도 다른 구역 특보를 먼저 거르고 상한을 적용한다.

    예전에는 위치별 최신 80건(다른 구역 복제 포함)을 먼저 자르고 모델로 만든 뒤 API가 구역을
    걸러, 더 오래된 이 구역 활성 특보가 사라지고 다른 구역 행을 모두 수화했다.
    """
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless", coded=True)
    repo.upsert_values([
        *(_alert("kindless", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(90)),
        _alert("kindless", 120, "land-a", now, "한파주의보 발표"),
    ])
    rows = repo.marker_values_many(["kindless"], limit_per_location=80)
    alerts = [row for row in rows["kindless"] if row.metric_key == "ALERT"]
    assert [row.payload["raw"]["areaCode"] for row in alerts] == ["land-a"]
    response = api_client.get("/v1/weather/markers?location_id=kindless")
    assert response.status_code == 200, response.text
    assert [a["value_text"] for a in response.json()["data"][0]["alerts"]] == ["한파주의보 발표"]
    assert response.json()["data"][0]["alert_scope_unverified"] is False


def test_kindless_markers_keep_unverified_flag_for_uncoded_locations(
    api_client: TestClient,
) -> None:
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless-nocode", coded=False)
    repo.upsert_values([
        _alert("kindless-nocode", i, f"sea-{i}", now, f"풍랑주의보{i} 발표") for i in range(5)
    ])
    response = api_client.get("/v1/weather/markers?location_id=kindless-nocode")
    assert response.status_code == 200, response.text
    item = response.json()["data"][0]
    assert item["alerts"] == [] and item["alert_scope_unverified"] is True


def test_kindless_unverified_flag_survives_a_newer_unverified_release(
    api_client: TestClient,
) -> None:
    """미확인 표식 행은 활성 판정에 섞지 않는다. 더 새 미확인 해제가 표식을 지우지 않는다."""
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless-release", coded=False)
    repo.upsert_values([
        _alert("kindless-release", 0, None, now, "호우주의보 해제"),
        _alert("kindless-release", 5, None, now, "강풍주의보 발표"),
    ])
    response = api_client.get("/v1/weather/markers?location_id=kindless-release")
    assert response.status_code == 200, response.text
    item = response.json()["data"][0]
    assert item["alerts"] == [] and item["alert_scope_unverified"] is True


def test_kindless_other_area_release_does_not_cancel_own_alert(api_client: TestClient) -> None:
    """같은 관서·이름의 다른 구역 해제가 이 구역 발표를 지우지 않는다(구역을 먼저 거른다)."""
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless-cross", coded=True)
    repo.upsert_values([
        _alert("kindless-cross", 0, "sea-9", now, "강풍주의보 해제"),
        _alert("kindless-cross", 5, "land-a", now, "강풍주의보 발표"),
    ])
    response = api_client.get("/v1/weather/markers?location_id=kindless-cross")
    assert response.status_code == 200, response.text
    assert [a["value_text"] for a in response.json()["data"][0]["alerts"]] == ["강풍주의보 발표"]


def test_kindless_own_alert_behind_the_first_scan_is_found(api_client: TestClient) -> None:
    """첫 조회(상한 80 × 4 = 320)보다 뒤의 이 구역 특보는 넓힌 조회로 찾는다."""
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless-deep", coded=True)
    repo.upsert_values([
        *(_alert("kindless-deep", i, f"sea-{i}", now, f"풍랑주의보{i} 발표")
          for i in range(400)),
        _alert("kindless-deep", 450, "land-a", now, "한파주의보 발표"),
    ])
    response = api_client.get("/v1/weather/markers?location_id=kindless-deep")
    assert response.status_code == 200, response.text
    alerts = response.json()["data"][0]["alerts"]
    assert [a["value_text"] for a in alerts] == ["한파주의보 발표"]


def test_kindless_budget_applies_to_own_alerts_newest_first(api_client: TestClient) -> None:
    """상한(80)은 구역을 거른 뒤 이 위치 특보에 적용하고 최신부터 남긴다."""
    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless-many", coded=True)
    repo.upsert_values([
        *(_alert("kindless-many", 2 * i, f"sea-{i}", now, f"풍랑주의보{i} 발표")
          for i in range(90)),
        *(_alert("kindless-many", 2 * i + 1, "land-a", now, f"강풍주의보{i} 발표")
          for i in range(90)),
    ])
    rows = repo.marker_values_many(["kindless-many"], limit_per_location=80)
    own = [row for row in rows["kindless-many"] if row.metric_key == "ALERT"]
    assert {row.payload["raw"]["areaCode"] for row in own} == {"land-a"}
    expected = sorted(f"강풍주의보{i} 발표" for i in range(80))
    assert sorted(row.value_text for row in own) == expected


def test_kindless_uncoded_location_widens_only_other_providers(api_client: TestClient) -> None:
    """구역 없는 위치는 KMA 행을 넓혀 읽지 않는다. KMA 밖 특보는 넓혀서 찾는다."""
    from sqlalchemy import event

    repo = api_client.app.state.repository
    now = _crowd_location(repo, "kindless-uncoded", coded=False)
    repo.record_source(
        source_record_key="other-src-kindless-uncoded", provider="other-provider",
        dataset_key="other_weather_alerts", source_entity_type="weather_response",
        source_entity_id="kindless-uncoded", payload={"rows": []},
    )
    repo.upsert_values([
        *(_alert("kindless-uncoded", i, f"sea-{i}", now, f"풍랑주의보{i} 발표")
          for i in range(330)),
        WeatherValue(
            location_id="kindless-uncoded", provider="other-provider",
            dataset_key="other_weather_alerts", weather_domain="weather_alert",
            forecast_style=ForecastStyle.OBSERVED, metric_key="ALERT",
            target_at=now - timedelta(minutes=400), value_text="폭염경보",
            payload={"stn_id": "x"}, source_record_key="other-src-kindless-uncoded",
        ),
    ])
    statements: list[str] = []

    def before(_conn, _cursor, statement, _parameters, _context, _many):  # noqa: ANN001
        statements.append(statement)

    event.listen(repo.engine, "before_cursor_execute", before)
    try:
        response = api_client.get("/v1/weather/markers?location_id=kindless-uncoded")
    finally:
        event.remove(repo.engine, "before_cursor_execute", before)
    assert response.status_code == 200, response.text
    item = response.json()["data"][0]
    assert [a["value_text"] for a in item["alerts"]] == ["폭염경보"]
    assert item["alert_scope_unverified"] is True
    ranked = [s for s in statements if "limited_marker_alert_values" in s]
    assert len(ranked) == 2
    assert "NOT IN" not in ranked[0].upper() and "NOT IN" in ranked[1].upper()
