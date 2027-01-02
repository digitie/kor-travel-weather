"""격자를 나눠 도는 원천은 한 바퀴 안에서는 정상이고, 차례를 놓친 격자는 지연이다."""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import insert, select, update
from test_frozen_service_exports import HEADERS, WeatherTarget, _client, _collect_forecast
from test_frozen_service_exports import repository as repository

from kortravelweather.export_heads import ExportHeads
from kortravelweather.export_inventory import export_inventory_table
from kortravelweather.export_inventory_selection import (
    CohortRotation,
    rotation_max_age,
    scope_limit,
    scope_max_age,
    source_expiry,
    source_max_age,
)
from kortravelweather.export_location_times import (
    LocationCounts,
    LocationTime,
    SourceTimes,
    _measured_at,
    bundle_max_age,
    count_locations,
    read_location_counts,
)
from kortravelweather.models import KST, WeatherLocation

URL = "/v1/service/exports/forecasts?style=ultra_short"
DATASET = "kma_ultra_short_forecast"
SOURCE = ("python-kma-api", DATASET)
GRIDS = 8
HOUR = timedelta(hours=1)
NOW = datetime(2026, 12, 26, 3, tzinfo=UTC)


@pytest.mark.parametrize(("dataset", "runs", "hours"), [
    ("kma_ultra_short_nowcast", 1, None),
    # 한 바퀴에 한 간격을 더해도 고정 상한(3시간)을 넘지 않는다.
    ("kma_ultra_short_nowcast", 2, None),
    ("kma_ultra_short_nowcast", 4, 5),
    # 초단기예보는 한 시간 전 발표를 받으므로 그만큼 더한다. 네 회차면 고정 상한(6시간)과 같다.
    ("kma_ultra_short_forecast", 4, None),
    ("kma_ultra_short_forecast", 5, 7),
    ("kma_ultra_short_forecast", 8, 10),
    ("kma_short_forecast", 4, 15),
    ("kma_short_forecast", 6, 21),
    # 한 바퀴가 만료(24시간)에 닿으면 상한은 만료보다 한 간격 짧은 데서 멈춘다.
    ("kma_short_forecast", 8, 21),
    ("kma_short_forecast", 18, 21),
    ("kma_ultra_short_nowcast", 60, 23),
    # 나눠 돌지 않는 원천에는 회차 수가 뜻이 없다.
    ("airkorea_realtime_measurement", 8, None),
])
def test_rotation_limit(dataset, runs, hours):
    limit = rotation_max_age(dataset, runs)
    assert limit == (None if hours is None else hours * HOUR)
    assert limit is None or source_max_age(dataset) < limit < source_expiry(dataset)


def test_only_rotating_locations_wait_for_a_cycle():
    rotation = CohortRotation.of([
        {"location_id": "fixed"}, {"location_id": "turn", "rotation_runs": 4},
    ])
    limits = {key: rotation.max_age("kma_short_forecast", key) for key in ("fixed", "turn", "wait")}
    assert limits == {"fixed": None, "turn": 15 * HOUR, "wait": 15 * HOUR}
    # 회차 수를 적지 않은 예전 선언은 고정 상한이다.
    old = CohortRotation.of([{"location_id": "fixed"}])
    assert old.runs == 1 and old.max_age("kma_short_forecast", "wait") is None


def test_snapshot_without_a_rotation_limit_keeps_the_fixed_limit():
    scope = {"dataset_key": "kma_short_forecast"}
    assert scope_max_age(scope) == source_max_age("kma_short_forecast")
    assert scope_limit(None) == {}
    assert scope_max_age({**scope, **scope_limit(15 * HOUR)}) == 15 * HOUR


def _times(**hours):
    return {key: LocationTime(NOW - age * HOUR, NOW - age * HOUR, 3 * HOUR)
            for key, age in hours.items()}


@pytest.mark.parametrize(("dataset", "ages", "requested", "runs", "counts"), [
    # 만료한 지점은 사라지지 않고 끊김으로 남는다.
    ("airkorea_realtime_measurement", {"a": 1, "b": 5, "c": 25}, "abc", 1, (3, 1, 1, 0, 1)),
    # 우리가 요청을 그만둔 지점은 원천의 문제가 아니라 어디에도 세지 않는다.
    ("airkorea_realtime_measurement", {"a": 1, "b": 5, "c": 25}, "ab", 1, (2, 1, 0, 0, 1)),
    # 다른 곳은 오는데 만료의 세 배보다 오래 못 받은 곳은 원천 미제공이다. 모두 끊겼으면 끊김이다.
    ("airkorea_realtime_measurement", {"a": 1, "b": 71, "c": 73}, "abc", 1, (2, 0, 1, 1, 1)),
    ("airkorea_realtime_measurement", {"a": 25, "b": 73}, "ab", 1, (2, 0, 2, 0, 0)),
    # 나눠 도는 격자는 최근 회차에 없어도 차례를 기다리는 것이다.
    ("kma_ultra_short_nowcast", {"a": 1, "b": 5, "c": 25}, "a", 4, (3, 1, 1, 0, 1)),
    ("kma_ultra_short_nowcast", {"a": 25, "b": 25}, "a", 4, (2, 0, 2, 0, 0)),
    # 한 응답에 다 주는 원천: 다른 지점은 왔는데 빠진 지점은 빼고, 통째로 끊기면 모두 끊김이다.
    ("krforest_mountain_weather", {"a": 1, "b": 80}, "ab", 1, (1, 0, 0, 1, 1)),
    ("krforest_mountain_weather", {"a": 80, "b": 80.4}, "ab", 1, (2, 0, 2, 0, 2)),
    # 최근 회차에서 빠진 지점은 아직 늦지 않았어도 받은 수에서 바로 빠진다.
    ("krforest_mountain_weather", {"a": 0, "b": 1}, "ab", 1, (2, 0, 0, 0, 1)),
])
def test_counts_keep_lost_locations_apart_from_dropped_ones(
    dataset, ages, requested, runs, counts,
):
    times = _times(**ages)
    targets = [{"location_id": key} for key in requested]
    assert count_locations(
        dataset, total=len(times), newest=max(at.collected_at for at in times.values()),
        late=times, now=NOW, targets=targets, rotation=CohortRotation(runs, frozenset()),
    ) == LocationCounts(*counts)


def test_groups_name_the_oldest_locations_of_each_state():
    late = _times(old=30, lost=25, slow=5, gone=80, **{f"d{i:02}": 4 for i in range(12)})
    groups = {group.state: group for group in count_locations(
        "airkorea_realtime_measurement", total=20, newest=NOW, late=late, now=NOW,
        targets=[{"location_id": key} for key in late], names={"old": "가"},
    ).groups}
    assert groups.keys() == {"lost", "delayed", "unsupplied"}
    assert groups["lost"].locations == (
        ("old", "가", NOW - 30 * HOUR), ("lost", "lost", NOW - 25 * HOUR),
    )
    assert groups["delayed"].count == 13 and len(groups["delayed"].locations) == 10
    assert groups["delayed"].locations[0][0] == "slow"
    # 최근 회차에 없지만 아직 늦지 않은 곳도 찾을 수 있다.
    (dropped,) = count_locations(
        "krforest_mountain_weather", total=2, newest=NOW, late=_times(b=2), now=NOW,
    ).groups
    assert (dropped.state, dropped.count, dropped.locations[0][0]) == ("dropped", 1, "b")


def test_a_grid_that_only_reports_missing_values_is_not_lost():
    counts = count_locations(
        "kma_ultra_short_nowcast", total=5, newest=NOW, late=_times(a=5, b=25, c=25), now=NOW,
        rotation=CohortRotation(4, frozenset()), missing={"a": True, "b": True},
    )
    # 결측만 주는 격자도 만료하기 전에는 값을 내므로 지연으로 센다.
    assert counts == LocationCounts(4, delayed=1, lost=1, unsupplied=1, received=2)


def test_a_location_whose_values_still_arrive_stays_lost():
    """응답에 값이 있으면 우리 쪽에서 끊긴 것이다. 아무리 오래돼도 원천 미제공으로 옮기지 않는다."""
    counts = count_locations(
        "airkorea_realtime_measurement", total=3, newest=NOW, late=_times(ours=80, theirs=80),
        now=NOW, targets=[{"location_id": key} for key in ("ours", "theirs")],
        missing={"ours": False},
    )
    assert counts == LocationCounts(2, lost=1, unsupplied=1, received=1)


@pytest.mark.parametrize(("received", "unsupplied", "shrunk"), [
    (100, 0, False), (70, 0, False), (69, 0, True),
    # 오래 빠져 전체 수에서 나간 지점도 줄어든 것으로 센다.
    (100, 60, True), (100, 40, False),
])
def test_a_large_drop_is_seen_even_when_runs_succeed(received, unsupplied, shrunk):
    assert LocationCounts(100, 0, 0, unsupplied, received).shrunk is shrunk
    # 몇 곳뿐인 원천은 판정하지 않는다.
    assert not LocationCounts(5, received=1).shrunk


def test_old_observation_is_delayed_even_when_just_collected():
    assert LocationTime(NOW, NOW - 4 * HOUR, 3 * HOUR).delayed(NOW)
    assert not LocationTime(NOW, NOW - 2 * HOUR, 3 * HOUR).delayed(NOW)


@pytest.mark.parametrize(("station", "stale"), [(1, False), (2.9, False), (3.1, True)])
def test_mixed_bundle_keeps_each_source_limit(station, stale):
    """격자는 네 시간이어도 정상이고 측정소는 세 시간을 넘으면 지연이다."""
    grid = LocationTime(NOW - 4 * HOUR, NOW - 4 * HOUR, 5 * HOUR)
    at = NOW - station * HOUR
    limit = bundle_max_age(
        [SourceTimes({"g": grid}), SourceTimes({"s": LocationTime(at, at, 3 * HOUR)})],
        grid.collected_at,
    )
    assert (NOW - grid.collected_at > limit) is stale
    assert bundle_max_age([], NOW) is None and bundle_max_age([SourceTimes()], None) is None


def _target(key, nx):
    return WeatherTarget(WeatherLocation(
        location_id=key, name=key, latitude=37.5, longitude=127, nx=nx, ny=127,
    ))


def _rotate(repository, root, *, runs=GRIDS):
    """매 회차 ``fixed`` 격자와 나눠 도는 격자 하나를 받는다."""
    for index in range(GRIDS):
        key = f"grid-{index}"
        _collect_forecast(
            repository, root, targets=[_target("fixed", 50), _target(key, 60 + index)],
            rotation_runs={key: runs},
        )


def _age(repository, ages):
    table = export_inventory_table(ExportHeads(repository).metadata)
    with repository.engine.begin() as connection:
        for location_id, age in ages.items():
            connection.execute(update(table).where(table.c.location_id == location_id).values(
                source_collected_at=datetime.now(UTC) - age,
            ))


def _read(repository, root):
    response = _client(repository, root).get(URL, headers=HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def _count(repository):
    metadata = ExportHeads(repository).metadata
    now = datetime.now(UTC)
    with repository.engine.connect() as connection:
        return read_location_counts(connection, metadata, {SOURCE}, now=now)[SOURCE]


def test_normal_rotation_is_ok_and_a_missed_grid_is_stale(repository, tmp_path):
    _rotate(repository, tmp_path)
    # 가장 오래된 격자는 한 바퀴를 막 채웠고, 받을 때 이미 한 시간 지난 발표였다.
    cycle = {f"grid-{i}": timedelta(hours=GRIDS + 1 - i, minutes=10) for i in range(GRIDS)}
    cycle["grid-7"] = cycle["fixed"] = timedelta(minutes=10)
    assert max(cycle.values()) > source_max_age(DATASET)
    _age(repository, cycle)
    normal = _read(repository, tmp_path)
    assert normal["meta"]["source_status"] == "ok"
    assert _count(repository) == LocationCounts(GRIDS + 1, received=GRIDS + 1)
    # 첫 격자가 자기 차례에 받지 못했다. 한 간격이 더 지나면 그 격자 때문에 지연이다.
    _age(repository, {"grid-0": timedelta(hours=GRIDS + 2, minutes=10)})
    missed = _read(repository, tmp_path)
    assert missed["meta"]["source_status"] == "stale"
    # 지연이어도 값은 빠지지 않는다.
    assert missed["items"] == normal["items"]
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1, received=GRIDS)


def test_a_grid_fetched_every_run_does_not_wait_for_a_cycle(repository, tmp_path):
    _rotate(repository, tmp_path)
    assert _read(repository, tmp_path)["meta"]["source_status"] == "ok"
    # 한 바퀴(8시간) 안이지만 매 회차 받는 격자라 고정 상한(6시간)으로 지연이다.
    _age(repository, {"fixed": timedelta(hours=7)})
    assert _read(repository, tmp_path)["meta"]["source_status"] == "stale"
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1, received=GRIDS)


def test_a_long_cycle_is_delayed_before_it_expires(repository, tmp_path):
    _rotate(repository, tmp_path, runs=60)
    _age(repository, {"grid-0": timedelta(hours=22)})
    assert _read(repository, tmp_path)["meta"]["source_status"] == "ok"
    _age(repository, {"grid-0": timedelta(hours=23, minutes=30)})
    assert _read(repository, tmp_path)["meta"]["source_status"] == "stale"
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1, received=GRIDS)
    # 만료하면 export에서는 빠지지만 전체 수에는 끊김으로 남는다.
    _age(repository, {"grid-0": timedelta(hours=25)})
    assert "grid-0" not in {item["location_id"] for item in _read(repository, tmp_path)["items"]}
    assert _count(repository) == LocationCounts(GRIDS + 1, lost=1, received=GRIDS)


def test_counts_use_the_revision_kept_with_the_approval(repository, tmp_path):
    """승인할 때 세대의 기준 시각을 함께 적는다. 받은 시각이 새로워도 옛 관측이면 지연이다."""
    _rotate(repository, tmp_path)
    metadata = ExportHeads(repository).metadata
    table, generations = (
        export_inventory_table(metadata), metadata.tables["weather_export_generations"]
    )
    with repository.engine.connect() as connection:
        rows = connection.execute(select(
            table.c.data_revision_at, generations.c.data_revision_at,
        ).join(generations, generations.c.generation_id == table.c.generation_id)).all()
    assert rows and all(kept == approved for kept, approved in rows)
    _age(repository, {"fixed": timedelta(minutes=10)})
    with repository.engine.begin() as connection:
        connection.execute(update(table).where(table.c.location_id == "fixed").values(
            data_revision_at=datetime.now(UTC) - 7 * HOUR,
        ))
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1, received=GRIDS)


@pytest.mark.parametrize(("value", "hours", "counts"), [
    ("-999", 1, LocationCounts(1, unsupplied=1, received=1)),
    # 값이 오는데 승인만 끊긴 격자는 끊김이다.
    ("3.5", 1, LocationCounts(2, lost=1, received=1)),
    # 응답도 오래됐으면 수집이 끊긴 것이다.
    ("-999", 30, LocationCounts(2, lost=1, received=1)),
])
def test_a_grid_whose_responses_are_all_missing_is_unsupplied(repository, value, hours, counts):
    from kortravelweather.repository import SourceRecordRow

    metadata = ExportHeads(repository).metadata
    source = ("python-kma-api", "kma_ultra_short_nowcast")
    now = datetime.now(UTC)
    catalog, table = metadata.tables["weather_locations"], export_inventory_table(metadata)
    categories = ("T1H", "REH", "RN1", "UUU", "VVV", "VEC", "WSD")
    for key, nx in (("sea", 37), ("land", 60)):
        repository.create_location(_target(key, nx).location)
    with repository.engine.begin() as connection:
        connection.exec_driver_sql("SET LOCAL session_replication_role = replica")
        for key, nx, age in (("sea", 37, 40), ("land", 60, 1)):
            assert connection.scalar(select(catalog.c.nx).where(catalog.c.location_id == key)) == nx
            connection.execute(insert(table).values(
                provider=source[0], dataset_key=source[1], location_id=key, namespace="n" * 64,
                generation_id=key, source_scope="s" * 64, latitude=37.5, longitude=127, nx=nx,
                ny=127, source_collected_at=now - age * HOUR, published_at=now,
            ))
        for index, (age, observed) in enumerate(((35, "3.5"), (hours, value))):
            connection.execute(insert(SourceRecordRow).values(
                source_record_key=f"r{index}", provider=source[0], dataset_key=source[1],
                source_entity_type="weather_response", source_entity_id="grid:37:127",
                raw_payload_hash=str(index) * 64, fetched_at=now - age * HOUR, imported_at=now,
                payload={"rows": [{"category": "PTY", "obsrValue": "0"}, *(
                    {"category": category, "obsrValue": observed} for category in categories
                )]},
            ))
    with repository.engine.connect() as connection:
        assert read_location_counts(connection, metadata, {source}, now=now) == {source: counts}


def test_a_grid_kma_answers_with_no_data_is_unsupplied(repository, tmp_path):
    """물었는데 기상청이 빈 응답을 준 격자는 수집이 끊긴 것이 아니다."""
    _rotate(repository, tmp_path)
    _age(repository, {"grid-0": timedelta(hours=25)})
    assert _count(repository) == LocationCounts(GRIDS + 1, lost=1, received=GRIDS)
    targets = [_target("fixed", 50), _target("grid-0", 60)]
    _collect_forecast(
        repository, tmp_path, targets=targets, rotation_runs={"grid-0": GRIDS},
        no_data_nx=60, expect="partial",
    )
    assert _count(repository) == LocationCounts(GRIDS, unsupplied=1, received=GRIDS)
    # 다음에 값을 받았는데도 승인이 늙어 있으면 우리 쪽에서 끊긴 것이다.
    _collect_forecast(repository, tmp_path, targets=targets, rotation_runs={"grid-0": GRIDS})
    _age(repository, {"grid-0": timedelta(hours=25)})
    assert _count(repository) == LocationCounts(GRIDS + 1, lost=1, received=GRIDS)


_EMPTY = {
    "pm10Value": "-", "pm25Value": "-", "o3Value": "-", "o3Flag": "통신장애",
    "no2Value": "-", "so2Value": None, "coValue": "-", "dataTime": None,
}
_UNSUPPLIED = LocationCounts(1, unsupplied=1, received=1)
_LOST = LocationCounts(2, lost=1, received=1)


def _kst(age: float) -> str:
    return (datetime.now(UTC) - age * HOUR).astimezone(KST).strftime("%Y-%m-%d %H:00")


@pytest.mark.parametrize(("measured", "stored", "responses", "counts", "approved"), [
    # 새로 저장된 빈 응답.
    ({}, 1, (1,), _UNSUPPLIED, 30),
    # 같은 빈 응답이 8시간 넘게 이어진다. 저장된 시각은 처음 받은 때에 머문다.
    ({}, 20, (20, 10, 1), _UNSUPPLIED, 30),
    # 오래전에 저장된 것과 똑같은 빈 응답이 다시 온다.
    ({}, 24 * 70, (24 * 70, 1), _UNSUPPLIED, 30),
    # 마지막 실행의 묶음 하나가 실패해도 그 앞 실행의 응답을 본다.
    ({}, 20, (3,), _UNSUPPLIED, 30),
    # 응답이 정말로 끊겼다. 앞서 빈 응답을 받았더라도 최근 실행에 없으면 끊김이다.
    ({}, 1, (), _LOST, 30),
    ({}, 20, (20, 10), _LOST, 30),
    # 새 값이 오는데 승인하지 못했으면 우리 쪽에서 끊긴 것이다.
    ({"o3Value": "21", "dataTime": lambda: _kst(1)}, 1, (1,), _LOST, 30),
    # 관측 시각을 읽지 못하면 원천 탓으로 넘기지 않는다.
    ({"o3Value": "21", "dataTime": "?"}, 1, (1,), _LOST, 30),
    # 오래 승인하지 못했어도 새 값이 오고 있으면 계속 끊김이다. 마지막 실행이 도는 중이거나 실패해
    # 아직 이 측정소의 응답이 없어도 앞선 실행이 근거다.
    ({"o3Value": "21", "dataTime": lambda: _kst(2)}, 2, (2,), _LOST, 80),
    ({}, 20, (2,), _UNSUPPLIED, 80),
    # 만료한 관측을 값까지 그대로 되풀이한다.
    ({"o3Value": "21", "dataTime": lambda: _kst(31)}, 29, (29, 10, 1), _UNSUPPLIED, 30),
])
def test_a_silent_station_is_judged_by_its_last_response(
    repository, measured, stored, responses, counts, approved,
):
    """에어코리아는 통신 장애인 측정소를 값 없이 준다. 같은 응답은 한 번만 저장된다."""
    from kortravelweather.repository import SourceRecordRow, SyncRunRow, SyncRunSourceRow

    metadata = ExportHeads(repository).metadata
    source = ("python-airkorea-api", "airkorea_realtime_measurement")
    now = datetime.now(UTC)
    table = export_inventory_table(metadata)
    payload = _EMPTY | {
        key: value() if callable(value) else value for key, value in measured.items()
    }
    for key, nx in (("quiet", 60), ("live", 61)):
        repository.create_location(_target(key, nx).location)
    with repository.engine.begin() as connection:
        connection.exec_driver_sql("SET LOCAL session_replication_role = replica")
        for key, age in (("quiet", approved), ("live", 1)):
            connection.execute(insert(table).values(
                provider=source[0], dataset_key=source[1], location_id=key, namespace="n" * 64,
                generation_id=key, source_scope="s" * 64, latitude=37.5, longitude=127,
                source_collected_at=now - age * HOUR, published_at=now,
            ))
        for key, age, body in (("quiet", stored, payload), ("live", 1, {"pm10Value": "9"})):
            connection.execute(insert(SourceRecordRow).values(
                source_record_key=key, provider=source[0], dataset_key=source[1],
                source_entity_type="airkorea_station", source_entity_id=key,
                raw_payload_hash="0" * 64, fetched_at=now - age * HOUR, imported_at=now,
                payload={"measurement": body},
            ))
        for age in {*responses, 1}:
            connection.execute(insert(SyncRunRow).values(
                run_id=f"run-{age}", provider=source[0], dataset_key=source[1],
                status="running" if age == 1 else "success",
                started_at=now - age * HOUR,
            ))
            for key in ("live", *(("quiet",) if age in responses else ())):
                connection.execute(insert(SyncRunSourceRow).values(
                    run_id=f"run-{age}", source_record_key=key, recorded_at=now - age * HOUR,
                ))
    with repository.engine.connect() as connection:
        found = read_location_counts(connection, metadata, {source}, now=now)[source]
    assert found == counts
    assert found.groups[0].locations[0][:2] == ("quiet", repository.get_location("quiet").name)


@pytest.mark.parametrize(("value", "expected"), [
    ("2026-12-25 16:00", datetime(2026, 12, 25, 7, tzinfo=UTC)),
    ("2026-12-25 24:00", datetime(2026, 12, 25, 15, tzinfo=UTC)),
    ("2026-12-25", None), ("-", None), (None, None),
])
def test_the_measured_hour_is_read_as_korean_time(value, expected):
    assert _measured_at(value) == expected


def test_counting_stops_when_its_whole_budget_is_spent(repository, monkeypatch):
    """상한은 문장마다가 아니라 한 번 세는 전체에 건다."""
    from kortravelweather import repository as module

    assert repository.location_counts([SOURCE]) == {}
    monkeypatch.setattr(module, "LOCATION_COUNTS_BUDGET_SECONDS", 0)
    with pytest.raises(TimeoutError):
        repository.location_counts([SOURCE])


@pytest.mark.parametrize(("asked", "statements"), [(["a"], 2), (["a", "b", "absent"], 4)])
def test_station_history_batches_only_the_unanswered_stations(repository, asked, statements):
    """최신 실행에서 찾으면 멈추고, 빠진 측정소만 앞선 실행을 묶어 찾는다."""
    from kortravelweather.export_location_times import _repeated_responses
    from kortravelweather.repository import SourceRecordRow, SyncRunRow, SyncRunSourceRow

    provider, dataset = "python-airkorea-api", "airkorea_realtime_measurement"
    checks = []
    with repository.engine.begin() as connection:
        for i in range(10):
            started = NOW - timedelta(minutes=i)
            connection.execute(insert(SyncRunRow).values(
                run_id=str(i), provider=provider, dataset_key=dataset,
                status="success", started_at=started,
            ))
            station = "a" if i in (0, 1) else "b"
            connection.execute(insert(SourceRecordRow).values(
                source_record_key=str(i), provider=provider, dataset_key=dataset,
                source_entity_type="airkorea_station", source_entity_id=station,
                raw_payload_hash=str(i) * 64, fetched_at=started, imported_at=NOW,
                payload={"index": i},
            ))
            connection.execute(insert(SyncRunSourceRow).values(
                run_id=str(i), source_record_key=str(i), recorded_at=started,
            ))
        rows = list(_repeated_responses(
            connection, provider, dataset, "airkorea_station", asked, NOW,
            lambda: checks.append(True),
        ))
    expected = [("a", NOW, {"index": 0})]
    if "b" in asked:
        expected.append(("b", NOW - timedelta(minutes=2), {"index": 2}))
    assert sorted(rows) == expected
    assert len(checks) == statements


def test_a_finished_run_is_read_only_once(repository):
    """끝난 실행의 응답은 바뀌지 않는다. 도는 실행과 새로 끝난 실행만 다시 읽는다."""
    from kortravelweather.export_location_times import _repeated_responses
    from kortravelweather.repository import SourceRecordRow, SyncRunRow, SyncRunSourceRow

    provider, dataset = "python-airkorea-api", "airkorea_realtime_measurement"
    memory = {}

    def run(connection, age, stations, *, finished=True):
        started = NOW - timedelta(minutes=age)
        connection.execute(insert(SyncRunRow).values(
            run_id=f"r{age}", provider=provider, dataset_key=dataset, started_at=started,
            status="success" if finished else "running",
            finished_at=started if finished else None,
        ))
        for station in stations:
            connection.execute(insert(SourceRecordRow).values(
                source_record_key=f"{station}{age}", provider=provider, dataset_key=dataset,
                source_entity_type="airkorea_station", source_entity_id=station,
                raw_payload_hash=f"{age:064}", fetched_at=started, imported_at=NOW,
                payload={"age": age},
            ))
            connection.execute(insert(SyncRunSourceRow).values(
                run_id=f"r{age}", source_record_key=f"{station}{age}", recorded_at=started,
            ))

    with repository.engine.begin() as connection:
        run(connection, 30, ["a"])
        run(connection, 20, ["b"])

        def read(asked=("a", "b", "gone"), *, limit=99):
            checks = []

            def before():
                checks.append(True)
                if len(checks) > limit:
                    raise TimeoutError

            found = {
                entity: payload["age"] for entity, _, payload in _repeated_responses(
                    connection, provider, dataset, "airkorea_station", asked, NOW, before, memory,
                )
            }
            return found, len(checks)

        # 첫 실행만 읽고 시간이 다 돼도 본 데까지는 남는다.
        with pytest.raises(TimeoutError):
            read(limit=2)
        assert read() == ({"a": 30, "b": 20}, 2)
        # 실행 목록만 읽는다. 어디에도 없는 측정소도 앞선 실행을 다시 뒤지지 않는다.
        assert read() == ({"a": 30, "b": 20}, 1)
        # 새로 찾는 측정소만 읽는다.
        assert read(("a", "b", "gone", "new")) == ({"a": 30, "b": 20}, 3)
        # 도는 실행은 끝날 때까지 매번 읽는다.
        run(connection, 10, [], finished=False)
        assert read() == ({"a": 30, "b": 20}, 2)
        assert read() == ({"a": 30, "b": 20}, 2)
        assert "r10" not in memory
        run(connection, 5, ["a", "gone"])
        assert read() == ({"a": 5, "b": 20, "gone": 5}, 3)
        assert read() == ({"a": 5, "b": 20, "gone": 5}, 2)
        # 오래된 실행은 기억에서도 지운다.
        connection.execute(update(SyncRunRow).where(SyncRunRow.run_id == "r30").values(
            started_at=NOW - timedelta(hours=9),
        ))
        read()
        assert "r30" not in memory
