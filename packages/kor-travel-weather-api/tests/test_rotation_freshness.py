"""격자를 나눠 도는 원천은 한 바퀴 안에서는 정상이고, 차례를 놓친 격자는 지연이다."""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import update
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
    _gone,
    bundle_max_age,
    read_location_times,
)
from kortravelweather.models import WeatherLocation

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
    ("kma_ultra_short_forecast", 4, None),
    ("kma_ultra_short_forecast", 8, 9),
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
    ("airkorea_realtime_measurement", {"a": 1, "b": 5, "c": 25}, "abc", 1, (3, 1, 1)),
    # 최근 회차가 요청하지 않은 지점은 원천이 더는 주지 않는 것이다.
    ("airkorea_realtime_measurement", {"a": 1, "b": 5, "c": 25}, "ab", 1, (2, 1, 0)),
    # 나눠 도는 격자는 최근 회차에 없어도 차례를 기다리는 것이다.
    ("kma_ultra_short_nowcast", {"a": 1, "b": 5, "c": 25}, "a", 4, (3, 1, 1)),
    ("kma_ultra_short_nowcast", {"a": 25, "b": 25}, "a", 4, (2, 0, 2)),
    # 한 응답에 다 주는 원천: 다른 지점은 왔는데 빠진 지점은 빼고, 통째로 끊기면 모두 끊김이다.
    ("krforest_mountain_weather", {"a": 1, "b": 80}, "ab", 1, (1, 0, 0)),
    ("krforest_mountain_weather", {"a": 80, "b": 81}, "ab", 1, (2, 0, 2)),
])
def test_counts_keep_lost_locations_apart_from_dropped_ones(
    dataset, ages, requested, runs, counts,
):
    times = _times(**ages)
    targets = [{"location_id": key} for key in requested]
    gone = _gone(dataset, times, targets, CohortRotation(runs, frozenset()), NOW)
    assert SourceTimes(times, gone).count(dataset, NOW) == LocationCounts(*counts)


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
        times = read_location_times(connection, metadata, {SOURCE}, now=now)[SOURCE]
    return times.count(DATASET, now)


def test_normal_rotation_is_ok_and_a_missed_grid_is_stale(repository, tmp_path):
    _rotate(repository, tmp_path)
    # 가장 오래된 격자는 한 바퀴를 막 채웠다(고정 상한 6시간은 이미 넘었다).
    cycle = {f"grid-{i}": timedelta(hours=GRIDS - i, minutes=10) for i in range(GRIDS)}
    cycle["grid-7"] = cycle["fixed"] = timedelta(minutes=10)
    assert max(cycle.values()) > source_max_age(DATASET)
    _age(repository, cycle)
    normal = _read(repository, tmp_path)
    assert normal["meta"]["source_status"] == "ok"
    assert _count(repository) == LocationCounts(GRIDS + 1)
    # 첫 격자가 자기 차례에 받지 못했다. 한 간격이 더 지나면 그 격자 때문에 지연이다.
    _age(repository, {"grid-0": timedelta(hours=GRIDS + 1, minutes=10)})
    missed = _read(repository, tmp_path)
    assert missed["meta"]["source_status"] == "stale"
    # 지연이어도 값은 빠지지 않는다.
    assert missed["items"] == normal["items"]
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1)


def test_a_grid_fetched_every_run_does_not_wait_for_a_cycle(repository, tmp_path):
    _rotate(repository, tmp_path)
    assert _read(repository, tmp_path)["meta"]["source_status"] == "ok"
    # 한 바퀴(8시간) 안이지만 매 회차 받는 격자라 고정 상한(6시간)으로 지연이다.
    _age(repository, {"fixed": timedelta(hours=7)})
    assert _read(repository, tmp_path)["meta"]["source_status"] == "stale"
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1)


def test_a_long_cycle_is_delayed_before_it_expires(repository, tmp_path):
    _rotate(repository, tmp_path, runs=60)
    _age(repository, {"grid-0": timedelta(hours=22)})
    assert _read(repository, tmp_path)["meta"]["source_status"] == "ok"
    _age(repository, {"grid-0": timedelta(hours=23, minutes=30)})
    assert _read(repository, tmp_path)["meta"]["source_status"] == "stale"
    assert _count(repository) == LocationCounts(GRIDS + 1, delayed=1)
    # 만료하면 export에서는 빠지지만 전체 수에는 끊김으로 남는다.
    _age(repository, {"grid-0": timedelta(hours=25)})
    assert "grid-0" not in {item["location_id"] for item in _read(repository, tmp_path)["items"]}
    assert _count(repository) == LocationCounts(GRIDS + 1, lost=1)
