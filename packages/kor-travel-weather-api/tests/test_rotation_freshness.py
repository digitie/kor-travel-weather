"""격자를 나눠 도는 원천은 한 바퀴 안에서는 정상이고, 차례를 놓친 격자는 지연이다."""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import update
from test_frozen_service_exports import HEADERS, WeatherTarget, _client, _collect_forecast
from test_frozen_service_exports import repository as repository

from kortravelweather.export_heads import ExportHeads
from kortravelweather.export_inventory import export_inventory_table
from kortravelweather.export_inventory_selection import (
    FRESHNESS_WINDOW,
    ROTATING_DATASETS,
    manifest_max_age,
    rotation_max_ages,
    source_max_age,
)
from kortravelweather.models import WeatherLocation

URL = "/v1/service/exports/forecasts?style=ultra_short"
GRIDS = 8


def _hours(limits):
    return {dataset: limit / timedelta(hours=1) for dataset, limit in limits.items()}


def test_limit_is_one_cycle_plus_one_interval():
    grids = {dataset: range(1000) for dataset in ROTATING_DATASETS}
    limits = rotation_max_ages(grids, dict.fromkeys(ROTATING_DATASETS, 300))
    # 네 회차로 한 바퀴 돈다. 초단기예보는 고정 상한(6시간)이 더 길어 바뀌지 않는다.
    assert _hours(limits) == {"kma_ultra_short_nowcast": 5, "kma_short_forecast": 15}
    # 한 바퀴를 놓친 격자는 다음 차례(두 바퀴) 전에 지연이 된다.
    assert all(limit < 2 * 4 * ROTATING_DATASETS[key] for key, limit in limits.items())


def test_limit_stays_fixed_without_rotation_and_never_passes_the_freshness_window():
    grids = {dataset: range(1000) for dataset in ROTATING_DATASETS}
    assert rotation_max_ages(grids, {}) == {}
    assert rotation_max_ages(grids, dict.fromkeys(ROTATING_DATASETS, 1000)) == {}
    assert rotation_max_ages({}, dict.fromkeys(ROTATING_DATASETS, 300)) == {}
    # 회차가 한 격자만 골랐더라도 지연을 끝없이 미루지 않는다.
    assert set(rotation_max_ages(grids, dict.fromkeys(ROTATING_DATASETS, 1)).values()) == {
        FRESHNESS_WINDOW
    }


@pytest.mark.parametrize("manifest", [{}, {"rotation_max_age_seconds": {"other": 1}}])
def test_snapshot_without_a_rotation_limit_keeps_the_fixed_limit(manifest):
    assert manifest_max_age(manifest, "kma_short_forecast") == source_max_age("kma_short_forecast")
    fixed = {"rotation_max_age_seconds": {"kma_short_forecast": 54000}}
    assert manifest_max_age(fixed, "kma_short_forecast") == timedelta(hours=15)


def _age(repository, ages):
    table = export_inventory_table(ExportHeads(repository).metadata)
    with repository.engine.begin() as connection:
        for location_id, age in ages.items():
            connection.execute(update(table).where(table.c.location_id == location_id).values(
                source_collected_at=datetime.now(UTC) - age,
            ))


def test_normal_rotation_is_ok_and_a_missed_grid_is_stale(repository, tmp_path):
    for index in range(GRIDS):  # 회차마다 격자 하나: 여덟 회차가 한 바퀴다.
        _collect_forecast(repository, tmp_path, targets=[WeatherTarget(WeatherLocation(
            location_id=f"grid-{index}", name=f"격자 {index}", latitude=37.5, longitude=127,
            nx=60 + index, ny=127,
        ))])
    # 가장 오래된 격자는 한 바퀴를 막 채웠다(고정 상한 6시간은 이미 넘었다).
    cycle = {f"grid-{i}": timedelta(hours=GRIDS - i, minutes=10) for i in range(GRIDS)}
    cycle["grid-7"] = timedelta(minutes=10)
    assert max(cycle.values()) > source_max_age("kma_ultra_short_forecast")
    _age(repository, cycle)
    normal = _client(repository, tmp_path).get(URL, headers=HEADERS)
    assert normal.status_code == 200, normal.text
    assert normal.json()["meta"]["source_status"] == "ok"
    # 첫 격자가 자기 차례에 받지 못했다. 한 간격이 더 지나면 그 격자 때문에 지연이다.
    _age(repository, {"grid-0": timedelta(hours=GRIDS + 1, minutes=10)})
    missed = _client(repository, tmp_path).get(URL, headers=HEADERS)
    assert missed.status_code == 200
    assert missed.json()["meta"]["source_status"] == "stale"
    # 지연이어도 값은 빠지지 않는다.
    assert missed.json()["items"] == normal.json()["items"]
