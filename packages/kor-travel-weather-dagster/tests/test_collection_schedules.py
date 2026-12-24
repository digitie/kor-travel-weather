"""수집 설명이 실제 예약과 같고, 저장한 주기가 예약에 실리는지."""

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from kortravelcommon.collection_spec import check_collections, locked_reason
from kortravelcommon.cron_period import cron_key
from kortravelcommon.dagster_schedule_settings import (
    DEFAULT_CRON_KEY,
    LABEL_KEY,
    load_schedule_settings,
)
from kortravelcommon.schedule_settings import ScheduleSetting
from kortravelweather_dagster import address_refresh, location_schedules
from kortravelweather_dagster.definitions import defs
from kortravelweather_dagster.location_schedules import CATALOG

from kortravelweather.collection_catalog import DEFAULT_CRONS, EDITABLE_DATASETS

NAME = "three_hourly_open_meteo_current_weather"


def test_every_schedule_is_described_with_its_real_cron():
    assert check_collections(CATALOG) == []
    real = {schedule.name: cron_key(schedule.cron_schedule) for schedule in defs.schedules}
    assert {name: cron_key(cron) for name, cron in DEFAULT_CRONS.items()} == real
    labels = {spec.schedule: spec.label for spec in CATALOG.specs}
    for schedule in defs.schedules:
        shown = {key: value.value for key, value in schedule.metadata.items()}
        assert shown[DEFAULT_CRON_KEY] == real[schedule.name]
        assert shown[LABEL_KEY] == labels[schedule.name]


def test_sensor_collections_name_a_real_sensor_and_its_job():
    real = {sensor.name: sensor for sensor in defs.sensors}
    assert CATALOG.sensors
    for spec in CATALOG.sensors:
        assert [target.name for target in real[spec.sensor].jobs] == [spec.job]


def test_address_refresh_tells_which_run_it_is(monkeypatch):
    """부하를 재려면 이 프로세스가 어느 실행인지 code server가 알아야 한다."""
    marked = []
    monkeypatch.setattr(address_refresh, "mark_current_run", lambda *args: marked.append(args))
    monkeypatch.setattr(address_refresh, "run_address_refresh", lambda *_, **__: {"status": "ok"})
    result = address_refresh.address_refresh_job.execute_in_process()
    assert result.success and marked == [(result.run_id, "address_refresh_job")]


def test_only_external_collections_can_be_changed():
    assert {
        spec.schedule for spec in CATALOG.specs if locked_reason(spec) is None
    } == set(EDITABLE_DATASETS)


def _saved(cron: str) -> ScheduleSetting:
    now = datetime(2026, 12, 23, tzinfo=UTC)
    return ScheduleSetting(
        schedule=NAME, cron=cron, base_cron=DEFAULT_CRONS[NAME], revision=3, applied_cron=None,
        applied_revision=None, applied_at=None, updated_at=now, updated_by="weather-admin",
        reason="시험",
    )


@pytest.mark.parametrize("readable", [True, False])
def test_saved_cron_is_loaded_and_unknown_settings_skip_the_run(monkeypatch, readable):
    """DB를 읽으면 저장한 주기를, 못 읽으면 기본 주기를 싣고 확인될 때까지 실행하지 않는다."""

    def read():
        if not readable:
            raise ConnectionError("fixture")
        return {NAME: _saved("47 0,6,12,18 * * *")}

    settings = load_schedule_settings(
        read, CATALOG.specs, pause_seconds=0, is_code_server=lambda: True
    )
    monkeypatch.setattr(location_schedules, "SCHEDULE_SETTINGS", settings)
    built = location_schedules.saved_schedule(
        lambda **kwargs: SimpleNamespace(**kwargs), name=NAME, cron_schedule=DEFAULT_CRONS[NAME],
        should_execute=lambda _context: True,
    )
    context = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None, info=lambda *_: None))
    assert built.cron_schedule == ("47 0,6,12,18 * * *" if readable else DEFAULT_CRONS[NAME])
    assert built.should_execute(context) is readable
