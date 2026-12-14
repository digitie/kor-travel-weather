"""운영 수집 예약의 위치·시간대·기본 상태."""

from dagster import DefaultScheduleStatus
from kortravelcommon.dagster_schedules import schedule_factory

LOCATION_NAME = "kortravelweather_dagster.definitions"

weather_schedule = schedule_factory(
    "weather", LOCATION_NAME, default_status=DefaultScheduleStatus.RUNNING,
)
