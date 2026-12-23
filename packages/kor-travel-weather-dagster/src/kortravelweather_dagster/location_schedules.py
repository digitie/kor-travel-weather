"""운영 수집 예약의 위치·시간대·기본 상태와 관리 화면에서 바꾼 주기."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from dagster import DefaultScheduleStatus, ScheduleDefinition
from kortravelcommon.dagster_schedule_settings import load_schedule_settings
from kortravelcommon.dagster_schedules import schedule_factory
from kortravelcommon.schedule_settings import ScheduleSetting, read_settings
from sqlalchemy import Engine, NullPool, create_engine
from sqlalchemy.engine import make_url

from kortravelweather.collection_catalog import collection_catalog
from kortravelweather.repository import SCHEDULE_SETTINGS_TABLE
from kortravelweather.settings import WeatherSettings

LOCATION_NAME = "kortravelweather_dagster.definitions"
#: DB 접속 목록에서 실행(``dagster-run:…``)·API(``weather-api``)와 구분하는 이름.
CODE_SERVER_NAME = "weather-code-server"
CATALOG = collection_catalog(WeatherSettings())


def console_engine() -> Engine:
    """수집 화면의 주기와 사용량만 읽고 쓰는 연결. 오래 기다리지 않고 쓰지 않을 때 닫는다."""
    return create_engine(
        make_url(WeatherSettings().database_url).set(drivername="postgresql+psycopg"),
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={
            "connect_timeout": 3,
            "application_name": "weather-collection-console",
            "options": "-c statement_timeout=3000 -c lock_timeout=1000",
        },
    )


def _read_saved() -> Mapping[str, ScheduleSetting]:
    with console_engine().begin() as connection:
        return read_settings(connection, SCHEDULE_SETTINGS_TABLE)


#: 저장한 주기는 code server에서만 읽는다(common). 읽지 못하면 기본 주기로 싣는다.
SCHEDULE_SETTINGS = load_schedule_settings(_read_saved, CATALOG.specs)


def saved_schedule(
    build: Callable[..., ScheduleDefinition],
    *,
    name: str,
    cron_schedule: str,
    should_execute: Callable[[Any], bool] | None = None,
    **kwargs: Any,
) -> ScheduleDefinition:
    """``build``가 만드는 예약에 저장한 주기와 수집 화면이 읽는 표시를 싣는다."""
    return build(
        name=name,
        cron_schedule=SCHEDULE_SETTINGS.cron(name, cron_schedule),
        metadata=SCHEDULE_SETTINGS.metadata(name),
        should_execute=SCHEDULE_SETTINGS.should_execute(name, also=should_execute),
        **kwargs,
    )


_schedule = schedule_factory(
    "weather", LOCATION_NAME, default_status=DefaultScheduleStatus.RUNNING,
)


def weather_schedule(**kwargs: Any) -> ScheduleDefinition:
    return saved_schedule(_schedule, **kwargs)
