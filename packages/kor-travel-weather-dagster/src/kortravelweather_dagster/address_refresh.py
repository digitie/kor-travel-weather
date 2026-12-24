"""6개월 주소 갱신과 수동 배치 재개."""

from kortravelcommon.address_dagster import address_refresh_definitions

from kortravelweather.address_refresh import (
    address_repository,
    address_source,
    configured,
    run_address_refresh,
)
from kortravelweather.settings import get_settings

from .location_schedules import LOCATION_NAME


def _run(force):
    settings = get_settings()
    with address_repository(settings) as repository:
        return run_address_refresh(repository, settings, force=force)


def _pending():
    settings = get_settings()
    with address_repository(settings) as repository:
        if not configured(settings, repository.engine):
            return False
        return address_source(repository).has_work(automatic=settings.address_refresh_auto_enabled)


address_refresh_job, address_refresh_sensor = address_refresh_definitions(
    project="weather",
    location_name=LOCATION_NAME,
    run=_run,
    pending=_pending,
)
