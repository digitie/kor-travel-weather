"""6개월 주소 갱신과 수동 배치 재개."""

from types import SimpleNamespace

from dagster import OpExecutionContext
from kortravelcommon.address_dagster import address_refresh_definitions
from kortravelcommon.collection_sampler import mark_current_run
from kortravelcommon.reverse_address import address_engine

from kortravelweather.address_refresh import address_source, configured, run_address_refresh
from kortravelweather.settings import get_settings

from .location_schedules import LOCATION_NAME


def _run(force):
    # 공용이 정의한 job이라 Weather resource를 쓰지 않는다. 부하를 셀 실행을 여기서 알린다.
    context = OpExecutionContext.get()
    mark_current_run(context.run_id, context.job_name)
    settings = get_settings()
    repository = SimpleNamespace(
        engine=address_engine(
            settings.database_url.replace("postgresql://", "postgresql+psycopg://", 1)
        )
    )
    try:
        return run_address_refresh(repository, settings, force=force)
    finally:
        repository.engine.dispose()


def _pending():
    settings = get_settings()
    repository = SimpleNamespace(
        engine=address_engine(
            settings.database_url.replace("postgresql://", "postgresql+psycopg://", 1)
        )
    )
    try:
        if not configured(settings, repository.engine):
            return False
        return address_source(repository).has_work(automatic=settings.address_refresh_auto_enabled)
    finally:
        repository.engine.dispose()


address_refresh_job, address_refresh_sensor = address_refresh_definitions(
    project="weather",
    location_name=LOCATION_NAME,
    run=_run,
    pending=_pending,
)
