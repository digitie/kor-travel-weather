"""ADR-107 상세 상태 writer job — 서비스 export 승인 집합을 Valkey 세대로 옮긴다.

job 둘이다(데이터셋 묶음마다 실패 영역·주기가 다르다).

- ``weather_detail_state_current_job``(매시 :48): 위치·관측·세 구간 요약. 초단기실황(:20)·
  AirKorea(:35) 뒤, Map W2(:25·:40)·사전 구성(:23·:38)과 겹치지 않는 분.
- ``weather_detail_state_forecast_job``(매시 :18): 예보 네 style. 초단기예보(:00) 뒤.
  단기·중기·외부는 덜 자주 바뀌지만 값이 같으면 새 세대를 만들지 않고 확인 시각만 바꾼다.

실행 조건은 사전 구성 job과 같은 방식이다: Valkey URL과 서비스 export가 설정된 곳에서만 run을 만든다
(``should_execute``). 그래서 기본 RUNNING이어도 Valkey 없는 배포에는 run이 생기지 않는다.
한 데이터셋 실패는 나머지를 막지 않으며 run은 실패(Failure)로 끝나 경보가 된다. 실패한 데이터셋은
직전 세대를 그대로 두고, API는 writer 지연 상한(3시간)을 넘기면 DB에서 읽는다.

``dagster/priority``는 매시 주기라 공통 규칙대로 5다(1시간 미만이면 10이지만 소유자 예외다).
"""

from __future__ import annotations

from typing import Any

from dagster import (
    DefaultScheduleStatus,
    Failure,
    in_process_executor,
    job,
    op,
)
from kortravelcommon.dagster import RecoveryPolicy, coalescing_schedule

from kortravelweather.detail_builder import (
    CURRENT_GROUP,
    FORECAST_GROUP,
    refresh_detail_state,
)
from kortravelweather.detail_state import DetailDataset
from kortravelweather.settings import WeatherSettings

LOCATION_NAME = "kortravelweather_dagster.definitions"
CURRENT_JOB_NAME = "weather_detail_state_current_job"
FORECAST_JOB_NAME = "weather_detail_state_forecast_job"
CURRENT_CRON = "48 * * * *"
FORECAST_CRON = "18 * * * *"
#: 순회(수십 초~수 분)와 Valkey 쓰기에 여유를 둔 run 상한.
MAX_RUNTIME_SECONDS = 1_200
#: 매시 주기 — 공통 규칙(1시간 이상·하루 미만 = 5). 정본은 definitions의 ``JOB_PRIORITIES``.
RUN_PRIORITY = "5"
#: 정상 결과. ``not_ready``(승인 export가 아직 없음)·``locked``(다른 writer가 쓰는 중)도 정상이다.
#: ``refused``(채워진 세대를 빈 집합으로 바꾸려 함)는 직전 세대를 지키지만 run을 실패로 알린다.
SUCCESS_OUTCOMES = frozenset({"swapped", "unchanged", "locked", "not_ready", "disabled"})

_POLICY = RecoveryPolicy(MAX_RUNTIME_SECONDS, idempotent=True, infrastructure_retries=1)


def detail_state_policy() -> RecoveryPolicy:
    return _POLICY


def detail_state_enabled(settings: WeatherSettings) -> bool:
    return bool(
        settings.valkey_url is not None
        and settings.valkey_url.get_secret_value().strip()
        and settings.service_exports_enabled
        and settings.service_export_artifact_root is not None
    )


def run_detail_state(context: Any, datasets: tuple[DetailDataset, ...]) -> list[dict[str, Any]]:
    from kortravelweather.detail_store import DetailStateStore, DetailStoreError, make_client

    settings = WeatherSettings()
    if not detail_state_enabled(settings):
        context.log.info("Valkey 또는 서비스 export가 설정되지 않아 쓸 것이 없습니다.")
        return [{"dataset": d.name, "outcome": "disabled"} for d in datasets]
    try:
        # writer는 큰 HSET pipeline을 보내므로 API(0.5초)보다 긴 왕복 상한을 쓴다.
        client = make_client(settings, timeout=30.0)
    except DetailStoreError as exc:
        raise Failure(description=f"상세 상태 store 설정 오류({exc.failure_kind})") from None
    assert client is not None
    store = DetailStateStore(client)
    repository = context.resources.weather_repository.create_repository()
    try:
        reports = refresh_detail_state(repository, settings, store, datasets)
    finally:
        repository.engine.dispose()
        client.close()
    for report in reports:
        context.log.info(
            "weather_detail_state "
            + " ".join(f"{key}={value}" for key, value in sorted(report.items()))
        )
    metadata = {
        f"{report['dataset']}.{key}": str(value)
        for report in reports for key, value in report.items() if key != "dataset"
    }
    failed = [r["dataset"] for r in reports if r.get("outcome") not in SUCCESS_OUTCOMES]
    if failed:
        raise Failure(
            description=f"상세 상태 데이터셋 실패: {', '.join(failed)}", metadata=metadata,
        )
    context.add_output_metadata(metadata)
    return reports


@op(required_resource_keys={"weather_repository"})
def weather_detail_state_current(context) -> list[dict[str, Any]]:
    return run_detail_state(context, CURRENT_GROUP)


@op(required_resource_keys={"weather_repository"})
def weather_detail_state_forecast(context) -> list[dict[str, Any]]:
    return run_detail_state(context, FORECAST_GROUP)


def _tags(job_name: str) -> dict[str, str]:
    return {**_POLICY.tags(project="weather", job_name=job_name), "dagster/priority": RUN_PRIORITY}


@job(
    name=CURRENT_JOB_NAME,
    executor_def=in_process_executor,
    tags=_tags(CURRENT_JOB_NAME),
    description="ADR-107: 위치·관측·세 구간 요약 export를 Valkey 상세 상태 세대로 교체한다.",
)
def weather_detail_state_current_job():
    weather_detail_state_current()


@job(
    name=FORECAST_JOB_NAME,
    executor_def=in_process_executor,
    tags=_tags(FORECAST_JOB_NAME),
    description="ADR-107: 예보 네 style export를 Valkey 상세 상태 세대로 교체한다.",
)
def weather_detail_state_forecast_job():
    weather_detail_state_forecast()


def _should_execute(context) -> bool:
    return detail_state_enabled(WeatherSettings())


weather_detail_state_current_schedule = coalescing_schedule(
    project="weather",
    location_name=LOCATION_NAME,
    job=weather_detail_state_current_job,
    should_execute=_should_execute,
    name="weather_detail_state_current",
    cron_schedule=CURRENT_CRON,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)
weather_detail_state_forecast_schedule = coalescing_schedule(
    project="weather",
    location_name=LOCATION_NAME,
    job=weather_detail_state_forecast_job,
    should_execute=_should_execute,
    name="weather_detail_state_forecast",
    cron_schedule=FORECAST_CRON,
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
)

DETAIL_STATE_JOBS = (weather_detail_state_current_job, weather_detail_state_forecast_job)
DETAIL_STATE_SCHEDULES = (
    weather_detail_state_current_schedule, weather_detail_state_forecast_schedule,
)
