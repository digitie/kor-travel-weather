"""ADR-107 상세 상태 writer job — 서비스 export 승인 집합을 Valkey 세대로 옮긴다.

job 둘이다(데이터셋 묶음마다 실패 영역·주기가 다르다).

- ``weather_detail_state_current_job``(:26·:41): 위치·관측·세 구간 요약.
  Map W2(``weather_state_current`` :25·:40)가 같은 export를 읽은 1분 뒤라, Map 기본 화면(배지)과
  상세 팝업이 같은 승인 집합을 본다(사전 구성 :23·:38 페이지도 같이 쓴다). 최대 간격 45분이라
  공통 규칙상 dagster/priority 10(1시간 미만 상태 적재 — 소유자 예외가 아니다). run 상한(20분)이
  간격(15분)보다 길어도 coalescing schedule이 진행 중 tick을 합치고 writer 잠금이 겹쳐
  쓰기를 막는다.
- ``weather_detail_state_forecast_job``(매시 :18): 예보 네 style. 초단기예보(:00) 뒤.
  단기·중기·외부는 덜 자주 바뀌지만 값이 같으면 새 세대를 만들지 않고 확인 시각만 바꾼다.

실행 조건은 사전 구성 job과 같은 방식이다: Valkey URL과 서비스 export가 설정된 곳에서만 run을 만든다
(``should_execute``). 그래서 기본 RUNNING이어도 Valkey 없는 배포에는 run이 생기지 않는다.
한 데이터셋 실패는 나머지를 막지 않으며 run은 실패(Failure)로 끝나 경보가 된다. 실패한 데이터셋은
직전 세대를 그대로 두고, API는 writer 지연 상한(3시간)을 넘기면 DB에서 읽는다.

예보 job은 매시라 공통 규칙대로 5다.
"""

from __future__ import annotations

from typing import Any

from dagster import (
    DefaultScheduleStatus,
    Failure,
    op,
)
from kortravelcommon.dagster import RecoveryPolicy, coalescing_schedule
from kortravelcommon.dagster_runtime import single_process_job

from kortravelweather.detail_builder import (
    CURRENT_GROUP,
    FORECAST_GROUP,
    refresh_detail_state,
)
from kortravelweather.detail_state import DetailDataset
from kortravelweather.settings import WeatherSettings

from .capacity import capacity_tags

LOCATION_NAME = "kortravelweather_dagster.definitions"
CURRENT_JOB_NAME = "weather_detail_state_current_job"
FORECAST_JOB_NAME = "weather_detail_state_forecast_job"
CURRENT_CRON = "26,41 * * * *"
FORECAST_CRON = "18 * * * *"
#: 순회(수십 초~수 분)와 Valkey 쓰기에 여유를 둔 run 상한.
MAX_RUNTIME_SECONDS = 1_200
#: 공통 규칙: 관측 묶음은 1시간 미만 주기 상태 적재(10), 예보는 매시(5). 정본은 definitions의
#: ``JOB_PRIORITIES``(시험이 대조한다).
CURRENT_PRIORITY = "10"
FORECAST_PRIORITY = "5"
#: 정상 결과. ``not_ready``(승인 export가 아직 없음)·``locked``(다른 writer가 run 상한 안에서 쓰는
#: 중)도 정상이다. ``locked_stale``(잠금이 run 상한보다 오래됨 — 정규 run이 빠진다)은 실패다.
#: ``refused``(채워진 세대를 빈 집합으로 바꾸려 함)는 직전 세대를 지키지만 run을 실패로 알린다.
SUCCESS_OUTCOMES = frozenset({"swapped", "unchanged", "locked", "not_ready", "disabled"})

#: writer 잠금 TTL = run 상한 + 이 여유. 죽은 run의 잠금이 다음 정규 run 전에 풀린다.
LOCK_MARGIN_SECONDS = 300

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
    store = DetailStateStore(
        client, lock_max_hold=MAX_RUNTIME_SECONDS,
        lock_ttl=MAX_RUNTIME_SECONDS + LOCK_MARGIN_SECONDS,
    )
    repository = context.resources.weather_repository.create_repository()
    try:
        # run 상한에 도달해도 완료한 dataset과 마지막 순회 위치가 Dagster에 남는다.
        reports = refresh_detail_state(
            repository, settings, store, datasets, progress=context.log.info,
        )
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


def _tags(job_name: str, priority: str) -> dict[str, str]:
    return {**_POLICY.tags(project="weather", job_name=job_name), "dagster/priority": priority,
            **capacity_tags(job_name)}


@single_process_job(
    name=CURRENT_JOB_NAME,
    tags=_tags(CURRENT_JOB_NAME, CURRENT_PRIORITY),
    description="ADR-107: 위치·관측·세 구간 요약 export를 Valkey 상세 상태 세대로 교체한다.",
)
def weather_detail_state_current_job():
    weather_detail_state_current()


@single_process_job(
    name=FORECAST_JOB_NAME,
    tags=_tags(FORECAST_JOB_NAME, FORECAST_PRIORITY),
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
