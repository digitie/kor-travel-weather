"""Map 표준 프로필 export 페이지를 publisher 뒤 별도 유한 job으로 미리 만든다(호출 검토 A3).

publisher sensor(60초 tick)에 넣지 않는다. 사전 구성 한 번은 freeze 한 번 + 전체 페이지 조립이라
odroid에서 수십 초가 걸려 sensor tick 상한(40~45초)에 들어가지 않는다. 승격이 일어날 때마다 run을
만들지도 않는다(하루 수천 run·run worker 기동 비용, #289 판단과 같다).

대신 Map W2 소비 시각 직전에만 돈다. Map ``weather_state_current``는 매시 :25·:40(KST)이고
(map ``weather_state.py``), 이 job은 그 2분 전인 :23·:38에 돈다. 사이에 current 원천 승격이나
catalog 변경이 있으면 proof가 달라져 요청은 기존 freeze 경로로 간다(정확성은 그대로, 속도만 잃는다).
입력이 같으면 builder는 아무 것도 쓰지 않는다(no-op).

실행 조건은 #289의 정리 job과 같다(``export_maintenance.publisher_sensor_running``): export와
사전 구성이 켜져 있고 이 location의 publisher sensor가 RUNNING일 때만 run을 만든다(freeze로
publisher를 멈추면 사전 구성도 멈춘다).
"""

from __future__ import annotations

from time import monotonic
from typing import Any

from dagster import (
    DefaultScheduleStatus,
    Failure,
    op,
)
from kortravelcommon.dagster import RecoveryPolicy, coalescing_schedule
from kortravelcommon.dagster_runtime import single_process_job

from kortravelweather.export_prebuilt import (
    SUCCESS_OUTCOMES,
    build_current_profile,
    prebuild_enabled,
)
from kortravelweather.settings import WeatherSettings

JOB_NAME = "weather_export_prebuild_job"
SCHEDULE_NAME = "weather_export_prebuild"
LOCATION_NAME = "kortravelweather_dagster.definitions"
#: Map W2(:25·:40) 2분 전. 매시 KMA(:00·:05·:20)·AirKorea(:35)와 같은 분에 시작하지 않는다.
CRON_SCHEDULE = "23,38 * * * *"
#: builder 예산(600초)에 마지막 저장 문장(30초)과 여유를 더한 run 상한.
MAX_RUNTIME_SECONDS = 900
#: 공용 queue ``dagster/priority``. 공통 규칙대로면 export라 0이지만 소유자 결정(2026-11-26,
#: W-EXPORT-PREBUILT-TIMING 선택지 a)으로 상한 10을 쓰는 예외다. cron은 그대로 두고 queue 대기만
#: 줄인다 — :23·:38 build가 Map 첫 페이지(:25:30·:40:30 무렵) 전에 끝나야 쓸모가 있다. run은 1분
#: 안팎이고 시간당 2개라 같은 10(특보 발표 관측·다른 테넌트 수집)의 대기는 거의 늘지 않는다(근거
#: ``docs/architecture/export-prebuilt-pages.md`` "실행 시각과 승격 사이의 창").
#: 정본은 definitions의
#: ``JOB_PRIORITIES``이고 tests/test_run_priority.py가 이 값과 대조한다(순환 import라 상수로 둔다).
RUN_PRIORITY = "10"
#: 정상 결과. 배포 hook CLI와 같은 집합이다(``export_prebuilt.SUCCESS_OUTCOMES`` 설명 참고).
_SUCCESS = SUCCESS_OUTCOMES

_POLICY = RecoveryPolicy(MAX_RUNTIME_SECONDS, idempotent=True, infrastructure_retries=1)


def prebuild_policy() -> RecoveryPolicy:
    return _POLICY


def _query_family(exc: Exception) -> str:
    """SQL 원문·파라미터는 버리고 미리 정한 표 이름만 기록한다."""
    from sqlalchemy.exc import StatementError

    statement = exc.statement if isinstance(exc, StatementError) else None
    for name in (
        "generation_chunks", "scope_plans", "generations", "attempts", "heads",
        "artifacts", "approved_locations", "snapshots", "snapshot_refs",
        "prebuilt_pages", "prebuilt_builds",
    ):
        if statement and f"weather_export_{name}" in statement:
            return name
    return "other"


@op(required_resource_keys={"weather_repository"})
def weather_export_prebuild(context) -> dict[str, Any]:
    from kortravelweather.export_collector import failure_reason

    settings = WeatherSettings()
    if not prebuild_enabled(settings):
        context.log.info("export 또는 사전 구성이 꺼져 있어 만들 것이 없습니다.")
        return {"outcome": "disabled"}
    repository = context.resources.weather_repository.create_repository()
    started = monotonic()
    try:
        report = build_current_profile(repository, settings)
    except Exception as exc:
        # DB URL·SQL 파라미터가 담길 수 있는 원문 대신 분류만 남긴다.
        raise Failure(
            description=f"export 사전 구성 실패({failure_reason(exc)})",
            metadata={"query_family": _query_family(exc),
                      "seconds": round(monotonic() - started, 3)},
        ) from None
    finally:
        repository.engine.dispose()
    context.log.info(
        "weather_export_prebuild "
        + " ".join(f"{key}={value}" for key, value in sorted(report.items()))
    )
    metadata = {key: str(value) for key, value in report.items()}
    if report["outcome"] not in _SUCCESS:
        raise Failure(description=f"export 사전 구성 미완료({report['outcome']})",
                      metadata=metadata)
    context.add_output_metadata(metadata)
    return report


@single_process_job(
    name=JOB_NAME,
    # dagster/priority는 ``RUN_PRIORITY``(소유자 결정 예외 10) 설명을 본다. job tags에 달아
    # schedule·Launchpad·재실행 run이 모두 같은 값을 받는다.
    tags={**_POLICY.tags(project="weather", job_name=JOB_NAME), "dagster/priority": RUN_PRIORITY},
    description="Map 표준 프로필(current limit 2000) export 페이지를 publisher 뒤 미리 만든다.",
)
def weather_export_prebuild_job():
    weather_export_prebuild()


def _should_execute(context) -> bool:
    # 정리 job(#289)과 같은 판정을 쓴다: publisher를 멈추면 사전 구성도 멈춘다.
    from .export_maintenance import publisher_sensor_running

    return prebuild_enabled(WeatherSettings()) and publisher_sensor_running(context.instance)


weather_export_prebuild_schedule = coalescing_schedule(
    project="weather",
    location_name=LOCATION_NAME,
    job=weather_export_prebuild_job,
    should_execute=_should_execute,
    name=SCHEDULE_NAME,
    cron_schedule=CRON_SCHEDULE,
    execution_timezone="Asia/Seoul",
    # 기본 RUNNING이지만 publisher sensor가 RUNNING이고 export가 켜진 곳에서만 run을 만든다.
    default_status=DefaultScheduleStatus.RUNNING,
)
