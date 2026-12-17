"""멈춘 동안 놓친 정규 tick의 보충 schedule(common ``kortravelcommon.dagster_catch_up``).

2026-11-30 odroid: Weather 배포 절차가 schedule을 pause했다가 되돌리자 Dagster가 시작 시각을
재개 시각으로 잡아 그 사이 tick을 따라잡지 않았다(16:00–17:59, 19:47–20:16 KST).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from dagster import DagsterInstance, DagsterRunStatus, DefaultScheduleStatus, build_schedule_context
from dagster._core.storage.dagster_run import DagsterRun
from kortravelcommon.dagster_catch_up import (
    CATCH_UP_SUFFIX,
    COVERING_RUN_LOOKUP_LIMIT,
    CatchUpCron,
    catch_up_schedule,
    covers_regular_tick,
    missed_tick_gate,
)
from kortravelweather_dagster import definitions

SEOUL = ZoneInfo("Asia/Seoul")
MID = definitions.MISSED_TICK_CATCH_UPS["kma_mid_forecast_publish_hours"]
SHORT = definitions.MISSED_TICK_CATCH_UPS["kma_short_forecast_publish_hours"]
RETENTION = definitions.MISSED_TICK_CATCH_UPS["daily_weather_retention"]


def _schedules() -> dict[str, object]:
    return {s.name: s for s in definitions.defs.get_repository_def().schedule_defs}


# --- 정의 ------------------------------------------------------------------------


def test_each_three_hourly_or_slower_regular_schedule_gets_one_catch_up_schedule() -> None:
    schedules = _schedules()
    assert set(definitions.MISSED_TICK_CATCH_UPS) == {
        "kma_short_forecast_publish_hours", "kma_mid_forecast_publish_hours",
        "daily_weather_retention",
    }
    for name, catch_up in definitions.MISSED_TICK_CATCH_UPS.items():
        regular = schedules[name]
        extra = schedules[f"{name}{CATCH_UP_SUFFIX}"]
        assert extra.job_name == regular.job_name, name
        assert extra.execution_timezone == regular.execution_timezone == "Asia/Seoul", name
        assert extra.cron_schedule == catch_up.catch_up_cron, name
        assert extra.default_status == DefaultScheduleStatus.RUNNING, name
        assert catch_up.regular_cron == regular.cron_schedule, name
    # 매시·더 잦은 schedule은 보충하지 않는다(다음 tick이 한 시간 안에 온다).
    for name in ("hourly_kma_ultra_short_forecast", "hourly_kma_ultra_short_nowcast",
                 "hourly_weather_export_maintenance", "regional_alert_events_every_five_minutes"):
        assert f"{name}{CATCH_UP_SUFFIX}" not in schedules, name


def test_regular_schedules_keep_their_crons() -> None:
    # Manager plane watchdog은 "k주기 동안 성공 없음"의 창을 cron 최대 간격으로 잡는다. 정규 cron에
    # 보충 시각을 섞으면 단기예보 창이 9.5시간에서 3.5시간으로 줄어 실패 한 번에 critical 경보가
    # 난다. 그래서 보충은 별도 schedule이고 정규 cron은 그대로다.
    schedules = _schedules()
    assert schedules["kma_short_forecast_publish_hours"].cron_schedule == (
        "15 2,5,8,11,14,17,20,23 * * *"
    )
    assert schedules["kma_mid_forecast_publish_hours"].cron_schedule == "30 18 * * *"
    assert schedules["daily_weather_retention"].cron_schedule == "45 1 * * *"


def test_catch_up_hours_fill_only_the_gap_before_the_next_regular_tick() -> None:
    assert MID.catch_up_cron == "30 0,19,20,21,22,23 * * *"
    assert SHORT.catch_up_cron == "15 0,1,3,4,6,7,9,10,12,13,15,16,18,19,21,22 * * *"
    assert RETENTION.catch_up_cron == "45 2,3,4 * * *"


@pytest.mark.parametrize(
    ("cron", "delays"),
    [
        ("*/5 * * * *", (1,)),
        ("15 * * * *", (1,)),
        ("30 18 * * 1", (1,)),
        ("30 18,6 * * *", (1,)),
        ("30 18 * * *", (0,)),
        ("30 18 * * *", (2, 1)),
        ("30 18 * * *", (24,)),
        # 단기예보는 3시간 간격이라 +3시간은 다음 정규 tick과 겹친다.
        ("15 2,5,8,11,14,17,20,23 * * *", (1, 3)),
    ],
)
def test_rejects_crons_whose_catch_up_ticks_would_be_ambiguous(cron, delays) -> None:
    with pytest.raises(ValueError):
        CatchUpCron.from_regular(cron, delays)


def test_catch_up_schedule_must_match_its_regular_schedule() -> None:
    regular = _schedules()["kma_mid_forecast_publish_hours"]
    common = {"project": "weather", "location_name": "kortravelweather_dagster.definitions"}
    with pytest.raises(ValueError):
        catch_up_schedule(
            regular=regular, catch_up=CatchUpCron.from_regular("30 6 * * *", (1,)), **common
        )
    with pytest.raises(ValueError):
        catch_up_schedule(
            regular=regular, catch_up=CatchUpCron.from_regular("30 18 * * *", (1,), timezone="UTC"),
            **common,
        )


def _at(hour: int, minute: int) -> datetime:
    return datetime(2026, 12, 1, hour, minute, tzinfo=SEOUL)


def test_last_regular_tick_crosses_midnight() -> None:
    assert MID.last_regular_tick(_at(0, 30)) == datetime(2026, 11, 30, 18, 30, tzinfo=SEOUL)
    assert MID.last_regular_tick(_at(18, 30)) == _at(18, 30)
    assert SHORT.last_regular_tick(_at(1, 15)) == datetime(2026, 11, 30, 23, 15, tzinfo=SEOUL)
    assert SHORT.last_regular_tick(_at(3, 15)) == _at(2, 15)
    assert RETENTION.last_regular_tick(_at(4, 45)) == _at(1, 45)
    # UTC로 받아도 KST 정규 tick을 돌려준다.
    utc = datetime(2026, 11, 30, 15, 30, tzinfo=UTC)  # 12-01 00:30 KST
    assert MID.last_regular_tick(utc) == datetime(2026, 11, 30, 18, 30, tzinfo=SEOUL)
    with pytest.raises(ValueError):
        MID.last_regular_tick(datetime(2026, 12, 1, 0, 30))


# --- gate ----------------------------------------------------------------------


LOCATION = "kortravelweather_dagster.definitions"
#: common 보충 gate는 이 project·location이 소유한 run만 덮은 run으로 센다(공유 plane의 다른 앱
#: 동명 job은 보충을 막지 않는다). 가짜 run은 location origin 없이 project tag로 소유를 밝힌다.
PROJECT = "weather"
OWNED_TAGS = {"kortravelcommon/project": PROJECT}


def _gate(default_running: bool = True):
    return missed_tick_gate(
        MID, "kma_mid_forecast_job", project=PROJECT,
        regular_schedule_name="kma_mid_forecast_publish_hours",
        location_name=LOCATION, regular_default_running=default_running,
    )


def _state(name: str, status: str, location: str = LOCATION, kind: str = "SCHEDULE"):
    return SimpleNamespace(
        instigator_name=name, instigator_type=SimpleNamespace(value=kind),
        repository_selector=SimpleNamespace(location_name=location),
        is_running=status != "STOPPED",
    )


class _Records:
    def __init__(self, records, states=()):
        self.records = records
        self.states = list(states)
        self.calls = []

    def all_instigator_state(self):
        return self.states

    def get_run_records(self, *, filters, limit, cursor=None):
        self.calls.append((filters, limit))
        return self.records


def _context(instance, scheduled):
    logs = []
    return SimpleNamespace(
        scheduled_execution_time=scheduled,
        instance=instance,
        log=SimpleNamespace(info=lambda *args: logs.append(args)),
    ), logs


def _run(tags=None, **fields):
    return SimpleNamespace(
        remote_job_origin=None, root_run_id=None, tags={**OWNED_TAGS, **(tags or {})}, **fields,
    )


def _record(created: datetime, ended: datetime | None = None):
    return SimpleNamespace(
        create_timestamp=created.astimezone(UTC),
        end_time=ended.timestamp() if ended else None,
        dagster_run=_run(),
    )


REGULAR = datetime(2026, 11, 30, 18, 30, tzinfo=SEOUL)
CATCH_UP = datetime(2026, 11, 30, 20, 30, tzinfo=SEOUL)


def test_catch_up_tick_runs_when_the_regular_tick_left_no_run() -> None:
    # 2026-11-30 배포 pause(19:47–20:16) 같은 창: 18:30 tick이 평가조차 안 됐다.
    yesterday = REGULAR - timedelta(days=1)
    instance = _Records([_record(yesterday, yesterday + timedelta(minutes=5))])
    context, logs = _context(instance, CATCH_UP)
    assert _gate()(context) is True
    [(filters, limit)] = instance.calls
    assert filters.job_name == "kma_mid_forecast_job"
    # 정규 tick 뒤에 만들어진 run만 본다. run storage는 tzinfo를 떼고 UTC 열과 비교하므로 UTC로
    # 넘겨야 한다.
    assert filters.created_after == REGULAR and filters.created_after.tzinfo == UTC
    assert filters.updated_after is None
    # 상태로 거르지 않는다 — 실패·취소도 실행한 것이다(아래 실제 저장소 시험의 FAILURE run).
    assert filters.statuses == [] and limit == COVERING_RUN_LOOKUP_LIMIT
    assert logs and "kma_mid_forecast_job" in logs[0]


def test_manual_evaluation_without_a_tick_time_checks_the_latest_regular_tick() -> None:
    class _NoTime(SimpleNamespace):
        @property
        def scheduled_execution_time(self):
            raise Exception("no tick time")

    instance = _Records([])
    context = _NoTime(instance=instance, log=SimpleNamespace(info=lambda *args: None))
    assert _gate()(context) is True
    [(filters, _)] = instance.calls
    assert filters.created_after == MID.last_regular_tick(datetime.now(UTC))


def test_run_created_after_the_regular_tick_counts_as_ran() -> None:
    created = REGULAR + timedelta(seconds=40)
    instance = _Records([_record(created, created + timedelta(minutes=5))])
    context, logs = _context(instance, CATCH_UP)
    assert _gate()(context) is False
    assert logs == []


def test_delayed_catch_up_does_not_cover_the_next_regular_tick():
    from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG

    gate = missed_tick_gate(
        SHORT, "kma_short_forecast_job", project=PROJECT,
        regular_schedule_name="kma_short_forecast_publish_hours",
        location_name=LOCATION, regular_default_running=True,
    )
    record = _record(_at(5, 20))
    tags = {SCHEDULED_EXECUTION_TIME_TAG: _at(4, 15).astimezone(UTC).isoformat()}
    record.dagster_run = _run()
    record.dagster_run.tags.update(tags)
    tags = record.dagster_run.tags
    context, _ = _context(_Records([record]), _at(6, 15))
    assert gate(context) is True
    retry = _record(_at(5, 45))
    retry.dagster_run = _run(root_run_id=None)
    retry.dagster_run.root_run_id = "original"
    context.instance.records = [retry]
    context.instance.get_run_record_by_id = lambda _: record
    assert gate(context) is True
    tags[SCHEDULED_EXECUTION_TIME_TAG] = _at(5, 15).isoformat()
    assert gate(context) is False


def test_run_still_going_at_the_regular_tick_does_not_count() -> None:
    # 2026-12-01 odroid: 배포 pause로 11:15 정규 tick이 빠져 12:15 보충 run이 돈다. 단기예보 run은
    # 2시간 안팎이라 14:15 정규 tick 때도 돌고 있으면 coalescing이 그 tick을 합친다. 그 run은 11시
    # 발표분만 받았으므로 15:15 보충이 14시 발표분을 받아야 한다(아니면 17:15 정규 tick까지 없다).
    gate = missed_tick_gate(
        SHORT, "kma_short_forecast_job", project=PROJECT,
        regular_schedule_name="kma_short_forecast_publish_hours",
        location_name=LOCATION, regular_default_running=True,
    )
    catch_up_run = _record(_at(12, 15), _at(14, 27))
    assert covers_regular_tick(catch_up_run, _at(14, 15).timestamp(), SHORT) is False
    context, logs = _context(_Records([catch_up_run]), _at(15, 15))
    assert gate(context) is True
    assert logs
    # 같은 run은 자기가 보충한 11:15 정규 tick은 덮는다(13:15 보충은 run을 만들지 않는다).
    context, logs = _context(_Records([catch_up_run]), _at(13, 15))
    assert gate(context) is False
    assert logs == []


def test_naive_run_timestamps_are_read_as_utc() -> None:
    created = (REGULAR + timedelta(minutes=1)).astimezone(UTC).replace(tzinfo=None)
    record = SimpleNamespace(create_timestamp=created, end_time=None, dagster_run=_run())
    assert covers_regular_tick(record, REGULAR.timestamp(), MID) is True


def test_does_not_run_a_collection_the_operator_stopped() -> None:
    # 정규 schedule만 끄고 보충을 남겨 두면 보충이 매일 끈 수집을 대신 돌릴 것이다.
    instance = _Records([], [_state("kma_mid_forecast_publish_hours", "STOPPED")])
    context, logs = _context(instance, CATCH_UP)
    assert _gate()(context) is False
    assert instance.calls == []
    assert logs and "kma_mid_forecast_publish_hours" in logs[0]


@pytest.mark.parametrize("status", ["RUNNING", "DECLARED_IN_CODE"])
def test_running_regular_schedule_lets_the_catch_up_check_runs(status) -> None:
    instance = _Records([], [_state("kma_mid_forecast_publish_hours", status)])
    context, _ = _context(instance, CATCH_UP)
    assert _gate()(context) is True
    assert len(instance.calls) == 1


def test_only_the_regular_schedule_of_this_location_decides() -> None:
    # 다른 location의 같은 이름 schedule·같은 이름 sensor·보충 schedule 자신의 상태는 보지 않는다.
    states = [
        _state("kma_mid_forecast_publish_hours", "STOPPED", location="other.location"),
        _state("kma_mid_forecast_publish_hours", "STOPPED", kind="SENSOR"),
        _state(f"kma_mid_forecast_publish_hours{CATCH_UP_SUFFIX}", "STOPPED"),
    ]
    context, _ = _context(_Records([], states), CATCH_UP)
    assert _gate()(context) is True
    # 행이 없으면 code 기본값을 따른다.
    context, _ = _context(_Records([]), CATCH_UP)
    assert _gate(default_running=False)(context) is False


# --- 실제 run storage·schedule ----------------------------------------------------


def _catch_up_tick_after(catch_up: CatchUpCron, now: datetime) -> datetime:
    return catch_up.last_regular_tick(now) + timedelta(hours=catch_up.delays_hours[0])


def test_gate_reads_real_run_storage() -> None:
    """RunsFilter(created_after=UTC)와 생성 시각 비교가 실제 run storage에서 맞다."""
    gate = _gate()
    scheduled = _catch_up_tick_after(MID, datetime.now(UTC))
    # ephemeral에는 schedule storage가 없다. 운영 instance처럼 둘 다 있는 임시 instance를 쓴다.
    with DagsterInstance.local_temp() as instance:
        context = SimpleNamespace(
            scheduled_execution_time=scheduled, instance=instance,
            log=SimpleNamespace(info=lambda *args: None),
        )
        assert gate(context) is True
        other = DagsterRun(job_name="kma_short_forecast_job", status=DagsterRunStatus.SUCCESS)
        instance.add_run(other)
        assert gate(context) is True
        foreign = DagsterRun(job_name="kma_mid_forecast_job", status=DagsterRunStatus.FAILURE,
                             tags={"kortravelcommon/project": "other"})
        instance.add_run(foreign)
        assert gate(context) is True  # 다른 앱의 동명 job run은 덮지 않는다(common 소유권).
        failed = DagsterRun(job_name="kma_mid_forecast_job", status=DagsterRunStatus.FAILURE,
                            tags=OWNED_TAGS)
        instance.add_run(failed)
        assert gate(context) is False


def test_gate_reads_the_real_stopped_regular_schedule_state() -> None:
    """운영자가 UI에서 끈 정규 schedule(저장된 STOPPED 행)을 실제 schedule storage에서 읽는다."""
    from dagster._core.definitions.run_request import InstigatorType
    from dagster._core.remote_origin import (
        GrpcServerCodeLocationOrigin,
        RemoteInstigatorOrigin,
        RemoteRepositoryOrigin,
    )
    from dagster._core.scheduler.instigation import (
        InstigatorState,
        InstigatorStatus,
        ScheduleInstigatorData,
    )

    def state(location: str, status: InstigatorStatus) -> InstigatorState:
        origin = RemoteInstigatorOrigin(
            repository_origin=RemoteRepositoryOrigin(
                code_location_origin=GrpcServerCodeLocationOrigin(
                    host="127.0.0.1", port=12206, location_name=location
                ),
                repository_name="__repository__",
            ),
            instigator_name="kma_mid_forecast_publish_hours",
        )
        return InstigatorState(
            origin, InstigatorType.SCHEDULE, status, ScheduleInstigatorData("30 18 * * *", None)
        )

    scheduled = _catch_up_tick_after(MID, datetime.now(UTC))
    with DagsterInstance.local_temp() as instance:
        context = SimpleNamespace(
            scheduled_execution_time=scheduled, instance=instance,
            log=SimpleNamespace(info=lambda *args: None),
        )
        instance.add_instigator_state(state("other.location", InstigatorStatus.STOPPED))
        assert _gate()(context) is True
        instance.add_instigator_state(state(LOCATION, InstigatorStatus.STOPPED))
        assert _gate()(context) is False


def test_mid_catch_up_schedule_runs_a_missed_tick_once() -> None:
    """실제 보충 schedule 평가(coalescing 포함).

    빠졌으면 보충, 실행했으면 skip, 진행 중이면 합친다.
    """
    schedule = _schedules()[f"kma_mid_forecast_publish_hours{CATCH_UP_SUFFIX}"]
    job = definitions.kma_mid_forecast_job
    tick = _catch_up_tick_after(MID, datetime.now(UTC))
    with DagsterInstance.local_temp() as instance:
        with build_schedule_context(instance=instance, scheduled_execution_time=tick) as context:
            assert len(schedule.evaluate_tick(context).run_requests) == 1
        instance.create_run_for_job(job, status=DagsterRunStatus.SUCCESS, tags={**job.run_tags})
        with build_schedule_context(instance=instance, scheduled_execution_time=tick) as context:
            ran = schedule.evaluate_tick(context)
    assert ran.run_requests == [] and ran.skip_message
    with DagsterInstance.local_temp() as instance:
        instance.create_run_for_job(job, status=DagsterRunStatus.STARTED, tags={**job.run_tags})
        with build_schedule_context(instance=instance, scheduled_execution_time=tick) as context:
            busy = schedule.evaluate_tick(context)
    assert busy.run_requests == [] and busy.skip_message
