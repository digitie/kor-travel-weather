"""멈춘 동안 놓친 정규 tick을 별도 보충 schedule이 한 번 실행한다.

Weather 배포(Manager service release)는 실행 전에 Weather schedule·sensor를 pause하고 run이
끝나기를 기다렸다가, 배포가 끝나면 원래 상태로 되돌린다. Dagster는 schedule을 다시 켤 때 시작
시각(``start_timestamp``)을 그 순간으로 잡으므로 멈춘 동안의 tick은 따라잡지 않는다 — Dagster의
설계 동작이다. 2026-11-30 odroid 두 번의 배포(16:00–17:59, 19:47–20:16 KST)에서 weather
schedule 상태의 시작 시각이 재개 시각으로 바뀌었고 그 사이 tick은 기록 없이 빠졌다.

매시·더 잦은 schedule은 다음 tick이 한 시간 안에 온다. 지난 시각의 실황·측정값은 다음 tick이
받지 않으므로(최신 발표분만 받는다) 늦게 돌려도 되찾지 못한다. 3시간 이상 주기의 schedule은
하나가 빠지면 다음 정규 tick까지 갱신이 없다 — 하루 1회인 중기예보(18:30)가 빠지면 다음 날
18:30까지다. 그래서 이런 schedule에만 정규 tick 뒤 보충 schedule을 둔다.

규칙
- 정규 schedule은 그대로 둔다(cron·/status 다음 예정 시각·Manager watchdog 주기 모두 그대로).
  보충 시각은 ``<정규 이름>_catch_up`` schedule이 따로 갖는다.
- 보충 tick은 마지막 정규 tick을 실행한 run이 없을 때만 run을 만든다. 실패·취소
  run도 실행한 것이다 — 실패 재시도는 이 장치가 아니라 기존 재시도 경로의 몫이다(지역 원천의
  보충 tick은 SUCCESS 기준이라 실패도 다시 돌린다. ``definitions._regional_catch_up_gate``).
- 정규 tick 때 진행 중이던 run은 그 tick을 실행한 것으로 보지 않는다. coalescing이 그 tick을
  합쳤으므로 그 시각 발표분을 받은 run이 없다. 단기예보 run은 2시간 안팎이라 +1시간 보충 run이
  다음 정규 tick까지 돌 수 있다(2026-12-01 odroid 1시간 43분~2시간 12분). 이 run을 실행한 것으로
  보면 그 정규 tick 발표분이 다음 정규 tick까지 3시간 늦는다. 정규 tick마다 run은 여전히 하나다.
- 같은 job의 진행·대기 run이 있으면 ``coalescing_schedule``이 먼저 합친다.
- 정규 schedule이 멈춰 있으면 보충하지 않는다. 운영자가 일부러 끈 수집을 되살리지 않는다.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from dagster import DefaultScheduleStatus, RunsFilter, ScheduleDefinition
from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG
from kortravelcommon.dagster import coalescing_schedule

#: 보충 tick이 정규 tick을 덮었는지 볼 때 읽는 run 기록 수. 정규 tick 뒤에 만들어진 기록만 읽으므로
#: 보통 0~1건이다.
COVERING_RUN_LOOKUP_LIMIT = 20
#: 보충 schedule 이름 접미사.
CATCH_UP_SUFFIX = "_catch_up"


@dataclass(frozen=True, slots=True)
class CatchUpCron:
    """``M H1,H2,... * * *`` 정규 cron과 정규 tick마다 몇 시간 뒤에 보충 tick을 둘지."""

    minute: int
    regular_hours: tuple[int, ...]
    delays_hours: tuple[int, ...]
    timezone: str = "Asia/Seoul"

    def __post_init__(self) -> None:
        if type(self.minute) is not int or not 0 <= self.minute <= 59:
            raise ValueError("분은 0~59 정수여야 합니다.")
        hours = self.regular_hours
        if not hours or any(type(h) is not int or not 0 <= h <= 23 for h in hours):
            raise ValueError("정규 시각은 0~23 정수여야 합니다.")
        if list(hours) != sorted(set(hours)):
            raise ValueError("정규 시각은 중복 없이 오름차순이어야 합니다.")
        delays = self.delays_hours
        if not delays or any(type(d) is not int or d <= 0 for d in delays):
            raise ValueError("보충 지연은 양의 정수(시간)여야 합니다.")
        if list(delays) != sorted(set(delays)):
            raise ValueError("보충 지연은 중복 없이 오름차순이어야 합니다.")
        # 보충 tick은 자기 정규 tick과 다음 정규 tick 사이에만 둔다. 다음 정규 tick과 겹치거나
        # 넘으면 그 tick이 어느 정규 tick의 보충인지 흐려진다.
        gaps = [(b - a) % 24 or 24 for a, b in zip(hours, (*hours[1:], hours[0]), strict=True)]
        if delays[-1] >= min(gaps):
            raise ValueError("보충 지연은 정규 tick 사이 간격보다 짧아야 합니다.")

    @classmethod
    def from_regular(
        cls, regular_cron: str, delays_hours: Sequence[int], *, timezone: str = "Asia/Seoul"
    ) -> CatchUpCron:
        fields = regular_cron.split() if isinstance(regular_cron, str) else []
        if len(fields) != 5 or fields[2:] != ["*", "*", "*"]:
            raise ValueError(f"'M H1,H2 * * *' 형식의 정규 cron만 받습니다: {regular_cron}")
        try:
            minute = int(fields[0])
            hours = tuple(int(hour) for hour in fields[1].split(","))
        except ValueError:
            raise ValueError(f"분·시각이 정수 목록이 아닙니다: {regular_cron}") from None
        return cls(minute, hours, tuple(delays_hours), timezone)

    @property
    def regular_cron(self) -> str:
        return f"{self.minute} {','.join(map(str, self.regular_hours))} * * *"

    @property
    def catch_up_hours(self) -> tuple[int, ...]:
        hours = {
            (hour + delay) % 24 for hour in self.regular_hours for delay in self.delays_hours
        }
        return tuple(sorted(hours))

    @property
    def catch_up_cron(self) -> str:
        return f"{self.minute} {','.join(map(str, self.catch_up_hours))} * * *"

    def last_regular_tick(self, at: datetime) -> datetime:
        """``at``(aware) 이전·같은 가장 최근 정규 tick 시각(이 cron의 시간대)."""
        if at.tzinfo is None or at.utcoffset() is None:
            raise ValueError("tick 시각에는 timezone이 필요합니다.")
        local = at.astimezone(ZoneInfo(self.timezone))
        candidates = [
            (local - timedelta(days=days)).replace(
                hour=hour, minute=self.minute, second=0, microsecond=0
            )
            for days in (0, 1)
            for hour in self.regular_hours
        ]
        return max(candidate for candidate in candidates if candidate <= local)


def _epoch(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        # Dagster RunRecord 시각은 UTC다. 시간대 없는 값도 UTC로 읽는다.
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).timestamp()
    return float(value)


def scheduled_tick(record: Any) -> datetime | None:
    """Dagster가 정규·보충 run에 기록한 UTC ISO 시각. 수동 실행에는 태그가 없다."""
    tags = getattr(getattr(record, "dagster_run", None), "tags", None) or {}
    raw = tags.get(SCHEDULED_EXECUTION_TIME_TAG)
    if raw is None:
        return None
    scheduled = datetime.fromisoformat(raw)
    if scheduled.tzinfo is None:
        raise ValueError("예약 tick 시각에는 timezone이 필요합니다.")
    return scheduled


def covers_regular_tick(record: Any, regular_epoch: float, cron: CatchUpCron) -> bool:
    """예약 실행은 원래 tick을, 수동 실행은 생성 시각을 기준으로 판정한다."""
    scheduled = scheduled_tick(record)
    if scheduled is not None:
        return cron.last_regular_tick(scheduled).timestamp() == regular_epoch
    created = _epoch(record.create_timestamp)
    return created is not None and created > regular_epoch


def regular_schedule_running(
    instance: Any, *, schedule_name: str, location_name: str, default_running: bool
) -> bool:
    """정규 schedule이 지금 켜져 있는가. 저장된 상태 행이 없으면 code 기본값을 따른다.

    운영자가 정규 schedule만 끄고 보충 schedule을 남겨 두면, 보충이 매일 "정규 tick 뒤 run 없음"을
    보고 끈 수집을 대신 돌린다. 그래서 정규 schedule 상태를 본다. 저장소 오류는 그대로 올려 tick을
    실패시킨다(확인 실패를 켜짐으로 간주하지 않는다).
    """
    for state in instance.all_instigator_state():
        if (
            state.instigator_name == schedule_name
            and state.instigator_type.value == "SCHEDULE"
            and state.repository_selector.location_name == location_name
        ):
            return state.is_running
    return default_running


def missed_tick_gate(
    catch_up: CatchUpCron,
    job_name: str,
    *,
    regular_schedule_name: str,
    location_name: str,
    regular_default_running: bool,
) -> Callable[[Any], bool]:
    """정규 schedule이 켜져 있고 마지막 정규 tick을 실행한 run이 없을 때만 보충한다."""

    def should_execute(context) -> bool:
        if not regular_schedule_running(
            context.instance, schedule_name=regular_schedule_name, location_name=location_name,
            default_running=regular_default_running,
        ):
            context.log.info("%s가 멈춰 있어 보충하지 않습니다", regular_schedule_name)
            return False
        try:
            scheduled = context.scheduled_execution_time
        except Exception:
            scheduled = None
        # 시각 없는 수동 평가는 지금을 보충 시각으로 본다.
        regular = catch_up.last_regular_tick(scheduled or datetime.now(UTC))
        regular_utc = regular.astimezone(UTC)
        records = context.instance.get_run_records(
            # Dagster run storage는 이 시각의 tzinfo를 떼고 UTC 열과 비교한다. UTC로 넘긴다.
            filters=RunsFilter(job_name=job_name, created_after=regular_utc),
            limit=COVERING_RUN_LOOKUP_LIMIT,
        )
        for record in records:
            # 재시도에 예약 태그가 없어도 대상 선택과 똑같이 최초 실행의 구간을 본다.
            root_id = getattr(getattr(record, "dagster_run", None), "root_run_id", None)
            if root_id:
                record = context.instance.get_run_record_by_id(root_id) or record
            if covers_regular_tick(record, regular_utc.timestamp(), catch_up):
                return False
        context.log.info(
            "%s: 정규 tick(%s)을 실행한 run이 없어 놓친 tick을 보충합니다",
            job_name, regular.isoformat(),
        )
        return True

    return should_execute


def catch_up_schedule(
    *,
    regular: ScheduleDefinition,
    catch_up: CatchUpCron,
    project: str,
    location_name: str,
    **kwargs: Any,
) -> ScheduleDefinition:
    """``regular`` schedule의 보충 schedule. 정규와 같은 job·시간대, 보충 시각만의 cron."""
    if catch_up.regular_cron != regular.cron_schedule:
        raise ValueError(f"보충 기준 cron이 정규 schedule과 다릅니다: {regular.name}")
    if catch_up.timezone != regular.execution_timezone:
        raise ValueError(f"보충 시간대가 정규 schedule과 다릅니다: {regular.name}")
    job = regular.job
    return coalescing_schedule(
        project=project,
        location_name=location_name,
        name=f"{regular.name}{CATCH_UP_SUFFIX}",
        job=job,
        cron_schedule=catch_up.catch_up_cron,
        execution_timezone=catch_up.timezone,
        should_execute=missed_tick_gate(
            catch_up, job.name, regular_schedule_name=regular.name, location_name=location_name,
            regular_default_running=regular.default_status == DefaultScheduleStatus.RUNNING,
        ),
        description=(
            f"{regular.name}({catch_up.regular_cron})의 정규 tick이 빠졌을 때(배포 pause 등)만 "
            "run을 만드는 보충 schedule"
        ),
        **kwargs,
    )
