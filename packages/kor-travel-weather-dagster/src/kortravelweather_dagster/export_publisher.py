"""worker를 띄우지 않는 export publisher sensor. 등록만으로 활성화하지 않는다.

한 tick의 순서는 다음과 같다. 이미 처리한 진행(cursor)은 보존한다.

1. SUCCESS로 끝난 run의 현재 소유 attempt 승격(fresh phase) — 매 tick. 밀리면 현재 값이 예보보다
   먼저지만, 예보도 정해진 몫만큼 사이에 나간다(``FreshTurns``)
2. 남은 예산으로 attempt_id keyset sweep(재시도·죽은 worker 복구·나머지 후보)
3. 일별 집계(별도 예산)

sweep과 일별 집계는 매 tick이 아니라 ``SLOW_STAGE_INTERVAL_SECONDS``(5분)마다 돈다. 다만 앞
실행이 실패했거나 일이 남았으면(``has_more``·tick 상한으로 건너뜀) 다음 tick에 바로 다시 돈다 —
밀린 일과 실패는 예전처럼 매 tick 이어지고, 연속 실패 판정(``FAILING_TICKS_BEFORE_ERROR``)도
그대로다. 신선도는 fresh가 맡는다: 끝난 run의 새 회차는 여전히 1분 안에 공개된다(Map
current는 weather 공개 :20·:35 뒤 :25·:40에 읽는다). 2026-12-03 odroid tick은 평균 33초
(fresh 23초·sweep 7.5초·daily 2~5초)로 60초마다 돌아 duty 55%였고, sweep은 대부분 아직
준비 안 된(NOT_READY) 같은 후보를 매분 다시 판정했다.

일괄 퇴역과 참조 없는 artifact GC는 이 tick에 없다. ``export_maintenance``의 매시 job이
돈다(그 모듈 docstring의 2026-11-21..23 odroid 실측). 승격은 sensor에 남긴다: 승격은 하루
약 35,000세대(48시간 70,743)로 거의 매 tick(2,845 중 2,597) 일이 있어, job으로 옮기면
분마다 run이 생긴다(하루 1,440 run — CPU가 포화된 odroid의 run worker 기동 p50 30초).

오류 의미:

- lease 경합(다른 publisher)·같은 process의 평가 중·비활성 설정은 skip이다.
- 한 후보의 잠금·문장 시간 초과는 그 후보만 미룬다(skip 사유에 분류만 남긴다).
- 단계(fresh·sweep·daily)가 실패한 tick은 사유를 남기고 skip으로 끝내되, 같은 process에서
  ``FAILING_TICKS_BEFORE_ERROR``번 연달아 실패하면 tick을 **실패**로 올린다. 한 번의
  일시 문장 초과(48시간 1.2%)로 빨간 tick을 만들지 않으면서, 계속되는 장애는 몇 분 안에
  Dagster tick 실패로 보인다. 후보 처리가 DB 장애로 멈춘 tick(``tally.stopped``)과
  repository·lease 조회 자체의 예외는 바로 실패다.
- 실패 tick의 메시지에는 분류(SQLSTATE 분류·예외 클래스 이름)만 남긴다. 원문은 없다.
- 실패 tick은 Dagster가 cursor를 저장하지 않는다. 그래서 실패 tick이 진행한 sweep 위치는
  sensor process 메모리에 두고, 저장된 cursor가 그 tick이 읽은 값 그대로인 동안 다음 tick이
  그 위치부터 잇는다. daily만 계속 실패하는 경우(누락 artifact 등)처럼 실패 tick이 이어져도
  sweep(재시도·죽은 worker 복구)은 매 tick 같은 구간에 머물지 않고 다음 구간으로 간다.
  저장된 cursor가 바뀌었거나(운영자 reset 등) process가 다시 시작되면 저장된 cursor를 따른다.
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any
from uuid import UUID

from dagster import DefaultSensorStatus, RunsFilter, SensorDefinition, SkipReason, sensor
from sqlalchemy import text

from kortravelweather.export_collector import (
    DAILY_PRUNE_WORST_SECONDS,
    FreshTurns,
    PublisherTally,
    TickStatusProbe,
    dagster_status_lookup,
    failure_reason,
    publish_fresh_exports,
    publish_pending_exports,
    refresh_publisher_daily,
)
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings
from kortravelweather_dagster.location_schedules import CODE_SERVER_NAME

_TICK_SLOT = threading.BoundedSemaphore(1)
_LEASE_KEY = "kortravelweather:export-publisher:v1"
MINIMUM_INTERVAL_SECONDS = 60
#: 한 tick이 보는 후보 총량(fresh + sweep). 행 잠금 없는 NOT_READY 판정은 매우 싸다.
MAX_TICK_ATTEMPTS = 4096
#: 후보 조회 한 번에 가져오는 행 수. 처리는 한 후보씩 하므로 RAM 상한과 무관하다.
CANDIDATE_PAGE = 128
#: fresh는 데이터셋마다 줄을 세워 번갈아 게시하므로 한 줄에서는 조금씩 읽는다.
FRESH_PAGE = 32
#: source 예산 중 fresh phase가 먼저 쓸 수 있는 비율. 나머지는 sweep 몫이다.
FRESH_SHARE = 0.75
#: tick 전체의 상한(초). source 예산(기본·상한 30초) + daily 5초 + 일별 정리 한 문장 5초다.
#: GC·퇴역을 job으로 옮겨 45→40초로 줄였다. 마지막 문장 하나의 대기(5초)를 더해도
#: sensor 평가 gRPC 상한(운영 60초)에 15초 이상 남는다. source 예산(처리량)은 그대로다.
TICK_DEADLINE_SECONDS = 40
DAILY_BUDGET_SECONDS = 5
#: 단계 실패가 이만큼 연속이면 tick을 실패로 올린다(1분 tick이면 약 3분).
FAILING_TICKS_BEFORE_ERROR = 3
#: sweep·일별 집계의 기본 주기(초). 실패했거나 일이 남은 단계는 다음 tick에 바로 다시 돈다.
SLOW_STAGE_INTERVAL_SECONDS = 300
#: 이 process에서 연속으로 단계 실패가 난 tick 수. 정상 tick이면 0으로 돌아간다.
_FAILING_TICKS = [0]


class ExportPublisherTickError(RuntimeError):
    """Dagster tick 실패로 보일 publisher 오류. 메시지는 분류만 담는다."""


def _cursor(value: str | None) -> str | None:
    if value is None:
        return None
    if len(value) > 256:
        raise ValueError("publisher cursor가 올바르지 않습니다.")
    decoded = json.loads(value)
    if not isinstance(decoded, dict) or set(decoded) != {"v", "after"} or decoded["v"] != 1:
        raise ValueError("publisher cursor가 올바르지 않습니다.")
    after = decoded["after"]
    if after is not None and (not isinstance(after, str) or str(UUID(after)) != after):
        raise ValueError("publisher cursor가 올바르지 않습니다.")
    return after


@contextmanager
def _publisher_lease(repository: WeatherRepository) -> Iterator[bool]:
    """전용 connection 하나만 lease로 유지한다. business transaction은 보유하지 않는다.

    수동 publisher는 기존 CAS/file guard로 보호된다. PostgreSQL 이외 DB에서는
    자동 publisher를 실행하지 않으며 lease 연결 소실도 다음 tick에서 재시도한다.
    """
    if repository.engine.dialect.name != "postgresql":
        yield False
        return
    with repository.engine.connect() as connection:
        acquired = False
        try:
            with connection.begin():
                connection.execute(text("SET LOCAL statement_timeout = '2s'"))
                acquired = bool(connection.scalar(text(
                    "SELECT pg_try_advisory_lock(hashtextextended(:key, 0))"
                ), {"key": _LEASE_KEY}))
            yield acquired
        finally:
            if acquired:
                try:
                    with connection.begin():
                        connection.execute(text("SET LOCAL statement_timeout = '2s'"))
                        unlocked = connection.scalar(text(
                            "SELECT pg_advisory_unlock(hashtextextended(:key, 0))"
                        ), {"key": _LEASE_KEY})
                        if unlocked is not True:
                            connection.invalidate()
                except Exception:
                    # session lock가 pool에 남지 않도록 물리 연결까지 폐기한다.
                    connection.invalidate()
                    raise


def _repository(context, settings):
    resource = context.resources.weather_repository
    return WeatherRepository(
        resource.database_url or settings.database_url,
        export_status_enabled=settings.service_exports_enabled,
        application_name=CODE_SERVER_NAME,
        pool=settings.run_db_pool,
    )


def dagster_status_batch(instance) -> Callable[[Sequence[str]], Mapping[str, str]]:
    """여러 run의 정확한 상태 이름을 조회 한 번으로 읽는다. 없는 run은 결과에 없다."""

    def batch(run_ids: Sequence[str]) -> Mapping[str, str]:
        runs = instance.get_runs(filters=RunsFilter(run_ids=list(run_ids)))
        return {run.run_id: run.status.name for run in runs}

    return batch


class _Tick:
    """한 tick의 진행과 결과. 메시지에는 분류된 사유만 남긴다.

    ``context.log``에 한 번이라도 쓰면 Dagster가 그 회차의 로그 파일을 남긴다. 매분 도는 tick이라
    미룬 일이나 실패가 있을 때만 쓰고, 걸린 시간은 tick 메시지에 적는다.
    """

    def __init__(self, context, after: str | None):
        self.context = context
        self.after = after
        self.tally = PublisherTally()
        self.stage_reasons: Counter[str] = Counter()
        self.fresh = 0
        self.swept = 0
        self.sweep_ok = True
        self.daily: Mapping[str, Any] = {"processed": 0}
        self.stages: dict[str, float] = {}
        self.total = 0.0
        #: 이번 tick에 주기가 아니라 건너뛴 느린 단계(sweep·daily).
        self.idle: list[str] = []
        #: 이번 tick에 돌았고, 실패하지도 일이 남지도 않은 느린 단계 — 다음 실행은 주기 뒤다.
        self.settled: list[str] = []

    @contextmanager
    def stage(self, name: str) -> Iterator[None]:
        started = time.monotonic()
        try:
            yield
        finally:
            self.stages[name] = self.stages.get(name, 0.0) + time.monotonic() - started

    def defer(self, stage: str, reason: str) -> None:
        self.stage_reasons[f"{stage}:{reason}"] += 1
        self.context.log.warning(
            f"weather_export_publisher_deferred stage={stage} reason={reason}"
        )

    @property
    def failed_stages(self) -> list[str]:
        """실패한 단계 사유(``stage:reason``). 시간 상한으로 건너뛴 daily는 실패가 아니다."""
        return sorted(key for key in self.stage_reasons if key != "daily:tick_deadline")

    def message(self) -> str:
        results = self.tally.results
        detail = [
            f"fresh={self.fresh}",
            f"published={results.get('PUBLISHED', 0)}",
            f"not_ready={results.get('NOT_READY', 0)}",
            f"deferred={results.get('DEFERRED', 0)}",
        ]
        reasons = self.tally.reasons + self.stage_reasons
        if reasons:
            detail.append("reasons=" + ",".join(
                f"{key}:{count}" for key, count in sorted(reasons.items())
            ))
        if self.stages:
            detail.append("stages=" + ",".join(
                f"{name}:{seconds:.1f}" for name, seconds in (self.stages | {
                    "total": self.total,
                }).items()
            ))
        if self.idle:
            detail.append("idle=" + ",".join(self.idle))
        # 같은 후보를 fresh와 sweep이 둘 다 지나가도 한 번만 센다.
        return (
            f"export publisher: {len(self.tally.seen)}개 후보 확인, "
            f"일별 {self.daily['processed']}세대 확인 ({' '.join(detail)})"
        )


def _run_tick(
    tick: _Tick, repository, root, settings, *, due: frozenset[str] = frozenset({"sweep", "daily"}),
    turns: FreshTurns | None = None,
) -> None:
    """tick 전체를 ``TICK_DEADLINE_SECONDS`` 안에 둔다.

    source 예산은 일별 집계·정리의 최악 시간을 tick 상한에서 뺀 만큼만 쓴다. 마지막 후보의
    초과 대기로 상한이 가까워지면 일별 집계를 다음 tick으로 미룬다. ``due``에 없는 느린
    단계(sweep·daily)는 이번 tick에 돌지 않는다(모듈 docstring). sweep이 쉬는 tick은 source
    예산 전부를 fresh가 쓸 수 있다.
    """
    started = time.monotonic()
    hard = started + TICK_DEADLINE_SECONDS
    budget = min(
        float(settings.service_export_publisher_budget_seconds),
        TICK_DEADLINE_SECONDS - DAILY_BUDGET_SECONDS - DAILY_PRUNE_WORST_SECONDS,
    )
    source_deadline = started + budget
    probe = TickStatusProbe(
        dagster_status_lookup(tick.context.instance),
        dagster_status_batch(tick.context.instance),
    )
    sweep_due = "sweep" in due
    fresh_budget = min(
        budget * FRESH_SHARE if sweep_due else budget, source_deadline - time.monotonic(),
    )
    if fresh_budget > 0:
        with tick.stage("fresh"):
            try:
                tick.fresh = publish_fresh_exports(
                    repository, root, budget_seconds=min(fresh_budget, 60),
                    dagster_status=probe, limit=FRESH_PAGE,
                    max_candidates=MAX_TICK_ATTEMPTS, tally=tick.tally, turns=turns,
                ).processed
            except Exception as exc:
                tick.defer("fresh", failure_reason(exc))
    if sweep_due:
        drained = False
        with tick.stage("sweep"):
            while tick.fresh + tick.swept < MAX_TICK_ATTEMPTS and not tick.tally.stopped:
                remaining = source_deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    progress = publish_pending_exports(
                        repository, root, cursor=tick.after,
                        limit=min(CANDIDATE_PAGE, MAX_TICK_ATTEMPTS - tick.fresh - tick.swept),
                        budget_seconds=min(remaining, 60), dagster_status=probe, tally=tick.tally,
                    )
                except Exception as exc:
                    tick.sweep_ok = False
                    tick.defer("sweep", failure_reason(exc))
                    break
                tick.swept += progress.processed
                tick.after = progress.next_cursor
                if not progress.has_more:
                    drained = True
                    break
                if progress.processed == 0:
                    break
        # 한 바퀴를 끝냈을 때만 쉰다. 예산·총량 상한에 걸려 멈췄으면 다음 tick에 잇는다.
        if drained and tick.sweep_ok and tick.after is None:
            tick.settled.append("sweep")
    else:
        tick.idle.append("sweep")
    if "daily" not in due:
        tick.idle.append("daily")
    else:
        # source의 마지막 SQL/IO가 늦어져도 tick 상한 전이면 daily 기회를 빼앗지 않는다.
        remaining = hard - time.monotonic()
        if remaining > 0:
            with tick.stage("daily"):
                tick.daily = refresh_publisher_daily(
                    repository, root,
                    deadline=time.monotonic() + min(DAILY_BUDGET_SECONDS, remaining),
                    hard_deadline=hard,
                )
            if tick.daily.get("error"):
                tick.defer("daily", str(tick.daily["error"]))
            elif not tick.daily.get("has_more", True):
                tick.settled.append("daily")
        else:
            tick.stage_reasons["daily:tick_deadline"] += 1
    tick.total = time.monotonic() - started


def _verdict(tick: _Tick) -> str | None:
    """tick을 실패로 올릴 사유. 없으면 None(skip으로 끝낸다)."""
    if tick.tally.stopped:
        # 후보와 무관한 DB 장애가 연속 상한에 닿아 후보 처리를 멈췄다.
        _FAILING_TICKS[0] += 1
        return "candidate_processing_stopped:" + ",".join(sorted(tick.tally.reasons))
    failed = tick.failed_stages
    if not failed:
        _FAILING_TICKS[0] = 0
        return None
    _FAILING_TICKS[0] += 1
    if _FAILING_TICKS[0] >= FAILING_TICKS_BEFORE_ERROR:
        return f"{_FAILING_TICKS[0]}_consecutive_failing_ticks:" + ",".join(failed)
    return None


def build_export_publisher_sensor(
    *,
    settings_factory: Callable = WeatherSettings,
    repository_factory: Callable = _repository,
    slow_stage_interval_seconds: float = SLOW_STAGE_INTERVAL_SECONDS,
) -> SensorDefinition:
    """factory는 새 repository 소유권을 넘긴다. 모든 경로에서 dispose한다.

    ``slow_stage_interval_seconds``는 sweep·일별 집계의 주기다(모듈 docstring). 마지막으로
    "한 바퀴를 끝낸" 시각은 이 sensor 정의의 process 메모리에 둔다. process가 다시 시작되면
    첫 tick은 모든 단계를 돈다.

    source 예산(설정, 기본·상한 30초)과 daily 5초는 협력 예산이다. tick 전체는
    ``TICK_DEADLINE_SECONDS``(40초) 안에 둔다. 상한이 가까우면 일별 집계를 다음 tick으로
    미룬다. 마지막 문장 하나의 대기(statement 5초, 행 잠금 0.5초)까지 더해도 sensor gRPC
    60초 안이다.
    """
    # 실패 tick이 진행한 sweep 위치: (그 tick이 읽은 저장 cursor 원문, 끝난 sweep 위치).
    # Dagster가 실패 tick의 cursor를 저장하지 않으므로 이 sensor 정의의 process 메모리에 둔다.
    unsaved: list[tuple[str | None, str | None] | None] = [None]
    # 느린 단계가 마지막으로 한 바퀴를 끝낸(실패·남은 일 없이) monotonic 시각.
    settled_at: dict[str, float] = {}
    # 밀린 회차가 이어져도 fresh의 차례가 처음으로 돌아가지 않게 회차마다 이어 쓴다.
    turns = FreshTurns()

    def due_stages() -> frozenset[str]:
        now = time.monotonic()
        return frozenset(
            name for name in ("sweep", "daily")
            if name not in settled_at or now - settled_at[name] >= slow_stage_interval_seconds
        )

    @sensor(
        name="weather_export_publisher",
        minimum_interval_seconds=MINIMUM_INTERVAL_SECONDS,
        default_status=DefaultSensorStatus.STOPPED,
        required_resource_keys={"weather_repository"},
    )
    def publisher(context):
        repository = None
        acquired = False
        tick = None
        stored = context.cursor
        try:
            settings = settings_factory()
            root = settings.service_export_artifact_root
            if not settings.service_exports_enabled or root is None:
                return SkipReason("export publisher는 명시 활성화와 artifact root가 필요합니다.")
            if not root.is_absolute():
                return SkipReason("export artifact root는 절대 경로여야 합니다.")
            acquired = _TICK_SLOT.acquire(blocking=False)
            if not acquired:
                return SkipReason("이 프로세스에서 export publisher를 평가 중입니다.")
            try:
                saved = _cursor(stored)
            except (ValueError, TypeError):
                context.log.warning("weather_export_publisher_cursor_reset")
                saved = None
            after = saved
            if unsaved[0] is not None and unsaved[0][0] == stored:
                # 앞선 실패 tick이 진행한 sweep 위치다. 저장된 cursor가 그대로일 때만 잇는다.
                after = unsaved[0][1]
            repository = repository_factory(context, settings)
            with _publisher_lease(repository) as leased:
                if not leased:
                    return SkipReason("다른 publisher가 실행 중이거나 lease가 불명확합니다.")
                tick = _Tick(context, after)
                _run_tick(tick, repository, root, settings, due=due_stages(), turns=turns)
            finished = time.monotonic()
            for name in ("sweep", "daily"):
                if name in tick.settled:
                    settled_at[name] = finished
                elif name not in tick.idle:
                    # 돌았지만 실패했거나 일이 남았다: 다음 tick에 다시 돈다.
                    settled_at.pop(name, None)
            if tick.tally.left_sealed:
                # fresh가 승격을 시도했지만 공개하지 못한 후보는 ``sealed``로 남을 수 있고 fresh는
                # 다시 고르지 않는다. 같은 tick의 sweep도 이미 본 후보(``tally.seen``)라 건너뛴다.
                # 5분을 기다리지 않게 다음 tick에 sweep을 돌린다(Map :25 읽기 전 재시도).
                settled_at.pop("sweep", None)
            failure = _verdict(tick)
            if failure is not None:
                # 실패 tick은 cursor가 저장되지 않는다(모듈 docstring). 분류만 남긴다.
                raise ExportPublisherTickError(
                    f"export publisher tick 실패({failure}) — {tick.message()}"
                )
            # sweep이 정상으로 끝났거나, 위치가 저장된 cursor와 달라졌다면(이번 진행 또는 앞선
            # 실패 tick의 진행) 그 위치를 남긴다.
            if tick.sweep_ok or tick.after != saved:
                context.update_cursor(json.dumps(
                    {"v": 1, "after": tick.after}, separators=(",", ":"),
                ))
            unsaved[0] = None
            return SkipReason(tick.message())
        except ExportPublisherTickError:
            if tick is not None:
                unsaved[0] = (stored, tick.after)
            raise
        except Exception as exc:
            if tick is not None:
                unsaved[0] = (stored, tick.after)
            # DB URL/provider payload/token이 포함된 exception 원문을 남기지 않는다.
            # 정해진 분류(lock_timeout, statement_timeout, 클래스 이름 등)만 남기고,
            # 원래 예외 연결(__cause__)도 끊어 tick 오류 직렬화에 원문이 실리지 않게 한다.
            reason = failure_reason(exc)
            context.log.warning(f"weather_export_publisher_failed reason={reason}")
            raise ExportPublisherTickError(
                f"export publisher 평가 실패({reason})"
            ) from None
        finally:
            if repository is not None:
                try:
                    repository.engine.dispose()
                except Exception:
                    context.log.warning("weather_export_publisher_dispose_deferred")
            if acquired:
                _TICK_SLOT.release()

    return publisher


weather_export_publisher_sensor = build_export_publisher_sensor()
