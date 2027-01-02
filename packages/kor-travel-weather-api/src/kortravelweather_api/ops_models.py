"""Weather payload models for the shared operational console REST envelope."""

from __future__ import annotations

from typing import Any, Literal

from kortravelcommon.ops.models import Instant, OpsAllowedAction
from pydantic import BaseModel, ConfigDict, Field


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class OpsRunItem(_Model):
    run_id: str
    job_key: str
    status: str
    started_at: Instant | None = None
    ended_at: Instant | None = None
    duration_ms: int | None = None
    trigger_kind: str | None = None
    trigger_name: str | None = None


class OpsJobStats(_Model):
    runs: int
    success_rate: float | None = None
    avg_ms: int | None = None
    p95_ms: int | None = None


class OpsCatalogJob(_Model):
    job_key: str
    name: str
    last_runs: list[OpsRunItem]
    stats_7d: OpsJobStats
    next_run_at: Instant | None = None
    schedule_names: list[str]
    open_signatures: int
    allowed_actions: list[OpsAllowedAction] = Field(default_factory=list)


class OpsCatalogLocation(_Model):
    name: str
    load_status: str
    jobs: list[OpsCatalogJob]
    schedule_count: int
    sensor_count: int
    asset_count: int


class OpsCatalog(_Model):
    locations: list[OpsCatalogLocation]
    dagster_url: str | None = None


class OpsJobDetail(_Model):
    job: OpsCatalogJob
    trigger_counts_30d: dict[str, int]
    signature_counts_30d: dict[str, int]
    recent_runs: list[OpsRunItem]
    schedules: list[OpsSchedule]


class OpsRuns(_Model):
    items: list[OpsRunItem]


class OpsStep(_Model):
    step_key: str
    status: str
    started_at: Instant | None = None
    ended_at: Instant | None = None
    attempts: int = 0


class OpsRunDetail(_Model):
    run: OpsRunItem
    tags: dict[str, str]
    parent_run_id: str | None = None
    steps: list[OpsStep]
    signature: str | None = None
    failure_reason: str | None = None
    failure_message: str | None = Field(
        default=None, description="가린 대표 message(ops:logs scope일 때만)"
    )
    same_signature_count_30d: int | None = None
    allowed_actions: list[OpsAllowedAction]
    weather_sync_runs: list[dict[str, Any]] = Field(default_factory=list)
    failure: dict[str, Any] | None = None
    dagster_run_url: str | None = None


class OpsLogLine(_Model):
    at: Instant | None = None
    level: str
    step_key: str | None = None
    event_type: str | None = None
    message: str


class OpsRunEvents(_Model):
    items: list[OpsLogLine]
    step_counts: dict[str, int] = Field(description="이 쪽의 step별 줄 수(step 묶음 표시용)")
    error_counts: dict[str, int] = Field(description="이 쪽의 step별 ERROR 이상 줄 수")


class OpsSchedule(_Model):
    name: str
    kind: Literal["schedule", "sensor"]
    job_key: str | None = None
    status: str
    default_status: str | None = None
    code_location: str
    repository: str
    cron: str | None = None
    timezone: str | None = None
    flags: dict[str, bool]
    last_tick: dict[str, Any] | None = None
    next_tick_at: Instant | None = None
    allowed_actions: list[OpsAllowedAction]


class OpsSchedules(_Model):
    items: list[OpsSchedule]


class OpsFailureSignature(_Model):
    signature: str
    state: Literal["open", "acked", "muted", "resolved"]
    job_keys: list[str]
    reason: str | None = None
    step_key: str | None = None
    error_class: str | None = None
    sqlstate: str | None = None
    first_seen_at: Instant
    last_seen_at: Instant
    count_24h: int
    count_total: int
    last_run_id: str
    sample_message: str | None = None
    ack: dict[str, Any] | None = None
    mute_until: Instant | None = None
    delivery: dict[str, Any] | None = None
    allowed_actions: list[OpsAllowedAction]


class OpsFailures(_Model):
    items: list[OpsFailureSignature]


class OpsFailureOccurrence(_Model):
    run_id: str
    job_key: str
    at: Instant


class OpsFailureDetail(_Model):
    signature: OpsFailureSignature
    occurrences: list[OpsFailureOccurrence]


class OpsLocationSample(_Model):
    location_id: str
    name: str
    collected_at: str | None = Field(description="마지막으로 받은 시각")


class OpsLocationGroup(_Model):
    state: Literal["lost", "delayed", "dropped", "unsupplied"] = Field(description=(
        "lost: 만료해 값이 없음 · delayed: 늦었지만 값이 있음 · dropped: 최근 회차에는 없지만 아직 "
        "늦지 않음 · unsupplied: 원천 미제공"
    ))
    count: int = Field(ge=0, description="이 묶음의 지점 수")
    locations: list[OpsLocationSample] = Field(description="오래된 것부터 앞의 일부")


class OpsDatasetLocations(_Model):
    status: Literal["ok", "counting", "unknown"] = Field(description=(
        "counting은 센 값이 없어 세는 중이고 unknown은 세지 못했거나 마지막 값이 오래된 것이다. "
        "둘 다 수가 모두 null이다"
    ))
    total: int | None = Field(ge=0, description="수집하는 지점 수. 끊긴 지점도 센다")
    delayed: int | None = Field(ge=0, description="제때 받지 못했지만 아직 값을 내는 지점 수")
    lost: int | None = Field(
        ge=0, description="만료해 값을 내지 않는 지점 수. unsupplied는 세지 않는다",
    )
    unsupplied: int | None = Field(ge=0, description=(
        "받은 적은 있지만 원천이 더는 주지 않거나 결측만 주거나, 다른 지점은 오는데 만료의 세 배 "
        "넘게 받지 못한 지점 수. total에 들지 않는다"
    ))
    received: int | None = Field(ge=0, description=(
        "제때 받은 지점 수. 한 응답에 다 주는 원천은 가장 최근 회차에 들어 있던 지점 수"
    ))
    shrunk: bool | None = Field(description=(
        "받은 지점이 받은 적 있는 지점(total + unsupplied)보다 크게 적은가. 실행의 성공과 별개다"
    ))
    groups: list[OpsLocationGroup] = Field(
        default_factory=list, description="제때 받지 못한 지점을 까닭별로 묶은 것",
    )


class OpsDataset(_Model):
    dataset_key: str
    label: str
    state: Literal["fresh", "due", "stale", "failing", "unknown"]
    flags: dict[str, bool]
    policy: dict[str, Any]
    actual: dict[str, Any]
    consecutive_failures: int = 0
    allowed_actions: list[OpsAllowedAction] = Field(default_factory=list)
    locations: OpsDatasetLocations | None = Field(
        default=None,
        description=(
            "지점마다 받은 시각으로 센 지연. 지점별로 세지 않는 자료(특보, 측정소 목록)는 null."
        ),
    )


class OpsDatasets(_Model):
    items: list[OpsDataset]
    locations_counted_at: Instant | None = Field(default=None, description=(
        "보이는 지점 수 가운데 가장 먼저 센 때. 자료마다 따로 세며 경보 지표와 같은 값이다. 보이는 "
        "수가 없으면 마지막으로 센 때이고, 센 적이 없으면 null"
    ))


class OpsAction(_Model):
    action_id: str | None = Field(default=None, description="자기 동작일 때만(남의 키는 숨김)")
    action: str
    target_kind: str
    target_id: str
    result: str | None = Field(
        description="처리 중이면 null. 처리할 시간이 지났는데 결과가 없으면 unknown"
    )
    actor: str
    at: Instant


class OpsOverview(_Model):
    open_signatures: int
    running_runs: int
    stalled_runs: int
    stale_datasets: int
    recent_actions: list[OpsAction]
    recent_actions_scope: Literal["all", "own"] = Field(
        description="모두의 동작인지 자기 동작만인지"
    )
    active_runs: list[OpsRunItem]
    stalled_run_items: list[OpsRunItem]
