"""Interpret Weather's Dagster and bridge records as console views."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from kortravelcommon.ops.action_handler import ActionAccess
from kortravelcommon.ops.live import can_read_audit
from kortravelcommon.ops.redaction import redact_text

from .ops_actions import instigation, instigation_block, tags
from .ops_dagster import LOCATION, REPOSITORY
from .ops_models import OpsCatalogJob, OpsFailureSignature, OpsJobStats, OpsRunItem, OpsSchedule
from .ops_query import instant, iso
from .ops_redaction import WeatherRedaction

LOAD_STATES = {"LOADING", "LOADED"}
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
RUN_STATES = (
    "QUEUED",
    "NOT_STARTED",
    "STARTING",
    "STARTED",
    "SUSPENDED",
    "CANCELING",
    "SUCCESS",
    "FAILURE",
    "CANCELED",
    "MANAGED",
)
STALL_THRESHOLD = 600


def job_key(name: str) -> str:
    return f"{LOCATION}:{name}"


def normalize_job(value: str) -> str:
    return value.removeprefix(f"{LOCATION}:")


def run_item(node: dict[str, Any], summary: dict[str, Any] | None = None) -> OpsRunItem:
    saved = summary or {}
    start, end = node.get("startTime"), node.get("endTime")
    return OpsRunItem(
        run_id=node["runId"] if "runId" in node else saved["run_id"],
        job_key=job_key(node["jobName"]) if node.get("jobName") else saved["job_key"],
        status=node["status"] if "status" in node else saved["status"],
        started_at=instant(start if start is not None else saved.get("started_at")),
        ended_at=instant(end if end is not None else saved.get("ended_at")),
        duration_ms=(
            int((end - start) * 1000)
            if isinstance(start, (float, int)) and isinstance(end, (float, int)) and end >= start
            else saved.get("duration_ms")
        ),
        trigger_kind=saved.get("trigger_kind"),
        trigger_name=saved.get("trigger_name"),
    )


def stalled(row: dict[str, Any]) -> bool:
    update_time = row.get("updateTime") or row.get("startTime")
    return (
        row.get("status") == "STARTED"
        and isinstance(update_time, (int, float))
        and datetime.now(UTC).timestamp() - update_time > STALL_THRESHOLD
    )


def safe_tags(node: dict[str, Any], redaction: WeatherRedaction) -> dict[str, str]:
    # Omit application tag values that have no display contract, including raw run inputs.
    allowed = {
        "dagster/partition",
        "dagster/schedule_name",
        "dagster/sensor_name",
        "dagster/max_runtime",
        "kortravel/action_id",
    }
    values = tags(node)
    result = {key: redaction.message(value, 200) for key, value in values.items() if key in allowed}
    if (rid := values.get("kortravel/request_id")) is not None:
        safe = redaction.observation({"request_id": rid})
        result["kortravel/request_id"] = safe["request_id"][:200]
    return result


def schedule_items(repo: dict[str, Any], access: ActionAccess) -> list[OpsSchedule]:
    output = []
    for kind in ("schedule", "sensor"):
        for item in repo.get(kind + "s", []):
            status, state = instigation(item, kind)
            tick = next(iter(state.get("ticks") or []), None)
            next_at = (
                next(iter((item.get("futureTicks") or {}).get("results") or []), {})
                if kind == "schedule"
                else state.get("nextTick") or {}
            )
            names = [target.get("pipelineName") for target in item.get("targets") or []]
            name = (
                item.get("pipelineName")
                if kind == "schedule"
                else (names[0] if len(names) == 1 else None)
            )
            output.append(
                OpsSchedule(
                    name=item["name"],
                    code_location=LOCATION,
                    repository=REPOSITORY,
                    kind=kind,
                    job_key=job_key(name) if name else None,
                    status=status or "STOPPED",
                    default_status=item.get("defaultStatus"),
                    cron=item.get("cronSchedule"),
                    timezone=item.get("executionTimezone"),
                    flags={
                        "override": bool(
                            status and item.get("defaultStatus") and status != item["defaultStatus"]
                        ),
                        "overdue": False,
                    },
                    last_tick={
                        "status": tick["status"],
                        "at": iso(tick.get("timestamp")),
                        "run_id": next(iter(tick.get("runIds") or []), None),
                    }
                    if tick
                    else None,
                    next_tick_at=instant(next_at.get("timestamp")),
                    allowed_actions=[
                        action
                        for op, start in (("start", True), ("stop", False))
                        for action in access.allowed(
                            f"{kind}.{op}", instigation_block(item, kind, start)
                        )
                    ],
                )
            )
    return sorted(output, key=lambda item: (item.kind, item.name))


def catalog_job(
    job: dict[str, Any],
    schedules: list[OpsSchedule],
    history: list[dict[str, Any]],
    stats: dict[str, Any],
    signatures: int,
    access: ActionAccess,
) -> OpsCatalogJob:
    key = job_key(job["name"])
    matching = [item for item in schedules if item.kind == "schedule" and item.job_key == key]
    next_at = min(
        (item.next_tick_at for item in matching if item.status == "RUNNING" and item.next_tick_at),
        default=None,
    )
    return OpsCatalogJob(
        job_key=key,
        name=job["name"],
        next_run_at=next_at,
        last_runs=[run_item({}, row) for row in reversed(history)],
        stats_7d=OpsJobStats(
            runs=stats.get("runs", 0),
            success_rate=stats.get("success_rate"),
            avg_ms=stats.get("avg_ms"),
            p95_ms=stats.get("p95_ms"),
        ),
        schedule_names=[item.name for item in matching],
        open_signatures=signatures,
        allowed_actions=access.allowed(
            "job.launch",
            None if job.get("hasLaunchExecutionPermission") is True else "JOB_NOT_LAUNCHABLE",
        ),
    )


def failure_item(row: dict[str, Any], access: ActionAccess) -> OpsFailureSignature:
    audit = can_read_audit(access.scopes)
    mute = row["mute_until"]
    muted = mute is not None and mute > datetime.now(UTC) and row["state"] != "resolved"
    closed = "SIGNATURE_RESOLVED" if row["state"] == "resolved" else None
    parts = row.get("components") or {}
    delivery_status = row.get("delivery_status")
    return OpsFailureSignature(
        signature=row["signature"],
        state="muted" if muted else row["state"],
        job_keys=row["job_keys"],
        reason=parts.get("failure_reason"),
        step_key=parts.get("step_key"),
        error_class=parts.get("exception_class"),
        sqlstate=parts.get("sqlstate"),
        first_seen_at=row["first_seen_at"],
        last_seen_at=row["last_seen_at"],
        count_24h=row.get("count_24h", 0),
        count_total=row["count_total"],
        last_run_id=row["last_run_id"],
        sample_message=redact_text(row["sample_message"])[:300]
        if audit and row["sample_message"] else None,
        ack={
            "by": row["ack_by"],
            "at": iso(row["ack_at"]),
            "memo": redact_text(row["ack_memo"]) if row["ack_memo"] else None,
        }
        if audit and row["ack_at"]
        else None,
        mute_until=instant(mute),
        delivery={
            "channel": "telegram",
            "status": delivery_status,
            "at": iso(row.get("sent_at")),
            "error_code": row.get("delivery_error"),
        }
        if delivery_status in {"sent", "failed", "suppressed"}
        else None,
        allowed_actions=[
            *access.allowed(
                "failure.ack", closed or ("ALREADY_ACKED" if row["state"] == "acked" else None)
            ),
            *access.allowed("failure.mute", closed),
            *access.allowed("failure.unmute", closed or (None if muted else "NOT_MUTED")),
        ],
    )
