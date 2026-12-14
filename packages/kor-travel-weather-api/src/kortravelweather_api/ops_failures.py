"""종료 run 요약과 실패 서명을 브리지의 fenced transaction에 기록한다."""

from __future__ import annotations

import json
import re
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from kortravelcommon.ops.events import emit_event
from kortravelcommon.ops.failure_processor import transition
from kortravelcommon.ops.models import to_kst_iso
from kortravelcommon.ops.request_id import is_valid_request_id
from kortravelcommon.ops.signature import classify_signature, failure_components
from psycopg import errors
from sqlalchemy import text

from kortravelweather.ops_telemetry import LEDGER

if TYPE_CHECKING:
    from kortravelcommon.ops.dagster_bridge import BridgeRun
    from sqlalchemy.ext.asyncio import AsyncConnection

    from .ops_dagster import RunDetail, WeatherDagsterGraphQL

_IDENTIFIER = re.compile(r"[A-Za-z0-9_.:\[\]-]{1,200}")
_ALERT_COALESCE = timedelta(hours=1)


def _identifier(value: object) -> str | None:
    return value if isinstance(value, str) and _IDENTIFIER.fullmatch(value) else None


def _timestamp(value: float | None) -> datetime | None:
    return None if value is None else datetime.fromtimestamp(value, UTC)


def _trigger(tags: dict[str, str], parent: str | None) -> tuple[str, str | None]:
    for kind, key in (("schedule", "dagster/schedule_name"), ("sensor", "dagster/sensor_name")):
        if name := _identifier(tags.get(key)):
            return kind, name
    if parent:
        return "reexecution", parent
    if is_valid_request_id(tags.get("kortravel/action_id")) or tags.get("kortravel/admin-request"):
        return "action", None
    return "manual", None


def _diagnostics(detail: RunDetail | None) -> tuple[dict[str, Any], str | None, str]:
    step = detail.step_failure or {} if detail else {}
    run_failure = detail.run_failure or {} if detail else {}
    error = step.get("error") or run_failure.get("error") or {}
    # Keep stack frames only in memory and never persist exception messages.
    stack: list[str] = []
    sqlstate = ""
    cause = error
    while isinstance(cause, dict) and cause:
        stack.extend(cause.get("stack") or [])
        cls = _identifier(cause.get("className"))
        if cls and cls.startswith("psycopg.errors."):
            sqlstate = getattr(getattr(errors, cls.rsplit(".", 1)[-1], None), "sqlstate", "")
        cause = cause.get("cause")
    return {**error, "stack": stack}, _identifier(step.get("stepKey")), sqlstate


class RunRecorder:
    def __init__(self, graphql: WeatherDagsterGraphQL, *, telegram_enabled: bool) -> None:
        self.graphql = graphql
        self.telegram_enabled = telegram_enabled

    async def __call__(self, conn: AsyncConnection, run: BridgeRun) -> None:
        detail = self.graphql.detail(run.run_id)
        node = detail.run if detail else {}
        if not node:
            return  # Dagster deleted the run or its origin no longer matches Weather.
        tags = {tag["key"]: tag["value"] for tag in node.get("tags") or []}
        parent = _identifier(node.get("parentRunId") or tags.get("kortravel/admin-retry-of"))
        trigger, trigger_name = _trigger(tags, parent)
        started = _timestamp(node.get("startTime") or run.start_time)
        ended = _timestamp(node.get("endTime") or run.end_time)
        duration = (
            max(0, int((ended - started).total_seconds() * 1000)) if started and ended else None
        )
        signature = None
        if run.status in {"FAILURE", "CANCELED"}:
            error, step, sqlstate = _diagnostics(detail)
            reason = _identifier(tags.get("dagster/failure_reason"))
            components = failure_components(
                code_location=run.location,
                job_name=run.job_name,
                failure_reason=reason or ("STEP_FAILURE" if step else "RUN_FAILURE"),
                step_key=step,
                error=error,
                sqlstate=sqlstate,
                app_prefixes=("kortravelweather", "kortravelweather_dagster"),
            )
            codes = asdict(components)
            max_runtime = tags.get("dagster/max_runtime", "")
            timed_out = bool(
                max_runtime.isdecimal()
                and len(max_runtime) <= 8
                and duration is not None
                and duration >= int(max_runtime) * 1000
            )
            signature = classify_signature(
                components,
                canceled=run.status == "CANCELED",
                by_max_runtime=timed_out,
            )
            await _record_failure(
                conn,
                run,
                ended or datetime.now(UTC),
                signature,
                codes,
                telegram_enabled=self.telegram_enabled,
            )
        elif run.status == "SUCCESS" and ended is not None:
            await _resolve(conn, run, ended)

        request_id = tags.get("kortravel/request_id")
        action_id = tags.get("kortravel/action_id")
        await conn.execute(
            text("""
            INSERT INTO ops_console.ops_run_summary
                (run_id, job_key, status, trigger_kind, trigger_name, parent_run_id,
                 started_at, ended_at, duration_ms, signature, request_id, action_id)
            VALUES (:run_id, :job_key, :status, :trigger, :trigger_name, :parent,
                    :started, :ended, :duration, :signature, :request_id, :action_id)
            ON CONFLICT (run_id) DO UPDATE SET
                status = EXCLUDED.status, started_at = EXCLUDED.started_at,
                ended_at = EXCLUDED.ended_at, duration_ms = EXCLUDED.duration_ms,
                signature = EXCLUDED.signature, recorded_at = now()
        """),
            {
                "run_id": run.run_id,
                "job_key": run.job_key,
                "status": run.status,
                "trigger": trigger,
                "trigger_name": trigger_name,
                "parent": parent,
                "started": started,
                "ended": ended,
                "duration": duration,
                "signature": signature,
                "request_id": request_id if is_valid_request_id(request_id) else None,
                "action_id": action_id if is_valid_request_id(action_id) else None,
            },
        )


async def _record_failure(
    conn: AsyncConnection,
    run: BridgeRun,
    at: datetime,
    signature: str,
    components: dict[str, str],
    *,
    telegram_enabled: bool,
) -> None:
    params = {
        "signature": signature,
        "run_id": run.run_id,
        "at": at,
        "job": run.job_key,
        "components": json.dumps(
            {key: _identifier(value) or "" for key, value in components.items()}
        ),
    }
    if await conn.scalar(
        text("SELECT 1 FROM ops_console.ops_failure_occurrence WHERE run_id = :run_id"), params
    ):
        return
    previous = (
        await conn.execute(
            text("""
        SELECT state, mute_until, last_alerted_at
        FROM ops_console.ops_failure_signature WHERE signature = :signature FOR UPDATE
    """),
            params,
        )
    ).first()
    already_recovered = await conn.scalar(
        text("""
        SELECT EXISTS (
            SELECT 1 FROM ops_console.ops_run_summary
            WHERE job_key = :job AND status = 'SUCCESS' AND ended_at > :at
        )
    """),
        params,
    )
    params["state"] = "resolved" if already_recovered else "open"
    state = (
        await conn.execute(
            text("""
        INSERT INTO ops_console.ops_failure_signature AS saved
            (signature, components, job_keys, first_seen_at, last_seen_at, count_total,
             last_run_id, state)
        VALUES (:signature, CAST(:components AS jsonb), ARRAY[CAST(:job AS text)],
                :at, :at, 1, :run_id, :state)
        ON CONFLICT (signature) DO UPDATE SET
            first_seen_at = LEAST(saved.first_seen_at, EXCLUDED.first_seen_at),
            last_seen_at = GREATEST(saved.last_seen_at, EXCLUDED.last_seen_at),
            count_total = saved.count_total + 1,
            last_run_id = CASE WHEN EXCLUDED.last_seen_at >= saved.last_seen_at
                THEN EXCLUDED.last_run_id ELSE saved.last_run_id END,
            job_keys = CASE WHEN CAST(:job AS text) = ANY(saved.job_keys)
                THEN saved.job_keys ELSE saved.job_keys || CAST(:job AS text) END,
            state = CASE WHEN saved.state = 'resolved'
              AND EXCLUDED.last_seen_at > saved.last_seen_at
                THEN EXCLUDED.state ELSE saved.state END
        RETURNING state
    """),
            params,
        )
    ).scalar_one()
    await conn.execute(
        text("""
        INSERT INTO ops_console.ops_failure_occurrence (run_id, signature, job_key, at)
        VALUES (:run_id, :signature, :job, :at)
    """),
        params,
    )

    now = datetime.now(UTC)
    muted = bool(previous and previous.mute_until and previous.mute_until > now)
    due = (
        state == "open"
        and not already_recovered
        and at >= now - _ALERT_COALESCE
        and transition(
            "open", now=now, manual=signature.startswith("CANCELED:manual:"),
            mute_until=previous.mute_until if previous else None,
            last_alert=previous.last_alerted_at if previous else None,
            reopened=previous is not None and previous.state == "resolved",
            coalesce=_ALERT_COALESCE, strict_window=True,
        ).alert
    )
    delivery = "disabled"
    if due and (telegram_enabled or signature.startswith("infra:")):
        delivery = "suppressed" if signature.startswith("infra:") else "pending"
        await conn.execute(
            text("""
            INSERT INTO ops_console.ops_alert_delivery
                (signature, run_id, channel, status, next_attempt_at)
            VALUES (:signature, :run_id, 'telegram', :status, now())
            ON CONFLICT (signature, run_id, channel) DO NOTHING
        """),
            {**params, "status": delivery},
        )
        await conn.execute(
            text("""
            UPDATE ops_console.ops_failure_signature SET last_alerted_at = now()
            WHERE signature = :signature
        """),
            params,
        )
    await emit_event(
        conn,
        LEDGER.schema,
        topic="failure.signature",
        key=signature,
        kind="signature.created" if previous is None else "signature.recurred",
        data={
            "signature": signature,
            "state": "muted" if muted else state,
            "job_key": run.job_key,
            "run_id": run.run_id,
            "delivery": delivery,
            "last_seen_at": to_kst_iso(at),
        },
        dedupe_key=f"weather-failure:{run.run_id}",
    )


async def _resolve(conn: AsyncConnection, run: BridgeRun, ended: datetime) -> None:
    signatures = (
        (
            await conn.execute(
                text("""
        UPDATE ops_console.ops_failure_signature SET state = 'resolved'
        WHERE state IN ('open', 'acked') AND CAST(:job AS text) = ANY(job_keys)
          AND signature NOT LIKE 'infra:%' AND signature NOT LIKE 'CANCELED:manual:%'
          AND last_seen_at < :ended
        RETURNING signature
    """),
                {"job": run.job_key, "ended": ended},
            )
        )
        .scalars()
        .all()
    )
    for signature in signatures:
        await conn.execute(
            text("""
            UPDATE ops_console.ops_alert_delivery SET status = 'suppressed'
            WHERE signature = :signature AND status = 'pending' AND attempts = 0
        """),
            {"signature": signature},
        )
        await emit_event(
            conn,
            LEDGER.schema,
            topic="failure.signature",
            key=signature,
            kind="signature.resolved",
            data={
                "signature": signature,
                "state": "resolved",
                "job_key": run.job_key,
                "run_id": run.run_id,
            },
        )
