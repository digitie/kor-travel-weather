# SPDX-License-Identifier: GPL-3.0-or-later
"""Weather REST snapshots and named Dagster controls for the shared ops console."""

from __future__ import annotations

import asyncio
import hmac
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any, Literal

import httpx
from fastapi import APIRouter, Depends, FastAPI, Query, Request, Response
from kortravelcommon.dagster_run_scope import matches_run_events
from kortravelcommon.ops.action_handler import ActionAccess
from kortravelcommon.ops.action_store import ACTION_VISIBLE_SQL
from kortravelcommon.ops.cursor import CursorCodec
from kortravelcommon.ops.dagster_bridge import DagsterUnavailable
from kortravelcommon.ops.dagster_events import EventCursorError, matches_event, next_event_cursor
from kortravelcommon.ops.live import can_read_audit
from kortravelcommon.ops.models import LogLevel, OpsEnvelope, OpsResources
from kortravelcommon.ops.read_router import OpsReaders, build_ops_read_router
from kortravelcommon.ops.resource_router import can_read_resources
from sqlalchemy.ext.asyncio import AsyncConnection

from kortravelweather.settings import WeatherSettings

from .location_sample import LocationSample, LocationSampler
from .ops_actions import WeatherActions, install_actions, run_allowed
from .ops_collections import WeatherCollections
from .ops_dagster import LOCATION
from .ops_graphql import ACTIVE, OpsDagster
from .ops_live import OPS_PREFIX, OpsAccess, OpsHttpError, require_ops_access
from .ops_models import (
    OpsAction,
    OpsCatalog,
    OpsCatalogJob,
    OpsCatalogLocation,
    OpsDatasets,
    OpsFailureDetail,
    OpsFailureOccurrence,
    OpsFailures,
    OpsJobDetail,
    OpsLogLine,
    OpsOverview,
    OpsRunDetail,
    OpsRunEvents,
    OpsRuns,
    OpsSchedule,
    OpsSchedules,
    OpsStep,
)
from .ops_observations import install_observations
from .ops_query import (
    ACTION_RESULT_SQL,
    ReadQuery,
    datasets,
    instant,
    iso,
    ops_read_engine,
    rows,
)
from .ops_redaction import WeatherRedaction
from .ops_resources import WeatherResources
from .ops_views import (
    LOAD_STATES,
    LOG_LEVELS,
    RUN_STATES,
    STALL_THRESHOLD,
    catalog_job,
    failure_item,
    job_key,
    normalize_job,
    run_item,
    safe_tags,
    schedule_items,
    stalled,
)
from .response import request_id

CAPABILITIES = ("overview", "dagster", "failures", "datasets", "calls", "logs", "resources")
_CURSOR_LIMIT = 2048
Cursor = Annotated[str | None, Query(max_length=_CURSOR_LIMIT)]
Limit = Annotated[int, Query(ge=1, le=200)]
_RUN = """
SELECT run_id,job_key,status,trigger_kind,trigger_name,started_at,ended_at,
       duration_ms,signature
FROM ops_console.ops_run_summary
"""
_FAILURE = """
SELECT f.*,
 (SELECT count(*) FROM ops_console.ops_failure_occurrence o
  WHERE o.signature=f.signature AND o.at>=now()-interval '24 hours') AS count_24h,
 d.status AS delivery_status,d.sent_at,d.error_code AS delivery_error
FROM ops_console.ops_failure_signature f
LEFT JOIN LATERAL (
  SELECT status,sent_at,error_code FROM ops_console.ops_alert_delivery
  WHERE signature=f.signature ORDER BY created_at DESC,delivery_id DESC LIMIT 1
) d ON true
"""


async def _jobs(
    conn: AsyncConnection,
    jobs: list[dict[str, Any]],
    schedules: list[OpsSchedule],
    access: ActionAccess,
) -> list[OpsCatalogJob]:
    keys = [job_key(job["name"]) for job in jobs]
    if not keys:
        return []
    history = await rows(
        conn,
        f"""
        SELECT * FROM (
          SELECT summary.*,row_number() OVER (PARTITION BY job_key ORDER BY ended_at DESC,run_id)
                  AS rn
          FROM ({_RUN}) summary WHERE job_key=ANY(:keys)
            AND ended_at >= now()-interval '30 days'
        ) recent WHERE rn<=20 ORDER BY job_key,rn
    """,
        {"keys": keys},
    )
    stats = await rows(
        conn,
        """
        SELECT job_key, count(*) AS runs,
               avg((status='SUCCESS')::int)::float AS success_rate,
               CAST(avg(duration_ms) AS bigint) AS avg_ms,
               CAST(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS bigint) AS p95_ms
        FROM ops_console.ops_run_summary
        WHERE job_key=ANY(:keys) AND ended_at>=now()-interval '7 days' GROUP BY job_key
    """,
        {"keys": keys},
    )
    opened = await rows(
        conn,
        """
        SELECT key AS job_key,count(*) AS signatures
        FROM ops_console.ops_failure_signature f CROSS JOIN LATERAL unnest(f.job_keys) key
        WHERE f.state='open' AND (f.mute_until IS NULL OR f.mute_until<=now()) AND key=ANY(:keys)
        GROUP BY key
    """,
        {"keys": keys},
    )
    by_stats = {row["job_key"]: row for row in stats}
    by_open = {row["job_key"]: row["signatures"] for row in opened}
    return [
        catalog_job(
            job,
            schedules,
            [row for row in history if row["job_key"] == key],
            by_stats.get(key, {}),
            by_open.get(key, 0),
            access,
        )
        for job, key in zip(jobs, keys, strict=True)
    ]


class WeatherOpsRest:
    def __init__(
        self, settings: WeatherSettings, locations: LocationSampler | None = None,
    ) -> None:
        self.settings = settings
        self.locations = locations
        self.engine = ops_read_engine(settings.database_url)
        self.client = httpx.AsyncClient(follow_redirects=False, trust_env=False)
        self.resources = WeatherResources(settings, self.engine)
        self.dagster = OpsDagster(self.client, settings.ops_dagster_origin)
        # HTTP auth and live tickets have separate purposes. The REST keys are domain-separated
        # from each other and derived from the server-side admin credential, never the live key.
        secret = (settings.require_admin_token() or "").encode()
        self.codec = CursorCodec(
            {"v1": hmac.digest(secret, b"weather/ops/cursor/v1", "sha256")}, "v1"
        )
        self.actions = WeatherActions(
            self.engine,
            self.dagster,
            hmac.digest(secret, b"weather/ops/action-fingerprint/v1", "sha256"),
        )
        self.collections = self.actions.collections = WeatherCollections(
            settings,
            engine=self.engine,
            dagster=self.dagster,
            resources=self.resources,
            audit=self.actions.store,
        )

        self.redaction = WeatherRedaction(settings)

    @asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        try:
            async with self.resources.client:
                # 수집 화면이 읽을 값을 뒤에서 미리 읽는다. 기다리지 않는다.
                # 실패하면 화면을 열 때 읽는다.
                warm = asyncio.create_task(
                    self.collections.console.warm(), name="weather-collections-warm"
                ) if self.settings.ops_dagster_origin else None
                try:
                    yield
                finally:
                    if warm is not None:
                        warm.cancel()
                        await asyncio.gather(warm, return_exceptions=True)
        finally:
            try:
                await self.client.aclose()
            finally:
                await self.engine.dispose()

    def query(self, request: Request) -> ReadQuery:
        return ReadQuery(request, self.codec)

    async def watermark(self, query: ReadQuery) -> None:
        # Take the ledger cursor before external reads, without holding a DB slot across HTTP.
        async with query.snapshot(self.engine):
            pass

    async def scoped_run(self, run_id: str) -> dict[str, Any]:
        if not (run := await self.dagster.run(run_id)):
            raise OpsHttpError(404, "RUN_NOT_FOUND", "Run not found")
        return run

    async def catalog(self, query: ReadQuery) -> tuple[dict[str, Any], dict[str, Any] | None]:
        try:
            entry, repo = await self.dagster.catalog()
        except DagsterUnavailable:
            query.add_source("dagster", "DAGSTER_UNAVAILABLE")
            return {}, None
        query.add_source("dagster", None if repo else "DAGSTER_CATALOG_UNAVAILABLE")
        return entry, repo


def _job_filter(key: str | None) -> str | None:
    if key is None:
        return None
    name = normalize_job(key)
    if not name or ":" in name:
        raise OpsHttpError(404, "JOB_NOT_FOUND", "Job not found")
    return name


def _visible_jobs(repo: dict[str, Any]) -> list[dict[str, Any]]:
    return sorted(
        [
            job
            for job in repo.get("pipelines", [])
            if job.get("isJob") is True and not job["name"].startswith("__")
        ],
        key=lambda job: job["name"],
    )


def _missing_catalog(query: ReadQuery) -> OpsHttpError:
    unavailable = any(item.status == "unavailable" for item in query.meta.sources or ())
    return (
        OpsHttpError(503, "DAGSTER_UNAVAILABLE", "Dagster unavailable")
        if unavailable
        else OpsHttpError(404, "JOB_NOT_FOUND", "Job not found")
    )


def install_catalog(router: APIRouter, ops: WeatherOpsRest) -> None:
    @router.get("/overview", response_model=OpsEnvelope[OpsOverview])
    async def overview(
        request: Request, access: OpsAccess
    ) -> dict[str, Any]:
        query = ops.query(request)
        async with query.snapshot(ops.engine) as conn:
            failure_count = (
                await rows(
                    conn,
                    """
                SELECT count(*) AS n FROM ops_console.ops_failure_signature
                WHERE state='open' AND (mute_until IS NULL OR mute_until<=now())
                  AND signature NOT LIKE 'CANCELED:manual:%'
            """,
                )
            )[0]["n"]
            freshness = await datasets(conn, ops.settings)
            recent = await rows(
                conn,
                f"""
                SELECT CASE WHEN actor=:actor THEN action_id::text END AS action_id,
                       action,target_kind,target_id,actor,created_at,
                       {ACTION_RESULT_SQL} AS result
                FROM ops_console.ops_action
                WHERE {ACTION_VISIBLE_SQL} AND action=ANY(:actions)
                ORDER BY created_at DESC,id DESC LIMIT 12
            """,
                {
                    "actor": access.actor, "audit_actor": access.audit_actor,
                    "actions": list(access.actions),
                },
            ) if can_read_audit(access.scopes) and access.actions else []
        try:
            active, cursor = await ops.dagster.runs(filters={"statuses": list(ACTIVE)}, limit=200)
        except DagsterUnavailable:
            active = []
            query.add_source("dagster", "DAGSTER_UNAVAILABLE")
        else:
            query.add_source("dagster", "DAGSTER_ACTIVE_LIMIT" if cursor else None)
        return query.response(
            OpsOverview(
                open_signatures=failure_count,
                running_runs=len(active),
                active_runs=[run_item(row) for row in active[:10]],
                stalled_run_items=[run_item(row) for row in active if stalled(row)][:10],
                stalled_runs=sum(stalled(item) for item in active),
                stale_datasets=sum(entry.state in {"stale", "failing"} for entry in freshness),
                recent_actions=[
                    OpsAction(
                        **{
                            key: row[key]
                            for key in (
                                "action_id",
                                "action",
                                "target_kind",
                                "target_id",
                                "result",
                                "actor",
                            )
                        },
                        at=row["created_at"],
                    )
                    for row in recent
                ],
                recent_actions_scope="all" if access.all_actors else "own",
            )
        )

    @router.get("/dagster/catalog", response_model=OpsEnvelope[OpsCatalog])
    async def catalog(request: Request, access: OpsAccess) -> dict[str, Any]:
        query = ops.query(request)
        await ops.watermark(query)
        entry, repo = await ops.catalog(query)
        jobs, schedule_count, sensor_count, asset_count = [], 0, 0, 0
        if repo:
            schedules = schedule_items(repo, access)
            async with ops.engine.connect() as conn:
                jobs = await _jobs(conn, _visible_jobs(repo), schedules, access)
            schedule_count = len(repo.get("schedules", []))
            sensor_count = len(repo.get("sensors", []))
            asset_count = len(repo.get("assetNodes", []))
        load_status = entry.get("loadStatus")
        return query.response(
            OpsCatalog(
                locations=[
                    OpsCatalogLocation(
                        name=LOCATION,
                        load_status=load_status if load_status in LOAD_STATES else "UNAVAILABLE",
                        jobs=jobs,
                        schedule_count=schedule_count,
                        sensor_count=sensor_count,
                        asset_count=asset_count,
                    )
                ]
            )
        )

    @router.get("/dagster/jobs/{job_key}", response_model=OpsEnvelope[OpsJobDetail])
    async def job_detail(request: Request, job_key: str, access: OpsAccess) -> dict[str, Any]:
        query = ops.query(request)
        name = _job_filter(job_key)
        await ops.watermark(query)
        _, repo = await ops.catalog(query)
        if repo is None:
            raise _missing_catalog(query)
        job = next((entry for entry in _visible_jobs(repo) if entry["name"] == name), None)
        if job is None:
            raise OpsHttpError(404, "JOB_NOT_FOUND", "Job not found")
        schedules = schedule_items(repo, access)
        async with ops.engine.connect() as conn:
            payload = (await _jobs(conn, [job], schedules, access))[0]
            aggregates = await rows(
                conn,
                """
                SELECT trigger_kind,"signature",count(*) AS n FROM ops_console.ops_run_summary
                WHERE job_key=:job AND ended_at>=now()-interval '30 days'
                GROUP BY trigger_kind,signature
            """,
                {"job": payload.job_key},
            )
        trigger: dict[str, int] = {}
        signatures: dict[str, int] = {}
        for entry in aggregates:
            kind = entry["trigger_kind"]
            trigger[kind] = trigger.get(kind, 0) + entry["n"]
            if signature := entry["signature"]:
                signatures[signature] = signatures.get(signature, 0) + entry["n"]
        return query.response(
            OpsJobDetail(
                job=payload,
                trigger_counts_30d=trigger,
                signature_counts_30d=signatures,
                recent_runs=list(reversed(payload.last_runs)),
                schedules=[
                    item
                    for item in schedules
                    if item.kind == "schedule" and item.job_key == payload.job_key
                ],
            )
        )

    @router.get("/dagster/schedules", response_model=OpsEnvelope[OpsSchedules])
    async def schedules(request: Request, access: OpsAccess) -> dict[str, Any]:
        query = ops.query(request)
        await ops.watermark(query)
        _, repo = await ops.catalog(query)
        return query.response(OpsSchedules(items=schedule_items(repo or {}, access)))

    @router.get("/datasets", response_model=OpsEnvelope[OpsDatasets])
    async def dataset_list(
        request: Request,
        refresh: Annotated[bool, Query(description=(
            "지점 수를 지금 다시 세고 기다린다. 없으면 경보 지표와 함께 쓰는 마지막 값을 준다"
        ))] = False,
    ) -> dict[str, Any]:
        query = ops.query(request)
        if ops.locations is None:
            counted = LocationSample("unknown")
        elif refresh:
            counted = await ops.locations.fresh(force=True)
        else:
            counted = ops.locations.screen()
        async with query.snapshot(ops.engine) as conn:
            data = await datasets(conn, ops.settings, locations=counted)
        return query.response(OpsDatasets(items=data, locations_counted_at=counted.counted_at))


def _time_filter(value: datetime | None) -> float | None:
    if value is None:
        return None
    if value.tzinfo is None:
        raise OpsHttpError(422, "TIMEZONE_REQUIRED", "Timestamp must specify a timezone")
    return value.timestamp()


def install_runs(router: APIRouter, ops: WeatherOpsRest) -> None:
    @router.get("/dagster/runs", response_model=OpsEnvelope[OpsRuns])
    async def runs(
        request: Request,
        job_key: str | None = None,
        status: str | None = None,
        signature: str | None = None,
        started_from: datetime | None = None,
        started_to: datetime | None = None,
        page_size: Limit = 50,
        cursor: Cursor = None,
    ) -> dict[str, Any]:
        if status is not None and status not in RUN_STATES:
            raise OpsHttpError(422, "INVALID_RUN_STATUS", "Invalid run status")
        query = ops.query(request)
        name = _job_filter(job_key)
        from_time, to_time = _time_filter(started_from), _time_filter(started_to)
        if from_time is not None and to_time is not None and from_time > to_time:
            raise OpsHttpError(422, "INVALID_TIME_WINDOW", "Invalid time window")
        filters = {
            "pipelineName": name,
            "statuses": [status] if status else None,
            "signature": signature,
            "from": from_time,
            "to": to_time,
        }
        after = query.decode("runs", filters, cursor)
        async with query.snapshot(ops.engine) as conn:
            if signature is not None:
                listed = await rows(
                    conn,
                    f"""
                    {_RUN} WHERE signature=:signature
                      AND (CAST(:job AS text) IS NULL OR job_key=:job)
                      AND (CAST(:status AS text) IS NULL OR status=:status)
                      AND (CAST(:from_at AS timestamptz) IS NULL OR started_at>=:from_at)
                      AND (CAST(:to_at AS timestamptz) IS NULL OR started_at<=:to_at)
                      AND (CAST(:at AS timestamptz) IS NULL OR (ended_at,run_id)<(:at,:id))
                    ORDER BY ended_at DESC,run_id DESC LIMIT :limit
                """,
                    {
                        "signature": signature,
                        "job": f"{LOCATION}:{name}" if name else None,
                        "status": status,
                        "from_at": started_from,
                        "to_at": started_to,
                        "at": datetime.fromisoformat(after[0]) if after else None,
                        "id": after[1] if after else None,
                        "limit": page_size + 1,
                    },
                )
                last = listed[page_size - 1] if len(listed) > page_size else None
                query.page(
                    "runs",
                    filters,
                    page_size,
                    [last["ended_at"].isoformat(), last["run_id"]] if last else None,
                )
                return query.response(
                    OpsRuns(items=[run_item({}, row) for row in listed[:page_size]])
                )
        records, next_key = await ops.dagster.runs(
            filters={
                key: value
                for key, value in filters.items()
                if key in {"pipelineName", "statuses"} and value is not None
            },
            after=after,
            limit=page_size,
        )
        # The native cursor follows the raw page. Time filters still apply to startTime,
        # never createdTime, including when a page contains no matching runs.
        if from_time is not None:
            records = [row for row in records if (row.get("startTime") or 0) >= from_time]
        if to_time is not None:
            records = [
                row
                for row in records
                if row.get("startTime") is not None and row["startTime"] <= to_time
            ]
        query.add_source("dagster")
        query.page("runs", filters, page_size, next_key)
        return query.response(OpsRuns(items=[run_item(row) for row in records]))

    @router.get("/dagster/runs/{run_id}", response_model=OpsEnvelope[OpsRunDetail])
    async def detail(request: Request, run_id: str, access: OpsAccess) -> dict[str, Any]:
        query = ops.query(request)
        node = await ops.scoped_run(run_id)
        async with query.snapshot(ops.engine) as conn:
            summaries = await rows(
                conn,
                """
                SELECT r.*, f.sample_message, f.components,
                 (SELECT count(*) FROM ops_console.ops_failure_occurrence o
                  WHERE o.signature=r.signature AND o.at>=now()-interval '30 days') AS count_30d
                FROM ops_console.ops_run_summary r
                LEFT JOIN ops_console.ops_failure_signature f USING (signature)
                WHERE r.run_id=:id
            """,
                {"id": run_id},
            )
            summary = summaries[0] if summaries else {}
            sync = await rows(
                conn,
                """
                SELECT run_id,provider,dataset_key,status,started_at,finished_at,values_loaded
                FROM weather_sync_runs WHERE orchestrator_run_id=:id
                ORDER BY started_at,run_id LIMIT 200
            """,
                {"id": run_id},
            )
        query.add_source("dagster")
        failure_parts = summary.get("components") or {}
        failure_code = failure_parts.get("failure_reason")
        message = summary.get("sample_message")
        return query.response(
            OpsRunDetail(
                run=run_item(node, summary),
                parent_run_id=node.get("parentRunId"),
                tags=safe_tags(node, ops.redaction),
                signature=summary.get("signature"),
                failure_reason=failure_code,
                failure_message=ops.redaction.message(message, 300) if message else None,
                same_signature_count_30d=summary.get("count_30d")
                if summary.get("signature")
                else None,
                steps=[
                    OpsStep(
                        step_key=step["stepKey"],
                        status=step["status"],
                        started_at=instant(step.get("startTime")),
                        ended_at=instant(step.get("endTime")),
                        attempts=len(step.get("attempts") or []),
                    )
                    for step in node.get("stepStats") or []
                ],
                allowed_actions=run_allowed(access, node),
                weather_sync_runs=[
                    {
                        **row,
                        "started_at": iso(row["started_at"]),
                        "finished_at": iso(row["finished_at"]),
                    }
                    for row in sync
                ],
                failure={"reason": failure_code, "chain": [{"level": "run", "code": failure_code}]}
                if failure_code
                else None,
            )
        )

    @router.get("/dagster/runs/{run_id}/events", response_model=OpsEnvelope[OpsRunEvents])
    async def events(
        request: Request,
        run_id: str,
        page_size: Limit = 50,
        cursor: Cursor = None,
        step_key: Annotated[str | None, Query(max_length=256)] = None,
        min_level: LogLevel | None = None,
        errors_only: bool = False,
    ) -> dict[str, Any]:
        query = ops.query(request)
        filters = {
            "run_id": run_id,
            "step_key": step_key,
            "min_level": min_level,
            "errors_only": errors_only,
        }
        after = query.decode("events", filters, cursor)
        await ops.watermark(query)
        await ops.scoped_run(run_id)
        data = await ops.dagster.execute(
            "KtOpsWeatherRunLogs",
            {
                "runId": run_id,
                "cursor": after,
                "limit": page_size,
            },
        )
        result = data.get("logsForRun")
        if (
            not isinstance(result, dict)
            or result.get("__typename") != "EventConnection"
            or not matches_run_events(result.get("events"), run_id)
        ):
            raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE")
        # 필터를 통과한 행이 없어도 Dagster의 원시 페이지 위치는 진행해야 한다.
        try:
            next_key = next_event_cursor(
                after=after, has_more=result.get("hasMore"), cursor=result.get("cursor")
            )
        except EventCursorError:
            raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE") from None
        minimum = "ERROR" if errors_only else (min_level or "DEBUG")
        allowed = LOG_LEVELS[LOG_LEVELS.index(minimum) :]
        items: list[OpsLogLine] = []
        counts: dict[str, int] = {}
        errors: dict[str, int] = {}
        for line in result["events"]:
            step, level = line.get("stepKey"), line.get("level")
            if (
                not isinstance(level, str)
                or (step is not None and not isinstance(step, str))
                or not isinstance(line.get("message", ""), str)
                or not isinstance(line.get("eventType"), str | None)
            ):
                raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE")
            if not matches_event(
                level=level, allowed_levels=allowed, step=step,
                steps=(step_key,) if step_key else (), errors_only=errors_only,
            ):
                continue
            timestamp = line.get("timestamp")
            at = None
            if timestamp is not None:
                if type(timestamp) not in (str, int, float):
                    raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE")
                try:
                    at = instant(float(timestamp) / 1000)
                except (ValueError, OverflowError):
                    raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE") from None
                if at is None:
                    raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE")
            items.append(
                OpsLogLine(
                    at=at,
                    level=level,
                    step_key=step,
                    event_type=line.get("eventType"),
                    message=ops.redaction.message(line.get("message", ""), 1000),
                )
            )
            if step:
                counts[step] = counts.get(step, 0) + 1
                if level in {"ERROR", "CRITICAL"}:
                    errors[step] = errors.get(step, 0) + 1
        query.add_source("dagster")
        # 다음 GET에 실제로 보내는 서명·인코딩 완료 문자열에 입력과 같은 상한을 적용한다.
        try:
            query.page("events", filters, page_size, next_key)
        except ValueError:
            raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE") from None
        if query.meta.page and len(query.meta.page.next_cursor or "") > _CURSOR_LIMIT:
            raise DagsterUnavailable("DAGSTER_EVENTS_UNAVAILABLE")
        return query.response(OpsRunEvents(items=items, step_counts=counts, error_counts=errors))

    @router.get("/dagster/runs/{run_id}/stall")
    async def stall(request: Request, run_id: str) -> dict[str, Any]:
        query = ops.query(request)
        await ops.watermark(query)
        run = await ops.scoped_run(run_id)
        query.add_source("dagster")
        return query.response(
            {
                "suspected": stalled(run),
                "estimate": "UNKNOWN",
                "confidence": "low",
                "threshold_ms": STALL_THRESHOLD * 1000,
                "evidence": [],
            }
        )


def install_failures(router: APIRouter, ops: WeatherOpsRest) -> None:
    @router.get("/failures", response_model=OpsEnvelope[OpsFailures])
    async def failures(
        request: Request,
        access: OpsAccess,
        include_canceled: bool = False,
        page_size: Limit = 50,
        state: Literal["open", "acked", "muted", "resolved"] | None = None,
        cursor: Cursor = None,
    ) -> dict[str, Any]:
        query = ops.query(request)
        filters = {"include_canceled": include_canceled, "state": state}
        key = query.decode("failures", filters, cursor)
        async with query.snapshot(ops.engine) as conn:
            results = await rows(
                conn,
                f"""
                {_FAILURE}
                WHERE (:include_canceled OR f.signature NOT LIKE 'CANCELED:manual:%')
                  AND (CAST(:state AS text) IS NULL OR
                       CASE WHEN f.state<>'resolved' AND f.mute_until>now() THEN 'muted'
                            ELSE f.state END = :state)
                  AND (CAST(:at AS timestamptz) IS NULL OR (f.last_seen_at,f.signature)<(:at,:id))
                ORDER BY f.last_seen_at DESC,f.signature DESC LIMIT :limit
            """,
                {
                    **filters,
                    "at": datetime.fromisoformat(key[0]) if key else None,
                    "id": key[1] if key else None,
                    "limit": page_size + 1,
                },
            )
        last = results[page_size - 1] if len(results) > page_size else None
        query.page(
            "failures",
            filters,
            page_size,
            [last["last_seen_at"].isoformat(), last["signature"]] if last else None,
        )
        return query.response(
            OpsFailures(items=[failure_item(row, access) for row in results[:page_size]])
        )

    @router.get("/failures/{signature}", response_model=OpsEnvelope[OpsFailureDetail])
    async def failure_detail(
        request: Request,
        signature: str,
        access: OpsAccess,
    ) -> dict[str, Any]:
        query = ops.query(request)
        async with query.snapshot(ops.engine) as conn:
            results = await rows(conn, f"{_FAILURE} WHERE f.signature=:id", {"id": signature})
            if not results:
                raise OpsHttpError(404, "SIGNATURE_NOT_FOUND", "Failure signature not found")
            occurrences = await rows(
                conn,
                """
                SELECT run_id,job_key,at FROM ops_console.ops_failure_occurrence
                WHERE signature=:id ORDER BY at DESC,run_id DESC LIMIT 200
            """,
                {"id": signature},
            )
        return query.response(
            OpsFailureDetail(
                signature=failure_item(results[0], access),
                occurrences=[
                    OpsFailureOccurrence(**(row | {"at": iso(row["at"])})) for row in occurrences
                ],
            )
        )


def install_ops_rest(
    app: FastAPI, settings: WeatherSettings, locations: LocationSampler | None = None,
) -> WeatherOpsRest:
    ops = WeatherOpsRest(settings, locations)

    async def no_cache(response: Response) -> None:
        response.headers["Cache-Control"] = "no-store"

    router = APIRouter(
        prefix=OPS_PREFIX, dependencies=[Depends(require_ops_access), Depends(no_cache)]
    )

    @router.get("/resources", response_model=OpsEnvelope[OpsResources])
    async def resources(
        request: Request, access: OpsAccess
    ) -> dict[str, Any]:
        if not can_read_resources(access.scopes):
            raise OpsHttpError(403, "FORBIDDEN", "Forbidden")
        if request.url.query:
            raise OpsHttpError(422, "INVALID_QUERY", "Resources accept no query parameters")
        query = ops.query(request)
        try:
            data, query.meta.sources, query.meta.generated_at = await ops.resources.read()
        except TimeoutError as exc:
            raise OpsHttpError(503, "RESOURCES_TIMEOUT", "Resources unavailable") from exc
        return query.response(data)

    install_catalog(router, ops)
    install_runs(router, ops)
    install_failures(router, ops)
    install_observations(
        router,
        ops.engine,
        ops.query,
        app_name=settings.ops_app,
        redaction=ops.redaction,
    )
    install_actions(router, ops.actions)
    router.include_router(
        build_ops_read_router(
            OpsReaders(**ops.collections.console.readers()),
            authenticate=require_ops_access,
            request_id=request_id,
        )
    )
    app.include_router(router)
    return ops
