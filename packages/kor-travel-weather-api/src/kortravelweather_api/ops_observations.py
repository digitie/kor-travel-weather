"""Read the Weather request, call and log records without exposing raw request bodies."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Annotated, Any, Literal, cast

from fastapi import APIRouter, Query, Request
from kortravelcommon.ops.models import OpsEnvelope
from kortravelcommon.ops.redaction import redact_text, redact_value
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .ops_live import OpsHttpError
from .ops_query import ReadQuery, iso, rows, safe_call_url

_LOG_LEVELS = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
Limit = Annotated[int, Query(ge=1, le=200)]
Cursor = Annotated[str | None, Query(max_length=2048)]
CALL_FIELDS = """
call_id,direction,request_id,run_id,step_key,target,operation,method,url,
status,result_code,duration_ms,bytes_in,attempt,error_class,started_at,ended_at
"""

# All names in these statements are server constants. User filters are binds.
LOG_QUERIES = {
    "system": """
    SELECT at, log_id AS ref, level, logger, event, message, request_id,run_id,actor,detail
    FROM ops_console.ops_log
    WHERE (CAST(:q AS text) IS NULL OR strpos(lower(message),lower(:q)) > 0)
      AND (CAST(:levels AS text[]) IS NULL OR level=ANY(CAST(:levels AS text[])))
    """,
    "request": """
    SELECT at,request_log_id AS ref,request_id,method,route,status,duration_ms,error_code
    FROM ops_console.ops_request_log
    WHERE (CAST(:q AS text) IS NULL OR strpos(lower(route),lower(:q)) > 0)
    """,
    "audit": """
    SELECT created_at AS at,action_id::text AS ref,request_id,actor,action,target_kind,target_id,
           result,reason_code,reason
    FROM ops_console.ops_action
    WHERE (CAST(:q AS text) IS NULL OR strpos(lower(action),lower(:q)) > 0)
    """,
    "run": """
    SELECT created_at AS at,seq::text AS ref,key AS run_id,kind,data AS detail
    FROM ops_console.ops_event
    WHERE topic IN ('dagster.run','dagster.step')
      AND (CAST(:run_id AS text) IS NULL OR key=:run_id OR data->>'run_id'=:run_id)
      AND (CAST(:q AS text) IS NULL OR strpos(lower(kind),lower(:q)) > 0)
    """,
}

TIMELINE = """
SELECT * FROM (
 (SELECT at, 'request' AS kind, request_log_id AS ref,
         method || ' ' || route || ' ' || status::text AS summary, NULL::text AS level
  FROM ops_console.ops_request_log WHERE request_id=:id ORDER BY at DESC LIMIT 100)
 UNION ALL
 (SELECT started_at, 'call', call_id,
         target || ' ' || method || COALESCE(' ' || status::text,''), NULL::text
  FROM ops_console.ops_call_log WHERE request_id=:id ORDER BY started_at DESC LIMIT 100)
 UNION ALL
 (SELECT at, 'log', log_id, message, level
  FROM ops_console.ops_log WHERE request_id=:id ORDER BY at DESC LIMIT 100)
 UNION ALL
 (SELECT created_at, 'action', action_id::text, action || ' ' || COALESCE(result,state), NULL::text
  FROM ops_console.ops_action
  WHERE request_id=:id OR recovered_request_id=:id OR resolved_request_id=:id
  ORDER BY created_at DESC LIMIT 100)
 UNION ALL
 (SELECT coalesce(started_at,ended_at,recorded_at), 'run_event', run_id,
         job_key || ' ' || status, NULL::text
  FROM ops_console.ops_run_summary WHERE request_id=:id ORDER BY recorded_at DESC LIMIT 100)
) timeline
ORDER BY at ASC, kind, ref LIMIT 500
"""


class ObservationItems(BaseModel):
    items: list[dict[str, Any]]


def _safe_row(row: dict[str, Any]) -> dict[str, Any]:
    output = {
        name: iso(value) if isinstance(value, datetime) else value for name, value in row.items()
    }
    url = output.get("url")
    if isinstance(url, str):
        output["url"] = safe_call_url(url)
    return cast(dict[str, Any], redact_value(output))


async def _page_rows(
    query: ReadQuery,
    conn: AsyncConnection,
    sql: str,
    kind: str,
    filters: dict[str, Any],
    *,
    size: int,
    cursor: str | None,
) -> list[dict[str, Any]]:
    key = query.decode(kind, filters, cursor)
    data = await rows(
        conn,
        f"""
        SELECT * FROM ({sql}) page_rows
        WHERE (CAST(:at AS timestamptz) IS NULL OR (at,ref)<(CAST(:at AS timestamptz),:ref))
        ORDER BY at DESC,ref DESC LIMIT :max_rows
        """,
        {
            **filters,
            "at": key[0] if key else None,
            "ref": key[1] if key else None,
            "max_rows": size + 1,
        },
    )
    last = data[size - 1] if len(data) > size else None
    query.page(kind, filters, size, [last["at"].isoformat(), last["ref"]] if last else None)
    return data[:size]


def install_observations(
    router: APIRouter,
    engine: AsyncEngine,
    query_for: Callable[[Request], ReadQuery],
    *,
    app_name: str,
) -> None:
    @router.get("/calls/outbound", response_model=OpsEnvelope[ObservationItems])
    async def outbound(
        request: Request, hours: Annotated[int, Query(ge=1, le=168)] = 24
    ) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await rows(
                conn,
                """
                SELECT target, count(*) AS calls,
                  count(*) FILTER (WHERE status>=400 OR error_class IS NOT NULL) AS errors,
                  CAST(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS int) AS p95_ms,
                  max(ended_at) AS last_call_at
                FROM ops_console.ops_call_log
                WHERE direction='outbound' AND started_at>=now()-make_interval(hours=>:hours)
                GROUP BY target ORDER BY calls DESC,target LIMIT 200
            """,
                {"hours": hours},
            )
        return query.response({"items": [_safe_row(row) | {"quota": None} for row in data]})

    @router.get("/calls/inbound", response_model=OpsEnvelope[ObservationItems])
    async def inbound(
        request: Request, page_size: Limit = 50, cursor: Cursor = None
    ) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await _page_rows(
                query,
                conn,
                """
                SELECT at,request_log_id AS ref,request_log_id,request_id,method,route,status,
                       duration_ms,bytes_out,error_code
                FROM ops_console.ops_request_log
            """,
                "requests",
                {},
                size=page_size,
                cursor=cursor,
            )
        return query.response({"items": [_safe_row(row) for row in data]})

    @router.get("/calls", response_model=OpsEnvelope[ObservationItems])
    async def calls(
        request: Request,
        target: Annotated[str | None, Query(max_length=200)] = None,
        page_size: Limit = 50,
        cursor: Cursor = None,
    ) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await _page_rows(
                query,
                conn,
                f"""
                SELECT started_at AS at,call_id AS ref,{CALL_FIELDS}
                FROM ops_console.ops_call_log
                WHERE direction='outbound' AND (CAST(:target AS text) IS NULL OR target=:target)
                """,
                "outbound-calls",
                {"target": target},
                size=page_size,
                cursor=cursor,
            )
        return query.response({"items": [_safe_row(row) for row in data]})

    @router.get("/calls/{call_id}", response_model=OpsEnvelope[dict[str, Any]])
    async def call_detail(request: Request, call_id: str) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            result = await rows(
                conn,
                f"""
                SELECT {CALL_FIELDS} FROM ops_console.ops_call_log WHERE call_id=:id
            """,
                {"id": call_id},
            )
        if not result:
            raise OpsHttpError(404, "CALL_NOT_FOUND", "Call not found")
        return query.response(_safe_row(result[0]))

    @router.get("/dependencies", response_model=OpsEnvelope[ObservationItems])
    async def dependencies(request: Request) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await rows(
                conn,
                """
                SELECT DISTINCT ON (target) target,ended_at,status AS http_status,error_class
                FROM ops_console.ops_call_log
                WHERE direction='outbound' AND started_at>=now()-interval '24 hours'
                ORDER BY target, started_at DESC, call_id DESC LIMIT 200
            """,
            )
        return query.response(
            {
                "items": [
                    _safe_row(row)
                    | {
                        "name": row["target"],
                        "status": "ok"
                        if not row["error_class"] and 200 <= (row["http_status"] or 0) < 400
                        else "unavailable",
                    }
                    for row in data
                ]
            }
        )

    @router.get("/logs", response_model=OpsEnvelope[ObservationItems])
    async def logs(
        request: Request,
        source: Literal["system", "run", "audit", "request"] = "system",
        min_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] | None = None,
        q: Annotated[str | None, Query(max_length=200)] = None,
        run_id: Annotated[str | None, Query(max_length=64)] = None,
        page_size: Limit = 50,
        cursor: Cursor = None,
    ) -> dict[str, Any]:
        query = query_for(request)
        levels = _LOG_LEVELS[_LOG_LEVELS.index(min_level) :] if min_level else None
        if min_level and source != "system" or run_id and source != "run":
            raise OpsHttpError(422, "LOG_FILTER_UNSUPPORTED", "Unsupported log filter")
        async with query.snapshot(engine) as conn:
            data = await _page_rows(
                query,
                conn,
                LOG_QUERIES[source],
                f"log-{source}",
                {"q": q, "levels": levels, "run_id": run_id},
                size=page_size,
                cursor=cursor,
            )
        return query.response(
            {
                "items": [
                    _safe_row(row) | {"source": source, "app": app_name, "log_id": row["ref"]}
                    for row in data
                ]
            }
        )

    @router.get("/timeline/{request_id}", response_model=OpsEnvelope[ObservationItems])
    async def timeline(request: Request, request_id: str) -> dict[str, Any]:
        from kortravelcommon.ops.request_id import is_valid_request_id

        if not is_valid_request_id(request_id):
            raise OpsHttpError(422, "INVALID_REQUEST_ID", "Invalid request ID")
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await rows(conn, TIMELINE, {"id": request_id})
        return query.response(
            {
                "items": [
                    _safe_row(row)
                    | {"app": app_name, "summary": redact_text(row["summary"] or "")[:500]}
                    for row in data
                ]
            }
        )
