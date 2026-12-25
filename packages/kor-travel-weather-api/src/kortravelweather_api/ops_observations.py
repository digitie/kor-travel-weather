"""Read the Weather request, call and log records without exposing raw request bodies."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Query, Request
from kortravelcommon.ops.action_store import ACTION_VISIBLE_SQL
from kortravelcommon.ops.live import Principal
from kortravelcommon.ops.log_query import read_log_rows
from kortravelcommon.ops.models import LogLevel, OpsEnvelope, OpsTimelineData
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .ops_live import OpsAccess, OpsHttpError, require_ops_admin
from .ops_log_console import ConsoleLogs, read_console_logs, read_timeline
from .ops_query import (
    ACTION_RESULT_SQL,
    CALL_TARGET,
    REQUEST_ROUTE,
    ReadQuery,
    iso,
    rows,
    safe_call_url,
)
from .ops_redaction import WeatherRedaction
from .ops_views import LOG_LEVELS

_LOG_LEVELS = list(LOG_LEVELS)
Limit = Annotated[int, Query(ge=1, le=200)]
Cursor = Annotated[str | None, Query(max_length=2048)]
_TARGET_LIMIT = 200
CALL_FIELDS = f"""
call_id,direction,request_id,run_id,step_key,{CALL_TARGET} AS target,operation,method,url,
status,result_code,duration_ms,bytes_in,attempt,error_class,started_at,ended_at
"""

# All names in these statements are server constants. User filters are binds.
LOG_QUERIES = {
    "system": f"""
    SELECT at, log_id AS ref, level, logger, event, message, request_id,run_id,
           CASE WHEN {ACTION_VISIBLE_SQL} THEN actor END AS actor,detail
    FROM ops_console.ops_log
    WHERE (CAST(:q AS text) IS NULL OR strpos(lower(message),lower(:q)) > 0)
      AND (CAST(:levels AS text[]) IS NULL OR level=ANY(CAST(:levels AS text[])))
    """,
    "request": f"""
    SELECT at,request_log_id AS ref,request_id,method,{REQUEST_ROUTE} AS route,
           status,duration_ms,error_code
    FROM ops_console.ops_request_log
    WHERE (CAST(:q AS text) IS NULL OR strpos(lower({REQUEST_ROUTE}),lower(:q)) > 0)
    """,
    "audit": f"""
    SELECT created_at AS at,action_id::text AS ref,request_id,actor,action,target_kind,target_id,
           {ACTION_RESULT_SQL} AS result,reason_code,reason
    FROM ops_console.ops_action
    WHERE {ACTION_VISIBLE_SQL}
      AND (CAST(:q AS text) IS NULL OR strpos(lower(action),lower(:q)) > 0)
    """,
    "run": """
    SELECT created_at AS at,seq::text AS ref,key AS run_id,kind,data AS detail
    FROM ops_console.ops_event
    WHERE topic IN ('dagster.run','dagster.step')
      AND (CAST(:run_id AS text) IS NULL OR key=:run_id OR data->>'run_id'=:run_id)
      AND (CAST(:q AS text) IS NULL OR strpos(lower(kind),lower(:q)) > 0)
    """,
}


class ObservationItems(BaseModel):
    items: list[dict[str, Any]]


def _safe_row(
    row: dict[str, Any], redaction: WeatherRedaction,
) -> dict[str, Any]:
    output = {}
    for name, value in row.items():
        if isinstance(value, datetime):
            value = iso(value)
        elif name == "url" and isinstance(value, str):
            value = safe_call_url(redaction.protect(value))
        output[name] = value
    return redaction.observation(output)


def _targets(
    query: ReadQuery, source: str, data: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    query.add_source(source, "CALL_TARGET_LIMIT" if len(data) > _TARGET_LIMIT else None)
    return data[:_TARGET_LIMIT]


async def _page_rows(
    query: ReadQuery,
    conn: AsyncConnection,
    sql: str,
    kind: str,
    filters: dict[str, Any],
    *,
    size: int,
    cursor: str | None,
    audit_actor: str | None = None,
) -> list[dict[str, Any]]:
    key = query.decode(kind, filters, cursor)
    # 기존 두 필드 커서는 계속 받되 새 커서는 원장과 페이지 크기도 고정한다.
    if key and len(key) > 2 and key[2:] != [size, query.meta.ledger_id]:
        raise OpsHttpError(422, "CURSOR_TAMPERED", "Invalid cursor")
    page, more = await read_log_rows(
        conn, f"SELECT * FROM ({sql}) page_rows WHERE TRUE",
        {**filters, "audit_actor": audit_actor},
        at_column="at", key_column="ref", page_size=size,
        after=(datetime.fromisoformat(key[0]), key[1]) if key else None,
    )
    data = [dict(row._mapping) for row in page]
    last = data[-1] if more else None
    boundary = [last["at"].isoformat(), last["ref"], size, query.meta.ledger_id] if last else None
    query.page(kind, filters, size, boundary)
    return data


async def _require_read(principal: Annotated[Principal, Depends(require_ops_admin)]) -> None:
    if "ops:read" not in principal.scopes:
        raise OpsHttpError(403, "FORBIDDEN", "Forbidden")


async def _require_logs(principal: Annotated[Principal, Depends(require_ops_admin)]) -> None:
    if not {"ops:read", "ops:logs"}.issubset(principal.scopes):
        raise OpsHttpError(403, "FORBIDDEN", "Forbidden")


def install_observations(
    router: APIRouter,
    engine: AsyncEngine,
    query_for: Callable[[Request], ReadQuery],
    *,
    app_name: str,
    redaction: WeatherRedaction,
) -> None:
    @router.get(
        "/calls/outbound", dependencies=[Depends(_require_read)],
        response_model=OpsEnvelope[ObservationItems],
    )
    async def outbound(
        request: Request, hours: Annotated[int, Query(ge=1, le=168)] = 24
    ) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await rows(
                conn,
                f"""
                SELECT {CALL_TARGET} AS target, count(*) AS calls,
                  count(*) FILTER (
                    WHERE status IS NULL OR status>=400 OR error_class IS NOT NULL
                  ) AS errors,
                  CAST(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS int) AS p95_ms,
                  max(ended_at) AS last_call_at
                FROM ops_console.ops_call_log
                WHERE direction='outbound' AND started_at>=:end_at-make_interval(hours=>:hours)
                  AND started_at<:end_at
                GROUP BY 1 ORDER BY calls DESC,1 LIMIT :take
            """,
                {"hours": hours, "end_at": query.meta.generated_at, "take": _TARGET_LIMIT + 1},
            )
        targets = _targets(query, "calls.outbound", data)
        return query.response({
            "items": [_safe_row(row, redaction) | {"quota": None} for row in targets]
        })

    @router.get(
        "/calls/inbound", dependencies=[Depends(_require_logs)],
        response_model=OpsEnvelope[ObservationItems],
    )
    async def inbound(
        request: Request, page_size: Limit = 50, cursor: Cursor = None
    ) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await _page_rows(
                query,
                conn,
                f"""
                SELECT at,request_log_id AS ref,request_log_id,request_id,method,
                       {REQUEST_ROUTE} AS route,status,duration_ms,bytes_out,error_code
                FROM ops_console.ops_request_log
            """,
                "requests",
                {},
                size=page_size,
                cursor=cursor,
            )
        query.add_source("calls.inbound")
        return query.response({"items": [_safe_row(row, redaction) for row in data]})

    @router.get(
        "/calls", dependencies=[Depends(_require_logs)],
        response_model=OpsEnvelope[ObservationItems],
    )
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
                WHERE direction='outbound' AND (CAST(:target AS text) IS NULL
                      OR {CALL_TARGET}=:target)
                """,
                "outbound-calls",
                {"target": target},
                size=page_size,
                cursor=cursor,
            )
        query.add_source("calls.outbound")
        return query.response({"items": [_safe_row(row, redaction) for row in data]})

    @router.get(
        "/calls/{call_id}", dependencies=[Depends(_require_logs)],
        response_model=OpsEnvelope[dict[str, Any]],
    )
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
        return query.response(_safe_row(result[0], redaction))

    @router.get(
        "/dependencies", dependencies=[Depends(_require_read)],
        response_model=OpsEnvelope[ObservationItems],
    )
    async def dependencies(request: Request) -> dict[str, Any]:
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            data = await rows(
                conn,
                f"""
                SELECT DISTINCT ON (1) {CALL_TARGET} AS target,ended_at,
                       status AS http_status,error_class
                FROM ops_console.ops_call_log
                WHERE direction='outbound' AND started_at>=:end_at-interval '24 hours'
                  AND started_at<:end_at
                ORDER BY 1, started_at DESC, call_id DESC LIMIT :take
            """,
                {"end_at": query.meta.generated_at, "take": _TARGET_LIMIT + 1},
            )
        targets = _targets(query, "dependencies", data)
        return query.response(
            {
                "items": [
                    _safe_row(row | {"name": row["target"]}, redaction)
                    | {
                        "status": "ok"
                        if not row["error_class"] and 200 <= (row["http_status"] or 0) < 400
                        else "unavailable",
                    }
                    for row in targets
                ]
            }
        )

    @router.get(
        "/logs",
        dependencies=[Depends(_require_logs)],
        response_model=OpsEnvelope[ConsoleLogs | ObservationItems],
        response_model_exclude_unset=True,
    )
    async def logs(
        request: Request,
        access: OpsAccess,
        source: Literal["all", "system", "run", "audit", "request"] = "system",
        minutes: Annotated[
            int | None,
            Query(description="조회 기간(분)", json_schema_extra={"enum": [15, 60, 1440, None]}),
        ] = None,
        min_level: LogLevel | None = None,
        q: Annotated[str | None, Query(max_length=200)] = None,
        run_id: Annotated[str | None, Query(max_length=64)] = None,
        page_size: Limit = 50,
        cursor: Cursor = None,
    ) -> dict[str, Any]:
        """기간을 지정하면 네 원천을 같은 시간 범위와 기준 시각으로 조회한다.

        all은 기간 조회 전용이다. 기간 조회는 run_id 대신 q로 실행 ID를 검색한다.
        동작 기록과 이름은 관리자가 아니면 자기 것만 보인다.
        수준이 없는 실행·감사·요청은 INFO로 분류한다. 집계는 제공하지 않는다.
        검색은 한 번에 최대 1,000건의 표시 가능한 문자열을 검사한다. 검색 한도에
        도달하면 빈 페이지라도 LOG_SEARCH_LIMIT과 다음 커서로 이어서 조회할 수 있다.

        meta.generated_at과 발생 시각 범위, 실행 원장의 순번 상한은 첫 조회에 고정한다.
        시스템·요청·감사에는 커밋 순서를 보장하는 저장 순번이 없어 페이지 사이에
        지연 저장된 행을 놓치거나 다시 볼 수 있다. 최신 기록은 커서 없이 새로 조회한다.
        """
        query = query_for(request)
        levels = _LOG_LEVELS[_LOG_LEVELS.index(min_level) :] if min_level else None
        if (q and "\x00" in q) or (run_id and "\x00" in run_id):
            raise OpsHttpError(422, "INVALID_QUERY", "Invalid search string")
        if minutes is not None:
            if minutes not in (15, 60, 1440) or run_id is not None:
                raise OpsHttpError(422, "LOG_FILTER_UNSUPPORTED", "Unsupported log filter")
            async with query.snapshot(engine) as conn:
                result = await read_console_logs(
                    query,
                    conn,
                    app_name=app_name,
                    source=source,
                    minutes=minutes,
                    levels=levels or _LOG_LEVELS,
                    q=q,
                    page_size=page_size,
                    cursor=cursor,
                    redaction=redaction,
                    audit_actor=access.audit_actor,
                )
            return query.response(result)
        if source == "all" or (min_level and source != "system") or (run_id and source != "run"):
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
                audit_actor=access.audit_actor,
            )
        return query.response(
            {
                "items": [
                    _safe_row(row | {"log_id": row["ref"]}, redaction)
                    | {"source": source, "app": app_name}
                    for row in data
                ]
            }
        )

    @router.get(
        "/timeline/{request_id}",
        dependencies=[Depends(_require_logs)],
        response_model=OpsEnvelope[OpsTimelineData],
    )
    async def timeline(
        request: Request,
        request_id: str,
        access: OpsAccess,
    ) -> dict[str, Any]:
        """저장된 요청 표본과 관련 이벤트를 종류별 최신 100건까지 시간순으로 돌려준다.

        실제 생략이 있으면 meta.sources에 해당 종류와 TIMELINE_TRUNCATED를 추가한다.
        """
        from kortravelcommon.ops.request_id import is_valid_request_id

        if (
            not is_valid_request_id(request_id)
            or redaction.protect(request_id, field="request_id") != request_id
        ):
            raise OpsHttpError(422, "INVALID_REQUEST_ID", "Invalid request ID")
        query = query_for(request)
        async with query.snapshot(engine) as conn:
            timeline_data = await read_timeline(
                query, conn, request_id, app_name, redaction, access.audit_actor
            )
        return query.response(timeline_data)
