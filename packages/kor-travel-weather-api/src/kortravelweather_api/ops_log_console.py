"""Weather 관리자 로그의 기간 지정 조회. 별도의 DB 연결이나 라우터를 만들지 않는다."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from kortravelcommon.ops.cursor import query_fingerprint
from kortravelcommon.ops.models import OpsLogListData, OpsLogRecord
from kortravelcommon.ops.redaction import redact_value
from sqlalchemy.ext.asyncio import AsyncConnection

from .ops_query import ReadQuery, rows
from .ops_telemetry import _strip_url_credentials


class ConsoleLogs(OpsLogListData):
    """첫 페이지의 기간 상한을 고정한다. 전체 건수는 집계하지 않는다."""

    first_cursor: str


_KIND = "weather-console-logs-v1"

# 형식은 시각, 정렬용 PK, 표시 ID, 수준, 메시지, 로거, 이벤트, 요청, 실행, 작업자, 상세 순서다.
# 대상 표와 SQL 조각은 상수로만 선택한다. 검색어는 바인드하고 부분 문자열로 취급한다.
_BRANCHES = {
    "system": """
        SELECT at, log_id AS pk, log_id, level, message, logger, event,
               request_id, run_id, actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'job_key',detail->'job_key','step_key',detail->'step_key',
                   'status',detail->'status','dataset_key',detail->'dataset_key',
                   'error_code',detail->'error_code','error_class',detail->'error_class',
                   'duration_ms',detail->'duration_ms','attempt',detail->'attempt'
               )) AS detail
        FROM ops_console.ops_log
    """,
    "run": """
        SELECT created_at AS at, CAST(seq AS text) AS pk, CAST(seq AS text) AS log_id,
               'INFO' AS level, kind AS message, NULL::text AS logger, kind AS event,
               CASE WHEN jsonb_typeof(data->'request_id')='string'
                    THEN data->>'request_id' END AS request_id,
               COALESCE(CASE WHEN jsonb_typeof(data->'run_id')='string'
                             THEN NULLIF(data->>'run_id','') END,
                        CASE WHEN topic='dagster.run' THEN key END) AS run_id,
               NULL::text AS actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'step_key',data->'step_key','status',data->'status',
                   'job_key',data->'job_key','error_class',data->'error_class'
               )) AS detail
        FROM ops_console.ops_event WHERE topic IN ('dagster.run','dagster.step')
    """,
    "audit": """
        SELECT created_at AS at, CAST(id AS text) AS pk, CAST(action_id AS text) AS log_id,
               'INFO' AS level, concat_ws(' ',action,result) AS message,
               NULL::text AS logger, action AS event, request_id, NULL::text AS run_id, actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'target_kind',target_kind,'result',result,'reason_code',reason_code
               )) AS detail
        FROM ops_console.ops_action
    """,
    "request": """
        SELECT at, request_log_id AS pk, request_log_id AS log_id, 'INFO' AS level,
               concat_ws(' ',method,split_part(split_part(route,'?',1),'#',1),status) AS message,
               NULL::text AS logger,
               error_code AS event, request_id, NULL::text AS run_id, NULL::text AS actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'status',status,'duration_ms',duration_ms,'error_code',error_code
               )) AS detail
        FROM ops_console.ops_request_log
    """,
}


def _branch(source: str) -> str:
    return f"""
      (SELECT records.*, '{source}' AS source
       FROM ({_BRANCHES[source]}) records
       WHERE at >= :window_start AND at <= :anchor
         AND (CAST(:before_at AS timestamptz) IS NULL
              OR (at, '{source}'::text, pk) < (:before_at, :before_source, :before_pk))
         AND level = ANY(CAST(:levels AS text[]))
         AND (CAST(:q AS text) IS NULL OR
              strpos(lower(message),lower(:q)) > 0 OR strpos(lower(logger),lower(:q)) > 0 OR
              strpos(lower(event),lower(:q)) > 0 OR strpos(lower(request_id),lower(:q)) > 0 OR
              strpos(lower(run_id),lower(:q)) > 0)
       ORDER BY at DESC, pk DESC LIMIT :take)
    """


def _project(
    record: dict[str, Any],
    app_name: str,
    display_message: Callable[[str, int], str],
) -> OpsLogRecord:
    # 원문 JSON이나 자유 기재 사유를 내보내지 않는다. 허용한 키도 중첩 값은 제외한다.
    def clean(value: Any) -> Any:
        return (
            display_message(_strip_url_credentials(value), 4096)
            if isinstance(value, str)
            else value
        )

    detail = {
        key: clean(value)
        for key, value in record["detail"].items()
        if isinstance(value, (str, int, float, bool))
    }
    fields = ("message", "logger", "event", "actor", "request_id", "run_id")
    item = {
        "log_id": record["log_id"],
        "source": record["source"],
        "app": app_name,
        "at": record["at"],
        "level": record["level"],
        "detail": detail,
        **{key: clean(record[key]) for key in fields},
    }
    return OpsLogRecord.model_validate(redact_value(item))


def _matches(item: OpsLogRecord, needle: str) -> bool:
    # 저장 뒤 추가로 가려진 문자열도 검색 성공 여부로 노출하지 않는다.
    return any(
        needle in value.casefold()
        for value in (item.message, item.logger, item.event, item.request_id, item.run_id)
        if value
    )


async def read_console_logs(
    query: ReadQuery,
    conn: AsyncConnection,
    *,
    app_name: str,
    source: str,
    minutes: int,
    levels: list[str],
    q: str | None,
    page_size: int,
    cursor: str | None,
    display_message: Callable[[str, int], str],
) -> ConsoleLogs:
    """호출자가 원천·범위·수준을 검증하고 query.snapshot(engine)의 연결을 전달한다."""
    needle = (q or "").strip() or None
    filters = dict(
        ledger=query.meta.ledger_id,
        source=source,
        minutes=minutes,
        levels=levels,
        q=needle,
        page_size=page_size,
    )
    key = query.decode(_KIND, filters, cursor)
    anchor = datetime.fromisoformat(key[0]) if key else datetime.now(UTC)
    boundary: list[str] = key[1:] if key else []
    wanted = tuple(_BRANCHES) if source == "all" else (source,)
    branches = " UNION ALL ".join(_branch(name) for name in wanted)
    sql = f"""SELECT * FROM ({branches}) candidates
              ORDER BY at DESC, source DESC, pk DESC LIMIT :take"""
    first = [anchor.isoformat()]
    items: list[OpsLogRecord] = []
    last_visible: list[str] = []
    next_key = None
    # 평상시 한 문장이다. 응답 가림으로 검색 후보가 빠진 경우에만 같은 snapshot에서
    # 보충한다. 무제한 순회하지 않고 한도 초과 시 누락 상태와 다음 탐색 위치를 준다.
    for _ in range(4):
        records = await rows(
            conn,
            sql,
            {
                "window_start": anchor - timedelta(minutes=minutes),
                "anchor": anchor,
                "before_at": datetime.fromisoformat(boundary[0]) if boundary else None,
                "before_source": boundary[1] if boundary else None,
                "before_pk": boundary[2] if boundary else None,
                "levels": levels,
                "q": needle,
                "take": page_size + 1,
            },
        )
        for record in records:
            item = _project(record, app_name, display_message)
            if needle and not _matches(item, needle.casefold()):
                continue
            if len(items) == page_size:
                next_key = [*first, *last_visible]
                break
            items.append(item)
            last_visible = [record["at"].isoformat(), record["source"], record["pk"]]
        if next_key or len(records) <= page_size:
            break
        last = records[-1]
        boundary = [last["at"].isoformat(), last["source"], last["pk"]]
    else:
        query.add_source("logs.search", "LOG_SEARCH_LIMIT")
        next_key = [*first, *boundary]
    query.page(_KIND, filters, page_size, next_key)
    first_cursor = query.codec.encode(
        kind=_KIND,
        fingerprint=query_fingerprint(_KIND, filters),
        key=first,
    )
    return ConsoleLogs(items=items, first_cursor=first_cursor)
