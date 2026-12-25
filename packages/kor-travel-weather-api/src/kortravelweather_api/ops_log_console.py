"""Weather 관리자 로그의 기간 지정 조회. 별도의 DB 연결이나 라우터를 만들지 않는다."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, cast

from kortravelcommon.ops.action_store import ACTION_VISIBLE_SQL
from kortravelcommon.ops.cursor import CursorCodec, CursorTampered, query_fingerprint
from kortravelcommon.ops.log_query import LogQuery, LogQueryEngine, LogReadStatus
from kortravelcommon.ops.models import OpsLogListData, OpsLogRecord, OpsPageMeta, OpsTimelineData
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncConnection

from .ops_live import OpsHttpError
from .ops_query import ACTION_RESULT_SQL, CALL_TARGET, REQUEST_ROUTE, ReadQuery
from .ops_redaction import WeatherRedaction, first_line


class ConsoleLogs(OpsLogListData):
    """첫 페이지의 기간 상한을 고정한다. 전체 건수는 집계하지 않는다."""

    first_cursor: str


_KIND = "weather-console-logs-v2"
_SEARCH_LIMIT = 1000

# 형식은 시각, 정렬용 PK, 표시 ID, 수준, 메시지, 로거, 이벤트, 요청, 실행, 작업자, 상세 순서다.
# 대상 표와 SQL 조각은 상수로만 선택한다. 검색어는 SQL에 전달하지 않는다.
_BRANCHES = {
    "system": f"""
        SELECT at, log_id AS pk, log_id AS display_id, level, message, logger, event,
               request_id, run_id, CASE WHEN {ACTION_VISIBLE_SQL} THEN actor END AS actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'job_key',detail->'job_key','step_key',detail->'step_key',
                   'status',detail->'status','dataset_key',detail->'dataset_key',
                   'error_code',detail->'error_code','error_class',detail->'error_class',
                   'duration_ms',detail->'duration_ms','attempt',detail->'attempt'
               )) AS detail
        FROM ops_console.ops_log
    """,
    "run": """
        SELECT created_at AS at, CAST(seq AS text) AS pk, CAST(seq AS text) AS display_id,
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
        FROM ops_console.ops_event
        WHERE topic IN ('dagster.run','dagster.step') AND seq <= :event_seq
    """,
    "audit": f"""
        SELECT created_at AS at, CAST(id AS text) AS pk, CAST(action_id AS text) AS display_id,
               'INFO' AS level, concat_ws(' ',action,{ACTION_RESULT_SQL}) AS message,
               NULL::text AS logger, action AS event, request_id, NULL::text AS run_id, actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'target_kind',target_kind,'result',{ACTION_RESULT_SQL},'reason_code',reason_code
               )) AS detail
        FROM ops_console.ops_action WHERE {ACTION_VISIBLE_SQL}
    """,
    "request": f"""
        SELECT at, request_log_id AS pk, request_log_id AS display_id, 'INFO' AS level,
               concat_ws(' ',method,{REQUEST_ROUTE},status) AS message,
               NULL::text AS logger,
               error_code AS event, request_id, NULL::text AS run_id,
               CASE WHEN {ACTION_VISIBLE_SQL} THEN actor END AS actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'status',status,'duration_ms',duration_ms,'error_code',error_code
               )) AS detail
        FROM ops_console.ops_request_log
    """,
}


# 종류마다 한 건 더 읽어 실제로 생략한 경우만 원천 상태에 표시한다.
TIMELINE = f"""
SELECT * FROM (
 (SELECT at, 'request' AS kind, request_log_id AS ref,
         concat_ws(' ', method, {REQUEST_ROUTE}, status) AS summary,
         NULL::text AS level, method, {REQUEST_ROUTE} AS route,
         status, duration_ms
  FROM ops_console.ops_request_log WHERE request_id=:rid
  ORDER BY at DESC, request_log_id DESC LIMIT 101)
 UNION ALL
 (SELECT started_at, 'call', call_id,
         {CALL_TARGET} || ' ' || method || COALESCE(' ' || status::text,''), NULL::text,
         NULL, NULL, NULL, NULL
  FROM ops_console.ops_call_log WHERE request_id=:rid
  ORDER BY started_at DESC, call_id DESC LIMIT 101)
 UNION ALL
 (SELECT at, 'log', log_id, message, level, NULL, NULL, NULL, NULL
  FROM ops_console.ops_log WHERE request_id=:rid
  ORDER BY at DESC, log_id DESC LIMIT 101)
 UNION ALL
 (SELECT created_at, 'action', action_id::text,
         action || ' ' || COALESCE({ACTION_RESULT_SQL},state), NULL::text,
         NULL, NULL, NULL, NULL
  FROM ops_console.ops_action
  WHERE {ACTION_VISIBLE_SQL}
    AND (request_id=:rid OR recovered_request_id=:rid OR resolved_request_id=:rid)
  ORDER BY created_at DESC, action_id DESC LIMIT 101)
 UNION ALL
 (SELECT coalesce(started_at,ended_at,recorded_at), 'run_event', run_id,
         job_key || ' ' || status, NULL::text,
         NULL, NULL, NULL, NULL
  FROM ops_console.ops_run_summary WHERE request_id=:rid
  ORDER BY 1 DESC, run_id DESC LIMIT 101)
) timeline
"""


def _branch(source: str) -> str:
    # 원천마다 PK가 겹칠 수 있다. 서명은 암호화가 아니므로 검색 중단점도
    # 원문 ID 대신 고정 길이의 정렬 키로 보낸다. 이전 커서는 기존 순서를 유지한다.
    return f"""
        SELECT records.*, '{source}' AS source,
               '{source}:' || CASE WHEN :legacy THEN pk
                   ELSE encode(sha256(convert_to(pk, 'UTF8')), 'hex') END AS log_id
        FROM ({_BRANCHES[source]}) records
    """


_ROWS = " UNION ALL ".join(_branch(name) for name in _BRANCHES)


def _project(
    record: dict[str, Any],
    app_name: str,
    redaction: WeatherRedaction,
) -> OpsLogRecord:
    # 원문 JSON이나 자유 기재 사유를 내보내지 않는다. 허용한 키도 중첩 값은 제외한다.
    detail = {
        key: value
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
        **{key: record[key] for key in fields},
    }
    safe = redaction.observation(item)
    safe["detail"] = {
        key: first_line(value, 4096) if isinstance(value, str) else value
        for key, value in safe["detail"].items()
    }
    return OpsLogRecord.model_validate(safe)


class _LogCursor(CursorCodec):
    """공용 위치에 Weather 원장과 실행 순번을 결합하고 이전 v2 위치도 읽는다."""

    def __init__(self, query: ReadQuery, filters: dict[str, Any]) -> None:
        self.query = query
        self.filters = filters
        self.seq = int(query.meta.live_cursor or "0")
        self.legacy = False

    def decode(self, cursor: str, *, kind: str, fingerprint: str) -> dict[str, Any]:
        key = self.query.decode(_KIND, self.filters, cursor)
        if isinstance(key, list):
            anchor, seq, *boundary = key
            self.seq = int(seq)
            self.legacy = True
            position = {"anchor": anchor}
            if boundary:
                at, source, pk = boundary
                position.update(at=at, log_id=f"{source}:{pk}")
            return position
        self.seq = key["seq"]
        self.legacy = key["legacy"]
        return cast(dict[str, Any], key["position"])

    def encode(self, *, kind: str, fingerprint: str, key: Any) -> str:
        return self.sign(key)

    def sign(self, position: dict[str, Any]) -> str:
        return self.query.codec.encode(
            kind=_KIND,
            fingerprint=query_fingerprint(_KIND, self.filters),
            key={"position": position, "seq": self.seq, "legacy": self.legacy},
        )


@dataclass(frozen=True, kw_only=True)
class _WeatherLogs(LogQueryEngine):
    redaction: WeatherRedaction
    display_ids: dict[str, str] = field(default_factory=dict)

    def _safe(self, value: str) -> str:
        # 공용 PII 가림으로 설정값 일부가 바뀌기 전에 원문에서 자격 증명을 검사한다.
        return self.redaction.message(value, 500)

    def _record(self, row: Any, app: str) -> OpsLogRecord:
        # 가린 요청·실행 ID만 공용 검색에 넘긴다. 정렬 키는 커서 발급 뒤 표시 ID로 복원한다.
        item = _project({**row._mapping, "log_id": row.display_id}, app, self.redaction)
        self.display_ids[row.log_id] = item.log_id
        item.log_id = row.log_id
        return item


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
    redaction: WeatherRedaction,
    audit_actor: str | None,
) -> ConsoleLogs:
    """``audit_actor``를 주면 동작과 이름은 그 계정의 것만 보인다."""
    needle = (q or "").strip() or None
    filters = dict(
        ledger=query.meta.ledger_id,
        source=source,
        minutes=minutes,
        levels=levels,
        q=needle,
        page_size=page_size,
    )
    try:
        params = LogQuery.model_validate({
            "source": source, "minutes": minutes, "min_level": levels[0],
            "q": q or "", "page_size": page_size, "cursor": cursor,
        })
    except ValidationError as exc:
        raise OpsHttpError(422, "INVALID_QUERY", "Invalid search string") from exc
    codec = _LogCursor(query, filters)
    reader = _WeatherLogs(
        rows_sql=_ROWS, timeline_sql=TIMELINE, include_totals=False,
        search_window=_SEARCH_LIMIT, search_batch_size=32, redaction=redaction,
    )
    status = LogReadStatus()
    try:
        data, page = await reader.read_logs(
            conn, app_name, codec, params, status=status, resume_search=True,
            bindings=lambda: {
                "event_seq": codec.seq, "legacy": codec.legacy, "audit_actor": audit_actor,
            },
        )
    except CursorTampered as exc:
        raise OpsHttpError(422, "CURSOR_TAMPERED", "Invalid cursor") from exc
    assert data.first_cursor is not None
    assert status.anchor is not None
    query.meta.generated_at = status.anchor
    if status.truncated:
        query.add_source("logs.search", "LOG_SEARCH_LIMIT")
    query.meta.page = OpsPageMeta(**page)
    for item in data.items:
        item.log_id = reader.display_ids[item.log_id]
    return ConsoleLogs(items=data.items, first_cursor=data.first_cursor)


async def read_timeline(
    query: ReadQuery,
    conn: AsyncConnection,
    request_id: str,
    app_name: str,
    redaction: WeatherRedaction,
    audit_actor: str | None,
) -> OpsTimelineData:
    reader = _WeatherLogs(
        rows_sql=_ROWS, timeline_sql=TIMELINE, timeline_limit=5 * 101,
        redaction=redaction,
    )
    data, _ = await reader.read_timeline(
        conn, app_name, request_id, bindings={"audit_actor": audit_actor},
        latest_per_kind=100, include_http=False,
        on_kind_limit=lambda kind: query.add_source(f"timeline.{kind}", "TIMELINE_TRUNCATED"),
    )
    for item in data.items:
        item.ref = redaction.observation({"ref": item.ref})["ref"][:500]
    return OpsTimelineData(request_id=request_id, items=data.items)
