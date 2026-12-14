"""Weather 관리자 로그의 기간 지정 조회. 별도의 DB 연결이나 라우터를 만들지 않는다."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, cast

from kortravelcommon.ops.cursor import CursorCodec, CursorTampered, query_fingerprint
from kortravelcommon.ops.log_query import LogQuery, LogQueryEngine
from kortravelcommon.ops.models import OpsLogListData, OpsLogRecord, OpsPageMeta, OpsTimelineData
from kortravelcommon.ops.redaction import redact_value
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .ops_live import OpsHttpError
from .ops_query import CALL_TARGET, REQUEST_ROUTE, ReadQuery
from .ops_telemetry import _strip_url_credentials


class ConsoleLogs(OpsLogListData):
    """첫 페이지의 기간 상한을 고정한다. 전체 건수는 집계하지 않는다."""

    first_cursor: str


_KIND = "weather-console-logs-v2"
_SEARCH_LIMIT = 1000

# 형식은 시각, 정렬용 PK, 표시 ID, 수준, 메시지, 로거, 이벤트, 요청, 실행, 작업자, 상세 순서다.
# 대상 표와 SQL 조각은 상수로만 선택한다. 검색어는 SQL에 전달하지 않는다.
_BRANCHES = {
    "system": """
        SELECT at, log_id AS pk, log_id AS display_id, level, message, logger, event,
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
    "audit": """
        SELECT created_at AS at, CAST(id AS text) AS pk, CAST(action_id AS text) AS display_id,
               'INFO' AS level, concat_ws(' ',action,result) AS message,
               NULL::text AS logger, action AS event, request_id, NULL::text AS run_id, actor,
               jsonb_strip_nulls(jsonb_build_object(
                   'target_kind',target_kind,'result',result,'reason_code',reason_code
               )) AS detail
        FROM ops_console.ops_action
    """,
    "request": f"""
        SELECT at, request_log_id AS pk, request_log_id AS display_id, 'INFO' AS level,
               concat_ws(' ',method,{REQUEST_ROUTE},status) AS message,
               NULL::text AS logger,
               error_code AS event, request_id, NULL::text AS run_id, NULL::text AS actor,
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
         action || ' ' || COALESCE(result,state), NULL::text,
         NULL, NULL, NULL, NULL
  FROM ops_console.ops_action
  WHERE request_id=:rid OR recovered_request_id=:rid OR resolved_request_id=:rid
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


class _LogCursor(CursorCodec):
    """공용 위치에 Weather 원장과 실행 순번을 결합하고 이전 v2 위치도 읽는다."""

    def __init__(self, query: ReadQuery, filters: dict[str, Any]) -> None:
        self.query = query
        self.filters = filters
        self.seq = int(query.meta.live_cursor or "0")
        self.legacy = False
        self.first: dict[str, Any] = {}
        self.search_top: dict[str, str] | None = None
        self.initial = True

    def decode(self, cursor: str, *, kind: str, fingerprint: str) -> dict[str, Any]:
        self.initial = False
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
        # 검색 재개 지점은 검사한 후보 수로 정해진다. 첫 일치 행부터 다시 읽으면
        # 앞의 불일치 행이 빠져 첫 쪽의 검사 범위가 달라진다.
        if self.search_top is not None:
            key = {**key, "top": self.search_top}
        if "at" not in key:
            self.first = key
            self.query.meta.generated_at = datetime.fromisoformat(key["anchor"])
        return self.sign(key)

    def sign(self, position: dict[str, Any]) -> str:
        return self.query.codec.encode(
            kind=_KIND,
            fingerprint=query_fingerprint(_KIND, self.filters),
            key={"position": position, "seq": self.seq, "legacy": self.legacy},
        )


@dataclass
class _Snapshot:
    """공용 조회가 열 연결을 기존 읽기 전용 스냅샷으로 한정한다."""

    conn: AsyncConnection
    cursor: _LogCursor | None = None
    resume: dict[str, Any] | None = None
    project: Callable[[Any], OpsLogRecord] | None = None

    def connect(self) -> nullcontext[_Snapshot]:
        return nullcontext(self)

    def _params(self, params: dict[str, Any]) -> dict[str, Any]:
        if self.cursor is None:
            return params
        return {**params, "event_seq": self.cursor.seq, "legacy": self.cursor.legacy}

    async def execute(self, sql: Any, params: dict[str, Any]) -> Any:
        return await self.conn.execute(sql, self._params(params))

    @asynccontextmanager
    async def stream(self, sql: Any, params: dict[str, Any]) -> AsyncIterator[AsyncIterator[Any]]:
        # Common은 한도 초과를 오류로 처리한다. Weather는 한 건 더 확인하고
        # 마지막 검사 위치를 반환해 빈 페이지에서도 이어서 탐색할 수 있다.
        async with self.conn.stream(sql, self._params(params)) as result:
            yield self._bounded(result)

    async def _bounded(self, result: AsyncIterator[Any]) -> AsyncIterator[Any]:
        project = self.project
        assert project is not None and self.cursor is not None
        batch: list[Any] = []
        last = None
        count = 0
        resume = None
        async for row in result:
            if count == _SEARCH_LIMIT and last is not None:
                resume = {"at": last.at.isoformat(), "log_id": last.log_id}
                break
            if count == 0 and self.cursor.initial:
                self.cursor.search_top = {
                    "at": row.at.isoformat().replace("+00:00", "Z"), "log_id": row.log_id,
                }
            count += 1
            last = row
            batch.append(row)
            if len(batch) == 32:
                # DB 연결·커서는 이벤트 루프에 둔다. 표시값 변환만 묶어서 처리한다.
                for item in await asyncio.to_thread(list, map(project, batch)):
                    yield item
                batch = []
        if batch:
            for item in await asyncio.to_thread(list, map(project, batch)):
                yield item
        self.resume = resume


@dataclass(frozen=True, kw_only=True)
class _WeatherLogs(LogQueryEngine):
    display_message: Callable[[str, int], str]
    display_ids: dict[str, str] = field(default_factory=dict)

    def _record(self, row: Any, app: str) -> OpsLogRecord:
        if isinstance(row, OpsLogRecord):
            return row
        # 가린 요청·실행 ID만 공용 검색에 넘긴다. 정렬 키는 커서 발급 뒤 표시 ID로 복원한다.
        item = _project(dict(row._mapping), app, self.display_message)
        self.display_ids[row.log_id] = self.display_message(
            _strip_url_credentials(row.display_id), 4096
        )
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
    display_message: Callable[[str, int], str],
) -> ConsoleLogs:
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
        search_window=_SEARCH_LIMIT, display_message=display_message,
    )
    snapshot = _Snapshot(conn, codec, project=lambda row: reader._record(row, app_name))
    try:
        data, page = await reader.read_logs(cast(AsyncEngine, snapshot), app_name, codec, params)
    except CursorTampered as exc:
        raise OpsHttpError(422, "CURSOR_TAMPERED", "Invalid cursor") from exc
    assert data.first_cursor is not None
    if snapshot.resume is not None:
        query.add_source("logs.search", "LOG_SEARCH_LIMIT")
        page["next_cursor"] = codec.sign(codec.first | snapshot.resume)
    query.meta.page = OpsPageMeta(**page)
    for item in data.items:
        item.log_id = reader.display_ids[item.log_id]
    return ConsoleLogs(items=data.items, first_cursor=data.first_cursor)


async def read_timeline(
    query: ReadQuery,
    conn: AsyncConnection,
    request_id: str,
    app_name: str,
    display_message: Callable[[str, int], str],
) -> OpsTimelineData:
    reader = LogQueryEngine(
        rows_sql=_ROWS, timeline_sql=TIMELINE, timeline_limit=5 * 101,
        redact_extra=lambda value: display_message(_strip_url_credentials(value), 500),
    )
    data, _ = await reader.read_timeline(cast(AsyncEngine, _Snapshot(conn)), app_name, request_id)
    # 종류별 최신 100건을 유지한다. HTTP 요약은 Weather 응답에 포함하지 않는다.
    counts: dict[str, int] = {}
    items = []
    for item in reversed(data.items):
        counts[item.kind] = counts.get(item.kind, 0) + 1
        if counts[item.kind] > 100:
            query.add_source(f"timeline.{item.kind}", "TIMELINE_TRUNCATED")
            continue
        item.ref = display_message(_strip_url_credentials(item.ref), 500)
        items.append(item)
    return OpsTimelineData(request_id=request_id, items=items[::-1])
