"""끝난 export attempt와 그 수령 행을 보존 기간(7일) 뒤 지운다(소유자 결정 2026-12-12).

attempt는 scope마다 run마다 하나라(운영 약 28개/분) 지우지 않으면 attempt·scope plan·예상 chunk·
receipt chunk·완결·terminal 증거·검증 행이 끝없이 쌓인다(2026-12-12 odroid: attempt 176만 행, 묶음
약 5.2 GiB). 공개 성공 증거인 generation은 attempt를 FK로 가리키지 않아(``export_heads``) 그대로
남는다.

지우는 attempt는 다음을 **모두** 만족한다(한 문장 안에서 판정하고 같은 transaction으로 지운다).

- 끝났다: 퇴역(``status = 'failed'``)했거나 게시됐다(``published_at``). 미결(preparing·sealed
  미게시)은 지우지 않는다.
- 끝난 시각(게시 시각, 없으면 봉인·생성 시각)이 보존 기간보다 오래됐다.
- scope의 현재 소유 attempt가 아니다(``scope_owners.active_attempt_id`` — 상태 조회가 이 행을
  읽는다).
- 그 generation을 아무도 읽지 않는다: 현재 head, 승인 inventory, 남은 snapshot handle이 가리키지
  않고, 일별 요약 checkpoint가 이미 지나갔다(일별 집계와 inventory·snapshot 검산이 generation의
  scope plan을 attempt id로 읽는다).
- receipt chunk가 가리키는 artifact가 이미 없다(남은 artifact의 receipt는 지우지 않는다).

scope plan·승격 pin은 attempt FK가 없어 같은 transaction에서 직접 지우고, 예상 chunk·receipt chunk
(→ 검증 행)·완결·terminal 증거는 ``ON DELETE CASCADE``로 함께 지워진다.

순서: 보존 기간 전에 시작한 run을 ``started_at`` 순으로 ``RUN_PAGE``개씩 고르고 그 run들의 attempt
(``run_id`` 색인)를 지운다. 한 run의 attempt·자식 행은 함께 삽입되어 heap에서 이웃이라 FPI가 적다.
batch마다 commit하고(``batch_size`` 상한), run 묶음을 다 지웠을 때만 다음 묶음으로 넘어간다.
남기는 attempt(현재 소유·head 등)는 매번 다시 판정한다 — 정리는 매일 처음 run부터 다시 걷는다.

디스크: DELETE는 행만 dead로 만든다. autovacuum이 그 자리를 같은 표의 새 행에 돌려줄 뿐 파일을
줄이지 않는다(VACUUM FULL은 하지 않는다). 첫 정리 뒤 표 크기는 그대로이고 그 뒤로 커지지 않는다.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import bindparam, text

#: 소유자 결정(2026-12-12): 끝난 attempt 보존 기간.
EXPORT_ATTEMPT_RETENTION = timedelta(days=7)
#: 한 transaction이 지우는 attempt 수 상한.
ATTEMPT_PRUNE_BATCH = 20_000
#: 한 실행이 지우는 attempt 수 상한(첫 정리는 여러 밤에 나뉜다).
ATTEMPT_PRUNE_MAX = 400_000
#: 한 batch가 고르는 run 수(운영 run당 attempt 평균 약 100개, 최대 약 1,400개).
RUN_PAGE = 200
#: 문장·잠금 상한. batch 하나(2만 attempt와 자식 행)의 삭제가 이 안에 끝나야 한다.
STATEMENT_SECONDS = 120.0
LOCK_TIMEOUT_MS = 2_000

_TERMINAL = "NOT (a.status IN ('preparing', 'sealed') AND a.published_at IS NULL)"

#: run 묶음 안에서 지울 attempt. 조건은 모듈 docstring 그대로다.
_VICTIMS = text(f"""
SELECT a.attempt_id
FROM weather_export_attempts AS a
WHERE a.run_id IN :run_ids
  AND {_TERMINAL}
  AND COALESCE(a.published_at, a.sealed_at, a.created_at) < :cutoff
  AND NOT EXISTS (
    SELECT 1 FROM weather_export_scope_owners AS o WHERE o.active_attempt_id = a.attempt_id
  )
  AND NOT EXISTS (
    SELECT 1 FROM weather_export_generations AS g
    WHERE g.attempt_id = a.attempt_id
      AND (
        EXISTS (SELECT 1 FROM weather_export_heads AS h WHERE h.generation_id = g.generation_id)
        OR EXISTS (
          SELECT 1 FROM weather_export_approved_locations AS i
          WHERE i.generation_id = g.generation_id
        )
        OR EXISTS (
          SELECT 1 FROM weather_export_snapshot_refs AS r WHERE r.generation_id = g.generation_id
        )
        OR NOT EXISTS (
          SELECT 1 FROM weather_daily_summary_progress AS p
          WHERE (g.created_at, g.generation_id) <= (p.published_at, p.generation_id)
        )
      )
  )
  AND NOT EXISTS (
    SELECT 1 FROM weather_export_chunks AS c
    JOIN weather_export_artifacts AS x ON x.digest = c.artifact_digest
    WHERE c.attempt_id = a.attempt_id
  )
ORDER BY a.attempt_id
LIMIT :batch
FOR UPDATE OF a SKIP LOCKED
""").bindparams(bindparam("run_ids", expanding=True))

_DELETES = tuple(
    text(statement).bindparams(bindparam("ids", expanding=True))
    for statement in (
        "DELETE FROM weather_export_scope_plans WHERE attempt_id IN :ids",
        "DELETE FROM weather_export_pending_refs WHERE attempt_id IN :ids",
        # 예상 chunk·receipt chunk(→ 검증 행)·완결·terminal 증거는 ON DELETE CASCADE다.
        "DELETE FROM weather_export_attempts WHERE attempt_id IN :ids",
    )
)

_RUNS = text("""
SELECT run_id, started_at FROM weather_sync_runs
WHERE started_at < :cutoff
  AND (CAST(:after_at AS timestamptz) IS NULL
       OR (started_at, run_id) > (CAST(:after_at AS timestamptz), CAST(:after_id AS varchar)))
ORDER BY started_at, run_id
LIMIT :page
""")


def prune_export_attempts(
    repository,
    *,
    now: datetime | None = None,
    retention: timedelta = EXPORT_ATTEMPT_RETENTION,
    batch_size: int = ATTEMPT_PRUNE_BATCH,
    max_attempts: int = ATTEMPT_PRUNE_MAX,
    run_page: int = RUN_PAGE,
    budget_seconds: float = 1800.0,
    statement_seconds: float = STATEMENT_SECONDS,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """끝난 attempt를 batch마다 commit하며 지운다. 상한·예산에 닿으면 다음 실행이 이어 간다.

    ``complete``는 보존 기간 전 run을 끝까지 걸었다는 뜻이다(남긴 attempt는 있을 수 있다).
    """
    if retention < timedelta(days=1):
        raise ValueError("export attempt 보존 기간은 하루 이상이어야 합니다.")
    if not 1 <= batch_size <= 50_000 or max_attempts < 1 or not 1 <= run_page <= 5_000:
        raise ValueError("export attempt 정리 상한이 올바르지 않습니다.")
    instant = now or datetime.now(UTC)
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("정리 시각에는 timezone이 필요합니다.")
    cutoff = instant - retention
    deadline = clock() + budget_seconds
    report: dict[str, Any] = {
        "cutoff": cutoff.isoformat(), "deleted": 0, "batches": 0, "runs_scanned": 0,
        "complete": False,
    }
    after: tuple[datetime, str] | None = None
    while report["deleted"] < max_attempts and clock() < deadline:
        with repository._session_factory.begin() as session:
            session.execute(text(
                f"SET LOCAL statement_timeout = '{int(statement_seconds * 1000)}ms'"
            ))
            session.execute(text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
            session.execute(text("SET LOCAL jit = off"))
            runs = session.execute(_RUNS, {
                "cutoff": cutoff, "page": run_page,
                "after_at": after[0] if after else None, "after_id": after[1] if after else "",
            }).all()
            if not runs:
                report["complete"] = True
                break
            limit = min(batch_size, max_attempts - report["deleted"])
            ids = list(session.scalars(_VICTIMS, {
                "run_ids": [run.run_id for run in runs], "cutoff": cutoff, "batch": limit,
            }))
            for statement in _DELETES if ids else ():
                session.execute(statement, {"ids": ids})
        report["deleted"] += len(ids)
        report["batches"] += 1
        if len(ids) < limit:
            # 이 run 묶음에서 지울 것이 남지 않았다(잠긴 행은 다음 실행이 다시 본다).
            report["runs_scanned"] += len(runs)
            after = (runs[-1].started_at, runs[-1].run_id)
    return report
