"""끝난 export attempt와 그 수령 행을 보존 기간(7일) 뒤 지운다(소유자 결정 2026-12-12, ADR-111).

attempt는 scope마다 run마다 하나라(운영 약 28개/분) 지우지 않으면 attempt·scope plan·예상 chunk·
receipt chunk·완결·terminal 증거·검증 행이 끝없이 쌓인다(2026-12-12 odroid: attempt 176만 행, 묶음
약 5.2 GiB). 공개 성공 증거인 generation은 attempt를 FK로 가리키지 않아(``export_heads``) 그대로
남는다.

지우는 attempt는 다음을 **모두** 만족한다(한 문장 안에서 판정하고 같은 transaction으로 지운다).

- 끝났다: 미결(``pending`` — preparing·sealed 미게시)이 아니다. 즉 퇴역했거나 게시됐다.
- 끝난 시각이 보존 기간보다 오래됐다: 게시 시각, 퇴역 시각(``failed_at``, 0058 전 퇴역 행은 생성
  시각), 그 밖에는 생성 시각.
- scope의 현재 소유 attempt가 아니다(``scope_owners.active_attempt_id`` — 상태 조회가 이 행을
  읽는다).
- 그 generation을 아무도 읽지 않는다: 현재 head, 승인 inventory, 남은 snapshot handle이 가리키지
  않고, 일별 요약 checkpoint가 이미 지나갔다(일별 집계와 inventory·snapshot 검산이 generation의
  scope plan을 attempt id로 읽는다).
- receipt chunk가 가리키는 artifact가 이미 없다(남은 artifact의 receipt는 지우지 않는다).

snapshot 발급과의 경합: 발급은 선택 RR 뒤 짧은 READ COMMITTED에서 ref를 넣는다. ref INSERT의
FK 검사가 generation 행을 KEY SHARE로 잠그고, 그 뒤 ``insert_snapshot_refs``가 참조 generation의
plan이 아직 있는지 다시 본다. 정리는 지울 attempt의 generation 행을 ``FOR UPDATE SKIP LOCKED``로
잠그고(발급 중인 것은 건너뛴다) 잠근 뒤 snapshot ref를 다시 확인한다. 그래서 발급이 먼저
commit했으면 정리가 ref를 보고 남기고, 정리가 먼저 잠갔으면 발급의 FK 검사가 정리 commit까지
기다린 뒤 plan이 없음을 보고 되돌린다(``AtomicPinMissing`` — 새 head로 다시 발급).

scope plan·승격 pin은 attempt FK가 없어 같은 transaction에서 직접 지우고, 예상 chunk·receipt chunk
(→ 검증 행)·완결·terminal 증거는 ``ON DELETE CASCADE``로 함께 지워진다. plan 삭제는 완료 페이지
생존 epoch를 올린다 — 재사용 페이지는 epoch가 바뀌면 자기가 쓴 generation·plan만 직접 다시 확인한다
(``FrozenCurrentExports.validate_reusable_page``).

순서: 보존 기간 전에 시작한 run을 ``started_at`` 순으로 ``RUN_PAGE``개씩 고르고 그 run들의 attempt
(``run_id`` 색인)를 지운다. 한 run의 attempt·자식 행은 함께 삽입되어 heap에서 이웃이라 FPI가 적다.
batch마다 commit하고 run 묶음을 다 지웠을 때만 다음 묶음으로 넘어간다. 문장·잠금 상한에 걸린 batch는
크기를 반으로 줄여(최소 ``MIN_BATCH``) 같은 묶음을 다시 시도한다. 상한·예산에 멈추면 위치
(``resume_after``)를 돌려주고 다음 실행이 거기서 잇는다. 끝까지 걸었으면 다음 실행은 처음부터 다시
걸어 그동안 남겼던 attempt(현재 소유·head 등)를 다시 판정한다.

디스크: DELETE는 행만 dead로 만든다. autovacuum이 그 자리를 같은 표의 새 행에 돌려줄 뿐 파일을
줄이지 않는다(VACUUM FULL은 하지 않는다). 첫 정리 뒤 표 크기는 그대로이고 그 뒤로 커지지 않는다.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from kortravelcommon.pg_errors import original_sqlstate
from sqlalchemy import bindparam, text
from sqlalchemy.exc import DBAPIError

#: 소유자 결정(2026-12-12): 끝난 attempt 보존 기간.
EXPORT_ATTEMPT_RETENTION = timedelta(days=7)
#: 한 transaction이 지우는 attempt 수의 시작값. 상한에 걸리면 반씩 줄인다.
ATTEMPT_PRUNE_BATCH = 5_000
MIN_BATCH = 250
#: 한 실행이 지우는 attempt 수 상한(첫 정리는 여러 밤에 나뉜다).
ATTEMPT_PRUNE_MAX = 400_000
#: 한 batch가 고르는 run 수(운영 run당 attempt 평균 약 100개, 최대 약 1,400개).
RUN_PAGE = 100
#: 문장·잠금 상한. batch 하나(attempt 5천 개와 자식 행)의 삭제가 이 안에 끝나야 한다.
STATEMENT_SECONDS = 120.0
LOCK_TIMEOUT_MS = 2_000
#: 다시 시도할 상한 오류: statement_timeout, lock_not_available.
_RETRYABLE = {"57014", "55P03"}

#: run 묶음 안에서 지울 attempt. 조건은 모듈 docstring 그대로다.
_VICTIMS = text("""
SELECT a.attempt_id
FROM weather_export_attempts AS a
WHERE a.run_id IN :run_ids
  AND NOT a.pending
  AND COALESCE(a.published_at, a.failed_at, a.created_at) < :cutoff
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

#: 지울 attempt의 generation(게시된 것만 있다)과, 그중 잠근 것.
_GENERATIONS = text(
    "SELECT attempt_id FROM weather_export_generations WHERE attempt_id IN :ids"
).bindparams(bindparam("ids", expanding=True))
_LOCK_GENERATIONS = text(
    "SELECT attempt_id FROM weather_export_generations WHERE attempt_id IN :ids "
    "FOR UPDATE SKIP LOCKED"
).bindparams(bindparam("ids", expanding=True))
#: 잠근 뒤 다시 보는 snapshot ref(잠그기 전에 commit된 발급).
_REFERENCED = text(
    "SELECT g.attempt_id FROM weather_export_generations AS g "
    "JOIN weather_export_snapshot_refs AS r ON r.generation_id = g.generation_id "
    "WHERE g.attempt_id IN :ids"
).bindparams(bindparam("ids", expanding=True))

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


def _retryable(exc: BaseException) -> bool:
    return original_sqlstate(exc) in _RETRYABLE


def _batch(session, runs, cutoff: datetime, limit: int) -> tuple[int, int]:
    """한 transaction: 판정 → generation 잠금 → ref 재확인 → 삭제. (판정 수, 지운 수)."""
    ids = list(session.scalars(_VICTIMS, {
        "run_ids": [run.run_id for run in runs], "cutoff": cutoff, "batch": limit,
    }))
    if not ids:
        return 0, 0
    published = set(session.scalars(_GENERATIONS, {"ids": ids}))
    keep: set[str] = set()
    if published:
        locked = set(session.scalars(_LOCK_GENERATIONS, {"ids": sorted(published)}))
        keep = published - locked  # 발급 중인 snapshot이 ref를 넣고 있다.
        if locked:
            keep |= set(session.scalars(_REFERENCED, {"ids": sorted(locked)}))
    victims = [attempt_id for attempt_id in ids if attempt_id not in keep]
    for statement in _DELETES if victims else ():
        session.execute(statement, {"ids": victims})
    return len(ids), len(victims)


def parse_resume(value: Any) -> tuple[datetime, str] | None:
    """``resume_after``(``[iso 시각, run_id]``)를 위치로. 형식이 다르면 처음부터(None)."""
    if not isinstance(value, Sequence) or isinstance(value, str) or len(value) != 2:
        return None
    try:
        at = datetime.fromisoformat(str(value[0]))
    except ValueError:
        return None
    if at.tzinfo is None or not isinstance(value[1], str) or not value[1]:
        return None
    return at, value[1]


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
    after: tuple[datetime, str] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """끝난 attempt를 batch마다 commit하며 지운다. 상한·예산에 닿으면 ``resume_after``에서 잇는다.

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
        "cutoff": cutoff.isoformat(), "deleted": 0, "kept_in_flight": 0, "batches": 0,
        "runs_scanned": 0, "timeouts": 0, "batch_size": batch_size, "complete": False,
        "resume_after": None, "started_after": None if after is None else [
            after[0].isoformat(), after[1],
        ],
    }
    batch = batch_size
    while report["deleted"] < max_attempts and clock() < deadline:
        limit = min(batch, max_attempts - report["deleted"])
        try:
            with repository._session_factory.begin() as session:
                session.execute(text(
                    f"SET LOCAL statement_timeout = '{int(statement_seconds * 1000)}ms'"
                ))
                session.execute(text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
                session.execute(text("SET LOCAL jit = off"))
                runs = session.execute(_RUNS, {
                    "cutoff": cutoff, "page": run_page,
                    "after_at": after[0] if after else None,
                    "after_id": after[1] if after else "",
                }).all()
                if not runs:
                    report["complete"] = True
                    break
                judged, deleted = _batch(session, runs, cutoff, limit)
        except DBAPIError as exc:
            if not _retryable(exc) or batch <= MIN_BATCH:
                raise
            # 상한에 걸린 batch는 되돌아갔다. 같은 run 묶음을 절반 크기로 다시 시도한다.
            report["timeouts"] += 1
            batch = max(MIN_BATCH, batch // 2)
            report["batch_size"] = batch
            continue
        report["deleted"] += deleted
        report["kept_in_flight"] += judged - deleted
        report["batches"] += 1
        if judged < limit or deleted == 0:
            # 이 run 묶음에서 지울 것이 남지 않았다(잠긴 행·발급 중인 것은 다음 실행이 다시 본다).
            report["runs_scanned"] += len(runs)
            after = (runs[-1].started_at, runs[-1].run_id)
    if not report["complete"] and after is not None:
        report["resume_after"] = [after[0].isoformat(), after[1]]
    return report
