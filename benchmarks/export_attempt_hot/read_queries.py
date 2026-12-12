# ruff: noqa: E501  -- 측정 스크립트의 SQL 문자열은 한 줄이 읽기 쉽다.
"""publisher·GC가 attempt 표를 읽는 조회를 EXPLAIN (ANALYZE, BUFFERS)로 반복해 잰다.

사용: ``read_queries.py <url> <label> [iterations] [이름,...]``. ``populate.sql``로 채운 DB(attempt 175만 행·
미결 388행)에서 전(main)·후(branch)를 ``PYTHONPATH``로 소스만 바꿔 같은 DB에 돌린다. 계획 시간을 포함한
p50·p95와 블록 수를 JSON 한 줄로 낸다. 미결 생성 열이 있는 판(0057)은 sweep을 앱처럼 정렬 없이 돈다.
"""
import json
import statistics
import sys
from datetime import UTC, datetime, timedelta

from sqlalchemy import and_, literal_column, select, text

from kortravelweather import export_collector as ec
from kortravelweather.export_gc import live_artifact_statement
from kortravelweather.repository import WeatherRepository

url, label = sys.argv[1], sys.argv[2]
iterations = int(sys.argv[3]) if len(sys.argv) > 3 else 30
only = sys.argv[4].split(",") if len(sys.argv) > 4 else None
repo = WeatherRepository(url)
heads = ec._publisher_heads(repo)
attempts = heads.lifecycle.attempts
runs = heads.metadata.tables["weather_sync_runs"]

queries = {}
queries["fresh_run_window"] = ec._fresh_run_window(heads, after=None, size=2)
queries["fresh_candidates"] = (
    select(*ec._candidate_columns(heads))
    .select_from(attempts.join(runs, runs.c.run_id == attempts.c.run_id)
                 .join(heads.plans, heads.plans.c.attempt_id == attempts.c.attempt_id))
    .where(attempts.c.run_id == "run-18000", *ec._pending(attempts),
           attempts.c.status == literal_column("'preparing'"),
           attempts.c.plan_closed_at.is_not(None),
           runs.c.status == literal_column("'success'"), runs.c.finished_at.is_not(None),
           ec._no_generation(heads), ec._CURRENT_OWNERSHIP)
    .order_by(attempts.c.attempt_id.desc()).limit(32)
)
published_generation = select(literal_column("1")).where(
    heads.generations.c.attempt_id == attempts.c.attempt_id,
).correlate(attempts).scalar_subquery()
queries["sweep_pending"] = (
    select(*ec._candidate_columns(heads))
    .select_from(attempts.outerjoin(heads.plans, heads.plans.c.attempt_id == attempts.c.attempt_id)
                 .outerjoin(runs, runs.c.run_id == attempts.c.run_id))
    .where(*ec._pending(attempts), published_generation.is_(None))
    .order_by(attempts.c.attempt_id).limit(5)
)
queries["retire_superseded"] = (
    select(attempts.c.attempt_id)
    .where(*ec._pending(attempts), ec._no_generation(heads), ec._SUPERSEDED_OWNERSHIP)
    .order_by(attempts.c.attempt_id).limit(500)
)
queries["retire_terminal"] = (
    select(attempts.c.attempt_id)
    .where(*ec._pending(attempts), ec._no_generation(heads),
           and_(ec._native_failed(heads), ec._NOT_SUPERSEDED_OWNERSHIP))
    .order_by(attempts.c.attempt_id).limit(500)
)
with repo.engine.connect() as c:
    digests = list(c.scalars(text(
        "(SELECT artifact_digest FROM weather_export_chunks c JOIN weather_export_attempts a USING (attempt_id)"
        " WHERE a.run_id = 'run-18000' LIMIT 16) UNION ALL"
        " (SELECT artifact_digest FROM weather_export_chunks TABLESAMPLE SYSTEM (0.05) LIMIT 240)")))
queries["gc_live_256"] = live_artifact_statement(
    repo, now=datetime.now(UTC), retention=timedelta(hours=24), digests=digests)

out = {"label": label, "iterations": iterations, "queries": {}}
for name, query in queries.items():
    if only and name not in only:
        continue
    compiled = query.compile(dialect=repo.engine.dialect, compile_kwargs={"render_postcompile": True})
    times, hits, reads, rows = [], [], [], None
    with repo.engine.connect() as c:
        if name == "sweep_pending" and "pending" in attempts.c:  # publish_pending_exports와 같다
            c.execute(text("SET enable_sort = off"))
        if name.startswith("retire"):
            c.execute(text("SET enable_mergejoin = off"))
        for i in range(iterations + 3):
            plan = c.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + str(compiled),
                                     compiled.params).scalar_one()[0]
            if i < 3:
                continue  # warm-up
            times.append(plan["Execution Time"] + plan["Planning Time"])
            hits.append(plan["Plan"].get("Shared Hit Blocks", 0))
            reads.append(plan["Plan"].get("Shared Read Blocks", 0))
            rows = plan["Plan"]["Actual Rows"]
        c.rollback()
    times.sort()
    out["queries"][name] = {
        "p50_ms": round(statistics.median(times), 3),
        "p95_ms": round(times[int(0.95 * (len(times) - 1))], 3),
        "shared_hit": int(statistics.median(hits)), "rows": rows,
    }
    if label.endswith("explain"):  # 계획 확인용
        print(name, json.dumps(plan["Plan"], indent=1)[:6000])
print(json.dumps(out))
