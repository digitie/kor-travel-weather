# ruff: noqa: E501  -- 측정 스크립트의 SQL 문자열은 한 줄이 읽기 쉽다.
"""attempt·scope plan 행에 각 코드 판이 보내는 문장만 재현해 WAL·FPI·HOT을 잰다(migration 0057 전후).

사용: lifecycle_wal.py <psycopg-url> <base|branch> [runs] [grids]
run마다: A 준비(attempt+plan INSERT, base는 owner_epochs UPDATE) 모두 → B 격자마다 bind(plan UPDATE)·
예상 chunk(base는 카운터 UPDATE)·계획 닫기 → CHECKPOINT(발표 뒤 publisher까지 시간이 흐른다) → C 봉인·게시.
"""
import json
import sys
import time
import uuid

import psycopg

url, mode = sys.argv[1], sys.argv[2]
runs = int(sys.argv[3]) if len(sys.argv) > 3 else 5
grids = int(sys.argv[4]) if len(sys.argv) > 4 else 300
conn = psycopg.connect(url, autocommit=True)
cur = conn.cursor()


def lsn():
    cur.execute("select pg_current_wal_lsn(), (select wal_fpi from pg_stat_wal)")
    return cur.fetchone()


def wal_since(start):
    cur.execute("select pg_current_wal_lsn() - %s::pg_lsn, (select wal_fpi from pg_stat_wal) - %s",
                (start[0], start[1]))
    return cur.fetchone()


cur.execute("select pg_stat_reset()")
phase = {"A": [0, 0], "B": [0, 0], "C": [0, 0]}
seconds = {"A": 0.0, "B": 0.0, "C": 0.0}
for r in range(runs):
    run_id = f"wal-{mode}-{uuid.uuid4().hex[:8]}"
    ids = [str(uuid.uuid4()) for _ in range(grids)]
    scopes = [uuid.uuid4().hex + uuid.uuid4().hex for _ in range(grids)]
    cur.execute("checkpoint")
    for name in "ABC":
        if name == "C":
            cur.execute("checkpoint")
        start, t0 = lsn(), time.perf_counter()
        for attempt_id, scope in zip(ids, scopes, strict=True):
            epochs = json.dumps({scope: r + 1})
            with conn.transaction():
                if name == "A":
                    cols = ("attempt_id, run_id, owner_id, scope_key, execution_mode, planned_sources, "
                            "plan_digest, status, created_at")
                    vals = "%s, %s, %s, %s, 'native', %s, repeat('0', 64), 'preparing', now()"
                    args = [attempt_id, run_id, str(uuid.uuid4()), scope, json.dumps([scope])]
                    if mode == "branch":
                        cols += ", owner_epochs"
                        vals += ", %s"
                        args.append(epochs)
                    cur.execute(f"insert into weather_export_attempts ({cols}) values ({vals})", args)
                    if mode == "base":
                        cur.execute("update weather_export_attempts set owner_epochs = %s "
                                    "where attempt_id = %s", (epochs, attempt_id))
                    cur.execute(
                        "insert into weather_export_scope_plans (attempt_id, source_scope, namespace, "
                        "descriptor, bound_at) values (%s, %s, %s, %s, now())",
                        (attempt_id, scope, scope, json.dumps({"provider": "python-kma-api",
                         "dataset_key": "kma_short_forecast", "location_ids": [f"loc-{scope[:8]}"],
                         "nx": 60, "ny": 127, "pad": "p" * 300})))
                elif name == "B":
                    cur.execute(
                        "update weather_export_scope_plans set data_revision_at = now(), "
                        "source_input_digest = repeat('c', 64), source_collected_at = now(), "
                        "expected_point_count = 798, normalization_digest = repeat('d', 64), "
                        "normalization_evidence = '{}' where attempt_id = %s", (attempt_id,))
            if name == "B":
                with conn.transaction():
                    if mode == "base":
                        cur.execute("update weather_export_attempts set plan_reference_count = 1 "
                                    "where attempt_id = %s", (attempt_id,))
                with conn.transaction():
                    cur.execute("update weather_export_attempts set plan_closed_at = now(), "
                                "seal_digest = repeat('a', 64) where attempt_id = %s", (attempt_id,))
            elif name == "C":
                with conn.transaction():
                    cur.execute("update weather_export_attempts set status = 'sealed', sealed_at = now() "
                                "where attempt_id = %s and status = 'preparing'", (attempt_id,))
                with conn.transaction():
                    cur.execute("update weather_export_attempts set published_at = now() "
                                "where attempt_id = %s", (attempt_id,))
        wal, fpi = wal_since(start)
        phase[name][0] += int(wal)
        phase[name][1] += int(fpi)
        seconds[name] += time.perf_counter() - t0
time.sleep(1.5)
cur.execute("select relname, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_newpage_upd from pg_stat_user_tables "
            "where relname in ('weather_export_attempts', 'weather_export_scope_plans') order by 1")
tables = {row[0]: dict(zip(("ins", "upd", "hot", "newpage"), row[1:], strict=True)) for row in cur.fetchall()}
attempts = runs * grids
print(json.dumps({
    "mode": mode, "attempts": attempts,
    "wal_bytes_per_attempt": {k: round(v[0] / attempts) for k, v in phase.items()},
    "fpi_per_attempt": {k: round(v[1] / attempts, 3) for k, v in phase.items()},
    "total_wal_bytes_per_attempt": round(sum(v[0] for v in phase.values()) / attempts),
    "total_fpi_per_attempt": round(sum(v[1] for v in phase.values()) / attempts, 3),
    "ms_per_attempt": {k: round(1000 * v / attempts, 3) for k, v in seconds.items()},
    "tables": tables,
}))
