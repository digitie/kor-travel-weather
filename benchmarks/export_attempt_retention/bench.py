# ruff: noqa: E501  -- 측정 스크립트의 SQL 문자열은 한 줄이 읽기 쉽다.
"""export attempt 보존 정리의 첫 실행·하루치 실행 비용(시간·WAL·FPI). 사용: ret_bench.py <url>"""
import json
import sys
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from kortravelweather.export_attempt_retention import prune_export_attempts
from kortravelweather.repository import WeatherRepository

repo = WeatherRepository(sys.argv[1])


def wal():
    with repo.engine.connect() as c:
        return c.execute(text("select pg_current_wal_lsn(), (select wal_fpi from pg_stat_wal)")).one()


def measure(label, **kwargs):
    with repo.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        c.execute(text("checkpoint"))
    lsn, fpi = wal()
    t0 = time.perf_counter()
    report = prune_export_attempts(repo, budget_seconds=3600, **kwargs)
    seconds = time.perf_counter() - t0
    with repo.engine.connect() as c:
        wal_bytes, fpis = c.execute(text(
            "select pg_current_wal_lsn() - :l, (select wal_fpi from pg_stat_wal) - :f"),
            {"l": lsn, "f": fpi}).one()
        left = c.scalar(text("select count(*) from weather_export_attempts"))
    n = max(report["deleted"], 1)
    print(json.dumps({"label": label, **report, "seconds": round(seconds, 1),
                      "wal_mib": round(int(wal_bytes) / 1048576, 1), "fpi": int(fpis),
                      "wal_bytes_per_attempt": round(int(wal_bytes) / n),
                      "ms_per_attempt": round(1000 * seconds / n, 3), "attempts_left": left}))


now = datetime.now(UTC)
measure("first_run", now=now)
measure("noop_walk", now=now)
measure("one_day", now=now + timedelta(days=1))
