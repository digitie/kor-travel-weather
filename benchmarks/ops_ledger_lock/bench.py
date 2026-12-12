# ruff: noqa: E501  -- 측정 스크립트의 SQL 문자열은 한 줄이 읽기 쉽다.
"""운영 콘솔 원장 잠금 비용을 weather 고빈도 쓰기 부하 아래에서 잰다(common 설계 §5.7 P0 수용 기준).

사용: ``bench.py <psycopg-url> [seconds] [writers] [batch]`` — alembic head(0059) DB. **disposable
DB만**:
가짜 location(``ops-bench-*``)과 fact를 쓴다(fact는 불변 trigger로 지울 수 없다 — DB째 버린다).
원장의 ``x.weather.bench`` 이벤트만 끝에 지운다.

단계(각 ``seconds``초):

- ``baseline``: fact 쓰기 스레드 ``writers``개가 실제 ``WeatherRepository.upsert_values``(partition
  표 COPY)로
  batch(``batch``행)를 끝없이 쓴다. 이벤트 없음.
- ``batch_events``: 같은 쓰기 + 각 batch commit 뒤 run/batch 상태를 기록하는 짧은 transaction이
  이벤트 1건을
  낸다 — weather가 허용하는 가장 촘촘한 생산 단위(행 단위 금지). batch 지연은 그 꼬리까지 포함한다.
- ``side_emitters``: baseline 쓰기 + 쓰기와 무관한 짧은 생산 transaction(브리지·동작형) 4개가 쉬지
  않고
  이벤트를 낸다(원장 잠금 경합 상한 — 운영 예상치 초당 수 건보다 몇 자리 많다).
- ``emit_alone``/``noemit_alone``: 경합 없는 짧은 쓰기 transaction(둘 다 1행 INSERT·WAL flush)
  하나의 commit
  지연(이벤트 유무) — 차이가 원장 꼬리(pending·txmark 쓰기, 번호·행 이동·삭제) 비용이다.
- ``baseline_again``: 처음 baseline과의 차이로 장비 잡음을 본다.

출력: 단계별 JSON 한 줄 — batch commit 지연 p50·p99(ms)·초당 행, 생산 transaction commit 지연
p50·p99,
원장 잠금 대기 표본(``pg_locks``의 not granted 원장 advisory 수, 20ms 표본) 최대·평균.
"""
import json
import statistics
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg

from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue
from kortravelweather.ops_console import (
    OPS_CONSOLE_LEDGER_KEY,
    OPS_CONSOLE_NAMESPACE,
    OPS_CONSOLE_SCHEMA,
)
from kortravelweather.repository import WeatherRepository

url = sys.argv[1]
seconds = float(sys.argv[2]) if len(sys.argv) > 2 else 20
writers = int(sys.argv[3]) if len(sys.argv) > 3 else 4
batch = int(sys.argv[4]) if len(sys.argv) > 4 else 2000
pg_url = url.replace("postgresql+psycopg://", "postgresql://")
EMIT = f"SELECT {OPS_CONSOLE_SCHEMA}.emit_event(%s, %s, %s, %s::jsonb, NULL, NULL)"

repo = WeatherRepository(url)
RUN_ID = uuid.uuid4().hex[:8]
LOCATIONS = [f"ops-bench-{RUN_ID}-{i}" for i in range(writers)]
issued_steps = [0] * writers
batch_hours = (batch + 11) // 12
for i, location_id in enumerate(LOCATIONS):
    repo.upsert_location(WeatherLocation(location_id=location_id, name=location_id, latitude=37,
                                         longitude=127, nx=60 + i, ny=127))
    repo.record_source(source_record_key=f"{location_id}-sr", provider="p", dataset_key="d",
                       source_entity_type="weather_response", source_entity_id=location_id,
                       payload={"rows": []})


def pct(values, q):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int(q * len(ordered)))], 2)


def writer(index, stop, emit, out):
    location_id = LOCATIONS[index]
    base = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(days=index * 400)
    with psycopg.connect(pg_url) as conn:
        while not stop.is_set():
            issued = base + timedelta(hours=issued_steps[index] * batch_hours)
            issued_steps[index] += 1
            values = [
                WeatherValue(location_id=location_id, provider="p", dataset_key="d", weather_domain="forecast",
                             forecast_style=ForecastStyle.SHORT, metric_key=f"M{i % 12}", issued_at=issued,
                             valid_at=issued + timedelta(hours=i // 12), target_at=issued + timedelta(hours=i // 12),
                             value_number=Decimal(i), payload={}, source_record_key=f"{location_id}-sr")
                for i in range(batch)
            ]
            started = time.perf_counter()
            inserted = repo.upsert_values(values)
            if inserted != len(values):
                raise RuntimeError(f"writer {index}: inserted {inserted}/{len(values)} facts")
            if emit:
                # batch를 끝낸 뒤 run/batch 상태를 기록하는 짧은 transaction이 이벤트 1건을 낸다 —
                # weather
                # 생산 지점의 모양(fact COPY transaction 자체는 원장을 부르지 않는다).
                with conn.transaction():
                    conn.execute(EMIT, ("x.weather.bench", location_id, "batch.committed",
                                        json.dumps({"rows": batch})))
            out.append(((time.perf_counter() - started) * 1000, inserted))


def side_emitter(stop, out):
    with psycopg.connect(pg_url) as conn:
        while not stop.is_set():
            started = time.perf_counter()
            with conn.transaction():
                conn.execute(EMIT, ("x.weather.bench", "side", "run.status", json.dumps({"status": "STARTED"})))
            out.append((time.perf_counter() - started) * 1000)


def sample_waits(stop, out):
    with psycopg.connect(pg_url, autocommit=True) as conn:
        while not stop.is_set():
            out.append(conn.execute(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND classid = %s AND objid = %s",
                (OPS_CONSOLE_NAMESPACE, OPS_CONSOLE_LEDGER_KEY)).fetchone()[0])
            time.sleep(0.02)


def phase(name, *, emit=False, side=0):
    stop = threading.Event()
    batch_ms, side_ms, waits = [], [], []
    with ThreadPoolExecutor(max_workers=writers + side + 1) as pool:
        started = time.perf_counter()
        futures = [pool.submit(writer, i, stop, emit, batch_ms) for i in range(writers)]
        futures += [pool.submit(side_emitter, stop, side_ms) for _ in range(side)]
        futures.append(pool.submit(sample_waits, stop, waits))
        time.sleep(seconds)
        stop.set()
        for future in futures:
            future.result()
        elapsed = time.perf_counter() - started
    latencies = [duration for duration, _ in batch_ms]
    inserted_rows = sum(inserted for _, inserted in batch_ms)
    print(json.dumps({
        "phase": name, "batches": len(batch_ms), "inserted_rows": inserted_rows,
        "elapsed_seconds": round(elapsed, 3), "rows_per_s": round(inserted_rows / elapsed),
        "batch_ms_p50": pct(latencies, 0.5), "batch_ms_p99": pct(latencies, 0.99),
        "side_commits": len(side_ms), "side_ms_p50": pct(side_ms, 0.5), "side_ms_p99": pct(side_ms, 0.99),
        "ledger_waiters_max": max(waits or [0]), "ledger_waiters_mean": round(statistics.fmean(waits or [0]), 3),
    }), flush=True)


def alone(name, emit, n=500):
    samples = []
    with psycopg.connect(pg_url) as conn:
        for _ in range(n):
            started = time.perf_counter()
            with conn.transaction():
                # 둘 다 WAL을 쓰고 flush한다(읽기 전용 transaction은 flush가 없어 비교가 기운다).
                conn.execute("INSERT INTO ops_bench_ctl DEFAULT VALUES")
                if emit:
                    conn.execute(EMIT, ("x.weather.bench", "alone", "probe", "{}"))
            samples.append((time.perf_counter() - started) * 1000)
    print(json.dumps({"phase": name, "n": n, "commit_ms_p50": pct(samples, 0.5),
                      "commit_ms_p99": pct(samples, 0.99)}), flush=True)


with psycopg.connect(pg_url) as _conn:
    _conn.execute("CREATE TABLE IF NOT EXISTS ops_bench_ctl (id bigint GENERATED ALWAYS AS IDENTITY, at timestamptz DEFAULT now())")

try:
    alone("noemit_alone", emit=False)
    alone("emit_alone", emit=True)
    phase("baseline")
    phase("batch_events", emit=True)
    phase("side_emitters", side=4)
    phase("baseline_again")
finally:
    with psycopg.connect(pg_url) as conn:
        conn.execute(f"DELETE FROM {OPS_CONSOLE_SCHEMA}.ops_event WHERE topic = 'x.weather.bench'")
        conn.execute("DROP TABLE IF EXISTS ops_bench_ctl")
    print(json.dumps({"run_id": RUN_ID, "seconds": seconds, "writers": writers, "batch": batch}))
