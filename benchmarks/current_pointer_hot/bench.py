"""0052(ADR-109) 전후의 게시 처리량과 포인터 읽기 지연을 같은 합성 자료에서 잰다.

``generate.py``로 만든 DB에서 실제 ``WeatherRepository`` 코드로 돈다. 전(main)·후(이 branch)는 같은
스크립트를 ``PYTHONPATH``로 다른 소스에 붙여 실행한다.

- ``write``: KMA 단기예보 발표 하나 모양의 게시. 위치마다 12 metric × 75 대상 시각(기존 72개의 새
  revision + 끝 3개 새 대상) = 900 fact를 원천 하나로, 위치 2곳(1,800 fact)씩 ``ingest_batch``
  한 번(운영 chunk ≤2,500). 발표를 ``--issuances``번 되풀이한다(두 번째부터가 정상 상태에 가깝다).
- ``read``: API가 포인터 표를 읽는 메서드들의 지연(p50/p95)과, 그 메서드가 보낸 SQL마다
  ``EXPLAIN (ANALYZE, BUFFERS)``의 실행 시간·buffer.

결과는 JSON 한 줄로 표준출력에 낸다. 2026-12-11 측정 결과는
``benchmarks/results/current-pointer-hot-*.json``.

순서(전·후 각각 새 DB): ``alembic upgrade 0051_provider_pointer_index_drop`` →
``generate.py <url> 484`` → (후만) ``alembic upgrade head`` →
``PYTHONPATH=<main 또는 이 branch>/src python bench.py <url> write`` → ``... read``.
``compare.py``가 두 결과를 표로 만든다.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import event, text

import kortravelweather
from kortravelweather.models import ForecastStyle, WeatherValue
from kortravelweather.repository import WeatherRepository

NOW = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)
SHORT_METRICS = ("TMP", "SKY", "PTY", "POP", "PCP", "REH", "SNO", "WSD", "VEC", "UUU", "VVV", "WAV")


def _locations(repository: WeatherRepository, count: int) -> list[str]:
    with repository.engine.connect() as connection:
        return list(connection.scalars(text(
            "SELECT location_id FROM weather_locations WHERE location_id LIKE 'bench-%' "
            "ORDER BY location_id LIMIT :n"
        ), {"n": count}))


def _percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(fraction * (len(ordered) - 1))))]


def write(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    locations = _locations(repository, args.locations)
    with repository.engine.connect() as connection:
        connection.execute(text("SELECT pg_sleep(2)"))
        connection.execute(text("SELECT pg_stat_statements_reset()"))
        connection.commit()
        before = connection.execute(text(
            "SELECT n_tup_upd, n_tup_hot_upd, n_tup_ins FROM pg_stat_user_tables "
            "WHERE relname = 'weather_current_values'"
        )).one()
        wal_before = connection.scalar(text("SELECT pg_current_wal_lsn()"))
    issuances = []
    for issuance in range(args.issuances):
        run = repository.start_sync_run(provider="python-kma-api", dataset_key="kma_short_forecast")
        clock = datetime.now(UTC)
        chunk_ms: list[float] = []
        published = 0
        started = time.perf_counter()
        for offset in range(0, len(locations), args.per_chunk):
            group = locations[offset : offset + args.per_chunk]
            records, values = [], []
            for location_id in group:
                key = f"sr_bench_issue_{args.label}_{issuance}_{location_id}"
                records.append({
                    "source_record_key": key, "provider": "python-kma-api",
                    "dataset_key": "kma_short_forecast", "source_entity_type": "weather_response",
                    "source_entity_id": location_id,
                    "payload": {"location": location_id, "issuance": issuance, "label": args.label},
                    "fetched_at": clock, "run_id": run.run_id,
                })
                for hour in range(75):
                    target = NOW.replace(minute=0) + timedelta(hours=hour)
                    for metric in SHORT_METRICS:
                        values.append(WeatherValue(
                            location_id=location_id, provider="python-kma-api",
                            dataset_key="kma_short_forecast", weather_domain="kma_short_forecast",
                            forecast_style=ForecastStyle.SHORT, metric_key=metric,
                            target_at=target, valid_at=target,
                            issued_at=clock - timedelta(minutes=10),
                            known_at=clock, collected_at=clock,
                            value_number=Decimal((hash((metric, hour, issuance)) % 400) / 10),
                            unit="u", source_record_key=key,
                            payload={"category": metric, "issuance": issuance},
                        ))
            t0 = time.perf_counter()
            published += repository.ingest_batch(source_records=records, values=values)
            chunk_ms.append((time.perf_counter() - t0) * 1000)
        seconds = time.perf_counter() - started
        repository.finish_sync_run(run.run_id, status="success")
        issuances.append({
            "values": published, "seconds": round(seconds, 2),
            "values_per_second": round(published / seconds, 1),
            "chunk_ms_p50": round(_percentile(chunk_ms, 0.5), 1),
            "chunk_ms_p95": round(_percentile(chunk_ms, 0.95), 1),
        })
        print(json.dumps({"issuance": issuance, **issuances[-1]}), file=sys.stderr, flush=True)
    # 끝난 backend만 통계를 바로 내보낸다(idle backend는 몇 초 뒤). 연결을 닫고 잠시 기다린다.
    repository.engine.dispose()
    time.sleep(2)
    with repository.engine.connect() as connection:
        after = connection.execute(text(
            "SELECT n_tup_upd, n_tup_hot_upd, n_tup_ins FROM pg_stat_user_tables "
            "WHERE relname = 'weather_current_values'"
        )).one()
        wal = connection.scalar(text(
            "SELECT pg_current_wal_lsn() - CAST(:lsn AS pg_lsn)"
        ), {"lsn": wal_before})
        top = connection.execute(text(
            "SELECT calls, round(total_exec_time)::bigint, round(mean_exec_time::numeric, 2), "
            "rows, left(regexp_replace(query, '\\s+', ' ', 'g'), 70) FROM pg_stat_statements "
            "WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) "
            "ORDER BY total_exec_time DESC LIMIT 12"
        )).all()
        sizes = connection.execute(text(
            "SELECT pg_size_pretty(pg_relation_size('weather_current_values')), "
            "pg_size_pretty(pg_indexes_size('weather_current_values'))"
        )).one()
    return {
        "issuances": issuances,
        "pointer_updates": after[0] - before[0], "pointer_hot_updates": after[1] - before[1],
        "pointer_inserts": after[2] - before[2], "wal_bytes": int(wal),
        "pointer_heap": sizes[0], "pointer_indexes": sizes[1],
        "top_statements": [list(map(str, row)) for row in top],
    }


def _workloads(repository: WeatherRepository) -> dict[str, Any]:
    many = _locations(repository, 200)
    hundred, fifty, one = many[:100], many[:50], many[0]
    now = NOW + timedelta(minutes=30)
    kinds = ["observed", "nowcast", "ultra_short", "short", "mid", "alert"]
    return {
        "latest_values(1 loc, limit 100)":
            lambda: repository.latest_values(one, limit=100, now=now),
        "latest_values_many(100 locs, limit 20)":
            lambda: repository.latest_values_many(hundred, limit_per_location=20, now=now),
        "marker_values_many(200 locs) [fact path, control]":
            lambda: repository.marker_values_many(many, now=now),
        "marker_values_many(200 locs, kinds=all)":
            lambda: repository.marker_values_many(many, now=now, kinds=kinds),
        "marker_values_many(200 locs, provider=kma)":
            lambda: repository.marker_values_many(many, now=now, providers=["python-kma-api"]),
        "forecast_many(100 locs, limit 200)":
            lambda: repository.forecast_many(hundred, from_at=now, limit_per_location=200),
        "timeline_many(50 locs, limit 500)":
            lambda: repository.timeline_many(fifty, limit_per_location=500),
        "alert_values_many(200 locs)":
            lambda: repository.alert_values_many(many, now=now),
        "timeline(1 loc, -1d..+2d, limit 500)":
            lambda: repository.timeline(
                one, from_at=now - timedelta(days=1), to_at=now + timedelta(days=2), limit=500,
            ),
        "timeline(1 loc, revisions, dataset+metric) [fact path]":
            lambda: repository.timeline(
                one, include_revisions=True, dataset_key="kma_short_forecast", metric_key="TMP",
                from_at=now - timedelta(days=1), to_at=now + timedelta(days=1), limit=500,
            ),
    }


def read(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for name, call in _workloads(repository).items():
        captured: list[tuple[str, Any]] = []

        def capture(_conn, _cursor, statement, parameters, _context, _many, captured=captured):
            if "weather_current_values" in statement or "FROM weather_values" in statement:
                captured.append((statement, parameters))

        event.listen(repository.engine, "before_cursor_execute", capture)
        try:
            rows = call()
        finally:
            event.remove(repository.engine, "before_cursor_execute", capture)
        returned = sum(len(v) for v in rows.values()) if isinstance(rows, dict) else len(rows)
        for _ in range(args.warmup):
            call()
        timings = []
        for _ in range(args.iterations):
            t0 = time.perf_counter()
            call()
            timings.append((time.perf_counter() - t0) * 1000)
        explains = []
        with repository.engine.connect() as connection:
            for statement, parameters in captured:
                sql = statement
                if sql.lstrip().upper().startswith("DECLARE"):
                    sql = sql[sql.upper().index(" FOR ") + 5:]
                runs = []
                for _ in range(5):
                    plan = connection.exec_driver_sql(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, parameters,
                    ).scalar_one()
                    runs.append(plan[0])
                best = sorted(runs, key=lambda r: r["Execution Time"])[len(runs) // 2]
                top = best["Plan"]
                explains.append({
                    "exec_ms": round(best["Execution Time"], 2),
                    "shared_hit": top.get("Shared Hit Blocks", 0),
                    "shared_read": top.get("Shared Read Blocks", 0),
                    "touches_pointers": "weather_current_values" in sql,
                    "nodes": sorted({n for n in _node_types(top)}),
                })
            connection.rollback()
        results[name] = {
            "rows": returned,
            "p50_ms": round(statistics.median(timings), 2),
            "p95_ms": round(_percentile(timings, 0.95), 2),
            "statements": explains,
        }
        print(json.dumps({name: results[name]}), file=sys.stderr, flush=True)
    return results


def _node_types(node: dict[str, Any]):
    label = node["Node Type"]
    if "Index Name" in node:
        label += f" {node['Index Name']}"
    elif "Relation Name" in node:
        label += f" {node['Relation Name']}"
    yield label
    for child in node.get("Plans", ()):
        yield from _node_types(child)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("database_url")
    parser.add_argument("mode", choices=("write", "read"))
    parser.add_argument("--label", default="run")
    parser.add_argument("--locations", type=int, default=120)
    parser.add_argument("--per-chunk", type=int, default=2)
    parser.add_argument("--issuances", type=int, default=2)
    parser.add_argument("--iterations", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=3)
    args = parser.parse_args()
    repository = WeatherRepository(args.database_url)
    result = write(repository, args) if args.mode == "write" else read(repository, args)
    print(json.dumps({
        "label": args.label, "mode": args.mode, "source": kortravelweather.__file__,
        "result": result,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
