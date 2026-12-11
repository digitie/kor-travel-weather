"""weather DB 운영 상위 문장 몇 개를 전(main)·후(이 branch)로 잰다.

``benchmarks/current_pointer_hot/generate.py``로 만든 DB(+ ``generate_summaries.py``)에서 실제
``WeatherRepository`` 코드로 돈다. 전·후는 같은 스크립트를 ``PYTHONPATH``로 다른 소스에
붙여 실행한다.

- ``readmit``: 수집 배치의 보존 단기예보 재입장 조회(``_readmit_retained_short_session``). 운영처럼
  한 원천을 여러 위치 chunk가 나눠 쓸 때 뒤 chunk의 새 fact 1,000개(늘 0행)를 묻는다.
- ``summaries``: export 일별 요약 reader의 묶음 조회(8위치 × 12일)와 publisher의 행 잠금 읽기.
- ``locations``: 위치만으로 fact를 찾는 조회(``has_values``).

각 문장은 반복 시간(p50/p95)과 ``EXPLAIN (ANALYZE, BUFFERS)``의 실행 시간·buffer를 낸다. 결과는
JSON 한 줄로 표준출력에 낸다.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import bindparam, event, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.types import String

import kortravelweather
from kortravelweather.models import ForecastStyle, WeatherValue
from kortravelweather.repository import WeatherRepository, _ResolvedFact

NOW = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)


def _percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(fraction * (len(ordered) - 1))))]


def _explain(connection, statement: str, parameters: Any, runs: int = 5) -> dict[str, Any]:
    plans = []
    for _ in range(runs):
        plan = connection.exec_driver_sql(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement, parameters,
        ).scalar_one()[0]
        plans.append(plan)
    best = sorted(plans, key=lambda plan: plan["Execution Time"])[len(plans) // 2]
    top = best["Plan"]
    return {
        "exec_ms": round(best["Execution Time"], 2),
        "shared_hit": top.get("Shared Hit Blocks", 0),
        "shared_read": top.get("Shared Read Blocks", 0),
    }


def _walk(node: dict[str, Any]):
    yield node
    for child in node.get("Plans", ()):
        yield from _walk(child)


def _timed(call, iterations: int, warmup: int = 2) -> dict[str, float]:
    for _ in range(warmup):
        call()
    timings = []
    for _ in range(iterations):
        started = time.perf_counter()
        call()
        timings.append((time.perf_counter() - started) * 1000)
    return {
        "p50_ms": round(statistics.median(timings), 2),
        "p95_ms": round(_percentile(timings, 0.95), 2),
    }


def _capture(repository: WeatherRepository, call) -> list[tuple[str, Any]]:
    captured: list[tuple[str, Any]] = []

    def listener(_conn, _cursor, statement, parameters, _context, _many):
        captured.append((statement, parameters))

    event.listen(repository.engine, "before_cursor_execute", listener)
    try:
        call()
    finally:
        event.remove(repository.engine, "before_cursor_execute", listener)
    return captured


def readmit(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    rng = random.Random(7)
    target = NOW + timedelta(hours=30)
    value = WeatherValue(
        location_id="bench-00001", provider="python-kma-api", dataset_key="kma_short_forecast",
        weather_domain="kma_short_forecast", forecast_style=ForecastStyle.SHORT,
        metric_key="TMP", target_at=target, valid_at=target, known_at=NOW, collected_at=NOW,
        value_number=Decimal("1.0"), unit="u", source_record_key="bench", payload={},
    )
    # 원천은 10분 전에 처음 받았다(앞 chunk가 넣었다). 이번 chunk의 fact는 새 것이라
    # 저장된 행이 없다.
    clock = NOW - timedelta(minutes=10)
    facts = [
        _ResolvedFact(value, "bench", f"wv_{rng.getrandbits(128):032x}", target, clock, clock, True)
        for _ in range(args.facts)
    ]

    def call() -> None:
        with repository._session_factory() as session:
            catalog = repository._retention_catalog(session)
            WeatherRepository._readmit_retained_short_session(
                session, facts, {}, catalog=catalog, admitted_at=NOW,
                short_cutoff=NOW - timedelta(hours=6),
            )

    statements = [
        (statement, parameters) for statement, parameters in _capture(repository, call)
        if "retained_short_first_keys" in statement
    ]
    with repository.engine.connect() as connection:
        explains = [_explain(connection, s, p) for s, p in statements]
        for item, (statement, parameters) in zip(explains, statements, strict=True):
            plan = connection.exec_driver_sql(
                "EXPLAIN (FORMAT JSON) " + statement, parameters,
            ).scalar_one()[0]["Plan"]
            item["partitions_scanned"] = len({
                node["Relation Name"] for node in _walk(plan) if "Relation Name" in node
            })
        connection.rollback()
    return {"facts": args.facts, **_timed(call, args.iterations), "statements": explains}


def summaries(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    rng = random.Random(11)
    with repository.engine.connect() as connection:
        locations = list(connection.scalars(text(
            "SELECT DISTINCT location_id FROM weather_daily_summaries ORDER BY 1"
        )))
        last = connection.scalar(text("SELECT max(date) FROM weather_daily_summaries"))
        sizes = connection.execute(text(
            "SELECT pg_relation_size('weather_daily_summaries'), "
            "pg_total_relation_size('weather_daily_summaries'), "
            "(SELECT reloptions FROM pg_class WHERE relname = 'weather_daily_summaries')"
        )).one()
    first = last - timedelta(days=11)
    # export reader(``DailySummaryExports``)와 같은 문장: 위치 배열 ANY + 날짜 범위, summary만.
    statement = text(
        "SELECT location_id, date, slot, summary FROM weather_daily_summaries "
        "WHERE location_id = ANY(:ids) AND date >= :first AND date <= :last"
    ).bindparams(bindparam("ids", type_=ARRAY(String)))
    batches = [rng.sample(locations, 8) for _ in range(args.iterations + 2)]
    position = iter(range(10**9))

    def read() -> int:
        ids = batches[next(position) % len(batches)]
        with repository.engine.connect() as connection:
            rows = connection.execute(statement, {"ids": ids, "first": first, "last": last}).all()
            # reader는 summary JSON을 실제로 펼친다(TOAST였다면 여기서 읽힌다).
            return sum(len(row[3]) for row in rows)

    timed_read = _timed(read, args.iterations)
    # publisher(``refresh_daily_summaries``)의 행 잠금 읽기 + upsert 한 번.
    keys = [(rng.choice(locations), last - timedelta(days=rng.randrange(3)), "noon")
            for _ in range(args.iterations + 2)]
    write_position = iter(range(10**9))

    def write() -> None:
        location_id, day, slot = keys[next(write_position) % len(keys)]
        with repository.engine.begin() as connection:
            winners = connection.execute(text(
                "SELECT hourly_winners FROM weather_daily_summaries "
                "WHERE location_id = :l AND date = :d AND slot = :s FOR UPDATE"
            ), {"l": location_id, "d": day, "s": slot}).scalar_one()
            winners = dict(winners)
            winners["bench"] = time.time_ns()
            connection.execute(text(
                "UPDATE weather_daily_summaries SET hourly_winners = CAST(:w AS json), "
                "updated_at = now() WHERE location_id = :l AND date = :d AND slot = :s"
            ), {"w": json.dumps(winners), "l": location_id, "d": day, "s": slot})

    timed_write = _timed(write, args.iterations)
    with repository.engine.connect() as connection:
        compiled = statement.compile(dialect=connection.dialect)
        sql = str(compiled)
        explains = []
        for ids in batches[:5]:
            parameters = {"ids": ids, "first": first, "last": last}
            explains.append(_explain(
                connection, sql, compiled.construct_params(parameters), runs=3,
            ))
        connection.rollback()
    return {
        "heap_bytes": sizes[0], "total_bytes": sizes[1], "reloptions": sizes[2],
        "read": timed_read, "write": timed_write,
        "read_exec_ms_median": statistics.median(item["exec_ms"] for item in explains),
        "read_buffers_median": statistics.median(
            item["shared_hit"] + item["shared_read"] for item in explains
        ),
    }


def locations(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    with repository.engine.connect() as connection:
        ids = list(connection.scalars(text(
            "SELECT location_id FROM weather_locations WHERE location_id LIKE 'bench-%' "
            "ORDER BY location_id LIMIT 50"
        )))
    position = iter(range(10**9))

    def call() -> None:
        repository.has_values(ids[next(position) % len(ids)])

    statements = _capture(repository, call)
    with repository.engine.connect() as connection:
        explains = [_explain(connection, s, p) for s, p in statements if "weather_values" in s]
        connection.rollback()
    return {"has_values": {**_timed(call, args.iterations), "statements": explains}}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("database_url")
    parser.add_argument("mode", choices=("readmit", "summaries", "locations"))
    parser.add_argument("--label", default="run")
    parser.add_argument("--facts", type=int, default=1000)
    parser.add_argument("--iterations", type=int, default=30)
    args = parser.parse_args()
    repository = WeatherRepository(args.database_url)
    result = {"readmit": readmit, "summaries": summaries, "locations": locations}[args.mode](
        repository, args,
    )
    print(json.dumps({
        "label": args.label, "mode": args.mode, "source": kortravelweather.__file__,
        "result": result,
    }, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
