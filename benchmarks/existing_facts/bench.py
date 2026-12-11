"""재수집 확인(``_existing_facts_session``)을 전(main)·후(이 branch)로 잰다.

``generate.py``로 만든 DB에서 실제 ``WeatherRepository`` 코드로 돈다. 전·후는 같은 스크립트를
``PYTHONPATH``로 다른 소스에 붙여 실행한다.

- ``collect``: 측정할 재수집 묶음(원천·위치·키)을 고정해 JSON으로 낸다. 키를 모으며 읽은 쪽이
  측정에 끼지 않도록, 측정 전에 서버를 다시 띄우고 OS cache를 비운다(``run.sh``).
- ``lookup``: 묶음마다 ``_existing_facts_session`` 한 번. 호출 시간 p50/p95와 그 문장들의
  ``pg_stat_statements`` 합(실행 시간·shared hit/read)을 낸다.
- ``ingest``: 쓰기 길 전체(``ingest_batch``). 새 원천 chunk(첫 위치), 같은 원천의 둘째 위치
  chunk(재수집 표시지만 저장 행 없음), 같은 묶음 재수집(전부 저장 행 있음)을 잰다.

결과는 JSON 한 줄로 표준출력에 낸다.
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

from sqlalchemy import text

import kortravelweather
from kortravelweather.models import ForecastStyle, WeatherValue
from kortravelweather.repository import WeatherRepository, _ResolvedFact

NOW = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)
METRICS = ("TMP", "SKY", "PTY", "POP", "PCP", "REH", "SNO", "WSD", "VEC", "UUU", "VVV", "WAV")

#: 묶음 모양: (이름, 원천 수, 원천마다 위치 수, 위치마다 fact 수).
#: ``p200``은 운영 대표(쌍 200개 → 행 198개), ``loc960``은 한 위치의 원천 전체,
#: ``multi1000``은 원천 5개 × 200, ``fan50``은 두 위치 원천에서 한 위치 50개만(과다 읽기 최악 쪽).
SHAPES = (
    ("p200", 1, 1, 200),
    ("loc960", 1, 1, 960),
    ("multi1000", 5, 1, 200),
    ("fan50", 1, 1, 50),
)


def _percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(fraction * (len(ordered) - 1))))]


def _summary(timings: list[float]) -> dict[str, float]:
    return {
        "p50_ms": round(statistics.median(timings), 2),
        "p95_ms": round(_percentile(timings, 0.95), 2),
        "mean_ms": round(statistics.fmean(timings), 2),
    }


def collect(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    rng = random.Random(args.seed)
    with repository.engine.connect() as connection:
        # 마지막 날은 ingest 측정이 쓰므로 그 전 날들의 원천에서 고른다.
        sources = connection.execute(text(
            "SELECT s.source_record_key, s.fetched_at, "
            " (SELECT array_agg(l.location_id ORDER BY l.location_id) FROM weather_locations l "
            "  WHERE l.nx::text = s.source_entity_id) "
            "FROM weather_source_records s WHERE s.source_entity_type = 'bench_grid' "
            "AND s.fetched_at < CAST(:cut AS timestamptz) ORDER BY 1"
        ), {"cut": NOW - timedelta(days=1)}).all()
        samples: dict[str, list[list[dict[str, Any]]]] = {}
        used: set[str] = set()
        for name, n_sources, _n_locations, per_location in SHAPES:
            batches = []
            for _ in range(args.iterations):
                batch = []
                pool = [row for row in sources if row[0] not in used]
                if name == "fan50":
                    pool = [row for row in pool if len(row[2]) == 2]
                for source_key, fetched, locations in rng.sample(pool, n_sources):
                    used.add(source_key)
                    location = rng.choice(locations)
                    keys = connection.execute(text(
                        "SELECT value_id FROM weather_values WHERE source_record_key = :s "
                        "AND known_at = :k AND location_id = :l"
                    ), {"s": source_key, "k": fetched, "l": location}).scalars().all()
                    keys = rng.sample(list(keys), min(per_location, len(keys)))
                    batch.append({
                        "source": source_key, "known_at": fetched.isoformat(),
                        "location": location, "value_ids": keys,
                    })
                batches.append(batch)
            samples[name] = batches
    return samples


def _facts(batch: list[dict[str, Any]]) -> list[_ResolvedFact]:
    facts = []
    for item in batch:
        clock = datetime.fromisoformat(item["known_at"])
        value = WeatherValue(
            location_id=item["location"], provider="python-kma-api",
            dataset_key="kma_short_forecast", weather_domain="kma_short_forecast",
            forecast_style=ForecastStyle.SHORT, metric_key="TMP", target_at=clock,
            value_number=Decimal("1"), source_record_key=item["source"], payload={},
        )
        facts.extend(
            _ResolvedFact(value, item["source"], value_id, clock, clock, clock, True)
            for value_id in item["value_ids"]
        )
    return facts


def _statement_stats(connection) -> dict[str, Any]:
    row = connection.execute(text(
        "SELECT coalesce(sum(calls), 0), coalesce(sum(total_exec_time), 0), "
        "coalesce(sum(shared_blks_hit), 0), coalesce(sum(shared_blks_read), 0), "
        "coalesce(sum(rows), 0) FROM pg_stat_statements "
        "WHERE query LIKE 'SELECT weather_values.value_id%FROM weather_values%' "
        "OR query LIKE 'WITH fact_source_rows AS MATERIALIZED%'"
    )).one()
    return {"calls": int(row[0]), "exec_ms": float(row[1]), "hit": int(row[2]),
            "read": int(row[3]), "rows": int(row[4])}


def lookup(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    with open(args.samples, encoding="utf-8") as handle:
        samples = json.load(handle)
    result: dict[str, Any] = {}
    with repository.engine.connect() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_stat_statements"))
        connection.commit()
    for name, batches in samples.items():
        with repository.engine.connect() as connection:
            connection.execute(text("SELECT pg_stat_statements_reset()"))
            connection.commit()
        timings = []
        found = []
        for batch in batches:
            facts = _facts(batch)
            with repository._session_factory() as session:
                session.connection()  # 연결·transaction 시작은 시간에서 뺀다.
                started = time.perf_counter()
                rows = WeatherRepository._existing_facts_session(session, facts)
                timings.append((time.perf_counter() - started) * 1000)
                found.append(len(rows) / max(1, len(facts)))
        with repository.engine.connect() as connection:
            stats = _statement_stats(connection)
        calls = len(batches)
        result[name] = {
            "facts_per_call": round(statistics.fmean(len(_facts(b)) for b in batches)),
            "found_ratio": round(statistics.fmean(found), 3),
            **_summary(timings),
            "db_exec_ms_per_call": round(stats["exec_ms"] / calls, 2),
            "shared_hit_per_call": round(stats["hit"] / calls),
            "shared_read_per_call": round(stats["read"] / calls),
            "rows_per_call": round(stats["rows"] / calls),
            "statements_per_call": round(stats["calls"] / calls, 2),
        }
    return result


def _ingest_values(source_key: str, location: str, fetched: datetime) -> list[WeatherValue]:
    base = fetched.replace(minute=0, second=0, microsecond=0)
    return [
        WeatherValue(
            location_id=location, provider="python-kma-api", dataset_key="kma_short_forecast",
            weather_domain="kma_short_forecast", forecast_style=ForecastStyle.SHORT,
            metric_key=metric, target_at=base + timedelta(hours=hour + 1),
            valid_at=base + timedelta(hours=hour + 1), issued_at=fetched,
            value_number=Decimal(str((hour * 7 + index) % 40)), unit="u",
            source_record_key=source_key, known_at=fetched, collected_at=fetched,
            payload={"category": metric, "fcstValue": str((hour * 7 + index) % 40)},
        )
        for index, metric in enumerate(METRICS)
        for hour in range(80)
    ]


def ingest(repository: WeatherRepository, args: argparse.Namespace) -> dict[str, Any]:
    with repository.engine.connect() as connection:
        pairs = connection.execute(text(
            "SELECT nx, array_agg(location_id ORDER BY location_id) FROM weather_locations "
            "WHERE location_id LIKE 'bench-%' GROUP BY nx HAVING count(*) = 2 ORDER BY nx"
        )).all()
    rng = random.Random(args.seed + 1)
    first, second, replay = [], [], []
    for iteration in range(args.iterations + 2):
        nx, (loc_a, loc_b) = rng.choice(pairs)
        fetched = NOW - timedelta(hours=2) + timedelta(seconds=iteration, microseconds=args.seed)
        key = f"sr_ingest_{args.label}_{iteration}"
        record = {
            "source_record_key": key, "provider": "python-kma-api",
            "dataset_key": "kma_short_forecast", "source_entity_type": "bench_grid",
            "source_entity_id": str(nx), "payload": {"bench": key}, "fetched_at": fetched,
        }
        values_a = _ingest_values(key, loc_a, fetched)
        values_b = _ingest_values(key, loc_b, fetched)
        started = time.perf_counter()
        repository.ingest_batch(source_records=[record], values=values_a)
        t_first = (time.perf_counter() - started) * 1000
        started = time.perf_counter()
        repository.ingest_batch(source_records=[record], values=values_b)
        t_second = (time.perf_counter() - started) * 1000
        started = time.perf_counter()
        repository.ingest_batch(source_records=[record], values=values_a)
        t_replay = (time.perf_counter() - started) * 1000
        if iteration >= 2:  # 앞 두 번은 warmup.
            first.append(t_first)
            second.append(t_second)
            replay.append(t_replay)
    return {
        "facts_per_chunk": 960,
        "new_source_chunk": _summary(first),
        "shared_source_second_chunk": _summary(second),
        "full_replay_chunk": _summary(replay),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("database_url")
    parser.add_argument("mode", choices=("collect", "lookup", "ingest"))
    parser.add_argument("--label", default="run")
    parser.add_argument("--samples", default="samples.json")
    parser.add_argument("--iterations", type=int, default=30)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    repository = WeatherRepository(args.database_url)
    if args.mode == "collect":
        with open(args.samples, "w", encoding="utf-8") as handle:
            json.dump(collect(repository, args), handle)
        print(json.dumps({"collected": args.samples}))
        return
    result = {"lookup": lookup, "ingest": ingest}[args.mode](repository, args)
    print(json.dumps({
        "label": args.label, "mode": args.mode, "source": kortravelweather.__file__,
        "result": result,
    }, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
