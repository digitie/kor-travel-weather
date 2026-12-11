# ruff: noqa: E501  -- 측정 표 머리글은 한 줄이 읽기 쉽다.
"""KMA 단기예보 export 게시 경로(``kma_short_forecast_job``의 publish 단계)를 단계별로 잰다.

``benchmarks/current_pointer_hot``는 ``ingest_batch``만 부르고 export capture(attempt·claim·
declare·bind·expect_chunk·capture·close)를 지나지 않는다. 여기서는 Dagster job과 같은 순서로
실제 ``KmaNowcastExportCollector``를 부른다.

1. ``declare_kma_grid_cohort`` → 모든 격자 ``prepare``(begin·claim·declare)를 먼저(운영과 같다)
2. 격자마다 KMA 단기예보 응답 모양의 rows를 만들고 실제 normalizer로 값을 만든 뒤
   ``ingest_fanout``(bind → chunk마다 expect_chunk + ``ingest_batch(export_capture)`` → close)
3. run success → (``--promote``) publisher(``publish_fresh_exports``)로 승격해 다음 발표가
   이전 head·generation이 있는 정상 상태에서 돈다.

단계별 벽시계·DB 시간(cursor execute 합)·문장 수와, 단계 안에서 시간이 큰 SQL을 JSON 한 줄로 낸다.
운영(2026-12-11 run c870f335) 모양: 격자 300개, 위치 410곳(격자당 1~4곳), 격자당 798 값.

사용: ``alembic upgrade head`` 뒤
``python bench.py <url> --grids 300 --issuances 3 --promote``. 같은 DB에서 전(main)·후(branch)를
비교할 때는 ``PYTHONPATH``로 소스만 바꾼다(발표 base는 실행 시각 기준 직전 정시들이고 — 단기예보 보존
6시간 안이어야 한다 — 격자당 입력 크기는 ``HOURLY_SLOTS``로 고정한다). ``collector_s``가 운영 publish_ms와
같은 범위(collector 호출만)이고 ``wall_s``는 합성 입력 생성·정규화까지 포함한다.
"""

from __future__ import annotations

import argparse
import cProfile
import io
import json
import pstats
import statistics
import sys
import tempfile
import threading
import time
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import event, text

import kortravelweather
from kortravelweather import export_collector as collector_module
from kortravelweather.export_collector import KmaNowcastExportCollector, publish_fresh_exports
from kortravelweather.export_kma_cohort import declare_kma_grid_cohort
from kortravelweather.models import WeatherLocation
from kortravelweather.providers.kma import short_forecast_to_weather_values
from kortravelweather.repository import WeatherRepository

KST = ZoneInfo("Asia/Seoul")
#: 운영 단기예보 응답의 category와 값(정상 범위 안).
CATEGORIES = {
    "TMP": "3", "UUU": "1.2", "VVV": "-0.4", "VEC": "250", "WSD": "2.1", "SKY": "3",
    "PTY": "0", "POP": "20", "WAV": "0.5", "PCP": "강수없음", "REH": "65", "SNO": "적설없음",
}
#: 격자당 위치 수 분포. 300격자 → 410위치(운영 c870f335: 327,978 값 / 798 = 411).
LOCATIONS_PER_GRID = (1,) * 230 + (2,) * 50 + (4,) * 20

_STAGE = threading.local()


class Stages:
    def __init__(self) -> None:
        self.wall: Counter[str] = Counter()
        self.db: Counter[str] = Counter()
        self.statements: Counter[str] = Counter()
        self.calls: Counter[str] = Counter()
        self.sql: dict[str, Counter[str]] = defaultdict(Counter)
        self.sql_calls: dict[str, Counter[str]] = defaultdict(Counter)

    @contextmanager
    def stage(self, name: str):
        stack = getattr(_STAGE, "stack", None)
        if stack is None:
            stack = _STAGE.stack = []
        stack.append(name)
        started = time.perf_counter()
        try:
            yield
        finally:
            elapsed = time.perf_counter() - started
            stack.pop()
            self.wall[name] += elapsed
            self.calls[name] += 1
            # 바깥 단계의 순수 시간에서 안쪽 단계를 뺀다(표는 겹치지 않게 self 시간).
            if stack:
                self.wall[stack[-1]] -= elapsed

    def wrap(self, owner: Any, attribute: str, name: str) -> None:
        original = getattr(owner, attribute)

        def wrapped(*args: Any, **kwargs: Any) -> Any:
            with self.stage(name):
                return original(*args, **kwargs)

        setattr(owner, attribute, wrapped)

    def listen(self, engine) -> None:
        def before(conn, cursor, statement, parameters, context, executemany):
            conn.info.setdefault("bench_started", []).append(time.perf_counter())

        def after(conn, cursor, statement, parameters, context, executemany):
            started = conn.info["bench_started"].pop()
            elapsed = time.perf_counter() - started
            stack = getattr(_STAGE, "stack", None) or ["(outside)"]
            stage = stack[-1]
            self.db[stage] += elapsed
            self.statements[stage] += 1
            key = " ".join(statement.split())[:110]
            self.sql[stage][key] += elapsed
            self.sql_calls[stage][key] += 1

        event.listen(engine, "before_cursor_execute", before)
        event.listen(engine, "after_cursor_execute", after)

    def report(self, grids: int) -> dict[str, Any]:
        rows = {}
        for name in sorted(self.wall, key=lambda key: -self.wall[key]):
            rows[name] = {
                "calls": self.calls[name],
                "wall_s": round(self.wall[name], 2),
                "db_s": round(self.db[name], 2),
                "statements": self.statements[name],
                "wall_ms_per_grid": round(self.wall[name] * 1000 / grids, 1),
                "top_sql": [
                    [round(seconds * 1000, 1), self.sql_calls[name][sql], sql]
                    for sql, seconds in self.sql[name].most_common(6)
                ],
            }
        return rows


#: 1시간 간격 정시 수. 발표 base가 공개하는 최소 수(base 시각에 따라 64~79)보다 늘 크게 고정해
#: 실행 시각과 무관하게 격자당 입력 크기가 같다((80 + 8) × 12 = 1,056 값).
HOURLY_SLOTS = 80


def _rows(base: datetime, nx: int, ny: int) -> list[dict[str, Any]]:
    """운영 단기예보 응답 모양: 1시간 간격 정시 ``HOURLY_SLOTS``개 뒤 3시간 간격 8개."""
    hourly = HOURLY_SLOTS
    first = base.replace(minute=0) + timedelta(hours=1)
    times = [first + timedelta(hours=i) for i in range(hourly)]
    times += [times[-1] + timedelta(hours=3 * (i + 1)) for i in range(8)]
    return [
        {
            "baseDate": base.strftime("%Y%m%d"), "baseTime": base.strftime("%H%M"),
            "category": category, "fcstDate": at.strftime("%Y%m%d"),
            "fcstTime": at.strftime("%H%M"), "fcstValue": value, "nx": nx, "ny": ny,
        }
        for at in times
        for category, value in CATEGORIES.items()
    ]


def _setup_locations(repository: WeatherRepository, grids: int) -> dict[tuple[int, int], list[str]]:
    groups: dict[tuple[int, int], list[str]] = {}
    for index in range(grids):
        nx, ny = 10 + index % 100, 10 + index // 100
        count = LOCATIONS_PER_GRID[index % len(LOCATIONS_PER_GRID)]
        groups[(nx, ny)] = [f"bench-{nx:03d}-{ny:03d}-{n}" for n in range(count)]
    with repository.engine.connect() as connection:
        existing = set(connection.scalars(text(
            "SELECT location_id FROM weather_locations WHERE location_id LIKE 'bench-%'"
        )))
    for (nx, ny), ids in groups.items():
        for location_id in ids:
            if location_id not in existing:
                repository.create_location(WeatherLocation(
                    location_id=location_id, name=location_id, latitude=33 + ny / 100,
                    longitude=126 + nx / 100, nx=nx, ny=ny,
                ))
    return groups


def issuance(repository, groups, base: datetime, stages: Stages, label: str) -> dict[str, Any]:
    run = repository.start_sync_run(
        provider="python-kma-api", dataset_key="kma_short_forecast",
        locations_total=sum(len(v) for v in groups.values()), export_cohort_required=True,
    )
    collector = KmaNowcastExportCollector(
        repository, run_id=run.run_id, artifact_root=Path(tempfile.gettempdir()),
    )
    for owner, attribute, name in (
        (repository, "begin_export_attempt", "prepare.begin_attempt"),
        (collector.heads.lifecycle, "claim", "prepare.claim"),
        (collector.heads, "declare", "prepare.declare"),
        (collector.heads, "bind_kma_response", "bind_kma_response"),
        (collector.heads.lifecycle, "expect_chunk", "expect_chunk"),
        (collector.heads.lifecycle, "close_source", "close_source"),
        (collector.heads.lifecycle, "close_plan", "close_plan"),
        (collector, "_reject", "reject"),
        (repository, "ingest_batch", "ingest_batch"),
        # 이 branch에서 합친 단계(있을 때만): 생성·claim·declare 한 transaction, close 두 단계 하나.
        (collector.heads, "begin_declared", "prepare.begin_declared"),
        (collector.heads.lifecycle, "close_source_and_plan", "close_source_and_plan"),
    ):
        if hasattr(owner, attribute):
            stages.wrap(owner, attribute, name)
    grid_groups = {
        key: [SimpleNamespace(location=SimpleNamespace(location_id=location_id))
              for location_id in ids]
        for key, ids in groups.items()
    }
    started = time.perf_counter()
    with stages.stage("cohort"):
        declare_kma_grid_cohort(
            repository, run_id=run.run_id, dataset_key="kma_short_forecast",
            grid_groups=grid_groups,
        )
    prepared = {}
    with stages.stage("prepare(other)"):
        for (nx, ny), ids in groups.items():
            prepared[(nx, ny)] = collector.prepare(
                entity_id=f"grid:{nx}:{ny}", nx=nx, ny=ny, location_ids=ids,
                dataset_key="kma_short_forecast",
            )
    prepare_s = time.perf_counter() - started
    #: collector 호출(cohort·prepare·ingest_fanout)에 쓴 시간만. 운영 publish_ms와 같은 범위다 —
    #: 아래 합성 rows 생성과 collector 밖 정규화(운영의 fetch·normalize 단계)는 넣지 않는다.
    collector_s = prepare_s
    grid_ms: list[float] = []
    loaded = 0
    for (nx, ny), ids in groups.items():
        rows = _rows(base, nx, ny)
        fetched = datetime.now(UTC)
        key = f"sr_bench_{label}_{nx}_{ny}_{base:%Y%m%d%H}_{run.run_id[-8:]}"
        record = {
            "source_record_key": key, "provider": "python-kma-api",
            "dataset_key": "kma_short_forecast", "source_entity_type": "weather_response",
            "source_entity_id": f"grid:{nx}:{ny}", "fetched_at": fetched, "run_id": run.run_id,
            "payload": {
                "rows": rows,
                "response_metadata": {
                    "base_date": base.strftime("%Y%m%d"), "base_time": base.strftime("%H%M"),
                    "request_params": {"nx": nx, "ny": ny},
                    "pagination": {
                        "expected_total_count": len(rows), "received_item_count": len(rows),
                        "page_count": 1, "complete": True,
                    },
                },
            },
        }
        values = short_forecast_to_weather_values(
            rows, location_id=ids[0], source_record_key=key, known_at=fetched,
        )
        t0 = time.perf_counter()
        with stages.stage("ingest_fanout(other)"):
            loaded += collector.ingest_fanout(
                prepared.pop((nx, ny)), record=record, values=values, location_ids=ids,
                max_values=2500, max_locations=50,
            )
        grid_ms.append((time.perf_counter() - t0) * 1000)
        collector_s += grid_ms[-1] / 1000
    wall_s = time.perf_counter() - started
    repository.finish_sync_run(run.run_id, status="success")
    with repository.engine.connect() as connection:
        outcome = dict(connection.execute(text(
            "SELECT status || coalesce('/' || error_code, '') || "
            "CASE WHEN plan_closed_at IS NULL THEN '/open' ELSE '' END, count(*) "
            "FROM weather_export_attempts WHERE run_id = :run GROUP BY 1"
        ), {"run": run.run_id}).all())
    return {
        "run_id": run.run_id, "loaded": loaded, "prepare_s": round(prepare_s, 1),
        "collector_s": round(collector_s, 1), "wall_s": round(wall_s, 1),
        "grid_ms_p50": round(statistics.median(grid_ms), 1),
        "grid_ms_p95": round(sorted(grid_ms)[int(0.95 * (len(grid_ms) - 1))], 1),
        "attempts": outcome,
    }


def promote(repository) -> dict[str, int]:
    totals: Counter[str] = Counter()
    for _ in range(200):
        progress = publish_fresh_exports(
            repository, Path(tempfile.gettempdir()), budget_seconds=60, max_candidates=4096,
        )
        totals.update(progress.results)
        if not progress.processed:
            break
    return dict(totals)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("database_url")
    parser.add_argument("--label", default="run")
    parser.add_argument("--grids", type=int, default=300)
    parser.add_argument("--issuances", type=int, default=3)
    parser.add_argument("--promote", action="store_true")
    parser.add_argument("--profile", help="마지막 발표의 cProfile 상위 함수를 이 파일에 쓴다")
    args = parser.parse_args()
    collector_module.GUARD_YIELD_SECONDS = 0  # 승격 사이 쉬는 시간은 측정 대상이 아니다.
    repository = WeatherRepository(args.database_url)
    groups = _setup_locations(repository, args.grids)
    now = datetime.now(KST).replace(minute=0, second=0, microsecond=0)
    results = []
    for index in range(args.issuances):
        stages = Stages()
        stages.listen(repository.engine)
        base = now - timedelta(hours=args.issuances - index)
        profiler = cProfile.Profile() if args.profile and index == args.issuances - 1 else None
        if profiler:
            profiler.enable()
        summary = issuance(repository, groups, base, stages, args.label)
        if profiler:
            profiler.disable()
            out = io.StringIO()
            pstats.Stats(profiler, stream=out).sort_stats("cumulative").print_stats(60)
            Path(args.profile).write_text(out.getvalue(), encoding="utf-8")
        summary["stages"] = stages.report(len(groups))
        if args.promote:
            t0 = time.perf_counter()
            summary["promote"] = promote(repository)
            summary["promote_s"] = round(time.perf_counter() - t0, 1)
        results.append(summary)
        print(json.dumps({"issuance": index, **{k: v for k, v in summary.items() if k != "stages"}},
                         ensure_ascii=False), file=sys.stderr, flush=True)
        repository.engine.dispose()
        repository = WeatherRepository(args.database_url)
    print(json.dumps({
        "label": args.label, "source": kortravelweather.__file__, "grids": len(groups),
        "locations": sum(len(v) for v in groups.values()), "issuances": results,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
