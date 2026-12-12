# ruff: noqa: E501  -- 측정 표 머리글은 한 줄이 읽기 쉽다.
"""``kma_short_forecast_job`` 한 run을 HTTP만 흉내 내고 끝까지 돌려 Python CPU를 잰다.

``benchmarks/kma_export_publish``는 collector 호출(publish 단계)만 잰다. 운영 code server CPU는
fetch(SDK 응답 해석·``ForecastItem`` 생성)·stage(``_source_spec``·digest)·정규화·게시를 모두 포함하므로
여기서는 실제 ``run_weather_sync``를 부르고, ``KmaClient``의 httpx session만 ``MockTransport``로 바꿔
운영 ``getVilageFcst`` 응답 모양의 JSON을 돌려준다(네트워크 대기 0 — 벽시계는 곧 CPU+DB다).

발표 base는 ``latest_vilage_base``를 바꿔 고정한다. 첫 run(base-3h)은 이전 head를 만드는 준비이고
둘째 run(base)이 측정 대상이다(운영처럼 이전 발표 head가 있는 정상 상태).

사용: ``alembic upgrade head`` 된 빈 DB에서
``python bench.py <url> --grids 300 [--profile out.txt]``. ``process_cpu_s``는 모든 thread의 CPU 합이다
(게시는 ``asyncio.to_thread``에서 돈다). py-spy로 볼 때는 ``--warmup-only``/``--measure-only``로 나눈다.

``user_instructions``는 Linux ``perf_event_open``의 user 공간 명령어 수(run 동안 만든 thread 포함)다.
공용 개발 머신처럼 다른 부하가 CPU를 나눠 쓰면 CPU 초는 ±20% 흔들리지만 명령어 수는 거의 그대로라
전/후 비교의 기준으로 쓴다(지원하지 않는 환경이면 null).
"""

from __future__ import annotations

import argparse
import cProfile
import ctypes
import io
import json
import os
import pstats
import resource
import struct
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import kma.client as kma_client_module
from kma import KmaClient
from kortravelweather_dagster.kma_weather import (
    KMA_SHORT_FORECAST,
    WeatherTarget,
    run_weather_sync,
)
from sqlalchemy import event, text

import kortravelweather
from kortravelweather.models import WeatherLocation
from kortravelweather.repository import WeatherRepository

KST = ZoneInfo("Asia/Seoul")
#: 운영 단기예보 응답의 category와 값(정상 범위 안). TMN/TMX는 하루 한 번.
CATEGORIES = {
    "TMP": "3", "UUU": "1.2", "VVV": "-0.4", "VEC": "250", "WSD": "2.1", "SKY": "3",
    "PTY": "0", "POP": "20", "WAV": "0.5", "PCP": "강수없음", "REH": "65", "SNO": "적설없음",
}
#: 1시간 간격 정시 수. 운영 응답(02시 발표 기준 약 70~80시간)과 같은 크기.
HOURLY_SLOTS = 75
#: 격자당 위치 수 분포. 300격자 → 410위치(운영 c870f335: 327,978 값 / 798 = 411).
LOCATIONS_PER_GRID = (1,) * 230 + (2,) * 50 + (4,) * 20


def _rows(base: datetime, nx: int, ny: int) -> list[dict[str, Any]]:
    first = base.replace(minute=0) + timedelta(hours=1)
    rows = []
    for i in range(HOURLY_SLOTS):
        at = first + timedelta(hours=i)
        for category, value in CATEGORIES.items():
            rows.append({
                "baseDate": base.strftime("%Y%m%d"), "baseTime": base.strftime("%H%M"),
                "category": category, "fcstDate": at.strftime("%Y%m%d"),
                "fcstTime": at.strftime("%H%M"), "fcstValue": value, "nx": nx, "ny": ny,
            })
        if at.hour == 6:
            rows.append({**rows[-1], "category": "TMN", "fcstValue": "-1.0"})
        if at.hour == 15:
            rows.append({**rows[-1], "category": "TMX", "fcstValue": "8.0"})
    return rows


#: (base_date, base_time, nx, ny, pageNo, numOfRows) → 응답 bytes. 측정 전에 채워 합성 입력 생성이
#: 측정 CPU에 들어가지 않게 한다(운영의 응답 bytes 수신에 해당하는 몫만 남는다).
_RESPONSES: dict[tuple[str, str, int, int, int, int], bytes] = {}


def _response_bytes(base: datetime, nx: int, ny: int, page_no: int = 1, page_size: int = 1000) -> bytes:
    rows = _rows(base, nx, ny)
    page = rows[(page_no - 1) * page_size: page_no * page_size]
    body = {
        "response": {
            "header": {"resultCode": "00", "resultMsg": "NORMAL_SERVICE"},
            "body": {
                "dataType": "JSON", "items": {"item": page},
                "pageNo": page_no, "numOfRows": page_size, "totalCount": len(rows),
            },
        }
    }
    return json.dumps(body, ensure_ascii=False).encode("utf-8")


def _prepare_responses(base: datetime, targets: list[WeatherTarget]) -> None:
    _RESPONSES.clear()
    for nx, ny in {(t.location.nx, t.location.ny) for t in targets}:
        _RESPONSES[(base.strftime("%Y%m%d"), base.strftime("%H%M"), nx, ny, 1, 1000)] = _response_bytes(base, nx, ny)


def _handler(request: httpx.Request) -> httpx.Response:
    params = request.url.params
    page_no, page_size = int(params.get("pageNo", 1)), int(params.get("numOfRows", 1000))
    key = (params["base_date"], params["base_time"], int(params["nx"]), int(params["ny"]), page_no, page_size)
    content = _RESPONSES.get(key)
    if content is None:
        base = datetime.strptime(params["base_date"] + params["base_time"], "%Y%m%d%H%M").replace(tzinfo=KST)
        content = _response_bytes(base, key[2], key[3], page_no, page_size)
    return httpx.Response(200, content=content, headers={"content-type": "application/json;charset=UTF-8"})


def _targets(grids: int) -> list[WeatherTarget]:
    targets = []
    for index in range(grids):
        nx, ny = 10 + index % 100, 10 + index // 100
        count = LOCATIONS_PER_GRID[index % len(LOCATIONS_PER_GRID)]
        for n in range(count):
            location_id = f"bench-{nx:03d}-{ny:03d}-{n}"
            targets.append(WeatherTarget(location=WeatherLocation(
                location_id=location_id, name=location_id, latitude=33 + ny / 100 + n / 1000,
                longitude=126 + nx / 100, nx=nx, ny=ny,
            )))
    return targets


class _InstructionCounter:
    """user 공간 명령어 수(``PERF_COUNT_HW_INSTRUCTIONS``, inherit — 이후 만든 thread 포함)."""

    def __init__(self) -> None:
        self.fd = -1
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            attr = (ctypes.c_uint64 * 16)()
            ctypes.memmove(attr, struct.pack("IIQ", 0, 128, 1), 16)  # HARDWARE, size, INSTRUCTIONS
            # disabled | inherit | exclude_kernel | exclude_hv
            attr[5] = (1 << 0) | (1 << 1) | (1 << 5) | (1 << 6)
            nr = {"x86_64": 298, "aarch64": 241}.get(os.uname().machine)
            if nr is not None:
                self.fd = libc.syscall(nr, ctypes.byref(attr), 0, -1, -1, 0)
            self._ioctl = libc.ioctl
        except (OSError, AttributeError):
            self.fd = -1

    def start(self) -> None:
        if self.fd >= 0:
            self._ioctl(self.fd, 0x2403, 0)  # RESET
            self._ioctl(self.fd, 0x2400, 0)  # ENABLE

    def stop(self) -> int | None:
        if self.fd < 0:
            return None
        self._ioctl(self.fd, 0x2401, 0)  # DISABLE
        return struct.unpack("q", os.read(self.fd, 8))[0]


def run_once(url: str, targets: list[WeatherTarget], base: datetime, artifact_root: Path) -> dict[str, Any]:
    repository = WeatherRepository(url, export_status_enabled=True)
    db = {"s": 0.0, "n": 0}

    @event.listens_for(repository.engine, "before_cursor_execute")
    def _before(conn, cursor, statement, parameters, context, executemany):
        conn.info["w8_t"] = time.perf_counter()

    @event.listens_for(repository.engine, "after_cursor_execute")
    def _after(conn, cursor, statement, parameters, context, executemany):
        db["s"] += time.perf_counter() - conn.info.pop("w8_t", time.perf_counter())
        db["n"] += 1

    _prepare_responses(base, targets)
    kma_client_module.latest_vilage_base = lambda when=None: (base.strftime("%Y%m%d"), base.strftime("%H%M"))
    client = KmaClient(
        "bench-key", retries=0, max_rps=100_000,
        session=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
    )
    counter = _InstructionCounter()
    usage0 = resource.getrusage(resource.RUSAGE_SELF)
    counter.start()
    cpu0, wall0 = time.process_time(), time.perf_counter()
    result = run_weather_sync(
        repository=repository, client=client, targets=targets,
        base_datasets=frozenset({KMA_SHORT_FORECAST}), include_base=True,
        export_artifact_root=artifact_root,
    )
    cpu, wall = time.process_time() - cpu0, time.perf_counter() - wall0
    instructions = counter.stop()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    with repository.engine.connect() as connection:
        attempts = dict(connection.execute(text(
            "SELECT status || coalesce('/' || error_code, ''), count(*) FROM weather_export_attempts "
            "WHERE run_id = :run GROUP BY 1"), {"run": result.get("run_id")}).all())
    repository.engine.dispose()
    return {
        "base": base.isoformat(), "status": result.get("status"), "values": result.get("values_published") or result.get("published_values"),
        "wall_s": round(wall, 1), "process_cpu_s": round(cpu, 1),
        "user_instructions": instructions,
        "user_s": round(usage.ru_utime - usage0.ru_utime, 1), "sys_s": round(usage.ru_stime - usage0.ru_stime, 1),
        "db_s": round(db["s"], 1), "statements": db["n"],
        "fetch_ms": result.get("fetch_ms"), "normalize_ms": result.get("normalize_ms"), "publish_ms": result.get("publish_ms"),
        "attempts": attempts,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("database_url")
    parser.add_argument("--grids", type=int, default=300)
    parser.add_argument("--profile", help="측정 run의 cProfile(main thread) 상위 함수를 이 파일에 쓴다")
    parser.add_argument("--warmup-only", action="store_true")
    parser.add_argument("--measure-only", action="store_true")
    args = parser.parse_args()
    targets = _targets(args.grids)
    latest = datetime.now(KST).replace(minute=0, second=0, microsecond=0)
    latest -= timedelta(hours=(latest.hour - 2) % 3)
    artifact_root = Path(tempfile.mkdtemp(prefix="w8-artifacts-"))
    out: dict[str, Any] = {"source": kortravelweather.__file__, "grids": args.grids, "locations": len(targets)}
    if not args.measure_only:
        out["warmup"] = run_once(args.database_url, targets, latest - timedelta(hours=3), artifact_root)
        print(json.dumps(out["warmup"], ensure_ascii=False), file=sys.stderr, flush=True)
    if not args.warmup_only:
        profiler = cProfile.Profile() if args.profile else None
        if profiler:
            profiler.enable()
        out["measured"] = run_once(args.database_url, targets, latest, artifact_root)
        if profiler:
            profiler.disable()
            buffer = io.StringIO()
            stats = pstats.Stats(profiler, stream=buffer)
            stats.sort_stats("tottime").print_stats(45)
            stats.sort_stats("cumulative").print_stats(70)
            Path(args.profile).write_text(buffer.getvalue(), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
