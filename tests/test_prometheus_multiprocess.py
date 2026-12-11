"""죽은 worker 파일 압축과 scrape 단일 비행(prometheus_multiprocess)."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import pytest
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.mmap_dict import MmapedDict
from prometheus_client.multiprocess import MultiProcessCollector

from kortravelweather.prometheus_multiprocess import (
    ARCHIVE_PID,
    SingleFlightRegistry,
    compact_dead_multiprocess_files,
)

DEAD = (990_000_001, 990_000_002, 990_000_003)


def _key(metric: str, sample: str, labels: dict[str, str] | None = None) -> str:
    return json.dumps([metric, sample, labels or {}, "help"])


def _write(path: Path, values: dict[str, tuple[float, float]]) -> None:
    mmap = MmapedDict(str(path))
    try:
        for key, (value, timestamp) in values.items():
            mmap.write_value(key, value, timestamp)
    finally:
        mmap.close()


def _scrape(directory: Path) -> bytes:
    registry = CollectorRegistry()
    MultiProcessCollector(registry, path=str(directory))
    return generate_latest(registry)


def _samples(directory: Path) -> list[bytes]:
    """family 순서는 파일 순서를 따르므로 줄 집합으로 비교한다."""
    return sorted(_scrape(directory).splitlines())


def _is_dead(pid: int) -> bool:
    return pid in DEAD


def test_dead_counter_and_histogram_files_fold_into_one_archive_without_changing_the_scrape(
    tmp_path: Path,
) -> None:
    requests = _key("ktw_requests", "ktw_requests_total", {"outcome": "success"})
    bucket = _key("ktw_duration_seconds", "ktw_duration_seconds_bucket", {"le": "1.0"})
    total = _key("ktw_duration_seconds", "ktw_duration_seconds_sum")
    for index, pid in enumerate(DEAD):
        _write(tmp_path / f"counter_{pid}.db", {requests: (index + 1.0, 0.0)})
        _write(tmp_path / f"histogram_{pid}.db", {bucket: (1.0, 0.0), total: (0.5, 0.0)})
    live = tmp_path / f"counter_{os.getpid()}.db"
    _write(live, {requests: (10.0, 0.0)})
    before = _samples(tmp_path)

    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 6

    assert sorted(path.name for path in tmp_path.glob("*.db")) == sorted(
        [f"counter_{ARCHIVE_PID}.db", f"histogram_{ARCHIVE_PID}.db", live.name]
    )
    assert _samples(tmp_path) == before
    assert b'ktw_requests_total{outcome="success"} 16.0' in before
    assert b'ktw_duration_seconds_count 3.0' in before


def test_a_second_pass_adds_to_the_existing_archive(tmp_path: Path) -> None:
    key = _key("ktw_requests", "ktw_requests_total")
    _write(tmp_path / f"counter_{DEAD[0]}.db", {key: (2.0, 0.0)})
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 1
    _write(tmp_path / f"counter_{DEAD[1]}.db", {key: (3.0, 0.0)})
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 1
    assert b"ktw_requests_total 5.0" in _scrape(tmp_path)
    # 접을 것이 없으면 아무 파일도 바꾸지 않는다.
    archive = tmp_path / f"counter_{ARCHIVE_PID}.db"
    modified = archive.stat().st_mtime_ns
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 0
    assert archive.stat().st_mtime_ns == modified


def test_most_recent_gauges_keep_the_latest_value(tmp_path: Path) -> None:
    key = _key("ktw_reclaimable_bytes", "ktw_reclaimable_bytes")
    _write(tmp_path / f"gauge_mostrecent_{DEAD[0]}.db", {key: (900.0, 200.0)})
    _write(tmp_path / f"gauge_mostrecent_{DEAD[1]}.db", {key: (500.0, 300.0)})
    _write(tmp_path / f"gauge_mostrecent_{DEAD[2]}.db", {key: (700.0, 100.0)})
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 3
    assert [path.name for path in tmp_path.glob("*.db")] == [f"gauge_mostrecent_{ARCHIVE_PID}.db"]
    assert b"ktw_reclaimable_bytes 500.0" in _scrape(tmp_path)


def test_live_gauges_and_other_modes_are_left_alone(tmp_path: Path) -> None:
    key = _key("ktw_active", "ktw_active")
    names = [f"gauge_livesum_{DEAD[0]}.db", f"gauge_max_{DEAD[0]}.db", f"gauge_all_{DEAD[1]}.db"]
    for name in names:
        _write(tmp_path / name, {key: (1.0, 0.0)})
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 0
    assert sorted(path.name for path in tmp_path.glob("*.db")) == sorted(names)


def test_a_malformed_dead_file_is_not_folded(tmp_path: Path) -> None:
    key = _key("ktw_requests", "ktw_requests_total")
    _write(tmp_path / f"counter_{DEAD[0]}.db", {key: (2.0, 0.0)})
    broken = tmp_path / f"counter_{DEAD[1]}.db"
    _write(broken, {"not json": (7.0, 0.0)})
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 1
    assert broken.exists()
    archive = list(MmapedDict.read_all_values_from_file(str(tmp_path / "counter_0.db")))
    assert [(k, v) for k, v, _, _ in archive] == [(key, 2.0)]


def test_a_malformed_archive_stops_folding_that_kind(tmp_path: Path) -> None:
    _write(tmp_path / f"counter_{ARCHIVE_PID}.db", {"not json": (1.0, 0.0)})
    dead = tmp_path / f"counter_{DEAD[0]}.db"
    _write(dead, {_key("ktw_requests", "ktw_requests_total"): (2.0, 0.0)})
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 0
    assert dead.exists()


def test_another_process_holding_the_lock_skips_this_pass(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    dead = tmp_path / f"counter_{DEAD[0]}.db"
    _write(dead, {_key("ktw_requests", "ktw_requests_total"): (2.0, 0.0)})
    with open(tmp_path / ".compaction.lock", "a+b") as holder:
        # flock은 open file description 단위라 같은 프로세스의 다른 open도 막힌다.
        fcntl.flock(holder.fileno(), fcntl.LOCK_EX)
        assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 0
    assert dead.exists()
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 1


def test_the_real_liveness_check_keeps_this_process_and_the_archive(tmp_path: Path) -> None:
    key = _key("ktw_requests", "ktw_requests_total")
    mine = tmp_path / f"counter_{os.getpid()}.db"
    _write(mine, {key: (1.0, 0.0)})
    _write(tmp_path / f"counter_{ARCHIVE_PID}.db", {key: (4.0, 0.0)})
    assert compact_dead_multiprocess_files(str(tmp_path)) == 0
    assert mine.exists()
    assert b"ktw_requests_total 5.0" in _scrape(tmp_path)


class _SlowRegistry:
    def __init__(self, delay: float = 0.0) -> None:
        self.calls = 0
        self.delay = delay
        self.value = 0.0
        self._lock = threading.Lock()

    def collect(self):
        with self._lock:
            self.calls += 1
        time.sleep(self.delay)
        registry = CollectorRegistry()
        from prometheus_client import Gauge

        Gauge("ktw_probe", "probe", registry=registry).set(self.value)
        Gauge("ktw_other", "other", registry=registry).set(1)
        return list(registry.collect())


def test_overlapping_scrapes_share_one_collection() -> None:
    source = _SlowRegistry(delay=0.3)
    single = SingleFlightRegistry(source, max_age_seconds=10.0, wait_seconds=5.0)
    results: list[bytes] = []
    threads = [
        threading.Thread(target=lambda: results.append(generate_latest(single)))
        for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert source.calls == 1
    assert len(set(results)) == 1 and b"ktw_probe 0.0" in results[0]


def test_results_are_reused_only_while_fresh() -> None:
    now = [100.0]
    source = _SlowRegistry()
    single = SingleFlightRegistry(source, max_age_seconds=10.0, clock=lambda: now[0])
    generate_latest(single)
    source.value = 3.0
    now[0] += 9.0
    assert b"ktw_probe 0.0" in generate_latest(single)
    now[0] += 1.0
    assert b"ktw_probe 3.0" in generate_latest(single)
    assert source.calls == 2


def test_a_waiter_past_its_budget_gets_the_previous_result_instead_of_collecting() -> None:
    now = [0.0]
    source = _SlowRegistry()
    single = SingleFlightRegistry(source, max_age_seconds=1.0, wait_seconds=0.05,
                                  clock=lambda: now[0])
    generate_latest(single)
    now[0] = 5.0
    source.value = 9.0
    source.delay = 0.5
    collector = threading.Thread(target=lambda: generate_latest(single))
    collector.start()
    time.sleep(0.1)
    # 수집 중인 thread가 있어 기다리다 직전 결과를 받는다.
    assert b"ktw_probe 0.0" in generate_latest(single)
    collector.join()
    assert source.calls == 2


def test_name_filtered_scrapes_use_the_shared_result() -> None:
    source = _SlowRegistry()
    single = SingleFlightRegistry(source)
    body = generate_latest(single.restricted_registry(["ktw_probe"]))
    assert b"ktw_probe" in body and b"ktw_other" not in body
    generate_latest(single)
    assert source.calls == 1


def test_a_failed_collection_is_not_cached() -> None:
    class Failing:
        calls = 0

        def collect(self):
            Failing.calls += 1
            raise RuntimeError("boom")

    single = SingleFlightRegistry(Failing())
    for _ in range(2):
        with pytest.raises(RuntimeError):
            generate_latest(single)
    assert Failing.calls == 2


def test_importing_metrics_does_not_read_the_multiprocess_directory(tmp_path: Path) -> None:
    """run worker마다 import가 디렉터리 전체를 병합하던 회귀(auto_describe의 collect 호출)."""
    import subprocess
    import sys

    for pid in DEAD:
        _write(tmp_path / f"counter_{pid}.db",
               {_key("ktw_requests", "ktw_requests_total"): (1.0, 0.0)})
    source_root = str(Path(__file__).resolve().parents[1] / "src")
    probe = (
        "import prometheus_client.multiprocess as m\n"
        "calls = []\n"
        "original = m.MultiProcessCollector.merge\n"
        "m.MultiProcessCollector.merge = staticmethod("
        "lambda *a, **k: calls.append(1) or original(*a, **k))\n"
        "import kortravelweather.metrics as metrics\n"
        "assert calls == [], calls\n"
        "assert b'ktw_requests_total 3.0' in metrics.metrics_payload()\n"
        "assert calls\n"
    )
    environment = {**os.environ, "PROMETHEUS_MULTIPROC_DIR": str(tmp_path),
                   "PYTHONPATH": os.pathsep.join([source_root, os.environ.get("PYTHONPATH", "")])}
    subprocess.run([sys.executable, "-c", probe], env=environment, check=True)
    # 첫 scrape가 죽은 worker 파일을 접는다.
    assert (tmp_path / "counter_0.db").exists()
