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
    LOCK_FILE,
    SKIP_MALFORMED_ARCHIVE,
    SKIP_MALFORMED_FILE,
    SingleFlightRegistry,
    SingleFlightTimeout,
    compact_dead_multiprocess_files,
    multiprocess_read_lock,
    valid_metric_key,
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
    skips: list[str] = []
    assert compact_dead_multiprocess_files(
        str(tmp_path), is_dead=_is_dead, on_skip=skips.append
    ) == 1
    assert skips == [SKIP_MALFORMED_FILE]
    assert broken.exists()
    archive = list(MmapedDict.read_all_values_from_file(str(tmp_path / "counter_0.db")))
    assert [(k, v) for k, v, _, _ in archive] == [(key, 2.0)]


def test_a_malformed_archive_stops_folding_that_kind(tmp_path: Path) -> None:
    _write(tmp_path / f"counter_{ARCHIVE_PID}.db", {"not json": (1.0, 0.0)})
    dead = tmp_path / f"counter_{DEAD[0]}.db"
    _write(dead, {_key("ktw_requests", "ktw_requests_total"): (2.0, 0.0)})
    skips: list[str] = []
    assert compact_dead_multiprocess_files(
        str(tmp_path), is_dead=_is_dead, on_skip=skips.append
    ) == 0
    assert dead.exists()
    assert skips == [SKIP_MALFORMED_ARCHIVE]


def test_another_process_holding_the_lock_skips_this_pass(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    dead = tmp_path / f"counter_{DEAD[0]}.db"
    _write(dead, {_key("ktw_requests", "ktw_requests_total"): (2.0, 0.0)})
    with open(tmp_path / LOCK_FILE, "a+b") as holder:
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


def test_compaction_uses_the_scrape_validator_so_history_cannot_vanish(tmp_path: Path) -> None:
    """JSON이지만 collector가 거절하는 key(라벨 값이 문자열이 아님)는 archive에 들어가지 않는다."""
    good = _key("ktw_requests", "ktw_requests_total")
    poison = json.dumps(["ktw_requests", "ktw_requests_total", {"outcome": 1}, "help"])
    assert not valid_metric_key(poison)
    _write(tmp_path / f"counter_{DEAD[0]}.db", {good: (2.0, 0.0)})
    _write(tmp_path / f"counter_{DEAD[1]}.db", {good: (3.0, 0.0), poison: (1.0, 0.0)})
    skips: list[str] = []
    assert compact_dead_multiprocess_files(
        str(tmp_path), is_dead=_is_dead, on_skip=skips.append
    ) == 1
    assert skips == [SKIP_MALFORMED_FILE]
    archive = MmapedDict.read_all_values_from_file(str(tmp_path / f"counter_{ARCHIVE_PID}.db"))
    assert [(k, v) for k, v, _, _ in archive] == [(good, 2.0)]


def _sample_values(directory: Path) -> dict[tuple[str, tuple], float]:
    registry = CollectorRegistry()
    MultiProcessCollector(registry, path=str(directory))
    return {
        (sample.name, tuple(sorted(sample.labels.items()))): sample.value
        for family in registry.collect() for sample in family.samples
    }


@pytest.mark.parametrize("seed", range(5))
def test_float_sums_never_decrease_across_compaction_passes(tmp_path: Path, seed: int) -> None:
    """float 합은 순서에 따라 1 ULP 달라진다.

    압축 전후 scrape가 줄면 Prometheus는 counter reset으로 읽는다.
    """
    import random

    rng = random.Random(seed)
    counter = _key("ktw_seconds", "ktw_seconds_total")
    total = _key("ktw_duration_seconds", "ktw_duration_seconds_sum")
    count = _key("ktw_duration_seconds", "ktw_duration_seconds_count")
    live_value = 0.0
    previous: dict[tuple[str, tuple], float] = {}
    next_pid = 900_000_000
    dead: set[int] = set()
    for _ in range(40):
        for _ in range(rng.randint(1, 5)):
            next_pid += 1
            value = round(rng.uniform(0, 30), rng.randint(1, 6))
            _write(tmp_path / f"counter_{next_pid}.db", {counter: (value, 0.0)})
            _write(tmp_path / f"histogram_{next_pid}.db",
                   {total: (value, 0.0), count: (float(rng.randint(1, 9)), 0.0)})
            dead.add(next_pid)
        live_value += round(rng.uniform(0, 1), 3)
        _write(tmp_path / "counter_1.db", {counter: (live_value, 0.0)})
        _write(tmp_path / "histogram_1.db", {total: (live_value, 0.0), count: (1.0, 0.0)})
        for _ in range(2):
            current = _sample_values(tmp_path)
            for name, value in previous.items():
                assert current[name] >= value, (name, value, current[name])
            previous = current
            # 일부만 죽은 것으로 보고 접어 archive와 원본이 섞인 상태도 지나간다.
            chosen = {pid for pid in dead if rng.random() < 0.6}
            compact_dead_multiprocess_files(str(tmp_path), is_dead=chosen.__contains__)
            dead -= chosen
    final = _sample_values(tmp_path)
    for name, value in previous.items():
        assert final[name] >= value
    # 정수 항(count)은 여유 없이 정확하다.
    assert all(v.is_integer() for (name, _), v in final.items() if name.endswith("_count"))


def test_a_reader_holding_the_shared_lock_blocks_compaction(tmp_path: Path) -> None:
    pytest.importorskip("fcntl")
    dead = tmp_path / f"counter_{DEAD[0]}.db"
    _write(dead, {_key("ktw_requests", "ktw_requests_total"): (2.0, 0.0)})
    with multiprocess_read_lock(str(tmp_path)):
        # 읽는 동안에는 archive 교체·원본 삭제가 일어나지 않는다(같은 값을 두 번 세지 않는다).
        assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 0
        assert dead.exists()
    assert compact_dead_multiprocess_files(str(tmp_path), is_dead=_is_dead) == 1


def test_a_reader_waits_for_a_running_compaction(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    entered = threading.Event()
    holder = open(tmp_path / LOCK_FILE, "a+b")  # noqa: SIM115
    fcntl.flock(holder.fileno(), fcntl.LOCK_EX)

    def reader() -> None:
        with multiprocess_read_lock(str(tmp_path)):
            entered.set()

    thread = threading.Thread(target=reader)
    thread.start()
    assert not entered.wait(0.2)
    holder.close()
    assert entered.wait(5)
    thread.join()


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


def test_a_waiter_without_any_previous_result_fails_the_scrape() -> None:
    source = _SlowRegistry(delay=0.5)
    single = SingleFlightRegistry(source, wait_seconds=0.05)
    collector = threading.Thread(target=lambda: generate_latest(single))
    collector.start()
    time.sleep(0.1)
    # 빈 200(샘플 없음)은 target이 살아 있는데 series가 사라진 것처럼 보인다. 실패로 알린다.
    with pytest.raises(SingleFlightTimeout):
        generate_latest(single)
    collector.join()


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


def test_the_worker_listener_serves_the_single_flight_registry(monkeypatch) -> None:
    from kortravelweather import metrics

    seen: dict[str, object] = {}
    monkeypatch.setattr(metrics, "_server_ports", set())
    monkeypatch.setattr(
        metrics, "start_http_server",
        lambda port, addr, registry: seen.update(port=port, registry=registry),
    )
    assert metrics.start_metrics_server(15999, address="127.0.0.1")
    assert seen["registry"] is metrics._SCRAPE_REGISTRY
    assert isinstance(seen["registry"], SingleFlightRegistry)
    assert seen["registry"].source is metrics.REGISTRY


def _errors(operation: str) -> float:
    from kortravelweather import metrics

    return metrics.METRIC_ERRORS.labels(operation=operation)._value.get()


def test_a_failed_compaction_is_counted_and_the_scrape_still_succeeds(
    tmp_path: Path, monkeypatch
) -> None:
    from kortravelweather import metrics

    _write(tmp_path / f"counter_{os.getpid()}.db",
           {_key("ktw_requests", "ktw_requests_total"): (4.0, 0.0)})

    def boom(path, **kwargs):
        raise OSError("disk")

    monkeypatch.setattr(metrics, "compact_dead_multiprocess_files", boom)
    before = _errors("multiprocess_compaction")
    collector = metrics._CleaningMultiProcessCollector(CollectorRegistry(), path=str(tmp_path))
    samples = [s for family in collector.collect() for s in family.samples]
    assert _errors("multiprocess_compaction") == before + 1
    assert [s.value for s in samples if s.name == "ktw_requests_total"] == [4.0]


def test_a_skipped_file_during_compaction_is_counted(tmp_path: Path) -> None:
    from kortravelweather import metrics

    _write(tmp_path / "counter_990000009.db", {"not json": (1.0, 0.0)})
    before = _errors("multiprocess_compaction_skip")
    collector = metrics._CleaningMultiProcessCollector(CollectorRegistry(), path=str(tmp_path))
    list(collector.collect())
    assert _errors("multiprocess_compaction_skip") == before + 1
