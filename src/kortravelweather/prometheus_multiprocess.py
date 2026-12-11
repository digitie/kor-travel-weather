"""Prometheus multiprocess 수집의 프로젝트 무관 부품: scrape 단일 비행과 죽은 worker 파일 압축.

Dagster run은 실행마다 새 Python 프로세스(run worker)에서 돈다. ``PROMETHEUS_MULTIPROC_DIR``에서
worker는 ``counter_<pid>.db``·``histogram_<pid>.db``(각 64KiB mmap)를 남기고, 끝난 worker의 파일도
counter 단조성을 위해 지울 수 없다. 그래서 scrape 한 번이 읽는 파일 수가 run 수만큼 계속 늘어난다.
2026-12-11 odroid weather code server는 7일 동안 4,596개(counter 3,598·histogram 939)였고,
scrape 한 번이 Prometheus ``scrape_timeout``(10초)을 넘겼다.
``prometheus_client.start_http_server``는 요청마다 thread를 만들고 끊긴 요청도 끝까지 계산하므로
30초마다 오는 scrape가 쌓였다 — 270여 개 thread가 GIL을 다투며 gRPC server 프로세스 하나가
core 1.5개를 썼다(2/3이 sys time).

두 부품으로 끊는다.

- :class:`SingleFlightRegistry` — 겹친 scrape는 수집을 새로 시작하지 않고 진행 중인 한 수집을
  기다리거나(상한 ``wait_seconds``) 최근 결과를 받는다. 수집 비용이 scrape 간격보다 길어져도 동시에
  도는 수집은 하나다.
- :func:`compact_dead_multiprocess_files` — 죽은 프로세스의 counter·histogram·summary 파일을 값의
  합으로, ``gauge_mostrecent`` 파일을 가장 최근 값으로 archive 파일 하나에 접고 원본을 지운다.
  ``MultiProcessCollector.merge``가 같은 key를 파일 사이에서 합하는(mostrecent는 가장 최근 값을
  고르는) 것과 같은 결과라 scrape 값은 바뀌지 않는다.

이 모듈은 weather 식별자를 모른다. 다른 프로젝트(kortravelcommon)로 그대로 옮길 수 있게 둔다.
"""

from __future__ import annotations

import json
import os
import re
import struct
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import suppress
from time import monotonic
from typing import Any

from prometheus_client.mmap_dict import MmapedDict

#: archive 파일 이름의 pid 자리. 실제 프로세스 pid는 0이 될 수 없어 살아 있는 worker 파일과 겹치지
#: 않는다. ``os.kill(0, 0)``은 성공하므로 "죽은 pid 파일 정리"가 archive를 지우지도 않는다.
ARCHIVE_PID = 0
#: 압축 대상. 값의 합으로 접을 수 있는 종류와 가장 최근 값만 남기는 ``gauge_mostrecent``다.
#: ``gauge_live*``는 죽은 pid 파일을 지우는 것이 정답이고(기존 정리), 그 밖의 gauge 모드는 합치는
#: 규칙이 달라 건드리지 않는다.
_COMPACTABLE_FILE = re.compile(
    r"^(?P<kind>counter|histogram|summary|gauge_mostrecent)_(?P<pid>[0-9]+)\.db$"
)
_LOCK_FILE = ".compaction.lock"
_TEMP_SUFFIX = ".compacting"
_MALFORMED = (OSError, OverflowError, RuntimeError, ValueError, UnicodeError, struct.error)


def _pid_is_dead(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (OverflowError, OSError):
        # 권한 오류는 살아 있을 수 있다는 뜻이고, pid가 될 수 없는 값은 기존 정리가 다룬다.
        return False
    return False


def _valid_key(key: object) -> bool:
    if not isinstance(key, str):
        return False
    try:
        decoded = json.loads(key)
    except (TypeError, ValueError, UnicodeError):
        return False
    return isinstance(decoded, list) and len(decoded) == 4


def _read_values(path: str) -> list[tuple[str, float, float]]:
    """파일 하나를 끝까지 읽는다. 하나라도 이상하면 예외 — 부분만 접지 않는다."""
    values = []
    for key, value, timestamp, _ in MmapedDict.read_all_values_from_file(path):
        if not _valid_key(key):
            raise ValueError("invalid multiprocess metric key")
        values.append((key, float(value), float(timestamp)))
    return values


def _fold(
    merged: dict[str, tuple[float, float]],
    values: Iterable[tuple[str, float, float]],
    *,
    most_recent: bool,
) -> None:
    for key, value, timestamp in values:
        previous = merged.get(key)
        if previous is None:
            merged[key] = (value, timestamp)
        elif most_recent:
            if timestamp >= previous[1]:
                merged[key] = (value, timestamp)
        else:
            merged[key] = (previous[0] + value, max(previous[1], timestamp))


def _write_archive(path: str, merged: dict[str, tuple[float, float]]) -> None:
    temp = path + _TEMP_SUFFIX
    with suppress(FileNotFoundError):
        os.unlink(temp)
    archive = MmapedDict(temp)
    try:
        for key in sorted(merged):
            value, timestamp = merged[key]
            archive.write_value(key, value, timestamp)
    finally:
        archive.close()
    # ``*.db``가 아닌 임시 이름에 다 쓴 뒤 바꾼다. 읽는 쪽은 옛 archive나 새 archive 하나만 본다.
    os.replace(temp, path)


def _try_lock(directory: str) -> Any | None:
    """디렉터리를 같이 쓰는 프로세스(예: API worker 여럿) 중 하나만 압축한다."""
    try:
        import fcntl
    except ImportError:  # pragma: no cover - POSIX 밖에서는 압축하지 않는다.
        return None
    handle = open(os.path.join(directory, _LOCK_FILE), "a+b")  # noqa: SIM115
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        return None
    return handle


def compact_dead_multiprocess_files(
    directory: str, *, is_dead: Callable[[int], bool] = _pid_is_dead
) -> int:
    """죽은 프로세스의 합칠 수 있는 파일을 종류별 archive 하나로 접고 접은 원본 수를 돌려준다.

    - 다른 프로세스가 압축 중이면(잠금) 아무것도 하지 않고 0이다. 다음 scrape가 다시 시도한다.
    - 읽다 깨진 파일은 접지 않고 남긴다. scrape 쪽 기존 격리(죽은 writer의 깨진 파일 삭제)가 다룬다.
    - archive를 다 쓴 뒤(``os.replace``) 원본을 지운다. 그 사이에 프로세스가 죽으면 그 원본 값이
      두 번 세어질 수 있다(마이크로초 창). 반대 순서는 값이 영구히 사라지므로 이 순서를 고른다.
    - 죽은 pid를 확인한 직후 새 프로세스가 같은 pid로 같은 파일을 열어 이어 쓰는 경우(pid 재사용)
      그 프로세스의 이후 증가분이 사라질 수 있다. pid 공간이 커서 받아들인다.
    """
    lock = _try_lock(directory)
    if lock is None:
        return 0
    try:
        groups: dict[str, list[str]] = {}
        try:
            entries = list(os.scandir(directory))
        except OSError:
            return 0
        for entry in entries:
            match = _COMPACTABLE_FILE.fullmatch(entry.name)
            if match is None:
                continue
            pid = int(match.group("pid"))
            if pid == ARCHIVE_PID or not is_dead(pid):
                continue
            groups.setdefault(match.group("kind"), []).append(entry.path)
        folded_total = 0
        for kind, paths in sorted(groups.items()):
            most_recent = kind == "gauge_mostrecent"
            archive_path = os.path.join(directory, f"{kind}_{ARCHIVE_PID}.db")
            merged: dict[str, tuple[float, float]] = {}
            if os.path.exists(archive_path):
                try:
                    _fold(merged, _read_values(archive_path), most_recent=most_recent)
                except _MALFORMED:
                    # archive가 깨졌으면 이 종류는 접지 않는다(값을 잃지 않는다).
                    continue
            folded: list[str] = []
            for path in sorted(paths):
                try:
                    values = _read_values(path)
                except FileNotFoundError:
                    continue
                except _MALFORMED:
                    continue
                _fold(merged, values, most_recent=most_recent)
                folded.append(path)
            if not folded:
                continue
            _write_archive(archive_path, merged)
            for path in folded:
                with suppress(FileNotFoundError):
                    os.unlink(path)
            folded_total += len(folded)
        return folded_total
    finally:
        lock.close()


class _RestrictedView:
    def __init__(self, source: SingleFlightRegistry, names: Iterable[str]) -> None:
        self._source = source
        self._names = set(names)

    def collect(self) -> Iterator[Any]:
        for family in self._source.collect():
            restricted = family._restricted_metric(self._names)
            if restricted:
                yield restricted


class SingleFlightRegistry:
    """``registry.collect()``를 한 번에 하나만 실행하고 결과를 잠시 재사용하는 scrape용 registry.

    ``generate_latest``·``start_http_server``는 ``collect()``(와 ``name[]`` 질의의
    ``restricted_registry``)만 부르므로 ``CollectorRegistry`` 자리에 그대로 넘긴다.

    - 결과가 ``max_age_seconds``보다 새것이면 그대로 돌려준다(겹친 scrape·여러 scraper).
    - 오래됐으면 한 thread만 새로 수집한다. 나머지는 ``wait_seconds``까지 기다렸다가 그 결과를 받고,
      그때까지 끝나지 않으면 직전 결과(처음이면 빈 결과)를 받는다. 기다리는 thread는 계산하지
      않는다.
    - 수집이 예외로 끝나면 결과를 바꾸지 않고 예외를 그 scrape에 돌려준다.
    """

    def __init__(
        self,
        registry: Any,
        *,
        max_age_seconds: float = 10.0,
        wait_seconds: float = 5.0,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._registry = registry
        self._max_age = max_age_seconds
        self._wait = wait_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._cached: tuple[float, list[Any]] | None = None

    def _fresh(self) -> list[Any] | None:
        cached = self._cached
        if cached is not None and self._clock() - cached[0] < self._max_age:
            return cached[1]
        return None

    def collect(self) -> Iterator[Any]:
        fresh = self._fresh()
        if fresh is not None:
            return iter(fresh)
        if not self._lock.acquire(timeout=self._wait):
            cached = self._cached
            return iter(cached[1] if cached is not None else ())
        try:
            fresh = self._fresh()
            if fresh is not None:
                return iter(fresh)
            families = list(self._registry.collect())
            self._cached = (self._clock(), families)
            return iter(families)
        finally:
            self._lock.release()

    def restricted_registry(self, names: Iterable[str]) -> _RestrictedView:
        return _RestrictedView(self, names)


__all__ = ["ARCHIVE_PID", "SingleFlightRegistry", "compact_dead_multiprocess_files"]
