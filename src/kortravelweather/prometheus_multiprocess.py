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
  읽는 쪽은 :func:`multiprocess_read_lock`(공유 잠금) 안에서 파일을 나열·병합해야 한다 — 압축은
  배타 잠금을 쥐므로 archive 교체와 원본 삭제 사이의 상태를 읽는 쪽이 보지 않는다.

**합의 단조성.** float 덧셈은 순서에 따라 마지막 자리가 달라진다. ``MultiProcessCollector.merge``는
파일 순서대로 더하므로, 압축 전 scrape(원본 n개를 차례로 더함)와 압축 뒤 scrape(archive 하나)가
1 ULP 다를 수 있고, 줄어든 counter를 Prometheus는 reset으로 읽는다. 그래서 모든 항이 정수이고 합이
2**53 미만이라 어느 순서로 더해도 정확한 경우를 빼고는, archive 값을 정확한 합(``math.fsum``)보다
순서 오차의 상한만큼 크게 둔다: 항 k개를 차례로 더한 값의 오차는 ``γ(k-1)·Σ|x|``
(``γ(n) = n·u/(1-n·u)``, ``u = 2**-53``) 이하이므로, 압축 전 항 수와 압축 뒤 항 수의 오차 상한을
더하고 여유를 둔 만큼 올린다. 이 여유는 압축마다 상대 1e-14 정도라 값의 의미를 바꾸지 않는다.

이 모듈은 weather 식별자를 모른다. 다른 프로젝트(kortravelcommon)로 그대로 옮길 수 있게 둔다.
"""

from __future__ import annotations

import json
import math
import os
import re
import struct
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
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
#: 압축(배타)과 읽기(공유)가 함께 쓰는 잠금 파일. ``*.db``가 아니라 collector가 읽지 않는다.
LOCK_FILE = ".multiprocess.lock"
_TEMP_SUFFIX = ".compacting"
_MALFORMED = (OSError, OverflowError, RuntimeError, ValueError, UnicodeError, struct.error)
_UNIT_ROUNDOFF = 2.0**-53

#: 압축이 접지 못하고 건너뛴 이유. 호출자가 ``on_skip``으로 받아 운영 지표로 센다.
SKIP_MALFORMED_FILE = "malformed_file"
SKIP_MALFORMED_ARCHIVE = "malformed_archive"
SKIP_UNREADABLE_LIVE_FILE = "unreadable_live_file"


def valid_metric_key(key: object) -> bool:
    """``MultiProcessCollector``가 나중에 풀 JSON key 모양인지 확인한다(읽기·압축 공통 규칙)."""
    if not isinstance(key, str):
        return False
    try:
        decoded = json.loads(key)
    except (TypeError, ValueError, UnicodeError):
        return False
    if not isinstance(decoded, list) or len(decoded) != 4:
        return False
    metric_name, sample_name, labels, help_text = decoded
    return (
        isinstance(metric_name, str)
        and isinstance(sample_name, str)
        and isinstance(labels, dict)
        and all(
            isinstance(label, str) and isinstance(value, str)
            for label, value in labels.items()
        )
        and isinstance(help_text, str)
    )


def _pid_is_dead(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (OverflowError, OSError):
        # 권한 오류는 살아 있을 수 있다는 뜻이고, pid가 될 수 없는 값은 기존 정리가 다룬다.
        return False
    return False


def _read_values(path: str) -> list[tuple[str, float, float]]:
    """파일 하나를 끝까지 읽는다. 하나라도 이상하면 예외 — 부분만 접지 않는다."""
    values = []
    for key, value, timestamp, _ in MmapedDict.read_all_values_from_file(path):
        if not valid_metric_key(key):
            raise ValueError("invalid multiprocess metric key")
        values.append((key, float(value), float(timestamp)))
    return values


def _gamma(terms: int) -> float:
    """항 ``terms``개를 차례로 더할 때의 상대 오차 상한 계수(``γ(terms-1)``)."""
    n = max(terms - 1, 0)
    return n * _UNIT_ROUNDOFF / (1.0 - n * _UNIT_ROUNDOFF)


def _lowest_bit_exponent(value: float) -> int | None:
    """``value``가 ``2**q``의 정수배가 되는 가장 큰 ``q``(0이면 None)."""
    if value == 0.0 or not math.isfinite(value):
        return None
    mantissa, exponent = math.frexp(abs(value))
    integer = int(mantissa * 2**53)
    trailing = (integer & -integer).bit_length() - 1
    return exponent - 53 + trailing


def _order_independent(values: Iterable[float], magnitude: float) -> bool:
    """모든 항이 ``2**q``의 정수배이고 ``Σ|x| < 2**(53+q)``이면 어느 순서로 더해도 정확하다."""
    exponents = []
    for value in values:
        if not math.isfinite(value):
            return False
        exponent = _lowest_bit_exponent(value)
        if exponent is not None:
            exponents.append(exponent)
    if not exponents:
        return True
    return magnitude < math.ldexp(1.0, 53 + min(exponents))


def _summed_archive_value(terms: list[float], *, terms_before: int, terms_after: int,
                          live_values: list[float]) -> float:
    """압축 전후 어느 순서로 더해도 압축 뒤 scrape가 압축 전보다 작아지지 않는 archive 값."""
    exact = math.fsum(terms)
    magnitude = math.fsum(abs(term) for term in [*terms, *live_values])
    if _order_independent([*terms, *live_values], magnitude):
        # 정수(히스토그램 bucket·count)나 0.5 같은 짧은 이진 소수의 합은 순서와 무관하게 정확하다.
        return exact
    # 압축 전 scrape 오차 + 압축 뒤 scrape 오차 + fsum 반올림, 두 배 여유.
    bound = _gamma(terms_before) + _gamma(terms_after) + 2.0 * _UNIT_ROUNDOFF
    margin = 2.0 * bound * magnitude
    return math.nextafter(exact + margin, math.inf)


def _try_lock(directory: str, *, exclusive: bool, blocking: bool) -> Any | None:
    try:
        import fcntl
    except ImportError:  # pragma: no cover - POSIX 밖에서는 잠그지 않는다.
        return None
    handle = open(os.path.join(directory, LOCK_FILE), "a+b")  # noqa: SIM115
    flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    if not blocking:
        flags |= fcntl.LOCK_NB
    try:
        fcntl.flock(handle.fileno(), flags)
    except OSError:
        handle.close()
        return None
    return handle


@contextmanager
def multiprocess_read_lock(directory: str) -> Iterator[None]:
    """파일 나열·병합을 압축과 겹치지 않게 하는 공유 잠금. 압축은 짧으므로 끝날 때까지 기다린다.

    잠금 파일을 열 수 없는 환경(POSIX 밖, 읽기 전용 디렉터리)에서는 잠그지 않고 읽는다. 그런
    곳에서는 압축도 잠금을 얻지 못해 돌지 않는다.
    """
    try:
        handle = _try_lock(directory, exclusive=False, blocking=True)
    except OSError:
        handle = None
    try:
        yield
    finally:
        if handle is not None:
            handle.close()


def _kind_of(name: str) -> tuple[str, int] | None:
    match = _COMPACTABLE_FILE.fullmatch(name)
    if match is None:
        return None
    return match.group("kind"), int(match.group("pid"))


def compact_dead_multiprocess_files(
    directory: str,
    *,
    is_dead: Callable[[int], bool] = _pid_is_dead,
    on_skip: Callable[[str], None] | None = None,
) -> int:
    """죽은 프로세스의 합칠 수 있는 파일을 종류별 archive 하나로 접고 접은 원본 수를 돌려준다.

    - 다른 프로세스가 압축 중이거나 읽는 중이면(잠금) 아무것도 하지 않고 0이다. 다음 scrape가 다시
      시도한다.
    - 깨진 원본·깨진 archive·읽을 수 없는 살아 있는 파일은 접지 않고 ``on_skip(이유)``를 부른다.
      깨진 원본은 scrape 쪽 기존 격리(죽은 writer의 깨진 파일 삭제)가 다룬다.
    - 합은 단조적이다(모듈 설명 "합의 단조성").
    - archive를 다 쓴 뒤(``os.replace``) 원본을 지운다. 압축하던 프로세스가 그 사이에 죽으면 그
      원본 값이 두 번 세어진다. 반대 순서는 값을 영구히 잃으므로 이 순서를 고른다.
    - 죽은 pid를 확인한 직후 새 프로세스가 같은 pid로 같은 파일을 열어 이어 쓰는 경우(pid 재사용)
      그 프로세스의 이후 증가분이 사라질 수 있다. pid 공간이 커서 받아들인다.
    """

    def skipped(reason: str) -> None:
        if on_skip is not None:
            with suppress(Exception):
                on_skip(reason)

    lock = _try_lock(directory, exclusive=True, blocking=False)
    if lock is None:
        return 0
    try:
        try:
            entries = list(os.scandir(directory))
        except OSError:
            return 0
        dead: dict[str, list[str]] = {}
        live: dict[str, list[str]] = {}
        for entry in entries:
            parsed = _kind_of(entry.name)
            if parsed is None:
                continue
            kind, pid = parsed
            if pid == ARCHIVE_PID:
                continue
            (dead if is_dead(pid) else live).setdefault(kind, []).append(entry.path)
        folded_total = 0
        for kind, paths in sorted(dead.items()):
            folded_total += _compact_kind(directory, kind, paths, live.get(kind, []), skipped)
        return folded_total
    finally:
        lock.close()


def _compact_kind(
    directory: str,
    kind: str,
    dead_paths: list[str],
    live_paths: list[str],
    skipped: Callable[[str], None],
) -> int:
    most_recent = kind == "gauge_mostrecent"
    archive_path = os.path.join(directory, f"{kind}_{ARCHIVE_PID}.db")
    has_archive = os.path.exists(archive_path)
    sources: list[list[tuple[str, float, float]]] = []
    if has_archive:
        try:
            sources.append(_read_values(archive_path))
        except _MALFORMED:
            # archive가 깨졌으면 이 종류는 접지 않는다(값을 잃지 않는다).
            skipped(SKIP_MALFORMED_ARCHIVE)
            return 0
    folded: list[str] = []
    for path in sorted(dead_paths):
        try:
            values = _read_values(path)
        except FileNotFoundError:
            continue
        except _MALFORMED:
            skipped(SKIP_MALFORMED_FILE)
            continue
        sources.append(values)
        folded.append(path)
    if not folded:
        return 0
    merged: dict[str, tuple[float, float]] = {}
    if most_recent:
        for values in sources:
            for key, value, timestamp in values:
                previous = merged.get(key)
                if previous is None or timestamp >= previous[1]:
                    merged[key] = (value, timestamp)
    else:
        live_terms: dict[str, list[float]] = {}
        for path in live_paths:
            try:
                live_values = _read_values(path)
            except FileNotFoundError:
                continue
            except _MALFORMED:
                # 단조성 여유를 계산할 수 없으면 이 종류는 이번에 접지 않는다.
                skipped(SKIP_UNREADABLE_LIVE_FILE)
                return 0
            for key, value, _ in live_values:
                live_terms.setdefault(key, []).append(value)
        terms: dict[str, list[float]] = {}
        stamps: dict[str, float] = {}
        for values in sources:
            for key, value, timestamp in values:
                terms.setdefault(key, []).append(value)
                stamps[key] = max(stamps.get(key, timestamp), timestamp)
        live_count = len(live_paths)
        for key, key_terms in terms.items():
            merged[key] = (
                _summed_archive_value(
                    key_terms,
                    terms_before=len(key_terms) + live_count,
                    terms_after=1 + live_count,
                    live_values=live_terms.get(key, []),
                ),
                stamps[key],
            )
    _write_archive(archive_path, merged)
    for path in folded:
        with suppress(FileNotFoundError):
            os.unlink(path)
    return len(folded)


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
    os.replace(temp, path)


class _RestrictedView:
    def __init__(self, source: SingleFlightRegistry, names: Iterable[str]) -> None:
        self._source = source
        self._names = set(names)

    def collect(self) -> Iterator[Any]:
        for family in self._source.collect():
            restricted = family._restricted_metric(self._names)
            if restricted:
                yield restricted


class SingleFlightTimeout(TimeoutError):
    """첫 수집이 끝나기 전에 기다림 상한을 넘겼다.

    scrape는 실패(5xx)해야 한다 — 빈 200은 target이 살아 있는데 series가 사라진 것처럼 보인다.
    """


class SingleFlightRegistry:
    """``registry.collect()``를 한 번에 하나만 실행하고 결과를 잠시 재사용하는 scrape용 registry.

    ``generate_latest``·``start_http_server``는 ``collect()``(와 ``name[]`` 질의의
    ``restricted_registry``)만 부르므로 ``CollectorRegistry`` 자리에 그대로 넘긴다.

    - 결과가 ``max_age_seconds``보다 새것이면 그대로 돌려준다(겹친 scrape·여러 scraper).
    - 오래됐으면 한 thread만 새로 수집한다. 나머지는 ``wait_seconds``까지 기다렸다가 그 결과를
      받고, 그때까지 끝나지 않으면 직전 결과를 받는다. 직전 결과도 없으면(첫 수집 중)
      :class:`SingleFlightTimeout`으로 그 scrape를 실패시킨다. 기다리는 thread는 계산하지 않는다.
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

    @property
    def source(self) -> Any:
        return self._registry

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
            if cached is None:
                raise SingleFlightTimeout("metrics collection is still running")
            return iter(cached[1])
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


__all__ = [
    "ARCHIVE_PID",
    "LOCK_FILE",
    "SKIP_MALFORMED_ARCHIVE",
    "SKIP_MALFORMED_FILE",
    "SKIP_UNREADABLE_LIVE_FILE",
    "SingleFlightRegistry",
    "SingleFlightTimeout",
    "compact_dead_multiprocess_files",
    "multiprocess_read_lock",
    "valid_metric_key",
]
