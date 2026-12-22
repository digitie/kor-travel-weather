"""API 프로세스의 객체 메모리 관리: 기동 객체의 GC 제외와 쉬는 동안의 export 캐시 반환.

CPython의 전체(세대 2) 가비지 수집은 살아 있는 컨테이너 객체와 그 참조 대상을 모두 읽고, 그동안
GIL을 놓지 않아 이벤트 루프와 모든 worker thread가 함께 멈춘다. 메모리에 있으면 수백 ms지만,
odroid에서는 오래 안 쓴 heap이 swap으로 밀려 있어 전체 수집 한 번이 3만 번 넘는 major fault를
내며 5~10초 넘게 API를 세웠다(2026-12-19~22, 요청이 거의 없는 시간에도 발생).

그래서 전체 수집이 읽을 객체를 줄인다.

- 기동 때 만든 객체(module·route·pydantic schema)는 끝까지 살아 있으므로 ``gc.freeze``로 뺀다.
- export 캐시는 요청이 와야 만료 항목을 지웠다. 이제 주기로 만료 항목을 지우고, 마지막 export에서
  :data:`EXPORT_IDLE_SECONDS`가 지나면 복호 artifact·해석한 plan도 놓아준다. 둘 다 DB에서 다시
  만들 수 있는 값이라 다음 export의 첫 요청만 그만큼 더 읽는다.
"""

from __future__ import annotations

import asyncio
import ctypes
import gc
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from time import monotonic
from typing import Protocol

from kortravelweather.export_database_artifacts import release_decoded_artifacts
from kortravelweather.export_inventory_selection import release_remembered_descriptors

logger = logging.getLogger(__name__)

#: 마지막 export 뒤 복호 artifact·plan을 놓아주기까지(초). Map은 한 시간에 두 번, 약 15분 간격으로
#: 이어서 읽는다. 그 사이는 유지하고 나머지 시간에는 비운다.
EXPORT_IDLE_SECONDS = 20 * 60.0
SWEEP_INTERVAL_SECONDS = 30.0


class ExpiringCache(Protocol):
    def drop_expired(self) -> int: ...


_startup_frozen = False


def freeze_startup_objects() -> None:
    """지금 살아 있는 객체를 이후 가비지 수집 대상에서 뺀다. 프로세스마다 한 번만 한다.

    참조가 끊기면 평소처럼 바로 해제된다. 빠지는 것은 순환 참조 검사뿐이다.
    """
    global _startup_frozen
    if _startup_frozen:
        return
    _startup_frozen = True
    gc.collect()
    gc.freeze()


def _return_free_memory() -> None:
    # 비운 heap page를 OS에 돌려준다. 남겨 두면 빈 page도 swap을 차지하고, 다시 쓸 때 되읽는다.
    # glibc에만 있는 함수라 없으면 넘어간다.
    with suppress(OSError, AttributeError):
        ctypes.CDLL(None).malloc_trim(0)


class ExportMemory:
    """export 요청 활동을 세고, 쉬는 동안 export 캐시를 놓아준다."""

    def __init__(
        self,
        caches: Sequence[ExpiringCache],
        *,
        clock: Callable[[], float] = monotonic,
        idle_seconds: float = EXPORT_IDLE_SECONDS,
    ) -> None:
        self.caches = tuple(caches)
        self.clock = clock
        self.idle_seconds = idle_seconds
        self.active = 0
        #: 마지막 export가 끝난 시각. 놓아준 뒤와 첫 export 전에는 None이다.
        self.last_used: float | None = None

    @contextmanager
    def using(self) -> Iterator[None]:
        """export 요청 하나. 이벤트 루프에서만 부른다."""
        self.active += 1
        try:
            yield
        finally:
            self.active -= 1
            self.last_used = self.clock()

    def take_idle(self) -> bool:
        """마지막 export에서 충분히 쉬었으면 한 번만 참이다. 이벤트 루프에서만 부른다."""
        if (self.active or self.last_used is None
                or self.clock() - self.last_used < self.idle_seconds):
            return False
        self.last_used = None
        return True

    def release(self, *, idle: bool) -> int:
        """만료 항목과, ``idle``이면 복호 artifact·plan까지 놓아준다. 놓은 항목 수를 준다."""
        released = sum(cache.drop_expired() for cache in self.caches)
        if idle:
            released += release_decoded_artifacts() + release_remembered_descriptors()
        if released:
            _return_free_memory()
        return released

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(SWEEP_INTERVAL_SECONDS)
            try:
                # 큰 객체 해제는 수백 ms가 걸릴 수 있어 worker thread에서 한다.
                await asyncio.to_thread(self.release, idle=self.take_idle())
            except Exception:
                logger.exception("weather_export_memory_sweep_failed")

    @asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        task = asyncio.create_task(self._run(), name="weather-export-memory")
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


__all__ = ["EXPORT_IDLE_SECONDS", "ExportMemory", "freeze_startup_objects"]
