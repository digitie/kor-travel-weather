"""이벤트 루프 지연과 전체 가비지 수집 시간을 재고, 크게 멈추면 원인 단서를 한 줄 남긴다.

짧은 sleep이 예정보다 늦게 깨어난 만큼이 그동안 이벤트 루프가 다른 일을 못 한 시간이다. 같은
구간의 전체 가비지 수집 시간·프로세스 CPU·major page fault를 함께 남긴다. 그래서 멈춤이 계산(CPU)
때문인지, swap에서 되읽느라(major fault) 생겼는지, 서버 전체가 느렸는지(셋 다 작음) 가릴 수 있다.
"""

from __future__ import annotations

import asyncio
import gc
import logging
from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from time import perf_counter, process_time

from kortravelweather.metrics import observe_event_loop_lag, observe_full_gc

try:
    import resource
except ImportError:  # Windows 개발 환경에는 없다.
    resource = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 0.5
#: 이만큼 늦으면 WARNING 한 줄을 남긴다.
STALL_SECONDS = 1.0
_FULL_GENERATION = 2


def _major_faults() -> int:
    return 0 if resource is None else resource.getrusage(resource.RUSAGE_SELF).ru_majflt


class RuntimeWatch:
    def __init__(
        self,
        *,
        in_flight: Callable[[], int],
        interval: float = INTERVAL_SECONDS,
        stall_seconds: float = STALL_SECONDS,
    ) -> None:
        self.in_flight = in_flight
        self.interval = interval
        self.stall_seconds = stall_seconds
        self._gc_started: float | None = None
        self._gc_pauses: deque[float] = deque(maxlen=1024)

    def _on_gc(self, phase: str, info: dict[str, int]) -> None:
        # 수집은 어느 thread가 어떤 lock을 쥔 채로도 시작한다. 여기서 지표나 로그의 lock을 잡으면
        # 자기 자신을 기다릴 수 있으므로 시각만 적고 이벤트 루프가 나중에 옮긴다.
        if info["generation"] != _FULL_GENERATION:
            return
        if phase == "start":
            self._gc_started = perf_counter()
        elif self._gc_started is not None:
            self._gc_pauses.append(perf_counter() - self._gc_started)
            self._gc_started = None

    def _drain_gc(self) -> float:
        total = 0.0
        while self._gc_pauses:
            pause = self._gc_pauses.popleft()
            observe_full_gc(pause)
            total += pause
        return total

    async def _run(self) -> None:
        while True:
            started, cpu, faults = perf_counter(), process_time(), _major_faults()
            await asyncio.sleep(self.interval)
            lag = max(0.0, perf_counter() - started - self.interval)
            observe_event_loop_lag(lag)
            gc_seconds = self._drain_gc()
            if lag >= self.stall_seconds:
                due = datetime.now(UTC) - timedelta(seconds=lag)
                logger.warning(
                    "event_loop_stall start=%s lag_ms=%.0f gc_ms=%.0f cpu_ms=%.0f major_faults=%d "
                    "inflight=%d",
                    due.isoformat(timespec="milliseconds").replace("+00:00", "Z"), lag * 1000,
                    gc_seconds * 1000, (process_time() - cpu) * 1000,
                    _major_faults() - faults, self.in_flight(),
                )

    @asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        gc.callbacks.append(self._on_gc)
        task = asyncio.create_task(self._run(), name="weather-runtime-watch")
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            gc.callbacks.remove(self._on_gc)


__all__ = ["RuntimeWatch"]
