"""원천마다 미리 세어 둔 지점 수. 경보 지표(``/metrics``)와 데이터셋 신선도 화면이 함께 읽는다.

둘 다 세는 일을 기다리지 않는다. 원천 하나씩 차례로 세므로, 하나가 느리거나 실패해도 나머지는 새
값을 얻고 실패한 원천은 마지막 값과 그 값을 센 때를 그대로 둔다. 오래된 값인지는 센 때로 가린다.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Literal

from starlette.concurrency import run_in_threadpool

from kortravelweather.export_location_times import UNLOCATED_DATASETS, LocationCounts
from kortravelweather.metrics import observe_metric_error

logger = logging.getLogger(__name__)

Pair = tuple[str, str]
Counts = Mapping[Pair, LocationCounts]

#: 센 원천을 다시 세기까지. 가장 잦은 수집이 몇 분 간격이고 경보는 한 시간을 지켜본다.
SAMPLE_SECONDS = 300
#: 세지 못한 원천을 다시 시도하기까지. DB가 느린 동안 scrape마다 되풀이하지 않는다.
RETRY_SECONDS = 60
#: 잇달아 이만큼 세지 못하면 DB가 바쁜 것으로 보고 ``RETRY_SECONDS`` 동안 아무것도 세지 않는다.
#: 원천마다 시간 상한을 다 쓰며 바쁜 DB에 짐을 더하지 않는다. 남은 원천부터 이어서 센다.
MAX_CONSECUTIVE_FAILURES = 3
#: 이보다 오래된 수는 지금 상태로 보지 않는다. 화면은 "모름"이고 경보
#: ``KorTravelWeatherLocationsUnknown``이 같은 값을 쓴다(시험이 대조한다).
STALE_SECONDS = 900
#: "새로고침"이 기다리는 시간. 넘으면 그때까지 센 것을 주고 나머지는 뒤에서 마저 센다.
REFRESH_WAIT_SECONDS = 5.0


@dataclass(frozen=True, slots=True)
class LocationSample:
    """원천마다 마지막으로 센 수와 그때. 센 적이 없는 원천은 둘 다에 없다."""

    pairs: tuple[Pair, ...]
    counts: Counts
    counted: Mapping[Pair, datetime]
    #: 센 적이 없고 마지막 시도가 실패한 원천.
    failed: frozenset[Pair]

    def status(self, pair: Pair) -> Literal["ok", "counting", "unknown"]:
        at = self.counted.get(pair)
        if at is not None:
            fresh = datetime.now(UTC) - at <= timedelta(seconds=STALE_SECONDS)
            return "ok" if fresh else "unknown"
        return "unknown" if pair in self.failed else "counting"

    @property
    def counted_at(self) -> datetime | None:
        """화면에 보이는 수 가운데 가장 먼저 센 때. 보이는 수가 없으면 마지막으로 센 때다."""
        shown = [at for pair, at in self.counted.items() if self.status(pair) == "ok"]
        return min(shown) if shown else max(self.counted.values(), default=None)


class LocationSampler:
    """읽을 때가 된 원천을 뒤에서 하나씩 센다. 한 번에 하나만 세고 겹친 요청은 합친다."""

    def __init__(self, read: Callable[[Sequence[Pair]], Counts], pairs: Sequence[Pair]) -> None:
        self._read = read
        self._pairs = tuple(pair for pair in pairs if pair[1] not in UNLOCATED_DATASETS)
        self._counts: dict[Pair, LocationCounts] = {}
        self._counted: dict[Pair, datetime] = {}
        self._failed: set[Pair] = set()
        self._due: dict[Pair, float] = {}
        self._paused_until = 0.0
        # 셀 차례를 기다리는 원천(넣은 순서)과 지금 세는 원천.
        self._waiting: dict[Pair, None] = {}
        self._current: Pair | None = None
        self._task: asyncio.Task[None] | None = None

    def latest(self) -> LocationSample:
        """기다리지 않고 마지막 값을 준다. 셀 때가 된 원천이 있으면 뒤에서 세기 시작한다."""
        now = monotonic()
        self._start([pair for pair in self._pairs if self._due.get(pair, now) <= now])
        return LocationSample(
            self._pairs, dict(self._counts), dict(self._counted),
            frozenset(self._failed - self._counted.keys()),
        )

    async def refresh(self) -> LocationSample:
        """모두 다시 세고 ``REFRESH_WAIT_SECONDS``까지 기다린다. 요청이 끊겨도 마저 센다.

        쉬는 동안에는 기다리지 않고 마지막 값을 준다.
        """
        task = self._start(self._pairs)
        if task is not None:
            await asyncio.wait({task}, timeout=REFRESH_WAIT_SECONDS)
        return self.latest()

    def _start(self, pairs: Sequence[Pair]) -> asyncio.Task[None] | None:
        task = self._task
        if task is None or task.done() or task.get_loop() is not asyncio.get_running_loop():
            self._current = task = None
        self._waiting |= {pair: None for pair in pairs if pair != self._current}
        if task is None and self._waiting and monotonic() >= self._paused_until:
            self._task = task = asyncio.create_task(self._run(), name="weather-location-counts")
        return task

    async def _run(self) -> None:
        failures = 0
        while self._waiting and failures < MAX_CONSECUTIVE_FAILURES:
            pair = self._current = next(iter(self._waiting))
            del self._waiting[pair]
            failures = 0 if await self._count(pair) else failures + 1
            self._current = None
        if failures >= MAX_CONSECUTIVE_FAILURES:
            self._paused_until = monotonic() + RETRY_SECONDS

    async def _count(self, pair: Pair) -> bool:
        counted_at = datetime.now(UTC)
        try:
            found = (await run_in_threadpool(self._read, [pair])).get(pair)
        except Exception:
            observe_metric_error("collection_locations")
            logger.warning(
                "collection location count failed provider=%s dataset=%s", *pair, exc_info=True,
            )
            self._failed.add(pair)
            self._due[pair] = monotonic() + RETRY_SECONDS
            return False
        # 승인이 하나도 없는 원천은 센 때만 남는다.
        self._counts.pop(pair, None)
        if found is not None:
            self._counts[pair] = found
        self._counted[pair] = counted_at
        self._failed.discard(pair)
        self._due[pair] = monotonic() + SAMPLE_SECONDS
        return True
