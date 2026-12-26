"""지점 수 표본 하나를 경보 지표(``/metrics``)와 데이터셋 신선도 화면이 함께 쓴다.

둘이 따로 세면 같은 때에도 수가 다를 수 있고 같은 조회를 두 번 한다. 화면은 표본을 센 시각을 함께
보인다.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic
from typing import Literal

from starlette.concurrency import run_in_threadpool

from kortravelweather.export_location_times import LocationCounts
from kortravelweather.metrics import observe_metric_error

logger = logging.getLogger(__name__)

Pair = tuple[str, str]
Counts = Mapping[Pair, LocationCounts]

#: 경보 지표가 표본을 다시 세는 간격. 몇 분 단위로만 바뀌므로 scrape마다 DB를 읽지 않는다.
SAMPLE_SECONDS = 60
#: 화면이 그대로 쓰는 가장 오래된 표본. scrape가 이어지면 표본은 이보다 늘 새것이다. scrape가 멈춰
#: 이보다 오래되면 화면이 직접 센다.
SCREEN_SECONDS = 180


@dataclass(frozen=True, slots=True)
class LocationSample:
    """``ok``일 때만 ``counts``가 있다. ``counted_at``은 마지막으로 세는 데 성공한 때다."""

    status: Literal["ok", "counting", "unknown"]
    counts: Counts | None = None
    counted_at: datetime | None = None


class LocationSampler:
    """지점 수를 세고 마지막 결과를 프로세스에 하나 둔다. 겹친 요청은 한 번만 센다."""

    def __init__(self, read: Callable[[Sequence[Pair]], Counts], pairs: Sequence[Pair]) -> None:
        self._read = read
        self._pairs = list(pairs)
        self._last: LocationSample | None = None
        self._ended = 0.0
        self._task: asyncio.Task[LocationSample] | None = None

    async def fresh(self, *, force: bool = False) -> LocationSample:
        """``SAMPLE_SECONDS``보다 오래됐거나 ``force``면 다시 세고 기다린다.

        실패도 같은 간격 동안 그대로 준다. DB가 느린 동안 되풀이해 읽지 않는다.
        """
        if not force and self._last is not None and self._age() <= SAMPLE_SECONDS:
            return self._last
        # 기다리던 요청이 끊겨도 세던 것은 끝내 다음 요청이 쓴다.
        return await asyncio.shield(self._count())

    def screen(self) -> LocationSample:
        """기다리지 않고 지금 표본을 준다. 없거나 오래됐으면 세기 시작하고 ``counting``이다.

        마지막 세기가 실패했으면 앞의 수를 이어 보이지 않고 ``unknown``이다. 경보 지표도 그때는
        표본을 내지 않는다.
        """
        last = self._last
        limit = SCREEN_SECONDS if last is not None and last.status == "ok" else SAMPLE_SECONDS
        if last is not None and self._age() <= limit:
            return last
        self._count()
        return LocationSample("counting", counted_at=last.counted_at if last else None)

    def _age(self) -> float:
        return monotonic() - self._ended

    def _count(self) -> asyncio.Task[LocationSample]:
        task = self._task
        if task is None or task.done() or task.get_loop() is not asyncio.get_running_loop():
            self._task = task = asyncio.create_task(self._sample(), name="weather-location-counts")
        return task

    async def _sample(self) -> LocationSample:
        counted_at = datetime.now(UTC)
        try:
            counts = await run_in_threadpool(self._read, self._pairs)
        except Exception:
            observe_metric_error("collection_locations")
            logger.warning("collection location count failed", exc_info=True)
            sample = LocationSample(
                "unknown", counted_at=self._last.counted_at if self._last else None,
            )
        else:
            sample = LocationSample("ok", counts, counted_at)
        self._last, self._ended = sample, monotonic()
        return sample
