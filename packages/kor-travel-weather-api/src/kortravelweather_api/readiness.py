"""``GET /readyz``: DB와 시작 warmup을 함께 보는 준비 확인.

``/ready``는 warmup만 보고 DB를 읽지 않는다. 로그인 없이 열리는 경로이므로 DB 점검은 한 번에
하나만 돌리고, 겹친 요청은 같은 결과를 기다린다.
"""

from __future__ import annotations

import asyncio
from typing import Literal

from anyio import CapacityLimiter, to_thread
from kortravelcommon.health import ProbeSuccess, bounded_probe
from kortravelcommon.web.warmup import WarmupState
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import text

from kortravelweather.repository import WeatherRepository

from .read_limits import public_read_deadline

#: 응답을 기다리는 상한과 문장 상한(초).
PROBE_SECONDS = 2.0


class ReadinessComponentOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Literal["db", "warmup"]
    status: Literal["ok", "running", "timeout", "error"]
    latency_ms: float | None = Field(ge=0, description="점검에 걸린 시간. 재지 않는 항목은 null")


class DependencyReadinessOut(BaseModel):
    """``GET /readyz`` 본문."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["ok", "degraded"]
    ready: bool = Field(description="모든 항목이 ok이면 true")
    components: list[ReadinessComponentOut]


class DependencyReadiness:
    def __init__(self, repository: WeatherRepository, warmup: WarmupState) -> None:
        self._repository = repository
        self._warmup = warmup
        self._limiter = CapacityLimiter(1)
        self._running: asyncio.Task[None] | None = None

    def _query(self) -> None:
        with public_read_deadline(PROBE_SECONDS), self._repository.engine.connect() as connection:
            connection.execute(text("SELECT 1"))

    async def _check(self) -> None:
        if self._running is None or self._running.done():
            self._running = asyncio.create_task(
                to_thread.run_sync(self._query, limiter=self._limiter), name="weather_api_readyz",
            )
            # 기다리던 요청이 모두 떠난 뒤 실패해도 "읽지 않은 예외" 경고를 남기지 않는다.
            self._running.add_done_callback(lambda task: task.cancelled() or task.exception())
        # 시간이 지나거나 요청이 끊겨도 돌고 있는 점검은 그대로 두고 다음 요청이 이어 기다린다.
        await asyncio.shield(self._running)

    async def read(self) -> DependencyReadinessOut:
        probe = await bounded_probe(
            self._check, timeout_seconds=PROBE_SECONDS,
        )
        if isinstance(probe, ProbeSuccess):
            db = "ok"
        else:
            db = "timeout" if "Timeout" in probe.error_type else "error"
        components = [
            ReadinessComponentOut(name="db", status=db, latency_ms=probe.latency_ms),
            ReadinessComponentOut(
                name="warmup", status="ok" if self._warmup.ready else "running", latency_ms=None,
            ),
        ]
        ready = all(component.status == "ok" for component in components)
        return DependencyReadinessOut(
            status="ok" if ready else "degraded", ready=ready, components=components,
        )
