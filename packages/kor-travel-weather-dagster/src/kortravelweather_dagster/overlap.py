"""An overlapping collector run whose predecessor is alive ends as a skip.

The schedules fire on the clock and a slow run can still be publishing when
its next tick comes.  ``start_sync_run`` then raises ``SyncRunAlreadyActive``
(the running row's heartbeat is inside the lease).  The live run is doing the
work, so the new one records why it did nothing and finishes SUCCESS: no
``weather_sync_runs`` row, no ``failed`` in the sync metrics, one count in
``ktw_sync_runs_overlap_skipped_total``.  A predecessor whose lease expired
raises a plain ``RuntimeError`` and still fails the run (2026-10-06 owner
decision, handoff 2c).

decorator·결과·로그 형식은 common ``kortravelcommon.dagster_overlap``이 소유한다(2026-12 이관,
원천은 이 모듈). 이 모듈은 겹침 예외(``SyncRunAlreadyActive``)·metadata·지표만 주입한다. 로그
문장은 common 형식(사전 한 줄)으로 바뀌었다.
"""


from __future__ import annotations

from collections.abc import Callable
from typing import Any, TypeVar

from dagster import AssetExecutionContext
from kortravelcommon import dagster_overlap
from kortravelcommon.dagster_overlap import OVERLAP_SKIP_REASON, has_overlap_skip

from kortravelweather.metrics import observe_sync_overlap_skipped
from kortravelweather.repository import SyncRunAlreadyActive

_F = TypeVar("_F", bound=Callable[..., Any])

__all__ = [
    "OVERLAP_SKIP_REASON",
    "has_overlap_skip",
    "log_overlap_skip",
    "overlap_skip_result",
    "skips_live_overlap",
]


def _describe(overlap: SyncRunAlreadyActive) -> dict[str, Any]:
    return {
        "provider": overlap.provider,
        "dataset_key": overlap.dataset_key,
        "active_run_id": overlap.active_run_id,
        "active_heartbeat_at": (
            overlap.heartbeat_at.isoformat() if overlap.heartbeat_at else None
        ),
    }


def _observe(overlap: SyncRunAlreadyActive) -> None:
    observe_sync_overlap_skipped(overlap.provider, overlap.dataset_key)


def overlap_skip_result(overlap: SyncRunAlreadyActive) -> dict[str, Any]:
    """The skip's metadata, and its count in the overlap metric."""
    return dagster_overlap.overlap_skip_result(overlap, describe=_describe, on_skip=_observe)


def log_overlap_skip(context: AssetExecutionContext, result: dict[str, Any]) -> None:
    dagster_overlap.log_overlap_skip(context, result)


#: Turn ``SyncRunAlreadyActive`` from a collector asset into a recorded skip.
#: Applied to every collector asset at the asset boundary, so a new collector
#: cannot forget it (``tests/test_overlap_skip.py`` checks ``has_overlap_skip``).
skips_live_overlap: Callable[[_F], _F] = dagster_overlap.overlap_skip(
    SyncRunAlreadyActive, describe=_describe, on_skip=_observe,
)
