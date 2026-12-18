"""수집 정지·신선도 판정을 common ``sync_freshness``로 옮긴 뒤에도 출력이 같은지 본다.

oracle은 common 1.8.1로 옮기기 전 Weather ``sync_freshness.py``와 ``ops_query.datasets``의 상태
if 사슬 그대로다. 정지 임계·나이 기준 시각·건너뜀 이유·운영 콘솔 상태는 **같은 입력에 같은
출력**이어야 한다(Weather 표 전체 + 무작위 입력, 경계 시각을 자주 고른다).
"""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from typing import Literal

from kortravelcommon.sync_freshness import (
    FIRST_RUN_WINDOW_SECONDS,
    FreshnessInputs,
    SyncFreshness,
    freshness_state,
    last_alive_age_seconds,
    scheduled_datasets,
    skipping_reason,
    stalled_since,
)
from kortravelweather_api.ops_query import _OPS_STATES
from prometheus_client.utils import floatToGoString

from kortravelweather.metrics import sync_freshness_exposition
from kortravelweather.sync_catalog import FIRST_RUN_WINDOW_HOURS, SCHEDULED_DATASETS, SKIP_REASONS

NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
WINDOW_START = NOW - timedelta(hours=FIRST_RUN_WINDOW_HOURS)

# --- oracle: 옮기기 전 Weather 코드 그대로 ------------------------------------------------------


def old_threshold(interval: int) -> int:
    return max(3 * interval, 90 * 60)


def old_skipping_reason(row: SyncFreshness | None) -> str | None:
    if row is None or row.last_skipped_at is None:
        return None
    if row.run_after_skip_at is not None and row.run_after_skip_at > row.last_skipped_at:
        return None
    if row.last_alive_at is not None and row.last_alive_at >= row.last_skipped_at:
        return None
    return row.skip_reason if row.skip_reason in SKIP_REASONS else "other"


def old_stalled_since(
    row: SyncFreshness | None, *, window_start: datetime, observed_since: datetime
) -> datetime:
    if row is not None:
        alive = max(
            (moment for moment in (row.last_alive_at, row.last_skipped_at) if moment is not None),
            default=None,
        )
        if alive is not None and alive >= window_start:
            return alive
        if row.first_run_at is not None:
            return min(row.first_run_at, observed_since)
    return observed_since


def old_ops_state(
    *, skipped: bool, failed: bool, partial: bool, age: float | None, interval: int, sla: int
) -> Literal["fresh", "due", "stale", "failing", "unknown"]:
    if skipped:
        return "stale" if age is not None and age >= sla else "unknown"
    if failed and (age is None or age >= sla):
        return "failing"
    if age is None:
        return "unknown"
    if age >= sla:
        return "stale"
    if age >= interval or partial or failed:
        return "due"
    return "fresh"


# --- 시험 ------------------------------------------------------------------------------------


def test_every_weather_threshold_is_unchanged() -> None:
    assert FIRST_RUN_WINDOW_HOURS * 3600 == FIRST_RUN_WINDOW_SECONDS
    for entry in SCHEDULED_DATASETS:
        assert entry.stall_threshold_seconds == old_threshold(entry.interval_seconds), entry
        assert isinstance(entry.stall_threshold_seconds, int)


def _moment(rng: random.Random) -> datetime | None:
    if rng.random() < 0.25:
        return None
    return rng.choice([
        WINDOW_START, WINDOW_START - timedelta(seconds=1), WINDOW_START + timedelta(seconds=1),
        NOW, NOW - timedelta(seconds=rng.randint(0, 9 * 24 * 3600)),
    ])


def _rows(rng: random.Random, count: int) -> list[SyncFreshness]:
    rows = []
    for _ in range(count):
        entry = rng.choice(SCHEDULED_DATASETS)
        skipped = _moment(rng)
        rows.append(SyncFreshness(
            entry.provider, entry.dataset, _moment(rng), skipped, _moment(rng),
            rng.choice([None, *sorted(SKIP_REASONS), "other", "new thing"]),
            rng.choice([None, skipped, _moment(rng)]),
        ))
    return rows


def test_stall_and_skip_match_on_random_rows() -> None:
    rng = random.Random(391)
    for row in [None, *_rows(rng, 6000)]:
        observed = rng.choice([NOW, NOW - timedelta(hours=rng.randint(0, 300))])
        assert stalled_since(
            row, window_start=WINDOW_START, observed_since=observed
        ) == old_stalled_since(row, window_start=WINDOW_START, observed_since=observed)
        assert last_alive_age_seconds(
            row, now=NOW, window_start=WINDOW_START, observed_since=observed
        ) == max(0.0, (NOW - old_stalled_since(
            row, window_start=WINDOW_START, observed_since=observed
        )).total_seconds())
        assert skipping_reason(row, reasons=SKIP_REASONS) == old_skipping_reason(row)


def test_freshness_exposition_matches_the_old_computation() -> None:
    """exposition 전체(나이·임계·건너뜀 gauge)를 옛 계산으로 다시 만든 값과 비교한다."""
    rng = random.Random(1391)
    enabled = sorted({entry.provider for entry in SCHEDULED_DATASETS})
    scheduled = scheduled_datasets(SCHEDULED_DATASETS, enabled)
    assert scheduled == SCHEDULED_DATASETS
    for _ in range(40):
        rows = {(row.provider, row.dataset): row for row in _rows(rng, 30)}
        observed = NOW - timedelta(hours=rng.randint(0, 300))
        text = sync_freshness_exposition(
            scheduled, rows.values(), now=NOW, window_start=WINDOW_START, observed_since=observed
        ).decode()
        for entry in scheduled:
            row = rows.get((entry.provider, entry.dataset))
            since = old_stalled_since(row, window_start=WINDOW_START, observed_since=observed)
            age = max(0.0, (NOW - since).total_seconds())
            labels = f'dataset="{entry.dataset}",provider="{entry.provider}"'
            assert f"ktw_sync_last_success_age_seconds{{{labels}}} {floatToGoString(age)}" in text
            threshold = float(old_threshold(entry.interval_seconds))
            stall = floatToGoString(threshold)
            assert f"ktw_sync_stall_threshold_seconds{{{labels}}} {stall}" in text
            reason = old_skipping_reason(row)
            skip = f'{labels},reason="{reason or "none"}"'
            assert f"ktw_sync_skipped{{{skip}}} {1.0 if reason else 0.0!r}" in text


def test_ops_console_state_matches_the_old_chain() -> None:
    rng = random.Random(2391)
    for _ in range(20000):
        entry = rng.choice(SCHEDULED_DATASETS)
        interval, sla = entry.interval_seconds, entry.stall_threshold_seconds
        age = rng.choice([None, 0, interval, sla, interval - 1, sla - 1, -5,
                          rng.uniform(0, 3 * sla)])
        skipped, failed, partial = (rng.random() < 0.3 for _ in range(3))
        complete = None if age is None else NOW - timedelta(seconds=age)
        expected = old_ops_state(
            skipped=skipped, failed=failed, partial=partial, age=age, interval=interval, sla=sla
        )
        got = _OPS_STATES[freshness_state(
            FreshnessInputs(last_success_at=complete, failed=failed, partial=partial,
                            skipped=skipped),
            now=NOW, interval_seconds=interval, sla_seconds=sla,
        )]
        assert got == expected, (entry, age, skipped, failed, partial)
