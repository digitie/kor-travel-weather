"""HTTP·수집 프로세스가 내는 지표와 API 전용 scrape 조각을 실제 선택자와 대조한다."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from kortravelcommon.provider_keys.metrics import provider_keys_exposition
from kortravelcommon.sync_freshness import SyncFreshness
from kortravelcommon.testing.prometheus import (
    assert_counter_preinitialized,
    assert_rules_metrics_exposed,
)

from kortravelweather import metrics
from kortravelweather.export_location_times import LocationCounts
from kortravelweather.sync_catalog import SCHEDULED_DATASETS


def test_prometheus_selectors_match_rendered_samples() -> None:
    now = datetime(2026, 1, 5, tzinfo=UTC)
    start = now - timedelta(hours=1)
    pair = SCHEDULED_DATASETS[0]
    key = (pair.provider, pair.dataset)
    skipped = SyncFreshness(*key, None, now, start, "credential_missing")
    metrics.initialize_schema_drift([key])
    metrics.initialize_sync_values_skipped(pair.provider, [pair.dataset])
    metrics.observe_http_request(method="GET", route="/health", status_code=200, duration_seconds=0)
    metrics.observe_provider_request(*key, outcome="success", duration_seconds=0)
    rendered = metrics.metrics_payload()
    # 전역 registry의 누적값은 시험 순서에 따라 다르다. 초기 0은 별도 worker 시험이 담당한다.
    assert_counter_preinitialized(
        rendered, "ktw_provider_schema_drift_total",
        {"provider": [pair.provider], "dataset": [pair.dataset]}, expect_zero=False,
    )
    assert_counter_preinitialized(
        rendered, "ktw_sync_values_skipped_total",
        {
            "provider": [pair.provider],
            "dataset": [pair.dataset],
            "reason": ["invalid", "missing", "other"],
        },
        expect_zero=False,
    )
    extra = (
        metrics.forward_partition_days_exposition(4)
        + metrics.oldest_partition_age_exposition(7)
        + metrics.sync_failing_exposition([(*key, "failed", "[upstream_blocked] private-detail")])
        + metrics.sync_freshness_exposition(
            [pair], [skipped], now=now, window_start=start, observed_since=start
        )
        + metrics.collection_locations_exposition(
            {key: LocationCounts(2, 1, 0, received=1)}, {key: now},
        )
        + provider_keys_exposition("ktw", SimpleNamespace(blocked=dict, read_failed=False))
    )
    assert b'cause="upstream_blocked"' in extra
    assert b'reason="credential_missing"' in extra
    assert b"private-detail" not in extra
    assert b"ktw_sync_state_pairs" not in rendered
    rules = Path(__file__).resolve().parents[1] / "deploy/prometheus/alerts.yml"
    assert_rules_metrics_exposed(rules, rendered + extra)
