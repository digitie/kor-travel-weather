"""수집 정지(collection stalled) 경보의 원천과 청정넷 형식 변경 경고 계수."""

from __future__ import annotations

import logging
import os
import threading
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from kortravelcommon.sync_freshness import (
    ScheduledDataset,
    SyncFreshness,
    SyncStateSnapshot,
    scheduled_datasets,
    skipping_reason,
    validate_stall_window,
)
from kortravelweather_api.app import create_app
from sqlalchemy import text

from kortravelweather.metrics import (
    _KNOWN_DATASETS,
    _KNOWN_PROVIDERS,
    PROVIDER_SCHEMA_DRIFT,
    sync_freshness_exposition,
)
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings
from kortravelweather.sync_catalog import (
    FIRST_RUN_WINDOW_HOURS,
    SCHEDULED_DATASETS,
    SKIP_REASONS,
)

TEST_DATABASE_URL = os.environ.get(
    "KOR_TRAVEL_WEATHER_TEST_DATABASE_URL",
    "postgresql+psycopg://weather:weather@127.0.0.1:15432/weather_test",
)
NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
WINDOW_START = NOW - timedelta(hours=FIRST_RUN_WINDOW_HOURS)


def _samples(exposition: bytes, metric: str) -> dict[tuple[str, str], float]:
    found: dict[tuple[str, str], float] = {}
    for line in exposition.decode().splitlines():
        if not line.startswith(metric + "{"):
            continue
        labels, value = line.rsplit(" ", 1)
        dataset = labels.split('dataset="', 1)[1].split('"', 1)[0]
        provider = labels.split('provider="', 1)[1].split('"', 1)[0]
        found[(provider, dataset)] = float(value)
    return found


def _row(
    provider: str,
    dataset: str,
    alive: datetime | None = None,
    skipped: datetime | None = None,
    first: datetime | None = None,
    reason: str | None = None,
    run_after_skip: datetime | None = None,
) -> SyncFreshness:
    return SyncFreshness(provider, dataset, alive, skipped, first, reason, run_after_skip)


# --- 표 ---------------------------------------------------------------------------------------


def test_thresholds_are_three_intervals_with_a_ninety_minute_floor() -> None:
    by_pair = {(entry.provider, entry.dataset): entry for entry in SCHEDULED_DATASETS}
    assert len(by_pair) == len(SCHEDULED_DATASETS), "한 pair가 두 번 있다"
    nowcast = by_pair[("python-kma-api", "kma_ultra_short_nowcast")]
    assert nowcast.stall_threshold_seconds == 3 * 3600
    assert by_pair[("weatherapi", "weatherapi_current")].stall_threshold_seconds == 9 * 3600
    assert by_pair[("python-krforest-api", "krforest_dust")].stall_threshold_seconds == 36 * 3600
    assert by_pair[("python-kma-api", "kma_mid_forecast")].stall_threshold_seconds == 72 * 3600
    # 5분 주기는 15분이 아니라 하한 90분(daemon CPU 포화로 tick이 35~90분 빈다).
    assert by_pair[
        ("python-kma-api", "kma_regional_alert_events")
    ].stall_threshold_seconds == 5400


def test_the_window_outlasts_every_threshold() -> None:
    """창이 임계보다 짧으면 정지가 임계에 닿기 전에 "켠 시각" 기준으로 바뀐다."""
    longest = max(entry.stall_threshold_seconds for entry in SCHEDULED_DATASETS)
    assert longest < FIRST_RUN_WINDOW_HOURS * 3600
    validate_stall_window(SCHEDULED_DATASETS, window_seconds=FIRST_RUN_WINDOW_HOURS * 3600)


def test_every_scheduled_pair_has_a_real_metric_label() -> None:
    """``other``로 뭉개지면 경보가 어느 수집인지 말하지 못하고 pair끼리 합쳐진다."""
    for entry in SCHEDULED_DATASETS:
        assert entry.provider in _KNOWN_PROVIDERS
        assert entry.dataset in _KNOWN_DATASETS


def test_only_enabled_providers_are_watched() -> None:
    watched = scheduled_datasets(SCHEDULED_DATASETS, ["python-kma-api", "open_meteo"])
    assert {entry.provider for entry in watched} == {"python-kma-api", "open_meteo"}
    assert not scheduled_datasets(SCHEDULED_DATASETS, [])
    # 기본값에서 꺼진 휴게소(krex)는 켜지 않으면 보지 않는다.
    defaults = scheduled_datasets(
        SCHEDULED_DATASETS,
        WeatherSettings.model_fields["enabled_providers"].get_default(call_default_factory=True),
    )
    assert "krex_restarea_weather" not in {entry.dataset for entry in defaults}
    # schedule이 없는 외부 provider(기본 켜짐)는 표에 없다.
    assert "tomorrow_io_forecast" not in {entry.dataset for entry in defaults}


# --- exposition -------------------------------------------------------------------------------


def _ages(scheduled: tuple[ScheduledDataset, ...], rows: list[SyncFreshness]) -> dict[Any, float]:
    exposition = sync_freshness_exposition(
        scheduled, rows, now=NOW, window_start=WINDOW_START,
        observed_since=NOW - timedelta(hours=2),
    )
    return _samples(exposition, "ktw_sync_last_success_age_seconds")


def test_age_is_since_the_last_alive_start_or_skip_or_since_enable() -> None:
    scheduled = (
        ScheduledDataset("weatherapi", "weatherapi_current", 3 * 3600),
        ScheduledDataset("openweathermap", "openweathermap_current", 3 * 3600),
        ScheduledDataset("python-kma-api", "kma_regional_alert_events", 300),
        ScheduledDataset("python-krforest-api", "krforest_dust", 12 * 3600),
        ScheduledDataset("python-kma-api", "kma_mid_forecast", 24 * 3600),
        ScheduledDataset("python-kma-api", "kma_short_forecast", 3 * 3600),
    )
    rows = [
        # 사흘 전 살아 있던 run — 48시간 상태 창 밖이어도 나이가 이어진다.
        _row("weatherapi", "weatherapi_current", alive=NOW - timedelta(days=3)),
        # credential 없음: run은 없고 건너뜀만 — 건너뜀부터.
        _row("openweathermap", "openweathermap_current", skipped=NOW - timedelta(minutes=40)),
        # 살아 있던 적 없이 실패만, 첫 run이 API 시작보다 이르다 → 첫 run부터.
        _row("python-kma-api", "kma_regional_alert_events", first=NOW - timedelta(hours=5)),
        # run이 하나도 없다 → API 시작부터.
        _row("python-krforest-api", "krforest_dust"),
        # 첫 run이 API 시작보다 늦다 → API 시작부터(켠 시각에 더 가깝다).
        _row("python-kma-api", "kma_mid_forecast", first=NOW - timedelta(minutes=30)),
        # 오래된 건너뜀보다 최근 run 시작이 나중이면 그쪽.
        _row(
            "python-kma-api", "kma_short_forecast",
            alive=NOW - timedelta(hours=1), skipped=NOW - timedelta(hours=4),
        ),
    ]
    assert _ages(scheduled, rows) == {
        ("weatherapi", "weatherapi_current"): 3 * 86400.0,
        ("openweathermap", "openweathermap_current"): 2400.0,
        ("python-kma-api", "kma_regional_alert_events"): 5 * 3600.0,
        ("python-krforest-api", "krforest_dust"): 2 * 3600.0,
        ("python-kma-api", "kma_mid_forecast"): 2 * 3600.0,
        ("python-kma-api", "kma_short_forecast"): 3600.0,
    }


def test_a_re_enabled_provider_counts_from_enable_not_from_its_old_success() -> None:
    """몇 주 꺼졌다 다시 켠 provider: 창 밖의 옛 성공으로 세면 켜자마자 울린다."""
    scheduled = (ScheduledDataset("open_meteo", "open_meteo_current", 3 * 3600),)
    old = WINDOW_START - timedelta(days=14)
    # 창 안에 run이 없다 → API 시작부터.
    assert _ages(scheduled, [_row("open_meteo", "open_meteo_current", alive=old)]) == {
        ("open_meteo", "open_meteo_current"): 7200.0
    }
    # 다시 켠 뒤 실패만 이어진다 → 창 안 첫 run부터(API 시작보다 이르면).
    rows = [_row("open_meteo", "open_meteo_current", alive=old, first=NOW - timedelta(hours=10))]
    assert _ages(scheduled, rows) == {("open_meteo", "open_meteo_current"): 36000.0}


def test_thresholds_are_exported_with_the_ages() -> None:
    scheduled = (
        ScheduledDataset("python-kma-api", "kma_regional_alert_events", 300),
        ScheduledDataset("python-kma-api", "kma_mid_forecast", 24 * 3600),
    )
    exposition = sync_freshness_exposition(
        scheduled, [], now=NOW, window_start=WINDOW_START, observed_since=NOW
    )
    assert _samples(exposition, "ktw_sync_stall_threshold_seconds") == {
        ("python-kma-api", "kma_regional_alert_events"): 5400.0,
        ("python-kma-api", "kma_mid_forecast"): 259200.0,
    }


def test_no_watched_pairs_exports_no_series() -> None:
    exposition = sync_freshness_exposition(
        (), [], now=NOW, window_start=WINDOW_START, observed_since=NOW
    ).decode()
    assert "ktw_sync_last_success_age_seconds{" not in exposition
    assert "ktw_sync_stall_threshold_seconds{" not in exposition


def _skipped(exposition: bytes) -> dict[tuple[str, str, str], float]:
    found: dict[tuple[str, str, str], float] = {}
    for line in exposition.decode().splitlines():
        if not line.startswith("ktw_sync_skipped{"):
            continue
        labels, value = line.rsplit(" ", 1)
        def label(name: str, labels: str = labels) -> str:
            return labels.split(f'{name}="', 1)[1].split('"', 1)[0]
        found[(label("provider"), label("dataset"), label("reason"))] = float(value)
    return found


def test_skipping_reason_is_the_latest_sign_of_life() -> None:
    hour = timedelta(hours=1)
    assert skipping_reason(None, reasons=SKIP_REASONS) is None
    assert skipping_reason(_row("a", "b", alive=NOW), reasons=SKIP_REASONS) is None
    # 건너뜀만 있다(키 없음).
    assert skipping_reason(
        _row("a", "b", skipped=NOW, reason="credential_missing"),
        reasons=SKIP_REASONS,
    ) == "credential_missing"
    # 건너뜀이 살아 있는 run보다 나중이다(key를 잃었다).
    assert skipping_reason(
        _row("a", "b", alive=NOW - hour, skipped=NOW, reason="credential_missing"),
        reasons=SKIP_REASONS,
    ) == "credential_missing"
    # key를 돌려놓아 run이 건너뜀보다 나중이다.
    assert skipping_reason(
        _row("a", "b", alive=NOW, skipped=NOW - hour, reason="credential_missing"),
        reasons=SKIP_REASONS,
    ) is None
    # key를 넣었는데 틀려 실패만 이어진다: 건너뜀 뒤 run이 있으면 "credential 없음"이 아니다.
    assert skipping_reason(
        _row("a", "b", skipped=NOW - hour, reason="credential_missing", run_after_skip=NOW),
        reasons=SKIP_REASONS,
    ) is None
    # 모르는 이유는 label이 늘지 않게 other로.
    assert skipping_reason(
        _row("a", "b", skipped=NOW, reason="new thing"), reasons=SKIP_REASONS
    ) == "other"


def test_skipped_gauge_names_the_reason_or_none() -> None:
    scheduled = (
        ScheduledDataset("weatherapi", "weatherapi_current", 3 * 3600),
        ScheduledDataset("python-kma-api", "kma_mid_forecast", 24 * 3600),
        ScheduledDataset("open_meteo", "open_meteo_current", 3 * 3600),
    )
    rows = [
        _row("weatherapi", "weatherapi_current", skipped=NOW, reason="credential_missing"),
        _row("python-kma-api", "kma_mid_forecast", skipped=NOW, reason="mid_targets_missing"),
        _row("open_meteo", "open_meteo_current", alive=NOW),
    ]
    exposition = sync_freshness_exposition(
        scheduled, rows, now=NOW, window_start=WINDOW_START, observed_since=NOW
    )
    assert _skipped(exposition) == {
        ("weatherapi", "weatherapi_current", "credential_missing"): 1.0,
        ("python-kma-api", "kma_mid_forecast", "mid_targets_missing"): 1.0,
        ("open_meteo", "open_meteo_current", "none"): 0.0,
    }


def test_the_api_uses_the_window_of_the_read_not_a_recomputed_one() -> None:
    """조회와 다른 시각으로 창을 다시 계산하면 경계의 pair가 다르게 보인다."""
    alive = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    read_now = alive + timedelta(hours=FIRST_RUN_WINDOW_HOURS)  # 정확히 창 경계.

    def snapshot(_pairs: Any) -> SyncStateSnapshot:
        return SyncStateSnapshot(
            [], [_row("open_meteo", "open_meteo_current", alive=alive)],
            read_now, read_now - timedelta(hours=FIRST_RUN_WINDOW_HOURS),
        )

    client, token = _metrics_client(SimpleNamespace(sync_state_snapshot=snapshot), ["open_meteo"])
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {token}"})
    ages = _samples(scraped.content, "ktw_sync_last_success_age_seconds")
    # 경계 위(창 안)라 살아 있던 때부터 — 조회 시각 기준 정확히 창 길이.
    assert ages[("open_meteo", "open_meteo_current")] == FIRST_RUN_WINDOW_HOURS * 3600.0


# --- repository (PostgreSQL) ------------------------------------------------------------------


def _repository() -> WeatherRepository:
    repository = WeatherRepository(TEST_DATABASE_URL)
    repository.create_schema()
    with repository.engine.begin() as connection:
        connection.execute(text("TRUNCATE weather_sync_skips"))
    return repository


def _run(
    repository: WeatherRepository, provider: str, dataset: str, status: str, hours_ago: float,
    *, minutes: float = 1,
) -> str:
    run = repository.start_sync_run(provider=provider, dataset_key=dataset)
    repository.finish_sync_run(run.run_id, status=status, error=None)
    with repository.engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE weather_sync_runs SET started_at = now() - make_interval(secs => :s), "
                "finished_at = now() - make_interval(secs => :s) + make_interval(mins => :m) "
                "WHERE run_id = :run_id"
            ),
            {"s": hours_ago * 3600, "m": minutes, "run_id": run.run_id},
        )
    return run.run_id


def _hours_ago(moment: datetime | None) -> float:
    assert moment is not None
    return (datetime.now(UTC) - moment).total_seconds() / 3600


def test_snapshot_reads_alive_runs_skips_and_first_runs() -> None:
    repository = _repository()
    # 지역 원천: 닷새 전 성공 뒤 실패만(48시간 상태 창 밖으로 성공이 밀려났다).
    _run(repository, "python-krforest-api", "krforest_dust", "success", 120)
    _run(repository, "python-krforest-api", "krforest_dust", "success", 121)
    _run(repository, "python-krforest-api", "krforest_dust", "failed", 2)
    # partial도 살아 있다. 시작 시각을 쓴다(4시간 걸린 run이 여유를 먹지 않는다).
    _run(repository, "python-kma-api", "kma_short_forecast", "success", 9, minutes=10)
    _run(repository, "python-kma-api", "kma_short_forecast", "partial", 5, minutes=236)
    _run(repository, "python-kma-api", "kma_short_forecast", "failed", 1)
    # 살아 있던 적 없음: 실패 둘(창 안), 더 오래된 하나는 창 밖.
    _run(repository, "open_meteo", "open_meteo_current", "failed", 10)
    _run(repository, "open_meteo", "open_meteo_current", "cancelled", 3)
    _run(repository, "open_meteo", "open_meteo_current", "failed", FIRST_RUN_WINDOW_HOURS + 5)
    # 다른 dataset의 성공은 섞이지 않는다.
    _run(repository, "open_meteo", "open_meteo_forecast", "success", 1)
    # credential 없는 provider: run 없이 건너뜀만(두 번째가 덮어쓴다).
    repository.record_sync_skip("weatherapi", ["weatherapi_current"], "credential_missing")
    repository.record_sync_skip("weatherapi", ["weatherapi_current"], "credential_missing")

    pairs = [
        ("python-krforest-api", "krforest_dust"),
        ("python-kma-api", "kma_short_forecast"),
        ("open_meteo", "open_meteo_current"),
        ("weatherapi", "weatherapi_current"),
        ("openweathermap", "openweathermap_current"),
    ]
    read = repository.sync_state_snapshot(pairs)
    states, freshness = read.states, read.freshness
    assert read.window_start == read.now - timedelta(hours=FIRST_RUN_WINDOW_HOURS)
    by_pair = {(row.provider, row.dataset): row for row in freshness}
    assert set(by_pair) == set(pairs)
    dust = by_pair[("python-krforest-api", "krforest_dust")]
    assert abs(_hours_ago(dust.last_alive_at) - 120) < 0.05
    assert dust.first_run_at is None, "창 안에 살아 있던 때가 있으면 첫 run은 읽지 않는다"
    short = by_pair[("python-kma-api", "kma_short_forecast")]
    assert abs(_hours_ago(short.last_alive_at) - 5) < 0.05
    assert short.first_run_at is None
    never = by_pair[("open_meteo", "open_meteo_current")]
    assert never.last_alive_at is None
    assert abs(_hours_ago(never.first_run_at) - 10) < 0.05
    skipped = by_pair[("weatherapi", "weatherapi_current")]
    assert skipped.last_alive_at is None
    assert _hours_ago(skipped.last_skipped_at) < 0.05
    assert by_pair[("openweathermap", "openweathermap_current")] == SyncFreshness(
        "openweathermap", "openweathermap_current", None, None, None, None, None
    )
    # 상태 gauge 원천도 같은 호출에서 온다(48시간 창).
    assert ("python-krforest-api", "krforest_dust", "failed", None) in states
    assert repository.sync_state_snapshot([]).freshness == []
    assert skipped.skip_reason == "credential_missing"
    assert skipped.run_after_skip_at is None


def test_a_failing_run_after_a_skip_ends_the_skipping_state() -> None:
    """key를 잃어 건너뛰다가 틀린 key를 넣어 실패만 이어지는 경우(리뷰 #330)."""
    repository = _repository()
    repository.record_sync_skip("weatherapi", ["weatherapi_current"], "credential_missing")
    with repository.engine.begin() as connection:
        connection.execute(text(
            "UPDATE weather_sync_skips SET skipped_at = now() - interval '3 hours'"
        ))
    _run(repository, "weatherapi", "weatherapi_current", "failed", 1)
    _run(repository, "weatherapi", "weatherapi_current", "failed", 2)
    # 건너뜀 전의 run은 세지 않는다.
    _run(repository, "weatherapi", "weatherapi_forecast", "failed", 5)
    repository.record_sync_skip("weatherapi", ["weatherapi_forecast"], "credential_missing")
    read = repository.sync_state_snapshot(
        [("weatherapi", "weatherapi_current"), ("weatherapi", "weatherapi_forecast")]
    )
    by_pair = {(row.provider, row.dataset): row for row in read.freshness}
    current = by_pair[("weatherapi", "weatherapi_current")]
    assert abs(_hours_ago(current.run_after_skip_at) - 1) < 0.05
    assert skipping_reason(current, reasons=SKIP_REASONS) is None
    forecast = by_pair[("weatherapi", "weatherapi_forecast")]
    assert forecast.run_after_skip_at is None
    assert skipping_reason(forecast, reasons=SKIP_REASONS) == "credential_missing"


def test_snapshot_skips_the_first_run_scan_when_every_pair_is_alive() -> None:
    repository = _repository()
    _run(repository, "open_meteo", "open_meteo_current", "success", 1)
    statements: list[str] = []
    from sqlalchemy import event

    def record(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        statements.append(statement)

    event.listen(repository.engine, "before_cursor_execute", record)
    try:
        repository.sync_state_snapshot([("open_meteo", "open_meteo_current")])
    finally:
        event.remove(repository.engine, "before_cursor_execute", record)
    assert not [statement for statement in statements if "min(r.started_at)" in statement]
    timeouts = [statement for statement in statements if "statement_timeout" in statement]
    assert len(timeouts) == 2, "문장마다 남은 예산을 다시 건다"


def test_snapshot_shares_one_budget() -> None:
    """예산을 다 쓰면 다음 문장을 시작하지 않는다 — 두 조회가 5초씩 10초를 쓰지 않는다."""
    repository = _repository()
    with pytest.raises(TimeoutError):
        repository.sync_state_snapshot([("open_meteo", "open_meteo_current")], budget_seconds=0)


def test_the_alive_lookup_uses_its_partial_index() -> None:
    """scrape마다 도는 조회다 — pair마다 partial index 맨 앞 한 행만 읽어야 한다."""
    repository = _repository()
    with repository.engine.begin() as connection:
        connection.execute(text("SET LOCAL enable_seqscan = off"))
        plan = "\n".join(
            row[0]
            for row in connection.execute(
                text(
                    "EXPLAIN SELECT r.started_at FROM weather_sync_runs AS r "
                    "WHERE r.provider = 'weatherapi' AND r.dataset_key = 'weatherapi_current' "
                    "AND r.status IN ('success', 'partial') ORDER BY r.started_at DESC LIMIT 1"
                )
            )
        )
    assert "ix_weather_sync_runs_alive_started" in plan, plan
    assert "Sort" not in plan, plan


# --- API /metrics -----------------------------------------------------------------------------


def _metrics_client(repository: Any, providers: list[str]) -> tuple[TestClient, str]:
    metrics_token = "metrics-token-for-scrape-tests-5678"
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token="admin-token-for-metrics-tests-1234",
        metrics_token=metrics_token,
        enabled_providers=providers,
    )
    return TestClient(create_app(settings, repository=repository)), metrics_token


def test_metrics_exports_freshness_for_enabled_scheduled_pairs_only() -> None:
    asked: list[list[tuple[str, str]]] = []

    def snapshot(pairs: list[tuple[str, str]]) -> Any:
        asked.append(list(pairs))
        alive = datetime.now(UTC) - timedelta(hours=1)
        now = datetime.now(UTC)
        return SyncStateSnapshot(
            [], [_row("open_meteo", "open_meteo_current", alive=alive)],
            now, now - timedelta(hours=FIRST_RUN_WINDOW_HOURS),
        )

    client, token = _metrics_client(
        SimpleNamespace(sync_state_snapshot=snapshot), ["open_meteo", "tomorrow_io"]
    )
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {token}"})
    assert scraped.status_code == 200
    assert asked == [[("open_meteo", "open_meteo_current"), ("open_meteo", "open_meteo_forecast")]]
    ages = _samples(scraped.content, "ktw_sync_last_success_age_seconds")
    thresholds = _samples(scraped.content, "ktw_sync_stall_threshold_seconds")
    assert set(ages) == set(thresholds) == {
        ("open_meteo", "open_meteo_current"),
        ("open_meteo", "open_meteo_forecast"),
    }
    assert 3500 < ages[("open_meteo", "open_meteo_current")] < 3700
    assert "ktw_sync_state_pairs 0.0" in scraped.text


def test_a_failed_snapshot_drops_every_sync_sample() -> None:
    """조회가 실패하면 상태·나이 sample이 모두 빠져 SyncStateUnknown 하나가 잡는다."""

    def broken(_pairs: Any) -> Any:
        raise TimeoutError("sync state snapshot budget exhausted")

    client, token = _metrics_client(SimpleNamespace(sync_state_snapshot=broken), ["open_meteo"])
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {token}"})
    assert scraped.status_code == 200
    assert "ktw_sync_state_pairs " not in scraped.text
    assert "ktw_sync_last_success_age_seconds{" not in scraped.text


# --- Dagster 건너뜀 기록 -----------------------------------------------------------------------


def test_skip_recording_is_best_effort() -> None:
    from kortravelweather_dagster.definitions import _record_sync_skip

    warnings: list[str] = []
    context = SimpleNamespace(log=SimpleNamespace(warning=warnings.append))
    recorded: list[Any] = []
    _record_sync_skip(
        context, SimpleNamespace(record_sync_skip=lambda *a: recorded.append(a)),
        "weatherapi", ("weatherapi_current",), "credential_missing",
    )
    assert recorded == [("weatherapi", ("weatherapi_current",), "credential_missing")]

    def broken(*_: Any) -> None:
        raise RuntimeError("db down")

    _record_sync_skip(
        context, SimpleNamespace(record_sync_skip=broken), "weatherapi", ("x",), "r"
    )
    assert warnings and "RuntimeError" in warnings[0]
    # repository double without the method: nothing happens.
    _record_sync_skip(context, object(), "weatherapi", ("x",), "r")


# --- 청정넷 형식 변경 경고 → metric -------------------------------------------------------------


def _drift_count() -> float:
    return PROVIDER_SCHEMA_DRIFT.labels(
        provider="python-krforest-api", dataset="krforest_dust"
    )._value.get()


def test_library_dust_drift_warnings_are_counted() -> None:
    """라이브러리 warn 모드 형식 변경(측정값 key 하나가 모든 행에서 사라짐)을 counter로 옮긴다.

    실제 python-krforest-api 검사 함수와 표를 써서 메시지 머리가 바뀌면 이 시험이 실패한다.
    """
    from krforest._drift import check_schema_drift
    from krforest.parser import RESPONSE_SCHEMAS

    from kortravelweather.providers.krforest_dust import counting_dust_schema_drift

    schema = RESPONSE_SCHEMAS["forest_dust_measurements"]
    keys = [spec.aliases[0] for name, spec in schema.items() if name != "pm01"]
    before = _drift_count()
    with counting_dust_schema_drift() as counter:
        check_schema_drift("forest_dust_measurements", [keys, keys, keys], schema, mode="warn")
        # 산악기상(같은 logger)은 세지 않는다.
        logging.getLogger("krforest").warning(
            "krforest mountain_weather schema drift: no key for declared fields (x) "
            "in any of 3 rows"
        )
        # 형식 변경이 아닌 경고도 세지 않는다.
        logging.getLogger("krforest").warning(
            "krforest forest_dust_measurements envelope: totalCount=3 but page 2 has no items"
        )
    assert counter.count == 1
    assert _drift_count() == before + 1
    # 끝나면 handler를 뗀다.
    check_schema_drift("forest_dust_measurements", [keys, keys, keys], schema, mode="warn")
    assert _drift_count() == before + 1


@pytest.mark.parametrize("state", ["disabled", "error_level"])
def test_dust_drift_is_counted_even_when_logging_config_silenced_krforest(state: str) -> None:
    """``fileConfig``/``dictConfig``가 기존 logger를 꺼도(전체 시험에서 실제로 그랬다) 센다.

    꺼 두었던 출력은 상위로 전파하지 않고, 끝나면 원래 상태로 돌아간다.
    """
    from krforest._drift import check_schema_drift
    from krforest.parser import RESPONSE_SCHEMAS

    from kortravelweather.providers.krforest_dust import counting_dust_schema_drift

    schema = RESPONSE_SCHEMAS["forest_dust_measurements"]
    keys = [spec.aliases[0] for name, spec in schema.items() if name != "pm01"]
    logger = logging.getLogger("krforest")
    saved = (logger.disabled, logger.level, logger.propagate)
    if state == "disabled":
        logger.disabled = True
    else:
        logger.setLevel(logging.ERROR)
    seen: list[logging.LogRecord] = []

    class _Root(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record)

    root_handler = _Root()
    logging.getLogger().addHandler(root_handler)
    try:
        before = _drift_count()
        with counting_dust_schema_drift() as counter:
            check_schema_drift("forest_dust_measurements", [keys, keys, keys], schema, mode="warn")
        assert counter.count == 1
        assert _drift_count() == before + 1
        assert not [record for record in seen if record.name == "krforest"]
        expected = (
            (True, saved[1], saved[2])
            if state == "disabled"
            else (saved[0], logging.ERROR, saved[2])
        )
        assert (logger.disabled, logger.level, logger.propagate) == expected
    finally:
        logging.getLogger().removeHandler(root_handler)
        logger.disabled, logger.propagate = saved[0], saved[2]
        logger.setLevel(saved[1])


class _DriftingDustClient:
    """측정 page에서 라이브러리 형식 검사를 그대로 돌린다(pm01 key가 모든 행에서 빠진 응답)."""

    def __init__(self, rows: list[Any], stations: list[Any]) -> None:
        self._rows = rows
        self._stations = stations
        self.safety = self

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def dust_stations(self, *, page_no: int = 1, num_of_rows: int = 10) -> Any:
        return SimpleNamespace(items=tuple(self._stations), has_next_page=False)

    async def dust_measurements(self, *, page_no: int = 1, num_of_rows: int = 10, **_: Any) -> Any:
        from krforest._drift import check_schema_drift
        from krforest.parser import RESPONSE_SCHEMAS

        schema = RESPONSE_SCHEMAS["forest_dust_measurements"]
        keys = [spec.aliases[0] for name, spec in schema.items() if name != "pm01"]
        # 첫 1행 탐색 page는 값 key를 보지 않는다(라이브러리 MIN_ROWS_FOR_VALUE_KEYS).
        returned = self._rows[(page_no - 1) * num_of_rows : page_no * num_of_rows]
        check_schema_drift(
            "forest_dust_measurements", [keys] * len(returned), schema, mode="warn"
        )
        return SimpleNamespace(
            items=tuple(returned), total_count=len(self._rows), has_next_page=False
        )


def test_a_dust_fetch_with_a_vanished_value_key_succeeds_and_counts_the_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from kortravelweather.providers import krforest_dust

    now = datetime(2026, 9, 10, 12, 40, tzinfo=UTC)
    rows = [
        SimpleNamespace(station_code="0011", observed_at=now - timedelta(minutes=10 * i))
        for i in range(3)
    ]
    station = SimpleNamespace(station_code="0011")
    monkeypatch.setattr(
        krforest_dust, "ForestClient", lambda **_: _DriftingDustClient(rows, [station])
    )
    before = _drift_count()
    stations, recent = krforest_dust.fetch_dust(
        api_key="k", hours=3, max_records=60, page_size=20, now=now
    )
    assert stations and recent, "warn 모드라 run은 성공한다"
    assert _drift_count() == before + 1


def test_raise_mode_errors_are_not_counted_twice() -> None:
    """raise 모드는 ERROR를 남기고 예외를 낸다 — 그 실패는 run 실패 경로가 센다."""
    from kortravelweather.providers.krforest_dust import counting_dust_schema_drift

    before = _drift_count()
    with counting_dust_schema_drift() as counter:
        logging.getLogger("krforest").error(
            "krforest forest_dust_measurements schema drift: no key for declared fields (x) "
            "in any of 3 rows"
        )
    assert counter.count == 0
    assert _drift_count() == before


def test_overlapping_dust_fetches_count_each_warning_once() -> None:
    from kortravelweather.providers.krforest_dust import counting_dust_schema_drift

    logger = logging.getLogger("krforest")
    handlers_before = list(logger.handlers)
    inside = threading.Barrier(2)
    release = threading.Event()

    def fetch() -> None:
        with counting_dust_schema_drift():
            inside.wait(timeout=5)
            release.wait(timeout=5)

    before = _drift_count()
    threads = [threading.Thread(target=fetch) for _ in range(2)]
    for thread in threads:
        thread.start()
    with counting_dust_schema_drift():
        # 둘 다 들어온 뒤: handler는 하나다.
        assert len(logger.handlers) == len(handlers_before) + 1
        logger.warning(
            "krforest forest_dust_measurements schema drift: no key for declared fields (x) "
            "in any of 3 rows"
        )
    release.set()
    for thread in threads:
        thread.join(timeout=5)
    assert _drift_count() == before + 1
    assert logger.handlers == handlers_before
