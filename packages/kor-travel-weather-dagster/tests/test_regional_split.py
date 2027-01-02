"""지역 수집의 원천별 job 분리, 보충 tick, 일시 네트워크 오류 재시도.

2026-11-22 20:30Z krex DNS 오류 하나가 ``regional_weather_job`` run 전체를 FAILURE로 만들어
성공한 해수욕장·산악·청정넷까지 24시간 승격되지 못했다(수집 실패 감사 §2.5 P0 #3).
"""

from __future__ import annotations

import socket
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from dagster import (
    DagsterInstance,
    DagsterRunStatus,
    Failure,
    RetryRequested,
    asset,
    materialize,
)
from dagster._core.storage.dagster_run import DagsterRun
from kortravelweather_dagster import definitions, transient_retry
from kortravelweather_dagster.collection_outcome import COLLECTION_OUTCOME_TAG
from kortravelweather_dagster.definitions import (
    REGIONAL_COLLECTIONS,
    _regional_catch_up_gate,
    defs,
    last_regular_tick,
    regional_weather_jobs,
    regional_weather_schedules,
    schedule_status_sources,
)
from kortravelweather_dagster.transient_retry import (
    TRANSIENT_RETRY_MAX,
    backoff_seconds,
    is_transient_network_error,
    retries_transient_network,
)

from kortravelweather.providers.krex import UpstreamBlocked

SEOUL = ZoneInfo("Asia/Seoul")


def _blocked() -> UpstreamBlocked:
    return UpstreamBlocked(
        "python-krex-api", "krex_restarea_weather", {"failure_kind": "blocked", "http_status": 403}
    )


# --- job/schedule 분리 ---------------------------------------------------------


def test_each_regional_source_is_its_own_single_asset_job() -> None:
    assert {collection.job_name for collection in REGIONAL_COLLECTIONS} == {
        "krforest_mountain_job", "khoa_beach_index_job", "krex_restarea_job", "krforest_dust_job",
        "krforest_wildfire_job", "kma_mountain_forecast_job",
    }
    repository = defs.get_repository_def()
    for collection in REGIONAL_COLLECTIONS:
        job = regional_weather_jobs[collection.job_name]
        assert repository.get_job(collection.job_name) is not None
        # 한 job에 한 원천: 다른 원천의 실패가 이 run의 SUCCESS(=승격 조건)를 막지 못한다.
        assert job.graph.node_names() == [collection.asset.key.path[-1]]
        assert job.executor_def.name == "in_process"
        assert job.tags["dagster/max_runtime"] == "7200"
    assert not repository.has_job("regional_weather_job")
    assert "twice_daily_regional_weather" not in {s.name for s in repository.schedule_defs}


def test_regional_jobs_share_one_run_group_the_instance_caps_at_one() -> None:
    """분리해도 weather run 슬롯은 분리 전 묶음 run처럼 하나만 쓴다.

    상한이 없으면 05·17시대에 지역 run 둘~셋이 겹치고(실측 최대 산악 1110초가 :40·:45 시작과
    겹침), 일시 네트워크 오류 재시도 대기 중에도 run이 슬롯을 쥐어 단기예보·매시 job·외부
    sweep과 weather 상한 6을 나눠 쓴다.
    """
    from pathlib import Path

    import yaml
    from kortravelweather_dagster.definitions import (
        EXTERNAL_RUN_GROUP_TAG,
        REGIONAL_RUN_GROUP,
        _job_tags,
    )

    for collection in REGIONAL_COLLECTIONS:
        job = regional_weather_jobs[collection.job_name]
        assert job.run_tags.get(EXTERNAL_RUN_GROUP_TAG) == REGIONAL_RUN_GROUP, job.name
        # 기존 태그(project·job·max_runtime 등)는 그대로 남는다.
        for key, value in _job_tags(collection.job_name).items():
            assert job.run_tags.get(key) == value, (job.name, key)
    # 지역 job이 아닌 job은 이 group에 들어오지 않는다(다른 job을 지역 수집 뒤에 세우지 않게).
    regional_names = {collection.job_name for collection in REGIONAL_COLLECTIONS}
    for job in defs.get_repository_def().get_all_jobs():
        if job.name not in regional_names:
            assert job.run_tags.get(EXTERNAL_RUN_GROUP_TAG) != REGIONAL_RUN_GROUP, job.name

    path = Path(__file__).resolve().parents[3] / "deploy/dagster.yaml"
    coordinator = yaml.safe_load(path.read_text(encoding="utf-8"))["run_coordinator"]
    limits = {
        entry["value"]: entry["limit"]
        for entry in coordinator["config"]["tag_concurrency_limits"]
        if entry["key"] == EXTERNAL_RUN_GROUP_TAG
    }
    assert limits[REGIONAL_RUN_GROUP] == 1


def test_regional_schedules_keep_twice_daily_and_add_catch_up_hours() -> None:
    by_job = {schedule.job_name: schedule for schedule in regional_weather_schedules}
    assert set(by_job) == {collection.job_name for collection in REGIONAL_COLLECTIONS}
    minutes = set()
    for collection in REGIONAL_COLLECTIONS:
        schedule = by_job[collection.job_name]
        assert schedule.name == collection.schedule_name
        assert schedule.execution_timezone == "Asia/Seoul"
        assert schedule.cron_schedule == f"{collection.minute} 5,6,8,17,18,20 * * *"
        assert collection.regular_cron_schedule == f"{collection.minute} 5,17 * * *"
        minutes.add(collection.minute)
    # 네 원천의 시작을 흩는다(한꺼번에 run worker 넷이 뜨지 않게).
    assert len(minutes) == len(REGIONAL_COLLECTIONS)


def test_regional_status_scopes_name_only_their_own_dataset(monkeypatch) -> None:
    settings = SimpleNamespace(
        service_exports_enabled=True,
        enabled_providers=[
            "python-khoa-api", "python-krforest-api", "python-krex-api", "kma-apihub",
        ],
    )
    for collection in REGIONAL_COLLECTIONS:
        scopes = schedule_status_sources(collection.job_name, settings)
        if collection.dataset_key in {"krforest_wildfire_risk", "kma_mountain_forecast"}:
            # 위치마다의 값이 아니라 구역·지점 표라 내보내기 상태에 나오지 않는다.
            assert scopes == ()
            continue
        assert [(key.provider, key.dataset_key) for key in scopes] == [
            (collection.provider_key, collection.dataset_key)
        ]
    settings.enabled_providers = ["python-khoa-api"]
    assert schedule_status_sources("krex_restarea_job", settings) == ()


# --- 보충 tick gate --------------------------------------------------------------


def test_last_regular_tick_crosses_midnight() -> None:
    assert last_regular_tick(datetime(2026, 11, 24, 6, 30, tzinfo=SEOUL), 30) == datetime(
        2026, 11, 24, 5, 30, tzinfo=SEOUL
    )
    assert last_regular_tick(datetime(2026, 11, 24, 20, 45, tzinfo=SEOUL), 45) == datetime(
        2026, 11, 24, 17, 45, tzinfo=SEOUL
    )
    assert last_regular_tick(datetime(2026, 11, 24, 2, 0, tzinfo=SEOUL), 30) == datetime(
        2026, 11, 23, 17, 30, tzinfo=SEOUL
    )


class _Runs:
    def __init__(self, runs):
        self.runs = runs
        self.filters = []

    def get_runs(self, *, filters, limit):
        self.filters.append((filters, limit))
        return self.runs


def _gate_context(instance, scheduled):
    logs = []
    return SimpleNamespace(
        scheduled_execution_time=scheduled,
        instance=instance,
        log=SimpleNamespace(info=lambda *args: logs.append(args)),
    ), logs


def test_regular_tick_always_runs_without_asking_the_instance() -> None:
    collection = REGIONAL_COLLECTIONS[0]
    instance = _Runs([DagsterRun(job_name="sample")])
    context, _ = _gate_context(
        instance, datetime(2026, 11, 24, 17, collection.minute, tzinfo=SEOUL)
    )
    assert _regional_catch_up_gate(collection)(context) is True
    assert instance.filters == []


def test_catch_up_tick_skips_after_a_success_since_the_regular_tick() -> None:
    collection = REGIONAL_COLLECTIONS[2]
    instance = _Runs([DagsterRun(job_name="sample")])
    scheduled = datetime(2026, 11, 24, 18, collection.minute, tzinfo=SEOUL)
    context, logs = _gate_context(instance, scheduled)
    assert _regional_catch_up_gate(collection)(context) is False
    [(filters, limit)] = instance.filters
    assert limit == 5
    assert filters.job_name == collection.job_name
    assert list(filters.statuses) == [DagsterRunStatus.SUCCESS]
    assert filters.created_after == datetime(2026, 11, 24, 17, collection.minute, tzinfo=SEOUL)
    assert logs == []


def test_catch_up_tick_runs_when_the_regular_run_did_not_succeed() -> None:
    collection = REGIONAL_COLLECTIONS[2]
    context, logs = _gate_context(
        _Runs([]), datetime(2026, 11, 25, 8, collection.minute, tzinfo=SEOUL)
    )
    assert _regional_catch_up_gate(collection)(context) is True
    assert logs and collection.job_name in logs[0]


def test_catch_up_gate_reads_real_run_storage() -> None:
    """RunsFilter 조합이 실제 run storage에서 의도대로 동작한다."""
    collection = REGIONAL_COLLECTIONS[1]
    gate = _regional_catch_up_gate(collection)
    now = datetime.now(UTC).astimezone(SEOUL)
    scheduled = last_regular_tick(now, collection.minute) + timedelta(hours=1)
    with DagsterInstance.ephemeral() as instance:
        context = SimpleNamespace(
            scheduled_execution_time=scheduled, instance=instance,
            log=SimpleNamespace(info=lambda *args: None),
        )
        instance.add_run(DagsterRun(job_name=collection.job_name, status=DagsterRunStatus.FAILURE))
        instance.add_run(DagsterRun(job_name="krex_restarea_job", status=DagsterRunStatus.SUCCESS))
        assert gate(context) is True
        instance.add_run(DagsterRun(job_name=collection.job_name, status=DagsterRunStatus.SUCCESS))
        assert gate(context) is False


def test_catch_up_runs_after_a_partly_received_success(monkeypatch) -> None:
    """관측 시각 일부를 못 받은 성공은 run에 표시되고, 보충 회차가 나머지를 다시 받는다."""
    from dagster import build_asset_context
    from kortravelweather_dagster import definitions

    collection = REGIONAL_COLLECTIONS[0]
    marked = []
    monkeypatch.setattr(
        definitions, "_record_collection_outcome", lambda _, outcome: marked.append(outcome)
    )
    monkeypatch.setattr(definitions, "skipped_when_disabled", lambda *_: None)
    for note in ("202609100900: [timeout]", None):
        monkeypatch.setattr(
            definitions, "run_krforest_mountain_sync",
            lambda note=note, **_: {"values_loaded": 1, "request_failures": note},
        )
        definitions.krforest_mountain_sync(build_asset_context(resources={
            "krforest_client": SimpleNamespace(api_key=lambda **_: "k"),
            "weather_repository": SimpleNamespace(create_repository=SimpleNamespace),
        }))
    assert marked == ["partial"]

    now = datetime.now(UTC).astimezone(SEOUL)
    with DagsterInstance.ephemeral() as instance:
        context = SimpleNamespace(
            scheduled_execution_time=last_regular_tick(now, collection.minute) + timedelta(hours=1),
            instance=instance, log=SimpleNamespace(info=lambda *args: None),
        )
        gate = _regional_catch_up_gate(collection)
        run = {"job_name": collection.job_name, "status": DagsterRunStatus.SUCCESS}
        instance.add_run(DagsterRun(**run, tags={COLLECTION_OUTCOME_TAG: "partial"}))
        assert gate(context) is True
        instance.add_run(DagsterRun(**run))
        assert gate(context) is False


# --- 일시 네트워크 오류 재시도 -----------------------------------------------------


def test_backoff_doubles_to_a_cap_with_jitter() -> None:
    lowest = SimpleNamespace(uniform=lambda low, high: low)
    highest = SimpleNamespace(uniform=lambda low, high: high)
    for attempt, (low, high) in enumerate([(30, 60), (60, 120), (120, 240), (240, 480)]):
        assert backoff_seconds(attempt, rng=lowest) == low
        assert backoff_seconds(attempt, rng=highest) == high
    assert backoff_seconds(10, rng=highest) == 600
    with pytest.raises(ValueError):
        backoff_seconds(-1)


def _transient_errors():
    import httpx
    from khoa.exceptions import KhoaRequestError
    from krex.exceptions import KrexConnectionError, KrexTimeoutError
    from krforest.exceptions import ForestRequestError

    dns = KrexConnectionError("[Errno -5] No address associated with hostname")
    wrapped = RuntimeError("publish failed")
    wrapped.__cause__ = dns
    return [
        dns,
        KrexTimeoutError("timed out"),
        ForestRequestError("request failed: ...", failure_kind="network"),
        KhoaRequestError("HTTP transport error: ...", failure_kind="request", retryable=True),
        socket.gaierror(-5, "No address associated with hostname"),
        ConnectionResetError(),
        httpx.ConnectError("boom"),
        wrapped,
    ]


def _deterministic_errors():
    from khoa.exceptions import KhoaRequestError, KhoaServerError
    from krex.exceptions import KrexAuthError, KrexParseError
    from krforest.exceptions import ForestRequestError

    return [
        KrexAuthError("bad key"),
        KrexParseError("bad payload"),
        ForestRequestError("HTTP 400", failure_kind="request"),
        KhoaRequestError("HTTP 400", status_code=400, failure_kind="request", retryable=False),
        KhoaServerError("HTTP 500", status_code=500, failure_kind="server"),
        _blocked(),
        Failure(description="blocked"),
        ValueError("x"),
    ]


def test_only_network_errors_are_transient() -> None:
    for exc in _transient_errors():
        assert is_transient_network_error(exc), repr(exc)
    for exc in _deterministic_errors():
        assert not is_transient_network_error(exc), repr(exc)


def test_upstream_block_stays_deterministic_even_over_a_network_cause() -> None:
    from krex.exceptions import KrexConnectionError

    blocked = _blocked()
    blocked.__cause__ = KrexConnectionError("reset")
    assert not is_transient_network_error(blocked)


def _decorated(raise_exc):
    @retries_transient_network
    def compute(context):
        raise raise_exc

    return compute


def _context(retry_number):
    return SimpleNamespace(
        retry_number=retry_number,
        log=SimpleNamespace(warning=lambda *_: None, error=lambda *_: None),
    )


def test_transient_error_waits_inside_the_op_then_requests_a_retry(monkeypatch) -> None:
    from kortravelweather_dagster import transient_retry
    from krex.exceptions import KrexConnectionError

    waits: list[float] = []
    monkeypatch.setattr(transient_retry, "_sleep", waits.append)
    with pytest.raises(RetryRequested) as raised:
        _decorated(KrexConnectionError("dns"))(_context(0))
    assert raised.value.max_retries == TRANSIENT_RETRY_MAX
    # 대기는 op 안에서 끝났다 — executor의 재시도 대기(종료 요청을 보지 않는 sleep)는 0이다.
    assert len(waits) == 1 and 30 <= waits[0] <= 60
    assert raised.value.seconds_to_wait == 0
    assert isinstance(raised.value.__cause__, KrexConnectionError)


def test_the_failed_attempt_is_released_before_the_retry_wait(monkeypatch) -> None:
    """대기 동안 실패한 시도의 frame(repository 연결 pool·provider client)을 붙잡지 않는다."""
    import gc
    import weakref

    from kortravelweather_dagster import transient_retry
    from krex.exceptions import KrexConnectionError

    class Repository:
        pass

    refs: list[weakref.ref] = []

    def compute(context):
        repository = Repository()
        refs.append(weakref.ref(repository))
        try:
            raise OSError("socket")
        except OSError as inner:
            raise KrexConnectionError("dns") from inner

    alive_during_wait: list[bool] = []

    def wait(seconds: float) -> None:
        gc.collect()
        alive_during_wait.append(refs[0]() is not None)

    monkeypatch.setattr(transient_retry, "_sleep", wait)
    with pytest.raises(RetryRequested) as raised:
        retries_transient_network(compute)(_context(0))
    assert alive_during_wait == [False]
    # 예외 형식과 원인 사슬은 남는다.
    assert isinstance(raised.value.__cause__, KrexConnectionError)
    assert isinstance(raised.value.__cause__.__cause__, OSError)


def test_last_attempt_and_deterministic_errors_fail_as_is() -> None:
    from krex.exceptions import KrexAuthError, KrexConnectionError

    with pytest.raises(KrexConnectionError):
        _decorated(KrexConnectionError("dns"))(_context(TRANSIENT_RETRY_MAX))
    with pytest.raises(KrexAuthError):
        _decorated(KrexAuthError("bad key"))(_context(0))


def test_every_regional_asset_retries_transient_network_errors() -> None:
    for collection in REGIONAL_COLLECTIONS:
        compute = collection.asset.op.compute_fn.decorated_fn
        assert getattr(compute, "retries_transient_network", False), collection.asset.key
        # skips_live_overlap도 그대로 남는다(감싼 순서가 바뀌어도 속성은 wraps로 전달).
        assert getattr(compute, "skips_live_overlap", False), collection.asset.key


def test_dagster_actually_retries_in_process_and_succeeds(monkeypatch) -> None:
    """in-process executor가 RetryRequested를 받아 같은 run에서 다시 실행한다."""
    from krex.exceptions import KrexConnectionError

    monkeypatch.setattr(transient_retry, "backoff_seconds", lambda attempt: 0.0)
    attempts = []

    @asset(name="flaky_regional_probe")
    @retries_transient_network
    def flaky(context):
        attempts.append(context.retry_number)
        if len(attempts) < 3:
            raise KrexConnectionError("[Errno -5] No address associated with hostname")
        return {"ok": True}

    result = materialize([flaky])
    assert result.success
    assert attempts == [0, 1, 2]


def test_definitions_module_exposes_no_bundled_regional_job() -> None:
    assert not hasattr(definitions, "regional_weather_job")
