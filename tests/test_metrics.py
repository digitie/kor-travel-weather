from __future__ import annotations

import os
import secrets
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from anyio.to_thread import current_default_thread_limiter
from fastapi.testclient import TestClient
from kortravelweather_api.app import create_app
from kortravelweather_api.auth import SERVICE_READ_TOKEN_HEADER
from prometheus_client.mmap_dict import MmapedDict

from kortravelweather import metrics
from kortravelweather.metrics import (
    metrics_content_type,
    metrics_payload,
    observe_http_request,
    observe_provider_request,
)
from kortravelweather.settings import WeatherSettings


def _metrics_client(*, reader: str | None = None) -> tuple[TestClient, str, str]:
    admin_token = "admin-token-for-metrics-tests-1234"
    metrics_token = "metrics-token-for-scrape-tests-5678"
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token=admin_token,
        metrics_token=metrics_token,
        service_read_token=reader,
    )
    # Liveness and metrics do not touch the repository.  Keeping this test
    # repository-free makes the scrape contract runnable without PostgreSQL.
    return TestClient(create_app(settings, repository=object())), admin_token, metrics_token


def test_metrics_endpoint_is_authenticated_and_not_cached() -> None:
    client, admin_token, metrics_token = _metrics_client()

    assert client.get("/metrics").status_code == 401
    assert client.get("/metrics", headers={"x-admin-token": admin_token}).status_code == 401

    response = client.get(
        "/health",
        headers={"x-request-id": "request-id-must-not-be-a-label"},
    )
    assert response.status_code == 200
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {metrics_token}"})
    assert scraped.status_code == 200
    assert scraped.headers["content-type"] == metrics_content_type()
    assert scraped.headers["cache-control"] == "no-store, private"
    assert scraped.headers["x-content-type-options"] == "nosniff"
    assert "ktw_http_requests_total" in scraped.text
    assert "kor_travel_weather_" not in scraped.text
    assert 'route="/health"' in scraped.text
    assert "request-id-must-not-be-a-label" not in scraped.text
    # Scraping itself is deliberately excluded from the HTTP request counter.
    assert 'route="/metrics"' not in scraped.text



def test_slow_metrics_collection_does_not_block_liveness(monkeypatch: pytest.MonkeyPatch) -> None:
    """느린 mmap 수집이 동일 API 이벤트 루프의 생존 응답을 막지 않는다."""
    entered = Event()
    release = Event()
    payload = b"weather_test_isolated 1\n"

    def slow_metrics() -> bytes:
        entered.set()
        assert release.wait(timeout=5), "테스트 수집기 해제 신호 누락"
        return payload

    monkeypatch.setattr(sys.modules[create_app.__module__], "metrics_payload", slow_metrics)
    client, _, metrics_token = _metrics_client()
    with client, ThreadPoolExecutor(max_workers=2) as executor:
        scrape = executor.submit(
            client.get, "/metrics", headers={"authorization": f"Bearer {metrics_token}"}
        )
        try:
            assert entered.wait(timeout=5), "테스트 수집기 미진입"
            assert not scrape.done()
            health = executor.submit(client.get, "/health")
            response = health.result(timeout=0.5)
            assert response.status_code == 200
            assert response.json()["status"] == "ok"
            assert not scrape.done(), "생존 응답 전에 수집이 이미 완료됨"
        finally:
            release.set()
            scraped = scrape.result(timeout=5)
        assert scraped.status_code == 200
        assert scraped.content.startswith(payload)
        assert scraped.headers["cache-control"] == "no-store, private"



def test_concurrent_scrapes_keep_collection_serial(monkeypatch: pytest.MonkeyPatch) -> None:
    """대기 중인 두 scrape가 mmap 병합의 임시 버퍼를 중첩하지 않는다."""
    entered = Event()
    overlap = Event()
    release = Event()
    lock = Lock()
    active = peak = calls = 0

    def blocked_metrics() -> bytes:
        nonlocal active, peak, calls
        with lock:
            active += 1
            calls += 1
            peak = max(peak, active)
            entered.set()
            if active > 1:
                overlap.set()
        try:
            assert release.wait(timeout=5), "테스트 수집기 해제 신호 누락"
            return b"weather_test_serial 1\n"
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(sys.modules[create_app.__module__], "metrics_payload", blocked_metrics)
    client, _, metrics_token = _metrics_client()
    with client, ThreadPoolExecutor(max_workers=2) as executor:
        requests = [
            executor.submit(
                client.get, "/metrics", headers={"authorization": f"Bearer {metrics_token}"}
            )
            for _ in range(2)
        ]
        try:
            assert entered.wait(timeout=5), "테스트 수집기 미진입"
            assert not overlap.wait(timeout=0.5), "병합 수집기가 중첩 진입함"
        finally:
            release.set()
            responses = [request.result(timeout=5) for request in requests]
        assert calls == 2
        assert peak == 1
        assert all(response.status_code == 200 for response in responses)



def test_blocked_scrape_leaves_default_worker_pool_available(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """수집이 실행 중이어도 단일 일반 worker로 위치 목록을 처리한다."""
    entered = Event()
    release = Event()

    def blocked_metrics() -> bytes:
        entered.set()
        assert release.wait(timeout=5), "테스트 수집기 해제 신호 누락"
        return b"weather_test_pool 1\n"

    async def configure_default_pool():
        limiter = current_default_thread_limiter()
        previous = limiter.total_tokens
        limiter.total_tokens = 1
        return limiter, previous

    async def restore_default_pool(limiter, previous):
        limiter.total_tokens = previous

    monkeypatch.setattr(sys.modules[create_app.__module__], "metrics_payload", blocked_metrics)
    reader = secrets.token_urlsafe(32)
    client, _, metrics_token = _metrics_client(reader=reader)
    client.app.state.repository = SimpleNamespace(
        list_locations=lambda **kwargs: [],
        count_locations=lambda **kwargs: 0,
        public_location_regions=lambda rows: {},
    )
    with client, ThreadPoolExecutor(max_workers=2) as executor:
        assert client.portal is not None
        limiter, previous = client.portal.call(configure_default_pool)
        scrape = executor.submit(
            client.get, "/metrics", headers={"authorization": f"Bearer {metrics_token}"}
        )
        try:
            assert entered.wait(timeout=5), "테스트 수집기 미진입"
            catalog = executor.submit(
                client.get, "/v1/weather/locations", headers={SERVICE_READ_TOKEN_HEADER: reader},
            )
            response = catalog.result(timeout=0.5)
            assert response.status_code == 200
            assert response.json()["data"] == []
            assert not scrape.done()
        finally:
            release.set()
            scraped = scrape.result(timeout=5)
            client.portal.call(restore_default_pool, limiter, previous)
        assert scraped.status_code == 200


def test_metrics_labels_collapse_unregistered_provider_and_dataset() -> None:
    observe_provider_request(
        "attacker-controlled-provider-1234567890",
        "attacker-controlled-dataset-1234567890",
        outcome="success",
        duration_seconds=0.001,
    )
    text = metrics_payload().decode("utf-8")
    assert 'dataset="other",outcome="success",provider="other"' in text
    assert "attacker-controlled-provider" not in text
    assert "attacker-controlled-dataset" not in text


def test_metrics_http_method_label_is_bounded() -> None:
    observe_http_request(
        method="x-random-method-that-must-not-be-a-series",
        route="/v1/weather/locations",
        status_code=405,
        duration_seconds=0.001,
    )
    text = metrics_payload().decode("utf-8")
    assert 'method="other"' in text
    assert "x-random-method-that-must-not-be-a-series" not in text
    assert 'route="/v1/weather/locations"' in text
    observe_http_request(
        method="GET",
        route="/v1/weather/locations/attacker-controlled-id",
        status_code=404,
        duration_seconds=0.001,
    )
    text = metrics_payload().decode("utf-8")
    assert 'route="unmatched"' in text
    assert "attacker-controlled-id" not in text


def test_production_requires_a_dedicated_metrics_token() -> None:
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token="admin-token-for-metrics-tests-1234",
    )
    with pytest.raises(RuntimeError, match="METRICS_TOKEN"):
        create_app(settings, repository=object())


def test_multiprocess_registry_aggregates_worker_samples(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    worker = (
        "from kortravelweather.metrics import observe_provider_request; "
        "observe_provider_request('weatherapi', 'weatherapi_current', "
        "outcome='success', duration_seconds=0.001)"
    )
    for _ in range(2):
        subprocess.run([sys.executable, "-c", worker], env=environment, check=True)
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert (
        'ktw_provider_requests_total{dataset="weatherapi_current",'
        'outcome="success",provider="weatherapi"} 2.0'
    ) in scraper.stdout


def test_export_gc_reclaimable_gauge_outlives_the_run_worker(tmp_path) -> None:
    # 정리 job은 run이 끝나면 사라지는 run worker에서 돈다. 끝난 worker의 마지막 run 값이
    # scrape에 남고, 값을 쓰지 않고 import만 하는 process는 gauge 파일을 남기지 않는다.
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    subprocess.run(
        [sys.executable, "-c", "import kortravelweather.metrics"], env=environment, check=True,
    )
    assert not list(tmp_path.glob("gauge_mostrecent_*.db"))
    for eligible, deleted in ((900, 100), (500, 0)):
        subprocess.run(
            [
                sys.executable,
                "-c",
                "from kortravelweather.metrics import observe_export_artifact_gc; "
                f"observe_export_artifact_gc({{'eligible_bytes': {eligible}, "
                f"'deleted_bytes': {deleted}, 'deleted': 1}})",
            ],
            env=environment,
            check=True,
        )
    assert len(list(tmp_path.glob("gauge_mostrecent_*.db"))) == 2
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    # 두 worker 모두 끝났다. 더 나중 run의 값(500 - 0)이 남는다.
    assert "ktw_export_artifact_gc_reclaimable_bytes 500.0" in scraper.stdout
    assert "ktw_export_artifact_gc_deleted_files_total 2.0" in scraper.stdout
    assert "ktw_export_artifact_gc_deleted_bytes_total 100.0" in scraper.stdout


def test_multiprocess_live_gauge_is_cleaned_on_sigterm(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import signal; "
            "from kortravelweather.metrics import observe_sync_started; "
            "observe_sync_started('weatherapi', 'weatherapi_current'); signal.pause()",
        ],
        env=environment,
    )
    try:
        for _ in range(100):
            if any(tmp_path.iterdir()):
                break
            time.sleep(0.01)
        worker.send_signal(signal.SIGTERM)
        worker.wait(timeout=5)
    finally:
        if worker.poll() is None:
            worker.kill()
            worker.wait(timeout=5)
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert 'ktw_sync_runs_active{dataset="weatherapi_current"' not in (
        scraper.stdout
    )


def test_multiprocess_live_gauge_is_cleaned_after_worker_is_killed(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os; "
            "from kortravelweather.metrics import observe_sync_started; "
            "observe_sync_started('weatherapi', 'weatherapi_current'); os._exit(0)",
        ],
        env=environment,
    )
    worker.wait(timeout=5)
    assert any(tmp_path.glob("gauge_live*.db"))

    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert 'ktw_sync_runs_active{dataset="weatherapi_current"' not in (
        scraper.stdout
    )
    assert not any(tmp_path.glob("gauge_live*.db"))


def test_corrupt_multiprocess_gauge_filename_does_not_break_scrape(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    corrupt_file = tmp_path / f"gauge_livesum_{'9' * 220}.db"
    corrupt_file.touch()
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert scraper.stdout
    assert not corrupt_file.exists()


def test_malformed_multiprocess_gauge_file_does_not_break_scrape(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    for name in ("gauge_livesum_bad.db", "gauge_livesum_-1.db", "gauge_livesum_999999999.db"):
        (tmp_path / name).touch()
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert scraper.stdout
    assert not list(tmp_path.glob("gauge_livesum_*.db"))


def test_malformed_multiprocess_file_does_not_hide_valid_series(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    worker = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import observe_provider_request; "
            "observe_provider_request('weatherapi', 'weatherapi_current', "
            "outcome='success', duration_seconds=0.001)",
        ],
        env=environment,
        check=True,
    )
    assert worker.returncode == 0
    corrupt_file = tmp_path / "counter_999999999.db"
    corrupt_mmap = MmapedDict(str(corrupt_file))
    corrupt_mmap.write_value("null", 1.0, 0.0)
    corrupt_mmap.close()
    malformed_gauge = tmp_path / "gauge_bad.db"
    malformed_mmap = MmapedDict(str(malformed_gauge))
    malformed_mmap.write_value('["bad_metric", "bad_metric", {}, "help"]', 1.0, 0.0)
    malformed_mmap.close()
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    assert 'ktw_provider_requests_total{dataset="weatherapi_current"' in (
        scraper.stdout
    )
    assert not corrupt_file.exists()
    assert not malformed_gauge.exists()


def test_listener_opens_after_the_old_code_server_lets_go_of_the_port(monkeypatch) -> None:
    """코드 위치를 다시 읽은 새 프로세스는 옛 프로세스가 port를 놓을 때까지 다시 시도한다."""
    opened = Event()
    attempts = iter([OSError, OSError, OSError, None])

    def start(port, **_options):
        if (failure := next(attempts)) is not None:
            raise failure
        opened.set()

    failures = MagicMock()
    monkeypatch.setattr(metrics, "start_http_server", start)
    monkeypatch.setattr(metrics, "METRICS_SERVER_BIND_FAILURES", failures)
    monkeypatch.setattr(metrics, "_server_ports", set())
    assert metrics.start_metrics_server(18999, retry_seconds=0.01) is False
    assert opened.wait(5)
    failures.inc.assert_called_once_with()
    # 다시 시도하지 않는 호출은 전과 같이 한 번만 시도한다.
    monkeypatch.setattr(metrics, "_server_ports", set())
    attempts = iter([OSError])
    assert metrics.start_metrics_server(18999) is False


def test_multiprocess_http_listener_cleans_after_worker_is_killed(tmp_path) -> None:
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    source_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_root, environment.get("PYTHONPATH", "")]
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    listener = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import signal; "
            "from kortravelweather.metrics import start_metrics_server; "
            f"start_metrics_server({port}, address='127.0.0.1'); "
            "print('ready', flush=True); signal.pause()",
        ],
        env=environment,
        stdout=subprocess.PIPE,
        text=True,
    )
    worker = None
    try:
        assert listener.stdout is not None
        assert listener.stdout.readline().strip() == "ready"
        worker = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import signal; "
                "from kortravelweather.metrics import observe_sync_started; "
                "observe_sync_started('weatherapi', 'weatherapi_current'); "
                "print('ready', flush=True); signal.pause()",
            ],
            env=environment,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert worker.stdout is not None
        assert worker.stdout.readline().strip() == "ready"
        worker_gauge = tmp_path / f"gauge_livesum_{worker.pid}.db"
        assert worker_gauge.exists()
        worker.kill()
        worker.wait(timeout=5)
        body = urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5).read().decode()
        assert 'ktw_sync_runs_active{dataset="weatherapi_current"' not in body
        assert not worker_gauge.exists()
    finally:
        if worker is not None and worker.poll() is None:
            worker.kill()
            worker.wait(timeout=5)
        listener.terminate()
        listener.wait(timeout=5)


def test_forward_partition_days_is_exported_only_by_the_scrape_that_computes_it() -> None:
    """The Dagster code-server imports metrics too and exported this gauge as 0.

    On 2026-10-01 production Prometheus saw ``ktw_forward_partition_days`` from
    both jobs: 7 from the API, which computes it, and 0 from the code-server,
    which never does -- a false "the partitions have run out" for any rule on
    ``<= 3``.  The shared payload every process serves must not carry it.
    """
    from types import SimpleNamespace

    assert b"ktw_forward_partition_days" not in metrics_payload()

    admin_token = "admin-token-for-metrics-tests-1234"
    metrics_token = "metrics-token-for-scrape-tests-5678"
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token=admin_token,
        metrics_token=metrics_token,
    )
    repository = SimpleNamespace(forward_partition_days=lambda: 5)
    client = TestClient(create_app(settings, repository=repository))
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {metrics_token}"})
    assert scraped.status_code == 200
    samples = [
        line for line in scraped.text.splitlines()
        if line.startswith("ktw_forward_partition_days")
    ]
    assert samples == ["ktw_forward_partition_days 5.0"]
    # Computing it for one scrape must not leak it into what other processes serve.
    assert b"ktw_forward_partition_days" not in metrics_payload()


def test_the_forward_partition_alert_reads_only_the_api_job() -> None:
    from pathlib import Path

    import yaml

    rules = yaml.safe_load(Path("deploy/prometheus/alerts.yml").read_text(encoding="utf-8"))
    alerts = {
        rule["alert"]: rule
        for group in rules["groups"]
        for rule in group["rules"]
        if "alert" in rule
    }
    expr = alerts["KorTravelWeatherForwardPartitionsLow"]["expr"]
    assert 'ktw_forward_partition_days{job="kor-travel-weather-api"}' in expr


def test_a_failed_forward_partition_read_is_counted_and_the_absent_alert_exists() -> None:
    """The sample is omitted but the scrape stays 200 and ``up`` stays 1.

    Without a counter and an ``absent()`` rule that would silently disable
    KorTravelWeatherForwardPartitionsLow.
    """
    from pathlib import Path

    import yaml

    from kortravelweather.metrics import METRIC_ERRORS

    def broken() -> int:
        raise RuntimeError("catalog read failed")

    def errors() -> float:
        return METRIC_ERRORS.labels(operation="forward_partitions")._value.get()

    admin_token = "admin-token-for-metrics-tests-1234"
    metrics_token = "metrics-token-for-scrape-tests-5678"
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token=admin_token,
        metrics_token=metrics_token,
    )
    from types import SimpleNamespace

    client = TestClient(
        create_app(settings, repository=SimpleNamespace(forward_partition_days=broken))
    )
    before = errors()
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {metrics_token}"})
    assert scraped.status_code == 200
    assert not any(
        line.startswith("ktw_forward_partition_days") for line in scraped.text.splitlines()
    )
    assert errors() == before + 1

    rules = yaml.safe_load(Path("deploy/prometheus/alerts.yml").read_text(encoding="utf-8"))
    absent = {
        rule["alert"]: rule
        for group in rules["groups"]
        for rule in group["rules"]
        if "alert" in rule
    }["KorTravelWeatherForwardPartitionsUnknown"]
    assert 'absent(ktw_forward_partition_days{job="kor-travel-weather-api"})' in absent["expr"]
    assert absent["for"] == "30m"


def _alert_rules() -> dict[str, dict]:
    from pathlib import Path

    import yaml

    rules = yaml.safe_load(Path("deploy/prometheus/alerts.yml").read_text(encoding="utf-8"))
    return {
        rule["alert"]: rule
        for group in rules["groups"]
        for rule in group["rules"]
        if "alert" in rule
    }


def test_weather_alert_counters_select_only_their_producing_job() -> None:
    alerts = _alert_rules()
    for alert, selector in (
        ("ApiErrors", 'ktw_http_requests_total{job="kor-travel-weather-api",'),
        ("ProviderErrors", 'ktw_provider_requests_total{job="kor-travel-weather-dagster",'),
        (
            "ProviderSchemaDrift",
            'ktw_provider_schema_drift_total{job="kor-travel-weather-dagster"}',
        ),
    ):
        assert selector in alerts[f"KorTravelWeather{alert}"]["expr"]


def test_skipped_values_alert_below_the_partial_threshold() -> None:
    """A run stays ``success`` until ~10% of its values are Missing (~137 per
    nowcast run), so an outage of 3 to 16 stations is silent without a rule on
    ``ktw_sync_values_skipped_total`` itself.  The behaviour (one station
    silent, three paging, the first invalid value paging) is pinned by
    ``tests/prometheus/alerts_test.yml`` under ``promtool test rules``.
    """
    import re
    from pathlib import Path

    alerts = _alert_rules()

    missing = alerts["KorTravelWeatherValuesMissingHigh"]
    expr = " ".join(missing["expr"].split())
    # A reset-tolerant delta: a dip in the multiprocess sum (a file skipped
    # for one scrape) reads as a counter reset to increase(), which then
    # counts the whole counter.  Not 3h: with run end times that vary, a 3h
    # window briefly holds two runs and resets ``for`` (see the promtool cases).
    assert "increase(" not in expr
    # Each side smoothed over 10m: one stale scrape or a one-scrape dip on
    # either side must not resolve a firing alert or restart ``for``.
    counter = 'ktw_sync_values_skipped_total{job="kor-travel-weather-dagster",reason="missing"}'
    assert f"max_over_time({counter}[10m]) - max_over_time({counter}[10m] offset 3h30m)" in expr
    assert "sum by (provider, dataset)" in expr
    assert missing["for"] == "1h"
    assert missing["labels"]["severity"] == "warning"
    threshold = int(re.search(r">\s*(\d+)\s*$", expr).group(1))
    # Hourly nowcast, 3-4 runs per window, 7 of 8 categories per offline
    # station.  Two stations at their most (4 runs) stay silent; three at
    # their least (3 runs) page, and so does the review's 15-station outage.
    assert 2 * 7 * 4 <= threshold < 3 * 7 * 3

    invalid = alerts["KorTravelWeatherValuesInvalid"]
    expr = " ".join(invalid["expr"].split())
    # ``other`` is counted as invalid by the run, so the rule reads both.
    # The children start at 0 (kma_weather import), so no ``unless`` branch
    # for new series: it fired an hour after any scrape gap.
    counter = 'ktw_sync_values_skipped_total{job="kor-travel-weather-dagster",reason!="missing"}'
    assert f"max_over_time({counter}[10m]) - max_over_time({counter}[10m] offset 1h)" in expr
    assert "unless" not in expr and "increase(" not in expr
    assert "for" not in invalid
    assert invalid["labels"]["severity"] == "warning"

    ci = Path(".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "test rules /tests/alerts_test.yml" in ci


def test_kma_skip_counters_start_at_zero_under_multiprocess(tmp_path) -> None:
    """Importing the KMA worker exports every skip child at 0.

    The alert rules subtract the value an hour (3h30m) ago.  A child created
    by its first increment has no earlier value, so that first increment --
    the first invalid value after a deploy -- would never page.
    """
    environment = os.environ.copy()
    environment["PROMETHEUS_MULTIPROC_DIR"] = str(tmp_path)
    environment.pop("KOR_TRAVEL_WEATHER_METRICS_PORT", None)
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    environment["PYTHONPATH"] = os.pathsep.join(
        [
            os.path.join(root, "src"),
            os.path.join(root, "packages", "kor-travel-weather-dagster", "src"),
            environment.get("PYTHONPATH", ""),
        ]
    )
    worker = "import kortravelweather_dagster.kma_weather"
    subprocess.run([sys.executable, "-c", worker], env=environment, check=True)
    scraper = subprocess.run(
        [
            sys.executable,
            "-c",
            "from kortravelweather.metrics import metrics_payload; "
            "print(metrics_payload().decode())",
        ],
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    for dataset in ("kma_short_forecast", "kma_ultra_short_forecast", "kma_ultra_short_nowcast"):
        for reason in ("invalid", "missing", "other"):
            assert (
                f'ktw_sync_values_skipped_total{{dataset="{dataset}",'
                f'provider="python-kma-api",reason="{reason}"}} 0.0'
            ) in scraper.stdout, (dataset, reason)


def test_regional_networks_are_named_not_collapsed_to_other() -> None:
    """Rules and dashboards have to say which network failed, not "other"."""
    from kortravelweather.metrics import dataset_label, provider_label

    for provider in ("python-khoa-api", "python-krforest-api", "python-krex-api"):
        assert provider_label(provider) == provider
    for dataset in (
        "khoa_beach_index",
        "krforest_mountain_weather",
        "krforest_dust",
        "krex_restarea_weather",
    ):
        assert dataset_label(dataset) == dataset


def test_an_unknown_provider_outcome_is_an_error() -> None:
    from kortravelweather.metrics import REGISTRY

    labels = {"provider": "python-krex-api", "dataset": "krex_restarea_weather"}

    def value(outcome: str) -> float:
        return (
            REGISTRY.get_sample_value(
                "ktw_provider_requests_total", {**labels, "outcome": outcome}
            )
            or 0.0
        )

    before = value("error")
    observe_provider_request(
        "python-krex-api", "krex_restarea_weather", outcome="weird", duration_seconds=0.0
    )
    assert value("error") == before + 1
    assert REGISTRY.get_sample_value(
        "ktw_provider_requests_total", {**labels, "outcome": "weird"}
    ) is None


def test_a_blocked_provider_request_still_counts_as_a_provider_error() -> None:
    """``outcome="blocked"`` only names the kind of failure.

    Before it existed a WAF refusal was an ``error`` and fed
    KorTravelWeatherProviderErrors; splitting the outcome must not take it
    out of that rule.
    """
    expr = _alert_rules()["KorTravelWeatherProviderErrors"]["expr"]
    assert 'outcome=~"error|blocked"' in expr


def test_the_oldest_partition_age_is_exported_by_the_api_scrape_only() -> None:
    """Retention's staleness signal rides on the forward-window catalog read.

    Same contract as ``ktw_forward_partition_days``: computed per scrape by
    the API, never served from the shared payload the code-server writes to.
    """
    from types import SimpleNamespace

    assert b"ktw_oldest_partition_age_days" not in metrics_payload()
    admin_token = "admin-token-for-metrics-tests-1234"
    metrics_token = "metrics-token-for-scrape-tests-5678"
    settings = WeatherSettings(
        _env_file=None,
        environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token=admin_token,
        metrics_token=metrics_token,
    )
    repository = SimpleNamespace(
        forward_partition_days=lambda: 7, oldest_partition_age_days=lambda: 17
    )
    client = TestClient(create_app(settings, repository=repository))
    scraped = client.get("/metrics", headers={"authorization": f"Bearer {metrics_token}"})
    assert scraped.status_code == 200
    lines = scraped.text.splitlines()
    assert "ktw_oldest_partition_age_days 17.0" in lines
    assert "ktw_forward_partition_days 7.0" in lines
    assert b"ktw_oldest_partition_age_days" not in metrics_payload()


def test_the_retention_stale_alert_is_retention_plus_two_days_on_the_api() -> None:
    """Production keeps 7 days (KOR_TRAVEL_WEATHER_RETENTION_DAYS on the
    code-server, owner decision 2026-10-13; was 16); the API, which computes
    the sample, does not carry that setting, so the threshold lives in the
    rule: 7 + 2."""
    rule = _alert_rules()["KorTravelWeatherRetentionStale"]
    assert (
        'max(ktw_oldest_partition_age_days{job="kor-travel-weather-api"}) > 9'
        in " ".join(rule["expr"].split())
    )
    assert rule["for"] == "30m"


def test_location_counts_are_sampled_for_the_two_location_alerts() -> None:
    from types import SimpleNamespace

    from kortravelweather_api import location_sample

    from kortravelweather.export_location_times import (
        SHRUNK_MIN_EXPECTED,
        SHRUNK_RATIO,
        LocationCounts,
    )
    from kortravelweather.sync_catalog import KRFOREST

    calls = []
    answers = [
        {(KRFOREST, "krforest_dust"): LocationCounts(8, 1, 2, unsupplied=4, received=5)},
        RuntimeError("read failed"),
    ]

    def location_counts(pairs):
        calls.append(pairs)
        answer = answers[len(calls) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer

    token = "metrics-token-for-scrape-tests-5678"
    settings = WeatherSettings(
        _env_file=None, environment="production",
        database_url="postgresql+psycopg://weather@127.0.0.1:15432/weather_test",
        admin_token="admin-token-for-metrics-tests-1234", metrics_token=token,
    )
    client = TestClient(
        create_app(settings, repository=SimpleNamespace(location_counts=location_counts))
    )

    def samples():
        scraped = client.get("/metrics", headers={"authorization": f"Bearer {token}"})
        return {
            line.split('state="')[1].split('"')[0]: float(line.rsplit(" ", 1)[1])
            for line in scraped.text.splitlines()
            if line.startswith("ktw_collection_locations{")
        }

    first = {"expected": 12, "received": 5, "delayed": 1, "lost": 2, "unsupplied": 4}
    assert samples() == first
    # scrape마다 DB를 읽지 않는다.
    assert samples() == first and len(calls) == 1
    assert (KRFOREST, "krforest_dust") in calls[0]
    # 읽지 못하면 옛 표본을 이어 내지 않는다. 느린 동안 scrape마다 되풀이해 읽지도 않는다.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(location_sample, "SAMPLE_SECONDS", -1)
        assert samples() == {}
    assert samples() == {} and len(calls) == 2
    answers.append(answers[0])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(location_sample, "SAMPLE_SECONDS", -1)
        assert samples() == first

    alerts = _alert_rules()
    shrunk = alerts["KorTravelWeatherLocationsShrunk"]["expr"]
    assert f"{SHRUNK_RATIO} * (" in shrunk and f">= {SHRUNK_MIN_EXPECTED})" in shrunk
    assert 'state="lost"' in alerts["KorTravelWeatherLocationsLost"]["expr"]
    assert "absent(ktw_collection_locations" in alerts["KorTravelWeatherLocationsUnknown"]["expr"]
