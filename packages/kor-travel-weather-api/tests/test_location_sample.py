"""지점 수는 한 번 세어 경보 지표와 데이터셋 신선도 화면이 함께 쓴다."""

from __future__ import annotations

import asyncio
import re
import threading
import time
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from kortravelweather_api import location_sample
from kortravelweather_api.app import create_app
from kortravelweather_api.location_sample import LocationSampler
from sqlalchemy import text

from kortravelweather.export_location_times import LocationCounts, LocationGroup
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

KMA = ("python-kma-api", "kma_ultra_short_nowcast")
FOREST = ("python-krforest-api", "krforest_dust")
AT = datetime(2026, 12, 26, 5, tzinfo=UTC)
COUNTS = {
    KMA: LocationCounts(1000, 3, 100, unsupplied=300, received=897, groups=(
        LocationGroup("lost", 100, (("a", "가", AT),)),
    )),
    FOREST: LocationCounts(8, 1, 2, unsupplied=4, received=5),
}


class _Counter:
    """세는 횟수를 적고, 정한 답을 차례로 준다. 답이 하나 남으면 그것을 되풀이한다."""

    def __init__(self, *answers) -> None:
        self.answers = list(answers)
        self.calls = 0

    def __call__(self, pairs):
        self.calls += 1
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer


async def _settle(sampler: LocationSampler) -> None:
    await asyncio.shield(sampler._task)


async def test_the_first_screen_does_not_wait() -> None:
    release = threading.Event()

    def count(pairs):
        release.wait(5)
        return COUNTS

    sampler = LocationSampler(count, [KMA])
    started = time.monotonic()
    first = sampler.screen()
    assert time.monotonic() - started < 0.5
    assert (first.status, first.counts, first.counted_at) == ("counting", None, None)
    release.set()
    await _settle(sampler)
    ready = sampler.screen()
    assert ready.status == "ok" and ready.counts is COUNTS and ready.counted_at is not None


async def test_overlapping_requests_count_once() -> None:
    release = threading.Event()
    calls = []

    def count(pairs):
        calls.append(pairs)
        release.wait(5)
        return COUNTS

    sampler = LocationSampler(count, [KMA])
    sampler.screen()
    waiting = [asyncio.create_task(sampler.fresh(force=force)) for force in (True, True, False)]
    await asyncio.sleep(0.05)
    # 기다리던 요청 하나가 끊겨도 세던 것은 끝난다.
    waiting[0].cancel()
    release.set()
    results = await asyncio.gather(*waiting, return_exceptions=True)
    assert isinstance(results[0], asyncio.CancelledError)
    assert results[1] is results[2] is sampler.screen()
    assert len(calls) == 1


async def test_refresh_counts_again_and_the_screen_reuses_a_recent_count() -> None:
    count = _Counter(COUNTS)
    sampler = LocationSampler(count, [KMA])
    first = await sampler.fresh()
    assert await sampler.fresh() is first and sampler.screen() is first and count.calls == 1
    again = await sampler.fresh(force=True)
    assert count.calls == 2 and again.counted_at > first.counted_at


async def test_a_failed_count_never_shows_the_previous_numbers() -> None:
    count = _Counter(COUNTS, RuntimeError("timeout"), RuntimeError("timeout"), COUNTS)
    sampler = LocationSampler(count, [KMA])
    good = await sampler.fresh()
    for _ in range(2):
        failed = await sampler.fresh(force=True)
        assert (failed.status, failed.counts) == ("unknown", None)
        assert failed.counted_at == good.counted_at
        # DB가 느린 동안 화면과 scrape가 되풀이해 세지 않는다.
        assert sampler.screen() is failed and await sampler.fresh() is failed
    assert count.calls == 3
    assert (await sampler.fresh(force=True)).status == "ok"


async def test_an_old_count_is_counted_again(monkeypatch) -> None:
    count = _Counter(COUNTS)
    sampler = LocationSampler(count, [KMA])
    first = await sampler.fresh()
    monkeypatch.setattr(location_sample, "SCREEN_SECONDS", -1)
    old = sampler.screen()
    assert (old.status, old.counts, old.counted_at) == ("counting", None, first.counted_at)
    await _settle(sampler)
    assert count.calls == 2


ADMIN = "admin-token-for-sample-tests-1234"
METRICS = "metrics-token-for-sample-tests-5678"


def _client(url: str, repository) -> TestClient:
    return TestClient(create_app(WeatherSettings(
        _env_file=None, environment="development", database_url=url,
        admin_token=ADMIN, metrics_token=METRICS,
        providers=["python-kma-api", "python-krforest-api"],
    ), repository))


@pytest.fixture
def counted(weather_test_database_url, monkeypatch):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    count = _Counter(COUNTS)
    monkeypatch.setattr(repository, "location_counts", count)
    with _client(weather_test_database_url, repository) as client:
        yield client, count
    repository.engine.dispose()


def _screen(client, query: str = "") -> dict:
    response = client.get(f"/v1/ops/datasets{query}", headers={"x-admin-token": ADMIN})
    assert response.status_code == 200, response.text
    return response.json()["data"]


def _metric(client) -> dict[tuple[str, str], int]:
    body = client.get("/metrics", headers={"authorization": f"Bearer {METRICS}"}).text
    return {
        (dataset, state): int(float(value)) for dataset, state, value in re.findall(
            r'^ktw_collection_locations\{dataset="([^"]+)",provider="[^"]+",state="([^"]+)"\}'
            r" (\S+)",
            body, re.M,
        )
    }


def test_the_screen_and_the_alert_metric_show_one_count(counted) -> None:
    client, count = counted
    metric = _metric(client)
    data = _screen(client)
    assert count.calls == 1
    items = {item["dataset_key"]: item["locations"] for item in data["items"]}
    for _, dataset in (KMA, FOREST):
        shown = items[dataset]
        assert shown["status"] == "ok"
        assert {state: metric[dataset, state] for state in (
            "expected", "received", "delayed", "lost", "unsupplied",
        )} == {
            "expected": shown["total"] + shown["unsupplied"],
            **{state: shown[state] for state in ("received", "delayed", "lost", "unsupplied")},
        }
    at = datetime.fromisoformat(data["locations_counted_at"])
    assert timedelta() <= datetime.now(UTC) - at < timedelta(minutes=1)

    # "새로고침"으로 다시 센 수를 다음 scrape도 그대로 쓴다.
    count.answers = [COUNTS | {KMA: LocationCounts(1000, 7, 0, received=993)}]
    again = _screen(client, "?refresh=true")
    assert datetime.fromisoformat(again["locations_counted_at"]) > at
    assert _metric(client)["kma_ultra_short_nowcast", "delayed"] == 7
    assert count.calls == 2


def test_the_screen_and_the_alert_metric_both_drop_a_failed_count(counted) -> None:
    client, count = counted
    before = _screen(client, "?refresh=true")["locations_counted_at"]
    count.answers = [RuntimeError("timeout")]
    data = _screen(client, "?refresh=true")
    shown = {item["dataset_key"]: item["locations"] for item in data["items"]}[KMA[1]]
    assert shown["status"] == "unknown" and shown["total"] is None and shown["groups"] == []
    assert data["locations_counted_at"] == before
    assert _metric(client) == {}


def test_the_first_screen_after_start_says_it_is_counting(counted) -> None:
    client, _ = counted
    data = _screen(client)
    shown = {item["dataset_key"]: item["locations"] for item in data["items"]}[KMA[1]]
    assert shown["status"] == "counting" and shown["lost"] is None
    assert data["locations_counted_at"] is None
    for _ in range(50):
        if (data := _screen(client))["locations_counted_at"]:
            break
        time.sleep(0.05)
    shown = {item["dataset_key"]: item["locations"] for item in data["items"]}[KMA[1]]
    assert shown["status"] == "ok" and shown["lost"] == 100


def test_recent_runs_are_read_through_the_dataset_index(weather_test_database_url) -> None:
    """실행이 드문 데이터셋도 다른 데이터셋의 이력을 지나가지 않는다."""
    from kortravelweather_api.ops_query import DATASETS

    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    try:
        with repository.engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO weather_sync_runs (run_id, provider, dataset_key, status, started_at,"
                " finished_at, grids_fetched, mid_groups_fetched, requests_fetched, values_loaded,"
                " locations_total, allow_partial_grid_export)"
                " SELECT 'r' || i, 'p',"
                " CASE WHEN i = 1 THEN 'rare' ELSE 'busy' || i % 15 END, 'success',"
                " now() - (20001 - i) * interval '1 minute',"
                " now() - (20001 - i) * interval '1 minute', 0, 0, 1, 1, 0, false"
                " FROM generate_series(1, 20000) i"
            ))
            connection.execute(text("ANALYZE weather_sync_runs"))
            plan = connection.execute(
                text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + DATASETS),
                {"providers": ["p", "p", "p"], "entries": ["rare", "absent", "busy3"]},
            ).scalar_one()[0]["Plan"]
        assert "ix_weather_sync_runs_dataset_started" in repr(plan)
        assert "'ix_weather_sync_runs_started'" not in repr(plan)

        def scans(node, name):
            found = node["Shared Hit Blocks"] + node["Shared Read Blocks"]
            yield from [found] if node.get("Index Name") == name else []
            for child in node.get("Plans", ()):
                yield from scans(child, name)

        # 마지막 실행 하나와 최근 25개만 읽는다. 다른 데이터셋의 이력 2만 개를 지나가지 않는다.
        read = list(scans(plan, "ix_weather_sync_runs_dataset_started"))
        assert len(read) == 2 and sum(read) < 150
    finally:
        repository.engine.dispose()
