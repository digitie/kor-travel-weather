"""지점 수는 한 번 세어 경보 지표와 데이터셋 신선도 화면이 함께 쓴다."""

from __future__ import annotations

import asyncio
import re
import threading
import time
from collections import Counter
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
    """원천마다 부른 횟수를 적고 정한 답을 준다. 답을 예외로 바꾸면 그 원천만 실패한다."""

    def __init__(self, answers) -> None:
        self.answers = dict(answers)
        self.calls: Counter = Counter()

    def __call__(self, pairs):
        (pair,) = pairs
        self.calls[pair] += 1
        answer = self.answers.get(pair)
        if isinstance(answer, Exception):
            raise answer
        return {} if answer is None else {pair: answer}


async def _settle(sampler: LocationSampler) -> None:
    await asyncio.shield(sampler._task)


async def test_reading_never_waits_for_the_count() -> None:
    release = threading.Event()

    def count(pairs):
        release.wait(5)
        return {KMA: COUNTS[KMA]}

    sampler = LocationSampler(count, [KMA])
    started = time.monotonic()
    first = sampler.latest()
    assert time.monotonic() - started < 0.5
    assert (first.status(KMA), first.counts, first.counted_at) == ("counting", {}, None)
    release.set()
    await _settle(sampler)
    ready = sampler.latest()
    assert ready.status(KMA) == "ok" and ready.counts == {KMA: COUNTS[KMA]}
    assert ready.counted_at == ready.counted[KMA]


async def test_overlapping_requests_count_once() -> None:
    release = threading.Event()
    calls = []

    def count(pairs):
        calls.append(pairs)
        release.wait(5)
        return {}

    sampler = LocationSampler(count, [KMA, FOREST])
    sampler.latest()
    await asyncio.sleep(0.05)
    waiting = [asyncio.create_task(sampler.refresh()) for _ in range(3)]
    await asyncio.sleep(0.05)
    # 기다리던 요청 하나가 끊겨도 세던 것은 끝난다.
    waiting[0].cancel()
    release.set()
    results = await asyncio.gather(*waiting, return_exceptions=True)
    assert isinstance(results[0], asyncio.CancelledError)
    assert results[1].counted == results[2].counted == sampler.latest().counted
    assert calls == [[KMA], [FOREST]]


async def test_refresh_counts_again_and_reading_reuses_a_recent_count() -> None:
    count = _Counter(COUNTS)
    sampler = LocationSampler(count, [KMA])
    first = await sampler.refresh()
    assert sampler.latest() == first and count.calls[KMA] == 1
    again = await sampler.refresh()
    assert count.calls[KMA] == 2 and again.counted_at > first.counted_at


async def test_refresh_stops_waiting_and_the_count_goes_on(monkeypatch) -> None:
    release = threading.Event()

    def count(pairs):
        release.wait(5)
        return {}

    monkeypatch.setattr(location_sample, "REFRESH_WAIT_SECONDS", 0.05)
    sampler = LocationSampler(count, [KMA])
    assert (await sampler.refresh()).status(KMA) == "counting"
    release.set()
    await _settle(sampler)
    assert sampler.latest().status(KMA) == "ok"


async def test_one_slow_source_keeps_its_last_count_and_the_others_move_on(monkeypatch) -> None:
    count = _Counter(COUNTS)
    sampler = LocationSampler(count, [KMA, FOREST])
    good = await sampler.refresh()
    count.answers[KMA] = RuntimeError("timeout")
    failed = await sampler.refresh()
    # 마지막 수와 그것을 센 때를 함께 남긴다. 새로 센 것처럼 보이지 않는다.
    assert failed.counts == COUNTS
    assert failed.counted[KMA] == good.counted[KMA] == failed.counted_at
    assert failed.counted[FOREST] > good.counted[FOREST]
    assert failed.status(KMA) == failed.status(FOREST) == "ok"
    # DB가 느린 동안 읽을 때마다 되풀이해 세지 않는다.
    sampler.latest()
    assert sampler._task.done() and count.calls[KMA] == 2

    # 마지막 수가 오래되면 지금 상태로 보이지 않는다. 경보가 볼 센 때는 그대로 남는다.
    sampler._counted[KMA] -= timedelta(seconds=location_sample.STALE_SECONDS + 1)
    old = sampler.latest()
    assert (old.status(KMA), old.status(FOREST)) == ("unknown", "ok")
    assert old.counted_at == old.counted[FOREST] and KMA in old.counts

    # 다시 시도할 때가 되면 실패한 원천만 센다.
    monkeypatch.setattr(location_sample, "monotonic", lambda: time.monotonic() + 61)
    count.answers[KMA] = COUNTS[KMA]
    sampler.latest()
    await _settle(sampler)
    assert sampler.latest().status(KMA) == "ok"
    assert count.calls == {KMA: 3, FOREST: 2}


async def test_a_source_never_counted_is_unknown_after_a_failure() -> None:
    sampler = LocationSampler(_Counter({KMA: RuntimeError("timeout")}), [KMA, FOREST])
    sample = await sampler.refresh()
    assert (sample.status(KMA), sample.status(FOREST)) == ("unknown", "ok")
    assert sample.pairs == (KMA, FOREST) and KMA not in sample.counted
    # 승인이 없는 원천은 수가 없고 센 때만 있다.
    assert sample.counts == {}


async def test_a_busy_database_pauses_the_count_and_the_rest_go_first(monkeypatch) -> None:
    """모두 시간 상한에 걸려도 한 차례에 셋까지만 쓰고, 쉰 뒤에는 못 센 나머지부터 잇는다."""
    clock = [0.0]
    monkeypatch.setattr(location_sample, "monotonic", lambda: 1000 + clock[0])
    pairs = [("p", f"d{i}") for i in range(7)]
    order = []

    def count(asked):
        order.extend(asked)
        raise RuntimeError("timeout")

    sampler = LocationSampler(count, pairs)
    await sampler.refresh()
    assert order == pairs[:3]
    # 쉬는 동안에는 읽기도 새로고침도 세지 않는다.
    clock[0] = 59
    sampler.latest()
    await sampler.refresh()
    assert order == pairs[:3]
    clock[0] = 60
    sampler.latest()
    await _settle(sampler)
    assert order == pairs[:6]
    clock[0] = 120
    sampler.latest()
    await _settle(sampler)
    assert order == [*pairs, *pairs[:2]]


async def test_a_success_between_failures_keeps_counting() -> None:
    pairs = [("p", f"d{i}") for i in range(7)]
    count = _Counter({pair: RuntimeError("timeout") for pair in pairs if pair != pairs[2]})
    sampler = LocationSampler(count, pairs)
    await sampler.refresh()
    assert list(count.calls) == pairs[:6]


async def test_an_old_count_is_counted_again_in_the_background(monkeypatch) -> None:
    count = _Counter(COUNTS)
    sampler = LocationSampler(count, [KMA])
    await sampler.refresh()
    monkeypatch.setattr(location_sample, "monotonic", lambda: time.monotonic() + 301)
    sampler.latest()
    await _settle(sampler)
    assert count.calls[KMA] == 2


def test_sources_without_approved_locations_are_not_counted() -> None:
    assert LocationSampler(_Counter({}), [KMA, ("p", "kma_weather_alerts")])._pairs == (KMA,)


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


def _metric(client) -> tuple[dict[tuple[str, str], int], dict[str, float]]:
    body = client.get("/metrics", headers={"authorization": f"Bearer {METRICS}"}).text
    return {
        (dataset, state): int(float(value)) for dataset, state, value in re.findall(
            r'^ktw_collection_locations\{dataset="([^"]+)",provider="[^"]+",state="([^"]+)"\}'
            r" (\S+)",
            body, re.M,
        )
    }, {
        dataset: float(value) for dataset, value in re.findall(
            r'^ktw_collection_locations_counted_timestamp_seconds\{dataset="([^"]+)",'
            r'provider="[^"]+"\} (\S+)',
            body, re.M,
        )
    }


def test_the_screen_and_the_alert_metric_show_one_count(counted) -> None:
    client, count = counted
    data = _screen(client, "?refresh=true")
    metric, at = _metric(client)
    assert set(count.calls.values()) == {1}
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
    shown_at = datetime.fromisoformat(data["locations_counted_at"])
    assert timedelta() <= datetime.now(UTC) - shown_at < timedelta(minutes=1)
    assert min(at.values()) == pytest.approx(shown_at.timestamp(), abs=0.01)
    # 세지 않는 자료에는 센 때도 없다.
    assert at.keys() == {key for key, found in items.items() if found is not None}

    # "새로고침"으로 다시 센 수를 다음 scrape도 그대로 쓴다.
    count.answers[KMA] = LocationCounts(1000, 7, 0, received=993)
    again = _screen(client, "?refresh=true")
    assert datetime.fromisoformat(again["locations_counted_at"]) > shown_at
    assert _metric(client)[0]["kma_ultra_short_nowcast", "delayed"] == 7
    assert count.calls[KMA] == 2


def test_a_failed_count_leaves_the_last_numbers_with_their_time(counted) -> None:
    client, count = counted
    _screen(client, "?refresh=true")
    metric, at = _metric(client)
    count.answers[KMA] = RuntimeError("timeout")
    _screen(client, "?refresh=true")
    later, later_at = _metric(client)
    assert later == metric
    assert later_at[KMA[1]] == at[KMA[1]] and later_at[FOREST[1]] > at[FOREST[1]]


def test_a_source_never_counted_reports_zero_and_unknown(counted) -> None:
    client, count = counted
    count.answers[KMA] = RuntimeError("timeout")
    data = _screen(client, "?refresh=true")
    shown = {item["dataset_key"]: item["locations"] for item in data["items"]}[KMA[1]]
    assert shown["status"] == "unknown" and shown["total"] is None and shown["groups"] == []
    metric, at = _metric(client)
    assert (KMA[1], "lost") not in metric and at[KMA[1]] == 0 and at[FOREST[1]] > 0


def test_the_first_screen_after_start_says_it_is_counting(counted) -> None:
    client, _ = counted
    data = _screen(client)
    shown = {item["dataset_key"]: item["locations"] for item in data["items"]}[KMA[1]]
    assert shown["status"] == "counting" and shown["lost"] is None
    assert data["locations_counted_at"] is None
    for _ in range(50):
        data = _screen(client)
        shown = {item["dataset_key"]: item["locations"] for item in data["items"]}[KMA[1]]
        if shown["status"] == "ok":
            break
        time.sleep(0.05)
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
