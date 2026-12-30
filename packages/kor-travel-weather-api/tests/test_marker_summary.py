"""관리 지도 마커(compact)를 상세 상태에서 읽을 때 DB와 같은 값·관측 시각을 내는지.

Valkey 시험은 ``KOR_TRAVEL_WEATHER_TEST_VALKEY_URL``이 있을 때만 돈다.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from test_frozen_service_exports import _collect, _collect_forecast
from test_service_weather_detail import HEADERS, _client, _write_state, store  # noqa: F401

from kortravelweather.detail_state import DATASET_FORECASTS
from kortravelweather.models import WeatherKind
from kortravelweather.repository import WeatherRepository

URL = "/v1/weather/markers?view=compact&" + "&".join(
    [f"location_id={key}" for key in "abc"] + [f"kind={kind}" for kind in WeatherKind]
)


@pytest.fixture
def reads(monkeypatch):
    """DB에서 마커 값을 읽은 (종류 묶음, 위치)."""
    seen = []
    original = WeatherRepository.marker_values_many

    legacy = WeatherRepository.legacy_kma_alerts_many

    def spy_legacy(self, location_ids, **kwargs):
        seen.append((["alert"], list(location_ids)))
        return legacy(self, location_ids, **kwargs)

    monkeypatch.setattr(WeatherRepository, "legacy_kma_alerts_many", spy_legacy)

    def spy(self, location_ids, **kwargs):
        seen.append(([str(kind) for kind in kwargs["kinds"]], list(location_ids)))
        return original(self, location_ids, **kwargs)

    monkeypatch.setattr(WeatherRepository, "marker_values_many", spy)
    return seen


def _state(repository, tmp_path, store):  # noqa: F811
    _collect(repository, tmp_path)
    _collect_forecast(repository, tmp_path)
    _write_state(repository, tmp_path, store)
    # 이 시험의 원천에는 단기·중기·외부 예보가 없다. 운영처럼 0건 세대를 둔다.
    metas = store.current_meta([d.name for d in DATASET_FORECASTS.values()])
    for dataset in DATASET_FORECASTS.values():
        if metas[dataset.name] is None:
            store.write_generation(dataset, {}, source_collected_at=None, source_status="ok",
                                   allow_empty=True)


def _markers(client):
    response = client.get(URL, headers=HEADERS)
    assert response.status_code == 200, response.text
    return response.json()["data"]


def _rows(items):
    return [{
        "location_id": item["location_id"], "alerts": item["alerts"],
        "alert_scope_unverified": item["alert_scope_unverified"],
        **{key: sorted((
            row["provider"], row["metric_key"], row["metric_name"], row["value_number"],
            datetime.fromisoformat(row["target_at"]),
        ) for row in item[key]) for key in ("latest", "forecast")},
    } for item in items]


def _assert_same(actual, expected):
    for left, right in zip(_rows(actual), _rows(expected), strict=True):
        for key, value in right.items():
            assert left[key] == value, (right["location_id"], key)


def test_summary_markers_match_the_database(repository, tmp_path, store, reads):  # noqa: F811
    _state(repository, tmp_path, store)
    database = _markers(_client(repository, tmp_path))
    assert reads[0] == (["alert"], ["a", "b", "c"])
    assert len(reads) == 2 and set(reads[1][0]) == set(WeatherKind)
    reads.clear()
    summary = _markers(_client(repository, tmp_path, store))
    _assert_same(summary, database)
    assert all(item["latest"] and item["forecast"] for item in summary)
    # 특보만 DB에서 읽었다.
    assert reads == [(["alert"], ["a", "b", "c"])]


def test_old_or_lost_summary_returns_to_the_database(
    repository, tmp_path, store, reads,  # noqa: F811
):
    _state(repository, tmp_path, store)
    expected = _markers(_client(repository, tmp_path))
    client = _client(repository, tmp_path, store)

    # 위치 하나의 값이 빠지면 그 위치만 DB에서 읽는다.
    generation = store.current_meta(["current"])["current"].generation
    assert store.client.hdel(store.gen_key("current", generation, "items"), "b") == 1
    reads.clear()
    _assert_same(_markers(client), expected)
    assert reads == [(["alert"], ["a", "b", "c"]), (["nowcast", "observed"], ["b"])]

    # writer가 오래 확인하지 않은 묶음은 모두 DB에서 읽는다.
    store.clock = lambda: datetime.now(UTC) - timedelta(hours=4)
    _write_state(repository, tmp_path, store)
    reads.clear()
    _assert_same(_markers(client), expected)
    assert reads[1] == (["nowcast", "observed"], ["a", "b", "c"])

    # Valkey가 비면 예전처럼 모두 DB에서 읽는다.
    store.client.flushdb()
    reads.clear()
    _assert_same(_markers(client), expected)
    assert [kinds for kinds, _ in reads] == [
        ["alert"], ["nowcast", "observed"], ["ultra_short", "short", "mid"],
    ]


def test_unreachable_valkey_returns_to_the_database(
    repository, tmp_path, monkeypatch, store,  # noqa: F811
):
    from kortravelweather.detail_store import DetailStoreUnavailable

    _state(repository, tmp_path, store)
    expected = _markers(_client(repository, tmp_path))

    def fail(requests):
        raise DetailStoreUnavailable("down")

    monkeypatch.setattr(store, "read_many", fail)
    _assert_same(_markers(_client(repository, tmp_path, store)), expected)
