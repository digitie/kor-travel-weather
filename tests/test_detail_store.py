"""ADR-107 Valkey 세대 교체 저장소 — 실제 Valkey에서 시험한다.

``KOR_TRAVEL_WEATHER_TEST_VALKEY_URL``이 없으면 건너뛴다(CI는 Valkey service를 띄운다). 시험은 그
URL의 DB를 비우고 쓰므로 운영 Valkey를 가리키게 하지 않는다.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import pytest
from redis import Redis

from kortravelweather.detail_state import DATASET_CURRENT, DATASET_LOCATIONS, DETAIL_KEY_PREFIX
from kortravelweather.detail_store import (
    DetailStateStore,
    DetailStoreUnavailable,
    DetailSwapConflict,
    GenerationMeta,
)

VALKEY_URL = os.environ.get("KOR_TRAVEL_WEATHER_TEST_VALKEY_URL")


@pytest.fixture
def client():
    if not VALKEY_URL:
        pytest.skip("KOR_TRAVEL_WEATHER_TEST_VALKEY_URL이 없어 Valkey 시험을 건너뛴다.")
    redis = Redis.from_url(VALKEY_URL)
    redis.flushdb()
    try:
        yield redis
    finally:
        redis.flushdb()
        redis.close()


def _items(*pairs):
    return {key: value.encode() for key, value in pairs}


def _write(store, dataset, items, **kwargs):
    return store.write_generation(
        dataset, items, source_collected_at=datetime(2026, 12, 2, tzinfo=UTC),
        source_status="ok", **kwargs,
    )


def _generations(client, dataset):
    marker = f"{DETAIL_KEY_PREFIX}:{dataset}:g:"
    return {
        key.decode()[len(marker):].rsplit(":", 1)[0]
        for key in client.scan_iter(match=marker + "*")
    }


def test_write_read_and_geo(client):
    store = DetailStateStore(client)
    result = _write(store, DATASET_LOCATIONS, _items(("a", '{"x":1}'), ("b", '{"x":2}')),
                    geo={"a": (127.0, 37.5), "b": (127.1, 37.6)})
    assert result.outcome == "swapped" and result.count == 2
    (read,) = store.read_many([(DATASET_LOCATIONS.name, ["b", "missing"])])
    assert read.status == "ok" and read.values == [b'{"x":2}', None]
    assert read.meta.generation == result.generation and read.meta.has_geo
    hits = store.nearby(DATASET_LOCATIONS.name, result.generation, lon=127.0, lat=37.5,
                        radius_m=20_000, count=10)
    assert [hit[0] for hit in hits] == ["a", "b"] and hits[0][1] < 1
    # 새 세대 키에는 TTL이 없다(교체 때 PERSIST).
    assert client.ttl(store.gen_key(DATASET_LOCATIONS.name, result.generation, "items")) == -1
    (missing,) = store.read_many([(DATASET_CURRENT.name, ["a"])])
    assert missing.status == "not_loaded" and missing.values == [None]


def test_unchanged_values_only_touch_checked_at(client):
    clock = [datetime(2026, 12, 2, tzinfo=UTC)]
    store = DetailStateStore(client, clock=lambda: clock[0])
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    clock[0] += timedelta(hours=1)
    second = store.write_generation(
        DATASET_CURRENT, _items(("a", "1")), source_collected_at=None, source_status="stale",
    )
    assert second.outcome == "unchanged" and second.generation == first.generation
    meta = store.current_meta([DATASET_CURRENT.name])[DATASET_CURRENT.name]
    assert meta.checked_at == clock[0] and meta.loaded_at == clock[0] - timedelta(hours=1)
    assert meta.source_status == "stale"


def test_swap_deletes_every_generation_except_current_and_retiring(client):
    store = DetailStateStore(client, retire_grace=60)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    second = _write(store, DATASET_CURRENT, _items(("a", "2")))
    assert second.retired == first.generation
    assert _generations(client, DATASET_CURRENT.name) == {first.generation, second.generation}
    # 물러난 세대는 grace TTL로 사라지고, 다음 교체에서는 바로 지운다(Map처럼 남지 않는다).
    assert 0 < client.ttl(store.gen_key(DATASET_CURRENT.name, first.generation, "meta")) <= 60
    third = _write(store, DATASET_CURRENT, _items(("a", "3")))
    assert _generations(client, DATASET_CURRENT.name) == {second.generation, third.generation}
    assert third.swept_keys == 2  # first 세대의 meta·items


def test_empty_set_does_not_replace_a_filled_generation_unless_allowed(client):
    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    refused = _write(store, DATASET_CURRENT, {})
    assert refused.outcome == "refused" and refused.generation == first.generation
    allowed = _write(store, DATASET_CURRENT, {}, allow_empty=True)
    assert allowed.outcome == "swapped" and allowed.count == 0
    (read,) = store.read_many([(DATASET_CURRENT.name, ["a"])])
    assert read.status == "ok" and read.values == [None] and read.meta.count == 0


def test_a_second_writer_skips_while_the_lock_is_held(client):
    store = DetailStateStore(client)
    client.set(store.lock_key(DATASET_CURRENT.name), "other-writer")
    assert _write(store, DATASET_CURRENT, _items(("a", "1"))).outcome == "locked"
    assert client.get(store.lock_key(DATASET_CURRENT.name)) == b"other-writer"


def test_pointer_change_during_write_is_a_conflict_and_leaves_no_keys(client, monkeypatch):
    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    original = store._write_keys

    def racing(dataset, generation, items, geo):
        written = original(dataset, generation, items, geo)
        client.set(store.pointer_key(DATASET_CURRENT.name), "someone-else")
        return written

    monkeypatch.setattr(store, "_write_keys", racing)
    with pytest.raises(DetailSwapConflict):
        _write(store, DATASET_CURRENT, _items(("a", "2")))
    assert _generations(client, DATASET_CURRENT.name) == {first.generation}


def test_other_schema_versions_are_removed(client):
    store = DetailStateStore(client)
    client.set("ktw:detail:v0:current:current", "old")
    client.set("other:app:key", "kept")
    _write(store, DATASET_CURRENT, _items(("a", "1")))
    assert store.retire_other_versions() == 1
    assert client.get("ktw:detail:v0:current:current") is None
    assert client.get("other:app:key") == b"kept"


def test_meta_round_trip_and_unreachable_store():
    meta = GenerationMeta(
        generation="g", dataset="current", count=1, digest="sha256:x", bytes=3,
        loaded_at=datetime(2026, 12, 2, tzinfo=UTC), checked_at=datetime(2026, 12, 2, tzinfo=UTC),
        source_collected_at=None, source_status="ok", snapshot_ids=("s",), has_geo=False,
    )
    assert GenerationMeta.loads(meta.dumps()) == meta
    store = DetailStateStore(Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2))
    with pytest.raises(DetailStoreUnavailable):
        store.read_many([(DATASET_CURRENT.name, ["a"])])
