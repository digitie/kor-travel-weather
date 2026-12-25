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
                    geo={"geo": {"a": (127.0, 37.5), "b": (127.1, 37.6)},
                         "geo_station": {"b": (127.1, 37.6)}})
    assert result.outcome == "swapped" and result.count == 2
    (read,) = store.read_many([(DATASET_LOCATIONS.name, ["b", "missing"])])
    assert read.status == "ok" and read.values == [b'{"x":2}', None]
    assert read.meta.generation == result.generation and read.meta.has_geo
    hits = store.nearby(DATASET_LOCATIONS.name, result.generation, lon=127.0, lat=37.5,
                        radius_m=20_000, count=10)
    assert [hit[0] for hit in hits] == ["a", "b"] and hits[0][1] < 1
    stations = store.nearby(DATASET_LOCATIONS.name, result.generation, lon=127.0, lat=37.5,
                            radius_m=20_000, count=10, part="geo_station")
    assert [hit[0] for hit in stations] == ["b"]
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


def test_swap_leaves_no_ttl_less_generation_and_never_cuts_the_grace(client):
    store = DetailStateStore(client, retire_grace=60)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    second = _write(store, DATASET_CURRENT, _items(("a", "2")))
    assert second.retired == first.generation
    assert _generations(client, DATASET_CURRENT.name) == {first.generation, second.generation}
    first_meta = store.gen_key(DATASET_CURRENT.name, first.generation, "meta")
    assert 0 < client.ttl(first_meta) <= 60
    # 값이 같은 확인(unchanged)과 다음 교체도 grace 중인 세대를 끊지 않는다 — TTL로 사라진다.
    assert _write(store, DATASET_CURRENT, _items(("a", "2"))).outcome == "unchanged"
    third = _write(store, DATASET_CURRENT, _items(("a", "3")))
    assert 0 < client.ttl(first_meta) <= 60
    # TTL 없이 포인터 밖에 남은 세대(누수)는 교체 때 지운다.
    orphan = store.gen_key(DATASET_CURRENT.name, "orphan", "items")
    client.hset(orphan, "a", "x")
    fourth = _write(store, DATASET_CURRENT, _items(("a", "4")))
    assert client.exists(orphan) == 0 and fourth.swept_keys >= 1
    for generation in _generations(client, DATASET_CURRENT.name) - {fourth.generation}:
        key = store.gen_key(DATASET_CURRENT.name, generation, "meta")
        assert client.ttl(key) > 0 or client.exists(key) == 0, generation
    assert third.generation in _generations(client, DATASET_CURRENT.name)

def test_source_times_follow_every_check_and_missing_means_unknown(client):
    store = DetailStateStore(client)

    def read():
        (result,) = store.read_many([(DATASET_CURRENT.name, ["a", "b"])])
        assert result.status == "ok" and result.values == [b"1", b"2"]
        return result.sources

    items = _items(("a", "1"), ("b", "2"))
    first = _write(store, DATASET_CURRENT, items, sources={"a": b"old", "b": b"old"})
    key = store.gen_key(DATASET_CURRENT.name, first.generation, "sources")
    assert read() == [b"old", b"old"] and client.ttl(key) == -1
    # 값이 같아도 받은 시각은 바뀐다. 더는 알 수 없는 위치에 옛 시각을 남기지 않는다.
    assert _write(store, DATASET_CURRENT, items, sources={"a": b"new"}).outcome == "unchanged"
    assert read() == [b"new", None] and client.ttl(key) == -1
    assert _write(store, DATASET_CURRENT, items).outcome == "unchanged"
    assert read() == [None, None]
    # 물러난 세대의 시각도 함께 사라진다.
    _write(store, DATASET_CURRENT, items, sources={"a": b"new"})
    _write(store, DATASET_CURRENT, _items(("a", "3")))
    assert 0 < client.ttl(key) <= 120


def test_empty_set_does_not_replace_a_filled_generation_unless_allowed(client):
    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    refused = _write(store, DATASET_CURRENT, {})
    assert refused.outcome == "refused" and refused.generation == first.generation
    allowed = _write(store, DATASET_CURRENT, {}, allow_empty=True)
    assert allowed.outcome == "swapped" and allowed.count == 0
    (read,) = store.read_many([(DATASET_CURRENT.name, ["a"])])
    assert read.status == "ok" and read.values == [None] and read.meta.count == 0


def test_a_second_writer_skips_while_the_lock_is_held_and_fails_on_a_stale_lock(client):
    store = DetailStateStore(client, lock_ttl=1500, lock_max_hold=1200)
    lock = store.lock_key(DATASET_CURRENT.name)
    client.set(lock, "other-writer", ex=1500)
    assert _write(store, DATASET_CURRENT, _items(("a", "1"))).outcome == "locked"
    assert client.get(lock) == b"other-writer"
    # 잠금이 run 상한(1200초)보다 오래 쥐어져 있다 — 정규 run이 빠지므로 실패로 알린다.
    client.set(lock, "stuck-writer", ex=200)
    assert _write(store, DATASET_CURRENT, _items(("a", "1"))).outcome == "locked_stale"
    with pytest.raises(ValueError):
        DetailStateStore(client, lock_ttl=100, lock_max_hold=200)

def test_pointer_change_during_write_is_a_conflict_and_leaves_no_keys(client, monkeypatch):
    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    original = store._write_keys

    def racing(*args):
        written = original(*args)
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


def test_a_lost_swap_reply_keeps_the_new_live_generation(client, monkeypatch):
    """교체 스크립트는 돌았는데 응답만 잃었다 — 새 세대가 지금 세대이므로 지우면 안 된다."""
    from redis.exceptions import ConnectionError as RedisConnectionError

    store = DetailStateStore(client)
    _write(store, DATASET_CURRENT, _items(("a", "1")))
    real = store._flip

    def lost_reply(*args, **kwargs):
        real(*args, **kwargs)
        raise RedisConnectionError("reply lost")

    monkeypatch.setattr(store, "_flip", lost_reply)
    result = _write(store, DATASET_CURRENT, _items(("a", "2")))
    assert result.outcome == "swapped"
    (read,) = store.read_many([(DATASET_CURRENT.name, ["a"])])
    assert read.status == "ok" and read.values == [b"2"]
    assert read.meta.generation == result.generation


def test_a_swap_that_never_ran_discards_only_its_own_keys(client, monkeypatch):
    from redis.exceptions import ConnectionError as RedisConnectionError

    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))

    def never_ran(*args, **kwargs):
        raise RedisConnectionError("down")

    monkeypatch.setattr(store, "_flip", never_ran)
    with pytest.raises(DetailStoreUnavailable):
        _write(store, DATASET_CURRENT, _items(("a", "2")))
    assert _generations(client, DATASET_CURRENT.name) == {first.generation}
    (read,) = store.read_many([(DATASET_CURRENT.name, ["a"])])
    assert read.values == [b"1"]


def test_unknown_swap_outcome_leaves_keys_to_the_build_ttl(client, monkeypatch):
    """교체 실패 뒤 포인터도 못 읽으면 아무 것도 지우지 않는다(살아 있을지 모르는 세대 보호)."""
    from redis.exceptions import ConnectionError as RedisConnectionError

    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    real_get = client.get
    calls = {"flip": False}

    def never_ran(*args, **kwargs):
        calls["flip"] = True
        raise RedisConnectionError("down")

    def get(key):
        if calls["flip"]:
            raise RedisConnectionError("still down")
        return real_get(key)

    monkeypatch.setattr(store, "_flip", never_ran)
    monkeypatch.setattr(client, "get", get)
    with pytest.raises(DetailStoreUnavailable):
        _write(store, DATASET_CURRENT, _items(("a", "2")))
    monkeypatch.setattr(client, "get", real_get)
    generations = _generations(client, DATASET_CURRENT.name)
    assert first.generation in generations and len(generations) == 2
    new = (generations - {first.generation}).pop()
    assert 0 < client.ttl(store.gen_key(DATASET_CURRENT.name, new, "meta")) <= 3_600


def test_a_corrupt_meta_reads_as_missing_and_the_writer_replaces_it(client):
    store = DetailStateStore(client)
    first = _write(store, DATASET_CURRENT, _items(("a", "1")))
    client.set(store.gen_key(DATASET_CURRENT.name, first.generation, "meta"), "{not json")
    assert store.current_meta([DATASET_CURRENT.name]) == {DATASET_CURRENT.name: None}
    (read,) = store.read_many([(DATASET_CURRENT.name, ["a"])])
    assert read.status == "unavailable"
    again = _write(store, DATASET_CURRENT, _items(("a", "1")))
    assert again.outcome == "swapped" and again.generation != first.generation
