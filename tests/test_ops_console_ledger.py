"""공용 운영 콘솔 원장·저장 표를 실제 PostgreSQL에서 weather 드라이버(psycopg)로 확인한다.

common P0 시험은 asyncpg로 돌았다. weather는 SQLAlchemy + psycopg라서, 얼린 DDL(0059)과 common
런타임
도우미(``emit_event``·``read_live_cursor``·``purge_ledger``·``ActionStore``)가 이 드라이버 조합에서
그대로
도는지(``%``가 든 plpgsql 본문, ``CAST(:x AS jsonb)`` 바인드, deferred trigger)를 본다.

weather 고유: 원장 잠금은 **이벤트를 낸 transaction의 commit 꼬리에서만** 잡힌다. 이벤트를 내지 않는
고빈도 쓰기(``weather_values`` COPY·보존 정리)는 원장 잠금이 잡혀 있어도 기다리지 않아야 한다.
"""

from __future__ import annotations

import asyncio
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from kortravelcommon.ops.action_store import ActionStore
from kortravelcommon.ops.events import LedgerConfig, emit_event, purge_ledger, read_live_cursor
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue
from kortravelweather.ops_console import (
    OPS_CONSOLE_LEDGER_KEY,
    OPS_CONSOLE_NAMESPACE,
    OPS_CONSOLE_SCHEMA,
    ensure_ops_console_schema,
    reset_ops_console_after_restore,
)
from kortravelweather.repository import WeatherRepository

S = OPS_CONSOLE_SCHEMA
_CFG = LedgerConfig(namespace_key=OPS_CONSOLE_NAMESPACE, schema=S)
_EMIT_SIGNATURE = f"{S}.emit_event(text, text, text, jsonb, text, text)"


@pytest.fixture
def schema_ready(weather_test_database_url: str) -> Iterator[str]:
    # CI는 alembic head(0059)로, 로컬 fresh DB는 create_schema로 원장을 만든다.
    repository = WeatherRepository(weather_test_database_url)
    try:
        repository.create_schema()
        try:
            yield weather_test_database_url
        finally:
            with repository.engine.begin() as conn:
                conn.execute(text(
                    f"TRUNCATE {S}.ops_event, {S}.ops_event_pending, "
                    f"{S}.ops_event_txmark, {S}.ops_action"
                ))
    finally:
        repository.engine.dispose()


@pytest.fixture
async def engine(schema_ready: str) -> AsyncIterator[AsyncEngine]:
    eng = create_async_engine(schema_ready)
    try:
        yield eng
    finally:
        await eng.dispose()


async def _events(engine: AsyncEngine, key: str) -> list[tuple[int, str, dict[str, object]]]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(f"SELECT seq, kind, data FROM {S}.ops_event WHERE key = :k ORDER BY seq"),
            {"k": key},
        )
        return [(int(r[0]), str(r[1]), dict(r[2])) for r in rows]


async def _events_in(conn: AsyncConnection, key: str) -> int:
    value = await conn.scalar(text(f"SELECT count(*) FROM {S}.ops_event WHERE key = :k"),
                              {"k": key})
    return int(value or 0)


async def test_emit_lands_at_commit_with_seq_and_rollback_leaves_nothing(
    engine: AsyncEngine,
) -> None:
    key = f"ops-{uuid.uuid4().hex}"
    async with engine.begin() as conn:
        before = int(await read_live_cursor(conn, S))
        await emit_event(conn, S, topic="x.weather.test", key=key, kind="a",
                         data={"n": 1, "serviceKey": "abc"})
        await emit_event(conn, S, topic="x.weather.test", key=key, kind="b", data={"n": 2})
        # commit 전에는 원장에 없다(pending → commit 직전 deferred trigger가 옮긴다).
        assert await _events_in(conn, key) == 0
    rows = await _events(engine, key)
    assert [kind for _, kind, _ in rows] == ["a", "b"]
    assert rows[0][0] > before and rows[1][0] > rows[0][0]
    assert rows[0][2] == {"n": 1, "serviceKey": "[REDACTED]"}  # 저장 전 가림
    async with engine.connect() as conn:
        assert int(await read_live_cursor(conn, S)) >= rows[1][0]
        assert await conn.scalar(text(f"SELECT count(*) FROM {S}.ops_event_pending")) == 0

    rolled = f"ops-{uuid.uuid4().hex}"
    async with engine.connect() as conn:
        trans = await conn.begin()
        await emit_event(conn, S, topic="x.weather.test", key=rolled, kind="a", data={})
        await trans.rollback()
    assert await _events(engine, rolled) == []


async def test_dedupe_key_absorbs_replays(engine: AsyncEngine) -> None:
    key = f"ops-{uuid.uuid4().hex}"
    for _ in range(2):
        async with engine.begin() as conn:
            await emit_event(conn, S, topic="x.weather.test", key=key, kind="a", data={},
                             dedupe_key=f"dedupe:{key}")
    assert len(await _events(engine, key)) == 1


async def test_action_store_roundtrip_and_audit_guard(engine: AsyncEngine) -> None:
    store = ActionStore(engine, _CFG, fingerprint_key=b"k" * 32)
    actor = f"ops-{uuid.uuid4().hex[:8]}"
    action_id = str(uuid.uuid4())
    body = {"action": "failure.ack", "target": {"kind": "signature", "id": "v1:abc"},
            "reason": None, "confirm_text": None, "params": {"memo": "token=secret"},
            "dry_run": False}
    begun = await store.begin(actor=actor, action_id=action_id, body=body, tier=0)
    assert begun.kind == "new" and begun.token is not None
    record = await store.complete(actor=actor, action_id=action_id, token=begun.token,
                                  result="accepted", http_status=200)
    assert record is not None and record.result == "accepted"
    assert record.params == {"memo": "token=[REDACTED]"}
    replay = await store.begin(actor=actor, action_id=action_id, body=body, tier=0)
    assert replay.kind == "replay"
    assert [k for _, k, _ in await _events(engine, f"{actor}:{action_id}")] == ["action.accepted"]
    with pytest.raises(Exception, match="허용되지 않는 상태 전이"):
        async with engine.begin() as conn:
            await conn.execute(
                text(f"UPDATE {S}.ops_action SET state = 'in_progress' "
                     "WHERE actor = :a AND action_id = CAST(:i AS uuid)"),
                {"a": actor, "i": action_id},
            )


async def test_purge_ledger_keeps_recent_rows(engine: AsyncEngine) -> None:
    key = f"ops-{uuid.uuid4().hex}"
    async with engine.begin() as conn:
        await emit_event(conn, S, topic="x.weather.test", key=key, kind="a", data={})
    purged, _ = await purge_ledger(engine, S, keep=timedelta(hours=24))
    rows = await _events(engine, key)
    assert len(rows) == 1 and rows[0][0] > purged


def test_ensure_schema_is_idempotent(schema_ready: str) -> None:
    sync = create_engine(schema_ready)
    try:
        assert ensure_ops_console_schema(sync) is False
    finally:
        sync.dispose()


def test_reset_after_restore_rotates_ledger_reseeds_and_revokes(schema_ready: str) -> None:
    sync = create_engine(schema_ready)
    try:
        with sync.connect() as conn:
            before = conn.scalar(text(f"SELECT ledger_id FROM {S}.ops_event_watermark"))
        # 백업에 원장 데이터는 있지만 singleton·sequence와 REVOKE가 빠졌다.
        with sync.begin() as conn:
            conn.execute(text(
                f"SELECT {S}.emit_event('x.weather.test', 'restore', 'before', '{{}}'::jsonb)"
            ))
        with sync.begin() as conn:
            conn.execute(text(f"ALTER SEQUENCE {S}.ops_event_seq RESTART WITH 1"))
            conn.execute(text(f"DELETE FROM {S}.ops_event_watermark"))
            conn.execute(text(f"DELETE FROM {S}.ops_bridge_state"))
            conn.execute(text(f"GRANT EXECUTE ON FUNCTION {_EMIT_SIGNATURE} TO PUBLIC"))
        try:
            assert reset_ops_console_after_restore(sync) is True
            with sync.connect() as conn:
                row = conn.execute(text(
                    "SELECT ledger_id, purged_through, "
                    f"(SELECT COALESCE(max(seq), 0) FROM {S}.ops_event) "
                    f"FROM {S}.ops_event_watermark"
                )).one()
                bridge = conn.scalar(text(f"SELECT count(*) FROM {S}.ops_bridge_state"))
                public_exec = conn.scalar(text(
                    f"SELECT has_function_privilege('public', '{_EMIT_SIGNATURE}', 'EXECUTE')"
                ))
            assert row[0] != before
            assert row[1] == row[2]  # 남은 원장의 최대 seq부터 — 옛 번호를 다시 내주지 않는다
            assert bridge == 1
            assert public_exec is False
            with sync.begin() as conn:
                conn.execute(text(
                    f"SELECT {S}.emit_event('x.weather.test', 'restore', 'after', '{{}}'::jsonb)"
                ))
            with sync.connect() as conn:
                repaired = conn.execute(text(
                    f"SELECT seq FROM {S}.ops_event WHERE key = 'restore' AND kind = 'after'"
                )).scalar_one()
            assert repaired > row[2]
        finally:
            with sync.begin() as conn:
                conn.execute(text(
                    f"INSERT INTO {S}.ops_bridge_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING"
                ))
    finally:
        sync.dispose()


async def test_non_emitting_hot_path_never_waits_on_the_ledger_lock(
    engine: AsyncEngine, schema_ready: str,
) -> None:
    """원장 잠금을 다른 세션이 쥐고 있어도 이벤트를 내지 않는 쓰기는 바로 commit한다.

    weather 고빈도 쓰기(``weather_values`` COPY·partition·보존)는 ``emit_event``를 부르지 않는다. 그
    transaction은 txmark 행을 만들지 않으므로 deferred 반영 trigger가 돌지 않고 원장 잠금을 잡지
    않는다.
    같은 순간 이벤트를 낸 transaction은 commit에서 잠금을 기다린다(직렬화는 이벤트를 낸 쪽에만
    있다).
    """
    sync = create_engine(schema_ready)
    holder = sync.connect()
    holder.execute(text("SELECT pg_advisory_lock(:ns, :k)"),
                   {"ns": OPS_CONSOLE_NAMESPACE, "k": OPS_CONSOLE_LEDGER_KEY})
    emitter_done = threading.Event()
    key = f"ops-{uuid.uuid4().hex}"

    async def emit_and_commit() -> None:
        async with engine.begin() as conn:
            await emit_event(conn, S, topic="x.weather.test", key=key, kind="a", data={})
        emitter_done.set()

    try:
        emitter = asyncio.create_task(emit_and_commit())
        # 이벤트를 낸 transaction이 원장 잠금을 기다리기 시작할 때까지.
        for _ in range(100):
            with sync.connect() as probe:
                waiting = probe.scalar(text(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                    "AND classid = :ns AND objid = :k"
                ), {"ns": OPS_CONSOLE_NAMESPACE, "k": OPS_CONSOLE_LEDGER_KEY})
            if waiting:
                break
            await asyncio.sleep(0.05)
        assert waiting == 1
        assert not emitter_done.is_set()

        # 실제 fact 쓰기 경로(``upsert_values`` — partition 표 COPY)가 잠금과 무관하게 commit한다.
        repo = WeatherRepository(schema_ready)
        repo.upsert_location(WeatherLocation(location_id="ops-hot", name="H", latitude=37,
                                             longitude=127, nx=1, ny=1))
        repo.record_source(source_record_key="ops-hot-sr", provider="p", dataset_key="d",
                           source_entity_type="weather_response", source_entity_id="ops-hot",
                           payload={"rows": []})
        issued = datetime(2026, 1, 1, tzinfo=UTC)
        values = [
            WeatherValue(location_id="ops-hot", provider="p", dataset_key="d",
                         weather_domain="forecast", forecast_style=ForecastStyle.SHORT,
                         metric_key="TMP", issued_at=issued, valid_at=issued + timedelta(hours=i),
                         target_at=issued + timedelta(hours=i), value_number=Decimal(i),
                         payload={}, source_record_key="ops-hot-sr")
            for i in range(200)
        ]
        started = time.monotonic()
        assert repo.upsert_values(values) == 200
        assert time.monotonic() - started < 5
        assert not emitter_done.is_set()
    finally:
        holder.execute(text("SELECT pg_advisory_unlock(:ns, :k)"),
                       {"ns": OPS_CONSOLE_NAMESPACE, "k": OPS_CONSOLE_LEDGER_KEY})
        holder.close()
        await asyncio.wait_for(emitter, timeout=10)
        sync.dispose()
    assert len(await _events(engine, key)) == 1


def test_reset_advances_sequence_past_a_restored_purge_watermark(schema_ready: str) -> None:
    sync = create_engine(schema_ready)
    try:
        with sync.begin() as conn:
            original = conn.execute(text(
                f"SELECT purged_through FROM {S}.ops_event_watermark WHERE id = 1"
            )).scalar_one()
            floor = conn.execute(text(
                f"UPDATE {S}.ops_event_watermark SET purged_through = "
                f"GREATEST(purged_through, (SELECT last_value FROM {S}.ops_event_seq)) + 10 "
                "WHERE id = 1 RETURNING purged_through"
            )).scalar_one()
        try:
            assert reset_ops_console_after_restore(sync)
            with sync.begin() as conn:
                conn.execute(text(
                    f"SELECT {S}.emit_event('x.weather.test', 'purge-floor', "
                    "'after', '{}'::jsonb)"
                ))
            with sync.connect() as conn:
                seq = conn.execute(text(
                    f"SELECT seq FROM {S}.ops_event WHERE key = 'purge-floor'"
                )).scalar_one()
            assert seq > floor
        finally:
            with sync.begin() as conn:
                conn.execute(
                    text(
                        f"UPDATE {S}.ops_event_watermark SET purged_through = :floor WHERE id = 1"
                    ),
                    {"floor": original},
                )
    finally:
        sync.dispose()
