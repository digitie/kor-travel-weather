"""승인 vector와 manifest를 늘려도 DB/JSON 입력은 별도 예산으로 거절한다."""

import json
import os
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import JSON, Column, Integer, MetaData, String, Table, create_engine, event

from kortravelweather import export_capacity as capacity
from kortravelweather.export_heads import _digest


def test_budget_matches_digest_json_utf8_and_exact_boundary():
    value = {"한글": [None, '"\\\n', Decimal("1.5"), datetime(2026, 10, 24, tzinfo=UTC)]}
    expected = len(json.dumps(
        value, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"),
    ).encode("utf-8"))
    assert capacity.MetadataBudget(expected).add(value) == expected
    assert capacity.MetadataBudget(expected).add_bounded_record(value, expected) == expected
    assert capacity.bounded_manifest_digest(value, expected) == _digest(value)
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.bounded_manifest_digest(value, expected - 1)
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.MetadataBudget().add_bounded_record(value, expected - 1)
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.MetadataBudget(expected - 1).add(value)
    budget = capacity.MetadataBudget(expected * 2)
    budget.add(value)
    budget.add(value)
    with pytest.raises(capacity.ExportCapacityExceeded):
        budget.add(None)


def test_source_vector_is_independent_of_location_cohort_and_artifact_caps():
    from kortravelweather.export_inventory_selection import MAX_SELECTED_ROWS
    from kortravelweather.export_snapshots import MAX_PAGE_BYTES, MAX_SNAPSHOT_LOCATIONS

    assert capacity.MAX_SOURCE_SCOPES == 8192
    assert MAX_SNAPSHOT_LOCATIONS == 5000 and MAX_SELECTED_ROWS == 20000
    assert MAX_PAGE_BYTES == 4 * 1024 * 1024
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.read_generation_refs(None, None, map(str, range(8193)))


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), "\ud800", {1: 1, "a": 2}])
def test_invalid_json_is_a_capacity_error(invalid):
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.MetadataBudget().add(invalid)
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.MetadataBudget().add_bounded_record(invalid, capacity.MAX_SCOPE_PLAN_BYTES)
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.bounded_manifest_digest(invalid, capacity.MAX_MANIFEST_BYTES)


@pytest.fixture
def refs_connection():
    engine = create_engine(os.environ["KOR_TRAVEL_WEATHER_TEST_DATABASE_URL"])
    metadata = MetaData()
    table = Table(
        "capacity_" + uuid.uuid4().hex, metadata,
        Column("generation_id", String(36), primary_key=True),
        Column("ordinal", Integer, primary_key=True),
        Column("artifact_digest", String(64), nullable=False),
        Column("byte_count", Integer, nullable=False),
        Column("point_count", Integer, nullable=False),
        Column("location_ids", JSON), prefixes=["TEMPORARY"],
    )
    with engine.connect() as connection, connection.begin():
        table.create(connection)
        yield connection, table
    engine.dispose()


def ref_row(generation="generation", ordinal=0, locations=None):
    return dict(generation_id=generation, ordinal=ordinal, artifact_digest="d" * 64,
                byte_count=1024, point_count=1, location_ids=locations)


def test_pg_server_cursor_uses_bounded_ref_buffer_and_legacy_null_projection(refs_connection):
    connection, table = refs_connection
    rows = [ref_row(ordinal=n, locations=[f"장소-{n}"]) for n in range(130)]
    rows.append(ref_row("legacy", locations=None))
    connection.execute(table.insert(), rows)
    observed = []

    def inspect_cursor(connection, cursor, statement, parameters, context, many):
        if context.execution_options.get("stream_results"):
            observed.append((bool(cursor.name), context.execution_options["yield_per"]))

    event.listen(connection.engine, "before_cursor_execute", inspect_cursor)
    try:
        result = capacity.read_generation_refs(connection, table, ["generation", "legacy"])
    finally:
        event.remove(connection.engine, "before_cursor_execute", inspect_cursor)
    assert observed == [(True, 256)]
    assert capacity.REF_FETCH_ROWS * capacity.MAX_REF_LOCATION_BYTES <= 16 * 1024 * 1024
    assert result["generation"] == rows[:-1]
    assert result["legacy"][0]["location_ids"] is None
    assert connection.exec_driver_sql("SELECT 1").scalar() == 1


@pytest.mark.parametrize("boundary", ["locations", "rows", "bytes"])
def test_pg_oversized_refs_fail_closed_and_close_cursor(refs_connection, monkeypatch, boundary):
    connection, table = refs_connection
    locations = ["x" * (capacity.MAX_REF_LOCATION_BYTES + 1)] if boundary == "locations" else ["a"]
    connection.execute(table.insert(), [ref_row(ordinal=n, locations=locations) for n in range(2)])
    if boundary == "rows":
        monkeypatch.setattr(capacity, "MAX_GENERATION_REFS", 1)
    elif boundary == "bytes":
        original = capacity.MetadataBudget
        monkeypatch.setattr(capacity, "MetadataBudget", lambda: original(1))
    with pytest.raises(capacity.ExportCapacityExceeded):
        capacity.read_generation_refs(connection, table, ["generation"])
    assert connection.exec_driver_sql("SELECT 1").scalar() == 1


def test_pg_server_cursor_fetch_loop_stops_for_a_disconnected_request(refs_connection):
    from kortravelweather.export_cancellation import (
        ExportCancellation,
        ExportRequestCancelled,
        export_cancellation,
    )

    connection, table = refs_connection
    connection.execute(table.insert(), [ref_row(ordinal=n, locations=["a"]) for n in range(300)])
    gone = ExportCancellation()

    # DECLARE 직후에 끊긴다. 이어지는 FETCH는 SQL hook을 거치지 않아 읽기 loop가 확인한다.
    def disconnect(_connection, _cursor, _statement, _parameters, context, _many):
        if context.execution_options.get("stream_results"):
            gone.mark_disconnected()

    event.listen(connection.engine, "after_cursor_execute", disconnect)
    try:
        with export_cancellation(gone), pytest.raises(ExportRequestCancelled) as stopped:
            capacity.read_generation_refs(connection, table, ["generation"])
    finally:
        event.remove(connection.engine, "after_cursor_execute", disconnect)
    assert stopped.value.stage == "sql"
    assert connection.exec_driver_sql("SELECT 1").scalar() == 1  # cursor를 닫고 연결은 그대로다.


@pytest.mark.parametrize("failure", [None, "missing", "oversized", "total_budget"])
def test_pg_scope_plans_bounded_once_per_attempt(refs_connection, monkeypatch, failure):
    connection, refs = refs_connection
    plans = Table(
        "plans_" + uuid.uuid4().hex, refs.metadata,
        Column("attempt_id", String(36), primary_key=True), Column("descriptor", JSON),
        prefixes=["TEMPORARY"],
    )
    plans.create(connection)
    value = {
        "location_ids": [str(uuid.UUID(int=n+1)) for n in range(1000)], "한글": ["서울", '"\\\n']
    }
    if failure == "oversized":
        value["oversized"] = "x" * (capacity.MAX_SCOPE_PLAN_BYTES + 1)
    connection.execute(plans.insert(), [{"attempt_id": part, "descriptor": value}
                                       for part in ["land", "temperature"]])
    wanted = ["land", "temperature"] * 1000
    observed = []

    def inspect_cursor(_connection, cursor, _statement, _parameters, context, _many):
        if context.execution_options.get("stream_results"):
            observed.append((bool(cursor.name), context.execution_options["yield_per"]))

    event.listen(connection.engine, "before_cursor_execute", inspect_cursor)
    if failure == "missing":
        wanted.append("absent")
    elif failure == "total_budget":
        original = capacity.MetadataBudget
        monkeypatch.setattr(capacity, "MetadataBudget", lambda: original(1))
    try:
        if failure:
            with pytest.raises(capacity.ExportCapacityExceeded):
                capacity.read_scope_plans(connection, plans, wanted)
        else:
            byte_sizes = {}
            assert capacity.read_scope_plans(connection, plans, wanted, byte_sizes=byte_sizes) == {
                "land": value, "temperature": value,
            }
            size = len(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                  separators=(",", ":"), allow_nan=False).encode("utf-8"))
            assert byte_sizes == {"land": size, "temperature": size}
    finally:
        event.remove(connection.engine, "before_cursor_execute", inspect_cursor)
    assert observed == [(True, 128)]
    assert capacity.PLAN_FETCH_ROWS * capacity.MAX_SCOPE_PLAN_BYTES <= 32 * 1024 * 1024
    assert connection.exec_driver_sql("SELECT 1").scalar() == 1


def test_manifest_state_reserve_fits_fallback_marker_at_exact_limit():
    value = {"padding": ""}
    overhead = capacity.MetadataBudget().add(value)
    normal_maximum = capacity.MAX_MANIFEST_BYTES - capacity.MANIFEST_STATE_RESERVE
    value["padding"] = "x" * (normal_maximum - overhead)
    assert capacity.MetadataBudget(normal_maximum).add(value) == normal_maximum
    assert capacity.bounded_manifest_digest(value, normal_maximum) == _digest(value)
    capacity.MetadataBudget().add(dict(value, capacity_limited=True))


@pytest.mark.parametrize("isolation,batches", [("REPEATABLE READ", 3), ("READ COMMITTED", 1)])
def test_ref_statement_limit_requires_one_snapshot_and_keeps_global_budget(
    weather_test_database_url, monkeypatch, isolation, batches,
):
    monkeypatch.setattr(capacity, "KEY_LOOKUP_BATCH", 1)
    engine = create_engine(weather_test_database_url)
    calls = []

    def inspect(_c, _cur, _sql, _params, ctx, _many):
        if ctx.execution_options.get("stream_results"):
            calls.append(ctx.execution_options["yield_per"])

    event.listen(engine, "before_cursor_execute", inspect)
    with engine.connect().execution_options(isolation_level=isolation) as conn, conn.begin():
        table = Table(
            "refs_" + uuid.uuid4().hex, MetaData(),
            Column("generation_id", String, primary_key=True),
            Column("ordinal", Integer, primary_key=True), Column("artifact_digest", String),
            Column("byte_count", Integer), Column("point_count", Integer),
            Column("location_ids", JSON), prefixes=["TEMPORARY"],
        )
        table.create(conn)
        rows = [ref_row(key, n, [key]) for key in "abc" for n in (0, 1)]
        conn.execute(table.insert(), rows[::-1])
        keys = ["c", "a", "b", "a"]
        result = capacity.read_generation_refs(conn, table, keys)
        assert result == {key: [r for r in rows if r["generation_id"] == key] for key in "abc"}
        assert calls == [capacity.REF_FETCH_ROWS] * batches
        monkeypatch.setattr(capacity, "MAX_GENERATION_REFS", 5)
        with pytest.raises(capacity.ExportCapacityExceeded):
            capacity.read_generation_refs(conn, table, keys)
        monkeypatch.setattr(capacity, "MAX_GENERATION_REFS", 6)
        budget = capacity.MetadataBudget
        limit = budget().add_bounded_record(rows[0], 1024) * 5
        monkeypatch.setattr(capacity, "MetadataBudget", lambda: budget(limit))
        with pytest.raises(capacity.ExportCapacityExceeded):
            capacity.read_generation_refs(conn, table, keys)
        assert conn.exec_driver_sql("SELECT 1").scalar() == 1
    engine.dispose()
