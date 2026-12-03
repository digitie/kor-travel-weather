"""0049: 운영에서 읽히지 않은 ``ix_weather_current_values_location_style_target`` 제거.

- 왕복·멱등·INVALID 재빌드·같은 이름 다른 정의 거부·열린 transaction 뒤의 긴 대기.
- ``(location_id, forecast_style)`` prefix로 거르는 두 조회(위치 목록의 종류 EXISTS,
  ``timeline`` 종류 필터)가 이 색인 없이도 seq scan 없이 남은 색인으로 위치를 조건 삼아 읽는지 —
  구조만 본다. 비용·buffer·시간 비교는 PR #335 본문의 근거다.
"""

from __future__ import annotations

import importlib.util
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import event, text

from kortravelweather.models import WeatherLocation
from kortravelweather.repository import WeatherRepository

INDEX = "ix_weather_current_values_location_style_target"
CREATE = (
    f"CREATE INDEX {INDEX} ON weather_current_values "
    "(location_id, forecast_style, target_at, value_id)"
)


def _migration() -> Any:
    path = Path("alembic/versions/0049_current_style_index_drop.py")
    spec = importlib.util.spec_from_file_location("current_style_index_drop", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _state(engine: Any) -> tuple[int, bool, str] | None:
    with engine.connect() as connection:
        row = connection.execute(text(
            "SELECT c.oid::int, i.indisvalid, pg_get_indexdef(c.oid) FROM pg_class c "
            "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname = :name"
        ), {"name": INDEX}).one_or_none()
    return None if row is None else (row[0], row[1], row[2])


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    with repository.engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {INDEX}"))
    yield repository
    with repository.engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {INDEX}"))
    repository.engine.dispose()


def _run(repository: WeatherRepository, step: str) -> None:
    module = _migration()
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        getattr(module, step)()


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0048_export_fresh_indexes"
    assert module.CONCURRENT_LOCK_TIMEOUT_MS >= 300_000


def test_drop_is_idempotent_and_downgrade_rebuilds_the_0007_definition(repository) -> None:
    _run(repository, "upgrade")  # 이미 없으면 그대로 끝난다.
    assert _state(repository.engine) is None
    _run(repository, "downgrade")
    rebuilt = _state(repository.engine)
    assert rebuilt is not None and rebuilt[1] is True
    assert rebuilt[2].endswith("USING btree (location_id, forecast_style, target_at, value_id)")
    _run(repository, "downgrade")  # 유효한 색인은 다시 만들지 않는다.
    assert _state(repository.engine) == rebuilt
    with repository.engine.begin() as connection:
        # 중단된 CONCURRENTLY 빌드가 남기는 모양.
        connection.execute(text(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(:name)"
        ), {"name": INDEX})
    _run(repository, "downgrade")
    again = _state(repository.engine)
    assert again is not None and again[1] is True and again[0] != rebuilt[0]
    _run(repository, "upgrade")
    assert _state(repository.engine) is None


@pytest.mark.parametrize("step", ["upgrade", "downgrade"])
@pytest.mark.parametrize(
    "definition",
    [
        "(location_id, forecast_style, target_at)",
        "(location_id, forecast_style, target_at DESC, value_id)",
        "(location_id, forecast_style, target_at, value_id) WHERE metric_key = 'TMP'",
    ],
)
def test_a_same_named_index_with_another_definition_is_refused(
    repository, step: str, definition: str,
) -> None:
    with repository.engine.begin() as connection:
        connection.execute(text(f"CREATE INDEX {INDEX} ON weather_current_values {definition}"))
    before = _state(repository.engine)
    with pytest.raises(RuntimeError, match="충돌"):
        _run(repository, step)
    assert _state(repository.engine) == before  # 지우지도 다시 만들지도 않는다.


def test_concurrent_statements_wait_long_for_old_transactions(repository) -> None:
    """CONCURRENTLY의 virtualxid 대기도 lock_timeout을 받는다 — 5초가 아니라 300초로 기다린다."""
    with repository.engine.begin() as connection:
        connection.execute(text(CREATE))
    started = threading.Event()

    def hold() -> None:
        with repository.engine.begin() as connection:
            connection.execute(text("SELECT 1 FROM weather_current_values LIMIT 1"))
            started.set()
            time.sleep(6)

    holder = threading.Thread(target=hold)
    holder.start()
    started.wait(5)
    try:
        _run(repository, "upgrade")
    finally:
        holder.join()
    assert _state(repository.engine) is None
    with repository.engine.connect() as connection:
        assert connection.scalar(text("SHOW lock_timeout")) != "5min"


def _seed(repository: WeatherRepository, *, locations: int, slots: int) -> datetime:
    """위치 × 형식 4개 × 지표 10개 × 시각 ``slots``의 포인터(운영처럼 형식이 섞인 위치 slice)."""
    now = datetime(2026, 12, 3, tzinfo=UTC)
    for number in range(locations):
        location = f"style-{number}"
        repository.upsert_location(WeatherLocation(
            location_id=location, name=location, latitude=37, longitude=127,
        ))
    repository.record_source(
        source_record_key="style-drop", provider="kma", dataset_key="kma",
        source_entity_type="response", source_entity_id="style-drop", payload={},
        fetched_at=now,
    )
    with repository.engine.begin() as connection:
        connection.exec_driver_sql("SET LOCAL statement_timeout = 60000")
        connection.execute(text("""
            INSERT INTO weather_values
            (value_id, location_id, provider, dataset_key, weather_domain, forecast_style,
             metric_key, value_number, target_at, known_at, collected_at,
             normalization_version, source_record_key)
            SELECT 'style-'||l||'-'||style||'-'||metric||'-'||slot, 'style-'||l, 'kma',
                   'kma_'||style, 'weather', style, metric, slot,
                   :now + slot * interval '1 hour', :now, :now, 'fixture', 'style-drop'
            FROM generate_series(0, :locations - 1) l CROSS JOIN generate_series(0, :slots - 1) slot
            CROSS JOIN unnest(ARRAY['observed', 'nowcast', 'ultra_short', 'short']) style
            CROSS JOIN unnest(ARRAY['TMP','SKY','PTY','POP','REH','WSD','PCP','SNO','UUU','VVV'])
                metric
        """), {"now": now, "locations": locations, "slots": slots})
        connection.execute(text("""
            INSERT INTO weather_current_values
            (value_id, location_id, provider, dataset_key, weather_domain, forecast_style,
             metric_key, target_at, known_at, source_record_key)
            SELECT value_id, location_id, provider, dataset_key, weather_domain, forecast_style,
                   metric_key, target_at, known_at, source_record_key
            FROM weather_values WHERE known_at = :now AND location_id LIKE 'style-%'
        """), {"now": now})
    with repository.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        c.execute(text("VACUUM ANALYZE weather_current_values"))
    return now


def _capture(repository: WeatherRepository, call) -> tuple[str, Any]:
    statements: list[tuple[str, Any]] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        if "weather_current_values" in statement:
            statements.append((statement, parameters))

    event.listen(repository.engine, "before_cursor_execute", record)
    try:
        call()
    finally:
        event.remove(repository.engine, "before_cursor_execute", record)
    assert statements, "조회가 포인터 표를 읽지 않았습니다"
    return statements[0]


#: 0049 뒤 포인터 표에 남는 색인. 계획이 이 중 하나를 써야 한다.
_REMAINING = frozenset({
    "weather_current_values_pkey",
    "uq_weather_current_values_logical_point",
    "ix_weather_current_values_location_target",
    "ix_weather_current_values_known_at_value",
    "ix_weather_current_values_alert_lookup",
    "ix_weather_current_values_location_current",
    "ix_weather_current_values_provider_marker",
    "ix_weather_current_values_marker_current",
    "ix_weather_current_values_marker_forecast",
    "ix_weather_current_values_marker_provider_current",
    "ix_weather_current_values_marker_provider_forecast",
})
_INDEX_NODES = frozenset({"Index Scan", "Index Only Scan", "Bitmap Index Scan"})


def _plan(repository: WeatherRepository, captured: tuple[str, Any]) -> dict[str, Any]:
    """비용 추정 계획만(실행하지 않는다). 직전에 통계를 새로 잡아 표본·자동 analyze 시점에 흔들리지
    않게 한다 — fixture 표(9,600행)는 ANALYZE 표본(30,000행)보다 작아 통계가 매번 같다."""
    statement, parameters = captured
    with repository.engine.connect() as connection:
        connection.execute(text("ANALYZE weather_current_values"))
        connection.execute(text("ANALYZE weather_locations"))
        return connection.exec_driver_sql(
            "EXPLAIN (FORMAT JSON) " + statement, parameters,
        ).scalar_one()[0]


def _projection_access(node: dict[str, Any]):
    """포인터 표를 읽는 마디. Bitmap Heap Scan은 그 아래 Bitmap Index Scan이 색인 이름을 갖는다."""
    if node.get("Relation Name") == "weather_current_values" or (
        node.get("Node Type") == "Bitmap Index Scan"
        and str(node.get("Index Name", "")).startswith(
            ("weather_current_values", "uq_weather_current_values", "ix_weather_current_values")
        )
    ):
        yield node
    for child in node.get("Plans", []):
        yield from _projection_access(child)


def test_style_prefix_queries_keep_an_indexed_location_plan_without_the_index(repository) -> None:
    """``(location_id, forecast_style)`` prefix 두 조회의 구조만 본다(비용·시간은 PR 본문 근거).

    색인이 없어도 포인터 표를 seq scan하지 않고, 남은 색인으로 위치를 조건 삼아 읽는다.
    """
    _seed(repository, locations=40, slots=24)
    queries = {
        "catalog_kind_exists": lambda: repository.list_locations(kinds=["short"], limit=20),
        "timeline_kind": lambda: repository.timeline("style-7", kinds=["short"], limit=500),
    }
    captured = {name: _capture(repository, call) for name, call in queries.items()}
    assert _state(repository.engine) is None  # 0049 뒤 상태(색인 없음)
    for name, sql in captured.items():
        plan = _plan(repository, sql)
        nodes = list(_projection_access(plan["Plan"]))
        shape = [
            (node["Node Type"], node.get("Index Name"), node.get("Index Cond")) for node in nodes
        ]
        assert nodes, (name, plan)
        assert all(node["Node Type"] != "Seq Scan" for node in nodes), (name, shape)
        indexed = [node for node in nodes if node["Node Type"] in _INDEX_NODES]
        assert indexed and all(node["Index Name"] in _REMAINING for node in indexed), (name, shape)
        assert any("location_id" in (node.get("Index Cond") or "") for node in indexed), (
            name, shape,
        )
