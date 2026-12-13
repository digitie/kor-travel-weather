"""0048: export fresh 조회 색인 두 개·heartbeat 색인 제거, 그리고 pg_settings를 읽지 않는 GUC 조회.

운영(odroid 2026-11-17~12-03) 근거는 migration 문서에 있다. 여기서는

- fresh run 조회가 운영처럼 치우친 자료(대부분 게시된 sealed·failed, 소수의 열린 preparing)에서
  seq scan 없이 두 partial index만 읽고, 결과가 색인 없는 정답과 같은지,
- migration 왕복·INVALID 재빌드·정의 충돌 거부,
- ``guc``가 ``pg_settings``와 같은 ms 값을 주는지, 앱 연결이 JIT을 끄는지

를 확인한다.
"""

from __future__ import annotations

import importlib.util
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text

from kortravelweather import guc
from kortravelweather.export_collector import _fresh_run_window, _publisher_heads
from kortravelweather.repository import Base, WeatherRepository

FRESH = "ix_weather_export_attempts_fresh"
#: 0057이 0056의 ``ix_weather_export_attempts_fresh_keys``를 대신한 미결 attempt
#: ``(run_id, attempt_id)`` 색인(현재 모델).
FRESH_KEYS = "ix_weather_export_attempts_pending_runs"
RECENT = "ix_weather_sync_runs_success_recent"
HEARTBEAT = "ix_weather_sync_runs_heartbeat"


def _migration() -> Any:
    path = Path("alembic/versions/0048_export_fresh_indexes.py")
    spec = importlib.util.spec_from_file_location("export_fresh_indexes_migration", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    # create_all은 이미 있는 표에 새 색인을 만들지 않는다 — 선생성 경로를 명시적으로 만든다.
    for table in Base.metadata.tables.values():
        for index in table.indexes:
            if index.name in {FRESH_KEYS, RECENT}:
                index.create(repository.engine, checkfirst=True)
    with repository.engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {HEARTBEAT}"))
        # 0048 시점의 FRESH 정의(현재 모델은 0056의 FRESH_KEYS다). 0048 시험의 "이미 있는 같은
        # 정의" 경로를 그 revision의 정의로 만든다.
        _, _, columns, predicate = _migration().INDEXES[0]
        connection.execute(text(
            f"CREATE INDEX IF NOT EXISTS {FRESH} ON weather_export_attempts "
            f"({', '.join(columns)}) WHERE {predicate}"
        ))
        connection.execute(text("TRUNCATE weather_export_attempts CASCADE"))
    yield repository
    repository.engine.dispose()


def _indexes(engine: Any) -> dict[str, tuple[int, bool, bool]]:
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT c.relname, c.oid::int, i.indisvalid, i.indisready FROM pg_class c "
            "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname = ANY(:names)"
        ), {"names": [FRESH, RECENT, HEARTBEAT]}).all()
    return {row[0]: (row[1], row[2], row[3]) for row in rows}


def _seed(repository: WeatherRepository, *, runs: int = 12000, per_run: int = 4,
          fresh_runs: int = 3) -> list[tuple[datetime, str]]:
    """운영 모양을 줄인 자료. run 수는 운영(14.7천)과 비슷하게 두어야 planner가 운영과 같은
    선택을 한다(수백 run이면 seq scan이 실제로 더 싸다). 가장 최근 SUCCESS run ``fresh_runs``개에만
    열린 후보를 둔다.

    반환값은 색인 없이 계산한 정답(최신 순 fresh run의 ``(finished_at, run_id)``)이다.
    """
    start = datetime(2026, 10, 14, tzinfo=UTC)
    run_rows, attempts = [], []
    for number in range(runs):
        status = "failed" if number % 5 == 0 else "success"
        run_rows.append({
            "run_id": f"run-{number:05d}", "status": status,
            "started_at": start + timedelta(minutes=4 * number),
            "finished_at": start + timedelta(minutes=4 * number + 3),
        })
    success = [row for row in run_rows if row["status"] == "success"]
    fresh = {row["run_id"] for row in success[-fresh_runs:]}
    for number, row in enumerate(run_rows):
        for slot in range(per_run):
            serial = number * per_run + slot
            closed = serial % 17 != 0
            if row["run_id"] in fresh:
                status, published = "preparing", None
            elif serial % 100 < 72:
                status, published = "sealed", row["finished_at"]
            else:
                status, published = "failed", None
            attempts.append({
                "attempt_id": str(uuid.uuid4()), "run_id": row["run_id"],
                "owner_id": str(uuid.uuid4()), "scope_key": f"scope-{slot}",
                "execution_mode": "native", "planned_sources": ["0" * 64],
                "plan_digest": "0" * 64, "status": status, "published_at": published,
                "plan_closed_at": row["finished_at"] if closed or row["run_id"] in fresh else None,
                "created_at": row["started_at"],
            })
    # 열렸지만 계획이 닫히지 않은 preparing(운영 230행)은 fresh가 아니다.
    for item in attempts[:50]:
        item.update(status="preparing", published_at=None, plan_closed_at=None)
    heads = _publisher_heads(repository)
    with repository.engine.begin() as connection:
        connection.execute(text("TRUNCATE weather_sync_runs CASCADE"))
        connection.execute(text(
            "INSERT INTO weather_sync_runs(run_id, provider, dataset_key, status, started_at, "
            "finished_at) VALUES (:run_id, 'kma', 'fresh-index', :status, :started_at, "
            ":finished_at)"
        ), run_rows)
        connection.execute(heads.lifecycle.attempts.insert(), attempts)
    # 운영 표는 autovacuum이 visibility map을 채워 둔다(index-only scan의 전제).
    with repository.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        connection.execute(text("VACUUM ANALYZE weather_sync_runs"))
        connection.execute(text("VACUUM ANALYZE weather_export_attempts"))
    return sorted(
        ((row["finished_at"], row["run_id"]) for row in success if row["run_id"] in fresh),
        reverse=True,
    )


def _plan(repository: WeatherRepository, query: Any) -> dict[str, Any]:
    compiled = query.compile(
        dialect=repository.engine.dialect, compile_kwargs={"render_postcompile": True},
    )
    with repository.engine.connect() as connection:
        return connection.exec_driver_sql(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + str(compiled), compiled.params,
        ).scalar_one()[0]["Plan"]


def _nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    return [node] + [child for item in node.get("Plans", []) for child in _nodes(item)]


def test_fresh_run_window_reads_two_partial_indexes_without_a_seq_scan(repository) -> None:
    with repository.engine.begin() as connection:
        connection.execute(text(f"DROP INDEX {FRESH}"))  # 현재 모델(0056) 색인만 둔다.
    expected = _seed(repository)
    heads = _publisher_heads(repository)
    query = _fresh_run_window(heads, after=None, size=2)
    with repository.engine.connect() as connection:
        rows = connection.execute(query).all()
    assert [(row.finished_at, row.run_id) for row in rows] == expected[:2]
    plan = _plan(repository, query)
    nodes = _nodes(plan)
    assert not [node for node in nodes if node["Node Type"] == "Seq Scan"], nodes
    used = {node.get("Index Name") for node in nodes}
    # run 쪽은 추정에 따라 최신 순 색인을 걷거나(운영 추정: 후보 run 수백 개) 후보 run마다
    # PK로 찾는다(추정이 정확할 때). 어느 쪽도 seq scan은 아니다.
    assert FRESH_KEYS in used and used & {RECENT, "weather_sync_runs_pkey"}, used
    # attempt heap(운영 1 GB)을 훑지 않는다: 미결 색인이 준 행(미결 attempt, 운영 약 400행)만
    # heap에서 ``status``·``plan_closed_at``을 본다(0057). 시험 자료의 미결 행은 62개다.
    fresh = [node for node in nodes if node.get("Index Name") == FRESH_KEYS]
    assert fresh and all(
        node["Node Type"] in {"Index Scan", "Index Only Scan", "Bitmap Index Scan"}
        and node["Actual Rows"] * node["Actual Loops"] <= 62
        for node in fresh
    ), fresh
    # 다음 묶음(keyset)도 같은 길로 나머지를 준다.
    after = (rows[-1].finished_at, rows[-1].run_id)
    query = _fresh_run_window(heads, after=after, size=2)
    with repository.engine.connect() as connection:
        rest = connection.execute(query).all()
    assert [(row.finished_at, row.run_id) for row in rest] == expected[2:4]
    assert not [n for n in _nodes(_plan(repository, query)) if n["Node Type"] == "Seq Scan"]


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0047_sync_skips"


def test_migration_roundtrips_and_keeps_create_all_indexes(repository) -> None:
    module = _migration()
    before = _indexes(repository.engine)
    assert set(before) == {FRESH, RECENT}
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        module.upgrade()  # create_all이 만든 같은 정의는 그대로 둔다.
        assert _indexes(repository.engine) == before
        module.downgrade()
        after_down = _indexes(repository.engine)
        assert set(after_down) == {HEARTBEAT} and after_down[HEARTBEAT][1:] == (True, True)
        module.downgrade()  # 두 번째 downgrade도 같은 상태(heartbeat 하나)다.
        assert set(_indexes(repository.engine)) == {HEARTBEAT}
        module.upgrade()
    after = _indexes(repository.engine)
    assert set(after) == {FRESH, RECENT}
    assert all(state[1:] == (True, True) for state in after.values())


def test_an_invalid_build_is_dropped_and_rebuilt(repository) -> None:
    module = _migration()
    with repository.engine.begin() as connection:
        # 중단된 CONCURRENTLY 빌드가 남기는 모양.
        connection.execute(text(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = ANY(ARRAY["
            "to_regclass(:fresh), to_regclass(:recent)])"
        ), {"fresh": FRESH, "recent": RECENT})
    invalid = _indexes(repository.engine)
    assert all(state[1] is False for state in invalid.values())
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        module.upgrade()
    rebuilt = _indexes(repository.engine)
    for name in (FRESH, RECENT):
        assert rebuilt[name][1:] == (True, True)
        assert rebuilt[name][0] != invalid[name][0], "INVALID 색인은 지우고 새로 만든다"


@pytest.mark.parametrize(
    ("name", "table", "definition"),
    [
        (FRESH, "weather_export_attempts",
         "(run_id) WHERE status = 'preparing' AND published_at IS NULL"),
        (FRESH, "weather_export_attempts",
         "(run_id, status) WHERE status = 'preparing' AND published_at IS NULL "
         "AND plan_closed_at IS NOT NULL"),
        (RECENT, "weather_sync_runs", "(finished_at DESC, run_id DESC) WHERE status = 'success'"),
        (RECENT, "weather_sync_runs",
         "(finished_at, run_id) WHERE status = 'success' AND finished_at IS NOT NULL"),
    ],
)
def test_a_same_named_index_with_another_definition_is_refused(
    repository, name: str, table: str, definition: str,
) -> None:
    module = _migration()
    try:
        with repository.engine.begin() as connection:
            connection.execute(text(f"DROP INDEX {name}"))
            connection.execute(text(f"CREATE INDEX {name} ON {table} {definition}"))
        with (
            repository.engine.connect() as connection,
            Operations.context(MigrationContext.configure(connection)),
            pytest.raises(RuntimeError, match="충돌"),
        ):
            module.upgrade()
    finally:
        with repository.engine.begin() as connection:
            connection.execute(text(f"DROP INDEX IF EXISTS {name}"))
        for table_object in Base.metadata.tables.values():
            for index in table_object.indexes:
                if index.name == name:
                    index.create(repository.engine, checkfirst=True)


@pytest.mark.parametrize(
    "value", ["0", "1500ms", "2s", "1min", "250"],
)
def test_settings_ms_matches_pg_settings(weather_test_database_url, value: str) -> None:
    engine = create_engine(weather_test_database_url)
    try:
        with engine.begin() as connection:
            connection.execute(text(f"SET LOCAL statement_timeout = '{value}'"))
            connection.execute(text(f"SET LOCAL lock_timeout = '{value}'"))
            reference = dict(connection.execute(text(
                "SELECT name, setting::bigint FROM pg_settings "
                "WHERE name IN ('statement_timeout', 'lock_timeout', "
                "'idle_in_transaction_session_timeout')"
            )).all())
            assert guc.settings_ms(
                connection, "statement_timeout", "lock_timeout",
                "idle_in_transaction_session_timeout",
            ) == reference
            deadlock = connection.scalar(text(
                "SELECT setting::bigint FROM pg_settings WHERE name = 'deadlock_timeout'"
            ))
            assert guc.ddl_lock_timeout_ms(connection) == max(2000, 3 * deadlock)
            guc.set_local_ddl_lock_timeout(connection)
            assert connection.scalar(text(
                "SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'"
            )) == max(2000, 3 * deadlock)
    finally:
        engine.dispose()


def test_the_app_connection_turns_jit_off_and_keeps_operator_options(
    weather_test_database_url, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PGOPTIONS", raising=False)
    repository = WeatherRepository(weather_test_database_url)
    try:
        with repository.engine.connect() as connection:
            assert connection.scalar(text("SHOW jit")) == "off"
    finally:
        repository.engine.dispose()
    # 운영자가 PGOPTIONS로 준 값이 기본값보다 뒤라 이긴다.
    monkeypatch.setenv("PGOPTIONS", "-c jit=on -c lock_timeout=7s")
    repository = WeatherRepository(weather_test_database_url)
    try:
        with repository.engine.connect() as connection:
            assert connection.scalar(text("SHOW jit")) == "on"
            assert connection.scalar(text("SHOW lock_timeout")) == "7s"
    finally:
        repository.engine.dispose()
    assert guc.startup_options(
        "postgresql+psycopg://u:p@h/db?options=-c%20jit%3Don", ("-c jit=off",),
    ) == {"options": "-c jit=off -c jit=on -c lock_timeout=7s -c jit=on"}


def test_concurrent_statements_wait_long_for_old_transactions(repository) -> None:
    """CIC의 마지막 virtualxid 대기도 lock_timeout을 받는다 — 5초가 아니라 300초로 기다린다.

    열린 transaction 하나가 빌드보다 먼저 시작해 짧게(6초) 끝나지 않는 동안에도 빌드가
    INVALID로 끝나지 않고, 블록이 끝나면 연결의 lock_timeout은 이전 값으로 돌아온다.
    """
    import threading
    import time

    module = _migration()
    assert module.CONCURRENT_LOCK_TIMEOUT_MS >= 300_000
    with repository.engine.begin() as connection:
        connection.execute(text(f"DROP INDEX {FRESH}"))
    started = threading.Event()

    def hold() -> None:
        with repository.engine.begin() as connection:
            connection.execute(text("SELECT 1 FROM weather_export_attempts LIMIT 1"))
            started.set()
            time.sleep(6)

    holder = threading.Thread(target=hold)
    holder.start()
    started.wait(5)
    try:
        with (
            repository.engine.connect() as connection,
            Operations.context(MigrationContext.configure(connection)),
        ):
            module.upgrade()
            assert connection.scalar(text("SHOW lock_timeout")) != "5min"
    finally:
        holder.join()
    state = _indexes(repository.engine)
    assert state[FRESH][1:] == (True, True)
