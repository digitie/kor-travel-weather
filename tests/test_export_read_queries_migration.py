"""0056: fresh 후보 색인 ``(run_id, attempt_id)``·artifact payload lz4, 그리고 그 둘을 쓰는 읽기.

- migration 왕복(create_all이 만든 같은 정의는 그대로, 옛 색인 복원·압축 되돌림), 끊긴 빌드 재시도,
- fresh 후보 조회가 run 하나를 attempt_id 내림차순으로 걸어 ``limit``에서 멈추는지(정렬 없음),
- artifact payload가 lz4로 저장되고 binary 결과로 읽은 내용·검산이 같은지

를 확인한다.
"""

from __future__ import annotations

import hashlib
import importlib.util
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import event, literal_column, select, text

from kortravelweather.export_collector import (
    _CURRENT_OWNERSHIP,
    _candidate_columns,
    _no_generation,
    _pending,
    _publisher_heads,
)
from kortravelweather.export_database_artifacts import DatabaseExportArtifactStore
from kortravelweather.repository import WeatherRepository

NEW = "ix_weather_export_attempts_fresh_keys"
OLD = "ix_weather_export_attempts_fresh"
#: 0057이 NEW를 대신한 미결 attempt ``(run_id, attempt_id)`` 색인(현재 모델).
CURRENT = "ix_weather_export_attempts_pending_runs"


def _migration() -> Any:
    path = Path("alembic/versions/0056_export_read_queries.py")
    spec = importlib.util.spec_from_file_location("export_read_queries_migration", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    with repository.engine.begin() as connection:
        connection.execute(text(f"DROP INDEX IF EXISTS {OLD}"))
        connection.execute(text(
            f"CREATE INDEX IF NOT EXISTS {NEW} ON weather_export_attempts (run_id, attempt_id) "
            "WHERE status = 'preparing' AND published_at IS NULL AND plan_closed_at IS NOT NULL"
        ))
    yield repository
    with repository.engine.begin() as connection:
        # 0057 뒤 현재 모델에는 OLD도 NEW도 없다(미결 색인으로 바뀌었다). 다음 시험에 남기지 않는다.
        connection.execute(text(f"DROP INDEX IF EXISTS {OLD}"))
        connection.execute(text(f"DROP INDEX IF EXISTS {NEW}"))
        connection.execute(text(
            "ALTER TABLE weather_export_artifacts ALTER COLUMN payload SET COMPRESSION lz4"
        ))
    repository.engine.dispose()


def _state(engine: Any) -> tuple[dict[str, tuple[int, bool]], str]:
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT c.relname, c.oid::int, i.indisvalid AND i.indisready FROM pg_class c "
            "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname = ANY(:names)"
        ), {"names": [NEW, OLD]}).all()
        compression = connection.scalar(text(
            "SELECT attcompression FROM pg_attribute WHERE attrelid = "
            "'weather_export_artifacts'::regclass AND attname = 'payload'"
        ))
    return {row[0]: (row[1], row[2]) for row in rows}, compression


def _run(repository: WeatherRepository, step: str) -> None:
    module = _migration()
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        getattr(module, step)()
        connection.commit()


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0055_daily_summary_covering_key"


def test_migration_roundtrips_and_keeps_the_create_all_index(repository) -> None:
    indexes, compression = _state(repository.engine)
    assert set(indexes) == {NEW} and compression == "l"
    created = indexes[NEW][0]
    _run(repository, "upgrade")  # 같은 정의는 그대로 둔다.
    indexes, compression = _state(repository.engine)
    assert indexes == {NEW: (created, True)} and compression == "l"
    _run(repository, "downgrade")
    indexes, compression = _state(repository.engine)
    assert set(indexes) == {OLD} and indexes[OLD][1] and compression == ""  # 0056 전과 같다
    _run(repository, "upgrade")
    indexes, compression = _state(repository.engine)
    assert set(indexes) == {NEW} and indexes[NEW][1] and compression == "l"


def test_an_interrupted_concurrent_build_is_dropped_and_rebuilt(repository) -> None:
    with repository.engine.begin() as connection:
        connection.execute(text(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(:name)"
        ), {"name": NEW})
    invalid, _ = _state(repository.engine)
    assert invalid[NEW][1] is False
    _run(repository, "upgrade")
    rebuilt, _ = _state(repository.engine)
    assert rebuilt[NEW][1] is True and rebuilt[NEW][0] != invalid[NEW][0]


def _seed_run(repository: WeatherRepository, *, current: int, superseded: int,
              finished_offset: int = 1) -> str:
    """성공 run 하나에 현재 소유 후보 ``current``개와 대체된 시도 ``superseded``개."""
    heads = _publisher_heads(repository)
    lifecycle = heads.lifecycle
    started = datetime(2026, 12, 11, tzinfo=UTC)
    run_id = f"run-{uuid.uuid4().hex[:8]}"
    attempts, plans, owners = [], [], []
    for number in range(current + superseded):
        attempt_id = str(uuid.uuid4())
        scope = hashlib.sha256(f"{run_id}:{number}".encode()).hexdigest()
        epoch = 2
        attempts.append({
            "attempt_id": attempt_id, "run_id": run_id, "owner_id": str(uuid.uuid4()),
            "scope_key": f"scope-{number}", "execution_mode": "native",
            "planned_sources": [scope], "plan_digest": "0" * 64, "status": "preparing",
            "owner_epochs": {scope: epoch}, "plan_closed_at": started,
            "created_at": started,
        })
        plans.append({"attempt_id": attempt_id, "source_scope": scope, "namespace": scope,
                      "descriptor": {"pad": "x"}, "bound_at": started})
        owners.append({
            "source_scope": scope,
            "owner_epoch": epoch if number < current else epoch + 1,
            "active_attempt_id": attempt_id if number < current else str(uuid.uuid4()),
        })
    with repository.engine.begin() as connection:
        connection.execute(text(
            "INSERT INTO weather_sync_runs(run_id, provider, dataset_key, status, started_at, "
            "finished_at) VALUES (:run_id, 'kma', 'fresh-keys', 'success', :at, :at)"
        ), {"run_id": run_id, "at": started + timedelta(minutes=finished_offset)})
        connection.execute(lifecycle.attempts.insert(), attempts)
        connection.execute(heads.plans.insert(), plans)
        connection.execute(lifecycle.owners.insert(), owners)
    with repository.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        c.execute(text("VACUUM ANALYZE weather_export_attempts"))
    return run_id


def _candidates(repository, run_id, *, limit, after=None):
    heads = _publisher_heads(repository)
    attempts = heads.lifecycle.attempts
    runs = heads.metadata.tables["weather_sync_runs"]
    query = select(*_candidate_columns(heads)).select_from(
        attempts.join(runs, runs.c.run_id == attempts.c.run_id)
        .join(heads.plans, heads.plans.c.attempt_id == attempts.c.attempt_id)
    ).where(
        attempts.c.run_id == run_id, *_pending(attempts),
        attempts.c.status == literal_column("'preparing'"),
        attempts.c.plan_closed_at.is_not(None),
        runs.c.status == literal_column("'success'"), runs.c.finished_at.is_not(None),
        _no_generation(heads), _CURRENT_OWNERSHIP,
    )
    if after is not None:
        query = query.where(attempts.c.attempt_id < after)
    return query.order_by(attempts.c.attempt_id.desc()).limit(limit)


def test_fresh_candidates_walk_one_run_in_attempt_order_and_stop_at_the_limit(repository):
    run_id = _seed_run(repository, current=60, superseded=40)
    with repository.engine.connect() as connection:
        expected = sorted(
            connection.scalars(text(
                "SELECT a.attempt_id FROM weather_export_attempts a JOIN "
                "weather_export_scope_owners o ON o.active_attempt_id = a.attempt_id "
                "WHERE a.run_id = :run"
            ), {"run": run_id}), reverse=True,
        )
        assert len(expected) == 60
        first = [row.attempt_id for row in connection.execute(
            _candidates(repository, run_id, limit=16),
        )]
        rest = [row.attempt_id for row in connection.execute(
            _candidates(repository, run_id, limit=100, after=first[-1]),
        )]
    assert first + rest == expected  # 대체된 시도는 빠지고 순서·keyset이 이어진다.
    attempts = _publisher_heads(repository).lifecycle.attempts
    # 위에서는 실제 조회의 소유권 및 keyset 결과를 검증한다. 색인의 순회 능력은 그 조회의
    # 시도 후보 조건을 그대로 써서 검증한다. 작은 시험 자료의 전체 join 계획은 PG 버전에 따라
    # 시도 표를 inner로 삼기도 하며, 운영에서 어느 join 순서를 고를지는 이 시험의 계약이 아니다.
    probe = select(attempts.c.attempt_id).where(
        attempts.c.run_id == run_id, *_pending(attempts),
        attempts.c.status == literal_column("'preparing'"),
        attempts.c.plan_closed_at.is_not(None),
    ).order_by(attempts.c.attempt_id.desc()).limit(16)
    compiled = probe.compile(dialect=repository.engine.dialect)
    with repository.engine.connect() as connection:
        connection.execute(text("SET LOCAL enable_seqscan = off"))
        connection.execute(text("SET LOCAL enable_sort = off"))
        plan = connection.exec_driver_sql(
            "EXPLAIN (ANALYZE, FORMAT JSON) " + str(compiled), compiled.params,
        ).scalar_one()[0]["Plan"]

    def nodes(node):
        return [node] + [child for item in node.get("Plans", []) for child in nodes(item)]

    walked = [node for node in nodes(plan) if node.get("Index Name") == CURRENT]
    # 색인 순서로 걸어 정렬하지 않고, limit을 채우면 멈춘다(run의 100행을 다 판정하지 않는다).
    assert walked and walked[0]["Scan Direction"] == "Backward", walked
    assert not [node for node in nodes(plan) if node["Node Type"] == "Sort"
                and any("attempt_id" in key for key in node.get("Sort Key", []))]
    assert walked[0]["Actual Rows"] == 16


def test_artifact_payload_is_lz4_and_binary_reads_verify_the_same_bytes(repository) -> None:
    store = DatabaseExportArtifactStore(repository)
    lines = [f'{{"location_id": "loc-{n}", "metric_key": "TMP", "value_number": {n}}}'
             for n in range(4000)]
    payload = ("\n".join(lines) + "\n").encode()
    digest = hashlib.sha256(payload).hexdigest()
    with repository.engine.begin() as connection:
        connection.execute(store.table.insert().values(
            digest=digest, payload=payload, byte_count=len(payload), point_count=len(lines),
            created_at=datetime.now(UTC),
        ))
        assert connection.scalar(text(
            "SELECT pg_column_compression(payload) FROM weather_export_artifacts "
            "WHERE digest = :digest"
        ), {"digest": digest}) == "lz4"
    formats = []

    def capture(_conn, cursor, statement, *_rest):
        if "weather_export_artifacts.payload" in statement:
            formats.append(cursor.pgresult.fformat(1))  # psycopg: payload 열의 결과 형식

    event.listen(repository.engine, "after_cursor_execute", capture)
    try:
        ref = {"artifact_digest": digest, "byte_count": len(payload), "point_count": len(lines)}
        batch = store.read_many([ref])
        single = list(store.read(digest, byte_count=len(payload), point_count=len(lines)))
    finally:
        event.remove(repository.engine, "after_cursor_execute", capture)
    assert batch[digest] == single and len(single) == 4000
    assert single[7] == {"location_id": "loc-7", "metric_key": "TMP", "value_number": 7}
    # 두 payload 읽기 모두 binary 결과 형식이었다(열 format 1).
    assert formats == [1, 1]
    # 다른 문장은 그대로 text 결과다.
    with repository.engine.connect() as connection:
        raw = connection.exec_driver_sql("SELECT 1").cursor
        assert raw.pgresult.fformat(0) == 0


def test_publish_fresh_walks_runs_newest_first_and_advances_after_a_full_page(
    repository, tmp_path, monkeypatch,
):
    """실제 ``publish_fresh_exports`` 순회: 최신 run의 후보가 정확히 한 페이지(``limit``)이면 같은
    run을 한 번 더 조회해 빈 결과를 보고 다음 run으로 넘어가고, 덜 찬 페이지는 바로 넘어간다.
    run 안은 attempt_id 내림차순이고 대체된 시도는 빠진다(승격은 대신 기록만 한다)."""
    from kortravelweather import export_collector

    newer = _seed_run(repository, current=8, superseded=3, finished_offset=5)
    older = _seed_run(repository, current=5, superseded=2, finished_offset=2)
    with repository.engine.connect() as connection:
        def owned(run_id):
            return sorted(connection.scalars(text(
                "SELECT a.attempt_id FROM weather_export_attempts a JOIN "
                "weather_export_scope_owners o ON o.active_attempt_id = a.attempt_id "
                "WHERE a.run_id = :run"
            ), {"run": run_id}), reverse=True)

        expected_newer, expected_older = owned(newer), owned(older)
    pages, statements = [], []

    def drain(heads, artifacts, rows, **kwargs):
        pages.append([row.attempt_id for row in rows])
        return len(rows), rows[-1]

    def capture(_conn, _cursor, sql, *_rest):
        if "weather_export_scope_plans.attempt_id AS plan_id" in sql:
            statements.append(sql)

    monkeypatch.setattr(export_collector, "_drain", drain)
    monkeypatch.setattr(export_collector, "_prefetch", lambda *args, **kwargs: None)
    event.listen(repository.engine, "before_cursor_execute", capture)
    try:
        progress = export_collector.publish_fresh_exports(
            repository, tmp_path, budget_seconds=30, limit=8, max_candidates=100,
        )
    finally:
        event.remove(repository.engine, "before_cursor_execute", capture)
    # 최신 run: 꽉 찬 페이지 8개 → 같은 run 빈 조회 → 더 오래된 run: 덜 찬 페이지 5개(빈 조회 없음).
    assert [item for page in pages for item in page] == [*expected_newer, *expected_older]
    assert len(statements) == 3
    assert progress.processed == 13 and not progress.has_more


def test_compression_lock_wait_is_short_and_retried(repository, monkeypatch) -> None:
    """``SET COMPRESSION``은 한 번 1.5초만 기다리고(그동안 artifact 읽기가 줄 선다) 다시
    시도한다."""
    import threading
    import time

    module = _migration()
    assert module.BRIEF_LOCK_TIMEOUT_MS <= 2000 and module.BRIEF_LOCK_ATTEMPTS >= 2
    monkeypatch.setattr(module, "BRIEF_LOCK_PAUSE_SECONDS", 0.2)
    held, release = threading.Event(), threading.Event()

    def hold() -> None:
        with repository.engine.begin() as connection:
            connection.execute(text("LOCK TABLE weather_export_artifacts IN ACCESS SHARE MODE"))
            held.set()
            release.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    held.wait(5)
    threading.Timer(2.0, release.set).start()  # 첫 시도(1.5초)는 실패, 다음 시도에서 잡는다.
    started = time.monotonic()
    try:
        with (
            repository.engine.connect() as connection,
            Operations.context(MigrationContext.configure(connection)),
        ):
            module.upgrade()
            connection.commit()
    finally:
        release.set()
        holder.join()
    assert time.monotonic() - started >= 1.5
    assert _state(repository.engine)[1] == "l"


def test_binary_result_hook_is_registered_once_per_dialect(repository) -> None:
    from kortravelweather.export_database_artifacts import install_binary_results

    DatabaseExportArtifactStore(repository)
    listeners = len(repository.engine.dialect.dispatch.do_execute)
    option_engine = repository.engine.execution_options(isolation_level="REPEATABLE READ")
    install_binary_results(option_engine)  # 같은 dialect — 다시 걸지 않는다.
    install_binary_results(repository.engine)
    DatabaseExportArtifactStore(repository)
    assert len(repository.engine.dialect.dispatch.do_execute) == listeners
