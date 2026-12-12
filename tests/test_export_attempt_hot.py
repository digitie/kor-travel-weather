"""0057: attempt 행 update 줄이기·계획 닫기와 봉인의 HOT, 그리고 migration 왕복.

- 새 attempt는 claim epoch를 INSERT에 담고, 예상 chunk는 attempt 행을 UPDATE하지 않는다.
- ``pending`` 생성 열이 두 partial 색인의 유일한 predicate라 계획 닫기·봉인 update가 HOT이다.
  게시·퇴역만 ``pending``을 바꾼다.
- migration은 기존 행의 ``pending``을 상태대로 채우고, 같은 정의는 그대로 두며 왕복한다.
"""

from __future__ import annotations

import importlib.util
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import event, text

from kortravelweather.repository import WeatherRepository

ATTEMPTS = "weather_export_attempts"
CURRENT = {"ix_weather_export_attempts_pending_ids", "ix_weather_export_attempts_pending_runs"}
LEGACY = {
    "ix_weather_export_attempts_pending",
    "ix_weather_export_attempts_fresh_keys",
    "ix_weather_export_attempts_fresh",
}


def _migration() -> Any:
    path = Path("alembic/versions/0057_export_attempt_hot.py")
    spec = importlib.util.spec_from_file_location("export_attempt_hot_migration", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    with repository.engine.begin() as connection:
        # 옛 migration 시험이 남긴 옛 정의 색인은 HOT을 막는다. 현재 모델만 둔다.
        for name in LEGACY:
            connection.execute(text(f"DROP INDEX IF EXISTS {name}"))
        connection.execute(text(f"TRUNCATE {ATTEMPTS} CASCADE"))
    yield repository
    repository.engine.dispose()


def _run(repository: WeatherRepository, step: str) -> None:
    module = _migration()
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        getattr(module, step)()
        connection.commit()


def _insert(connection, **values) -> str:
    row = {
        "attempt_id": str(uuid.uuid4()), "run_id": "run-hot", "owner_id": str(uuid.uuid4()),
        "scope_key": "scope", "execution_mode": "native", "planned_sources": '["' + "0" * 64 + '"]',
        "plan_digest": "0" * 64, "status": "preparing", "published_at": None,
        "created_at": datetime.now(UTC),
    } | values
    connection.execute(text(
        f"INSERT INTO {ATTEMPTS} (attempt_id, run_id, owner_id, scope_key, execution_mode, "
        "planned_sources, plan_digest, status, published_at, created_at) VALUES (:attempt_id, "
        ":run_id, :owner_id, :scope_key, :execution_mode, CAST(:planned_sources AS json), "
        ":plan_digest, :status, :published_at, :created_at)"
    ), row)
    return row["attempt_id"]


def _indexes(engine) -> dict[str, str]:
    with engine.connect() as connection:
        return dict(connection.execute(text(
            "SELECT indexrelid::regclass::text, pg_get_expr(indpred, indrelid) FROM pg_index "
            f"WHERE indrelid = '{ATTEMPTS}'::regclass AND indpred IS NOT NULL"
        )).all())


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0056_export_read_queries"


def test_plan_close_and_seal_are_hot_and_only_settling_moves_pending(repository) -> None:
    assert _indexes(repository.engine) == dict.fromkeys(CURRENT, "pending")
    with repository.engine.begin() as connection:
        attempt_id = _insert(connection)
    with repository.engine.begin() as connection:
        hot = text(f"SELECT pg_stat_get_xact_tuples_hot_updated('{ATTEMPTS}'::regclass)")
        where = {"attempt_id": attempt_id}
        connection.execute(text(
            f"UPDATE {ATTEMPTS} SET plan_closed_at = now(), seal_digest = repeat('a', 64) "
            "WHERE attempt_id = :attempt_id"
        ), where)
        connection.execute(text(
            f"UPDATE {ATTEMPTS} SET status = 'sealed', sealed_at = now() "
            "WHERE attempt_id = :attempt_id"
        ), where)
        assert connection.scalar(hot) == 2  # 계획 닫기·봉인은 색인 열을 바꾸지 않는다.
        assert connection.scalar(text(
            f"SELECT pending FROM {ATTEMPTS} WHERE attempt_id = :attempt_id"
        ), where) is True
        connection.execute(text(
            f"UPDATE {ATTEMPTS} SET published_at = now() WHERE attempt_id = :attempt_id"
        ), where)
        assert connection.scalar(hot) == 2  # 게시는 pending을 바꾼다(색인에서 빠진다).
        assert connection.scalar(text(
            f"SELECT pending FROM {ATTEMPTS} WHERE attempt_id = :attempt_id"
        ), where) is False


@pytest.mark.parametrize(
    ("status", "published", "pending"),
    [("preparing", False, True), ("sealed", False, True), ("sealed", True, False),
     ("failed", False, False)],
)
def test_pending_is_the_unsettled_state(repository, status, published, pending) -> None:
    with repository.engine.begin() as connection:
        attempt_id = _insert(
            connection, status=status, published_at=datetime.now(UTC) if published else None,
        )
        assert connection.scalar(text(
            f"SELECT pending FROM {ATTEMPTS} WHERE attempt_id = :id"
        ), {"id": attempt_id}) is pending


def test_migration_backfills_pending_and_roundtrips(repository) -> None:
    _run(repository, "downgrade")  # 0056 모양: 카운터 열·옛 두 색인, pending 없음.
    assert set(_indexes(repository.engine)) == {
        "ix_weather_export_attempts_pending", "ix_weather_export_attempts_fresh_keys",
    }
    with repository.engine.begin() as connection:
        open_id = _insert(connection, status="sealed")
        published_id = _insert(connection, status="sealed", published_at=datetime.now(UTC))
        failed_id = _insert(connection, status="failed")
        assert connection.scalar(text(
            f"SELECT plan_reference_count FROM {ATTEMPTS} WHERE attempt_id = :id"
        ), {"id": open_id}) == 0
    _run(repository, "upgrade")
    _run(repository, "upgrade")  # 멱등
    assert _indexes(repository.engine) == dict.fromkeys(CURRENT, "pending")
    with repository.engine.connect() as connection:
        values = dict(connection.execute(text(f"SELECT attempt_id, pending FROM {ATTEMPTS}")).all())
        columns = set(connection.scalars(text(
            "SELECT attname FROM pg_attribute WHERE attrelid = CAST(:table AS regclass) "
            "AND attnum > 0 AND NOT attisdropped"
        ).bindparams(table=ATTEMPTS)))
        options = connection.scalar(text(
            "SELECT reloptions FROM pg_class WHERE relname = :name"
        ), {"name": ATTEMPTS})
        plan_options = connection.scalar(text(
            "SELECT reloptions FROM pg_class WHERE relname = 'weather_export_scope_plans'"
        ))
    assert values == {open_id: True, published_id: False, failed_id: False}
    assert "plan_reference_count" not in columns
    assert options == ["fillfactor=80"] and plan_options == ["fillfactor=80"]


def test_new_attempts_carry_owner_epochs_without_an_attempt_update(repository) -> None:
    from test_export_heads import _descriptor

    from kortravelweather.export_heads import ExportHeads

    descriptor = _descriptor(repository)
    run_id = repository.start_sync_run(
        provider=descriptor.provider, dataset_key=descriptor.dataset_key,
    ).run_id
    statements: list[str] = []

    def capture(connection, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(repository.engine, "before_cursor_execute", capture)
    try:
        identity = ExportHeads(repository).begin_declared(
            run_id=run_id, descriptor=descriptor, execution_mode="native",
        )
    finally:
        event.remove(repository.engine, "before_cursor_execute", capture)
    assert not [s for s in statements if s.lstrip().startswith(f"UPDATE {ATTEMPTS}")]
    with repository.engine.connect() as connection:
        epochs, active = connection.execute(text(
            f"SELECT a.owner_epochs::text, o.active_attempt_id FROM {ATTEMPTS} a "
            "JOIN weather_export_scope_owners o ON o.source_scope = :scope "
            "WHERE a.attempt_id = :id"
        ), {"id": identity.attempt_id, "scope": descriptor.source_scope}).one()
    assert active == identity.attempt_id and descriptor.source_scope in epochs


def test_downgrade_backfills_the_counter_of_open_plans(repository) -> None:
    scopes = ['["' + "a" * 64 + '","' + "b" * 64 + '"]', '["' + "c" * 64 + '"]']
    with repository.engine.begin() as connection:
        open_id = _insert(connection)
        closed_id = _insert(connection)
        connection.execute(text(
            f"UPDATE {ATTEMPTS} SET plan_closed_at = now() WHERE attempt_id = :id"
        ), {"id": closed_id})
        for attempt_id in (open_id, closed_id):
            for number, scope in enumerate(scopes):
                connection.execute(text(
                    "INSERT INTO weather_export_expected_chunks (attempt_id, chunk_key, "
                    "source_scopes, input_point_count, input_digest) VALUES (:id, :key, "
                    "CAST(:scopes AS json), 1, repeat('0', 64))"
                ), {"id": attempt_id, "key": f"chunk-{number}", "scopes": scope})
    _run(repository, "downgrade")
    try:
        with repository.engine.connect() as connection:
            counts = dict(connection.execute(text(
                f"SELECT attempt_id, plan_reference_count FROM {ATTEMPTS}"
            )).all())
        # 계획이 열린 attempt만 옛 앱이 카운터를 읽는다: 예상 행 source scope 수의 합(2 + 1).
        assert counts == {open_id: 3, closed_id: 0}
    finally:
        _run(repository, "upgrade")
