"""0046 ``ix_weather_sync_runs_alive_started``: 왕복·INVALID 재빌드·create_all 선생성·정의 충돌."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text

from kortravelweather.repository import SyncRunRow, WeatherRepository

INDEX = "ix_weather_sync_runs_alive_started"


def _migration() -> Any:
    path = Path("alembic/versions/0046_sync_alive_index.py")
    spec = importlib.util.spec_from_file_location("sync_alive_index_migration", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _repository(url: str) -> WeatherRepository:
    repository = WeatherRepository(url)
    repository.create_schema()
    # create_all은 이미 있는 표에 새 색인을 만들지 않는다 — 선생성 경로를 명시적으로 만든다.
    next(index for index in SyncRunRow.__table__.indexes if index.name == INDEX).create(
        repository.engine, checkfirst=True,
    )
    return repository


def _state(engine: Any) -> tuple[int, bool, bool] | None:
    """색인 (oid, valid, ready) — migration 연결의 transaction을 건드리지 않게 따로 읽는다."""
    with engine.connect() as connection:
        row = connection.execute(
            text(
                "SELECT c.oid::int, i.indisvalid, i.indisready FROM pg_class c "
                "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname = :name"
            ),
            {"name": INDEX},
        ).one_or_none()
    return None if row is None else (row[0], row[1], row[2])


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0045_current_known_at_index"


def test_create_all_pre_created_index_is_kept_and_roundtrips(weather_test_database_url) -> None:
    repository = _repository(weather_test_database_url)
    module = _migration()
    try:
        with repository.engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO weather_sync_runs(run_id,provider,dataset_key,status,started_at)
                VALUES ('alive-migration','weatherapi','weatherapi_current','partial',now())
            """))
        with repository.engine.connect() as connection:
            before = _state(repository.engine)
            assert before is not None and before[1:] == (True, True)
            with Operations.context(MigrationContext.configure(connection)):
                module.upgrade()  # create_all이 만든 같은 정의는 그대로 둔다.
                assert _state(repository.engine) == before
                module.downgrade()
                assert _state(repository.engine) is None
                assert connection.scalar(text("SELECT count(*) FROM weather_sync_runs")) == 1
                connection.commit()
                module.upgrade()
            after = _state(repository.engine)
            assert after is not None and after[1:] == (True, True)
            assert connection.scalar(text("SELECT count(*) FROM weather_sync_runs")) == 1
    finally:
        repository.engine.dispose()


def test_an_invalid_build_is_dropped_and_rebuilt(weather_test_database_url) -> None:
    repository = _repository(weather_test_database_url)
    module = _migration()
    try:
        with repository.engine.begin() as connection:
            # 중단된 CONCURRENTLY 빌드가 남기는 모양.
            connection.execute(
                text("UPDATE pg_index SET indisvalid=false WHERE indexrelid=to_regclass(:name)"),
                {"name": INDEX},
            )
        with repository.engine.connect() as connection:
            invalid = _state(repository.engine)
            assert invalid is not None and invalid[1] is False
            with Operations.context(MigrationContext.configure(connection)):
                module.upgrade()
            rebuilt = _state(repository.engine)
            assert rebuilt is not None and rebuilt[1:] == (True, True)
            assert rebuilt[0] != invalid[0], "INVALID 색인은 지우고 새로 만든다"
    finally:
        repository.engine.dispose()


@pytest.mark.parametrize(
    "predicate",
    [
        "status IN ('success', 'partial', 'failed')",
        "status IN ('success')",
        "status = 'success'",
        "status IN ('success', 'partial') OR provider = 'x'",
    ],
)
def test_a_same_named_index_with_another_predicate_is_refused(
    weather_test_database_url, predicate: str
) -> None:
    repository = _repository(weather_test_database_url)
    module = _migration()
    try:
        with repository.engine.begin() as connection:
            connection.execute(text(f"DROP INDEX {INDEX}"))
            connection.execute(text(
                f"CREATE INDEX {INDEX} ON weather_sync_runs "
                f"(provider, dataset_key, started_at DESC) WHERE {predicate}"
            ))
        with (
            repository.engine.connect() as connection,
            Operations.context(MigrationContext.configure(connection)),
            pytest.raises(RuntimeError, match="충돌"),
        ):
            module.upgrade()
    finally:
        with repository.engine.begin() as connection:
            connection.execute(text(f"DROP INDEX IF EXISTS {INDEX}"))
        _repository(weather_test_database_url).engine.dispose()
        repository.engine.dispose()


def test_the_predicate_check_accepts_exactly_the_alive_set(weather_test_database_url) -> None:
    """실제 PostgreSQL이 펼친 식으로 확인한다 — 순서가 바뀐 같은 집합도 받는다."""
    module = _migration()
    repository = _repository(weather_test_database_url)
    try:
        with repository.engine.connect() as connection:
            actual = connection.scalar(text(
                "SELECT pg_get_expr(i.indpred, i.indrelid) FROM pg_index i "
                "WHERE i.indexrelid = to_regclass(:name)"
            ), {"name": INDEX})
    finally:
        repository.engine.dispose()
    assert module.alive_predicate(actual), actual
    assert module.alive_predicate(actual.replace("'success'", "'tmp'").replace(
        "'partial'", "'success'"
    ).replace("'tmp'", "'partial'"))
    assert not module.alive_predicate(actual.replace("'partial'", "'failed'"))
    assert not module.alive_predicate(None)
    assert not module.alive_predicate("((status)::text = 'success'::text)")
