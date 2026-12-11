"""0050: ``weather_values``의 ``uq_weather_values_identity`` 제거(ADR-108).

- 부모와 모든 파티션에서 지워지고, 이후 만든 파티션에도 생기지 않는다.
- downgrade는 파티션마다 CONCURRENTLY로 짓고 붙여 부모 제약을 되살린다(INVALID 잔해 재빌드 포함).
- 같은 이름 다른 정의·기본키가 hash 키가 아니면 손대지 않고 멈춘다.
- 열린 transaction이 lock을 쥐고 있어도 짧은 시도를 되풀이해 끝난다.
- 동치의 전제: 쓰는 길이 저장한 열의 hash를 ``value_id``로 쓰고, identity가 같은 행은
  기본키가 막는다.
"""

from __future__ import annotations

import importlib.util
import threading
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from kortravelweather.identity_audit import audit_value_ids
from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue, kst_now
from kortravelweather.partitions import ensure_partitions, existing_partitions
from kortravelweather.repository import WeatherRepository

CONSTRAINT = "uq_weather_values_identity"
COLUMNS = (
    "(location_id, provider, dataset_key, weather_domain, forecast_style, metric_key, "
    "target_at, source_record_key, known_at)"
)


def _migration() -> Any:
    path = Path("alembic/versions/0050_values_identity_drop.py")
    spec = importlib.util.spec_from_file_location("values_identity_drop", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run(repository: WeatherRepository, step: str) -> None:
    module = _migration()
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        getattr(module, step)()


def _parent(engine: Any) -> str | None:
    with engine.connect() as connection:
        return connection.scalar(text(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conname = :name AND conrelid = 'weather_values'::regclass"
        ), {"name": CONSTRAINT})


def _children(engine: Any) -> dict[str, list[str]]:
    """붙은 파티션마다 identity unique 제약 정의 목록."""
    definition = f"UNIQUE {COLUMNS}"
    with engine.connect() as connection:
        found: dict[str, list[str]] = {}
        for partition, _day in existing_partitions(connection):
            found[partition] = list(connection.scalars(text(
                "SELECT conname FROM pg_constraint WHERE conrelid = to_regclass(:p) "
                "AND contype = 'u' AND pg_get_constraintdef(oid) = :d"
            ), {"p": partition, "d": definition}))
    return found


def _drop_constraint(engine: Any) -> None:
    with engine.begin() as connection:
        connection.execute(text(
            f"ALTER TABLE weather_values DROP CONSTRAINT IF EXISTS {CONSTRAINT}"
        ))
        for partition, _day in existing_partitions(connection):
            connection.execute(text(
                f"ALTER TABLE {partition} DROP CONSTRAINT IF EXISTS {partition}_identity_key"
            ))
            connection.execute(text(f"DROP INDEX IF EXISTS {partition}_identity_key"))


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    _drop_constraint(repository.engine)
    with repository.engine.begin() as connection:
        # 0015가 만든 운영 모양: 부모 제약이 모든 파티션에 붙는다.
        connection.execute(text(
            f"ALTER TABLE weather_values ADD CONSTRAINT {CONSTRAINT} UNIQUE {COLUMNS}"
        ))
    yield repository
    _drop_constraint(repository.engine)
    repository.engine.dispose()


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0049_current_style_index_drop"
    assert module.LOCK_RETRY_SECONDS >= 300
    assert module.BRIEF_DDL_LOCK_TIMEOUT_MS <= 1000


def test_upgrade_drops_every_copy_and_downgrade_rebuilds_them(repository) -> None:
    engine = repository.engine
    assert _parent(engine) == f"UNIQUE {COLUMNS}"
    before = _children(engine)
    assert len(before) >= 2 and all(before.values())

    _run(repository, "upgrade")
    assert _parent(engine) is None
    assert not any(_children(engine).values())
    _run(repository, "upgrade")  # 이미 없으면 그대로 끝난다.

    # 이후 만드는 파티션(야간 유지보수와 같은 함수)에도 생기지 않는다.
    with engine.begin() as connection:
        far = kst_now().date() + timedelta(days=30)
        created = ensure_partitions(connection, start=far, end=far)
    assert created and not _children(engine)[created[0]]

    _run(repository, "downgrade")
    assert _parent(engine) == f"UNIQUE {COLUMNS}"
    rebuilt = _children(engine)
    assert set(rebuilt) == set(before) | set(created) and all(rebuilt.values())
    # 파티션마다 CONCURRENTLY로 지은 제약 하나가 부모에 붙었다(부모 문장이 다시 짓지 않았다).
    assert all(rebuilt[p] == [f"{p}_identity_key"] for p in rebuilt)
    with engine.connect() as connection:
        assert connection.scalar(text(
            "SELECT count(*) FROM pg_constraint WHERE conparentid = "
            "(SELECT oid FROM pg_constraint WHERE conname = :name)"
        ), {"name": CONSTRAINT}) == len(rebuilt)
    _run(repository, "downgrade")  # 있으면 그대로 둔다.
    assert _children(engine) == rebuilt

    _run(repository, "upgrade")
    assert _parent(engine) is None and not any(_children(engine).values())


def test_downgrade_rebuilds_an_invalid_partition_build(repository) -> None:
    _run(repository, "upgrade")
    with repository.engine.begin() as connection:
        partition = existing_partitions(connection)[0][0]
        connection.execute(text(
            f"CREATE UNIQUE INDEX {partition}_identity_key ON {partition} {COLUMNS}"
        ))
        # 중단된 CONCURRENTLY 빌드가 남기는 모양.
        connection.execute(text(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(:name)"
        ), {"name": f"{partition}_identity_key"})
    _run(repository, "downgrade")
    assert _parent(repository.engine) == f"UNIQUE {COLUMNS}"
    assert all(_children(repository.engine).values())


@pytest.mark.parametrize("step", ["upgrade", "downgrade"])
@pytest.mark.parametrize(
    "definition",
    [
        "UNIQUE (location_id, provider, dataset_key, known_at)",
        "UNIQUE (location_id, provider, dataset_key, weather_domain, forecast_style, "
        "metric_key, target_at, known_at)",
    ],
)
def test_a_same_named_constraint_with_another_definition_is_refused(
    repository, step: str, definition: str,
) -> None:
    _drop_constraint(repository.engine)
    with repository.engine.begin() as connection:
        connection.execute(text(
            f"ALTER TABLE weather_values ADD CONSTRAINT {CONSTRAINT} {definition}"
        ))
    before = _parent(repository.engine)
    with pytest.raises(RuntimeError, match="충돌"):
        _run(repository, step)
    assert _parent(repository.engine) == before  # 지우지도 다시 만들지도 않는다.


def test_upgrade_refuses_without_the_hash_primary_key(repository) -> None:
    """기본키가 ``(value_id, known_at)``가 아니면 이 삭제의 전제가 없다."""
    with repository.engine.connect() as connection:
        transaction = connection.begin()
        try:
            connection.execute(text(
                "ALTER TABLE weather_current_values "
                "DROP CONSTRAINT IF EXISTS weather_current_values_value_fkey"
            ))
            connection.execute(text(
                "ALTER TABLE weather_values DROP CONSTRAINT weather_values_pkey"
            ))
            connection.execute(text(
                "ALTER TABLE weather_values ADD CONSTRAINT weather_values_pkey "
                "PRIMARY KEY (value_id, known_at, location_id)"
            ))
            module = _migration()
            with pytest.raises(RuntimeError, match="weather_values_pkey"):
                module.require_hash_primary_key(connection)
        finally:
            transaction.rollback()


def test_upgrade_retries_past_an_open_transaction(repository) -> None:
    """lock을 쥔 transaction이 있으면 짧은 시도를 되풀이하다가, 끝나면 지운다."""
    started = threading.Event()

    def hold() -> None:
        with repository.engine.begin() as connection:
            connection.execute(text("SELECT 1 FROM weather_values LIMIT 1"))
            started.set()
            time.sleep(5)

    holder = threading.Thread(target=hold)
    holder.start()
    started.wait(5)
    began = time.monotonic()
    try:
        _run(repository, "upgrade")
    finally:
        holder.join()
    assert time.monotonic() - began >= 3  # holder가 끝나기 전에는 잡지 못했다.
    assert _parent(repository.engine) is None
    with repository.engine.connect() as connection:
        assert connection.scalar(text("SHOW lock_timeout")) != "400ms"


def _value(**changes: Any) -> WeatherValue:
    target = datetime(2026, 1, 1, 9, tzinfo=UTC)
    base: dict[str, Any] = {
        "location_id": "ident", "provider": "p", "dataset_key": "d", "weather_domain": "w",
        "forecast_style": ForecastStyle.SHORT, "metric_key": "TMP", "valid_at": target,
        "value_number": Decimal("1"), "source_record_key": "ident-source",
    }
    base.update(changes)
    return WeatherValue(**base)


def test_the_write_path_stores_the_hash_of_its_own_identity_columns(repository) -> None:
    """``value_id``가 저장된 identity 열의 hash와 같다 — 기본키가 unique를 대신하는 전제."""
    _run(repository, "upgrade")
    repository.upsert_location(WeatherLocation(
        location_id="ident", name="ident", latitude=37, longitude=127,
    ))
    repository.record_source(
        source_record_key="ident-source", provider="p", dataset_key="d",
        source_entity_type="weather_response", source_entity_id="ident", payload={},
    )
    # target_at 없이 valid_at만 준 fact(정규 target을 쓰는 길), 다른 offset의 같은 순간.
    first = _value()
    same_instant = _value(valid_at=datetime(2026, 1, 1, 18, tzinfo=ZoneInfo("Asia/Seoul")))
    assert repository.upsert_values([first]) == 1
    # 같은 identity의 재수집은 행을 늘리지 않는다(기본키에서 같은 행으로 판정).
    assert repository.upsert_values([first]) == 0
    assert repository.upsert_values([same_instant]) == 0
    with repository.engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT value_id, known_at FROM weather_values WHERE location_id = 'ident'"
        )).all()
    assert len(rows) == 1
    loaded = repository.latest_values("ident")[0]
    assert loaded.identity_key() == rows[0].value_id

    # 쓰는 길을 우회해 같은 identity·같은 known_at으로 넣어도 hash가 같으므로 기본키가 거부한다.
    with (
        pytest.raises(IntegrityError, match="weather_values_.*pkey"),
        repository.engine.begin() as connection,
    ):
        connection.execute(text("""
            INSERT INTO weather_values
            SELECT * FROM weather_values WHERE location_id = 'ident'
        """))


def test_upgrade_cleans_up_an_interrupted_downgrade(repository) -> None:
    """부모 제약 없이 남은 파티션 사본(제약·색인)을 upgrade가 지운다."""
    _run(repository, "upgrade")
    with repository.engine.begin() as connection:
        first, second = (p for p, _day in existing_partitions(connection)[:2])
        connection.execute(text(
            f"CREATE UNIQUE INDEX {first}_identity_key ON {first} {COLUMNS}"
        ))
        connection.execute(text(
            f"ALTER TABLE {first} ADD CONSTRAINT {first}_identity_key "
            f"UNIQUE USING INDEX {first}_identity_key"
        ))
        connection.execute(text(
            f"CREATE UNIQUE INDEX {second}_identity_key ON {second} {COLUMNS}"
        ))
    assert _children(repository.engine)[first]
    _run(repository, "upgrade")
    assert not any(_children(repository.engine).values())
    with repository.engine.connect() as connection:
        assert connection.scalar(
            text("SELECT to_regclass(:n)"), {"n": f"{second}_identity_key"}
        ) is None


def test_upgrade_refuses_a_foreign_partition_copy(repository) -> None:
    _run(repository, "upgrade")
    with repository.engine.begin() as connection:
        partition = existing_partitions(connection)[0][0]
        connection.execute(text(
            f"ALTER TABLE {partition} ADD CONSTRAINT someone_else UNIQUE {COLUMNS}"
        ))
    try:
        with pytest.raises(RuntimeError, match="충돌"):
            _run(repository, "upgrade")
    finally:
        with repository.engine.begin() as connection:
            connection.execute(text(f"ALTER TABLE {partition} DROP CONSTRAINT someone_else"))


def test_a_large_downgrade_needs_operator_confirmed_headroom(repository, monkeypatch) -> None:
    module = _migration()
    with repository.engine.connect() as connection:
        partitions = [p for p, _day in existing_partitions(connection)]
        connection.execute(text("ANALYZE weather_values"))
        assert module.estimate_rebuild_bytes(connection, partitions) >= 0
        monkeypatch.setattr(module, "SMALL_REBUILD_BYTES", -1)  # 운영 크기처럼 다룬다.
        monkeypatch.delenv(module.REBUILD_FREE_BYTES_ENV, raising=False)
        with pytest.raises(RuntimeError, match=module.REBUILD_FREE_BYTES_ENV):
            module.require_rebuild_headroom(connection, partitions)
        needed = 2 * module.estimate_rebuild_bytes(connection, partitions)
        monkeypatch.setenv(module.REBUILD_FREE_BYTES_ENV, str(needed - 1))
        if needed > 0:
            with pytest.raises(RuntimeError, match="df -B1"):
                module.require_rebuild_headroom(connection, partitions)
        monkeypatch.setenv(module.REBUILD_FREE_BYTES_ENV, str(needed + 1))
        module.require_rebuild_headroom(connection, partitions)


def test_the_accepted_weakening_rows_that_bypass_the_write_path(repository) -> None:
    """받아들인 약화: 쓰기 길을 우회해 hash가 아닌 ``value_id``를 넣으면 같은 identity가 두 번
    들어간다.

    운영 쓰기는 늘 쓰기 길을 거치고, ``identity_audit``가 저장된 행의 등식을 점검한다(ADR-108).
    """
    _run(repository, "upgrade")
    repository.upsert_location(WeatherLocation(
        location_id="weak", name="weak", latitude=37, longitude=127,
    ))
    repository.record_source(
        source_record_key="weak-source", provider="p", dataset_key="d",
        source_entity_type="weather_response", source_entity_id="weak", payload={},
    )
    now = datetime.now(UTC)
    with repository.engine.begin() as connection:
        for value_id in ("not-a-hash-1", "not-a-hash-2"):
            connection.execute(text("""
                INSERT INTO weather_values
                (value_id, location_id, provider, dataset_key, weather_domain, forecast_style,
                 metric_key, value_number, target_at, known_at, collected_at,
                 normalization_version, source_record_key)
                VALUES (:value_id, 'weak', 'p', 'd', 'w', 'short', 'TMP', 1, :now, :now, :now,
                        'fixture', 'weak-source')
            """), {"value_id": value_id, "now": now})
    with repository.engine.connect() as connection, connection.begin():
        assert connection.scalar(text(
            "SELECT count(*) FROM weather_values WHERE location_id = 'weak'"
        )) == 2
        audits = audit_value_ids(connection, per_partition=50)
    assert sum(item.mismatch_count for item in audits) == 2
    assert {"not-a-hash-1", "not-a-hash-2"} <= {
        value_id for item in audits for value_id in item.mismatched
    }


def test_the_audit_finds_nothing_on_write_path_rows(repository) -> None:
    repository.upsert_location(WeatherLocation(
        location_id="ident", name="ident", latitude=37, longitude=127,
    ))
    repository.record_source(
        source_record_key="ident-source", provider="p", dataset_key="d",
        source_entity_type="weather_response", source_entity_id="ident", payload={},
    )
    repository.upsert_values([_value(), _value(metric_key="SKY"), _value(source_record_key=None)])
    with repository.engine.connect() as connection, connection.begin():
        audits = audit_value_ids(connection, per_partition=50)
    assert sum(item.sampled for item in audits) >= 3
    assert sum(item.mismatch_count for item in audits) == 0
