"""0051: 포인터 표의 제공처 전용 색인 셋 제거(소유자 결정 2026-12-04).

- 왕복·멱등·INVALID 재빌드·같은 이름 다른 정의 거부·열린 transaction 뒤의 긴 대기.
- 큰 downgrade는 운영자가 확인한 디스크 여유가 있어야 한다.
- 제공처 필터 마커의 결과는 그대로이고, 읽는 양의 정직한 상한은
  ``test_marker_metric_batch_work``·``test_provider_filter``가 잡는다.
"""

from __future__ import annotations

import importlib.util
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text

from kortravelweather.repository import WeatherRepository


def _migration() -> Any:
    path = Path("alembic/versions/0051_provider_pointer_index_drop.py")
    spec = importlib.util.spec_from_file_location("provider_pointer_index_drop", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


MODULE = _migration()
NAMES = tuple(MODULE.INDEXES)


def _state(engine: Any) -> dict[str, tuple[int, bool, str]]:
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT c.relname, c.oid::int, i.indisvalid, pg_get_indexdef(c.oid) FROM pg_class c "
            "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname = ANY(:names)"
        ), {"names": list(NAMES)}).all()
    return {row[0]: (row[1], row[2], row[3]) for row in rows}


def _drop_all(engine: Any) -> None:
    with engine.begin() as connection:
        for name in NAMES:
            connection.execute(text(f"DROP INDEX IF EXISTS {name}"))


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    _drop_all(repository.engine)
    yield repository
    _drop_all(repository.engine)
    repository.engine.dispose()


def _run(repository: WeatherRepository, step: str) -> None:
    module = _migration()
    with (
        repository.engine.connect() as connection,
        Operations.context(MigrationContext.configure(connection)),
    ):
        getattr(module, step)()


def test_revision_chain() -> None:
    assert len(MODULE.revision) <= 32
    assert MODULE.down_revision == "0050_values_identity_drop"
    assert MODULE.CONCURRENT_LOCK_TIMEOUT_MS >= 300_000
    assert set(NAMES) == {
        "ix_weather_current_values_provider_marker",
        "ix_weather_current_values_marker_provider_current",
        "ix_weather_current_values_marker_provider_forecast",
    }


def test_drop_is_idempotent_and_downgrade_rebuilds_the_original_definitions(repository) -> None:
    _run(repository, "upgrade")  # 이미 없으면 그대로 끝난다.
    assert _state(repository.engine) == {}
    _run(repository, "downgrade")
    rebuilt = _state(repository.engine)
    assert set(rebuilt) == set(NAMES) and all(valid for _oid, valid, _d in rebuilt.values())
    marker = rebuilt["ix_weather_current_values_provider_marker"][2]
    assert "(location_id, provider, metric_key, (" in marker and "CASE" in marker
    current = rebuilt["ix_weather_current_values_marker_provider_current"][2]
    assert "target_at DESC" in current
    assert "INCLUDE (forecast_style, weather_domain, dataset_key)" in current
    forecast = rebuilt["ix_weather_current_values_marker_provider_forecast"][2]
    assert "ultra_short" in forecast and "target_at DESC" not in forecast
    _run(repository, "downgrade")  # 유효한 색인은 다시 만들지 않는다.
    assert _state(repository.engine) == rebuilt
    name = "ix_weather_current_values_marker_provider_forecast"
    with repository.engine.begin() as connection:
        # 중단된 CONCURRENTLY 빌드가 남기는 모양.
        connection.execute(text(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass(:name)"
        ), {"name": name})
    _run(repository, "downgrade")
    again = _state(repository.engine)
    assert again[name][1] is True and again[name][0] != rebuilt[name][0]
    assert {k: v for k, v in again.items() if k != name} == {
        k: v for k, v in rebuilt.items() if k != name
    }
    _run(repository, "upgrade")
    assert _state(repository.engine) == {}


def test_the_orm_and_the_upgrade_agree(repository) -> None:
    """``create_all``(ORM)도 세 색인을 만들지 않는다."""
    _drop_all(repository.engine)
    repository.create_schema()
    assert _state(repository.engine) == {}


@pytest.mark.parametrize("step", ["upgrade", "downgrade"])
@pytest.mark.parametrize(
    "definition",
    [
        "(location_id, provider, metric_key)",
        "(location_id, provider, metric_key, target_at DESC, known_at DESC NULLS LAST, "
        "source_record_key DESC NULLS LAST, value_id DESC) "
        "WHERE metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY') "
        "AND forecast_style IN ('observed', 'nowcast')",
        # 열·순서·조건은 같고 opclass만 다르다 — 전체 정의 비교가 잡는다.
        MODULE.INDEXES["ix_weather_current_values_marker_provider_current"][0].replace(
            "(location_id, provider,", "(location_id, provider varchar_pattern_ops,", 1,
        ),
        # WITH(reloptions)만 다르다.
        MODULE.INDEXES["ix_weather_current_values_marker_provider_current"][0].replace(
            " WHERE ", " WITH (fillfactor = 70) WHERE ", 1,
        ),
    ],
)
def test_a_same_named_index_with_another_definition_is_refused(
    repository, step: str, definition: str,
) -> None:
    name = "ix_weather_current_values_marker_provider_current"
    with repository.engine.begin() as connection:
        connection.execute(text(f"CREATE INDEX {name} ON weather_current_values {definition}"))
    before = _state(repository.engine)
    with pytest.raises(RuntimeError, match="충돌"):
        _run(repository, step)
    assert _state(repository.engine) == before  # 지우지도 다시 만들지도 않는다.


def test_a_regenerated_definition_is_accepted(repository) -> None:
    """PostgreSQL이 다시 펼친 정의(``pg_get_indexdef``)로 지은 같은 색인도 이 revision의 것이다."""
    _run(repository, "downgrade")
    with repository.engine.begin() as connection:
        definitions = dict(connection.execute(text(
            "SELECT relname, pg_get_indexdef(oid) FROM pg_class WHERE relname = ANY(:names)"
        ), {"names": list(NAMES)}).all())
        for name, definition in definitions.items():
            connection.execute(text(f"DROP INDEX {name}"))
            connection.execute(text(definition))
    _run(repository, "upgrade")
    assert _state(repository.engine) == {}


def test_concurrent_statements_wait_long_for_old_transactions(repository) -> None:
    """CONCURRENTLY의 virtualxid 대기도 lock_timeout을 받는다 — 5초가 아니라 300초로 기다린다."""
    _run(repository, "downgrade")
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
    assert _state(repository.engine) == {}
    with repository.engine.connect() as connection:
        assert connection.scalar(text("SHOW lock_timeout")) != "5min"


def test_a_large_downgrade_needs_operator_confirmed_headroom(repository, monkeypatch) -> None:
    module = _migration()
    with repository.engine.connect() as connection:
        assert module.estimate_rebuild_bytes(connection, list(NAMES)) >= 0
        monkeypatch.setattr(module, "SMALL_REBUILD_BYTES", -1)  # 운영 크기처럼 다룬다.
        monkeypatch.delenv(module.REBUILD_FREE_BYTES_ENV, raising=False)
        with pytest.raises(RuntimeError, match=module.REBUILD_FREE_BYTES_ENV):
            module.require_rebuild_headroom(connection, list(NAMES))
        needed = 2 * module.estimate_rebuild_bytes(connection, list(NAMES))
        monkeypatch.setenv(module.REBUILD_FREE_BYTES_ENV, str(needed + 1))
        module.require_rebuild_headroom(connection, list(NAMES))


def test_downgrade_restores_the_exact_0050_definitions(weather_test_database_url, monkeypatch):
    """alembic 0050이 남긴 세 색인의 ``indexdef``와 0051 downgrade가 다시 지은 것이 같다."""
    from alembic.config import Config

    from alembic import command
    from kortravelweather.settings import get_settings

    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", weather_test_database_url)
    get_settings.cache_clear()
    repo = WeatherRepository(weather_test_database_url)

    def definitions() -> dict[str, str]:
        with repo.engine.connect() as connection:
            return dict(connection.execute(text(
                "SELECT indexname, indexdef FROM pg_indexes WHERE indexname = ANY(:names)"
            ), {"names": list(NAMES)}).all())

    try:
        with repo.engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        config = Config("alembic.ini")
        command.upgrade(config, "0050_values_identity_drop")
        before = definitions()
        assert set(before) == set(NAMES)
        command.upgrade(config, "0051_provider_pointer_index_drop")
        assert definitions() == {}
        command.downgrade(config, "0050_values_identity_drop")
        assert definitions() == before
        command.upgrade(config, "head")
        assert definitions() == {}
    finally:
        repo.engine.dispose()
        get_settings.cache_clear()
