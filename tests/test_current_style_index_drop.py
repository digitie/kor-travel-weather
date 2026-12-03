"""0049: 운영에서 읽히지 않은 ``ix_weather_current_values_location_style_target`` 제거·왕복."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text

from kortravelweather.repository import WeatherRepository

INDEX = "ix_weather_current_values_location_style_target"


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


def test_revision_chain() -> None:
    module = _migration()
    assert len(module.revision) <= 32
    assert module.down_revision == "0048_export_fresh_indexes"


def test_drop_is_idempotent_and_downgrade_rebuilds_the_0007_definition(
    weather_test_database_url,
) -> None:
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    module = _migration()
    try:
        with (
            repository.engine.connect() as connection,
            Operations.context(MigrationContext.configure(connection)),
        ):
            module.upgrade()
            assert _state(repository.engine) is None
            module.upgrade()  # 이미 없으면 그대로 끝난다.
            module.downgrade()
            rebuilt = _state(repository.engine)
            assert rebuilt is not None and rebuilt[1] is True
            assert rebuilt[2].endswith(
                "USING btree (location_id, forecast_style, target_at, value_id)"
            )
            module.downgrade()  # 유효한 색인은 다시 만들지 않는다.
            assert _state(repository.engine) == rebuilt
            with repository.engine.begin() as other:
                # 중단된 CONCURRENTLY 빌드가 남기는 모양.
                other.execute(text(
                    "UPDATE pg_index SET indisvalid = false "
                    "WHERE indexrelid = to_regclass(:name)"
                ), {"name": INDEX})
            module.downgrade()
            again = _state(repository.engine)
            assert again is not None and again[1] is True and again[0] != rebuilt[0]
            module.upgrade()
        assert _state(repository.engine) is None
    finally:
        repository.engine.dispose()
