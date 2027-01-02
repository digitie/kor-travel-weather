"""구역 예보 표의 migration이 ORM과 같고 되돌릴 수 있다."""

from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, inspect

from alembic import command
from kortravelweather.repository import Base
from kortravelweather.settings import get_settings

TABLES = {"weather_wildfire_risks", "weather_mountain_forecasts"}


def test_migration_builds_the_declared_tables(monkeypatch, weather_test_database_url):
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL", weather_test_database_url)
    get_settings.cache_clear()
    config = Config("alembic.ini")
    engine = create_engine(weather_test_database_url)
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS ops_console CASCADE")
            connection.exec_driver_sql("DROP SCHEMA public CASCADE")
            connection.exec_driver_sql("CREATE SCHEMA public")
        command.upgrade(config, "head")
        command.downgrade(config, "0073_public_api_keys")
        assert not TABLES & set(inspect(engine).get_table_names())
        command.upgrade(config, "head")
        with engine.connect() as connection:
            context = MigrationContext.configure(connection, opts={
                "include_name": lambda name, kind, _: kind != "table" or name in TABLES,
                "include_object": lambda item, name, kind, *_: (
                    kind != "table" or name in TABLES
                ),
            })
            assert compare_metadata(context, Base.metadata) == []
    finally:
        engine.dispose()
        get_settings.cache_clear()
