"""실제 PostgreSQL dump와 CLI로 원장 복원 계약을 확인한다."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from kortravelweather.ops_console import ensure_ops_console_schema


def test_restore_cli_repairs_a_role_neutral_dump_with_no_sequence_data(
    weather_test_database_url: str,
) -> None:
    postgres_container = os.environ.get("KOR_TRAVEL_WEATHER_TEST_PG_CONTAINER")
    if not postgres_container:
        pytest.skip("PostgreSQL client가 있는 disposable 시험 컨테이너를 지정한다.")

    owner = f"ops_restore_{uuid.uuid4().hex[:12]}"
    source_db, target_db = f"{owner}_source", f"{owner}_target"
    admin_url = make_url(weather_test_database_url)
    source_url = admin_url.set(username=owner, password=owner, database=source_db)
    target_url = source_url.set(database=target_db)
    ledger_id = text("SELECT ledger_id FROM ops_console.ops_event_watermark WHERE id = 1")
    admin = create_engine(admin_url, isolation_level="AUTOCOMMIT")
    source, target = create_engine(source_url), create_engine(target_url)
    try:
        with admin.connect() as conn:
            conn.exec_driver_sql(f"CREATE ROLE {owner} LOGIN PASSWORD '{owner}'")
            conn.exec_driver_sql(f"CREATE DATABASE {source_db} OWNER {owner}")
            conn.exec_driver_sql(f"CREATE DATABASE {target_db} OWNER {owner}")
        assert ensure_ops_console_schema(source)
        with source.begin() as conn:
            conn.execute(text(
                "SELECT ops_console.emit_event('x.weather.test', 'restore-cli', 'before', '{}')"
            ))
            before = conn.scalar(ledger_id)

        client = ["docker", "exec", "-i", postgres_container]
        archives = (
            ["--schema-only", "--schema=ops_console"],
            [
                "--data-only",
                "--table=ops_console.ops_event",
                "--table=ops_console.ops_event_watermark",
                "--table=ops_console.ops_bridge_state",
            ],
        )
        for selection in archives:
            dump = subprocess.run(
                [*client, "pg_dump", "--format=custom", "-U", owner, *selection, source_db],
                capture_output=True, check=True, timeout=60,
            )
            subprocess.run(
                [
                    *client, "pg_restore", "--exit-on-error", "--no-owner", "--no-privileges",
                    "-U", owner, "-d", target_db,
                ],
                input=dump.stdout, capture_output=True, check=True, timeout=60,
            )

        public_can_emit = text(
            "SELECT has_function_privilege("
            "'public', 'ops_console.emit_event(text,text,text,jsonb,text,text)', 'EXECUTE')"
        )
        with target.connect() as conn:
            assert conn.scalar(ledger_id) == before
            assert conn.scalar(public_can_emit) is True
            assert conn.execute(
                text("SELECT last_value, is_called FROM ops_console.ops_event_seq")
            ).one() == (1, False)

        result = subprocess.run(
            [sys.executable, "-m", "kortravelweather.cli", "ops-console-reset"],
            env={
                **os.environ,
                "KOR_TRAVEL_WEATHER_DATABASE_URL": target_url.render_as_string(hide_password=False),
            },
            capture_output=True, check=True, text=True, timeout=60,
        )
        assert json.loads(result.stdout) == {"ops_console_reset": True}
        with target.begin() as conn:
            after = conn.execute(ledger_id).scalar_one()
            assert after != before
            assert conn.scalar(public_can_emit) is False
            conn.execute(text(
                "SELECT ops_console.emit_event('x.weather.test', 'restore-cli', 'after', '{}')"
            ))
        with target.connect() as conn:
            assert conn.execute(text(
                "SELECT seq FROM ops_console.ops_event WHERE key = 'restore-cli' ORDER BY seq"
            )).scalars().all() == [1, 2]
    finally:
        source.dispose()
        target.dispose()
        try:
            with admin.connect() as conn:
                conn.exec_driver_sql(f"DROP DATABASE IF EXISTS {target_db} WITH (FORCE)")
                conn.exec_driver_sql(f"DROP DATABASE IF EXISTS {source_db} WITH (FORCE)")
                conn.exec_driver_sql(f"DROP ROLE IF EXISTS {owner}")
        finally:
            admin.dispose()
