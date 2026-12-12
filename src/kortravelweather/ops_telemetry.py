"""Shared operations telemetry settings for Weather processes."""

from __future__ import annotations

from kortravelcommon.ops.events import LedgerConfig
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from kortravelweather.ops_console import (
    OPS_CONSOLE_BRIDGE_KEY,
    OPS_CONSOLE_LEDGER_KEY,
    OPS_CONSOLE_LOCK_TIMEOUT,
    OPS_CONSOLE_MAINTENANCE_ROLES,
    OPS_CONSOLE_NAMESPACE,
    OPS_CONSOLE_RUNTIME_ROLES,
    OPS_CONSOLE_SCHEMA,
)

LEDGER = LedgerConfig(
    namespace_key=OPS_CONSOLE_NAMESPACE,
    schema=OPS_CONSOLE_SCHEMA,
    ledger_key=OPS_CONSOLE_LEDGER_KEY,
    bridge_key=OPS_CONSOLE_BRIDGE_KEY,
    runtime_roles=OPS_CONSOLE_RUNTIME_ROLES,
    maintenance_roles=OPS_CONSOLE_MAINTENANCE_ROLES,
    lock_timeout=OPS_CONSOLE_LOCK_TIMEOUT,
)


def telemetry_engine(database_url: str) -> AsyncEngine:
    url = make_url(database_url).set(drivername="postgresql+psycopg")
    return create_async_engine(
        url,
        pool_size=1,
        max_overflow=0,
        pool_timeout=2,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={
            "connect_timeout": 3,
            "application_name": "weather-ops-telemetry",
            "options": "-c statement_timeout=4000 -c lock_timeout=1000",
        },
    )


async def purge_operational_telemetry(
    database_url: str, *, budget_seconds: float, include_bridge: bool = False
) -> dict[str, int]:
    """Maintain telemetry outside Weather's fact-retention transaction."""
    import time
    from datetime import timedelta

    from kortravelcommon.ops.events import purge_ledger
    from kortravelcommon.ops.purge import purge_older_than
    from sqlalchemy import text

    engine = telemetry_engine(database_url)
    expires = time.monotonic() + budget_seconds
    outcome: dict[str, int] = {}
    try:
        retention = [
            ("ops_log", "at", 14),
            ("ops_request_log", "at", 7),
            ("ops_call_log", "started_at", 30),
        ]
        if include_bridge:
            retention.extend((
                ("ops_run_summary", "ended_at", 90),
                ("ops_failure_occurrence", "at", 90),
                ("ops_alert_delivery", "created_at", 90),
                ("ops_failure_signature", "last_seen_at", 180),
            ))
        for table, field, days in retention:
            budget = expires - time.monotonic()
            if budget <= 0:
                return outcome
            outcome[table] = await purge_older_than(
                engine,
                f"{LEDGER.schema}.{table}",
                field,
                timedelta(days=days),
                budget_seconds=budget,
            )
        budget = expires - time.monotonic()
        if budget <= 0:
            return outcome
        _, outcome["ops_event"] = await purge_ledger(engine, LEDGER.schema, budget_seconds=budget)

        # Retain in-progress leases, including stale leases needed for recovery.
        actions = LEDGER.q("ops_action")
        sql = text(f"""DELETE FROM {actions} WHERE id IN (
            SELECT id FROM {actions} WHERE state='done'
              AND created_at < now() - interval '400 days'
              ORDER BY created_at LIMIT 5000
        ) AND state='done' """)
        while time.monotonic() < expires:
            async with engine.begin() as connection:
                deleted = (await connection.execute(sql)).rowcount
            outcome["ops_action"] = outcome.get("ops_action", 0) + deleted
            if deleted < 5000:
                break
        return outcome
    finally:
        await engine.dispose()
