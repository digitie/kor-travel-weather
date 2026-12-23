# SPDX-License-Identifier: GPL-3.0-or-later
"""API lifespan에서 Dagster 브리지와 commit 이후 Telegram 전달을 실행한다."""

from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from time import monotonic
from typing import TYPE_CHECKING, Any

import httpx
from kortravelcommon.backoff import bridge_backoff
from kortravelcommon.ops.alert_delivery import TelegramPolicy, telegram_request
from kortravelcommon.ops.dagster_bridge import DagsterBridge, Fenced
from kortravelcommon.ops.failure_processor import DeliveryResult, process_alerts
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from kortravelweather.ops_telemetry import LEDGER, telemetry_engine

from .ops_dagster import LOCATION, REPOSITORY, WeatherDagsterGraphQL
from .ops_failures import RunRecorder

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from kortravelcommon.schedule_apply import ScheduleApplier
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from kortravelweather.settings import WeatherSettings

    from .ops_collections import WeatherCollections

_LOGGER = logging.getLogger(__name__)
_RECONCILE_SECONDS = 60
_CLAIM = text("""
    WITH due AS (
        SELECT delivery_id
        FROM ops_console.ops_alert_delivery
        WHERE channel = 'telegram' AND status IN ('pending', 'failed') AND attempts < 5
          AND next_attempt_at <= now()
          AND EXISTS (
              SELECT 1 FROM ops_console.ops_bridge_state WHERE id = 1 AND epoch = :epoch FOR SHARE
          )
        ORDER BY next_attempt_at, delivery_id
        LIMIT 1 FOR UPDATE SKIP LOCKED
    )
    UPDATE ops_console.ops_alert_delivery AS delivery
    SET attempts = delivery.attempts + 1,
        status = 'failed',
        error_code = 'UNCONFIRMED',
        next_attempt_at = now() + LEAST(
        interval '1 hour', interval '5 minutes' * power(2, delivery.attempts)
    )
    FROM due, ops_console.ops_failure_occurrence AS occurrence
    WHERE delivery.delivery_id = due.delivery_id AND occurrence.run_id = delivery.run_id
    RETURNING delivery.delivery_id, delivery.signature, delivery.run_id,
              delivery.attempts, occurrence.job_key
""")


class TelegramDelivery:
    def __init__(self, client: httpx.AsyncClient, token: str, chat_id: str, app: str) -> None:
        self.client = client
        self.token = token
        self.chat_id = chat_id
        self.app = app

    async def send_due(self, engine: AsyncEngine, *, epoch: int) -> None:
        async def claim(db: AsyncConnection) -> list[Any]:
            row = (await db.execute(_CLAIM, {"epoch": epoch})).one_or_none()
            return [] if row is None else [row]

        async def send(row: Any) -> str | None:
            message = f"[{self.app}] {row.job_key} · {row.signature}\nrun {row.run_id}"
            return await self._send(message)

        async def finish(db: AsyncConnection, row: Any, result: DeliveryResult) -> bool:
            update = await db.execute(
                text("""
                UPDATE ops_console.ops_alert_delivery
                SET status = :status, error_code = :error,
                    sent_at = CASE WHEN :status = 'sent' THEN now() ELSE NULL END
                WHERE delivery_id = :id AND attempts = :attempt
            """),
                {
                    "status": result.status,
                    "error": result.error,
                    "id": row.delivery_id,
                    "attempt": row.attempts,
                },
            )
            return update.rowcount == 1

        await process_alerts(engine, claim, send, finish)

    async def _send(self, message: str) -> str | None:
        return await telegram_request(
            self.client, token=self.token, chat_id=self.chat_id, message=message,
            policy=TelegramPolicy(
                timeout=5, size=64 * 1024, network="TELEGRAM_UNAVAILABLE",
                bad_json="TELEGRAM_UNAVAILABLE",
            ),
        )


async def _reconcile(applier: ScheduleApplier) -> None:
    try:
        await applier.reconcile()
    except Exception as error:  # noqa: BLE001 - 실행 관찰은 계속한다.
        _LOGGER.warning("weather schedule settings check failed (%s)", type(error).__name__)


async def _poll(
    bridge: DagsterBridge,
    delivery: TelegramDelivery | None,
    applier: ScheduleApplier | None = None,
) -> None:
    backoff = 1.0
    reconcile_at = 0.0
    while True:
        delay = bridge.election_interval
        try:
            stats = await bridge.poll_once()
            if stats is not None:
                delay = bridge.active_interval if stats.open_runs else bridge.idle_interval
                if (
                    delivery is not None
                    and await bridge.ensure_leader()
                    and bridge.epoch == stats.epoch
                ):
                    await delivery.send_due(bridge.engine, epoch=stats.epoch)
                if applier is not None and monotonic() >= reconcile_at:
                    # 저장했지만 아직 반영되지 않은 수집 주기를 leader 하나만 1분마다 맞춘다.
                    reconcile_at = monotonic() + _RECONCILE_SECONDS
                    await _reconcile(applier)
            backoff = 1.0
        except Fenced:
            await bridge.step_down()
        except Exception as error:
            # Never log URL, transport exception text, GraphQL response, or SQL parameters.
            _LOGGER.warning("weather Dagster bridge poll failed (%s)", type(error).__name__)
            delay, backoff = bridge_backoff(backoff)
        await asyncio.sleep(delay)


@asynccontextmanager
async def ops_bridge_lifespan(
    settings: WeatherSettings, *, enabled: bool, collections: WeatherCollections | None = None
) -> AsyncIterator[None]:
    if not enabled:
        yield
        return

    assert settings.ops_dagster_origin is not None
    engine = telemetry_engine(settings.database_url)
    leader_engine = create_async_engine(
        engine.url,
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={
            "connect_timeout": 3,
            "application_name": "weather-ops-dagster-leader",
            "keepalives": 1,
            "keepalives_idle": 10,
            "keepalives_interval": 5,
            "keepalives_count": 3,
            "options": "-c statement_timeout=4000",
        },
    )
    try:
        async with AsyncExitStack() as clients:
            client = await clients.enter_async_context(
                httpx.AsyncClient(follow_redirects=False, trust_env=False)
            )
            graphql = WeatherDagsterGraphQL(client, settings.ops_dagster_origin + "/graphql")
            token = settings.ops_telegram_bot_token
            chat = settings.ops_telegram_chat_id
            delivery = None
            if settings.ops_telegram_enabled and token and chat:
                # 봇 토큰이 포함된 URL은 Dagster 클라이언트의 훅과 공유하지 않는다.
                telegram = await clients.enter_async_context(
                    httpx.AsyncClient(follow_redirects=False, trust_env=False)
                )
                delivery = TelegramDelivery(
                    telegram, token.get_secret_value(), chat, settings.ops_app
                )
                if collections is not None:
                    collections.notify = delivery._send
            bridge = DagsterBridge(
                engine=engine,
                leader_engine=leader_engine,
                cfg=LEDGER,
                graphql=graphql,
                code_locations=(LOCATION,),
                repositories={LOCATION: REPOSITORY},
                prepare_finished=graphql.prepare_finished,
                on_run_finished=RunRecorder(telegram_enabled=delivery is not None),
                page_limit=300,
                runs_limit=300,
                max_run_pages=8,
            )
            applier = None if collections is None else collections.applier
            task = asyncio.create_task(
                _poll(bridge, delivery, applier), name="weather-ops-dagster-bridge"
            )
            try:
                yield
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
                await bridge.step_down()
    finally:
        await leader_engine.dispose()
        await engine.dispose()
