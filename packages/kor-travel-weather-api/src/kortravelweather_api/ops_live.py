"""Weather operations capabilities and Common live transport."""

from __future__ import annotations

import asyncio
import hmac
import logging
from contextlib import asynccontextmanager, suppress
from time import monotonic
from typing import TYPE_CHECKING, Any
from weakref import WeakKeyDictionary

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from kortravelcommon.ops.events import read_watermark
from kortravelcommon.ops.live import (
    DEFAULT_TOPICS,
    LiveHub,
    LiveLimits,
    Principal,
    app_topic,
    build_live_router,
)
from kortravelcommon.ops.models import Capabilities, Envelope, OpsMeta, OpsProblem
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine

from kortravelweather.ops_console import OPS_CONSOLE_SCHEMA, SYNC_CONSOLE_TOPIC

from .response import request_id

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from fastapi import FastAPI
    from kortravelcommon.ops.live import _Connection

    from kortravelweather.settings import WeatherSettings

OPS_PREFIX = "/v1/ops"
ADMIN_ACTOR = "weather-admin"
ADMIN_OPS_SCOPES = frozenset({"ops:read", "ops:logs"})
_BRIDGE_TOPICS = {"dagster.run", "dagster.step", "failure.signature"}
_LEDGER_WATCH_SECONDS = 5.0
_LOGGER = logging.getLogger(__name__)


class OpsHttpError(Exception):
    def __init__(
        self, status: int, code: str, title: str, *, result: str | None = None,
        action_id: str | None = None,
    ) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.title = title
        self.result = result
        self.action_id = action_id


def ops_problem(request: Request, exc: OpsHttpError) -> JSONResponse:
    rid = request_id(request)
    request.state.ops_error_code = exc.code
    return JSONResponse(
        {
            "type": "about:blank",
            "title": exc.title,
            "status": exc.status,
            "code": exc.code,
            "request_id": rid,
            "errors": [],
            **({"result": exc.result, "action_id": exc.action_id}
               if exc.result is not None or exc.action_id is not None else {}),
        },
        status_code=exc.status,
        media_type="application/problem+json",
        headers={"X-Request-ID": rid, "Cache-Control": "no-store"},
    )


class WeatherLiveHub(LiveHub):
    # Common dev8 does not track ledger generations after hello. Remember the generation
    # sent to each connection, including during the first watcher interval.
    _hello_ledgers: WeakKeyDictionary[_Connection, str]

    async def _hello(self, conn: _Connection) -> dict[str, Any]:
        hello = await super()._hello(conn)
        ledger_id = str(hello["ledger_id"])
        self._hello_ledgers[conn] = ledger_id
        # A connection arriving before the watcher runs must not attach to an old tailer.
        self._close_replaced_ledger(ledger_id)
        return hello

    def _close_replaced_ledger(self, ledger_id: str) -> None:
        clients = tuple(self.connections)
        if any(
            conn in self._hello_ledgers and self._hello_ledgers[conn] != ledger_id
            for conn in clients
        ):
            # End every active subscription so the shared tailer starts from the new ledger.
            for conn in clients:
                conn.close(4000, "ledger_changed")

    async def _watch_ledger(self) -> None:
        while True:
            await asyncio.sleep(_LEDGER_WATCH_SECONDS)
            if not self.connections:
                continue
            try:
                async with self.engine.connect() as db:
                    _, current = await read_watermark(db, self.schema)
            except (SQLAlchemyError, LookupError):
                _LOGGER.warning("weather ops live ledger check failed")
                continue
            self._close_replaced_ledger(current)

    @asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        self._hello_ledgers = WeakKeyDictionary()
        watch = (
            asyncio.create_task(self._watch_ledger(), name="weather-ops-ledger-watch")
            if self.allowed_origins
            else None
        )
        try:
            yield
        finally:
            try:
                if watch is not None:
                    watch.cancel()
                    with suppress(asyncio.CancelledError):
                        await watch
                await self.shutdown()
            finally:
                await self.engine.dispose()


async def require_ops_admin(request: Request) -> Principal:
    # The server-side BFF token grants the existing single Weather administrator role.
    expected = request.app.state.settings.require_admin_token()
    supplied = request.headers.get("x-admin-token", "").encode()
    if not expected or not hmac.compare_digest(supplied, expected.encode()):
        raise OpsHttpError(
            403, "FORBIDDEN", "Forbidden",
            result="rejected" if request.url.path.startswith(f"{OPS_PREFIX}/actions") else None,
        )
    return Principal(sub=ADMIN_ACTOR, scopes=ADMIN_OPS_SCOPES)


def install_ops_live(
    app: FastAPI, settings: WeatherSettings, *, rest_capabilities: tuple[str, ...] = (),
    actions: tuple[str, ...] = (),
) -> WeatherLiveHub:
    secret = settings.ops_live_ticket_secret
    key = secret.get_secret_value() if secret is not None else ""
    if key and (key != key.strip() or len(key.encode("utf-8")) < 32):
        raise ValueError("KT_OPS_LIVE_TICKET_SECRET requires at least 32 bytes without padding")
    admin_token = settings.require_admin_token()
    if key and key in {
        admin_token,
        settings.require_metrics_token(),
        settings.require_service_read_token(),
    }:
        raise ValueError("KT_OPS_LIVE_TICKET_SECRET must differ from Weather API tokens")
    origins = settings.ops_live_allowed_origins if key else ()
    enabled = bool(origins)
    topics = [
        topic for topic in DEFAULT_TOPICS
        if topic.name == "log.tail"
        or (actions and topic.name in {"action", "failure.signature"})
        or (settings.ops_bridge_enabled and topic.name in _BRIDGE_TOPICS)
    ]
    if settings.ops_bridge_enabled and actions:
        topics.append(app_topic("weather", SYNC_CONSOLE_TOPIC.rsplit(".", 1)[1],
                                durable=True, filter_keys=("dataset_key", "provider")))
    hub = WeatherLiveHub(
        create_async_engine(
            make_url(settings.database_url).set(drivername="postgresql+psycopg"),
            pool_size=3,
            max_overflow=2,
            pool_timeout=2,
            pool_pre_ping=True,
            hide_parameters=True,
            connect_args={
                "connect_timeout": 3,
                "application_name": "weather-ops-live",
                "options": "-c statement_timeout=4000 -c lock_timeout=1000",
            },
        ),
        OPS_CONSOLE_SCHEMA,
        audience=f"{settings.ops_app}-ops-live",
        ticket_keys=key,
        allowed_origins=origins,
        topics=topics,
        limits=LiveLimits(replay_concurrency=2),
    )

    async def require_live_admin(request: Request) -> Principal:
        if not enabled:
            raise OpsHttpError(404, "NOT_FOUND", "Not Found")
        return await require_ops_admin(request)

    async def handle_ops_error(request: Request, exc: Exception) -> Response:
        assert isinstance(exc, OpsHttpError)
        return ops_problem(request, exc)

    app.add_exception_handler(OpsHttpError, handle_ops_error)
    # Next owns the admin session and will mint origin-bound Common tickets.
    app.include_router(
        build_live_router(hub, authenticate=require_live_admin, issue_tickets=False),
        prefix=OPS_PREFIX,
    )
    router = APIRouter()

    @router.get(
        "/capabilities",
        response_model=Envelope[Capabilities],
        responses={403: {"model": OpsProblem}},
        dependencies=[Depends(require_ops_admin)],
    )
    async def capabilities(request: Request, response: Response) -> Envelope[Capabilities]:
        start = monotonic()
        response.headers["Cache-Control"] = "no-store"
        return Envelope[Capabilities](
            data=Capabilities(
                capabilities=[*rest_capabilities, *(["live"] if enabled else [])],
                topics=list(hub.topics) if enabled else [],
                actions=list(actions),
            ),
            meta=OpsMeta(
                request_id=request_id(request),
                duration_ms=int((monotonic() - start) * 1000),
            ),
        )

    app.include_router(router, prefix=OPS_PREFIX)
    return hub
