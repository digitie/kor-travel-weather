"""Weather API wiring for Common request IDs and bounded operational logs."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Mapping
from contextlib import asynccontextmanager, nullcontext, suppress
from ipaddress import ip_address, ip_network
from secrets import token_bytes
from typing import TYPE_CHECKING, Any

from kortravelcommon.ops.calllog import QueueCallSink
from kortravelcommon.ops.log_handler import OpsLogHandler, ops_log_writer
from kortravelcommon.ops.request_id import RequestIdMiddleware
from kortravelcommon.ops.request_log import RequestLogMiddleware, request_log_writer
from kortravelcommon.ops.store import call_log_writer
from psycopg import Error as PsycopgError
from sqlalchemy.exc import StatementError

from kortravelweather.ops_calllog import WeatherCallSink, bind_sink
from kortravelweather.ops_telemetry import LEDGER, telemetry_engine

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from contextlib import AbstractContextManager

    from fastapi import FastAPI
    from starlette.types import Scope

    from kortravelweather.settings import WeatherSettings

_SQL_CONTEXT = re.compile(
    r"\[(?:SQL|parameters):|^\s*(?:DETAIL|HINT|CONTEXT|STATEMENT|QUERY):",
    re.IGNORECASE | re.MULTILINE,
)


def _database_error(record: logging.LogRecord) -> BaseException | None:
    args = record.args.values() if isinstance(record.args, Mapping) else record.args or ()
    candidates = [arg for arg in args if isinstance(arg, BaseException)]
    if record.exc_info and record.exc_info[1] is not None:
        candidates.append(record.exc_info[1])
    seen: set[int] = set()
    while candidates:
        candidate = candidates.pop()
        if id(candidate) in seen:
            continue
        seen.add(id(candidate))
        if isinstance(candidate, (StatementError, PsycopgError)):
            return candidate
        candidates.extend(
            cause for cause in (candidate.__cause__, candidate.__context__) if cause is not None
        )
    return None


def trusted_request_id_peers(cidrs: list[str]) -> Callable[[Scope], bool]:
    networks = tuple(ip_network(value, strict=False) for value in cidrs)

    def trusted(scope: Scope) -> bool:
        peer = scope.get("client")
        if peer is None or not networks:
            return False
        try:
            address = ip_address(peer[0])
        except ValueError:
            return False
        return any(address in network for network in networks)

    return trusted


class WeatherOpsLogHandler(OpsLogHandler):
    def build_record(self, record: logging.LogRecord) -> dict[str, Any]:
        error = _database_error(record)
        if error is not None or _SQL_CONTEXT.search(record.getMessage()):
            safe = type(error).__name__ if error is not None else "SQL diagnostic"
            record = logging.makeLogRecord(
                {
                    **record.__dict__,
                    "msg": "Database operation failed (%s)",
                    "args": (safe,),
                    "exc_info": None,
                    "exc_text": None,
                    "ops_detail": {},
                }
            )
        return super().build_record(record)


def _emits_to_root(logger: logging.Logger) -> bool:
    parent: logging.Logger | None = logger
    while parent is not None and parent.name != "root":
        if not parent.propagate:
            return False
        parent = parent.parent
    return parent is not None


class WeatherApiOps:
    def __init__(self, settings: WeatherSettings, *, persist: bool) -> None:
        self._settings = settings
        self._engine = telemetry_engine(settings.database_url) if persist else None
        self._requests = (
            QueueCallSink(request_log_writer(self._engine, LEDGER))
            if self._engine is not None
            else None
        )
        self._calls = (
            WeatherCallSink(call_log_writer(self._engine, LEDGER), process="api")
            if self._engine is not None
            else None
        )

    def bind_calls(self) -> AbstractContextManager[None]:
        return nullcontext() if self._calls is None else bind_sink(self._calls)

    def install(self, api: FastAPI) -> None:
        if self._requests is not None:
            api.add_middleware(
                RequestLogMiddleware, sink=self._requests, client_key=token_bytes(32)
            )
        # A BFF/service peer must be explicitly configured. Browser-supplied IDs are ignored.
        api.add_middleware(
            RequestIdMiddleware,
            trust_incoming=trusted_request_id_peers(self._settings.ops_request_id_peer_cidrs),
        )

    @asynccontextmanager
    async def lifespan(self) -> AsyncIterator[None]:
        if self._engine is None or self._requests is None or self._calls is None:
            yield
            return
        root = logging.getLogger()
        uvicorn = logging.getLogger("uvicorn.error")
        targets = [root] if _emits_to_root(uvicorn) else [root, uvicorn]
        # Preserve Python's stderr fallback when our handler is root's only configured handler.
        fallback = logging.lastResort if not root.handlers else None
        self._requests.start()
        self._calls.start()
        logs = WeatherOpsLogHandler()
        logs.start(ops_log_writer(self._engine, LEDGER))
        if fallback is not None:
            root.addHandler(fallback)
        for logger in targets:
            logger.addHandler(logs)
        try:
            yield
        finally:
            for logger in targets:
                logger.removeHandler(logs)
            if fallback is not None:
                root.removeHandler(fallback)
            try:
                async with asyncio.TaskGroup() as tasks:
                    for stop in (self._requests.stop, self._calls.stop, logs.stop):
                        tasks.create_task(_bounded_stop(stop))
            finally:
                await self._engine.dispose()


async def _bounded_stop(stop: Callable[[], Awaitable[None]]) -> None:
    with suppress(TimeoutError):
        async with asyncio.timeout(8):
            await stop()
