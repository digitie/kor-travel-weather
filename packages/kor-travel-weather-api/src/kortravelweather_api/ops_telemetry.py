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


_HTTP_URL = re.compile(r"""https?://[^\s"'<>]+""", re.IGNORECASE)


def _strip_url_credentials(value: str) -> str:
    def clean(match: re.Match[str]) -> str:
        scheme, _, rest = match[0].partition("://")
        authority, slash, path = rest.partition("?")[0].partition("#")[0].partition("/")
        return f"{scheme}://{authority.rsplit('@', 1)[-1]}{slash}{path}"

    return _HTTP_URL.sub(clean, value)


def _strip_detail_urls(value: Any) -> Any:
    if isinstance(value, str):
        return _strip_url_credentials(value)
    if isinstance(value, dict):
        return {key: _strip_detail_urls(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_strip_detail_urls(item) for item in value]
    return value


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
        try:
            message = record.getMessage()
        except Exception:
            message = str(record.msg)
        detail = getattr(record, "ops_detail", None)
        if error is not None or _SQL_CONTEXT.search(message):
            safe = type(error).__name__ if error is not None else "SQL diagnostic"
            message = f"Database operation failed ({safe})"
            detail = {}
        elif record.exc_info and (exc := record.exc_info[1]) is not None:
            error_type = type(exc)
            message = f"{message} | {error_type.__module__}.{error_type.__qualname__}: {exc}"

        # 공용 핸들러가 메시지를 자르기 전에 URL에서 query, fragment, userinfo를 버린다.
        # 원본 레코드는 다른 logging handler가 그대로 쓴다.
        safe_record = logging.makeLogRecord(
            {
                **record.__dict__,
                "msg": _strip_url_credentials(message),
                "args": (),
                "exc_info": None,
                "exc_text": None,
                "ops_detail": detail,
            }
        )
        output = super().build_record(safe_record)
        output["detail"] = _strip_detail_urls(output["detail"])
        return output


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
