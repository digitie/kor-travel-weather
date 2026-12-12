"""Bounded, body-aware recording for Weather's HTTP clients."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import time
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import Future
from threading import Lock, Thread
from typing import TYPE_CHECKING, Any, TypeVar

import httpx
from kortravelcommon.ops.calllog import CallSink, QueueCallSink, build_call_record
from kortravelcommon.ops.context import bind_call_context, step_key_var
from kortravelcommon.ops.store import call_log_writer

from kortravelweather.metrics import note_ops_call_records_dropped
from kortravelweather.ops_telemetry import LEDGER, telemetry_engine

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

_sink: contextvars.ContextVar[CallSink | None] = contextvars.ContextVar(
    "weather_ops_call_sink", default=None
)
_Client = TypeVar("_Client")
_step_key: contextvars.ContextVar[Callable[[], str | None] | None] = contextvars.ContextVar(
    "weather_ops_step_key", default=None,
)


@contextlib.contextmanager
def bind_sink(sink: CallSink) -> Iterator[None]:
    previous = _sink.set(sink)
    try:
        yield
    finally:
        _sink.reset(previous)


class WeatherCallSink(QueueCallSink):
    """Export drops from queue pressure and failed writes using fixed process labels."""

    def __init__(
        self,
        writer: Callable[[list[dict[str, Any]]], Awaitable[None]],
        *,
        process: str,
    ) -> None:
        super().__init__(writer)
        self.process = process
        self._reported_drops = 0
        self._count_lock = Lock()

    def _report_drops(self) -> None:
        if self.dropped == self._reported_drops:
            return
        with self._count_lock:
            total = self.dropped
            if total > self._reported_drops:
                note_ops_call_records_dropped(self.process, total - self._reported_drops)
                self._reported_drops = total

    def submit(self, record: dict[str, Any]) -> None:
        super().submit(record)
        self._report_drops()

    async def flush(self) -> None:
        try:
            await super().flush()
        finally:
            self._report_drops()


@contextlib.contextmanager
def collection_call_log(
    database_url: str, *, run_id: str, request_id: str | None = None,
    resolve_step: Callable[[], str | None] | None = None,
) -> Iterator[None]:
    """Drain a small queue on one loop, even when a collector uses several short loops."""
    engine = telemetry_engine(database_url)
    sink = WeatherCallSink(call_log_writer(engine, LEDGER), process="dagster")
    finished: Future[None] = Future()

    async def run() -> None:
        sink.start()
        try:
            await asyncio.wrap_future(finished)
        finally:
            try:
                async with asyncio.timeout(6):
                    await sink.stop()
            except TimeoutError:
                pass
            await engine.dispose()

    worker = Thread(target=lambda: asyncio.run(run()), name="weather-ops-calllog", daemon=True)
    worker.start()
    step_token = _step_key.set(resolve_step)
    try:
        with bind_call_context(run_id=run_id, request_id=request_id), bind_sink(sink):
            yield
    finally:
        _step_key.reset(step_token)
        finished.set_result(None)
        worker.join(timeout=7)


class _Call:
    def __init__(self, sink: CallSink, target: str, request: httpx.Request) -> None:
        self.sink = sink
        self.target = target
        self.request = request
        self.wall_clock = time.time()
        self.clock = time.monotonic()
        self.done = False
        resolve_step = _step_key.get()
        self.step_key = step_key_var.get() or (resolve_step() if resolve_step else None)

    def complete(
        self,
        *,
        response: httpx.Response | None = None,
        size: int | None = None,
        error: BaseException | None = None,
        incomplete: bool = False,
    ) -> None:
        if self.done:
            return
        self.done = True
        try:
            # These providers accept coordinates and credentials in query strings.
            # Retain only origin and path. Common then redacts known token-in-path forms.
            url = self.request.url.copy_with(
                query=None, fragment=None, username=None, password=None
            )
            with bind_call_context(step_key=self.step_key):
                self.sink.submit(
                    build_call_record(
                        target=self.target,
                        method=self.request.method,
                        url=str(url),
                        started=self.wall_clock,
                        ended=self.wall_clock + (time.monotonic() - self.clock),
                        status=(
                            response.status_code if response is not None and error is None else None
                        ),
                        bytes_in=size,
                        error=error,
                        result_code=(
                            "body_incomplete"
                            if incomplete
                            else "body_read_failed"
                            if response is not None and error is not None
                            else None
                        ),
                    )
                )
        except Exception:
            # A broken or saturated sink must not affect the provider call.
            pass


class _SyncBody(httpx.SyncByteStream):
    def __init__(self, inner: httpx.SyncByteStream, call: _Call, response: httpx.Response) -> None:
        self.inner = inner
        self.call = call
        self.response = response
        self.size = 0

    def __iter__(self) -> Iterator[bytes]:
        try:
            for chunk in self.inner:
                self.size += len(chunk)
                yield chunk
        except GeneratorExit:
            self.call.complete(response=self.response, size=self.size, incomplete=True)
            raise
        except BaseException as error:
            self.call.complete(response=self.response, size=self.size, error=error)
            raise
        self.call.complete(response=self.response, size=self.size)

    def close(self) -> None:
        try:
            self.inner.close()
        except BaseException as error:
            self.call.complete(response=self.response, size=self.size, error=error)
            raise
        self.call.complete(response=self.response, size=self.size, incomplete=True)


class _AsyncBody(httpx.AsyncByteStream):
    def __init__(self, inner: httpx.AsyncByteStream, call: _Call, response: httpx.Response) -> None:
        self.inner = inner
        self.call = call
        self.response = response
        self.size = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        try:
            async for chunk in self.inner:
                self.size += len(chunk)
                yield chunk
        except GeneratorExit:
            self.call.complete(response=self.response, size=self.size, incomplete=True)
            raise
        except BaseException as error:
            self.call.complete(response=self.response, size=self.size, error=error)
            raise
        self.call.complete(response=self.response, size=self.size)

    async def aclose(self) -> None:
        try:
            await self.inner.aclose()
        except BaseException as error:
            self.call.complete(response=self.response, size=self.size, error=error)
            raise
        self.call.complete(response=self.response, size=self.size, incomplete=True)


class _LoggedClient(httpx.Client):
    def __init__(self, sink: CallSink, target: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._ops_sink = sink
        self._ops_target = target

    def send(self, request: httpx.Request, **kwargs: Any) -> httpx.Response:
        call = _Call(self._ops_sink, self._ops_target, request)
        try:
            response = super().send(request, **kwargs)
        except BaseException as error:
            call.complete(error=error)
            raise
        if kwargs.get("stream") and not response.is_stream_consumed:
            if isinstance(response.stream, httpx.SyncByteStream):
                response.stream = _SyncBody(response.stream, call, response)
            else:
                call.complete(response=response, incomplete=True)
        else:
            call.complete(response=response, size=len(response.content))
        return response


class _LoggedAsyncClient(httpx.AsyncClient):
    def __init__(self, sink: CallSink, target: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._ops_sink = sink
        self._ops_target = target

    async def send(self, request: httpx.Request, **kwargs: Any) -> httpx.Response:
        call = _Call(self._ops_sink, self._ops_target, request)
        try:
            response = await super().send(request, **kwargs)
        except BaseException as error:
            call.complete(error=error)
            raise
        if kwargs.get("stream") and not response.is_stream_consumed:
            if isinstance(response.stream, httpx.AsyncByteStream):
                response.stream = _AsyncBody(response.stream, call, response)
            else:
                call.complete(response=response, incomplete=True)
        else:
            call.complete(response=response, size=len(response.content))
        return response


def provider_http_client(target: str, **kwargs: Any) -> httpx.Client:
    sink = _sink.get()
    return httpx.Client(**kwargs) if sink is None else _LoggedClient(sink, target, **kwargs)


def provider_client(
    factory: Callable[..., _Client],
    target: str,
    *args: Any,
    follow_redirects: bool = False,
    user_agent: str | None = None,
    **kwargs: Any,
) -> _Client | _SessionBoundClient:
    sink = _sink.get()
    if sink is None:
        return factory(*args, **kwargs)
    # The SDK treats a supplied session as borrowed. Keep closure on its existing loop.
    headers = {"User-Agent": user_agent} if user_agent else None
    session = _LoggedAsyncClient(
        sink,
        target,
        follow_redirects=follow_redirects,
        headers=headers,
        timeout=kwargs.get("timeout", 5.0),
    )
    return _SessionBoundClient(factory(*args, session=session, **kwargs), session)


class _SessionBoundClient:
    def __init__(self, client: Any, session: httpx.AsyncClient) -> None:
        self.client = client
        self.session = session
        self._stack: contextlib.AsyncExitStack | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.client, name)

    async def __aenter__(self) -> Any:
        async with contextlib.AsyncExitStack() as stack:
            await stack.enter_async_context(self.session)
            entered = await stack.enter_async_context(self.client)
            self._stack = stack.pop_all()
        return entered

    async def __aexit__(self, *args: Any) -> bool | None:
        if self._stack is not None:
            return await self._stack.__aexit__(*args)
        return None
