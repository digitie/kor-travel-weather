"""FastAPI application factory."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext
from time import perf_counter
from typing import Any

from anyio import CapacityLimiter, to_thread
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, Response
from kortravelcommon.health import liveness, readiness_status_code
from kortravelcommon.ops.context import bind_call_context
from kortravelcommon.ops.dagster_bridge import DagsterUnavailable
from kortravelcommon.provider_keys import ProviderKeyError
from kortravelcommon.provider_keys.metrics import provider_keys_exposition
from kortravelcommon.secrets import SECRET_KEY_MISSING, SecretKeyMissing
from kortravelcommon.sync_freshness import scheduled_datasets
from kortravelcommon.sync_freshness_metrics import collect_scrape_group
from kortravelcommon.validation import safe_validation_errors
from kortravelcommon.web.db_errors import driver_error_name, is_connection_loss, sqlstate
from kortravelcommon.web.metrics_auth import matches_metrics_bearer, require_usable_metrics_token
from kortravelcommon.web.problems import ProblemException
from kortravelcommon.web.timing import ServerTimingMiddleware, observe_engine, route_label
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from kortravelweather.collection_catalog import since_applied, with_applied_crons
from kortravelweather.detail_store import DetailStateStore, DetailStoreError
from kortravelweather.detail_store import make_client as make_detail_client
from kortravelweather.export_cancellation import install_export_cancellation
from kortravelweather.export_page_cache import ExportPageCache
from kortravelweather.export_read_cache import SnapshotMetadataCache
from kortravelweather.export_selection_cache import ExportSelectionCache
from kortravelweather.metrics import (
    change_http_in_flight,
    collection_locations_exposition,
    forward_partition_days_exposition,
    metrics_content_type,
    metrics_payload,
    observe_http_request,
    observe_metric_error,
    oldest_partition_age_exposition,
    sync_failing_exposition,
    sync_freshness_exposition,
)
from kortravelweather.models import kst_now
from kortravelweather.provider_keys import build_provider_keys
from kortravelweather.read_performance import ReadTrace, read_trace
from kortravelweather.repository import WeatherRepository, repository_from_settings
from kortravelweather.settings import METRICS_TOKEN_MIN_LENGTH, WeatherSettings, get_settings
from kortravelweather.sync_catalog import SCHEDULED_DATASETS

from . import __version__
from .access_log import install_log_redaction
from .auth import (
    ADMIN_TOKEN_HEADER,
    LEGACY_ADMIN_TOKEN_HEADER,
    SERVICE_READ_TOKEN_HEADER,
    SERVICE_READ_USAGE,
)
from .external_keys import POLICY, key_lifespan, require_weather_read
from .location_sample import LocationSampler
from .ops_actions import ACTION_SPECS
from .ops_bridge import ops_bridge_lifespan
from .ops_live import OPS_PREFIX, OpsHttpError, install_ops_live, ops_problem
from .ops_rest import CAPABILITIES, install_ops_rest
from .ops_telemetry import WeatherApiOps
from .prewarm import ApiPrewarm, ReadinessOut, RequestActivity, WarmupState, stop_prewarm
from .read_limits import (
    PublicReadBusy,
    PublicReadTimeout,
    install_public_read_limits,
    public_read_deadline,
)
from .readiness import DependencyReadiness, DependencyReadinessOut
from .response import Problem, ProblemError, request_id
from .routers.admin_settings import settings_router as admin_settings_router
from .routers.alert_events import router as alert_event_router
from .routers.alert_schema import add_alert_schemas
from .routers.forest_forecasts import router as forest_forecast_router
from .routers.public_api_keys import router as public_key_router
from .routers.region_boundary import router as region_boundary_router
from .routers.service_exports import router as service_export_router
from .routers.service_weather import router as service_weather_router
from .routers.weather import add_marker_compact_schema, admin_router, router
from .runtime_memory import freeze_startup_objects
from .runtime_watch import RuntimeWatch

logger = logging.getLogger(__name__)

#: 관리 경로의 OpenAPI 인증 선언. 새 header와 옛 header 가운데 하나면 된다.
ADMIN_SECURITY = [{"AdminProxySecret": []}, {"AdminToken": []}]

#: 이보다 오래 걸린 요청은 ``slow_request`` 한 줄을 남긴다(ms).
SLOW_REQUEST_MS = 1000
#: export는 정상 첫 페이지도 수 초가 걸려 따로 둔다. 화면 요청의 느린 기록을 가리지 않게 한다.
SLOW_EXPORT_REQUEST_MS = 10_000


class RequestContextMiddleware:
    """요청 ID·처리 시간 header와 HTTP metric을 남기는 순수 ASGI middleware.

    ``receive``를 감싸지 않는다. ``BaseHTTPMiddleware``는 하위 앱의 receive를 task group으로
    감싸 ``Request.is_disconnected()``가 연결 끊김 메시지를 잃고 늘 False를 반환했다.
    그러면 지도 이동으로 취소된 marker 배치도 limiter 뒤에서 DB 조회를 시작한다.
    """

    def __init__(
        self,
        app: ASGIApp,
        public_read_timeout_seconds: float = 15,
        activity: RequestActivity | None = None,
        ops: WeatherApiOps | None = None,
    ) -> None:
        self.app = app
        self.public_read_timeout_seconds = public_read_timeout_seconds
        # 시작 warmup이 사용자 요청과 겹치면 물러나도록 ``/v1/*`` 처리 중 수를 센다.
        self.activity = activity
        self.ops = ops

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = perf_counter()
        method = scope["method"]
        status_code = 500

        async def send_with_context(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                headers = MutableHeaders(scope=message)
                if public or path.startswith("/v1/admin/public-api-keys"):
                    headers["cache-control"] = "private, no-store"
                headers["x-duration-ms"] = str(max(0, int((perf_counter() - started) * 1000)))
            await send(message)

        path = scope.get("path", "")
        public = path.startswith("/v1/weather/")
        request = Request(scope)
        if POLICY.presented(request) and (
            not public or path.endswith("/") or method not in {"GET", "HEAD", "OPTIONS"}
        ):
            response = _problem(request, 403, "요청 거부", "공개 조회에만 키를 쓸 수 있습니다.",
                                "API_KEY_SCOPE_FORBIDDEN")
            await response(scope, receive, send_with_context)
            return
        change_http_in_flight(method, 1)
        trace = ReadTrace("public", "public") if public else None
        # 점검(/health·/ready·/readyz·/version·/metrics)과 문서는 세지 않는다.
        counted = self.activity if path.startswith("/v1/") else None
        if counted is not None:
            counted.active += 1
        try:
            with self.ops.bind_calls() if self.ops is not None else nullcontext():
                if trace is not None:
                    with public_read_deadline(self.public_read_timeout_seconds), read_trace(trace):
                        await self.app(scope, receive, send_with_context)
                else:
                    await self.app(scope, receive, send_with_context)
        except Exception:
            scope.setdefault("state", {}).setdefault("ops_error_code", "INTERNAL_ERROR")
            raise
        finally:
            if counted is not None:
                counted.active -= 1
            if trace is not None:
                # DB 연결 단절 503은 지연(timeout)과 구분해 error로 남긴다.
                outcome = scope["state"].get("public_read_outcome")
                trace.finish(outcome=outcome or ("timeout" if status_code == 503 else "ok"))
            # Do not count scrapes themselves: Prometheus polling must not
            # make request volume grow when it observes the request metric.
            if scope.get("path") != "/metrics":
                observe_http_request(
                    method=method,
                    route=route_label(scope),
                    template=True,
                    status_code=status_code,
                    duration_seconds=perf_counter() - started,
                )
            change_http_in_flight(method, -1)


def _problem(
    request: Request,
    status: int,
    title: str,
    detail: str,
    code: str,
    *,
    errors: Sequence[Mapping[str, Any]] = (),
) -> JSONResponse:
    request.state.ops_error_code = code
    body = Problem(
        title=title,
        status=status,
        detail=detail,
        code=code,
        request_id=request_id(request),
        errors=[ProblemError.from_validation(error) for error in errors],
    ).model_dump(mode="json")
    return JSONResponse(status_code=status, content=body, media_type="application/problem+json")


def _detail_store(settings: WeatherSettings) -> DetailStateStore | None:
    """ADR-107 상세 상태 Valkey store. 미설정·URL 오류면 None(그 표면은 DB에서 읽는다).

    연결은 첫 요청 때 맺으므로 Valkey가 죽어 있어도 API 기동은 막지 않는다.
    """
    try:
        client = make_detail_client(settings)
    except DetailStoreError as exc:
        logger.warning("weather_detail_store_disabled reason=%s", exc.failure_kind)
        return None
    return DetailStateStore(client) if client is not None else None


def create_app(
    settings: WeatherSettings | None = None,
    repository: WeatherRepository | None = None,
) -> FastAPI:
    install_log_redaction()
    runtime_settings = settings or get_settings()
    if runtime_settings.is_production:
        # Do this during app construction so a misconfigured deployment never
        # starts an unauthenticated admin surface.
        runtime_settings.require_admin_token()
        # 약한 값·관리 토큰 재사용 검사는 앱이, HTTP 전송 가능 여부는 Common이 맡는다.
        require_usable_metrics_token(
            runtime_settings.require_metrics_token(), min_length=METRICS_TOKEN_MIN_LENGTH
        )
        runtime_settings.service_read_key()
    # provider 키 암호화 key 형식을 시작 시 확인한다(값이 있을 때만). 틀린 key를 "없음"으로
    # 넘기지 않고 SecretKeyInvalid로 멈춘다 — 메시지에는 변수 이름과 항목 순번만 있다.
    runtime_settings.credential_cipher()
    runtime_repository = repository or repository_from_settings(runtime_settings)
    # 수집 정지 경보: 한 번도 성공하지 못한 정규 수집의 "켠 시각" 하한(sync_freshness_exposition).
    observed_since = kst_now()
    scheduled = scheduled_datasets(SCHEDULED_DATASETS, runtime_settings.enabled_providers)
    detail_store = _detail_store(runtime_settings)
    prewarm_state = WarmupState()
    request_activity = RequestActivity()
    # 실제 repository에서만 켠다. repository double을 넘기는 시험·하위 통합에는 DB가 없다.
    prewarm_enabled = runtime_settings.api_prewarm_active and isinstance(
        runtime_repository, WeatherRepository
    )

    ops = WeatherApiOps(
        runtime_settings,
        persist=(
            runtime_settings.ops_telemetry_active
            and isinstance(runtime_repository, WeatherRepository)
        ),
    )

    bridge_enabled = runtime_settings.ops_bridge_enabled and isinstance(
        runtime_repository, WeatherRepository
    )
    if bridge_enabled and not runtime_settings.ops_dagster_origin:
        raise ValueError("KOR_TRAVEL_WEATHER_OPS_DAGSTER_ORIGIN is required for the bridge")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        freeze_startup_objects()
        # 포트 열기를 막지 않는다. warmup은 별도 task로 돌고 /ready가 그 상태를 보인다.
        task = None
        if prewarm_enabled:
            task = ApiPrewarm(
                runtime_repository,
                state=prewarm_state,
                activity=request_activity,
                marker_limiter=app.state.marker_limiter,
                auth_limiter=app.state.auth_limiter,
            ).start()
        try:
            async with (
                RuntimeWatch(in_flight=lambda: request_activity.active).lifespan(),
                key_lifespan(app),
                ops.lifespan(),
                live.lifespan(),
                rest.lifespan(),
                ops_bridge_lifespan(
                    runtime_settings, enabled=bridge_enabled, collections=rest.collections
                ),
            ):
                yield
        finally:
            if task is not None:
                await stop_prewarm(task)

    api = _WeatherAPI(
        title="kor-travel-weather API",
        version=__version__,
        description="Provider-independent Korean weather facts and forecasts.",
        lifespan=lifespan,
        # 문서 화면은 개발에서만 연다. `/openapi.json`은 운영에서도 준다.
        docs_url=None if runtime_settings.is_production else "/docs",
        redoc_url=None if runtime_settings.is_production else "/redoc",
    )
    api.state.settings = runtime_settings
    api.state.public_keys = None
    api.state.repository = runtime_repository
    if isinstance(runtime_repository, WeatherRepository):
        api.state.provider_keys = build_provider_keys(runtime_repository.engine, runtime_settings)
    api.state.prewarm = prewarm_state
    api.state.request_activity = request_activity
    if isinstance(runtime_repository, WeatherRepository):
        install_public_read_limits(runtime_repository.engine)
        # 연결이 끊긴 service export 요청의 다음 SQL을 막고 실행 중 SQL을 취소한다.
        install_export_cancellation(runtime_repository.engine)
        # 느린 요청 기록이 SQL 시간·연결 대기를 나눠 적도록 문장과 pool 대기를 센다.
        observe_engine(runtime_repository.engine)
    # 지도 이동의 이전 배치가 DB·일반 worker 슬롯을 독점하지 않도록 제한한다.
    api.state.marker_limiter = CapacityLimiter(2)
    api.state.service_export_limiter = CapacityLimiter(2)
    api.state.export_selection_cache = ExportSelectionCache()
    api.state.export_snapshot_cache = SnapshotMetadataCache()
    api.state.export_page_cache = ExportPageCache(
        clock=lambda: api.state.export_selection_cache.clock(),
    )
    # 인증 조회는 긴 일반 조회가 모두 worker를 사용해도 별도로 처리한다.
    api.state.auth_limiter = CapacityLimiter(2)
    # ADR-107 상세 읽기. Valkey 단계(밀리초)와 DB 경로(초)의 자리를 나눠 DB 경로가 길어져도
    # Valkey 응답이 그 뒤에 줄 서지 않게 한다.
    api.state.detail_store = detail_store
    api.state.service_weather_limiter = CapacityLimiter(8)
    api.state.service_weather_db_limiter = CapacityLimiter(2)
    # 수집 버퍼는 하나만 만들고 대기는 일반 API의 worker 슬롯을 쓰지 않는다.
    metrics_limiter = CapacityLimiter(1)
    locations = LocationSampler(
        lambda pairs: runtime_repository.location_counts(pairs),
        [(entry.provider, entry.dataset) for entry in scheduled],
    )
    if not runtime_settings.is_production:
        runtime_repository.create_schema()

    if runtime_settings.cors_origins:
        api.add_middleware(
            CORSMiddleware,
            allow_origins=runtime_settings.cors_origins,
            allow_credentials=False,
            allow_methods=["GET", "HEAD", "POST", "PATCH", "PUT", "DELETE"],
            allow_headers=["*"],
            expose_headers=["ETag", "Retry-After", "X-Request-ID"],
        )

    # CORS 다음에 등록해 기존과 같이 가장 바깥(ServerErrorMiddleware 안쪽)에 둔다.
    api.add_middleware(
        RequestContextMiddleware,
        public_read_timeout_seconds=runtime_settings.public_read_timeout_seconds,
        activity=request_activity,
        ops=ops,
    )

    # 경로 틀과 비용만 적는다. 쿼리 값·실제 경로 값·본문은 남기지 않는다(common ``web.timing``).
    api.add_middleware(
        ServerTimingMiddleware,
        slow_threshold_ms=SLOW_REQUEST_MS,
        path_thresholds_ms={"/v1/service/exports/": SLOW_EXPORT_REQUEST_MS},
    )

    ops.install(api)
    live = install_ops_live(
        api, runtime_settings, rest_capabilities=CAPABILITIES, actions=tuple(ACTION_SPECS),
    )

    @api.exception_handler(Exception)
    async def unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        rid = request_id(request)
        with bind_call_context(request_id=rid):
            logger.error("weather HTTP error request_id=%s type=%s", rid, type(exc).__name__)
        response = _problem(
            request, 500, "요청 처리 실패", "잠시 후 다시 요청하세요.", "INTERNAL_ERROR"
        )
        response.headers["x-request-id"] = rid
        return response

    @api.exception_handler(ProviderKeyError)
    async def provider_key_error(request: Request, exc: ProviderKeyError) -> JSONResponse:
        # 문구에 값·암호문·모르는 이름·접속 정보가 없다(common ``provider_keys``).
        logger.warning("weather provider keys unavailable code=%s", exc.code)
        response = _problem(request, exc.status, "외부 API 키 처리 실패", str(exc), exc.code)
        if exc.retry_after is not None:
            response.headers["retry-after"] = str(exc.retry_after)
        return response

    @api.exception_handler(SecretKeyMissing)
    async def secret_key_missing(request: Request, _exc: SecretKeyMissing) -> JSONResponse:
        logger.warning("weather secret cipher unavailable code=%s", SECRET_KEY_MISSING)
        return _problem(
            request, 503, "외부 API 키 저장소 사용 불가",
            "암호화 키가 설정되지 않아 외부 API 키를 저장할 수 없습니다.", SECRET_KEY_MISSING,
        )

    @api.exception_handler(DagsterUnavailable)
    async def dagster_unavailable(request: Request, _exc: DagsterUnavailable) -> JSONResponse:
        return ops_problem(
            request, OpsHttpError(503, "DAGSTER_UNAVAILABLE", "Dagster unavailable"),
        )

    @api.exception_handler(PublicReadTimeout)
    @api.exception_handler(PublicReadBusy)
    @api.exception_handler(SQLAlchemyError)
    async def public_read_error(request: Request, exc: Exception) -> JSONResponse:
        if request.url.path.startswith(f"{OPS_PREFIX}/") and isinstance(exc, SQLAlchemyError):
            logger.warning("weather ops database unavailable type=%s", type(exc).__name__)
            return ops_problem(request, OpsHttpError(503, "UNAVAILABLE", "Service Unavailable"))
        if request.url.path.startswith("/v1/admin/public-api-keys"):
            # PostgreSQL의 DETAIL이나 바인딩 값은 서버 로그에도 남기지 않는다.
            logger.error("weather key storage failure type=%s", type(exc).__name__)
            return _problem(
                request, 503, "요청 처리 실패", "외부 키 저장소를 확인하세요.", "KEY_STORAGE_ERROR"
            )
        if not request.url.path.startswith("/v1/weather/"):
            raise exc
        if isinstance(exc, PublicReadBusy):
            # 마커 입장 대기 상한(B11). DB를 쓰기 전이므로 지연·장애 로그는 남기지 않는다.
            code = exc.code
        elif isinstance(exc, PoolTimeoutError):
            code = "POOL_BUSY"
        elif isinstance(exc, PublicReadTimeout) or sqlstate(exc) == "57014":
            code = "READ_TIMEOUT"
        elif sqlstate(exc) == "55P03":
            # 공개 읽기 lock_timeout(2초). DDL 같은 lock 대기열 뒤에서 마감을 다 쓰지 않는다.
            code = "LOCK_TIMEOUT"
        elif is_connection_loss(exc):
            # 연결 단절·DB 재시작(08xxx, 57P01~03, SQLSTATE 없는 단절)도 같은 요청을 다시 보내면
            # pool이 새 연결로 처리할 수 있다. 인증·없는 DB 같은 접속 설정 오류는 여기 오지 않고
            # 500(traceback)으로 남는다. 원인 문장·SQL·주소는 응답과 이 로그에 넣지 않고,
            # 운영자가 지연·거부·종료를 구분하도록 DBAPI 예외 class 이름만 남긴다.
            code = "DB_UNAVAILABLE"
            request.state.public_read_outcome = "error"
            logger.warning(
                "weather_public_read_db_unavailable path_kind=public sqlstate=%s type=%s driver=%s",
                sqlstate(exc) or "-", type(exc).__name__, driver_error_name(exc),
            )
        else:
            raise exc
        response = _problem(request, 503, "조회 일시 지연", "잠시 후 다시 요청하세요.", code)
        response.headers["retry-after"] = "1"
        return response

    @api.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException) -> JSONResponse:
        detail = exc.detail if isinstance(exc.detail, str) else "요청 처리 실패"
        if isinstance(exc, ProblemException):
            response = _problem(request, exc.status_code, "요청 처리 실패", detail, exc.code)
            if exc.headers:
                response.headers.update(exc.headers)
            return response
        errors = safe_validation_errors(exc.detail, request=request, stringify_indices=True)
        return _problem(
            request,
            exc.status_code,
            "요청 처리 실패",
            detail,
            "HTTP_ERROR",
            errors=errors,
        )

    @api.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        if request.url.path.startswith(f"{OPS_PREFIX}/"):
            action = request.url.path.startswith(f"{OPS_PREFIX}/actions")
            return ops_problem(request, OpsHttpError(
                422, "VALIDATION_ERROR", "Request validation failed",
                result="rejected" if action else None,
            ))
        return _problem(
            request,
            422,
            "요청 검증 실패",
            "요청 값이 API 계약에 맞지 않습니다.",
            "VALIDATION_ERROR",
            errors=safe_validation_errors(
                exc.errors(), request=request, stringify_indices=True
            ),
        )

    @api.get("/health", tags=["system"])
    async def health() -> dict[str, str]:
        return {**liveness(service="kor-travel-weather"), "version": __version__}

    @api.get(
        "/ready",
        tags=["system"],
        response_model=ReadinessOut,
        responses={503: {"model": ReadinessOut, "description": "시작 warmup이 아직 진행 중"}},
    )
    async def ready() -> JSONResponse:
        """시작 warmup 상태. 완료·예산 초과 등 생략·비활성이면 200, 진행 중이면 503.

        DB를 읽지 않으며 DB 건강 검사가 아니다. ``/health``는 그대로 생존 확인만 한다.
        """
        body = ReadinessOut.from_state(prewarm_state)
        headers = {"cache-control": "no-store"}
        if not body.ready:
            headers["retry-after"] = "1"
        return JSONResponse(
            status_code=readiness_status_code(body.ready),
            content=body.model_dump(mode="json"),
            headers=headers,
        )

    readiness = DependencyReadiness(runtime_repository, prewarm_state)

    @api.get(
        "/readyz",
        tags=["system"],
        response_model=DependencyReadinessOut,
        responses={
            503: {"model": DependencyReadinessOut, "description": "준비되지 않은 항목이 있음"},
        },
    )
    async def readyz() -> JSONResponse:
        """DB 연결과 시작 warmup을 함께 본다. 모두 준비됐으면 200, 아니면 503."""
        body = await readiness.read()
        return JSONResponse(
            status_code=readiness_status_code(body.ready),
            content=body.model_dump(mode="json"),
            headers={"cache-control": "no-store"} | ({} if body.ready else {"retry-after": "1"}),
        )

    @api.get("/version", tags=["system"])
    async def version() -> dict[str, str | None]:
        """서비스 버전과 빌드한 커밋. ``commit``(앱 공통 이름)과 ``git_commit``은 같은 값이다."""
        return {
            "service": "kor-travel-weather",
            "version": __version__,
            "commit": runtime_settings.git_commit,
            "git_commit": runtime_settings.git_commit,
        }

    @api.get("/metrics", include_in_schema=False)
    async def metrics(request: Request) -> Response:
        """Return aggregate Prometheus samples without catalog identifiers."""
        expected = runtime_settings.require_metrics_token()
        if expected and not matches_metrics_bearer(
            request,
            expected,
            min_length=METRICS_TOKEN_MIN_LENGTH if runtime_settings.is_production else 1,
        ):
            return Response(
                status_code=401,
                content="metrics authentication required\n",
                media_type="text/plain",
                headers={
                    "cache-control": "no-store, private",
                    "www-authenticate": "Bearer",
                    "x-content-type-options": "nosniff",
                },
            )
        forward_days = getattr(runtime_repository, "forward_partition_days", None)
        oldest_age = getattr(runtime_repository, "oldest_partition_age_days", None)
        forward_sample = b""
        if callable(forward_days):
            # A catalog read, refreshed per scrape so the alert sees the
            # partitions that exist now rather than at the last nightly run.
            # Only this scrape carries the sample; see the function's docstring.
            # The retention staleness gauge reads the same catalog and is
            # omitted with it, so one absent() rule covers both.

            async def read_partitions() -> bytes:
                sample = forward_partition_days_exposition(await run_in_threadpool(forward_days))
                if callable(oldest_age):
                    sample += oldest_partition_age_exposition(
                        await run_in_threadpool(oldest_age)
                    )
                return sample

            def partition_error() -> None:
                observe_metric_error("forward_partitions")
                logger.warning("forward partition gauge refresh failed", exc_info=True)

            forward_sample = (
                await collect_scrape_group(read_partitions, on_error=partition_error) or b""
            )
        snapshot = getattr(runtime_repository, "sync_state_snapshot", None)
        sync_states = getattr(runtime_repository, "latest_sync_states", None)
        settings = getattr(runtime_repository, "schedule_settings", None)
        if callable(snapshot) or callable(sync_states):
            # 상태 경보(KorTravelWeatherSyncFailed)와 수집 정지 경보
            # (KorTravelWeatherCollectionStalled)의 원천: run 행에서 매 scrape 계산한다. 한
            # transaction·5초 한 예산으로 함께 읽어, 어느 조회든 실패하면 sample 전부가 빠지고
            # KorTravelWeatherSyncStateUnknown(absent) 하나가 잡는다.

            async def read_sync() -> bytes:
                if callable(snapshot):
                    # 창 경계·현재 시각은 조회에 쓴 그 값을 그대로 쓴다(다시 계산하면 어긋난다).
                    read = await run_in_threadpool(
                        snapshot, [(entry.provider, entry.dataset) for entry in scheduled]
                    )
                    saved = await run_in_threadpool(settings) if callable(settings) else {}
                    return sync_failing_exposition(read.states) + sync_freshness_exposition(
                        with_applied_crons(scheduled, saved),
                        since_applied(read.freshness, saved),
                        now=read.now,
                        window_start=read.window_start,
                        observed_since=observed_since,
                    )
                assert callable(sync_states)
                return sync_failing_exposition(await run_in_threadpool(sync_states))

            def sync_error() -> None:
                observe_metric_error("sync_state")
                logger.warning("sync state gauge refresh failed", exc_info=True)

            forward_sample += await collect_scrape_group(read_sync, on_error=sync_error) or b""

        if callable(getattr(runtime_repository, "location_counts", None)):
            # 여기서 세지 않는다. 마지막 값과 센 때를 함께 내고, 너무 오래되면 경보가 말한다.
            sample = locations.latest()
            forward_sample += collection_locations_exposition(
                sample.counts, {pair: sample.counted.get(pair) for pair in sample.pairs},
            )

        provider_keys = getattr(api.state, "provider_keys", None)

        async def read_provider_keys() -> bytes:
            # 저장한 외부 API 키를 지금 풀 수 있는지. DB를 읽지 못한 것도 표본의 값으로 나온다.
            await run_in_threadpool(provider_keys.refresh)
            return provider_keys_exposition("ktw", provider_keys)

        def provider_keys_error() -> None:
            observe_metric_error("provider_keys")
            logger.warning("provider key gauge refresh failed", exc_info=True)

        if provider_keys is not None:
            forward_sample += (
                await collect_scrape_group(read_provider_keys, on_error=provider_keys_error)
                or b""
            )
        try:
            # mmap 병합/정리가 느려져도 생존·일반 API의 이벤트 루프를 막지 않는다.
            payload = (
                await to_thread.run_sync(metrics_payload, limiter=metrics_limiter)
            ) + forward_sample + SERVICE_READ_USAGE.exposition()
            if api.state.public_keys is not None:
                payload += api.state.public_keys.exposition("ktw")
        except Exception:
            logger.exception("Prometheus metrics collection failed")
            return Response(
                status_code=500,
                content="metrics collection failed\n",
                media_type="text/plain",
                headers={
                    "cache-control": "no-store, private",
                    "x-content-type-options": "nosniff",
                },
            )
        return Response(
            content=payload,
            media_type=metrics_content_type(),
            headers={
                "cache-control": "no-store, private",
                "x-content-type-options": "nosniff",
            },
        )

    api.include_router(router, dependencies=[Depends(require_weather_read)])
    api.include_router(public_key_router)
    api.include_router(admin_router)
    api.include_router(region_boundary_router)
    api.include_router(admin_settings_router)
    api.include_router(service_export_router)
    api.include_router(service_weather_router)
    api.include_router(alert_event_router, dependencies=[Depends(require_weather_read)])
    api.include_router(forest_forecast_router, dependencies=[Depends(require_weather_read)])
    rest = install_ops_rest(api, runtime_settings, locations)

    return api


class _WeatherAPI(FastAPI):
    def openapi(self) -> dict[str, object]:
        if self.openapi_schema:
            return self.openapi_schema
        schema = get_openapi(
            title=self.title,
            version=self.version,
            description=self.description,
            routes=self.routes,
        )
        components = schema.setdefault("components", {})
        schemas = components.setdefault("schemas", {})
        components["securitySchemes"] = {
            "WeatherExternalKey": {"type": "apiKey", "in": "header", "name": POLICY.header},
            "WeatherBrowserKey": {
                "type": "apiKey", "in": "query", "name": "key",
                "description": "등록한 사이트에서만 쓰는 브라우저 전용 키",
            },
            "AdminProxySecret": {
                "type": "apiKey",
                "in": "header",
                "name": ADMIN_TOKEN_HEADER,
                "description": "관리자 API token (server-side only)",
            },
            "AdminToken": {
                "type": "apiKey",
                "in": "header",
                "name": LEGACY_ADMIN_TOKEN_HEADER,
                "description": "`AdminProxySecret`의 옛 header 이름. 옮기는 동안 함께 받는다.",
            },
            "ServiceReadToken": {
                "type": "apiKey",
                "in": "header",
                "name": SERVICE_READ_TOKEN_HEADER,
                "description": (
                    "ADR-107 상세 읽기 전용 token(server-side only). "
                    "admin token으로는 열리지 않는다. "
                    "production에서 설정되지 않았으면 이 표면은 404다."
                ),
            },
        }
        problem = Problem.model_json_schema(ref_template="#/components/schemas/{model}")
        schemas.update(problem.pop("$defs"))
        schemas["Problem"] = problem
        add_marker_compact_schema(schema)
        add_alert_schemas(schema)

        def problem_response(description: str) -> dict[str, object]:
            return {
                "description": description,
                "content": {
                    "application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}
                },
            }

        for path, path_item in schema.get("paths", {}).items():
            if not path.startswith("/v1/"):
                continue
            for operation in path_item.values():
                if not isinstance(operation, dict):
                    continue
                responses = operation.setdefault("responses", {})
                if path.startswith(f"{OPS_PREFIX}/"):
                    operation["security"] = ADMIN_SECURITY
                    descriptions = {"403": "Admin authentication required"}
                    if path != f"{OPS_PREFIX}/capabilities":
                        descriptions |= {
                            "404": "Requested resource unavailable or not found",
                            "422": "Invalid request",
                            "503": "Operations source unavailable",
                        }
                    if path.startswith(f"{OPS_PREFIX}/actions"):
                        descriptions["409"] = "Action blocked or idempotency conflict"
                    if path == f"{OPS_PREFIX}/live/events":
                        descriptions |= {
                            "404": "Live transport is disabled",
                            "422": "Invalid subscription request",
                            "503": "Live ledger unavailable",
                        }
                    for code, description in descriptions.items():
                        responses[code] = {
                            "description": description,
                            "content": {"application/problem+json": {
                                "schema": {"$ref": "#/components/schemas/OpsProblem"},
                            }},
                        }
                    continue
                responses["422"] = problem_response("Request validation failed")
                detail_read = path.startswith("/v1/service/weather/")
                if path in POLICY.paths:
                    operation["security"] = [
                        {"WeatherExternalKey": []}, {"WeatherBrowserKey": []},
                        {"ServiceReadToken": []}, *ADMIN_SECURITY,
                    ]
                    for code, reason in (
                        ("401", "Authentication required"), ("403", "Scope or site denied"),
                        ("429", "Rate limit exceeded"), ("503", "Temporarily unavailable"),
                    ):
                        responses[code] = problem_response(reason)
                elif detail_read:
                    operation["security"] = [{"ServiceReadToken": []}]
                    responses["401"] = problem_response("Service read authentication required")
                    responses.setdefault("404", problem_response(
                        "production에서 service read token이 설정되지 않음(표면 꺼짐)",
                    ))
                    for code in ("404", "503"):
                        if code in responses:
                            responses[code]["content"] = {"application/problem+json": {
                                "schema": {"$ref": "#/components/schemas/Problem"},
                            }}
                elif path.startswith(("/v1/admin/", "/v1/service/")):
                    operation["security"] = ADMIN_SECURITY
                    responses["401"] = problem_response("Admin authentication required")
                if path.startswith("/v1/service/") and not detail_read and "503" in responses:
                    response = responses["503"]
                    response["content"] = {"application/problem+json": {
                        "schema": {"$ref": "#/components/schemas/ExportUnavailable"},
                    }}
                if "{location_id}" in path or "{run_id}" in path:
                    responses["404"] = problem_response("Resource not found")
                operation_name = operation.get("operationId", "").split("_")[0]
                if path.startswith("/v1/admin/") and (
                    operation_name in {"create", "patch", "put", "delete"}
                ):
                    responses["409"] = problem_response("Resource conflict")
        # 422는 모두 Problem으로 바꿨다. FastAPI가 넣은 기본 모델은 가리키는 곳이 없다.
        for unused in ("HTTPValidationError", "ValidationError"):
            schemas.pop(unused, None)
        self.openapi_schema = schema
        return schema


app = create_app()

__all__ = ["app", "create_app"]
