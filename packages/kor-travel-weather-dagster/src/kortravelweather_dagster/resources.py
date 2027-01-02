"""Dagster resources for direct python-kma-api clients and repository access."""

from __future__ import annotations

from contextlib import contextmanager
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any

from dagster import (
    ConfigurableResource,
    DagsterInvariantViolationError,
    InitResourceContext,
    OpExecutionContext,
)
from kortravelcommon.collection_sampler import mark_current_run
from kortravelcommon.ops.context import bind_call_context, run_id_var
from kortravelcommon.ops.request_id import is_valid_request_id

from kortravelweather.ops_calllog import collection_call_log, provider_client
from kortravelweather.provider_keys import effective_key
from kortravelweather.providers import create_configured_provider
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings

from .location_schedules import CODE_SERVER_NAME

if TYPE_CHECKING:
    from collections.abc import Generator


def _stored_or_environment(
    provider: str, settings: WeatherSettings, repository: WeatherRepository | None
) -> str | None:
    """관리 화면에서 저장한 키, 없으면 환경 설정. 저장한 키를 쓸 수 없으면 예외로 run을 멈춘다."""
    return effective_key(
        provider, settings=settings, engine=repository.engine if repository else None
    )


class KmaClientResource(ConfigurableResource):
    """Construct the official clients at execution time, never at import time."""

    def create_client(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> Any:
        from kma import KmaClient

        runtime = settings or WeatherSettings()
        key = _stored_or_environment("python-kma-api", runtime, repository)
        if not key:
            raise RuntimeError("KOR_TRAVEL_WEATHER_DATA_GO_KR_SERVICE_KEY가 필요합니다.")
        return provider_client(
            KmaClient, "python-kma-api",
            key,
            follow_redirects=True,
            timeout=runtime.provider_http_timeout_seconds,
            retries=runtime.provider_retries,
            max_rps=runtime.kma_max_rps,
            schema_drift=runtime.schema_drift_mode,
        )

    def create_data_client(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> Any:
        from kma import DataGoKrClient

        runtime = settings or WeatherSettings()
        key = _stored_or_environment("python-kma-api", runtime, repository)
        if not key:
            raise RuntimeError("KOR_TRAVEL_WEATHER_DATA_GO_KR_SERVICE_KEY가 필요합니다.")
        return provider_client(
            DataGoKrClient, "python-kma-api",
            key,
            follow_redirects=True,
            timeout=runtime.provider_http_timeout_seconds,
            retries=runtime.provider_retries,
            max_rps=runtime.kma_max_rps,
            schema_drift=runtime.schema_drift_mode,
        )


def _current_step_key() -> str | None:
    try:
        return OpExecutionContext.get().get_step_execution_context().step.key
    except DagsterInvariantViolationError:
        return None


class WeatherRepositoryResource(ConfigurableResource):
    database_url: str = ""

    @contextmanager
    def yield_for_execution(
        self, context: InitResourceContext
    ) -> Generator[WeatherRepositoryResource]:
        settings = self._settings()
        run = context.run
        if run is None:
            yield self
            return
        # code server가 이 프로세스의 부하를 어느 실행으로 셀지 알린다(실패해도 수집은 돈다).
        mark_current_run(run.run_id, run.job_name)
        tagged_request = run.tags.get("kortravel/request_id")
        request_id = tagged_request if is_valid_request_id(tagged_request) else None
        if settings.ops_telemetry_active:
            with collection_call_log(
                settings.database_url, run_id=run.run_id, request_id=request_id,
                resolve_step=_current_step_key,
            ):
                yield self
        else:
            with bind_call_context(run_id=run.run_id, request_id=request_id):
                yield self

    def _settings(self) -> WeatherSettings:
        return (
            WeatherSettings(database_url=self.database_url)
            if self.database_url
            else WeatherSettings()
        )

    def create_repository(self) -> WeatherRepository:
        settings = self._settings()
        run_id = run_id_var.get()
        repository = WeatherRepository(
            settings.database_url, export_status_enabled=settings.service_exports_enabled,
            application_name=f"dagster-run:{run_id[:8]}" if run_id else CODE_SERVER_NAME,
            pool=settings.run_db_pool,
            ops_sync_events=settings.ops_bridge_enabled,
        )
        repository.orchestrator_run_id = run_id
        if not settings.is_production:
            try:
                repository.create_schema()
            except BaseException:
                # 호출자는 실패한 repository를 받지 못하므로 engine을 여기서 닫는다.
                repository.engine.dispose()
                raise
        return repository


class AirKoreaResource(ConfigurableResource):
    """Construct the python-airkorea-api client at run time."""

    def create_client(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> Any:
        from airkorea import AirKoreaClient

        runtime = settings or WeatherSettings()
        key = _stored_or_environment("python-airkorea-api", runtime, repository)
        if not key:
            raise RuntimeError("KOR_TRAVEL_WEATHER_AIRKOREA_API_KEY가 필요합니다.")
        return provider_client(
            AirKoreaClient, "python-airkorea-api",
            service_key=key,
            timeout=runtime.provider_http_timeout_seconds,
            # The shared provider_retries knob is tuned for a per-location
            # request, but AirKorea's sync groups stations by SIDO and fetches
            # a whole province in one bulk call -- one failed request there
            # fails every station in it. A transient blip against data.go.kr's
            # gateway (the same infra KMA sees SERVICETIMEOUT_ERROR from) has
            # a much larger blast radius here, so this floor keeps it retrying
            # even when the shared setting is tuned low for everything else.
            retries=max(runtime.provider_retries, 3),
            schema_drift=runtime.schema_drift_mode,
        )


def _provider_key(
    provider: str,
    *,
    settings: WeatherSettings | None = None,
    repository: WeatherRepository | None = None,
) -> str:
    """Resolve a provider credential, preferring the admin-managed one.

    An operator can rotate a key in the admin UI without a redeploy, so the
    database value wins over the environment when both are present.
    """
    runtime = settings or WeatherSettings()
    key = _stored_or_environment(provider, runtime, repository)
    if not key:
        raise RuntimeError(f"{provider} credential이 설정되지 않았습니다.")
    return key


class KhoaResource(ConfigurableResource):
    """국립해양조사원 client는 async 전용이라 adapter가 key만 받아 경계를 소유한다."""

    def api_key(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> str:
        return _provider_key(
            "python-khoa-api", settings=settings, repository=repository
        )


class KrexResource(ConfigurableResource):
    """한국도로공사 client. data.go.kr이 아니라 data.ex.co.kr key를 쓴다."""

    def create_client(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> Any:
        from krex import KrexClient

        runtime = settings or WeatherSettings()
        try:
            user_agent = f"python-krex-api/{version('python-krex-api')}"
        except PackageNotFoundError:
            user_agent = "python-krex-api"
        return provider_client(
            KrexClient,
            "python-krex-api",
            follow_redirects=True,
            user_agent=user_agent,
            ex_api_key=_provider_key(
                "python-krex-api", settings=runtime, repository=repository
            ),
            timeout=runtime.provider_http_timeout_seconds,
            schema_drift=runtime.schema_drift_mode,
        )


class KrforestResource(ConfigurableResource):
    """산림청 client는 async 전용이라 adapter가 key만 받아 경계를 소유한다."""

    def api_key(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> str:
        return _provider_key(
            "python-krforest-api", settings=settings, repository=repository
        )


class KmaApiHubResource(ConfigurableResource):
    """기상청 API허브 키. 키가 없으면 ``None``이고 수집이 건너뜀으로 남긴다."""

    def api_key(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> str | None:
        return _stored_or_environment("kma-apihub", settings or WeatherSettings(), repository)


class ExternalWeatherProviderResource(ConfigurableResource):
    """환경 설정으로 생성되는 Open-Meteo/유료 provider resource."""

    provider_key: str = "open_meteo"
    dataset_key: str = "open_meteo_current"

    def create_provider(
        self,
        *,
        settings: WeatherSettings | None = None,
        repository: WeatherRepository | None = None,
    ) -> Any:
        return create_configured_provider(
            self.provider_key, settings=settings, repository=repository
        )
