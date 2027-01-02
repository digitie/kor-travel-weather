"""환경변수 기반 core 설정.

원본 ``kor-travel-map``의 env prefix/secret 분리 원칙을 날씨 전용 이름으로
옮겼다. API와 Dagster가 같은 settings 객체를 사용하므로 실행 surface마다
다른 기본값이 생기지 않는다.
"""

from __future__ import annotations

import json
import logging
import math
import re
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, Literal

from kortravelcommon.origins import normalize_origin
from kortravelcommon.secrets import SecretCipher, credential_key_env_name
from kortravelcommon.service_tokens import ServiceKey, require_usable_service_keys
from pydantic import AliasChoices, Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


def _ops_origin(raw: str) -> str:
    # 내부 Dagster와 기존 운영 콘솔의 명시적 HTTP 설정도 허용한다.
    origin = normalize_origin(raw, http="allow")
    if origin is None:
        raise ValueError("ops live origin은 http(s)://host[:port] 형식이어야 합니다.")
    return origin


ROOT_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"
#: Duplicates the keys in ``providers.catalog.PROVIDER_CATALOG``, which cannot
#: be imported here: ``providers/__init__`` pulls in the factory, and the
#: factory imports this module.  ``test_provider_registries_agree`` fails if the
#: two ever drift, along with the credential map in ``provider_api_key``.
SUPPORTED_PROVIDER_KEYS = {
    "python-kma-api",
    "python-airkorea-api",
    "python-khoa-api",
    "python-krforest-api",
    "python-krex-api",
    "kma-apihub",
    "weatherapi",
    "openweathermap",
    "open_meteo",
    "visual_crossing",
    "tomorrow_io",
    "weatherbit",
    "weatherstack",
    "accuweather",
    "wttr_in",
}
PROVIDER_KEY_ALIASES = {
    "open-meteo": "open_meteo",
    "visualcrossing": "visual_crossing",
    "tomorrow.io": "tomorrow_io",
    "wttr.in": "wttr_in",
}

ADMIN_TOKEN_MIN_LENGTH = 16
METRICS_TOKEN_MIN_LENGTH = 16
#: export publisher sensor의 tick 예산 기본값이자 상한(초). sensor 평가 gRPC 상한
#: (``DAGSTER_SENSOR_GRPC_TIMEOUT_SECONDS``, 운영 60초) 안에 일별 집계·GC와 마지막 후보의
#: 초과 대기까지 끝나야 한다.
SERVICE_EXPORT_PUBLISHER_BUDGET_MAX = 30.0
SERVICE_EXPORT_ARTIFACT_GC_MODES = ("off", "dry_run", "delete")
#: 공개 세대 artifact 보존 창(시간)의 기본값과 범위.
SERVICE_EXPORT_ARTIFACT_RETENTION_DEFAULT = 24
SERVICE_EXPORT_ARTIFACT_RETENTION_RANGE = (6, 24 * 30)
_logger = logging.getLogger(__name__)
_WEAK_ADMIN_TOKENS = {
    "admin",
    "change-me",
    "change-this-token",
    "changeme",
    "password",
    "placeholder",
    "replace-me",
    "secret",
    "test-token",
    "your-token",
}


#: DB provider 키 암호화 key 변수 이름(common 규칙 ``<접두>CREDENTIAL_ENCRYPTION_KEY``).
CREDENTIAL_KEY_ENV = credential_key_env_name("KOR_TRAVEL_WEATHER_")


class WeatherSettings(BaseSettings):
    """kor-travel-weather 런타임 설정."""

    # 공개 읽기의 SQL/checkout 잔여 시간. 수집·관리자 설정은 변경하지 않는다.
    public_read_timeout_seconds: float = Field(default=15.0, gt=0, le=120)
    # API 시작 직후 한 번 도는 읽기 전용 warmup(``kortravelweather_api.prewarm``). 비워 두면
    # production 프로필에서만 켠다(운영 Manager compose가 따로 넘기지 않아도 동작). 시험·로컬
    # development는 시작 때 DB를 따로 읽지 않도록 꺼진다. true/false로 명시하면 그 값을 쓴다.
    # 판정은 ``api_prewarm_active``가 한다.
    api_prewarm_enabled: bool | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_API_PREWARM_ENABLED",
    )

    @field_validator("api_prewarm_enabled", mode="before")
    @classmethod
    def _empty_prewarm_is_default(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    # 성공 projection/비용 gate 수용 전에는 운영에서 켜지 않는다.
    service_exports_enabled: bool = False
    service_export_artifact_root: Path | None = None
    # publisher sensor 한 tick(60초 간격)의 후보 처리 예산. 운영 도착량(시간당 약
    # 1,800~2,100건)에 여유를 두도록 기본값을 상한과 같은 30초로 둔다. 낮추는 조정만 한다.
    # 모든 weather asset이 이 설정 객체를 만들므로 아래 세 값은 잘못돼도 거절하지 않고
    # 경고와 함께 보정한다(상한 초과는 상한, 0 이하·숫자 아님은 기본값).
    service_export_publisher_budget_seconds: float = SERVICE_EXPORT_PUBLISHER_BUDGET_MAX
    # 참조 없는 artifact 정리. dry_run은 대상 byte만 세고 off는 아무것도 하지 않는다.
    # 활성 publisher는 검증된 비참조 파일을 실제 정리한다. 명시 dry_run/off는 유지한다.
    # 알 수 없는 값도 dry_run으로 둔다.
    service_export_artifact_gc: Literal["off", "dry_run", "delete"] = "delete"
    # 원천 응답 형식 변경(schema drift) 처리. raise(기본)는 그 응답·run을 실패로 드러내고, warn은
    # 비상 끄개로 실패 대신 경고 로그를 남긴 채 게시한다. weather 자체 검사(``providers.base.
    # schema_drift_mode``)는 warn에서도 ktw_provider_schema_drift_total을 세지만, 라이브러리 검사
    # (python-kma-api·python-airkorea-api·python-khoa-api·python-krforest-api 산악기상·
    # python-krex-api client의 ``schema_drift``)는 warn이면 라이브러리 logger 경고만 남고 metric은
    # 늘지 않는다.
    # 끄개가 닿지 않는 것: krex ``ENVELOPE_DRIFT``(모드와 무관하게 예외), 청정넷 client(늘 warn).
    schema_drift_mode: Literal["raise", "warn"] = "raise"
    # 현재 head/승인 inventory/대기 receipt/frozen snapshot 밖의 공개 세대 파일을 지키는 시간.
    service_export_artifact_retention_hours: int = SERVICE_EXPORT_ARTIFACT_RETENTION_DEFAULT
    # API reader의 공유 artifact guard 대기(초, 0.5~10). 범위 밖·숫자 아님은 경고와 함께 기본 5초.
    service_export_reader_guard_seconds: float = 5.0

    @field_validator("service_export_reader_guard_seconds", mode="before")
    @classmethod
    def _bounded_reader_guard(cls, value: object) -> float:
        try:
            number = float(value)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            number = math.nan
        if math.isnan(number) or not 0.5 <= number <= 10.0:
            _logger.warning(
                "KOR_TRAVEL_WEATHER_SERVICE_EXPORT_READER_GUARD_SECONDS가 0.5~10이 아니어서 "
                "5초를 씁니다."
            )
            return 5.0
        return number

    @field_validator("service_export_publisher_budget_seconds", mode="before")
    @classmethod
    def _bounded_publisher_budget(cls, value: object) -> float:
        try:
            number = float(value)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            number = math.nan
        if math.isnan(number) or number <= 0 or number > SERVICE_EXPORT_PUBLISHER_BUDGET_MAX:
            _logger.warning(
                "KOR_TRAVEL_WEATHER_SERVICE_EXPORT_PUBLISHER_BUDGET_SECONDS가 0 초과 %s 이하가 "
                "아니어서 %s초를 씁니다.",
                SERVICE_EXPORT_PUBLISHER_BUDGET_MAX, SERVICE_EXPORT_PUBLISHER_BUDGET_MAX,
            )
            return SERVICE_EXPORT_PUBLISHER_BUDGET_MAX
        return number

    @field_validator("service_export_artifact_gc", mode="before")
    @classmethod
    def _known_artifact_gc_mode(cls, value: object) -> str:
        mode = str(value).strip().lower() if value is not None else ""
        if mode in SERVICE_EXPORT_ARTIFACT_GC_MODES:
            return mode
        _logger.warning(
            "KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_GC를 알 수 없어 지우지 않는 "
            "dry_run으로 둡니다."
        )
        return "dry_run"

    @field_validator("service_export_artifact_retention_hours", mode="before")
    @classmethod
    def _bounded_artifact_retention(cls, value: object) -> int:
        low, high = SERVICE_EXPORT_ARTIFACT_RETENTION_RANGE
        try:
            number = int(float(value))  # type: ignore[arg-type]
        except (TypeError, ValueError, OverflowError):
            number = SERVICE_EXPORT_ARTIFACT_RETENTION_DEFAULT
            _logger.warning(
                "KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_RETENTION_HOURS가 숫자가 아니어서 "
                "기본 %s시간을 씁니다.", number,
            )
        if not low <= number <= high:
            bounded = min(max(number, low), high)
            _logger.warning(
                "KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_RETENTION_HOURS가 %s~%s 밖이어서 "
                "%s시간으로 고정합니다.", low, high, bounded,
            )
            number = bounded
        return number

    # 위치별 마지막 확인일 + 달력 6개월. 수동 실행은 기한 전에도 허용한다.
    address_refresh_auto_enabled: bool = True
    address_refresh_batch_size: int = Field(default=50, ge=1, le=500)
    address_refresh_timeout_seconds: float = Field(default=5, gt=0, le=10)
    vworld_api_key: SecretStr | None = None
    kakao_rest_api_key: SecretStr | None = None

    model_config = SettingsConfigDict(
        env_prefix="KOR_TRAVEL_WEATHER_",
        # Resolve the repository root first so package-local `uv run` commands
        # use the same credentials/database as root-level API and Dagster runs.
        env_file=(ROOT_ENV_FILE, ".env"),
        # The root .env is also consumed by compose for PostgreSQL/UI secrets.
        # Ignore those service-scoped keys here; all KOR_TRAVEL_WEATHER_ fields
        # remain explicitly declared and validated below.
        extra="ignore",
        case_sensitive=False,
        populate_by_name=True,
    )

    # Fail closed when a deployment forgets to set an environment profile.
    # Local development is explicit in `.env.example` (development).
    environment: str = Field(default="production", validation_alias="KOR_TRAVEL_WEATHER_ENV")
    database_url: str = Field(
        default="postgresql+psycopg://weather@127.0.0.1:14100/weather",
        validation_alias="KOR_TRAVEL_WEATHER_DATABASE_URL",
    )
    #: 프로세스 하나가 여는 DB 접속 수. ``늘 두는 수+몰릴 때 더 여는 수``로 적는다(``5+7``은 최대
    #: 12). API는 요청을 함께 처리하고, 수집 실행은 한 번에 한두 개만 쓴다. 실행은 여러 개가 함께
    #: 돌므로 작게 둔다. 운영 콘솔·실시간 구독의 접속은 따로 센다.
    api_db_pool: Annotated[tuple[int, int], NoDecode] = Field(
        default=(5, 7), validation_alias="KOR_TRAVEL_WEATHER_API_DB_POOL"
    )
    run_db_pool: Annotated[tuple[int, int], NoDecode] = Field(
        default=(2, 2), validation_alias="KOR_TRAVEL_WEATHER_RUN_DB_POOL"
    )
    git_commit: str | None = Field(default=None, validation_alias="KOR_TRAVEL_WEATHER_GIT_COMMIT")
    admin_token: SecretStr | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_ADMIN_TOKEN"
    )
    credential_encryption_key: SecretStr | None = Field(
        default=None,
        validation_alias=CREDENTIAL_KEY_ENV,
    )
    metrics_token: SecretStr | None = Field(
        default=None,
        validation_alias="KOR_TRAVEL_WEATHER_METRICS_TOKEN",
    )
    # ADR-107 소비자 상세 읽기(``/v1/service/weather/*``) 전용 읽기 token. admin token과 다른
    # 값이어야 하고 admin token으로는 이 표면을 열 수 없다. 비우면 production에서 그 표면은 404다.
    service_read_token: SecretStr | None = Field(
        default=None,
        validation_alias="KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN",
    )
    # 교체할 때만 채우는 다음 키. 두 키를 함께 받는 동안 소비자를 새 키로 바꾼다.
    service_read_token_next: SecretStr | None = Field(
        default=None,
        validation_alias="KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN_NEXT",
    )
    # ADR-107 상세 상태 캐시. ``redis://``·``rediss://`` URL(``redis://127.0.0.1:12204/0``).
    # 비밀번호는 URL에 넣거나 아래 별도 변수로 준다(별도 변수가 이긴다). 비우면 writer는
    # 돌지 않고 API는 DB에서 읽는다.
    valkey_url: SecretStr | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_VALKEY_URL",
    )
    valkey_password: SecretStr | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_VALKEY_PASSWORD",
    )
    # API의 Valkey 왕복 하나(연결·응답)의 상한(초). 넘으면 그 요청은 DB에서 읽는다.
    valkey_timeout_seconds: float = Field(
        default=0.5, gt=0, le=10,
        validation_alias="KOR_TRAVEL_WEATHER_VALKEY_TIMEOUT_SECONDS",
    )
    data_go_kr_service_key: SecretStr | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_DATA_GO_KR_SERVICE_KEY"
    )
    airkorea_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_AIRKOREA_API_KEY",
            "AIRKOREA_API_KEY",
            "KOR_TRAVEL_WEATHER_DATA_GO_KR_SERVICE_KEY",
        ),
    )
    # 한국도로공사만 data.ex.co.kr 키를 쓴다. data.go.kr 키로는 인증되지 않으므로
    # 공유 키로 fallback 하지 않는다 -- 그랬다면 매 실행이 401로 실패한다.
    krex_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_KREX_API_KEY",
            "KEX_EX_API_KEY",
        ),
    )
    # 기상청 API허브 키. data.go.kr 키와 다른 키라 공유 키로 대신하지 않는다.
    kma_apihub_auth_key: SecretStr | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_KMA_APIHUB_AUTH_KEY"
    )
    weatherapi_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_WEATHERAPI_API_KEY", "WEATHERAPI_API_KEY", "WEATHER_API_KEY"
        ),
    )
    openweathermap_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_OPENWEATHERMAP_API_KEY",
            "OPENWEATHERMAP_API_KEY",
            "OPENWEATHER_API_KEY",
            "OWM_API_KEY",
        ),
    )
    visual_crossing_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_VISUAL_CROSSING_API_KEY",
            "VISUAL_CROSSING_API_KEY",
            "VISUALCROSSING_API_KEY",
        ),
    )
    tomorrow_io_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_TOMORROW_IO_API_KEY", "TOMORROW_IO_API_KEY", "TOMORROW_API_KEY"
        ),
    )
    weatherbit_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_WEATHERBIT_API_KEY", "WEATHERBIT_API_KEY"
        ),
    )
    weatherstack_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_WEATHERSTACK_API_KEY", "WEATHERSTACK_API_KEY"
        ),
    )
    accuweather_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "KOR_TRAVEL_WEATHER_ACCUWEATHER_API_KEY", "ACCUWEATHER_API_KEY", "ACCUWEATHER_KEY"
        ),
    )
    open_meteo_base_url: str = Field(
        default="https://api.open-meteo.com/v1",
        validation_alias="KOR_TRAVEL_WEATHER_OPEN_METEO_BASE_URL",
    )
    wttr_in_base_url: str = Field(
        default="https://wttr.in", validation_alias="KOR_TRAVEL_WEATHER_WTTR_IN_BASE_URL"
    )
    visual_crossing_base_url: str = Field(
        default="https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services",
        validation_alias="KOR_TRAVEL_WEATHER_VISUAL_CROSSING_BASE_URL",
    )
    enabled_providers: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: [
            "python-kma-api",
            "python-airkorea-api",
            "python-khoa-api",
            "python-krforest-api",
            # python-krex-api stays off by default: it authenticates with a
            # data.ex.co.kr key that most deployments will not have, and
            # enabling it buys a failing schedule twice a day.  The adapter is
            # tested; add it to KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS with the
            # key to turn it on.
            # kma-apihub도 꺼 둔다. 키 발급과 산악예보 활용신청이 먼저다.
            "open_meteo",
            "weatherapi",
            "openweathermap",
            # visual_crossing and wttr_in stay off by default. Visual Crossing's
            # free tier is 1,000 records a day, which one sweep of the catalog
            # exhausts before it has covered a tenth of it: 28 consecutive runs
            # published 0 values. wttr.in is a volunteer service with no
            # published quota, no API key and therefore no entry in
            # provider_location_caps, so leaving it on pointed 2,856 requests a
            # sweep at somebody's donated hardware, and its data had gone two
            # days stale regardless. Both adapters are tested; add either to
            # KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS to turn it back on.
            "tomorrow_io",
            "weatherbit",
            "weatherstack",
            "accuweather",
        ],
        validation_alias=AliasChoices("KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS", "WEATHER_PROVIDERS"),
    )
    provider_http_timeout_seconds: float = Field(
        default=20.0,
        validation_alias="KOR_TRAVEL_WEATHER_PROVIDER_HTTP_TIMEOUT_SECONDS",
        gt=0,
        le=120,
    )
    provider_retries: int = Field(
        default=3, validation_alias="KOR_TRAVEL_WEATHER_PROVIDER_RETRIES", ge=0, le=5
    )
    kma_max_rps: float = Field(
        default=20.0,
        validation_alias="KOR_TRAVEL_WEATHER_KMA_MAX_RPS",
        gt=0,
        allow_inf_nan=False,
    )
    targets: list[dict[str, Any]] = Field(
        default_factory=list, validation_alias="KOR_TRAVEL_WEATHER_TARGETS"
    )
    extra_points: str | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_EXTRA_POINTS"
    )
    max_grids_per_run: int = Field(
        default=300, validation_alias="KOR_TRAVEL_WEATHER_MAX_GRIDS_PER_RUN", gt=0, le=5000
    )
    # Grids the KMA base jobs may spend on station anchors that no explicit
    # target covers (see kortravelweather_dagster.definitions._station_grid_fill).
    # The hourly operations (getUltraSrtNcst, getUltraSrtFcst) each cost one
    # call per grid per hour against data.go.kr's 10,000/day per-operation
    # limit, on a key shared with other projects:
    #
    #   total <= 300 grids x 24 runs = 7,200/day per operation
    #
    # 명시 target을 포함한 전체 상한은 max_grids_per_run이다. 순환 수집으로
    # 고정 표본 밖의 위치도 방문한다. 재시도·수동 실행·공유 키 호출은 별도다.
    kma_station_fill_max_grids: int = Field(
        default=300,
        validation_alias="KOR_TRAVEL_WEATHER_KMA_STATION_FILL_MAX_GRIDS",
        ge=0,
        le=5000,
    )
    max_targets_per_run: int = Field(
        default=10_000, validation_alias="KOR_TRAVEL_WEATHER_MAX_TARGETS_PER_RUN", gt=0, le=100_000
    )
    # How many of the ~1,400 catalog locations each external provider may sweep.
    # Unlisted providers sweep all of them. Each cap is that vendor's published
    # free-tier quota, less a 20% margin, divided by the provider's dataset count
    # and the eight sweeps a day its three-hourly schedule performs:
    #
    #   weatherapi     100,000/mo  -> 150 locations =  74,400/mo
    #   open_meteo      10,000/day -> 380 locations =   6,080 weighted/day
    #   openweathermap 1,000,000/mo -> 350 locations = 173,600/mo
    #
    # OpenWeatherMap's quota would cover the whole catalog, and since a sweep
    # now publishes in batches its memory no longer scales with the location
    # count -- the old ceiling was memory, at 8.14 GiB for one 1,428-location
    # forecast step, which drove free memory to 358 MiB, slowed every other
    # provider from 1.3s to 9.7s per request and killed two image builds.
    # What holds it at 350 now is time. Each provider gets a three-hour slot,
    # and 1,428 locations would need 2.3 hours of it at the measured average of
    # 5.78s per forecast request -- 4.6 hours at the slowest rate actually
    # observed, which is already past the slot. That cost is database write
    # throughput on a spinning disk, so raising this cap means making the
    # writes faster first.
    #
    # Open-Meteo bills weighted calls, not requests:
    # max(1, variables/10) * max(1, days/14) per request. Sizing it as 450
    # locations by raw request count put it at 10,800 weighted/day against a
    # 10,000 ceiling, and it began failing with "provider rate limit" once the
    # daily counter caught up. Each request now carries a single block of at most
    # 10 variables, so it costs exactly 1.0 whichever way the vendor counts
    # variables spread across two blocks, and 380 locations over two datasets and
    # eight sweeps spend 6,080 a day. The forecast step goes from a measured 79
    # minutes to about 100, still inside its three-hour slot.
    #
    # All three sit near 70% of their ceilings rather than the 80% the margin
    # allows, because a retried request spends quota too: provider_retries is 3,
    # so one location can cost four calls per dataset and eight across both.
    # Planning to the last permitted call would leave nothing for the failures
    # the retries exist to absorb; at these caps roughly a fifth of Open-Meteo's
    # requests could retry in full before the daily ceiling came into reach.
    #
    # Exceeding a quota does not fail cleanly: the vendor throttles, every
    # request then takes ~15s instead of ~0.3s, and the run outlives its own
    # schedule until the queue fills with runs that will never finish.
    provider_location_caps: dict[str, int] = Field(
        default_factory=lambda: {"weatherapi": 150, "open_meteo": 380, "openweathermap": 350},
        validation_alias="KOR_TRAVEL_WEATHER_PROVIDER_LOCATION_CAPS",
    )
    # Minimum seconds between two requests to the same provider. Monthly quota
    # is not the only ceiling: OpenWeatherMap also publishes 60 calls/minute,
    # and a 2,856-request sweep issued back to back runs at roughly 200/minute
    # once responses are fast, which is throttled even though the month is well
    # inside budget. 1.25s holds it at 48/minute, a 20% margin under the limit.
    provider_min_request_interval_seconds: dict[str, float] = Field(
        default_factory=lambda: {"openweathermap": 1.25},
        validation_alias="KOR_TRAVEL_WEATHER_PROVIDER_MIN_REQUEST_INTERVAL_SECONDS",
    )
    max_response_rows_per_run: int = Field(
        default=1_000_000,
        validation_alias="KOR_TRAVEL_WEATHER_MAX_RESPONSE_ROWS_PER_RUN",
        gt=0,
        le=10_000_000,
    )
    max_values_per_run: int = Field(
        default=8_000_000,
        validation_alias="KOR_TRAVEL_WEATHER_MAX_VALUES_PER_RUN",
        gt=0,
        le=10_000_000,
    )
    max_payload_bytes_per_run: int = Field(
        default=16 * 1024 * 1024,
        validation_alias="KOR_TRAVEL_WEATHER_MAX_PAYLOAD_BYTES_PER_RUN",
        gt=0,
        le=256 * 1024 * 1024,
    )
    # 전국 관측망(해양·산악·고속도로)은 한 번의 호출이 전국을 돌려주므로
    # location 예산이 아니라 record 예산으로 제한한다.
    regional_max_records: int = Field(
        default=1000,
        validation_alias="KOR_TRAVEL_WEATHER_REGIONAL_MAX_RECORDS",
        gt=0,
        le=20_000,
    )
    #: 청정넷 readings land on ten-minute marks, so an hour is six per station.
    #: A window rather than "since last run" because the vendor's date filter is
    #: day-granular and exclusive at both ends; the trim happens client-side.
    regional_dust_hours: int = Field(
        default=3,
        validation_alias="KOR_TRAVEL_WEATHER_REGIONAL_DUST_HOURS",
        gt=0,
        le=168,
    )
    regional_dust_max_records: int = Field(
        default=20_000,
        validation_alias="KOR_TRAVEL_WEATHER_REGIONAL_DUST_MAX_RECORDS",
        gt=0,
        le=500_000,
    )
    retention_days: int = Field(
        default=2,
        validation_alias="KOR_TRAVEL_WEATHER_RETENTION_DAYS",
        gt=0,
        le=3650,
    )
    #: How far ahead the nightly job creates partitions.  It runs once a day, so
    #: it has to look further forward than back: a day with no partition sends
    #: its rows to DEFAULT, where retention can never reach them again.
    retention_ahead_days: int = Field(
        default=7,
        validation_alias="KOR_TRAVEL_WEATHER_RETENTION_AHEAD_DAYS",
        gt=0,
        le=365,
    )
    metrics_port: int | None = Field(
        default=None,
        validation_alias="KOR_TRAVEL_WEATHER_METRICS_PORT",
        ge=1024,
        le=65535,
    )
    airkorea_max_stations: int = Field(
        default=1000,
        validation_alias="KOR_TRAVEL_WEATHER_AIRKOREA_MAX_STATIONS",
        gt=0,
        le=5000,
    )
    kma_alert_station_id: str = Field(
        default="108",
        validation_alias="KOR_TRAVEL_WEATHER_KMA_ALERT_STATION_ID",
        min_length=1,
        max_length=16,
    )
    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=list, validation_alias="KOR_TRAVEL_WEATHER_CORS_ORIGINS"
    )
    ops_telemetry_active: bool = Field(
        default=False, validation_alias="KOR_TRAVEL_WEATHER_OPS_TELEMETRY_ACTIVE"
    )
    ops_request_id_peer_cidrs: Annotated[list[str], NoDecode] = Field(
        default_factory=list, validation_alias="KOR_TRAVEL_WEATHER_OPS_REQUEST_ID_PEER_CIDRS"
    )

    ops_app: str = Field(
        default="weather", pattern=r"^[a-z][a-z0-9-]{0,31}$", validation_alias="KT_OPS_APP"
    )
    # 미설정은 기존 단일 관리자 권한 유지, 명시한 빈 목록은 모든 운영 동작 회수다.
    ops_action_grants: Annotated[frozenset[str] | None, NoDecode] = None
    ops_live_allowed_origins: Annotated[tuple[str, ...], NoDecode] = Field(
        default=(), validation_alias="KT_OPS_LIVE_ALLOWED_ORIGINS"
    )
    ops_live_ticket_secret: SecretStr | None = Field(
        default=None, validation_alias="KT_OPS_LIVE_TICKET_SECRET"
    )

    ops_bridge_enabled: bool = Field(
        default=False, validation_alias="KOR_TRAVEL_WEATHER_OPS_BRIDGE_ENABLED"
    )
    ops_dagster_origin: str | None = Field(
        default=None, validation_alias="KOR_TRAVEL_WEATHER_OPS_DAGSTER_ORIGIN"
    )
    ops_prometheus_url: str | None = Field(
        default=None, validation_alias="KT_OPS_PROMETHEUS_URL", repr=False, exclude=True
    )
    ops_telegram_enabled: bool = Field(
        default=False, validation_alias="KOR_TRAVEL_WEATHER_OPS_TELEGRAM_ENABLED"
    )
    ops_telegram_bot_token: SecretStr | None = Field(
        default=None, validation_alias="KT_OPS_TELEGRAM_BOT_TOKEN"
    )
    ops_telegram_chat_id: str | None = Field(
        default=None, validation_alias="KT_OPS_TELEGRAM_CHAT_ID"
    )

    @field_validator("ops_prometheus_url", mode="before")
    @classmethod
    def _parse_ops_prometheus_origin(cls, value: str | None) -> str | None:
        # 잘못된 선택 설정은 지표 원천만 끈다. URL 원문을 검증 오류에 남기지 않는다.
        try:
            return _ops_origin(value) if value and value.strip(" ") else None
        except ValueError:
            return None

    @field_validator("ops_dagster_origin", mode="before")
    @classmethod
    def _parse_ops_dagster_origin(cls, value: str | None) -> str | None:
        return _ops_origin(value) if value and value.strip(" ") else None

    @field_validator("ops_action_grants", mode="before")
    @classmethod
    def _parse_ops_action_grants(cls, value: Any) -> Any:
        if isinstance(value, str):
            return [name.strip() for name in value.split(",") if name.strip()]
        return value

    @field_validator("ops_live_allowed_origins", mode="before")
    @classmethod
    def _parse_ops_live_origins(cls, value: str | list[str] | tuple[str, ...]) -> tuple[str, ...]:
        origins = value.split(",") if isinstance(value, str) else value
        return tuple(dict.fromkeys(_ops_origin(item) for item in origins if item.strip(" ")))

    @field_validator("ops_request_id_peer_cidrs", mode="before")
    @classmethod
    def _parse_ops_request_id_peer_cidrs(cls, value: Any) -> Any:
        from ipaddress import ip_network

        candidates = value.split(",") if isinstance(value, str) else value
        return [str(ip_network(cidr.strip(), strict=False)) for cidr in candidates if cidr.strip()]

    api_base_url: str = Field(
        default="http://127.0.0.1:14101",
        validation_alias="KOR_TRAVEL_WEATHER_API_BASE_URL",
    )

    @field_validator("api_db_pool", "run_db_pool", mode="before")
    @classmethod
    def _parse_db_pool(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        found = re.fullmatch(r"([1-9]\d?)\+(\d{1,2})", value.strip())
        if found is None:
            raise ValueError("DB 접속 수는 '늘 두는 수+더 여는 수' 형식이어야 합니다(예: 5+7).")
        return int(found[1]), int(found[2])

    @field_validator("database_url")
    @classmethod
    def _postgresql_only(cls, value: str) -> str:
        if not value.startswith(("postgresql://", "postgresql+psycopg://")):
            raise ValueError(
                "KOR_TRAVEL_WEATHER_DATABASE_URL은 postgresql:// 또는 "
                "postgresql+psycopg:// DSN이어야 합니다."
            )
        return value

    @field_validator("targets", mode="before")
    @classmethod
    def _parse_targets(cls, value: Any) -> Any:
        if value is None or value == "":
            return []
        if isinstance(value, str):
            parsed = json.loads(value)
            if not isinstance(parsed, list):
                raise ValueError("KOR_TRAVEL_WEATHER_TARGETS는 JSON 배열이어야 합니다.")
            return parsed
        return value

    @field_validator("cors_origins", mode="before")
    @classmethod
    def _parse_origins(cls, value: Any) -> Any:
        if value is None or value == "":
            return []
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError:
                # ``NoDecode`` lets conventional comma-separated deployment
                # values reach this validator as well as the documented JSON
                # array form.
                return [part.strip() for part in value.split(",") if part.strip()]
            if isinstance(parsed, list):
                return parsed
            raise ValueError("KOR_TRAVEL_WEATHER_CORS_ORIGINS는 JSON 배열이어야 합니다.")
        return value

    @field_validator("provider_min_request_interval_seconds", mode="before")
    @classmethod
    def _parse_request_intervals(cls, value: Any) -> Any:
        if value is None or value == "":
            return {}
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    "KOR_TRAVEL_WEATHER_PROVIDER_MIN_REQUEST_INTERVAL_SECONDS는 "
                    '{"provider": 초} 형태의 JSON object여야 합니다.'
                ) from exc
            if not isinstance(parsed, dict):
                raise ValueError(
                    "KOR_TRAVEL_WEATHER_PROVIDER_MIN_REQUEST_INTERVAL_SECONDS는 "
                    "JSON object여야 합니다."
                )
            return parsed
        return value

    @field_validator("provider_min_request_interval_seconds")
    @classmethod
    def _validate_request_intervals(cls, value: dict[str, float]) -> dict[str, float]:
        normalized: dict[str, float] = {}
        for provider, interval in value.items():
            key = PROVIDER_KEY_ALIASES.get(
                str(provider).strip().lower(), str(provider).strip().lower()
            )
            if key not in SUPPORTED_PROVIDER_KEYS:
                raise ValueError(f"지원하지 않는 provider가 있습니다: {provider}")
            if isinstance(interval, bool) or not isinstance(interval, (int, float)):
                raise ValueError(f"{key}의 요청 간격은 숫자여야 합니다: {interval!r}")
            if interval < 0 or interval > 60:
                raise ValueError(f"{key}의 요청 간격은 0~60초여야 합니다: {interval!r}")
            normalized[key] = float(interval)
        return normalized

    @field_validator("provider_location_caps", mode="before")
    @classmethod
    def _parse_location_caps(cls, value: Any) -> Any:
        if value is None or value == "":
            return {}
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    "KOR_TRAVEL_WEATHER_PROVIDER_LOCATION_CAPS는 "
                    '{"provider": 개수} 형태의 JSON object여야 합니다.'
                ) from exc
            if not isinstance(parsed, dict):
                raise ValueError(
                    "KOR_TRAVEL_WEATHER_PROVIDER_LOCATION_CAPS는 JSON object여야 합니다."
                )
            return parsed
        return value

    @field_validator("provider_location_caps")
    @classmethod
    def _validate_location_caps(cls, value: dict[str, int]) -> dict[str, int]:
        normalized: dict[str, int] = {}
        for provider, cap in value.items():
            key = PROVIDER_KEY_ALIASES.get(
                str(provider).strip().lower(), str(provider).strip().lower()
            )
            if key not in SUPPORTED_PROVIDER_KEYS:
                raise ValueError(f"지원하지 않는 provider가 있습니다: {provider}")
            if not isinstance(cap, int) or isinstance(cap, bool) or cap <= 0:
                # A cap of 0 would silently collect nothing, which reads as a
                # broken provider rather than a deliberate one; remove the entry
                # or disable the provider instead.
                raise ValueError(f"{key}의 위치 상한은 1 이상의 정수여야 합니다: {cap!r}")
            normalized[key] = cap
        return normalized

    @field_validator("enabled_providers", mode="before")
    @classmethod
    def _parse_provider_list(cls, value: Any) -> Any:
        if value is None or value == "":
            return []
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError:
                return [part.strip() for part in value.split(",") if part.strip()]
            if not isinstance(parsed, list):
                raise ValueError(
                    "enabled providers는 JSON 배열 또는 comma-separated 값이어야 합니다."
                )
            return parsed
        return value

    @field_validator("enabled_providers")
    @classmethod
    def _validate_provider_list(cls, value: list[str]) -> list[str]:
        if any(not isinstance(item, str) for item in value):
            raise ValueError("enabled providers는 문자열 목록이어야 합니다.")
        normalized = [
            PROVIDER_KEY_ALIASES.get(item.strip().lower(), item.strip().lower()) for item in value
        ]
        unknown = sorted(set(normalized) - SUPPORTED_PROVIDER_KEYS)
        if unknown:
            raise ValueError(f"지원하지 않는 provider가 있습니다: {', '.join(unknown)}")
        return list(dict.fromkeys(normalized))

    @field_validator(
        "admin_token",
        "credential_encryption_key",
        "metrics_token",
        "service_read_token",
        "service_read_token_next",
        "valkey_url",
        "valkey_password",
        "data_go_kr_service_key",
        "airkorea_api_key",
        "krex_api_key",
        "kma_apihub_auth_key",
        "weatherapi_api_key",
        "openweathermap_api_key",
        "visual_crossing_api_key",
        "tomorrow_io_api_key",
        "weatherbit_api_key",
        "weatherstack_api_key",
        "accuweather_api_key",
        mode="before",
    )
    @classmethod
    def _empty_secret_is_missing(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @property
    def is_production(self) -> bool:
        return self.environment.lower() in {"prod", "production"}

    @property
    def api_prewarm_active(self) -> bool:
        """API 시작 warmup을 돌릴지. 명시값이 없으면 production 프로필에서만 참이다."""
        if self.api_prewarm_enabled is None:
            return self.is_production
        return self.api_prewarm_enabled

    def require_admin_token(self) -> str | None:
        """production admin write가 사용할 token을 반환한다."""
        if self.admin_token is None:
            if self.is_production:
                raise RuntimeError("production에서는 KOR_TRAVEL_WEATHER_ADMIN_TOKEN이 필요합니다.")
            return None
        value = self.admin_token.get_secret_value().strip()
        if self.is_production:
            normalized = value.lower().replace("_", "-").replace(" ", "-")
            if len(value) < ADMIN_TOKEN_MIN_LENGTH or normalized in _WEAK_ADMIN_TOKENS:
                raise RuntimeError(
                    "production에서는 KOR_TRAVEL_WEATHER_ADMIN_TOKEN에 "
                    f"{ADMIN_TOKEN_MIN_LENGTH}자 이상의 무작위 값을 설정해야 합니다."
                )
        return value

    def require_metrics_token(self) -> str | None:
        """Return the dedicated scrape bearer token in a production profile."""
        value = self.metrics_token.get_secret_value().strip() if self.metrics_token else None
        if not self.is_production:
            return value
        if not value:
            raise RuntimeError(
                "production에서는 KOR_TRAVEL_WEATHER_METRICS_TOKEN이 필요합니다."
            )
        normalized = value.lower().replace("_", "-").replace(" ", "-")
        admin = self.admin_token.get_secret_value().strip() if self.admin_token else ""
        if (
            len(value) < METRICS_TOKEN_MIN_LENGTH
            or normalized in _WEAK_ADMIN_TOKENS
            or (admin and value == admin)
        ):
            raise RuntimeError(
                "production에서는 KOR_TRAVEL_WEATHER_METRICS_TOKEN에 "
                f"{METRICS_TOKEN_MIN_LENGTH}자 이상의 admin token과 다른 무작위 값을 "
                "설정해야 합니다."
            )
        return value

    def service_read_key(self) -> ServiceKey:
        """상세 읽기 키. 지금 키와 다음 키(교체용)를 함께 받는다. 둘 다 없으면 표면이 닫힌다.

        production에서 값이 있으면 길이·예시 값과 admin/metrics token과의 중복을 거부한다 — 같은
        값이면 읽기 소비자가 admin 표면까지 열 수 있다. 오류에는 이름과 사유만 있다.
        """
        key = ServiceKey(
            "service-read",
            *(
                secret.get_secret_value().strip() if secret is not None else None
                for secret in (self.service_read_token, self.service_read_token_next)
            ),
            strict=self.is_production,
        )
        if not self.is_production:
            return key
        others = ServiceKey(
            "other",
            *(
                secret.get_secret_value().strip() if secret is not None else None
                for secret in (self.admin_token, self.metrics_token)
            ),
            strict=False,
        )
        try:
            require_usable_service_keys((key,))
        except ValueError as exc:
            raise RuntimeError(
                f"KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN(_NEXT)을 쓸 수 없습니다. {exc}"
            ) from None
        if key.sha256 & others.sha256:
            raise RuntimeError(
                "KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN(_NEXT)은 admin·metrics token과 "
                "다른 값이어야 합니다."
            )
        return key

    def service_read_tokens(self) -> frozenset[str]:
        """설정된 상세 읽기 키의 원문. 다른 비밀과 같은 값인지 비교할 때만 쓴다."""
        return frozenset(
            value
            for secret in (self.service_read_token, self.service_read_token_next)
            if secret is not None and (value := secret.get_secret_value().strip())
        )

    def credential_cipher(self) -> SecretCipher | None:
        """DB에 저장하는 provider 키의 암호화기(``kortravelcommon.secrets``).

        값은 쉼표로 구분한 Fernet key 목록이다(첫 key로 암호화, 모두로 복호화 — 교체 절차는
        common AC-16). 설정이 없으면 ``None``: 환경변수 자격 증명만 쓰는 배포도 시작은 된다.
        그때 새 값을 저장하면 503 ``SECRET_KEY_MISSING``이다. 형식이 틀린 값은 "없음"으로
        넘기지 않고
        :class:`~kortravelcommon.secrets.SecretKeyInvalid`다.

        ``.env``를 대소문자 무시로 읽는 설정 모델 값을 쓰므로 ``from_env``가 아니라
        ``from_value``다. 오류 문구에는 변수 이름만 싣는다.
        """
        # 값을 지역 변수에 두지 않는다 — 오류 traceback의 frame locals에 key가 남지 않게(common도
        # 자기 지역 변수를 지운 뒤 던진다).
        return SecretCipher.from_value(
            self.credential_encryption_key.get_secret_value()
            if self.credential_encryption_key
            else None,
            required=False,
            env_name=CREDENTIAL_KEY_ENV,
        )

    def provider_api_key(self, provider: str) -> str | None:
        """provider key를 SecretStr 외부로 노출하지 않고 필요한 순간에만 반환한다."""
        fields = {
            "python-kma-api": "data_go_kr_service_key",
            "python-airkorea-api": "airkorea_api_key",
            "python-khoa-api": "data_go_kr_service_key",
            "python-krforest-api": "data_go_kr_service_key",
            "python-krex-api": "krex_api_key",
            "kma-apihub": "kma_apihub_auth_key",
            "weatherapi": "weatherapi_api_key",
            "openweathermap": "openweathermap_api_key",
            "visual_crossing": "visual_crossing_api_key",
            "tomorrow_io": "tomorrow_io_api_key",
            "weatherbit": "weatherbit_api_key",
            "weatherstack": "weatherstack_api_key",
            "accuweather": "accuweather_api_key",
        }
        field_name = fields.get(provider)
        if field_name is None:
            return None
        value = getattr(self, field_name)
        # AirKorea's public-data service uses the same Data.go.kr service key
        # as the KMA adapter.  Compose intentionally exposes the dedicated
        # AirKorea variable as optional, so an empty override must not mask the
        # shared key already configured for the AirKorea client.
        if provider == "python-airkorea-api" and not value:
            value = self.data_go_kr_service_key
        return value.get_secret_value() if value else None


@lru_cache(maxsize=1)
def get_settings() -> WeatherSettings:
    return WeatherSettings()
