"""관리자 자원 화면의 서버 측 조회 대상과 프로세스별 단기 스냅샷."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

from kortravelcommon.ops.models import OpsSourceStatus, OpsValkey
from kortravelcommon.ops.resource_reader import ResourceReader, resource_client
from kortravelcommon.ops.resources import ROOT_MOUNTS
from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.connection import parse_url
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from sqlalchemy.ext.asyncio import AsyncEngine

from kortravelweather.settings import WeatherSettings

# Odroid의 host 네트워크 트래픽을 컨테이너마다 중복 집계하지 않는다.
_SHARED_TARGETS = (
    ("odroid", "kor-travel-weather-api-latest"),
    ("odroid", "kor-travel-weather-dagster-code-server-latest"),
    ("odroid", "kor-travel-weather-web-latest"),
    ("odroid", "kor-travel-weather-valkey"),
    ("odroid", "kor-travel-shared-postgres"),
    ("odroid", "kor-travel-dagster-daemon"),
    ("odroid", "kor-travel-dagster-webserver"),
)
READ_TIMEOUT_SECONDS = 5.0
#: Valkey 하나가 화면을 붙잡는 상한(초). 설정이 더 길어도 이만큼만 기다린다.
VALKEY_MAX_SECONDS = 1.0


async def _read_valkey(
    settings: WeatherSettings,
) -> tuple[OpsValkey | None, OpsSourceStatus | None]:
    if not settings.valkey_url:
        return None, None
    seconds = min(settings.valkey_timeout_seconds, VALKEY_MAX_SECONDS)
    password = settings.valkey_password
    try:
        # Redis.from_url은 전달한 옵션보다 URL을 우선하므로 명시 설정을 마지막에 적용한다.
        options: dict[str, Any] = dict(parse_url(settings.valkey_url.get_secret_value().strip()))
        if password is not None:
            options["password"] = password.get_secret_value()
        options.update(
            socket_timeout=seconds, socket_connect_timeout=seconds, retry=Retry(NoBackoff(), 0)
        )
        async with (
            asyncio.timeout(seconds),
            Redis.from_pool(ConnectionPool(**options)) as client,
        ):
            info = await client.info("memory", "clients")
            data = OpsValkey.model_validate(
                {
                    "used_memory": info["used_memory"],
                    "connected_clients": info["connected_clients"],
                },
                strict=True,
            )
    except Exception:  # noqa: BLE001 - 연결 정보와 예외 원문은 노출하지 않는다.
        return None, OpsSourceStatus(
            name="valkey",
            status="unavailable",
            checked_at=datetime.now(UTC),
            reason="UPSTREAM_UNAVAILABLE",
        )
    return data, OpsSourceStatus(name="valkey", status="ok", checked_at=datetime.now(UTC))


class WeatherResources(ResourceReader):
    def __init__(self, settings: WeatherSettings, engine: AsyncEngine) -> None:
        self.client = resource_client()
        super().__init__(
            lambda: engine,
            client=self.client,
            prometheus_url=settings.ops_prometheus_url or "",
            dagster_url=settings.ops_dagster_origin or "",
            container_targets=_SHARED_TARGETS,
            shared_network_targets=_SHARED_TARGETS,
            mount_targets=(*ROOT_MOUNTS, ("odroid", "/mnt/media")),
            psi_unsupported_hosts=("odroid",),
            valkey=lambda: _read_valkey(settings),
            timeout_seconds=READ_TIMEOUT_SECONDS,
        )
