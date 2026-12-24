"""원천·관리자 좌표를 바꾸지 않는 최신 주소 갱신."""

from contextlib import contextmanager
from types import SimpleNamespace

from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import (
    DatabaseAddressSource,
    ReverseAddressStore,
    address_engine,
    refresh_reverse_addresses,
)
from sqlalchemy import select

from .provider_keys import build_provider_keys, environment_key
from .repository import WeatherLocationRow


@contextmanager
def address_repository(settings):
    """주소 갱신만 쓰는 연결 하나. 앱의 접속 묶음을 쓰지 않고 다 쓰면 닫는다."""
    engine = address_engine(
        settings.database_url.replace("postgresql://", "postgresql+psycopg://", 1)
    )
    try:
        yield SimpleNamespace(engine=engine)
    finally:
        engine.dispose()


def address_source(repository):
    row = WeatherLocationRow
    return DatabaseAddressSource(
        ReverseAddressStore(repository.engine, VworldKakaoAddressResolver.provider_id),
        select(
            row.location_id.label("target_key"),
            row.longitude,
            row.latitude,
            row.name.label("display_name"),
        ).where(row.enabled.is_(True)),
    )


def configured(settings, engine=None):
    # 저장한 값을 지금 풀 수 없어도 "설정됨"이다. 실행하면 환경 설정으로 넘어가지 않고 실패한다.
    names = ("vworld", "kakao")
    if any(environment_key(settings, name) for name in names):
        return True
    if engine is None:
        return False
    return any(
        item.source == "db"
        for item in build_provider_keys(engine, settings).statuses()
        if item.key.name in names
    )


def address_summary(repository, settings):
    return {
        **address_source(repository).summary(),
        "configured": configured(settings, repository.engine),
        "auto_enabled": settings.address_refresh_auto_enabled,
    }


def run_address_refresh(repository, settings, *, force=False, resolver=None):
    if resolver is None:
        # 실행할 때 다시 읽어 재시작 없이 바꾼 키를 쓴다.
        keys = build_provider_keys(repository.engine, settings)
        vworld_key, kakao_key = keys.get("vworld"), keys.get("kakao")
        if not (vworld_key or kakao_key):
            return {"status": "not_configured"}
    source = address_source(repository)
    client = resolver or VworldKakaoAddressResolver(
        vworld_key=vworld_key,
        kakao_key=kakao_key,
        timeout=settings.address_refresh_timeout_seconds,
    )
    try:
        return refresh_reverse_addresses(
            source.store,
            client,
            source.page,
            source.retries,
            pending_failures=source.pending_failures,
            batch_size=settings.address_refresh_batch_size,
            force=force,
        )
    finally:
        if resolver is None:
            client.close()
