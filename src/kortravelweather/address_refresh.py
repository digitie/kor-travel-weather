"""원천·관리자 좌표를 바꾸지 않는 최신 주소 갱신."""

from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import (
    DatabaseAddressSource,
    ReverseAddressStore,
    refresh_reverse_addresses,
)
from sqlalchemy import select

from .repository import WeatherLocationRow
from .secret_settings import resolve_secret, secret_configured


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
    # 관리 설정 화면의 DB override(복호화 없이 존재만)와 환경변수를 함께 본다.
    return any(
        secret_configured(key, settings=settings, engine=engine) for key in ("vworld", "kakao")
    )


def address_summary(repository, settings):
    return {
        **address_source(repository).summary(),
        "configured": configured(settings, repository.engine),
        "auto_enabled": settings.address_refresh_auto_enabled,
    }


def run_address_refresh(repository, settings, *, force=False, resolver=None):
    if resolver is None:
        # 실행 시점에 DB override → 환경변수 순서로 다시 읽어 재시작 없이 키 교체를 반영한다.
        vworld_key = resolve_secret("vworld", settings=settings, engine=repository.engine)
        kakao_key = resolve_secret("kakao", settings=settings, engine=repository.engine)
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
