from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException, Request
from kortravelcommon.service_tokens import ServiceKey
from kortravelweather_api.auth import SERVICE_READ_USAGE, require_admin, require_service_reader

NEXT = "reader-next"

def test_admin_and_service_credentials_are_not_interchangeable() -> None:
    settings = SimpleNamespace(
        require_admin_token=lambda: "admin",
        service_read_key=lambda: ServiceKey("service-read", "reader", NEXT, strict=False),
        is_production=True,
    )

    def request(admin: bytes, *reader: bytes) -> Request:
        return Request({
            "type": "http",
            "app": SimpleNamespace(state=SimpleNamespace(settings=settings)),
            "headers": [
                (b"x-admin-token", admin),
                *((b"x-kor-travel-weather-service-token", value) for value in reader),
            ],
        })

    for check in (require_admin, require_service_reader):
        with pytest.raises(HTTPException) as exc:
            asyncio.run(check(request(b"reader", b"admin")))
        assert exc.value.status_code == 401

    valid = request(b"admin", b"reader")
    asyncio.run(require_admin(valid))
    asyncio.run(require_service_reader(valid))
    # 교체하는 동안 다음 키도 받고, 어느 칸으로 들어왔는지 지표에 남긴다.
    asyncio.run(require_service_reader(request(b"", NEXT.encode())))
    assert b'last_used_timestamp_seconds{key="service-read",slot="next"} 0.000' not in (
        SERVICE_READ_USAGE.exposition()
    )
    # 같은 헤더가 둘이면 값이 맞아도 막는다.
    with pytest.raises(HTTPException) as exc:
        asyncio.run(require_service_reader(request(b"", b"reader", b"reader")))
    assert exc.value.status_code == 401
