from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException, Request
from kortravelcommon.service_tokens import ServiceKey
from kortravelweather_api.auth import (
    SERVICE_READ_USAGE,
    admin_actor,
    require_admin,
    require_service_reader,
)
from kortravelweather_api.ops_live import OpsHttpError, require_ops_admin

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


NEW, OLD = b"x-kor-travel-weather-admin-proxy-secret", b"x-admin-token"
NEW_ACTOR, OLD_ACTOR = b"x-kor-travel-weather-actor", b"x-weather-admin-actor"
VIEWER = (b"x-kor-travel-weather-roles", b"viewer")


def _admin_request(*headers: tuple[bytes, bytes]) -> Request:
    settings = SimpleNamespace(require_admin_token=lambda: "admin", is_production=True)
    return Request({
        "type": "http", "method": "GET", "path": "/v1/ops/overview", "query_string": b"",
        "server": ("test", 80), "scheme": "http",
        "app": SimpleNamespace(state=SimpleNamespace(settings=settings)),
        "headers": [*headers, VIEWER],
    })


@pytest.mark.parametrize("token", [NEW, OLD])
@pytest.mark.parametrize("actor", [NEW_ACTOR, OLD_ACTOR])
def test_admin_headers_accept_both_names(token: bytes, actor: bytes) -> None:
    request = _admin_request((token, b"admin"), (actor, b"kim"))
    asyncio.run(require_admin(request))
    assert admin_actor(request) == "kim"
    assert asyncio.run(require_ops_admin(request)).sub == "kim"
    both = ((NEW, b"admin"), (OLD, b"admin"), (NEW_ACTOR, b"kim"), (OLD_ACTOR, b"kim"))
    asyncio.run(require_admin(_admin_request(*both)))


@pytest.mark.parametrize(("headers", "status"), [
    (((NEW, b"wrong"),), 401),
    (((NEW, b""),), 401),
    (((NEW, b"admin"), (OLD, b"wrong")), 401),
    (((NEW, b"wrong"), (OLD, b"admin")), 401),
    (((NEW, b"admin"), (NEW_ACTOR, b"kim"), (OLD_ACTOR, b"lee")), 403),
    (((NEW, b"admin"), (NEW_ACTOR, b"kim lee")), 403),
])
def test_admin_headers_with_wrong_or_different_values_are_rejected(headers, status) -> None:
    with pytest.raises(HTTPException) as exc:
        asyncio.run(require_admin(_admin_request(*headers)))
    assert exc.value.status_code == status
    with pytest.raises(OpsHttpError):
        asyncio.run(require_ops_admin(_admin_request(*headers)))
