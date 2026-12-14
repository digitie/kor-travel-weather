from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException, Request
from kortravelweather_api.auth import require_admin, require_service_reader


def test_admin_and_service_credentials_are_not_interchangeable() -> None:
    settings = SimpleNamespace(
        require_admin_token=lambda: "admin",
        require_service_read_token=lambda: "reader",
    )

    def request(admin: bytes, reader: bytes) -> Request:
        return Request({
            "type": "http",
            "app": SimpleNamespace(state=SimpleNamespace(settings=settings)),
            "headers": [(b"x-admin-token", admin), (b"x-kor-travel-weather-service-token", reader)],
        })

    for check in (require_admin, require_service_reader):
        with pytest.raises(HTTPException) as exc:
            asyncio.run(check(request(b"reader", b"admin")))
        assert exc.value.status_code == 401

    valid = request(b"admin", b"reader")
    asyncio.run(require_admin(valid))
    asyncio.run(require_service_reader(valid))
