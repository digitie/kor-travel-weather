import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from kortravelweather_api.routers.region_boundary import selected_boundary


@pytest.mark.parametrize("code", ["", " ", "1111", "11110,11680", "１１１１０"])
def test_invalid_selection_never_reads_settings_or_provider(code):
    with pytest.raises(HTTPException) as error:
        asyncio.run(selected_boundary(None, "sigg", code))
    assert error.value.status_code == 422


def test_unconfigured_provider():
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(
        settings=SimpleNamespace(vworld_api_key=None),
    )))
    assert asyncio.run(selected_boundary(request, "sigg", "11110")) is None


@pytest.fixture
def provider(monkeypatch):
    from unittest.mock import AsyncMock, MagicMock

    from kortravelweather_api.routers import region_boundary

    client = MagicMock()
    client.get_address = AsyncMock(return_value={"response": {"result": [
        {"type": "parcel", "structure": {"level4LC": "4113511000"}},
    ]}})
    client.get_admin_boundaries = AsyncMock()
    factory = MagicMock()
    factory.return_value.__aenter__.return_value = client
    monkeypatch.setattr(region_boundary, "VworldClient", factory)
    settings = SimpleNamespace(
        vworld_api_key=MagicMock(), require_admin_token=lambda: "test-only", is_production=True,
    )
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=settings)))
    return request, client


@pytest.mark.parametrize("query", [
    {}, {"lat": 37}, {"lon": 127}, {"lat": 32, "lon": 127}, {"lat": 39, "lon": 127},
    {"lat": 37, "lon": 123}, {"lat": 37, "lon": 132}, {"lat": float("nan"), "lon": 127},
    {"lat": 37, "lon": float("inf")}, {"code": "4113511000"},
    {"lat": 37, "lon": 127, "code": "4182025021"},
])
def test_invalid_coordinates_or_ri(query):
    with pytest.raises(HTTPException) as error:
        asyncio.run(selected_boundary(None, "ri", **query))
    assert error.value.status_code == 422


@pytest.mark.parametrize(("level", "code"), [
    ("sido", "41"), ("sigg", "41135"), ("emd", "41135110"), ("ri", "4182025021"),
])
def test_parcel_boundary(provider, level, code):
    request, client = provider
    if level == "ri":
        client.get_address.return_value["response"]["result"][0]["structure"]["level4LC"] = code
    feature = {"properties": {"__vworld_code": code, "__vworld_level": level}}
    client.get_admin_boundaries.return_value = {"features": [feature]}
    assert asyncio.run(selected_boundary(request, level, lat=37, lon=127)) == feature
    client.get_address.assert_awaited_once_with((127, 37), type="parcel")
    client.get_admin_boundaries.assert_awaited_once_with(level, codes=[code], source="data-api")


@pytest.mark.parametrize("results", [
    [], [{}, {}], [{"type": "road", "structure": {"level4LC": "4182025021"}}],
    [{"type": "parcel", "structure": {"level4AC": "4182025021"}}],
    *[[{"type": "parcel", "structure": {"level4LC": code}}]
      for code in ("4113511000", "41820250", "４１８２０２５０２１", 4182025021, None)],
])
def test_no_invented_ri(provider, results):
    request, client = provider
    client.get_address.return_value["response"]["result"] = results
    assert asyncio.run(selected_boundary(request, "ri", lat=37, lon=127)) is None
    client.get_admin_boundaries.assert_not_awaited()


def test_geo_code_skips_reverse_and_retries_auth_only(provider):
    from vworld.exceptions import VworldAuthError

    request, client = provider
    feature = {"properties": {"__vworld_code": "41135", "__vworld_level": "sigg"}}
    client.get_admin_boundaries.side_effect = [VworldAuthError("auth"), {"features": [feature]}]
    assert asyncio.run(selected_boundary(request, "sigg", "41135")) == feature
    client.get_address.assert_not_awaited()
    client.get_admin_boundaries.assert_awaited_with("sigg", codes=["41135"], source="ogc")


def test_mismatch_and_timeout(provider):
    request, client = provider
    for code, level in [("41136", "sigg"), ("41135", "emd")]:
        client.get_admin_boundaries.return_value = {"features": [
            {"properties": {"__vworld_code": code, "__vworld_level": level}},
        ]}
        assert asyncio.run(selected_boundary(request, "sigg", lat=37, lon=127)) is None
    client.get_address.side_effect = TimeoutError
    assert asyncio.run(selected_boundary(request, "sigg", lat=37, lon=127)) is None


def test_viewer_guard(provider):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from kortravelweather_api.routers.region_boundary import router

    request, client = provider
    app = FastAPI()
    app.state.settings = request.app.state.settings
    app.include_router(router)
    url = "/v1/admin/region-boundary?level=emd&lat=37&lon=127"
    with TestClient(app) as http:
        assert http.get(url).status_code == 401
        headers = {"x-admin-token": "test-only"}
        assert http.get(url, headers=headers).status_code == 403
        client.get_address.assert_not_awaited()
        headers["x-kor-travel-weather-roles"] = "viewer"
        client.get_admin_boundaries.return_value = {"features": []}
        assert http.get(url, headers=headers).status_code == 200
        client.get_address.assert_awaited_once()
