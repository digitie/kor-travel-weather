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
