"""기동 객체를 전체 가비지 수집에서 뺀다."""

from __future__ import annotations

import gc

from fastapi.testclient import TestClient
from kortravelweather_api import runtime_memory
from kortravelweather_api.app import create_app

from kortravelweather.settings import WeatherSettings


class _NoDatabase:
    def create_schema(self) -> None: ...


def test_started_app_leaves_almost_nothing_for_a_full_collection(monkeypatch):
    # 앞선 시험이 이미 뺀 객체를 되돌려 기동 직전 상태에서 시작한다.
    monkeypatch.setattr(runtime_memory, "_startup_frozen", False)
    gc.unfreeze()
    gc.set_threshold(700, 10, 10)
    app = create_app(WeatherSettings(environment="development"), _NoDatabase())
    before = len(gc.get_objects())
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        tracked = len(gc.get_objects())
    assert before > 50_000
    assert tracked < before / 10
    # 남은 객체가 적으면 전체 수집이 잦아지므로 주기를 함께 늘린다.
    assert gc.get_threshold() == (700, 10, 50)
