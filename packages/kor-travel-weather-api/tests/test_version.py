"""``/version``의 앱 공통 이름 ``commit``과 전부터 쓰던 ``git_commit``은 같은 값이다."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from kortravelweather_api.app import create_app

from kortravelweather.settings import WeatherSettings


@pytest.mark.parametrize("commit", ["0123456789abcdef0123456789abcdef01234567", None])
def test_version_names_the_built_commit(repository, monkeypatch, commit) -> None:
    monkeypatch.delenv("KOR_TRAVEL_WEATHER_GIT_COMMIT", raising=False)
    if commit:
        monkeypatch.setenv("KOR_TRAVEL_WEATHER_GIT_COMMIT", commit)
    app = create_app(WeatherSettings(environment="development"), repository)
    body = TestClient(app).get("/version").json()
    assert body["commit"] == body["git_commit"] == commit
    assert body["service"] == "kor-travel-weather" and body["version"]
