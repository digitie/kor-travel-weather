"""인증 이벤트와 설정 API의 기존 입력·응답 경계를 유지한다."""

import pytest
from kortravelcommon.settings import AuthEventOutcome, AuthEventType
from kortravelweather_api.routers.admin_settings import AuthEventCreate, AuthEventRecord
from pydantic import ValidationError


def test_auth_event_contract() -> None:
    for model in (AuthEventRecord, AuthEventCreate):
        assert model.model_fields["type"].annotation == AuthEventType
        assert model.model_fields["outcome"].annotation == AuthEventOutcome
    assert AuthEventCreate(type="logout", outcome="failure").client is None
    for bad in ({"outcome": "denied"}, {"type": "refresh"}, {"password": "x"}):
        with pytest.raises(ValidationError):
            AuthEventCreate.model_validate({"type": "login", "outcome": "success", **bad})


def test_weather_id_and_input_limits() -> None:
    assert AuthEventRecord.model_json_schema()["properties"]["id"]["type"] == "integer"
    with pytest.raises(ValidationError):
        AuthEventCreate(type="login", outcome="failure", reason="not allowed")
    with pytest.raises(ValidationError):
        AuthEventCreate(type="login", outcome="success", username="a" * 65)


def test_log_order_for_thresholds() -> None:
    from kortravelweather_api import ops_observations, ops_views

    assert ops_observations._LOG_LEVELS == ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    assert tuple(ops_observations._LOG_LEVELS) == ops_views.LOG_LEVELS
