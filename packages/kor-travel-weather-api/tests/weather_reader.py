"""기존 조회 회귀도 실 서비스 인증을 통과시킨다. 인증 경계 시험은 TestClient를 직접 쓴다."""

from fastapi.testclient import TestClient
from kortravelweather_api.auth import SERVICE_READ_TOKEN_HEADER
from pydantic import SecretStr

READER = "fixture-weather-reader"
READ_HEADERS = {SERVICE_READ_TOKEN_HEADER: READER}


def reader_client(app, **kwargs) -> TestClient:
    settings = app.state.settings
    assert not settings.service_read_key().configured
    app.state.settings = settings.model_copy(update={"service_read_token": SecretStr(READER)})
    client = TestClient(app, **kwargs)

    def authenticate_read(request):
        if request.url.path.startswith("/v1/weather/"):
            request.headers.update(READ_HEADERS)

    client.event_hooks["request"].append(authenticate_read)
    return client
