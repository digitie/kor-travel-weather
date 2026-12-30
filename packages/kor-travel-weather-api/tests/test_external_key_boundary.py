"""외부에 나눠 줄 공개 API 키를 어디에 넣어도 관리·운영·서버 전용 경로에 들어갈 수 없다."""

from __future__ import annotations

from fastapi.testclient import TestClient
from kortravelcommon.public_api_keys import generate_public_api_key
from kortravelcommon.testing.api_callers import assert_external_key_stays_outside
from kortravelweather_api.app import create_app

from kortravelweather.settings import WeatherSettings

#: 공개 조회의 인증은 test_public_api_keys에서 별도로 검사한다.
PUBLIC = (
    "/v1/weather/", "/health", "/ready", "/readyz", "/version", "/docs", "/redoc", "/openapi.json",
)


def test_public_api_key_never_opens_an_internal_route(repository) -> None:
    settings = WeatherSettings(
        environment="development",
        database_url=repository.engine.url.render_as_string(hide_password=False),
        admin_token="admin-0123456789-abcdefghij-token",
        service_read_token="reader-0123456789-abcdefghij-token",
        metrics_token="metrics-0123456789-abcdefghij-token",
        # 꺼 두면 모두에게 404라서 권한 확인을 볼 수 없다. 켜고 본다.
        ops_live_allowed_origins=("https://weather.test",),
        ops_live_ticket_secret="ticket-0123456789-abcdefghij-token",
    )
    app = create_app(settings, repository)
    calls = assert_external_key_stays_outside(
        TestClient(app, raise_server_exceptions=False), app, generate_public_api_key(),
        public=lambda _method, path: path.startswith(PUBLIC),
        carriers=[
            "X-Admin-Token", "X-Kor-Travel-Weather-Admin-Proxy-Secret",
            "X-Kor-Travel-Weather-Actor", "X-Kor-Travel-Weather-Service-Token", "X-Metrics-Token",
            "X-Weather-Admin-Actor", "X-Kor-Travel-Weather-Roles", "X-Api-Key", "X-KTW-API-Key",
        ],
        queries=["key", "ticket"],
        checks_inside=lambda _method, path: path == "/metrics",
    )
    assert calls > 100
