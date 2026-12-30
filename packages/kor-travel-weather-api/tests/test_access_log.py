"""접근 로그에 위치, 검색어, 키 값이 남지 않는지 본다."""

import logging
import os
import socket
import subprocess
import sys
import time

import httpx
import pytest
from kortravelcommon.web.access_log import REDACTED_LOGGERS, SecretQueryLogFilter
from kortravelweather_api.access_log import REDACTOR
from kortravelweather_api.app import create_app
from sqlalchemy import create_engine
from weather_reader import READ_HEADERS, READER
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

SECRET = "zQ4vN8pLw2RtY6uK0sHd3FgJ7mXc5BaE"
PLACE = ("37.566535", "126.977969")


@pytest.mark.parametrize("name", [
    "lat", "lon", "lng", "latitude", "longitude", "x", "y", "bbox", "q", "query", "search",
    "min_lon", "min_lat", "max_lon", "max_lat",
    "key", "token", "api_key", "apikey", "serviceKey", "service_token", "access_token",
    "LAT", "Longitude", "KEY", "Token", "l%61t", "%6Con", "to%6Ben", "%6B%65%79",
])
@pytest.mark.parametrize("separator", ["&", ";"])
def test_private_values_are_masked(name, separator):
    text = f"/v1/weather/nearby?limit=5{separator}{name}={SECRET}{separator}kind=grid"
    masked = REDACTOR.redact_text(text)
    assert SECRET not in masked
    assert masked.startswith(f"/v1/weather/nearby?limit=5{separator}{name}=")


@pytest.mark.parametrize("text", [
    "/v1/weather/nearby?radius_km=5&limit=3",
    "/v1/weather/markers?view=compact&provider=python-kma-api&location_id=kma-grid-60-127",
    "/v1/service/weather/resolve?radius_m=3000",
    "/v1/weather/locations/x/forecast?dataset_key=kma_short_forecast&metric_key=TMP",
    "/v1/ops/dagster/runs?job_key=kma_short_job&page_size=20",
    "/readyz",
])
def test_values_used_for_diagnosis_stay(text):
    assert REDACTOR.redact_text(text) == text


def test_the_app_installs_one_filter_per_logger(repository):
    for _ in range(2):
        create_app(repository=repository)
    for name in REDACTED_LOGGERS:
        filters = logging.getLogger(name).filters
        assert sum(isinstance(item, SecretQueryLogFilter) for item in filters) == 1, name


def _free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_the_shipped_server_writes_no_private_value(tmp_path, weather_test_database_url):
    """운영과 같은 ``uvicorn kortravelweather_api.app:app``을 띄워 출력 전체를 본다."""
    port, output = _free_port(), tmp_path / "uvicorn.log"
    environment = os.environ | {
        "KOR_TRAVEL_WEATHER_ENV": "development",
        "KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN": READER,
        "KOR_TRAVEL_WEATHER_DATABASE_URL": weather_test_database_url,
        "PYTHONUNBUFFERED": "1",
        # pytest가 더한 경로는 하위 프로세스로 넘어가지 않는다.
        "PYTHONPATH": os.pathsep.join(filter(None, sys.path)),
    }
    lat, lon = PLACE
    with output.open("wb") as stream:
        process = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "kortravelweather_api.app:app",
             "--host", "127.0.0.1", "--port", str(port), "--ws", "websockets"],
            stdout=stream, stderr=subprocess.STDOUT, env=environment,
        )
        try:
            with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30) as client:
                deadline = time.monotonic() + 60
                while True:
                    try:
                        client.get("/healthz")
                        break
                    except httpx.TransportError:
                        assert process.poll() is None and time.monotonic() < deadline, (
                            output.read_text(encoding="utf-8")[-3000:]
                        )
                        time.sleep(0.2)
                found = client.get(f"/v1/weather/nearby?lat={lat}&lon={lon}&key={SECRET}&limit=3")
                assert found.status_code == 401
                for query in (
                    f"LAT={lat}&LON={lon}&TOKEN={SECRET}",
                    f"l%61t={lat}&%6Con={lon}&to%6Ben={SECRET}",
                    f"lat={lat};lon={lon};token={SECRET}",
                    f"min_lon={lon}&min_lat={lat}&max_lon={lon}&max_lat={lat}",
                    f"bbox={lon},{lat},127.1,37.6&serviceKey={SECRET}&x={lon}&y={lat}&q={SECRET}",
                ):
                    client.get(f"/v1/weather/nearby?{query}")
                client.get(f"/v1/weather/locations?search={SECRET}")
                # DB 오류의 traceback에도 조회 값이 없어야 한다.
                engine = create_engine(weather_test_database_url)
                try:
                    with engine.begin() as connection:
                        connection.exec_driver_sql(
                            "ALTER TABLE weather_locations RENAME TO weather_locations_away"
                        )
                    try:
                        for query in (f"nearby?lat={lat}&lon={lon}", f"locations?search={SECRET}"):
                            # 처리하지 못한 오류 뒤에는 uvicorn이 연결을 닫으므로 새 연결로 부른다.
                            failed = httpx.get(
                                f"http://127.0.0.1:{port}/v1/weather/{query}",
                                headers=READ_HEADERS, timeout=30
                            )
                            assert failed.status_code == 500
                    finally:
                        with engine.begin() as connection:
                            connection.exec_driver_sql(
                                "ALTER TABLE weather_locations_away RENAME TO weather_locations"
                            )
                finally:
                    engine.dispose()
            with pytest.raises((WebSocketException, OSError)), connect(
                f"ws://127.0.0.1:{port}/v1/ops/none?token={SECRET}&lat={lat}", open_timeout=10
            ):
                pass
        finally:
            process.terminate()
            try:
                process.wait(20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(10)
    text = output.read_text(encoding="utf-8")
    assert "/v1/weather/nearby?lat=[REDACTED]&lon=[REDACTED]&key=[REDACTED]&limit=3 " in text
    assert text.count("Traceback") >= 2 and "UndefinedTable" in text
    assert text.count("/v1/weather/nearby?") == 7 and "/v1/ops/none?" in text
    for value in (SECRET, *PLACE, "127.1,37.6"):
        assert value not in text
