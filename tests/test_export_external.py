"""원천 raw를 독립 재정규화한다. 캡처 values의 자기 hash를 증거로 쓰지 않는다."""

import copy
import os
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from export_clock import install_api_clock
from test_external_providers import FakeResponse, FixtureTransport

from kortravelweather.export_artifacts import ExportArtifactError
from kortravelweather.export_external import RetrievalScopeDescriptor, normalize_external_source
from kortravelweather.export_heads import semantic_point_digest
from kortravelweather.providers import OpenMeteoProvider, OpenWeatherMapProvider, WeatherApiProvider
from kortravelweather.providers.base import ProviderError, ProviderLocation

LOCATION = ProviderLocation("export-test", 37.5, 127, {})
AT = datetime(2026, 10, 23, 8, tzinfo=UTC)

# 원천이 보내는 키 집합(형식 변경 검사 대상). 값은 비워 두어 시험이 세는 fact 수는 그대로다.
_WEATHERAPI_KEYS = {
    "feelslike_c": None, "pressure_mb": None, "wind_kph": None, "wind_degree": None,
    "precip_mm": None, "cloud": None, "vis_km": None, "uv": None, "condition": {"code": None},
    "humidity": None,
}
_WEATHERAPI_HOUR_KEYS = {"chance_of_rain": None}
_OWM_KEYS = {
    "main": {"feels_like": None, "humidity": None, "pressure": None},
    "wind": {"speed": None, "deg": None},
    "clouds": {"all": None},
    "weather": [{"id": None}],
}
_OPEN_METEO_KEYS = {
    "relative_humidity_2m": None, "apparent_temperature": None, "precipitation": None,
    "wind_speed_10m": None, "wind_direction_10m": None, "weather_code": None,
}


def _owm(row):
    """OWM 행에 빠진 키를 null로 채운다. 중첩 블록은 시험 값이 우선한다."""
    merged = {key: (dict(value) if isinstance(value, dict) else value)
              for key, value in _OWM_KEYS.items()}
    for key, value in row.items():
        merged[key] = {**merged[key], **value} if isinstance(value, dict) and isinstance(
            merged.get(key), dict) else value
    return merged


@pytest.mark.parametrize(
    "provider,payload",
    [
        (
            WeatherApiProvider,
            {
                "location": {"tz_id": "Asia/Seoul", "lat": 37.5, "lon": 127},
                "current": {
                    **_WEATHERAPI_KEYS,
                    "last_updated_epoch": AT.timestamp(), "temp_c": 20, "humidity": 50,
                },
            },
        ),
        (
            OpenWeatherMapProvider,
            _owm({"coord": {"lat": 37.5, "lon": 127}, "dt": AT.timestamp(), "main": {"temp": 20}}),
        ),
        (
            OpenMeteoProvider,
            {
                "latitude": 37.5,
                "longitude": 127,
                "current": {**_OPEN_METEO_KEYS, "time": AT.isoformat(), "temperature_2m": 20},
            },
        ),
    ],
)
def test_saved_raw_revalidation_uses_same_adapter_without_http_or_live_credential(
    provider, payload
):
    live = provider(api_key="fixture-secret", transport=FixtureTransport(FakeResponse(payload)))
    response = live.fetch(LOCATION, at=AT)

    class ForbiddenTransport:
        def request(self, *args, **kwargs):
            raise AssertionError("응답 정규화 중에는 HTTP를 호출하면 안 됩니다.")

    replay = provider(transport=ForbiddenTransport())
    raw = response.source_record["payload"]
    reconstructed = replay.normalize_response(
        LOCATION,
        dataset_key=response.dataset_key,
        payload=raw["rows"][0],
        metadata=raw["response_metadata"],
        at=response.source_record["fetched_at"],
    )
    wanted = sorted(semantic_point_digest(v.model_dump(mode="json")) for v in response.values)
    proven = sorted(semantic_point_digest(v.model_dump(mode="json")) for v in reconstructed.values)
    assert wanted == proven
    assert (
        reconstructed.source_record["source_record_key"]
        == response.source_record["source_record_key"]
    )
    forged = reconstructed.values[0].model_copy(update={"value_number": Decimal("999")})
    assert semantic_point_digest(forged.model_dump(mode="json")) not in proven
    with pytest.raises(ValueError, match="timezone"):
        replay.normalize_response(
            LOCATION,
            dataset_key=response.dataset_key,
            payload=raw["rows"][0],
            metadata=raw["response_metadata"],
            at=AT.replace(tzinfo=None),
        )


def _external_payload(provider, *, forecast, at):
    hour = at.replace(minute=0, second=0, microsecond=0)
    if provider == "weatherapi":
        current = {
            **_WEATHERAPI_KEYS,
            "last_updated_epoch": hour.timestamp(),
            "temp_c": 20,
            "humidity": 50,
            "wind_kph": 18,
        }
        result = {"location": {"tz_id": "UTC", "lat": 37.5, "lon": 127}, "current": current}
        if forecast:
            start = hour.replace(hour=0)
            result["forecast"] = {
                "forecastday": [
                    {
                        "hour": [
                            {
                                **current,
                                **_WEATHERAPI_HOUR_KEYS,
                                "time_epoch": (start + timedelta(hours=i)).timestamp(),
                                "time": (start + timedelta(hours=i)).strftime("%Y-%m-%d %H:%M"),
                            }
                            for i in range(day * 24, (day + 1) * 24)
                        ]
                    }
                    for day in range(2)
                ]
            }
        return result
    if provider == "openweathermap":
        base = _owm({"main": {"temp": 20, "humidity": 50}, "wind": {"speed": 5}})
        if forecast:
            start = hour.replace(hour=hour.hour - hour.hour % 3) + timedelta(hours=3)
            return {
                "cnt": 40,
                "city": {"coord": {"lat": 37.5, "lon": 127}},
                "list": [
                    {**base, "dt": (start + timedelta(hours=i * 3)).timestamp()} for i in range(40)
                ],
            }
        return {**base, "dt": hour.timestamp(), "coord": {"lat": 37.5, "lon": 127}}
    result = {"latitude": 37.5, "longitude": 127}
    if forecast:
        start = hour.replace(hour=0)
        result["hourly"] = {
            "time": [(start + timedelta(hours=i)).isoformat() for i in range(168)],
            "temperature_2m": [20] * 168,
            "relative_humidity_2m": [50] * 168,
            "apparent_temperature": [19] * 168,
            "precipitation_probability": [0] * 168,
            "precipitation": [0] * 168,
            "wind_speed_10m": [18] * 168,
            "wind_direction_10m": [180] * 168,
            "weather_code": [0] * 168,
        }
    else:
        result["current"] = {
            **_OPEN_METEO_KEYS,
            "time": hour.isoformat(),
            "temperature_2m": 20,
            "relative_humidity_2m": 50,
            "wind_speed_10m": 18,
        }
    return result


@pytest.mark.parametrize("provider", ["open_meteo", "weatherapi", "openweathermap"])
@pytest.mark.parametrize("forecast", [False, True])
def test_external_source_contract_rechecks_raw_location_times_lengths_and_core(provider, forecast):
    from kortravelweather.export_artifacts import ExportArtifactError
    from kortravelweather.export_external import (
        ADAPTERS,
        RetrievalScopeDescriptor,
        normalize_external_source,
    )

    now = datetime.now(UTC)
    dataset = f"{provider}_{'forecast' if forecast else 'current'}"
    descriptor = RetrievalScopeDescriptor(
        provider=provider,
        dataset_key=dataset,
        entity_id=LOCATION.location_id,
        forecast_style="short" if forecast else "observed",
        location_ids=(LOCATION.location_id,),
        latitude=37.5,
        longitude=127,
        normalizer_revision=f"{provider}-v1",
    )
    response = ADAPTERS[provider](
        api_key="fixture",
        transport=FixtureTransport(
            FakeResponse(_external_payload(provider, forecast=forecast, at=now))
        ),
    ).fetch(LOCATION, dataset_key=dataset, at=now)
    values = normalize_external_source(descriptor, response.source_record)
    assert values and all(v.provider == provider for v in values)
    wrong = descriptor.model_copy(update={"latitude": 38.5})
    with pytest.raises(ExportArtifactError):
        normalize_external_source(wrong, response.source_record)
    broken = copy.deepcopy(response.source_record)
    if forecast:
        raw = broken["payload"]["rows"][0]
        if provider == "open_meteo":
            raw["hourly"]["temperature_2m"].pop()
        elif provider == "weatherapi":
            raw["forecast"]["forecastday"][0]["hour"].pop()
        else:
            raw["list"].pop()
    else:
        broken["fetched_at"] = now + timedelta(days=1)
    with pytest.raises(ExportArtifactError):
        normalize_external_source(descriptor, broken)


@pytest.fixture
def external_repository():
    from kortravelweather.repository import WeatherRepository

    repo = WeatherRepository(os.environ["KOR_TRAVEL_WEATHER_TEST_DATABASE_URL"])
    repo.create_schema()
    yield repo
    repo.engine.dispose()


@pytest.mark.parametrize("provider", ["open_meteo", "weatherapi", "openweathermap"])
@pytest.mark.parametrize("forecast", [False, True])
def test_actual_external_capture_native_success_promotes_without_changing_fact_identity(
    external_repository, tmp_path, provider, forecast
):
    from sqlalchemy import select

    from kortravelweather.export_external import ADAPTERS
    from kortravelweather.export_external_collector import ExternalExportCollector
    from kortravelweather.models import WeatherLocation

    repo = external_repository
    location = ProviderLocation("ext-" + uuid.uuid4().hex, 37.5, 127, {})
    repo.create_location(
        WeatherLocation(
            location_id=location.location_id,
            name="외부 검증",
            latitude=37.5,
            longitude=127,
        )
    )
    dataset = f"{provider}_{'forecast' if forecast else 'current'}"
    run = repo.start_sync_run(provider=provider, dataset_key=dataset)
    collector = ExternalExportCollector(repo, run_id=run.run_id, artifact_root=tmp_path)
    prepared = collector.prepare(location=location, provider=provider, dataset_key=dataset)
    assert prepared is not None
    now = datetime.now(UTC)
    response = ADAPTERS[provider](
        api_key="fixture",
        transport=FixtureTransport(
            FakeResponse(_external_payload(provider, forecast=forecast, at=now))
        ),
    ).fetch(location, dataset_key=dataset, at=now)
    record = {**response.source_record, "run_id": run.run_id}
    assert collector.ingest(prepared, record=record, values=response.values) == len(response.values)
    repo.finish_sync_run(run.run_id, status="success")
    assert collector.heads.promote(prepared.identity, collector.artifacts) == "PUBLISHED"
    with repo.engine.connect() as c:
        head = (
            c.execute(
                select(collector.heads.heads).where(
                    collector.heads.heads.c.namespace == prepared.descriptor.namespace
                )
            )
            .mappings()
            .one()
        )
        assert head["data_revision_at"] == record["fetched_at"]
        assert head["source_collected_at"] == record["fetched_at"]


def test_actual_external_job_declares_whole_selection_before_http_and_publishes_each_source(
    external_repository, tmp_path, monkeypatch
):
    from kortravelweather_dagster.external_weather import run_external_weather_sync
    from sqlalchemy import select

    from kortravelweather.export_database_artifacts import DatabaseExportArtifactStore
    from kortravelweather.export_external_cohorts import external_cohort_table
    from kortravelweather.export_heads import ExportHeads
    from kortravelweather.export_receipts import ExportAttempt
    from kortravelweather.models import WeatherLocation

    repo = external_repository
    locations = [ProviderLocation("job-" + uuid.uuid4().hex, 37.5, 127, {}) for _ in range(2)]
    for target in locations:
        repo.create_location(
            WeatherLocation(
                location_id=target.location_id,
                name="실제 외부 job",
                latitude=37.5,
                longitude=127,
            )
        )
    table = external_cohort_table(ExportHeads(repo).metadata)

    class CohortCheckedTransport(FixtureTransport):
        def request(self, *args, **kwargs):
            with repo.engine.connect() as c:
                row = c.execute(
                    select(table.c.targets).where(
                        table.c.provider == "open_meteo",
                        table.c.dataset_key == "open_meteo_current",
                    )
                ).scalar_one()
            assert {v["location_id"] for v in row} == {v.location_id for v in locations}
            return super().request(*args, **kwargs)

    transport = CohortCheckedTransport(
        *[
            FakeResponse(_external_payload("open_meteo", forecast=False, at=datetime.now(UTC)))
            for _ in locations
        ]
    )
    result = run_external_weather_sync(
        repository=repo,
        provider=OpenMeteoProvider(transport=transport),
        targets=locations,
        dataset_key="open_meteo_current",
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "success" and result["requests_fetched"] == 2
    heads = ExportHeads(repo)
    with repo.engine.connect() as c:
        attempts = list(
            c.execute(
                select(
                    heads.lifecycle.attempts.c.attempt_id, heads.lifecycle.attempts.c.owner_id
                ).where(heads.lifecycle.attempts.c.run_id == result["run_id"])
            )
        )
    assert len(attempts) == 2
    assert all(
        heads.promote(ExportAttempt(*a), DatabaseExportArtifactStore(repo)) == "PUBLISHED"
        for a in attempts
    )

    from fastapi.testclient import TestClient
    from kortravelweather_api.app import create_app

    from kortravelweather.settings import WeatherSettings

    client = TestClient(
        create_app(
            WeatherSettings(
                environment="development",
                admin_token="external-current",
                enabled_providers=["open_meteo", "python-khoa-api"],
                service_exports_enabled=True,
                service_export_artifact_root=tmp_path,
            ),
            repo,
        )
    )
    clock = install_api_clock(monkeypatch, client)
    url, headers = "/v1/service/exports/current", {"x-admin-token": "external-current"}
    assert client.get(url).status_code == 401
    healthy = client.get(url, headers=headers)
    assert healthy.status_code == 200, healthy.text
    assert healthy.json()["meta"]["source_status"] == "ok", healthy.text
    assert len(healthy.json()["items"]) == 6
    assert {v["provider"] for v in healthy.json()["items"]} == {"open_meteo"}
    assert healthy.headers["content-encoding"] == "gzip"
    assert (
        client.get(url, headers={**headers, "if-none-match": healthy.headers["etag"]}).status_code
        == 304
    )
    first = client.get(url, params={"limit": 1}, headers=headers).json()
    items, cursor = list(first["items"]), first["meta"]["next_cursor"]
    while cursor:
        page = client.get(url, params={"limit": 1, "cursor": cursor}, headers=headers)
        assert page.status_code == 200
        items.extend(page.json()["items"])
        cursor = page.json()["meta"]["next_cursor"]
    assert len(items) == 6 and len({(v["location_id"], v["metric_key"]) for v in items}) == 6
    assert (
        client.get(
            url,
            params={"provider": "weatherapi", "limit": 1, "cursor": first["meta"]["next_cursor"]},
            headers=headers,
        ).status_code
        == 422
    )
    with pytest.raises(ProviderError):
        run_external_weather_sync(
            repository=repo,
            provider=OpenMeteoProvider(transport=FixtureTransport(FakeResponse({}))),
            targets=locations,
            dataset_key="open_meteo_current",
            export_artifact_root=tmp_path,
        )
    assert client.get(url, headers={
        **headers, "if-none-match": healthy.headers["etag"],
    }).status_code == 304
    clock[0] += 60
    stale = client.get(url, headers={**headers, "if-none-match": healthy.headers["etag"]})
    assert stale.status_code == 200 and stale.json()["meta"]["source_status"] == "stale"
    assert stale.json()["items"] == healthy.json()["items"]
    continued = client.get(
        url, params={"limit": 1, "cursor": first["meta"]["next_cursor"]}, headers=headers
    )
    assert continued.status_code == 200 and continued.json()["meta"]["source_status"] == "stale"


def test_external_forecast_actual_job_groups_and_publication_delta_preserve_known_at(
    external_repository, tmp_path
):
    from fastapi.testclient import TestClient
    from kortravelweather_api.app import create_app
    from kortravelweather_dagster.external_weather import run_external_weather_sync
    from sqlalchemy import select

    from kortravelweather.export_database_artifacts import DatabaseExportArtifactStore
    from kortravelweather.export_heads import ExportHeads
    from kortravelweather.export_receipts import ExportAttempt
    from kortravelweather.models import WeatherLocation
    from kortravelweather.settings import WeatherSettings

    repo = external_repository
    locations = [ProviderLocation("forecast-" + uuid.uuid4().hex, 37.5, 127, {}) for _ in range(2)]
    for target in locations:
        repo.create_location(
            WeatherLocation(
                location_id=target.location_id,
                name="외부 예보",
                latitude=37.5,
                longitude=127,
            )
        )

    def collect():
        result = run_external_weather_sync(
            repository=repo,
            provider=OpenMeteoProvider(
                transport=FixtureTransport(
                    *[
                        FakeResponse(
                            _external_payload("open_meteo", forecast=True, at=datetime.now(UTC))
                        )
                        for _ in locations
                    ]
                )
            ),
            targets=locations,
            dataset_key="open_meteo_forecast",
            export_artifact_root=tmp_path,
        )
        heads = ExportHeads(repo)
        with repo.engine.connect() as c:
            attempts = list(
                c.execute(
                    select(
                        heads.lifecycle.attempts.c.attempt_id, heads.lifecycle.attempts.c.owner_id
                    ).where(heads.lifecycle.attempts.c.run_id == result["run_id"])
                )
            )
        assert all(
            heads.promote(ExportAttempt(*a), DatabaseExportArtifactStore(repo)) == "PUBLISHED"
            for a in attempts
        )

    collect()
    client = TestClient(
        create_app(
            WeatherSettings(
                environment="development",
                admin_token="external-forecast",
                enabled_providers=["open_meteo", "python-kma-api"],
                service_exports_enabled=True,
                service_export_artifact_root=tmp_path,
            ),
            repo,
        )
    )
    url, headers = "/v1/service/exports/forecasts", {"x-admin-token": "external-forecast"}
    params = {"style": "external", "limit": 1}
    first = client.get(url, params=params, headers=headers)
    assert first.status_code == 200 and first.json()["meta"]["source_status"] == "ok", first.text
    assert (
        client.get(
            url, params=params, headers={**headers, "if-none-match": first.headers["etag"]}
        ).status_code
        == 304
    )
    items, page = [], first.json()
    while True:
        items.extend(page["items"])
        if not page["meta"]["has_more"]:
            break
        page = client.get(
            url, params={**params, "cursor": page["meta"]["next_cursor"]}, headers=headers
        ).json()
    assert len(items) == 2 and all(item["forecast_style"] == "external" for item in items)
    assert all(
        len(values) == len(item["target_at"])
        for item in items
        for values in item["metrics"].values()
    )
    assert all(
        datetime.fromisoformat(at) > datetime.now(UTC) for item in items for at in item["target_at"]
    )
    watermark = page["meta"]["next_since"]
    empty = client.get(url, params={**params, "since": watermark}, headers=headers)
    assert empty.status_code == 200 and empty.json()["items"] == []
    collect()
    changed = client.get(url, params={"style": "external", "since": watermark}, headers=headers)
    assert changed.status_code == 200 and len(changed.json()["items"]) == 2
    assert {item["location_id"]: item["known_at"] for item in items} == {
        item["location_id"]: item["known_at"] for item in changed.json()["items"]
    }
    assert changed.json()["meta"]["next_since"] > watermark


@pytest.mark.parametrize("forecast", [False, True])
@pytest.mark.parametrize("failure_phase", ["prepare", "cohort"])
def test_latest_cohort_prepare_before_claim_failure_cannot_hide_behind_old_owner(
    external_repository, tmp_path, monkeypatch, forecast, failure_phase
):
    from fastapi.testclient import TestClient
    from kortravelweather_api.app import create_app
    from kortravelweather_dagster.external_weather import run_external_weather_sync
    from sqlalchemy import select

    from kortravelweather.export_database_artifacts import DatabaseExportArtifactStore
    from kortravelweather.export_heads import ExportHeads
    from kortravelweather.export_receipts import ExportAttempt
    from kortravelweather.models import WeatherLocation
    from kortravelweather.settings import WeatherSettings

    repo = external_repository
    targets = [
        ProviderLocation("prepare-fail-" + uuid.uuid4().hex, 37.5, 127, {}) for _ in range(2)
    ]
    for target in targets:
        repo.create_location(WeatherLocation(
            location_id=target.location_id, name="prepare 이전 실패", latitude=37.5, longitude=127,
        ))
    dataset = f"open_meteo_{'forecast' if forecast else 'current'}"
    result = run_external_weather_sync(
        repository=repo,
        provider=OpenMeteoProvider(transport=FixtureTransport(*[FakeResponse(
            _external_payload("open_meteo", forecast=forecast, at=datetime.now(UTC))
        ) for _ in targets])),
        targets=targets, dataset_key=dataset, export_artifact_root=tmp_path,
    )
    heads = ExportHeads(repo)
    with repo.engine.connect() as c:
        attempts = c.execute(select(
            heads.lifecycle.attempts.c.attempt_id, heads.lifecycle.attempts.c.owner_id,
        ).where(heads.lifecycle.attempts.c.run_id == result["run_id"])).all()
    assert len(attempts) == 2
    assert all(
        heads.promote(ExportAttempt(*attempt), DatabaseExportArtifactStore(repo)) == "PUBLISHED"
        for attempt in attempts
    )
    client = TestClient(create_app(WeatherSettings(
        environment="development", admin_token="cohort-failure", enabled_providers=["open_meteo"],
        service_exports_enabled=True, service_export_artifact_root=tmp_path,
    ), repo))
    clock = install_api_clock(monkeypatch, client)
    url = "/v1/service/exports/forecasts" if forecast else "/v1/service/exports/current"
    params = {"style": "external", "limit": 1} if forecast else {"limit": 1}
    headers = {"x-admin-token": "cohort-failure"}
    healthy = client.get(url, params=params, headers=headers)
    assert healthy.status_code == 200, healthy.text
    assert healthy.json()["meta"]["source_status"] == "ok", healthy.text
    # 이 기능을 요청하지 않은 기존 native 실행은 opt-in roster를 덮지 않는다.
    legacy = repo.start_sync_run(provider="open_meteo", dataset_key=dataset)
    repo.finish_sync_run(legacy.run_id, status="success")
    assert client.get(url, params=params, headers={
        **headers, "if-none-match": healthy.headers["etag"],
    }).status_code == 304
    old_attempt_ids = set(a.attempt_id for a in attempts)

    def fail_before_claim(*_args, **_kwargs):
        raise TimeoutError("bounded attempt prepare lock timeout")

    if failure_phase == "prepare":
        # 준비는 생성·claim·declare 한 transaction(ExportHeads.begin_declared)이고, 그 실패 뒤
        # 사유를 남기는 attempt 생성(begin_export_attempt)도 실패하는 경계다.
        monkeypatch.setattr(ExportHeads, "begin_declared", fail_before_claim)
        monkeypatch.setattr(repo, "begin_export_attempt", fail_before_claim)
    else:
        from kortravelweather import export_external_cohorts

        monkeypatch.setattr(export_external_cohorts, "declare_external_cohort", fail_before_claim)
    with pytest.raises(ProviderError):
        run_external_weather_sync(
            repository=repo,
            provider=OpenMeteoProvider(transport=FixtureTransport(FakeResponse({}))),
            targets=targets, dataset_key=dataset, export_artifact_root=tmp_path,
        )
    with repo.engine.connect() as c:
        owners = c.scalars(select(heads.lifecycle.owners.c.active_attempt_id).where(
            heads.lifecycle.owners.c.active_attempt_id.in_(old_attempt_ids)
        )).all()
        assert set(owners) == old_attempt_ids  # 새 owner/attempt 없이 실패한 경계
    if not forecast:
        assert client.get(url, params=params, headers={
            **headers, "if-none-match": healthy.headers["etag"],
        }).status_code == 304
        clock[0] += 60
    stale = client.get(url, params=params, headers={
        **headers, "if-none-match": healthy.headers["etag"],
    })
    assert stale.status_code == 200 and stale.json()["meta"]["source_status"] == "stale"
    assert stale.json()["items"] == healthy.json()["items"]
    cursor = healthy.json()["meta"]["next_cursor"]
    assert cursor
    continued = client.get(url, params={**params, "cursor": cursor}, headers=headers)
    assert continued.status_code == 200
    assert continued.json()["meta"]["source_status"] == "stale"


def test_latest_native_cohort_fence_uses_selective_partial_index(external_repository):
    from sqlalchemy import select
    from sqlalchemy.dialects import postgresql

    from kortravelweather.export_heads import ExportHeads

    repo = external_repository
    runs = ExportHeads(repo).metadata.tables["weather_sync_runs"]
    provider = "index-" + uuid.uuid4().hex
    now = datetime.now(UTC)
    with repo.engine.begin() as c:
        c.execute(runs.insert(), [
            {"run_id": "index-" + uuid.uuid4().hex, "provider": provider,
             "dataset_key": "history", "status": "success", "started_at": now,
             "export_cohort_required": False}
            for _ in range(5000)
        ])
        key = "index-" + uuid.uuid4().hex
        c.execute(runs.insert().values(
            run_id=key, provider=provider, dataset_key="current", status="failed",
            started_at=now, export_cohort_required=True,
        ))
        c.exec_driver_sql("ANALYZE weather_sync_runs")
        query = select(runs.c.run_id).where(
            runs.c.provider == provider, runs.c.dataset_key == "current",
            runs.c.export_cohort_required.is_(True),
        ).order_by(runs.c.started_at.desc(), runs.c.run_id.desc()).limit(1)
        statement = str(query.compile(
            dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
        ))
        plan = "\n".join(c.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS) " + statement).scalars())
        assert "ix_weather_sync_runs_export_cohort" in plan
        assert "Seq Scan" not in plan and c.scalar(query) == key


@pytest.mark.parametrize("humidity,kept", [(100, 100), (101, 100), (102.0, 100), (105, 100)])
def test_openweathermap_supersaturation_is_kept_as_full_humidity(humidity, kept):
    """영하의 예보에 섞여 오는 101~102% 하나 때문에 그 위치의 예보 전체를 버리지 않는다."""
    values = normalize_external_source(*_owm_forecast(humidity))
    found = [v.value_number for v in values if v.metric_key == "HUMIDITY"]
    assert len(found) == 40 and found[3] == kept and set(found) == {50, kept}


@pytest.mark.parametrize("humidity", [-1, 106, 1000, None])
def test_openweathermap_impossible_humidity_is_still_refused(humidity):
    with pytest.raises(ExportArtifactError, match="정상값이 누락"):
        normalize_external_source(*_owm_forecast(humidity))


def _owm_forecast(humidity):
    now = datetime.now(UTC)
    payload = _external_payload("openweathermap", forecast=True, at=now)
    row = payload["list"][3]
    payload["list"][3] = {**row, "main": {**row["main"], "humidity": humidity}}
    response = OpenWeatherMapProvider(
        api_key="fixture", transport=FixtureTransport(FakeResponse(payload)),
    ).fetch(LOCATION, dataset_key="openweathermap_forecast", at=now)
    return RetrievalScopeDescriptor(
        provider="openweathermap", dataset_key="openweathermap_forecast", forecast_style="short",
        entity_id=LOCATION.location_id, location_ids=(LOCATION.location_id,),
        latitude=37.5, longitude=127, normalizer_revision="openweathermap-v1",
    ), response.source_record
