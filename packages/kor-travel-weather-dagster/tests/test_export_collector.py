from __future__ import annotations

import os
from types import SimpleNamespace

import httpx
import pytest
from kma import KmaClient
from kortravelweather_dagster.kma_weather import (
    KMA_ULTRA_SHORT_NOWCAST,
    WeatherTarget,
    run_weather_sync,
)
from sqlalchemy import func, select, text

from kortravelweather.export_collector import dagster_status_lookup, publish_pending_exports
from kortravelweather.export_heads import ExportHeads
from kortravelweather.models import WeatherLocation
from kortravelweather.repository import WeatherRepository


@pytest.fixture
def repository():
    repository = WeatherRepository(os.environ["KOR_TRAVEL_WEATHER_TEST_DATABASE_URL"])
    repository.create_schema()

    def clean():
        with repository.engine.begin() as connection:
            connection.execute(
                text(
                    "TRUNCATE weather_export_artifacts, weather_export_scope_plans, "
                    "weather_export_heads, "
                    "weather_export_generations, weather_export_generation_chunks, "
                    "weather_export_pending_refs, "
                    "weather_export_attempts, weather_locations, weather_sync_runs "
                    "RESTART IDENTITY CASCADE"
                )
            )

    clean()
    yield repository
    clean()
    repository.engine.dispose()


def _targets():
    return [
        WeatherTarget(
            WeatherLocation(location_id=key, name=key, latitude=37.5, longitude=127, nx=nx, ny=127)
        )
        for key, nx in [("one", 60), ("two", 60), ("three", 61)]
    ]


def _client(*, one_metric=False, bad_reh=None, when=None):
    def respond(request):
        q = request.url.params
        metrics = (
            [("T1H", "18.4")]
            if one_metric
            else [
                ("T1H", "18.4"),
                ("RN1", "0"),
                ("UUU", "0"),
                ("VVV", "0"),
                ("REH", bad_reh if bad_reh and q["nx"] == "61" else "50"),
                ("PTY", "0"),
                ("VEC", "120"),
                ("WSD", "1"),
            ]
        )
        rows = [
            dict(
                baseDate=q["base_date"],
                baseTime=q["base_time"],
                nx=int(q["nx"]),
                ny=int(q["ny"]),
                category=k,
                obsrValue=v,
            )
            for k, v in metrics
        ]
        return httpx.Response(
            200,
            json={
                "response": {
                    "header": {"resultCode": "00", "resultMsg": "NORMAL_SERVICE"},
                    "body": {
                        "pageNo": 1,
                        "numOfRows": 1000,
                        "totalCount": len(rows),
                        "items": {"item": rows},
                    },
                }
            },
        )

    class Client(KmaClient):
        async def now(self, **kwargs):
            return await super().now(**{**kwargs, "when": when})

    return Client(
        "private-key", session=httpx.AsyncClient(transport=httpx.MockTransport(respond)), retries=0
    )


def _run(repository, tmp_path, *, enabled=True):
    client = _client()
    return run_weather_sync(
        repository=repository,
        client=client,
        targets=_targets(),
        base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}),
        export_artifact_root=tmp_path if enabled else None,
    )


def _counts(repository):
    heads = ExportHeads(repository)
    with repository.engine.connect() as connection:
        return tuple(
            connection.scalar(select(func.count()).select_from(table))
            for table in [heads.lifecycle.attempts, heads.heads, heads.generations]
        )


def _assert_only_healthy_grid_published(repository, tmp_path, result, approved, rejection):
    assert result["status"] == "partial"
    assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 1}
    assert _counts(repository) == (2, 1, 1)
    with repository.engine.connect() as connection:
        assert connection.scalars(text(
            "SELECT location_id FROM weather_export_approved_locations ORDER BY location_id"
        )).all() == approved
        attempts = connection.execute(text(
            "SELECT status, error_code, published_at IS NOT NULL "
            "FROM weather_export_attempts WHERE run_id = :run_id ORDER BY status"
        ), {"run_id": result["run_id"]}).all()
    assert attempts == [("failed", rejection, False), ("sealed", None, True)]


@pytest.mark.parametrize("bad_reh", ["105", "-998"])
def test_invalid_nowcast_keeps_previous_approval_until_same_base_is_complete(
    repository, tmp_path, bad_reh,
):
    from datetime import UTC, datetime, timedelta

    clock = datetime.now(UTC) - timedelta(minutes=15)

    def collect(targets, when, reh=None):
        return run_weather_sync(
            repository=repository, client=_client(bad_reh=reh, when=when), targets=targets,
            base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}), export_artifact_root=tmp_path,
        )

    def approvals():
        with repository.engine.connect() as c:
            return dict(c.execute(text(
                "SELECT location_id, generation_id FROM weather_export_approved_locations"
            )).all())

    targets = _targets()
    collect(targets[2:], clock - timedelta(hours=1))
    assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 1}
    previous = approvals()["three"]
    partial = collect(targets, clock, bad_reh)
    assert partial["values_loaded"] == 23 and partial["values_skipped"] == 1
    assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 1}
    current = approvals()
    assert current["three"] == previous
    assert current["one"] == current["two"] != previous
    with repository.engine.connect() as c:
        assert c.scalar(text(
            "SELECT error_code FROM weather_export_attempts "
            "WHERE run_id=:run_id AND status='failed'"
        ), {"run_id": partial["run_id"]}) == "SOURCE_PROOF_FAILED:proof"
    # 같은 발표 회차의 정상 응답은 불완전한 7개 값과 충돌하지 않아야 한다.
    collect(targets[2:], clock)
    assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 1}
    assert approvals()["three"] != previous


def test_partial_provider_outage_preserves_previous_heads_and_raw_successes(repository, tmp_path):
    from kma.exceptions import KmaError
    from test_kma_grid_publish import _Client

    _run(repository, tmp_path)
    assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 2}
    heads = ExportHeads(repository)
    with repository.engine.connect() as connection:
        previous = list(connection.execute(select(heads.heads.c.generation_id)))

    class Client(_Client):
        async def now(self, **kwargs):
            if kwargs["nx"] == 61:
                raise KmaError("private URL must not reach run error", failure_kind="network")
            return await super().now(**kwargs)

    result = run_weather_sync(
        repository=repository, client=Client(), targets=_targets(),
        base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}), export_artifact_root=tmp_path,
    )
    assert result["status"] == "partial" and result["values_loaded"] == 2
    assert result["completed_grids"] == result["failed_grids"] == 1
    assert "PUBLISHED" not in publish_pending_exports(repository, tmp_path).results
    with repository.engine.connect() as connection:
        assert list(connection.execute(select(heads.heads.c.generation_id))) == previous
        attempts = list(connection.execute(select(heads.lifecycle.attempts).where(
            heads.lifecycle.attempts.c.run_id == result["run_id"],
        )).mappings())
    assert len(attempts) == 2
    assert all(row["status"] != "preparing" for row in attempts)


@pytest.mark.parametrize("mode,completed_calls,wire_calls", [
    # 이번 시각이 비면 직전 시각도 한 번 묻는다(두 격자 × 두 시각).
    ("empty", 4, 4), ("server", 0, 2), ("second_dataset_failed", 2, 4),
])
def test_failed_asset_preserves_completed_logical_reads_in_metadata_and_database(
    repository, monkeypatch, mode, completed_calls, wire_calls,
):
    import asyncio

    from dagster import Failure, build_asset_context
    from kortravelweather_dagster import definitions, kma_weather

    calls = []

    def respond(request):
        calls.append(request.url.path)
        if mode == "server" or (
            mode == "second_dataset_failed" and request.url.path.endswith("getUltraSrtFcst")
        ):
            return httpx.Response(500)
        query = request.url.params
        rows = [] if mode == "empty" else [{
            "baseDate": query["base_date"], "baseTime": query["base_time"],
            "nx": int(query["nx"]), "ny": int(query["ny"]),
            "category": "T1H", "obsrValue": "18.4",
        }]
        return httpx.Response(200, json={"response": {
            "header": {"resultCode": "00", "resultMsg": "NORMAL_SERVICE"},
            "body": {"pageNo": 1, "numOfRows": 1000,
                     "totalCount": len(rows), "items": {"item": rows}},
        }})

    session = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    client = KmaClient("fixture-key", session=session, retries=0, max_rps=20)
    monkeypatch.setattr(definitions, "_run_repository", lambda _: repository)
    monkeypatch.setattr(definitions, "_kma_grid_targets", lambda *args, **kwargs: (
        _targets(), {}, set(), None,
    ))
    asset = definitions.kma_ultra_short_nowcast_sync
    if mode == "second_dataset_failed":
        asset = definitions._make_kma_dataset_asset(
            name="fixture_bundled_request_count", dataset_key="kma_weather_bundle",
            description="첫 dataset 반환 뒤 다음 dataset 실패의 계수 검산",
            base_datasets=frozenset({
                KMA_ULTRA_SHORT_NOWCAST, kma_weather.KMA_ULTRA_SHORT_FORECAST,
            }),
            include_base=True, include_mid=False, include_alerts=False, needs_data_client=False,
        )
    try:
        with build_asset_context(resources={
            "kma_client": SimpleNamespace(create_client=lambda **kwargs: client),
            "weather_repository": repository,
        }) as context, pytest.raises(Failure) as caught:
            asset(context)
    finally:
        asyncio.run(session.aclose())
    meta = {key: value.value for key, value in caught.value.metadata.items()}
    assert caught.value.description == "KMA_ALL_GRIDS_FAILED"
    assert meta["requests_fetched"] == completed_calls and len(calls) == wire_calls
    assert meta["completed_grids"] == meta["published_values"] == 0
    assert meta["failed_grids"] == 2
    run = repository.list_sync_runs(provider="python-kma-api")[0]
    assert run.status == "failed" and run.requests_fetched == completed_calls
    assert run.values_loaded == 0


@pytest.mark.parametrize("sqlstate", ["55P03", "40P01", "40001"])
@pytest.mark.parametrize("reply_lost", [False, True])
def test_export_grid_lock_does_not_abort_later_grid_or_lose_committed_count(
    repository, tmp_path, monkeypatch, sqlstate, reply_lost,
):
    from kortravelweather_dagster import kma_weather
    from sqlalchemy.exc import OperationalError

    from kortravelweather.repository import Base

    monkeypatch.setattr(kma_weather, "GRID_PUBLISH_VALUES", 42)
    original, grid_calls = repository.ingest_batch, 0

    class DbError(Exception):
        pass

    def ingest(**kwargs):
        nonlocal grid_calls
        record = next(iter(kwargs.get("source_records", [])), {})
        if record.get("source_entity_id") == "grid:60:127" and kwargs.get("values"):
            grid_calls += 1
            if grid_calls == (1 if reply_lost else 2):
                if reply_lost:
                    original(**kwargs)  # COMMIT은 확정됐지만 호출자가 반환값을 못 받았다.
                error = DbError("private database exception detail")
                error.sqlstate = sqlstate
                raise OperationalError("fixture SQL", {}, error)
        return original(**kwargs)

    monkeypatch.setattr(repository, "ingest_batch", ingest)
    result = run_weather_sync(
        repository=repository, client=_forecast_client(), targets=_targets(),
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_FORECAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "partial"
    assert result["values_loaded"] == result["published_values"] == 84
    assert result["completed_grids"] == result["failed_grids"] == 1
    assert result["requests_fetched"] == 2  # 두 SDK 조회 완료와 한 격자 게시 유예는 별개다.
    assert result["grid_failure_counts"] == {"DB_LOCK_CONTENTION": 1}
    assert result["deferred_grid_ids"] == ["grid:60:127"]
    _assert_only_healthy_grid_published(repository, tmp_path, result, ["three"], "NOT_INGESTED")
    with repository.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(
            Base.metadata.tables["weather_values"],
        )) == 84
        assert connection.scalar(select(Base.metadata.tables["weather_sync_runs"].c.values_loaded
        ).where(Base.metadata.tables["weather_sync_runs"].c.run_id == result["run_id"])) == 84
        assert connection.scalar(select(Base.metadata.tables["weather_sync_runs"].c.requests_fetched
        ).where(Base.metadata.tables["weather_sync_runs"].c.run_id == result["run_id"])) == 2


@pytest.mark.parametrize("committed_chunks", [0, 1])
def test_locked_grid_and_only_missing_values_cannot_succeed(
    repository, tmp_path, monkeypatch, committed_chunks,
):
    from kortravelweather_dagster import kma_weather
    from sqlalchemy.exc import OperationalError

    class LockError(Exception):
        sqlstate = "55P03"

    monkeypatch.setattr(kma_weather, "GRID_PUBLISH_VALUES", 42)
    original = repository.ingest_batch

    def ingest(**kwargs):
        if kwargs.get("values"):
            if committed_chunks:
                original(**kwargs)
            raise OperationalError("fixture SQL", {}, LockError())
        return original(**kwargs)

    monkeypatch.setattr(repository, "ingest_batch", ingest)
    with pytest.raises(kma_weather.KmaAllGridsFailedError) as caught:
        run_weather_sync(
            repository=repository, client=_forecast_client(empty_grid=61), targets=_targets(),
            base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_FORECAST}),
            export_artifact_root=tmp_path,
        )

    assert caught.value.grid_failure_counts == {"DB_LOCK_CONTENTION": 1}
    assert caught.value.kma_stage == "publication"
    run = repository.list_sync_runs(provider="python-kma-api")[0]
    assert run.status == "failed" and run.values_loaded == 42 * committed_chunks
    assert "PUBLISHED" not in publish_pending_exports(repository, tmp_path).results
    assert _counts(repository) == (2, 0, 0)


def test_export_connection_failure_is_real_failed_with_committed_count(
    repository, tmp_path, monkeypatch,
):
    from kortravelweather_dagster.kma_weather import KMA_ULTRA_SHORT_FORECAST
    from sqlalchemy.exc import OperationalError

    original, calls = repository.ingest_batch, 0

    class DbError(Exception):
        sqlstate = "08006"

    def ingest(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OperationalError("fixture SQL", {}, DbError("connection lost"))
        return original(**kwargs)

    monkeypatch.setattr(repository, "ingest_batch", ingest)
    with pytest.raises(OperationalError):
        run_weather_sync(
            repository=repository, client=_forecast_client(), targets=_targets(),
            base_datasets=frozenset({KMA_ULTRA_SHORT_FORECAST}), export_artifact_root=tmp_path,
        )
    from kortravelweather.repository import Base

    with repository.engine.connect() as connection:
        row = connection.execute(select(Base.metadata.tables["weather_sync_runs"])).mappings().one()
        assert row["status"] == "failed" and row["values_loaded"] == 84
    assert "PUBLISHED" not in publish_pending_exports(repository, tmp_path).results


def test_actual_collector_fanout_then_separate_native_publisher(repository, tmp_path):
    result = _run(repository, tmp_path)
    assert result["status"] == "success" and result["values_loaded"] == 24
    assert _counts(repository) == (2, 0, 0)
    from kortravelweather.export_database_artifacts import export_artifact_store

    store = export_artifact_store(repository, tmp_path)
    with repository.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(store.table)) == 2
    assert not list(tmp_path.glob("*.jsonl"))
    first = publish_pending_exports(repository, tmp_path, limit=1)
    assert first.processed == 1 and first.results == {"PUBLISHED": 1} and first.has_more
    second = publish_pending_exports(repository, tmp_path, limit=1, cursor=first.next_cursor)
    assert second.results == {"PUBLISHED": 1} and not second.has_more
    assert _counts(repository) == (2, 2, 2)
    assert publish_pending_exports(repository, tmp_path).processed == 0


def test_off_preserves_existing_collector_without_export_work(repository, tmp_path):
    result = _run(repository, tmp_path, enabled=False)
    assert result["status"] == "success" and result["values_loaded"] == 24
    assert _counts(repository) == (0, 0, 0)
    assert not list(tmp_path.iterdir())


def test_exact_dagster_instance_success_required_after_sync_success(repository, tmp_path):
    repository.orchestrator_run_id = "exact-dagster-run"
    assert _run(repository, tmp_path)["status"] == "success"

    class Instance:
        state = None

        def get_run_by_id(self, run_id):
            assert run_id == "exact-dagster-run" and repository.engine.pool.checkedout() == 0
            return SimpleNamespace(status=SimpleNamespace(name=self.state)) if self.state else None

    instance = Instance()
    probe = dagster_status_lookup(instance)
    assert publish_pending_exports(repository, tmp_path, dagster_status=probe).results == {
        "NOT_READY": 2
    }
    assert _counts(repository) == (2, 0, 0)
    instance.state = "STARTED"
    assert publish_pending_exports(repository, tmp_path, dagster_status=probe).results == {
        "NOT_READY": 2
    }
    instance.state = "SUCCESS"
    assert publish_pending_exports(repository, tmp_path, dagster_status=probe).results == {
        "PUBLISHED": 2
    }
    assert _counts(repository) == (2, 2, 2)


def test_capture_database_failure_keeps_original_success_and_cannot_publish(
    repository, tmp_path, monkeypatch
):
    from kortravelweather.export_database_artifacts import DatabaseExportArtifactStore

    original = DatabaseExportArtifactStore.record_in_transaction
    transactions = []

    def fail(self, session, chunk):
        # 실제 같은 TX 삽입 뒤 실패하여 savepoint가 artifact와 receipt를 함께 롤백한다.
        original(self, session, chunk)
        transactions.append(session.in_transaction())
        raise OSError("storage unavailable")

    monkeypatch.setattr(DatabaseExportArtifactStore, "record_in_transaction", fail)
    result = _run(repository, tmp_path)
    assert result["status"] == "success" and result["values_loaded"] == 24
    progress = publish_pending_exports(repository, tmp_path)
    assert progress.results == {} and progress.processed == 0
    assert _counts(repository) == (2, 0, 0)
    assert transactions == [True, True]
    store = DatabaseExportArtifactStore(repository)
    heads = ExportHeads(repository)
    with repository.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(store.table)) == 0
        assert connection.scalar(select(func.count()).select_from(heads.lifecycle.chunks)) == 0
    assert not list(tmp_path.glob("*.jsonl"))



def test_optin_rejects_unsupported_mixed_datasets(repository, tmp_path):
    with pytest.raises(ValueError, match="단일 KMA"):
        run_weather_sync(
            repository=repository,
            client=_client(),
            targets=_targets(),
            export_artifact_root=tmp_path,
        )
    assert _counts(repository) == (0, 0, 0)


def test_missing_provider_proof_preserves_facts_and_fails_export_closed(
    repository, tmp_path, monkeypatch
):
    from kortravelweather_dagster import kma_weather

    original = kma_weather._metadata_dict

    def strip(value):
        result = original(value)
        result.pop("pagination", None)
        return result

    monkeypatch.setattr(kma_weather, "_metadata_dict", strip)
    result = _run(repository, tmp_path)
    assert result["status"] == "success" and result["values_loaded"] == 24
    assert _counts(repository) == (2, 0, 0)
    assert publish_pending_exports(repository, tmp_path).processed == 0
    assert not list(tmp_path.glob("*.jsonl"))


def test_whole_grid_optin_preserves_fifty_location_lock_bound(repository, tmp_path):
    from kortravelweather_dagster import kma_weather

    targets = [
        WeatherTarget(
            WeatherLocation(
                location_id=f"bounded-{i}",
                name=f"bounded-{i}",
                latitude=37.5,
                longitude=127,
                nx=60,
                ny=127,
            )
        )
        for i in range(51)
    ]
    original, locked = repository.ingest_batch, []

    def ingest(**kwargs):
        locations = {v.location_id for v in kwargs.get("values", [])}
        if locations:
            locked.append(len(locations))
        assert len(locations) <= kma_weather.GRID_PUBLISH_LOCATIONS
        return original(**kwargs)

    repository.ingest_batch = ingest
    result = run_weather_sync(
        repository=repository,
        client=_client(one_metric=True),
        targets=targets,
        base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "success" and result["values_loaded"] == 51
    assert locked == [50, 1]
    assert _counts(repository) == (0, 0, 0)
    assert not list(tmp_path.glob("*.jsonl"))


def test_semantically_small_complete_response_keeps_existing_success_head(repository, tmp_path):
    assert _run(repository, tmp_path)["status"] == "success"
    assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 2}
    result = run_weather_sync(
        repository=repository,
        client=_client(one_metric=True),
        targets=_targets(),
        base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "success"
    assert publish_pending_exports(repository, tmp_path).processed == 0
    assert _counts(repository) == (4, 2, 2)


def _short_forecast_offsets(base):
    """KMA 단기예보 공개 구간(base 기준 시간 offset).

    02~14시 발표는 D+3 0시, 17~23시 발표는 D+4 0시까지 1시간 간격이고 그 뒤 하루는
    3시간 간격이다(2024-11-28 기간 확대 뒤 운영 응답 모양).
    """
    from datetime import timedelta

    days = 4 if base.hour >= 17 else 3
    end = base.replace(hour=0, minute=0) + timedelta(days=days)
    hourly = int((end - base.replace(minute=0)).total_seconds() // 3600)
    return list(range(1, hourly + 1)) + [hourly + 3 * (i + 1) for i in range(8)]


def _forecast_client(
    *, short=False, truncated=False, start_hour=1, empty_grid=None, slots=None, no_data_grid=None,
    invalid_reh_grid=None,
):
    from datetime import timedelta

    from kma.time_utils import parse_kma_datetime

    def respond(request):
        q = request.url.params
        if int(q["nx"]) == no_data_grid:
            return httpx.Response(200, json={"response": {
                "header": {"resultCode": "03", "resultMsg": "NODATA_ERROR"},
                "body": {"pageNo": 1, "numOfRows": 1000, "totalCount": 0},
            }})
        base = parse_kma_datetime(q["base_date"], q["base_time"])
        offsets = _short_forecast_offsets(base) if short else list(range(1, 7))
        offsets = [offset + start_hour - 1 for offset in offsets]
        if slots is not None:
            slots.append(len(offsets))
        metrics = {
            "TMP" if short else "T1H": "18.4",
            "PCP" if short else "RN1": "0",
            "REH": "50",
            "PTY": "0",
            "SKY": "1",
            "VEC": "120",
            "WSD": "1",
        }
        if short:
            metrics["POP"] = "0"
        rows = []
        for hour in offsets:
            at = (base + timedelta(hours=hour)).replace(minute=0)
            for category, value in metrics.items():
                rows.append(
                    dict(
                        baseDate=q["base_date"],
                        baseTime=q["base_time"],
                        nx=int(q["nx"]),
                        ny=int(q["ny"]),
                        category=category,
                        fcstValue=(
                            "9999" if int(q["nx"]) == empty_grid
                            else "105" if int(q["nx"]) == invalid_reh_grid
                            and category == "REH" and hour == 2 else value
                        ),
                        fcstDate=at.strftime("%Y%m%d"),
                        fcstTime=at.strftime("%H%M"),
                    )
                )
        if truncated:
            rows = rows[: len(metrics)]
        return httpx.Response(
            200,
            json={
                "response": {
                    "header": {"resultCode": "00", "resultMsg": "NORMAL_SERVICE"},
                    "body": {
                        "pageNo": 1,
                        "numOfRows": 1000,
                        "totalCount": len(rows),
                        "items": {"item": rows},
                    },
                }
            },
        )

    return KmaClient(
        "private-key", session=httpx.AsyncClient(transport=httpx.MockTransport(respond)), retries=0
    )


@pytest.mark.parametrize("short", [False, True])
def test_actual_forecast_fanout_publishes_only_complete_bounded_chunks(repository, tmp_path, short):
    from kortravelweather_dagster.kma_weather import KMA_SHORT_FORECAST, KMA_ULTRA_SHORT_FORECAST

    targets = [
        WeatherTarget(
            WeatherLocation(
                location_id=f"forecast-{i:03d}",
                name=f"예보 {i}",
                latitude=37.5,
                longitude=127,
                nx=60,
                ny=127,
            )
        )
        for i in range(50)
    ]
    original, batches = repository.ingest_batch, []

    def ingest(**kwargs):
        values = kwargs.get("values", [])
        batches.append((len(values), len({v.location_id for v in values})))
        assert len(values) <= 2500 and len({v.location_id for v in values}) <= 50
        return original(**kwargs)

    repository.ingest_batch = ingest
    slots = []
    result = run_weather_sync(
        repository=repository,
        client=_forecast_client(short=short, slots=slots),
        targets=targets,
        base_datasets=frozenset({KMA_SHORT_FORECAST if short else KMA_ULTRA_SHORT_FORECAST}),
        export_artifact_root=tmp_path,
    )
    assert len(slots) == 1
    expected = 50 * slots[0] * (8 if short else 7)
    assert result["status"] == "success" and result["values_loaded"] == expected
    assert _counts(repository) == (1, 0, 0)
    for _ in range(32):
        progress = publish_pending_exports(repository, tmp_path)
        if progress.results == {"PUBLISHED": 1}:
            break
        assert progress.results == {"NOT_READY": 1}
    else:
        pytest.fail("bounded publisher가 완결 예보를 승격하지 못했습니다.")
    assert _counts(repository) == (1, 1, 1)
    heads = ExportHeads(repository)
    with repository.engine.connect() as connection:
        assert connection.scalar(select(heads.generations.c.point_count)) == expected
    assert sum(points for points, _ in batches) == expected
    if short:
        assert len(batches) > 8  # 한 reconcile tick을 넘는 실제 다중 chunk


def test_forecast_complete_pagination_but_missing_hours_keeps_facts_unpublished(
    repository, tmp_path
):
    from kortravelweather_dagster.kma_weather import KMA_ULTRA_SHORT_FORECAST

    result = run_weather_sync(
        repository=repository,
        client=_forecast_client(truncated=True),
        targets=_targets(),
        base_datasets=frozenset({KMA_ULTRA_SHORT_FORECAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "success" and result["values_loaded"] > 0
    assert _counts(repository) == (2, 0, 0)
    assert publish_pending_exports(repository, tmp_path).processed == 0


@pytest.mark.parametrize("short,start_hour", [(False, 100), (True, 49)])
def test_forecast_cannot_replace_missing_near_term_with_distant_complete_window(
    repository,
    tmp_path,
    short,
    start_hour,
):
    from kortravelweather_dagster.kma_weather import KMA_SHORT_FORECAST, KMA_ULTRA_SHORT_FORECAST

    result = run_weather_sync(
        repository=repository,
        client=_forecast_client(short=short, start_hour=start_hour),
        targets=_targets(),
        base_datasets=frozenset({KMA_SHORT_FORECAST if short else KMA_ULTRA_SHORT_FORECAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "success" and result["values_loaded"] > 0
    assert _counts(repository) == (2, 0, 0)
    assert publish_pending_exports(repository, tmp_path).processed == 0


def test_short_forecast_no_data_keeps_previous_approval_and_publishes_neighbor(
    repository, tmp_path,
):
    from kortravelweather_dagster.kma_weather import KMA_SHORT_FORECAST

    def collect_and_publish(targets, no_data_grid=None):
        result = run_weather_sync(
            repository=repository, client=_forecast_client(short=True, no_data_grid=no_data_grid),
            targets=targets, base_datasets=frozenset({KMA_SHORT_FORECAST}),
            export_artifact_root=tmp_path,
        )
        assert publish_pending_exports(repository, tmp_path).results == {"PUBLISHED": 1}
        with repository.engine.connect() as connection:
            approved = dict(connection.execute(text(
                "SELECT location_id, generation_id FROM weather_export_approved_locations "
                "WHERE dataset_key = 'kma_short_forecast'"
            )).all())
        return result, approved

    targets = _targets()
    # 먼저 61번 격자만 승인하고 다음 수집에서 이 격자의 조회만 실패시킨다.
    _, previous = collect_and_publish(targets[2:])
    assert set(previous) == {"three"}
    result, current = collect_and_publish(targets, no_data_grid=61)
    assert result["status"] == "partial"
    assert result["grid_failure_counts"] == {"PROVIDER_NO_DATA": 1}
    assert set(current) == {"one", "two", "three"}
    assert current["three"] == previous["three"]
    assert current["one"] == current["two"] != previous["three"]


@pytest.mark.parametrize("short", [False, True])
def test_one_invalid_forecast_hour_excludes_only_its_grid(repository, tmp_path, short):
    from kortravelweather_dagster.kma_weather import KMA_SHORT_FORECAST, KMA_ULTRA_SHORT_FORECAST

    result = run_weather_sync(
        repository=repository, client=_forecast_client(short=short, invalid_reh_grid=61),
        targets=_targets(), export_artifact_root=tmp_path,
        base_datasets=frozenset({KMA_SHORT_FORECAST if short else KMA_ULTRA_SHORT_FORECAST}),
    )
    assert result["status"] == "partial" and result["values_skipped"] == 1
    _assert_only_healthy_grid_published(
        repository, tmp_path, result, ["one", "two"], "SOURCE_PROOF_FAILED:proof",
    )


def test_forecast_all_missing_grid_preserves_raw_and_lineage_once(repository, tmp_path):
    from kortravelweather_dagster.kma_weather import KMA_ULTRA_SHORT_FORECAST

    from kortravelweather.repository import Base

    original, empty_calls = repository.ingest_batch, []

    def ingest(**kwargs):
        if not kwargs.get("values"):
            empty_calls.append(kwargs["source_records"])
        return original(**kwargs)

    repository.ingest_batch = ingest
    result = run_weather_sync(
        repository=repository,
        client=_forecast_client(empty_grid=61),
        targets=_targets(),
        base_datasets=frozenset({KMA_ULTRA_SHORT_FORECAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "partial" and result["values_loaded"] == 84
    assert len(empty_calls) == 1 and len(empty_calls[0]) == 1
    assert len(empty_calls[0][0]["payload"]["rows"]) == 42
    records = Base.metadata.tables["weather_source_records"]
    links = Base.metadata.tables["weather_sync_run_sources"]
    with repository.engine.connect() as c:
        linked = c.scalars(
            select(records.c.source_record_key)
            .join(links, links.c.source_record_key == records.c.source_record_key)
            .where(links.c.run_id == result["run_id"], records.c.source_entity_id == "grid:61:127")
        ).all()
    assert linked == [empty_calls[0][0]["source_record_key"]]
    _assert_only_healthy_grid_published(
        repository, tmp_path, result, ["one", "two"], "NO_NORMALIZED_POINTS",
    )


def test_grid_exports_are_prepared_before_any_ingest_holds_the_run_row(
    repository, tmp_path, monkeypatch
):
    """격자 준비(begin/claim/declare)는 같은 run의 ingest가 run 행을 잡기 전에 끝난다.

    파이프라인 안에서 준비하면 다음 격자 준비가 앞 격자 ingest와 겹쳐 run 행 잠금을
    기다린다(운영 2026-10-26: short·ultra_short의 PREPARE_FAILED 대부분).
    """
    from kortravelweather.export_collector import KmaNowcastExportCollector

    events, ingesting = [], []
    prepare, ingest_batch = KmaNowcastExportCollector.prepare, repository.ingest_batch

    def prepare_recorded(self, **kwargs):
        events.append(("prepare", bool(ingesting)))
        return prepare(self, **kwargs)

    def ingest_recorded(**kwargs):
        ingesting.append(True)
        events.append(("ingest", True))
        try:
            return ingest_batch(**kwargs)
        finally:
            ingesting.pop()

    monkeypatch.setattr(KmaNowcastExportCollector, "prepare", prepare_recorded)
    repository.ingest_batch = ingest_recorded
    targets = [
        WeatherTarget(
            WeatherLocation(
                location_id=f"grid-{nx}", name=f"격자 {nx}", latitude=37.5, longitude=127,
                nx=nx, ny=127,
            )
        )
        for nx in (60, 61, 62, 63)
    ]
    result = run_weather_sync(
        repository=repository,
        client=_client(),
        targets=targets,
        base_datasets=frozenset({KMA_ULTRA_SHORT_NOWCAST}),
        export_artifact_root=tmp_path,
    )
    assert result["status"] == "success" and result["values_loaded"] == 32
    kinds = [kind for kind, _ in events]
    assert kinds.count("prepare") == 4 and "ingest" in kinds
    # 모든 격자 준비가 첫 ingest보다 먼저이고, ingest가 진행 중일 때 준비한 적이 없다.
    assert kinds.index("ingest") == 4
    assert not any(during for kind, during in events if kind == "prepare")
    assert _counts(repository) == (4, 0, 0)
