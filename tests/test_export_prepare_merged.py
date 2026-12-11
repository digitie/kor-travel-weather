"""격자당 export lifecycle 왕복을 줄인 경로(W1, 2026-12-11)가 검사·기록을 그대로 지킨다.

- 준비(attempt 생성·claim·declare)는 한 transaction이다. 실패하면 셋 다 rollback되고, 실패 사유는
  전처럼 claim한 ``failed`` attempt에 남는다.
- ``close_source_and_plan``은 두 단계와 같은 barrier를 검사하고, 실패하면 둘 다 남기지 않는다.
- capture 검증은 bind가 정규화한 집합을 다시 쓰되, 원천 normalizer 밖의 point는 그대로 거절한다.
- ``_locked``가 기억한 run_id가 잠근 attempt 행과 다르면 거절한다.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import func, select

from kortravelweather import export_heads
from kortravelweather.export_artifacts import ExportArtifactError
from kortravelweather.export_collector import KmaNowcastExportCollector
from kortravelweather.export_heads import validate_head_capture
from kortravelweather.models import WeatherLocation
from kortravelweather.providers.kma import short_forecast_to_weather_values
from kortravelweather.repository import WeatherRepository

KST = ZoneInfo("Asia/Seoul")
_CATEGORIES = {
    "TMP": "3", "UUU": "1.2", "VVV": "-0.4", "VEC": "250", "WSD": "2.1", "SKY": "3",
    "PTY": "0", "POP": "20", "WAV": "0.5", "PCP": "강수없음", "REH": "65", "SNO": "적설없음",
}


@pytest.fixture(scope="module")
def repository():
    result = WeatherRepository(os.environ["KOR_TRAVEL_WEATHER_TEST_DATABASE_URL"])
    result.create_schema()
    yield result
    result.engine.dispose()


@pytest.fixture
def grid(repository):
    """단기예보 run 하나와 한 격자의 위치 둘."""
    nx, ny = 70, 120
    keys = sorted("merged-" + uuid.uuid4().hex for _ in range(2))
    for key in keys:
        repository.create_location(WeatherLocation(
            location_id=key, name="병합", latitude=37.5, longitude=127, nx=nx, ny=ny,
        ))
    run = repository.start_sync_run(provider="python-kma-api", dataset_key="kma_short_forecast")
    yield run, nx, ny, keys
    repository.finish_sync_run(run.run_id, status="failed")


def _record(run, nx, ny, *, fetched=None):
    base = datetime.now(KST).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    from kortravelweather.export_heads import _short_hourly_slots

    first = base + timedelta(hours=1)
    times = [first + timedelta(hours=i) for i in range(_short_hourly_slots(base.astimezone(UTC)))]
    times += [times[-1] + timedelta(hours=3 * (i + 1)) for i in range(8)]
    rows = [
        {
            "baseDate": base.strftime("%Y%m%d"), "baseTime": base.strftime("%H%M"),
            "category": category, "fcstDate": at.strftime("%Y%m%d"),
            "fcstTime": at.strftime("%H%M"), "fcstValue": value, "nx": nx, "ny": ny,
        }
        for at in times
        for category, value in _CATEGORIES.items()
    ]
    return {
        "source_record_key": "merged-" + uuid.uuid4().hex, "provider": "python-kma-api",
        "dataset_key": "kma_short_forecast", "source_entity_type": "weather_response",
        "source_entity_id": f"grid:{nx}:{ny}", "fetched_at": fetched or datetime.now(UTC),
        "run_id": run.run_id,
        "payload": {
            "rows": rows,
            "response_metadata": {
                "base_date": base.strftime("%Y%m%d"), "base_time": base.strftime("%H%M"),
                "request_params": {"nx": nx, "ny": ny},
                "pagination": {
                    "expected_total_count": len(rows), "received_item_count": len(rows),
                    "page_count": 1, "complete": True,
                },
            },
        },
    }


def _prepare(repository, tmp_path, run, nx, ny, keys):
    collector = KmaNowcastExportCollector(repository, run_id=run.run_id, artifact_root=tmp_path)
    return collector, collector.prepare(
        entity_id=f"grid:{nx}:{ny}", nx=nx, ny=ny, location_ids=keys,
        dataset_key="kma_short_forecast",
    )


def test_prepare_is_one_transaction_with_claim_and_plan(repository, tmp_path, grid):
    run, nx, ny, keys = grid
    collector, _ = _prepare(repository, tmp_path, run, nx, ny, keys)  # 실행 방식 조회를 데운다.
    transactions = []
    from sqlalchemy import event

    def began(connection):
        transactions.append(connection)

    event.listen(repository.engine, "begin", began)
    try:
        prepared = collector.prepare(
            entity_id=f"grid:{nx}:{ny + 1}", nx=nx, ny=ny, location_ids=keys,
            dataset_key="kma_short_forecast",
        )
    finally:
        event.remove(repository.engine, "begin", began)
    assert prepared is not None
    assert len(transactions) == 1
    heads = collector.heads
    with repository.engine.connect() as connection:
        attempt = connection.execute(select(heads.lifecycle.attempts).where(
            heads.lifecycle.attempts.c.attempt_id == prepared.identity.attempt_id,
        )).mappings().one()
        owner = connection.execute(select(heads.lifecycle.owners).where(
            heads.lifecycle.owners.c.source_scope == prepared.descriptor.source_scope,
        )).mappings().one()
        plan = connection.execute(select(heads.plans).where(
            heads.plans.c.attempt_id == prepared.identity.attempt_id,
        )).mappings().one()
    assert attempt["status"] == "preparing"
    assert attempt["owner_epochs"] == {prepared.descriptor.source_scope: owner["owner_epoch"]}
    assert owner["active_attempt_id"] == prepared.identity.attempt_id
    assert plan["descriptor"] == prepared.descriptor.model_dump(mode="json")


def test_failed_declare_rolls_back_then_records_a_claimed_failed_attempt(
    repository, tmp_path, grid,
):
    run, nx, ny, keys = grid
    # 선언한 격자가 catalog와 다르다 → declare 검사 실패.
    collector, prepared = _prepare(repository, tmp_path, run, nx + 1, ny, keys)
    assert prepared is None
    heads = collector.heads
    attempts = heads.lifecycle.attempts
    with repository.engine.connect() as connection:
        rows = connection.execute(select(
            attempts.c.attempt_id, attempts.c.status, attempts.c.error_code,
        ).where(attempts.c.run_id == run.run_id)).all()
        assert len(rows) == 1
        (attempt_id, status, error_code), = rows
        assert status == "failed" and error_code == "PREPARE_FAILED:proof"
        # 실패 기록 attempt는 전처럼 그 scope를 claim했고, 계획(plan)은 없다.
        owner = connection.scalar(select(heads.lifecycle.owners.c.active_attempt_id).where(
            heads.lifecycle.owners.c.active_attempt_id == attempt_id,
        ))
        assert owner == attempt_id
        assert connection.scalar(select(func.count()).select_from(heads.plans).where(
            heads.plans.c.attempt_id == attempt_id,
        )) == 0


def test_combined_close_keeps_the_barrier_and_leaves_nothing_on_failure(
    repository, tmp_path, grid,
):
    run, nx, ny, keys = grid
    collector, prepared = _prepare(repository, tmp_path, run, nx, ny, keys)
    record = _record(run, nx, ny)
    collector.heads.bind_kma_response(prepared.identity, record)
    lifecycle = collector.heads.lifecycle
    # 예상 chunk 계획이 없는 key로 닫으면 close_source 검사가 거절한다.
    with pytest.raises(ExportArtifactError, match="선행 예상 chunk"):
        lifecycle.close_source_and_plan(
            prepared.identity, prepared.descriptor.source_scope, ["grid-0000"],
        )
    with repository.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(lifecycle.closures).where(
            lifecycle.closures.c.attempt_id == prepared.identity.attempt_id,
        )) == 0
    # 계획만 있고 receipt가 없으면 close_plan barrier가 거절하고 closure도 rollback된다.
    values = short_forecast_to_weather_values(
        record["payload"]["rows"], location_id=keys[0],
        source_record_key=record["source_record_key"], known_at=record["fetched_at"],
    )
    lifecycle.expect_chunk(prepared.identity, "grid-0000", records=[record], values=values)
    with pytest.raises(ExportArtifactError, match="완결 barrier"):
        lifecycle.close_source_and_plan(
            prepared.identity, prepared.descriptor.source_scope, ["grid-0000"],
        )
    with repository.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(lifecycle.closures).where(
            lifecycle.closures.c.attempt_id == prepared.identity.attempt_id,
        )) == 0
        assert connection.scalar(select(lifecycle.attempts.c.plan_closed_at).where(
            lifecycle.attempts.c.attempt_id == prepared.identity.attempt_id,
        )) is None


def test_fanout_seals_with_one_close_transaction(repository, tmp_path, grid):
    run, nx, ny, keys = grid
    collector, prepared = _prepare(repository, tmp_path, run, nx, ny, keys)
    record = _record(run, nx, ny)
    values = short_forecast_to_weather_values(
        record["payload"]["rows"], location_id=keys[0],
        source_record_key=record["source_record_key"], known_at=record["fetched_at"],
    )
    loaded = collector.ingest_fanout(
        prepared, record=record, values=values, location_ids=keys, max_values=2500,
    )
    assert loaded == len(values) * len(keys)
    lifecycle = collector.heads.lifecycle
    with repository.engine.connect() as connection:
        attempt = connection.execute(select(lifecycle.attempts).where(
            lifecycle.attempts.c.attempt_id == prepared.identity.attempt_id,
        )).mappings().one()
        closure = connection.execute(select(lifecycle.closures.c.chunk_keys).where(
            lifecycle.closures.c.attempt_id == prepared.identity.attempt_id,
        )).scalar_one()
    assert attempt["status"] == "preparing" and attempt["error_code"] is None
    assert attempt["plan_closed_at"] is not None and attempt["seal_digest"]
    assert closure == ["grid-0000"]


def test_capture_check_reuses_bound_points_but_rejects_foreign_values(
    repository, tmp_path, grid, monkeypatch,
):
    run, nx, ny, keys = grid
    collector, prepared = _prepare(repository, tmp_path, run, nx, ny, keys)
    record = _record(run, nx, ny)
    collector.heads.bind_kma_response(prepared.identity, record)
    values = short_forecast_to_weather_values(
        record["payload"]["rows"], location_id=keys[1],
        source_record_key=record["source_record_key"], known_at=record["fetched_at"],
    )
    observed = {record["source_record_key"]: record["fetched_at"]}

    def no_renormalize(*_args, **_kwargs):
        raise AssertionError("bind가 정규화한 집합이 있으면 다시 정규화하지 않는다")

    monkeypatch.setattr(export_heads, "_normalize", no_renormalize)
    with repository.engine.connect() as connection:
        from sqlalchemy.orm import Session

        session = Session(bind=connection)
        validate_head_capture(
            session, collector.heads.metadata, prepared.identity, [record], values, observed,
        )
        forged = [values[0].model_copy(update={"value_text": "forged"}), *values[1:]]
        with pytest.raises(ExportArtifactError, match="원천 normalizer"):
            validate_head_capture(
                session, collector.heads.metadata, prepared.identity, [record], forged, observed,
            )
        # 선언하지 않은 위치의 point도 집합 밖이다.
        stranger = [value.model_copy(update={"location_id": "not-declared"}) for value in values]
        with pytest.raises(ExportArtifactError):
            validate_head_capture(
                session, collector.heads.metadata, prepared.identity, [record], stranger,
                observed,
            )
        session.close()


def test_capture_check_without_bound_points_renormalizes(repository, tmp_path, grid):
    run, nx, ny, keys = grid
    collector, prepared = _prepare(repository, tmp_path, run, nx, ny, keys)
    record = _record(run, nx, ny)
    collector.heads.bind_kma_response(prepared.identity, record)
    export_heads._expected_points.clear()  # 다른 프로세스가 검증하는 경우와 같다.
    values = short_forecast_to_weather_values(
        record["payload"]["rows"], location_id=keys[0],
        source_record_key=record["source_record_key"], known_at=record["fetched_at"],
    )
    observed = {record["source_record_key"]: record["fetched_at"]}
    with repository.engine.connect() as connection:
        from sqlalchemy.orm import Session

        session = Session(bind=connection)
        validate_head_capture(
            session, collector.heads.metadata, prepared.identity, [record], values, observed,
        )
        forged = [values[0].model_copy(update={"value_text": "forged"}), *values[1:]]
        with pytest.raises(ExportArtifactError, match="원천 normalizer"):
            validate_head_capture(
                session, collector.heads.metadata, prepared.identity, [record], forged, observed,
            )
        session.close()


def test_remembered_run_must_match_the_locked_attempt(repository, tmp_path, grid):
    run, nx, ny, keys = grid
    collector, prepared = _prepare(repository, tmp_path, run, nx, ny, keys)
    other = repository.start_sync_run(
        provider="python-kma-api", dataset_key="kma_ultra_short_forecast",
    )
    try:
        collector.heads.lifecycle.remember_run(prepared.identity, other.run_id)
        with pytest.raises(ExportArtifactError, match="소유권"):
            collector.heads.lifecycle.close_plan(prepared.identity)
    finally:
        repository.finish_sync_run(other.run_id, status="failed")
