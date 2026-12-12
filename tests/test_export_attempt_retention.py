"""끝난 export attempt 보존 정리(7일): 지우는 대상과 절대 지우지 않는 대상.

지우는 것: 7일보다 오래 끝난(퇴역·게시) attempt와 그 수령 행 전부(scope plan·예상 chunk·receipt
chunk·검증·완결·terminal 증거). generation은 남는다.
지우지 않는 것: 미결, 최근 종료, scope 현재 소유, head·승인 inventory·snapshot이 가리키거나 일별
checkpoint가 아직 읽지 않은 generation의 attempt, 남은 artifact의 receipt.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from kortravelweather.export_attempt_retention import prune_export_attempts
from kortravelweather.repository import WeatherRepository

NOW = datetime(2026, 12, 12, 3, 0, tzinfo=UTC)
OLD = NOW - timedelta(days=10)
RECENT = NOW - timedelta(days=2)
CHILDREN = (
    "weather_export_scope_plans", "weather_export_expected_chunks", "weather_export_chunks",
    "weather_export_validated_chunks", "weather_export_source_closures",
    "weather_export_terminal_evidence",
)


@pytest.fixture
def repository(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    with repository.engine.begin() as connection:
        connection.execute(text(
            "TRUNCATE weather_export_attempts, weather_export_scope_plans, "
            "weather_export_generations, weather_export_heads, weather_export_scope_owners, "
            "weather_export_snapshots, weather_export_approved_locations, "
            "weather_export_artifacts, weather_daily_summary_progress, weather_sync_runs CASCADE"
        ))
    yield repository
    repository.engine.dispose()


def _run(connection, started_at: datetime) -> str:
    run_id = f"run-{uuid.uuid4().hex[:12]}"
    connection.execute(text(
        "INSERT INTO weather_sync_runs (run_id, provider, dataset_key, status, started_at, "
        "finished_at) VALUES (:id, 'p', 'd', 'success', :at, :at)"
    ), {"id": run_id, "at": started_at})
    return run_id


def _attempt(connection, run_id, *, at, status="sealed", published=True) -> str:
    """attempt 하나와 모든 수령 행. 반환은 attempt_id."""
    attempt_id, scope = str(uuid.uuid4()), uuid.uuid4().hex * 2
    connection.execute(text(
        "INSERT INTO weather_export_attempts (attempt_id, run_id, owner_id, scope_key, "
        "execution_mode, planned_sources, plan_digest, status, plan_closed_at, sealed_at, "
        "published_at, created_at) VALUES (:id, :run, :owner, 'scope', 'native', "
        "CAST(:planned AS json), repeat('0', 64), :status, :at, :sealed, :published, :at)"
    ), {
        "id": attempt_id, "run": run_id, "owner": str(uuid.uuid4()),
        "planned": json.dumps([scope]), "status": status, "at": at,
        "sealed": at if status == "sealed" else None, "published": at if published else None,
    })
    connection.execute(text(
        "INSERT INTO weather_export_scope_plans (attempt_id, source_scope, namespace, descriptor, "
        "bound_at) VALUES (:id, :scope, :scope, '{}', :at)"
    ), {"id": attempt_id, "scope": scope, "at": at})
    connection.execute(text(
        "INSERT INTO weather_export_expected_chunks (attempt_id, chunk_key, source_scopes, "
        "input_point_count, input_digest) VALUES (:id, 'c0', CAST(:scopes AS json), 1, "
        "repeat('0', 64))"
    ), {"id": attempt_id, "scopes": json.dumps([scope])})
    connection.execute(text(
        "INSERT INTO weather_export_chunks (attempt_id, chunk_key, artifact_digest, byte_count, "
        "point_count, covered_sources, source_collected_at, recorded_at) VALUES (:id, 'c0', "
        ":digest, 1, 1, CAST(:scopes AS json), :at, :at)"
    ), {"id": attempt_id, "digest": _digest(attempt_id), "scopes": json.dumps([scope]),
        "at": at})
    connection.execute(text(
        "INSERT INTO weather_export_validated_chunks (attempt_id, chunk_key, artifact_digest, "
        "validated_at) VALUES (:id, 'c0', :digest, :at)"
    ), {"id": attempt_id, "digest": _digest(attempt_id), "at": at})
    connection.execute(text(
        "INSERT INTO weather_export_source_closures (attempt_id, source_scope, chunk_keys) "
        "VALUES (:id, :scope, '[\"c0\"]')"
    ), {"id": attempt_id, "scope": scope})
    connection.execute(text(
        "INSERT INTO weather_export_terminal_evidence (attempt_id, run_id, execution_mode, "
        "seal_digest, checked_at) VALUES (:id, :run, 'native', repeat('0', 64), :at)"
    ), {"id": attempt_id, "run": run_id, "at": at})
    return attempt_id


def _digest(attempt_id: str) -> str:
    return (attempt_id.replace("-", "") * 2)[:64]


def _generation(connection, attempt_id, *, at) -> str:
    generation_id = str(uuid.uuid4())
    connection.execute(text(
        "INSERT INTO weather_export_generations (generation_id, attempt_id, owner_id, "
        "seal_digest, namespace, data_revision_at, source_collected_at, content_digest, "
        "point_count, created_at) VALUES (:g, :a, 'o', repeat('0', 64), :ns, :at, :at, "
        "repeat('0', 64), 1, :at)"
    ), {"g": generation_id, "a": attempt_id, "ns": uuid.uuid4().hex * 2, "at": at})
    return generation_id


def _checkpoint(connection, at) -> None:
    connection.execute(text(
        "INSERT INTO weather_daily_summary_progress (progress_id, published_at, generation_id, "
        "updated_at) VALUES (1, :at, 'ffffffff-ffff-ffff-ffff-ffffffffffff', :at)"
    ), {"at": at})


def _remaining(connection, attempt_id) -> dict[str, int]:
    return {
        table: connection.scalar(text(
            f"SELECT count(*) FROM {table} WHERE attempt_id = :id"
        ), {"id": attempt_id})
        for table in ("weather_export_attempts", *CHILDREN)
    }


def test_old_terminal_attempts_go_with_every_receipt_row(repository) -> None:
    with repository.engine.begin() as connection:
        _checkpoint(connection, NOW)
        run = _run(connection, OLD)
        failed = _attempt(connection, run, at=OLD, status="failed", published=False)
        published = _attempt(connection, run, at=OLD)
        generation = _generation(connection, published, at=OLD)
    report = prune_export_attempts(repository, now=NOW)
    assert report["deleted"] == 2 and report["complete"]
    with repository.engine.connect() as connection:
        for attempt_id in (failed, published):
            assert set(_remaining(connection, attempt_id).values()) == {0}
        # 공개 성공 증거(generation)는 attempt와 따로 남는다.
        assert connection.scalar(text(
            "SELECT count(*) FROM weather_export_generations WHERE generation_id = :g"
        ), {"g": generation}) == 1


def test_attempts_that_are_still_read_or_in_flight_stay(repository) -> None:
    with repository.engine.begin() as connection:
        _checkpoint(connection, OLD + timedelta(hours=1))
        run = _run(connection, OLD)
        keep = {
            "preparing": _attempt(connection, run, at=OLD, status="preparing", published=False),
            "sealed_unpublished": _attempt(connection, run, at=OLD, published=False),
        }
        recent_run = _run(connection, RECENT)
        keep["recent"] = _attempt(connection, recent_run, at=RECENT, status="failed",
                                  published=False)
        keep["owner"] = _attempt(connection, run, at=OLD, status="failed", published=False)
        connection.execute(text(
            "INSERT INTO weather_export_scope_owners (source_scope, owner_epoch, "
            "active_attempt_id) VALUES (repeat('a', 64), 1, :id)"
        ), {"id": keep["owner"]})
        keep["head"] = _attempt(connection, run, at=OLD)
        head_generation = _generation(connection, keep["head"], at=OLD)
        connection.execute(text(
            "INSERT INTO weather_export_heads (namespace, source_scope, generation_id, version, "
            "data_revision_at, content_digest, source_collected_at) SELECT namespace, "
            "repeat('b', 64), generation_id, 1, data_revision_at, content_digest, "
            "source_collected_at FROM weather_export_generations WHERE generation_id = :g"
        ), {"g": head_generation})
        keep["inventory"] = _attempt(connection, run, at=OLD)
        inventory_generation = _generation(connection, keep["inventory"], at=OLD)
        connection.execute(text(
            "INSERT INTO weather_export_approved_locations (provider, dataset_key, location_id, "
            "namespace, generation_id, source_scope, latitude, longitude, source_collected_at, "
            "published_at) VALUES ('p', 'd', 'loc', repeat('c', 64), :g, repeat('c', 64), 37, "
            "127, :at, :at)"
        ), {"g": inventory_generation, "at": OLD})
        keep["snapshot"] = _attempt(connection, run, at=OLD)
        snapshot_generation = _generation(connection, keep["snapshot"], at=OLD)
        connection.execute(text(
            "INSERT INTO weather_export_snapshots (snapshot_id, manifest_digest, manifest, "
            "data_revision_at, created_at, expires_at) VALUES ('s1', repeat('d', 64), '{}', "
            ":at, :at, :at)"
        ), {"at": OLD})
        connection.execute(text(
            "INSERT INTO weather_export_snapshot_refs (snapshot_id, ordinal, generation_id) "
            "VALUES ('s1', 0, :g)"
        ), {"g": snapshot_generation})
        # 일별 checkpoint(OLD + 1시간) 뒤에 공개된 generation은 아직 읽히지 않았다.
        keep["daily_unread"] = _attempt(connection, run, at=OLD)
        _generation(connection, keep["daily_unread"], at=OLD + timedelta(hours=2))
        keep["artifact"] = _attempt(connection, run, at=OLD, status="failed", published=False)
        payload = b"x"
        connection.execute(text(
            "INSERT INTO weather_export_artifacts (digest, payload, byte_count, point_count, "
            "created_at) VALUES (encode(sha256(:p), 'hex'), :p, 1, 1, :at)"
        ), {"p": payload, "at": OLD})
        connection.execute(text(
            "UPDATE weather_export_chunks SET artifact_digest = encode(sha256(:p), 'hex') "
            "WHERE attempt_id = :id"
        ), {"p": payload, "id": keep["artifact"]})
        gone = _attempt(connection, run, at=OLD, status="failed", published=False)
    report = prune_export_attempts(repository, now=NOW)
    assert report["deleted"] == 1
    with repository.engine.connect() as connection:
        assert set(_remaining(connection, gone).values()) == {0}
        for reason, attempt_id in keep.items():
            assert set(_remaining(connection, attempt_id).values()) == {1}, reason


def test_no_daily_checkpoint_keeps_every_published_attempt(repository) -> None:
    with repository.engine.begin() as connection:
        run = _run(connection, OLD)
        published = _attempt(connection, run, at=OLD)
        _generation(connection, published, at=OLD)
    assert prune_export_attempts(repository, now=NOW)["deleted"] == 0


def test_batches_commit_and_the_run_cap_stops_early(repository) -> None:
    with repository.engine.begin() as connection:
        ids = []
        for day in range(3):
            run = _run(connection, OLD - timedelta(days=day))
            ids += [_attempt(connection, run, at=OLD, status="failed", published=False)
                    for _ in range(3)]
    capped = prune_export_attempts(repository, now=NOW, batch_size=2, max_attempts=5, run_page=1)
    assert capped["deleted"] == 5 and not capped["complete"]
    rest = prune_export_attempts(repository, now=NOW, batch_size=2, run_page=1)
    assert rest["deleted"] == 4 and rest["complete"] and rest["batches"] >= 4
    with repository.engine.connect() as connection:
        assert connection.scalar(text("SELECT count(*) FROM weather_export_attempts")) == 0


def test_guards() -> None:
    with pytest.raises(ValueError):
        prune_export_attempts(object(), retention=timedelta(hours=1))
    with pytest.raises(ValueError):
        prune_export_attempts(object(), now=datetime(2026, 12, 12))


def test_failed_attempts_count_seven_days_from_retirement(repository) -> None:
    """7일 넘게 미결이던 attempt가 방금 퇴역했으면 퇴역 시각부터 센다(``failed_at``)."""
    with repository.engine.begin() as connection:
        run = _run(connection, OLD)
        retired_now = _attempt(connection, run, at=OLD, status="failed", published=False)
        connection.execute(text(
            "UPDATE weather_export_attempts SET failed_at = :at WHERE attempt_id = :id"
        ), {"at": RECENT, "id": retired_now})
        retired_long_ago = _attempt(connection, run, at=OLD, status="failed", published=False)
        connection.execute(text(
            "UPDATE weather_export_attempts SET failed_at = :at WHERE attempt_id = :id"
        ), {"at": OLD, "id": retired_long_ago})
    assert prune_export_attempts(repository, now=NOW)["deleted"] == 1
    with repository.engine.connect() as connection:
        assert _remaining(connection, retired_now)["weather_export_attempts"] == 1
        assert _remaining(connection, retired_long_ago)["weather_export_attempts"] == 0


def test_retiring_records_the_failure_time(repository) -> None:
    from kortravelweather.export_collector import _publisher_heads, _retire

    with repository.engine.begin() as connection:
        run = _run(connection, OLD)
        attempt_id = _attempt(connection, run, at=OLD, published=False)
    heads = _publisher_heads(repository)
    with heads._transaction() as session:
        _retire(session, heads, [attempt_id], "SUPERSEDED")
    with repository.engine.connect() as connection:
        status, failed_at = connection.execute(text(
            "SELECT status, failed_at FROM weather_export_attempts WHERE attempt_id = :id"
        ), {"id": attempt_id}).one()
    assert status == "failed" and failed_at is not None


def test_a_statement_timeout_halves_the_batch_and_continues(repository, monkeypatch) -> None:
    from sqlalchemy.exc import OperationalError

    from kortravelweather import export_attempt_retention as retention

    with repository.engine.begin() as connection:
        run = _run(connection, OLD)
        for _ in range(3):
            _attempt(connection, run, at=OLD, status="failed", published=False)
    real, calls = retention._batch, []

    class Timeout(Exception):
        sqlstate = "57014"

    def flaky(session, runs, cutoff, limit):
        calls.append(limit)
        if len(calls) == 1:
            raise OperationalError("DELETE", {}, Timeout())
        return real(session, runs, cutoff, limit)

    monkeypatch.setattr(retention, "_batch", flaky)
    report = prune_export_attempts(repository, now=NOW, batch_size=1000)
    assert report["deleted"] == 3 and report["timeouts"] == 1
    assert calls[:2] == [1000, 500] and report["batch_size"] == 500


def test_a_capped_run_resumes_from_where_it_stopped(repository) -> None:
    from kortravelweather.export_attempt_retention import parse_resume

    with repository.engine.begin() as connection:
        for day in range(3):
            run = _run(connection, OLD - timedelta(days=day))
            for _ in range(2):
                _attempt(connection, run, at=OLD, status="failed", published=False)
    first = prune_export_attempts(repository, now=NOW, max_attempts=3, run_page=1)
    assert first["deleted"] == 3 and not first["complete"] and first["resume_after"]
    rest = prune_export_attempts(
        repository, now=NOW, run_page=1, after=parse_resume(first["resume_after"]),
    )
    assert rest["deleted"] == 3 and rest["complete"] and rest["resume_after"] is None
    assert parse_resume(["not a time", "run"]) is None and parse_resume(None) is None


def test_an_in_flight_snapshot_reference_keeps_the_attempt(repository) -> None:
    """발급 중(미commit)인 snapshot이 ref를 넣은 generation은 잠겨 있어 건너뛴다."""
    from kortravelweather.export_snapshot_refs import insert_snapshot_refs
    from kortravelweather.export_snapshots import export_snapshot_tables
    from kortravelweather.repository import Base

    with repository.engine.begin() as connection:
        _checkpoint(connection, NOW)
        run = _run(connection, OLD)
        published = _attempt(connection, run, at=OLD)
        generation = _generation(connection, published, at=OLD)
    snapshots, refs = export_snapshot_tables(Base.metadata)
    issuing = repository.engine.connect()
    transaction = issuing.begin()
    try:
        issuing.execute(text(
            "INSERT INTO weather_export_snapshots (snapshot_id, manifest_digest, manifest, "
            "data_revision_at, created_at, expires_at) VALUES ('s-in-flight', repeat('e', 64), "
            "'{}', now(), now(), now() + interval '15 minutes')"
        ))
        insert_snapshot_refs(issuing, refs, "s-in-flight", [generation])
        report = prune_export_attempts(repository, now=NOW)
        assert report["deleted"] == 0 and report["kept_in_flight"] == 1
        transaction.commit()
    finally:
        issuing.close()
    # 발급이 commit된 뒤에는 ref가 attempt를 지킨다.
    assert prune_export_attempts(repository, now=NOW)["deleted"] == 0


def test_an_issue_after_the_prune_locked_the_generation_is_rolled_back(repository) -> None:
    """정리가 generation을 먼저 잠그고 plan을 지우면, 기다리던 발급은 plan 유실로 되돌린다."""
    import threading

    from kortravelweather.export_snapshot_refs import ReferencedPlanMissing, insert_snapshot_refs
    from kortravelweather.export_snapshots import export_snapshot_tables
    from kortravelweather.repository import Base

    with repository.engine.begin() as connection:
        run = _run(connection, OLD)
        published = _attempt(connection, run, at=OLD)
        generation = _generation(connection, published, at=OLD)
    _, refs = export_snapshot_tables(Base.metadata)
    outcome: list[BaseException | None] = []

    def issue():
        with repository.engine.connect() as connection:
            try:
                with connection.begin():
                    connection.execute(text(
                        "INSERT INTO weather_export_snapshots (snapshot_id, manifest_digest, "
                        "manifest, data_revision_at, created_at, expires_at) VALUES ('s-late', "
                        "repeat('f', 64), '{}', now(), now(), now() + interval '15 minutes')"
                    ))
                    insert_snapshot_refs(connection, refs, "s-late", [generation])
                outcome.append(None)
            except ReferencedPlanMissing as exc:
                outcome.append(exc)

    with repository.engine.connect() as pruning, pruning.begin():
        pruning.execute(text(
            "SELECT 1 FROM weather_export_generations WHERE generation_id = :g FOR UPDATE"
        ), {"g": generation})
        worker = threading.Thread(target=issue)
        worker.start()
        worker.join(timeout=1.0)
        assert worker.is_alive()  # FK 검사가 정리의 잠금을 기다린다.
        pruning.execute(text(
            "DELETE FROM weather_export_scope_plans WHERE attempt_id = :id"
        ), {"id": published})
    worker.join(timeout=10)
    assert len(outcome) == 1 and isinstance(outcome[0], ReferencedPlanMissing)
    with repository.engine.connect() as connection:
        assert connection.scalar(text(
            "SELECT count(*) FROM weather_export_snapshots WHERE snapshot_id = 's-late'"
        )) == 0
