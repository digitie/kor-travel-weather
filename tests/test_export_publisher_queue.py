"""pending 인덱스와 기존 성공 publication 시각의 migration 정합성."""

import json
import re
import uuid
from datetime import UTC, datetime

import pytest
import test_export_publisher_recovery as fixtures
from alembic.config import Config
from sqlalchemy import event, inspect, literal, select, text

from alembic import command
from kortravelweather.export_collector import publish_pending_exports
from kortravelweather.export_heads import ExportHeads
from kortravelweather.settings import get_settings

publisher_repository = fixtures.publisher_repository
clear_exports = fixtures.clear_exports


PUBLISHED, PENDING, LIMIT = 5000, 200, 2


def _nodes(node):
    yield node
    for child in node.get("Plans", []):
        yield from _nodes(child)


def _assert_walks_only_the_pending_index(plan):
    """미결 색인을 ``attempt_id`` 순서로 걷고 ``limit``에서 멈춘다. 발행 이력은 읽지 않는다."""
    nodes = list(_nodes(plan))
    assert "Sort" not in {node["Node Type"] for node in nodes}
    # 표를 다른 길로 한 번 더 읽어도 드러나게, 이 표를 읽는 node 전부를 본다.
    (attempts,) = [n for n in nodes if n.get("Relation Name") == "weather_export_attempts"]
    assert attempts["Index Name"] == "ix_weather_export_attempts_pending_ids"
    # publisher는 다음 쪽이 있는지 보려고 하나 더 읽는다.
    assert attempts["Actual Loops"] == 1 and attempts["Actual Rows"] == LIMIT + 1
    assert attempts.get("Rows Removed by Filter", 0) == 0
    (generations,) = [
        n for n in nodes if n.get("Relation Name") == "weather_export_generations"
    ]
    assert generations["Index Name"] == "weather_export_generations_attempt_id_key"
    assert generations["Actual Loops"] == LIMIT + 1 and generations["Actual Rows"] == 0
    assert plan["Actual Rows"] == LIMIT + 1


# 앞선 시험이 남긴 run 수와 autovacuum 시점에 따라 ``weather_sync_runs``의 통계가 달라진다.
# 통계가 없을 때와 있을 때 모두 같은 길이어야 한다.
@pytest.mark.parametrize("run_statistics", [False, True], ids=["runs-unanalyzed", "runs-analyzed"])
def test_five_thousand_published_attempts_do_not_enter_pending_history_scan(
    publisher_repository, tmp_path, run_statistics,
):
    repo, clock = publisher_repository, datetime.now(UTC)
    heads = ExportHeads(repo)
    if run_statistics:
        for _ in range(200):
            other = repo.start_sync_run(provider="test-index", dataset_key="other")
            repo.finish_sync_run(other.run_id, status="success")
    run = repo.start_sync_run(provider="test-index", dataset_key="synthetic")
    repo.finish_sync_run(run.run_id, status="success")
    attempts, generations = [], []
    for i in range(PUBLISHED + PENDING):
        published, attempt_id, owner = i < PUBLISHED, str(uuid.uuid4()), str(uuid.uuid4())
        attempts.append(dict(
            attempt_id=attempt_id, owner_id=owner, run_id=run.run_id,
            scope_key="synthetic", execution_mode="native", planned_sources=["0" * 64],
            plan_digest="0" * 64, status="sealed" if published else "preparing",
            created_at=clock, published_at=clock if published else None,
        ))
        if published:
            generations.append(dict(
                generation_id=str(uuid.uuid4()), attempt_id=attempt_id, owner_id=owner,
                seal_digest="0" * 64, namespace="0" * 64, data_revision_at=clock,
                source_collected_at=clock, content_digest="0" * 64, point_count=1,
                created_at=clock,
            ))
    with repo.engine.begin() as connection:
        connection.execute(heads.lifecycle.attempts.insert(), attempts)
        connection.execute(heads.generations.insert(), generations)
        tables = [heads.lifecycle.attempts.name, heads.generations.name, heads.plans.name]
        for name in tables + ["weather_sync_runs"] * run_statistics:
            connection.execute(text(f"ANALYZE {name}"))
    captured, settings = [], []

    def capture(connection, cursor, statement, parameters, context, executemany):
        if statement.startswith("SET LOCAL"):
            settings.append(statement)
        if "plan_id" in statement and "weather_export_attempts.pending" in statement:
            captured.append((statement, parameters, list(settings)))

    def forget(connection):
        settings.clear()

    event.listen(repo.engine, "begin", forget)
    event.listen(repo.engine, "before_cursor_execute", capture)
    try:
        result = publish_pending_exports(repo, tmp_path, limit=LIMIT)
    finally:
        event.remove(repo.engine, "before_cursor_execute", capture)
        event.remove(repo.engine, "begin", forget)
    assert result.processed == LIMIT and result.results == {"NOT_READY": LIMIT}
    assert len(captured) == 1
    # publisher는 이 조회의 거래에서 planner 설정(``enable_sort = off``)을 바꾼다. 같은 설정으로
    # 보지 않으면 운영과 다른 계획을 시험하고, 결과가 앞선 시험이 남긴 통계에 따라 갈린다.
    local_settings = captured[0][2]
    with repo.engine.begin() as connection:
        for setting in local_settings:
            connection.exec_driver_sql(setting)
        plan = connection.exec_driver_sql(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + captured[0][0], captured[0][1],
        ).scalar_one()[0]["Plan"]

    _assert_walks_only_the_pending_index(plan)
    # 빈번한 microbatch에서도 generic prepared plan이 전체 성공 이력으로
    # 되돌아가지 않아야 한다. 실제 publisher SQL/parameters를 그대로 재사용한다.
    names = list(dict.fromkeys(re.findall(r"%\((\w+)\)s", captured[0][0])))
    prepared = captured[0][0]
    for ordinal, name in enumerate(names, start=1):
        prepared = prepared.replace(f"%({name})s", f"${ordinal}")
    with repo.engine.begin() as connection:
        for setting in local_settings:
            connection.exec_driver_sql(setting)
        connection.execute(text("SET LOCAL plan_cache_mode = force_generic_plan"))
        connection.exec_driver_sql("PREPARE weather_publisher_pending AS " + prepared)
        try:
            arguments = ",".join(str(literal(captured[0][1][name]).compile(
                dialect=connection.dialect, compile_kwargs={"literal_binds": True},
            )) for name in names)
            generic = connection.exec_driver_sql(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE "
                f"weather_publisher_pending({arguments})"
            ).scalar_one()[0]["Plan"]
        finally:
            connection.exec_driver_sql("DEALLOCATE weather_publisher_pending")
    _assert_walks_only_the_pending_index(generic)
    (tmp_path / "publisher-pending-explain.json").write_text(
        json.dumps({"custom": plan, "generic": generic}, indent=2), encoding="utf-8",
    )


def test_publication_marker_is_atomic_and_migration_backfills_exact_success_clock(
    publisher_repository, tmp_path, monkeypatch,
):
    repo = publisher_repository
    heads, identity, capture, *_ = fixtures.candidate(repo, tmp_path, monkeypatch)
    assert heads.promote(identity, capture.artifacts) == "PUBLISHED"
    with repo.engine.connect() as connection:
        published = connection.scalar(select(heads.generations.c.created_at).where(
            heads.generations.c.attempt_id == identity.attempt_id,
        ))
    assert fixtures.state(repo, heads, identity)[0]["published_at"] == published
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_DATABASE_URL",
                       repo.engine.url.render_as_string(hide_password=False))
    get_settings.cache_clear()
    config = Config("alembic.ini")
    try:
        command.downgrade(config, "0031_external_export_cohorts")
        assert "published_at" not in {
            column["name"] for column in inspect(repo.engine).get_columns("weather_export_attempts")
        }
        command.upgrade(config, "head")
        assert fixtures.state(repo, heads, identity)[0]["published_at"] == published
        assert fixtures.state(repo, heads, identity)[0]["status"] == "sealed"
        index = next(item for item in inspect(repo.engine).get_indexes("weather_export_attempts")
                     if item["name"] == "ix_weather_export_attempts_pending_ids")
        assert index["column_names"] == ["attempt_id"]
        assert index["dialect_options"]["postgresql_where"] == "pending"
        command.upgrade(config, "head")  # 이미 수용한 revision의 재실행은 no-op이다.
    finally:
        get_settings.cache_clear()


def test_publication_marker_failure_rolls_back_generation_and_head(
    publisher_repository, tmp_path, monkeypatch,
):
    repo = publisher_repository
    heads, identity, capture, *_ = fixtures.candidate(repo, tmp_path, monkeypatch)

    def reject_marker(connection, cursor, statement, parameters, context, executemany):
        if statement.startswith("UPDATE weather_export_attempts SET published_at"):
            raise RuntimeError("synthetic marker failure")

    event.listen(repo.engine, "before_cursor_execute", reject_marker)
    try:
        with pytest.raises(RuntimeError, match="synthetic marker failure"):
            heads.promote(identity, capture.artifacts)
    finally:
        event.remove(repo.engine, "before_cursor_execute", reject_marker)
    with repo.engine.connect() as connection:
        assert connection.scalar(select(heads.generations.c.generation_id)) is None
        assert connection.scalar(select(heads.heads.c.generation_id)) is None
    assert fixtures.state(repo, heads, identity)[0]["published_at"] is None
    assert heads.promote(identity, capture.artifacts) == "PUBLISHED"
