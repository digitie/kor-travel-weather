"""소유 테스트 PostgreSQL에서만 실행하는 단기예보 보존·재입장 회귀(ADR-105, ADR-110)."""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import event, func, select, text

from kortravelweather import repository as module
from kortravelweather.models import WeatherLocation, WeatherValue
from kortravelweather.repository import (
    SourceRecordRow,
    WeatherCurrentValueRow,
    WeatherRepository,
    WeatherValueRow,
    _ResolvedFact,
)
from kortravelweather.retention import ShortForecastPartitionRetained


@pytest.fixture
def repository(weather_test_database_url):
    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    yield repo
    repo.engine.dispose()


NOW = datetime(2026, 10, 16, 12, tzinfo=UTC)


def _value(valid_at, **changes):
    values = dict(
        location_id="retention-local", provider="python-kma-api",
        dataset_key="kma_short_forecast", weather_domain="kma_short_forecast",
        forecast_style="short", metric_key="TMP", value_number=1,
        valid_at=valid_at, target_at=valid_at,
        issued_at=NOW - timedelta(days=10), known_at=NOW, collected_at=NOW,
        source_record_key="retention-" + valid_at.isoformat(),
    )
    values.update(changes)
    return WeatherValue(**values)



def _record(repository, *values):
    for value in values:
        repository.record_source(
            source_record_key=value.source_record_key, provider=value.provider,
            dataset_key=value.dataset_key, source_entity_type="retention-fixture",
            source_entity_id=value.location_id, payload={"fixture": value.source_record_key},
            fetched_at=value.known_at,
        )

def test_old_known_partition_keeps_future_fact_pointer_and_source(repository, monkeypatch):
    from kortravelweather.partitions import ensure_partitions, kst_midnight, partition_name

    repository.upsert_location(WeatherLocation(
        location_id="retention-local", name="미래보존", latitude=37, longitude=127,
    ))
    old = NOW - timedelta(days=20)
    future = _value(
        NOW + timedelta(days=100), known_at=old, collected_at=old,
        issued_at=old - timedelta(days=1),
    )
    monkeypatch.setattr(module, "kst_now", lambda: old)
    with repository.engine.begin() as connection:
        ensure_partitions(connection, start=old.date(), end=old.date() + timedelta(days=1))
    _record(repository, future)
    assert repository.upsert_values([future]) == 1
    name = partition_name(old.date())
    # 실제 old-known fact를 보유한 dated partition의 DETACH/DROP 모두 거절한다.
    monkeypatch.setattr(module, "kst_now", lambda: NOW)
    with repository.engine.begin() as connection:
        connection.execute(text(f"LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE"))
        with pytest.raises(ShortForecastPartitionRetained):
            WeatherRepository._preserve_short_forecast_partition(connection, name)
    # 전역 known_at pointer 정리의 정확 SQL 경로도 미래 fact를 보존한다.
    monkeypatch.setattr(repository, "_extend_forward_window", lambda **kwargs: ([], [], None))
    monkeypatch.setattr(module, "forward_partition_days", lambda *args, **kwargs: 0)
    monkeypatch.setattr(repository, "_validate_fact_foreign_keys", lambda: True)
    report = repository.purge_expired_history(retention_days=7)
    assert name in report.partitions_retained_short_forecast
    with repository._session_factory() as session:
        assert session.scalar(select(func.count()).select_from(WeatherValueRow)) == 1
        assert session.scalar(select(func.count()).select_from(WeatherCurrentValueRow)) == 1
        assert session.scalar(select(func.count()).select_from(SourceRecordRow)) == 1
    assert kst_midnight(old.date()) < NOW - timedelta(days=7)


def test_future_late_reentry_preserves_source_clock_and_replay_pair(repository, monkeypatch):
    from kortravelweather.partitions import (
        DEFAULT_FLOOR_CONSTRAINT,
        DEFAULT_PARTITION,
        add_default_floor,
        dated_partition_bounds,
        default_partition_floor,
        validate_default_floor,
    )

    repository.upsert_location(WeatherLocation(
        location_id="retention-local", name="재입장시험", latitude=37, longitude=127,
    ))
    with repository.engine.begin() as connection:
        original_floor = default_partition_floor(connection)
        bounds = dated_partition_bounds(connection)
        floor = min(lower for lower, _ in bounds) - timedelta(days=30)
        # 재입장 시각(kst_now)은 dated partition 안이어야 한다. create_schema는 실제 오늘
        # 기준 ±3일만 만들므로 고정 NOW(2026-10-16)는 10-20부터 그 범위를 벗어났다.
        now = min(lower for lower, _ in bounds) + timedelta(hours=12)
        connection.execute(text(
            f"ALTER TABLE {DEFAULT_PARTITION} DROP CONSTRAINT IF EXISTS "
            f"{DEFAULT_FLOOR_CONSTRAINT}"
        ))
        add_default_floor(connection, floor)
        validate_default_floor(connection)
    monkeypatch.setattr(module, "kst_now", lambda: now)
    try:
        for label, clock, replay, reentered in (
            ("first-default", floor - timedelta(days=1), False, False),
            ("old-replay", floor - timedelta(days=2), True, False),
            ("first-gap", floor + timedelta(days=10), False, True),
            ("replay-gap", floor + timedelta(days=11), True, True),
        ):
            item = _value(
                now + timedelta(days=100), source_record_key=label, known_at=clock,
                collected_at=clock, issued_at=clock - timedelta(hours=1), payload={"raw": label},
            )
            record = dict(
                source_record_key=label, provider=item.provider, dataset_key=item.dataset_key,
                source_entity_type="retention-fixture", source_entity_id=item.location_id,
                payload={"raw": label}, fetched_at=clock,
            )
            if replay:
                repository.record_source(**record)
            assert repository.ingest_batch(
                source_records=[] if replay else [record], values=[item],
            ) == 1
            expected = now if reentered else clock
            # 새 wall clock이나 늦은 replay도 동일 pair를 재사용해야 한다.
            monkeypatch.setattr(module, "kst_now", lambda: now + timedelta(hours=1))
            assert repository.upsert_values([item]) == 0
            with pytest.raises(ValueError, match="immutable weather fact"):
                repository.upsert_values([item.model_copy(update={"value_number": 999})])
            with repository._session_factory() as session:
                rows = session.scalars(select(WeatherValueRow).where(
                    WeatherValueRow.source_record_key == label,
                )).all()
                assert len(rows) == 1
                row = rows[0]
                assert row.known_at == expected and row.collected_at == clock
                assert row.issued_at == item.issued_at and row.valid_at == item.valid_at
                assert row.payload == item.payload
                source = session.get(SourceRecordRow, label)
                assert source.fetched_at == clock and source.payload == record["payload"]
            monkeypatch.setattr(module, "kst_now", lambda: now)
    finally:
        with repository.engine.begin() as connection:
            connection.execute(text(
                f"ALTER TABLE {DEFAULT_PARTITION} DROP CONSTRAINT {DEFAULT_FLOOR_CONSTRAINT}"
            ))
            if original_floor is not None:
                add_default_floor(connection, original_floor)
                validate_default_floor(connection)

@pytest.mark.parametrize(("retained", "versions", "requested"), [
    (0, 0, 3), (2, 1, 3), (2, 3, 3), (2, 3, 1001),
])
def test_retained_lookup_preserves_full_earliest_row_and_missing_batch(
    repository, monkeypatch, retained, versions, requested,
):
    """실제 복합 PK에서 전체행 기준 조회와 동일하며 1000개 경계도 누락하지 않는다."""
    repository.upsert_location(WeatherLocation(
        location_id="retention-local", name="최초행조회", latitude=37, longitude=127,
    ))
    monkeypatch.setattr(module, "kst_now", lambda: NOW - timedelta(days=1))
    values = [
        _value(NOW + timedelta(days=100), source_record_key=f"lookup-{index}",
               payload={"raw": [index, {"unicode": "단기예보", "pad": "x" * 1024}]})
        for index in range(retained)
    ]
    _record(repository, *values)
    assert repository.upsert_values(values) == retained
    with repository._session_factory.begin() as session:
        originals = session.scalars(select(WeatherValueRow).order_by(
            WeatherValueRow.value_id,
        )).all()
        # 동일 ID의 더 늦은 표현도 있으면 최초 clock의 전체 행만 선택해야 한다.
        for row in originals:
            for version in range(1, versions):
                fields = {column.name: getattr(row, column.name)
                          for column in WeatherValueRow.__table__.columns}
                fields["known_at"] = row.known_at + timedelta(days=version)
                fields["payload"] = {"later": version}
                session.add(WeatherValueRow(**fields))

    with repository._session_factory() as session:
        ids = [row.value_id for row in originals]
        ids += [f"missing-{index:04d}" for index in range(requested - len(ids))]
        baseline = session.scalars(select(WeatherValueRow).where(
            WeatherValueRow.value_id.in_(ids),
        ).distinct(WeatherValueRow.value_id).order_by(
            WeatherValueRow.value_id, WeatherValueRow.known_at,
        )).all()
        expected = {
            (row.value_id, row.known_at): {
                column.name: getattr(row, column.name)
                for column in WeatherValueRow.__table__.columns
            } for row in baseline
        }
        facts = [
            _ResolvedFact(
                _value(NOW + timedelta(days=100)), "lookup-source", value_id,
                NOW + timedelta(days=100), NOW - timedelta(days=20),
                NOW - timedelta(days=20), True,
            ) for value_id in ids
        ]
        statements = []

        def count_statement(connection, cursor, statement, parameters, context, many):
            statements.append(statement)

        stored = {}
        event.listen(repository.engine, "before_cursor_execute", count_statement)
        try:
            result = WeatherRepository._readmit_retained_short_session(
                session, facts, stored, catalog=(None, []),
                admitted_at=NOW, short_cutoff=NOW - timedelta(hours=6),
            )
            actual = {
                pair: {column.name: getattr(row, column.name)
                       for column in WeatherValueRow.__table__.columns}
                for pair, row in stored.items()
            }
            # 전체 payload 접근 뒤에도 lazy SELECT가 추가되지 않아야 한다.
            assert len(statements) == (requested + 999) // 1000
        finally:
            event.remove(repository.engine, "before_cursor_execute", count_statement)
        assert actual == expected
        assert [fact.value_id for fact in result] == ids
        by_id = {row.value_id: row for row in baseline}
        for fact in result:
            assert fact.known_at == (
                by_id[fact.value_id].known_at if fact.value_id in by_id
                else NOW - timedelta(days=20)
            )


def test_a_readmitted_row_days_after_the_first_fetch_is_still_found(repository, monkeypatch):
    """재입장 조회 범위(첫 수신 ~ 배치 시각+1h) 안에서 며칠 뒤 재입장된 행을 찾는다.

    원천은 T0에 처음 받았고, 그 fact는 원 clock의 partition이 없어 며칠 뒤(T1) 재입장됐다. 다음
    replay는 fact의 ``known_at``이 T0인 채로 오며, 조회는 ``known_at >= T0``인 partition만 읽어 T1
    행을 찾아야 한다.
    """
    repository.upsert_location(WeatherLocation(
        location_id="retention-local", name="재입장범위", latitude=37, longitude=127,
    ))
    now = datetime.now(UTC)
    first_fetch = now - timedelta(days=2, hours=3)
    readmitted = now - timedelta(hours=20)
    item = _value(
        now + timedelta(days=1), source_record_key="readmit-window", known_at=readmitted,
        collected_at=readmitted, issued_at=readmitted - timedelta(hours=1),
    )
    _record(repository, item)
    monkeypatch.setattr(module, "kst_now", lambda: readmitted)
    assert repository.upsert_values([item]) == 1
    with repository._session_factory() as session:
        row = session.scalars(select(WeatherValueRow)).one()
        value_id, stored_known = row.value_id, row.known_at
    assert stored_known == readmitted
    statements = []

    def capture(connection, cursor, statement, parameters, context, many):
        if "retained_short_first_keys" in statement:
            statements.append(statement)

    fact = _ResolvedFact(item, "readmit-window", value_id, item.target_at, first_fetch,
                         first_fetch, True)
    event.listen(repository.engine, "before_cursor_execute", capture)
    try:
        with repository._session_factory() as session:
            catalog = WeatherRepository._retention_catalog(session)
            stored = {}
            (result,) = WeatherRepository._readmit_retained_short_session(
                session, [fact], stored, catalog=catalog, admitted_at=now,
                short_cutoff=now - timedelta(hours=6),
            )
    finally:
        event.remove(repository.engine, "before_cursor_execute", capture)
    assert len(statements) == 1 and "known_at >=" in statements[0]
    assert result.known_at == readmitted
    assert (value_id, readmitted) in stored


def test_a_fetch_clock_past_the_last_partition_readmits_once(repository, monkeypatch):
    """첫 수신 시각이 마지막 날짜 partition보다 뒤면 fact는 그보다 이른 배치 시각으로 재입장한다.

    다음 replay의 조회 하한은 원천 저장 시각까지 내려가야 그 행을 찾는다(첫 수신 시각만 하한으로
    두면 replay마다 다시 재입장해 행이 늘었다).
    """
    from kortravelweather.partitions import (
        DEFAULT_FLOOR_CONSTRAINT,
        DEFAULT_PARTITION,
        add_default_floor,
        dated_partition_bounds,
        default_partition_floor,
        validate_default_floor,
    )

    repository.upsert_location(WeatherLocation(
        location_id="retention-local", name="미래수신", latitude=37, longitude=127,
    ))
    with repository.engine.begin() as connection:
        original_floor = default_partition_floor(connection)
        bounds = dated_partition_bounds(connection)
        connection.execute(text(
            f"ALTER TABLE {DEFAULT_PARTITION} DROP CONSTRAINT IF EXISTS "
            f"{DEFAULT_FLOOR_CONSTRAINT}"
        ))
        add_default_floor(connection, min(lower for lower, _ in bounds) - timedelta(days=30))
        validate_default_floor(connection)
    now = min(lower for lower, _ in bounds) + timedelta(hours=12)
    future = max(upper for _, upper in bounds) + timedelta(days=5)
    item = _value(
        future + timedelta(days=1), source_record_key="future-fetch", known_at=future,
        collected_at=future, issued_at=future - timedelta(hours=1),
    )
    try:
        monkeypatch.setattr(module, "kst_now", lambda: now)
        _record(repository, item)
        loaded = [repository.upsert_values([item])]
        for hours in (1, 2):
            monkeypatch.setattr(module, "kst_now", lambda hours=hours: now + timedelta(hours=hours))
            loaded.append(repository.upsert_values([item]))
        assert loaded == [1, 0, 0]
        with repository._session_factory() as session:
            rows = session.scalars(select(WeatherValueRow)).all()
        assert [row.known_at for row in rows] == [now]
    finally:
        with repository.engine.begin() as connection:
            connection.execute(text(
                f"ALTER TABLE {DEFAULT_PARTITION} DROP CONSTRAINT {DEFAULT_FLOOR_CONSTRAINT}"
            ))
            if original_floor is not None:
                add_default_floor(connection, original_floor)
                validate_default_floor(connection)
