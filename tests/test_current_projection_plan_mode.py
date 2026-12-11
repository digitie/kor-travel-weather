"""포인터 upsert: HOT update·같은 판 재수집의 쓰기 0·FK 없는 포인터 표(ADR-109, 0052).

예전 이 파일은 partitioned fact로 가는 FK 검사 때문에 upsert가 ``plan_cache_mode``를 바꾸고
되돌리는지 확인했다. 0052가 그 FK를 지워 upsert는 연결 설정을 건드리지 않는다.
"""

import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import delete, event, select, text
from sqlalchemy.orm import Session
from test_ingest_batch_work import _fact, _record, _repository

from kortravelweather.models import kst_now
from kortravelweather.partitions import lock_for_partition_ddl
from kortravelweather.repository import WeatherCurrentValueRow, WeatherValueRow, _ResolvedFact


def resolved(repository, key="plan-mode-source", clock=None):
    clock = clock or kst_now()
    value = _fact(key, clock)
    assert repository.ingest_batch(source_records=[_record(key, clock)], values=[value]) == 1
    with repository._session_factory() as session:
        row = session.scalars(
            select(WeatherValueRow).where(WeatherValueRow.source_record_key == key)
        ).one()
        return _ResolvedFact(
            value=value, source_key=row.source_record_key, value_id=row.value_id,
            target_at=row.target_at, known_at=row.known_at, collected_at=row.collected_at,
        )


@pytest.mark.parametrize("mode", ["auto", "force_custom_plan", "force_generic_plan"])
def test_projection_leaves_the_caller_plan_mode_and_keeps_the_exact_pointer(
    weather_test_database_url, mode,
):
    repository = _repository(weather_test_database_url)
    try:
        fact = resolved(repository)
        with repository.engine.connect() as connection:
            connection.execute(text("SELECT set_config('plan_cache_mode', :mode, false)"),
                               {"mode": mode})
            connection.commit()
            with Session(bind=connection) as session, session.begin():
                before = session.execute(select(WeatherCurrentValueRow.__table__)).all()
                statements: list[str] = []

                def observe(_c, _cursor, sql, _params, _ctx, _many):
                    statements.append(" ".join(sql.split()))

                event.listen(connection, "before_cursor_execute", observe)
                try:
                    repository._refresh_current_projection_session(session, [fact])
                finally:
                    event.remove(connection, "before_cursor_execute", observe)
                # upsert 한 문장뿐이다(설정 읽기·바꾸기·되돌리기 왕복이 없다).
                assert len(statements) == 1
                assert statements[0].startswith("INSERT INTO weather_current_values")
                assert session.scalar(text("SHOW plan_cache_mode")) == mode
                assert session.execute(select(WeatherCurrentValueRow.__table__)).all() == before
            assert connection.scalar(text("SHOW plan_cache_mode")) == mode
    finally:
        repository.engine.dispose()


def test_a_replayed_revision_writes_nothing_and_a_newer_one_is_a_hot_update(
    weather_test_database_url,
):
    """같은 판이 다시 오면 행을 쓰지 않는다. 더 새 판은 색인을 건드리지 않는 HOT update다."""
    repository = _repository(weather_test_database_url)
    try:
        clock = kst_now()
        fact = resolved(repository, "hot-a", clock)
        newer = resolved(repository, "hot-b", clock)  # 같은 논리 지점·같은 시각, 더 큰 원천 키
        with repository._session_factory.begin() as session:
            # 시험 순서상 앞 판으로 되돌려 둔다(앞 ingest가 이미 b로 옮겼다).
            session.execute(
                text(
                    "UPDATE weather_current_values SET value_id = :v, source_record_key = :s, "
                    "known_at = :k"
                ),
                {"v": fact.value_id, "s": fact.source_key, "k": fact.known_at},
            )
        # ``pg_stat_get_xact_*``는 아직 내보내지 않은 같은 연결의 앞 transaction 수까지 더해 보일
        # 수 있다 — 같은 transaction 안의 앞뒤 차이만 본다.
        counters = text(
            "SELECT pg_stat_get_xact_tuples_updated('weather_current_values'::regclass), "
            "pg_stat_get_xact_tuples_hot_updated('weather_current_values'::regclass)"
        )
        with repository._session_factory.begin() as session:
            xmin = session.scalar(text("SELECT xmin::text FROM weather_current_values"))
            before = session.execute(counters).one()
            repository._refresh_current_projection_session(session, [fact])
            assert session.scalar(text("SELECT xmin::text FROM weather_current_values")) == xmin
            assert session.execute(counters).one() == before
        with repository._session_factory.begin() as session:
            before = session.execute(counters).one()
            repository._refresh_current_projection_session(session, [newer])
            after = session.execute(counters).one()
            assert (after[0] - before[0], after[1] - before[1]) == (1, 1)
            assert session.scalar(select(WeatherCurrentValueRow.value_id)) == newer.value_id
        # 늦게 온 옛 판은 더 새 포인터를 되돌리지 않는다.
        with repository._session_factory.begin() as session:
            repository._refresh_current_projection_session(session, [fact])
            assert session.scalar(select(WeatherCurrentValueRow.value_id)) == newer.value_id
    finally:
        repository.engine.dispose()


def test_no_index_holds_a_column_the_pointer_moves(weather_test_database_url):
    """``value_id``·``known_at``·``source_record_key``는 어떤 색인에도(키·INCLUDE·조건) 없다."""
    repository = _repository(weather_test_database_url)
    try:
        with repository.engine.connect() as connection:
            rows = connection.execute(text(
                "SELECT c.relname, pg_get_indexdef(i.indexrelid) FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indexrelid "
                "WHERE i.indrelid = 'weather_current_values'::regclass"
            )).all()
            reloptions = connection.scalar(text(
                "SELECT reloptions FROM pg_class WHERE oid = 'weather_current_values'::regclass"
            ))
        assert rows
        for name, definition in rows:
            for moved in ("value_id", "known_at", "source_record_key"):
                assert moved not in definition, (name, definition)
        assert "fillfactor=50" in (reloptions or [])
    finally:
        repository.engine.dispose()


def test_the_projection_has_no_fact_key_and_partition_ddl_leaves_it_alone(
    weather_test_database_url,
):
    """포인터 표는 fact를 FK로 참조하지 않는다. partition DDL은 그 표를 잠그지 않는다."""
    repository = _repository(weather_test_database_url)
    try:
        with repository.engine.connect() as connection:
            references = connection.scalars(text(
                "SELECT confrelid::regclass::text FROM pg_constraint WHERE contype = 'f' "
                "AND conrelid = 'weather_current_values'::regclass"
            )).all()
            assert references == ["weather_locations"]
            connection.rollback()
            transaction = connection.begin()
            try:
                lock_for_partition_ddl(connection, drop_foreign_keys=True)
                locked = connection.scalars(text(
                    "SELECT relation::regclass::text FROM pg_locks "
                    "WHERE pid = pg_backend_pid() AND locktype = 'relation'"
                )).all()
            finally:
                transaction.rollback()
        assert "weather_values" in locked
        assert "weather_current_values" not in locked
    finally:
        repository.engine.dispose()


def test_projection_empty_input_sends_nothing(weather_test_database_url):
    repository = _repository(weather_test_database_url)
    try:
        statements = []

        def observe(_c, _cursor, sql, _params, _ctx, _many):
            statements.append(sql)

        with repository._session_factory.begin() as session:
            event.listen(repository.engine, "before_cursor_execute", observe)
            try:
                repository._refresh_current_projection_session(session, [])
            finally:
                event.remove(repository.engine, "before_cursor_execute", observe)
        assert statements == []
    finally:
        repository.engine.dispose()


@pytest.mark.parametrize("failure", [RuntimeError("injected projection failure"),
                                     asyncio.CancelledError("injected projection cancel")])
def test_projection_original_failure_rolls_back_the_pointer(weather_test_database_url, failure):
    repository = _repository(weather_test_database_url)
    try:
        fact = resolved(repository)
        later = replace(fact, known_at=fact.known_at + timedelta(minutes=1))
        with repository.engine.connect() as connection:
            def fail(_c, _cursor, sql, _params, _ctx, _many):
                if sql.lstrip().startswith("INSERT INTO weather_current_values"):
                    raise failure

            with Session(bind=connection) as session:
                event.listen(connection, "before_cursor_execute", fail)
                try:
                    with pytest.raises(type(failure)) as caught, session.begin():
                        session.execute(delete(WeatherCurrentValueRow))
                        repository._refresh_current_projection_session(session, [later])
                finally:
                    event.remove(connection, "before_cursor_execute", fail)
                assert caught.value is failure
                connection.rollback()
                assert connection.scalar(select(WeatherCurrentValueRow.value_id)) == fact.value_id
    finally:
        repository.engine.dispose()
