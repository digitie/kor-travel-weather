"""재수집 복합 키의 정확성·bounded query·partition pruning 회귀."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import insert, select
from sqlalchemy.dialects import postgresql

from kortravelweather.models import ForecastStyle, WeatherLocation, WeatherValue, kst_now
from kortravelweather.repository import WeatherRepository, WeatherValueRow, _ResolvedFact

KST = timezone(timedelta(hours=9))


def resolved(value_id, clock):
    value = WeatherValue(
        location_id="pair",
        provider="test",
        dataset_key="replay",
        weather_domain="weather",
        forecast_style=ForecastStyle.SHORT,
        metric_key="TEMP",
        target_at=clock or kst_now(),
        value_number=Decimal("1"),
        source_record_key="source",
        payload={"metric": "TEMP"},
    )
    return _ResolvedFact(
        value=value, source_key="source", value_id=value_id,
        target_at=value.target_at, known_at=clock, collected_at=clock, replayed=True,
    )


class CaptureSession:
    def __init__(self):
        self.statements = []

    def scalars(self, statement):
        self.statements.append(statement)
        return self

    def all(self):
        return []

    def __iter__(self):
        return iter(())


def compiled(session):
    return [s.compile(dialect=postgresql.dialect()) for s in session.statements]


def test_same_clock_probe_shape_reads_sources_at_one_clock_even_with_equivalent_timezone():
    clock = datetime(2026, 10, 16, tzinfo=UTC)
    session = CaptureSession()
    WeatherRepository._existing_facts_session(
        session, [resolved("a", clock), resolved("b", clock.astimezone(KST))]
    )
    query, = compiled(session)
    sql = str(query)
    assert "weather_values.known_at = " in sql
    assert "weather_values.source_record_key IN " in sql
    # 무작위 hash 기본키를 fact마다 찾지 않는다(운영 leaf 디스크 읽기의 원인).
    assert "weather_values.value_id" not in sql.split("WHERE", 1)[1]
    assert "JOIN (VALUES" not in sql


def test_mixed_clock_probe_shape_joins_source_clock_pairs_and_bounds_partitions():
    before = datetime(2026, 10, 15, 15, tzinfo=UTC)
    after = before + timedelta(days=1)
    session = CaptureSession()
    WeatherRepository._existing_facts_session(
        session, [resolved("same-id", before), resolved("same-id", after.astimezone(KST))]
    )
    query, = compiled(session)
    sql = str(query)
    assert "JOIN (VALUES" in sql
    assert "weather_values.source_record_key = requested_fact_sources.source_record_key" in sql
    assert "weather_values.known_at = requested_fact_sources.known_at" in sql
    assert "weather_values.value_id = " not in sql
    assert "weather_values.known_at >= " in sql and "weather_values.known_at <= " in sql
    assert query.params["known_at_1"] == before
    assert query.params["known_at_2"] == after


def test_probe_queries_ask_once_per_source_clock_and_stay_bounded():
    clock = datetime(2026, 10, 16, tzinfo=UTC)
    seed = resolved("seed", clock)
    # fact 1,001개가 원천 3개 x clock 3개 = 쌍 9개다. 요청 id는 문장마다 1,000개 이하라 둘로 나뉜다.
    facts = [
        replace(
            seed, value_id=f"value-{i}", source_key=f"source-{i % 3}",
            known_at=clock + timedelta(seconds=(i // 3) % 3),
        )
        for i in range(1001)
    ]
    session = CaptureSession()
    WeatherRepository._existing_facts_session(
        session, facts + facts[:50] + [replace(seed, value_id="fresh", replayed=False)]
    )
    queries = compiled(session)
    assert len(queries) == 2
    sizes = [len(q.params["value_id_1"]) for q in queries]
    # 중복·새 원천 fact는 빠지고, 묶음마다 그 묶음 쌍의 id만 묻는다.
    assert sum(sizes) == 1001 and max(sizes) <= 1000
    for query in queries:
        assert "WITH fact_source_rows AS MATERIALIZED" in str(query)
        assert "fact_source_rows.value_id IN " in str(query)
    covered = [set(q.params["value_id_1"]) for q in queries]
    assert not covered[0] & covered[1]
    # 원천이 많으면 쌍 100개씩 나눠 묻고, 묶음은 clock 순이라 범위가 겹치지 않는다.
    many = [
        replace(seed, value_id=f"v-{i}", source_key=f"s-{i}", known_at=clock + timedelta(minutes=i))
        for i in range(250)
    ]
    session = CaptureSession()
    WeatherRepository._existing_facts_session(session, list(reversed(many)))
    queries = compiled(session)
    assert len(queries) == 3
    bounds = [(q.params["known_at_1"], q.params["known_at_2"]) for q in queries]
    assert bounds == sorted(bounds)
    pairs = zip(bounds, bounds[1:], strict=False)
    assert all(upper < next_lower for (_, upper), (next_lower, _) in pairs)


def test_one_source_with_more_than_1000_ids_splits_only_its_id_list():
    """큰 ``upsert_values`` 직접 호출: 쌍 하나의 id가 1,000개를 넘으면 그 쌍만 나눠 묻는다."""
    clock = datetime(2026, 10, 16, tzinfo=UTC)
    seed = resolved("seed", clock)
    big = [replace(seed, value_id=f"big-{i:05d}") for i in range(2500)]
    small = [replace(seed, value_id=f"small-{i}", source_key="z-other") for i in range(30)]
    session = CaptureSession()
    WeatherRepository._existing_facts_session(session, big + small)
    queries = compiled(session)
    sizes = [len(q.params["value_id_1"]) for q in queries]
    assert sizes == [1000, 1000, 530]
    ids = [set(q.params["value_id_1"]) for q in queries]
    assert set().union(*ids) == {f.value_id for f in big + small}
    # 마지막 묶음은 큰 원천의 나머지 500개와 작은 원천 30개를 함께 묻는다(같은 clock).
    assert all("source_record_key IN" in str(q) for q in queries)


def test_nonnullable_clock_keys_cannot_match_or_trigger_a_probe():
    session = CaptureSession()
    assert WeatherRepository._existing_facts_session(session, [resolved("a", None)]) == {}
    assert session.statements == []


@pytest.fixture
def repository(weather_test_database_url):
    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    repo.upsert_location(
        WeatherLocation(location_id="pair", name="시험", latitude=37, longitude=127)
    )
    yield repo
    repo.engine.dispose()


def stored_fact(repository, key, clock):
    value = resolved("unused", clock).value.model_copy(update={"source_record_key": key})
    repository.ingest_batch(
        source_records=[{
            "source_record_key": key, "provider": "test", "dataset_key": "replay",
            "source_entity_type": "weather_response", "source_entity_id": "pair",
            "payload": {"response": key}, "fetched_at": clock,
        }],
        values=[value],
    )
    return replace(resolved(value.identity_key(key, target_at=clock), clock), source_key=key)


def test_postgresql_same_id_different_clocks_does_not_overfetch(repository):
    # KST 자정 경계 양쪽을 쓰고, 한 id의 과거 clock을 synthetic 보존 행으로 둔다.
    before = kst_now().astimezone(UTC).replace(
        hour=15, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)
    after = before + timedelta(days=1)
    fact = stored_fact(repository, "canonical", before)
    with repository._session_factory.begin() as session:
        row = session.scalars(select(WeatherValueRow)).one()
        shadow = {c.name: getattr(row, c.name) for c in WeatherValueRow.__table__.columns}
        shadow["known_at"] = after
        session.execute(insert(WeatherValueRow), shadow)
    with repository._session_factory() as session:
        found = repository._existing_facts_session(
            session, [fact, replace(fact, value_id="missing", known_at=after)]
        )
        assert set(found) == {(fact.value_id, before)}
        assert found[fact.value_id, before].payload == fact.value.payload
        both = repository._existing_facts_session(
            session, [fact, replace(fact, known_at=after.astimezone(KST))]
        )
        assert set(both) == {(fact.value_id, before), (fact.value_id, after)}


def test_postgresql_source_probe_returns_only_requested_keys(repository):
    """원천을 다른 위치 chunk와 함께 써도 요청하지 않은 저장 행은 돌려주지 않는다."""
    repository.upsert_location(
        WeatherLocation(location_id="other", name="이웃", latitude=37, longitude=127)
    )
    clock = kst_now().astimezone(UTC)
    shared = {
        "source_record_key": "shared", "provider": "test", "dataset_key": "replay",
        "source_entity_type": "shared_response", "source_entity_id": "grid",
        "payload": {"response": "shared"}, "fetched_at": clock,
    }
    base = resolved("unused", clock).value.model_copy(update={"source_record_key": "shared"})
    mine = base
    theirs = base.model_copy(update={"location_id": "other"})
    later = base.model_copy(update={"target_at": clock + timedelta(hours=1)})
    repository.ingest_batch(source_records=[shared], values=[mine, theirs])
    facts = [
        resolved(value.identity_key("shared", target_at=value.target_at), clock)
        for value in (mine, later)
    ]
    facts = [replace(fact, source_key="shared") for fact in facts]
    with repository._session_factory() as session:
        found = repository._existing_facts_session(session, facts)
    # 이웃 위치의 행은 같은 원천·clock이라 읽히지만 요청한 키가 아니다. later는 아직 없다.
    assert set(found) == {(facts[0].value_id, clock)}


def test_postgresql_none_clock_does_not_overfetch_in_single_clock_path(repository):
    clock = kst_now().astimezone(UTC)
    first = stored_fact(repository, "first", clock)
    second = stored_fact(repository, "second", clock)
    with repository._session_factory() as session:
        found = repository._existing_facts_session(
            session, [first, replace(second, known_at=None)]
        )
    assert set(found) == {(first.value_id, clock)}
