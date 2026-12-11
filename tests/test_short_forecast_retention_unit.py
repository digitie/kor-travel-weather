"""실DB 없이 단기예보 보존 경계·partition 보존 검사·재입장 판정을 검증한다."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from kortravelweather import repository as module
from kortravelweather.models import KST, WeatherValue
from kortravelweather.repository import WeatherRepository, _ResolvedFact
from kortravelweather.retention import expired_short_forecast, short_forecast_cutoff

NOW = datetime(2026, 10, 16, 12, tzinfo=UTC)
CUTOFF = NOW - timedelta(hours=6)


def value(**changes):
    fields = dict(
        location_id="retention-test", provider="python-kma-api",
        dataset_key="kma_short_forecast", weather_domain="kma_short_forecast",
        forecast_style="short", metric_key="TMP", value_number=1,
        valid_at=CUTOFF - timedelta(microseconds=1),
        issued_at=NOW - timedelta(days=10), known_at=NOW, collected_at=NOW,
        source_record_key="test-source",
    )
    fields.update(changes)
    return WeatherValue(**fields)


@pytest.mark.parametrize(("instant", "expired"), [
    (CUTOFF - timedelta(microseconds=1), True), (CUTOFF, False),
    (CUTOFF + timedelta(microseconds=1), False), (NOW + timedelta(days=3), False),
    (None, False),
])
def test_strict_valid_time_boundary_and_future(instant, expired):
    assert expired_short_forecast(value(valid_at=instant), CUTOFF) is expired


def test_utc_kst_are_same_cutoff_and_naive_refused():
    assert short_forecast_cutoff(NOW.astimezone(KST)) == CUTOFF
    with pytest.raises(ValueError):
        short_forecast_cutoff(NOW.replace(tzinfo=None))


@pytest.mark.parametrize("changes", [
    {"provider": "other"}, {"dataset_key": "kma_ultra_short_forecast"},
    {"weather_domain": "other"}, {"forecast_style": "mid"},
    {"forecast_style": "observed"},
])
def test_only_exact_short_forecast(changes):
    assert not expired_short_forecast(value(**changes), CUTOFF)


def test_new_expired_and_replay_do_not_republish_and_collision_stays_strict():
    repo = object.__new__(WeatherRepository)
    added = []
    session = SimpleNamespace(add=added.append)
    model = value()
    fact = _ResolvedFact(model, "test-source", "same-id", model.valid_at, NOW, NOW)
    existing = {}
    assert repo._insert_value_session(session, fact, existing, short_cutoff=CUTOFF) is None
    assert not added and len(existing) == 1
    changed = replace(fact, value=model.model_copy(update={"value_number": 2}))
    with pytest.raises(ValueError, match="immutable weather fact"):
        repo._insert_value_session(session, changed, existing, short_cutoff=CUTOFF)
    existing = {}
    # 기존행은 원래 수집 때 정상 저장됐다고 구성한 뒤 정책 경계만 이동한다.
    assert repo._insert_value_session(session, fact, existing) is True
    assert repo._insert_value_session(session, fact, existing, short_cutoff=CUTOFF) is None
    changed = replace(fact, value=model.model_copy(update={"value_number": 2}))
    with pytest.raises(ValueError, match="immutable weather fact"):
        repo._insert_value_session(session, changed, existing, short_cutoff=CUTOFF)


class Session:
    """partition 보존 검사의 ``statement_timeout`` 상한·복원 문장과 EXISTS 결과를 흉내낸다."""

    def __init__(self, *, remaining=False):
        self.remaining = remaining
        self.statements = []

    def execute(self, statement, params=None):
        sql = str(statement.compile(dialect=postgresql.dialect()))
        self.statements.append((sql, params, statement))
        if "current_setting" in sql:
            # ``guc.settings_ms``: 시험이 흉내 내는 값은 예전 ``pg_settings`` 조회 자리에서 준다.
            value = self.scalar("SELECT setting::bigint FROM pg_settings")
            return SimpleNamespace(all=lambda: [("statement_timeout", value)])
        return SimpleNamespace(rowcount=1)

    def scalar(self, statement, params=None):
        sql = str(statement)
        self.statements.append((sql, params, statement))
        if sql == "SHOW statement_timeout":
            return "60s"
        if "FROM pg_settings" in sql:
            return 60000
        return self.remaining


@pytest.mark.parametrize("name", [
    "weather_values_20260101", "weather_values_default", "weather_values_default_detached",
])
@pytest.mark.parametrize("retained", [True, None])
def test_partition_guard_retained_or_unknown_blocks_drop(name, retained):
    from kortravelweather.retention import ShortForecastPartitionRetained

    connection = Session(remaining=retained)
    with pytest.raises(ShortForecastPartitionRetained):
        WeatherRepository._preserve_short_forecast_partition(connection, name)
    sql = connection.statements[-1][0]
    assert "valid_at >= :short_cutoff" in sql
    assert "issued_at" not in sql


def test_partition_guard_database_error_is_not_delete_permission():
    class Broken(Session):
        def scalar(self, *args, **kwargs):
            raise TimeoutError("bounded")
    with pytest.raises(TimeoutError):
        WeatherRepository._preserve_short_forecast_partition(Broken(), "weather_values_20260101")
    with pytest.raises(ValueError):
        WeatherRepository._preserve_short_forecast_partition(Session(), 'weather_values_x";DROP')


def test_manual_default_delete_keeps_future_fact_and_exact_pointer(monkeypatch):
    from kortravelweather import default_partition as default

    calls = []
    monkeypatch.setattr(default, "_walk_delete", lambda engine, **kwargs: calls.append(kwargs) or 0)
    default.purge_expired_rows(None, cutoff=NOW, log=lambda _: None)
    # 포인터 → fact → 포인터: 사이에 쓰인 포인터는 FK가 없으니(0052) 두 번째 포인터 단계가 지운다.
    assert len(calls) == 3
    assert calls[2]["table"] == calls[0]["table"] == "weather_current_values"
    assert calls[2]["predicate"] == calls[0]["predicate"]
    assert "wv.known_at = weather_current_values.known_at" in calls[0]["predicate"]
    assert "wv.value_id = weather_current_values.value_id" in calls[0]["predicate"]
    assert "wv.valid_at >= :short_cutoff" in calls[0]["predicate"]
    assert "NOT (" in calls[1]["predicate"] and "valid_at >= :short_cutoff" in calls[1]["predicate"]
    assert all(call["params"]["short_cutoff"].tzinfo is not None for call in calls)


@pytest.mark.parametrize("operation", ["swap", "drop"])
def test_manual_default_guard_runs_before_any_destructive_ddl(monkeypatch, operation):
    from kortravelweather import default_partition as default
    from kortravelweather.retention import ShortForecastPartitionRetained

    calls = []
    monkeypatch.setattr(
        default, "lock_for_partition_ddl", lambda *args, **kwargs: calls.append("lock"),
    )
    monkeypatch.setattr(default, "lock_for_old_default_drop", lambda *args: calls.append("lock"))
    monkeypatch.setattr(default, "detached_default_present", lambda *args: True)
    monkeypatch.setattr(default, "drop_foreign_keys_into_facts",
                        lambda *args: pytest.fail("guard 이전 destructive DDL"))
    monkeypatch.setattr(default, "drop_detached_partition",
                        lambda *args: pytest.fail("guard 이전 DROP"))
    def hold(connection, name):
        calls.append(name)
        raise ShortForecastPartitionRetained(name)
    monkeypatch.setattr(WeatherRepository, "_preserve_short_forecast_partition", hold)
    with pytest.raises(ShortForecastPartitionRetained):
        if operation == "swap":
            default.swap_default(None, NOW)
        else:
            default.drop_old_default(None)
    assert calls[0] == "lock" and len(calls) == 2


def _protected_fact(clock, *, replayed=False, source="future-source", **changes):
    item = value(known_at=clock, collected_at=clock, valid_at=NOW + timedelta(days=10), **changes)
    return _ResolvedFact(item, source, source, item.valid_at, clock, clock, replayed)


class ReentrySession:
    def __init__(self, rows=()):
        self.rows = rows
        self.queries = []

    def scalars(self, statement):
        self.queries.append(str(statement.compile(dialect=postgresql.dialect())))
        return SimpleNamespace(all=lambda: list(self.rows))


@pytest.mark.parametrize(("clock", "replayed", "expected"), [
    (NOW - timedelta(days=31), False, NOW - timedelta(days=31)),
    (NOW - timedelta(days=31), True, NOW - timedelta(days=31)),
    (NOW - timedelta(days=20), False, NOW),
    (NOW - timedelta(days=20), True, NOW),
    (NOW - timedelta(days=1), False, NOW - timedelta(days=1)),
])
def test_protected_clock_routing_and_original_fields(clock, replayed, expected):
    fact = _protected_fact(clock, replayed=replayed)
    session = ReentrySession()
    floor = NOW - timedelta(days=30)
    bounds = [(NOW - timedelta(days=7), NOW + timedelta(days=1))]
    result = WeatherRepository._readmit_retained_short_session(
        session, [fact], {}, catalog=(floor, bounds), admitted_at=NOW, short_cutoff=CUTOFF,
    )[0]
    assert result.known_at == expected
    assert result.collected_at == clock
    assert result.value is fact.value
    assert fact.value.known_at == clock
    assert result.source_key == fact.source_key
    # 별도 재입장 처리 후 기존 forgotten 경로가 다시 버리지 않아야 한다.
    assert WeatherRepository._redate_forgotten_replays_session(
        session, [result], {}, NOW - timedelta(days=7), short_cutoff=CUTOFF,
    ) == [result]


def test_prior_retained_pair_is_reused_and_checked_not_retimed():
    clock = NOW - timedelta(days=20)
    fact = _protected_fact(clock, replayed=True)
    prior = SimpleNamespace(value_id=fact.value_id, known_at=NOW - timedelta(days=1),
                            collected_at=clock)
    session = ReentrySession([prior])
    stored = {}
    for admitted_at in [NOW, NOW + timedelta(hours=1)]:
        result = WeatherRepository._readmit_retained_short_session(
            session, [fact], stored, catalog=(NOW - timedelta(days=30), []),
            admitted_at=admitted_at, short_cutoff=CUTOFF,
        )[0]
        assert result.known_at == prior.known_at and result.collected_at == clock
    assert (fact.value_id, prior.known_at) in stored
    assert all("DISTINCT ON" in sql for sql in session.queries)


def test_prior_lookup_is_bounded_by_the_first_fetch_and_the_batch_clock():
    """재입장 조회는 원천 첫 수신·저장 시각(-여유) ~ 배치 시각(+여유) partition만 읽는다.

    범위 없는 조회가 운영 partition 16개의 기본키를 1,000번씩 찾았다. 하한 순서로 묶어 묶음마다
    범위를 좁힌다."""
    from sqlalchemy.dialects.postgresql import dialect

    early, late = NOW - timedelta(days=3), NOW - timedelta(minutes=10)
    facts = [
        _protected_fact(early if index < 1000 else late, replayed=True, source=f"s{index:04d}")
        for index in range(1500)
    ]
    statements = []

    class Capture(ReentrySession):
        def scalars(self, statement):
            statements.append(statement.compile(dialect=dialect()))
            return SimpleNamespace(all=lambda: [])

    WeatherRepository._readmit_retained_short_session(
        Capture(), facts, {}, catalog=(None, []), admitted_at=NOW, short_cutoff=CUTOFF,
    )
    assert len(statements) == 2
    for compiled, lower in zip(statements, (early, late), strict=True):
        sql = str(compiled)
        assert "known_at >=" in sql and "known_at <=" in sql
        bounds = sorted(
            value for value in compiled.params.values() if isinstance(value, datetime)
        )
        skew = module._READMIT_CLOCK_SKEW
        assert bounds[0] == lower - skew and bounds[-1] == NOW + skew


def test_non_short_clock_and_missing_current_partition_are_not_silently_changed():
    clock = NOW - timedelta(days=20)
    other = _protected_fact(clock, provider="other")
    session = ReentrySession()
    assert WeatherRepository._readmit_retained_short_session(
        session, [other], {}, catalog=(NOW - timedelta(days=30), []),
        admitted_at=NOW, short_cutoff=CUTOFF,
    ) == [other]
    assert not session.queries
    with pytest.raises(ValueError, match="partition"):
        WeatherRepository._readmit_retained_short_session(
            session, [_protected_fact(clock)], {}, catalog=(NOW - timedelta(days=30), []),
            admitted_at=NOW, short_cutoff=CUTOFF,
        )


def test_isolated_old_partition_does_not_hide_another_clock_gap():
    floor = NOW - timedelta(days=30)
    old = NOW - timedelta(days=20)
    gap = NOW - timedelta(days=10)
    bounds = [(old, old + timedelta(days=1)), (NOW - timedelta(days=3), NOW + timedelta(days=1))]
    first, second = _protected_fact(old, source="old"), _protected_fact(gap, source="gap")
    result = WeatherRepository._readmit_retained_short_session(
        ReentrySession(), [first, second], {}, catalog=(floor, bounds),
        admitted_at=NOW, short_cutoff=CUTOFF,
    )
    assert result[0].known_at == old and result[1].known_at == NOW


@pytest.mark.parametrize(("previous", "milliseconds", "cap"), [
    ("0", 0, 5000), ("60s", 60000, 5000), ("2s", 2000, 2000), ("50ms", 50, 50),
])
def test_partition_lookup_caps_then_restores_exact_previous_budget(previous, milliseconds, cap):
    class TimeoutSession(Session):
        def scalar(self, statement, params=None):
            if str(statement) == "SHOW statement_timeout":
                return previous
            if "FROM pg_settings" in str(statement):
                return milliseconds
            return super().scalar(statement, params)
    connection = TimeoutSession()
    WeatherRepository._preserve_short_forecast_partition(connection, "weather_values_20260101")
    assert any(sql == f"SET LOCAL statement_timeout = '{cap}ms'"
               for sql, _, _ in connection.statements)
    sql, params, _ = connection.statements[-1]
    assert "set_config" in sql and params == {"previous": previous}


@pytest.mark.parametrize(("previous", "milliseconds", "cap"), [
    ("0", 0, 300), ("60s", 60000, 300), ("50ms", 50, 50),
])
def test_partition_recheck_under_lock_uses_the_short_cap(previous, milliseconds, cap):
    """lock 뒤 재확인(L1)은 5초가 아니라 짧은 상한이고, 더 작은 기존 예산은 늘리지 않는다."""
    assert module.PARTITION_RECHECK_STATEMENT_TIMEOUT_MS == 300

    class TimeoutSession(Session):
        def scalar(self, statement, params=None):
            if str(statement) == "SHOW statement_timeout":
                return previous
            if "FROM pg_settings" in str(statement):
                return milliseconds
            return super().scalar(statement, params)
    connection = TimeoutSession()
    WeatherRepository._recheck_short_forecast_partition(connection, "weather_values_20260101")
    assert [sql for sql, _, _ in connection.statements if sql.startswith("SET LOCAL")] == [
        f"SET LOCAL statement_timeout = '{cap}ms'",
    ]
    sql, params, _ = connection.statements[-1]
    assert "set_config" in sql and params == {"previous": previous}


def test_partition_recheck_timeout_becomes_a_lost_race_other_errors_do_not():
    """재확인 57014는 연기(경합 패배)로, 그 밖의 오류는 그대로 올라간다."""
    from kortravelweather.repository import PartitionRecheckTimedOut

    class Cancelled(Session):
        def __init__(self, sqlstate):
            super().__init__()
            self.sqlstate = sqlstate

        def scalar(self, statement, params=None):
            if "SELECT EXISTS" in str(statement):
                raise OperationalError("EXISTS", {}, SimpleNamespace(sqlstate=self.sqlstate))
            return super().scalar(statement, params)

    with pytest.raises(PartitionRecheckTimedOut) as caught:
        WeatherRepository._recheck_short_forecast_partition(
            Cancelled("57014"), "weather_values_20260101",
        )
    assert caught.value.error.orig.sqlstate == "57014"
    with pytest.raises(OperationalError):
        WeatherRepository._recheck_short_forecast_partition(
            Cancelled("08006"), "weather_values_20260101",
        )

