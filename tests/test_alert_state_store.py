from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier

import pytest
from sqlalchemy import delete, func, select, text
from test_alert_event_store import publish, raw_row, source
from test_alert_event_store import repo as repo

from kortravelweather import alert_event_store
from kortravelweather.alert_event_store import purge_alert_events, rebuild_alert_states
from kortravelweather.alert_state_fold import alert_state_at
from kortravelweather.models import kst_now
from kortravelweather.repository import SourceRecordRow, WeatherAlertEventRow, WeatherAlertStateRow


def states(session):
    return list(
        session.execute(
            select(WeatherAlertStateRow.__table__).order_by(
                WeatherAlertStateRow.area_code,
                WeatherAlertStateRow.warn_var,
            )
        ).mappings()
    )


def test_order_replay_and_recovery(repo):
    first = raw_row(tmFc="202612261000")
    release = raw_row(tmFc="202612261100", command="2", endTime="202612261400")
    publish(repo, [source([release])])
    with repo._session_factory() as session:
        assert states(session)[0]["status"] == "released"
    publish(repo, [source([first])])
    with repo._session_factory() as session:
        before = states(session)
        assert before[0]["event"]["action"] == "issued"
        assert before[0]["status"] == "active"
        assert before[0]["ends_at"].astimezone(kst_now().tzinfo).hour == 14
    assert publish(repo, [source([first, release])])[0] == 0
    publish(repo, [source([])])
    with repo._session_factory.begin() as session:
        assert states(session) == before
        session.execute(delete(WeatherAlertStateRow))
        assert rebuild_alert_states(session) == 1
        assert states(session) == before
        assert rebuild_alert_states(session) == 1
        assert states(session) == before


def test_cancel_last_and_unknown_keep_correct_evidence(repo):
    first = raw_row(tmFc="202612261000")
    publish(repo, [source([first, raw_row(tmFc="202612261100", command="99")])])
    with repo._session_factory() as session:
        row = session.scalar(select(WeatherAlertStateRow))
        assert row.needs_review and row.event["action"] == "issued"
        assert alert_state_at(row, kst_now()) == "unknown"
    publish(repo, [source([dict(first, cancel="1")])])
    with repo._session_factory() as session:
        assert states(session)[0]["status"] == "unknown"


def test_open_evidence_survives_gc_and_rebuild(repo, monkeypatch):
    issue = raw_row(tmFc="202612261000")
    publish(repo, [source([raw_row(tmFc="202612260900"), issue])])
    future = kst_now() + timedelta(days=32)
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: future)
    with repo._session_factory.begin() as session:
        before = states(session)
        session.execute(text("SET LOCAL kortravelweather.purge = 'on'"))
        assert purge_alert_events(session, cutoff=future) == 1
        assert purge_alert_events(session, cutoff=future) == 0
        session.execute(delete(WeatherAlertStateRow))
        assert rebuild_alert_states(session) == 1
        assert states(session) == before
        row = session.scalar(select(WeatherAlertStateRow))
        assert alert_state_at(row, future) == "unconfirmed"
        assert session.get(WeatherAlertEventRow, row.last_event_id) is not None


def test_projection_failure_rolls_back_observation_and_source(repo, monkeypatch):
    def fail(session, keys):
        assert session.scalar(select(func.count()).select_from(WeatherAlertEventRow)) == 1
        raise RuntimeError("projection")

    monkeypatch.setattr(alert_event_store, "project_alert_states", fail)
    with pytest.raises(RuntimeError, match="projection"):
        publish(repo, [source([raw_row()])])
    with repo._session_factory() as session:
        for model in (WeatherAlertEventRow, SourceRecordRow, WeatherAlertStateRow):
            assert session.scalar(select(func.count()).select_from(model)) == 0


def test_publish_racing_collection_and_rebuild(repo):
    barrier = Barrier(3)
    payload = source([raw_row()])

    def insert():
        barrier.wait(timeout=10)
        return publish(repo, [payload])[0]

    def rebuild():
        barrier.wait(timeout=10)
        with repo._session_factory.begin() as session:
            rebuild_alert_states(session)

    def collect():
        barrier.wait(timeout=10)
        with repo._session_factory.begin() as session:
            session.execute(text("SET LOCAL kortravelweather.purge = 'on'"))
            return purge_alert_events(session, cutoff=kst_now())

    with ThreadPoolExecutor(max_workers=3) as pool:
        write = pool.submit(insert)
        gc = pool.submit(collect)
        recover = pool.submit(rebuild)
        assert write.result(timeout=30) == 1
        assert gc.result(timeout=30) == 0
        recover.result(timeout=30)
    assert publish(repo, [payload])[0] == 0
    with repo._session_factory() as session:
        assert len(states(session)) == 1


def test_gc_does_not_resurrect_cancelled_late_observation(repo, monkeypatch):
    original = raw_row(tmFc="202612261000")
    now = kst_now()
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now - timedelta(days=32))
    publish(repo, [source([dict(original, cancel="1")])])
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now)
    publish(repo, [source([original])])
    with repo._session_factory.begin() as session:
        session.execute(text("SET LOCAL kortravelweather.purge = 'on'"))
        assert purge_alert_events(session, cutoff=now) == 0
        assert not states(session)
        assert rebuild_alert_states(session) == 0


def test_future_grade_switch_preserves_issue_identity_and_cancellation(repo):
    from kortravelweather.alert_state_fold import alert_issue_at

    original = raw_row(tmFc="202612260900", startTime="202612260900")
    change = raw_row(tmFc="202612261000", command="7", startTime="202612261100", warnStress="1")
    for item in (original, change):
        publish(repo, [source([item])])
    with repo._session_factory() as session:
        row = session.scalar(select(WeatherAlertStateRow))
        boundary = row.starts_at
        before = boundary - timedelta(microseconds=1)
        assert alert_state_at(row, before) == "active"
        assert alert_state_at(row, boundary) == "active"
        old = alert_issue_at(row, before)
        new = alert_issue_at(row, boundary)
        assert old.ends_at == new.starts_at == boundary
        assert old.event["warn_stress"] == "0" and new.event["warn_stress"] == "1"
        assert old.event_id != new.event_id
        for visible in (old, new):
            event = session.get(WeatherAlertEventRow, visible.event_id)
            assert visible.first_seen_at == event.first_seen_at
            assert visible.issued_at == event.issued_at
            assert visible.source_record_key == event.source_record_key
            assert visible.event["event_id"] == event.event_id
    publish(repo, [source([dict(change, cancel="1")])])
    with repo._session_factory.begin() as session:
        for _ in range(2):
            row = session.scalar(select(WeatherAlertStateRow))
            assert alert_state_at(row, boundary) == "active"
            current = alert_issue_at(row, boundary)
            assert current.event_id == old.event_id and current.ends_at is None
            rebuild_alert_states(session)


def test_scheduled_release_keeps_issued_observation_source(repo):
    from kortravelweather.alert_state_fold import alert_issue_at

    publish(repo, [source([raw_row(tmFc="202612260900", startTime="202612260900")])])
    publish(repo, [source([raw_row(tmFc="202612261000", command="2", endTime="202612261100")])])
    with repo._session_factory() as session:
        row = session.scalar(select(WeatherAlertStateRow))
        at = row.ends_at - timedelta(microseconds=1)
        issue = alert_issue_at(row, at)
        assert issue.event_id != row.last_event_id
        assert issue.issued_at < row.last_issued_at
        assert (
            issue.source_record_key
            == session.get(WeatherAlertEventRow, issue.event_id).source_record_key
        )
        assert (
            issue.source_record_key
            != session.get(WeatherAlertEventRow, row.last_event_id).source_record_key
        )
        assert alert_state_at(row, at) == "active"
        assert alert_state_at(row, row.ends_at) == "released"


def test_replay_repairs_missing_projection_without_new_observation(repo):
    payload = source([raw_row()])
    publish(repo, [payload])
    with repo._session_factory.begin() as session:
        before = states(session)
        session.execute(delete(WeatherAlertStateRow))
    assert publish(repo, [payload])[0] == 0
    with repo._session_factory() as session:
        assert states(session) == before


def test_gc_keeps_hidden_cancellation_after_newer_issue_is_cancelled(repo, monkeypatch):
    a = raw_row(tmFc="202612260900")
    b = raw_row(tmFc="202612261000")
    now = kst_now()
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now - timedelta(days=33))
    publish(repo, [source([dict(a, cancel="1")])])
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now)
    publish(repo, [source([a, b])])
    with repo._session_factory.begin() as session:
        session.execute(text("SET LOCAL kortravelweather.purge = 'on'"))
        assert purge_alert_events(session, cutoff=now) == 0
        assert len(states(session)) == 1
    publish(repo, [source([dict(b, cancel="1")])])
    with repo._session_factory.begin() as session:
        assert not states(session)
        assert rebuild_alert_states(session) == 0


def test_gc_reads_only_expired_keys_and_keeps_announcement_revisions(repo, monkeypatch):
    from kortravelweather import alert_state_store

    original = raw_row(tmFc="202612260900", startTime="202612260900")
    now = kst_now()
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now - timedelta(days=33))
    publish(repo, [source([original])])
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now)
    publish(
        repo,
        [
            source(
                [
                    dict(original, startTime="202612260915"),
                    raw_row(warnVar="3"),
                    raw_row(areaCode="L1082700"),
                    raw_row(tmFc="202612261000"),
                ]
            )
        ],
    )
    history = alert_state_store._history
    batches = []

    def capture(session, keys):
        batches.append(keys)
        return history(session, keys)

    monkeypatch.setattr(alert_state_store, "_history", capture)
    with repo._session_factory.begin() as session:
        session.execute(text("SET LOCAL kortravelweather.purge = 'on'"))
        assert purge_alert_events(session, cutoff=now) == 0
        assert batches == [{("L1082500", "2")}]
        assert session.scalar(select(func.count()).select_from(WeatherAlertEventRow)) == 5


def test_retention_keeps_hidden_release_but_expires_malformed_keys(repo, monkeypatch):
    original = raw_row(tmFc="202612260900", startTime="202612260900")
    released = raw_row(tmFc="202612261000", command="2", endTime="202612261000")
    newer = raw_row(tmFc="202612261100", startTime="202612261100")
    now = kst_now()
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now - timedelta(days=32))
    publish(repo, [source([released, raw_row(warnVar="X" * 33)])])
    monkeypatch.setattr(alert_event_store, "kst_now", lambda: now)
    publish(repo, [source([original, newer])])
    with repo._session_factory.begin() as session:
        session.execute(text("SET LOCAL kortravelweather.purge = 'on'"))
        assert purge_alert_events(session, cutoff=now) == 1
    publish(repo, [source([dict(newer, cancel="1")])])
    with repo._session_factory.begin() as session:
        assert rebuild_alert_states(session) == 1
        row = session.scalar(select(WeatherAlertStateRow))
        assert row.ends_at is not None
        assert alert_state_at(row, row.ends_at) == "released"
