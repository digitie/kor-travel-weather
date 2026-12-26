from datetime import timedelta
from itertools import permutations

import pytest
from test_alert_event_store import raw_row

from kortravelweather.alert_events import normalize_alert
from kortravelweather.alert_state_fold import Observation, alert_state_at, fold_alert_events
from kortravelweather.repository import WeatherAlertStateRow


def observation(command="1", hour=10, **fields):
    event = normalize_alert(raw_row(command=command, tmFc=f"20261226{hour:02d}00", **fields))
    return Observation(event, event.issued_at + timedelta(minutes=1))


@pytest.mark.parametrize("command", ["1", "3", "6", "7"])
def test_latest_grade_and_cancellation_ignore_arrival_order(command):
    first = observation(hour=9)
    issue = observation(command, warnStress="1")
    cancel = observation(command, warnStress="1", cancel="1")
    for items in permutations([first, issue, cancel]):
        state = fold_alert_events(items)
        assert state.issue == first.event and state.latest == first
    assert fold_alert_events([issue, first, issue]).issue.warn_stress == "1"
    assert fold_alert_events([issue, cancel]) is None


@pytest.mark.parametrize("command", ["2", "8"])
def test_release_time_and_missing_end(command):
    issue = observation(hour=9)
    release = observation(command, endTime="202612261400")
    state = fold_alert_events([release, issue])
    assert state.release == release.event and state.issue == issue.event
    assert fold_alert_events([release]).issue is None
    missing = fold_alert_events([issue, observation(command)])
    assert missing.issue == issue.event and missing.needs_review
    cancelled = observation(command, endTime="202612261400", cancel="1")
    assert fold_alert_events([issue, release, cancelled]).release is None


def test_changed_pair_same_clock_and_unknown_do_not_erase_issue():
    new = observation("7", warnStress="1")
    release = observation("8", endTime="202612261000")
    unknown = observation("99", hour=11)
    for items in permutations([release, unknown, new]):
        state = fold_alert_events(items)
        assert state.issue == new.event and state.release is None
        assert state.needs_review and state.latest == unknown


def test_same_announcement_later_observed_revision_and_clock_edges():
    first = observation(startTime="202612261030")
    corrected = observation(startTime="202612261100")
    latest = Observation(corrected.event, first.first_seen_at + timedelta(minutes=2))
    assert fold_alert_events([latest, first]).issue == corrected.event
    issued = latest.event.issued_at
    start = latest.event.starts_at
    row = WeatherAlertStateRow(
        status="active",
        starts_at=start,
        last_issued_at=issued,
        needs_review=False,
    )
    tick = timedelta(microseconds=1)
    assert alert_state_at(row, start - tick) == "scheduled"
    assert alert_state_at(row, start) == "active"
    assert alert_state_at(row, issued + timedelta(days=7) - tick) == "active"
    assert alert_state_at(row, issued + timedelta(days=7)) == "unconfirmed"
    row.ends_at = start + timedelta(hours=2)
    assert alert_state_at(row, row.ends_at - tick) == "active"
    assert alert_state_at(row, row.ends_at) == "released"
    with pytest.raises(ValueError, match="ALERT_NAIVE_TIME"):
        alert_state_at(row, start.replace(tzinfo=None))


def test_same_clock_cancellation_matches_only_the_official_identity():
    from kortravelweather.alert_events import canonical_hash

    row = raw_row(tmFc="202612261000")
    issued = normalize_alert(row)
    cancelled = normalize_alert(dict(row, cancel="1", startTime="202612261100"))
    identity = ("stnId", "tmFc", "tmSeq", "areaCode", "warnVar", "warnStress", "command")
    expected = "waa_" + canonical_hash({field: row[field] for field in identity})
    assert issued.announcement_id == cancelled.announcement_id == expected
    assert issued.event_id != cancelled.event_id
    seen = issued.issued_at
    pair = [Observation(issued, seen), Observation(cancelled, seen)]
    for order in permutations(pair):
        assert fold_alert_events(order) is None
    for key, value in zip(
        identity, ("109", "202612261100", "13", "L1082700", "3", "1", "7"), strict=True
    ):
        other = normalize_alert(dict(row, **{key: value}))
        assert other.announcement_id != expected


def test_cancel_arriving_before_original_is_not_overwritten():
    cancel = observation(cancel="1")
    original = observation()
    delayed = Observation(original.event, cancel.first_seen_at + timedelta(hours=1))
    for items in permutations([cancel, delayed]):
        assert fold_alert_events(items) is None


@pytest.mark.parametrize("late_command", ["7", "8"])
def test_paired_change_beats_cross_announcement_receipt_order(late_command):
    release = observation("8", endTime="202612261100")
    change = observation("7", warnStress="1", startTime="202612261100")
    original = [release, change]
    items = [
        Observation(
            item.event,
            item.first_seen_at + timedelta(minutes=5 if item.event.command == late_command else 0),
        )
        for item in original
    ]
    for order in permutations(items):
        folded = fold_alert_events(order)
        assert folded.issue == change.event
        assert folded.release is None
        assert folded.latest.event == change.event


def test_release_before_scheduled_grade_closes_both_periods():
    issued = observation(hour=9, startTime="202612260900")
    change = observation("7", hour=10, startTime="202612261200", warnStress="1")
    release = observation("2", hour=11, endTime="202612261100")
    end = release.event.ends_at
    for items in permutations([issued, change, release]):
        folded = fold_alert_events(items)
        row = WeatherAlertStateRow(
            status="active", last_issued_at=release.event.issued_at,
            issue_history=[p.model_dump(mode="json") for p in folded.periods],
        )
        assert alert_state_at(row, end - timedelta(seconds=1)) == "active"
        for minutes in (0, 30, 60, 61):
            assert alert_state_at(row, end + timedelta(minutes=minutes)) == "released"
