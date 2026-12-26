"""매시 다시 오는 같은 특보 발표는 아직 없는 위치에만 넣는다.

특보 목록은 사흘 치라 같은 발표가 매시 다시 온다. 예전에는 발표마다 모든 위치의 fact를 다시 만들어
저장된 행과 비교했다. 지금은 없는 위치만 넣되, 결과 행은 모두 다시 넣을 때와 같아야 한다.
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from kortravelweather_dagster import kma_weather
from kortravelweather_dagster.kma_weather import WeatherTarget, run_weather_sync
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from kortravelweather.models import KST, WeatherLocation
from kortravelweather.repository import WeatherRepository

START = datetime.now(KST).replace(minute=5, second=0, microsecond=0) - timedelta(hours=5)


class _ReplayEverything(WeatherRepository):
    """예전 방식: 이미 넣은 위치를 묻지 않아 발표마다 모든 위치를 다시 넣는다."""

    stored_source_locations = None


class _Client:
    def __init__(self, notices) -> None:
        self.notices = notices

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def weather_warning_list(self, **kwargs):
        return [dict(notice) for notice in self.notices]


def _notice(sequence: int, title: str = "[특보] 제12-1호 : 강풍주의보 발표") -> dict[str, str]:
    issued = (START - timedelta(hours=1)).strftime("%Y%m%d%H%M")
    return {"stnId": "108", "tmFc": issued, "tmSeq": str(sequence), "title": title}


def _location(index: int) -> WeatherLocation:
    return WeatherLocation(
        location_id=f"loc-{index:02d}", name=f"loc-{index:02d}",
        latitude=37.5, longitude=127.0, nx=60, ny=127,
    )


@pytest.fixture
def url(weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    repository.create_schema()
    repository.engine.dispose()
    return weather_test_database_url


def _clear(repository) -> None:
    with repository.engine.begin() as connection:
        connection.execute(text(
            "TRUNCATE weather_current_values, weather_values, weather_sync_run_sources, "
            "weather_source_records, weather_sync_runs, weather_locations CASCADE"
        ))


def _sync(repository, monkeypatch, tick: int, notices, count: int = 5, **options):
    for index in range(count):
        repository.upsert_location(_location(index))
    monkeypatch.setattr(kma_weather, "kst_now", lambda: START + timedelta(hours=tick))
    monkeypatch.setattr(kma_weather, "ALERT_PUBLISH_LOCATIONS", 2)
    monkeypatch.setattr(kma_weather, "ALERT_SKIP_RETRY_SECONDS", 0)
    client = _Client(notices)
    return run_weather_sync(
        repository=repository, client=client, data_client=client, targets=[],
        alert_targets=[WeatherTarget(_location(index)) for index in range(count)],
        include_base=False, include_alerts=True, **options,
    )


def _rows(repository):
    """수집 시계(``collected_at``·``imported_at``)와 무작위 run_id를 뺀 저장 결과."""
    with repository.engine.connect() as connection:
        return {
            name: sorted(map(repr, connection.execute(text(sql)).all()))
            for name, sql in {
                "facts": "SELECT to_jsonb(v) - 'collected_at' FROM weather_values v",
                "current": "SELECT to_jsonb(c) FROM weather_current_values c",
                "sources": "SELECT to_jsonb(s) - 'imported_at' FROM weather_source_records s",
                "links": "SELECT source_record_key, count(*) FROM weather_sync_run_sources "
                         "GROUP BY source_record_key",
                "runs": "SELECT status, requests_fetched, values_loaded, error "
                        "FROM weather_sync_runs",
            }.items()
        }


def _facts(repository) -> dict[str, set[str]]:
    with repository.engine.connect() as connection:
        found: dict[str, set[str]] = {}
        for title, location in connection.execute(
            text("SELECT value_text, location_id FROM weather_values")
        ):
            found.setdefault(title, set()).add(location)
        return found


def test_rows_match_republishing_everything(url, monkeypatch) -> None:
    """같은 발표, 새 발표, 정정, 새 위치, 빠진 발표가 섞인 네 시간의 결과가 예전과 같다."""
    ticks = [
        ([_notice(1), _notice(2)], 4),
        ([_notice(1), _notice(2), _notice(3)], 4),
        ([_notice(1, "[특보] 제12-1호 : 강풍주의보 정정"), _notice(2), _notice(3)], 5),
        ([_notice(2), _notice(3)], 5),
    ]
    results = {}
    for kind in (_ReplayEverything, WeatherRepository):
        repository = kind(url)
        try:
            _clear(repository)
            summaries = [
                _sync(repository, monkeypatch, tick, notices, count)
                for tick, (notices, count) in enumerate(ticks)
            ]
            results[kind] = _rows(repository), [
                {key: summary[key] for key in (
                    "status", "values_loaded", "alerts_fetched", "alert_locations_skipped",
                )} for summary in summaries
            ], [summary["alert_values_already_stored"] for summary in summaries]
        finally:
            repository.engine.dispose()
    old, new = results[_ReplayEverything], results[WeatherRepository]
    for name in old[0]:
        assert new[0][name] == old[0][name], name
    assert new[1] == old[1]
    assert old[2] == [0, 0, 0, 0]
    assert new[2] == [0, 8, 8, 10]


@pytest.fixture
def repo(url):
    repository = WeatherRepository(url)
    _clear(repository)
    yield repository
    repository.engine.dispose()


def test_a_corrected_notice_reaches_every_location(repo, monkeypatch) -> None:
    corrected = "[특보] 제12-1호 : 강풍주의보 정정"
    _sync(repo, monkeypatch, 0, [_notice(1)])
    result = _sync(repo, monkeypatch, 1, [_notice(1, corrected)])
    assert result["values_loaded"] == 5 and result["alert_values_already_stored"] == 0
    assert _facts(repo)[corrected] == {f"loc-{index:02d}" for index in range(5)}


def test_a_run_that_failed_midway_is_completed_by_the_next(repo, monkeypatch) -> None:
    publish, calls = repo.ingest_skip_locked, []

    def fail_second(**kwargs):
        calls.append(kwargs)
        if len(calls) == 2:
            raise RuntimeError("publish failed")
        return publish(**kwargs)

    monkeypatch.setattr(repo, "ingest_skip_locked", fail_second)
    with pytest.raises(RuntimeError, match="publish failed"):
        _sync(repo, monkeypatch, 0, [_notice(1)])
    monkeypatch.setattr(repo, "ingest_skip_locked", publish)
    assert [len(found) for found in _facts(repo).values()] == [2]

    result = _sync(repo, monkeypatch, 1, [_notice(1)])
    assert result["status"] == "success"
    assert result["values_loaded"] == 3 and result["alert_values_already_stored"] == 2
    assert [len(found) for found in _facts(repo).values()] == [5]


def test_a_new_location_gets_notices_already_published(repo, monkeypatch) -> None:
    _sync(repo, monkeypatch, 0, [_notice(1), _notice(2)], 4)
    result = _sync(repo, monkeypatch, 1, [_notice(1), _notice(2)], 5)
    assert result["values_loaded"] == 2 and result["alert_values_already_stored"] == 8
    with repo.engine.connect() as connection:
        assert connection.scalar(text(
            "SELECT count(*) FROM weather_values WHERE location_id = 'loc-04'"
        )) == 2


def test_an_unchanged_list_is_a_success_that_keeps_its_lineage(repo, monkeypatch) -> None:
    _sync(repo, monkeypatch, 0, [_notice(1)])
    result = _sync(repo, monkeypatch, 1, [_notice(1)])
    assert result["status"] == "success" and result["values_loaded"] == 0
    with repo.engine.connect() as connection:
        assert connection.scalar(text("SELECT count(*) FROM weather_sync_run_sources")) == 2
        assert connection.scalar(text(
            "SELECT count(*) FROM weather_sync_runs WHERE status = 'success'"
        )) == 2


def test_an_unreadable_lookup_republishes_everything(repo, monkeypatch) -> None:
    _sync(repo, monkeypatch, 0, [_notice(1)])

    def unavailable(_records):
        raise OperationalError("SELECT", {}, Exception("statement timeout"))

    monkeypatch.setattr(repo, "stored_source_locations", unavailable)
    result = _sync(repo, monkeypatch, 1, [_notice(1)])
    assert result["status"] == "success" and result["alert_values_already_stored"] == 0
    assert [len(found) for found in _facts(repo).values()] == [5]


def _held(*, source_records, values):
    """모든 위치를 다른 수집이 잡고 있다."""
    return 0, sorted({value.location_id for value in values})


@pytest.mark.parametrize("kind", [_ReplayEverything, WeatherRepository])
def test_a_new_notice_that_reaches_no_location_fails_the_run(url, monkeypatch, kind) -> None:
    """앞서 넣은 발표가 있다고 새 발표를 게시한 것으로 세지 않는다."""
    repository = kind(url)
    try:
        _clear(repository)
        _sync(repository, monkeypatch, 0, [_notice(1)])
        monkeypatch.setattr(repository, "ingest_skip_locked", _held)
        with pytest.raises(RuntimeError, match="5곳 모두 publish하지 못했습니다"):
            _sync(repository, monkeypatch, 1, [_notice(1), _notice(2)])
    finally:
        repository.engine.dispose()


def test_one_held_new_location_does_not_fail_the_run(repo, monkeypatch) -> None:
    _sync(repo, monkeypatch, 0, [_notice(1)], 5)
    monkeypatch.setattr(repo, "ingest_skip_locked", _held)
    result = _sync(repo, monkeypatch, 1, [_notice(1)], 6)
    assert result["status"] == "success" and result["alert_locations_skipped"] == 1
