"""한 격자의 재시도 소진은 정상 격자의 저장·원본 신선도를 바꾸지 않는다."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from kma.exceptions import KmaError
from kma.time_utils import ULTRA_SRT_NCST_DELAY
from kortravelweather_dagster import kma_weather
from sqlalchemy import delete
from test_kma_grid_publish import _Client, _targets
from test_kma_weather import FakeRepository

from kortravelweather import repository as weather_repository
from kortravelweather.models import KST
from kortravelweather.repository import OutboundRateRow, WeatherRepository


class Repository(FakeRepository):
    def finish_sync_run(self, run_id, **kwargs):
        self.runs[-1].error = kwargs.get("error")
        return super().finish_sync_run(run_id, **kwargs)


@pytest.mark.parametrize("kind,code", [
    ("network", "PROVIDER_NETWORK"), ("server", "PROVIDER_SERVER"),
    ("parse", "PROVIDER_PARSE"), ("empty", "PROVIDER_NO_DATA"),
])
@pytest.mark.parametrize("failed_grid", [50, 52])
def test_one_grid_failure_keeps_later_healthy_grids_and_exact_counts(kind, code, failed_grid):
    repository, calls = Repository(), []

    class Client(_Client):
        async def now(self, **kwargs):
            calls.append(kwargs["nx"])
            if kwargs["nx"] == failed_grid:
                if kind == "empty":
                    return SimpleNamespace(raw={"items": []})
                raise KmaError("private URL and payload", failure_kind=kind)
            return await super().now(**kwargs)

    result = kma_weather.run_weather_sync(
        repository=repository, client=Client(), targets=_targets(6, 2),
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
    )
    # 실패 격자의 추가 앱 재시도는 없다. 이번 시각을 아직 받지 못했을 때만 직전 시각을 한 번 본다.
    extra = [50] if (kind, failed_grid) == ("empty", 50) else []
    assert sorted(calls) == sorted([*range(50, 56), *extra])
    assert result["status"] == repository.runs[-1].status == "partial"
    assert repository.runs[-1].error == f'KMA_GRID_DEFERRED {{"{code}":1}}'
    assert result["values_loaded"] == len(repository.values) == 10
    assert result["planned_grids"] == 6
    assert result["completed_grids"] == result["grids_fetched"] == 5
    assert result["failed_grids"] == result["deferred_grids"] == 1
    assert result["grid_failure_counts"] == {code: 1}
    assert result["deferred_grid_ids"] == [f"grid:{failed_grid}:127"]
    assert result["previous_data_preserved"] is True
    assert all(value.location_id != f"g{failed_grid - 50:02d}-0" for value in repository.values)
    assert "private" not in repository.runs[-1].error


def test_only_one_of_300_grids_succeeds_and_collection_remains_partial():
    from kortravelweather.models import WeatherLocation

    class Client(_Client):
        async def now(self, **kwargs):
            if (kwargs["nx"], kwargs["ny"]) != (60, 127):
                return SimpleNamespace(raw={"items": []})
            return await super().now(**kwargs)

    repository = Repository()
    targets = [
        kma_weather.WeatherTarget(WeatherLocation(
            location_id=f"{x}-{y}", name=f"{x}-{y}", latitude=37.5, longitude=127, nx=x, ny=y,
        ))
        for x in range(50, 70) for y in range(120, 135)
    ]
    result = kma_weather.run_weather_sync(
        repository=repository, client=Client(), targets=targets,
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
    )
    assert result["status"] == repository.runs[-1].status == "partial"
    assert result["completed_grids"] == 1 and result["failed_grids"] == 299
    assert result["values_loaded"] == 1


def test_all_grids_failed_is_real_failed_not_zero_value_success():
    repository = Repository()

    class Client(_Client):
        async def now(self, **kwargs):
            raise KmaError("private URL", failure_kind="server", status_code=503)

    with pytest.raises(kma_weather.KmaAllGridsFailedError) as caught:
        kma_weather.run_weather_sync(
            repository=repository, client=Client(), targets=_targets(6, 1),
            base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
        )
    assert repository.runs[-1].status == "failed" and not repository.values
    assert caught.value.kma_diagnostics["failed_grids"] == 6
    assert caught.value.grid_failure_counts == {"PROVIDER_SERVER": 6}
    assert repository.runs[-1].error == "KMA_ALL_GRIDS_FAILED"


@pytest.mark.parametrize("kind,status", [
    ("auth", 403), ("quota", None), ("rate_limit", 429), ("request", None),
    ("network", 429), ("server", 401),
])
def test_common_provider_refusal_remains_fatal_and_stops_new_requests(kind, status):
    repository, calls = Repository(), []

    class Client(_Client):
        async def now(self, **kwargs):
            calls.append(kwargs["nx"])
            raise KmaError("provider refused", failure_kind=kind, status_code=status)

    with pytest.raises(KmaError):
        kma_weather.run_weather_sync(
            repository=repository, client=Client(), targets=_targets(8, 1),
            base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
        )
    assert calls == [50, 51, 52, 53]  # 이미 시작한 bounded window만 정리한다.
    assert repository.runs[-1].status == "failed" and not repository.values


def _drift_error(message):
    """python-kma-api#35의 ``KmaSchemaDriftError``(``KmaParseError`` 하위, parse·재시도 불가)."""
    from kma.exceptions import KmaParseError

    try:
        from kma.exceptions import KmaSchemaDriftError
    except ImportError:  # 옛 pin 호환 — 이름 접미사로 판정하므로 같은 모양이면 된다.
        class KmaSchemaDriftError(KmaParseError):  # type: ignore[no-redef]
            pass

    error = KmaSchemaDriftError.__new__(KmaSchemaDriftError)
    KmaError.__init__(error, message, failure_kind="parse")
    return error


def test_schema_drift_on_one_grid_is_isolated_and_counted():
    """초단기실황은 격자마다 응답 하나다. 한 격자의 T1H 부재로 매시 run 전체를 죽이지 않는다."""
    repository = Repository()

    class Client(_Client):
        async def now(self, **kwargs):
            if kwargs["nx"] == 52:
                raise _drift_error("getUltraSrtNcst: T1H 없음")
            return await super().now(**kwargs)

    result = kma_weather.run_weather_sync(
        repository=repository, client=Client(), targets=_targets(6, 2),
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
    )
    assert result["status"] == "partial"
    assert repository.runs[-1].status == "partial"
    assert result["grid_failure_counts"] == {"PROVIDER_SCHEMA_DRIFT": 1}
    assert result["deferred_grid_ids"] == ["grid:52:127"]


def test_schema_drift_on_five_grids_fails_the_run():
    """서로 다른 격자 MAX_SCHEMA_DRIFT_GRIDS개에서 나오면 원천 형식이 바뀐 것이다."""
    repository, calls = Repository(), []

    class Client(_Client):
        async def now(self, **kwargs):
            calls.append(kwargs["nx"])
            raise _drift_error("getUltraSrtNcst: T1H 없음")

    with pytest.raises(KmaError) as caught:
        kma_weather.run_weather_sync(
            repository=repository, client=Client(), targets=_targets(12, 1),
            base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
        )
    assert type(caught.value).__name__ == "KmaSchemaDriftError"
    assert kma_weather.MAX_SCHEMA_DRIFT_GRIDS <= len(calls) < 12  # 남은 격자를 다 묻지 않는다.
    assert repository.runs[-1].status == "failed" and not repository.values
    assert "T1H" in (repository.runs[-1].error or "")


@pytest.mark.asyncio
async def test_cancel_after_recoverable_failure_joins_all_remaining_fetches():
    repository, started, active = Repository(), asyncio.Event(), set()

    class Client(_Client):
        async def now(self, **kwargs):
            if kwargs["nx"] == 50:
                raise KmaError("network unavailable", failure_kind="network")
            active.add(kwargs["nx"])
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                active.remove(kwargs["nx"])

    task = asyncio.create_task(kma_weather._run_weather_sync(
        repository=repository, client=Client(), targets=_targets(8, 1),
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
    ))
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not active and repository.runs[-1].status == "failed"


# 정하기 전에 함께 보낸 요청은 그대로 끝난다.
PROBES = kma_weather.NOWCAST_PROBE_GRIDS + kma_weather.GRID_FETCH_CONCURRENCY - 1


def _nowcast(current, previous, *, grids=40):
    """``current``·``previous``가 참인 격자만 이번 시각·직전 시각 자료가 있다."""
    calls = []

    class Client(_Client):
        async def now(self, *, nx, ny, when=None):
            calls.append((nx, when))
            if not (current if when is None else previous)(nx):
                return SimpleNamespace(raw={"items": []})
            return await super().now(nx=nx, ny=ny)

    repository = Repository()
    result = kma_weather.run_weather_sync(
        repository=repository, client=Client(), targets=_targets(grids, 1),
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
    )
    return result, calls, repository


def test_late_nowcast_falls_back_without_asking_every_grid_twice():
    """이번 시각이 아직 없으면 몇 격자만 확인하고 나머지는 직전 시각만 부른다."""
    result, calls, repository = _nowcast(lambda _: False, lambda _: True)
    assert result["status"] == "success" and len(repository.values) == 40
    assert result["nowcast_fallbacks"] == 40
    assert result["nowcast_empty_responses"] == len(calls) - 40 <= PROBES
    assert result["requests_fetched"] == len(calls)
    late = [when for _, when in calls if when is not None]
    age = (kma_weather.kst_now() - max(late)).total_seconds()
    assert 3600 <= age < 3700


def test_grids_without_any_nowcast_do_not_hide_the_current_hour():
    """앞쪽 격자에 자료가 늘 없어도 나머지는 이번 시각을 받는다."""
    result, calls, _ = _nowcast(lambda nx: nx >= 55, lambda nx: nx >= 55)
    assert result["completed_grids"] == 35 and result["nowcast_fallbacks"] == 0
    assert result["grid_failure_counts"] == {"PROVIDER_NO_DATA": 5}
    assert len(calls) - 40 <= PROBES


def test_empty_source_costs_only_a_few_extra_calls_and_keeps_saved_values():
    repository_calls = []
    with pytest.raises(kma_weather.KmaAllGridsFailedError) as caught:
        _nowcast(
            lambda _: False,
            lambda nx: repository_calls.append(nx) or False,
        )
    assert len(repository_calls) <= PROBES
    assert caught.value.kma_diagnostics["nowcast_empty_responses"] == 40
    assert caught.value.kma_diagnostics["nowcast_fallbacks"] == 0


def test_a_grid_missing_after_the_hour_is_published_is_asked_once():
    result, calls, _ = _nowcast(lambda nx: nx != 70, lambda _: True)
    assert len(calls) == 40 and result["nowcast_empty_responses"] == 1
    assert result["deferred_grid_ids"] == ["grid:70:127"]


def test_mixed_grids_keep_the_extra_calls_bounded():
    """직전 시각이 있는 격자와 없는 격자가 섞여도 추가 호출이 정해진 수를 넘지 않는다."""
    result, calls, _ = _nowcast(lambda _: False, lambda nx: nx % 2 == 0)
    assert len(calls) - 40 <= PROBES + kma_weather.NOWCAST_PROBE_GRIDS - 1
    assert result["status"] == "partial"


HOUR = datetime(2026, 12, 23, 10, tzinfo=KST)


class _Hours(_Client):
    """``now``시의 원천. ``late``면 이번 시각이 아직 없고 ``gone``에 든 시각은 자료가 없다."""

    def __init__(self, now, *, late=False, gone=(), error=None):
        self.now_hour, self.late, self.gone, self.error = now, late, gone, error
        self.calls = []

    async def now(self, *, nx, ny, when=None):
        hour = self.now_hour
        if when is not None:
            hour = (when - ULTRA_SRT_NCST_DELAY).replace(minute=0, second=0, microsecond=0)
            if self.error is not None:
                raise self.error
        self.calls.append((nx, hour))
        if (when is None and self.late) or hour in self.gone:
            return SimpleNamespace(raw={"items": []})
        return SimpleNamespace(raw={"items": [{
            "baseDate": f"{hour:%Y%m%d}", "baseTime": f"{hour:%H%M}", "nx": nx, "ny": ny,
            "category": "T1H", "obsrValue": str(hour.hour),
        }]})


def _hourly(repository, client, monkeypatch, *, grids=6, targets=None):
    for module in (kma_weather, weather_repository):
        monkeypatch.setattr(
            module, "kst_now", lambda: client.now_hour + timedelta(minutes=20)
        )
    return kma_weather.run_weather_sync(
        repository=repository, client=client, targets=targets or _targets(grids, 2),
        base_datasets=frozenset({kma_weather.KMA_ULTRA_SHORT_NOWCAST}),
    )


class _Stored(Repository):
    def locations_without_value_at(self, location_ids, *, provider, dataset_key, target_at):
        stored = {value.location_id for value in self.values if value.target_at == target_at}
        return [item for item in location_ids if item not in stored]

    def source_entities_fetched(self, *, provider, dataset_key, start, end):
        return {
            source["source_entity_id"] for source in self.sources
            if start <= source["fetched_at"] < end
        }

    def sync_runs_started_since(self, run, since):
        return 1

    @asynccontextmanager
    async def daily_calls(self, key, *, limit):
        async def take():
            self.calls_today = getattr(self, "calls_today", 0) + 1
            return self.calls_today <= limit
        yield take


def _late_then(repository, client, monkeypatch, **options):
    """정상 회차와 늦은 회차를 한 번씩 지난 뒤 ``client``로 돈 결과."""
    before = client.now_hour - timedelta(hours=2)
    _hourly(repository, _Hours(before), monkeypatch, **options)
    _hourly(repository, _Hours(before + timedelta(hours=1), late=True), monkeypatch, **options)
    return _hourly(repository, client, monkeypatch, **options)


def _hours(repository):
    return {value.target_at.astimezone(KST).hour for value in repository.values}


def test_the_hour_skipped_by_a_late_run_is_fetched_once_by_the_next(monkeypatch):
    repository = _Stored()
    runs = []
    for step, late in ((0, False), (1, True), (2, False), (3, False)):
        client = _Hours(HOUR + timedelta(hours=step), late=late)
        runs.append((client, _hourly(repository, client, monkeypatch)))
    assert _hours(repository) == {10, 11, 12, 13}
    # 늦은 회차 다음에만 격자마다 한 번 더 부른다.
    assert [result["nowcast_backfilled"] for _, result in runs] == [0, 0, 6, 0]
    assert [len(client.calls) for client, _ in runs[2:]] == [12, 6]
    assert runs[2][1]["requests_fetched"] == 12
    assert all(result["status"] == "success" for _, result in runs)
    filled = [v for v in repository.values if v.target_at == HOUR + timedelta(hours=1)]
    assert len(filled) == 12 and {v.value_number for v in filled} == {11}


@pytest.mark.parametrize("period", [2, 4])
def test_grids_new_to_the_rotation_are_not_a_gap(monkeypatch, period):
    """매시 도는 두 격자와 ``period``회차마다 한 번 오는 격자가 섞인 수집."""
    repository, every = _Stored(), _targets(2 + 2 * period, 1)
    backfilled = {}
    for step in range(10):
        slot = 2 + 2 * (step % period)
        client = _Hours(HOUR + timedelta(hours=step), late=step == 6)
        result = _hourly(
            repository, client, monkeypatch, targets=every[:2] + every[slot:slot + 2]
        )
        backfilled[step] = result["nowcast_backfilled"]
    # 늦은 회차가 받은 격자 가운데 이번에도 온 것은 매시 도는 둘뿐이다.
    assert {step: count for step, count in backfilled.items() if count} == {7: 2}
    for target in every[:2]:
        stored = {
            value.target_at for value in repository.values
            if value.location_id == target.location.location_id
        }
        assert stored == {HOUR + timedelta(hours=step) for step in range(10)}


def test_consecutive_late_runs_leave_no_gap_and_ask_for_nothing_more(monkeypatch):
    repository = _Stored()
    _hourly(repository, _Hours(HOUR), monkeypatch)
    for step in (1, 2, 3):
        client = _Hours(HOUR + timedelta(hours=step), late=True)
        assert _hourly(repository, client, monkeypatch)["nowcast_backfilled"] == 0
        assert len(client.calls) <= 6 + PROBES
    assert _hours(repository) == {10, 11, 12}


def test_an_hour_the_source_never_had_is_asked_once(monkeypatch):
    repository, lost = _Stored(), HOUR + timedelta(hours=1)
    first = _Hours(HOUR + timedelta(hours=2), gone={lost})
    assert _late_then(repository, first, monkeypatch)["nowcast_backfilled"] == 0
    assert len(first.calls) == 12
    second = _Hours(HOUR + timedelta(hours=3), gone={lost})
    result = _hourly(repository, second, monkeypatch)
    assert result["status"] == "success" and len(second.calls) == 6


@pytest.mark.parametrize("error", [
    KmaError("x", failure_kind="server"), KmaError("x", failure_kind="http", status_code=429),
])
def test_a_failed_backfill_keeps_the_finished_run(monkeypatch, error):
    repository = _Stored()
    result = _late_then(
        repository, _Hours(HOUR + timedelta(hours=2), error=error), monkeypatch
    )
    assert result["status"] == "success" and repository.runs[-1].error is None
    assert result["nowcast_backfilled"] == 0 and _hours(repository) == {10, 12}


def test_backfill_keeps_the_newest_value_in_the_database(monkeypatch, weather_test_database_url):
    repository = WeatherRepository(weather_test_database_url)
    targets = _targets(2, 2)
    for target in targets:
        repository.create_location(target.location)
    for step, late in ((0, False), (1, True), (2, False)):
        client = _Hours(HOUR + timedelta(hours=step), late=late)
        result = _hourly(repository, client, monkeypatch, grids=2)
    assert result["nowcast_backfilled"] == 2 and result["values_loaded"] == 8
    ids = [target.location.location_id for target in targets]
    for step in range(3):
        assert repository.locations_without_value_at(
            ids, provider="python-kma-api", dataset_key=kma_weather.KMA_ULTRA_SHORT_NOWCAST,
            target_at=HOUR + timedelta(hours=step),
        ) == []
    latest = repository.latest_values(ids[0], limit=1, now=HOUR + timedelta(hours=2, minutes=30))
    assert [value.target_at for value in latest] == [HOUR + timedelta(hours=2)]


@pytest.mark.parametrize("grids", [1, 171, 300, 360])
def test_a_day_of_collection_and_backfill_stays_under_the_limit(grids):
    per_run = grids + kma_weather.NOWCAST_EXTRA_CALLS
    used = 0
    # 늦은 회차와 정상 회차가 번갈아 온 날. 정기 수집은 늘 가장 많이 부른 것으로 센다.
    for hour in range(24):
        now = datetime(2026, 12, 23, hour, 20, tzinfo=KST)
        limit = kma_weather.nowcast_backfill_limit(grids=grids, runs_today=hour + 1, now=now)
        if hour % 2:
            used = max(used, min(used + grids, limit))
    assert 24 * per_run + used <= kma_weather.NOWCAST_DAILY_CALLS
    # 손으로 더 돌린 실행의 몫도 먼저 뺀다.
    now = datetime(2026, 12, 23, 12, 20, tzinfo=KST)
    plain, extra = (
        kma_weather.nowcast_backfill_limit(grids=grids, runs_today=runs, now=now)
        for runs in (13, 15)
    )
    assert extra == max(0, plain - 2 * per_run)
    # 정기 실행 앞에 손으로 돌려도 그 시각의 정기 실행 몫이 남는다.
    assert plain <= max(0, kma_weather.NOWCAST_DAILY_CALLS - 24 * per_run)


def test_the_daily_limit_skips_only_the_backfill(monkeypatch):
    # 남은 몫이 적거나 없으면 보충만 줄이고 정상 수집은 그대로 한다.
    for limit, filled in ((4, 4), (0, 0)):
        monkeypatch.setattr(kma_weather, "nowcast_backfill_limit", lambda limit=limit, **_: limit)
        client = _Hours(HOUR + timedelta(hours=2))
        result = _late_then(_Stored(), client, monkeypatch)
        assert result["nowcast_backfilled"] == filled
        assert result["nowcast_backfill_skipped"] == 6 - filled
        assert result["status"] == "success" and result["completed_grids"] == 6
        assert len(client.calls) == 6 + filled


def test_backfill_is_sent_once_without_library_retries(monkeypatch):
    seen = []

    class Client(_Hours):
        retries = 3

        async def now(self, *, nx, ny, when=None):
            seen.append((when is not None, self.retries))
            return await super().now(nx=nx, ny=ny, when=when)

    client = Client(HOUR, error=KmaError("x", failure_kind="server"))
    _late_then(_Stored(), client, monkeypatch)
    assert set(seen) == {(False, 3), (True, 0)} and client.retries == 3


def test_the_daily_count_survives_a_restart(monkeypatch, weather_test_database_url):
    monkeypatch.setattr(kma_weather, "nowcast_backfill_limit", lambda **_: 3)
    setup = WeatherRepository(weather_test_database_url)
    with setup.engine.begin() as connection:
        connection.execute(delete(OutboundRateRow))
    for target in _targets(2, 2):
        setup.create_location(target.location)
    setup.engine.dispose()
    skipped = []
    for step, late in enumerate((False, True, False, True, False)):
        # 실행마다 새 저장소를 만들어 다시 뜬 프로세스를 흉내 낸다.
        repository = WeatherRepository(weather_test_database_url)
        client = _Hours(HOUR + timedelta(hours=step), late=late)
        result = _hourly(repository, client, monkeypatch, grids=2)
        assert result["status"] == "success"
        skipped.append((result["nowcast_backfilled"], result["nowcast_backfill_skipped"]))
        run = repository.list_sync_runs(limit=1)[0]
        assert repository.sync_runs_started_since(run, HOUR.replace(hour=0)) == step + 1
        repository.engine.dispose()
    assert skipped == [(0, 0), (0, 0), (2, 0), (0, 0), (1, 1)]
