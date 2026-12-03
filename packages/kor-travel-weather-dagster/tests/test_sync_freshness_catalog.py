"""수집 정지 경보의 표(``kortravelweather.sync_freshness``)가 실제 정규 schedule과 같은지 본다.

API는 Dagster를 import하지 않으므로 "어느 provider/dataset이 얼마 간격으로 도는가"를 core 표에
따로 둔다. schedule을 더하거나 cron을 바꾸고 표를 그대로 두면 경보가 틀린 임계로 울리거나
(간격이 늘었는데 임계 그대로) 새 수집을 아예 보지 않는다 — 이 시험이 그 어긋남을 잡는다.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from croniter import croniter
from kortravelweather_dagster import definitions
from kortravelweather_dagster.definitions import (
    EXTERNAL_COLLECTIONS,
    MISSED_TICK_CATCH_UPS,
    REGIONAL_COLLECTIONS,
    SCHEDULED_EXTERNAL_COLLECTIONS,
    defs,
    external_weather_schedules,
    regional_weather_schedules,
)

from kortravelweather.alert_events import ALERT_DATASET, ALERT_PROVIDER
from kortravelweather.providers.airkorea import AIRKOREA_PROVIDER
from kortravelweather.sync_freshness import SCHEDULED_DATASETS

KMA = "python-kma-api"

#: 정규 수집 schedule 이름 → 그 run이 남기는 sync run의 (provider, dataset).
_KMA_AND_AIRKOREA = {
    "hourly_kma_ultra_short_nowcast": {(KMA, "kma_ultra_short_nowcast")},
    "hourly_kma_ultra_short_forecast": {(KMA, "kma_ultra_short_forecast")},
    "kma_short_forecast_publish_hours": {(KMA, "kma_short_forecast")},
    "kma_mid_forecast_publish_hours": {(KMA, "kma_mid_forecast")},
    "hourly_kma_weather_alerts": {(KMA, "kma_weather_alerts")},
    "hourly_airkorea_weather": {
        (AIRKOREA_PROVIDER, "airkorea_station_catalog"),
        (AIRKOREA_PROVIDER, "airkorea_realtime_measurement"),
    },
}
#: sync run을 남기지 않는(수집이 아닌) schedule. 새 schedule은 이 목록이나 위 표 중 하나에
#: 들어가야 한다.
_NOT_COLLECTIONS = {
    "daily_weather_retention",
    "short_forecast_retention_every_ten_minutes",
}


def _max_gap_seconds(cron: str, timezone: str | None) -> int:
    """cron의 두 tick 사이 가장 긴 간격(2주 동안)."""
    start = datetime(2026, 11, 2, tzinfo=ZoneInfo(timezone or "UTC"))
    iterator = croniter(cron, start)
    previous = iterator.get_next(datetime)
    longest = timedelta(0)
    while previous < start + timedelta(days=14):
        current = iterator.get_next(datetime)
        longest = max(longest, current.astimezone(UTC) - previous.astimezone(UTC))
        previous = current
    return int(longest.total_seconds())


def _schedules() -> dict[str, object]:
    return {schedule.name: schedule for schedule in defs.schedules}


def _expected() -> dict[tuple[str, str], int]:
    """실제 정규 schedule에서 계산한 (provider, dataset) → 최대 tick 간격."""
    schedules = _schedules()
    expected: dict[tuple[str, str], int] = {}

    def add(pairs: set[tuple[str, str]], gap: int) -> None:
        for pair in pairs:
            assert pair not in expected, f"{pair}를 두 schedule이 수집한다"
            expected[pair] = gap

    for name, pairs in _KMA_AND_AIRKOREA.items():
        schedule = schedules[name]
        add(pairs, _max_gap_seconds(schedule.cron_schedule, schedule.execution_timezone))
    alert_schedule = next(
        schedule for schedule in defs.schedules
        if schedule.job_name == "kma_regional_alert_events_job"
    )
    add(
        {(ALERT_PROVIDER, ALERT_DATASET)},
        _max_gap_seconds(alert_schedule.cron_schedule, alert_schedule.execution_timezone),
    )
    for collection, schedule in zip(
        SCHEDULED_EXTERNAL_COLLECTIONS, external_weather_schedules, strict=True
    ):
        assert schedule.job_name == collection.job_name
        add(
            {(collection.provider_key, dataset) for dataset in collection.dataset_keys()},
            _max_gap_seconds(schedule.cron_schedule, schedule.execution_timezone),
        )
    for collection, schedule in zip(REGIONAL_COLLECTIONS, regional_weather_schedules, strict=True):
        assert schedule.job_name == collection.job_name
        # 보충 tick은 정규 tick이 실패했을 때만 run을 만든다 — 간격은 정규 cron으로 잰다.
        add(
            {(collection.provider_key, collection.dataset_key)},
            _max_gap_seconds(collection.regular_cron_schedule, schedule.execution_timezone),
        )
    return expected


def test_the_stall_catalog_matches_the_regular_schedules() -> None:
    catalog = {
        (entry.provider, entry.dataset): entry.interval_seconds for entry in SCHEDULED_DATASETS
    }
    assert catalog == _expected()


def test_every_schedule_is_either_a_collection_or_known_not_to_be_one() -> None:
    """새 수집 schedule이 표 밖에 남지 않게 한다."""
    collection_jobs = {
        *{collection.job_name for collection in SCHEDULED_EXTERNAL_COLLECTIONS},
        *{collection.job_name for collection in REGIONAL_COLLECTIONS},
        "kma_regional_alert_events_job",
    }
    catch_up_jobs = {
        _schedules()[name].job_name for name in MISSED_TICK_CATCH_UPS
    }
    unknown = []
    for schedule in defs.schedules:
        if schedule.name in _KMA_AND_AIRKOREA or schedule.name in _NOT_COLLECTIONS:
            continue
        if schedule.job_name in collection_jobs:
            continue
        # 놓친 tick 보충 schedule은 정규 schedule과 같은 job을 돌린다.
        if schedule.job_name in catch_up_jobs and schedule.name not in MISSED_TICK_CATCH_UPS:
            continue
        # export·상세 상태처럼 수집 run 행을 남기지 않는 job.
        if not any(
            schedule.job_name == job.name for job in definitions._COLLECTION_JOBS
        ):
            continue
        unknown.append((schedule.name, schedule.job_name))
    assert unknown == []


def test_unscheduled_external_providers_are_not_watched() -> None:
    """schedule이 없는(켜도 수동 실행만 되는) 외부 provider는 run이 없어도 정지가 아니다."""
    watched = {entry.provider for entry in SCHEDULED_DATASETS}
    for collection in EXTERNAL_COLLECTIONS:
        if collection not in SCHEDULED_EXTERNAL_COLLECTIONS:
            assert collection.provider_key not in watched
