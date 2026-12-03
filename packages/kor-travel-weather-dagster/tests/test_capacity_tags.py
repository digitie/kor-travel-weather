"""weather 슬롯 하나를 5분 특보에 남기는 ``kortravelweather/capacity`` tag(capacity.py).

공용 instance의 tag 상한(Manager registry ``hosts.odroid``)은 ``batch`` 값만 묶는다. 예약 job에
tag가 붙으면 특보가 다시 batch 뒤에 서고, batch job에서 빠지면 예약 슬롯을 batch가 먹는다 —
둘 다 여기서 막는다.
"""

from __future__ import annotations

from kortravelweather_dagster import capacity, definitions


def _jobs():
    repository = definitions.defs.get_repository_def()
    jobs = [job for job in repository.get_all_jobs() if not job.name.startswith("__ASSET_JOB")]
    assert len(jobs) >= 20
    return {job.name: job for job in jobs}


def test_reserved_jobs_exist_and_stay_off_the_batch_cap() -> None:
    jobs = _jobs()
    assert set(jobs) >= capacity.RESERVED_JOBS
    for name in capacity.RESERVED_JOBS:
        assert capacity.CAPACITY_TAG not in jobs[name].run_tags, name


def test_every_other_job_is_batch() -> None:
    for name, job in _jobs().items():
        if name in capacity.RESERVED_JOBS or name in definitions.COMMON_OWNED_JOBS:
            continue
        assert job.run_tags.get(capacity.CAPACITY_TAG) == capacity.BATCH, name


def test_long_and_frequent_batch_jobs_are_capped() -> None:
    # 2026-12-03 odroid 24시간 실측에서 슬롯을 오래 쥔 job들(평균 분): 단기예보 120,
    # 외부 sweep 40, AirKorea 16, 초단기예보 15, 상세 상태 예보 12. batch여야 예약이 의미가 있다.
    jobs = _jobs()
    for name in ("kma_short_forecast_job", "airkorea_weather_job", "kma_ultra_short_forecast_job",
                 "kma_ultra_short_nowcast_job", "weather_detail_state_forecast_job",
                 "weather_detail_state_current_job", "openweathermap_forecast_weather_job"):
        assert jobs[name].run_tags[capacity.CAPACITY_TAG] == capacity.BATCH, name


def test_alert_jobs_are_reserved() -> None:
    # 특보 두 job은 batch 상한 밖이다 — 매시 특보가 batch 뒤에서 p50 502초를 기다렸다(2026-12-03).
    assert {"kma_regional_alert_events_job", "kma_weather_alerts_job"} <= capacity.RESERVED_JOBS


def test_reserved_jobs_are_on_top_of_the_queue() -> None:
    # 예약 슬롯이 비어도 공용 큐(전역 상한)에서는 priority로 앞에 선다.
    # 매시 특보(5)는 priority 규칙대로 둔다.
    jobs = _jobs()
    for name in capacity.RESERVED_JOBS - {"kma_weather_alerts_job"}:
        assert jobs[name].run_tags["dagster/priority"] == "10", name
