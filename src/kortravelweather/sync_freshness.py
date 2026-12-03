"""수집 정지(collection stalled) 경보가 보는 정규 수집 목록과 임계.

``ktw_sync_failing``(상태 경보)은 끝난 run이 실패해야 울린다. run이 아예 생기지 않으면(schedule이
멈춤, daemon·code-server가 tick을 못 냄, job이 늘 시작 전에 죽음) 아무것도 실패하지 않아 조용하고,
48시간 창이 지나면 그 provider/dataset은 상태 gauge에서 사라진다. 그래서 API가 정규 schedule로
도는 provider/dataset마다 **마지막으로 살아 있던 때(성공·partial run 시작, 또는 의도된 건너뜀) 뒤
지난 시간**을 매 scrape 계산하고
(``ktw_sync_last_success_age_seconds``), 그 dataset의 임계(``ktw_sync_stall_threshold_seconds``)를
넘으면 ``KorTravelWeatherCollectionStalled``가 울린다.

임계의 정본은 이 표 하나다(경보 규칙은 두 gauge를 비교만 한다). ``interval_seconds``는 정규
schedule에서 **가장 긴 tick 간격**이고 임계는 그 3배, 최소 90분이다 — 정규 tick 둘을 연달아
놓쳐도(배포 중 schedule pause, 일시 장애) 울리지 않고, 셋째도 살아 있지 못하면 울린다. 하한 90분은
5분 주기 발표 관측 때문이다: daemon CPU 포화로 tick이 35~90분 비는 일이 운영 8일에 9번
있었다(수집이 늦었을 뿐 멈추지 않았다).
보충 tick(catch-up)은 간격에 넣지 않는다: 정규 tick 하나가 실패해도 보충이 채우지만, 임계는
보충이 없다고 보고 잡는다.

이 표는 Dagster definitions(``kortravelweather_dagster.definitions``)의 정규 schedule과 같아야 한다.
API는 Dagster를 import하지 않으므로 표를 여기 두고, Dagster 쪽 시험
(``packages/kor-travel-weather-dagster/tests/test_sync_freshness_catalog.py``)이 실제 schedule의
job → provider/dataset과 cron 최대 간격을 이 표와 맞춰 본다. schedule을 더하거나 cron을 바꾸면 그
시험이 이 표를 고치라고 실패한다.

켜진 provider(``WeatherSettings.enabled_providers``)의 항목만 본다. 끈 provider는 run이 없어도
울리지 않는다. 운영자가 Dagster UI에서 schedule만 멈춘 것은 구분하지 못한다(정의상 RUNNING).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import NamedTuple

#: 임계 = 정규 tick 최대 간격 × 이 배수.
STALL_INTERVAL_MULTIPLIER = 3
#: 임계 하한(초). 5분 주기 발표 관측도 90분은 기다린다(모듈 설명).
STALL_MIN_SECONDS = 90 * 60
#: 살아 있던 때로 믿는 창(시간). 이보다 오래전에만 살아 있던 pair(한 번도 살아 있지 못했거나,
#: 오래 꺼졌다 다시 켠 provider)는 이 창 안 첫 run과 API 시작 중 이른 쪽을 "켠 시각"으로 본다.
#: 가장 큰 임계(하루 1회 중기예보 72시간)보다 길어야 한다 — 시험이 고정한다.
FIRST_RUN_WINDOW_HOURS = 7 * 24

_HOUR = 3600

KMA = "python-kma-api"
AIRKOREA = "python-airkorea-api"
KHOA = "python-khoa-api"
KRFOREST = "python-krforest-api"
KREX = "python-krex-api"


@dataclass(frozen=True, slots=True)
class ScheduledDataset:
    """정규 schedule이 run을 남기는 provider/dataset 하나."""

    provider: str
    dataset: str
    #: 정규 schedule의 가장 긴 tick 간격(초).
    interval_seconds: int

    @property
    def stall_threshold_seconds(self) -> int:
        return max(STALL_INTERVAL_MULTIPLIER * self.interval_seconds, STALL_MIN_SECONDS)


def _external(provider: str, interval: int) -> tuple[ScheduledDataset, ...]:
    # W-EXP-SPLIT-01: current·forecast가 각자 job·schedule이고 run도 dataset마다 따로다.
    return (
        ScheduledDataset(provider, f"{provider}_current", interval),
        ScheduledDataset(provider, f"{provider}_forecast", interval),
    )


SCHEDULED_DATASETS: tuple[ScheduledDataset, ...] = (
    # 매시(초단기실황 :20, 초단기예보 :00, 특보 :05).
    ScheduledDataset(KMA, "kma_ultra_short_nowcast", _HOUR),
    ScheduledDataset(KMA, "kma_ultra_short_forecast", _HOUR),
    ScheduledDataset(KMA, "kma_weather_alerts", _HOUR),
    # 단기예보 발표 시각(02·05·…·23시 :15) — 3시간 간격.
    ScheduledDataset(KMA, "kma_short_forecast", 3 * _HOUR),
    # 중기예보 하루 1회(18:30). 중기 지역 target이 없으면 run 없이 건너뛰고 건너뜀을 남긴다.
    ScheduledDataset(KMA, "kma_mid_forecast", 24 * _HOUR),
    # 지역별 발표 관측 5분 주기 → 임계는 하한 90분. 같은 오류가 이어지면 schedule이 간격을
    # 늘리지만(최대 60분), 그동안은 살아 있는 run이 없으니 정지로 본다.
    ScheduledDataset(KMA, "kma_regional_alert_events", 5 * 60),
    # 매시 :35. 한 run이 관측소 목록과 측정값 두 run 행을 남긴다.
    ScheduledDataset(AIRKOREA, "airkorea_station_catalog", _HOUR),
    ScheduledDataset(AIRKOREA, "airkorea_realtime_measurement", _HOUR),
    # 실제로 sweep하는(slow 그룹) 외부 provider만 schedule이 있다. 3시간 주기. credential이 없으면
    # run 없이 건너뛰고 건너뜀을 남긴다(compose 기본값은 key 없이 weatherapi·openweathermap을 켠다).
    *_external("open_meteo", 3 * _HOUR),
    *_external("openweathermap", 3 * _HOUR),
    *_external("weatherapi", 3 * _HOUR),
    # 지역 원천 정규 tick 05·17시 — 12시간 간격(보충 tick 06·08·18·20시는 넣지 않는다).
    ScheduledDataset(KRFOREST, "krforest_mountain_weather", 12 * _HOUR),
    ScheduledDataset(KHOA, "khoa_beach_index", 12 * _HOUR),
    ScheduledDataset(KREX, "krex_restarea_weather", 12 * _HOUR),
    ScheduledDataset(KRFOREST, "krforest_dust", 12 * _HOUR),
)


class SyncFreshness(NamedTuple):
    """pair 하나의 수집 정지 원천(``WeatherRepository.sync_state_snapshot``)."""

    provider: str
    dataset: str
    #: 마지막 ``success``·``partial`` run의 시작 시각(창 없음).
    last_alive_at: datetime | None
    #: 마지막 의도된 건너뜀(``weather_sync_skips``).
    last_skipped_at: datetime | None
    #: 살아 있던 때가 창 안에 없을 때만: 창 안 첫 run 시작(상태 무관).
    first_run_at: datetime | None
    #: 마지막 의도된 건너뜀의 이유(``SKIP_REASONS``).
    skip_reason: str | None = None
    #: 마지막 건너뜀 **뒤에** 시작한 마지막 run(상태 무관). 없으면 None.
    run_after_skip_at: datetime | None = None


#: 의도된 건너뜀의 이유. Dagster가 ``record_sync_skip``에 넘기는 값이고 metric label이 된다.
SKIP_CREDENTIAL_MISSING = "credential_missing"
SKIP_MID_TARGETS_MISSING = "mid_targets_missing"
SKIP_REASONS = frozenset({SKIP_CREDENTIAL_MISSING, SKIP_MID_TARGETS_MISSING})


class SyncStateSnapshot(NamedTuple):
    """``WeatherRepository.sync_state_snapshot`` 한 번의 결과와 그 조회에 쓴 시각."""

    states: list[tuple[str, str, str, str | None]]
    freshness: list[SyncFreshness]
    now: datetime
    window_start: datetime


def skipping_reason(row: SyncFreshness | None) -> str | None:
    """지금 "건너뛰는 중"이면 그 이유, 아니면 None.

    마지막 생존 신호가 살아 있는 run이 아니라 의도된 건너뜀일 때다 — credential이 빠졌거나 중기
    target이 없어 run 없이 끝나고 있다. 수집 정지 경보는 건너뜀을 살아 있음으로 세므로, 운영 key를
    잃어도 조용하지 않게 이 신호를 따로 낸다. 건너뜀 뒤에 **어떤** run이라도 시작했으면(예: key를
    넣었는데 틀려 실패만 이어짐) 더 이상 건너뛰는 중이 아니다 — 그 실패는 SyncFailed가 말한다.
    """
    if row is None or row.last_skipped_at is None:
        return None
    if row.run_after_skip_at is not None and row.run_after_skip_at > row.last_skipped_at:
        return None
    if row.last_alive_at is not None and row.last_alive_at >= row.last_skipped_at:
        return None
    return row.skip_reason if row.skip_reason in SKIP_REASONS else "other"


def stalled_since(
    row: SyncFreshness | None, *, window_start: datetime, observed_since: datetime
) -> datetime:
    """나이를 셀 기준 시각.

    창 안에 살아 있던 때가 있으면 그 시각. 없으면(한 번도 살아 있지 못했거나 오래 꺼졌다 다시 켬)
    "켠 시각"을 보수적으로(늦게) 잡는다: 창 안 첫 run 시작과 API 프로세스 시작(``observed_since``)
    중 이른 쪽. provider를 켜려면 env를 바꿔 API도 다시 띄우므로 둘 다 실제로 켠 시각보다 늦다 —
    켠 직후 첫 tick 전에 울리지 않는다. 대가: run이 하나도 없는 채 API가 임계보다 자주 재시작되면
    울리지 않는다.
    """
    if row is not None:
        alive = max(
            (moment for moment in (row.last_alive_at, row.last_skipped_at) if moment is not None),
            default=None,
        )
        if alive is not None and alive >= window_start:
            return alive
        if row.first_run_at is not None:
            return min(row.first_run_at, observed_since)
    return observed_since


def scheduled_datasets(enabled_providers: Iterable[str]) -> tuple[ScheduledDataset, ...]:
    """켜진 provider의 정규 수집만."""
    enabled = set(enabled_providers)
    return tuple(entry for entry in SCHEDULED_DATASETS if entry.provider in enabled)


__all__ = [
    "FIRST_RUN_WINDOW_HOURS",
    "SCHEDULED_DATASETS",
    "STALL_INTERVAL_MULTIPLIER",
    "STALL_MIN_SECONDS",
    "ScheduledDataset",
    "SKIP_CREDENTIAL_MISSING",
    "SKIP_MID_TARGETS_MISSING",
    "SKIP_REASONS",
    "SyncFreshness",
    "SyncStateSnapshot",
    "skipping_reason",
    "scheduled_datasets",
    "stalled_since",
]
