"""run 큐의 weather 슬롯 하나를 5분 특보에 남겨 두는 tag.

2026-12-03 odroid 실측(읽기 전용, 24시간): 5분 특보 run(``kma_regional_alert_events_job``,
실제 작업 약 8초)의 생성→시작 대기가 p50 145초·p90 422초였다. 특보 218회 중 106회는
weather location 상한(3)을 batch run(2시간 ``kma_short_forecast_job``·매시 수집·외부 sweep·
상세 상태 적재)이 다 쥔 때였다(그때 p50 204초). daemon tick은 제시간이었다 — 늦은 것은 큐다.

그래서 아래 예약 job을 뺀 weather job 전부에 ``kortravelweather/capacity=batch``를 단다. 공용
instance의 tag 상한(Manager registry ``hosts.odroid.dagster_tag_concurrency_limits``)이 batch를
location 상한보다 하나 작게 묶어(odroid: location 4·batch 3), weather 슬롯 하나는 늘 예약 job 몫으로
비어 있다. 5분 특보와 export 사전 구성은 ``dagster/priority`` 10이라 공용 큐 맨 앞에 선다.
남는 위험: transport 3 + weather batch가 전역 상한(5)을 채우면 예약 job도 전역 슬롯을 기다린다
— 그때는 priority에 기댄다.

- 이 모듈은 job 정의 모듈(definitions·detail_state·export_maintenance)이 서로 import하지 않고
  함께 쓰는 자리다.
- ``address_refresh_job``은 common이 정의해 tag를 달 수 없다 — 6개월 주기·대상 있을 때만이라
  예약 슬롯을 드물게 쓴다.
- tag 계산은 common ``kortravelcommon.dagster_capacity.CapacityClasses``가 한다(2026-12 이관,
  원천은 이 모듈). 예약 job 목록과 tag 이름은 앱이 소유한다.
"""

from __future__ import annotations

from kortravelcommon.dagster_capacity import BATCH, CapacityClasses

CAPACITY_TAG = "kortravelweather/capacity"
#: batch 상한을 받지 않는 job. 늘리면 예약 슬롯을 나눠 쓰게 된다 — 짧고 지연에 민감한 것만.
#: ``kma_weather_alerts_job``(매시 :05 기상특보 전체, 평균 약 6분)도 특보라 넣는다 — batch로 두면
#: 큐 대기 p50이 502초였다(2026-12-03 odroid). 매시 약 6분 예약 슬롯을 쓰는 대가는 받아들인다.
RESERVED_JOBS = frozenset({
    "kma_regional_alert_events_job",
    "kma_weather_alerts_job",
    "weather_export_prebuild_job",
})


CAPACITY = CapacityClasses(CAPACITY_TAG, RESERVED_JOBS)

__all__ = ["BATCH", "CAPACITY", "CAPACITY_TAG", "RESERVED_JOBS", "capacity_tags"]


def capacity_tags(job_name: str) -> dict[str, str]:
    return CAPACITY.tags(job_name)
