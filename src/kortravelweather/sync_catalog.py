"""수집 실패 원인 라벨·수집 정지 경보의 Weather 데이터(판정은 common).

판정 코드는 common이 갖는다 — 실패 원인 라벨은 :mod:`kortravelcommon.failure_cause`, 수집 정지·
운영 콘솔 신선도는 :mod:`kortravelcommon.sync_freshness`(common 1.8.1, 설계 정본은 common
``docs/architecture/failure-cause-labels.md``). 이 모듈에는 Weather만 아는 데이터만 남는다:

- **원인 판정기** ``WEATHER_CAUSES``. ``weather_sync_runs.error`` 앞에 ``[라벨] 메시지``로 붙는
  닫힌 어휘 라벨(``timeout``·``parse``·``schema_drift``·``upstream_blocked`` …)을 만든다. API
  metrics scrape가 그것을 읽어 ``ktw_sync_failing{provider,dataset,cause}``의 ``cause``로 쓴다.
  라벨에는 예외 메시지·클래스 이름·값이 들어가지 않는다 — 같은 원인이면 메시지가 달라도 같은
  series다. 지역 원천(krforest·khoa·krex, ``regional_sources``)만 태그를 붙이고, 태그 없는 failed
  run은 ``unclassified``, partial은 ``partial``, 정상은 ``none``이다.
- **옛 서명 해석** ``weather_legacy_cause``. common 1.8.1 이전 Weather는 ``[예외클래스:종류]``
  서명을 붙였다. 배포 직후 48시간 상태 창에 남은 옛 행을 새 라벨로 읽어 형식 변경 경보가 끊기지
  않게 한다(옛 ``…SchemaDriftError…`` → ``schema_drift``). 창이 지나면 지워도 된다.
- **정규 수집 표** ``SCHEDULED_DATASETS``와 건너뜀 이유. 수집 정지 경보
  (``ktw_sync_last_success_age_seconds`` > ``ktw_sync_stall_threshold_seconds``)가 보는 목록이다.

정규 수집 표: ``interval_seconds``는 정규 schedule에서 **가장 긴** tick 간격이고 임계는 common
``StallPolicy`` 기본값 — 그 3배, 최소 90분 — 이다. 정규 tick 둘을 연달아 놓쳐도(배포 중
schedule pause, 일시 장애) 울리지 않고, 셋째도 살아 있지 못하면 울린다. 하한 90분은 5분 주기
발표 관측 때문이다: daemon CPU 포화로 tick이 35~90분 비는 일이 운영 8일에 9번 있었다(수집이
늦었을 뿐 멈추지 않았다). 보충 tick(catch-up)은 간격에 넣지 않는다.

이 표는 Dagster definitions(``kortravelweather_dagster.definitions``)의 정규 schedule과 같아야 한다.
API는 Dagster를 import하지 않으므로 표를 여기 두고, Dagster 쪽 시험
(``packages/kor-travel-weather-dagster/tests/test_sync_freshness_catalog.py``)이 실제 schedule의
job → provider/dataset과 cron 최대 간격을 이 표와 맞춰 본다.

켜진 provider(``WeatherSettings.enabled_providers``)의 항목만 본다
(``kortravelcommon.sync_freshness.scheduled_datasets(SCHEDULED_DATASETS, enabled)``).
"""

from __future__ import annotations

from typing import Final

from kortravelcommon.failure_cause import DEFAULT_KIND_LABELS, DEFAULT_LABELER, CauseLabeler
from kortravelcommon.sync_freshness import ScheduledDataset

# --- 실패 원인 라벨 ---------------------------------------------------------------------------

#: Weather 확장 라벨: data.ex.co.kr edge 차단(403이어도 자격 증명 문제가 아니다).
CAUSE_UPSTREAM_BLOCKED: Final = "upstream_blocked"

#: ``failure_kind``를 HTTP 상태보다 먼저 보는 provider lib(최상위 모듈).
_KIND_FIRST_MODULES: Final = frozenset({"khoa", "krforest"})
#: Weather 자체 ``failure_kind`` → 라벨.
_WEATHER_KIND_LABELS: Final[dict[str, str]] = {
    # 청정넷 빈 page(``DustPageEmpty``).
    "empty_page": "upstream_empty",
    # 수집이 값을 하나도 게시하지 못했다(``regional_sources.NothingPublished``).
    "nothing_published": "upstream_empty",
}


def _lib_failure_kind_first(exc: BaseException) -> str | None:
    """khoa·krforest 예외는 lib가 정한 ``failure_kind``로 판정한다(HTTP 상태보다 먼저).

    두 lib는 HTTP 오류에도 ``status_code``와 함께 종류(``rate_limit``·``request``·``server``)를
    싣는다. common 기본 순서(HTTP 상태 먼저)를 따르면 같은 실패가 배포 전 행(옛 서명
    ``KhoaRateLimitError:rate_limit`` → ``quota``)과 배포 뒤 run(429 → ``rate_limited``)에서 다른
    라벨이 되어 경보가 한 번 더 울린다. 옛 서명 해석(``weather_legacy_cause``)과 같은 표로 읽어
    둘을 맞춘다. 표에 없는 종류는 None(다음 신호로).
    """
    module = getattr(type(exc), "__module__", "") or ""
    if module.split(".", 1)[0] not in _KIND_FIRST_MODULES:
        return None
    kind = getattr(exc, "failure_kind", None)
    if not isinstance(kind, str):
        return None
    kind = kind.strip()
    return _WEATHER_KIND_LABELS.get(kind) or DEFAULT_KIND_LABELS.get(kind)


#: 형식 선언만 둔 판정기(옛 행 해석 없음). krforest·khoa는 모든 예외에 ``failure_kind``가 있어
#: 기본 표로 충분하다. krex는 ``failure_kind``가 없고 ``raise … from None``으로 원인을 지우므로
#: 클래스를 선언한다(MRO 전체를 본다). ``KrexParseError``를 ``parse``로 선언해도 그 하위
#: ``KrexSchemaDriftError``는 형식 변경 판정이 먼저라 ``schema_drift``다. Weather 자체
#: ``UpstreamBlocked``는 HTTP 상태가 실려 있어 ``kind_labels``가 아니라 형식으로 선언한다.
WEATHER_CAUSES_BASE: Final[CauseLabeler] = DEFAULT_LABELER.extend(
    labels=[CAUSE_UPSTREAM_BLOCKED],
    type_labels={
        ("kortravelweather", "UpstreamBlocked"): CAUSE_UPSTREAM_BLOCKED,
        # 429도 quota다(옛 서명도 가르지 않았다).
        ("krex", "KrexQuotaExceededError"): "quota",
        ("krex", "KrexNotFoundError"): "upstream_empty",
        ("krex", "KrexBadRequestError"): "invalid_request",
        ("krex", "KrexAuthError"): "auth",
        ("krex", "KrexConfigError"): "config",
        ("krex", "KrexParseError"): "parse",
        ("krex", "KrexServerError"): "upstream_error",
        ("krex", "KrexTimeoutError"): "timeout",
        ("krex", "KrexNetworkError"): "network",
        # common 권장 선언(설계 문서 §7.1)에 더한 것: 하위 선언이 없는 krex 예외(기반 클래스로 바로
        # 올린 오류, lib가 새로 더한 클래스)도 옛 서명 해석(``KrexError`` →
        # ``upstream_error``)과 같은
        # 라벨이 된다. 없으면 ``code`` 없는 ``KrexError``가 ``unknown``으로 뭉개진다. MRO 순서라
        # 위의 하위 클래스 선언이 먼저다.
        ("krex", "KrexError"): "upstream_error",
    },
    kind_labels=_WEATHER_KIND_LABELS,
    rules=[_lib_failure_kind_first],
)

#: 옛 서명의 클래스 이름 → 새 라벨. ``WEATHER_CAUSES_BASE``의 형식 선언과 같은 대응에, 선언하지
#: 않은(하위 클래스라 MRO로 잡히는) krex 클래스를 더했다.
_LEGACY_CLASS: Final[dict[str, str]] = {
    "KrexError": "upstream_error",
    "KrexPartialParseError": "parse",
    "UpstreamBlocked": CAUSE_UPSTREAM_BLOCKED,
    "KrexQuotaExceededError": "quota",
    "KrexNotFoundError": "upstream_empty",
    "KrexBadRequestError": "invalid_request",
    "KrexMissingParameterError": "invalid_request",
    "KrexInvalidParameterError": "invalid_request",
    "KrexAuthError": "auth",
    "KrexConfigError": "config",
    "KrexParseError": "parse",
    "KrexTimeoutError": "timeout",
    "KrexNetworkError": "network",
    "KrexConnectionError": "network",
    "KrexServerError": "upstream_error",
    "KrexServiceUnavailableError": "upstream_error",
}


def weather_legacy_cause(signature: str) -> str | None:
    """옛 ``[클래스:종류]`` 서명 → 새 라벨. 원인 정보가 없으면 None(→ ``unclassified``).

    형식 변경(``…SchemaDriftError`` 또는 종류 ``schema_drift``)이 먼저다 — 옛 경보
    ``cause=~".*SchemaDriftError.*"``가 맞던 행은 새 경보 ``cause="schema_drift"``도 맞는다.
    ``failure_kind``는 판정기와 같은 표로 읽는다(손으로 쓴 부분 표를 두지 않는다).
    """
    name, _, kind = signature.partition(":")
    if name.endswith("SchemaDriftError") or kind == "schema_drift":
        return "schema_drift"
    if name in _LEGACY_CLASS:
        return _LEGACY_CLASS[name]
    return WEATHER_CAUSES_BASE.kind_labels.get(kind) or DEFAULT_KIND_LABELS.get(kind)


#: 실패 원인 판정기. ``label(exc)``·``with_prefix(exc, 가린 메시지)``·
#: ``failing_cause(error, partial=)``.
WEATHER_CAUSES: Final[CauseLabeler] = WEATHER_CAUSES_BASE.extend(
    legacy_prefix=weather_legacy_cause
)

# --- 수집 정지 ---------------------------------------------------------------------------------

#: 살아 있던 때로 믿는 창(시간). 이보다 오래전에만 살아 있던 pair(한 번도 살아 있지 못했거나,
#: 오래 꺼졌다 다시 켠 provider)는 이 창 안 첫 run과 API 시작 중 이른 쪽을 "켠 시각"으로 본다.
#: 가장 큰 임계(하루 1회 중기예보 72시간)보다 길어야 한다 — ``validate_stall_window`` 시험이
#: 고정한다.
#: common ``FIRST_RUN_WINDOW_SECONDS``(7일)와 같다.
FIRST_RUN_WINDOW_HOURS: Final = 7 * 24

_HOUR = 3600

KMA = "python-kma-api"
AIRKOREA = "python-airkorea-api"
KHOA = "python-khoa-api"
KRFOREST = "python-krforest-api"
KREX = "python-krex-api"
KMA_APIHUB = "kma-apihub"


def _external(provider: str, interval: int) -> tuple[ScheduledDataset, ...]:
    # W-EXP-SPLIT-01: current·forecast가 각자 job·schedule이고 run도 dataset마다 따로다.
    return (
        ScheduledDataset(provider, f"{provider}_current", interval),
        ScheduledDataset(provider, f"{provider}_forecast", interval),
    )


SCHEDULED_DATASETS: Final[tuple[ScheduledDataset, ...]] = (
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
    ScheduledDataset(KRFOREST, "krforest_wildfire_risk", 12 * _HOUR),
    ScheduledDataset(KMA_APIHUB, "kma_mountain_forecast", 12 * _HOUR),
)

#: 의도된 건너뜀의 이유. Dagster가 ``record_sync_skip``에 넘기는 값이고 metric label이 된다
#: (``skipping_reason(row, reasons=SKIP_REASONS)`` — 등록 밖 이유는 ``other``).
SKIP_CREDENTIAL_MISSING: Final = "credential_missing"
SKIP_MID_TARGETS_MISSING: Final = "mid_targets_missing"
#: 키는 있지만 그 자료의 활용신청을 하지 않았다.
SKIP_APPLICATION_REQUIRED: Final = "application_required"
SKIP_REASONS: Final[frozenset[str]] = frozenset(
    {SKIP_CREDENTIAL_MISSING, SKIP_MID_TARGETS_MISSING, SKIP_APPLICATION_REQUIRED}
)


__all__ = [
    "AIRKOREA",
    "CAUSE_UPSTREAM_BLOCKED",
    "FIRST_RUN_WINDOW_HOURS",
    "KHOA",
    "KMA",
    "KMA_APIHUB",
    "KREX",
    "KRFOREST",
    "SCHEDULED_DATASETS",
    "SKIP_APPLICATION_REQUIRED",
    "SKIP_CREDENTIAL_MISSING",
    "SKIP_MID_TARGETS_MISSING",
    "SKIP_REASONS",
    "WEATHER_CAUSES",
    "WEATHER_CAUSES_BASE",
    "weather_legacy_cause",
]
