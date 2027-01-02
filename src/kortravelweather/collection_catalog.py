"""수집 일정마다 하나씩 적는 설명과 기본 주기. 관리 화면의 수집 화면이 이 표를 읽는다.

형식과 검사는 common ``kortravelcommon.collection_spec``이 갖는다. API는 Dagster를 import하지
않으므로 일정, 감지기, job의 이름과 기본 cron을 여기에도 적고, Dagster 패키지의
``test_collection_schedules.py``가 실제 정의와 맞춰 본다.

화면에서 바꿀 수 있는 것은 외부 날씨 제공자 수집뿐이다. 간격은 지금(3시간)보다 길게만 바꿀 수
있다. 기상청과 에어코리아는 발표 시각에 맞춰 두었고, 지역 자료는 재시도 시각이 cron에 함께 있다.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final

from kortravelcommon.collection_spec import (
    INTERNAL,
    NOT_REQUIRED,
    TO_CONFIRM,
    CollectionCatalog,
    CollectionSpec,
    EditRule,
    Marker,
    Quota,
    Recommendation,
    SensorCollection,
)
from kortravelcommon.cron_period import max_daily_runs
from kortravelcommon.sync_freshness import ScheduledDataset, SyncFreshness

if TYPE_CHECKING:
    from kortravelcommon.schedule_settings import ScheduleSetting

    from .settings import WeatherSettings

DEFAULT_CRONS: Final[Mapping[str, str]] = {
    "hourly_kma_ultra_short_nowcast": "20 * * * *",
    "hourly_kma_ultra_short_forecast": "0 * * * *",
    "kma_short_forecast_publish_hours": "15 2,5,8,11,14,17,20,23 * * *",
    "kma_short_forecast_publish_hours_catch_up": (
        "15 0,1,3,4,6,7,9,10,12,13,15,16,18,19,21,22 * * *"
    ),
    "kma_mid_forecast_publish_hours": "30 18 * * *",
    "kma_mid_forecast_publish_hours_catch_up": "30 0,19,20,21,22,23 * * *",
    "hourly_kma_weather_alerts": "5 * * * *",
    "regional_alert_events_every_five_minutes": "*/5 * * * *",
    "hourly_airkorea_weather": "35 * * * *",
    "three_hourly_weatherapi_current_weather": "7 0,3,6,9,12,15,18,21 * * *",
    "three_hourly_weatherapi_forecast_weather": "37 1,4,7,10,13,16,19,22 * * *",
    "three_hourly_openweathermap_current_weather": "27 0,3,6,9,12,15,18,21 * * *",
    "three_hourly_openweathermap_forecast_weather": "57 0,3,6,9,12,15,18,21 * * *",
    "three_hourly_open_meteo_current_weather": "47 0,3,6,9,12,15,18,21 * * *",
    "three_hourly_open_meteo_forecast_weather": "17 2,5,8,11,14,17,20,23 * * *",
    "twice_daily_krforest_mountain": "30 5,6,8,17,18,20 * * *",
    "twice_daily_khoa_beach_index": "40 5,6,8,17,18,20 * * *",
    "twice_daily_krex_restarea": "45 5,6,8,17,18,20 * * *",
    "twice_daily_krforest_dust": "50 5,6,8,17,18,20 * * *",
    "twice_daily_krforest_wildfire": "54 5,6,8,17,18,20 * * *",
    "twice_daily_kma_mountain_forecast": "56 5,6,8,17,18,20 * * *",
    "weather_detail_state_current": "26,41 * * * *",
    "weather_detail_state_forecast": "28 * * * *",
    "daily_weather_retention": "45 1 * * *",
    "daily_weather_retention_catch_up": "45 2,3,4 * * *",
    "hourly_weather_export_maintenance": "52 * * * *",
}

#: 주기를 바꿀 수 있는 일정 → 그 일정이 채우는 (제공자, 데이터셋). 지연 판정이 반영된 주기를 쓴다.
EDITABLE_DATASETS: Final[Mapping[str, tuple[str, str]]] = {
    f"three_hourly_{provider}_{part}_weather": (provider, f"{provider}_{part}")
    for provider in ("weatherapi", "openweathermap", "open_meteo")
    for part in ("current", "forecast")
}

_BY_ATTRIBUTION = "공공누리 1유형(출처 표시)"
_AT_PUBLICATION = EditRule(locked_reason="원천의 발표 시각에 맞춘 수집")
_WITH_RETRY = EditRule(locked_reason="다시 시도하는 시각을 함께 정한 수집")
_OPERATION = EditRule(locked_reason="운영 작업")
_CATCH_UP = EditRule(locked_reason="정규 회차가 빠졌을 때만 도는 보충 일정")
#: 지금보다 자주 받지 않는다. 하루 두 번보다 드물면 현재 날씨로 쓸 수 없다.
_EXTERNAL_MIN = timedelta(hours=3)
_EXTERNAL_MAX = timedelta(hours=12)


def _regular_cron(schedule: str) -> str:
    """앞 회차가 실패했을 때만 도는 시각을 뺀 정기 시각. 겹침 계산에는 이것만 센다."""
    minute = DEFAULT_CRONS[schedule].split(maxsplit=1)[0]
    return f"{minute} 5,17 * * *"


type _Parts = dict[str, tuple[str, str, str]]


def _portal(number: int) -> str:
    return f"https://www.data.go.kr/data/{number}/openapi.do"


def _public(
    schedule: str, label: str, kind: str, provides: str, reason: str, *,
    source: str, update: str, page: int, edit: EditRule,
    terms: str = _BY_ATTRIBUTION, text: str | None = None,
) -> CollectionSpec:
    """공공데이터포털 자료. 하루 한도는 계정마다 달라 확인 필요로 둔다."""
    return CollectionSpec(
        schedule=schedule, label=label, kind=kind, provides=provides,
        recommended=Recommendation(cron=DEFAULT_CRONS[schedule], reason=reason, text=text),
        source=source, source_update=update, terms=terms, quota=Quota(daily_limit=TO_CONFIRM),
        apply_url=_portal(page), docs_url=_portal(page), edit=edit,
        regular_cron=_regular_cron(schedule) if edit is _WITH_RETRY else None,
    )


def _internal(
    schedule: str, label: str, provides: str, reason: str,
    edit: EditRule = _OPERATION, text: str | None = None,
) -> CollectionSpec:
    return CollectionSpec(
        schedule=schedule, label=label, kind=INTERNAL, provides=provides,
        recommended=Recommendation(cron=DEFAULT_CRONS[schedule], reason=reason, text=text),
        edit=edit,
    )


def _external(settings: WeatherSettings) -> tuple[CollectionSpec, ...]:
    # 제공자, 이름, 이용 조건, 하루 한도, 신청 주소, 현재 날씨·예보의 (설명 주소, 갱신, 근거).
    vendors: tuple[tuple[str, str, str, int | Marker, str | Marker, _Parts], ...] = (
        ("weatherapi", "WeatherAPI", "무료 요금제는 출처 표시. 보관 기간 제한이 있음", TO_CONFIRM,
         "https://www.weatherapi.com/signup.aspx", {
             "current": ("https://www.weatherapi.com/docs/", "10~15분마다",
                         "짧고 다른 수집과 떨어져 있다"),
             "forecast": ("https://www.weatherapi.com/docs/", "4~6시간마다",
                          "OpenWeatherMap 예보 뒤에 돈다"),
         }),
        ("openweathermap", "OpenWeatherMap", "ODbL, 출처 표시", TO_CONFIRM,
         "https://home.openweathermap.org/users/sign_up", {
             "current": ("https://openweathermap.org/current", "",
                         "다른 외부 날씨와 떨어져 있다"),
             "forecast": ("https://openweathermap.org/forecast5", "",
                          "현재 날씨 수집 30분 뒤에 시작하고 단기예보까지 78분을 둔다"),
         }),
        ("open_meteo", "Open-Meteo", "CC BY 4.0, 무료 API는 비상업용", 10_000, NOT_REQUIRED, {
            "current": ("https://open-meteo.com/en/docs", "모델마다 1~6시간 등 다름",
                        "다시 켤 때 시각을 정한다"),
            "forecast": ("https://open-meteo.com/en/docs", "모델마다 1~6시간 등 다름",
                         "다시 켤 때 시각을 정한다"),
        }),
    )
    names = {"current": ("현재 날씨", "weather", "기온, 습도, 바람, 강수 등 지금 값"),
             "forecast": ("예보", "forecast", "앞으로 며칠의 시간별 예보")}
    specs = []
    for provider, vendor, terms, limit, apply_url, parts in vendors:
        # 위치마다 한 번 부른다. 재시도는 넣지 않는다. 상한이 없으면 호출 수를 알 수 없다.
        calls = settings.provider_location_caps.get(provider)
        for part, (docs_url, update, reason) in parts.items():
            schedule = f"three_hourly_{provider}_{part}_weather"
            label, kind, provides = names[part]
            cron = DEFAULT_CRONS[schedule]
            specs.append(CollectionSpec(
                schedule=schedule, label=f"{vendor} {label}", kind=kind, provides=provides,
                recommended=Recommendation(cron=cron, reason=reason),
                source=vendor, source_update=update or TO_CONFIRM, terms=terms,
                quota=Quota(
                    daily_limit=limit,
                    daily_share=None if calls is None else calls * max_daily_runs(cron),
                ),
                apply_url=apply_url, docs_url=docs_url,
                edit=EditRule(
                    editable=frozenset({"interval", "time"}),
                    min_interval=_EXTERNAL_MIN, max_interval=_EXTERNAL_MAX,
                    calls_per_run=calls, budget_group=provider,
                ),
            ))
    return tuple(specs)


def _public_specs() -> tuple[CollectionSpec, ...]:
    kma = {"source": "기상청", "edit": _AT_PUBLICATION}
    forest = {"source": "산림청 국립산림과학원", "terms": "이용허락범위 제한 없음",
              "update": "실시간(포털 표시)", "edit": _WITH_RETRY,
              "text": "하루 2회 05·17시, 실패하면 1·3시간 뒤 다시"}
    short = "3시간마다(02시부터), 10분 뒤 제공"
    return (
        _public("hourly_kma_ultra_short_nowcast", "초단기실황", "weather",
                "격자별 기온, 습도, 바람, 강수의 지금 값",
                "정시 자료가 10분 뒤부터 나와 20분이면 이번 시각을 받는다",
                update="매시 정각 자료, 10분 뒤 제공", page=15084084, **kma),
        _public("hourly_kma_ultra_short_forecast", "초단기예보", "forecast",
                "격자별 앞으로 6시간 예보", "같은 관측소를 쓰는 작업을 떼어 둔 순서다",
                update="매시 30분 발표, 45분 뒤 제공", page=15084084, **kma),
        _public("kma_short_forecast_publish_hours", "단기예보", "forecast",
                "격자별 앞으로 사흘 예보", "발표 10분 뒤 제공에 맞다",
                update=short, page=15084084, **kma),
        _public("kma_short_forecast_publish_hours_catch_up", "단기예보 보충", "forecast",
                "정규 회차가 빠졌을 때 단기예보를 다시 받음", "정규 회차가 빠졌을 때만 돈다",
                source="기상청", update=short, page=15084084, edit=_CATCH_UP,
                text="정규 1·2시간 뒤"),
        _public("kma_mid_forecast_publish_hours", "중기예보", "forecast",
                "지역별 중기 기온과 날씨", "18시 발표에 맞다",
                update="하루 1회 18시", page=15059468, **kma),
        _public("kma_mid_forecast_publish_hours_catch_up", "중기예보 보충", "forecast",
                "정규 회차가 빠졌을 때 중기예보를 다시 받음", "정규 회차가 빠졌을 때만 돈다",
                source="기상청", update="하루 1회 18시", page=15059468, edit=_CATCH_UP,
                text="정규 1~6시간 뒤, 매시"),
        _public("hourly_kma_weather_alerts", "기상특보", "weather",
                "지금 발효 중인 기상특보", "언제든 발표되므로 매시 확인한다",
                update="실시간(포털 표시)", page=15000415, **kma),
        _public("regional_alert_events_every_five_minutes", "지역별 특보 발표", "realtime",
                "지역별 특보의 발표, 변경, 해제", "특보는 빨리 받아야 하고 짧게 끝난다",
                source="기상청", update="실시간(포털 표시)", page=15000415,
                edit=EditRule(locked_reason="실시간 특보")),
        _public("hourly_airkorea_weather", "대기질", "weather",
                "측정소별 미세먼지, 오존 등", "모든 측정소의 이번 시각 값을 받는다",
                source="한국환경공단 에어코리아", update="매시, 10~13분에 게시(실측)",
                terms="공공누리 3유형(출처 표시, 변경 금지)", page=15073861,
                edit=_AT_PUBLICATION),
        _public("twice_daily_krforest_mountain", "산악기상", "weather",
                "산악 관측소의 기온, 습도, 바람", "하루 두 번이면 충분하고 짧게 끝난다",
                page=15084696, **forest),
        _public("twice_daily_khoa_beach_index", "해수욕지수", "forecast",
                "해수욕장별 해수욕지수", "하루 두 번이면 충분하고 짧게 끝난다",
                source="해양수산부 국립해양조사원", update="실시간(포털 표시)", page=15142484,
                edit=_WITH_RETRY, text=forest["text"]),
        _public("twice_daily_krforest_dust", "산림 청정넷", "weather",
                "산림 측정소의 미세먼지", "하루 두 번이면 충분하고 짧게 끝난다",
                page=15078005, **forest),
        _public("twice_daily_krforest_wildfire", "산불위험예보", "forecast",
                "시군구별 산불위험예보지수의 지금 분석과 약 나흘치 예보",
                "한 번에 나흘치가 오고 여덟 번만 부른다", page=15084817,
                **{**forest, "update": "3시간마다 분석(02시부터), 1시간 뒤 제공"}),
        CollectionSpec(
            schedule="twice_daily_kma_mountain_forecast", label="산악예보", kind="forecast",
            provides="산 정상과 고개 153곳의 시간별 예보",
            recommended=Recommendation(
                cron=DEFAULT_CRONS["twice_daily_kma_mountain_forecast"], text=forest["text"],
                reason="지점마다 한 번씩 153번 부르고 한 번에 며칠치가 온다",
            ),
            source="기상청 API허브", source_update="3시간마다 발표(02시부터)",
            terms=_BY_ATTRIBUTION, quota=Quota(daily_limit=20_000),
            apply_url="https://apihub.kma.go.kr/apiList.do?seqApi=971&seqApiSub=987",
            docs_url="https://apihub.kma.go.kr/apiList.do?seqApi=971&seqApiSub=987",
            edit=_WITH_RETRY, regular_cron=_regular_cron("twice_daily_kma_mountain_forecast"),
        ),
        CollectionSpec(
            schedule="twice_daily_krex_restarea", label="휴게소 날씨", kind="weather",
            provides="고속도로 휴게소의 기온과 날씨",
            recommended=Recommendation(
                cron=DEFAULT_CRONS["twice_daily_krex_restarea"], text=forest["text"],
                reason="하루 두 번이면 충분하고 짧게 끝난다",
            ),
            source="한국도로공사", source_update=TO_CONFIRM, terms=TO_CONFIRM,
            quota=Quota(daily_limit=TO_CONFIRM),
            apply_url="https://data.ex.co.kr/openapi/apikey/requestKey",
            docs_url="https://data.ex.co.kr", edit=_WITH_RETRY,
            regular_cron=_regular_cron("twice_daily_krex_restarea"),
        ),
    )


_INTERNAL_SPECS = (
    _internal("weather_detail_state_current", "상세 상태 적재(관측)",
              "관측 값을 상세 조회용 저장소에 올림", "관측 수집이 끝난 뒤에 돈다"),
    _internal("weather_detail_state_forecast", "상세 상태 적재(예보)",
              "예보 값을 상세 조회용 저장소에 올림", "초단기예보가 끝난 뒤에 돈다"),
    _internal("daily_weather_retention", "보존 기간 정리",
              "보존 기간이 지난 자료와 기록을 지움", "부하가 적은 새벽에 돈다"),
    _internal("daily_weather_retention_catch_up", "보존 기간 정리 보충",
              "정규 회차가 빠졌을 때 정리를 다시 함", "정규 회차가 빠졌을 때만 돈다",
              _CATCH_UP, "정규 1·2·3시간 뒤"),
    _internal("hourly_weather_export_maintenance", "내보내기 정리",
              "쓰지 않는 내보내기 파일과 기록을 지움", "다른 작업이 시작하지 않는 분이다"),
)

#: 일정 없이 감지기가 위치마다 때를 보고 띄우는 수집. 이름은 화면 주소에 쓰므로 바꾸지 않는다.
ADDRESS_REFRESH: Final = "address_refresh"
_SENSORS = (
    SensorCollection(
        name=ADDRESS_REFRESH, sensor="weather_address_refresh", job="address_refresh_job",
        label="위치 주소 갱신", kind="place",
        provides="위치 좌표의 도로명·지번 주소와 행정구역. 위치마다 6개월에 한 번 다시 받음",
        source="국토교통부 브이월드, 없으면 카카오", source_update=TO_CONFIRM, terms=TO_CONFIRM,
        quota=Quota(daily_limit=TO_CONFIRM),
        apply_url="https://www.vworld.kr/dev/v4apiRefer.do",
        docs_url="https://www.vworld.kr/dev/v4dv_geocoderguide2_s002.do",
    ),
)

_UNCONFIRMED_QUOTA = frozenset(
    (name, "quota") for name in DEFAULT_CRONS
    if name not in {spec.schedule for spec in _INTERNAL_SPECS}
    and not name.startswith("three_hourly_open_meteo_")
)


def collection_catalog(settings: WeatherSettings) -> CollectionCatalog:
    """설정의 위치 상한에서 호출 수를 계산한 수집 설명."""
    return CollectionCatalog(
        specs=(*_public_specs(), *_external(settings), *_INTERNAL_SPECS),
        schedules=DEFAULT_CRONS,
        to_confirm=_UNCONFIRMED_QUOTA | {
            ("twice_daily_krex_restarea", "source_update"),
            ("twice_daily_krex_restarea", "terms"),
            ("three_hourly_openweathermap_current_weather", "source_update"),
            ("three_hourly_openweathermap_forecast_weather", "source_update"),
            *((ADDRESS_REFRESH, name) for name in ("source_update", "terms", "quota")),
        },
        sensors=_SENSORS,
        sensor_names=frozenset(spec.sensor for spec in _SENSORS),
        jobs=frozenset(spec.job for spec in _SENSORS),
    )


def daily_budgets(catalog: CollectionCatalog) -> dict[str, int]:
    """제공자마다 기본 주기로 하루에 쓰는 호출 수. 화면에서 이보다 늘릴 수 없다."""
    budgets: dict[str, int] = {}
    for spec in catalog.specs:
        group, calls = spec.edit.budget_group, spec.edit.calls_per_run
        if group is not None and calls is not None:
            budgets[group] = budgets.get(group, 0) + calls * max_daily_runs(
                DEFAULT_CRONS[spec.schedule]
            )
    return budgets


# --- 지연 판정 ----------------------------------------------------------------------------------
def with_applied_crons(
    entries: Iterable[ScheduledDataset], settings: Mapping[str, ScheduleSetting]
) -> tuple[ScheduledDataset, ...]:
    """화면에서 바꾼 주기가 실제로 반영됐으면 그 간격으로 지연을 판정한다."""
    crons = {
        pair: found.applied_cron for name, pair in EDITABLE_DATASETS.items()
        if (found := settings.get(name)) is not None and found.applied_cron is not None
    }
    return tuple(
        entry if (cron := crons.get((entry.provider, entry.dataset))) is None
        else ScheduledDataset.from_cron(entry.provider, entry.dataset, cron, policy=entry.policy)
        for entry in entries
    )


def applied_times(settings: Mapping[str, ScheduleSetting]) -> dict[tuple[str, str], datetime]:
    return {
        pair: found.applied_at for name, pair in EDITABLE_DATASETS.items()
        if (found := settings.get(name)) is not None and found.applied_at is not None
    }


def since_applied(
    rows: Sequence[SyncFreshness], settings: Mapping[str, ScheduleSetting]
) -> list[SyncFreshness]:
    """주기를 줄인 직후 지난 성공이 오래돼 보이지 않도록, 반영한 때보다 앞선 성공은 그때로 센다."""
    applied = applied_times(settings)
    return [
        row if (at := applied.get((row.provider, row.dataset))) is None
        or row.last_alive_at is None or row.last_alive_at >= at
        else row._replace(last_alive_at=at)
        for row in rows
    ]


__all__ = [
    "ADDRESS_REFRESH",
    "DEFAULT_CRONS",
    "EDITABLE_DATASETS",
    "applied_times",
    "collection_catalog",
    "daily_budgets",
    "since_applied",
    "with_applied_crons",
]
