# 소비자 상세 상태 캐시(Valkey) 설계

작성일: 2026-12-02 KST. 결정: [ADR-107](../adr/107-detail-state-valkey.md). 상태: 구현(이 PR), 운영 Valkey
기동 전. 응답 계약은 [`../architecture/weather-api.md`](../architecture/weather-api.md) "소비자 상세 읽기",
운영 절차는 [`../runbooks/detail-state-valkey.md`](../runbooks/detail-state-valkey.md).

2026-11-09 성능 설계 §6.2는 Valkey 공용 캐시를 "로컬 immutable 페이지로 부족할 때만"으로 미뤘다.
이번 요구는 API worker 간 중복 구성이 아니라 **다른 소비자(PinVi 서버)의 위치 몇 곳 상세 읽기**이고,
소유자가 2026-12-02 weather 자체 Valkey를 결정했다. 이 문서는 그 구현 설계다.

## 1. 흐름

```
수집 run 성공 → export 승격(ADR-104) → publisher 일별 요약
        │
        ▼ (:26·:41 위치·관측·요약 — Map W2 1분 뒤, 매시 :28 예보 — Dagster writer)
export reader(W1·W2·W3·W5, API와 같은 build_export_reader)로 끝까지 순회
        │  위치별 상태 JSON으로 묶기(detail_state)
        ▼
Valkey 새 세대 쓰기(build TTL) → Lua로 포인터 교체 → 옛 세대 grace → 그 밖 세대 UNLINK
        │
        ▼
API /v1/service/weather/* : 포인터 → meta·HMGET (두 왕복)
        │  세대 없음·Valkey 장애·writer 지연 → DB 경로(detail_fallback)
        ▼
PinVi 서버
```

모듈: `kortravelweather.detail_state`(값 모델·읽는 시각 규칙, I/O 없음), `detail_store`(Valkey),
`detail_builder`(writer), `detail_fallback`(DB 경로), `export_reader_factory`(API·writer 공용 reader),
API `routers/service_weather.py`, Dagster `detail_state.py`.

## 2. 데이터셋

| 데이터셋 | 원천 | 값(위치 하나) | `max_age`(응답 stale) | `max_lag`(DB로 전환) |
| --- | --- | --- | --- | --- |
| `locations` | W1 | 이름·좌표·법정동/시도/시군구 + GEO | 8일 | 3시간 |
| `current` | W2 | `(provider, metric)`당 최신 관측 | 3시간 | 3시간 |
| `forecast_ultra_short` | W3 `ultra_short` | provider별 예보 묶음 | 3시간 | 3시간 |
| `forecast_short` | W3 `short` | 〃 | 12시간 | 3시간 |
| `forecast_mid` | W3 `mid` | 〃 | 36시간 | 3시간 |
| `forecast_external` | W3 `external`(KHOA·외부 provider) | 〃 | 12시간 | 3시간 |
| `daily_summaries` | W5 `days=14` | 최근 14일 × 아침/점심/저녁 | 6시간 | 3시간 |

`max_age`는 원천 나이의 고정 상한이다. writer는 원천마다의 상한에서 그 세대의 상한을 구해 meta의
`max_age_seconds`에 담고, 표의 값은 그것이 없을 때만 쓴다
([신선도 상한](../architecture/weather-api.md#순환-수집의-신선도-상한)). `max_lag`는 writer가 세대를 마지막으로 확인한 시각(`checked_at`)
기준이다. 둘을 나눈 이유: KMA 격자의 원천 나이는 한 바퀴까지 늘어나지만, 그때 DB로 가도 같은 값이다. writer가 멈췄을 때만 DB로 간다. writer는 관측 묶음을 15·45분 간격, 예보를 매시 돌고 값이 같아도
`checked_at`을 갱신하므로 3시간은 연속 여러 번 실패/누락을 뜻한다.

예보 시각 자르기(지금·`forecast_from` 이전, `forecast_to` 이후)와 세 구간 요약의 `partial`·전날 비교는
**읽을 때** 계산한다(Map W5·W7과 같은 규칙). 저장 값에는 export가 준 그대로 둔다. 다만 writer가 읽는
예보에는 이미 시작한 이번 정각도 들어 있다(HTTP export는 지금보다 뒤의 예보만 준다). 지도가 지금 시간의
하늘 상태를 그 값에서 읽는다.

## 3. 키와 세대 교체

`{p}` = `ktw:detail:v1`(값 스키마 버전. 모양을 바꾸면 올리고 writer가 옛 버전 키를 지운다).

| 키 | 형 | TTL |
| --- | --- | --- |
| `{p}:{ds}:current` | STRING(세대 id) | 없음 |
| `{p}:{ds}:g:{gen}:meta` | STRING(JSON: count·digest·bytes·loaded_at·checked_at·source_collected_at·source_status·snapshot_ids·has_geo) | 쓰는 동안 3,600초, 교체 뒤 없음, 물러나면 120초 |
| `{p}:{ds}:g:{gen}:items` | HASH(location_id → 값 JSON). 0건 세대에는 없다 | 〃 |
| `{p}:{ds}:g:{gen}:sources` | HASH(location_id → 원천마다 [provider, dataset_key, 받은 시각, 상한 초, 값의 기준 시각]). 값과 digest에 넣지 않는다. 없으면 `delay`가 `unknown`이고, 값이 같아도 확인할 때마다 새로 쓴다 | 〃 |
| `{p}:locations:g:{gen}:geo` | GEO(좌표 있는 모든 location_id) | 〃 |
| `{p}:locations:g:{gen}:geo_station` | GEO(측정소 location_id — 공개 /resolve 기준점 규칙) | 〃 |
| `{p}:{ds}:lock` | STRING(writer token) | run 상한 1,200초 + 300초 = 1,500초 |

위치 값에는 `station`(측정소 여부)이 있다. W1 export에는 이 표지가 없어 writer가 catalog
`metadata.measurement_point.station_name`(공개 `measurement_point_out`과 같은 판정)으로 채운다.

교체 순서(데이터셋마다, writer 잠금 안):

1. 값 digest가 지금 세대와 같으면 새 세대를 만들지 않는다. Lua(포인터가 그대로일 때만)로 meta의
   `checked_at`·원천 상태만 바꾼다(`unchanged`).
2. 채워진 세대를 빈 집합으로 바꾸려 하면 거부한다(`refused`, run 실패로 알림). 외부 예보만 빈 집합을
   허용한다(활성 외부 provider가 없을 수 있다).
3. 새 세대 키를 500개씩 pipeline으로 쓴다(build TTL). meta를 마지막에 쓴다.
4. Lua 하나가 compare-and-set(포인터가 읽은 값 그대로)·새 키 존재 확인 → 새 키 `PERSIST` → 포인터 교체
   → 옛 세대 키 `EXPIRE 120`을 원자적으로 한다. 어긋나면 새 키를 지우고 `DetailSwapConflict`.
   교체 호출이 연결 오류로 끝나면(스크립트는 돌았고 응답만 잃었을 수 있다) 포인터를 다시 읽는다: 새 세대를
   가리키면 성공으로 보고, 아니면 새 키를 지우고, 포인터도 못 읽으면 아무 것도 지우지 않는다(교체 전이면
   build TTL로, 교체됐으면 그대로가 맞다). 살아 있는 세대를 지우는 길이 없다.
5. `SCAN {p}:{ds}:g:*`로 지금·직전 세대 밖에서 **TTL이 없는** 키만 `UNLINK`한다. grace 중인 물러난 세대와
   쓰는 중인 세대는 TTL이 있어 저절로 사라지므로 읽는 요청을 끊지 않는다(값이 같은 확인 run도 같은 규칙).
   **Map은 TTL 없는 옛 키가 남을 수 있었다(Map 세대 누수) — 여기서는 매 교체·확인마다 지운다.**

writer 잠금은 `SET NX EX 1500`이다. 잠금을 못 잡으면 남은 TTL로 잡은 지 얼마인지 보고, run 상한(1,200초)
안이면 `locked`(정상 건너뜀), 넘었으면 `locked_stale`(run 실패 — 정규 run이 빠졌다는 경보)이다.

읽기는 포인터를 한 번 읽고 그 세대 키만 읽으므로 섞여 보이지 않는다. 포인터를 읽은 뒤 세대가 사라진
드문 경우(grace 120초 초과 지연)는 한 번 다시 읽는다.

## 4. 메모리 추정과 Odroid 운영 실측

운영 수치(2026-10~11): 활성 위치 약 1,450곳, 단기예보 위치 약 340~375곳, 중기 21곳, 외부 예보는
open_meteo 380·openweathermap 350·weatherapi 150곳 상한.

| 데이터셋 | 위치당 값 | 위치 수 | 합계 |
| --- | --- | --- | --- |
| locations(+GEO) | ~0.3 KB | 1,450 | ~0.5 MB |
| current | 관측 ~15개 × ~0.2 KB ≈ 3 KB | 1,450 | ~4.5 MB |
| forecast_ultra_short | 6시각 × ~8 metric ≈ 0.6 KB | ≤1,450 | ≤1 MB |
| forecast_short | ~80시각 × ~12 metric ≈ 7 KB | ~375(최대 1,450) | ~3 MB(최대 10 MB) |
| forecast_mid | ~2 KB | 21 | <0.1 MB |
| forecast_external | provider 묶음 ~11 KB(168시각 × 8) | ~880 묶음 | ~10 MB |
| daily_summaries | 42구간 × ~0.26 KB ≈ 11 KB | 1,450 | ~16 MB |

값 합계 약 35~45 MB. 교체는 데이터셋 하나씩이라 최고점은 합계 + 가장 큰 데이터셋 하나(물러난 세대
120초) ≈ 60 MB. 권장 `maxmemory 256mb`, 컨테이너 `mem_limit 384m`(4배 여유). writer run metadata의
`{dataset}.bytes`·`.items`로 직렬화된 값의 크기와 항목 수를 측정한다.

### Odroid 실측(2026-12-02)

`46e67fc` 배포 직후 수동 writer 두 회차의 출력 메타데이터다.

| 데이터셋 | 결과 | 항목 수 | 값 크기(bytes) |
| --- | --- | ---: | ---: |
| `locations` | `swapped` | 1,453 | 304,855 |
| `current` | `swapped` | 1,453 | 5,102,904 |
| `forecast_ultra_short` | `swapped` | 1,299 | 659,425 |
| `forecast_short` | `swapped` | 1,453 | 8,434,045 |
| `forecast_mid` | `swapped` | 21 | 14,470 |
| `forecast_external` | `swapped` | 390 | 1,453,199 |
| `daily_summaries` | `swapped` | 1,453 | 16,506,857 |

두 회차 뒤 값 크기 합계는 32,475,755 bytes였다. Valkey `used_memory_human`은 `35.90M`(37,648,552 bytes), `ktw:detail:*` 키는 23개였다.
상태 API는 `valkey: ok`와 데이터셋 7개의 `loaded: true`, `lagging: false`를 반환했다.

## 5. 장애와 동작

| 상황 | 동작 |
| --- | --- |
| Valkey 미설정 | writer schedule이 run을 만들지 않는다. API는 모든 부분을 DB에서(`meta.valkey=not_configured`) |
| Valkey 연결 실패·timeout(API 0.5초) | 그 요청은 DB(`valkey=unavailable`). 재시도로 늦추지 않는다 |
| 세대 없음(첫 적재 전·Valkey 재시작으로 비움) | 그 데이터셋만 DB. 다음 writer run이 다시 만든다(DB가 정본) |
| writer 지연 > `max_lag` | 그 데이터셋만 DB. DB가 실패하면 늦은 세대를 낸다(`writer_lag_seconds`로 보인다) |
| 값 모양 깨짐 | 그 부분 `unavailable`(빈 데이터로 꾸미지 않는다) |
| `noeviction` OOM | writer 데이터셋 실패(`detail_store_oom`)·직전 세대 유지·run 실패. API 읽기는 계속된다 |
| export 미준비(`not_ready`) | 직전 세대 유지, run은 정상 |
| writer 동시 실행 | 잠금(`SET NX EX`)으로 뒤의 것이 건너뛴다(`locked`). 잠금이 run 상한보다 오래면 `locked_stale`로 run 실패. 잠금 TTL(1,500초)이 끝나면 다음 run이 쓴다 |
| meta 값 깨짐 | 그 데이터셋은 없는 것처럼(`/status` loaded=false, 요청은 DB). writer는 새 세대로 덮는다 |
| `/resolve`의 Valkey 단계가 1초를 넘음 | 그 요청은 Valkey 결과를 버리고 DB 경로(`valkey=unavailable`) |
| DB도 실패 | 위치를 못 읽으면 503 `DETAIL_UNAVAILABLE`(Retry-After 5), 부분만 못 읽으면 그 부분 `unavailable` |

## 6. DB 경로와 Valkey 값의 차이

DB 경로는 공개 조회와 같은 "지금 projection"과 사전 계산 일별 요약 표를 읽는다. 관측(W2 범위
dataset만, `(provider, metric)`당 최신)과 일별 요약은 Valkey 값과 같다(시험이 대조한다). 예보는 export
W3가 "provider별 승인 발표 하나"인 것과 달리 위치×style×provider의 지금 projection을 묶으므로 서로 다른
발표의 시각이 한 묶음에 섞일 수 있고, `known_at`·`published_at`은 묶음 안 최댓값이다. 위치당 4,000행을
가까운 시각부터 읽어 넘치면 먼 미래부터 빠진다. 응답의 `freshness.served_from=database`가 이를 알린다.

DB 경로도 provider 범위는 export와 같다: `KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS`를 `select_export_sources`와
같은 규칙(W2 `CURRENT`·W3 `FORECASTS` 표 ∩ 활성 provider)으로 적용한다. 신선도는 이 위치 값의 가장 늦은
`known_at`(일별 요약은 사전 계산 checkpoint의 원천 수집 시각)으로 `age_seconds`·`stale`을 계산하고, 값이
없어 시각을 알 수 없으면 `freshness=null`이다. 지점마다의 `delay`는 DB 경로에서
`unknown`이다. DB의 지금 projection은 값마다 받은 시각을 담지 않는다.

## 7. 인증

새 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN`, header `x-kor-travel-weather-service-token`, 상수시간 비교.
admin token은 받지 않는다 — 읽기 소비자(PinVi)에게 admin 표면(Map export·관리 쓰기)을 열 token을 줄
이유가 없다. production에서 token이 없으면 404(표면이 없는 것처럼), 틀리면 401. production 기동 시
16자 미만·약한 값·admin/metrics token과 같은 값이면 기동을 거부한다. development에서 token이 없으면
admin 표면처럼 열어 둔다(로컬 UI·시험).

## 8. 하지 않은 것·후속

- 관리 지도의 마커(`/v1/weather/markers?view=compact&kind=…`)도 현재값과 예보를 이 묶음에서 먼저 읽는다
  (`detail_markers.py`). 묶음이 없거나 읽지 못하거나 writer가 늦으면 전부, 고른 관측이 신선도 상한보다
  오래됐거나 고를 값이 없는 위치는 그 위치만 DB로 읽는다. 관측 시각은 묶음에 담긴 원래 시각이다.
- 특보는 캐시하지 않는다(`sections`에 `alerts`를 넣을 때만 DB에서, `/markers`와 같은 투영). 상세
  팝업 하나에 위치 몇 곳이라 index 읽기로 충분하다고 봤다. 운영 지연을 보고 데이터셋으로 올릴지 정한다.
- 수집 승격마다 즉시 쓰는 이벤트 구동(sensor)은 하지 않았다. 관측 묶음은 Map W2(`weather_state_current`
  :25·:40) 1분 뒤 :26·:41에 같은 export를 읽어, Map 기본 화면(배지)과 상세 팝업이 같은 승인 집합을 본다
  (두 쓰기 사이 차이는 run 시간 정도). 예보는 매시 :18이고 Map 예보 적재 시각과는 맞추지 않았다 — 예보
  팝업과 Map 예보 배지는 최대 약 1시간(+run 시간) 다른 발표를 보일 수 있다.
- Map `weather.daily_summaries` 퇴역은 Map 저장소 작업이다(Map ADR-135). 순서와 이 저장소 몫은 §9.

## 9. `daily_summaries` 퇴역 순서 (2026-12-05)

세 구간 요약은 weather에서 사라지지 않는다 — 상세 표면이 그 원천이다. 사라지는 것은 **중계 경로 둘**이다: Map Valkey의
`weather.daily_summaries` 데이터셋과, 그것만 부르던 weather W5 HTTP 경로.

**읽는 곳(2026-12-05, 각 저장소 `origin/main`과 운영 log 기준)**

| 무엇 | 누가 읽나 | 퇴역 뒤 |
| --- | --- | --- |
| weather 표 `weather_daily_summaries`·`_coverage`·`_progress`(publisher `refresh_daily_summaries`가 씀) | reader `DailySummaryExports`, DB 경로 `detail_fallback.fallback_daily`·`daily_progress_at` | 남는다(상세 원천) |
| weather reader `DailySummaryExports`(`export_reader_factory`의 `daily-summaries`) | W5 HTTP route, writer `detail_builder.traverse_export`(in-process) | 남는다 |
| weather HTTP `GET /v1/service/exports/daily-summaries`(W5) | Map Dagster `weather_state_daily_summaries`(`5 * * * *`, `days=14`) — 운영 log 310건/약 20시간, 전부 n150 | **퇴역**(3단계) |
| weather `/v1/service/weather/*` `daily_summaries` 부분 | PinVi `weather_detail.py`(상세 팝업·날짜 "+N"·지난 날), 1단계 뒤 PinVi trip view | 남는다(유일한 소비자 표면) |
| Map Valkey `weather.daily_summaries` + Map `/v1/service/weather/{nearest,locations/batch,locations/{id}}`의 `sections=daily_summaries` | PinVi `trip_weather_batch.py`(지난 일자·오늘 끝난 구간), `weather_map_resolver.RESOLVER_SECTIONS` | **퇴역**(2단계) |

PinVi 카드(`weather_card.py`)는 Map에 `current`·`forecasts`만 요청해 요약과 무관하다. Map `weather.forecast_external`은
PinVi 카드·trip이 style 기본값(네 style 전부)으로, resolver가 명시로 받으므로 퇴역 대상이 아니다.

**순서** — 쓰는 쪽보다 읽는 쪽을 먼저 끊는다. 각 단계는 앞 단계가 운영에 있는 것을 확인한 뒤다.

1. PinVi: trip view·resolver의 요약을 Map에서 weather 직결(`POST /v1/service/weather/locations/batch`,
   `sections=["daily_summaries"]`, 요약 위치는 `/resolve`의 `daily_summaries` 선택)로. 배포.
2. Map(`T-STATE-WEATHER-DAILY-RETIRE`): writer job·schedule을 지운 배포 → 일회 Valkey 키 정리 → section·데이터셋·설정
   제거와 OpenAPI 재생성 → PinVi 재vendor·pair 회전. job이 남은 채 키를 지우면 다음 run이 되살린다(Map 설계 D3 7).
3. weather(`W-DAILY-W5-HTTP-RETIRE-20261205`): 접근 log에서 W5가 하루 이상 0건이면 route를 지우고 OpenAPI 재생성.
   reader는 남긴다. W5 사전 구성(`W-EXPORT-PREBUILT-W5-20261124`)은 소비자가 없어 취소.
4. weather, 소유자 결정(`W-DAILY-RETENTION-20261205`): 보존 31일 → 15일. 지운 요약은 fact 보존(7일) 밖이라 되살릴 수
   없다.

weather 쪽에는 쓰기 중지 단계가 없다. publisher는 상세 표면 때문에 계속 요약을 쓰고, W5 HTTP route는 읽기 전용이라
지우는 것만으로 끝난다. 그래서 weather 코드 변경은 Map 2단계 배포 뒤에만 안전하다(그 전에는 매시 Map job이 깨진다).
