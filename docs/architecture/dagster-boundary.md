# Dagster boundary

관리 Dagster 화면의 실행 상세에서 공통 **오류 로그만 보기**를 켜면 현재 불러온 실행 실패·단계 실패 내역이 표시된다. 다음 내역을 불러와도 필터가 유지된다.


KMA는 **dataset마다 하나씩** asset/job/schedule 경계를 갖는다: `kma_ultra_short_nowcast_sync`
(초단기실황, hourly `20 * * * *`), `kma_ultra_short_forecast_sync`(초단기예보, hourly
`0 * * * *`), `kma_short_forecast_sync`(단기예보, KMA 실제 발표시각인
`15 2,5,8,11,14,17,20,23 * * *`), `kma_mid_forecast_sync`(중기예보,
`30 18 * * *`, 2026-11-27부터 하루 1회 18시 발표), `kma_weather_alerts_sync`(특보, hourly `5 * * * *`). 예전에는 다섯
dataset이 `kma_weather_sync` 하나의 asset과 `kma_weather_bundle`이라는 하나의
`weather_sync_runs` row를 공유했다 — 단기예보는 3시간에 한 번만 새 응답이 나오는데도
매시간 재요청했고(quota의 3분의 2가 낭비), 다섯 dataset 중 하나가 실패해도 admin
화면에는 뭉뚱그려진 run 하나만 보여 어느 dataset이 문제인지 알 수 없었다. 지금은
dataset마다 자기 cadence로만 요청하고 자기 `dataset_key`로 추적된다.

target은 활성 DB catalog가 정본이며 env `TARGETS`는 bootstrap 신규 row와 provider
속성을 보완한다. DB에서 disabled 된 id는 env가 재활성화할 수 없다. lat/lon만 있는
target은 `kma.to_grid`로 nx/ny를 계산한다. AirKorea 등 다른 provider의 측정소
anchor는 `_is_kma_target_location`이 기본적으로 KMA target에서 제외한다 —
`metadata.kma_opt_in=true`로 관리자가 명시적으로 opt-in한 행만 예외다.

격자 job(초단기실황·초단기예보·단기예보)은 명시 target이 덮지 않은 격자 일부를
`_station_grid_fill`로 측정소 anchor에서 채운다. 명시 target이 하나도 없는 새
catalog(2026-09-20 새 DB 이후 운영이 그랬다)에서 세 격자 job과 특보 job이 빈 target으로
매번 실패했기 때문이다. 격자 선택은 측정소가 아니라 KMA 격자 중심 좌표로 외부 provider
cap과 같은 `spatially_even_subset` 순서를 쓴다 — 측정소가 생기고 사라져도(AirKorea는
주소만 바뀌어도 id를 새로 만든다) 고른 격자가 흔들리지 않는다. 고른 격자 위 측정소는 모두
같은 응답을 fan-out으로 받는다. **명시 target의 격자 위 측정소도 마찬가지다** — 그 격자는
어차피 요청하므로 채우기 예산을 쓰지 않고 응답만 함께 받는다(전국 중기 지역 target 21곳 중
19곳이 측정소가 있는 격자였고, 처음 구현은 그 측정소들을 빼서 10곳이 매시 KMA를 잃었다).
실행 로그에 `station fill: X of Y stations on Z of W grids (N shared with explicit
targets)` 한 줄을 남긴다.

**순환 수집과 예산.** `KMA_STATION_FILL_MAX_GRIDS` 기본값은 300이며 명시 target을 포함한 전체는 여전히 `MAX_GRIDS_PER_RUN`(기본 300)을 넘지 않는다. 명시 target과 같은 격자의 측정소는 추가 호출 없이 매번 함께 받는다. 나머지는 격자 중심 좌표의 전체 공간 분산 순서에서 `start = slot × min(잔여예산, 격자수) % 격자수`부터 잔여예산만큼 순환 선택한다. 정규·보충 실행은 최초 run의 Dagster 예약 시각을 쓰며, 예약 태그가 없는 수동 실행은 최초 생성 시각을 쓴다. 큐 대기·재시도에도 구간을 유지한다. 관측·초단기예보는 1시간 슬롯, 단기예보는 3시간 슬롯이다. 단기예보 슬롯 경계는 발표 시각(KST 02·05·…·23시)이라 정규 tick(:15)과 그 보충 tick(+1·+2시간)이 같은 슬롯이다 — 2026-12-12까지는 UTC 00·03·…시 경계여서 보충 run이 다음 정규 run과 같은 구간을 걷고 자기 구간은 건너뛰었다. 같은 구간을 다시 수집하려면 관리자 Dagster 실행 tag `kortravelweather/kma_rotation_slot`에 12자리 이하 비음수 정수를 지정한다. 이 값은 수집 대상 선택만 바꾸며 KMA 발표 시각·과거 데이터 조회 시각을 바꾸지 않는다. 재시도에서는 root의 tag를 유지한다.

**격자별 실패 처리.** python-kma-api의 재시도 후에도 남은 격자별 오류(`PROVIDER_NO_DATA`·`PROVIDER_SERVER`·`PROVIDER_NETWORK`·`PROVIDER_PARSE`·`PROVIDER_SCHEMA_DRIFT`)와 단일 격자 게시 중 잠금 경합(`DB_LOCK_CONTENTION`)은 해당 격자만 다음 수집으로 미룬다. 앱에서 다시 요청하지 않는다. 준비한 export 시도는 미수집이면 `NOT_INGESTED`(원천이 빈 응답을 줬으면 `NOT_INGESTED:PROVIDER_NO_DATA`), 정규화한 값이 하나도 없으면 `NO_NORMALIZED_POINTS`로 거절하고 이전 승인을 유지한다.

수집이 부분 완료되면 `weather_sync_runs.status`와 Dagster 결과·태그 모두 `partial`이다. 단일 KMA 격자 데이터셋에서 유효한 값이 있는 격자를 끝낸 경우에만 종결과 함께 `allow_partial_grid_export`를 기록한다(0062). 공개 시점에 격자별 계획과 정규화 결과를 확인하고 Dagster 실행이면 최종 SUCCESS도 확인한다([ADR-104](../adr/104-export-success-snapshot-promotion.md)). 실황의 필수 8개 값이나 예보의 필수 시간대별 값이 정규화에서 빠지면 그 격자만 이전 승인을 유지한다. 원본과 유효한 fact는 남는다.

모든 격자 조회가 실패하거나 잠금 경합으로 유효한 값이 있는 격자를 하나도 끝내지 못하면 `KMA_ALL_GRIDS_FAILED`로 실패한다. 일부 chunk가 이미 저장됐어도 같다. 모든 값이 결측·범위 밖이면 `KMA_ALL_VALUES_SKIPPED`로 실패한다. 특보 위치 누락이 부분 완료 기준을 넘으면 native도 `partial`이다.

2026-10-22 운영 실측은 활성 1,450곳·계산 후 1,076격자, 명시 21격자였다. 저장된 nx/ny만 세면 389곳·268격자여서 전체 수를 과소 집계한다. 추가 1,055격자를 279개씩 돌면 연속된 4개 슬롯의 성공 실행이 전체를 방문한다. 회당 앵커 수는 가능한 모든 순환 구간에서 404~458곳이다. 정상 스케줄 기준 관측·초단기예보 약 4시간, 단기예보 약 12시간 순회이며, 실패·누락·catalog 변경 시 더 길어진다. 2시간 이내 신선도 보장과 구분한다.

300격자 × hourly 24회는 정상 실행의 operation당 하루 최대 7,200회이고, 단기예보 8회는 최대 2,400회다. 실제 HTTP 페이지·재시도·수동 실행·같은 키를 사용하는 다른 소비자의 호출은 별도다. 키의 실제 허용량이나 hard quota를 이 계산만으로 보장하지 않는다. 기존 메모리 flush·응답 행·normalized 값·target 상한은 유지한다. 운영 `MAX_VALUES_PER_RUN=8,000,000`, `MAX_RESPONSE_ROWS_PER_RUN=1,000,000`을 확인했다.

**한 run의 크기.** 격자·중기는 2,500 fact(`GRID_STAGE_VALUES`), 특보는 5,000 fact
(`KMA_STAGE_VALUES`) 또는 25 source(`KMA_STAGE_SOURCES`)에서 buffer를 게시하고
비운다(2026-10-18 PR #118부터 격자·중기 2,500). location chunk 단위의 짧은 transaction으로 나누며 실행 전체의 normalized
예산은 flush 뒤에도 누적한다. 다음 실측은 전체 staging을 사용하던 2026-10-01의
역사이며 현행 peak 메모리 보증이 아니다. 당시 운영 catalog(측정소
1,429곳, 1,074격자, 격자당 최대 7곳) 실측으로 150격자는 측정소 196곳, 300격자는 385곳을
덮는다. 단기예보 응답이 격자당 약 900행이면 150격자 run은 약 18만 fact(fan-out 포함),
메모리 약 0.36 GiB, 300격자는 약 0.73 GiB다. fact 수는 격자 수 × 격자당 행 수 × 격자당
측정소 수로 묶이고, 최종 상한은 `MAX_VALUES_PER_RUN`이다.

특보만은 예외로, `_kma_alert_targets`가 opt-in 여부와 무관하게 활성 location 전체를
대상으로 한다 — 지도 marker에는 특보가 항상 보여야 하기 때문이다(채우기는 계산하지
않는다). 빈 target 검사는 dataset마다 자기가 읽는 target으로 한다: 특보는 alert target,
격자 job은 격자 target이다. 중기예보는 지역 코드가 있는 target이 없으면 실패하지 않고
`skipped: true`와 이유를 output metadata로 남긴다 — 키 없는 외부 provider와 같은 규칙이다.
측정소에는 중기 지역 코드가 없으므로 env `TARGETS`나 관리자 catalog에 지정해야 한다.

중기예보 target은 `mid_land_region_code`(예: `11B00000`)와
`mid_temperature_region_code`(예: `11B10101`)를 모두 설정한다. 과거 설정의
`mid_region_code`는 두 API에 같은 코드를 쓰는 legacy alias로만 유지한다. 각 지역
응답은 region별로 한 번 호출하고 `mid-land:<code>`/`mid-temperature:<code>` source
entity로 추적한다.

각 grid의 nowcast/ultra-short/short (필요하면 mid) 응답을 남은 row/fact budget
안에서 bounded stage한다. batch 안의 source 인용을 검증한 뒤 게시하고 비운다.
N번째 grid 실패, quota/4xx, wrong grid, malformed date 때도 이미 commit한 batch는 남는다.
publish는 **location chunk 단위의 짧은 transaction**이다: 격자·중기 fact는
`GRID_PUBLISH_LOCATIONS`(50)곳·`GRID_PUBLISH_VALUES`(2,500) fact 이하, 특보 fact는
`ALERT_PUBLISH_LOCATIONS`(50)곳씩(한 location의 fact는 나누지 않는다). 한 transaction은
그 chunk의 location lock만 쥔다. 예전에는 run 전체를 한 transaction으로 publish해 그
동안 run이 닿는 모든 location lock을 쥐었다 — 특보는 2026-10-01에 1,450곳을 한 시간
넘게, 단기예보는 2026-10-02에 1,103곳을 4시간 3분 동안 쥐고 다른 KMA job을 2시간 넘게
세웠다. 현재는 수집/provider/parse 실패와 DB 오류·lease 상실 모두 부분 게시를 유지한다.
앞 chunk는 남고 run은 그때까지의 `values_loaded`로 failed가 된다.
한 fact의 원천 필드와 raw payload를 함께 유지하며 다음 run의 replay는
이미 있는 fact에 대해 no-op이다. 각 chunk는 자기 fact가 인용하는 source record를 함께
싣고 가므로 매 transaction이 run row를 잠그고 lease 소유를 다시 확인한다. 어떤 fact도
인용하지 않는 source(어느 location에도 맞지 않은 특보)도 source buffer를 비울 때
기록한다. 특보의 skip 재시도는 각 bounded batch 안에서 수행하며, 어느 notice에서라도
빠진 location은 뒤 batch가 성공해도 run 전체의 incomplete/skip 집합에 남는다.
전체 판정에는 location ID 집합만 유지한다. 실제 실행 상한·회수·재시도·운영 RSS의
제한은 [복구 runbook](../runbooks/dagster-recovery.md)을 따른다.

repository 쪽 ingest transaction은 lock 대기를 `3 × deadlock_timeout`(partition DDL과
같은 `ddl_lock_timeout_ms`)으로 묶고(값은 `current_setting`으로 읽어 `set_config` 한 문장으로 건다 —
`pg_settings` 뷰는 조회마다 GUC 전체를 펼쳐 odroid에서 한 번에 약 11 ms였다, `kortravelweather.guc`), lock 경합에서 지면 rollback 뒤 3초 간격으로 최대
20회 다시 시도한다 — 오래 쥔 holder 뒤에 몇 시간씩 줄 서지 않는다. 2026-11-24(Map 호출 검토
L5)부터 원천·fact를 게시하는 transaction(`ingest_batch`·`ingest_skip_locked`·`publish_and_finish`)은
문장 하나 300초(`INGEST_STATEMENT_TIMEOUT_MS`), 문장 사이 유휴 60초
(`INGEST_IDLE_IN_TRANSACTION_TIMEOUT_MS`) 상한도 그 transaction에만 건다. 문장 상한은 정상
chunk를 거짓 실패시키지 않도록 크게 잡았다: transaction 길이는 여전히 chunk 크기가 묶고, n150처럼
디스크 대기가 큰 호스트에서 chunk 하나가 수 분 걸린 적이 있다. 300초는 계획 회귀 같은 병적인
문장이 location lock을 몇 시간씩 쥐는 것만 끊는다. 상한에 걸리면 재시도하지 않고 그 chunk가
실패한다(근거와 값은 [쓰기 경로 상한](write-path-bounds.md)). location·source advisory lock은
transaction당 한 번만 잡고(예전엔 fact마다 네 번 왕복), replay 확인은 1,000건씩 묶은
primary-key 조회, current projection 갱신은 `INSERT ... ON CONFLICT DO UPDATE ... WHERE
newer` 한 문장(1,000행씩)이다 — 비교·교체가 문장 안에서 행 단위로 원자적이다.

**이미 넣은 특보는 다시 넣지 않는다.** 특보 목록은 사흘 치라 같은 발표가 매시 다시 온다. 발표마다 그
원천의 fact가 이미 있는 위치를 먼저 읽고(`WeatherRepository.stored_source_locations`) 없는 위치에만 넣는다.
원문이 바뀐 발표는 새 원천이라 모든 위치에, 앞 실행이 일부만 넣은 발표와 새로 생긴 위치는 빠진 만큼
들어간다. 받은 원천은 넣을 위치가 없어도 실행에 연결하고, 실행의 성공 판정은 그대로다. 그 조회가 실패하면
모두 다시 넣는다.

**특보는 잡힌 location을 기다리지 않고 건너뛴다.** 2026-10-03 `kma_weather_alerts`는
매시 run 대부분이 `location:airkorea-station-…` 하나의 lock timeout으로 실패했다(실패
run 대부분이 약 125초 = 재시도 예산 20 × (3초 대기 + 3초 휴지)). 다른 job의 publish
chunk가 n150 디스크 대기 아래서 그 location을 예산보다 오래 쥐었기 때문이다(같은 날
단기예보 run은 20만 fact에 3.3시간, chunk당 수 분). 특보 fact는 다음 매시 run이 같은
특보를 다시 받아 오므로 한 location을 한 tick 늦게 쓰는 비용이 run 전체보다 훨씬 작다.
그래서 특보 chunk는 `ingest_skip_locked`로 publish한다: location advisory lock을
**정렬 순서대로 `pg_try_advisory_xact_lock`으로만** 잡고(advisory lock은 기다리지 않으므로
deadlock의 대기 쪽이 될 수 없다 — lock 순서 보장은 그대로), 잡힌 location의 fact는 빼고
나머지를 같은 transaction으로 publish한다. 그 뒤의 location row `FOR UPDATE`와 run row·
source·projection lock은 여전히 ingest `lock_timeout`과 재시도 아래서 기다린다.

- **재시도 라운드**: advisory lock이 잡혀 건너뛴 location만 `ALERT_SKIP_RETRY_ROUNDS`(2)번,
  `ALERT_SKIP_RETRY_SECONDS`(15초) 간격으로 다시 시도하고, 그래도 남으면 다음 tick에 맡긴다.
- **다른 lock에서 재시도 예산을 다 쓴 chunk**(partition DDL, 야간 drop, run row 등)는
  건너뛰지 않고 run을 곧바로 실패시킨다("location lock이 아닌 lock … 재시도 예산을 다
  썼습니다"). 그런 lock은 뒤 chunk도 똑같이 약 2분씩 붙잡으므로, 건너뛰며 계속하면 29개
  chunk × 라운드로 몇 시간을 쓴 뒤 location 경합 탓으로 잘못 보고하게 된다.
- **기록**: 건너뛴 수와 ID를 run의 `error` 칸에 메모로 남긴다(AirKorea의 "N개 측정소 요청
  실패"와 같은 방식). ID는 percent-escape하고 정렬해 `ALERT_SKIP_NOTE_CHARS`(1,500자)까지만
  나열하며 나머지는 "외 N곳"으로 센다 — 실패 run의 error는 2,000자로 잘리기 때문이다.
  Dagster run 로그(`context.log`)와 모듈 logger에는 수와 앞 5개 ID를, asset metadata에는
  `alert_locations_skipped`(수)를 남기고, `ktw_sync_locations_skipped_total{provider,dataset}`
  counter를 올린다. 별도 table/column은 두지 않았다(migration 없이).
- **상태**: 건너뛴 location이 `ALERT_PARTIAL_MIN_SKIPPED`(5)곳 이상**이고** 비율이
  `ALERT_PARTIAL_SKIP_SHARE`(10%)를 넘거나, starved location이 있으면 run은 `partial`로
  끝난다 — `KorTravelWeatherSyncFailed`(최신 run이 failed·partial인 상태, `ktw_sync_failing`)가 그대로 알린다. 그 밖에는
  `success`. 최소 개수는 조용한 시간대(지역 특보 하나가 몇 곳에만 걸린 때)의 routine skip
  하나가 20%·100%로 부풀어 알리지 않게 한다 — 그런 location이 tick마다 잡혀 있으면
  starvation이 잡는다. run이 `failed`가 되는 것은 특보 location을 **하나도** publish하지
  못했고 그 수가 최소 개수 이상일 때(error가 skip 메모로 시작한다), 다른 lock에서 예산을 다
  쓴 chunk, lock 아닌 오류뿐이다. 최소 개수 미만을 전부 건너뛴 run은 메모를 남긴 success다.
- **starvation**: 같은 location이 `ALERT_STARVED_RUNS`(3) run 연속 건너뛰어지면(이번 run과
  앞 두 run 메모의 교집합) 로그·asset metadata(`alert_locations_starved`)에 남기고 run을
  `partial`로 끝낸다. 전부 건너뛰어 실패한 run은 메모를 가지므로 연속에 포함되고, 다른
  이유로 실패한 run은 세지도 끊지도 않는다. 메모에 나열되지 못한(1,500자 밖) ID는
  starved로 잡히지 않는다.
- **마지막 재시도 pass는 두지 않았다**: 특보 job에는 특보 publish와 run 종료 사이에 다른
  일이 없어서(격자 chunk 없음) "종료 직전 pass"는 재시도 라운드 하나를 더 두는 것과 같고,
  2026-10-03의 holder chunk는 수 분씩 쥐었으므로 몇십 초 뒤 pass로는 잘 풀리지 않는다.
  매시 같은 location이 잡혀 starvation 경고가 이어지면, 특보 schedule을 측정소 lock job
  (`:00` 초단기예보, `:20` 초단기실황, `:35` AirKorea — 아래 절)과 외부 provider job
  (3시간마다 `:15`)이 비는 분(예: `:50`)으로 옮기거나 `PUBLISH_CHUNK_VALUES`를 줄여 holder
  chunk를 짧게 하는 것이 먼저다.

response metadata(endpoint, request
params, status when available)도 raw payload에 포함한다. durable cursor는 아직
없으므로 source idempotency가 반복 응답의 저장 비용을 제어하고, 호출 비용을 줄이는
cursor는 후속 범위다.

외부 provider는 **provider마다 하나씩** asset/job 경계를 갖는다
(`{provider}_weather_sync` / `{provider}_weather_job`). 하나의 asset이 모든 외부
provider를 순회하던 이전 구조에서는 한 provider의 응답이 멈추면 나머지 전부가 같은
run 안에서 함께 멈췄고, 그 run이 동시 실행 슬롯을 계속 점유해 KMA·에어코리아·지역별
수집까지 큐에 쌓였다. 분리된 지금은 멈춘 provider가 자기 run 하나만 소비한다.
job들은 **3시간마다** 예약되지만 `kortravelweather/run_group`
태그와 `deploy/dagster.yaml`의 `tag_concurrency_limits`가 동시 실행 수를
제한하므로 한꺼번에 슬롯을 가져가지 않는다.

태그 값은 둘이다. 기본 location 상한으로 실제 sweep을 하는 `open_meteo`(380곳 × 2
dataset = 760 요청)·`openweathermap`(350 × 2 = 700 요청, 요청 간격 1.25초)·`weatherapi`
(150 × 2 = 300 요청)는 `external_weather_slow`, 나머지는 `external_weather`다
(`definitions.py`의 `SLOW_EXTERNAL_PROVIDER_KEYS`). 공용 instance가 CPU 포화로 외부 run을
1개로 묶었을 때 몇 초에 끝나는 run이 73~90분짜리 `open_meteo` 뒤에서 기다리던 것을
없애려는 분리다(2026-10-21 odroid). instance는 slow를 1로, 나머지를 따로 제한한다.
상한이 없는 provider를 켜면(env 또는 admin UI credential — 코드 변경 없이 가능) catalog 전체를
sweep한다. 태그는 정의 시점 값이라 런타임 credential로 분류할 수 없으므로, 켜기 **전에** slow 집합에
넣어 배포한다([runbook](../runbooks/dagster-recovery.md) 3단계).

같은 provider의 forecast는 current보다 90분 뒤에 시작한다. `openweathermap`만 30분 뒤인
`57 0,3,6,9,12,15,18,21 * * *`이다(소유자 승인 2026-12-23, common #321). 90분이면 01:57·04:57…에
시작해 여덟 회차 모두 18분 뒤의 단기예보(02:15·05:15…)와 겹쳤다. forecast sweep은 중앙값 16분·최대
49분, current sweep은 최대 16분이라 보통은 둘 다 다음 일이 시작하기 전에 끝난다. 최대로 길어지면 01:37의
`weatherapi` forecast가 slow 상한 1 때문에 약 9분 기다리고, 01:45 보존 정리와 1분쯤 겹친다. 하루 8회는 그대로다.
지금 꺼 둔 `open_meteo`를 다시 켜면 current(:47)가 이 시각과 10분 차이로 겹치므로 시각을 다시 정한다.

## 매시 station lock job의 시간 분리

초단기예보·초단기실황·AirKorea는 같은 측정소 anchor에 fact를 쓰므로 같은
`location:<id>` advisory lock을 잡는다. 그래서 **같은 분에 시작하지 않고 차례로 돈다**
(Asia/Seoul):

| schedule | 이전 | 지금 | 측정 소요(성공 run, 분) p50 / p95 / max |
| --- | --- | --- | --- |
| `hourly_kma_ultra_short_forecast` | `0 * * * *` | `0 * * * *` (그대로) | 6.4 / 13.9 / 24.3 |
| `hourly_kma_ultra_short_nowcast` | `0 * * * *` | `20 * * * *` | 2.5 / 7.1 / 12.5 |
| `hourly_airkorea_weather` | `10 * * * *` | `35 * * * *` | 1.7 / 12.0 / 18.4 |

측정은 공용 Dagster 2026-10-08~12의 job별 96 run이다. 같은 `:00`에 시작하면 초단기실황이
초단기예보보다 몇 초~수십 초 늦게 같은 target을 같은 순서로 따라가며 같은 측정소에서 lock
대기에 졌다 — 그 96 run 중 초단기실황 실패 13건이 모두 이 `LockNotAvailable`이었고 모두
초단기예보가 돌던 중이었다. AirKorea의 lock 실패 2건(2026-10-11 18:10, 22:10)도
초단기예보 꼬리 안이었다(나머지 AirKorea 실패는 `AirKoreaNetworkError`). 같은 기간
초단기예보가 `:20`을 넘겨 끝난 run은 95건 중 1건, `:25`를 넘긴 run은 없었다.
2026-10-06 소유자 결정으로 per-location skip(특보의 `ingest_skip_locked`)은 더 넓히지 않고,
시간을 떼어 놓는 것으로 푼다 — lock·skip 의미는 그대로다.

**신선도.**

- 초단기실황: 기상청은 매시 자료를 정시 약 10분 뒤에 올린다. python-kma-api는 base `HH:00`을
  `HH:15`부터 조회 가능하다고 보므로(`ULTRA_SRT_NCST_DELAY` 15분) `:20`은 **그 시각의 관측**을
  받는다. 2026-12-23 전에는 이 값이 40분이라 `:20`이 한 시간 전 관측을 받았다. 발표 시각은
  라이브러리만 계산한다. `test_nowcast_tick_fetches_this_hours_published_base`가 24시간 모두에
  대해 고정한다.
- 초단기실황이 늦게 올라올 때(`kma_weather.NowcastBase`): 이번 시각이 비면 직전 시각을 한 번 더
  부른다. 격자마다 두 번씩 부르지 않도록 세 격자까지만 확인한다. 직전 시각은 있으면 늦은 것으로 보고
  남은 격자는 직전 시각만 부르고, 직전 시각도 없으면 시각 문제가 아니므로 남은 격자는 이번 시각만
  부른다. 이번 시각을 한 번이라도 받은 실행은 빈 격자를 더 부르지 않는다. 그래서 한 실행에서 늘어나는
  호출은 많아야 여덟 번이다(두 경우가 섞여 정하지 못한 다섯 격자와 그때 함께 보낸 세 격자). 자료가 제때
  올라오면 전과 같다. 둘 다 빈
  격자는 미완료(`PROVIDER_NO_DATA`)로 남고 저장한 값은 그대로다. 실행 결과의
  `nowcast_empty_responses`(이번 시각이 빈 횟수)와 `nowcast_fallbacks`(직전 시각으로 받은 격자 수)로 본다.
- 직전 시각으로 물러난 회차 다음에는 그 사이 한 시간이 빈다. 그래서 이번 시각을 받은 실행은 앞 회차가 받았는데도
  한 시간 전 값이 없는 격자만 한 번 더 부른다(`nowcast_backfilled`). 순환으로 새로 온 격자는 앞 회차가 부르지
  않았으므로 빈 시간으로 세지 않는다. 격자마다 한 번뿐이고, 그때도 비면 다시 부르지 않는다. 늦은 회차가
  이어지면 다음 회차가 직전 시각을 받으므로 이 호출은 생기지 않는다. 이어진 두 실행이 모두 보충하는 일도 없다.
  수집이 멈춰 회차가 빠진 시간은 채우지 않는다. 보충이 실패해도 그 실행의 결과는 바뀌지 않는다.
- 보충 호출의 하루 상한(`kma_weather.NOWCAST_DAILY_CALLS`): 보충 때문에 정상 수집이 막히지 않도록 오늘 정기 수집의
  몫을 먼저 빼고 남는 만큼만 보충한다. 닿으면 보충만 건너뛰고 건너뛴 횟수를 `nowcast_backfill_skipped`에 남긴다.
  횟수는 부르기 전에 `weather_outbound_rate`(common `PgRateLimiter`)에 적어 다시 떠도 이어지고, 한국 시각 자정에
  새로 센다. 보충은 라이브러리의 재시도 없이 한 번만 보낸다.
- AirKorea: 측정소별 `HH:00` 측정값은 대략 `HH:10`~`HH:13`에 올라온다. 2026-10-11~12
  표본 측정소에서 `:10`~`:11` fetch는 약 절반이 직전 시각 값을 받았고 `:13`~`:14`
  fetch는 모두 현재 시각 값을 받았다. `:35`는 모든 측정소의 현재 시각 값을 받으므로 예전
  `:10`보다 신선하다. 라이브러리 상수가 없어 테스트는 측정 하한(`>= :15`)만 고정한다.

**남는 겹침.** 이 배치가 없애는 것은 초단기예보·초단기실황·AirKorea 셋 사이의 겹침뿐이다.
아래는 그대로 남는다.

- **단기예보 시간대(하루 8번).** `kma_short_forecast_publish_hours`
  (`15 2,5,8,11,14,17,20,23 * * *`)는 p50 33분·p95 81분·최대 100분이라, 그 여덟 시각에는
  `:20` 초단기실황과 `:35` AirKorea가 **단기예보 run 안에서 시작한다**(격자 job이라 측정소
  anchor에도 fact를 쓴다). 예전 배치는 매시 `:00`에 두 KMA job이 겹쳤으므로 겹침 수는
  줄지만, 이 여덟 시각은 아직 겹친다. 2026-10-08~12에 단기예보와 겹친 초단기실황 9 run 중
  3건이 실패했으나 세 건 모두 초단기예보도 함께 돌던 중이었다 — 단기예보만의 효과는 아직
  측정되지 않았다.
- **3시간마다 외부 provider sweep**(`15 */3 * * *`, 0·3·…·21시). 이 sweep도 AirKorea 측정소
  anchor에 쓰고, 오래 걸리는 provider는 한두 시간 넘게 돈다(같은 기간 p95 111분·최대
  144분). 그 시간대의 `:20`·`:35` tick과 다음 시각 tick 일부가 겹친다. 동시 실행 수는
  `tag_concurrency_limits`가 묶지만 lock 경합은 묶지 않는다.
- **AirKorea `01:35`와 retention `01:45`.** AirKorea p50은 1.7분이라 대개 먼저 끝나지만 p95
  12분이면 retention 시작과 겹친다. retention은 간격을 둔 재시도로 기다린다.
- 특보(`:05`)는 초단기예보 꼬리와 겹치지만 잡힌 location을 건너뛴다(위 절). `:30`의
  중기예보(최대 1.4분)와 지역 sweep(khoa-/krforest-/krex- anchor)은 측정소 lock과 겹치지
  않는다.

**배포 뒤 확인.** 배포 후 48시간 동안 `kma_ultra_short_nowcast_job`과
`airkorea_weather_job`의 실패를 **KST 시각별**로 센다(공용 Dagster GraphQL
`runsOrError(filter: {pipelineName, statuses: [FAILURE]}, limit ≤ 100)`, 실패 사유가
`LockNotAvailable`인지 step failure 메시지로 확인). 실패가 단기예보 시각(2·5·…·23시)이나
외부 sweep 시각(0·3·…·21시 및 그 다음 시각)에 몰리면 남은 원인은 그 겹침이다. 그 밖 시각의
실패는 초단기예보 꼬리(`:20`을 넘긴 run)나 다른 원인으로 따로 본다.

## 화면에서 바꾸는 수집 일정

일정의 기본값은 코드(`kortravelweather/collection_catalog.py`의 `DEFAULT_CRONS`)이고, 화면에서 바꾼
값은 DB(`dagster_schedule_settings`)에 둔다. code server는 코드 위치를 읽을 때 저장한 값을 한 번 읽어
`saved_schedule`로 싣는다. 바꾸면 API가 이 위치만 다시 읽게 하므로 다른 앱과 도는 실행은 그대로다.
그래서 code server는 `dagster code-server start`로 띄운다.

- **바꿀 수 있는 것은 외부 제공처 여섯 개의 수집 간격(3~12시간)뿐이다.** 기상청·에어코리아는 발표 시각과
  측정소 잠금 순서(위 절)에 맞춰져 있고, 나머지는 하루 한도나 보존 정리에 묶여 있어 화면에서는 이유와 함께
  보기만 한다. 새 간격이 그 제공처의 하루 한도를 넘거나 실행이 겹치면 저장하지 않는다.
- 보충 일정(`_catch_up`)은 따로 바꾸지 않고 정규 일정을 따른다. 수집 지연 판정도 실제로 반영된 간격으로 한다.
- 저장했는데 반영되지 않은 값은 API가 1분마다 확인해 다시 읽게 하고, 거듭 실패하면 운영 알림을 보낸다.
- DB를 읽지 못하면 기본값으로 싣고, 바꿀 수 있는 일정은 실행하기 전에 저장한 값을 다시 확인한다.
- code server의 측정 스레드가 실행별 CPU·메모리·DB 사용을 `collection_run_load`에 적는다. 오래된 기록은
  보존 정리가 지운다.

## 놓친 정규 tick 보충

Weather 배포(Manager service release)는 실행 전에 Weather schedule·sensor를 pause하고 run이
끝나기를 기다린 뒤, 배포가 끝나면 원래 상태로 되돌린다. Dagster는 schedule을 다시 켤 때 시작
시각을 그 순간으로 잡으므로 **멈춘 동안의 tick은 따라잡지 않는다**(Dagster 설계 동작). 2026-11-30
odroid 두 배포(16:00–17:59, 19:47–20:16 KST)에서 schedule 상태의 시작 시각이 재개 시각으로
바뀌었고, 그 사이 export 정리·초단기예보·특보 이벤트·단기 보존 정리 tick이 기록 없이 빠졌다.
code server가 잠깐 닿지 않는 경우와는 다르다 — 그때는 Dagster가 놓친 tick 중 마지막 하나를
늦게라도 실행한다.

3시간 이상 주기 schedule은 하나가 빠지면 다음 정규 tick까지 갱신이 없다. 하루 1회인
중기예보(18:30)는 다음 날 18:30까지다. 그래서 이 schedule마다 같은 job의 보충 schedule
`<정규 이름>_catch_up`을 둔다(common `kortravelcommon.dagster_catch_up`, `MISSED_TICK_CATCH_UPS`).
보충 gate는 이 project·location이 소유한 run만 정규 tick을 덮은 run으로 센다(공유 plane의 다른 앱 동명 job은 보충을 막지 않는다).

| 정규 schedule | 정규 cron | `_catch_up` cron |
|---|---|---|
| `kma_short_forecast_publish_hours` | `15 2,5,8,11,14,17,20,23` | 정규 뒤 +1·+2시간(`15 0,1,3,4,…,21,22`) |
| `kma_mid_forecast_publish_hours` | `30 18` | 19:30~00:30 매시(`30 0,19-23`) |
| `daily_weather_retention` | `45 1` | 02:45~04:45 매시(`45 2,3,4`) |

- **정규 schedule의 cron은 그대로 둔다.** Manager plane watchdog은 "k주기 동안 성공 없음"의 창을
  cron 최대 간격 × 3 + 30분으로 잡는다(Manager `config/plane-watchdog.yml`). 정규 cron에 보충
  시각을 섞으면 단기예보 창이 9.5시간에서 3.5시간으로 줄어 실패 한 번에 critical 경보가 난다.
  /status의 다음 예정 시각도 정규 schedule만 기록한다(보충 schedule은 기록하지 않는다).
- 보충 tick은 마지막 정규 tick을 실행한 run이 없을 때만 만든다. UTC 생성 시각으로 후보를 좁히고
  예약 태그로 어느 구간인지 확인한다. 04:15 보충 실행이 05:00 이후 생성돼도 02:15 구간을 맡고
  05:15 구간의 보충을 막지 않는다. 예약 태그가 없으면 생성 시각으로 판단한다.
- **정규 tick 때 진행 중이던 run은 그 tick을 실행한 것으로 보지 않는다.** coalescing이 그 tick을
  합쳤으므로 그 시각 발표분을 받은 run이 없다. 단기예보 run은 2시간 안팎(2026-12-01 odroid 1시간
  43분~2시간 12분)이라, 12:15 보충 run이 14:15 정규 tick까지 돌면 14:15가 합쳐진다. 그 run을
  실행한 것으로 보면 14시 발표분은 17:15 정규 tick까지 없고, 지금은 15:15 보충이 받는다(1시간 늦음).
  정규 run이 3시간 상한 근처까지 가 다음 정규 tick이 합쳐진 경우도 +1시간에 보충한다. 정규 tick마다
  run은 여전히 하나이므로 부하는 정규 주기와 같다.
- 실패·취소 run도 실행한 것이다. 실패 재시도는 기존 경로(op 일시 네트워크 오류 재시도·인프라
  재시도 sensor)의 몫이다. 지역 원천 schedule의 보충 tick은 이와 달리 SUCCESS 기준이라
  실패도 다시 돌린다(`_regional_catch_up_gate`) — 그 schedule도 pause로 빠진 정규 tick을 3시간
  안에 보충한다.
- 진행·대기 중인 같은 job run이 있으면 그 전에 coalescing이 합친다.
- **정규 schedule이 멈춰 있으면 보충하지 않는다**(이 location의 저장된 schedule 상태, 행이 없으면
  code 기본값 RUNNING). 운영자가 정규 schedule만 끄고 보충을 남겨 두어도 끈 수집을 대신 돌리지
  않는다. 상태 읽기 실패는 tick 실패로 올린다. 배포 pause는 둘 다 멈췄다가 함께 되돌린다.
- 매시·더 잦은 schedule(초단기예보·초단기실황·특보·AirKorea·export 정리·특보 이벤트·
  단기 보존 정리)은 넣지 않았다. 다음 tick이 한 시간 안에 오고, 지난 시각 실황·측정값은 늦게
  돌려도 최신 발표분만 받으므로 되찾지 못한다. 외부 provider sweep(3시간)은 provider마다 하루
  8회 예약을 유지하는 결정(`test_external_schedules_keep_volume_and_three_hour_freshness_across_month_boundary`)이
  있어 넣지 않았다 — 빠지면 다음 3시간 sweep이 받는다.
- pause가 보충 창(단기예보 2시간, 중기예보 6시간, 보존 정리 3시간)보다 길면 보충하지 않는다.
  재개 뒤 필요한 job은 관리자 화면에서 수동 실행한다.

## 무료 quota가 수집 범위를 정한다

외부 provider는 KMA의 보조 비교군이므로, 무료 한도를 넘겨가며 전 지점을 매시간
긁는 것은 이득이 없다. 넘기면 조용히 실패하지도 않는다 — vendor가 throttle을
걸면 요청당 0.3초가 15초가 되고, 한 번의 sweep이 자기 스케줄보다 오래 살아남아
run 큐를 채운다. 실제로 그렇게 성공한 run 하나가 6.6시간 걸렸고, 그 동안 국내
소스(해수욕장·산악·고속도로)는 19시간 동안 갱신되지 못했다.

그래서 두 개의 설정이 범위를 정한다. 둘 다 각 vendor가 공개한 무료 한도에서
20% 마진을 뺀 뒤, dataset 수와 하루 8회(3시간 주기)로 나눈 값이다.

- `KOR_TRAVEL_WEATHER_PROVIDER_LOCATION_CAPS` — provider가 훑을 위치 수.
  목록에 없으면 전 지점을 훑는다. 줄일 때는
  `providers/sampling.py`의 격자 표본으로 **전국에 고르게** 남긴다. id 순으로
  앞에서 자르면 특정 지역만 남아 비교군으로서의 값이 사라진다.
- `KOR_TRAVEL_WEATHER_PROVIDER_MIN_REQUEST_INTERVAL_SECONDS` — 요청 간 최소
  간격. 월 한도가 유일한 천장이 아니다. OpenWeatherMap은 분당 60건도 함께
  걸어 두는데, 응답이 정상 속도로 돌아오면 sweep이 분당 200건으로 달려 월
  예산이 한참 남은 채로 throttle을 맞는다.

resource가 `KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS`와 provider별 secret/base URL을 읽고,
활성 location catalog를 `ProviderLocation`으로 변환한다.

응답은 **배치 단위로 stage하며 publish**한다(`_PUBLISH_BATCH_VALUES`). 예전에는 sweep
전체를 모은 뒤 한 번에 publish해서 "중간에 실패하면 아무것도 publish되지 않는" 성질이
있었지만, 그 대가로 openweathermap의 forecast 스텝이 8.14GiB를 점유해 호스트를 스왑으로
몰아넣었고 다른 provider의 요청이 0.3초에서 9.7초로 느려졌다. 지금은 배치 하나가
원자적이고, 중간에 실패하면 **이미 publish된 배치는 남는다**. fact는 immutable이고
`source_record_key`로 식별되므로 부분 sweep은 단지 갱신된 지점이 적다는 뜻이며, 재시도는
빠진 것만 채운다. 실패한 run은 그때까지 적재한 건수를 기록한다.

`_PUBLISH_BATCH_VALUES`(5,000)는 **메모리** 배치 상한일 뿐이다. source 25건·raw JSON 10 MB도
배치 게시 기준으로 사용하며 한 provider 응답 자체는 분리하지 않는다. stage된 배치는 KMA와 같은
`chunked_publish` location chunk(50곳·5,000 fact 이하, location 단위로만 나눔)로
publish한다 — 50,000 fact 한 transaction은 그 ~37곳의 lock을 37 GB fact table 위에서
끝날 때까지 쥐었고, ingest lock timeout이 생긴 뒤로는 그 뒤에 선 KMA chunk가 기다리는
대신 실패한다. AirKorea 측정값과 지역 provider(해수욕장·산악·고속도로)도 같은 chunk로
publish한다. run을 끝내는 transaction은 어떤 fact도 인용하지 않는 source만 싣고 location
lock을 잡지 않는다.

**run의 `values_loaded`는 chunk가 함께 기록한다.** 각 chunk transaction은 run row를 잠근 채
자기가 적재한 수를 더하므로, stale-run reaper가 먼저 run을 failed로 만들어 collector의
failed finish가 no-op이 돼도 row에는 실제로 commit된 수가 남는다. `finish_sync_run`의
`values_loaded`를 생략하면 그 기록을 유지한다. publish는 동기 repository 호출이고 lock
경합 재시도의 pause도 blocking이므로, event loop 위에서 publish하는 collector(KMA,
AirKorea)는 `asyncio.to_thread`로 부른다.

raw payload의 응답별 UTF-8 예산은 JSONEncoder 조각을 순회해 계산한다. JSON 형식·한글·이스케이프·
`default=str` 의미는 기존과 같고, 예산 초과가 확인되면 뒤 행을 직렬화하지 않고 run을 실패 처리한다.
검사를 위해 전체 JSON 문자열과 UTF-8 복사본을 함께 만들던 추가 메모리를 줄인다. 이미 provider가
반환한 payload 객체와 encoder가 만드는 단일 문자열 조각은 남으므로 전체 RSS의 절대 상한이나
HTTP 응답 스트리밍으로 해석하지 않는다. 이미 게시한 배치와 source lineage·재실행 idempotency는 유지한다.

중간 target의 timeout·429·4xx·schema 오류는 여전히 run을 실패시킨다.
provider가 반환한 `source_record_key`는 response payload와 redacted request
metadata의 hash라서 같은 응답 replay는 no-op이며, 수정 응답은 새 source revision이다.
KMA/외부 실행은 provider 응답을 bounded iterable로 소비하고 run heartbeat를
그룹/대상 경계에서 갱신한다. stale 회수는 `heartbeat_at`(legacy row는
`started_at` fallback)을 기준으로 하므로 정상적인 장기 실행을 조기에 회수하지 않는다.
`heartbeat_at`에는 색인을 두지 않는다(migration 0048이 지웠다): 회수 조건이
`coalesce(heartbeat_at, started_at)`라 쓰이지 않았고, 색인이 있으면 heartbeat UPDATE가 HOT이 되지 못한다.

## 멈춘 호출의 경계

HTTP 시도 단위 timeout은 `request_json`이 이미 보장한다. 그러나 바이트도 오류도
돌려주지 않는 연결은 어떤 시도도 끝내지 못하므로 retry 예산 자체가 소진되지 않는다.
실제로 이 상태의 run 하나가 18시간 동안 살아 있었고, 프로세스가 살아 있었기 때문에
Dagster의 liveness 검사로는 구분할 수 없었다. 그래서 경계가 두 겹이다.

- `run_external_weather_sync`는 provider 호출마다 벽시계 deadline을 건다
  (timeout × 시도 횟수 + 60초). 멈춘 호출은 그 provider의 run만 실패시키고 끝난다.
- `deploy/dagster.yaml`의 `run_monitoring.max_runtime_seconds`는 이유와 무관하게
  run 전체의 벽시계 상한이다. 위 deadline이 닿지 못하는 지점에서 멈추더라도
  슬롯은 반드시 반환된다.

이 상한(57600초)은 instance 설정에만 두지 않고 run 자체에도 싣는다. 이름 붙은
job은 모두 `dagster/max_runtime` 태그(`RUN_MAX_RUNTIME_SECONDS`)를 달고 만들어지므로,
여러 프로젝트가 같이 쓰는 Dagster instance에서도 weather run은 이 값을 그대로 가진다.

예외는 `__ASSET_JOB`이다. Dagster UI의 asset graph에서 **Materialize**로 바로 띄운
run은 Dagster가 암묵적으로 만드는 `__ASSET_JOB`으로 실행되고, 이 job은
`Definitions`의 태그를 받지 않는다. 그래서 공용 instance에서는 그런 run이 **호스트
기본 `max_runtime_seconds`**를 받는다. 그 값은 다른 프로젝트 기준으로 정해지므로
weather의 긴 sweep(측정상 ~13시간인 weatherapi 등 외부 provider 전체 수집)은
중간에 취소될 수 있다. 긴 수집은 asset graph가 아니라 이름 붙은 job
(`<provider>_weather_job`, `kma_*_job`, `airkorea_weather_job` 등)의 Launchpad로 띄운다.
짧은 단건 재적재는 asset graph로 띄워도 된다.

## run 하나의 프로세스 비용

공용 instance는 run launcher를 따로 두지 않아 `DefaultRunLauncher`다(Manager registry
`config/docker-targets.yml` `hosts.odroid`에서 렌더하는 호스트 `dagster.yaml`). run마다 code server의
gRPC server가 multiprocessing spawn으로 새 Python 프로세스를 띄우고, 그 프로세스가 Dagster와
`kortravelweather_dagster.definitions` 전체를 다시 import한다. Dagster 안에서 run을 기존 프로세스에서
실행하는 운영용 launcher는 없으므로, 줄일 수 있는 것은 프로세스 하나의 import 비용과 run 수다.

2026-12-11 odroid 실측(읽기 전용, 72시간 weather run 1,396개·시간당 19.4개): run 하나의 기동은
`PIPELINE_STARTING`→프로세스 시작 p50 약 30초, 프로세스 시작→`RunStart` p50 약 36초(부하 평균
50~100에서의 벽시계)다. 같은 container에서 import만 재면 CPU 약 26초였다: Dagster 7.0초,
repository와 SQLAlchemy 6.4초, 나머지 definitions 4.7초, 그리고 `kortravelweather.metrics` import가
multiprocess 디렉터리 전체(파일 4,604개)를 병합하던 8.0초. 앞의 셋 안에는 앱 소스를 매번 새로
컴파일하는 2.9초가 들어 있었다. 지금은

- metrics import가 디렉터리를 읽지 않는다(collector `describe()`), 죽은 worker 파일은 scrape가 접는다,
- 이미지가 앱 소스 bytecode를 미리 만든다(`deploy/Dockerfile.python`),
- run worker는 metrics listener를 띄우지 않는다([observability](observability.md)).

남는 하한은 Dagster·SQLAlchemy·provider library import로 프로세스당 CPU 약 15초다.

**step 프로세스는 없다.** 같은 72시간 weather run 1,358개는 모두 step 하나짜리였고 모두
in-process executor("Executing steps in process")로 돌았다 — `STEP_WORKER_STARTING`(step 자식
프로세스)은 0건이었다. 14일 동안 `Definitions` 기본 executor를 받는 run(asset graph Materialize,
`address_refresh_job`)도 0건이었다. 그래서 transport가 겪은 step마다의 자식 프로세스(odroid p50 약
20초)는 weather에 없고, 기본 executor도 in-process로 맞췄다(`runtime.SINGLE_PROCESS_EXECUTOR`,
[실행기와 프로세스 경계](weather-recovery-executor-adoption.md)). 같은 이유로 일시 오류 재시도의
대기는 op 안에서 한다 — executor 대기는 종료 요청을 그 대기(한 번 30~240초, 세 번 합 최대 420초)가
끝날 때까지 보지 않았다.

**자주 도는 job을 run 하나로 합치지 않은 이유.** run의 47%가 5분 특보(`kma_regional_alert_events_job`,
시간당 9.2개, 실제 작업 p50 9초·최대 28초)다. 한 시간짜리 run 안에서 5분마다 도는 구조로 바꾸면 기동이
시간당 약 8번 줄지만(위 개선 뒤 CPU 약 120초/시간, core 하나의 3% 남짓), 그 run이 weather location 상한(4)의 예약
슬롯과 전역 상한(5)의 한 자리를 늘 쥐고 run worker 하나(RSS 150~200MB, 운영 host는 swap 사용 중)가
상주한다. 같은 슬롯을 쓰는 `kma_weather_alerts_job`은 batch 뒤로 밀린다.
같은 날 code server CPU의 대부분은 run 기동이 아니라 metrics scrape 적체(core 약 1.5개)였으므로,
적체를 없앤 뒤 다시 재고 Manager 상한(weather location·전역 각 +1)과 함께 결정한다. 상세 상태
job을 합치는 안은 실행 시간(상세 현황 p50 7분)이 간격(15분)에 가까워 coalescing으로 tick을 잃거나
예약 슬롯을 batch 작업이 쥐게 되어 고르지 않았다.

## 예보 상세 상태 순회

`weather_detail_state_forecast_job`은 style마다 전용 승인 캐시를 두고 cursor를 직렬로 읽는다.
같은 catalog·원천 키와 기존 승인 수명 안에서, 이전 조회와 현재 RR의 삭제 epoch가 일치하면
불변 plan·세대의 PK를 다시 조회하지 않는다. 동시 요청이 쓰는 API 캐시는 PK를 계속 확인한다.
각 페이지의 원문은 전체 검산하되 단방향 projection을 캐시에 넣지 않는다. 페이지마다 위치와
provider별 첫 행을 남기고 만료로 재시작하면 앞선 그룹을 폐기한다. 마지막 페이지까지 읽은 뒤에만
위치별로 직렬화하며 모델을 비운다. 전체 결과 한 세대를 담을 메모리는 필요하다.

삭제 epoch 조회도 일시적 DB 경합이면 SQLSTATE를 보존한다. 최초 예보 구성 중
`statement_timeout`이 나면 같은 페이지를 새 transaction으로 최대 3번 더 읽는다. 재시도를
소진하면 해당 데이터셋은 `failed`이고 기존 세대는 유지되며 job이 실패한다. 승인된 export가
아직 없는 `not_ready`와 구분한다. epoch 행 누락이나 trigger 손상은 계속 무결성 오류로 처리한다.

Dagster는 첫 페이지와 이후 10페이지마다 `weather_detail_progress`를 기록한다.
`read_seconds`에는 페이지 읽기와 그룹화, 재시도 대기가 포함된다. `artifact_seconds`·
`metadata_seconds`·`freeze_seconds`는 그 안에서 측정한 구간이다. `max_page_seconds`는
단일 시도의 최댓값이다. `input_bytes`와 `input_refs`는 재시작 전과 선읽기를 포함한 검산량이며
`rows`·`pages`·`duplicates`는 마지막 순회의 결과다. `encode_seconds`와 `write_seconds`는
각각 위치별 직렬화와 Valkey 세대 쓰기 시간이다.

## 공용 queue 우선순위(`dagster/priority`)

공용 Dagster(odroid)는 transport·weather·geo가 instance queue 하나를 나눠 쓴다
(`max_concurrent_runs` 5). Dagster 1.13.24 `QueuedRunCoordinatorDaemon`은 dequeue 전에
run tag `dagster/priority`(정수 문자열, 클수록 먼저, 없으면 0, 같은 값은 FIFO)로 정렬하므로
이 값은 **instance 전체**의 순서다. 세 테넌트가 같은 규칙을 쓴다(소유자 결정 2026-11-24, 정본
[kor-travel-docker-manager `docs/dagster-tenant-fairness.md`](https://github.com/digitie/kor-travel-docker-manager/blob/main/docs/dagster-tenant-fairness.md),
Manager 쪽 PR 머지 전에는 링크가 비어 있을 수 있다).

| 값 | 기준 | weather job |
| --- | --- | --- |
| 10 | 현황(관측·상태)을 1시간 미만 주기로 갱신하는 정기 수집·상태 적재 | `kma_regional_alert_events_job`(5분), `weather_detail_state_current_job`(:26·:41) |
| 5 | 시간 단위로 바뀌는 값(예보·가격·관측 등)을 하루 미만 주기로 갱신하는 정기 수집(1시간 미만 주기여도 현황이 아니면 5) | 매시: `kma_ultra_short_forecast_job`·`kma_weather_alerts_job`·`kma_ultra_short_nowcast_job`·`airkorea_weather_job` / 3시간: `kma_short_forecast_job`, schedule 있는 외부 provider 6개(`{open_meteo,openweathermap,weatherapi}_{current,forecast}_weather_job`) / 12시간: 지역 원천 4개(`krforest_mountain_job`·`khoa_beach_index_job`·`krex_restarea_job`·`krforest_dust_job`) |
| 0 | 그 밖 전부: 기준 자료(주기와 무관), 하루 이상 주기, backfill·재적재, 정리·유지보수·검증·export, 수동·관리자 일괄 실행 | `kma_mid_forecast_job`(매일 18:30, 2026-11-27부터 하루 1회 발표), `weather_retention_job`(매일), `weather_export_maintenance_job`(매시지만 export 정리), schedule 없는 외부 provider 6개(관리자 수동 실행 전용), `address_refresh_job`(6개월) |

- 분류는 자료의 성격 + 주기다. 1시간 미만 주기 job은 특보 발표 관측과 상세 상태
  적재(현황, 10) 둘이고 1시간 미만 주기의 예보 job은 없다. weather에는 기준 자료(목록·지점 catalog)만 받는 job이 없다 — AirKorea는
  측정소 catalog도 갱신하지만 일의 본체는 매시 관측이라 5다. 기준 자료 job이 생기면 주기와 무관하게 0이다.
- 소유자 예외는 지금 없다. 하나뿐이던 export 사전 구성은 2026-12-23에 없앴다. 시험의 `OWNER_EXCEPTIONS`가
  목록이고, 새 예외는 Manager 정본 문서에도 적어야 한다.
- 정본은 `definitions.py`의 `JOB_PRIORITIES` 한 표다. `_job_tags`가 job tags에 값을 실으므로(export
  정리 job은 `export_maintenance.py`가 같은 값을 job 정의에 직접 단다 — 순환 import)
  schedule·sensor·Launchpad·관리자 콘솔 launch·재실행(native retry, common infra retry)이 만드는
  run이 모두 같은 값을 받는다(소유자 지시: job 정의의 tags에 달아 모든 경로에 들어가게 한다).
- 정본의 0 기준은 "수동·관리자 **일괄** 실행"이다. weather에서는 수동 전용 job(schedule 없는
  외부 provider, 주소 갱신)이 여기에 든다. 정기 수집 job을 사람이 Launchpad·관리자 콘솔·
  Re-execute로 단건 다시 띄운 run은 정본대로 그 job의 값(5·10)을 그대로 받는다. 예: Launchpad로 띄운 외부 sweep 재적재는 5다. 이런
  run을 0으로 낮추려면 별도 결정과 common 변경이 먼저다 — 관리자 콘솔 launch가 거치는 common
  `dagster_webserver`(고정 커밋 `ec5e168`)는 `dagster/code_location` 외의 `dagster/*` tag를
  conflict로 거부한다. Dagster UI의 Launchpad·Re-execute는 코드로 막을 수 없다.
- native auto-retry(`use_parent_run_tags`)는 parent의 값을 이어받는다. 분류를 바꾸면 옛 parent의
  재시도 run은 옛 값을 쓴다. 배포 시점에 이미 QUEUED인 run은 tag가 없어 0이다(일시적).
- `_job_tags`를 거치는 job은 분류가 없으면 import 시점에 거부된다. tags를 직접 쓰는 job까지
  포함해 정의된 모든 job과 표의 일치는 시험이 확인한다. 음수·10 초과는 쓰지 않는다(다른
  테넌트를 굶기지 않는다).
- schedule 없는 외부 provider를 slow 집합에 넣으면 schedule이 생기고 값도 함께 5가 된다(위 표의
  provider 수는 그때 바뀐다).
- `address_refresh_job`과 그 sensor는 common `address_refresh_definitions`가 만들어 이 저장소가
  tag를 달 수 없다. 생략 = 0이라 규칙과 같다.
- asset graph의 **Materialize**(`__ASSET_JOB`) run은 job tag를 받지 않아 0이다(수동 실행과 같다).
- `packages/kor-travel-weather-dagster/tests/test_run_priority.py`가 표·job tag·실제 schedule 주기(지역 원천은 정규 cron)·schedule tick의
  RunRequest(하루치 tick, 지역 보충 tick·특보 차단기 probe 포함)·infra retry child tag를 대조한다.
- `tag_concurrency_limits`(project 6·job별 1·`kortravelweather/run_group`; 이 저장소
  `deploy/dagster.yaml`, 공용 instance는 Manager 설정)는 그대로다. 우선순위는 dequeue 순서만
  바꾼다. 상한에 걸린 run은 값이 높아도 QUEUED로 남고 그 뒤 run의 dequeue를 막지 않는다.
