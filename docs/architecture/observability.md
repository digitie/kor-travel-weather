# Prometheus 계측

API와 Dagster worker는 Prometheus text exposition 형식의 집계 지표를 제공한다.

| 대상 | scrape 주소 | 인증 | 설명 |
| --- | --- | --- | --- |
| FastAPI | `http://api:14101/metrics` | `Authorization: Bearer $KOR_TRAVEL_WEATHER_METRICS_TOKEN` | HTTP 요청/지연, sync lifecycle |
| Dagster worker | `http://dagster-code-server:14103/metrics` | compose 내부 network 전용 | multiprocess worker의 provider 호출/동기화 지표 |

기본 `compose.yaml`은 Prometheus를 `127.0.0.1:14104`에만 바인딩하고 두 target을
`deploy/prometheus/prometheus.yml`에서 scrape한다. Prometheus 데이터는
`prometheus-data` volume에 보존된다. n150의 HAProxy/public gateway에는 14104를
노출하지 않는다. 운영자는 SSH tunnel 또는 별도 인증된 관측 네트워크를 사용한다.
`deploy/prometheus/alerts.yml`에는 scrape 중단, API 5xx, provider 오류에 대한
기본 alert rule이 포함된다. 알림을 실제 담당자에게 전달하려면 운영 Prometheus의
Alertmanager receiver를 별도로 연결한다(이 Compose는 Alertmanager를 자동 노출하지 않는다).
**현재 n150에서 firing alert는 아무 데도 전달되지 않는다.** Manager의
`config/kor-travel-weather/prometheus.yml`에 `alerting:` 절(Alertmanager 대상)이 없어서, 규칙은
평가되고 `/api/v1/alerts`·`ALERTS` series로만 보인다. 전달이 필요하면 그 파일에
`alerting: {alertmanagers: [...]}`를 더하는 것이 Manager 쪽 작업이다.
odroid 이전 뒤의 관측(federate)은 아래 "odroid 이전 뒤 관측" 절에 있다.

Dagster는 `/var/run/kor-travel-weather-metrics` tmpfs를
`PROMETHEUS_MULTIPROC_DIR`로 공유해 multiprocess executor의 모든 worker 샘플을
14103 listener에서 합산한다. listener bind 충돌은
`ktw_metrics_server_bind_failures_total`로 확인할 수 있다. listener는 code server(gRPC server)
프로세스만 띄운다. 판정은 interpreter 명령행 `sys.orig_argv`의 `api grpc` 진입점이다
(`kortravelcommon.process_role`). `dagster code-server start`가 뒤에 띄우는 자식도 이 명령행이다.
위치를 다시 읽으면 새 자식이 옛 자식보다 먼저 뜨므로 처음에는 port를 잡지 못한다. 그때는 5초마다 다시
시도해 옛 자식이 끝나면 이어받는다. 실패 counter는 처음 한 번만 오른다. run worker(multiprocessing spawn 자식)와 multiprocess
executor의 forkserver(code location module을 preload하고 `parent_process()`가 비어 있을 수 있다)는
`-c` 명령으로 시작해 port를 잡으려 하지 않는다. 예전에는 run마다 bind에 실패하며 실패 counter·상태
gauge 파일을 새로 남겼다.

**죽은 worker 파일 압축과 scrape 단일 비행**(`kortravelcommon.prometheus_multiprocess`, extra `prometheus`). Dagster는
run마다 새 프로세스를 띄우고, 끝난 worker의 counter·histogram 파일(각 64KiB)은 counter 단조성 때문에
지울 수 없어 scrape가 읽는 파일 수가 run 수만큼 늘었다. 2026-12-11 odroid code server(7일 가동)는
4,604개였고 scrape 한 번이 `scrape_timeout`(10초)을 넘겼다. `start_http_server`는 요청마다 thread를
만들고 끊긴 요청도 끝까지 계산하므로 scrape가 쌓였다 — CLOSE-WAIT 연결 265개·thread 약 290개가 GIL을
다투며 gRPC server 프로세스 하나가 core 1.5개(그중 2/3이 sys time)를 썼다. 지금은 이렇게 끊는다.

- metrics import는 디렉터리를 읽지 않는다. 예전에는 `CollectorRegistry(auto_describe=True)`가 등록 때
  `collect()`를 불러 run worker마다 전체를 병합했다(파일 4,604개에서 CPU 8초).
- scrape마다(collector `collect()`) 죽은 pid의 `counter`·`histogram`·`summary` 파일을 값의 합으로,
  `gauge_mostrecent` 파일을 가장 최근 값으로 종류별 archive(`<종류>_0.db`, pid 0은 실제 프로세스가
  될 수 없다) 하나에 접고 원본을 지운다. 압축은 `.multiprocess.lock` 배타 잠금(못 얻으면 이번엔
  건너뜀)을, 파일 나열·병합은 같은 파일의 공유 잠금을 쥔다 — archive 교체와 원본 삭제 사이를 읽어
  두 번 세는 일이 없다.
- float 합은 더하는 순서에 따라 마지막 자리가 달라지므로, 순서와 무관하게 정확한 경우(정수, 짧은 이진
  소수)를 빼고는 archive 값을 순서 오차 상한만큼 올려 둔다. 압축 전후 scrape 값이 줄지 않는다
  (Prometheus counter reset 없음). 올림은 압축마다 상대 1e-14 정도다.
- key 검증은 scrape preflight와 압축이 같은 함수(`valid_metric_key`)를 쓴다. 깨진 원본·깨진 archive·
  읽을 수 없는 살아 있는 파일은 접지 않고 `ktw_metrics_errors_total{operation="multiprocess_compaction_skip"}`로,
  압축 자체의 예외는 `operation="multiprocess_compaction"`으로 센다.
- code server listener는 수집을 한 번에 하나만 하고 결과를 10초 재사용한다. 겹친 scrape는 최대 5초
  기다렸다가 그 결과를, 그래도 끝나지 않으면 직전 결과를 받는다. 직전 결과가 없으면(첫 수집 중) 그
  scrape는 HTTP 500이다 — 빈 200은 series가 사라진 것처럼 보인다. API `/metrics`는 원래 직렬 수집이다.

multiprocess 디렉터리는 tmpfs다(운영 odroid weather code server `HostConfig.Tmpfs`
`/var/run/kor-travel-weather-metrics`, 2026-12-11 `docker inspect`로 확인). container를 다시 만들면
비므로 배포 직후에는 접을 파일이 없고, 이후 scrape마다 그사이 끝난 worker 파일만 접는다. 남는 위험은
둘이다. (1) 압축하던 프로세스가 archive 교체(`os.replace`)와 원본 삭제 사이에 죽으면 그 원본 값이 두 번
세어진다(반대 순서는 값을 영구히 잃는다). (2) 죽은 pid를 확인한 직후 새 프로세스가 같은 pid로 같은
파일을 열어 이어 쓰면 그 프로세스의 이후 증가분이 사라질 수 있다.

정상 종료(SIGTERM/프로세스 exit)에는 worker가 자신의 live-gauge 파일을 정리하고,
비정상 종료(SIGKILL/OOM)로 남은 live-gauge 파일은 다음 scrape 때 PID 생존 확인으로
제거한다. 초기화 중 잘린/손상된 live-gauge 파일은 해당 scrape에서 격리하고, 죽은
writer의 파일은 함께 제거한다. 따라서 `*_active`가 오래 남는 경우 먼저 worker/container 상태와
`ktw_metrics_server_bind_failures_total`을 함께 확인한다.

API metrics는 기본 Compose에서 컨테이너당 단일 Uvicorn 프로세스를 전제로 한다.
API를 여러 replica로 확장할 때는 각 replica의 `/metrics`를 별도 Prometheus target으로
scrape하고 PromQL에서 합산하거나, 프로세스가 공유하는 전용
`PROMETHEUS_MULTIPROC_DIR`와 수명주기 정리 정책을 별도로 구성한다. 서로 다른
컨테이너가 임의의 로컬 multiprocess 디렉터리를 공유하면 PID 재사용으로 잘못된
샘플을 합칠 수 있으므로 지원하지 않는다.

## Secret 경계

`KOR_TRAVEL_WEATHER_METRICS_TOKEN`은 API의 전용 scrape bearer token이다. production
기동 시 16자 이상이고 admin token과 달라야 한다. 저장소나 이미지에 토큰을 기록하지
말고, Prometheus 컨테이너는 Compose native secret을
`/run/secrets/metrics.token`으로 읽는다. API `/metrics`는 `Authorization: Bearer`로 온 token만 허용하며
브라우저 cookie, admin token, query string token은 받지 않는다.

## 지표 계약

모든 날씨 서비스 지표는 `ktw_` 네임스페이스를 사용한다. 기존
`kor_travel_weather_` 이름은 더 이상 emit하지 않으므로 Grafana 패널·recording
rule·알람을 새 이름으로 함께 전환한다.

- `ktw_http_requests_total{method,route,status_class}`
- `ktw_http_request_duration_seconds{method,route}`
- `ktw_http_requests_in_flight{method}`
- `ktw_event_loop_lag_seconds{process="api"}` — API 이벤트 루프가 예정보다 늦게 깨어난 시간(0.5초마다
  표본 하나). 그 시간만큼 모든 요청·점검이 함께 기다렸다
- `ktw_full_gc_seconds{process="api"}` — 전체(세대 2) 가비지 수집 한 번의 시간. 이 동안 프로세스의
  모든 thread가 멈춘다
- `ktw_api_prewarm_step_duration_seconds{step,outcome}` — API 시작 warmup 단계별 소요 시간(기동마다
  단계당 한 번, API만). `step`은 `connections`·`session_check`·`regions`·`locations`·`markers`·
  `location_detail`, `outcome`은 `ok`·`failed`·`skipped`. 상태는 `GET /ready`, 설계는
  [weather-api-prewarm.md](weather-api-prewarm.md)
- `ktw_provider_requests_total{provider,dataset,outcome}` — `outcome`은 `success`·`error`·`blocked`.
  `blocked`는 provider의 edge(WAF)가 API에 닿기 전에 요청을 거절한 것이고, **여전히 실패다** —
  실패의 종류를 구분할 뿐이다. 지금은 `python-krex-api`만 분류한다: HTTP 400/403이면서 본문이
  "Request Blocked" 차단 페이지일 때만(`kortravelweather.providers.krex.upstream_block`; 태그·
  HTML entity·공백·대소문자 차이는 무시). 2026-10-08 04:35Z부터 krex WAF가 흔한 HTTP 라이브러리
  User-Agent(`python-httpx`, curl)를 이 페이지로 거절했다. 그 경우 `krex_restarea_sync` 단계는
  예전처럼 실패하고(job도 빨갛다), 오류와 step metadata에 `failure_kind=upstream_blocked`·
  `http_status`가 붙는다. 재시도는 없다: client는 400을 재시도하지 않고 `latest_weather`는 첫
  오류에서 멈추므로 차단된 run은 요청 1건이다. `KorTravelWeatherProviderErrors`는
  `outcome=~"error|blocked"`를 본다 — 분리 전처럼 차단도 provider 오류로 센다. 지역 관측망
  provider(`python-khoa-api`·`python-krforest-api`·`python-krex-api`)와 그 dataset은 label
  allow-list에 들어 있다(전에는 모두 `other`였다)
- `ktw_provider_request_duration_seconds{provider,dataset}`
- `ktw_sync_failing{provider,dataset,cause}`(API, 매 scrape `weather_sync_runs` 최근 48시간에서 계산) — provider/
  dataset의 가장 최근에 끝난 run이 failed·partial이면 1, 성공이면 0(`cause="none"`). `cause`는 run 오류 앞의 원인
  라벨 — common `failure_cause`의 닫힌 어휘(`timeout`·`network`·`quota`·`auth`·`parse`·`schema_drift`·
  `upstream_error`·`upstream_empty`·`unknown` … + Weather 확장 `upstream_blocked`, 판정기는
  `kortravelweather.sync_catalog.WEATHER_CAUSES`)이고, 라벨 없는 failed는 `unclassified`, partial은 `partial`이다.
  common 1.8.1 이전 행의 `[예외클래스:failure_kind|code]` 서명은 `weather_legacy_cause`로 같은 라벨로 읽는다(48시간 창
  이관용 — `…SchemaDriftError…`는 `schema_drift`). 라벨 값은 1.8.1 배포 때 바뀐다(예: `ForestParseError:envelope`
  → `parse`). khoa·krforest는 HTTP 상태보다 lib `failure_kind`를 먼저 봐 옛 행과 새 run이 같은 라벨이다. 옛 서명에
  원인 정보가 없던 실패(DB 오류 `OperationalError`, `gaierror`, `CredentialError:credential_missing` 등)는 옛 행
  `unclassified` → 새 run `db_transient`·`network` 등으로 한 번 더 바뀌어 pair당 `SyncFailed`가 한 번 더 울릴 수 있다.
  형식 변경 경보는 배포 창(규칙·API·Dagster 따로 반영, 되돌림) 동안 옛 서명(`.*SchemaDriftError.*`)도 함께 본다.
  KMA 격자 일부를 미룬 실행은 정상 격자를 공개해도 `partial`이므로 이 지표가 1이다. 운영 콘솔은
  부분 완료를 표시하고 마지막 전체 성공 시각을 유지한다.
  부분 완료는 Dagster `kortravel/collection-outcome=partial` 태그로 확인한다. 격자 유예는 실행 메모
  `KMA_GRID_DEFERRED`와 `grid_failure_counts`·`deferred_grid_ids`, 값 누락은 `values_skipped_by_reason`에 남는다.
  잠금 경합으로 유효한 값이 있는 격자를 하나도 끝내지 못하면 `failed`로 기록해 이 지표가 1이 된다. 상태 경보
  `KorTravelWeatherSyncFailed`(`== 1`, `for: 5m`)는 같은 원인이 이어지면 한 번 울려 머물고, 원인이 바뀌면 새로
  울리고, 성공하면 풀린다. 조회 실패로 이 sample과 `ktw_sync_state_pairs`가 빠지면
  `KorTravelWeatherSyncStateUnknown`(30분, `ktw_metrics_errors_total{operation="sync_state"}`). 예전 규칙
  (`ktw_sync_runs_finished_total` 15분 증가)은 매시 실패마다 울렸다 풀렸다 했다.
- `ktw_collection_locations{provider,dataset,state}`·`ktw_collection_locations_counted_timestamp_seconds{provider,dataset}`(API,
  승인표에서 계산) — 원천마다의 지점 수와 그 수를 센 때(Unix 초, 센 적이 없으면 0).
  scrape는 세지 않고 마지막 값을 읽는다. API가 뒤에서 원천 하나씩 5분 간격으로 세고, 세지 못한 원천은 마지막 수와 센 때를
  그대로 둔 채 1분 뒤 다시 센다(`location_sample.py`). 잇달아 세 번 세지 못하면 DB가 바쁜 것으로 보고 1분 쉰 뒤 남은 원천부터 잇는다. 대기질 측정소의 마지막 응답을 찾을 때 이미 끝난 수집 실행은 한 번만 읽는다.
  데이터셋 신선도 화면(`/v1/ops/datasets`)도 같은 값을 쓰고, 센 지 15분이 지난 원천은 "모름"으로 보인다.
  run이 성공해도 받은 지점이 크게 줄거나 일부만 끊긴 것을 드러낸다. `state`는 `expected`(받은 적이 있는 켜진 지점),
  `received`(제때 받은 지점. 한 응답에 관측망을 다 주는 원천은 가장 최근 회차에 있던 지점), `delayed`(상한을 넘었지만
  아직 값을 냄), `lost`(만료해 값을 내지 않음), `unsupplied`(원천 미제공)이다. 원천 미제공은 원천이 더는 주지 않거나
  결측만 주는 지점과, 다른 지점은 오는데 만료의 세 배보다 오래 받지 못한 지점이다. 결측만 주는지는 만료한
  초단기실황 격자와 대기질 측정소의 마지막 응답으로 확인한다. 격자를 지정해 물었는데 기상청이 빈 응답(`PROVIDER_NO_DATA`)을 준 것도
  원천 미제공이다. 경보는 `KorTravelWeatherLocationsShrunk`(`received`가
  `expected`의 70% 미만, `expected`가 10곳 이상일 때), `KorTravelWeatherLocationsLost`(`lost`가 있음),
  `KorTravelWeatherLocationsUnknown`(센 지 15분이 넘은 원천이 30분 이어지거나 센 때가 아예 없음)이다. 운영 콘솔의 데이터셋 화면이 같은 함수
  (`export_location_times.read_location_counts`)로 센다. 대응은
  [location-alerts.md](../runbooks/location-alerts.md)를 따른다
- `ktw_sync_last_success_age_seconds{provider,dataset}`·`ktw_sync_stall_threshold_seconds{provider,dataset}`(API,
  매 scrape) — **수집 정지**. 상태 경보는 끝난 run이 실패해야 울리므로 run이 아예 생기지 않는 정지(schedule·daemon·
  code-server 멈춤)는 보지 못하고, 48시간 뒤엔 그 pair가 상태 gauge에서 사라진다. 그래서 켜진 provider의 정규
  수집(`kortravelweather.sync_catalog.SCHEDULED_DATASETS`, 판정은 common `sync_freshness`)마다 **마지막으로 살아 있던 때** 뒤 지난 초를 낸다.
  살아 있던 때 = `success`·`partial` run의 **시작** 시각(창 없이 pair마다 `ix_weather_sync_runs_alive_started`
  맨 앞 한 행, migration 0046) 또는 의도된 건너뜀(`weather_sync_skips`, migration 0047 — credential 없는 외부
  provider·중기 지역 target 없음처럼 run 행 없이 끝나는 tick을 Dagster가 덮어쓴다; run 행이 아니라 export·상태
  조회에 보이지 않는다). partial은 수집이 돈다는 뜻이고 실패 쪽은 SyncFailed가 말한다. 시작 시각이라 긴 run
  (단기예보 최대 약 4시간)이 여유를 먹지 않는다. 살아 있던 때가 최근 7일 안에 없으면(한 번도 없었거나 오래 꺼졌다
  다시 켬) 7일 안 첫 run 시작과 API 프로세스 시작 중 이른 쪽부터 센다(provider를 켜려면 env를 바꿔 API도 다시
  띄운다). 임계는 정규 tick 최대 간격 × 3, 최소 90분 — 매시 3시간, 단기예보·외부 sweep 9시간, 지역 원천 36시간,
  중기예보 72시간, 5분 발표 관측 90분(daemon CPU 포화로 35~90분 공백이 운영 8일에 9번 있었다) — 그 표가 유일한
  정본이고 규칙에는 숫자가 없다. Dagster 시험(`test_sync_freshness_catalog.py`)이 표를 실제 schedule의 job·cron과
  맞추고, 수집도 명시 비수집도 아닌 schedule이 있으면 실패한다. `KorTravelWeatherCollectionStalled`(`age >
  on(provider,dataset) threshold`, `for: 5m`, `keep_firing_for: 15m`, 주의)가 울린다. 끈 provider와 schedule 없는
  외부 provider는 두 gauge가 없어 울리지 않는다. 상태 조회와 한 transaction·5초 한 예산(`sync_state_snapshot`,
  문장마다 남은 시간을 `statement_timeout`으로)으로 읽어, 어느 조회든 실패하면 모든 sample이 빠지고
  `SyncStateUnknown` 하나가 잡는다. 첫 run 조회는 살아 있던 때가 창 밖인 pair가 있을 때만 돈다. 1년치 합성
  17만 행에서 snapshot 전체 5~8ms(살아 있는 run 조회 실행 0.2ms, index-only). 구분하지 못하는 것: 운영자가
  Dagster UI에서 schedule만 멈춘 것(정지로 울린다 — 맞는 신호다), run이 하나도 없는 채 API가 임계보다 자주
  재시작되는 것.
- `ktw_sync_skipped{provider,dataset,reason}`(API, 같은 snapshot) — 켜진 정규 수집의 **마지막 생존 신호가 의도된
  건너뜀**이면 1(`reason`은 `credential_missing`·`mid_targets_missing`, 모르는 값은 `other`), 아니면 0
  (`reason="none"`). 수집 정지 경보는 건너뜀을 살아 있음으로 세므로, 운영 key를 잃어 run 없이 건너뛰는 상태는
  이것만 말한다. 건너뜀 뒤 어떤 run이든 시작하면(틀린 key로 실패만 이어져도) 0이다 — 그 실패는 SyncFailed가
  말하고, "credential 없음"이라고 잘못 말하지 않는다. `KorTravelWeatherCredentialMissing`(주의)은
  `credential_missing`이 지금 1이고, 24~25시간 전 1시간 안에 1이 있었고(그 무렵 scrape 공백에 흔들리지 않게 점이
  아니라 창), 그 사이 다른 reason(살아 있는 run)이 한 번도 없었을 때 울린다. `for: 24h`를 쓰지 않는 이유:
  Prometheus는 `for` 상태를 `ALERTS_FOR_STATE`로 되살리지만 1시간(outage tolerance)보다 긴 중단이나 규칙 변경(사본
  갱신)에서는 처음부터 다시 센다. 창은 TSDB sample로 계산해 배포·재시작 직후 바로 평가된다. key를 돌려놓아 살아 있는 run이 생기면 곧 풀린다. 중기 target 없음은 설정이라
  울리지 않는다. 끈 provider는 series가 없다. compose 기본값처럼 key 없이 켠 배포에서는 그 provider를
  `KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS`에서 빼야 조용해진다(의도된 동작).
- `ktw_provider_schema_drift_total{provider,dataset}` — 원천 응답 형식 변경(선언 필드가 응답의 모든 행에서
  키째 사라짐, 응답 단위 변경)을 볼 때마다 1 증가한다. 격리된 한 위치·격자, run 실패, warn 모드 게시를 가리지
  않고 센다. 요청은 성공했는데 weather 쪽 검사(KMA 중기·특보)에서 걸린 것도 여기 센다. 경보
  `KorTravelWeatherProviderSchemaDrift`는 `for:` 없이 30분 창에 한 번이라도 늘면 울린다. 규칙과 비상 끄개
  (`KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE`)는 [provider-contract.md](provider-contract.md)
- `ktw_sync_runs_{started,finished,active}`
- `ktw_sync_{requests,source_records,values}_total`
- `ktw_sync_stale_recovered_total`
- `ktw_sync_recovery_stalled` — `weather_sync_recovery` sensor가 정체 경보를 낸 뒤 1, 다음 성공 tick에서 0(code-server만 의미 있다; API도 0을 내보낸다). sensor는 common `reconciliation_sensor`의 정체 시계(sensor cursor의 `stall:` JSON)를 쓴다. 회수 콜백이 실패하거나(DB 장애, tick 예산 40초 초과 `DeadlineExceeded`) 두 회수 뒤에도 heartbeat가 lease(3시간)보다 오래된 running 행이 남으면(`SyncRunsStuck` — orchestrator가 아직 끝나지 않았다고 답하는, 프로세스가 살아 멈춘 worker. `deploy/dagster.yaml`의 18시간 정체) 첫 실패 뒤 15분에 Dagster sensor 로그에 `weather_sync_recovery.stalled key=… stalled_seconds=… last_failure=<예외 형식명[:SQLSTATE]> …` 오류를 남기고 이 gauge를 1로 둔다. 이후 1시간마다 로그를 다시 남긴다. `KorTravelWeatherSyncRecoveryStalled`는 dagster job의 이 값이 0보다 크면 바로 울린다(15분은 이미 sensor 안에 있다). code-server가 재시작되면 gauge는 0으로 시작하지만, 콜백이 첫머리에서 cursor의 정체 시계를 읽어 이미 경보한 정체이면 다음 tick(1분 안)에 1로 되살린다. 0은 콜백이 예산 안에서 성공했을 때만 쓴다 — 예산을 넘겨 끊긴 thread가 늦게 성공해도 내리지 않는다. lease 회수가 예산을 다 써 순회를 시작하지 못한 tick은 `SyncRecoveryStarved`로 같은 시계에 들어간다. tick 예산 40초는 sensor gRPC timeout(`DAGSTER_SENSOR_GRPC_TIMEOUT_SECONDS`, 운영 60초) 안이다. keyset 위치는 common runbook §19와 달리 DB가 아니라 code-server 메모리에 둔다(잃어도 처음부터 다시 돌 뿐이다). 18시간 정체와 같은 상황에서는 heartbeat가 멈춘 지 약 3시간 15분 뒤 울린다. 동작은 `tests/test_sync_worker_recovery.py`(실제 DB·sensor)와 `tests/prometheus/alerts_test.yml`이 고정한다
- `ktw_alert_rows_reconciled_total{outcome}` — 지역별 특보 발표 관측(`kma_regional_alert_events`)이 한 응답 안에서 정리한 원천 행. `merged`는 모든 원천 필드가 같은 반복 행(하나만 게시), `quarantined`는 같은 event_id에 내용이 다른 행(어느 쪽도 게시하지 않고 원천 기록 payload의 `quarantined`에 남김). 격리 행이 `max(10, 행 수 × 5%)`를 넘으면 run이 `ALERT_QUARANTINE_LIMIT`로 실패하고 아무것도 게시하지 않는다. 운영 관측(2026-11-18..24)의 격리는 당진(L1031200)이 원천에 지역명 두 개(당진시·당진군)로 같은 관측을 두 행씩 내는 경우뿐이었다. 성공 run의 metadata에도 `duplicates_merged`·`quarantined_events`·`quarantined_rows`·`quarantined_area_codes`·`collection_warning=ALERT_ROWS_QUARANTINED`가 남는다
- `ktw_alert_collection_failure_streak`, `ktw_alert_collection_breaker_open` — 특보 발표 관측 5분 schedule의 연속 실패 차단기(code-server만 의미 있다). schedule 평가마다 `weather_sync_runs`의 최근 30행에서 같은 오류 코드의 연속 실패 수를 세어 앞의 gauge에 쓴다. 조회는 code-server 프로세스에서 DSN마다 재사용하는 연결 pool로 하고(`create_schema` 없음), lock·statement 대기 3초·평가 대기 15초를 넘으면 tick 로그 `ALERT_BREAKER_STATE_UNAVAILABLE`을 남기고 실행을 막지 않는다(gauge는 직전 값 그대로). 3회 이상이면 뒤의 gauge가 1이고, 다음 실행까지 간격을 10·20·40분, 최대 60분으로 늘리며 건너뛴 tick은 Dagster tick 로그 `ALERT_BREAKER_OPEN error=… streak=… retry_after=…`로 남는다. 늘린 간격마다 한 번은 실행해(probe) 회복하면 바로 5분 주기로 돌아온다. 이전 실행이 대기·진행 중이면 차단기를 보기 전에 tick을 합친다(common `coalescing_schedule`). `KorTravelWeatherAlertCollectionBreakerOpen`은 dagster job의 차단 상태가 30분 이어지면(같은 오류 5회 이상) 울린다. 동작은 `packages/kor-travel-weather-dagster/tests/test_alert_schedule.py`와 `tests/prometheus/alerts_test.yml`이 고정한다
- `ktw_sync_locations_skipped_total{provider,dataset}` — lock 경합으로 다음 run에 맡긴 location 수(현재 KMA 특보)
- `ktw_sync_values_skipped_total{provider,dataset,reason}` — KMA 응답에서 버린 값 수. `reason=missing`은 Missing 센티널(|v| ≥ 900), `invalid`는 범위 밖/NaN. invalid가 하나라도 있거나, missing이 16건 이상이면서 시도한 값의 10%를 넘으면 run이 `partial`(KorTravelWeatherSyncFailed), 모든 값이 버려지면 `failed`. prod 규모(초단기실황 run당 약 1,368값)에서는 10% 비율이 먼저 걸린다: 약 137건, 즉 꺼진 측정소 대략 17~34곳(측정소마다 잃는 category 수에 따라)부터 paging한다. 16건 하한은 작은 run에서 측정소 하나의 결측이 paging하지 않게만 한다. 빈 값(공백)도 missing으로 센다. 그 아래 구간은 지표 자체의 규칙이 맡는다. 두 규칙 모두 `increase()`가 아니라 **현재 값 − 창 이전 값**을 본다: Dagster 합계는 worker별 mmap 파일을 합친 것이라, 파일 하나가 한 scrape 동안 빠지거나(살아 있는 worker가 쓰는 중 깨져 보임) 지워지면(죽은 worker의 깨진 파일) 합계가 줄고, `increase()`는 그것을 counter reset으로 읽어 counter 전체를 증가로 센다. 단순 차이는 감소로 읽고 조용하다. KMA worker는 import 때 `{python-kma-api} × {초단기실황, 초단기예보, 단기예보} × {missing, invalid, other}` child를 0으로 만든다(`initialize_sync_values_skipped`, multiprocess에서도 0 series가 나간다) — 그래서 첫 skip도 뺄 값이 있다. 양쪽 모두 10분 `max_over_time`으로 다듬어서, 지금이든 창 이전이든 scrape 하나가 stale이거나 한 scrape 동안 합계가 줄어도 결과가 바뀌지 않는다 — 울리던 alert가 풀리거나 `for`가 다시 시작되지 않는다. 10분보다 긴 공백이면 규칙은 아무것도 내지 않는다(오경보 대신 침묵). `KorTravelWeatherValuesMissingHigh`는 dataset별 3시간 30분 missing 증가가 60을 넘으면 pending이 되고 1시간 뒤 울린다(`for: 1h`는 지연일 뿐이다 — run 하나가 창에 3시간 30분 머문다). 임계값은 **초단기실황 기준**이다: 창에는 hourly run이 3~4개 들어가고, 꺼진 측정소 하나는 run당 7건이라 21~28건, 둘이면 42~56건으로 조용하며 셋(63~84건)부터 울린다. 리뷰가 지적한 15곳 결측(run당 105건, 10% 미만이라 run은 `success`)은 첫 run 1시간 뒤 울린다. 예보 dataset도 같은 규칙을 쓰는데, run당 값이 훨씬 많아 60은 작은 비율이고 예보 한 열이 비었다는 뜻이다. 창을 정확히 3시간으로 두면 run 끝나는 시각이 들쭉날쭉할 때(네 run이 3시간을 넘게 걸칠 때) 몇 분씩 run 둘만 보여 `for`가 초기화된다. 3시간 30분은 30분까지 버틴다. `KorTravelWeatherValuesInvalid`는 지난 1시간에 missing이 아닌 사유(`invalid`·`other`)가 하나라도 늘면 바로 울린다 — run도 `partial`이 되므로 dataset 이름을 붙여 주는 역할이다. 차이 방식의 대가는 모두 한 창(invalid 1시간, missing 3시간 30분) 동안이다. (1) **Dagster 컨테이너가 재시작되면** multiprocess tmpfs가 비어 counter가 0부터 다시 시작한다: 차이가 음수가 되어 skip을 보지 못한다. (2) 합계가 D만큼 **영구히** 줄면(죽은 worker의 깨진 파일 삭제) 그 뒤 D까지의 증가가 가려진다. (3) scrape 대상이나 `instance`·`job` label이 바뀌면 새 series에는 창 이전 값이 없어 두 규칙이 모두 침묵한다. 동작은 `tests/prometheus/alerts_test.yml`(CI `promtool test rules`)이 고정한다
- `ktw_sync_runs_overlap_skipped_total{provider,dataset}` — 같은 provider/dataset의 살아 있는 run(heartbeat가 3시간 lease 안)이 있어서 SUCCESS(skip)로 끝낸 시작 수. 실패가 아니며 `ktw_sync_runs_finished_total`에도 들어가지 않는다. 꾸준히 늘면 run이 자기 스케줄 간격보다 오래 걸린다는 뜻이다. lease가 만료된 앞 run과 겹치면 지금처럼 실패한다
- `ktw_forward_partition_days`, `ktw_oldest_partition_age_days` — API `/metrics` scrape 때 카탈로그에서 읽는다(API만 내보낸다). 앞의 것은 오늘 이후 날짜 파티션 일수(`KorTravelWeatherForwardPartitionsLow`, 3일 이하), 뒤의 것은 가장 오래된 날짜 파티션의 첫날부터 오늘까지 일수로 보존 정리의 정체 신호다(야간 정리 직후 `RETENTION_DAYS`, 다음 정리 직전 +1). `KorTravelWeatherRetentionStale`은 9(운영 7일 + 2, 2026-10-13부터; 이전 16일 + 2 = 18) 초과가 30분 이어지면 울린다 — 정리가 이틀 연속 하루도 지우지 못했다는 뜻이다. API는 `RETENTION_DAYS`를 갖지 않으므로 임계값은 규칙에 있고 `tests/test_metrics.py`가 고정한다. 카탈로그 읽기가 실패하면 둘 다 빠지고 `KorTravelWeatherForwardPartitionsUnknown`이 울린다
- `ktw_export_artifact_gc_deleted_files_total`, `ktw_export_artifact_gc_deleted_bytes_total`,
  `ktw_export_artifact_gc_reclaimable_bytes` — 매시 :52 `weather_export_maintenance_job`이
  참조 없는 export artifact를 정리한 결과(code-server의 multiprocess 지표; 2026-11-24 전에는
  `weather_export_publisher` sensor가 10분마다 돌았다). job은 code-server가 띄우는 run worker
  process에서 돌고 run이 끝나면 그 process도 끝난다. 그래서 reclaimable gauge는 live 모드가
  아니라 `mostrecent`이고 run 합계로 run마다 한 번만 기록한다 — 다음 run까지(또는 code-server
  컨테이너가 다시 시작해 multiprocess tmpfs가 빌 때까지) 마지막 run의 값이 scrape에 남는다.
  job은 publisher sensor가 RUNNING이고 export가 켜진 곳에서만 run을 만들며, 일괄
  퇴역(CONFIRMED_TERMINAL·SUPERSEDED)도 같은 run이 한다. 퇴역과 GC는 서로 독립이라 한쪽이
  실패해도 다른 쪽은 돌고, 하나라도 실패하면 run이 실패로 끝난다(실패 사유는 단계와 분류만,
  다른 단계의 진행은 실패 metadata에 남는다). 퇴역 후보 문장은 그 transaction 안에서만 merge
  join을 끈다 — planner가 pending을 크게 어림해 generation 색인 전체를 읽는 Merge Anti Join을
  고르면 첫 문장이 30초 상한을 넘겨 `retire_rounds: 0`으로 실패했다(2026-11-28~30 odroid 6회).
  GC는 참조 판정을 공유 guard에서 먼저 하고 지울
  대상이 있는 batch만 배타 guard 안에서 다시 판정해 지운다. 배타 guard를 잡은 호출 뒤에는 그
  호출 시간 이상 쉬어 배타 점유가 GC 시간의 절반을 넘지 않는다. publisher sensor는 승격·일별
  집계만 하고(fresh 승격은 매 tick, sweep·일별 집계는 5분마다 — 실패했거나 일이 남았으면 다음
  tick에 바로 다시 돈다; tick 메시지의 `idle=`이 쉰 단계다. 밀리면 현재 날씨와 대기질을 예보보다 먼저 게시하되, 예보도 기다리고 있으면 네 건에 한 건은 예보를 게시한다(`FreshTurns`). 특보는 수집할 때 바로 공개하므로 이 줄에 서지 않는다), 단계 실패가 3 tick 연속이거나 DB 장애로 후보 처리가 멈추면 tick이 실패로
  끝난다(한 번의 일시 문장 초과는 skip 사유에 분류만 남긴다). 실패 tick의 cursor는 Dagster가
  저장하지 않으므로 sweep 위치는 sensor process 메모리에서 다음 tick이 잇는다. 현재 head·승인 inventory·
  공개 전 receipt·승격 pin·유효하거나 최근인 frozen snapshot·일별 집계가 아직 읽지 않은 세대·
  보존 창(`KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_RETENTION_HOURS`, 기본 24) 안의 세대는
  지우지 않는다. 활성 publisher의 기본 `KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_GC=delete`는
  기존 배타 guard 안에서 후보 digest의 참조와 mtime을 확인한 뒤 실제 파일을 지운다.
  명시 `dry_run`은 세기만 하고 `off`는 GC를 실행하지 않는다. 알 수 없는 설정은 계속
  `dry_run`으로 보정한다. 기존 운영에 명시된 `dry_run`은 코드 배포만으로 바뀌지 않는다.
  참조 조회는 후보 묶음별 EXISTS로 끝내며 전체 live set을 먼저 읽지 않는다. 정리 job의 묶음은
  64개이고 판정 문장 상한은 3초다. 판정 비용은 digest마다의 random read라 묶음 크기에
  비례한다(2026-11-25 odroid: 256개 묶음이 평균 0.93초·완료 최대 3.56초, cold 첫 묶음 1.67초에
  디스크 read 2,199 block — checkpoint IO와 겹친 4 run이 첫 판정에서 `gc:statement_timeout`으로
  실패했다). 문장 상한(57014)에 걸린 묶음은 소비하지 않고 그 묶음의 절반(최소 8개)으로 같은
  후보를 다시 판정하며, run metadata·log의 `gc_statement_timeouts`에 센다. 8개 묶음까지 상한에
  걸리면 run은 `gc:statement_timeout`으로 실패한다 — 0이 아닌 `gc_statement_timeouts`가 이어지면
  DB IO 포화를 먼저 본다. code-server는
  한 run 안에서 2,000행 page를 차례로 읽는다(run 사이에는 아무것도 보관하지 않는다). 새 파일·live 파일·
  알 수 없는 이름도 목록 예산에 포함하며, DB 실패/취소 후에는 같은 미처리 후보를 재확인한다.
  재시작하면 처음부터 돌아도 안전하다. 전환은 기존 정상 release 절차로 배포와 함께 조정한다.
  reclaimable은 **마지막 정리 run**(300초 예산 안의 제한된 패스)이 찾은 대상 중 아직
  저장소에 남은 byte이며, 볼륨 전체 회수량이 아니다. `weather_export_maintenance_job` run
  metadata·log의 `gc_deleted`, `gc_eligible_bytes`, `gc_complete`, `gc_visited`, `gc_pending`,
  `gc_errors`, `gc_statement_timeouts`와 실제 deleted byte counter를 함께 본다. snapshot handle은
  약 15~16분 후 만료되고 만료 후 6시간을 넘으면 DB 행과 ref만 정리한다. 그 삭제가 파일
  unlink를 대신하지 않으며, 실제 파일 정리는 위 보존·참조 검사에 따른다.
- `ktw_metrics_errors_total{operation}`
- `ktw_metrics_server_up`
- `ktw_metrics_server_bind_failures_total`

라벨에는 location id, run/source key, 좌표, URL, credential이 들어가지 않는다. provider와
dataset은 현재 catalog allow-list 밖의 값이 `other`로 축약된다. `/metrics` 자체 요청은
HTTP request counter에서 제외해 scrape 주기가 트래픽을 오염시키지 않도록 한다.

## 규칙 변경 배포 (n150)

운영 weather Prometheus는 Manager compose의 `kor-travel-weather-prometheus`(host network
`:14104`)이고, Manager #452 이후 weather 체크아웃(`/home/digitie/kor-travel-weather`)의
`deploy/prometheus` 디렉터리를 `/etc/prometheus/weather-rules`로 읽기 전용 bind한다.
(odroid 이전 뒤에는 같은 경로·같은 절차를 **odroid에서** 한다 — 체크아웃과 Prometheus가 같은
호스트에 있다는 전제만 바뀌지 않으면 된다. 아래 "odroid 이전 뒤 관측" 참조.)
Prometheus는 규칙을 기동·reload 때만 읽으므로 `alerts.yml`만 바뀐 머지는 **체크아웃 갱신 +
SIGHUP**이면 된다. Manager의 weather `ensure`는 init step `weather-prometheus-rules-reload`로
SIGHUP을 자동으로 보낸다. `--web.enable-lifecycle`은 꺼져 있어 `/-/reload`는 없다.

주의할 것:

- 같은 체크아웃이 Manager의 weather 이미지 **build context**이고 `deploy/dagster.yaml`의 bind
  source다. 체크아웃을 앞으로 옮기면 다음 Manager rebuild/ensure가 그 코드로 이미지를 만든다.
  규칙만 반영하려는 것이어도 `origin/main`에 함께 들어온 다른 커밋이 무엇인지 먼저 본다.
- Python 코드도 바뀐 머지(예: skip counter를 0으로 만드는 `kma_weather` import)는 SIGHUP만으로는
  반영되지 않는다. Manager로 weather를 배포(`ensure`, code-server 재빌드)해야 하고, 그 init
  step이 SIGHUP까지 보낸다.

```bash
# PR이 main에 머지된 뒤, n150에서. 체크아웃이 main 위에 있는지부터 본다.
cd /home/digitie/kor-travel-weather
git status -sb | head -1          # "## main...origin/main", 변경 없음이어야 한다
git switch main                   # 다른 브랜치·detached면 main으로
git fetch origin
git log --oneline HEAD..origin/main   # 함께 들어올 커밋(빌드 context도 같이 움직인다)
git merge --ff-only origin/main
# 컨테이너가 보는 파일이 체크아웃과 같은지
md5sum deploy/prometheus/alerts.yml
docker exec kor-travel-weather-prometheus md5sum /etc/prometheus/weather-rules/alerts.yml
docker kill --signal=SIGHUP kor-travel-weather-prometheus
# reload 성공(reloadConfigSuccess=true, lastConfigTime 갱신)과 새 규칙 확인
curl -fsS http://127.0.0.1:14104/api/v1/status/runtimeinfo \
  | jq '.data | {reloadConfigSuccess, lastConfigTime}'
curl -fsS http://127.0.0.1:14104/api/v1/rules \
  | jq -r '.data.groups[].rules[].name'
```

규칙 파일이 깨졌으면 Prometheus는 옛 규칙을 지키고 `reloadConfigSuccess=false`를 낸다
(로그: `docker logs kor-travel-weather-prometheus`). CI의 `promtool check rules`·`test rules`가
머지 전에 이것을 막는다. 되돌리기는 체크아웃을 이전 커밋으로 돌리고 같은 SIGHUP이다.
firing alert는 아직 어디에도 전달되지 않는다(위 `alerting:` 참고). 확인은
`curl -fsS http://127.0.0.1:14104/api/v1/alerts`로 한다.

## odroid 이전 뒤 관측 — 중앙 scrape + federate(계획, Manager ADR-58 proposed, 미구현)

weather 스택이 odroid(`192.168.1.13`)로 옮겨가면(`deploy/n150.md` "계획: odroid 호스트")
관측은 Manager ADR-58 결정 11(관측 (b)) — **Prometheus·Grafana는 n150 하나**, odroid에는
exporter만 — 를 따른다. weather 자신의 Prometheus `14104`는 그 예외로 **1단계에서 odroid에
그대로 남고**, n150의 Manager Prometheus(`12102`)가 거기서 federate한다. Manager ADR-58 본문의 소제목은
컨텍스트 / 결정(1~13) / 근거 / 결과(긍정·부정) / 관계 / 바뀌는 테스트 / 열린 결정(설계 §14 번호)이고
운영 절차는 Manager `docs/prod-deployment.md` §9다 — 아래 인용은 "결정 N"·"§14-N"을 쓴다. 두 호스트
Prometheus가 LAN에서 서로 닿는 전제는 bind가 loopback이 아니라는 것이다 — Manager compose의
weather Prometheus는 `--web.listen-address=:14104`(`docker-compose.yml:3189`, 전 인터페이스),
code-server metrics `14103`은 `0.0.0.0` 기본(`src/kortravelweather/metrics.py:746`); `deploy/n150.md`
머리의 "loopback에만"은 standalone compose 기준이다. LAN 경계는 odroid 호스트 방화벽이다.

- 1단계(플립 PR과 함께, Manager T-MGR-04/06): n150 `config/prometheus/prometheus.yml`에
  `weather-federate` job — `192.168.1.13:14104/federate`에서 `{__name__=~"ktw_.*"}`와
  `{__name__="ALERTS"}`를 가져온다. **match 값 주의**: 이 서비스의 지표 네임스페이스는 `ktw_`이고
  `kor_travel_weather_`·`weather_*`는 emit하지 않는다(위 "지표 계약"; 규칙 파일
  `deploy/prometheus/alerts.yml`의 `ktw_forward_partition_days` 등). Manager ADR-58 결정 11·
  `docs/tasks.md` T-MGR-04·`docs/prod-deployment.md` §9.5 본문과 설계 §10.2에 적힌 `weather_*`는
  설계 단계의 오기이며 그대로 구현하면 `/federate`가 빈 집합을 돌려준다(`up`은 1인데 weather
  series 0 — 조용한 실패). 구현 값은 `ktw_.*`이고 이 저장소 지표 계약이 정본이다; T-MGR-04
  구현 시 Manager 쪽 세 곳을 정정하고 수용 기준에
  `count({__name__=~"ktw_.*",host="odroid"}) > 0`을 둔다. 더해 `weather-code-server` job이
  `192.168.1.13:14103`을 **직접** scrape한다(무인증, 방화벽으로 n150만). weather API
  `14101`/`metrics`는 1단계에서 n150이 직접 scrape하지 **않는다** — bearer token
  (`KOR_TRAVEL_WEATHER_METRICS_TOKEN`)을 두 호스트 Prometheus에 중복 주입하지 않기 위해서다
  (odroid `14104`가 지금처럼 secret 파일로 읽고, n150은 그 결과를 federate로 받는다). 타깃은
  Manager registry에서 계산한 **커밋된 파생물**이고 결박 테스트가 지킨다(Manager ADR-58 결정 5·Manager
  `docs/bindings.md` B-8).
- 왜 `14104`를 바로 퇴역시키지 않는가: 이 저장소의 `deploy/prometheus/alerts.yml`(규칙 10개)은
  Manager compose가 weather **체크아웃 디렉터리**를 bind해 읽는다(Manager
  `config/docker-targets.yml:969-971`, 위 "규칙 변경 배포"). 체크아웃·규칙·SIGHUP 경로가 전부
  호스트 로컬이라 odroid로 옮겨도 그대로 성립하고, n150에서 체크아웃을 지우는 해체(Manager
  `docs/prod-deployment.md` §9.6) 뒤에는 n150에 규칙 정본이 없다. 2단계 퇴역(시점은 소유자 결정,
  Manager ADR-58 열린 결정 §14-11)에서 token·규칙 자리를 n150 Prometheus로 옮긴 뒤에만 `14104`를 내린다.
- **federate는 샘플 타임스탬프에 의존한다.** `/federate` 응답은 odroid Prometheus가 scrape한
  시각을 달고 오므로 odroid 시계가 틀리면 n150 Prometheus가 out-of-bounds로 **조용히 버린다**
  (`up`은 1인데 `ktw_*`가 비는 모양). 직접 scrape(`14103`)는 n150 시각을 쓰므로 영향이 없다.
  그래서 n150 쪽 시계 rule이 먼저 설명한다: `node_timex_sync_status{host="odroid"} == 0` 또는
  `abs(node_time_seconds - timestamp(node_time_seconds)) > 5`. node_exporter는 두 호스트 모두 아직
  없고 추가 예정이다(포트는 Manager `docs/ports.md` 절차, 후보 `12106`); timesyncd 부팅 순서
  영속화(Manager `docs/prod-deployment.md` §9.1 1단계 ⓪~④ — drop-in, 2026-10-13 현재 미완)
  전까지 이 rule의 첫 상태는 firing이 정상이다. odroid 시계가 weather 자체에 미치는 영향(파티션
  바닥·forward window)은 `deploy/n150.md` "시계" 절.
- Alertmanager는 여전히 없다. 이 저장소 규칙의 firing은 federate된 `ALERTS` series로 n150
  Grafana에서 보이지만 **전달되지 않는다**(문서 첫 절의 `alerting:` 단락과 같은 상태). 최소
  신호는 n150 Prometheus의 `count(up{host="odroid"}) == N ∧ 전부 1` — `up{host="odroid"}`가 전부
  0이면 odroid 다운뿐 아니라 DHCP 임대 변경(주소 이동)도 의심한다. odroid Prometheus에도
  `--web.enable-lifecycle`은 없다(변경 없음).
- 이 저장소에서 바뀌는 것: 없음. `deploy/prometheus/prometheus.yml`(standalone, compose DNS 타깃)과
  `alerts.yml`은 그대로이고, Manager의 `config/kor-travel-weather/prometheus.yml` override도
  `127.0.0.1` 타깃이라 호스트와 무관하다.

## API가 느리거나 멈췄을 때

Prometheus의 `scrape_duration_seconds`만으로 API 멈춤을 판정하지 않는다. scrape하는 서버가 느리거나 두
서버 사이 연결이 끊겨도 값이 커진다. 같은 시각 다른 대상의 scrape와 scrape하는 서버의
`node_pressure_io_waiting_seconds_total`을 먼저 본다(2026-12-19~22의 3초 넘는 표본 12개 중 7개가 그런
경우였다).

API 로그에는 두 가지 WARNING이 남는다.

- `event_loop_stall start= lag_ms= gc_ms= cpu_ms= major_faults= inflight=` — 이벤트 루프가 1초 넘게 멈췄다.
  `major_faults`가 수천 이상이면 swap에서 되읽느라, `gc_ms`가 `lag_ms`와 비슷하면 전체 가비지 수집
  때문에, `cpu_ms`만 크면 계산 때문에 멈췄다. 셋 다 작으면 CPU를 받지 못했거나 서버 전체가 느렸다.
- `slow_request route= duration_ms= sql_ms= cpu_ms= loop_cpu_ms= pool_ms= … queue_ms=` — 1초(export는
  10초)를 넘긴 요청. 경로는 등록된 틀만 적고 쿼리 값·경로 값·본문은 남기지 않는다. `pool_ms`는 DB
  연결을 기다린 시간이다. `queue_ms`는 요청 앞의 대기이고 아래 경로에만 있다. 없으면 0이 아니라 재지
  않은 것이다. 기록은 common `kortravelcommon.web.timing`이 만든다.
  - `/v1/weather/markers`: 동시 처리 자리만(worker thread 대기는 빠진다)
  - `/v1/service/weather/*`와 export 본문: 동시 처리 자리와 worker thread

전체 가비지 수집이 읽는 객체를 줄이려고 API는 기동 때 만든 객체를 수집 대상에서 뺀다
(`gc.freeze`, `kortravelweather_api.runtime_memory`). 그러면 전체 수집이 잦아지므로 주기도 늘린다.

이 효과는 `/v1/service/exports/*` 호출이 없다는 전제에 기댄다. 누가 다시 부르면 API 메모리가 460MB 안팎까지
늘고, 그 메모리가 swap으로 밀리면 멈춤이 되살아난다(2026-12-23 측정 5.6초). 퇴역 검토는 할 일
`W-EXPORT-RETIRE-20261223`이다.

swap 되읽기로 멈춘 것인지는 아래로 판정한다. 24시간에 한 번 보고 72시간까지 이어서 본다.

| 항목 | 정상 |
|---|---|
| `ktw_full_gc_seconds`가 1초를 넘은 수집 | 0번 |
| `gc_ms`가 `lag_ms`의 절반을 넘는 `event_loop_stall` | 0번 |
| `major_faults`가 3,000 이상인 `event_loop_stall` | 0번 |
| API 컨테이너의 major fault | 하루 3만 번 이하 |
| API 프로세스의 `VmSwap`과 `VmRSS` | 계속 늘지 않는다 |

3초를 넘긴 scrape는 같은 시각에 `event_loop_stall`이 있을 때만 API 때문으로 센다.

24~72시간 관찰에서 멈춤이 남거나 export를 다시 쓰게 되면, 소유자 승인을 받아 API 컨테이너에
`mem_limit: 768m`과 `memswap_limit: 769m`을 건다. 두 값이 같으면 swap이 꺼지지 않는다(Manager
`docs/memswap-systemd.md`).

```bash
# 최근 24시간의 멈춤. 값(요청 내용)은 없고 시간과 횟수만 있다.
docker logs -t --since 24h kor-travel-weather-api-latest 2>&1 | grep event_loop_stall
# 프로세스의 실제 크기. 컨테이너 지표의 rss와 swap은 겹쳐 세므로 더하지 않는다.
grep -E 'VmRSS|VmSwap' "/proc/$(docker inspect -f '{{.State.Pid}}' kor-travel-weather-api-latest)/status"
```

```promql
# 프로세스가 뜬 뒤 1초를 넘은 전체 수집 수. 이 지표는 첫 수집 때 생겨 increase()로는 그 한 번이 빠진다.
# le는 "1"이 아니라 "1.0"이어야 찾는다.
sum(ktw_full_gc_seconds_count) - sum(ktw_full_gc_seconds_bucket{le="1.0"})
# API 컨테이너의 major fault
sum(increase(container_memory_failures_total{name="kor-travel-weather-api-latest",failure_type="pgmajfault",scope="container"}[24h]))
```

## 운영 확인

```bash
# local compose (token is read from the secret environment, never printed)
curl -fsS -H "Authorization: Bearer $KOR_TRAVEL_WEATHER_METRICS_TOKEN" \
  http://127.0.0.1:14101/metrics
curl -fsS http://127.0.0.1:14104/-/ready
docker compose ps prometheus
```

배포 후 `/version`의 commit과 Prometheus API의 target health를
확인한다. 로그만으로 scrape 성공을 판단하지 말고 다음처럼 `health=up` 및
`lastError`가 빈 값인지 확인한다.

```bash
curl -fsS http://127.0.0.1:14104/api/v1/targets \
  | jq '[.data.activeTargets[] | {job,health,lastError}]'
```

`up` 이후 `ktw_sync_runs_started_total`과
`ktw_provider_requests_total`의 증가를 확인하고, scrape 실패 시
API health와 weather ingest 자체가 계속 동작하는지 별도로 점검한다. Prometheus
container를 되돌릴 때는 API/Dagster를 중단하지 않고 `docker compose stop prometheus`
후 원인을 조사할 수 있다.

## pg_stat_statements로 FK(RI) 검사 세기 — PG 18 함정

PG 18의 query jumbling은 relation을 OID가 아니라 **이름(별칭)**으로 섞는다. PostgreSQL이 만드는 FK 검사 문장은
모두 별칭 `x`를 쓴다(`SELECT 1 FROM ONLY "public"."<부모>" x WHERE "<열>" = $1 FOR KEY SHARE OF x`). 그래서 부모 표가
달라도 **참조 열의 attnum·타입·열 개수가 같은 FK 검사는 한 queryid로 합쳐지고**, 표시 문장은 처음 등록된 부모 표 이름이다.
odroid weather DB에서 `weather_export_attempts`로 표시되는 RI 행(2026-12-04 기준 누적 1.9억 회)은 varchar 1열·attnum 1을
참조하는 FK 전부 — `weather_values_*`→`weather_locations`·`weather_source_records`(행마다 2회), `weather_current_values`→
`weather_locations`, `weather_sync_run_sources`, `weather_export_snapshot_refs`, export 수령 표 4개 등 — 의 합이다.
export 표만의 검사 수는 자식 `n_tup_ins` 합과 1:1이다(로컬·운영 모두). 예: 2026-12-12 02:40~04:04 창의 959,131회 중
`weather_values` 397,551행 × 2 + `weather_current_values` 신규 100,917 + 수령 표 4개 8,987 + run source 2,946 × 2 + 대표 위치
816 = 약 91만이고, `weather_export_attempts`를 실제로 가리키는 검사는 8,987회(삽입당 1회)뿐이다. 로컬 단기예보 게시
300격자 × 3발표도 같은 비율이다(표시 313만 회 중 export 수령 표 3,720회).

- 표 하나의 RI 비용을 보려면 pg_stat_statements 대신 자식 표 `pg_stat_user_tables.n_tup_ins`(+FK 열을 바꾸는 UPDATE)를
  FK별로 더해 같은 창의 RI `calls` 증가와 맞춘다. 창은 수 분 이상 — `n_tup_*`는 트랜잭션이 끝나야 반영된다.
- 같은 모양의 composite 검사(`weather_export_chunks`로 표시되는 2열 검사)도 같은 규칙으로 합쳐질 수 있다.
