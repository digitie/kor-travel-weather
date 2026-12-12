## 2026-12-12 — 단기예보 승인 만료로 export에서 빠진 위치(W9): 격자 하나의 실패가 run 전체 공개를 버림

- 증상(odroid 읽기 전용, 2026-12-12 12시Z): 단기예보 승인(`weather_export_approved_locations`)이 24시간 만료를 넘긴
  위치 288곳·220격자(그중 12-02~12-09 수집분 79곳). current pointer의 단기예보 TMP는 1,453곳 중 1,452곳이 12-12
  수집이라 **수집·순환은 정상**이다 — 6일 동안 stale 격자마다 10~12번 방문했다. 빠진 곳은 export 승격이다.
- 원인 1(이번 수정): 그 격자들의 6일 attempt 2,431건 = 공개 733, `CONFIRMED_TERMINAL` 841, `SUPERSEDED` 850,
  `NOT_INGESTED` 7. 단기예보 7일 50 run 중 10개가 native `partial`이었고 모두 `KMA_GRID_DEFERRED` 한두 격자
  (`PROVIDER_NO_DATA` 7, `PROVIDER_SERVER` 2, `PROVIDER_PARSE` 1)였다. native partial은 publisher의 실패 집합
  (`_FAILED_NATIVE`)이라 그 run의 attempt 300개가 모두 퇴역한다. NO_DATA 7번 중 7번이 같은 격자 (59,125)
  (`krforest-dust-0051`)다 — 12-04 이후 그 격자 방문 14번 중 10번이 빈 응답이었고, 로컬에서 같은 키로 11번 물으면
  2번 NO_DATA다(KMA 쪽 간헐 장애). 순환 구간은 `start = slot × take mod N`이고 N ≈ 4 × take라 4 slot(12시간)마다
  같은 구간이 되풀이되어 (59,125)의 구간 이웃 약 300격자가 매번 함께 버려졌다.
- 원인 2(이미 해소): 12-08~12-11 run의 attempt 대부분이 공개되기 전에 다음 방문에 `SUPERSEDED`됐다(run당 공개
  40~287/300). W4·W7(0056 fresh 후보 run별 순회, 0057)이 배포된 12-12 run은 300/300 공개다.
- 원인 3(작음): 단기예보 slot 경계가 UTC 00·03·…시라 보충 tick(+1·+2시간)이 다음 정규 tick과 같은 slot이 되었다
  (12-12 03:17Z 보충·05:16Z 정규 run이 같은 구간, 앞 구간은 건너뜀).
- 수정: KMA 격자·값 건너뜀은 native run을 `success`로 닫고 run `error`에 `KMA_GRID_DEFERRED {...}` 메모, Dagster
  결과 `status=partial`·`native_status=success`·collection-outcome tag로만 드러낸다(AirKorea·외부 provider와 같은
  규칙 — ADR-104의 run 단위 승격은 그대로). 실패 격자의 attempt는 따로 `NOT_INGESTED`라 그 격자 위치만 이전 승인에
  머문다. 특보 location 건너뜀은 export 대상이 아니라 종전대로 native partial. 단기예보 slot 경계를 발표 시각
  (KST 02·05·…시 = epoch − 2시간 위상)으로 옮겼다(배포 시 순환 위치가 한 번 바뀐다).
- 앱 재시도는 넣지 않았다(기존 정책 — "실패 격자의 추가 앱 재시도는 없다"). (59,125)는 그 격자 한 곳만 간헐적으로
  stale이다. 로컬 venv(옛 python-kma-api)는 2쪽 NO_DATA를 1,000행으로 잘랐지만 현재 핀(`666ad76`)은 중간 페이지
  NO_DATA를 오류로 거절한다 — 라이브러리 수정 불필요.
- 운영 영향: SQL·schema 변경 없음(migration 없음, 읽기·쓰기 문장 그대로). 기대: partial run 비율 20%만큼 버리던
  attempt(7일 약 3,000건)가 공개된다. `ktw_sync_failing`은 격자 하나의 실패로 더는 켜지지 않는다 —
  `kortravel/collection-outcome=partial` tag·asset metadata `grid_failure_counts`로 본다.
- 시험: `test_one_empty_grid_keeps_the_runs_other_grids_publishable`(실제 PG, sweep·fresh 둘 다 PUBLISHED 2, 퇴역 0,
  빈 격자만 NOT_INGESTED, 승인 a·b·c), `test_short_forecast_catch_up_ticks_keep_their_regular_tick_slot`(발표 시각
  8개), `test_kma_grid_resilience` native success 단언.

## 2026-12-12 — Common 핀 py 0.1.0.dev7로 재핀(H1 B)

- kor-travel-common 핀 `cda3c1a`(dev6) → `088fa9450471b5317580f0c23139633115a1728e`(py-v0.1.0.dev7, Common PR115 병합 — PR114 포함). dev7의 `heartbeat check`는 파일 BOOTTIME이 PID 1 시작보다 앞서거나(앞 컨테이너 실행 — `/tmp`가 재시작을 넘어 남고 `init: true` 아래 writer PID가 매번 같다) 지금보다 앞서면(앞 부팅) escalation하지 않는다(H1 적대 리뷰 P1 재시작 고리). policy ref는 dev7 릴리스 기록 병합 커밋. `uv.lock` 재생성.

## 2026-12-12 — code server healthcheck heartbeat(H1 2단계, `claude/h1-common-heartbeat-pin`)

- kor-travel-common 핀을 Common #111 py-v0.1.0.dev6(`cda3c1a`, py 0.1.0.dev6 후보)로 올렸다 — 이미지에 `kortravelcommon.heartbeat`가 들어가야
  Manager compose가 운영 code server를 `python -m kortravelcommon.heartbeat run --file /tmp/kt-heartbeat --grpc-port 12206 --
  dagster code-server start ...`로 실행할 수 있다. **#111 병합·태그 뒤 병합 커밋으로 다시 핀한다**(policy ref 포함).
- 이 저장소 `compose.yaml`의 code server도 같은 방식: 래퍼가 같은 프로세스에서 `dagster api grpc`를 실행하고 30초마다 `DagsterApi`
  SERVING(옛 `grpc_health --check live`와 같은 판정)을 확인해 성공할 때만 파일을 갱신, healthcheck은
  `find /tmp/kt-heartbeat -mmin +2 -exec false {} +`. 점검마다 Python+grpc(로컬 x86 81.5 ms CPU)를 띄우지 않는다.

## 2026-12-12 — HTTP healthcheck을 curl exec로(H1 1단계, `claude/h1-http-probes`)

- 1 MiB 상한은 curl ≥ 8.4이거나 응답에 Content-Length가 있을 때만 걸린다 — Debian bookworm curl 7.88은 chunked 본문에 --max-filesize를 적용하지 않아 그때 상한은 --max-time뿐이다(H1 리뷰).
- 원인(odroid 읽기 전용 `docker inspect`): healthcheck이 점검마다 인터프리터를 띄운다 — 호스트 전체 Python 분당 약 7.5회·Node 약 6.7회.
  weather api는 `python -I -m kortravelcommon.http_health`(Manager 90초, 이 compose 30초). 로컬 x86 30회 평균 자식 CPU: 그 probe 25.8 ms,
  `node -e` 29.5 ms, curl 5.9 ms. 4코어 ARM 포화 때 probe 자체가 timeout으로 건강한 서비스를 unhealthy로 만든다.
- 변경: `compose.yaml` api·web healthcheck을 curl exec 형식(셸 없음)으로 —
  `curl -q --silent --fail --location --max-redirs 0 --max-time 3 --max-filesize 1048576 --noproxy * --output /dev/null <url>`(web은 4초,
  `/login`). `--max-redirs 0`이면 3xx가 실패(47)라 옛 strict 2xx·redirect 비추종과 같다. 이미지에 curl을 넣었다: Python 이미지는 기존
  apt 줄에 `curl`(+약 2.0 MB, amd64 layer 실측), web runner는 정적 스크립트 `deploy/healthcheck-curl/install.sh`(`apk add --no-cache curl`,
  +5.38 MB) — Common Node guard가 Node Dockerfile의 `RUN apk`를 받지 않아서다.
- 운영 probe는 Manager compose가 소유한다(Manager H1 PR). **이 PR의 이미지가 먼저 배포돼야 Manager의 curl probe가 통과한다.**
- 2단계(code server → heartbeat 파일)는 Common #111(py 0.1.0.dev6) 뒤 Manager compose에서 `--grpc-port 12206` 래퍼로 바꾼다(이 저장소는 핀만).

## 2026-12-12 — weather code server Python CPU: 단기예보 게시의 point별 직렬화·digest·bind 처리(W8)

- 운영 읽기 전용 실측(odroid, 호스트 py-spy `record --nonblocking` 20 Hz, 컨테이너·프로세스는 건드리지 않음):
  `kma_short_forecast_job` run worker 하나가 run 동안 약 1코어를 쓴다(30분 표본, 유휴 thread 제외 busy 기준).
  그 안에서 KMA 격자 export 게시(`ingest_fanout`) 73%, 응답 해석·정규화(`stage_grid`) 22%(그중 SDK
  `_forecast_item` 11%). 게시 안: bind(원천 재정규화 포함) 20%, semantic digest(bind + capture 검증) 19%,
  chunk 입력 digest(계획·capture에서 두 번) 12%, fact `COPY` 6%(그중 SQLAlchemy 행·열 bind 처리가 절반쯤),
  export point 재검증·dump 3%, 포인터 upsert 3%(배열 dumper), `identity_key` 3%. DB 문장 실행이 아니라 Python이다.
  초단기예보 run(10분 표본)도 같은 모양이다(게시 71%, 해석 19%).
  컨테이너 전체(75분, `--subprocesses`): run worker가 대부분이고 KMA 격자 run·외부 예보 run(openweathermap 등도
  같은 `ingest_batch`·capture 검증·`redact_secrets`)·gRPC 서버의 export publisher sensor(승격 digest)·run마다의
  import 순이었다. ARM에서는 py-spy가 유휴 thread를 거르지 못하고(대기 leaf를 직접 걸렀다) 여러 프로세스 표본이
  최대 약 1,000초 밀려 프로세스 사이 비율은 거칠다. run 시간으로 보면(2026-12-12 창) KMA 격자 run이 worker
  run-초의 약 절반이다.
- 로컬 재현(`benchmarks/kma_short_forecast_cpu/bench.py`, 새 bench): 실제 `run_weather_sync`·`KmaClient`에 httpx
  `MockTransport`로 운영 응답 모양(격자 300·위치 410·격자당 912행)을 주고 끝까지 돌린다(이전 발표 head가 있는
  정상 상태 run을 잰다). 개발 머신이 다른 작업으로 붐벼(load 10~20) CPU 초가 ±20% 흔들려 `perf_event_open` user 명령어
  수(run 동안의 모든 thread)를 기준으로 삼았다 — 같은 코드의 반복 차이 0.02%.
  전/후 각 3번(교대, cores 8-11 고정): 명령어 791.4G → 557.5G(−29.6%), 프로세스 CPU 중앙값 100.8 → 73.0초(−28%),
  벽시계 129.6 → 102.0초(−21%), publish_ms 126.0 → 100.2초(−20%), normalize_ms 9.7 → 6.2초, 문장 24,520 → 23,606.
  마지막 수정판 1번: 558.2G·65.6초·92.4초. 점 하나당 명령어(마이크로 측정): semantic digest 169k → 86k, 입력 digest
  164k(두 번) → 89k(한 번), `identity_key` 47k → 41k. 포인터 upsert 1,000행 클라이언트 CPU 9.8 → 2.8 ms.
- 바꾼 것(값은 그대로, 계산 방법만):
  - semantic point digest: `WeatherValue`는 `model_dump(mode="json")`·시각 문자열 재해석 없이 속성에서 같은 dict를 만들고,
    문자열·None만 담은 평평한 dict/list의 정규 JSON은 `json.encoder.encode_basestring`으로 바로 잇는다(bytes 같음, 시험).
  - chunk 입력 digest는 collector가 한 번 계산해 `expect_chunk`·`ingest_batch`에 같이 넘긴다. 프로세스 안 대조용이라
    pydantic JSON 대신 필드 값 문자열을 잇는다.
  - capture export point는 저장 행에서 `model_construct`로(검증이 바꾸는 Enum·NUMERIC 반올림만 맞춘다).
  - 새 fact `COPY`는 미리 만든 열 순서 tuple 묶음을 보낸다. SQLAlchemy에는 첫 행 하나로 단건 INSERT 문맥(오류 변환·
    disconnect·문장 hook)만 만들게 하고 `do_execute` hook이 COPY한다 — executemany가 행·열마다 돌리던 bind 처리가 없다.
    단건·naive 시각 묶음·schema 번역은 이전 경로 그대로(`tests/test_fact_copy.py`).
  - 포인터 upsert는 배열 10개 대신 JSON 문자열 하나(`json_array_elements`). 로컬 1,000행: 클라이언트 CPU 9.8 → 2.8 ms,
    문장 14.7 → 6.5 ms.
  - `WeatherValue.identity_key`도 같은 정규 JSON 지름길(값은 기본키라 bytes 같음, 시험).
  - 운영에서 오는 입력(KST·UTC·분 단위 offset)에서는 semantic digest가 이전과 bytes 같다(리뷰 차분 fuzz). 초 단위
    UTC offset을 가진 시각만 다르다: 이전 경로는 pydantic JSON이 offset의 초를 버린 문자열을 다시 해석해 다른 순간이
    됐고, 새 경로는 시각 객체에서 바로 UTC로 바꿔 실제 순간을 쓴다 — 새 값이 맞다(운영 데이터에는 없다).
  - 리뷰 반영: UTC 문자열 기억 key에 `utcoffset()`을 더했다(같은 tzinfo의 DST fold=0/1은 `==`·hash가 같아 다른
    순간이 같은 결과를 받았다). COPY 행 묶음은 문장이 아니라 실행마다의 option으로 넘긴다(문장에 실으면 compiled
    cache가 첫 묶음 1,000행을 붙잡았다). None payload는 이전처럼 JSON `null`로 감싼다(열은 NOT NULL).
  - 원천 payload·source key를 격자 응답마다 한 번만 만든다(전에는 행 JSON 변환 3번·hash 2번).
  - sync run lease 갱신은 15초에 한 번(전에는 격자·chunk마다 transaction 하나, run 한 번에 약 900번).
  - 외부 provider `redact_secrets`: key·token·password·secret 힌트와 `=`/`:`가 없는 문자열은 정규식을 건너뛴다(결과 같음,
    시험). openweathermap 예보 항목 하나 명령어 218k → 156k.
- 운영 기대(거친 어림): KMA 격자 run worker CPU −25~30%(로컬 명령어 −29.6%, 운영 표본에서 손댄 함수가 worker busy의
  약 45%). KMA 격자 run이 worker run-초의 약 절반이라 code server 컨테이너 CPU로는 약 −10~15%(1코어의 116~126% →
  약 100~110%). 호스트가 4코어 포화(busy 95%)라 같은 CPU 일이 줄면 단기예보 publish 벽시계도 줄 것이다 —
  배포 뒤 2026-12-12 이후 run(이 PR 전 단기예보 run 약 3,300초)과 cAdvisor로 비교한다.
- 남은 큰 몫(후속): python-kma-api `_forecast_item`(운영 단기예보 worker busy 11%, 그중 행마다 `strptime` 두 번이 약
  4~5% — 라이브러리에서 고친다, ADR-004), bind의 원천 재정규화(증명 계약), `WeatherValue` 생성 검증, artifact point JSON.
  capture 검증의 semantic digest를 bind 값 tuple 비교로 바꾸면 worker busy 약 4%를 더 줄일 수 있으나 증명 경로라 두었다.

## 2026-12-12 — export attempt bookkeeping: attempt update 5 → 3, 계획 닫기·봉인 HOT (W7)

- 운영 읽기 전용 실측(odroid, 2026-12-12 02:40~04:04 1.4시간 + `pg_stat_statements` 11-17~ 누적):
  - attempt 2,374개(약 28/분)에 `weather_export_attempts` update 11,722번(attempt당 약 5번), HOT 9%, 새 page 4,202,
    dead 20.9만. 누적 UPDATE WAL은 약 12.3 GB — claim(`owner_epochs`) 1.77 GB, 예상 chunk 카운터 2.06 GB, 계획 닫기
    2.03 GB, 봉인 4.80 GB(FPI 73만, update마다 약 1개), 게시 0.76 GB, 퇴역 1.19 GB. scope plan bind update는 HOT 36%.
  - attempt 수는 줄일 대상이 아니다: 최근 3시간 run별 attempt = scope(격자·관측소·위치) 수이고, 게시된 generation
    3,299개 중 직전 성공과 내용이 같은 것은 2개뿐이다(입력이 그대로인 회차를 건너뛰어도 0.1%). attempt가 곧
    scope별 owner·head·generation 단위라 묶으면 증명 단위(§3.1.1)가 바뀐다.
  - "attempt FK 검사 959k회"는 PG 18 queryid 병합이다([observability](architecture/observability.md#pg_stat_statements로-fkri-검사-세기--pg-18-함정)).
    같은 창의 실제 `weather_export_attempts` 검사는 수령 표 4개 삽입 수와 같은 8,987회이고, 나머지 약 90만은
    `weather_values`(행마다 2회)·`weather_current_values` 신규 행의 위치·원천 FK다. 로컬 재현도 같다.
  - artifact DELETE WAL(창 201 MiB, 17,400행 × 11.8 KiB)은 GC 적체를 한 번에 지운 창이었다(같은 창 INSERT 2,212 vs
    DELETE 19,533). 누적으로는 DELETE 3.9 GB(33.4만 행, 행마다 FPI 약 1.5 — 압축된 TOAST 쪽마다 삭제 표시)이고
    INSERT는 그 3.6배(13.9 GB)다. GC는 이미 `(created_at, digest)` 순서로 지워 쪽마다 FPI 한 번이다. 시간 partition
    drop은 25시간보다 오래된 artifact 30,658개 중 15,213개가 아직 참조 중(head·snapshot 재사용)이라 매 drop마다
    살아 있는 절반을 다시 써야 해 이득이 없다. 그대로 둔다(후속 메모만).
- 변경(migration `0057_export_attempt_hot`):
  - 새 attempt는 owner epoch를 먼저 올리고 그 epoch를 INSERT에 담는다(`create_export_attempt(claim=True)`).
  - `plan_reference_count` 열을 지운다. 예상 chunk 상한은 이미 세던 예상 행 조회에서 source scope 수의 합도 센다.
  - 생성 열 `pending`(`status IN ('preparing','sealed') AND published_at IS NULL`)을 두 partial 색인
    (`ix_weather_export_attempts_pending_ids` `(attempt_id)`, `..._pending_runs` `(run_id, attempt_id)`)의 유일한
    predicate로 한다. 계획 닫기·봉인은 색인 열을 바꾸지 않아 HOT이 될 수 있고, 게시·퇴역만 non-HOT이다.
    fillfactor는 attempt·scope plan 모두 80(새 page부터).
  - sweep(`publish_pending_exports`)은 transaction 안에서 정렬을 끈다: generation 없음 판정의 기본 선택도로 후보를
    몇 행으로 어림해 미결 전체를 판정·정렬하는 계획을 고르던 것을(로컬 4,200 블록·6.7 ms) 미결 색인 순서로 걸어
    `limit`에서 멈추게 한다(57 블록·0.4 ms, 0057 전과 같다).
- 로컬(PG 18, attempt 175만 행·미결 388행 합성, `benchmarks/export_attempt_hot/`, 결과 `benchmarks/results/export-attempt-hot-*.json`):

  | 쓰기(attempt 1,800개 × 2회, 문장 재현) | 전 | 후 |
  |---|---|---|
  | attempt update/attempt | 4.8 | 2.9 |
  | attempt HOT 비율 | 39~41% | 67%(계획 닫기·봉인 전부) |
  | attempt 새 page update | 382~656 | 0 |
  | scope plan bind HOT | 64~73% | 90% |
  | 준비 뒤 update WAL/attempt(B 단계) | 1.59~1.97 KB | 0.66~1.18 KB |
  | attempt+plan 전체 WAL/attempt | 28.1~28.2 KB | 24.8~26.4 KB(−6~12%) |

  실제 collector 300격자 × 3발표(`kma_export_publish/bench.py`, 175만 행 DB): attempt update 4,560 → 2,700, HOT
  1,765 → 1,793(39 → 66%), dead 2,795 → 908, scope plan HOT 639 → 820/900. 전체 WAL·FPI는 checkpoint 시점에 묻혀
  비교하지 않는다(fact COPY가 2.6 GB). 게시(봉인 직후)는 이제 non-HOT의 기본키 leaf FPI를 혼자 낸다 — 봉인·게시
  단계 WAL은 9.5 → 8.7 KB로 조금만 준다. 운영(attempt당 update WAL 약 13 KB)에서는 지운 두 update(약 4.1 KB)와
  계획 닫기 HOT이 주 이득이다.

  | 읽기(p50 / p95 ms, 블록) | 전 | 후 |
  |---|---|---|
  | fresh run 창 | 0.54~0.61 / 0.82~0.95, 9~18 | 0.73~0.83 / 0.97~1.16, 328 |
  | fresh 후보(run 하나 32행) | 28.3~40.9 / 35.6~50.3, 3,871 | 33.5~38.0 / 41.4~47.5, 3,871 |
  | sweep 미결 5행 | 0.64 / 0.90, 57 | 0.59 / 0.73, 57 |
  | 일괄 퇴역 SUPERSEDED·TERMINAL | 173~175 / 205~229 | 176~180 / 215~232 |
  | GC 참조 판정 256 digest | 2.6~3.6 / 3.9~4.7, 431~950 | 2.9~3.5 / 4.0~4.9, 429~434 |

  fresh run 창은 index-only가 아니게 되어 미결 행(388) heap을 본다(+0.2 ms). fresh 후보는 계획·블록이 같고 시간
  차이는 측정 간 흔들림이다. migration은 175만 행(heap 909 MB)에 11.5초·WAL 1.0 GB, downgrade 3.5초였다.
- 적대 리뷰 반영(2명, 차단 없음 — 24/48 thread 경합 시험·기존 행 분류 불변·운영 sweep EXPLAIN 확인): migration은 두 표 잠금을
  처음에 잡고(scope plan은 SHARE UPDATE EXCLUSIVE — 다시 쓰기 뒤 잠금 대기로 전체가 rollback되지 않게), 끝에 두 표를 ANALYZE
  한다(새 `pending` 열 통계). downgrade는 계획이 열린 attempt의 카운터를 예상 행 source scope 수 합으로 채운다. odroid 다시
  쓰기는 1.5~3분 ACCESS EXCLUSIVE로 본다(배포 절차는 `tasks.md`). fresh run 창(8 → 약 330 블록, 실행 0.2 ms)은 그대로 둔다:
  상태·계획 닫힘을 넣은 좁은 partial 색인은 계획 닫기·봉인을 다시 non-HOT으로 만들고, 성공 run 최신 순 색인을 걷는
  LATERAL은 후보가 있으면 9 블록이지만 후보가 없는 tick(흔한 상태)에 성공 run 1.6만 개를 다 걸어 3.3만 블록·18.7 ms였다
  (지금 형태는 후보 유무와 관계없이 미결 수가 상한).
## 2026-12-12 — 끝난 export attempt 보존 7일(ADR-111, W8)

- 소유자 결정(2026-12-12): 끝난 export attempt는 7일 보존. 운영 attempt 176만 행(퇴역 52.5만, 미결 1,147), 수령 행
  묶음 약 5.2 GiB가 지우는 경로 없이 쌓였다(#355 조사). 지울 대상은 약 151만이다.
- 변경: `export_attempt_retention.prune_export_attempts`를 보존 정리 job(`weather_retention_purge`) 안에서 fact 정리와
  그 resume observation 뒤에 돌린다. 퇴역·게시 attempt 중 끝난 지 7일이 지났고(퇴역은 새 `failed_at`, 0058) 현재
  소유·현재 head·승인 inventory·남은 snapshot·일별 checkpoint 미독·남은 artifact의 receipt 어디에도 걸리지 않는
  것만, run 시작 순으로 batch(5천, 상한 오류면 반씩)마다 commit하며 지운다(실행당 40만, 예산 `min(1800, 7200 − 경과
  − 600)`초, 멈춘 위치는 observation으로 다음 밤에 잇는다). scope plan·pin은 직접, 나머지 수령 행은 FK cascade.
  generation은 남는다. 실패해도 보존 run을 실패시키지 않는다(metadata `export_attempts`).
- 지키는 대상의 근거: 일별 집계(`export_daily_store`)·승인 inventory 검산(`export_inventory_selection`)·snapshot
  재사용 검산(`export_snapshots`)이 generation의 scope plan을 attempt id로 읽고, scope 상태 조회가
  `scope_owners.active_attempt_id`의 attempt를 읽으며, head·cohort 대조가 head generation의 attempt를 읽는다.
- 적대 리뷰 반영(2명, 데이터 유실 없음):
  - P1 재사용 페이지 503: batch마다 plan DELETE가 페이지 생존 epoch를 올려 재사용 페이지가 "불변 plan의 삭제"
    무결성 오류(503)를 냈다. 이제 epoch가 바뀌면 그 페이지가 쓴 generation·plan을 직접 확인하고, 사라졌을 때만
    오류다(`validate_reusable_page`). 무관한 attempt 정리 뒤 캐시 페이지가 재사용되는 시험을 더했다.
  - P1 실행 시간: 정리는 fact 정리 observation 뒤에 돌고, 예산은 run 상한 안이다. 이 job의 `dagster/max_runtime`은
    7200초다(코드 `_job_policy` 기본값, 운영 최근 5 run 태그 모두 7200, 걸린 시간 1,834~2,634초). 16시간(57,600초)은
    외부 provider job과 instance 기본값이다.
  - P1 batch 크기: 2만 → 5천, 문장·잠금 상한(57014·55P03)이면 반씩(최소 250) 줄여 같은 묶음을 다시 시도한다.
  - P2: 퇴역 시각 `failed_at`(퇴역 UPDATE 셋이 채운다, 0058 전 퇴역은 생성 시각), snapshot 발급 경합(정리는 generation
    `FOR UPDATE SKIP LOCKED` 뒤 ref 재확인, 발급은 ref INSERT 뒤 plan 존재 확인 → `AtomicPinMissing`), 멈춘 위치에서
    잇기, 측정 자료 0058·artifact 반영, 대상 수 151만.
- 로컬(PG 18, 운영 1/4 규모 attempt 43.65만·퇴역 30%·묶음 1.39 GB·artifact 포함, `benchmarks/export_attempt_retention/`):

  | 실행 | 지운 attempt | 시간 | WAL | FPI |
  |---|---|---|---|---|
  | 첫 정리 | 313,869 | 38.2초(batch 65개, 각 약 0.6초) | 875 MiB(2.9 KB/attempt) | 109,164 |
  | 지울 것 없음(run 3,240개 순회) | 0 | 0.2초 | 0 | 0 |
  | 하루치 | 17,443 | 2.5초 | 49 MiB | 22,469 |

  운영 추정: 대상 약 151만 → 밤마다 최대 40만 개·WAL 약 1.1 GB씩 약 4~5밤, 그 뒤 하루치 약 4~7만 개·WAL
  110~200 MiB. 디스크는 줄지 않는다(VACUUM이 돌려준 자리를 새 행이 쓴다, VACUUM FULL 없음).

## 2026-12-12 — 공용 운영 콘솔(common ops console) 채택 포인터·OPS-CONSOLE-ADOPT-20261212 등록(문서만)

- kor-travel-common이 운영 콘솔 설계를 accepted로 머지했다(common PR #112 — `docs/architecture/ops-console.md`, ADR-022, ADR-023).
  `integration-map.md`에 weather 관점 요약 절을 더했다: 채택 화면, 대체될 Next `/api/dagster/{graphql,console}`(transport와 중복된
  dagster-console)·stdout 감사·polling, `{ops}` 계약, WS API origin 직결 + `Origin` 허용 목록 + 30초 1회용 ticket, 같은 transaction
  원장·commit 순서 seq·두 번 미루는 deferred trigger, Dagster 브리지 leader, Prometheus 지표(odroid → n150 질의 경로는 Manager 선행),
  공용 Telegram 운영 그룹, 가림·보존. 계약은 링크만 건다.
- `tasks.md`에 **OPS-CONSOLE-ADOPT-20261212**(P2 — 나중, 다른 에이전트)를 열었다. Map·PinVi가 P1이다.

## 2026-12-12 — 수집 재수집 확인을 원천 색인으로(`W-EXISTING-FACTS-JOIN-20261211`)

- 운영 읽기 전용 실측(odroid, `pg_stat_statements` 11-17~): 재수집 확인(`_existing_facts_session`)의 `VALUES` pair join
  11종이 180,158번 = 44,649초. 상위 둘은 쌍 200개(68,482번 × 308.9 ms, 호출당 198행)와 150개(94,457번 × 222 ms) —
  요청 키가 거의 다 있는 진짜 재수집이다. 호출당 buffer 약 1,000(hit 800 + read 200) = 키마다 기본키 4쪽 + heap 1쪽.
- 원인: 계획은 이미 bounded였다(실행 시 partition 제외, 파티션 하나의 기본키만 탐색). 기본키 `value_id`가 무작위
  hash라 키마다 다른 leaf를 읽고, 파티션 기본키(약 450 MB × 8개)가 shared_buffers(768 MB)보다 커서 leaf가 거의 늘
  디스크 읽기였다. 운영 EXPLAIN(같은 원천의 키 200개, heap은 미리 데움): 98~372 ms, read 203~373.
- 변경: `(원천, known_at)` 쌍마다 원천 색인(파티션마다 약 55 MB, 한 원천의 행이 이웃)을 한 번 읽고, `MATERIALIZED`
  CTE 밖에서 요청 `value_id`만 남겨 ORM으로 펼친다(CTE가 없으면 `value_id` 조건이 기본키 탐색으로 내려갈 수 있고,
  거르지 않으면 같은 원천을 쓰는 다른 위치 행까지 ORM으로 펼쳐 Python이 DB보다 느려졌다 — 첫 시도 p200 105 ms).
  ADR-108 불변식 1(hash 입력 = 저장 열)로 결과는 기본키 조회와 같고, 놓쳐도 기본키가 중복 삽입을 막는다.
  쌍은 clock 순으로 100개씩 묶는다. 재입장(#345)·재시각화 조회는 그대로다.
- 운영 EXPLAIN(새 문장, 원천 하나): 10~59 ms, buffer 59~292(원천 하나가 980~4,900행).
- 로컬(PG 18, shared_buffers 128 MB, fact 983만 행·8일, 기본키 830 MB, 매 회 재시작 + OS cache 비움, 각 30묶음 × 2회):

  | 묶음 | 전 p50/p95 ms | 후 p50/p95 ms | DB 실행 ms/호출 전 → 후 | buffer/호출 전 → 후 |
  |---|---|---|---|---|
  | 키 200개(운영 대표) | 148~169 / 269~295 | 33~34 / 59~68 | 139~156 → 10~12 | 790 → 81 |
  | 한 위치 원천 전체 960 | 571~573 / 754~893 | 77~79 / 177~192 | 454~528 → 12.5 | 3,695 → 71 |
  | 원천 5개 × 200 | 604~608 / 828~945 | 116~138 / 156~229 | 401~438 → 43~59 | 4,000 → 365 |
  | 두 위치 원천에서 50개 | 28~32 / 43~79 | 14~20 / 18~49 | 20~28 → 6~11 | 199 → 100 |

  쓰기 길(`ingest_batch`, 960 fact chunk, 20회 × 2): 새 원천 231~238 → 205~226 ms, 같은 원천 둘째 위치 282~289 →
  238~264 ms, 전부 재수집 174~188 → 159~167 ms(p50) — 회귀 없음(재수집 묶음은 방금 쓴 warm 행이라 이득이 작다).
  측정: `benchmarks/existing_facts/`, 결과 `benchmarks/results/existing-facts-*.json`.
- 적대 리뷰 반영(2명, 차단 없음 — 차등 비교 13,744키 불일치 0, 운영 cold EXPLAIN 6~7 ms vs 57 ms): 요청 `value_id` 목록을
  문장마다 1,000개 이하로 나눈다(큰 `upsert_values` 직접 호출이 psycopg bind 65,535개를 넘지 않게, 이전 기본키 묶음과 같은
  경계). 묶음은 clock 순 쌍 100개·id 1,000개 이하이고 id는 그 묶음 쌍의 것만, id가 1,000개를 넘는 쌍만 그 쌍을 나눠 묻는다.

## 2026-12-12 — export 읽기 상위 문장: 일별 요약 건강도 공유, fresh 후보 run별 색인 순회, artifact payload binary·lz4 (W4)

- 운영 읽기 전용 실측(odroid `pg_stat_statements` 11-17~): scope 상태 4표 join 31,687번 × 907 ms(2,430행) = 28,743초,
  fresh 후보 26,396번 × 937 ms = 24,740초(+ 단일 run 변형 4,105번 × 536 ms), artifact payload 묶음 읽기 321,824번 ×
  66.5 ms + 단건 1,965,646번 × 6.4 ms + INSERT 313,253번 × 41.9 ms, GC 참조 판정 92,643번 × 159 ms, plan 존재 검산
  198,483번 × 68 ms.
- 4표 join은 task 기록과 달리 예보가 아니라 **일별 요약 reader**(`= ANY` 변형은 `_selected_coverage`뿐)다. 페이지마다
  전체 roster 건강도를 다시 계산했고 상세 상태 writer의 W5 순회(2,000항목 페이지 약 50개)가 같은 판정을 50번 했다.
  current의 상태 판정 공유(같은 삭제 변경 번호·남은 수명 20초 이상, 최대 60초 지연)를 그대로 썼다. 첫 페이지는 늘 새로
  계산, 미준비 판정은 남기지 않는다. header `x-export-status-proof`를 일별 요약에도 낸다. 로컬 운영 규모(시도 174만·세대
  104만·scope 5.7천) join 한 번 p50 81 ms — cursor 페이지에서는 사라지고 삭제 변경 번호 3행만 읽는다.
- fresh 후보: 최근 run 2개의 후보 전체(운영 634행)에 소유권 판정을 걸고 정렬한 뒤 128행만 썼다. run 하나씩
  `(run_id, attempt_id)` 색인(0056, 옛 `(run_id)` 대체)을 내림차순으로 걸어 `limit`에서 멈춘다. 같은 finished_at의 두
  run 행이 섞이지 않는 것 말고 순서는 같다. 창 조회에 "현재 소유 시도가 있는 run만" 거르기를 넣어 봤으나 planner가 fresh
  색인 전체를 hash join해 창 조회가 1.4 → 16 ms로 나빠져 뺐다. 로컬(3회 교대) tick(128개) p50 42~60 → 17~19 ms, 후보 문장
  27~60 → 7~9 ms, 4,096개 전체 순회 1.40~1.62 → 0.94~1.13초.
- artifact payload: text 형식 bytea는 서버가 hex(2배)로 보내고 client가 되돌린다 — payload 읽기만 psycopg binary 결과로
  (`do_execute` event, cursor 실행 event·취소·마감은 그대로). 운영 표본 400개(308 MB): 10개 묶음 SQL p50 46.8 → 20.5 ms,
  단건 28.8 → 16.2 ms. 압축 pglz → lz4(0056, 새 행부터): INSERT p50 22.7 → 15.5 ms, 21개 압축 해제 8.9 → 4.1 ms, 크기
  30.5 → 26.1 MB.
- 손대지 않은 것(조사 결과는 `docs/tasks.md` 2026-12-12): GC 참조 판정(digest당 블록 약 22, 비용은 live 10만 개 전체
  재판정 순회 자체), plan 존재 검산(다른 RR 선택 검산을 겸함), 제공처 필터 마커(운영 0건, fact 색인으로 돌려도 낫지 않음).
- W3(재수집 확인 VALUES 조회)와 겹치는 파일 없음.

## 2026-12-12 — Dagster 런타임·Prometheus multiprocess를 kortravelcommon(py 0.1.0.dev5)으로

- 로컬 사본을 지우고 공용 모듈을 쓴다: `kortravelweather.prometheus_multiprocess` → `kortravelcommon.prometheus_multiprocess`
  (extra `prometheus`), `kortravelweather_dagster.{runtime,process_role}` → `kortravelcommon.{dagster_runtime,process_role}`.
  `transient_retry`는 분류(`is_transient_network_error`)·횟수·간격·`FINAL_TRANSIENT_ATTEMPT`만 두고 op 안 대기·frame 해제·
  재시도 요청은 `kortravelcommon.dagster_retry.retry_in_op`이 한다. 로그 문구·대기 간격(equal jitter 60초 기준·600초
  상한)·`retries_transient_network` 표식은 같다.
- 이미지: 앱 소스 컴파일을 `compileall -q -j 0 --invalidation-mode checked-hash`에서 stdlib 준비와 같은 RUN의
  `kortravelcommon.build_bytecode --stdlib --source ...`로 바꿨다(checked-hash·optimize 0, 결과 같음).
- 일반 계약 시험(압축 단조성·공유 잠금·단일 비행, forkserver 판정, executor 선택, SIGINT 종료 재현)은 common으로 옮겼고,
  weather에는 배선 시험(모든 job in-process, 재시도 대기를 executor에 맡기는 코드 없음, 지역 자산 표식)만 남긴다.

## 2026-12-11 — weather DB 상위 문장: 재입장 조회 범위, 단기예보 행 정리 퇴역(ADR-110), fact 색인, 일별 요약

- 운영 읽기 전용 실측(odroid, `pg_stat_statements` 11-17~): 재입장 조회 `retained_short_first_keys` 8,812번 × 평균
  6.3초(최대 77초, 블록 2억 2,577만, 결과 늘 0행) = 55,358초. 단기예보 행 정리(후보 `SELECT … FOR UPDATE` + ctid
  `DELETE`) 약 9만 5천 번 = 31,171초. 일별 요약 reader 149,733번 × 143 ms = 21,456초(cache 적중 59%). fact 파티션
  하나 약 2.9 GB heap + 1.4 GB 색인.
- 재입장 조회: `value_id`가 원천 키를 hash에 넣으므로 같은 `value_id`의 행은 원천 첫 수신 시각 이후에만 있다.
  `known_at ∈ [묶음의 가장 이른 첫 수신, 배치 시각 + 1시간]`으로 좁혔다. 운영에서 같은 모양(무작위 1,000개)
  EXPLAIN: 범위 없음 14.4초·블록 31,720·파티션 16 → 범위 0.57초(warm)·블록 3,942·파티션 2.
- 단기예보 행 정리: fact 표가 `known_at` 일자 partition이라 지난 partition에서 지운 행은 디스크를 돌려주지 않는다.
  12월에 job이 하루 2~6번만 돌아 backlog 7.2일(12-05~12-11 partition `n_tup_del` 0) — 곧 DROP될 partition만 지우고
  있었다. job·CLI·keyset 색인을 걷어내고 partition DROP만 남겼다(ADR-110, ADR-105 일부 대체). 수집 제외·미래 예보
  partition 보존·재입장은 그대로. 야간 포인터 정리의 "fact 없는 단기예보 포인터" 조건도 뺐다(그 경합 창이 없어졌다).
- fact 색인(0054): 행 정리 keyset 색인(파티션마다 약 400 MB) → 보존 검사용 `(valid_at)` 부분 색인(로컬 301 MB → 15 MB),
  `idx_scan` 1~36이던 `(location_id, valid_at, observed_at)` 제거. `marker_lookup`(약 300 MB)은 `kinds` 없는 마커
  fallback이 읽어 남겼다(후속). fact 표는 append-only라 fillfactor는 기본 100이 맞다.
- 일별 요약(0055): 기본키 `(location_id, date, slot) INCLUDE (summary)` + autovacuum 문턱 2% → reader index-only scan.
  `toast_tuple_target`으로 `hourly_winners`를 밀어내는 안은 행이 2 KB 미만이면 toaster가 돌지 않아 안 된다(로컬 확인).
- 로컬 측정(PG 18 tmpfs, 700위치·fact 430만, 요약 139,200행, 같은 DB에서 downgrade/upgrade로 전·후를 번갈아 2회):
  fact 색인 합 1,425 → 1,087 MB(-24%). 게시 처리량은 1회차 +23%(`COPY` 평균 38.8 → 30.1 ms, WAL -30%), 2회차 -3%로
  다른 작업이 같은 호스트를 쓰는 동안의 잡음보다 크지 않았다 — 운영 `COPY` 평균으로 확인한다. 요약 묶음 읽기 buffer
  278 → 49, 실행 0.32~0.46 → 0.14 ms. 재입장 조회 파티션 21 → 1, 실행 11.2~11.7 → 5.4~5.5 ms. 공개 읽기 10종은
  두 회차 모두 -15%~+9%(잡음 안, PR 본문 표).
- 적대 리뷰 반영: 0054를 `ON ONLY` + 파티션별 `CREATE INDEX CONCURRENTLY` + ATTACH로 바꾸고 옛 색인 DROP은 새 색인이 유효해진
  뒤 따로(예전 모양은 DROP의 ACCESS EXCLUSIVE를 빌드 내내 쥐어 fact 읽기가 모두 멈췄다), alembic을 migration별
  transaction으로(0055가 0054의 `SET LOCAL`을 물려받고 0055 실패가 0054를 되돌리던 것), 재입장 조회 하한을 첫 수신과
  원천 저장 시각 중 이른 쪽 − 1시간으로(첫 수신이 마지막 partition 뒤면 더 이른 배치 시각으로 재입장해 replay마다
  다시 재입장하던 것), 야간 포인터 정리가 6시간 넘게 지난 단기예보 포인터를 지움(행 정리가 지우던 것), 요약 JSON 2,000 B
  상한(writer 축소 + CHECK), 0052~0055 한 창 배포 절차. 요약 읽기 이득(로컬)은 vacuum 직후의 상한이다 — 그날 다시 쓴
  행은 heap을 다시 읽는다.
- 남은 것: 0052~0055 한 창 배포(load 수백인 동안은 하지 않는다), 배포 뒤 재측정. 후속은 `docs/tasks.md`
  2026-12-11(재수집 확인 join 42,000초 조사, `marker_lookup` 결정).

## 2026-12-11 — weather Dagster 실행기: step 프로세스 실측과 재시도 대기 중 종료

- 운영 읽기 전용 실측(odroid 공용 Dagster, 72시간 weather run 1,358개): 모든 run이 step 하나, 모두 in-process
  executor("Executing steps in process"), `STEP_WORKER_STARTING` 0건. 14일 동안 `Definitions` 기본 executor를 받는
  run(`__ASSET_JOB`·`address_refresh_job`)도 0건. transport(#366)가 줄인 step마다의 자식 프로세스는 weather에 없다.
- 그러나 in-process에서 `RetryRequested(seconds_to_wait=…)` 대기는 종료 요청을 보지 않는다. 지역 원천 네 job의 일시
  네트워크 오류 재시도(한 번 30~240초, 합 최대 420초 대기, 14일 동안 1회)가 그랬다. 대기를 op 안에서 끝내고 `seconds_to_wait=0`으로
  요청한다 — 시험에서 SIGINT 뒤 종료가 executor 대기 5초 이상 → op 대기 3초 미만.
- 변경: `kortravelweather_dagster.runtime`(transport `runtime.py`와 같은 이름: `SINGLE_PROCESS_EXECUTOR`·
  `RETRY_WAIT_EXECUTOR`·`executor_for`·`single_process_job`), `Definitions` 기본 executor를 in-process로.

## 2026-12-11 — 단기예보 export 게시의 격자당 transaction·정규화 CPU(W1)

- 운영 읽기 전용 실측(odroid): run c870f335 publish 7,903,361 ms(300격자·327,978값, 격자당 약 26초). 같은 시각
  호스트 load average 408(4코어 컨테이너). 3분 창 `pg_stat_statements` 차분에서 단기예보 격자 하나의 DB 문장 시간은
  포인터 upsert·fact `COPY`·fact FK 검사가 거의 전부였고 export lifecycle 문장(잠금·계획·receipt)은 격자당 수십 ms였다.
  리뷰가 export lifecycle로 돌린 약 5,000초는 문장 실행 시간이 아니라 Python CPU(증명용 재정규화·semantic digest)와
  CPU 포화 아래 왕복 대기로 본다. `weather_export_attempts` RI 2.9억 번은 PG 18 별칭 집계 착시(2026-12-04 기록)로
  fact·포인터 FK 검사다 — export 경로가 아니다.
- 900 ms대 조회 둘은 collector 경로가 아니다: scope owner 상태 4표 join(호출당 2,430행)은 예보 inventory reader,
  937 ms 후보 조회는 publisher fresh tick이다. artifact payload 재읽기·gc 후보·`scope_plans = ANY`도 reader·publisher·GC다.
- 로컬 측정(PG 18 tmpfs, 운영 모양 300격자·410위치, 격자당 입력 1,056값 고정, 발표 3번, 같은 입력의 전/후 새 DB,
  `benchmarks/kma_export_publish/bench.py`): collector 호출만(`collector_s`, 운영 publish_ms 범위) 정상 상태
  132.4 → 104.6초(−21%), 준비 7.25 → 2.5초(−66%), 격자당 transaction 9 → 5, 문장 96 → 73. 단계별(ms/격자)
  bind 65 → 50, 준비 24 → 8, close 17 → 11, `ingest_batch` 303 → 248(capture 검증이 bind의 정규화 집합을 다시 씀),
  `expect_chunk` 26 그대로. publisher 승격 시간(39~43초/300 attempt)은 그대로. 리뷰어의 교차 4회 재현도 −21%.
- 바꾼 것: 준비 한 transaction(`ExportHeads.begin_declared`), close 한 transaction(`close_source_and_plan`),
  `_locked`의 run_id 기억, capture 검증의 bind 집합 재사용, KMA `_parse_datetime`·semantic UTC 변환 기억.
- 운영 기대: 로컬 배수를 그대로 옮긴 거친 어림으로 이 변경만 publish 약 6,200~6,400초(104~107분). 0052(#343)와 합친 값은
  로컬 DB·CPU 몫이 운영과 달라 비례로 옮길 수 없다 — 배포 뒤 `kma_short_forecast_job` publish_ms로 정한다.
- 적대 리뷰 반영: 준비가 잠금·DB 오류로 실패하면 실패 attempt가 scope를 claim하지 않는다(살아 있는 이전 소유자를
  밀어내던 회귀, 재현 시험 추가). capture 검증 집합은 예보만 기억하고 point 수 합(2만)으로 묶는다. bench는 격자당
  입력을 고정하고 collector 호출만의 `collector_s`(운영 publish_ms 범위)를 따로 낸다.
- 남은 것: fact 경로(포인터 upsert·COPY·재입장 조회, W2·#343), reader inventory 상태 join·publisher fresh 조회의 CPU.

## 2026-12-11 — 포인터 표 HOT 모양(0052, ADR-109): 단기예보 게시 쓰기 비용

- 운영 읽기 전용 실측(odroid, `pg_stat_statements` 11-17~): `kma_short_forecast_job` 2시간 10분~3시간(발표 3시간 간격,
  최근 6 run 중 5개가 따라잡기). 포인터 upsert 1,148,827번 × 533 ms = 612,684초(weather DB 문장 시간 1위), fact `COPY`
  290,483초, 포인터 → fact FK 검사 1억 1,900만 번(31,974초), 단기예보 정리의 역방향 FK 검사 4,670만 번(6,264초).
  포인터 표 UPDATE 9,274만 번 중 HOT 0, heap 2.5 GB·색인 합 약 15.5 GB.
- 색인 사용(`idx_scan`, 2026-11-09 재시작 뒤): 기본키 `value_id` 8,361만(포인터 upsert 부속 조회·역방향 FK),
  `uq_..._logical_point` 1.5억(upsert arbiter), `known_at_value` 1,851만(야간 정리), `marker_current`·`marker_forecast` 각
  18,480, `alert_lookup` 6,156, `location_current` 120, `location_target` 74. fact 파티션 `dataset_metric`은 16개 모두 0.
- 0052: 기본키 = 논리 지점, 포인터 → fact FK 제거, 이동 열(`value_id`·`known_at`·`source_record_key`)을 모든 색인에서
  뺌, `known_at_value` 제거(야간 정리는 heap TID 범위 batch), `source_record_key` NOT NULL(upsert 부속 조회 제거),
  fillfactor 50 재작성, fact `ix_weather_values_dataset_metric` 제거(0053). partition DDL은 포인터 표를 더 잠그지 않는다.
- `pg_settings` 조회(676만 번)는 #335(afc8a840)가 이미 없앴다 — 운영 카운터가 12-11 09:02·09:36 UTC 사이 늘지 않음을
  확인했다. 남은 partition 보존 검사 한 곳도 `current_setting`으로 바꾸고, 수집 transaction 상한 설정을 3왕복 → 2왕복으로.
- 로컬 측정(PG 18 tmpfs, 운영 1/3 축척 484위치·포인터 297만 행, 발표 하나 = 120위치 × 900 fact, 부하 없는 재측정):
  게시 7,421 → 10,748 values/s(+45%, 두 번째 발표 +48%), 포인터 upsert 평균 43.3 → 7.5 ms, 포인터 HOT 0% → 100%,
  WAL -51%, 포인터 색인 2.78 GB → 0.48 GB(heap 0.70 → 1.45 GB), migration 0052 297만 행 20초. 읽기(PR 본문 표)는 대조군
  (바뀌지 않은 fact 경로)과 같은 ±10% 안이고, 제공처 필터 마커(관리 지도 소스 필터)만 약 4배(243 → 980 ms) 느려졌다.
- 적대 리뷰 반영: fact 색인 제거를 0053(0052 commit 뒤 자기 transaction)으로 분리(0052가 fact 트리를 재작성 내내
  잠그고 reader와 lock 순서가 뒤집히던 것), 0052 `work_mem` 256 MB, fact 없는 포인터는 옮기지 않음, 야간 포인터
  정리가 fact 없는 만료 단기예보 포인터도 지움(FK 없는 경합 창), 죽은 IntegrityError 재시도 제거, NOT NULL 제약
  이름 정리, 운영 시간 추정 20~50분(1시간 창).
- 측정이 모델링하지 않은 것: export capture, 재입장 조회, 디스크 I/O(tmpfs), checkpoint·FPI, 운영의 insert 비중
  (측정 게시는 갱신 98%, 운영 포인터 쓰기는 insert 약 22%). 운영 publish는 WAL·I/O 몫이 커서 이 측정의 배수를
  그대로 옮기지 않는다 — 배포 뒤 `kma_short_forecast_job` 시간으로 확인한다.
- 남은 것: 운영 배포(1시간 drain 창, `docs/runbooks/current-values-bloat.md` "0052·0053 배포"), 배포 뒤 HOT 비율·
  upsert 평균·WAL 양·단기예보 job 시간 재측정. 후속 셋은 `docs/tasks.md` 2026-12-11.

## 2026-12-11 — Dagster run 하나의 프로세스 비용과 code server metrics scrape 적체

- 운영 읽기 전용 실측(odroid, 부하 평균 50~100): weather code server container CPU 약 150%의 대부분은 run worker가 아니라
  gRPC server 프로세스의 metrics listener였다. multiprocess 디렉터리 4,604파일(counter 3,598·histogram 939, 7일 가동)을
  scrape마다 병합하느라 `scrape_timeout`(10초)을 넘겼고, 요청마다 thread를 만드는 listener에 CLOSE-WAIT 265개·thread
  약 290개가 쌓여 30초 동안 CPU 45초(2/3 sys)를 썼다.
- run 기동(72시간 1,396 run): STARTING→프로세스 p50 약 30초, 프로세스→RunStart p50 약 36초. 프로세스당 import CPU 약 26초 중
  8.0초는 `kortravelweather.metrics` import가 auto_describe 때문에 디렉터리 전체를 병합한 비용, 2.9초는 앱 소스 재컴파일.
- 변경: `prometheus_multiprocess`(죽은 worker 파일 압축·scrape 단일 비행, weather 식별자 없음), collector `describe()`,
  run worker의 listener 생략, 이미지의 앱 소스 checked-hash bytecode. 5분 특보를 한 시간 run으로 합치는 안은 슬롯·상주
  메모리 비용 때문에 보류했다(근거 [`dagster-boundary.md`](architecture/dagster-boundary.md) "run 하나의 프로세스 비용").
- 적대적 리뷰 반영: float 합의 압축 전후 감소(1 ULP, counter reset) — 순서 무관 정확성 검사와 오차 상한 올림,
  압축·읽기 검증 함수 통일과 건너뜀 계수, 읽기 공유 잠금(압축 중 두 번 세기), 첫 수집 중 기다림 초과는 HTTP 500,
  listener 판정을 `sys.orig_argv`의 `api grpc` 진입점으로(executor forkserver도 제외). multiprocess 디렉터리는
  운영에서 tmpfs임을 `docker inspect`로 확인했다(재생성 때 빈다).

## 2026-12-05 — `daily_summaries` 퇴역 순서

- 읽는 곳 조사(weather·Map·PinVi `origin/main`): weather W5 HTTP(`/v1/service/exports/daily-summaries`)의 외부 호출자는 Map
  Dagster `weather_state_daily_summaries`뿐이다. `detail_builder`는 같은 reader를 in-process로 쓰고 HTTP를 거치지 않는다.
  PinVi는 Map `sections=daily_summaries`를 trip view(`trip_weather_batch.py`)와 resolver(`RESOLVER_SECTIONS`)에서 읽고,
  상세(`weather_detail.py`)는 이미 weather 직결이다. 카드는 요약을 요청하지 않는다.
- `weather.forecast_external`(Map acceptance의 "사용 확인"): PinVi 카드·trip이 style 기본값으로, resolver가 명시로 받는다 —
  남긴다.
- 운영 읽기 전용 실측(odroid, 2026-12-05): API 컨테이너 기동(12-04 09:24Z) 뒤 `/v1` 요청은 export 셋뿐 — forecasts 329·
  daily-summaries 310·current 308·locations 1, 모두 n150. `weather_daily_summaries` 257 MB·약 13만 행·1,450위치·
  2026-11-04~12-04, coverage 1.8 MB, progress 1행. alembic은 이미 `0051_provider_pointer_index_drop`.
- 결정 없이 정할 수 있는 것은 순서뿐이라 문서만 바꿨다. weather route 제거는 Map 배포 뒤, 보존 축소는 소유자 결정이다
  (`docs/tasks.md` 2026-12-05 절, 설계 [`weather-detail-state-cache.md`](design/weather-detail-state-cache.md) §9).

## 2026-12-04 — Common py 0.1.0.dev4 핀(주소 갱신 sensor `has_work` count 전환)

- kor-travel-common #107(머지 `ebae0766`, `py-v0.1.0.dev4`): `DatabaseAddressSource.has_work`가 `LIMIT 1` nested loop(위치마다 entries PK probe) 대신 `count(*) > 0` hash join으로 원천을 비교한다. 술어·반환 같음, 코드·migration 변경 없음.
- 운영 실측(odroid `pg_stat_statements`, 11-17~12-04): weather `has_work` 2,289회·평균 361 ms·회당 4,460 블록. 같은 SQL EXPLAIN 교대: 55~96 ms·4,463 블록 → 14~16 ms·253 블록(블록 약 17배↓).
- 변경: 루트·dagster `pyproject.toml`·`uv.lock` 핀 `aefdc869`→`ebae0766`(0.1.0.dev4), `tests/test_common_health_adoption.py` `COMMON_COMMIT`, CI backend policy ref를 Common #108(registry ref·packageTree 고정) head로.

## 2026-12-04 — 포인터 표 제공처 전용 색인 셋 제거(0051), 관리 지도 소스 필터 비용 수용

- 소유자 결정(선택지 1): `ix_weather_current_values_provider_marker`·`marker_provider_current`·`marker_provider_forecast`
  (합 약 3.7 GB, 운영 `idx_scan` 0, 유지 읽기 블록 3,530만)를 지운다. `markers?provider=`를 쓰는 곳은 weather 관리 지도
  소스 필터뿐이고 그 조회가 느려지는 것을 받아들였다. 셋은 마커 metric(약 22%)의 부분 색인이라 색인 쓰기는 마커 행
  8 → 6, 나머지 5 → 5(가중 약 5.7 → 5.2). 이득은 주로 I/O(색인 블록 읽기 약 -13.6%, cache 3.8 GB, vacuum 색인 훑기 약 -22%),
  포인터 upsert 평균(594 ms) 약 10% 개선 추정(미측정).
- 0051: 셋을 모두 모양 검사(빈 임시 표에 원래 정의 + PostgreSQL이 다시 펼친 정의, 둘 중 하나와 같아야 함)한 뒤
  `DROP INDEX CONCURRENTLY`(300초 대기, 0049의 `concurrent_wait`). downgrade는 CIC 재빌드, 추정 필요량이 1 GiB를 넘으면
  운영자 확인 여유 env(`KOR_TRAVEL_WEATHER_0051_DOWNGRADE_FREE_BYTES`)가 필요하다(0050과 같다).
- 시험: 제공처 필터 계획 시험을 "위치로 묶인 색인 범위, 표 전체 훑기 없음"으로 바꾸고, 60개 위치 batch 시험의 제공처
  상한을 360 → 선택 제공처마다 28,800행(60 × 6 metric × 80 시각, 둘이면 57,600)으로 정직하게 적었다. 결과 동일성 단언은 그대로다.
- 리뷰(2인 승인) 반영: 종류 미지정 공개 `markers?provider=`가 위치·제공처 prefix(`logical_point`)로 lateral마다 그 제공처의
  위치 행 전체를 읽던 것을, 관측·실황/예보 두 lateral로 나눠 종류별 마커 부분 색인의 (위치, metric) 범위만 읽게 했다(승자
  규칙 동일 — 시험이 SQL 기준 승자와 비교, 비마커 행·다른 위치를 섞은 60개 위치 fixture에서 상한·Seq Scan 없음). 제공처 둘의
  상한이 fixture 표 전체와 같아지는 시험에 Seq Scan 금지를 더했다. 모양 검사는 `pg_get_indexdef` 전체(이름만 정규화)와
  tablespace·reloptions까지 비교(opclass·WITH 변형 거부 시험), downgrade가 0050의 `indexdef`를 byte 단위로 되살리는 시험.
  운영 alembic이 이미 0049라 0050·0051을 따라잡기 뒤 한 drain 창에서 함께 돌린다(runbook).

## 2026-12-04 — fact 표 identity unique 제거(0050, ADR-108), 제공처 색인 셋은 관리 지도가 써서 보류

- 소유자 승인 두 건 중 하나. `weather_values`의 `uq_weather_values_identity`(일별 파티션마다 약 1.38 GB, 파티션 색인의
  약 절반, 모든 파티션 `idx_scan` 0)를 지웠다. 기본키 `(value_id, known_at)`의 `value_id`가 같은 identity 열의 sha256이고
  쓰는 길(`_resolve_fact_session`)이 hash 입력과 같은 값을 열에 저장하며, trigger가 UPDATE를 막는다 — 그래서 identity가 같은
  행은 기본키가 거부한다. `ON CONFLICT`가 그 제약을 겨누는 곳·`value_id` 없이 넣는 길·다른 hash 버전 모두 없다(`identity_key`는
  첫 commit 이후 그대로). AGENTS.md 규칙에 예외 근거를 달고 ADR-108(불변식 셋)을 썼다.
- migration 0050: 분할 표 unique는 파티션 쪽만 CONCURRENTLY로 지울 수 없어 `ALTER TABLE weather_values DROP CONSTRAINT`(부모·
  전 파티션 ACCESS EXCLUSIVE, catalog 삭제뿐). lock은 시도마다 400 ms(`lock_table` brief, autovacuum만 길게)·2초 쉬고 300초까지
  다시 한다. 파티션은 `PARTITION OF`로만 생겨 이후 파티션에 다시 생기지 않는다(시험). downgrade는 파티션마다 `CREATE UNIQUE
  INDEX CONCURRENTLY` → `ADD CONSTRAINT USING INDEX` → 부모 `ADD CONSTRAINT`(붙이기만, 시험이 `conparentid`로 확인).
- 제공처 전용 색인 셋(`provider_marker`·`marker_provider_current/forecast`, 3.7 GB): 소비자 조사 결과 Map·PinVi·concierge는
  `markers?provider=`를 쓰지 않지만 weather 관리 지도의 소스 필터가 쓴다(`getCompactMarkers(ids, signal, providers, kinds)`).
  지시대로 보류하고 소유자에게 보고했다.
- 리뷰(2인 조건부 승인) 반영: #337(`lock_table` 권한 없는 role의 autovacuum 판정) 위로 merge. downgrade는 추정 필요량
  (색인 × 2)이 1 GiB를 넘으면 운영자가 확인한 여유(`KOR_TRAVEL_WEATHER_0050_DOWNGRADE_FREE_BYTES`) 없이는 거부, 운영 되돌리기는
  앞으로 고치기·이미지만 되돌릴 땐 migrate 생략 또는 `stamp 0049`(runbook). upgrade가 중단된 downgrade의 파티션 사본도 지운다.
  읽기 전용 등식 점검 `scripts/weather_values_identity_audit.py`(`kortravelweather.identity_audit`)와 받아들인 약화(쓰기 길
  우회 시 같은 identity 두 행)를 고정하는 시험을 더했다. ADR-108 채택. 효과는 행당 색인 삽입 10→9, 색인 바이트·WAL 약 절반,
  COPY 시간 10~30% 추정(미측정).

## 2026-12-04 — 보존 정리가 권한 없는 role에서 autovacuum을 못 알아봄 → 만료 partition 연기, 디스크 95%

- 증상(odroid, 읽기 전용 조사): `weather_retention_job` 12-03 `deferred`(`…20261125` 못 뗌), 12-04 `failed`(`overdue
  ['weather_values_20261125']`, `…26`도 못 뗌). dated partition 11/25~12/04(일자당 약 5 GB), 데이터 볼륨 94~95%.
  12-01·02는 정상(`…23`·`…24` drop).
- 정확한 차단: 공용 PostgreSQL 서버 log에 시도마다 `canceling statement due to lock timeout` /
  `LOCK TABLE weather_current_values IN ACCESS EXCLUSIVE MODE` — 12-03 6번(17:18:36~44 UTC, 8초 안), 12-04 12번(두 일자 ×
  6). 같은 시각 그 표에 autovacuum이 돌았다(retention 자신의 포인터 정리가 70만 행을 지워 깨운 것, 1,183~1,627초 걸림).
  마지막 시도 1초 뒤 VALIDATE(3초 상한)가 그 autovacuum을 바로 취소했다(`canceling autovacuum task`).
- 근본 원인: detach는 FK를 떼었다 붙이려 `weather_current_values` ACCESS EXCLUSIVE를 400 ms까지만 기다리고, 차단자가
  autovacuum뿐이면 3초까지 기다리는 예외(L3)가 있었다. 그 판정은 `pg_stat_activity.backend_type`을 읽는데, 2026-09-29 공용
  instance로 옮긴 뒤 앱 role `kor_travel_weather_app`은 superuser도 `pg_read_all_stats`도 아니어서 autovacuum이 NULL →
  `unknown`으로 보였다. 예외가 운영에서 한 번도 열리지 않았고, 조용한 순간 대기(`_await_quiet_tables`)는
  `weather_current_values`를 보지 않아 6번이 8초에 다 소진됐다. 12-01·02는 detach 시점에 autovacuum이 아직 시작 전이었다.
  두 번째 길: 현재값 API 읽기는 projection(ACCESS SHARE)을 쥔 채 fact를 읽으려다 detach의 ACCESS EXCLUSIVE 뒤에 서 lock
  순환을 만든다. deadlock 검사(1초)보다 400 ms가 먼저라 detach가 매번 졌다.
- 수정(`partitions.conflicting_lock_holders`·`lock_table`): `backend_type`이 안 보이면 `usesysid IS NULL`(background)이고
  `ShareUpdateExclusiveLock`을 쥔 세션을 autovacuum으로 본다. 우리를 기다리는(`pg_blocking_pids`) ACCESS SHARE 보유자는
  `WAITING_ON_US`. 차단자가 둘 중 것뿐이면 `ddl_lock_timeout_ms`까지 기다린다. 쓰기 lock을 쥔 채 우리를 기다리는 수집은
  그대로 짧게 물러난다(길게 기다리면 수집이 40P01을 받는다).
- 진척 보장(`repository._escalated_partition_ddl`): 앞 실행이 표시한 일자(overdue 후보)는 짧은 시도가 다 지면 lock마다
  3초까지 기다리는 시도 하나를 더 한다(차단기가 끊겼으면 안 함). 처음 놓친 날은 예전처럼 연기한다(지도 reader 보호).
- 관측: 진 시도의 이유(`sqlstate | 진 문장 | 차단자 종류`)를 `PurgeReport.partition_ddl_losses`·Dagster metadata·경고 문구에
  남긴다. 이번에는 이유가 run 기록에 없어 서버 log를 뒤져야 했다.
- 시험(`tests/test_retention_under_ingest.py`): 진짜 autovacuum(표 단위 비용 지연·naptime 1초)을 권한 없는 role로 보며
  detach lock이 이기는지, 현재값 reader의 lock 순환에서 detach가 이기고 reader가 40P01을 받는지, overdue 일자만 긴 시도를 받고
  진 이유가 남는지. 앞의 둘은 수정 전 코드에서 400 ms에 진다.
- 범위 밖으로 남긴 것: 밤마다 VALIDATE가 projection autovacuum을 취소하고 10분 상한에 져 FK가 계속 `NOT VALID`다. FK를
  없애면 detach가 projection을 잠글 일도 없다 — 별도 결정. 다른 작업(색인 drop migration)과 겹치지 않게 migration은 두지 않았다.
- 운영 따라잡기: [runbooks/weather-retention-catch-up.md](runbooks/weather-retention-catch-up.md).

## 2026-12-04 — `weather_export_attempts` RI 검사 47배 이상치는 PG 18 pg_stat_statements 집계 착시

- 증상(12-03 읽기 전용 측정): `SELECT 1 FROM ONLY weather_export_attempts x ... FOR KEY SHARE OF x`가 83초에 13,362회인데
  export 자식 표 4개 INSERT는 283행·UPDATE 0.
- 원인: PG 18 query jumbling은 relation을 OID가 아니라 이름(별칭)으로 섞는다. RI 문장은 모두 별칭 `x`라, 참조 열 모양
  (attnum 1·varchar 1열)이 같은 FK 검사가 부모 표와 상관없이 한 queryid로 합쳐지고 표시 문장만 처음 등록된
  `weather_export_attempts`였다. 로컬 PG 18.6 재현: `weather_export_attempts`←1행 + 다른 부모(`other_parent(location_id varchar PK)`)←500행
  INSERT → 표시 문장 `weather_export_attempts` 한 행에 calls 501.
- 운영 대조(odroid, 읽기 전용, 22:37→22:46 UTC 약 9분): RI calls +16,995. 같은 모양 FK 자식 `n_tup_ins` 합 +19,332 중
  `weather_values_*`(행마다 `weather_locations`·`weather_source_records` 2회) +18,140, export 수령 표 4개 +87. 누적(11-17 reset 뒤)
  1.93억 회도 export 자식 INSERT 248만과 무관하고 weather_values 적재량과 맞는다. 단기예보 때 두 배가 되는 것도 이 때문이다.
- 결론: export 경로 버그 없음, 코드 변경 없음. 실제 비용은 ingest FK 검사(weather_values 2개 FK)이며 그 문제는 weather_values
  쪽 작업 범위다. 측정 함정을 `docs/architecture/observability.md` "pg_stat_statements로 FK(RI) 검사 세기"에 적었다.

## 2026-12-03 — 5분 특보에 weather run 슬롯 하나 예약(`kortravelweather/capacity=batch`)

- 실측(읽기 전용, odroid 공용 GraphQL, 24시간): 특보 run 218회의 생성→시작 대기 p50 145초·p90 422초·최대 879초(실제 작업
  약 8초). daemon tick은 제시간 — 늦은 것은 큐다. 특보 생성 시점에 weather batch가 3개 이상(location 상한 3이 막음) 106회
  (p50 204초), 공용 전체 5개 이상(전역 상한) 87회, 둘 다 아님 83회(p50 79초 — 큐 dequeue·worker 기동 25~30초 포함).
- 변경: 예약 job(`kma_regional_alert_events_job`·`weather_export_prebuild_job`)을 뺀 weather job 전부에
  `kortravelweather/capacity=batch`(새 `capacity.py`, definitions·detail_state·export_maintenance). 상한 값은 운영 정본 Manager
  registry `hosts.odroid`, 로컬 `deploy/dagster.yaml`은 batch 5(project 6). 시험 `test_capacity_tags.py`.
- 추정 효과: batch ≤ location 상한 − 1이면 location 상한이 특보를 막는 106회가 사라진다. batch를 2로 묶어도 전역 상한이 막는
  경우가 25회(11%) 남는다 — 그때는 priority 10으로 다음 빈 전역 슬롯을 먼저 받는다. 나머지는 "막힘 없음" 분포(p50 약 80초,
  p90 약 270초)로 간다고 본다. 남는 80초는 dequeue·run worker 기동 비용이다.
- 주의(용량): 같은 24시간 weather 비예약 run의 평균 동시 실행은 약 2.24개(run-분 합 ÷ 1440, 포화 상태의 실행 시간)다. batch 2는
  평균 수요보다 작다 — 매시·3시간 수집이 coalescing으로 tick을 건너뛰며 신선도가 떨어질 수 있다. 대안은 location 4·batch 3
  (예약 1 유지, weather 동시 실행 +1). 값은 Manager registry 한 줄이다.
- `address_refresh_job`(common 정의)은 tag를 달 수 없어 예약 슬롯을 드물게 쓴다.
- 운영 리뷰 반영: batch 수요 약 2.21(weather 2.26 − 예약 0.05)이라 batch 2면 coalescing이 매시 tick을 건너뛴다(nowcast·초단기·
  AirKorea·상세 상태가 Map :25/:40 읽기 때 낡음) → 운영값은 weather location 4·batch 3(Manager #676, 전역 5 유지). 매시 특보
  `kma_weather_alerts_job`(batch일 때 큐 p50 502초)도 예약에 넣었다. 남는 위험: transport 3 + weather batch가 전역 5를 채우면 예약
  job도 전역 슬롯을 기다린다(priority로 먼저 받는다).

## 2026-12-03 — odroid 배포 2단계 drain 절차와 code-server CPU 비중 정리

- 실측(읽기 전용): 5분 주기 특보 schedule의 35~90분 공백 8/8이 배포의 code-server 교체와 겹쳤다. 옛 절차가 weather instigator를
  전부 멈춘 채 2시간 `kma_short_forecast_job` 같은 긴 run을 30~50분 기다렸다. odroid CPU 96.5%, code-server `cpu_shares: 4096`이
  공용 daemon(기본 1024)을 4:1로 앞섰다.
- 새 runbook `docs/runbooks/odroid-deploy-drain.md`: transport `dagster-transport-quiesce.py --location kortravelweather_dagster.definitions`로
  pause-long(15분 이하 주기 유지) → drain-long → pause → drain(600초) → apply → restore. odroid 호스트 compose CPU 적용 포함.
- `compose.yaml` code-server: `cpu_shares: 4096` → 기본 비중 + `cpus: 2`(local-dev 사본, prod 정본은 Manager/호스트 compose).
  `deploy/n150.md`의 옛 근거에 뒤집힌 이유를 달았다. 정본 규칙은 Manager `docs/cpu-weights.md`.
- 운영 리뷰(2차): instance 설정은 Manager 렌더 파일과 호스트 파일 `/opt/kor-travel-odroid/config/dagster-shared/dagster.yaml` 두 곳 —
  둘 다 weather 4·batch 3을 넣는다. weather 교체는 언제나 `up -d --no-deps <서비스>`.
- 운영 리뷰 반영: code-server `cpus: 2` 철회(I/O 위주 batch라 상한은 슬롯 점유만 늘린다 — 특보 지연은 큐 대기), weather API 4096
  유지, daemon·webserver 2048은 odroid 호스트 compose 단계로. 원래 STOPPED 세 개(open_meteo 3시간 schedule 둘·native 회수)를
  `--expect-stopped`로 정확히 준다. Codex `apply-when-ready.sh`·`rollout.py`와 동시 실행 금지·사전 검사. `deploy/n150.md`의
  "odroid cgroup v1" → v2 정정.
- 리뷰 반영: 1단계에 남는 sensor(`weather_sync_recovery`·native 회수·export publisher)와 멈추는 sensor(`weather_infrastructure_retry` —
  긴 job까지 겨눔)를 runbook에 적고, `--code-server` 필수·종료 코드 2 = 멈추고 restore를 적었다(transport #346 스크립트 변경과 짝).


## 2026-12-03 — 건너뜀 신호 `ktw_sync_skipped`·`KorTravelWeatherCredentialMissing`, 0046 시험(#329 후속)

- #329 검증 리뷰 후속. 수집 정지 경보가 의도된 건너뜀을 살아 있음으로 세면서, 운영 key를 잃어 run 없이 건너뛰는
  상태가 조용해졌다. API가 같은 snapshot에서 `ktw_sync_skipped{provider,dataset,reason}`(마지막 생존 신호가 건너뜀이면
  1)을 내고, `KorTravelWeatherCredentialMissing`(주의)이 `credential_missing` 24시간을 창(`offset 24h` + 그 사이 다른
  reason 없음)으로 본다. 중기 target 없음은 울리지 않는다.
- `sync_state_snapshot`이 조회에 쓴 `now`·`window_start`를 돌려주고(`SyncStateSnapshot`) API가 그대로 쓴다. 다시
  `kst_now()`로 계산하면 창 경계가 조회와 어긋났다.
- 0046 색인 조건 검사를 정확히 `('success','partial')` 집합으로 좁혔다(PostgreSQL이 펼친 `= ANY (ARRAY[...])`를
  해석; 순서 무관, 다른 상태·OR가 끼면 충돌). 0043과 같은 시험: 왕복·create_all 선생성 유지·INVALID 재빌드·정의 충돌.
- Manager 후속: 이 PR merge commit 배포 뒤 규칙 사본을 그 commit으로 올린다(새 규칙 하나). 배포 전 사본은 series가
  없어 조용하다.

## 2026-12-03 — 수집 정지(collection stalled) 경보, 청정넷 warn drift를 metric으로

#328이 남긴 두 공백을 닫는다(#329, 정확성·운영 리뷰 반영).

- **수집 정지**: 상태 경보(`ktw_sync_failing`)는 끝난 run이 실패해야 울려, run이 아예 생기지 않는 정지(schedule·daemon·
  code-server 멈춤)는 조용했고 48시간 뒤엔 pair가 사라졌다. API가 켜진 provider의 정규 수집마다
  `ktw_sync_last_success_age_seconds`(마지막으로 살아 있던 때 — success·partial run **시작** 또는 의도된 건너뜀 — 뒤
  초)와 `ktw_sync_stall_threshold_seconds`(정규 tick 최대 간격 × 3, 최소 90분)를 낸다. 표의 정본은
  `kortravelweather.sync_freshness.SCHEDULED_DATASETS` 하나이고 Dagster 시험이 실제 schedule의 job·cron과 맞춘다.
  `KorTravelWeatherCollectionStalled`(주의, `for: 5m`, `keep_firing_for: 15m`)는 두 gauge를 비교만 한다.
- 리뷰 반영: (1) credential 없는 외부 provider(compose 기본값이 key 없이 weatherapi·openweathermap을 켠다)와 중기 지역
  target 없는 중기예보는 run 없이 건너뛰어 영영 울릴 뻔했다 — Dagster가 그 판단 지점에서 `weather_sync_skips`에
  건너뜀을 덮어쓰고(새 표, run 행이 아니라 export·상태 조회와 무관) 살아 있는 것으로 센다. (2) KMA partial은 정상이라
  살아 있는 것으로 센다(partial index 0046). (3) 시작 시각 기준 — 단기예보 p50 115분·최대 236분 run이 여유를 먹지
  않는다. 하한 30→90분 — 5분 발표 관측이 daemon CPU 포화로 8일에 9번(35~90분 공백) 울렸다. (4) 7일 넘게 꺼졌다
  다시 켠 provider는 옛 성공이 아니라 켠 시각부터 센다. (5) 상태·정지 조회를 한 transaction·5초 한 예산으로, 첫 run
  조회는 필요할 때만. (6) 청정넷 counter는 WARNING만 세고(raise 모드 ERROR 중복 방지) 겹치는 fetch는 handler 하나를
  공유한다. (7) catalog 시험은 분류되지 않은 schedule에서 실패한다.
- 조회 비용: 1년치 합성 `weather_sync_runs` 약 17만 행, 18 pair에서 snapshot 전체 5~8ms(살아 있는 run 조회 실행
  0.2ms, index-only).
- **청정넷 측정값 key 공백**: 늘 warn인 청정넷 client의 라이브러리 drift WARNING을 fetch 동안 `krforest` logger
  handler가 `ktw_provider_schema_drift_total{python-krforest-api,krforest_dust}`로 센다. logging 설정이 그 logger를 꺼
  두었으면(전체 시험에서 실제로 그랬다) 그 동안만 켜고 상위 전파는 막는다. 기존 `KorTravelWeatherProviderSchemaDrift`가
  그 run 뒤 45분 울린다. 지역 원천 code-server는 import 때 네 원천의 drift counter를 0으로 내보낸다.
- Manager 후속: 이 PR의 merge commit이 odroid에 배포되고 `/metrics`의 `ktw_sync_last_success_age_seconds` series 수가
  켜진 pair 수와 같고 모두 임계 아래인 것을 확인한 **뒤** 규칙 사본을 그 merge commit으로 올린다. `CollectionStalled`는
  `critical_alertnames`에 넣지 않는다.

## 2026-12-03 — krforest·krex pin 형식 변경 감지판, sync 실패 경보를 상태 경보로

모든 python-*-api에 형식 변경(schema drift) 감지가 들어갔다(필드→원천 키 표, `verified` 표시, 모든 행에서 키가
사라질 때만 실패, 미검증 필드는 경고만, `schema_drift="raise"|"warn"` 기본 raise, `retryable=False`). weather가 쓰는
다섯 라이브러리 중 kma `666ad76`·airkorea `62f9b31`·khoa `008f65e`는 이미 감지판 main이고, 남은 둘을 올렸다.

- python-krforest-api `70814c9` → `b9435e0`(#16): 산악기상·청정넷 측정·관측소 표는 2026-12-02 page 1 실측 검증(`live`).
  `totalCount>0`인데 그 page 범위가 비면 `ForestParseError(failure_kind="envelope")` — warn 모드에선 경고로 낮아진다
  (산악기상 `obsid` 단건 quirk는 늘 경고). apis.data.go.kr URL https화. weather가 쓰는 API의 깨는 변경은 없다.
- python-krex-api `989dfeb` → `c5b3160`(#22·#23): 휴게소 날씨(0508) 표 187행 실측 검증. 성공 코드·양수 건수인데
  선언 범위 page가 비면 `KrexSchemaDriftError(code="ENVELOPE_DRIFT")`이고 **warn 모드에서도 예외다** — 비상 끄개가
  덮지 못한다. #22(휴게소 표준데이터 새 필드 이름)는 weather가 쓰지 않는다.
- 산악기상 `ForestClient`와 dagster `KrexResource`는 비상 끄개 `KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE`(기본 raise)를
  `schema_drift=`로 넘긴다. **청정넷 `ForestClient`는 늘 warn**이다: 측정값 key는 값이 비면 key째 빠지는데(라이브러리
  표 주석) 검증 표본은 page 1 20행뿐이고, weather는 가장 최근 시각만 담긴 마지막 page(1~1000행)부터 읽는다. 그 page의
  3행 이상이 모두 같은 값(pm01·avoc_* 등)을 비우면 raise에선 run 전체가 실패한다. 청정넷은 선택 원천이라 거짓 실패보다
  경고 쪽이 덜 위험하다. 라이브러리가 측정값 key를 미검증으로 내리면(별도 라이브러리 PR) 끄개를 따르게 되돌린다.
- 실패 경로: 지역 원천은 `is_schema_drift`로 분기하지 않는다(그건 kma·airkorea 격리용). 어떤 예외든 run을 failed로
  닫고, 네트워크 계열만 Dagster가 재시도한다(`transient_retry`). 시험이 drift·envelope 예외가 일시 오류가 아님을 고정한다.
- `ktw_provider_schema_drift_total`은 원래 weather 자체 검사(`report_schema_drift`)만 셌다. 이제 지역 원천 수집 시도
  (`_regional_source_attempt`)가 라이브러리 형식 변경(`*SchemaDriftError`, krex `ENVELOPE_DRIFT` 포함)으로 실패할 때도
  센다. krforest envelope(`ForestParseError`)은 형식 변경으로 보지 않는다 — AirKorea envelope(`AirKoreaParseError`)과 같은
  규칙(게이트웨이 오류 페이지일 수 있다). warn 모드의 라이브러리 drift는 여전히 metric에 안 잡히고 logger 경고뿐이다.
- **sync 실패 경보를 상태 경보로**(소유자 결정, 리뷰 2 item 4): 예전 `KorTravelWeatherSyncFailed`는
  `increase(ktw_sync_runs_finished_total{status=~"failed|partial"}[15m])`라, 같은 원인이 이어져도 매시 실패 run마다
  울렸다 풀렸다 했다. 이제 API가 매 scrape `weather_sync_runs`(최근 48시간)에서 provider/dataset별 가장 최근에 끝난 run을
  읽어 `ktw_sync_failing{provider,dataset,cause}`(failed·partial이면 1, 성공이면 0)를 내고 경보는 그 값 1을 본다. `cause`는
  run 오류 앞에 붙인 원인 서명 `[예외클래스:failure_kind|code]`(`kortravelweather.sync_failure`)라, 원인이 바뀌면 새 경보,
  성공하면 풀린다. 서명은 지역 원천 실패에만 붙이고(그 밖은 `unclassified`, partial은 `partial`), 조회가 실패해 sample이
  빠지면 `KorTravelWeatherSyncStateUnknown`(30분)이 잡는다. `KorTravelWeatherProviderSchemaDrift`에도 "cause가
  `*SchemaDriftError`인 실패 상태" 갈래를 더해 지역 원천의 이어지는 형식 변경이 매시 울렸다 풀리지 않게 했다.
- 지역 원천 fetch 실패 기록(W4 off 경로)의 중복 제거(같은 오류 문자열이면 건너뜀)를 없앴다. 실패마다 failed run을
  남긴다(감사 기록, 마지막 메시지가 보인다) — W4 경로와 같다. 건너뛰면 마지막 failed run이 48시간 창 밖으로 밀려나
  성공 없이 상태 경보가 풀린다(델타 리뷰 High, 49시간 회귀 시험). 같은 원인의 재경보는 상태 경보가 막는다.
- `KorTravelWeatherSyncFailed`·`KorTravelWeatherProviderSchemaDrift`에 `keep_firing_for: 15m`: scrape 하나가 빠져도
  (상태 조회 5초 timeout, API 재시작) 풀렸다 다시 울리지 않는다. 운영 Prometheus는 Manager 2.53.1·3.5.0(≥2.42 지원),
  둘 다 `promtool check rules` 통과. 대가는 성공·원인 변경 뒤 옛 경보가 15분 더 켜지는 것.
- 청정넷 warn이 라이브러리의 빈 page(envelope) 검사까지 경고로 낮추므로(운영 리뷰 F2) weather가 직접 막는다:
  관측소 목록이 비거나 이어지는 page가 비면, `totalCount` 안의 측정 page가 비면(가장 최근·중간 page 모두 — 오래된
  시각이 조용히 잘리지 않게) `DustPageEmpty`(`failure_kind="empty_page"`)로 실패한다. 게시한 값이 0건인 청정넷 run은
  `NothingPublished`로 failed다(예전엔 success + `produced_nothing` 로그 경고뿐 — 513개 관측소 사고와 같은 모양).
- 받아들인 공백: 청정넷 측정값 key 하나(pm01 등)가 원천에서 사라져도 다른 값이 게시되면 run은 success이고 그
  값만 빠진다. 잡는 경보가 없다(`ValuesMissing`·`ValuesInvalid`는 KMA 전용) — krforest logger의 drift WARNING이
  유일한 신호다.
- 배포 직후 예상 동작: 최근 48시간 안의 마지막 run이 failed·partial인 provider/dataset(끈 provider 포함)은 곧바로
  `cause="unclassified"`(서명 이전 run) 또는 `partial`로 `KorTravelWeatherSyncFailed`가 울린다 — 정상이다. 다음
  성공 run이나 48시간 경과로 풀린다.
- 공용 정책 ref `73761c5d` → `b9971a00`(registry에 krex `c5b31609`가 있다; transport #324와 같은 방식). vworld는
  common이 쓰는 `3b174abe` 그대로. 로컬 `check_versions.py --strict-python-application` failing=0, promtool test 통과.
- 배포 뒤 확인: `krforest_mountain_job`·`krforest_dust_job`·`krex_restarea_job`을 한 번씩 수동 실행해 각 dataset의 최신
  `weather_sync_runs.status`가 success인지, `ktw_provider_schema_drift_total`이 0인지, Dagster 로그에 `krforest`·`krex`
  logger의 drift WARNING이 없는지 본다(청정넷은 warn이라 WARNING만 남는다). API `/metrics`에 `ktw_sync_failing`·
  `ktw_sync_state_pairs`가 나오는지도 본다.

## 2026-12-02 — provider 응답 형식 변경(schema drift) 감지

배경: 휴게소 표준데이터가 필드 이름을 바꿨는데 python-krex-api가 옛 이름만 읽어 6주간 노선·방향이 None이었다
(python-krex-api#22). 같은 부류를 이 저장소가 원천 키를 직접 읽는 곳에서 막는다. 규칙은
`docs/architecture/provider-contract.md` "형식 변경 감지".

- `ProviderSchemaDriftError`(`code="schema_drift"`)와 `check_schema_drift`/`is_schema_drift`를 `providers/base.py`에
  더했다. 외부 9종은 metric 표를 모듈 상수로 올리고 응답마다 검사한다. KMA 중기예보(`wf*`·`rnSt*`·`taMin*`·`taMax*`)와
  기상특보 행도 같다.
- 실제 응답 표본 10개를 `tests/fixtures/provider_responses/`에 남겼다(open_meteo·openweathermap·weatherapi·
  visual_crossing·wttr_in, KMA getMidLandFcst/getMidTa). 키가 있는 provider만, 읽기 전용 GET 한두 번.
- KMA 중기예보 18시 발표가 5일부터인 것(`wf5Am`~`wf10`, `taMin5`~`taMin10`)은 공백이 아니라 설계다
  (`export_mid._mid_first_day`). 실측(2026-12-02, 격자 60,127): 단기 17·20시 발표는 시간별 D+4 24시까지,
  TMN/TMX D+1~D+4, 05시 발표는 D+3 24시까지. 그래서 중기 형식 검사는 날짜별 키가 아니라 키 묶음 단위다.
  새 범위 키 `taMin5Low/High`·`taMax5Low/High`는 `TMN_LOW`/`TMN_HIGH`/`TMX_LOW`/`TMX_HIGH` fact로 읽는다(export
  증명 포함·필수 아님, Map 중기 reader는 TMN/TMX만).
- 표본 대조로 찾은, 이미 어긋나 있던 해석을 고쳤다.
  - wttr.in·weatherstack: `observation_time`은 UTC인데 지역 시각(Asia/Seoul)으로 읽어 현재 관측 시각이 9시간
    이르게 찍혔다. wttr.in j1에는 `localObsDateTime`도 `nearest_area[].timezone`도 없다. 둘 다 운영 schedule 밖.
  - OpenWeatherMap 현재 날씨: 강수는 `rain.1h`인데 예보의 `rain.3h`를 읽어 PRECIP가 붙은 적이 없었다.
  - AccuWeather 시간별 예보: `Temperature.Value` 모양인데 현재 관측 경로(`Temperature.Metric.Value`)만 읽어
    기온·체감·풍속이 없었고, details=true가 없어 바람·습도도 오지 않았다. key가 없어 실측은 못 했다(문서 기준).
- 실패 경로(리뷰 반영): 검사는 응답 하나 단위라 한 격자·위치·발표관서의 이상한 응답은 그곳만 건너뛰고
  세며, 서로 다른 5곳에서 나오면 그 run을 실패시킨다(외부·KMA 초단기/단기·특보). KMA 중기는 바로 실패.
  AirKorea는 라이브러리 형식 변경이면 받은 묶음을 게시하고 측정 run을 실패시키고, 형식 변경이 아닌
  `AirKoreaParseError`(게이트웨이 오류 페이지 등)는 종전처럼 묶음별 `request_error`. 지역 원천은 W4가 꺼진
  배포에서도 run 행 생성 전 fetch 실패를 failed run으로 남긴다(같은 원인 연속은 한 번, 일시 오류는 마지막 재시도만).
- `ktw_provider_schema_drift_total{provider,dataset}`와 경보 `KorTravelWeatherProviderSchemaDrift`(`for:` 없음).
- 비상 끄개 `KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE=raise|warn`(기본 raise): weather 자체 검사와 kma·airkorea·khoa
  client의 `schema_drift`에 같이 쓴다. python-khoa-api pin `9c952bb` → `008f65e`(#16 형식 변경 감지, `schema_drift` 인자).
- 실측 표본이 없는 표(tomorrow_io·weatherbit·weatherstack·accuweather)는 경고만. AccuWeather 단위(`C`·`km/h`) 검사.
- 강수 누적 구간을 metric 이름에 적는다(OWM 1시간/3시간, Open-Meteo 15분/1시간), OWM `snow.1h/3h` → `SNOW`.
- 중기 기온 범위는 `low <= 기준값 <= high`이고 자리표시 0이 아닐 때만 낸다(실측 8~10일 `Low=0`).
- wttr `localObsDateTime`은 `%Y-%m-%d %I:%M %p`로 읽고, UTC 시계는 관측을 미래로 두지 않는다(15분 넘으면 전날).
- 저장 raw 재정규화의 형식 변경은 export에서 `ExportArtifactError`(그 원천만 거절)다.
- **동작 변경**: KMA 초단기·단기의 모르는 category는 run 실패가 아니라 `unknown_category`로 세고 건너뛴다.
- python-kma-api pin `8995d87` → `666ad76`(#35 형식 변경 감지).

## 2026-12-02 — `python-airkorea-api` 복사본을 걷어내고 외부 라이브러리 SHA pin으로

소유자 결정(2026-12-02): weather는 `packages/python-airkorea-api` 복사본 대신 다른 provider client와 같이
<https://github.com/digitie/python-airkorea-api>를 git SHA로 고정한다.

- 복사본은 최초 구축(`dc267532`) 때 들어와 `6b5580ec`(upstream `fc5c009`)·`39a4781b`(upstream `8a43798`, PR #11)로
  손으로 두 번 갱신됐다. 동기 절차는 문서에 없었고, `README.md`는 옛 커밋(`9b00dd6`)을 가리키고 있었다.
- 갈라짐 확인: `src/airkorea` 15개 파일은 upstream `origin/main`(`8a43798`)과 줄 끝만 다르고 내용이 같다.
  복사본에만 있던 것은 `tests/__init__.py`(weather pytest가 그 tests를 수집하지 않으므로 불필요)와
  `WEATHER_VENDOR.md`, 그리고 upstream보다 오래된 문서 4개뿐이다. upstream으로 옮길 코드는 없었다.
- pin은 `62f9b316c68060ead7ba6ee30f53d04ef6d25aef`(upstream main, python-airkorea-api#12 형식 변경 감지 포함).
  import 이름 `airkorea`는 그대로라 adapter 코드는 바뀌지 않는다. `deploy/Dockerfile.python`의 복사본 COPY와
  `[tool.uv.sources]` path 항목을 지웠다.
- #12의 호환성 변화 확인: `unhealthy_stations()` 반환 모델 변경 — weather는 호출하지 않는다. raw `call()`/`iter_pages()`
  envelope 엄격화 — weather는 이 둘을 직접 쓰지 않고 `stations`·`sido_measurements`·`latest_station_measurement`·
  `parse_measurement`만 쓴다. 이 경로의 새 예외(`AirKoreaSchemaDriftError`, envelope `AirKoreaParseError`)는 지금
  `airkorea_weather`에서 시도 묶음·측정소 단위 `request_error`로 잡힌다. drift를 run 실패로 올리는 처리는 별도
  형식 변경 감지 PR(`fix/provider-schema-drift`)에 있다.

## 2026-12-02 — ADR-107 PR #324 리뷰 반영

- `/resolve`가 공개 `/v1/weather/resolve`와 같은 원천 집합(가장 가까운 측정소 + `max(5 km, d+5 km)` 안 격자)을
  `sources`로 내고 부분별 선택을 더한다. 전에는 기준이 가장 가까운 아무 위치라 격자가 측정소보다 가까우면
  측정소(PM10·PM2.5)가 `source_location_ids`에서 빠졌다. 위치 값에 `station`, 세대에 측정소 GEO 키를 더했다(writer가
  catalog `measurement_point`로 채움). DB 경로는 공개 경로의 `_resolve_anchor`를 그대로 쓴다. Valkey 단계 1초 상한,
  후보 값 읽기는 부분 전체를 한 pipeline으로.
- 교체 스크립트 호출이 연결 오류로 끝나면 포인터를 다시 읽어 새 세대가 이미 지금 세대면 성공으로 본다(전에는 살아
  있는 새 세대를 지울 수 있었다). 포인터도 못 읽으면 키를 build TTL에 맡긴다.
- sweep은 TTL 없는 키만 지운다(grace 중 세대를 값이 같은 확인 run이 끊던 문제). meta가 깨지면 그 데이터셋은 없는
  것처럼 다룬다(`/status`·`/resolve` 500 대신).
- writer 잠금 TTL = run 상한 1,200초 + 300초. 상한보다 오래 쥔 잠금은 `locked_stale`로 run 실패.
- DB 경로가 활성 provider를 export 선택과 같은 규칙으로 적용하고, 신선도를 이 위치 값의 가장 늦은 `known_at`(일별
  요약은 checkpoint)으로 계산한다. 값이 없으면 `freshness=null`.
- `sections`·`forecast_styles` 빈 목록 422, `forecast_from`에도 15일 상한, batch `missing`에 `feature_id: null`.
- 관측 writer를 Map W2 1분 뒤 :26·:41로 옮겨(공통 규칙상 priority 10) 배지와 팝업이 같은 승인 관측을 본다.
- runbook: 비밀 값 생성(`openssl rand -hex 32`), PinVi env 이름, argv에 비밀 없는 확인, digest 확인, 되돌리기 순서.

## 2026-12-02 — 소비자 상세 상태 Valkey와 `/v1/service/weather/*`(ADR-107)

소유자 결정(2026-12-02): PinVi 상세 날씨는 PinVi 서버가 weather에서 직접 읽고(Map ADR-135, PinVi ADR-086), weather가
그 읽기를 위한 자기 Valkey를 갖는다. Map `weather.daily_summaries`는 Map에서 퇴역한다.

- writer(`detail_builder`)는 API와 같은 export reader(`export_reader_factory.build_export_reader`로 라우터에서 떼어냈다)로
  W1·W2·W3(네 style)·W5(14일)를 끝까지 읽어 위치별 JSON을 데이터셋 세대로 쓴다. Lua 하나로 포인터를 바꾸고 지금·직전 밖의
  세대 키를 `UNLINK`한다(Map 세대 누수 대응). 값 digest가 같으면 `checked_at`만 바꾼다. 채워진 세대를 빈 집합으로 바꾸면
  거부한다(외부 예보 제외).
- API는 데이터셋마다 Valkey(writer 지연 3시간 이내)→DB(`detail_fallback`)→늦은 Valkey 순으로 고르고 `served_from`을 싣는다.
  응답은 Map W7 묶음에서 `feature_id`만 뺀 모양이다. 특보는 요청할 때만 DB에서 읽는다.
- 인증은 새 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN`(header `x-kor-travel-weather-service-token`), admin token 불가,
  production 미설정 404. Dagster job 둘(:18·:48, priority 5)은 Valkey·export가 설정된 곳에서만 run을 만든다.
- 새 schema 이름은 모두 `Detail` 접두다(기존 `LocationOut`과 겹치면 FastAPI가 기존 component 이름을 바꾼다). OpenAPI는
  경로 셋·schema 추가만이다.

시험: `tests/test_detail_state.py`(순수 규칙·DB 경로 변환·token 규칙), `tests/test_detail_store.py`(실제 Valkey: 세대 교체·
sweep·unchanged·refused·잠금·CAS 충돌·옛 버전 정리), API `test_service_weather_detail.py`(token·DB 경로·writer→Valkey 왕복에서
export W2·DB 경로와 값 대조·W5 세 구간 대조·writer 지연/Valkey 장애 시 DB·resolve·ETag 304·OpenAPI), Dagster
`test_detail_state_job.py`. CI python job에 Valkey service(Map과 같은 digest)를 더했다. 운영 Valkey 기동·메모리 실측은 남았다.

## 2026-12-01 — 보충 gate는 정규 tick 뒤에 만들어진 run만 센다(단기예보 보충 run이 다음 정규 tick을 합침)

#322 배포(odroid, pause 약 11:01–11:25 KST)로 단기예보 11:15 정규 tick이 기록 없이 빠졌다. 08:15 run은 10:27에
끝났으므로 12:15 보충 tick이 11시 발표분 run을 만든다. 그런데 단기예보 run은 2시간 안팎(11-30 23:15·12-01
02:15·05:15·08:15 run이 1시간 43분~2시간 12분)이라 이 run이 14:15 정규 tick까지 돌면 coalescing이 14:15를 합친다.
#322의 gate는 "정규 tick 때 진행 중이다가 그 뒤에 끝난 run"을 실행한 것으로 보았으므로 15:15·16:15 보충도
건너뛰고, 14시 발표분은 17:15 정규 tick까지 수집되지 않는다 — 보충이 없었다면 14:15에 받았을 자료다.

gate는 이제 마지막 정규 tick 뒤에 만들어진 run만 센다(`RunsFilter(created_after=)`). 14:15가 합쳐지면 15:15 보충이
14시 발표분을 받는다(1시간 늦음). 정규 tick마다 run은 여전히 하나다. 중기예보·보존 정리 run은 짧아 다음 정규 tick과
겹치지 않으므로 동작이 같다. 규칙은 [Dagster boundary](architecture/dagster-boundary.md#놓친-정규-tick-보충).

시험: `test_schedule_catch_up.py`의 진행 중 run 판정을 "세지 않는다"로 바꾸고 12:15 보충 run·14:15 합침·15:15 보충
시나리오를 고정했다. 조회 조건은 `created_after`(UTC)다.

## 2026-12-01 — 배포 pause로 놓친 정규 tick 보충(단기·중기예보·보존 정리)

2026-11-30 odroid 배포 두 번(16:00–17:59, 19:47–20:16 KST) 동안 weather schedule tick이 기록 없이 빠지고 재개
뒤에도 실행되지 않았다. 처음에는 code server 재시작 중 연결 실패로 보았으나, Dagster `instigators` 행(10월 생성)의
`start_timestamp`가 모두 재개 시각(20:16:07, transport는 21:52)으로 바뀌어 있었다. 배포 절차의 Weather
schedule·sensor pause → 재개가 원인이고, Dagster는 다시 켠 schedule의 멈춘 동안 tick을 따라잡지 않는다(설계 동작).
데몬의 schedule 평가는 19:47:50에 멈췄고 code server 연결 실패 로그(19:58–20:06)보다 앞선다.

단기예보·중기예보·보존 정리 schedule마다 같은 job의 보충 schedule `<정규 이름>_catch_up`을 더했다
(`schedule_catch_up`, `definitions.MISSED_TICK_CATCH_UPS`). 보충 tick은 마지막 정규 tick 뒤 그 job의 run이 하나도
없을 때만 run을 만든다. 실패·취소 run은 실행한 것으로 보고(지역 원천의 SUCCESS 기준 보충과 다르다), 정규 schedule이
멈춰 있으면 보충하지 않는다(운영자가 일부러 끈 수집을 대신 돌리지 않게). 정규 cron에
보충 시각을 섞지 않은 것은 Manager plane watchdog의 "k주기 동안 성공 없음" 창(cron 최대 간격 × 3 + 30분)이 단기예보에서
9.5→3.5시간으로 줄기 때문이다. 매시·더 잦은 schedule과 외부 provider sweep은 넣지 않았다. 규칙·제외 이유는
[Dagster boundary](architecture/dagster-boundary.md#놓친-정규-tick-보충).

시험: `test_schedule_catch_up.py`(보충 schedule 정의·정규 cron 불변·모호한 보충 거부·자정 넘는 정규 tick·gate의
생성/종료/tag 갱신 판정·정규 schedule 정지 존중·실제 run/schedule storage·실제 보충 schedule 평가), 우선순위 주기 계산
(`test_run_priority.py`)은 보충 schedule을 건너뛴다. 이 변경을 배포하면 새 schedule 세 개가 기본 RUNNING으로 켜진다.

## 2026-11-28 — export 사전 구성 용량: Manager가 odroid weather 4·전역 6 반영(W-EXPORT-PREBUILT-CAPACITY)

소유자가 odroid 공용 Dagster의 weather `dagster/code_location` 상한 3→4와 `max_concurrent_runs` 5→6을 승인했다.
Manager PR #657(머지 `4f7ede8`, Manager ADR-69)이 `config/docker-targets.yml` `hosts.odroid`만 바꿨다(transport 3·geo 1,
n150 불변). 우선순위 10 예외는 Manager `docs/dagster-tenant-fairness.md` §3에 기록됐다. 시뮬레이션 예상 적중은 29%(시작 지연
p75 42초)다. 받아들인 위험은 odroid 부하(실측 load 21~27)·weather code-server 메모리(2.5 GB를 최대 4 run이 나눔)·provider
동시 호출이다. 운영 적용은 소유자가 Manager 설치와 plane 수렴으로 한다 — 적용 뒤 확인은
`W-EXPORT-PREBUILT-CAPACITY-DEPLOY-20261128`.

## 2026-11-26 — export 사전 구성 job 우선순위 10(소유자 결정 W-EXPORT-PREBUILT-TIMING (a))

소유자가 (a)를 골랐다: cron `23,38`은 그대로 두고 `weather_export_prebuild_job`의 `dagster/priority`를
0→10으로 올린다. 바꾸기 전에 odroid 공용 Dagster를 읽기 전용으로 쟀다(11-25 12:00 ~ 11-26 08:00 KST,
run 1,157개·사전 구성 34개, GraphQL·daemon 로그·instance 설정).

- 운영 instance는 Manager 공용 설정이다: `max_concurrent_runs` 5, `dagster/code_location` 상한 weather 3,
  `dequeue_interval_seconds` 30. 이 저장소 `deploy/dagster.yaml`(10·project 6)은 compose 배포용이다.
- 사전 구성 생성→시작 = queue 대기 p50 84초(20~5,729초) + launch·기동 22~33초. schedule tick 지연은 없다.
  막는 것이 없어도 tick 30초·직렬 launch(1 run p50 18초) 때문에 45~60초가 바닥이다.
- 120초를 넘긴 16번은 상한이 찬 동안 기다렸다(생성 시점 weather 3 찬 것 7번, instance 5 찬 것 5번,
  2번 겹침). 풀릴 때 생성이 앞선 0 run(단기예보 정리)과 5·10 run이 먼저 나갔다.
- 같은 이력의 coordinator 재현 시뮬레이션: 0→10이면 생성→시작 p75 402→189초·최대 5,742→579초,
  예상 적중 18%→19%. 5는 꼬리가 덜 준다(최대 1,272초). weather location 4 + instance 6이면 우선순위와
  무관하게 29%. 다른 job queue 대기는 바뀌지 않았다.

바꾼 것: `export_prebuild.RUN_PRIORITY = "10"`(job tags), `JOB_PRIORITIES`를 `PRIORITY_REALTIME`으로.
`tests/test_run_priority.py`는 `OWNER_EXCEPTIONS`로 이 예외만 허용하고 주기 45분·값 10을 고정한다.
`tests/test_export_prebuild_job.py`가 job·run tag 10, cron 유지, schedule tag 비움을 본다. 남은 일:
배포 뒤 수용(`W-EXPORT-PREBUILT-ACCEPT-20261126`), 용량은 Manager 결정(`W-EXPORT-PREBUILT-CAPACITY-20261126`),
Manager `docs/dagster-tenant-fairness.md`에 예외 기록.

## 2026-11-25 — export 정리 job GC의 간헐 `statement_timeout`: 참조 판정 묶음 64개·상한 시 반감

odroid `weather_export_maintenance_job` 11-25 12:52~21:52 KST 9 run 중 4 run(14:52·18:19·20:52·21:52)이
`export 정리 실패(gc:statement_timeout)`로 끝났다(18:19는 `retire:statement_timeout`도). 실패 run은 모두
`gc_calls=0` — 첫 GC 호출의 첫 문장에서 끝났고 run 시간은 9~38초였다. 성공 run은 78~348초.
PostgreSQL 로그의 취소 문장(05:53:00Z·09:20:04Z·11:52:54Z·12:52:51Z)은 모두 256개 후보의 참조 판정
(`SELECT gc_candidates.digest FROM (VALUES …)`, `live_artifact_digests`, 문장 상한 3초)이었다. 목록
문장(15초)·삭제 문장(5초)이 아니고, A3 사전 구성 표(0044)와도 무관하다(GC는 그 표를 읽지 않는다).

- pg_stat_statements(11-17 이후): 판정 문장 4,980회, 평균 0.93초·표준편차 0.63초·완료 최대 3.56초,
  호출당 평균 752 block 디스크 read. 취소된 문장은 집계에 없다.
- 첫 묶음은 created_at 순으로 가장 오래 살아남은 artifact(11-17~11-24 생성, 현재 head 등이 보호)라
  generation·snapshot 행이 cache 밖이다. 같은 묶음의 읽기 전용 EXPLAIN ANALYZE 1.67초(디스크 read
  2,199 block, 계획 115ms). generation_chunks 참조는 digest당 1~3행뿐이라 계획 문제가 아니라 IO다.
  같은 시각 checkpoint가 1GB WAL마다 6~13분씩 쓰고 있었다(`write=362~809 s`).
- 18:19 run의 퇴역 실패(30초 상한)는 DB 전체가 느렸던 구간이다(08:40Z·09:18Z에 다른 export 문장도
  취소됐다). 퇴역 문장은 평균 1.0~1.2초·완료 최대 20.5초이고 이번에 바꾸지 않았다.

바꾼 것: 정리 job의 참조 판정·삭제 묶음을 256→64(`GC_REFERENCE_BATCH`)로 줄였다(판정 비용이 digest
수에 비례하므로 약 1/4). 문장 상한(SQLSTATE 57014)에 걸린 묶음은 rollback돼 소비되지 않으며, scan의
묶음을 그 묶음의 절반(최소 8, `MIN_REFERENCE_BATCH`)으로 줄여 같은 후보를 다시 판정하고
`gc_statement_timeouts`에 센다. 8개 이하 묶음의 상한과 다른 SQL 오류는 그대로 올라가 run이 실패한다.
판정 문장 상한 3초·guard 대기·목록 문장 상한은 그대로다. 묶음만 줄인 호출도 진척으로 보아 같은 run의
다음 호출이 잇는다. `tests/test_export_maintenance.py`가 실제 PostgreSQL 57014 취소로 수정 전 실패
(`gc:statement_timeout`)를 재현하고, 수정 뒤 150개 orphan을 모두 지우는 것과 최소 묶음 실패를 고정한다.

배포 뒤 볼 것: run 성공률, `gc_statement_timeouts`(0이 정상), `gc_calls`·`gc_deleted`(묶음이 작아져
호출당 지우는 수가 줄었는지), PostgreSQL 로그의 `gc_candidates` 취소.

## 2026-11-24 — Map 호출 검토 이행 정리(A1~A9·L1~L8·B1~B12)

[Map 호출 검토](reports/2026-11-24-map-call-performance-review.md)의 개선 항목이 하루 동안 여러 작업자 PR로
모두 머지됐다. 항목별 PR·머지 commit·남은 일은 그 문서 §9가 정본이고, 여기에는 묶음만 적는다.

- export(경로 A): A1 #290(cursor 상태 판정 snapshot당 1회), A5·A6 #295(예보 첫 페이지 재사용·끊긴 요청 취소 499),
  A2 #299 + map #1550(내용 ETag·본문 읽기 전 304), A3 #301(W2 current 표준 페이지 사전 구성, migration 0044,
  `weather_export_prebuild_job`), A4·L8 #305(freeze를 읽기 전용 선택 RR과 짧은 발급 TX로 분리).
- Map 쪽 A7·A8·A9는 map #1542(다른 작업자): current 상한 600초(임시)·상류 미준비 건너뛰기, `weather.export_read`
  동시성 1·발화 분리, stale tag와 나이 기준 실패.
- 쓰기·lock: L1~L3 #292(야간 파티션 DDL lock 구간), L4~L7 #297(keyset 정리·수집 문장/유휴 상한·payload defer·
  migration `lock_timeout`).
- 관리 지도(경로 B): B1·B2·B4·B5 #294, B3·B9·B10·B11과 공개 읽기 `lock_timeout` 2초 #300, B6·B7·B8·B12 #304,
  API warmup·`/ready` #298.
- `docs/integration-map.md`의 kor-travel-map 행을 고쳤다. Map은 Weather service export를 Dagster `weather_state_*`
  job으로 읽어 Valkey에 싣는다. ADR-105는 Map DB에 날씨를 저장하지 않는다는 결정이다.

하지 않은 것: A3의 W5(daily) 프로필(가산 DTO와 Map 소비자 검증이 함께 필요), A4의 freeze 예산 초과 시 stale
반환(소유자 결정 필요), Manager 쪽 `/ready` verify·web healthcheck·HAProxy 게이트·사전 구성 hook. 모든 PR의 성능
수치는 로컬 측정이고 운영(n150·odroid) 수용 측정은 배포 뒤 남아 있다.

## 2026-11-24 — 공용 Dagster queue 우선순위(`dagster/priority`)

수집 실패 감사(Map `docs/reports/2026-11-23-collection-failure-audit.md` §2.6 #9) 대응. 공용 Dagster(odroid)는 transport·weather·geo가 queue 하나(`max_concurrent_runs` 5)를 나눠 쓰는데 weather run에는 `dagster/priority`가 없어 모두 0, 즉 테넌트를 가리지 않는 FIFO였다. 5분 특보 발표 관측이 3시간 외부 sweep·일별 정리와 같은 줄에 섰다.

소유자 공통 규칙(2026-11-24, 정본 kor-travel-docker-manager `docs/dagster-tenant-fairness.md`)대로 `definitions.py`에 `JOB_PRIORITIES` 한 표를 두고 `_job_tags`가 job tags에 싣는다: 10 = 1시간 미만 주기 수집(`kma_regional_alert_events_job` 5분), 5 = 1시간 이상·하루 미만 주기 수집(매시 KMA 초단기예보·특보·초단기실황·AirKorea, 3시간 단기예보·schedule 있는 외부 provider(지금 6개), 12시간 중기예보·지역 원천 4개), 0 = 정리(일별 보존, 10분 단기예보 정리, 매시 export 정리 `weather_export_maintenance_job` — 이 job은 `export_maintenance.py`가 같은 값을 직접 단다), schedule 없는 외부 provider(지금 6개, 수동 전용), common 소유 `address_refresh_job`(tag 생략 = 0). `_job_tags`를 거치는 job은 분류가 없으면 import 시점에 거부되고(export 정리 job은 직접 단 값이 표와 다르면 import가 실패한다), 정의된 모든 job과 표의 일치는 시험이 본다. 값은 job tags에 있으므로 schedule·sensor·Launchpad·관리자 콘솔 launch·native/infra 재실행 run이 모두 받는다(Dagster 1.13.24의 scheduler·sensor는 `run_tags`, GraphQL launch·재실행은 job `tags`, common infra retry는 `job.tags`를 바탕으로 쓴다 — 셋 다 같다). 기존 `kortravelweather/run_group`·`dagster/max_runtime` tag는 그대로다.

`packages/kor-travel-weather-dagster/tests/test_run_priority.py`가 정의된 모든 job과 표의 일치, 두 tag 표면, 실제 schedule 주기(지역은 정규 cron)에서 규칙으로 계산한 값, 모든 schedule tick의 RunRequest가 값을 덮지 않음, priority 없는 옛 parent의 infra retry child가 job 값(10)을 받음을 고정한다. 사람이 화면에서 기다리는 대화형 요청 run은 weather에 없다. 정본의 0 기준 "수동·관리자 일괄 실행"에는 수동 전용 job(schedule 없는 외부 provider·주소 갱신)이 들고, 정기 수집 job을 Launchpad·관리자 콘솔·Re-execute로 단건 다시 띄운 run은 정본(job tags → 모든 경로)대로 그 job 값을 받는다. 남은 결정: (1) 그런 수동 재실행을 0으로 낮출지 — 관리자 콘솔 launch가 거치는 common `dagster_webserver`가 `dagster/code_location` 외 `dagster/*` tag를 거부하므로 common 변경이 먼저다, (2) common `address_refresh_definitions`가 priority 인자를 받으면 0을 명시로 바꾼다.

## 2026-11-24 — export publisher의 정리를 매시 job으로 분리하고 실패를 tick 실패로

수집 실패 감사(Map `docs/reports/2026-11-23-collection-failure-audit.md` §2.6 #5)의 후속이다. odroid
`weather_export_publisher` sensor 48시간(11-21 21:4xZ~11-23 21:4xZ, 2,845 tick, job_ticks 읽기 전용)
실측: tick 평균 32.4초·p50 34.7·p95 39.2·최대 49.2초. 단계 평균은 fresh 20.2초(p50 22.7)·sweep 6.2·
daily 2.9·퇴역 4.2(돈 tick 561회 중 303회가 5초 문장 상한)·GC 3.1(571회 중 344회가 1.5초 목록 상한).
GC 목록 20,000행은 EXPLAIN ANALYZE 6.7초라 sensor 예산에 들어갈 수 없었고, tick마다 새 repository를
만들어 process 안의 목록 cursor가 매번 버려졌다. 승격은 48시간 70,743세대(2,597 tick에서 승격 발생)로
거의 매 tick 일이 있어 sensor에 남긴다 — job으로 옮기면 하루 1,440 run이 생긴다.

- `weather_export_maintenance_job`(매시 :52, max_runtime 900초, in_process)이 일괄 퇴역(문장 상한 30초,
  예산 60초 안에서 반복)과 artifact GC(2,000행 page·문장 15초, 배타 guard를 잡는 삭제는 호출당 1.5초 뒤 0.25초 양보, 전체 300초)를 돈다.
  schedule은 기본 RUNNING이지만 publisher sensor가 저장소에 RUNNING이고 export가 켜진 곳에서만 run을
  만든다(freeze·운영 정지로 publisher를 멈추면 정리도 멈춘다). 실패는 run 실패다.
- sensor tick 상한 45→40초. GC 예약(10초)이 빠져 source 예산은 모든 tick에서 30초 그대로다.
- 오류: lease 경합·평가 중·비활성은 skip. 단계(fresh·sweep·daily) 실패는 1~2 tick은 skip(분류만),
  3 tick 연속이면 tick 실패. DB 장애로 후보 처리가 멈춘 tick과 repository·lease 단계 예외는 즉시
  실패. 메시지는 분류만 남기고 원 예외 연결을 끊는다. 실패 tick은 cursor가 저장되지 않는다.
- `refresh_publisher_daily`는 실패 분류를 `error`로 돌려준다. `retire_settled_attempts`에 문장 상한
  재정의, `DatabaseArtifactGCScan`에 page·문장 상한 인자를 더했다(기본값은 기존 그대로).

## 2026-11-24 — 지역별 특보 발표 관측: 한 페이지 수집·행 격리·연속 실패 차단기

`kma_regional_alert_events_job`은 11-18 07:05Z부터 11-23 21:00Z까지 거의 모든 run이 실패했다(`ALERT_PAGE_DUPLICATE` 1,495, 11-14~15 `ALERT_PAGE_METADATA` 152 — 후자는 #239의 NO_DATA 모양 수용으로 이미 해소). 실패는 원천 두 가지였다. (1) getPwnCd는 같은 발표 시각(tmFc) 행 사이 순서가 요청마다 고정되지 않아 100행 페이지 경계 행이 다음 페이지에 반복되고 그만큼 다른 행이 빠진다. 같은 구간을 2026-11-24에 다시 받으면 20261118..21 구간 381행 중 33행 반복·33행 누락, numOfRows=1000 한 페이지는 381행을 중복 없이 모두 돌려줬다. (2) 당진(L1031200)은 원천에 지역명 두 개(당진시·당진군)로 같은 관측이 두 행씩 있어 event_id가 같고 내용이 다르다. 11-18..22의 실패는 1페이지(당진), 11-22 후반..23은 2페이지(경계 반복)에서 났고, 11-24 06시 KST 창이 당진 발표를 벗어나고 경계 순서가 우연히 맞아 스스로 회복했다.

과거 구간도 같은 원인이다. 11-06 05:15Z~11-10 08:35Z의 `ALERT_PAGE_DUPLICATE` 837건은 창의 행이 11-06 02:00Z에 100을 넘고 100행 경계가 한 tmFc 묶음 안에 떨어진 동안의 간헐 실패였다(당진 충돌 없음, 경계가 묶음 밖이거나 순서가 우연히 안정되면 성공). 11-14 15:03Z~11-15 03:30Z의 `ALERT_PAGE_METADATA` 152건은 KST 자정에 창에 발표가 0건이 되어 원천이 NO_DATA를 준 경우로 #239 배포 시각에 멎었다. 11-18 07:05Z 시작은 16:00 KST 발표(행 72→128, 당진 이중 행 포함)이며 배포가 아니다 — 수집 코드는 11-15 이후 같고 07:02Z 성공과 07:05Z 실패 사이에 바뀐 것은 원천뿐이다. 11-23 21:00Z 회복은 06:00 KST 발표 5행이 경계를 묶음 밖으로 민 결과다.

수집을 pageNo=1·numOfRows=1000(실측한 값, 1000행 초과는 `ALERT_TOO_MANY_ROWS`) 한 요청으로 바꿨다(요청 수 3~5→1). 반복 행 병합만 하면 누락이 숨으므로 페이지를 나누지 않는다. 받은 행은 event_id로 묶어 완전 동일 반복은 하나만, 내용이 다른 묶음은 게시하지 않고 원천 기록 payload `quarantined`에 원문 그대로 남긴다(격리). 격리 행이 max(10, 행 수×5%)를 넘으면 `ALERT_QUARANTINE_LIMIT`로 아무것도 게시하지 않는다. 성공 metadata에 병합·격리 수와 격리 구역 코드, `collection_warning=ALERT_ROWS_QUARANTINED`, 지표 `ktw_alert_rows_reconciled_total{outcome}`을 남긴다.

5분 schedule은 common `coalescing_schedule`로 이전 실행이 대기·진행 중이면 tick을 합치고, `weather_sync_runs.error`가 같은 연속 실패 3회부터 간격을 10·20·40·60분으로 늘린다(probe 실행으로 회복 즉시 5분 복귀, 상태 조회 실패 시 막지 않음). gauge `ktw_alert_collection_failure_streak`·`ktw_alert_collection_breaker_open`과 규칙 `KorTravelWeatherAlertCollectionBreakerOpen`(30분)을 추가했다. 실제 응답 fixture(20261120..23, 272행·100행 페이지 index)로 경계 반복·누락, 당진 격리, 268건 게시를 재현했다. 남은 위험: 당진 관측은 원천이 고쳐질 때까지 게시되지 않는다(소유자 결정 후보: 지역명만 다른 묶음의 결정적 선택). 오래된 구간 요청에서 totalCount가 실제 행 수보다 작은 원천 이상도 관측했으나(20261114..17 totalCount 0·39행) 현재 3일 창에서는 일치했다 — 일어나면 `ALERT_PAGE_ROWS`와 차단기가 막는다.

## 2026-11-24 — 외부 provider: sweep하지 않는 provider의 schedule 제거·429는 다음 주기로

수집 실패 감사(Map `docs/reports/2026-11-23-collection-failure-audit.md` §2.5 P1 #12·P2, §4 #12) 대응.

- **schedule**: 외부 provider schedule은 실제로 sweep하는 slow 그룹(open_meteo·openweathermap·
  weatherapi, current/forecast 각각 → 6개)에만 만든다. visual_crossing·tomorrow_io·weatherbit·
  weatherstack·accuweather·wttr_in 여섯은 운영에서 credential이 없거나 기본 비활성이라 3시간마다
  3~4초 skip run만 만들었다(14일 각 104~108 run, 약 635 run). 켜려면 이미 `SLOW_EXTERNAL_PROVIDER_KEYS`에
  먼저 넣어 배포해야 했으므로(위치 상한 없는 전국 sweep 방지) 그 변경이 schedule도 만들게 했다.
  admin UI에 DB credential만 넣어 상한 없는 sweep이 시작되던 길도 함께 닫힌다. job은 남겨 수동 실행은
  가능하다. wttr_in은 key가 필요 없지만(`auth_required=False`) 자원봉사 서비스라 기본 비활성이다.
- **429**: `request_json`이 `Retry-After`(초 또는 HTTP-date)를 읽는다. 30초 이하면 그만큼 한 번만
  기다렸다 다시 묻고, 없거나 길면 기다리지 않고 `ProviderError(code="rate_limit",
  retry_after_seconds=...)`로 끝낸다. 예전에는 값을 무시하고 0.5·1·2초 뒤 같은 요청을 세 번 더
  보냈다(provider_retries=3). 외부 자산은 429를 실패가 아니라 `deferred`로 기록하고
  (`rate_limited_datasets`, `kortravel/collection-outcome=deferred` → 관리자 화면 "갱신 대기"),
  같은 run의 나머지 dataset은 묻지 않는다. 그 앞까지 게시한 batch는 남는다. 일부 dataset 실패는
  `partial` 태그로 드러낸다.
- **429·provider 중단 때 받은 응답**(리뷰 P2): rate limit·인증·연속 위치 실패·실패 비율 초과로 sweep이
  멈추면 batch 한도에 닿지 않아 쌓여 있던 응답까지 먼저 게시한 뒤 `weather_sync_runs`를 `failed`로
  닫는다(lease 만료·계약 위반·DB 오류에는 게시하지 않는다). Dagster는 SUCCESS+`deferred`여도 native
  행은 `failed`라 그 run의 export cohort는 승인되지 않고, 그 dataset을 쓰는 Map export는 다음 완전·성공
  sweep까지 이전 승인 값을 `source_status=stale`로 낸다. 위치를 건너뛴 `partial` run도 roster에 그
  위치가 남아 같은 주기의 Map export는 stale이다. 건너뛴 위치 수는 Dagster metadata에만 남는다.

- **위치별 격리**: weatherapi 전 dataset 실패 7건(11-10~21, odroid `weather_sync_runs.error`
  "provider client 오류입니다.", 150곳 sweep의 1~136번째 요청)은 한 위치의 HTTP 4xx가 sweep 전체를
  실패로 만든 것이었다(나머지 4건은 디스크 가득·worker 종료 회수). 이제 한 위치의
  client·schema·server·network 오류는 그 위치만 건너뛰고(export attempt는 `SOURCE_LOCATION_FAILED`로
  reject) sweep을 잇는다. 연속 5곳 실패(장애)나 실패 비율 20% 초과면 그대로 실패, 인증·rate limit은
  즉시 멈춘다. 건너뛴 위치는 `locations_failed`·`location_failure_counts`와 `partial` 태그로 드러난다.

시험: `tests/test_external_location_isolation.py`(실제 PG: 한 위치 건너뛰기·연속 실패 중단·비율 초과·
인증/429 즉시 중단), `test_external_schedule_and_rate_limit.py`(schedule 집합, wttr_in 무키·기본 비활성, 429 deferred·
나머지 dataset 생략, 다른 오류는 그대로 실패, partial 태그), `tests/test_external_providers.py`
(짧은 Retry-After 1회 대기, 두 번째 429·값 없음·긴 값·잘못된 값은 재시도 없음, HTTP-date 해석).
배포 뒤 옛 여섯 `three_hourly_*_weather` instigator 행은 고아로 남는다(동작 없음).

## 2026-11-24 — 지역 수집 원천별 job 분리·일시 네트워크 오류 재시도·보충 tick

수집 실패 감사(Map `docs/reports/2026-11-23-collection-failure-audit.md` §2.5 P0 #3, §4 #6) 대응.
2026-11-22 20:30Z `regional_weather_job`의 `krex_restarea_sync` 한 step이
`KrexConnectionError: [Errno -5] No address associated with hostname`(odroid DNS)으로 실패해
run이 FAILURE가 됐고, export 승격은 run SUCCESS에서만 일어나므로(`export_collector._lock_free_verdict`,
`export_lifecycle.reconcile`) 성공한 해수욕장·산악·청정넷까지 `CONFIRMED_TERMINAL`로 퇴역돼
24시간 공개되지 못했다. 재시도도 없었고 다음 tick은 12시간 뒤였다.

- **원천별 job**: 네 자산을 `krforest_mountain_job`·`khoa_beach_index_job`·`krex_restarea_job`·
  `krforest_dust_job`으로 나눴다(W-EXP-SPLIT-01과 같은 규칙 — step 단위 승격은 만들지 않고 run을 나눈다).
  한 원천의 실패는 그 원천만 막는다. 실행기는 다른 단일 자산 job처럼 in-process, 상한은 기본 7200초
  (실측 step 최대 1110초). 시작 분은 :30/:40/:45/:50으로 흩었다(14일 step p50/최대: 산악 646/1110초,
  청정넷 345/478, 휴게소 371/599, 해수욕장 129/221).
- **일시 네트워크 오류 op 재시도**: `transient_retry.retries_transient_network`가 DNS·연결·timeout 계열
  (`socket.gaierror`·`ConnectionError`·`TimeoutError`·`httpx.TransportError`·`KrexNetworkError`·
  산림 `failure_kind="network"`·KHOA transport 오류, 원인 사슬 포함)만 `RetryRequested`로 바꾼다.
  최대 3회, 대기 60·120·240초 상한의 equal jitter(절반 고정+절반 무작위), 600초 cap. 인증·쿼터·파싱·
  차단(`UpstreamBlocked`)·의도적 `Failure`는 그대로 실패한다. 실패한 시도의 수집 기록은 이미 `failed`로
  닫혀 승격되지 않고, 재시도 성공 run이 SUCCESS면 새 attempt가 승격된다.
- **보충 tick**: schedule cron에 정규(05·17시) 뒤 +1h·+3h(06·08·18·20시)를 더하고, 보충 tick은
  정규 tick 시각 이후 그 job의 SUCCESS run이 없을 때만 run을 만든다(`_regional_catch_up_gate`).
  /status의 다음 예정 시각은 정규 cron으로만 계산한다(`schedule_with_export_status(status_cron_schedule=)`).
- 관리자 Dagster 화면의 job 이름 번역을 원천별로 추가하고 옛 묶음 job은 "(분리 전)"으로 남겼다.

시험: `test_regional_split.py`(분리·cron·status scope·보충 gate 실제 run storage·오류 분류·backoff·
in-process executor에서 실제 RetryRequested 재실행 성공), `test_export_schedule_status.py` 보충 cron 제외,
기존 job 수 22→25 갱신, admin vitest·fixture e2e `dagster-regional-jobs.spec.ts`.
배포 뒤 옛 `twice_daily_regional_weather` instigator 행은 고아로 남는다(동작 없음). 새 schedule 네 개는
기본 RUNNING이다.

## 2026-11-24 — 단기예보 정리: 일시 연기는 경고, 연속 3회 무진척부터 실패

수집 실패 감사 부모 재집계(odroid 14일): `weather_short_forecast_retention_job` 1,380 성공 / 36 실패 / 11 취소.
"진척 없이 끝났습니다" 31건과 "backlog 정체" 4건(11-11·11-14, 오래된 backlog 사례 — 이후 재발 없음)이었다.
무진척 31건은 둘로 나뉜다. 둘 다 다음 10분 실행에서 회복됐고 연속은 최대 2회(11-20 23:33·23:42)였다.

- **advisory lock 연기 18건**: 매일 16:50~17:20Z(01:50~02:20 KST), 0.3~0.9초, error_class 없음. 일별 이력
  정리(`weather_retention_job`, 01:45 KST)가 `pg_try_advisory_xact_lock('weather_history_purge')`를 쥐고
  있어 단기 정리가 기다리지 않고 연기한 것이다 — 설계대로의 양보.
- **첫 선택 문장 timeout 13건**: `QueryCanceled` 5~13초. CPU가 포화된 odroid(4코어, load 19~26)에서
  첫 후보 선택이 문장 상한을 넘었다.

변경: 저장소 보고에 `deferred_reason`(`history_purge_running`·SQLSTATE 클래스·`empty_selection`)을 더하고,
asset은 무진척을 바로 실패로 두지 않고 materialization의 `no_progress_runs`로 연속 횟수를 센다.
`NO_PROGRESS_ALERT_RUNS=3`(30분)부터 실패이며, 일별 정리와의 lock 연기는 세지 않는다(그 job이 자기 실패를
알린다). 진척 없는 실행은 이어 읽을 위치·머리 훑기 시각·지연 기준을 앞 실행 것 그대로 넘겨, 주기 머리 훑기
중 연기돼도 저장 위치를 잃지 않는다. 연기 실행은 SUCCESS + `kortravel/collection-outcome=deferred`와 경고 로그다.
backlog 정체 판정(`lag_stall_runs`)은 그대로다.

시험: `test_short_retention_progress.py` — 한 번의 연기는 경고, lock 연기는 미집계, 위치 승계, 실제 SDK
저장소에서 무진척·무진척·진척·무진척×3 → 6번째만 실패. 기존 무진척 실패 시험은 직전 2회를 두고 갱신.

## 2026-11-24 — current cursor 페이지의 상태 판정 공유·페이지 상한 512·artifact 묶음 읽기

운영 odroid(2,925 scope)에서 Map의 current 순회가 cursor 페이지마다 활성 roster·승인 선택(무결성 2문장)·
head⋈generation·owner⋈attempt⋈run⋈generation 상태 조회를 반복했다. 결과는 같은 snapshot이면 매 페이지
같았다. 최근 72시간 API 로그의 export 503 실패 위치는 `_page_guarded:1264`(상태 4표 JOIN) 76건,
`_active_scope_states:319` 36건, `approved_source_selection:414` 32건 순이며 모두 statement_timeout이다.
읽기 전용 EXPLAIN(ANALYZE, BUFFERS)에서 2,925키 attempt·generation 조회는 디스크 읽기 없이 shared hit
1.2만 buffer에 1.4~1.6초였다(CPU 포화). 큰 표 조회의 **횟수**가 원인이다.

- 상태 판정(`_current_state_stale`)을 snapshot_id·manifest digest·reader 설정마다 앱 공용
  (`ExportSelectionCache.status_proofs`)으로 한 번 계산한다. 첫 페이지는 manifest를 만든 freeze RR
  안에서 같은 승인 선택과 그 scope 상태를 그대로 써서 계산한다. cursor 페이지는 같은 RR에서 page
  liveness 3행만 읽어 판정 때와 같고 남은 수명이 20초 이상이면 잇는다. head·generation·plan
  삭제는 번호가 바뀌어 다음 페이지에 바로 드러나고, 수집 실패·승인 변경·catalog·소유/시도/run 행
  변경은 기존 계약대로 최대60초 안에 반영된다. 판정을 새로 계산할 때 같은 RR에서 방금 읽은 승인
  선택의 scope 상태는 다시 조회하지 않는다. 첫 페이지와
  cross-limit seed는 공용 판정을 읽지 않는다(Map의 304 판단 기준). header `x-export-status-proof`.
- 상태 조회 자체도 줄였다. head는 generation FK라 heads⋈generations JOIN을 heads 단독 조회로,
  4표 JOIN은 승인 선택과 같은 분해 조회(`_active_scope_states`)로 바꿨다.
- current 페이지 scope·artifact 상한 128→512(`MAX_CURRENT_PAGE_*`, 예보·중기는 128 그대로).
  입력 artifact byte는 페이지당 32MiB에서 scope 경계로 끊는다(`MAX_CURRENT_PAGE_INPUT_BYTES`).
  DB artifact를 한 왕복 64개씩 읽는다(byte 상한 8MiB 그대로, 예보·중기는 8개 그대로).
- 30초 잔여 규칙(`_CURSOR_SELECTION_MIN_REMAINING`)은 판정을 새로 계산하는 드문 경로에만 남는다.

로컬 PostgreSQL 16(tmpfs)에 실제 수집·publisher 경로로 grid 2,925·위치 3,434·point 27,472를 만들고
(`benchmarks/export_current_pages.py`) Map과 같은 limit 2000 순회를 3회씩 비교했다(새 앱=빈 캐시).

| 지표 (중앙값) | 전 (origin/main e18f809) | 후 |
| --- | ---: | ---: |
| 페이지 수 | 23 | 14 |
| 첫 페이지 SQL(전체 문장) | 96 | 48 |
| cursor 페이지당 SQL(전체 문장) | 78.7 | 28.5 |
| 순회 전체 SQL | 1,827 | 419 |
| 큰 표 조회(attempt·generation·plan·owner·inventory) | 97 | 5 (첫 페이지만) |
| 최대 페이지 bytes | 264,539 | 415,599 |
| cursor 페이지 wall p50 | 0.257초 | 0.121초 |
| 순회 wall | 7.37초 | 2.70초 |

wall은 로컬 tmpfs 값이라 운영 배율로 옮기지 않는다. 운영 odroid는 CPU 포화에서 큰 표 조회 하나가
1.4초 이상이었다. limit 5000이면 6페이지·최대 1,019,839 bytes(4MiB 상한 안)다. Map의
`kor_travel_weather_page_size`(2000)는 W1·W2·W5가 함께 쓰므로 바꾸지 않았고, 바꾸지 않아도
페이지 수는 23→14다.

## 2026-11-24 — AirKorea 광주 통합 주소 측정소 13곳 누락과 partial 노출

감사(Map `docs/reports/2026-11-23-collection-failure-audit.md` §2.5 P1 #10, §4 #17): `airkorea_weather_job`이 매 run 13개 측정소를 못 받고도 SUCCESS로 끝났다(302회 중 301회). odroid 읽기 전용 조회로 원인을 확인했다. 13곳은 모두 광주 도심 측정소(두암동·건국동·주월동·운암동·우산동(광주)·서석동·노대동·농성동·유촌동·치평동·오선동·일곡동·평동)이고, 측정소 목록의 주소 첫 토큰이 `전남광주통합특별시`라 `normalize_sido_name`이 `전남`으로 묶었다. 전남 시도별 bulk 응답에는 이들이 없어 `not_in_response`로 빠졌다. 2026-10-14 첫 수집부터 측정 원천에 `sidoName=광주` 행은 0건이다 — 폐쇄 측정소도 일시 오류도 아닌 결정적 매핑 결함이다(오류 문자열의 예외 종류가 비어 있던 이유).

수정: 통합 주소(`전남광주…`) 측정소는 `광주`·`전남` 두 bulk 묶음을 모두 묻고 이름으로만 맞춘다(`measurement_sido_names`). 두 응답에 모두 나오면 한 번만 쓴다. 저장된 anchor metadata(`sido_name`)는 바꾸지 않는다. 측정소 실패는 사유(`not_in_response`·`ambiguous_name`·`request_error`·`normalize_error`)별로 세어 결과 metadata(`station_failure_reasons`, 일시/결정적 개수, 표본 20개)와 sync run 오류 문자열에 남기고, Dagster 결과 status와 `kortravel/collection-outcome` run tag를 `partial`로 올린다. native `weather_sync_runs`는 success로 둬 받은 측정소의 승격은 그대로다. 요청 오류 재시도는 client의 기존 3회 이상 재시도로 둔다.

남은 확인: 실제 AirKorea가 `sidoName=광주` 묶음에 이 13곳을 돌려주는지는 배포 뒤 첫 run에서 본다(운영 key로 외부 호출을 하지 않았다). 여전히 `not_in_response`면 partial로 드러난다.

## 2026-11-20 — 게시 FK 계획 비용과 전체 사용 공유 의존성 정렬

완료된 KMA 단기 실행300격자의8050.080초 중 timed_publish는8013.528초였다. fetch891.694초·normalize574.579초는 prefetch와 겹치는 누적값으로, 외부 HTTP 시간이나 총 wall에 더하지 않는다. 로컬 재현에서 최신값 포인터의 partitioned fact FK가 행별 custom plan을 반복 생성하는 비용을 확인했다. projection에서만 기존 plan_cache_mode를 읽어 LOCAL generic plan을 사용하고 성공 시 원래 값을 복원한다. FK·동일 TX·UPSERT·정규화·보존·캡처·원천 시각은 유지하며, 실패는 원래 오류와 rollback 경계로 전파한다.

5격자·10위치·5360 fact/최신 포인터를 여섯 번 교대로 적재한 로컬 비교는 wall 중앙값3.055→2.426초(-20.6%), CPU1.351→1.249초(-7.56%)였다. raw·lineage·포인터 비교는 같고 각 실행의 실제 수집 시각을 바꾸지 않았다. 실제 운영134분 전체를 같은 비율로 줄인다는 증거는 아니다. 신규13건은 호출자3가지 mode, FK 원래23503, 전체TX/savepoint rollback, 취소에 의한 물리 연결 폐기, 빈 입력·legacy NULL을 검증한다. 기존39건과 보존10건을 합쳐 서로 다른62건이 통과했고, 최신 의존성과 결합한 projection/보존/API auth·gzip·cursor·cross-limit25건도15.99초에 통과했다. 실패했던 초기 취소 테스트의 원본도 외부 작업 기록에 보존했다.

직접 축에 한정하지 않고 실제 uv.lock107패키지를 전체 갱신했다. 중앙 공유 catalog와 교차하는95종 잠금값이 일치하며 미사용 라이브러리를 직접 의존성으로 추가하지 않는다. 로컬103개 설치본의 pip check·Ruff와 실제 설치 공유93종 대조가 통과했다. Dagster1.13.24/0.29.24는 공유 host와의 호환 범위를 유지한다. pyproj3.8.0의 Python>=3.12 요구에 맞춰 앱 root/API/Dagster 배포 metadata만>=3.12로 올렸고 기존 normal Python3.12 이미지와 Common SDK 최소 지원은 유지한다.

Git SDK도 확인해 KREX894ea64, 산림70814c9, KMA8d5e65d의 불변 source를 사용한다. KMA 새 main은 이전ff80과 전체 repository tree가 같고, 산림은 표준데이터의 좁은 header/body envelope 지원 수정이다. KHOA9c952bb와 동봉 AirKorea8a43798은 main과 같다. 전체 의존성 후보의 기존 호환127건(47.18초), 새 SDK 적용 뒤 지역 수집/배포 계약62건(14.87초)이 통과했다. 중앙 strict job은 전체 사용 공유 잠금값과 canonical Git source를 검사하며 frontend 정책·Common Python package tree87951·UI0.2.3/tokens0.1.4 정본 바이트는 유지한다. 실제 정상 이미지·native·운영 배포·첫 요청 속도 수용은 별도이며, 이 로컬 통과만으로 완료로 처리하지 않는다.

## 2026-11-20 — 기본 DELETE GC와 capture의 유한 writer 예산 정렬

capture의 shared advisory 대기만1초에서 일반 artifact guard와 같은5초로 변경했다. 정상 GC가 기존3초 reference 창을 쓰고 짧게 삭제하는 동안1초 writer가 먼저 실패하는 경합을 다룬다. reader·GC guard/참조 예산, statement/lock_timeout, TTL·신선도·live/pin 판정, polling 방식은 유지한다. queue/SAVEPOINT 구조는 추가하지 않았다.

실제PG에서2.7초 reference 뒤 GC가 비참조 old digest를 삭제하면 capture가 동일 bytes를 다시 기록하고 native row와 함께 commit함을 확인했다. 원본 writer1초는 같은 시험에서 ExportGuardTimeout(RED),5초 후보는 기존GC와 신규5건 합계20건 PASS다.5초 초과 경합은 같은 타입으로 유한 종료하며 outer native TX의 조회·추가 기록·commit이 가능했다. caller rollback의 artifact/native 비공개·rollback,25ms statement timeout 원래57014/전체TX rollback, 대기 중 CancelledError 원본 전파 및 다른 holder 비취소도 확인했다.

운영12건은 ExportGuardTimeout class만 확인됐고 특정 GC holder 원인은 UNKNOWN이다. 이번 로컬 통과를 운영12건 해결이나 실제성능 수용으로 보고하지 않는다. 기존 dry-run 공유 guard commit을 보존하며 dependency 정렬 후보는 포함하지 않는다.

## 2026-11-20 — DB artifact GC dry-run의 공유 guard

삭제하지 않는 dry-run도 exclusive guard를 보유하여, 기존3초 reference 창 안의 정상 GC가 capture1초 guard를 막을 수 있었다. dry-run만 기존 shared guard로 관측하도록 변경했다. DELETE의 배타성·fresh 재검사·1초 capture 대기·retention/TTL은 유지한다. 실제PG 새 회귀는 원본1실패/2통과에서 수정 후 기존GC포함15통과(10.16초)이며, capture와 관측 공존·경합DELETE 차단·pin/bytes/transaction 보존을 확인했다. 기본 운영모드 DELETE의 경합은 별도 후속이다. 운영12건은 ExportGuardTimeout class만 확인되어 GC holder 원인은 아직 미확정이다. 버전 정렬 후보·운영 SDK에는 섞지 않는다.

## 2026-11-20 — 숨긴 지도 마커의 키보드 포커스 복구

지역 카드 배치가 visibility:hidden을 적용하면 Chromium이 포커스를 BODY로 먼저 옮길 수 있었다. 숨기기 전 포커스를 기록하고 다음 RAF에서 BODY 또는 기존 카드 내부에 있을 때만 보이는 카드/캔버스로 복구한다. 사용자가 다른 입력으로 옮긴 포커스는 유지한다. 실제 배치 effect·배치 함수·앱 CSS를 실행한 브라우저 회귀는 수정 전 BODY 잔류 1실패/대조군 1통과, 수정 후 2통과이며 기존 지도 단위 23건도 통과했다. 이 재현은 앱의 결함을 증명하지만 앞선 CI 실패 전체의 단일 원인까지 확정하지 않는다. 기존 390px 상세 열기 단언·5초 제한과 Common 패키지는 유지한다. 정확 후보의 캐시 빌드·type-check·ESLint와 390px 대상1건, 전체 fixture32건(기존30+신규2)이 통과했다. 임시 검증 작업공간의 두 source 파일은 원본 SHA로 복구했다.

## 2026-11-20 — psycopg 3.3.9와 COPY 오류 보존

직접 사용하는 psycopg[binary]를 3.3.9로 정확히 고정하고 uv.lock의 core/binary 두 패키지만 갱신했다. 앱·SQL·schema·TTL·공유 guard는 바꾸지 않는다. upstream #1486의 COPY 종료 오류 보존을 채택하며, Weather fact COPY adapter에서 행 오류/중단과 cleanup 오류가 겹쳐도 원래 예외 객체를 유지하는 회귀를 추가했다. 원래 오류가 없을 때 cleanup 실패는 계속 전파한다.

동일 Python3.13의 driver 제어는 3.3.9에서22건 통과했고, adapter 회귀3건은 3.3.6에서2FAIL/1PASS→3.3.9에서3PASS였다. 별도 동일 b5e6 코드·실제 로컬 PG fixture의 24개 reader 표본은 본문·ETag·SQL·304가 같았다. 중앙 시간은 current200 345.36→350.65ms, current2000 348.30→338.83ms, forecasts200 401.59→394.32ms, forecasts2000 408.13→436.67ms로 일관된 속도 개선은 입증하지 못했다. 운영 cold33.5초의 해결을 주장하지 않는다.

독립 backend-dependency-policy CI job에서 Common strict checker를 검증된 불변 후보 e2899128f78c9622ec3ef79674cff8d1c3aec6f9로 고정했다. 소비자와 Common은 형제 checkout으로 분리하고 Weather root의 pyproject.toml·uv.lock을 기본 discovery로 검사한다(별도 constraints 없음). frontend guard/catalog d644·UI producer0e2·vendor packs와 기존 job 순서는 유지한다. 실제 형제 checkout의 job CLI는 정상4OK/exit0, 옛3.3.6 선언·lock 변형은4불일치/exit1이며 JSON exit도 일치했다. 소비자 merge는 Common73 실제 merge 및 e289의 main 조상 관계 확인 뒤에만 진행한다. 운영 설치본 검증이나 pip 설치·이미지 변경·배포는 하지 않았다.

## 2026-11-19 — 최초 capture 실패의 비밀 없는 타입/코드 기록

최초 경고에 검증된 클래스·SQLSTATE·SDK result_code와 attempt/run만 남긴다.
원문·SQL·파라미터·key·traceback은 제외하고 cleanup 전에 원래 진단을 보존한다.
최초 진단 전체를 best-effort 경계로 보호하여 metadata/logger의 일반 예외가 cleanup이나 원본 재전파를 바꾸지 않게 했다. A/B의 동일 지적을 한 번 수정했고 이전 리뷰를 보존한다.
공개 capture_failed·schema·fact/receipt 트랜잭션·수집 정책은 유지한다.
최초 후보27건을 보존하고, P1 수정본은 순수17건·추가 PG4건·기존 capture PG5건(합계26건)과 전체 Ruff·diff 검사가 통과했다.
기존 capture2건의 최초 원인과 과거 취소6건의 주체를 추정하지 않는다.
[범위·안전 경계·시험](reports/2026-11-19-capture-failure-diagnostics.md).

## 2026-11-19 — 보존된 단기예보 최초 행 조회

retained-short 재진입 조회를 한 SELECT의 좁은 PK CTE와 전체 행 결합으로 바꾼다.
최초 시각·전체 payload·불변 검증·1,000개 상한·snapshot·GC 계약을 보존한다.
32 partition/128,000행의 3개 교대 쌍에서 다중 버전 중앙1023.78→101.98ms,
최근 단일 버전127.22→88.46ms이며 전체 행·순서 해시가 같다.
최종 실제 PG 5건·순수 보존 단위 71건·전체 Ruff·diff 검사가 통과했다.
운영 prefix의 오프라인 정확 일치가 대상 경로의 근거이고 운영 전체 지연 개선은 미검증이다.
[측정과 한계](reports/2026-11-19-retained-short-lookup.md).

## 2026-11-19 — 일반 예보 첫 페이지의 승인 메타데이터 중복 제거 후보

조건부 응답에서 검증한 요청별 RR health proof를 API 단기·초단기 첫 페이지에 적용한다. issue/retry/fallback마다 폐기·시간 경계/역행 clock·cursor full health·삭제/artifact/deadline 검산을 유지한다. 실제PG51건 통과(전체 reader 수명 guard6건 포함), 독립A/B 제품/시험 source 리뷰 지적0건이다. 동일1,452위치의 새 API page-cache miss5교대 쌍은 본문/ETag10회 동일, SQL42→31(최초기존43), 중앙HTTP311.106→253.100ms/CPU190.372→161.789ms였다. 운영 전체·첫1초·503·신선도 회복은 미검증이고 현재49dc 배포를 막지 않는다. [검증·초기 실패·한계](reports/2026-11-19-first-forecast-health.md). 두 번째 전체CI의 기존 정각/시계 fixture2건 실패를 baseline과 후보 모두에서 재현하고 시험 시계만 수정했다. 최종 전체API/관련root290+별도 공용시계 소비자47=337건 통과, 두 fixture delta A/B PASS다. 제품 cb3330…은 불변이며 새 정확 PR CI·merge·최신 캐시 이미지/운영 수용을 이어간다.

## 2026-11-19 — 관리자 셸 @kor-travel/ui 0.2.3 채택과 버튼 테두리 정리

- Common PR70/71(`0e2a3f5`·`d644632`)의 UI0.2.3·tokens0.1.4를 artifact 원본(SRI 대조)으로 vendor·원장·lock에 넣고 ci/정책 workflow common-ref를 `d644632`로 맞췄다.
- 자체 rail 셸을 공용 AdminShell+AppMenu로 바꿨다: 모바일 좌측 drawer, 상단 바 한 줄 "날씨 - <페이지>"+작은 설명, 앱 설명 워드마크 삭제. 날씨 지도의 "지역 날씨 모두 보기"와 지역 목록을 지웠다(마커 키보드 접근 유지).
- 버튼 테두리 원인을 수정 전·후 상태별 스크린샷·computed style로 확인했다: 로컬 `outline-solid`(기본 3px 상시), unlayered `button:focus-visible` border 색 변경(이중 링), `button:hover/active`(brand 배경·2px 이동). [원인·검증](reports/2026-11-19-admin-shell-0.2.3.md)
- 배포는 하지 않았다(odroid, Codex 담당).

## 2026-11-19 — fact 저장 COPY 최적화 후보

표시된 완전한 1,000행 fact INSERT에만 공개 SQLAlchemy 이벤트의 psycopg COPY를 적용한다. 오류·트랜잭션·계측·lineage·멱등성·current projection은 유지하며 schema 번역/default·RETURNING 등의 예외는 기존 dialect에 맡긴다. 실제 PostgreSQL 신규16건 통과. 동일 합성 1,000행 저장의 5교대 쌍은 중앙304.25→102.21ms/CPU29.69→16.59ms이며 전체 운영 수집·API 개선율은 미검증이다. [검증과 경계](reports/2026-11-19-fact-copy.md). 정확 PR CI·머지·실제 캐시 이미지/운영 검증은 후속이다.

## 2026-11-19 — KMA 행의 반복 Mapping 판정 축소

운영 단기예보 run의 5초 비중단 샘플에서 `KmaForecastRow.from_raw`의 필드별 Mapping 판정이 반복됐다. raw unwrap 뒤 입력 종류를 행마다 한 번 판정하고 기존 별칭·None fallback·속성 조회·숫자 변환·누락 오류는 유지한다. 예보·실황 두 reader만 바꿨으며 SDK·격자/발표 시각·저장/승인 계약은 바꾸지 않았다.

로컬 동일 960행·2위치(1,920값)의 값·payload·skip 결과가 생성 시각 `collected_at` 외에 일치했다. 4회 반복한 7,680값 정규화를 15개 교대 쌍으로 비교한 중앙 시간은 camel Mapping 163.07→143.56ms(11.96%), raw 객체 152.14→141.64ms(6.91%), 속성 객체 151.21→139.43ms(7.80%)다. 운영 전체 수집 시간·첫 조회 개선율은 미검증이다. 입력 형태·raw 우선순위·별칭·None/0/빈 문자열·오류 계약의 신규22건과 기존 별칭 시험1건이 순수 로컬 선택에서 통과했다. 전체 PostgreSQL CI와 실제 이미지 적용은 별도다.

## 2026-11-19 — 호환 전이 의존성 정렬

- MapLibre GL6.17의 geojson-vt를 호환 범위 안의 6.3.1로 고정하고 기존 Concierge와 registry SRI를 맞췄다. 직접 라이브러리 버전·Common 산출물·RN exact style-spec은 유지한다.
- Node26.13.1/npm12.0.1 lock-only와 고정 Common canonical/toolchain guard를 확인했다. 전체 설치·빌드·운영 적용은 하지 않았고 정확 PR CI는 별도다.

## 2026-11-18 — Common 표 너비 수정 정본 채택과 빌드 캐시 후속

- [Common PR68](https://github.com/digitie/kor-travel-common/pull/68)의 모바일 표 min-width 수정이 포함된 UI0.2.2·tokens0.1.3을 채택한다. Geo는 toast0.1.2도 같은 producer 산출물로 맞춘다. 각 앱이 기존에 쓰던 Common 패키지를 갱신했다.
- 실제 main-push producer `706aaa7821588dfca72f660c9161f56be2d0445f` / [CI44313659808](https://github.com/digitie/kor-travel-common/actions/runs/44313659808)의 artifact14430019630 원본을 사용했다. ZIP SHA256 `f6f8d7832426a6b5a76c6a300583550fe56fb6be7d8d6738397c4fbf29322700`, SOURCE_SHA·각 pack SHA256/SRI·내장 policy를 대조했다. vendor 출처는 각 `vendor/COMMON-RELEASE.md`와 `common-artifacts.json`에 연결한다.
- guard/catalog는 불변 candidate `5c1b3857e9af060d30ec776157760fb9e9c13ded`로 맞췄다. 이 catalog의 main 편입 확인 전에는 소비자 merge·배포를 진행하지 않는다. package/lock은 Node26.13.1/npm12.0.1로 갱신했고 실제 canonical dependency guard가 통과했다. lock-only 작업의 ignore-scripts는 설치·실행 검증을 대신하지 않는다.
- Weather는 현재 배포43507989와 새 성능 개선이 머지된 e6a56761을 구분한다. projected 캐시는 디코드/CPU 개선이며 payload DB 읽기량 감소나 운영 지연 목표 달성을 주장하지 않는다.
- npm 다운로드 캐시 `kor-travel-web-npm-v2`와 앱별 Next 캐시 mount를 정상 Dockerfile build RUN에 추가했다. `--prefer-offline`·engine-strict를 사용하고 설치 lifecycle을 실행한다. Geo의 실제 ARM 무네트워크509개 설치·495개 해시·전용 Next24개 검증은 완료됐고, 이 소비자 커밋의 실제 이미지/native 검증은 다음 단계다. 다른 앱의 빈 Next 캐시는 첫 빌드부터 자체 결과를 축적한다.
- 실제 PR CI와 수동 정책 workflow의 common uses/common-ref를 함께 맞췄다. 최초 CI는 수동 workflow만 갱신된 상태에서 옛 정책으로 검사해 실패했으며, 전체 frontend guard 호출의 pin 일치를 확인했다.
- 전체 CI에서 기존 Docker URL 순서 시험 1건이 캐시 mount의 다중행 RUN 표기를 찾지 못해 실패했다. 기존 시험을 논리 명령 기준으로 갱신하고 실제 cache RUN·기존 RUN 모두 통과, ENV를 build 뒤로 옮긴 변형과 주석만 있는 변형은 거부함을 직접 확인했다. 실제 기존 시험 본문을 실행한 근거이며 전체 pytest 재실행 결과로 집계하지 않는다.
- 다음 검증: 정확한 PR CI, 정상 캐시 이미지 빌드·native 검사, SDK 배포, 실제 모바일/PC 표 너비·수평 스크롤·지도·인증 수용. 이번 소스 채택만으로 새 이미지 적용 완료를 표시하지 않는다.

## 2026-11-18 — forecast projection cache decode 비용 축소 후보

0ff 기반에서 전체 decoded cache가 projection 순회에도 원본 무게로 eviction하는 경로를
확인하고 기존 LRU 예산 안에 fieldset별 projection을 보관했다. 작은 동일 비율 fixture의
반복hit0→16·144.21→48.18ms이며 SQL2/payload15,431,360B는 그대로다.
관련106+별도 승인 변경1=107PASS, 중복 합산 없음. cold123MB 운영 I/O/timeout 해결은 미검증이다.
[원인·검증·한계](reports/2026-11-18-projected-artifact-cache.md). 다음 단계는 정확 PR CI와 부모 수용이며
운영 호출·빌드·배포0, 기존 frozen ops 변경0이다.

## 2026-11-18 — 첫 forecast fresh metadata 중복 축소 후보

435 기반 로컬 조건부304에서 freeze/health의 중복 bulk 선택을 요청별 proof로 줄였다.
신선도·만료 경계와 fallback은 full-health로 돌아가며 TTL/STALE/삭제·GC 검산을 유지한다.
최종 관련64PASS/60.16초, 같은 PG fixture7쌍의 SQL38→27·중앙50.27→34.62ms다.
운영45SQL/6~9초 개선은 미검증이며 다음 단계는 정확 후보 PR CI와 부모 수용이다.
[원인·검증·남은 비용](reports/2026-11-18-forecast-fresh-metadata-proof.md). 운영 호출·빌드·배포0.

## 2026-11-18 — Node 26.13.1 축 이동(Common T-029)

소유자 결정(2026-11-17)에 따라 프론트엔드 Node 축을 22.23.1에서 26.13.1(최신 LTS)로 옮겼다. npm은 12.0.1 그대로다. 공통 guard 호출 SHA와 `common-ref`를 두 workflow(`ci.yml`·`common-frontend-policy.yml`) 모두 T-029 채택 커밋 `0dec9543c8c8730ce7b05837f2fbe6c31d4ede65`로 올렸다. `.nvmrc`·관리자 frontend `engines.node`·lock root engines·CI `setup-node`·`deploy/Dockerfile.web`의 두 Node `FROM`(기존과 같은 alpine 변형, 공식 multi-arch index digest `sha256:6bd9ab43…`, amd64·arm64 포함)·빌드 계약 검사(`scripts/weather-build-contract.py`의 런타임 버전)를 맞췄다. 각 Node stage는 계속 npm 12.0.1을 명시 설치한다(Node 26 동봉 npm은 11.20.0). 의존성 graph·vendor는 바뀌지 않았다. 웹 이미지는 다음 배포 때 다시 빌드되며 이 작업에서 배포·운영 변경은 0이다.

## 2026-11-17 — 공통화 재조사 계획 포인터

kor-travel-common이 다섯 저장소를 다시 조사해 계획을 냈다(Common `docs/plan/commonization-plan-2026-11-17.md`, 적대 리뷰 2회 반영, Weather 조사 기준 `e68f16a7`). Weather 몫은 Common `T-465`·`T-466`·`T-467`·`T-468`·`T-481a`이며 `docs/tasks.md`에 포인터 한 항목만 뒀다. 관리자 부품 묶음은 선택형 패키지로 나오므로 채택 시점은 Weather가 정한다. 회수 sensor의 새 cursor 기능(Common `T-314`)은 켜야만 적용되고 핀만 올려서는 바뀌지 않는다. 문서 전용이고 코드·운영 변경은 0이다.

## 2026-11-17 — 읽기 성능 계획 포인터

Map 저장소가 Map·weather·transport의 읽기 경로 검토와 작업 목록을 한 문서로 정리했고, weather 쪽 요청 네 건(`T-READ-WEA-01`~`04`)을 `docs/tasks.md`의 `READ-PLAN-20261117`로 가리킨다. 코드는 main `e68f16a7`을 읽기만 했다. odroid에서는 2026-11-17 03:38~03:46Z에 읽기 전용으로 부하·mount·`/health` 3회·위치 목록 1건만 확인했다 — CPU idle 0%(Dagster run 작업), export artifact volume은 eMMC, PG 데이터가 있는 NVMe의 남은 공간 1.9 GB. 한 시점의 표본이며 지속 여부는 확인하지 않았다. 제품 코드·설정·운영 변경0. [계획](https://github.com/digitie/kor-travel-map/blob/main/docs/reports/2026-11-17-read-performance-plan.md).

## 2026-11-17 — 관리자 로컬 경로 정규화 검사 정렬

관리자 프론트 서버 쪽 `lib/navigation.ts`의 `sanitizeLocalPath`에 공통 `@kor-travel/ui/navigation`과 Transport 사본이 이미 갖고 있는 검증 하나를 더해 세 사본의 판정을 맞췄다. 수정 전 실패하는 단위 시험 한 건을 추가했다. 호출부·세션·화면은 바꾸지 않았다. 운영 이미지·수집·DB 변경0이며 반영에는 Weather 관리자 이미지 배포가 필요하다. 다음 한 작업은 바뀌지 않는다.

## 2026-11-16 — 로드 완료 후 마커 물음표 수정

실황에 기온·무강수(PTY=0)만 있고 현재 시간대 SKY가 예보 배열에 있는 실제 응답에서 마커가 `?`로 남는 경로를 재현했다. 실황 상태를 판단할 수 없을 때에만 현재 시간대의 맑음·구름 SKY를 보완하며 접근성 이름에 예보임을 표시한다. 실황 강수·기온, 미래 예보 제외와 자료 미제공 판정은 유지한다. WSL/Docker 각각61개·타입·lint·의존성·전체 Doctor를 통과했다. 다음 한 작업은 정확 후보 CI·소스 PR 정산이다. 운영 이미지·수집·DB 변경0. [근거](reports/2026-11-16-weather-marker-unknown.md).

## 2026-11-15 — Dagster 독립 검토 후속

CI43674264123이 성공한 후보 `c43ded901a554ad871c4e4615db9689a80526e87`을 James·Popper가 독립 검토했다. P0/P1은 없고 James의 이벤트 밀리초·미해결 예약 ID 두 건과 Popper의 조회/게시 계수 혼동 한 건을 수정했다. 시각·예약·진행 계수는 WSL/Docker 각각74개, 실제 조회/저장 계수는 각각10개를 확인했다. 최종 정확 CI·delta 검토·머지 결과는 [PR241](https://github.com/digitie/kor-travel-weather/pull/241)과 [보고서](reports/2026-11-15-dagster-admin-resilience.md)가 정본이며 운영 rate·이미지·실제 액션 변경0이다.

## 2026-11-15 — Dagster 상세·액션과 부분 장애 회복

실행·단계·처리 건수·안전 원인과 상태별 액션을 관리자에 연결했다. 부분 저장과 다음 주기 대기를 전체 실패로 증폭하지 않고 경고로 구분하며 전체 원천·저장 장애는 실제 실패로 보존한다. KMA SDK23 유한 재시도 소비와 전담 rate 계산도 통합했다. [계약·검증·한계](reports/2026-11-15-dagster-admin-resilience.md). 정확 CI·독립2검토·머지는 이번 PR 원장을 따르며 빌드·운영 배포·실제 액션 실행0이다.

## 2026-11-15 — KMA 수집 복구·관리자 실패 진단

후보2113769의 전체 CI1959PASS 뒤 James 검토0건·Popper P2(인증/할당량 구분 누락)1건을 확인했다. 실제 SDK의 안전한 실패 종류·HTTP 상태만 고정 코드로 전달해 원문을 숨기면서 대응을 구분한다. WSL/Docker PG18 후속44개를 확인했고 정확 CI·delta 수용·머지 SHA는 PR239 원장을 따른다.

통합 후보01a0c94의 CI1957PASS/1FAIL에서 모두 건너뜀 원인이 일반 코드로 가려지는 회귀를 발견했다. 구체적인 고정 설명·KMA_ALL_VALUES_SKIPPED·안전 건수를 추가하고 WSL/Docker PG18 후속35개·관리자10개를 확인했다. 기존 실패는 보존하며 정확 최종 CI와 James/Popper 검토·머지 결과는 PR239 원장을 따른다.

정상 빈 특보 응답의 페이지 검사 오판을 좁게 수정하고 KMA 기본20회/초·선행 요청4개·단계별 시간과 안전 실패 metadata를 구현했다. WSL/Docker PG18 각157개를 확인했고 관리자 상세의 서버 가림·요청 수명 검증을 통합한다. 정확 최종 CI/머지 상태는 이번 PR 원장을 따른다. 운영의 기존10회/초·이미지·서비스는 이 소스 작업으로 바뀌지 않는다. [수집기 근거](reports/2026-11-15-kma-collector-reliability.md).

## 2026-11-13 — 상세 버튼 축소 우선 요청

Weather 상세의 정보·갱신·위치·접기·닫기와 정보 팝업 닫기를32×32px/SVG16×16px로 통일했다. PC1440/모바일375/320×568 글자200%에서 실제 치수·키보드 접기/펼침·갱신·관측소 이동·overflow/pageerror0과 엔진 해제를 확인했다. Transport도 별도 병행 작업 중이며 두 앱 전체 배포/최종 CI 완료를 뜻하지 않는다. 타입·집중 lint0, 운영/이미지/환경 변경0. [원장](reports/2026-11-13-map-render-quality.md).

## 2026-11-13 — 지도 대표값 비용과 전체 CI 품질 보완

- 같은 행정 단계 줌 재구성과 그룹 정렬을 줄였다. 합성5만점 결과 동일·중앙 실행21.24→6.79ms이며 운영 속도로 과장하지 않는다.
- #231 전체 frontend Doctor 실패를 확인해 선택 callback·Motion·로딩 이벤트와 응집된 지도 UI/판정식을 보완했다. vendor/오탐 예외는 정확한 위치와 근거만 기록하고 게이트를 유지했다.
- 제품7abf88d WSL/Docker 전체각349PASS, 전체lint·타입·의존성·Doctor105파일0. [이전 실패와 수용 범위](reports/2026-11-13-map-render-quality.md). 빌드·배포0이며 최종 CI는 별도다.

## 2026-11-13 — 선택 지역의 실제 Geo 경계 연결

- Geo의 실제 법정 코드·단계별 도형을 검산해 지도에 표시하고, 상세 패널을 피해서 맞춘다. 늦은 응답·사용자 이동·화면 폭 변경·정리를 처리하며 키는 서버 헤더에서만 소비한다.
- WSL343PASS 뒤 마지막 폭·resize 집중4PASS, 최종 Docker344PASS·타입·lint 통과다. James의 요청 계약·캐시 장부·반응형 지적을 수정하고 재확인했다. [검증과 미수용](reports/2026-11-13-selected-region-boundary.md).
- 실제 Geo 환경 연결·전국 자료·실화면·빌드·배포는 별도 담당 범위이며 운영 변경0이다. Transport 유가·공항/고속도로는 병행 중이다.

## 2026-11-13 — 반경 날씨 경계 누락 수정

- 대표 위치 개선은 #229/main4cb5986으로 머지했다. 기존 반경 API의 경도 사전 필터가 실제 반경 안 지점을 제외하는 문제를 재현해 구면 원 극값으로 수정했다.
- 실제 SQL/API 회귀2FAIL 뒤 집중 PG18 WSL/Docker 각각10PASS다. 정확 거리·LIMIT·필드·인덱스 조회 계약을 유지하며 빌드·배포·운영 변경0이다. [원문과 범위](reports/2026-11-13-nearby-radius-boundary.md).

## 2026-11-13 — 실제 병합된 Common toolchain guard 연결

- reusable uses/common-ref를 실제 merge36e4d285ea926b9d8c20da4221ade86ebf74c04d로 고정했다. 기존 frontend matrix의 private anchor와 생산 Node Dockerfile 경로를 JSON으로 연결하며 추가 설치 anchor는 없다.
- 기능 CI의 pull_request는 경로 필터가 없어 공통 guard 파일 변경도 기존 app CI를 실행한다. trigger/step 상대 순서·needs·fail-fast는 변경하지 않았다.
- 앞선 후보·old r1 앱 소스 QA는 보존한다. 이 ref 연결은 새 USER node 이미지의 런타임 수용이나 최종 exact CI 성공을 뜻하지 않는다. 원2 재검토·새 이미지·merged source 수용/배포는 아직 미완이며 설치·빌드·운영 변경0이다.

## 2026-11-13 — CI-33의 웹 runner non-root 소스 후보

최종 runner를 USER node로 고정하고 .next와 이미지 내부 cache의 소유권만 조정했다.
전체 node_modules와 기존 npm start/Compose 명령을 유지하며 next.config.ts를 명시 복사한다.
public 자산/worker는 기존 빌드 산출물을 그대로 보존한다. host chmod·root ENV·backend UID·UI/라이브러리 변경0이다.
이는 소스 후보이며 실제 새 이미지의 uid/config/cache/worker/start·로그인fixture·SSR/health QA는 미실행이다.
기존 native QA를 새 image profile 수용으로 소급하지 않는다. 실제 Common guard ref/새 이미지 QA/원2리뷰 뒤 최종 merged source에서 한 번 배포한다.

## 2026-11-13 — Node/npm 선택과 빈 테스트 성공 예외 제거 후보

- actual main faca2cee에서 agent/build-rules-weather-20261113을 만들고 기존 C11 branch를 보존했다.
- private frontend의 packageManager·engines, repo .nvmrc, anchor .npmrc를 Node22.23.1/npm12.0.1로 맞춘다. lock은 root engines만 갱신하며 의존성 graph/version/SRI·C11 vendor/원장은 보존한다.
- CI 설치 step에서 npm12를 전역 선택하고 strict ci를 사용한다. 기존 ignore-scripts/no-audit/no-fund 및 후속 step의 상대 순서는 유지한다. 기존 Alpine fresh stage 두 개에 검산된 Node digest/npm12를 적용하고 builder는 dependencies에서 이를 상속한다. ARG·ENV·공개 입력·label 계약을 바꾸지 않는다.
- lint는 max-warnings0, test는 passWithNoTests 없는 실제 vitest run을 사용한다. 실제 suite 존재와 기존 nonempty 증거를 기록하고 새 canonical 전후·품질 검증은 별도로 남긴다. README/AGENTS 명령은 Doctor full/blocking warning과 실제 script에 맞춘다.
- WSL 도구는22.22.2/11.19.1이므로 canonical 실행 성공으로 쓰지 않는다. 설치·full build·브라우저·운영 작업은0이며 새 Common checker/ref와 부모 heavy 슬롯 조정 전 publish를 보류한다. Python·데이터·도메인 UI·과거 실패/성공 원문을 수정하지 않는다.

## 2026-11-13 — 대표 위치 참조를 작은 DB 읽기로 분리

- `0040_region_locations`와 `/v1/weather/regions`를 추가했다. KMA 일반 날씨 성공 뒤 대표 참조를 원자 게시하고, 자체 writer가 바쁘거나 실패하면 이전 게시본을 보존한다. 기상 성공·원본·특보/출처 필터와 분리한다.
- 초기 무필터 저배율에서 전체 카탈로그 완료를 기다리지 않고 대표 ID를 사용한다. 검색·필터·상세 축척·카탈로그 완료 시 기존 집합 경로를 유지한다.
- 별도 PG18 WSL/Docker 각각38PASS·프런트 WSL330PASS·타입·lint 통과. 운영 DB·빌드·배포0이다. [계약·한계·최종 검증](reports/2026-11-13-region-location-read-model.md).
- 최종 프런트는 WSL/Docker 각각333PASS이며 두 독립 리뷰의 지적을 수정·정산했다. 초기 대표 선택/필터 완료/전체 목록 실패 회귀는 원3FAIL과 수정3PASS를 보존한다. 비밀값 부재 검사는 값 출력 없이 통과했다.

## 2026-11-13 — 예보 차트·지도 상세와 초기 DOM 개선

- 공식 EvilCharts ECharts 그래프를 지연 로드하고 시간별 원래 수치 표와 결측 의미를 유지한다. 측정 지점은 정보 창 링크로, 관측자료는 시간별 아래로 이동한다. 상단 조작과 지역명 축약을 적용했다.
- 전체 목록이 숨은 상태에서도 모든 버튼을 만들던 비용을 제거하고 이전 카탈로그 요청의 취소/후속 페이지 중단을 추가했다.
- 최신 main #227의 Node/npm·이미지 실행 계약을 보존했다. 이번 범위는 코드·시험·머지이며 production 빌드·배포는 하지 않는다. 원본·수집·DB 변경0,21개 요구 전체 완료 아님이다.
- [상세와 미완 범위](reports/2026-11-13-weather-chart-and-map-detail.md).
- 최종 제품fe4fb7c에서 WSL/Docker 전체 각각329PASS·타입 검사·변경 파일 lint 경고0을 확인했다. 두 독립 리뷰의 터치 영역·작은 기온 tooltip P2를 수정하고 재확인했다. 원321PASS/2FAIL과 Docker EROFS 실패는 보존한다. 빌드·운영 실화면·배포 수용과 구분한다.

## 2026-11-12 — C11 정본과 FocusScope fix2 채택

integration-11-review 단일pack의 원장7개·vendor7개를 동일 bytes로 동기화한다.
공통 producer a35481349d6747b4f13b958ae64d9c0bbd0b5413,
FocusScope source1752a539c8d5ae57961a0fa2702d2573d48fefe7의
1.3.1+kortravel.fix.2를 runtime file 직접 의존성과 root override로 연결한다.
Lightning CSS fix.4는 dev 필수이며 지도9a bytes를 유지한다. RN은 vendor/원장에만 두고 웹에 설치하지 않는다.
중앙 workflow 실행 코드는55a921b55d248106cbe320e7f5305f3d3cdb60fe를 유지한다.
C10 checkpoint·원925/e4·원 A/B와 전후 실패 로그를 보존한다.
n150 슬롯2에서 기존 cache를 재사용해 명시 file 설치/실제 UI94+tokens25+Scope15 bytes,
외부 C11 canonical guard 및 최종 frontend gate를 검증 중이다.
검증 완료·독립2리뷰·CI·merge·부모 go 전까지 배포하지 않는다. DB/API/RustFS/Dagster lifecycle 변경 없음.

# 2026-11-12 — 후보9 정책 검사기 동기화

UI/tokens의 후보8→9는 check-dependencies.mjs 한 파일씩만 다르며 실행 코드·CSS·metadata117개는 동일하다. 실제 설치 파일과 최신 중앙 정책 검사를 재확인했다. 앞선 단위304·타입·lint·Doctor0·production build 증거를 유지한다. n150의 별도 npm ci와 build도 성공했으나 브라우저는 서버 준비 단계에서 실패해 CLI 로그를 보존하도록 fixture를 보완했다. 후속 브라우저·독립2리뷰·CI·머지·운영 배포는 미완이다.

# 2026-11-12 — 공통 후보8 단일 산출물 채택

integration-8-review의 UI0.2.0/tokens0.1.1·Lightning CSS1.33.0+nativecss.fix.4를 같은 정본 파일로 설치했다. 지도 사용 앱은 기존 core1.0.1/web1.0.3의 같은 bytes를 유지한다. 설치된 모든 pack 파일의 원문 일치, 로컬·최신 외부 정책 검사, 단위·lint·타입·Doctor0을 확인했다. 중앙 CI 실행 코드는 common670a753으로 고정했다. 최종 브라우저·원격 CI·독립2리뷰·PR머지·운영 배포는 별도 gate다.

## 2026-11-11 — Weather 공통 Radix·표·지도 전환 후보

기존 미커밋 초안을 보존해 위치/주소/실행/원본/시간별 표를 공통 VirtualTable로,
안내·메뉴를 공통 shadcn/Radix로 연결했다. RHF·Zod 위치 폼, 인스턴스별 Zustand,
Pretendard 실제 로드, GitHub 지도 wrapper 소비를 적용했다. ESLint10/Doctor0.9.22 full
경고 차단·공통 버전/bytes/source guard·production Chromium20와 타일5를 CI에 연결했다.
후보3의 guard/lint/type/build/Doctor 진단0·일반 브라우저20/타일5·Ruff는 통과했다.
unit은303PASS/1FAIL(공통 LoginForm SSR 기본 admin 누락)로 전체 gate는 아직 실패다.
최종 해시 freeze·독립2리뷰·원격CI·PR/merge/push·운영 배포는 미실행이며 부모 소유다.
[정본·실패·남은 blocker](reports/common-unification-20261111-weather.md)와
[web 단독 이미지 배포 계획](runbooks/common-ui-web-release-20261111.md)을 남긴다.

## 2026-11-11 — KMA 호출 한도·Open-Meteo 중지와 자료 삭제 완료

PR208을 포함한 제품 `b52c980817be`의 새 API·수집기 이미지를 반영했다.
KMA SDK 클라이언트별 호출 한도는 5→10회/초이며, 승인 상태 재사용 상한60초를 검산했다.
Open-Meteo 두 일정과 제공처를 비활성화하고 배포 종료 뒤 원천
94,147건·fact 13,708,219건·현재값
1,113,651건·공개 파일 46,101개를
삭제했다. 혼합 요약 5,908개를 재계산하고 감사 이력은 유지했다.
원 일정·Manager·최초 부모 종료·잔여0·실제 API 응답을 확인했다.
[실제 결과와 참조 검산](reports/2026-11-11-kma-open-meteo-release.md).

## 2026-11-10 — 당시 main ea7fda1 세 역할 이미지 배포 완료

main ea7fda1(PR208/212~217)을 API0a27c0e2·수집기456a1478·웹a7048330에 반영했다. API/수집기 healthy·웹 running, schema0039/migration0·원27 상태·설정/키·다른 서비스 보존·Manager healthy·최초 배포 부모0/done/Main0/cgroup부재/자식85종료를 확인했다. Weather만 공식 취소17건·old worker0 뒤 교체했고 이미 저장된 대상 run 카운터는 동일하다. 기존 정확 main CI 성공과 운영6HTTP200·PC 화면을 확인했다. 모바일375도 지도 준비 뒤 목록·서울 위치 상세·내일 상태·시간별 그래프를 확인했다. 브라우저 오류·가로 넘침0, logout200, 소유 브라우저 자식 종료를 확인했다. [실제 근거·실패 이력·한계](reports/2026-11-10-latest-main-image-release.md).

## 2026-11-10 — main3bcda7e1·역할별 복호 캐시 실제 반영

PR219/220의 API4c9741b6·수집기40ad395f를 반영했다. API64MiB/8192·Dagster4MiB/1024의 실제 모듈/환경 일치, healthy·원27 복원·Manager·두 첫 부모0/자식 종료·6HTTP200을 확인했다. 웹/DB/다른 서비스·설정은 보존했으며 전체 export 성능 달성으로 확대하지 않는다. [정본과 한계](reports/2026-11-10-decode-cache-release.md).

## 2026-11-09 — 강제 중지 승인 후 최신 API·수집기 배포 완료

사용자의 “강제 중지하고 올려” 지시에 따라 Weather 실행·큐4건을 공식 강제 취소했고, 실제 terminal3CANCELED/1FAILURE·old worker0을 확인했다. app 실패 이력과 이미 저장된499,968건은 그대로이며 canonical 회수 변경도0이었다. 수집기를 제품8723afc/이미지68c093c9·CIDb1626cea로 교체했다. 같은 API f3f7a4a8/CID810b4885와 웹·다른 서비스·설정/키는 보존했다.

API·수집기 healthy, source SHA·실효 설정/키·DB0039, 원 Weather27 일정 복원, Manager healthy, 최초 Invocation8a75bb1f2b2949898fde4003ecc087a5 실제0/done·Main0·cgroup부재·소유 자식 종료까지 확인했다. 반영 뒤 HTTP health/version200과 새 수집기의 CommonCLI-I live gRPC0도 확인했다. 자연 대기 부모의 사용자 취소1·첫 SAFE 정책 거부1은 각각 원문으로 보존했다. 반복 빌드·migration·백업/복원·원본 삭제는 없었다.

제품은 최신2d5282f와 실행 AST가 같고, 해당 head의 Python/frontend CI42529909792는 모두 SUCCESS다. WSL/Docker PG18각127개 및 GC후속각58개 통과를 보존한다(겹침 합산 없음). serving current 최초52.435초·daily13.114초·상태 만료 뒤current23.840초이므로 최초1초·cold/p95 달성으로 쓰지 않는다. [최종 근거·한계](reports/2026-11-09-cold-export-read.md).

### 2026-11-09 실제 API 반영·수집기 자연 종료 대기

제품8723afc/API f3f7a4a8·CID810b4885·실제12201이 healthy이며 source SHA·Settings5초/키·DB0039를 확인했다. serving HTTP current52.435초200/조건부172.79ms304, daily13.114초200/99.70ms304, 상태 만료 뒤 current23.840초200이다. 별도 ASGI 표본29.262/6.222초와 구분하고 최초 지연·stale 한계를 보존한다. 후속 GC58개는 WSL/Docker 모두 통과했고 전체 Ruff13개는 AST 동일 서식 보정 뒤 통과했다. 두 최소 이미지와 원 build 부모 done은 확인했으나 배포 Root49e389/첫Invb3db는 기존 수집/큐 자연 종료 중이다. CS·원27복원·Manager·첫 배포 부모 종료는 아직 미완이다. [정본](reports/2026-11-09-cold-export-read.md).

## 2026-11-09 — 최신 main 리베이스·최초 export 구성 후속

main PR209의 파일 단위 잠금·writer 재시도를 보존하여 리베이스했다. CI 회귀 보정 `554dafc`와 최신 cohort 조회 배치·일별 같은 RR의 coverage 중복 검산 제거를 구현했고 WSL/Docker PG18 각127개가 통과했다. 계측 없는 별도 실제 ASGI 프로세스에서 current100개29.262초200/30445.50ms·daily10개6.222초200/30462.77ms를 관측했다. current 항목 SHA·원천 시각·stale는 보존했다. 프로파일 current97.897초503·원 CI 실패·최초1초 목표 미달을 그대로 남긴다. 원자적 pin/GC 경계 시험 후속과 최소 API/CS 이미지 실제 배포가 남았다. [원문과 한계](reports/2026-11-09-cold-export-read.md).

## 2026-11-08 — 완료 페이지 재사용·PG16/18 최종 API 실제 수용

제품2bda70e3/API cbb036c1·CID71e996cd·실제12201을 반영했다. PG18.6/schema0039·상태60초·SQL5초·원 Weather27/Transport20 상태·웹/수집기/다른 서비스·설정/키를 보존했고 Manager healthy·최초 빌드/배포/HTTP 부모 done/Main0/cgroup부재·소유자식 종료를 확인했다. 0039는 최초 한 번만 적용했으며 마지막 API 보정에서는 migration0이다.

동일 읽기 경로의 실제13응답에서 재사용66.73~221.56ms·전체 재구성19.70~54.41초였다. PG16/18 설치 호환 보정 후 새 이미지 current는44.203초200·조건부 재사용340.44ms304, health/version200·미인증401이었다. 부하/원천이 다른 표본이며 전체1초·p95/cold 목표를 충족한 것으로 쓰지 않는다. source stale·미제공과 원503/CI 실패는 보존한다. 최초·60초 만료 뒤 재구성은 W-EXPORT-SLOW-20261108의 남은 한계다. [실측·검증·정본](reports/2026-11-08-aggressive-export-read.md).

## 2026-11-08 — 완료 페이지 재사용 실측과 PG16 호환 보완

API b369d35d의 실제 13응답을 관측했다. 현재·일별 재사용은 66.73~221.56ms이며 최초·60초 만료 뒤 재구성은 19.70~54.41초다. 인증401·health200·조건부304와 실제 source clock/stale를 보존했고, 전체1초·cold/p95 달성으로 확대하지 않는다. 실제 최초 HTTP 부모는 done/Main0/cgroup부재다.

CI PG16은 NOT NULL의 pg_constraint 표현 차이로 0039 설치 검증에 실패했다. attnotnull 필수 검산과 PK/CHECK/FK/추가열·제약 거부는 유지하고 표현만 정규화했다. PG16/18 WSL 각39개, Docker 각40개(전체 Alembic 체인 포함)가 통과했다. 읽기 proof·트리거·DDL·0039 본문은 그대로이며 원 CI 실패는 보존한다. schema0039를 다시 실행하지 않고 API만 최신 이미지로 보정한다. [실측과 한계](reports/2026-11-08-aggressive-export-read.md).

## 2026-11-08 — 완료 페이지 무결성의 작은 DB proof

삭제/epoch를같은TX에기록하는0039와snapshot·3행catalog proof로반복3305키조회를제거했다. 정상발행INSERT/UPDATE는counter잠금없음, DROP/DISABLE/유실failclosed와파일검산·상태60초·SQL5초를보존했다. WSL/Docker PG18각126PASS. 앞선d249실제503/35~57초는보존하고새이미지·실제HTTP수용을진행한다. [원장](reports/2026-11-08-aggressive-export-read.md).

## 2026-11-08 — 남은 조회 지연·대표 카드 겹침 수정

2026-11-08 Weather 추가 공격적 조회 개선: 검증 완료 페이지의 제한된 재사용·요청 기반 생성(주기적 재생성 폐기)·metadata 구성 밖으로 파일 guard 이동과 짧은 snapshot pin commit을 구현했다. WSL/Docker PG18각85개 통과, nativeR2의 current503/daily1.94~40.80초와 원 실패를 보존한다. 아직 새 이미지/네트워크 수용 전이다. [원장](reports/2026-11-08-aggressive-export-read.md).

2026-11-08 남은 조회·대표 카드 후속3이미지와 마지막 Weather 웹 전용 수정을 실제 배포하고 n150 PC/모바일·Manager/원47상태/첫 부모 종료로 수용했다. [보고서](reports/2026-11-08-remaining-read-and-overlap.md)에 실제 HTTP/이전 실패·한계를 정산했다. 정본 SHA 04a0622ca18995913794218d73ed0591040c532e1978fe8bd6a46ddb71502786. 전체1초/원천 stale는 남는다.

2026-11-08 실제 카드 접근은 수정됐으며 지도 전환 중 빈 마커 자식의 크기 측정 오류를 추가 재현했다. 유효한 host/button 쌍을 같은 배치에 사용하도록 수정·집중 검산하고 Weather 웹만 반영한다. [원장](reports/2026-11-08-remaining-read-and-overlap.md).

2026-11-08 후속 HTTP200/304와 Transport PC/모바일을 수용했고 Weather 접기 뒤 버튼 이동의 마지막 모바일 가림을 재현했다. 형제 access 높이를 관측하는1줄·회귀1개를 WSL/Docker34개씩으로 검산했으며 Weather web만 추가 반영한다. [원장](reports/2026-11-08-remaining-read-and-overlap.md).

2026-11-08 첫3역할 배포는 실제0으로 완료했으나 HTTP current503/일부 카드 입력·복합 모바일 수용 실패를 보존했다. 실제 재현에 따른4키집합 조회/배열 목록·summary 입력/명시 접기 후속을 검증했으며 새 이미지 반영이 남았다. [원장](reports/2026-11-08-remaining-read-and-overlap.md).

실제 프로파일에서 current 렌더44.85초·freeze37.81초와 캐시 무결성 JOIN의SQL57014를 관측했다. 같은 RR의 PK두조회로 같은 존재 검증을 유지하고, 비압축 plan전체8MiB가 증명된 때만1024행 fetch를 허용하며 그 외128행을 유지한다. snapshot 참조는 순서·FK·TX를 유지한단일UNNEST INSERT로 저장한다. 후보 렌더30.49초 관측 뒤 느린ref크기예비조회는제거했다. WSL/DockerPG18최종54개씩통과,SQL5초·상태60초·원본/파일검증은보존한다. UI도 원좌표/표시값/특보·키보드를보존한대표pill충돌분리와스크롤목록을수정하고WSL/Docker32개씩·타입/린트·28대표Firefoxfixture를검산했다. 아직 새 API/UI 이미지 배포 전이다.

실제 새 이미지·Manager/일정·HTTP·n150 PC/모바일 결과는 배포 뒤 별도로 정산한다. 기존 실패와 속도 목표 미달은 유지한다. 원장 weather-transport-remains-20261108/plan.json, UI 원문 fuel-region-overlap-20261108/manifest.json. 새 리뷰/SDK설치/백업복원 게이트는 추가하지 않는다.

## 2026-11-08 — 최대60초 승인 상태 캐시 실제 배포, export 지연은 잔존

최종 n150 Firefox157 PC/모바일 지도·현재/내일·시간별 그래프·logout200·자식 종료를 수용하고 실제 캡처를 검토했다. 이미지 반영 task는 완료 목록으로 이동했으며 current 최초503/긴 조회는 다음 성능 과제로 남긴다.

제품0180e52308daac5f2f099dc7b459cfd0d84f2417 API8eb03b24/CID96c88441를 실제 반영했다. 같은CScc0491e/f7939f6b·웹508a438·schema0038·5초 설정·키·원27일정/다른 서비스는 보존했다. 실제 실행 API 소스 SHA·캐시 초기화/60초를 확인하고 Manager healthy·정산Inv9b2ab84cb3c64f18a667c4c45d399b57 실제done/Main0/cgroup부재·28자식 종료0을 확인했다. 최초 current는75.74초503이며 실패로 보존했다. 이후 current48.02초200, daily30.95/14.59/17.31초200·source_status stale다. 모든 API200/304·1초·cold/p95 목표를 달성한 것으로 쓰지 않는다. [실제 수용과 남은 한계](reports/2026-11-08-selection-cache-release.md).

## 2026-11-08 — 상태 캐시의 불변 plan 유실 즉시 검사 보완

승인 최대60초 상태 캐시의 hit에도 공개 세대/불변 plan 존재를 같은 요청 RR에서 검산한다. LRU 잠금 밖에서 실행하고 유실 entry는 버린다. WSL/Docker PG18 후속21개 통과와 실제3306개 SHA·stale/시각 동일을 확인했다. 존재 검사를 포함한 hit0.639/0.624초를 측정했으며 과거 cache 자체9~19ms와 구분한다. 미제출56e30063 묶음은 보존하고 후속 최신 입력으로 다시 고정한다. 기존 Root b6a5의 자연 drain은 계속하며 대량 유가 지도 추가 최적화도 별도로 진행한다.

## 2026-11-08 — 소유자 승인 최대60초 상태 캐시·묶음 조회 구현

현재·일별 export의45초 초과를 보존하고 추가 병목을 줄였다. 소유자는 최신 수집·실패 상태 반영 지연 최대1분을 명시 선택했다. API current/daily에만 최대60초·상한16MiB의 승인 상태 캐시를 적용하고 원천 기준 시각·파일/참조 검증·cursor/ETag·5초 SQL 제한을 유지한다. 조회 전부터 시간을 재며 직렬화 후 만료에도200/304 대신503을 낸다. 소유·시도·세대·run 조회는 시도별 묶음 CTE로 줄이되 JSON 원본 epoch 판정을 보존한다. WSL/Docker PG18 각각134개와 용량 보완 뒤 경계8개가 통과했다(겹침 합산 없음). 실제3306개 선택 부분의 첫17.60초/재사용9~19ms는 HTTP 수치가 아니다. 기존 배포 Root b6a5 자연 종료 뒤 이 reader 변경은 API만 새 이미지로 반영하며 아직 운영 수용 전이다. [원문·한계](reports/2026-11-07-read-next.md).

## 2026-11-07 — 추가 조회 개선 구현·집중 검증, 새 배포 진행

사용자 추가 요청으로 Transport의 부모/장소 좌표 이중 검증 구성과 Weather의 JSON UTF-8 크기 중복 계산을 줄였다. 값·검증·상태/신선도·예산을 보존한 국소 전후 검산과 Transport WSL/Docker PG18각26개·Weather각40개를 통과했다. 겹침은 합산하지 않는다. Weather5초 초과 원 관측과 wall이 좋아지지 않은 cohort batch 후보를 보존했고 timeout 확대/추정 index 변경은 하지 않았다. 새 이미지·실제 배포는 아직 완료 전이며 기존 수집 자연 종료 정책을 유지한다. [근거와 남은 실제 단계](reports/2026-11-07-read-next.md).

## 2026-11-07 — Weather 세 회차 최종 이미지·실제 수용 완료

제품7ccf88a를 API034cfebc·수집기93d11ca7에 반영했다. 원27일정 복원·Manager healthy·설정/키5초·schema0038·웹/다른 서비스 보존과 최초 Invocation1f98e72c의 실제 done·Main0·cgroup 부재·모든 자식 종료를 확인했다. 기존 수집과 worker는 자연 종료했으며 최종 배포 migration은 없었다.

실제 HTTP10요청은200/304였다. 단일 관측 current100행19.73초/조건부12.12초, daily10행12.13초/조건부9.74초, 위치500행0.79초/조건부0.59초였다. 이전 current45초 초과·daily22~30초는 원문으로 보존하며, 서로 다른 부하·재사용 상태의 단일 관측을 p95·전국/cold 보장으로 바꾸지 않는다. stale·일부 날씨/미세먼지 미제공은 남아 있다. Firefox157 PC1440/모바일375 상세·내일·시간별24열 그래프·overflow0·logout200·브라우저 종료와 실제 캡처를 확인했다. 정본은 Git 밖 release-final/final-acceptance.json(SHA306ef3b49c7308fd9d6af52c250d8c6ae15f5590612d3c8ee8b2ee4f277fb479)이다.

다음은 Transport의 같은 관점 세 회차다. Weather 완료분을 재배포·반복 검증하거나 문서 변경으로 이미지를 재빌드하지 않는다. Draft PR208·백업/복원 생략·새 리뷰/머지 없음은 유지한다.

## 2026-11-07 — 1회차 배포 종료·원 일정 복원, 최종 이미지 빌드 시작

기존 KMA·Open-Meteo·WeatherAPI 수집과 worker가 자연 종료한 뒤 API481f5478·수집기14a8764c의 제품674d6f8 반영을 마쳤다. 원 Weather27개 상태 복원·Manager healthy·설정/키·웹/다른 서비스 보존과 최초 Invocation07ab4b4의 실제 done·Main0·cgroup 부재·모든 자식 종료를 확인했다. 실제 수용 원문은 Git 밖 release-cycle1/deployment-r2에 보존했다. 최초 배포의 실패 원문과 current45초 초과·daily22~30초는 여전히 별도 한계다.

최신 실제 CID·schema0038을 확인하고 제품7ccf88a의 최소 API/수집기 빌드를 단 한 번 시작했다. 첫 Invocation18c1f460/Root7b91d8807c는 정상 G/R 획득을 기다리고 있으며, 아직 빌드·최종 배포 성공이 아니다. 웹·의존성·Alembic은 같으므로 웹 빌드·migration을 반복하지 않는다. 최종 Weather 이미지의 실제 수용 뒤 Transport 세 회차를 진행한다.

## 2026-11-07 — 자연 종료 진척과 최종 세 회차 배포 묶음 고정

‘진행’ 지시 뒤 기존 KMA 단기예보 b7add516의 공식 SUCCESS 종료를 확인했다. 실행 중인 Open-Meteo 예보와 기존 대기는 그대로 보존하며 Root07ab4b4를 중복·중단하지 않는다. 최종7ccf88a 소스 묶음과 W1 실제 이미지 기반의 최소API/CS 빌드 입력을 Git 밖 release-final에 고정했다. 의존성·웹·Alembic은674와 같고 migration은 없다. 기존 부모의 실제 종료·원27복원·Manager healthy 전에는 dispatch하지 않는 가드를 확인했으며 intent·새Root는 생성되지 않았다. 준비된 묶음을 이미지 빌드 완료로 표현하지 않는다. 자동 후속에 해당 경로와 실제 선행 조건을 갱신했다.

## 2026-11-07 — 3회차 fetch 왕복 축소 구현·검증

JSON 개선 뒤 남은 server cursor108회를 측정하고 ref256행·plan128행의 고정 묶음으로 줄였다. 격리 PG18 교대 실험의3306개 plan/ref 결과는 같았고108→43회·중앙값124.26→92.34ms였다. 투영 JSON의 묶음별 최대는16/32MiB이며 Python 객체까지 포함한 RSS 상한은 아니다. 단건·전체8MiB·행·파일 상한과 오류 때 cursor 닫기는 유지했고 WSL/Docker 집중95개씩 통과했다.

Weather 세 회차의 코드 개선·집중 검증은 완료했으나2·3회차의 새 이미지 반영은 아직이다. 1회차 API674d6f8/DB0038은 운영 중이고 기존 수집기의 자연 종료를 기다리는 Root07ab4b4를 중복하지 않는다. 모든 Weather 반영과 실제 수용 뒤 Transport 세 회차를 진행한다. [근거와 한계](reports/2026-11-07-read-max-optimization.md).

## 2026-11-07 — 1회차 API·DB 반영, 2회차 JSON 계산 개선 검증

제품674d6f8 API481f5478/DB0038을 반영하고 Firefox PC1440·모바일375의 상세/시간별 화면과 위치 export200/304를 확인했다. 첫 migration 실패·자기 invalid index 복구·41행 지문 보존은 원문으로 분리했다. 수집기는 실행·대기 중 작업의 자연 종료를 기다리며 원 일정은 일시중지 상태다. 아직 전체 배포 부모 종료·수집기 반영 완료가 아니다.

실제 current45초 초과·daily22~30초를 남은 병목으로 기록했다. 읽기 전용 native freeze profile에서4757번 JSON 예산 해석이 cProfile 포함30.16초를 차지했다. 같은 크기 상한·정규 hash를 유지하는 C encoder 경로로 바꿨고 WSL/Docker 집중95개씩 통과했다. 합성3306scope/1451위치 계산116.64→28.12ms와 native 후보 freeze34.80초는 각각의 측정 범위이며 전체 HTTP p95가 아니다. 2회차 코드는 아직 운영 이미지에 없다. [근거](reports/2026-11-07-read-max-optimization.md).

## 2026-11-07 — 조회 성능 1회차 전체 확정 항목 반영 중

사용자 지시로 첫 검토의 확정 병목 전체를 구현한다. inventory/generation·owner/attempt 배치 조회, 최소15분을 보장하는 분 단위 TTL 연장, DB-only 위치/일별 조회의 파일 guard 분리, snapshot 선택 조건의 저장 projection(0038), 내용 기반 불변 descriptor·artifact 해석 캐시와 export 경로별 계측이다. 원천 상태·파일 유실/변조·cursor 검증은 유지한다. WSL 격리 PG18 집중189개·후속58개, Docker 집중243개가 통과했다. 캐시 보완·전체 migration 경로의 최종 집중20개도 WSL/Docker 각각 통과했다. 합성5000point 재검증은12.89→4.54ms였다(운영 p95가 아님). 운영은 아직 제품3a4ae3f/DB0037이며 개선 제품 배포 완료가 아니다. [측정과 남은 회차](reports/2026-11-07-read-max-optimization.md), Draft PR208.

## 2026-11-07 — PR207 최신 API·수집기 이미지 배포 완료

제품3a4ae3f에 PR207 24시간 신선도 창 개선을 통합해 API·수집기를 반영했다. 웹·DB0037·사용자 설정과 다른 서비스를 유지했고 원27개 상태 복원·Manager healthy·부모 실제 종료·API200/304·PC/모바일을 확인했다. 실제 backfill·백업/복원은 실행하지 않았다. [배포 원문과 검증 범위](reports/2026-11-07-weather-pr207-release.md).

## 2026-11-07 — reader 공유 guard를 파일 읽기로 좁힌다(collector 쓰기 굶주림)

- #205 보유 계측: 배포 뒤 45분에 publish 153·승격 CAS 17건이 2초 넘게 대기했고 138건이 5초 상한(실패)이었다.
  reader가 첫 페이지 freeze(현재 49초·초단기 70초) 내내 공유 guard를 쥔 탓이다. `artifact_write_failed`→
  `PLAN_SEAL_FAILED`가 6시간마다 450~700건(배포 전후 같음)이라 그 위치 승인이 버려져 지연이 쌓였다.
- 이제 공유 guard는 artifact 파일 하나 읽는 동안만(`read_shared`). freeze·health는 DB만 보고, 읽을 파일은 commit된
  snapshot ref·head·보존 창이 GC에서 지킨다(GC 경합 시험). 요약 reducer도 같다. collector publish·승격 CAS는 guard
  대기 상한에 걸리면 짧게 쉬고 두 번 더 시도한다(`ExportArtifactStore.exclusive`).

## 2026-11-07 — 신선도 창 24시간(값은 만료까지), 일간 요약 backfill 실행

- 소유자 결정(b): SDK 승인 값은 만료(72시간)까지 내되, meta.source_collected_at·stale·미확인은 24시간 안 승인만 센다
  (`FRESHNESS_WINDOW` = 만료 하한에서 파생). 원인은 응답에서 빠진 산림청 산악기상 3곳(krforest-6912·6903·3037)의
  11-04 21:04 승인이었다.
- #206 backfill을 odroid에서 실행(03:44~04:33Z, systemd nice 10, 100건·0.5초 쉼): KMA 실황 원천 62,322건, 요약 행
  약 63,500건 갱신, 건너뜀 0. Map 확인은 #1440 댓글.

## 2026-11-07 — PR206 최신 API·수집기 이미지 배포 완료

제품87a0b50에 PR206 일간 요약 복구 기능을 통합해 API·수집기를 반영했다. 웹·DB0037·사용자 설정과 다른 서비스를 유지했고 원27개 상태 복원·Manager healthy·부모 실제 종료·API200/304·PC/모바일을 확인했다. 실제 backfill·백업/복원은 실행하지 않았다. [배포 원문과 검증 범위](reports/2026-11-07-weather-pr206-release.md).

## 2026-11-07 — 일간 요약 공백(10-25~11-01) backfill, current·daily freshness stale 원인

- Map #1440: W5 표본이 10-25·26·28~11-01 0, 10-27 대부분 0. publisher 일시중지(~11-02 03:13Z) 동안 attempt
  19만 8천 건이 SUPERSEDED로 퇴역해 그 날짜 승인 generation이 없다. 정규화 fact는 보존 7일로 10-31 이전이
  사라졌지만 원천 응답(`weather_source_records`)은 10-15부터 남아 있다(KMA 실황 10-25~11-01 55,664건, 성공 run 연결).
- `export_daily_backfill.backfill_daily_from_kma_nowcast`: 성공 run의 KMA 실황 원천을 수집 때와 같은 정규화·reducer로
  기존 요약에 합친다(head·generation 불변, 같은 값이면 쓰지 않음, 묶음마다 짧은 TX와 쉼). KMA가 winner 첫째라
  다른 제공처는 KMA가 비운 시간만 채웠을 것이고 그것은 복구하지 않는다.
- freshness: Map current·daily `source_collected_at` 11-04 21:04는 산림청 산악기상 3곳(krforest-6912·6903·3037)이
  cohort에 남아 있으나 응답에서 빠져(`not_in_response` 24시간 45건) SDK 만료 72시간까지 가장 오래된 승인으로 남은
  것이다. 수집 schedule은 정상이다.

## 2026-11-06 — PR205 API·수집기 배포와 실제 동작 확인 완료

제품ba66543의 API4e59e13·CS7cabfec을 반영하고 실제 reader guard5초·API200/304·PC/모바일 상세/시간별/지도를 확인했다. 웹508a438·DB0037·사용자 설정은 보존했다. 원27상태 복원·Manager healthy·배포 부모 최초 Invocation done/종료까지 정산했다. [실제 이미지와 수용 범위](reports/2026-11-06-weather-reader205-release.md).

## 2026-11-05 — #200·#202·#203 배포 뒤 재측정, reader guard 대기 2초→5초

배포(odroid API·code-server 9acc4090, 11:32Z·13:29Z) 뒤 13:30~21:06Z(7.6시간, export 요청 약 560건) 읽기 전용 실측:

| 지표 | 배포 전(11-03, 12시간) | 배포 뒤 |
| --- | --- | --- |
| `ExportGuardTimeout` 503 | 190(15.8/h) | 48(6.3/h) |
| `statement_timeout` 503 | 13(1.08/h) | 8(1.05/h) |
| 진짜 부재 503 | 2 | 0 |
| 첫 페이지 short·external·current·daily | 118~196·89~149·27~46·16~37초 | 144·126·32·18초(load 13) |
| `approved_source_selection` current(warm) | SQL 약 8.4초 | SQL 약 1.3초, 전체 4.0초 |
| current·daily `source_collected_at` | 10-26 | 11-02 21:10·11-03 21:36(SDK 72시간 만료 경계) |

- Map(n150) weather_state 13:30Z 뒤: current 14/15(1건 503 페이지 재시도+step 재시도로 480초 상한), daily 8/8,
  short 3/3(run 전체 217·278·245초, 요청 300초 안), external 2/2, ultra_short 3/8(5건 하한 거부 — 배포 직후 원천 지연,
  18:48부터 회복).
- 남은 guard 503은 짧은 배타 보유(collector `publish`의 파일 쓰기+eMMC fsync, GC, 승격 CAS)가 2초를 넘는 경우다.
  이 PR: reader 공유 guard 대기 기본 5초(`KOR_TRAVEL_WEATHER_SERVICE_EXPORT_READER_GUARD_SECONDS`, 0.5~10),
  배타 writer가 reader를 막은 시간(turnstile 취득→해제)을 보유자별 histogram(`ktw_export_guard_exclusive_hold_seconds{holder}`)과
  2초 초과 경고 log로 남긴다. 주의: API export 전체가 `CapacityLimiter(2)`를 공유하므로 guard를 기다리는 reader가 최대 5초 동안
  token을 쥐어 `/status` 등이 그만큼 줄을 설 수 있다(정확성 문제는 아니다, 배포 뒤 지연으로 확인).

## 2026-11-05 — 최신 Weather 세 역할 배포·실제 화면 확인 완료

main240f342(PR200~203)과 기존 상세 UI/성능 기능을 합친 제품9acc409를 웹508a438·API99bdacb·CS1731ff3에 반영했다. 같은 DB0037·원26상태 복원·새 특보 일정·Manager healthy·배포 최초 Invocation 실제 done/종료를 확인했다. PC/모바일 상세·시간별·지도와 실제 HTTP를 확인했고 최초 조건부503은 보존했다. [실제 이미지·검증 범위·원 실패](reports/2026-11-05-latest-weather-release.md).

## 2026-11-03 — 읽기 개선 API와 DB0036 실제 수용

제품539d6의 API4c349d를 실제 포트12201로 반영했다. 기존 웹·수집 서버·환경·일정을 보존했고 Manager healthy·부모 실제0/MainPID0/cgroup 부재를 확인했다. 첫0036의 invalid index는 원 실패를 남긴 채 정확 자기 객체만 검산해 일반 REINDEX 후 같은0036 정상 upgrade로 복구했다. DROP·stamp·행 삭제는 없으며37행의 식별자/digest/clock 지문이 같다. 실제500행200·304를 확인했고 최초GuardTimeout503과 운영 배율 미측정의 한계도 [수용 기록](reports/2026-11-03-weather-read-performance.md)에 남겼다. 새 백업·복원·독립 리뷰는 추가하지 않았다.

## 2026-11-03 — PR199의 0035 전용 migration 시험 계약 수정

CI41543400028의 유일한 실패는 0035 전용 시험이 최신 head0036을 적용하고 0035를 기대한 점이었다.
같은 실패를 로컬 PG16에서 재현하고 해당 시험의 upgrade target 두 곳만 0035로 한정했다.
하루별 부분 commit·잠금 해제 후 재시도·최신 head schema 계약을 Python3.12/PG16 3개,
WSL Python3.13/PG16 3개와 Docker 3개로 확인했다. 시험 ruff 통과, 제품 코드와 writer 변경은 없다.
[원 CI·수정 범위](reports/2026-11-03-weather-read-performance.md#pr199-ci의-0035-전용-시험-후속).

## 2026-11-03 — reference 조회와 export 직렬화 반복 비용 개선

큰 JSON을 종류 조건으로 반복 해석하는 W1을 실제 로컬 PG18에서 재현하고 0036의 작은 generated
종류 컬럼으로 바꿨다. 같은 snapshot을 선택하며 warm77.2→6.2ms였다. DTO 검증을 유지한 304 직렬화
생략·200 직접 JSON과 예보 metric 단일 순회를 함께 반영했다. Docker67·최종추가16, WSL 추가16·
공개마커23·Alembic/daily14와 ruff 통과. 운영 변경 없이 feature branch 구현만 완료했다.
[측정과 한계](reports/2026-11-03-weather-read-performance.md).

## 2026-11-03 — PR198 새 API 이미지 운영 반영 완료

제품 `643bb34e094f474486ef872a7e6fdbe5c9dfbcaa`의 API 새 이미지`b4da586588b4`를 포트12201에 반영했다. 일시 경합503/Retry-After 분류14사례, 실제 health/status200·15항목, Manager healthy와 배포 부모 실제0/정상 종료를 확인했다. 웹·수집기·일정·다른 서비스·환경은 보존했고 백업·복원은 사용자 지시로 생략했다. [실제 이미지·원 실패·검증 범위](reports/2026-11-03-pr198-api-release.md).

## 2026-11-03 — 승격의 배타 guard를 최종 CAS로 줄인다(reader 503의 주원인)

- Map 회전(t1103a, 02:14Z) 뒤 12시간 export 503(읽기 전용 집계, API 539d6c87): `ExportGuardTimeout` 190,
  `statement_timeout` 13, 진짜 부재(`ExportSnapshotUnavailable`) 2. 경합 503의 대부분은 publisher가 승격 전체
  (receipt 검증·파일 hash·point 해석·digest·직전 파일 재검증·CAS)를 배타 guard로 잡는 동안 reader가 2초 대기에
  걸린 것이다. Map #1437의 페이지 재시도(5·10·20초)가 대부분을 흡수했고, 중기 09:40 run 하나가 12번 503 끝에
  실패해 10:40에 회복했다.
- 단기예보 Map 적재(02:30·05:30·08:30·11:30): 첫 페이지 약 200·165·155·263초(run 시작 기준 상한),
  둘째 페이지 11·19·41·114초 — 300초 read timeout 안이지만 11:30은 여유 약 37초.
- 이 PR: 검증은 guard 밖(같은 thread의 verify→read는 hash 한 번), 배타 guard는 최종 head CAS에만 잡고 그 안에서
  새 generation이 가리킬 파일의 존재·크기만 확인한다. 검증 중 파일은 GC가 지우지 않는다(미공개 attempt receipt·
  승격 pin·현재 head 참조). reader guard 대기 2초는 그대로 두고 배포 뒤 재측정한다.

## 2026-11-03 — 승인 만료(오래된 지점이 export freshness를 끌어내리지 않게)·#198 배포 뒤 실측

- 운영 current·daily meta.source_collected_at이 10-26으로 묶인 원인: 같은 cohort 안에서 응답에서 계속 빠지는
  지점(krforest-5914, open_meteo khoa-f8ff·krex-073 등, not_in_response)의 6일 전 승인이 "현재값"으로 계속
  나갔다. 회전으로 빠진 scope가 아니다(회전 밖 행은 KMA에만 있고 수 시간 안에 갱신된다).
- `source_expiry(dataset) = max(24h, 2 × source_max_age)`: 이 나이를 넘은 위치별 승인은 값·meta·미확인
  판정에서 뺀다(coverage 공백). 원천 전체가 만료되면 그 원천 없이 내보내고 stale이다(503 아님). daily는
  만료 위치의 개별 조회를 503 대신 200 stale·sample_count 0으로 낸다.
- Map 쪽 예상 효과(배포 뒤 대조용): open_meteo_current 약 2곳·open_meteo_forecast 약 10곳·krforest_mountain 5곳·
  airkorea 7곳의 값이 빠지고 위치 수는 그대로(하한 거부 없음), current·daily source_collected_at이 10-26에서
  살아 있는 scope 기준(11-02)으로 간다. openweathermap_current처럼 slow lane이 밀려 3시간을 넘은 원천은
  계속 stale이 맞다.
- #198 배포(API 643bb34e, 21:42Z) 뒤 읽기 전용 실측: 503 5/54건 전부 `ExportGuardTimeout`→
  `EXPORT_TEMPORARILY_UNAVAILABLE` + `Retry-After: 5`(mid 직접 표본으로 확인), statement_timeout 0, 진짜
  NOT_READY 0. 첫 페이지 freeze 지연은 16:30Z(slow lane 한가) current 27.5·ultra 34·short 118·external 89·
  daily 16초, 22:05Z(openweathermap current·weatherapi forecast·airkorea 동시 진행) 46·44·196·149·37초.
  short 196초는 Map read timeout 300초에 가깝다. `approved_source_selection`은 inventory join 0.3~1.2초로
  줄었고 남은 시간은 scope_owners/attempts join(1~5초)·run_id 조회(0.8~1.4초)다 — 다음 PR.

## 2026-11-03 — export 읽기 경합 503 구분·승인 inventory 조회 축소

- Map weather_state가 받은 503은 export 부재가 아니라 읽기 경합이었다(freeze 문장 5초 상한·artifact
  guard 2초 대기). 이제 그 503은 `EXPORT_TEMPORARILY_UNAVAILABLE` + `Retry-After: 5`이고
  `EXPORT_NOT_READY`는 완결 export 부재(와 결함)에만 남는다. OpenAPI 503에 두 code와 header를 적었다.
- `approved_source_selection`: 위치마다 attempts·scope_plans를 PK로 찾던 inventory join을 generations
  join만으로 줄였다. odroid 읽기 전용 EXPLAIN: current 29k→1k buffer, 0.36~3.0초→0.3초. run_id는 cohort
  대조가 필요한 attempt만 따로 읽고, attempt 이력이 정리돼도 승인 위치는 남기되 미확인으로 표시한다.
- 같은 함수의 Python 시간(descriptor 해석·namespace, 약 5초)은 #196 namespace 캐시 배포 뒤 재측정한다.

## 2026-11-02 — #194 CS 배포(odroid)·Map 하한 실측

## 2026-11-02 전체 PR 새 이미지 반영 완료

제품 소스 `ccaed85630efba4df3220e2797b152d05e100ac4`의 새 이미지를 운영에 반영했다. 웹부터 교체한 뒤 수집 자연 종료·migration·API/수집 서버 교체·원 일정 복원·Manager metadata 정산을 마쳤다. Firefox PC/모바일 실제 결과와 범위는 [통합 배포 기록](reports/2026-11-02-all-pr-images-release.md)에 정리했다. 백업·복원과 추가 독립 리뷰는 사용자 지시로 생략했다.


- CS만 `9e70cc8e`로 교체했다(09:27Z, G 안). 단기예보 run은 상한 tag를 14400으로 늘려 보호했고,
  `adopt --replace-current`로 등록했다(verify healthy). 교체 뒤 fresh 승격이 tick당 27~50건으로 돈다.
- Map 소비 실측(n150): 위치 1451·current 1414·초단기 1203·중기 21(중기 target 21곳)·W5 1451 적재.
  단기는 위치 273곳(완결 약 340~375곳)이라 Map 하한 1,000을 넘지 못했다. 외부 예보 한 페이지는 약 100초,
  단기는 약 73초라 Map read timeout 60초를 넘겼다. Map #1435(하한)와 Manager #576(timeout env)로 고친다.
- export page 고정비 약 18초의 위치: `export_forecasts._freeze_forecasts` →
  `export_inventory_selection.approved_source_selection`. 이 DB 조회가 부하 때 5초 상한에 걸려 503이 된다(후속 과제).

## 2026-11-02 — export 재개(소유자 지시)·current/forecast 분리·publisher 처리량 보강

- 소유자 재개 지시로 odroid `weather_export_publisher` sensor를 시작했다(03:13Z). 일시중지
  동안 쌓인 pending attempt 233,173건 때문에 tick의 retire·fresh·sweep 세 단계가 모두 5초
  statement 상한에 걸려 진행이 0이었다. 배포된 제품 함수의 같은 SQL·기록으로(statement 상한만
  600초) 198,028건을 SUPERSEDED로 퇴역했고(남은 pending 5.5천 건 = 현재 소유자), 이어 같은
  제품 함수의 일회성 catch-up 실행(lease 보유, statement 60초)으로 승격을 따라잡게 했다.
- 원인 실측(EXPLAIN ANALYZE, 읽기 전용): retire 두 문장과 fresh 후보 조회는 pending 행마다
  소유권 JSON 판정을 건다. 포화된 odroid에서 행당 1~2 ms라 5.5천 행에 6~12초다. fresh가
  한 번도 돌지 못해 sweep(행당 약 0.7초)만 남았고, 생성(시간당 약 2천 건)을 따라가지 못했다.
- 이 PR: fresh는 승격 후보가 남은 최근 SUCCESS run 2개씩만 보고(싼 열로 run을 먼저 고른다)
  일괄 퇴역은 프로세스당 5분마다다. W-EXP-SPLIT-01: open_meteo·openweathermap·weatherapi를
  current(기존 phase)와 forecast(+90분) job·schedule로 나눴다. 두 part 모두 slow 그룹(상한 1)이라
  sweep은 분리 전처럼 한 번에 하나이고 같은 provider의 두 run도 겹치지 않는다(요청 간격 보존).
  `kma_short_forecast_job` 상한은 7200→10800초(10-27부터 거의 매번 2시간 상한에 회수).
- 운영의 실행 중 kma_short run 하나는 tag `dagster/max_runtime`을 14400으로 늘려 회수를 피했다.
  geo 전량 적재 run은 소유자 지시로 건드리지 않았다.

## 2026-10-31 — 빈 특보 안내 영역 제거 운영 수용

사용자 요청대로 특보 없는 위치의 지도·상세 설명과 칸을 숨겼다. 웹 b8962e9만 반영하고
실제 PC/모바일 배너·설명·특보 패널0을 확인했다. API·수집기·설정은 유지했다.
unit0·Manager healthy·CI 성공·브라우저9PID 잔여0이다. [실제 결과](reports/2026-10-31-alert-weather-separation.md).

## 2026-10-31 — 특보 오표시 수정 운영 수용

API·웹 c712956과 실제 PC1440/모바일375에서 뇌우 오변환 제거·구역 미확인 특보 제외를 확인했다.
제품/시험7af4e75 CI 성공·Manager healthy이며 수집기·기존 서비스·DB를 유지했다.
원 배포 시작 확인 실패1과 UI/등록 검사 실패는 보존했고 재빌드·재배포 없이 실제 상태를 정산했다.
공식 구역 자료 연결은 미완이다. [원문·전후 캡처·실제 이미지](reports/2026-10-31-alert-weather-separation.md).

## 2026-10-31 — 특보의 뇌우 오표시와 지역 적용 분리

풍랑주의보를 날씨 storm으로 바꾸는 분기를 제거하고 실제 날씨 코드를 유지한다.
구역 없는 특보 목록을 특정 위치의 유효 특보로 사용하지 않도록 API 읽기에 정확한 구역 검증·미확인 안내를 추가했다.
원문·저장 fact·수집 실행은 보존한다. [원인·계약·검증](reports/2026-10-31-alert-weather-separation.md).

## 2026-10-31 — 날씨 상세·지역 대표값 실제 운영 확인

API·웹 `e8733c5e`만 반영하고 수집기·다른 서비스·환경·DB를 유지했다.
실제 Firefox1440/375에서 현재 기온 API/화면 일치·내일 예보·10/12px 부가 정보·시간별 그래프·확대 전환을 확인했다.
최초 metadata 역할명 오류와 시험 도구의 잘못된 접근성 선택자/확대 경계 실패는 별도 보존했다.
정본 역할명으로 metadata를 정산했고 최종 두 화면 검사는 실제0으로 끝났다.
행정구역 별칭 중복 그룹과 미제공 자료는 완료로 만들지 않는다.
[실측 원장](reports/2026-10-31-details-regional-live.md).

## 2026-10-31 — 배포 전 실제 필드와 최신 예보 우선순위 보완

James/Popper가 지적한 현재 관측보다 예보 기온을 우선하던 문제, 새 발표보다 항목 수가 많은 옛 예보를 고르던 문제,
외부 제공처 정본 PRECIP_PROB/UV_INDEX 키 누락을 시험3개에서 재현해 수정했다. 운영 변경은 아직 없다.

## 2026-10-31 — 현재·내일 날씨와 마지막 시간별 그래프

위치 상세에 현재/내일 요약, 미세먼지 등 지표, 마지막 시간별 기온 그래프·강수/습도/바람을 배치했다.
한국 날짜 경계와 미제공·0도·결측 공백을 검사했다. 고정 예시 데이터의 수정 전후 Firefox750/375 캡처를 보존했다.
WSL/Docker 회귀30개, 타입·UI lint·Next 빌드, 별도 PG16 관련 API9개·Ruff 통과.
기존 지역 DTO 변경의 CI 예상값과 OpenAPI 누락도 보완했다. [범위·전후 비교](architecture/regional-weather-details.md).
운영 배포나 실측 자료 전체 수용은 아니다.

## 2026-10-30 — 지역별 날씨 대표값·유가 평균과 상세 예보

첨부 화면을 참고한 날씨 현재/시간별 상세와 줌8/12 행정구역 전환을 구현했다.
유가는 전체 지역의 유효 최신 가격을 유종별 집계하고, 날씨는 좌표가 일치하는 저장 역주소의 실제 대표 지점을 선택한다.
[계약·검증 범위](architecture/regional-weather-details.md). 운영 배포/수집 변경은 없다.

## 2026-10-29 — 최신 Weather 전체 이미지 배포

- 최신 제품 소스 `ad4ee5350a50804e34b84679be29d7a743f9e443`로 API·관리 웹·Dagster 코드서버를
  ARM64에서 새로 빌드해 배포했다. 현재 세 역할의 OCI revision과 실제 이미지 ID, Manager의
  migrate 포함 네 역할 등록·검증·Compose 해석이 일치한다.
- 작은 요약 표 백업 후 `0035_daily_precip_coverage`를 적용했다. 23:37 KST의 재조회에서
  요약 1,086행과 잘못 확정된 부분 강수 0행을 확인했다. 교체 대상 외 컨테이너 16개의 ID·이미지·시작 시각은 유지했다.
- 장시간 예약 수집 4건에는 `SAFE_TERMINATE`만 요청했다. 3건은 CANCELED 후 같은 설정·태그의
  `ALL_STEPS` 재실행을 등록했고, Open-Meteo는 SUCCESS여서 재실행하지 않았다. 재실행은
  Weatherstack SUCCESS·기상청 특보/초단기예보 STARTED이며 전체 수집 완료로 확대하지 않는다.
- 교체 후 확인의 TimeoutError 원기록을 보존했다. 이후 현재 코드서버의 serverId와 workspace
  LOADED 일치, 현재 이미지·DB·건강 상태를 검증해 schedule·sensor 합계 21개 RUNNING/2개 STOPPED를 복원했다.
  API·CS export True는 기존 값이며 취소된 publisher와 native incarnation recovery는 계속 STOPPED다.
- 별도 Firefox 기능 재검증 15항목은 실제 종료 0으로 통과했다. 지도·선택 기온·상세·제공처 필터,
  PC1440/모바일375·실타일·로그아웃과 쿠키 0·소유 프로세스 0을 확인했다. 최초 로그인 PASS와 지도
  504·검증기 저배율 전제 오류 FAIL을 보존하며, 재검증을 cold 25초·전국 전체 수용으로 바꾸지 않는다.
  [배포·실패·복구·UI 검증 범위](reports/2026-10-29-latest-weather-deployment.md).
  기존 retention·export 재개·Map 연동 과제는 완료로 바꾸지 않는다. 아래 기록은 각 시점의 이력이다.

## 2026-10-28 — API21d9 단독 배포·첫 cold 지도 수용 완료

- [PR #190](https://github.com/digitie/kor-travel-weather/pull/190)은 main `0683431`로 머지됐다.
  실제 배포는 검증한 원 후보 `21d9ea9`의 API 한 개이며, 웹 a707·CS e393·공용 daemon과
  schema0034를 유지했다. 병합 main의0035/export/UI 추가 변경을 배포한 것은 아니다.
- 배포 뒤 별도 마커 예열 없이 첫 Firefox 실행29개가 실제 종료0으로 통과했다.
  첫60지점×3의 HTTP200·본문 완료는18.075/16.469/17.593초, 고유180지점·동시2다.
  PC1440/모바일375의 지도 면적·오버레이·실타일·단위/DTO·초점/Escape·로그아웃 쿠키0과
  소유10PID 부재·runtime 불변을 확인했다. 세 묶음 전체 경과34.074초이며 전국 전체25초 보장은 아니다.
- **W-MARKER-PREFIX-01**을 완료 목록으로 옮긴다. 이전 a707 첫 cold26초대 FAIL과 warm R17,
  각 QA 원장은 보존한다. API·CS export True/publisher STOP을 유지했고 외부 소비자 OFF는
  이번에 직접 관측하지 않았다. retention·특보 지역 정합과 다른 과제는 완료로 바꾸지 않는다.
  [실제 배포·검증 범위·증거](reports/2026-10-28-marker-prefix-deployment-acceptance.md).
- 다음은 해당 보고서의 별도 미수용 범위를 기존 담당 과제에서 검토한다. 아래 이전 항목의
  미배포·미수용 표현은 각 작성 시점의 이력이며 이 절이 이번 한정 수용의 정본이다.

## 2026-10-28 — 특보 후보와 mainbd561 통합 검증 구분

- 원21d9·150개 양환경 검증은 보존하고 별도 WT에서 mainbd561을 정상 merge한다.
  marker 함수 원문은 그대로이며 main의 export 보완27줄도 보존한다.
- main의0035/export/UI는 별도 추가 제품이다. 통합 관련 시험·CI 전체는 새 head로 회수한다.
  운영a707 API·웹/e393 CS·schema0034와 publisher/소비 flags는 이번 작업에서 바꾸지 않는다.
  원21d9 API-only 배포 여부는 Root의 별도 최종 동결 뒤 판단한다.
  [검증과 배포 범위](reports/2026-10-28-marker-alert-prefix.md#최신-main-통합과-배포-범위).

## 2026-10-28 — 특보 적격 prefix·정렬 의미 보존과 운영 실패 정산

- a707 API·웹 실제 배포 뒤 최초 cold 세 응답26초대 FAIL을 유지한다. 별도 R17 warm 진단은
  지도 면적·오버레이·타일·℃/풍속·키보드·로그아웃을 확인했지만 cold 수용이 아니다.
- 실제 한 지점 계획의 옛 fact35회 검산을 근거로 최근 적격 행이 예산을 채운 경우만 CASE로
  불필요 검산을 생략한다. LATERAL prefix, C 문자열 순서, 전체 payload와 기존 reducer를 검산한다.
- 관련 WSL150/Docker150 PASS·actual0·독립 wait0·자식 종료·연결0을 회수했다.
  schema/provider/writer/DTO/동시성/timeout·운영 설정 변경0이며 전체 지연 해결은 미입증이다.
  [변경·반례·실제 운영 구분](reports/2026-10-28-marker-alert-prefix.md).

## 2026-10-28 — 운영 API210·웹5098 공개 기본UI21 수용

- fresh f192 capability와 두 소스 리뷰 뒤 실제21개가20.241초에 통과했다. 목록1450/tile20/API4·오류0·탐색abort6별도, 로그인/로그아웃·쿠키/보호화면과 소유 C7 정리·7runtime 전후동일을 수용했다.
- 첫125 실패는 driver/21case 미실행으로 보존하며 제품실패로 확정하지 않는다. 옛UI39와현재이미지 동일성은 주장하지 않는다.
- 공유plane2는여전히unhealthy였고 mounted dagster.yaml 지문 불일치 진단만했다. 기본21PASS는마커성능·추가상호작용/모바일·전체plane건강·retention완료가 아니다. export desired STOPPED와제품/운영설정을 유지한다.
- 문서base는main d9d0(PR187 포함)이지만 수용은 API210/CS e393/web5098만이다. [실제 수용·원실패·남은범위](reports/2026-10-28-retention-catalog-and-current-source.md#후속-공개-기본-ui21-수용). 아래기록은당시이력으로보존한다.

## 2026-10-28 — 실제 마커 실패 보존·요청 예산과 특보 부분 인덱스 후속

- Root R4 API210/image1b3d 교체(actual0) 뒤에도 cold60×3의19701/30020/21016ms 중1개가504였다.
  CS e393/web5098·일정21R2S와 API endpoint의 `service_exports_enabled=True`는 유지했고 모바일/overlay 미실행·로그아웃 쿠키0을 분리해 기록했다.
- browser 동시2/in-flight 공유/실패수동retry/숨은상세조회제거와 generic 특보 고정 predicate를 보완한다.
  Backend 집중 WSL56/Docker56 actual0, frontend WSL/Docker265·타입/린트/WSL build actual0이다.
  source7/lock/vendor 보존과 소유 QA 정리를 확인했으며 원 fixture2실패도 남겼다.
- 제품이 같은1d2 WSL전체1518 PASS/actual0과 시험 한 파일만 보완한a707 Docker전체1517 PASS/
  1 SKIP/actual0·독립 wait0을 회수했다. Docker의1 SKIP는 Docker CLI가 없는 배포 계약 검사다.
- 최초 WSL27실패(실행기 spawn/PYCACHE)와 첫 Docker2실패(06:01 미공개 중기회차 fixture)를 보존했다.
  전자는 같은27건 PASS, 후자는 SDK 공개 회차 함수로만 보완해06:01/18:01의 기존2파트를 각각
  2 FAIL→2 PASS, 현재 시각2 PASS로 검산했다. 제품·SDK·timeout·assert 변경0이다.
- 소유 QA PG/nonceDB/fixture/volume/network를 정상 exit0·잔여0으로 정리했다. PR187 정확 CI·리뷰와
  배포/liveUI는 별도이며21:33 UTC R6 입력은False/None·새 배포0이다. export/publisher/소비 flags/GC·
  공용 daemon·CS 변경0이고 운영20초 지연이 해결됐다고 하지 않는다.
  [변경·검증·현재 운영 구분](reports/2026-10-28-marker-request-budget.md).

## 2026-10-28 — retention 카탈로그 실측·현재 API 소스 정합

- API는 외부 전환된main210이며 release/파일지문을 확인했다. old source guard의 DB진입 전 실패를 보존했고 current에 결박한 bounded RO1회만 정산한다. 이번 문서의 새 운영 변경은0이다.
- retention parent+16leaf coverage·valid/ready/live와 current value_id PK를 확인했다. 누락index 가설 근거는 없고 current11index/INCLUDE4가 현재 관측이다. NOT VALID FK17과 통계live899만/dead120만을 orphan·병목·정확행수로 단정하지 않는다.
- 자연7 SUCCESS/1 STARTED·8 materialization 21만facts 진척도 모두remaining/budget_exhausted다. 과거6h 정리는 미완이고 위치지연상한·통계reset 경위 미상·CPU/IO 미측정 한계를 유지한다.
- export publisher desired STOPPED를 유지한다. 과거APIe393/web5098 UI21은 당시수용이며 현재210 UI재검증이 아니다. [관측·원실패·남은수용](reports/2026-10-28-retention-catalog-and-current-source.md). 아래 기록은 각 작성시점 이력이다.

## 2026-10-28 — 특보 hash 전역 스캔 경계와 CI 시험 입력 보강

- 정확1bafa CI756 1510/3FAIL·757 1511/2FAIL 원문을 보존했다. 기존 SQL recorder 대역과23시 변조 no-op를
  실제2RED→2GREEN으로 보완했다. export 제품/설정은 변경하지 않는다.
- 통계가 있는 ownPG에서 EXISTS가 모든 fact 파티션의 hash로 바뀌는 RED를 재현했다. OFFSET0 계획 경계로
  상관 복합키 조회를 유지하며 통계 유무/제공처/custom·generic 계획을 검산한다. 관련 집중119PASS194.13초다.
  최종 정확source의 Docker/CI/독립리뷰와 운영25초 수용은 별도다. [정산](reports/2026-10-28-marker-alert-validity-query.md).

## 2026-10-28 — 실제 지도 특보 유효기간의 반복 조회 제거 후보

- 원6312 후보 의미를 유지하며 EXISTS로 별도512키 검산을 제거했다. 무필터 최적화를 기본 지도 경로로
  추정한 이전 분석 오류는 명시 정정하고 원 실패/증거를 보존한다.
- 요청 밖80행 추가로2480회 검산된 초안 반례를 재현하고 위치 ANY 조건으로2400회로 제한했다.
  원 후보의14 SELECT/검산8, 새후보6/검산0 및 파티션 pruning은 소유 PG의 합성 증거다.
- 최종 집중/CI/독립 리뷰와 운영 수용은 구분한다. [정산·미검증](reports/2026-10-28-marker-alert-validity-query.md).

## 2026-10-27 — TCP 회귀의 준비 실패 정리 보완

- 정확72 CI는 Python1505 PASS·frontend 성공이다. 독립 리뷰의 시험 정리 P2는 별도
  작업 트리에서만 보완했다. 원72 전체 두 실행의 source/DB/의존성은 고정한다.
- app/socket/bind/thread 시작/DROP 실패 mock5 RED→5 PASS, 정상 TCP+mock6 PASS를
  확인했다. ExitStack으로 UUID DB·engine·socket·worker 정리를 생성 단계마다 등록하고
  DROP 실패에도 admin.dispose를 보장한다. 제품 app·의존성·fixture/조회 조건은 동일하다.
  [실패 원문·범위·합성 검증 경계](reports/2026-10-27-marker-disconnect-admission.md).

## 2026-10-27 — 지도 취소 PR의 CI fixture 적재 단위 보완

- 정확962 CI는 Python1504 PASS/1 FAIL이었다. 조회 전9,600행 projection INSERT의
  FK 검사30초 초과 원문을 보존하고, 같은57,600행/FK/assert/조회 예산을 유지한 채
  적재 statement만960행으로 나눴다. 기존 원본 로컬 진단19.54초/보완19.51초 모두
  통과했으므로 CI 초과의 로컬 재현이나 전체 속도 개선으로 확대하지 않는다.
- ASGI/API 집중167 PASS·TCP 취소 RED→GREEN은 보존한다. 별도 disk-backed2GiB/1CPU
  PG와 두 nonce DB만 준비했으며 whole은 미실행, 운영 변경0이다.
  [원문·범위·다음 게이트](reports/2026-10-27-marker-disconnect-admission.md).

## 2026-10-27 — 기본 지도 경로 정정과 대기 중 취소의 DB 진입 방지

- 실제UI는6종류를명시한다. PR180의 `kinds=None` 최적화를 기본지도 경로로 추정한
  오류를 정정하되 기존계획·실패·전체시험 결과는 원래범위로 보존했다.
- PR178의순수 ASGI middleware와실제disconnect시험만분리해 main5098에적용했다.
  입장전/대기중취소는499·새DB작업0, 정상동시2와실행중thread의자연완료를구분한다.
- 운영추가조회·provider/job·이미지변경0. 소유PG의실제6종류7SELECT/수화와EXPLAIN ONLY,
  actualASGI RED→GREEN을저장했다. [보고서](reports/2026-10-27-marker-disconnect-admission.md).

## 2026-10-27 — Codex PR(2026-10-17 이후 머지분) 상세 리뷰 정리 PR

2026-10-17 이후 머지된 Codex PR 63개의 리뷰 결과 53건을 main `a9f54ff`(#173 포함)에서
다시 확인하고 작업(W01~W15)을 한 PR에 묶었다. #174~#177·#182·#183·#185 머지 뒤 main `9b29362`로 rebase했다.
머지·배포는 소유자 승인 뒤다.

- export 가용성: 미래 시각이 없는 위치는 예보·중기 페이지에서 빼고 stale(W01). W5 전체
  목록의 최초 미승인 anchor는 503 대신 stale, AirKorea는 W5 필수 원천에서 제외(W02, ADR-102).
  W5 fallback 날짜 창을 오늘 KST로 이동(W03). KMA 전용 예보 style은 export 경로가 없는 활성
  provider와 무관(W05, #159 회귀). 재사용 handle TTL 연장(W06), 만료 6시간 뒤 handle 정리(W07,
  ADR-103).
- publisher: 후보 단위 오류 격리·수집 중 run의 잠금 없는 판정·tick 단위 Dagster 조회 기억(W08)은
  작업 중 머지된 #176이 같은 내용을 더 넓게 구현해 이 PR에서 뺐다(#176 위로 rebase). W4 저장 scope가 catalog와
  맞지 않으면 유효 scope만 기록하고 pending 해제(W09).
- API: export 응답의 검증·직렬화·gzip을 worker thread로 옮기고 503/422 원인 분류를 로그로
  남긴다(W10). marker 취소의 `BaseHTTPMiddleware` 문제(W11)는 같은 수정을 실제 TCP 시험과 함께 담은
  #184로 넘기고 이 PR에서 뺐다(같은 middleware 중복·충돌 방지). 2026-10-28 소유자 지시(옵션 c)로 두 구현을
  비교했다: middleware는 같은 blob(`a7f6c51`)이고 #184 시험이 이 PR 시험의 상위집합(실제 Uvicorn/TCP,
  두 배치 뒤 대기 중 취소, 6종류)이라 #184(머지 `9521d16`)를 남긴다. #184 머지 뒤 main을 merge해
  journal·resume 충돌만 풀었다.
- 데이터: 강수 합계·무강수는 구간6시간 RN1이 모두 있을 때만 확정하고 0035가 기존 행을
  고친다(W04). 0022는 INVALID 인덱스 뒤 재실행 가능(W13). 결측 실황 격자의 준비 attempt를
  NO_NORMALIZED_POINTS/NOT_INGESTED로 닫는다(W14).
- UI: 필터 로딩 중 선택·상세·카메라 보존(로딩 중에는 이전 목록의 같은 위치를 선택으로 유지해
  선택 ID가 흔들리지 않는다), 기본 카메라로 시작하면 첫 선택 이동에서 확대, 예보 종류만 고르면
  현재값 조회 생략, 소스 필터 접근성 이름에 현재 선택 포함(W12).
- 배포 메모: 0035는 하루씩 commit한다. 옛 publisher가 보정 뒤 닫힌 구간을 부분 합으로 다시 쓰지
  않도록 publisher sensor를 멈춘 채 migrate→교체하거나 교체 뒤 migrate한다. W02로 W5 selection
  digest가 바뀌어 배포 전 snapshot은 W5 fallback으로 쓰이지 않는다(배포 직후 reducer가 늦으면
  첫 성공 전까지 503 가능).
- 검증은 n150 컨테이너 CI-parity와 GitHub CI 결과를 PR 본문에 남긴다. 보류·기각 항목과 이유도
  PR 본문과 [남은 작업](tasks.md)에 있다. #174·#175가 고친 코드 영역과 겹치지 않는다.

## 2026-10-27 — 현재 Dagster 재배포 불필요 확인·export 취소

- 실제 API/collector는e393(PR176), web은main5098(PR177)이다. e393→5098의Python/Dagster/build/migration 입력은 같아 #174 CommonAA·retention 개선이 이미 운영 중임을 확인했고 중복 build/교체하지 않았다.
- API/CS CommonAA19 source와Weather핵심6hash, actualschema0034/정본API12201 health/version200, 자연schedule retention SUCCESS156.153초를 새 RO로 확인했다. 7runtime·daemon·NVMe 원상태를 보존했으며 CPU/RSS 효과는 미측정이다.
- 사용자 취소에 따라 `weather_export_publisher` sensor1만 STOPPED로 변경·readback했다. 이미 시작된tick111545는 자연SKIPPED로 끝났다. 다른47-native 집합의 나머지 상태/flags/API/data는 변경0이다. 앞으로 이 sensor는 original-RUNNING 복원 예외인 **desired STOPPED**다.
- 현재source 공개UI21은 두 source 리뷰·단독browser슬롯 뒤21/21 PASS18.705초로 수용했다(목록1450/tile20/API2005, 로그아웃·쿠키삭제·로그인복귀/C7없음·7runtime불변). ERR_ABORTED11은 별도다.
- 다음 자연retention도SUCCESS154.611초·resumed true/facts41000을 확인했다. 뒤 materialization의 약4.65일/stall1은 **삭제 위치 기반 lag 상한 지표이며 실제 oldest age가 아니다**. 정시 valid_at bucket 안에서는 진척 중에도 상한이 오를 수 있어 두 표본으로 정체를 확정하지 않는다. 남은행이 있어 과거6h 물리 정리 완료는 미수용이다. [현재 source·취소·UI와 한계](reports/2026-10-27-current-dagster-and-export-cancellation.md). 아래는 각 작성 시점의 이력이며 예전 미배포/새publisher재개 표현을 현재desired state로 읽지 않는다.

## 2026-10-27 — 소유자 결정 세 건 기록과 odroid release 표지 제안

- 소유자가 "권장대로"로 세 건을 정했다. [결정](decisions.md)·[백로그](tasks.md)에 남겼다.
  (1) export 목표 일시중지 — Map `weather_state_*` schedule(locations 제외)·PinVi weather flag는 꺼 둔 채,
  KHOA 해수욕장 한 곳 catalog 좌표 수정은 보류. (2) 외부 날씨 current 약 1시간 지연은 export 재개 때
  current/forecast job 분리로 푼다(W-EXP-SPLIT-01). "run SUCCESS 뒤 승격" 규칙은 유지하고 step 단위
  판정은 하지 않는다. (3) PR #176 artifact GC는 `dry_run`으로 약 1주 관찰 뒤 `delete`(W-EXP-GC-01,
  목표 2026-11-03). `dry_run`은 guard 안 재확인을 돌리지 않으므로 그 시간은 `delete` 첫 tick에서 다시 본다.
- odroid에 현재 weather release 기록이 없어 weather173/176 배포가 엇갈린 일을 계기로
  `/srv/ktdm-releases/weather-current` 표지와 runbook 문구를
  [제안](reports/2026-10-27-odroid-weather-current-release-pointer.md)했다. **Codex 합의 필요**이며
  odroid는 바꾸지 않았다. 코드 변경 없음(문서만).

## 2026-10-27 — 공용 UI dev.9(로그인 hydration 준비 경계) 고정

- Common main `aa232ad`(PR #47, T-217)의 `git archive`에서 격리 Docker(Node 22.22.2·npm 11.19.1) fresh
  `npm ci`·build·check·UI79 뒤 `npm pack -w packages/ui`로 재생성했다. SHA256 `b738d882…b403`(27파일)으로
  Common 기록·Transport 채택 산출물과 byte 단위로 같다. package.json·lock(version·resolved·integrity)만 바꿨다.
- 공용 `LoginForm`은 SSR·최초 hydration 동안 입력·제출을 native disabled로 두고 handler 준비 뒤 연다.
  Weather 래퍼는 공개 props만 쓰므로 앱 코드 변경은 없다. 래퍼의 서버 렌더가 세 슬롯을 닫는지 SSR Vitest를
  추가했다. 기존 Playwright 로그인은 `fill()`/`click()`이 활성화를 기다리므로 그대로일 것으로 보지만 CI 밖이라
  시험 결과는 아니다. hydration 전 제출 버튼은 전역 `button:disabled`로 잠시 흐리고, 자동완성은 비활성 입력을
  채우지 않을 수 있다. tokens `0.1.0`과 dev.6~dev.8은 보존한다.
  [vendor 기록](../packages/kor-travel-weather-admin/frontend/vendor/README.md).

## 2026-10-27 — Weather173 운영 교체 완료·마커 지연 후속 진행

- 배포 merge a9f54의 세 이미지/0034를06:35UTC에 반영했다. 원래21 RUNNING/2 STOPPED·공용 daemon·타 서비스 보존,
  기존 네 인덱스 OID 보존·자연 publisher와 새 정기 current 수집 재개를 확인했다.
- 이 정산 기준 소스 main1766889의 PR #174/#175는 머지됐으며 이번 운영 a9 이미지에는
  포함되지 않았다. 아래 기존 진행 상태는 각 작성 시점의 이력이다.
- 실제 Chromium PC1440/375의 지도 면적·상세 오버레이·실제 가평14.4 값/시각은 통과했다.
  **마커 latency는 미완**이다. 후속60×3의19.506/29.884/28.324초 중 두 개가25초 상한을 넘었다.
  초기70초 수용기 실패·명시 ERR_ABORTED6개를 원본 보존하며 빠른 응답 성공으로 대체하지 않는다.
- [배포·긴 중지 구간·UI 실패와 후속](reports/2026-10-27-weather173-deployment-and-latency.md).
  다음 한 작업은 저장된 실제60IDs/시각과 query/predicate/index/조인/정렬의 병목을 좁히는 것이다.
  취소 safepoint·기존 인덱스 baseline rollback·pause 전 장기 run 대기는 별도 운영 P1이다.

## 2026-10-27 — Common aa232ad 고정과 단기예보 정리 상시 실패 수정(PR #174)

- Common pin을 `e746e4b` → main `aa232ad5f255233184de80eceaab2e9b6ccb00c9`로 바꿨다(pyproject 두 파일·
  uv.lock·health 채택 시험). 그 사이 Python 변경은 #44 `daemon_pool`의 opt-in
  `KOR_TRAVEL_DAGSTER_WORKSPACE_RELOAD_SECONDS`(60|180)뿐이며 공용 daemon 전용이라 Weather 코드 변경은 없다.
  `@kor-travel/ui` dev.9 vendoring은 이 PR 머지 뒤 별도 PR로 한다.
- odroid 읽기 전용 실측: `weather_short_forecast_retention_job`은 10-20 22:50Z 마지막 성공 뒤 상시 FAILURE
  (최근7일 FAILURE835). a164db3 커밋 메시지의 "성공 0"은 그 뒤 기간의 뜻이다. 매 batch가 부분
  인덱스 머리의 dead 약236만 항목(1020/1021/1022, 마지막 autovacuum 10-20~22)을 후보 SELECT와 EXISTS로
  두 번 지났고(머리 탐색 cold 15.3초·34,708 read), 진척이 있어도 완료가 아니면 Failure였다.
- 수정: 부분 인덱스 순서의 위치 이어 읽기(batch는 앞 마지막 키 뒤, 실행은 앞 materialization의
  `resume_*`), 잠근 행의 tableoid+ctid 삭제, lock_timeout 대기(SKIP LOCKED 제거), 잠금/timeout은 batch
  연기. [원인·동작·확인 방법](architecture/shortterm-retention.md#2026-10-27-상시-실패와-이어-읽기).
- 적대 리뷰 반영: 위치는 정책 해시·DB 이름·경계 앞섬·24시간 주기 머리 훑기로 검사한 뒤에만 쓰고
  (훑기가 시간 초과면 같은 실행이 저장 위치에서 이어 정리), dry-run은 진척이 아니다.
- 소유자 지시(job이 실패를 멈출 것) 반영: Failure는 진척0과 "24시간 넘게 뒤처진 채 지연 상한이 7회(약70분) 연속
  줄지 않음"뿐이다. 뒤처져도 줄고 있으면 SUCCESS+warning이다. 실행당 예산을 설정
  `KOR_TRAVEL_WEATHER_SHORT_FORECAST_RETENTION_BUDGET_SECONDS`(기본150초, 상한180초)로 올려 유입의 약2.5배로 했다.
- 운영 쓰기·VACUUM·DDL은 하지 않았다. 남은 한계는 pointer FK 검사의 무작위 PK 탐색 비용이다.

## 2026-10-27 — 지도 마커 배치 병목과 미확인 표시 보강 중

실제 UI 면적/상세 통과와 별도로 마커 배치504·미확인 구름 오표시를 재현했다.
0034의 현재/예보·제공처 prefix 부분 인덱스, 다중 제공처 대표 병합, 특보512키 스트리밍,
미확인 표시·지도 전용 재조회를 보강했다. 집중PG15/계약27·migration보호31·frontend259/type/lint/build·
Ruff는 통과했고 정확 후속 정확SHA 전체CI/2인 리뷰와 수집 종료 뒤 운영 수용은 진행 중이다.
[실측·실패안·인덱스 비용·배포/되돌리기 경계](reports/2026-10-27-marker-batch-and-unknown.md).

후속 독립 리뷰에서504 뒤 검색 결과0/종류해제 시 옛 재조회가 남는 경계를 두 회귀로
재현하고 조회할 위치가 있을 때만 노출하도록 보강했다. 위치 복귀 시 실제 요청도 확인했다.

후속1bda CI의1318통과/1실패는57,600행 fixture FK 적재의30초 한계였다.
측정 쿼리/timeout/FK는 바꾸지 않고 적재를10지점씩 나누고 총행 수를 검산했다.

첫 후보5ba2의 CI Python1299/frontend257은 통과했다. 리뷰의 인덱스 소유/정의·schema
충돌 보호를 별도 worktree/DB에서 보강했으며 원본 전체 실행과 운영 수집은 보존했다.

## 2026-10-27 — Weather171 배포·기존 metrics·공개 UI 수용 정산

- PR #171의 최종74482는 정확 lock CI Python1292·frontend253/type/lint/build 및 독립2인
  검토를 통과했고 같은 전체 tree의 main `95020bd5`로 병합됐다. 아래 초안/실패 기록은
  당시 상태로 보존한다.
- 2026-10-26 공식 배포에서 API·code-server·웹 세 이미지가95020으로 교체되고 migration0033을
  적용했다. API/CS는 healthy, 웹은 healthcheck 없이 running이다. 공개 UI21개는14.970초에
  통과했고 로그인/쿠키·메뉴/지도·기존 자료 조회·재조회·로그아웃/보호화면·정확 정리를 확인했다.
- 기존 CS metrics listener의 단일 GET은2241B·HTTP200/server_up1·0.066120초다. 앞선 감사도구의
  source/scrape 단계 FAIL과 구분한다. 실제 memo-hit 횟수·운영 CPU/RSS 개선·장시간 안정성은
  미측정이며 기존 합성 CPU 비교를 운영 효과로 환산하지 않는다.
- 2026-10-26 07:06Z에 원래21RUNNING/2STOPPED만 복원했다. export publisher와 native recovery는
  STOPPED를 유지하고 Map 연동 신규 활성화0·공유 daemon/타 instigator 변경0이다.
- 이 문서 작업은 저장 원장만 검산했다. 새 배포/수집/HTTP/SSH/PG 실행0이며 원본 미커밋 metrics
  파일4개는 보존했다. [범위·원장·남은 수용](reports/2026-10-27-weather171-deployment-closure.md).

## 2026-10-26 — metrics scrape의 중복 raw key 검증 제한 메모

- 최신 main5d7에서 별도 branch와 [Draft PR #171](https://github.com/digitie/kor-travel-weather/pull/171)을 만들고 설계571db9d→구현86f4c15를 작게 push했다. 원본 미커밋 metrics 파일4개는 보존했다.
- preflight 지역 set4096개/262144문자만 보존하며 초과 새 key는 원 검증을 계속한다. 새 scrape·merge-race 재시도는 새 set이다. merge·무결성·파일 격리·수집/API 계약은 그대로다.
- 새10회귀 PASS/전체Ruff PASS, 합성979×64KiB/32key endpoint fresh ABBA×2는 CPU 중앙0.135418→0.081760초/응답5152B 전체 동일이다. 운영 ARM·whole수집·RSS 개선은 수용하지 않았다.
- 로컬 기본 PG autouse 연결거부 및 구 Common/KMA import 실패는 환경 이력으로 분리했다. frontend CI는86f4에서 PASS지만 Python/최종 head CI·두 독립 리뷰는 아직 미완이다. main merge·운영 적용은 Root의 후속 범위다.
- [설계·회귀·측정과 한계](design/2026-10-26-metrics-scrape-key-validation.md). 과거 기록은 아래 원문으로 보존한다.

## 2026-10-25 — 지도 타일 회복·목록 경고 가림 P2 수정과 Common 최종 pin

- source `3554f7c`의 CI40176053743 전체 SUCCESS·Docker253/type·native Chromium 실제 API/타일375/1440 PASS는 이전 후보의 증거로 보존한다.
- 독립 Popper·James가 최초 load 이후 타일503→회복 때 오류가 남는 P2를 각각 지적했다.
  운영 키 없이 실제 MapLibre의 타일 요청에 PNG/503을 주입해 양 브라우저에서 재현했다.
  동일 키의 성공만 해제한 중간 후보도 실패 범위를 벗어난 정상 pan 뒤 경고가 남아 양 브라우저로 다시 재현했다.
  실제 loaded 이벤트와 공개 `Map.coveringTiles()`의 현재 표시 범위를 idle·style/tiles 완료와 함께 판정한다.
  현재 화면에 실패 타일이 없을 때만 지도 오류를 지우며 private 필드·새 네트워크 wrapper는 사용하지 않는다.
  MapLibre는 errored 타일도 load/idle 완료로 세므로 최초 load의 무조건 해제를 제거하고, 지속503·최초503과 날씨 요청 오류는 보존한다.
- James의 `/providers`503 목록 경고 가림도 실제 앱 hit-test로 재현했다. 첫행 중앙이 경고에 막히던 상태를
  정상 flow의 경고+남은 높이의 단일 목록 스크롤로 바꿨다. 첫행 클릭·상세·닫기·경고 접근을 양 브라우저로 확인했다.
- Common 제품 `a74ac808752fd6d6062e529909fd0dd656724f08`/dev.8 pack SHA256
  `71d9f6ce8c178e3c66a47593a70a7fd9274938587ef9d96c1c7023673370059f`를 vendor/lock/출처에 고정했다.
  공용 boolean 빈 슬롯 보강을 포함하며 Weather는 기존 detail=null 계약을 보존한다.
- WSL 타입/lint(기존 경고1)·19파일253개·package build·Chromium/Firefox 기존32+목록 회귀2=34개(2.6분),
  실제 엔진의 동일 타일/정상 다른 범위 pan·zoom 회복/지속503/최초503 주입10개(1.3분)와 diff 확인 PASS다.
  안내는 `지도 표시 오류 · 목록 보기`로 줄여 일부 오류를 전체 지도 불가로 설명하지 않는다. 운영 VWorld 서비스 수용과 구분한다.
  PID·명령·CWD 소유를 확인한 전용24135 서버만 중지하고 증거·소스는 보존했다.
  [재현·최종 검증](reports/2026-10-25-weather-map-workspace.md). 새 source CI·Docker·독립 재리뷰·머지는 [PR #170](https://github.com/digitie/kor-travel-weather/pull/170)이 정본이며 아직 별도다.

## 2026-10-25 — 공용 지도 작업면 높이·필터/상세 슬롯·확장 로컬 수용

- `/weather` shell만 유한한 남은 높이를 공용 작업면으로 전달한다. 모바일 메뉴 한 줄, 기본 필터 접기,
  공용 summary/detail header/body와 목록 단일 스크롤을 연결하고 `70dvh`/최소 `28rem` 중복 높이를 제거했다.
- 글자200%의 실제 지도 부족·상세 body0, Chromium resize 입력 초점, 숨은 출처 trigger와 남은 portal 메뉴를 재현했다.
  공용 명시 확장·header/body 예약·초점 보강과 앱 소유 출처 메뉴 닫기 책임을 분리해 해결했다.
- Common `20953b`/정규 pack `65480d…`에서 타입/lint(기존 경고1)·Vitest253개·핵심 UI10개 PASS다.
  200% 확장 stage285px·상세 body122px에서 기온/특보/최신을 스크롤로 읽고 닫기44·중첩 Escape·원복 초점을 확인했다.
  출처 메뉴 기준점이 숨겨지면 닫고, 일반 outside 검색 클릭의 초점은 유지한다.
- 후속으로 200% zoom72px와 상세27px 겹침, resize 중 이미 옮긴 외부 focus를 메뉴 닫기가 빼앗는 경계를 재현했다.
  zoom group 아이콘의 최대/터치44px와 외부 focus 보존 guard를 적용했다. 공용 `f15511a`/pack `866aca…`를 최종 고정하고
  WSL 타입/lint(기존 경고1)·Vitest253·package build·Chromium/Firefox UI32개(2.2분)를 통과했다.
  375/320 시작233px, PC 아래24px, 200% 확장 body122px·zoom 비겹침과 양방향 resize focus·중첩 Escape를 확인했다.
- 여섯 날씨 종류·제공처/LIMIT 요청·캐시 세대·abort·시각/원본값·인증은 보존한다. 백엔드·SDK·DB·운영 변경은 없다.
  [범위·후보별 치수·검증 경계](reports/2026-10-25-weather-map-workspace.md).
  최종 Docker·CI·독립 리뷰·머지는 [PR #170](https://github.com/digitie/kor-travel-weather/pull/170)에서 정산한다.

## 2026-10-25 — 작은 UI 첫 묶음: Weather 톤·보조 안내·헤더 밀도

- 독립 James는 runtime 후보 `cef6f46355babda2e25210a63344e8e64dfc93fc`를 PASS로 검토했다.
  Popper는 metric 수를 원본 응답 수처럼 부른 `원본 레코드 N개`의 의미 불일치를 P2로 지적했다.
  여러 metric의 같은 `source_record_key` 공유를 보존하며 개수 없는 `측정값별 원본 키`로 바로잡았다.
  공유 키·미제공 키·최근 측정값 실제 개수와 내부 스크롤을 fixture로 검증했다. WSL 타입·같은 브라우저 UI8개 재검증 PASS(36.4초)다.
  수정 후 최종 source `415bba5edc53550baf2bc5f937a91a3dacd56c5e`는 두 독립 리뷰와 CI를 통과해
  main `931502e8c2724c4a471326685d6df10d972438d3`로 머지됐다.
  후속 CI·독립 재검토·최종 머지의 정본은 [PR #169](https://github.com/digitie/kor-travel-weather/pull/169)다.
- 공용 `--kt-*` 색상·폰트·초점·그림자를 Weather navy/dark 토큰에 연결했다. Common 패키지는 dev.7 유지다.
- 지도 제목/상세의 긴 안내·위치 ID·좌표·출처·원본 키를 제목 옆 `i`로 옮겼다. 특보·수집 시각·오래됨·오류는 바로 보인다.
  수집 시각을 조회 완료 시각으로 대체하지 않는다. `/weather`의 헤더 카드/이중 여백만 compact로 줄였고 coarse 버튼44px를 보장했다.
- WSL 타입/lint(기존 경고1)·Vitest253개·Chromium/Firefox PC/모바일 UI8개 PASS.
  [기록과 잔여 경계](reports/2026-10-25-weather-ui-compact.md). 최종 CI·독립 리뷰·머지는 [PR #169](https://github.com/digitie/kor-travel-weather/pull/169)의 결과를 따른다.
- 지도 가용 높이·모바일 시작 목표·시간별 우선 상세/API는 미완이며 운영 타일/배포 성공으로 세지 않는다. 운영 빌드·배포는 수행하지 않았다.

## 2026-10-25 — 웹·Android/iOS 조사와 Weather 지도 후속 설계

- 날씨알리미·Windy·지도/유가·공항 자료의 공식 설명·공개 화면·개별 후기를 조사해
  [이용 상황·취향·현재 소스 대조](research/2026-10-25-weather-ux.md)를 기록했다. native 앱 설치·실행은 하지 않았다.
- Map 공용 외곽/높이·Weather 토큰·특보/시간별 우선 상세·기존 API 보완과 상호 링크를
  [설계·작업·수용 시나리오](design/2026-10-25-weather-map-improvements.md)로 정리했다.
- 이미 있는 overlay·종류/출처 API를 미구현이라고 쓰지 않았고 운영 지도는 로그인 이후 미측정으로 남겼다.
  기존 admin 메뉴/조회 구조를 유지하며 매 화면 요청/응답 검사 패널을 추가하지 않는다.
- 문서 전용이며 기능·수집/DB·운영·빌드/배포는 변경하지 않는다. 사용자 지시의 두 차례 정리·적대 리뷰 1명·
  CI 대기 없는 문서 머지 절차를 따른다. Popper의 목적지 검색 P2를 보완하고 같은 리뷰어 재검토 PASS를 받았다.
  [검토 기록](reports/2026-10-25-weather-design-review.md), [Weather #168](https://github.com/digitie/kor-travel-weather/pull/168).
  문서 작성/검토만 완료 처리하고 구현·운영 수용은 백로그로 남겼다.

## 2026-10-24 — 공용 지도 작업면 채택 후보

최신 main106a31e의 보안 의존성을 통합했다. Popper가 현재 맑음20도와 미래 비10도가 강수20도로
섞이는 P2를 재현해 현재값 우선·예보 대상 시각 일치로 수정했다. WSL 타입/lint·253개·빌드와
375/1440px Chromium2개 PASS, 사용자 DB4개는 보존했다. 최종 CI/후보 독립 재확인은 별도다.
첫 Python CI의1280통과/2실패는 고정 발표에 now()를 섞은18시간 만료 fixture였다. 테스트 발표만 현재 유효한
구간으로 맞추고 격리PG 관련89개/Ruff를 통과했다. 운영 유효기간 제한과 UI 실행 코드는 바꾸지 않았다.
ee82c26 전체CI 통과 뒤 James가 전체 종류 선택의 예보 마커 누락과 catalog 대기/실패의 정상empty 혼동을 지적했다.
마커6종 명시 요청·empty 조건을 수정하고 타입/lint·253개·빌드·실제 UI2개(전체종류/지연/502/정상empty 포함)를 통과했다.

특보·실황·초단기·단기·중기·관측 종류 필터를 제공한다. 제공처와 종류는 같은 저장 행에서 LIMIT 전에 선택한다. 특보는 observed와 분리한다. 마커는 metric별 대표를 보존하고 미래 예보는 별도 forecast 배열로 반환한다. OpenAPI와 TypeScript client를 함께 갱신했다. KMA 중기 문자열·강수 우선순위를 보강하고 상세는 지도 위에서 닫기/Escape·포커스 반환을 지원한다.

WSL 타입·frontend251·종류/제공처 PostgreSQL20 PASS. Chromium375/1440px 필터30px·176px·PC한줄·실제좌표/줌·종류요청·상세배치·선택위치이동·Escape/포커스·가로 overflow2 PASS. 독립 Popper 지적을 반영했다. 전체 Python·CI·최종 소비자 통합 gate는 아직 정산 전이다. [정산](reports/2026-10-24-shared-map-ui.md). 다음은 후보 CI/최종 소비자 검증이며 자체 운영 빌드·배포는 하지 않는다.

## 2026-10-24 — 여섯 프로젝트 npm 보안·버전 정합

- 이 저장소의 기존 프론트엔드/공용 테스트 243개와 타입·린트·빌드 PASS. [버전·예외·검증 범위](archive/npm-security-alignment-2026-10-24.md).
- 직접/전이 npm 의존성과 잠금 파일을 갱신하고 여섯 프로젝트의 공통 버전을 맞췄다.
- 호환성 예외·미수정 상류 권고·검증 범위는 [정합 기록](archive/npm-security-alignment-2026-10-24.md)을 따른다.
- 소스·잠금 파일 정합과 WSL 검증을 완료했다. 최종 CI·두 독립 확인·N150 후보 UI 게이트와 머지 상태는 [PR](https://github.com/digitie/kor-travel-weather/pull/166)에서 정산하며 통과 확인 전 머지하지 않는다.

## 2026-10-24 — Next.js 16.4.3 보안 의존성 갱신

- Next.js 15에서 `16.4.3`으로 정확히 고정하고 잠금 파일을 재생성했다. 사용하는 `eslint-config-next`도 `16.4.3`으로 맞췄다.
- ESLint 16 flat config로 전환했다. React Compiler 전용 규칙 4개는 기존 동작을 보존하도록 별도 도입까지 끄고, 기존 Hooks 규칙은 유지한다. lint는 기존 전체 문서 로그아웃 이동에 대한 경고 1건과 종료 코드 0이다.
- WSL Linux Node 22.22.2에서 프론트엔드 기존 테스트 243건과 lint·type-check·build PASS. 빌드가 생성한 타입 선언과 필요한 JSX 설정을 반영했다.
- 같은 시점 `npm audit` 전체 보고: 총 9→6건, critical 3→2건. `next` 항목은 제거됐지만 다른 패키지 취약점은 남아 있다. 강제 자동 수정이나 요청 외 major 의존성 갱신은 하지 않았다.
- James(프론트/UI)·Popper(빌드/운영) 독립 사전 리뷰에서 이 저장소의 추가 P0/P1은 없었다. 실제 서비스 UI와 CI 이후 머지 게이트를 대체하지 않는다.
- 기존 작업 트리는 보존하고 Linux 격리 작업 공간의 `codex/next-16.4.3-security`에서 변경했다. CI·운영 배포·실제 서비스 UI 수용은 아직 별도이며, 이 기록을 운영 반영 완료로 세지 않는다.

## 2026-10-24 — Map 서비스 API 문서 독립 정합성 감사

- producer W1~W5와 #164 source vector8,192/catalog·cohort5,000/inventory20,000을 구분하고 인계의 Weather meta cursor·페이지4MiB·W4 단일 응답을 현재 구현에 맞췄다. 현재 tasks/resume/초기 설계 상태와 W5 재투영4세대 batch·최대256세대/원본 단기예보6시간 범위도 정렬했다. API/DTO/OpenAPI 생성물·운영은 변경하지 않는다.
- 구현과 별개인 flag/bootstrap·Map 소비·공유 artifact/GC·ARM 비용 수용은 계속 미완이다. 문서 전용 PR이며 기능 시험/운영 검증을 새로 통과했다고 주장하지 않는다. 고정 DTO로 예시8개를 검증하고 OpenAPI 경로/쿼리/상태와 문서 전용 경계까지 오프라인13개 확인을 통과했다(Weather·Transport 합계, HTTP/DB0).

## 2026-10-24 — 승인 source 용량과 제한된 메타데이터 PR164

- source vector8,192와 catalog/page/cohort5,000을 분리하고 refs/불변 계획을64행
  server cursor·JSON 예산으로 읽는다. 위치별 큰 descriptor 반복을 제거한다.
- capacity 초과는 별도 불변 stale handle로 보존하고 정상 freeze 때 회복한다.
  후보 PG65PASS/208.46초, main통합24PASS/44.24초, fastpath19PASS/33.10초(중복 합산 안함).
- [격리 크기·비용/한계](reports/2026-10-23-export-capacity.md): 중기 공유 계획의 메모리
  저감과 작은 계획 다수의 검사 CPU 비용 증가를 함께 기록했다. 운영/ARM 성능 주장이 아니다.
- PR163의 source별 W5 coverage·선택 건강도와 기존 guard/pool 반환을 보존했다.
  원천 호출·운영/flag·schema·GC 변경0. 정확 CI·리뷰·HTTP/UI는 PR에서 정산한다.
- 722a42d 정확CI는1269PASS/일간 경합 시험1FAIL이었다. guard가 CAS까지 확장된 뒤
  늦어진 시험 barrier만 실제 read 소진 후 SH 내부/CAS 전으로 이동했고 CAS 단언은 유지했다.
  새 소유 PG에서 동일 회귀5회 연속 PASS. 제품 변경0이며 새 정확CI 결과는 PR에서 정산한다.

## 2026-10-23 — 중기예보 두 원천 grouped reader

- 같은 발표의 육상·기온을 위치별 배열로 묶는 별도 reader를 추가한다. 전체 raw
  scope와 frozen cursor/publication watermark를 보존하고 작은 두 chunk만 cache한다.
- 순수16건+실제 새 PG5건21PASS(33.64초), 실제 앱 인증·304/gzip·stale/old cursor·
  서명/선택·TTL·기본 OFF3건 PASS. 선행 통합 뒤 관련29건 PASS/전체 Ruff PASS.
- 제품 `ba70683e`에서 두 독립 최종 리뷰 PASS/OPEN0, 중기 실제 TCP19건과
  전체 제공처 TCP11건+동일 API의 production frontend UI11건 PASS. 정확 CI와
  main 통합 수용은 PR에 남긴다. 운영 flag OFF·실원천 호출0을 유지했다.
- 같은 의미의 재수집에도 artifact의 원래 known_at을 유지한다. 새 수집 clock과
  publication watermark는 각각 meta.source_collected_at과 published_at/next_since다.
- 정본: [중기 grouped reader](reports/2026-10-23-mid-grouped-reader.md).

## 2026-10-23 — export 실행 설정과 공유 파일 배선

- API·code-server에 동일한 기본 OFF flag와 공유 named volume 아래 artifact 경로를
  전달한다. 컨테이너별 파일 계층에 분리되어 승인 파일을 읽지 못하는 배포 누락을 막는다.
- 기존 배포 계약 21개와 실제 독립 컨테이너 두 개의 작성→교체→guard/파일 읽기,
  디렉터리 0700·lock 0600·파일 0400을 확인했다. [범위와 운영 gate](reports/2026-10-23-export-runtime-volume.md).
- 운영 flag·daemon·instigator·배포는 변경하지 않았다. NVMe mountpoint·GC/pin·전체
  source·ARM 비용·실제 Map consumer 수용은 활성화 전 남은 gate다.

## 2026-10-23 — W4 native 수집·복구·실제 일정 통합 PR151

- [설계·수용 경계](reports/2026-10-23-export-status-integration.md): source 별칭 전 실제
  fetch 시각, 원자 native 요청 계획, terminal CAS·중단 회수의 상태 투영을 연결한다.
- 독립 리뷰에서 찾은 pending INSERT 실패와 계획 setter 실패 경로는 native INSERT와
  terminal UPDATE의 durable flag로 보강한다. 지역 bulk fetch 실패도 추적한다.
- 실제 tick의 중복 억제/config/tags는 유지하고 다음 일정을 작은 상태표에 기록한다.
  W4 REST는 인증/weak ETag/gzip과 작은 전체 목록을 제공한다. 기본 OFF·운영 미배포이며
  수정 후 테스트·적대 리뷰 최종 폐쇄·CI·실제 HTTP/UI 수용이 남아 있다.

## 2026-10-23 — 성공 head/실제 collector opt-in PR143·144 수용

- PR143 제품43fa8ae→main476c9f11: exactarchive PG812/집중71·CI·frontend243/type·독립2리뷰·격리API3/UI11 PASS. source clock P1을폐쇄했다. [수용/미완](reports/2026-10-23-map-export-success-heads.md).
- PR144 제품68dd7a5→main089bdc32: exactCI전체PG/frontend·집중33·두리뷰·격리API3/UI11 PASS. 51location의원본50/1잠금상한을보존했다. [수용/미완](reports/2026-10-23-map-export-collector.md).
- 기본OFF/API503·운영미배포를유지한다. strict8category·실제W1/W2 frozen reader는PR145 진행중이며전체provider/W3/W4/W5·비용/GC·전국운영수용은미완이다.

## 2026-10-23 — W1/W2 승인 KMA 실황 frozen reader 구현 중

- [scope·cursor·미완 경계](reports/2026-10-23-map-export-frozen-reader.md): 실제 REST200/304·gzip·고정generation vector·TTL410·cursor422와 strict8category공개정책을 구현 중이다. 기본OFF이며전체provider/W3/W4/W5·비용gate·운영수용은남는다.

## 2026-10-23 — 실제 KMA 실황 collector opt-in 배선

- [실제 collector·독립 publisher와 미완](reports/2026-10-23-map-export-collector.md): 실제 KmaClient→기존 정상화→단일 grid 전체 capture→exact native/Dagster 성공 publisher를 구현했다. 집중PG32 PASS, 기본 OFF·API503 유지. 전국 sensor/reader/W3/W5·비용 gate·운영 수용은 남는다.

## 2026-10-23 — Map export 단일 KMA 실황 성공 head 구현 중

- [3B 범위·안전장치·미완](reports/2026-10-23-map-export-success-heads.md): 불변 요청계획, public pagination/정규화 증거, 성공 generation CAS, 같은 내용 파일 재사용을 구현했다. 검증·두 적대 리뷰·CI 대기이며 기존 collector OFF·API503이다. 실제 W1~W5/전국 완결·비용 gate는 계속 남는다.

## 2026-10-23 — KMA 페이지 완결성 provider 계약 수용

- KMA PR32의 검증된 public pagination receipt를 고정하고 lineage에 보존한다. [범위·키 전환·미완](reports/2026-10-23-kma-pagination-contract.md)을 따른다. Weather PR141은 전체PG788·정확CI788/frontend243·독립2리뷰·격리API3/UI11 수용 후 머지됐다. export OFF/503·운영 미배포 상태다.

## 2026-10-23 — Map export 내부 완결 검증 PR139 머지

- nonempty 내부 lifecycle 범위의 예상계획·source별 admitted point·scope owner epoch·정확 native/Dagster 성공 검증을 머지했다(main4e92b241). 최종 두 리뷰·CI Python785/frontend PASS, 집중PG47·local frontend243/typecheck PASS다.
- 전체 로컬782는 초기adb86da baseline이며 최종수정47회귀/정확HEAD CI와 구분한다. 격리실제API3/UI11 PASS는503/auth/기존UI 수용이고 실제 데이터 공개·운영 배포가 아니다. [상세 증거·미완 경계](reports/2026-10-23-map-export-plan-barrier.md).
- 다음은 정상0 완결/실제 adapter·collector 통합과 3B 성공head/CAS다. 비용/frozen/GC·W1/W2/W4 실제값·W3/W5·Map 운영 수용은 남아 있다. collector OFF·API503·daemon RUNNING 정책을 보존한다.

## 2026-10-23 — Map export 단계3A 구현 중

- 예상chunk/source 완결·scope epoch fencing·정확한native/Dagster terminal 성공 검증을 추가한다. [구현/검증/미완경계](reports/2026-10-23-map-export-plan-barrier.md). 집중PG40 PASS, migration/full/CI/2리뷰는 진행 중이다.
- 기존 collector opt-in OFF·API503을 유지한다. 실제head/COW/frozen API·W5가 끝났다는 의미가 아니다. 운영 변경은 없다.

## 2026-10-23 — 남은 API 작업 독립 감사

- [W1~W5 요구사항·코드·PR·검증·운영 구분](audits/2026-10-23-map-api-remaining.md)을 작성했다. 실제 데이터 공개는 미완이며 계약/receipt 머지를 전체API 완료로 세지 않는다.
- 현재 daemon 사용자정책은RUNNING이다. 과거OFF는 이력으로 보존하며, 문서정산만 수행하고 운영은 변경하지 않았다. 다음은3A→3B→비용/frozen gate→데이터 공개이며 W5는 성공관측projection 뒤다.

## 2026-10-23 — Map API 단계2 기반 머지, 실제 공개는 후속

- 단계1 PR135 main9d75b64와 단계2 PR136 main91801d4를 머지했다. PR136 최종9bd5f21의 두 독립 적대 리뷰·CI PASS, WSL 전체Python756 PASS1150초(시작6d764da)+수정집중24 PASS29.29초, frontend243/type-check PASS, 격리실제API3범주/UI11 PASS다. 운영 배포/collector opt-in/실제 W1~W5 데이터 공개는 아직 아니다.
- 잠금 실패표시의 원본 rollback/P1·후속 무한대기/P2·run미지정 원천혼입/P2·FIFO open 대기/P2를 실제PG/소유child 회귀와 함께 해소했다. [단계2 기록](reports/2026-10-23-map-export-receipts.md).
- 다음은 [단계3A 계획·완결·terminal 검증, 3B 성공head](design/map-export-promotion-plan.md). COW 합산비용 gate·frozen pagination/GC·W5는 미완이다. 기존현재pointer의 실패값을 성공값처럼 내보내지 않는다.

## 2026-10-23 — Map API 단계1 머지·단계2 receipt 기반 구현 중

- 계약·인증 경계 PR135는 두 독립 리뷰·CI·전체Python738/frontend243·격리실제API3범주/UI11 뒤 main9d75b64로 머지했다. 운영 배포는 아직 하지 않았다.
- 단계2 opt-in receipt·canonical 불변 후보를 구현했다. 신규 insert0/CAS0도 persisted정본으로 기록하고, 이번 재관측 clock을 최초 known_at과 분리한다. 파일은 원본commit/pool반환 후 저장하며 파일실패가 기존 원본 성공을 취소하지 않는다. 전용PG집중18 PASS.
- [검증·미완 범위](reports/2026-10-23-map-export-receipts.md). 실제 collector 활성화·scope완결/terminal성공 승격·실제API/ETag/gzip·W5는 아직 미완이며 API는503 계약을 유지한다.


## 2026-10-23 — Map service API 계약·인증 경계 구현 시작

- W-MAP-01: `/v1/service/exports/locations,current,status`의 DTO/OpenAPI/TS와 기존 `require_admin`/`x-admin-token` 인증을 추가했다. 성공 head가 아직 없어 인증 후503 `EXPORT_NOT_READY`이며 빈200·304를 반환하지 않는다. DB/provider 조회도 하지 않는다.
- 웹 catchall은 service 경로와 URL 재해석이 가능한 dot/separator/percent 경로를 토큰 주입·URL 생성 전에404로 차단한다. 기존 정규 weather/admin 전달과 query를 유지한다. 프록시 우회18개 재현 뒤 수정했고 집중 UI53개·API11개가 통과했다.
- 전체 Python738/frontend243·타입/build/Ruff·CI·독립2리뷰·격리 실제API3범주/UI11개가 통과했다. 운영 배포는 아직 하지 않았다. [검증 근거](reports/2026-10-23-map-export-contracts.md). W1/W2 실제 데이터·W4 상태값 공개, 성공 receipt/승격·ETag/gzip/cursor snapshot·W3/W5는 아직 구현 완료가 아니다. 다음은 W-MAP-02 기반과 Transport T5 guard다.

# Weather 작업 기록




## 2026-10-23 Map export 구현 준비의 프록시·증거 경계 보강 — 문서만

- 최신 main `d028ea72e440b36a44744c304264e20c9ad1f0f0`에서 후속 문서 branch를 만들었다.
  기존 catchall 프록시가 모든 경로에 서버 관리자 token을 주입하는 코드를 읽고 service prefix의
  명시 차단과 upstream fetch 0회 수용 조건을 설계에 추가했다. guard 구현은 아직 하지 않았다.
- accepted hook은 canonical 변환 뒤 `candidates`의 False replay까지 포함하며 원래 fact clock과
  이번 실제 성공 수집 시각을 분리하도록 명시했다. source 연결만으로 point 완결을 증명하지 않는다.
- 계약/프록시→receipt→종료 후 성공 승격→실제 조회 공개의 4단계와 W-MAP-01/02/04 의존을
  맞췄다. W5 선택은 완료지만 구현은 미착수이며 COW 실측 gate를 유지한다.
- 코드·schema·운영 변경이나 테스트/CI 실행은 없다. 문서 PR의 2인 리뷰 후 CI 검토 없이 머지
  여부를 판단하며, 후속 기능 PR의 정상 검증·배포 게이트는 유지한다.


## 2026-10-23 W5 관측 범위 사용자 선택 완료 — 구현은 미착수

- 사용자가 “기상청 실황도 관측으로 포함(권장)”을 승인했다. W-MAP-03은 **선택 문서화만 완료**로
  닫고, 기존 OBSERVED + 실제 관측 기반 KMA NOWCAST를 설계에 고정했다.
- main `b31c33d4d5188810d52dd102d4e59346b4aacc33`의 `_nowcast_value`를 확인했다.
  provider `python-kma-api`, dataset/weather_domain `kma_ultra_short_nowcast`, source_metric_key와
  category 동일, payload `obsr_value`(원천 `obsrValue`), observed_at/target_at, typed unit·기존
  결측/범위 검증을 조건으로 삼는다. W5 지표 T1H/RN1/REH/WSD/PTY를 구체화했다.
- 일반 미래 예보·KMA forecast dataset·외부 예측 NOWCAST를 무차별 포함하지 않는다. 실황에
  없는 SKY는 예보에서 채우지 않으며 강수 interval/coverage·reset·경계 분해의 보수 규약은 유지한다.
- W-MAP-04는 성공 receipt/projection W-MAP-02가 계속 선행이며 구현·초기 backfill·배포는
  미착수다. COW artifact도 실측 gate 전 미채택이다. 아래 설계 보존 절의 pending은 당시 상태다.
- 수정 범위는 설계/tasks/journal/resume 문서뿐이다. `[skip ci]`, CI 실행/검토/대기 없이 문서 PR의
  독립 리뷰 2인을 거쳐 머지 여부를 판단한다. 코드/schema/운영 변경과 기능 완료 주장은 없다.


## 2026-10-23 ADR-114 연계 서비스 export 설계 보존 — proposed

- Weather main `12c3a4adfcd7a030bedaf5346371a5684656ea71`에서 문서 branch를 만들고
  [설계 정본](design/map-service-exports.md)을 보존했다. 코드·schema·운영 변경과 구현 착수는 없다.
- Weather의 기존 인증은 require_admin/x-admin-token/AdminToken이며 새 service route에도 재사용한다.
  Transport 기존 header/CIDR/path·#103과 #104의 병합 순서를 구분하고 소유권을 분리했다.
- 독립 초안 적대 리뷰 2인의 지적을 반영했다: failed chunk 공개 차단, 성공 재관측 0건/alias 수용,
  성공 scope barrier·checkpoint vector·상태 집계, 응답시점 미래/weak ETag, TTL과 durable checkpoint,
  collector+publisher+PG 합산 비용 gate, 강수 interval 증거와 temporal partial/준비 상태 분리.
- 당시 판정은 조건부 PASS였고 W5 관측 범위는 사용자 답변 대기였다. 위 후속 선택으로
  관측 범위 문서화는 완료했으며 기능 구현은 여전히 미착수다. COW artifact 채택은 실측 gate를 통과해야 한다. 문서 머지가 구현 승인은 아니다.
- Weather W-MAP-01~05를 미착수로 등록했다. Transport T1~T5는 외부 연계 설계이며 이 저장소의
  구현/완료로 세지 않는다. 문서 PR은 `[skip ci]`, CI 실행/검토/대기 없이 독립 2인 문서 리뷰 후 판단한다.
  후속 기능 PR은 정상 CI·2인 리뷰·Map 응답 예시 전달·live E2E/API/UI와 배포 수용을 거쳐야 한다.


## 2026-10-21 외부 provider 긴 sweep run group 분리

- odroid 공용 Dagster는 CPU 포화로 `kortravelweather/run_group=external_weather`를 동시 1개로
  묶었다. 그 결과 2~4초에 끝나는 run(weatherstack·weatherbit·accuweather·wttr_in·tomorrow_io·
  visual_crossing)이 73~90분짜리 `open_meteo_weather_job` 뒤에서 최대 한 시간 기다렸다.
- 같은 태그 키에 값 `external_weather_slow`를 추가했다. 소속은 실행 측정이 아니라 코드의 요청
  수로 명시한다(`SLOW_EXTERNAL_PROVIDER_KEYS`): `open_meteo` 380곳 × 2 dataset = 760 요청,
  `openweathermap` 350 × 2 = 700 요청 + 1.25초 간격, `weatherapi` 150 × 2 = 300 요청. weatherapi도
  같은 종류의 sweep이라 fast에 두면 포화 CPU에서 sweep 둘이 겹친다. phase가 +7분으로 가장 앞서고
  (관측 약 9분), 늦어지면 openweathermap이 그 뒤에서 기다린다; 세 sweep 관측 합은 3시간 주기 안이다.
  나머지는 기본 location 상한이 없어 기본 설정에서 꺼져 있거나 credential 없이 skip하므로 빠르다.
  태그는 정의 시점 값이라 admin credential만으로 켜도 fast에 남는다 — 켜기 전에 이 집합에 넣는
  규칙을 runbook에 적었다.
- `deploy/dagster.yaml`에 `external_weather_slow` `limit: 1`을 추가했다(기존 `external_weather` 3은
  그대로). 공용 instance 설정은 Manager 쪽에서 같은 항목을 넣어야 효과가 난다. max_runtime 등 다른
  태그는 바꾸지 않았다. 배포는 하지 않았다.

## 2026-10-21 회수 sensor tick 예산·정체 경보(Map ADR-112 교훈)

- Common pin을 main `e746e4b81b9b62dd1a74ca90ba0a1204951c2885`로 바꿨다. 이전 pin `89291f3`은
  common main의 조상이 아니었다(squash 병합 전 브랜치 커밋). src 차이는 추가뿐이다
  (daemon pool·pg_errors·stall·`reconciliation_sensor`의 `budget_seconds`/`on_stall`).
- `weather_sync_recovery`는 tick마다 engine을 새로 만들고, 100행 page를 끝까지 돌며 행마다
  Dagster run을 조회했고, 예산·cursor·정체 경보가 없었다. 이제 새 모듈
  `kortravelweather_dagster.sync_recovery`가 `budget_seconds=40`·`on_stall`로 등록한다.
  keyset 순회는 예산 안에서 멈추고 위치를 code-server 메모리에 두어 다음 tick에 이어 간다
  (끝에 닿으면 처음부터; 위치를 잃어도 처음부터 돌 뿐이라 빠지는 행이 없다). engine은 DSN마다
  한 번 만들어 재사용한다. 트랜잭션별 lock 5초·statement 10초는 그대로다.
- 정체 판정: 두 회수 뒤에도 heartbeat가 lease(3시간)보다 오래된 running 행이 남으면
  `SyncRunsStuck`. `deploy/dagster.yaml`의 18시간 정체(프로세스가 살아 멈춘 run 10개가
  `max_concurrent_runs`를 채움)는 예전 sensor에서 매 tick "0건 회수" 성공이었다. 지금은
  heartbeat 정지 약 3시간 15분 뒤 `weather_sync_recovery.stalled` 오류 로그와
  `ktw_sync_recovery_stalled=1`(규칙 `KorTravelWeatherSyncRecoveryStalled`)을 남긴다. DB 장애·
  예산 초과도 같은 시계로 15분 뒤 경보한다. 실제 DB·실제 sensor 재현 시험이 고정한다.
- 운영 배포·daemon 재개는 하지 않았다(daemon OFF 유지).

## 2026-10-18 영속 주소 예약 후속 검토 완료

최종 제품7f549f1의 두 독립 SOURCE PASS·CI와 UI/지연 재시도 결과를
[후속 종결 기록](reviews/2026-10-18-native-address-final.md)에 보존했다.
Common41은 머지됐으며 공용 호스트·소비자 운영 배포는 후속이다. daemon OFF를 유지한다.
아래는 각 구현 시점의 이력이며 현재 결과를 소급 적용하지 않는다.


## 2026-10-18 영속 예약의 잠금 연결 장애 보강

현재 Common pin은 a68d0495acc38906c31b95b1d0db163bd8f96f5b다.
동일 요청 ID와 NOT_STARTED 제출 복구를 유지하며, PostgreSQL 잠금 연결이 끊긴 뒤
늦은 제출이 STARTED를 QUEUED로 되돌리지 않도록 native run 저장도 같은 연결에 묶는다.
이전 23e4775의 동시 제출 문제와 2704830의 잠금 연결 소실 반례는 이력으로 보존한다.
새 pin에서 실제 native 지연 요청·재시도 시험은 앱별 1건 통과했다. 전체 Python·UI
회귀와 두 독립 최종 리뷰는 진행 중이며, 이 기록은 운영 수용 완료가 아니다.
공용 webserver를 먼저 배포하고 소비자 Admin을 갱신한다. Daemon OFF를 유지한다.


## 2026-10-18 — 주소 갱신 날짜·예약 복구 후속

- 브라우저 UTC/미국 서부 시간대 PC·모바일 4건에서 날짜 표시 오류를 재현하고 Asia/Seoul 표시로 고정했다.
- 앱별 빌드·타입 검사·단위 211건 및 로컬 실제 API/native Dagster 연동 UI 17건 통과. 이 결과는 시간대 수정까지의 결과이며 운영 배포 증거가 아니다.
- 적대 리뷰에서 발견한 응답 유실 후 늦은 예약 중복 문제를 Common 영속 요청 ID mutation으로 연결 중이다. NOT_STARTED 실행은 재조회 완료로 처리하지 않고 제출 복구하며, 새 mutation 미지원 서버에서 기존 무작위 launch로 우회하지 않는다.
- 신규 예약 복구의 실제 SDK·재시작·지연 커밋 검증, 두 독립 리뷰, CI 및 운영 배포는 미완료다. daemon OFF를 유지한다.


## 2026-10-18 주소 확인 집계 후속 종결

Common40·Weather113은 두 독립 FULL SOURCE PASS/CI 후 머지했다. 제품2bd779의 전체661·CI661,
새 pin의 loopback UI13과 원천 보존을 [최종 원문·수용 범위](reviews/2026-10-18-address-summary-final.md)에
보존했다. 운영 migration/provider/배포·수집 CPU/RSS와 Transport 별도 gate는 후속이다.
아래 구현 당시 대기 문장은 당시 이력이며 Daemon OFF를 유지한다.

## 2026-10-18 — 비활성·이동 지점의 주소 확인 집계 보정

Transport86 r2에서 찾은 공통 MAX 집계 문제는 Weather 비활성 위치와 좌표 이동에도 해당한다.
실제 WeatherLocationRow를 갱신하는 3개 반례를 이전 Common c067에서 3 FAIL로 확인하고,
Common40의 522525a pin과 잠금을 갱신한 뒤 주소 회귀 4 PASS를 확인했다.
파생 과거 행을 보존하고 source 지역·KMA 격자·관리자 metadata 불변도 검증한다.
전체 CI·두 독립 리뷰·UI 및 운영 수용은 각각 별도다. 앞선111/112 이력을 덮지 않는다.

## 2026-10-18 주소 갱신 구현·로컬 검증

VWorld 우선·Kakao fallback, 위치별 달력 6개월 자동 갱신과 Admin 수동 실행을 구현했다. 두 앱은 같은 Common Python 엔진을 고정 commit으로 사용한다. [설계·설정 및 검증 범위](architecture/reverse-address-refresh.md)를 참조한다. 원천 주소·좌표는 보존한다.

로컬 실브라우저 최종 재검증은 앱별 13개(합계 26개) 통과했고 실제 인증·상태 API·Dagster 큐 예약·중복 차단·모바일/키보드·오류 복구를 포함한다. 제공자는 주입 fixture다. Python 전체 검증은 Common 509개, Weather 658개, Transport 838개 통과·환경 조건 10개 skip이다. Common39·Weather111은 두 독립 리뷰/CI 통과 후 머지했다. [최종 리뷰 기록](reviews/2026-10-18-address-refresh-final.md)을 참조한다. Transport 정식 gate는 별도이며 운영 migration·실제 제공자 실호출·배포·운영 UI 수용은 미실행이다. Daemon은 중지 상태를 유지한다.

## 2026-10-17 — 최신109와 남은 운영 수용 문서 정산

- 이 문서 PR 생성 전 main39aafe0/OPEN0, #108/#109 exact head·MERGED·PR/main CI 성공을 공개 GitHub 읽기로 확인했다. 코드/config/tests 변경0.
- root 공개 safe의 CS71ff/139f 배포·API8d/d48c 유지, UI36PASS, native run8d87945 complete_snapshot/영속8필드1Observation, daemonOFF·queue3 보존을 [감사](audits/2026-10-17-remaining-work.md)에 구분했다.
- 11:58 RO의 health90/90·77/16, Weather checkout probe 부재와 대체 source 경로/전체 module 미확인 한계를 기록했다. source 소실이나 미배포로 단정하지 않았다.
- [tasks](tasks.md)/[resume](resume.md)를 새 현행 인덱스로 추가했다. 기존 deploy/n150의 계획/실패/체크와 vendored provider 원장은 보존했다.
- 지역 freshness·운영복구·장시간 CPU/RSS·consumer/정식 build 경로 수용은 잔여다. Manager source/runtime probe drift는 공통 소유 후속이며 Weather에 Geo token 소비를 추가하지 않는다.
- 사용자 승인 문서 commit [skip ci]. 링크·diff·사실 대조만 수행, full suite/이미지 build/새 live UI/서비스 제어0. 독립2리뷰/PR merge는 root가 맡는다.


## 2026-10-18 수집 카탈로그 CPU/할당 peak 개선

metadata 포함 카탈로그를 ORM 대신 DTO 컬럼 projection으로 조회한다. 실제 DB→DTO→target
1,450행 로컬 비교와 한계를 [측정 기록](archive/collector-catalog-cpu-20261018.md)에 기록했다.
두 명의 독립 소스 리뷰·exact-head CI·ARM64 API/CS native build·r4 prepare는 통과했다.
ARM 격리 fixture 10표본에서 CPU 중앙값 약 12.2%, Python 할당 peak 약 16.0% 감소했고
RSS의 실질적 저감은 주장하지 않는다. API/CS 배포065661ca PASS와 배포 후 WSL
Chromium1243 UI36 PASS/exit0를 확인했다. 이 수용 기록은 PR #117에 포함한다.
실제 provider 전체 수집 CPU/RSS·장시간 안정성·Kakao 실제 fallback/주소 전체 sweep 및
Track 1/2의 미검증 수용은 별도로 남긴다. 이전 pending 문장은 각 기록 시점의 이력이다.
Dagster daemon OFF를 유지한다.


## 2026-10-18 PR #118 비특보 예보 배치 메모리 개선 — 배포·UI 수용

제품 a8949778은 다음 위치가 상한을 넘기기 전에 기존 묶음을 게시하고,
격자·중기 예보의 staging·게시 상한을2500으로 분리했다. 특보 staging과
다른 provider의 공용 게시 상한은5000을 유지하며 한 위치는 나누지 않는다.
격리 PostgreSQL 전체667개·Ruff·최종 Python/frontend CI·독립 소스 리뷰2건이 통과했다.

Odroid의 고정 합성 입력(792fact×10위치)에서 기준/후보 각3회 비교를 두 측정군으로
수행했다. PostgreSQL을 포함한 측정군은 worker RSS 중앙값 약14.99% 감소,
합산 CPU 약1.29% 감소, 처리 시간 약2.02% 증가였다. CPU는 작은 표본에서 동등
수준으로 판단한다. SQL은107→125이며 전체 provider·전체 job·호스트의 개선율은 아니다.
실측은6421a4b에 상수2500을 주입한 결과이고, 실제 a8949778 기본값은 별도로
rollback+alias 및 commit 후 응답 오류의 복구2건을 통과했다.
각각2376+5544,4752+3168건으로 총7920건을 복구하고 정상 기준의 원천·fact·current
의미 digest 일치와 다음 재수집0건을 확인했다.

[상세 측정·원시 증거·복구 및 한계](reviews/collector-bounded-stage-20261018.md)를 따른다.
이번 제품의 ARM64 API/CS native 이미지 빌드와 각 이미지의 설치 소스67파일 검증이
통과했다. 운영 전환 f5cc3880에서 API/CS READY·기존 큐와 env 파일 보존·버전 외 runtime
환경 동일·daemon OFF를 확인했다. 배포 후 WSL Chromium1243 live UI는36/36 PASS,
exit0이며 Weather 세 역할의 실행 상태가 유지됐다.
[배포·UI 수용 증거](reviews/collector-bounded-stage-deployment-20261018.json)를 따른다.
PR #118은 아직 머지 전이며 daemon OFF를 유지한다. 전체 수집·24시간 OOM/swap·자동 복구·Track1/2의 미검증
운영 수용을 완료로 바꾸지 않는다. PR #117의 RSS 미입증 문장은 당시
카탈로그 조회 범위의 기록이며 이번 격자 저장 실측과 구분한다.

## 2026-10-19 지역 관측 제외 사유 보강

W-OPS-01 최근 native 실행·run-source 연결을 읽기 전용으로 대조했다. 유효값 없는 지점의 skipped_without_values를 추가해 좌표 부재와 구분한다. 격리 PostgreSQL 전체 668개·frontend 214개·type-check·Ruff 및 CI39170492571이 통과했다. 두 독립 코드 리뷰의 열린 지적은 0개다. 공개 좌표의 실제 VWorld 호출과 오류 주입 후 실제 Kakao fallback도 통과했다. 운영 API/CS 전환5c8db5f8과 배포 후 UI36이 통과했으며 daemon OFF를 유지한다.

현재 상태 정정: 앞선 #118의 머지 전 표시는 당시 이력이다. #118은 4757df0c0b5090b22142535c623b77abc657f382로 머지됐고 a8949778 제품 배포와 UI36을 통과했다.


## 2026-10-19 지역 수집 수동 수용 초안

#119 이후 제품683e446d를 그대로 사용한 두 asset 제한 수집의 기록을 분리했다. metrics 사전 probe 실패와 실제 DB6403건 저장 후 Dagster 결과 경로 실패를 구분해 보존하고, 소유 metrics·NVMe state 경로와 시간 역전/정상 noop 감사 반례를 보강했다. 세 번째 실행 결과는 아직 정산 전이며 daemon OFF를 유지한다.


### 지역 수동 수용 최종 정산

앞선 초안 이후 r3 두 asset native SUCCESS·DB complete를 확인했다. 연결6403건 중
휴게소1147건은 정상 재수집으로 신규0, 산악5256건은 신규 저장이었다.
좌표59·빈값16 제외를 직접 기록하고 중복·빈 raw0을 대조했다. worker CPU66.304초와
절대 cgroup peak261.15MiB는 단일 수동 실행값이며 성능 개선율을 주장하지 않는다.
수집 후 UI36도 PASS, 제품683e446d·daemon OFF·큐3개는 유지됐다.
실패 r1/r2와 기존 DB 저장은 보존했다. 전체 주소 수동 갱신 및 daemon 자동 운영·
장시간 전체 수집은 별도 수용이며 추가 성능 튜닝보다 남은 Track 수용을 우선한다.


## 2026-10-19 전체 주소 수동 cycle 수용 완료

전체 1,450개를 30개 native SUCCESS 배치로 갱신했다. DB 감사에서 원천 SHA 불변,
유효 주소 1,450개, due/pending/failed 0, cycle owner 해제를 확인했다. desktop/mobile
완료 UI 6개 검사도 통과했다. 첫 50개 판정기의 INFO 로그 부재는 기록에 남기고,
이미 저장된 행은 재호출하지 않았다. 상세 결과와 daemon 재가동 뒤의 별도 queued/started
관측은 [전체 주소 수동 갱신 수용](audits/2026-10-19-address-full-cycle.md)에 기록했다.
예약 작업과 장기 자동복구는 이번 수용 범위가 아니다.
# 2026-10-23 Map KMA 예보 배열 API

- W3 초단기/단기 예보를 승인 generation vector와 위치별 chunk index로 제공한다.
- 원본 known_at과 publication 시각을 분리하고 next_since 델타를 도입했다.
- 늦은 commit, 동일 clock, 같은 bytes 재승격, 빈 델타, cursor/주소 fallback 격리를
  실제 PostgreSQL API 회귀로 확인한다. 운영 설정은 기본 OFF 그대로다.
- 상세 계약: `docs/reports/2026-10-23-frozen-forecast-api.md`.

## 2026-10-23 W4 수집 상태 projection 기반

- provider/dataset/style별 작은 상태표와 terminal·일정 시각 fence를 추가했다.
- 옛 worker/중복 terminal이 최신 상태를 덮지 않으며 실패 때 이전 성공을 보존한다.
- PostgreSQL 14건에서 실제 동시 잠금 대기 뒤 옛 실패 거절/rollback/KST/일정 중지와
  PK 단일 SELECT를 확인했다. 전체 CI·두 리뷰·실제 REST 연결·운영 수용은 별도다.
- 모듈만으로 status API가 활성화되지는 않는다. native CAS/savepoint/일정 writer와
  API pagination/ETag는 API 소유자의 통합 작업이다. W4 완료로 세지 않는다.
- 상세 계약: `docs/reports/2026-10-23-export-source-status.md`.

### W4 실제 fetch-clock와 metadata 잠금 격리 보강

- canonical 별칭의 최초 fetched_at을 재수집 시각으로 오인하지 않도록 작은 run/dataset
  실제 clock을 추가했다. clock 미확인은 null이며 finished_at으로 대신하지 않는다.
- 상태 작업의 savepoint/statement 5초·lock 1초 상한과 더 짧은 기존 GUC 유지·복원을
  추가했다. PostgreSQL 집중17건에서 실제 잠금 실패 후 native SQL 사용을 확인했다.
- 원본 ingest/terminal·REST/일정 hook 통합과 두 리뷰·CI/운영 수용은 아직 별도다.

# 2026-10-23 W5 관측 일간 요약

- 승인 generation 기반 시간 winner reducer와 사전계산 일간 세 구간 REST를 추가했다.
- KMA NOWCAST 포함, provider/replay 중복 제거, 강수 누적/기간 불명 제외, 단위 변환,
  KST 구간 경계·partial·무관측 null 정책을 문서화했다.
- 원본 fact/이력/기본 OFF를 유지하고 publisher 명시 opt-in만 제공한다.
- 상세: `docs/reports/2026-10-23-daily-summaries.md`.

# 2026-10-23 W1 독립 reference와 외부 현재·예보 export

- Open-Meteo/WeatherAPI/OpenWeatherMap은 기존 정규화를 원천 raw에서 네트워크 없이
  독립 재실행하고 요청 좌표/전체 시간·배열/필수 metric/급감을 검증한다.
- HTTP 전 실제 quota/sampling cohort를 보존하고 native 성공·소유권·파일 증명 뒤
  current/external forecast를 제공한다. KMA style은 해당 KMA scope만 선택한다.
- W1 reference는 날씨 head와 분리했다. 실제 catalog fetch clock은 아직 없으므로
  source_collected_at=null/stale로 표시하고 updated_at을 원천 시각으로 쓰지 않는다.
- 기본 OFF/원본 fact·이력은 유지한다. 전체 provider/mid, 두 리뷰/CI/운영 비용·GC
  gate는 진행 중이다. 상세: `docs/reports/2026-10-23-external-exports.md`.

### 최신 cohort의 native 실패와 승인 확인

- 독립 리뷰에서 발견한 claim 이전 prepare 실패 경계를 보완했다. 최신 cohort의
  native 성공과 각 head의 승인 run 일치를 동일 reader snapshot에서 확인한다.
- 새 attempt/owner가 생기지 않은 HTTP 실패도 current/forecast의 이전 집합과 cursor를
  stale로 유지하고 이전 healthy ETag304를 막는 실제 PostgreSQL/API 회귀를 추가했다.
- cohort 쓰기 자체 실패도 native 시작 INSERT의 원자적 opt-in fence와 부분 index의
  최신 한 행으로 확인한다. 기존 opt-in하지 않은 실행은 무시하며 이력 전체를 읽지 않는다.
- export 활성화가 기존 중기예보/특보 asset에 미지원 인자를 전달하지 않도록 제한하고
  실제 asset→기존 수집의 두 제공처 경로 호출을 회귀 검증했다.

### 공개 SDK 원문 재해석과 페이지 완결 검증

- AirKorea·산림청 산악/청정넷·KREX·KHOA 공개 parser와 기존 Weather 정규화를 재사용해
  관측소/시각/수치/source key를 검증하고 기존 native capture·성공 head에 연결했다.
- AirKorea 실제 vendor 소스와 KHOA/KREX 최종 SDK pin을 함께 갱신했다. 원본 라이선스와
  provenance를 보존했다. KHOA 원문 좌표의 NaN/무한대/범위 밖/bool도 거절한다.
- SDK typed DTO만으로 전국 완결을 주장하지 않는다. 작은 페이지 receipt와 KHOA 장소별
  원문 조합을 추가하고 누락·개수 변동·중복 구간을 거부한다.
- 실제 Dagster source 배선·누적 inventory·전체 provider/mid REST·GC/운영 비용 gate는
  후속이다. 운영 flag OFF와 기존 수집/API를 유지한다.
- 상세 계약/검증: `docs/reports/2026-10-23-sdk-source-exports.md`.

### 실제 source inventory와 quota 회전 준비

- provider/dataset/location의 마지막 승인 metadata를 head와 같은 TX에서 upsert하고
  quota 선택 밖 이전 위치는 유지한다. source raw/fact는 복사하지 않는다.
- 작은 namespace 키셋으로 이전 승인 head를 재투영하는 bootstrap helper와
  native intent가 있는 source의 HTTP 전 명시 roster 선언을 추가했다.
- inventory generation FK/live-root 계약을 명시했다. 파일 GC는 아직 없으며
  reader·실제 수집 배선·전체 provider/mid·운영 비용 검증은 후속이다.
- 상세 설계/task: `docs/reports/2026-10-23-export-source-inventory.md`.

### AirKorea 승인 source 실제 수집 연결

- 명시 export opt-in일 때만 native 시작 intent와 HTTP 전 canonical 측정소 roster를
  고정하고, 기존 public SDK 정규화 결과를 원본 fact/lineage와 함께 캡처한다.
- 원천 실패 다음에도 이전 승인 값과 cursor는 남으며 source 상태를 stale로 유지한다.
  기존 OFF 경로와 기존 AirKorea의 요청 실패 집계 동작은 유지한다.
- quota 회전 current reader, 기존 AirKorea/asset와 0033 실제 upgrade를 포함한
  PostgreSQL 집중 43개 및 전체 Ruff를 확인했다. 전체 SDK 배선·REST 기본 선택과
  운영 비용/GC gate는 아직 후속이며 운영 설정은 변경하지 않았다.


# 2026-10-23 중기예보 export 재해석 증거

- 공개 SDK의 중기 DTO와 기존 Weather normalizer로 저장 원문을 독립 복원하는
  순수 모듈을 추가했다. 발표/가용 시간은 SDK 공개 API를 사용한다.
- land/temperature 지역·회차·lineage·전체 필수 구간·숫자를 검증하고 불완전 증거는
  거절한다. 집중54건/Ruff PASS이며 실제 수집·head·REST 배선과 운영 적용은 후속이다.
- 상세 계약과 남은 배선 조건: `docs/reports/2026-10-23-mid-export-proof.md`.
### SKY 원문 타입 검증

- 두 독립 초기 리뷰가 지적한 기존 normalizer의 `str()` 변환 경계를 수정했다.
  normalizer를 바꾸지 않고 보존된 원문 `wf`가 실제 서술 문자열인지 검증한다.
  bool/숫자/객체/배열·NaN/Inf·숫자/sentinel을 camel/snake alias 모두에서 거절한다.
- 올바른 source hash를 재계산한 추가32건 포함 집중86건/Ruff PASS. 최초54건과
  합산하지 않으며 최종 두 리뷰·정확 CI는 별도 수용한다.
### 중기 지역의 스트리밍 fan-out

- 한 육상 지역이50곳을 넘더라도 source scope를 잘라 중복 claim하지 않도록
  descriptor 상한을1,000곳으로 확장했다. 공개 SDK/기존 normalizer로 만든26/16개
  템플릿만 보관하고 위치별 iterator로 내보낸다. 큰 전체 목록 복원은 거절한다.
- 기존86건과 스트리밍4건을 함께90PASS/Ruff PASS.1,000곳 순회의 tracemalloc peak
  2MiB 미만을 확인했으며 운영 RSS/CPU 개선이나 실제 배선 완료로 세지 않는다.

### SDK 관측망 실제 수집 연결

- 산악·청정넷·KREX·KHOA의 native 시작에 명시 export intent를 함께 저장하고
  기존 canonical anchor의 작은 필드만 읽어 HTTP 전에 source 계획을 고정한다.
- KREX 부분 파싱/개수 불일치는 승인하지 않는다. KHOA는 공개 Page의 원문 수를
  검증해 페이지에 나뉜 장소 예보를 조합하며, 불완전하면 기존 native 경로만 보존한다.
- 반환되지 않은 source 계획은 실패로 마감해 영구 preparing 재시도를 피한다.
  청정넷 과거 관측은 기존 native 이력에 모두 남기고 최신 한 건만 current에 승인한다.
- 기존 regional/OFF와 SDK page 회귀를 포함한 집중62건 뒤 보완한 실제4종 native
  runner/부분 KREX 회귀4건을 확인했다. 운영 CPU/메모리 비용은 별도 실측 gate다.

### inventory 적대 리뷰의 복구 경계 보완

- 승인 위치가 활성 roster에 없을 때 같은 RR에서 명시 비활성화만 제외한다.
  실제 catalog 유실은 이전 완전 vector와 cursor를 stale로 보존한다. disable→reenable
  후 과거의 더 작은 snapshot이 fallback으로 선택되지 않도록 최신 handle만 재사용한다.
- 0033 upgrade/downgrade에 statement60초/lock5초 상한을 두고 더 짧은 caller 설정을
  보존·복원한다. 실패 시 Alembic TX가 DDL/설정을 함께 rollback한다.
- 선행 최신 관측 선택의 잘못된 anchor는 export만 무효화하고 원래 native 순회의
  실패 시점과 이미 저장한 chunk를 보존한다. 시험의 export metadata도 매번 격리한다.

### 전체 현재 source와 SDK 외부 예보 REST

- current 기본 query가 KMA 실황·AirKorea·산림청2종·KREX·HTTP3종의 승인 합집합을
  반환하고 KHOA를 external forecast에 제공한다. 초기 필수 누락503/실패stale 계약을 유지한다.
- KMA base의 native intent와 HTTP 전 실제 격자 cohort를 연결했다. SDK 새 station은
  catalog bootstrap 뒤 다음 사전 계획에서 승인하며 빈 응답도 한 번 재확인한다.
- 중기 전용 grouped reader가 안전한 공통 pagination/TTL/ETag를 재사용하도록
  STYLE_DATASETS/manifest/page 출력의 좁은 protected hook을 분리했다.
- 실제 7 provider current/KHOA REST·SDK43PASS, 재확인/새 station 복구/registry10PASS.
  전체 제공처 일간 요약·최종 리뷰/CI/실제TCP/UI와 운영 비용/GC gate는 남아 있다.

### 일간 요약의 다중 원천 승인 coverage

- 실제 현재 dataset registry와 위치별 승인 generation에 맞춰 reducer 진도를
  확인한다. 최초 미계산은503, 이전 요약만 있으면 stale로 유지한다.
- 관측 dataset 대상이 아닌 예보 전용 위치는 null/sample_count=0과 unknown
  원천 시각을 제공하고, 산림청/KREX 섭씨 `℃`를 지원한다.
- 이력 전체 조회·새 이력 표·운영 수집 실행 없이 작은 summary/coverage만 사용한다.
  집중 시험·두 리뷰·정확CI/실제HTTP/UI 및 운영 비용/GC gate는 수용 전이다.
# 2026-10-23 export artifact의 제한된 동시 읽기

- current/forecast/일간요약의 파일 읽기에 공유 guard를 적용하고 writer 배타 guard는
  유지한다. 같은 root의 OS 파일 slot으로 전체 프로세스를 합쳐동시2개까지만 허용한다.
- 별도OS process의실제잠금/용량/강제종료회복3건·Ruff PASS. metadata→파일 사이
  in-flight pin과GC/운영CPU·RSS 수용은별도이며운영flag/daemon은바꾸지않는다.
- 상세: `docs/reports/2026-10-23-export-shared-read-guard.md`.
### writer 기아 방지

- 초기 독립 적대 리뷰의 연속 SH reader에 의한 writer timeout 경계를 admission
  turnstile로 보완했다. writer 대기 중 새 reader를 막고 기존 reader만 drain한다.
- 단일 deadline/두 slot/기본 EX 보존 및 실제OS writer진입회귀 포함4PASS/Ruff.
  테스트의 강제종료 뒤 Event 정리 교착은 시험 harness에서 수정했고 실패실행은
  통과로세지않았다. 두 최종 리뷰/CI·기존PG·HTTP/UI 수용은 별도다.
# 2026-10-23 중기 전용 job의 export 배선

- 명시 opt-in 중기 job에서 실제 source roster/사전 계획과 capture를 연결한다.
  동일 지역을 중복 HTTP/claim하지 않고 SDK 회차를 한번 고정한다. 한 원문·작은
  template과50곳/2,500값 batch로 원본 저장·전체 예산·heartbeat를 유지한다.
- 공개SDK 모의HTTP+실제native runner6건/기존OFF23건/Ruff PASS. PostgreSQL
  통합·두 리뷰·정확CI/HTTP/UI·운영 성능은 별도 수용 전이다.
- 상세: `docs/reports/2026-10-23-mid-export-collection.md`.



### 중기 실제 PostgreSQL 저장·복구 수용

- 전용 DB에0001→0033을 새로 적용한 뒤 실제 SDK 모의HTTP/native runner/capture/
  publisher에서3개 head·6개 역할 승인과 후속 HTTP 실패 시 이전6개 승인 보존을
  확인했다. 관련PG10건14.01초·실제asset ON/OFF21건·Ruff PASS.
- 초기 검증 두 실패는 공개SDK 예외 문구와 publisher REJECTED 상태의 기대값 오류였고
  테스트만 수정했다. source 자체 변경은 없다. 두 리뷰·정확 CI/REST/UI는 후속이다.
### 중기 빈 응답 재확인

- root 자체 점검에서 빈 성공 응답 재확인 요건이 빠진 점을 찾아 같은 회차·계획으로
  1회만 재확인하도록 보강했다. transport 재시도는 SDK 경계를 유지한다.
- 집중8건/Ruff PASS. 원천이 계속 비면 native 실패/이전 승인 유지 경로를 사용한다.
### export와 native 선택 상한 분리

- root 자체 점검에서 descriptor1,000곳 상한이 기존 native 입력까지 막을 수 있는
  경계를 찾아 작은 native scope와 export descriptor를 분리했다. 승인 불가면
  원본 bounded 저장만 계속한다.1,001곳42,042값 포함 집중9건/Ruff PASS.
- 빈 응답 재확인 추가 후 관련PG12건25.38초 PASS도 확인했다. 새 범위 분리와 최종
  선행155수정 통합 후 실제PG를 다시 확인하고 정확 CI/리뷰를 수용한다.


## 2026-11-20 공용 application Python 버전 정렬

SQLAlchemy2.1.9, FastAPI0.165.0, Pydantic2.14.4/core2.50.5, settings2.16.3, Alembic1.20.1, Uvicorn0.54.0, httpx0.28.1을 실제 사용하는 root/API/Dagster 선언과 uv.lock에 고정했다. Psycopg/binary3.3.9, Dagster1.13.24/PG0.29.24, CS Psycopg2 2.9.13은 유지한다. 미사용 asyncpg는 추가하지 않는다. Common Python67efe는 이전aa232와 전체 패키지 바이트가 같으며, health 시험의 기대 커밋도 실제 선언에 맞춘다. 기존 backend-dependency-policy job은 병합된 Common74의 immutable b566 및 strict application 검사로 확장한다.

로컬: lock offline 확인, 설치103개 dependency graph/lock 대조, Common18개 Python 원본 바이트, Ruff, 직렬화·liveness·첫 예보/시각 경계/fallback·cross-limit·auth/gzip/cursor 58건 PASS(34.62초). 이전 묶음 시험의600초 중단/41개 진행 표시는 PASS로 취급하지 않는다. 정상 이미지 설치는 기존 locked uv sync 경로를 사용한다. 전체 CI와 merged source의 실제 image/native/공식 배포는 별도 확인하며, 버전 정렬만으로 운영 지연 개선을 주장하지 않는다. UI/DB schema/수집 정책/TTL/공용 host daemon은 이 변경 범위 밖이다.


## 2026-11-20 지역 마커 배치 cleanup 전 포커스 복구

마커/viewport/상세 변경으로 배치 effect가 다시 실행될 때, 숨김 직후 다음 frame에 예약한 포커스 복구가 cleanup에서 취소되면 BODY에 남았다. 모든 카드 배치/숨김을 끝낸 같은 callback에서 최종 보이는 마커 또는 지도 캔버스로 복구하고, 다른 입력으로 이미 옮긴 포커스는 유지한다. 별도 focus RAF를 제거했다.

실제 앱 effect/layout AST와 실제 CSS를 native Chromium RAF에서 실행한 회귀: 기존1c79는 cleanup 경계1건 FAIL·다른 입력 유지1건 PASS, 수정 뒤4건 PASS. 전체 프런트엔드202개 추적 파일이 후보와 같은 바이트인 기존 캐시 환경에서 unit507개·fixture34개·의존성/lint/ReactDoctor/typecheck/build PASS(빌드55.055초). 임시 검증용 소스3개는 원래 바이트로 복구했다. 기존 CI의 드문390px 마커 실패 원인 전체를 이 기전 하나로 확정하지는 않는다. 최신 source의 exact CI 및 실제 UI 이미지·화면 수용은 병합 후 확인한다.


## 2026-11-20 — current projection의 FK plan 재사용

완료 KMA SHORT run의 기존 output/materialization metadata는 publish 8,013.528초,
전체 8,050.080초였다. fetch/normalize는 겹치는 누적 wall이므로 HTTP wire나 CPU로
해석하지 않는다. 격리 로컬 PG의 실제 raw·SDK MockTransport·normalizer·fanout·fact/
receipt/artifact·finish/publication 경로에서 1/5/20 grid는 선형이었고, 큰 비용은
current projection이었다. 동일 1,000-point INSERT의 fact FK 검증은 auto plan에서
119–148ms, generic plan에서 20–24ms였으며 FK를 그대로 실행하고 모든 행이 같았다.

projection 구간만 transaction-local force_generic_plan을 사용하고 성공 시 호출자의
기존 plan_cache_mode를 복원한다. 실패는 원래 예외를 전파하며 transaction 또는
savepoint rollback이 LOCAL 설정과 저장을 함께 복원한다. FK·revision tie-break·legacy
NULL source fallback·SQL/lock/statement 예산·수집 clock·retention·schema는 유지한다.

동일 5-grid/5,360 facts·pointers/5 sources의 3쌍 전체 ingest A/B median은
3.055→2.426초(-20.6%), process CPU 1.351→1.249초(-7.6%)였다. raw/lineage/current
pointer 의미 SHA가 모두 같았다. 각 독립 수집의 실제 fetched clock은 조작하지 않았다.
새 PG guard 13건과 retention 10건은 23 PASS(12.73초), 변경 없는 기존 ingest/core/GC
39건도 통과했다. 최초 묶음은 취소 시 SQLAlchemy가 폐기한 연결의 재연결 기본값을
잘못 기대한 1실패를 보존했으며, 원래 CancelledError 객체·실제 연결 폐기와 새 기본값을
확인하도록 시험만 교정했다. FK 오류 23503·이전 설정 3종·savepoint/outer rollback·
일반 오류·취소·legacy fallback을 확인했다. 로컬 CPU/메모리 fixture 결과이며 운영
134분 run이나 신규 runtime의 latency 개선을 입증하지 않는다.
