## 2026-12-12 — 단기예보 승인 만료 288곳(W9): 격자 하나의 실패가 run 전체 공개를 버림, PR 리뷰 대기

KMA 격자 하나의 빈 응답(주로 (59,125))이 run을 native partial로 만들어 publisher가 정상 격자 약 300개의 attempt까지
퇴역시켰다(7일 50 run 중 10개). 격자·값 건너뜀은 native success + 메모·Dagster partial로 바꾸고, 단기예보 slot 경계를
발표 시각으로 옮겨 보충 tick이 다음 구간을 겹치지 않게 했다. 다음 한 작업: draft PR 리뷰 → code server 배포(migration
없음) → 12시간 뒤 단기예보 승인 만료 위치 수(`source_collected_at < now() − 24h`) 재확인(`W-KMA-GRID-PARTIAL-DEPLOY-20261212`).
[상세](journal.md)
인계(Codex): draft PR #359(head는 이 커밋의 부모 `f39cccc0`에 인계 문서를 더한 것). 로컬 전체 pytest는 중단했다 — CI `python` 결과를 본다.
PR 본문 "Codex 인계 가이드"에 확인 SQL·기준 수치·다음 단계가 있다.

## 2026-12-12 — code server heartbeat(H1 2단계), Common dev7 핀

Common 핀을 py-v0.1.0.dev7(`088fa94`)로 올리고 로컬 compose code server를 heartbeat 래퍼 + find 신선도 점검으로 바꿨다. 다음 한 작업: 병합·이미지 배포 → Manager H1 2단계 PR 배포. [상세](journal.md)

## 2026-12-12 — HTTP healthcheck curl exec(H1 1단계), PR 리뷰 대기

api·web healthcheck을 curl exec로, Python·web 이미지에 curl을 넣었다(판정 같음). 다음 한 작업: PR 병합 → api·web 이미지 재빌드 배포 →
Manager H1 PR(weather api probe를 curl로) 배포. 순서가 바뀌면 curl 없는 옛 이미지에서 unhealthy. [상세](journal.md)

## 2026-12-12 — weather code server Python CPU(W8: 단기예보 게시의 point별 digest·직렬화·bind 처리), PR 리뷰 대기

운영 py-spy(호스트, 읽기 전용) 표본에서 KMA 격자 run worker CPU의 약 3/4이 export 게시(`ingest_fanout`)였고 그 안의
semantic digest·chunk 입력 digest(두 번)·export point 재검증·COPY bind 처리·포인터 배열 dumper가 컸다. 값은 그대로 두고
계산만 줄였다(로컬 run 전체 명령어 수 −29.6%, 프로세스 CPU −28%, publish −20%). 다음 한 작업: draft PR 리뷰 → code server 배포 →
단기예보 publish_ms·code server CPU 재측정(`W-CODE-SERVER-CPU-DEPLOY-20261212`). [상세](journal.md)

## 2026-12-12 — export attempt bookkeeping(W7): attempt update 5 → 3, 계획 닫기·봉인 HOT, PR 리뷰 대기

새 attempt가 claim epoch를 INSERT에 담고 예상 chunk 카운터 열을 지워 attempt당 update가 3번이 된다. 두 미결 색인의
predicate를 생성 열 `pending` 하나로 바꿔 계획 닫기·봉인이 HOT이 된다(0057, fillfactor 80). "attempt FK 검사 959k"는
PG 18 queryid 병합(실제 8,987회), artifact DELETE WAL은 GC 적체 창이었다. 다음 한 작업: draft PR 리뷰 → instigator를 멈춘 창에서
앱과 함께 migrate 0057 → `pg_stat_user_tables` HOT 비율·`pg_stat_statements` attempt UPDATE WAL 재측정. [상세](journal.md)
## 2026-12-12 — 끝난 export attempt 보존 7일(ADR-111, W8), PR 리뷰 대기

보존 정리 job이 끝난 지 7일 지난 attempt와 수령 행을 batch로 지운다(읽히는 generation·현재 소유·미결은 남긴다).
리뷰 반영으로 재사용 페이지 503 해소, run 상한 안 예산, 5천 batch·상한 오류 시 반감, `failed_at`(0058), 발급 경합
처리. 로컬 1/4 규모 첫 정리 31.4만 개 38초·WAL 875 MiB. 다음 한 작업: draft PR 리뷰 → 배포·migrate 0058 → 첫 4~5밤
`export_attempts` metadata와 WAL 확인. [상세](journal.md)

## 2026-12-12 — 수집 재수집 확인을 원천 색인으로, PR 리뷰 대기

재수집 확인(운영 18만 번 × 222~309 ms = 약 44,600초)이 무작위 hash 기본키의 leaf를 키마다 디스크에서 읽던 것을
`(원천, known_at)` 쌍마다 원천 색인 한 번으로 바꾼다(schema 변경 없음). 로컬 키 200개 묶음 p50 148~169 → 33~34 ms, 운영
EXPLAIN 98~372 → 10~59 ms. 다음 한 작업: draft PR 리뷰 → 배포(이미지 교체만) → `pg_stat_statements`에서 `WITH fact_source_rows`
평균·호출 수 확인. [상세](journal.md)

## 2026-12-12 — export 읽기 상위 문장(W4: 일별 요약 건강도 공유·fresh 후보·artifact payload), PR 리뷰 대기

일별 요약 cursor 페이지가 첫 페이지 건강도 판정을 잇고(운영 4표 join 28,743초의 원천), fresh 후보는 run 하나씩 색인 순서로
`limit`에서 멈추며(0056), artifact payload는 binary 결과·lz4로 읽고 쓴다. 다음 한 작업: draft PR 리뷰 → 배포 + migrate 0056 →
`pg_stat_statements` 재측정(`W-EXPORT-READ-QUERIES-DEPLOY-20261212`). [상세](journal.md)

## 2026-12-12 — Dagster 런타임 kortravelcommon 이관(py 0.1.0.dev5), PR 리뷰 대기

`runtime`·`process_role`·`prometheus_multiprocess`·op 안 재시도 대기를 kortravelcommon 모듈로 바꿨다(동작 같음). 핀은
`py-v0.1.0.dev5`(common #109 병합 커밋 `8216eeb`)이고 policy ref는 발행 기록 병합 커밋(`f300405`)이다. 다음 한 작업:
PR 병합 → 이미지 재빌드·code server 배포. [상세](journal.md)

## 2026-12-11 — weather DB 상위 문장(재입장 조회·단기예보 행 정리 퇴역·fact 색인·일별 요약), 배포 대기

재입장 조회를 원천 첫 수신 시각으로 좁히고(운영 EXPLAIN 14.4초 → 0.57초), 디스크를 돌려주지 못하던 단기예보 행 정리를
걷어내며(ADR-110), fact 색인 둘을 줄이고(0054), 일별 요약 reader를 index-only로 바꾼다(0055). 다음 한 작업: draft PR 리뷰 →
drain 창 migrate 0054·0055 → `pg_stat_statements` 재측정(`W-DB-HOTSPOTS-DEPLOY-20261211`). [상세](journal.md)

## 2026-12-11 — 단기예보 export 게시의 격자당 transaction·CPU 감소(W1), PR 리뷰 대기

준비(생성·claim·declare)와 close(source·plan)를 각각 한 transaction으로, capture 검증은 bind가 정규화한 집합을 다시 쓴다.
로컬 collector 게시 시간 −21%, 격자당 transaction 9 → 5. 다음 한 작업: draft PR 리뷰 → code-server 배포 → 다음 단기예보 run의 publish_ms
(기준 7,903초). [상세](journal.md)

## 2026-12-11 — 포인터 표 HOT 모양(0052, ADR-109), 배포 대기

단기예보 게시가 발표 간격을 넘는 원인(포인터 upsert의 색인 8개·FK 검사)을 없앤다. 포인터 이동이 HOT update가 되고
포인터 → fact FK가 없어진다. 다음 한 작업: draft PR 리뷰 → 1시간 drain 창에서 one-shot migrate 0052·0053 → 다음 단기예보 run 뒤
`n_tup_hot_upd` 비율·포인터 upsert 평균·`kma_short_forecast_job` 시간 확인. [상세](journal.md)

## 2026-12-05 — `daily_summaries` 퇴역 순서 기록(문서만), Map 배포 대기

weather에서 퇴역하는 것은 W5 HTTP route 하나(유일한 호출자 Map Dagster)이고 표·publisher·reader는 상세 표면의 원천이라
남는다. 순서: PinVi trip view 직결 → Map 데이터셋·job 제거 → weather W5 route 제거 → (소유자 결정) 보존 31→15일. 다음 한
작업: 없음(이 저장소는 Map 2단계 배포 뒤 `W-DAILY-W5-HTTP-RETIRE-20261205`). [상세](design/weather-detail-state-cache.md)

## 2026-12-04 — Common py 0.1.0.dev4 핀(주소 갱신 sensor), 병합 대기

Common `has_work` count 전환(#107, `ebae0766`)으로 핀을 올린다(코드 변경 없음, 기대: sensor 질의 블록 약 17배↓). 남은 일: Common #108 병합 뒤 CI policy ref를 그 병합 커밋으로 바꾸고 병합·배포.

## 2026-12-04 — 포인터 표 제공처 전용 색인 셋 제거(0051), 배포 대기

소유자 결정으로 `markers?provider=` 전용 색인 셋(약 3.7 GB, 읽힌 적 없음)을 지운다. 관리 지도 소스 필터가 느려지는 것은
받아들였다. 다음 한 작업: 운영 alembic은 이미 0049 — 보존 따라잡기 뒤 한 drain 창에서 0050·0051 migrate → 포인터 upsert 평균
(594 ms)·색인 블록 읽기 재측정. [상세](journal.md)

## 2026-12-04 — fact 표 identity unique 제거(0050, ADR-108), 배포 대기

`weather_values`의 `uq_weather_values_identity`(파티션마다 약 1.4 GB, 읽힌 적 없음)를 지운다. 중복은 hash 기본키가 막는다
(ADR-108). 다음 한 작업: 보존 따라잡기 → 등식 점검 스크립트 → drain 창에서 migrate(0050) → 파티션 색인 크기·`COPY weather_values` 평균 재측정. 제공처 전용
색인 셋은 weather 관리 지도 소스 필터가 써서 보류(소유자 결정 대기). [상세](journal.md)

## 2026-12-04 — 보존 정리 연기(디스크 95%) 수정, 배포 + 따라잡기 run 대기

만료 partition detach가 `weather_current_values` autovacuum에 400 ms로 지고, 권한 없는 앱 role에서 autovacuum을 못 알아봐
긴 대기 예외가 열리지 않았다. 판정·진척 보장·진 이유 기록을 고쳤다(migration 없음). 다음 한 작업: odroid Weather Dagster
code-server 배포 → 01:30~05:00 KST 밖에서 `weather_retention_job` 1회 Launch → `partitions_dropped`·
`ktw_oldest_partition_age_days` 7~8 확인([runbook](runbooks/weather-retention-catch-up.md)). [상세](journal.md)

## 2026-12-04 — export attempts RI 이상치 = PG 18 집계 착시(코드 변경 없음)

`weather_export_attempts`로 표시된 RI 검사 폭증은 PG 18 pg_stat_statements가 별칭 `x`가 같은 FK 검사를 한 queryid로 합친
결과다(실체는 weather_values의 위치·원천 FK 검사). 다음 한 작업 없음 — RI 비용을 줄이려면 weather_values FK를 다루는 작업에서
본다. 측정법은 `docs/architecture/observability.md`. [상세](journal.md)

## 2026-12-03 — 수집 정지 경보 + 청정넷 drift metric, 배포 대기

`KorTravelWeatherCollectionStalled`(켜진 정규 수집의 마지막 성공 나이 > 정규 간격 × 3)와 청정넷 warn drift의
`ktw_provider_schema_drift_total` 계수를 더했다. 다음 한 작업: odroid API·Dagster 배포 → `/metrics`의 켜진 pair 나이가 모두
임계 아래인지 확인 → Manager 규칙 사본 갱신. [상세](journal.md)

## 2026-12-03 — krforest·krex pin 형식 변경 감지판 + sync 실패 상태 경보, 배포 대기

python-krforest-api `b9435e0`·python-krex-api `c5b3160`으로 올렸다(산악기상·krex는 끄개 따라 기본 raise, 청정넷은 늘
warn). `KorTravelWeatherSyncFailed`를 API가 run 행에서 계산하는 `ktw_sync_failing{cause}` 상태 경보로 바꿨다. 다음 한
작업: API·Dagster 배포 뒤 세 지역 job 수동 실행 → 최신 run success·drift metric 0·drift WARNING 없음 확인. [상세](journal.md)

## 2026-12-02 — 소비자 상세 상태 Valkey(ADR-107) 구현, odroid Valkey 기동 대기

PinVi 서버 상세 읽기용 `/v1/service/weather/{locations/batch,resolve,status}`(전용 읽기 token)와 weather 자체
Valkey 세대 writer(:26·:41 위치/관측/요약 — Map W2 1분 뒤, 매시 :18 예보)를 넣었다. PR #324 리뷰
반영(측정소 원천 집합·교체 실패 보호·DB 경로 provider·신선도 등)까지 끝났다. Valkey가 없거나 writer가 늦으면 DB에서 같은 모양을
낸다. 다음 한 작업: odroid에 Valkey(`127.0.0.1:12204`)·env를 넣고 writer를 한 번 돌린다
(`W-DETAIL-VALKEY-DEPLOY-20261202`, [runbook](runbooks/detail-state-valkey.md)). [상세](journal.md)

## 2026-11-26 — export 사전 구성 job 우선순위 10, 배포 대기

소유자 결정 (a)대로 cron `23,38`은 두고 `weather_export_prebuild_job`의 `dagster/priority`를 10으로 올렸다.
운영 측정상 queue 대기는 공용 instance 상한(weather 3·전체 5)이 찬 동안 생기므로 우선순위는 꼬리만 줄인다
(예상 적중 18%→19%). 다음 한 작업: odroid code-server 배포 뒤 사전 구성 run 생성→시작과 적중 비율을 하루
본다. 29%를 원하면 Manager 용량 결정이 먼저다. [상세](journal.md)

## 2026-11-25 — export 정리 job GC 간헐 실패(`gc:statement_timeout`) 수정, 배포 대기

odroid 9 run 중 4 run이 첫 GC 참조 판정(256개 묶음, 3초 상한)의 cold IO로 취소돼 실패했다. 정리 job의 판정
묶음을 64개로 줄이고, 상한에 걸린 묶음은 반씩(최소 8) 줄여 다시 판정한다(`gc_statement_timeouts`). 다음 한
작업: odroid weather Dagster code-server 배포 뒤 매시 :52 run 성공률과 `gc_statement_timeouts`(0이 정상)·
`gc_deleted`를 본다. [상세](journal.md)

## 2026-11-24 — Map 호출 검토 이행 완료(코드), 운영 수용 대기

검토 문서의 A1~A9·L1~L8·B1~B12가 weather #290·#292·#294·#295·#297~#301·#304·#305와 map #1542·#1550으로
모두 머지됐다(항목별 표는 [검토 문서 §9](reports/2026-11-24-map-call-performance-review.md)). 다음 한 작업은
odroid weather API·Dagster 배포(Codex, migration 0044 포함) 뒤 §7 수용 기준 측정이다. 남은 설계 일은 A3 W5 프로필과
A4 stale fallback 소유자 결정이다. [상세](journal.md)

## 2026-11-24 — 공용 queue 우선순위(`dagster/priority`)

모든 weather job에 공통 규칙(10 = 1시간 미만 수집, 5 = 1시간~하루 미만 수집, 0 = 정리·수동 일괄·하루 이상)의
`dagster/priority`를 `JOB_PRIORITIES` 한 표로 달았다. 다음은 odroid weather code-server 배포(Codex)와 배포 뒤
새 run tag에 `dagster/priority`(특보 발표 관측 10, 매시 KMA·AirKorea 5, 보존 0)가 붙는지 확인이다. [상세](journal.md)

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

## 2026-11-24 — 지역별 특보 발표 관측 수집 복구(배포 대기)

`kma_regional_alert_events_job`을 한 요청 수집·행 격리·연속 실패 차단기·coalescing으로 바꿨다(journal 같은 날짜). 다음 한 작업: odroid weather Dagster code-server를 이 PR 이후 이미지로 배포하고, 5분 run 실패 0·`quarantined_rows`(당진 발표가 창에 있을 때만 양수)·run 간격 5분을 확인한다. 당진(L1031200) 이중 지역명 묶음을 격리 대신 결정적으로 고를지는 소유자 결정 후보다.

## 2026-11-24 — 외부 provider schedule 정리·429 다음 주기

sweep하지 않는 외부 provider 여섯의 schedule을 없애(3시간마다 skip run 제거) slow 집합에 넣을 때만
schedule이 생기게 했고, 429는 짧은 `Retry-After`만 한 번 기다린 뒤 "갱신 대기"로 다음 주기에 넘긴다.
멈춘 sweep도 받은 응답은 게시하지만 native 행은 `failed`라 그 주기의 Map export는 stale이다. 다음은 odroid weather code-server 배포(Codex)와 배포 뒤 외부 schedule 6개만 남았는지 확인이다.
[상세](journal.md)

## 2026-11-24 — 지역 수집 원천별 job 분리·재시도·보충 tick

`regional_weather_job`을 원천별 job 네 개로 나눠 한 원천의 실패가 나머지 승격을 막지 않게 했고,
DNS·연결·timeout은 같은 run에서 backoff·jitter로 최대 3회 다시 시도하며, 정규 tick이 성공을 남기지
못하면 +1h·+3h 보충 tick이 돈다. 다음은 odroid weather code-server 배포(Codex)와 배포 뒤
`twice_daily_*` 네 schedule RUNNING·첫 05:30/17:30 실행 확인이다. [상세](journal.md)

## 2026-11-24 — 단기예보 정리 일시 연기 경고화

단기예보 정리의 "진척 없음" 31건(14일)은 일별 이력 정리와의 advisory lock 양보(18)와 CPU 포화 시 첫 선택
timeout(13)으로, 모두 다음 실행에서 회복됐다. 이제 연속 3회(30분)부터 실패이고 lock 양보는 세지 않으며,
연기 실행은 이어 읽을 위치를 보존한다. 다음은 odroid weather code-server 배포(Codex). [상세](journal.md)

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

## 2026-11-20 — 지도 마커 포커스 후속

PR274의 390px 키보드 fixture 재실패를 조사해 앱 배치 effect의 실제 Chromium BODY blur를 재현했다. 숨기기 전 포커스 캡처와 다음 RAF의 BODY/기존 카드 한정 복구를 적용했다. 다른 입력 포커스 유지 대조군을 포함한 실제 effect 브라우저 2건과 기존 지도 단위 23건이 통과했다. 기존 상세 표시 단언·시간 제한·공용 pack은 변경하지 않으며, 정확 수정 소스의 빌드·type-check·ESLint·390px 대상1건·전체 fixture32건이 통과했으며 새 head CI가 필요하다. 운영 호출/설치/SDK 변경은 없다.

## 2026-11-20 — psycopg 3.3.9 후속

psycopg[binary]==3.3.9와 core/binary lock 두 패키지를 정렬했다. driver22건 및 Weather fact COPY 오류 보존 회귀3건이 통과했다. 동일 코드의 로컬 reader24표본은 본문/ETag/SQL/304가 같지만 일관된 latency 개선은 없었다. 운영 cold 지연은 미해결이다. Common strict 정책 job을 후보 e2899128의 불변 코드로 추가했다. Common73 실제 merge67efe2e/e289 main 조상·tree 동등성을 확인했다. 정확 새 head CI 전에는 소비자를 merge하지 않는다. frontend/catalog/packs 및 운영 설치·이미지·SDK scope는 유지한다.

## 2026-11-19 — 최초 capture 실패의 비밀 없는 타입/코드 기록

최초 경고에 검증된 클래스·SQLSTATE·SDK result_code와 attempt/run만 남긴다.
원문·SQL·파라미터·key·traceback은 제외하고 cleanup 전에 원래 진단을 보존한다.
최초 진단 전체를 best-effort 경계로 보호하여 metadata/logger의 일반 예외가 cleanup이나 원본 재전파를 바꾸지 않게 했다. A/B의 동일 지적을 한 번 수정했고 이전 리뷰를 보존한다.
공개 capture_failed·schema·fact/receipt 트랜잭션·수집 정책은 유지한다.
최초 후보27건을 보존하고, P1 수정본은 순수17건·추가 PG4건·기존 capture PG5건(합계26건)과 전체 Ruff·diff 검사가 통과했다.
기존 capture2건의 최초 원인과 과거 취소6건의 주체를 추정하지 않는다.
[범위·안전 경계·시험](reports/2026-11-19-capture-failure-diagnostics.md).

## 2026-11-19 보존된 단기예보 재진입 조회 후속

49dc 기반으로 retained-short 최초 fact만 한 snapshot의 key-first SELECT로 읽는다.
설정·수집 주기·quota·schema 변경은 없다. 전체 행 동등성과 최초 시각·멱등성·불변 fact
충돌의 실제 PG 5건과 순수 보존 단위 71건이 통과했다. 비교의 실제 디스크 read0 한계와 운영 미검증을
[기록](reports/2026-11-19-retained-short-lookup.md)했다.
정확 CI·정상 이미지·자연 수집의 운영 효과 확인은 후속이다.

## 2026-11-19 — 일반 예보 첫 페이지의 승인 메타데이터 중복 제거 후보

조건부 응답에서 검증한 요청별 RR health proof를 API 단기·초단기 첫 페이지에 적용한다. issue/retry/fallback마다 폐기·시간 경계/역행 clock·cursor full health·삭제/artifact/deadline 검산을 유지한다. 실제PG51건 통과(전체 reader 수명 guard6건 포함), 독립A/B 제품/시험 source 리뷰 지적0건이다. 동일1,452위치의 새 API page-cache miss5교대 쌍은 본문/ETag10회 동일, SQL42→31(최초기존43), 중앙HTTP311.106→253.100ms/CPU190.372→161.789ms였다. 운영 전체·첫1초·503·신선도 회복은 미검증이고 현재49dc 배포를 막지 않는다. [검증·초기 실패·한계](reports/2026-11-19-first-forecast-health.md). 두 번째 전체CI의 기존 정각/시계 fixture2건 실패를 baseline과 후보 모두에서 재현하고 시험 시계만 수정했다. 최종 전체API/관련root290+별도 공용시계 소비자47=337건 통과, 두 fixture delta A/B PASS다. 제품 cb3330…은 불변이며 새 정확 PR CI·merge·최신 캐시 이미지/운영 수용을 이어간다.

## 2026-11-19 — 관리자 셸 0.2.3 채택

관리자 UI가 공용 AdminShell(UI0.2.3·tokens0.1.4, common-ref `d644632`)로 바뀌었고 버튼 테두리 이중화를 고쳤다. 다음은 odroid 배포(Codex)와 실제 PC·모바일 화면 수용이다. [원인·검증](reports/2026-11-19-admin-shell-0.2.3.md)

## 2026-11-19 — fact 저장 COPY 최적화 후보

표시된 완전한 1,000행 fact INSERT에만 공개 SQLAlchemy 이벤트의 psycopg COPY를 적용한다. 오류·트랜잭션·계측·lineage·멱등성·current projection은 유지하며 schema 번역/default·RETURNING 등의 예외는 기존 dialect에 맡긴다. 실제 PostgreSQL 신규16건 통과. 동일 합성 1,000행 저장의 5교대 쌍은 중앙304.25→102.21ms/CPU29.69→16.59ms이며 전체 운영 수집·API 개선율은 미검증이다. [검증과 경계](reports/2026-11-19-fact-copy.md). 정확 PR CI·머지·실제 캐시 이미지/운영 검증은 후속이다.

## 2026-11-19 — KMA 행의 반복 Mapping 판정 축소

운영 단기예보 run의 5초 비중단 샘플에서 `KmaForecastRow.from_raw`의 필드별 Mapping 판정이 반복됐다. raw unwrap 뒤 입력 종류를 행마다 한 번 판정하고 기존 별칭·None fallback·속성 조회·숫자 변환·누락 오류는 유지한다. 예보·실황 두 reader만 바꿨으며 SDK·격자/발표 시각·저장/승인 계약은 바꾸지 않았다.

로컬 동일 960행·2위치(1,920값)의 값·payload·skip 결과가 생성 시각 `collected_at` 외에 일치했다. 4회 반복한 7,680값 정규화를 15개 교대 쌍으로 비교한 중앙 시간은 camel Mapping 163.07→143.56ms(11.96%), raw 객체 152.14→141.64ms(6.91%), 속성 객체 151.21→139.43ms(7.80%)다. 운영 전체 수집 시간·첫 조회 개선율은 미검증이다. 입력 형태·raw 우선순위·별칭·None/0/빈 문자열·오류 계약의 신규22건과 기존 별칭 시험1건이 순수 로컬 선택에서 통과했다. 전체 PostgreSQL CI와 실제 이미지 적용은 별도다.

## 2026-11-18 — 공통 표 수정 산출물 채택 후속

Common main `706aaa7821588dfca72f660c9161f56be2d0445f`의 UI0.2.2·tokens0.1.3(Geo toast0.1.2)을 vendor·원장·npm lock에 맞추고 canonical guard를 통과했다. 출처·검증 경계는 [최신 journal](journal.md)에 기록했다. catalog `5c1b3857e9af060d30ec776157760fb9e9c13ded`의 main 편입 확인, PR CI, 정상 캐시/native 이미지와 실제 화면 수용을 이어간다. Weather는 현재 배포43507989와 새 성능 개선이 머지된 e6a56761을 구분한다. projected 캐시는 디코드/CPU 개선이며 payload DB 읽기량 감소나 운영 지연 목표 달성을 주장하지 않는다.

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

## 2026-11-17 — 관리자 로컬 경로 정규화 검사 정렬

관리자 프론트 서버 쪽 `lib/navigation.ts`의 `sanitizeLocalPath`에 공통 `@kor-travel/ui/navigation`과 Transport 사본이 이미 갖고 있는 검증 하나를 더해 세 사본의 판정을 맞췄다. 수정 전 실패하는 단위 시험 한 건을 추가했다. 호출부·세션·화면은 바꾸지 않았다. 운영 이미지·수집·DB 변경0이며 반영에는 Weather 관리자 이미지 배포가 필요하다. 다음 한 작업은 바뀌지 않는다.

## 2026-11-16 — 로드 완료 후 마커 물음표 수정

실황에 기온·무강수(PTY=0)만 있고 현재 시간대 SKY가 예보 배열에 있는 실제 응답에서 마커가 `?`로 남는 경로를 재현했다. 실황 상태를 판단할 수 없을 때에만 현재 시간대의 맑음·구름 SKY를 보완하며 접근성 이름에 예보임을 표시한다. 실황 강수·기온, 미래 예보 제외와 자료 미제공 판정은 유지한다. WSL/Docker 각각61개·타입·lint·의존성·전체 Doctor를 통과했다. 다음 한 작업은 정확 후보 CI·소스 PR 정산이다. 운영 이미지·수집·DB 변경0. [근거](reports/2026-11-16-weather-marker-unknown.md).

## 2026-11-15 — Dagster 독립 검토 후속

CI43674264123이 성공한 후보 `c43ded901a554ad871c4e4615db9689a80526e87`을 James·Popper가 독립 검토했다. P0/P1은 없고 James의 이벤트 밀리초·미해결 예약 ID 두 건과 Popper의 조회/게시 계수 혼동 한 건을 수정했다. 시각·예약·진행 계수는 WSL/Docker 각각74개, 실제 조회/저장 계수는 각각10개를 확인했다. 최종 정확 CI·delta 검토·머지 결과는 [PR241](https://github.com/digitie/kor-travel-weather/pull/241)과 [보고서](reports/2026-11-15-dagster-admin-resilience.md)가 정본이며 운영 rate·이미지·실제 액션 변경0이다.

## 2026-11-15 — Dagster 상세·액션과 부분 장애 회복

실행·단계·처리 건수·안전 원인과 상태별 액션을 관리자에 연결했다. 부분 저장과 다음 주기 대기를 전체 실패로 증폭하지 않고 경고로 구분하며 전체 원천·저장 장애는 실제 실패로 보존한다. KMA SDK23 유한 재시도 소비와 전담 rate 계산도 통합했다. [계약·검증·한계](reports/2026-11-15-dagster-admin-resilience.md). 정확 CI·독립2검토·머지는 이번 PR 원장을 따르며 빌드·운영 배포·실제 액션 실행0이다.

## 2026-11-15 — KMA 수집 복구·관리자 실패 진단

정상 빈 특보 응답의 페이지 검사 오판을 좁게 수정하고 KMA 기본20회/초·선행 요청4개·단계별 시간과 안전 실패 metadata를 구현했다. WSL/Docker PG18 각157개를 확인했고 관리자 상세의 서버 가림·요청 수명 검증을 통합한다. 정확 최종 CI/머지 상태는 이번 PR 원장을 따른다. 운영의 기존10회/초·이미지·서비스는 이 소스 작업으로 바뀌지 않는다. [수집기 근거](reports/2026-11-15-kma-collector-reliability.md).

## 2026-11-13 — 상세 버튼 축소 우선 요청

Weather 상세의 정보·갱신·위치·접기·닫기와 정보 팝업 닫기를32×32px/SVG16×16px로 통일했다. PC1440/모바일375/320×568 글자200%에서 실제 치수·키보드 접기/펼침·갱신·관측소 이동·overflow/pageerror0과 엔진 해제를 확인했다. Transport도 별도 병행 작업 중이며 두 앱 전체 배포/최종 CI 완료를 뜻하지 않는다. 타입·집중 lint0, 운영/이미지/환경 변경0. [원장](reports/2026-11-13-map-render-quality.md).

## 2026-11-13 — 지도 품질 최종 소스

- #231 Geo 소스는 머지됐으나 원 전체 Doctor 실패를 확인해 후속에서 수정했다. 대표값 선형 선택·같은 단계 memo·이전 좌표 도형 무효화와 공유 차트 callback/Motion 보완을 반영했다.
- 제품7abf88d WSL/Docker각349PASS, 전체lint/타입/의존성/Doctor105파일0이다. 합성계산 개선과 CI 원실패는 [정산](reports/2026-11-13-map-render-quality.md)에 구분했다.
- 다음 작업은 최종 PR CI·머지 확인이며 Transport189/190과 남은 주차 선 그래프는 병행 중이다. 실제 Geo 환경 연결·빌드·배포·eMMC 시스템 경로 이동은 이번 소스 완료로 주장하지 않는다.

## 2026-11-13 — Geo 실제 경계 소스 완료

- 선택 당시 축척에 맞는 실제 행정 도형·fit을 연결했다. 원본은 Geo DB에 남기고 Weather BFF는 상한 있는 메모리 캐시만 사용한다. 원 기상 코드·원천·운영 환경은 바꾸지 않았다.
- WSL 전체343PASS 뒤 최종 폭·resize 집중4PASS, Docker 전체344PASS·타입·lint 및 리뷰 보완을 완료했다. [설정·검증 경계](reports/2026-11-13-selected-region-boundary.md).
- 다음 작업은 이번 소스 PR 정산과 Transport 병행 PR189/190의 집중 테스트·독립 리뷰·머지다. 기존 주차 이력/하루흐름 SVG 전환은 후속으로 남는다. 실제 Geo 설정과 빌드·배포는 이 작업의 완료로 주장하지 않는다.

## 2026-11-13 — 지도 기능 후속

- 차트·상세 #228과 대표 위치 #229는 머지했다. 반경 SQL/API의 실제 경계 누락도 수정하고 WSL/Docker 각각10개 집중 시험을 통과했다. [반경 검증](reports/2026-11-13-nearby-radius-boundary.md).
- 다음 작업은 반경 수정 PR 정산과 Geo 실제 경계 표시다. Transport 유가·공항/항공편/고속도로는 별도 작업트리에서 병행 중이다. 테스트까지 수행하며 이미지 빌드·배포·운영 변경은 별도 담당 범위다.

## 현재 상태 — 2026-11-13 최종 Common ref 연결 후보

Common 실제 merge36e4d285ea926b9d8c20da4221ade86ebf74c04d의 reusable guard에
기존 private frontend anchor와 생산 Node Dockerfile을 연결했다. 추가 설치 anchor는 없다.
PR 경로 필터가 없어 guard 변경도 기존 기능 CI 대상이며 trigger/step 순서는 그대로다.
다음 한 작업은 최종 exact CI·원2 재검토와 새 USER node 이미지 QA다.
old r1 앱 소스 QA는 새 image profile 결과가 아니며 build/apply는 실행하지 않았다.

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

## 2026-11-13 — 저배율 대표 위치 조회 개선

- 예보 차트·상세정보 개선은 #228/main179e4a9로 머지됐다. 새 대표 위치 참조 테이블0040과 `/v1/weather/regions`를 추가하고 초기 무필터 저배율 지도에 연결했다.
- 별도 PG18 WSL/Docker 각각38PASS, 최종 프런트 WSL/Docker 각각333PASS·타입·lint 통과다. James의 초기/필터 선택 P1·오류 fallback P2를 수정하고 재확인했다. Popper는 확정 지적 없음이다. 기존 경고와 초기 실패는 보존하며 운영 DB·빌드·배포 변경0이다.
- 다음 작업: 대표 조회 PR을 머지한 뒤 반경 경계 누락과 Geo 경계를 진행한다. Transport 유가·공항/항공편/고속도로는 별도 병행 중이다. [범위·계약·미완](reports/2026-11-13-region-location-read-model.md).

## 2026-11-13 — 예보 차트·지도 상세 코드 개선

- 공식 EvilCharts ECharts 시간별 선 그래프, 측정 지점 정보 링크, 상단 조작 버튼, 측정자료 순서와 표시 이름 축약을 구현했다.
- 지도 모드의 전체 위치 목록 DOM을 제거하고 재조회/페이지 이탈 시 이전 카탈로그 요청을 취소한다. 원래 지도 인스턴스와 자료 의미는 유지한다.
- #227의 최신 빌드 도구 계약을 병합했다. 테스트는 최신 사용자 지시로 수행하고 빌드·배포는 별도 담당 범위다. 최종 테스트·리뷰·머지 결과는 [정산 문서](reports/2026-11-13-weather-chart-and-map-detail.md)에 남긴다.
- 최종 제품fe4fb7c는 WSL/Docker 전체 각각329PASS·타입 검사·lint 경고0이며 두 독립 리뷰의 P2도 수정 확인됐다. production 빌드·실화면·배포는 별도 미수용이다.
- 다음 작업: 이번 소스 PR을 머지한 뒤 지역 대표 읽기 모델·경계·반경 조회를 진행한다. 나머지21개 요구는 계속 미완이다.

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

2026-11-08 Weather 추가 공격적 조회 개선: 검증 완료 페이지의 최대60초 요청 기반 재사용·metadata 구성 밖으로 파일 guard 이동·짧은 snapshot pin commit·512개 FK 문장을 구현했다. WSL/Docker PG18의 기존86개 통과를 보존한다. 주기적 전체 재구성은 R4 실제46초503/만료 뒤33초 대기로 폐기했다. 최초·만료 뒤의 지연 한계와 원 실패를 보존하며 최종 QA/새 이미지 수용을 이어간다. [원장](reports/2026-11-08-aggressive-export-read.md).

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

## 2026-11-07 — reader guard 범위 축소 PR

- 공유 guard는 파일 읽기만, writer는 짧은 재시도. 배포 뒤 artifact_write_failed·guard 보유 분포를 다시 잰다.

## 2026-11-07 — 신선도 창 PR·backfill 완료

- meta·stale은 24시간 안 승인만(값은 만료까지). backfill 10-25~11-01 완료(요약 행 약 63,500건).

## 2026-11-07 — PR206 최신 API·수집기 이미지 배포 완료

제품87a0b50에 PR206 일간 요약 복구 기능을 통합해 API·수집기를 반영했다. 웹·DB0037·사용자 설정과 다른 서비스를 유지했고 원27개 상태 복원·Manager healthy·부모 실제 종료·API200/304·PC/모바일을 확인했다. 실제 backfill·백업/복원은 실행하지 않았다. [배포 원문과 검증 범위](reports/2026-11-07-weather-pr206-release.md).

## 2026-11-07 — 일간 요약 backfill PR·freshness 원인

- 10-25~11-01 W5 공백을 KMA 실황 원천 응답으로 다시 채우는 일회성 backfill(성공 run만, head 불변).
- current·daily stale은 산림청 산악기상 3곳이 응답에서 빠져 SDK 만료(72시간)까지 남은 것 — 제안은 PR 본문.

## 2026-11-06 — PR205 API·수집기 배포와 실제 동작 확인 완료

제품ba66543의 API4e59e13·CS7cabfec을 반영하고 실제 reader guard5초·API200/304·PC/모바일 상세/시간별/지도를 확인했다. 웹508a438·DB0037·사용자 설정은 보존했다. 원27상태 복원·Manager healthy·배포 부모 최초 Invocation done/종료까지 정산했다. [실제 이미지와 수용 범위](reports/2026-11-06-weather-reader205-release.md).

## 2026-11-05 — 배포 뒤 재측정·reader guard 5초 PR

- guard 503 15.8/h→6.3/h, statement 1.1/h 그대로, 부재 0. selection SQL 8.4→1.3초. meta 10-26 해소.
- 이 PR: reader guard 대기 5초(설정, 0.5~10)와 배타 보유자별 보유 시간 계측. 다음: 배포 뒤 보유자별 분포로 남은 원인 확정.

## 2026-11-05 — 최신 Weather 세 역할 배포·실제 화면 확인 완료

main240f342(PR200~203)과 기존 상세 UI/성능 기능을 합친 제품9acc409를 웹508a438·API99bdacb·CS1731ff3에 반영했다. 같은 DB0037·원26상태 복원·새 특보 일정·Manager healthy·배포 최초 Invocation 실제 done/종료를 확인했다. PC/모바일 상세·시간별·지도와 실제 HTTP를 확인했고 최초 조건부503은 보존했다. [실제 이미지·검증 범위·원 실패](reports/2026-11-05-latest-weather-release.md).

## 2026-11-03 — 읽기 개선 API·DB·HTTP 수용 완료

제품539d6의 새 API4c349d·schema0036·원 설정/다른 역할/일정 보존·Manager healthy·부모 실제0/종료를 확인했다. 자기 invalid index는 정확 신원을 검산한 일반 REINDEX 한 개로 복구했고37행의 메타데이터 지문이 같다. 실제500행200·조건부304를 확인했으며 최초일시GuardTimeout503도 보존했다. [수용 범위와 한계](reports/2026-11-03-weather-read-performance.md)를 따른다.

다음 한 작업은 시험 전용a712 후속 CI 정산이다. 제품539d6 이미지를 문서·시험 변경으로 재빌드하지 않는다. 별도 Transport 이식·운영은 해당 저장소에서 진행 중이다.

## 2026-11-03 — PR199 CI 시험 전용 후속

원 CI41543400028은 0035 전용 시험의 head/기대 revision 불일치 1건으로 실패했다.
시험 target만 0035로 한정했으며 제품539d6·0036 writer와 분리한 변경이다.
Python3.12/PG16·WSL Python3.13/PG16·Docker의 관련 3개씩과 ruff를 통과했다.
다음 한 작업은 Root가 이 시험 전용 커밋을 PR199에 push하고 새 CI 결과를 확인하는 것이다.
[실패 원문과 검증 범위](reports/2026-11-03-weather-read-performance.md#pr199-ci의-0035-전용-시험-후속).

## 2026-11-03 — Weather 읽기 반복 비용 구현·로컬 검증 완료

`codex/weather-read-performance-20261103`에서 W1 snapshot 종류의 stored generated projection,
304 직렬화 생략/200 직접 JSON, 예보 metric 단일 순회를 구현했다. 격리 PG18의 W1 반복 조회는
77.2→6.2ms이며 운영 수치는 아니다. Docker 기존67·최종추가16, WSL 추가16·공개마커23과
Alembic/daily14, ruff를 통과했다. [측정·보존 의미·적용 순서](reports/2026-11-03-weather-read-performance.md).
다음 한 작업은 Root가 정상 배포 경로에서 0036을 API 교체 전에 적용하고 실제 요청을 관측하는 것이다.
운영·push·PR·배포는 이번 구현 작업에서 실행하지 않았다.

## 2026-11-03 — PR198 새 API 이미지 운영 반영 완료

제품 `643bb34e094f474486ef872a7e6fdbe5c9dfbcaa`의 API 새 이미지`b4da586588b4`를 포트12201에 반영했다. 일시 경합503/Retry-After 분류14사례, 실제 health/status200·15항목, Manager healthy와 배포 부모 실제0/정상 종료를 확인했다. 웹·수집기·일정·다른 서비스·환경은 보존했고 백업·복원은 사용자 지시로 생략했다. [실제 이미지·원 실패·검증 범위](reports/2026-11-03-pr198-api-release.md).

## 2026-11-03 — 승격 배타 guard 축소 PR

- 12시간 503: guard 190·statement 13·부재 2. 승격의 배타 guard를 최종 CAS로 줄인다(파일 검증은 guard 밖).
  다음 이미지 배포 뒤 같은 집계를 다시 잰다(reader guard 대기 상향은 그 뒤 판단).

## 2026-11-03 — 승인 만료 PR·#198 배포 실측

- 응답에서 빠진 지점의 오래된 승인(10-26)이 current·daily meta를 끌어내렸다. 만료(max(24h, 2×신선도 상한))를
  넘은 위치별 승인은 값·meta·미확인에서 뺀다. 원천 전체 만료는 그 원천 없이 200 stale.
- #198은 odroid API 643bb34e(21:42Z)에 있다. 503은 전부 재시도 code+Retry-After다. 다음: scope_owners join·
  run_id 조회 비용 축소 PR, t1103a 회전 뒤 short job 2회차에서 300초 초과 요청 감시.

## 2026-11-03 — export 읽기 경합 503 구분(PR)

- 읽기 경합(statement/lock timeout·guard 대기·연결)은 503 `EXPORT_TEMPORARILY_UNAVAILABLE` +
  `Retry-After: 5`, 완결 export 부재는 계속 `EXPORT_NOT_READY`다. 승인 inventory 조회는 attempts·plans
  join을 뺐다(odroid current 29k→1k buffer). API 배포는 #193 머지·소유자 OK 뒤 #196과 함께다.
- Map은 같은 페이지만 `Retry-After`를 지켜 다시 묻는다(Map PR, 다음 회전).

## 2026-11-02 — #194 CS 배포 완료(odroid)

## 2026-11-02 전체 PR 새 이미지 반영 완료

제품 소스 `ccaed85630efba4df3220e2797b152d05e100ac4`의 새 이미지를 운영에 반영했다. 웹부터 교체한 뒤 수집 자연 종료·migration·API/수집 서버 교체·원 일정 복원·Manager metadata 정산을 마쳤다. Firefox PC/모바일 실제 결과와 범위는 [통합 배포 기록](reports/2026-11-02-all-pr-images-release.md)에 정리했다. 백업·복원과 추가 독립 리뷰는 사용자 지시로 생략했다.


- `9e70cc8e`의 Dagster 코드서버만 ARM64로 빌드해(`kor-travel-weather-dagster:rel-9e70cc8ed3f1`, id `739b1b77`)
  09:27Z에 교체했다. API·웹·스키마(0035)는 그대로다. 단기예보 run `b08abd91`(05:43 시작, 3시간+)은
  tag 상한을 14400으로 늘려 끝까지 보호한 뒤 교체했다. 나머지 진행 run은 SAFE 취소 후 새 job으로 다시
  띄웠다. `/opt/dagster/state`를 백업·복원했고, `ktdctl service-release adopt weather --replace-current`로
  current를 `weather-adopt-20261102T092901Z-…`(verify healthy)로 등록했다.
- 분리 schedule 6개 RUNNING, 옛 3개 정지. 교체 직후 publisher tick은 fresh 27~50·published 36~58이다
  (교체 전 tick당 약 15건, fresh는 매번 statement_timeout).
- 첫 시도는 Manager 전역 잠금 G를 10분 기다리다 그만뒀다(다른 배포 `vworld-server-deploy-*`가 08:34~09:26 보유).
  두 번째 시도는 G를 기다려 교체했다. G는 강제로 풀지 않았다.
- 다음: current 승격 지연(분리 current job 소요 수준인지)과 시간당 승격량을 실측한다(W-EXP-SPLIT-01 수용).
  Map 쪽 단기·외부 예보 적재는 Map #1435·Manager #576과 n150 timeout 300 회전 뒤다.

## 2026-11-02 — export 재개·W-EXP-SPLIT-01·publisher 처리량

- 소유자가 export를 재개했다. publisher sensor RUNNING, 일시중지 backlog 198천 건 퇴역, catch-up
  승격 진행. 이 PR(current/forecast 분리·fresh run 묶음·퇴역 주기·kma_short 10800초)은 CS만
  새 이미지로 배포한다(API·웹은 현행 유지). 배포 뒤 확인: 분리 schedule 6개 RUNNING·옛
  `three_hourly_{open_meteo,openweathermap,weatherapi}_weather` 정지(옛 job의 대기 run 취소), publisher tick의
  `fresh=`>0와 `retire` 5분 주기, current 승격 지연이 current job 시간 수준인지.
- 남은 용량 과제: 승격 1건이 포화된 odroid에서 약 0.7~1초(배타 guard 직렬)라 tick 예산
  (분당 30초)으로는 시간당 생성 약 2천 건에 근접한다. 장기 해법은 승격 비용 자체다(W-MAP-06).

## 2026-10-31 — 특보가 없으면 설명·칸 숨김 운영 확인

웹만 `b8962e9`/이미지dc3fb615/CIDaf62ee8e로 반영했다. API·수집기·기존 서비스·설정은 유지했다.
실제 Firefox1440/375에서 지도 배너0·서울 상세 설명0·특보 패널0·현재 날씨 표시를 확인했다.
운영 unit 실제0·Manager healthy·제품 CI 성공·소유 브라우저9PID 잔여0이다.
[실제 이미지·화면·수용 범위](reports/2026-10-31-alert-weather-separation.md#빈-특보-영역-제거의-실제-운영-결과).
다음 한 작업: 기존 W-ALERT-ZONE-01의 공식 구역 자료 연결. 화면에 미확인 설명을 다시 추가하지 않는다.

## 2026-10-31 — 뇌우 오표시·특보 위치 적용 방지 운영 반영

API·웹 제품 `c712956`을 반영하고 실제 Firefox1440/375에서 맑음/정보 없음 구분,
서울의 적용 지역 미확인 안내·ALERT 미적용·고배율 클러스터를 확인했다.
Manager verify healthy·기존 수집기/서비스 유지·제품/시험 CI 성공이다.
원 배포의 웹 시작 확인 실패1과 검사 도구 실패는 보존했다. [실제 이미지·전후 캡처·한계](reports/2026-10-31-alert-weather-separation.md).

다음 한 작업: **W-ALERT-ZONE-01**의 공식 특보구역 자료 연결. 구역 없는 목록을 실제 지역 특보로 확대하지 않는다.
행정구역 별칭과 기존 미제공 지표 과제는 유지한다. 백업·복원은 사용자 지시로 생략했다.

## 2026-10-31 — 상세·지역 대표값 운영 반영과 실제 화면 확인

API·웹 `e8733c5e`를 운영 반영하고 수집기·기존 수집 실행·DB·환경 설정은 유지했다.
정본 Manager 등록·검증과 실제 Firefox1440/375의 현재/내일·작은 부가 정보·시간별 그래프·대표값/클러스터 전환을 확인했다.
[실제 이미지·캡처·실패 보존·한계](reports/2026-10-31-details-regional-live.md).
백업·복원은 사용자 지시로 생략했다. 이전 고정 예시 화면과 실제 운영 캡처는 구분한다.

다음 한 작업: `경기`/`경기도` 등 행정구역 별칭이 별도 대표 그룹으로 나뉘는 경우를 정규화한다.
현재 자료에 없는 하늘 상태·미세먼지·일 최저/최고를 예시 수치로 대체하지 않는다.

## 2026-10-31 — 현재·내일 날씨와 마지막 시간별 그래프

위치 상세에 현재/내일 요약, 미세먼지 등 지표, 마지막 시간별 기온 그래프·강수/습도/바람을 배치했다.
한국 날짜 경계와 미제공·0도·결측 공백을 검사했다. 고정 예시 데이터의 수정 전후 Firefox750/375 캡처를 보존했다.
WSL/Docker 회귀30개, 타입·UI lint·Next 빌드, 별도 PG16 관련 API9개·Ruff 통과.
기존 지역 DTO 변경의 CI 예상값과 OpenAPI 누락도 보완했다. [범위·전후 비교](architecture/regional-weather-details.md).
운영 배포나 실측 자료 전체 수용은 아니다.

다음 한 작업: PR #193의 최신 CI 결과를 확인하고 기존 지역 대표값과 상세 UI를 함께 검토한다.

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

## 2026-10-28 — a707 운영 cold 실패 후 특보 후보 제한 후속

- 현재 API·웹은 a707 배포(actual0)다. CS e393·daemon·원 export 값·publisher 중지를 유지한다.
  첫 cold60×3은 모두200이나26.817/25.539/25.316초로25초 목표 FAIL이다.
  후속 warm 진단의 화면·타일·단위·키보드29항목 PASS를 cold 성공으로 바꾸지 않는다.
- 새 특보 후보 제한은 최근 적격 행이 충분할 때 이길 수 없는 옛 행의 fact 검산만 줄인다.
  SQL LIMIT과 Python 문자열 동률을 맞추고 full payload·reducer·복합키 의미를 유지한다.
  소유 PG18 관련 WSL150/Docker150 PASS·actual0·wait0이며 새 변경은 미배포다.
- 다음 한 작업: 통합 관련 시험·정확 CI·독립 리뷰와 전체 게이트를 회수한 뒤
  조율된 배포·최초 cold 수용을 진행한다. 아래 API210/web5098 기록은 당시 이력이다.
  [근거·실패 원문·검증 범위](reports/2026-10-28-marker-alert-prefix.md).

## 2026-10-28 — 운영 API210·웹5098 공개 기본UI21 수용

- fresh f192 capability와 두 소스 리뷰 뒤 실제21개가20.241초에 통과했다. 목록1450/tile20/API4·오류0·탐색abort6별도, 로그인/로그아웃·쿠키/보호화면과 소유 C7 정리·7runtime 전후동일을 수용했다.
- 첫125 실패는 driver/21case 미실행으로 보존하며 제품실패로 확정하지 않는다. 옛UI39와현재이미지 동일성은 주장하지 않는다.
- 공유plane2는여전히unhealthy였고 mounted dagster.yaml 지문 불일치 진단만했다. 기본21PASS는마커성능·추가상호작용/모바일·전체plane건강·retention완료가 아니다. export desired STOPPED와제품/운영설정을 유지한다.
- 문서base는main d9d0(PR187 포함)이지만 수용은 API210/CS e393/web5098만이다. [실제 수용·원실패·남은범위](reports/2026-10-28-retention-catalog-and-current-source.md#후속-공개-기본-ui21-수용). 아래기록은당시이력으로보존한다.

## 2026-10-28 — API210 교체 완료·실제 마커 실패 후 요청 예산 후속

- 현재 운영은 R4 API210/image1b3d(actual0,2026-10-27 19:49:40UTC), CS e393/web5098이다.
  새 cold60×3은19701ms200/30020ms504/21016ms200으로 **FAIL**이며 모바일/overlay는 미실행,
  로그아웃 뒤 쿠키 잔여0이다. 아래 API e393/미배포 표현은 당시 이력으로 보존한다.
- 후속7파일은 browser 동시2·같은범위 in-flight 공유·실패수동retry·상세열림시조회와 특보 고정
  predicate literal 보완이다. Backend 집중56/56, frontend265/265·WSL build actual0이지만
  제품이 같은1d2 WSL전체1518 PASS와 시험 한 파일만 보완한a707 Docker전체1517 PASS/1 SKIP를 확인했다.
  PR187의 정확 CI·리뷰 정본과 최종 배포·운영 성능/UI 수용은 따로 판단한다.
- API의 `service_exports_enabled=True` 원 관측은 유지하며 publisher STOP/Map·PinVi 소비 flag OFF와 구분한다.
  export 목표중지는 그대로다. 새 Dagster 이미지 승인은 있으나
  e393→5098의 Dagster 제품 입력이 같고 기존 개선이 운영 중이므로 중복 CS 교체는 하지 않는다.
- 전체 QA 원본27실패는 실행기의 spawn 진입/PYCACHE 환경 문제였고 같은27건 재검증을 통과했다.
  첫 Docker1515 PASS/2 FAIL/1 SKIP는06:01 KST의 미공개 중기회차 fixture 오류였으며 SDK 공개지연을
  반영한 시험만 보완했다. 원문은 보존하고 나머지644파일 동일성·고정06:01/18:01 회귀를 구분한다.
- 다음 한 작업: PR187 코드 머지 대상을 고정한 뒤 API+web 후보의 별도 배포·실제25초/모바일/overlay를
  수용한다.21:33 UTC 정산 시점 R6는 준비 상태이고 실제 입력은False/None·새 배포0이다.
  소유 QA의 모든 실행·DB가 끝났고 PG는 정상 exit0으로 종료·삭제했다. Transport G/R과 직렬 조율한다.
  [범위·증거·한계](reports/2026-10-28-marker-request-budget.md).

## 2026-10-28 — retention 카탈로그 실측·현재 API 소스 정합

- API는 외부 전환된main210이며 release/파일지문을 확인했다. old source guard의 DB진입 전 실패를 보존했고 current에 결박한 bounded RO1회만 정산한다. 이번 문서의 새 운영 변경은0이다.
- retention parent+16leaf coverage·valid/ready/live와 current value_id PK를 확인했다. 누락index 가설 근거는 없고 current11index/INCLUDE4가 현재 관측이다. NOT VALID FK17과 통계live899만/dead120만을 orphan·병목·정확행수로 단정하지 않는다.
- 자연7 SUCCESS/1 STARTED·8 materialization 21만facts 진척도 모두remaining/budget_exhausted다. 과거6h 정리는 미완이고 위치지연상한·통계reset 경위 미상·CPU/IO 미측정 한계를 유지한다.
- export publisher desired STOPPED를 유지한다. 과거APIe393/web5098 UI21은 당시수용이며 현재210 UI재검증이 아니다. [관측·원실패·남은수용](reports/2026-10-28-retention-catalog-and-current-source.md). 아래 기록은 각 작성시점 이력이다.

## 2026-10-28 — 특보 계획 통계 차이 보강

- 1bafa의 첫 CI 실패를 보존하고,23시 변조와 SQL fake는 시험만 보완했다. 통계가 있는 EXISTS 전역 hash는
  ownPG에서 재현하고 OFFSET0으로 상관 계획을 보존한다. 관측/예보/특보 의미와 예산·DTO·writer는 그대로다.
- 관련 WSL119PASS 뒤 최종source Docker/CI/독립 두 리뷰를 진행한다. 새whole·운영요청/배포0이며
  이전actual504/쿠키미계측/25초목표미수용은 남는다. [증거·근거](reports/2026-10-28-marker-alert-validity-query.md).

## 2026-10-28 — 지도 특보 반복 검산 최소화 후보

- 실제6종류 경로의 특보 유효기간 검산을 후보 EXISTS로 합치고 같은 요청 위치 ANY로 범위를 고정했다.
  후보/정렬/top26/reducer·512 cursor·복합 fact 키를 유지한다. 운영 변경0/25초 목표 미검증이다.
- 원6312 RED의 SELECT14/옛 검산8과 요청 밖80행 검산 반례를 보존했다.
  다음은 최종 집중·정확 CI·독립 두 리뷰다. [범위와 증거](reports/2026-10-28-marker-alert-validity-query.md).
  아래 PR184 whole 미실행 표현은 당시 이력이며 원72 두 전체는 actual0으로 종료했다.

## 2026-10-27 — TCP 회귀의 준비 실패 정리 보완

- 현재: 정확72 CI1505 PASS/frontend 성공. 독립 리뷰의 TCP 시험 준비 실패 P2를
  별도72 기반 작업 트리에서 보완해 mock5·정상 TCP 포함6 집중을 통과했다.
- 다음 한 작업: 원72 전체 WSL/Docker의 실제 종료를 회수하고 제품 app/deps/fixture
  동일 증명과 새 cleanup HEAD의 집중·CI·증분 리뷰를 합쳐 판단한다. 원전체 환경은
  고정했고 운영/수집 변경0, 운영25초 목표는 미검증이다.
  [정산](reports/2026-10-27-marker-disconnect-admission.md).

## 2026-10-27 — 지도 취소 PR의 CI fixture 적재 보완

- 현재:962 CI1504 PASS/1 FAIL은 조회 전 projection9,600행의 FK 검사30초 초과였다.
  동일57,600행·FK·assert·제한을 유지하고1지점/960행씩 적재하도록 최소 보완했다.
  로컬 원본/보완 모두 통과했으므로 CI 원인의 완전 재현·운영 속도 개선은 미입증이다.
- 다음 한 작업: 새 정확 HEAD의 CI, 전체 WSL/Docker, 독립 두 리뷰 순으로 검증한다.
  전용 disk-backed2GiB/1CPU·PG100과 별도 두 DB 준비까지 완료, whole 미실행이다.
  [정산](reports/2026-10-27-marker-disconnect-admission.md). 운영/provider/export 변경0.

## 2026-10-27 — 실제 지도6종류·취소 대기 경로 정정

- 기본 지도는6종류를 명시한다. PR180의무필터 경로와 실제 UI 경로를 혼동한 분석을
  정정했다. 기존 EXPLAIN·1443/1442검증은 무필터 범위로 보존한다.
- 실제 ASGI disconnect가 BaseHTTP middleware를 지나200/DB조회로 진행하는 RED를
  재현했다. 순수 ASGI로바꾼 admission7회귀는 PASS이며, 이미 실행 중인 DB thread
  취소·운영25초 목표는 미검증이다. repository/index/DTO/병렬도/timeout 변경0이다.
- 다음은 전체WSL·Docker·정확CI·독립2리뷰 후 새운영 수용을 별도 조율한다.
  [재현·정정·경계](reports/2026-10-27-marker-disconnect-admission.md).

## 2026-10-27 — Codex PR 리뷰 정리 PR(W01~W15) 승인 대기

- 현재: 2026-10-17 이후 Codex PR 리뷰의 개선 15건을 브랜치 `review/codex-10d-weather` 한 PR로
  올렸다. 소유자 승인 전 머지·배포하지 않는다. 내용·시험·보류 이유는 PR 본문과
  [journal](journal.md) 같은 날짜 절이 정본이다. 소유자가 export 목표를 일시중지했으므로(같은 날짜
  소유자 결정) 이 PR의 export 가용성 수정은 재개 때 효과가 난다.
- 가장 급한 보류: 운영 `KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS`. 저장소·Manager 기본값의
  tomorrow_io·weatherbit·weatherstack·accuweather는 export 경로가 없어 `/current`·
  `/forecasts?style=external`·`/daily-summaries`가 설계상 503이다. env 명시와 '실제 구성된
  provider' 판정 중 소유자 결정이 필요하다(odroid 미확인).
- 머지 순서: #174·#175·#176(publisher 처리량, 리뷰 W08 포함)·#177(ui dev.9) 머지 뒤 main으로
  rebase했다. #176의 `refresh_publisher_daily`에서 snapshot handle 정리는 일별 정리 뒤 남은 tick
  상한 안에서만 돈다. 배포 시 0035 데이터 보정이 포함된다(하루씩 commit, 되돌리기 no-op;
  publisher sensor 정지 중 migrate 또는 이미지 교체 뒤 migrate). W11(marker 취소 middleware)은
  #184(머지 `9521d16`)로 넘겼다. W02로 W5 fallback 기준 snapshot이 배포 때 초기화된다.

## 2026-10-27 — 현재 Dagster 재배포 불필요 확인·export 취소

- 실제 API/collector는e393(PR176), web은main5098(PR177)이다. e393→5098의Python/Dagster/build/migration 입력은 같아 #174 CommonAA·retention 개선이 이미 운영 중임을 확인했고 중복 build/교체하지 않았다.
- API/CS CommonAA19 source와Weather핵심6hash, actualschema0034/정본API12201 health/version200, 자연schedule retention SUCCESS156.153초를 새 RO로 확인했다. 7runtime·daemon·NVMe 원상태를 보존했으며 CPU/RSS 효과는 미측정이다.
- 사용자 취소에 따라 `weather_export_publisher` sensor1만 STOPPED로 변경·readback했다. 이미 시작된tick111545는 자연SKIPPED로 끝났다. 다른47-native 집합의 나머지 상태/flags/API/data는 변경0이다. 앞으로 이 sensor는 original-RUNNING 복원 예외인 **desired STOPPED**다.
- 현재source 공개UI21은 두 source 리뷰·단독browser슬롯 뒤21/21 PASS18.705초로 수용했다(목록1450/tile20/API2005, 로그아웃·쿠키삭제·로그인복귀/C7없음·7runtime불변). ERR_ABORTED11은 별도다.
- 다음 자연retention도SUCCESS154.611초·resumed true/facts41000을 확인했다. 뒤 materialization의 약4.65일/stall1은 **삭제 위치 기반 lag 상한 지표이며 실제 oldest age가 아니다**. 정시 valid_at bucket 안에서는 진척 중에도 상한이 오를 수 있어 두 표본으로 정체를 확정하지 않는다. 남은행이 있어 과거6h 물리 정리 완료는 미수용이다. [현재 source·취소·UI와 한계](reports/2026-10-27-current-dagster-and-export-cancellation.md). 아래는 각 작성 시점의 이력이며 예전 미배포/새publisher재개 표현을 현재desired state로 읽지 않는다.

## 2026-10-27 — 소유자 결정 기록(export 일시중지·current 분리·GC 전환)

- 현재: export 목표는 소유자 지시로 **일시중지**다. Map `weather_state_*`(locations 제외)·PinVi weather
  flag는 꺼 둔 채로 두고 KHOA 해수욕장 좌표 수정도 보류한다. [결정](decisions.md).
- 다음 한 작업: 2026-11-03 무렵 W-EXP-GC-01 — `ktw_export_artifact_gc_reclaimable_bytes`와 publisher
  `stages=…gc:` 시간을 보고 GC를 `delete`로 바꿀지 정한다. W-EXP-SPLIT-01(current/forecast job 분리)은
  export 재개 때 한다. odroid `weather-current` 표지 [제안](reports/2026-10-27-odroid-weather-current-release-pointer.md)은
  Codex 합의를 기다린다. 마커 지연 등 아래 기존 항목은 그대로다.

## 2026-10-27 — 공용 UI dev.9 채택 PR

- 현재: `@kor-travel/ui` `0.1.0-dev.8` → `0.1.0-dev.9`(Common `aa232ad`, 로그인 hydration 준비 경계) vendoring을
  별도 PR로 진행한다. 산출물 SHA256 `b738d882…b403`, 앱 코드 변경 없음. CI·독립 리뷰·머지 상태는 PR이 정본이다.
- 다음 한 작업: 머지·배포 뒤 공개 UI 로그인(SSR 직후 비활성 → hydration 뒤 활성, 정상 로그인/오류/재시도)과
  브라우저 저장 계정 자동완성 동작을 확인한다.

## 2026-10-27 — Common aa232ad·단기예보 정리 수정 PR #174

## 2026-10-27 — Weather173 운영 교체 완료·마커 지연 후속 진행

- 배포 merge a9f54의 세 이미지/0034를06:35UTC에 반영했다. 원래21 RUNNING/2 STOPPED·공용 daemon·타 서비스 보존,
  기존 네 인덱스 OID 보존·자연 publisher와 새 정기 current 수집 재개를 확인했다.
- 이 정산 기준 소스 main은1766889다. PR #174/#175는 머지됐지만 이번 운영 a9 이미지에는
  포함되지 않았다. 단기예보 정리 수정·export 후속의 배포/운영 수용은 별도로 남는다.
- 실제 Chromium PC1440/375의 지도 면적·상세 오버레이·실제 가평14.4 값/시각은 통과했다.
  **마커 latency는 미완**이다. 후속60×3의19.506/29.884/28.324초 중 두 개가25초 상한을 넘었다.
  초기70초 수용기 실패·명시 ERR_ABORTED6개를 원본 보존하며 빠른 응답 성공으로 대체하지 않는다.
- [배포·긴 중지 구간·UI 실패와 후속](reports/2026-10-27-weather173-deployment-and-latency.md).
  다음 한 작업은 저장된 실제60IDs/시각과 query/predicate/index/조인/정렬의 병목을 좁히는 것이다.
  취소 safepoint·기존 인덱스 baseline rollback·pause 전 장기 run 대기는 별도 운영 P1이다.

아래 절은 각 작성 시점의 이력이다. 운영 버전·실제 수용의 정본은 위 최신 정산이며,
아래의95020/미교체/머지 전 진행 표현을 현재 운영 상태로 해석하지 않는다.

## 2026-10-27 — Common aa232ad·단기예보 정리 수정 PR #174 (당시 기록)

- 당시 상태: [PR #174](https://github.com/digitie/kor-travel-weather/pull/174)는 Python만 다룬다. Common
  `aa232ad` 고정과 `weather_short_forecast_retention_job` 상시 실패 수정(검사한 위치 이어 읽기·ctid 삭제·
  실행당 예산 설정 기본150초·진척0 또는 뒤처진 채 7회(약70분) 연속 줄지 않을 때만 Failure)이다. n150 CI-parity 게이트와
  GitHub CI·독립 리뷰 결과는 PR이 정본이다.
- 당시 다음 한 작업: 머지·배포 뒤 job 첫 run SUCCESS(`resumed=false`→다음 run `true`)와 `backlog_lag_seconds`
  감소를 확인한다([확인 방법](architecture/shortterm-retention.md#배포-후-확인)). 이어서 `@kor-travel/ui` dev.9를 별도
  PR로 vendoring한다(로그인 hydration 준비 전 입력·제출 비활성).

## 2026-10-27 — 지도 마커 실제 값 수용 보강 중 (173 배포 전 이력)

- 현재: 운영95020의 지도 면적·상세 통과와 별도로60ID 지연/504·미확인 구름을 재현했다.
  별도 후보는0034 인덱스4개·제공처 대표 병합·특보512키 스트리밍·실패 재조회를 포함한다.
- 집중PG15/계약27·migration보호31·frontend259/type/lint/build·Ruff 통과. 후속 정확SHA 전체CI·독립2인 리뷰,
  수집/queued/실worker 자연 종료 후 공식 배포와 실제 마커 값 수용이 다음 작업이다.
- 새 이미지 교체 완료가 아니다. daemon/PG/타 프로젝트 유지와 배포직전 instigator 개별
  상태를 보존한다. [실측·남은 수용·되돌리기](reports/2026-10-27-marker-batch-and-unknown.md).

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

## 2026-10-26 — metrics key 검증 메모 PR #171 진행 중

- [PR #171](https://github.com/digitie/kor-travel-weather/pull/171)은 scrape 안의 정상 raw key만4096개/262144문자로 메모한다. 상한 초과는 원 검증 fallback이며 cross-scrape cache·inode/mtime 신뢰는 없다.
- 구현86f4의 새10회귀·Ruff 및 frontend CI PASS. 정확한 Python/최종 head CI와 두 독립 리뷰가 남아 있다. 구 로컬 venv의 Common/KMA import 실패와 PG autouse 연결거부는 제품 실패로 세지 않았다.
- 합성 파일979개/32key의 endpoint CPU·whole bytes 동등성만 비교했으며 운영 ARM·전체 수집·RSS 개선을 주장하지 않는다. [설계와 증거](design/2026-10-26-metrics-scrape-key-validation.md).
- 현재 main merge·운영 적용·서비스/수집 설정 변경은 하지 않았다. 기존 원본 dirty4개와 아래 이력은 보존한다.

## 2026-10-25 — 공용 지도 작업면 높이·접기·확장 로컬 수용

- 현재 상태: `/weather` 전용 bounded shell과 Common dev.8 작업면·필터·상세 슬롯을 연결했다.
  고정 `70dvh`/최소 높이·이중 목록 스크롤을 제거하고 모바일 지도 시작과 남은 높이를 실측했다.
  [변경·후보 증거·미완](reports/2026-10-25-weather-map-workspace.md).
- 독립 리뷰의 타일 회복 후 경고 잔류와 출처503 목록 첫행 가림을 실제 앱·양 브라우저로 재현·수정했다.
  실제 성공·현재 표시 범위를 함께 확인해 지도 오류만 해제하고 목록 경고는 정상 flow에 둔다.
- 최종 로컬 검증: Common `a74ac80`/pack `71d9f6…`에서 타입/lint(기존 경고1)·Vitest253·package build·
  두 브라우저 전체 UI34개와 타일 주입10개 PASS다. 기존32개에 출처503 목록 회귀2개를 추가했다.
  모바일 기본 stage 시작233px, PC 아래 여백24px, 글자200% 확장 stage285px·상세 body122px를 확인했다.
  zoom44px 비겹침·원복·중첩 Escape·카메라/양방향 초점·출처 portal의 외부 focus를 보존했다.
- 다음 한 작업: [PR #170](https://github.com/digitie/kor-travel-weather/pull/170)의 후속 source Docker·CI·독립 두 리뷰를 정산한다.
  이전 `3554f7c`의 CI40176053743·Docker253/type·별도 실제 API/타일 PASS를 새 source 통과로 대체하지 않는다.
  API/수집/DB·운영 타일/배포 수용과 W-UX-02/03의 날씨 정보 기능은 별도다.

## 2026-10-25 — 첫 작은 UI 묶음

- 현재 상태: Weather navy/dark 공용 토큰 연결, 지도 제목·상세 메타 `i`, `/weather` 전용 compact 헤더를 구현하고
  PR #169를 main `931502e8`로 머지했다.
  수집 시각 없음·오래됨·특보·오류는 바로 보인다. coarse 포인터의 `i`는 44px이다.
- 로컬 검증: WSL 타입/lint(기존 경고1)·Vitest253개·Chromium/Firefox PC/모바일 UI8개 PASS.
  [범위·증거·미완](reports/2026-10-25-weather-ui-compact.md). 최종 CI·독립 리뷰·머지 상태는 [PR #169](https://github.com/digitie/kor-travel-weather/pull/169)가 정본이다.
- 후속 작업: C-MAP-01 공용 외곽·실제 가용 높이를 Map 회귀와 함께 구현하고 양 소비자가 채택한다.
  이 묶음 당시 모바일 지도 시작 약427~441px는 목표240px 이내를 충족하지 않았다. 후속 실측은 위 최신 절을 따른다.
  실제 운영 타일·기상 자료·배포는 fixture 검증과 별도다.

## 2026-10-25 — 앱·웹 조사와 지도 후속 설계 문서

- 현재 상태: [웹·Android/iOS 조사](research/2026-10-25-weather-ux.md)와
  [후속 설계](design/2026-10-25-weather-map-improvements.md)를 작성했다. 기존 admin 흐름을 유지하고 필요한 API만 보완한다.
  source에 이미 있는 overlay·종류·현재/미래 분리는 보존하며 부모/높이·공용 토큰·정보 우선순위를 개선 대상으로 삼았다.
- 문서 검토 상태: 두 차례 정합 점검과 독립 Popper 1명의 P2 수정 재검토 PASS를 마쳤다.
  [검토 기록](reports/2026-10-25-weather-design-review.md). 최종 머지 상태는
  [Weather #168](https://github.com/digitie/kor-travel-weather/pull/168)·[Transport #130](https://github.com/digitie/kor-travel-transport/pull/130)이 정본이다.
- 다음 구현의 선행 작업: C-MAP-01과 함께 실제 배포 버전·부모/높이·프로젝트 토큰을 대조한다.
  기능 코드·DB·운영·빌드·배포는 이번 문서 작업에서 변경하지 않았다.
- 구현은 C-MAP-01/W-UX-01~03 미완 작업으로 추적한다. 아래 과거 fixture/UI 통과 기록은 현재 운영 지도 치수·데이터 정상의 보증이 아니다.

## 2026-10-24 — 공용 지도 작업면 채택 후보

최신 main106a31e의 보안 정합을 보존했다. 현재 날씨/미래 예보의 마커 시각 혼합을 재현·수정하고
WSL 타입/lint·frontend253·빌드와 Chromium375/1440px2개를 통과했다. 최종 CI·독립 재리뷰는 진행한다.
Python CI1280통과/2실패의 고정 발표/현재 조회 시각 혼합 fixture를 수정했고 격리PG 관련89개/Ruff PASS다.
전체 CI를 다시 확인한다. 운영의18시간 제한과 UI 실행 소스는 변경하지 않았다.
ee82c26 전체CI가 통과했다. 이후 전체6종 선택의 예보 마커 누락과 catalog 대기/실패의 empty 혼동을 수정하고
WSL 타입/lint·253개·빌드와 지연/502/정상empty를 포함한 UI2개를 통과했다. 최종 재리뷰/새head CI를 확인한다.

특보·실황·초단기·단기·중기·관측 종류 필터를 제공한다. 제공처와 종류는 같은 저장 행에서 LIMIT 전에 선택한다. 특보는 observed와 분리한다. 마커는 metric별 대표를 보존하고 미래 예보는 별도 forecast 배열로 반환한다. OpenAPI와 TypeScript client를 함께 갱신했다. KMA 중기 문자열·강수 우선순위를 보강하고 상세는 지도 위에서 닫기/Escape·포커스 반환을 지원한다.

WSL 타입·frontend251·종류/제공처 PostgreSQL20 PASS. Chromium375/1440px 필터30px·176px·PC한줄·실제좌표/줌·종류요청·상세배치·선택위치이동·Escape/포커스·가로 overflow2 PASS. 독립 Popper 지적을 반영했다. 전체 Python·CI·최종 소비자 통합 gate는 아직 정산 전이다. [정산](reports/2026-10-24-shared-map-ui.md). 다음은 후보 CI/최종 소비자 검증이며 자체 운영 빌드·배포는 하지 않는다.

# Weather 현재 인수인계

## 2026-10-24 — 여섯 프로젝트 npm 보안·버전 정합

- 현재 상태: npm 보안·공통 버전 소스 정합 및 WSL 검증 완료. [버전과 예외](archive/npm-security-alignment-2026-10-24.md). 최종 CI·UI·머지 상태의 정본은 [PR](https://github.com/digitie/kor-travel-weather/pull/166)이다.
- 다음 한 작업: 운영 반영을 요청받으면 Manager 정본과 현재 배포 런북에 따라 릴리스를 적용한다. 소스 머지와 운영 배포는 구분한다.

## 2026-10-24 — 현재 상태: Next.js 보안 갱신 후보

- `next`와 사용하는 `eslint-config-next`를 `16.4.3`으로 고정했다. WSL 프론트엔드 테스트 243건·lint·type-check·build PASS. 변경 범위와 남은 취약점은 [작업 기록](journal.md)을 따른다.
- 다음 한 작업: Draft PR의 CI를 확인한다. James/Popper 독립 사전 리뷰는 추가 P0/P1 없이 마쳤다. 운영 배포·실제 서비스 UI 수용은 별도이며 기존 운영 과제는 아래 기록을 보존한다.

## 2026-10-24 — W1~W5 source 구현과 운영 잔여 정렬

- 감사 기준 main9aa0d339(#164)에는 W1 위치·W2 현재·W3 단기/중기/외부 grouped 예보·W4 상태·W5 승인 관측 사전 요약이 구현·머지돼 있다. [현재 인계와 PR](reports/2026-10-23-map-service-api-handoff.md), [남은 운영 과제](tasks.md)를 따른다.
- 기본 service export OFF·별도 publisher 수용, source 정상 bootstrap·요약 초기 투영·공유 NVMe 권한·GC/live-root·ARM 비용과 Map 실제 소비/UI는 완료로 세지 않는다. 운영 #130 배포와 후속 API 전체 적용은 별개다.
- source vector8,192, catalog/page·개별 cohort5,000, inventory20,000 및4MiB 페이지/8MiB chunk·manifest 상한을 구분한다. 기계 OpenAPI/DTO/예시는 현재 source와 대조했고 이번 정산은 문서만 변경한다.
- 아래 2026-10-23 설계·단계별 미완 표시는 당시 기록이며 현재 source 미구현 목록이 아니다. daemon은 최신 사용자 정책 RUNNING을 따른다.


## 2026-10-23 — KMA pagination 선행 보강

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



## 2026-10-23 Map 서비스 export 설계 — proposed, 구현 미착수

[설계 정본](design/map-service-exports.md)과 W-MAP-01~05를 문서로 수납했다.
독립 초안 적대 리뷰 2인은 조건부 PASS다. 2026-10-23 사용자가 기상청 실황 관측 포함을 승인해
W-MAP-03 선택 문서화를 완료했다. 기존 OBSERVED + `python-kma-api/kma_ultra_short_nowcast`의
obsr_value 기반 T1H/RN1/REH/WSD/PTY 실제 관측만 추가하며 일반 예보·외부 예측 NOWCAST는 제외한다.
W-MAP-04 구현은 성공 receipt/projection W-MAP-02가 계속 선행이고 미착수다. COW는 합산 실측
게이트 전 미채택이며 Weather/Transport 구현 소유권은 분리한다.

PR #132·#133 설계/관측 선택은 머지됐다. 현재 후속은 프록시 service 우회 방지·canonical replay/
실제 수집 시각·4단계 의존을 보강한 문서 HEAD의 2인 리뷰와 머지 판단이다. 구현 순서는
W-MAP-01 계약/프록시 → W-MAP-02 receipt → 성공 승격 → 실제 조회 공개이며 W-MAP-02 완료 전
데이터 공개 완료나 W5 성공 projection 선행 충족을 선언하지 않는다.
코드·schema·운영 변경은 없고 기능 구현도 착수하지 않았다. 문서 PR의 `[skip ci]`는 후속 기능 PR의 CI·2인 리뷰·배포 전 Map
응답 예시 전달·live E2E/API/UI·실측/배포 게이트를 생략하는 지시가 아니다.


## 2026-10-21 회수 sensor tick 예산·정체 경보 — 머지 대기

브랜치 `feat/recovery-sensor-budget-stall`. Common pin `e746e4b`, `weather_sync_recovery`에
`budget_seconds=40`·`on_stall`, 정체 경보 로그 `weather_sync_recovery.stalled`와 gauge
`ktw_sync_recovery_stalled`·규칙 `KorTravelWeatherSyncRecoveryStalled`. 자세한 것은
`docs/journal.md` 같은 날짜 절과 `docs/architecture/observability.md`. 배포(odroid, codex 관리)는 스키마 변경이 없어 migrate가 필요 없고, code-server 이미지(sensor가 도는
곳; `/opt/kor-travel-odroid/compose.yml`의 `kor-travel-weather-dagster-code-server` image 태그)와
같은 소스의 API 이미지를 새 main으로 재빌드·교체하면 된다. 공용 plane의 sensor gRPC timeout 60초 안에
예산 40초가 들어간다. odroid에는 weather Prometheus가 없어 새 규칙은 아직 평가되지 않는다 — 그동안
경보는 Dagster sensor 로그와 code-server `:14103`의 gauge로만 보인다. transport override 파일은 무관하다. 실패 중 sensor를 오래 멈췄다가
다시 켤 때는 재기동 전에 sensor cursor를 지운다(common runbook §19). daemon OFF는 유지한다.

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
PR #118의 배포 수용 기록이며 daemon OFF를 유지한다. 전체 수집·24시간 OOM/swap·자동 복구·Track1/2의 미검증
운영 수용을 완료로 바꾸지 않는다. 아래 PR #117의 RSS 미입증 문장은 당시
카탈로그 조회 범위의 기록이며 이번 격자 저장 실측과 구분한다.

## 2026-10-18 PR117 수집 카탈로그 개선 현재 수용

제품8c503fa8의 두 독립 소스 리뷰·exact-head CI·전체 Python663·frontend214/type-check·
Ruff·ARM64 API/CS native build를 통과했다. 실제 배포065661ca PASS 뒤
WSL Chromium1243 live UI36 PASS/exit0, role lifecycle 불변·daemon OFF를 확인했다.
[제품·이미지·원시 측정 및 수용 근거](archive/collector-catalog-cpu-20261018.md)를 따른다.
ARM 고정 fixture CPU 중앙값은 약12.2%, Python 할당 peak는 약16.0% 감소했다.
RSS의 실질적 개선, 전체 provider 수집 성능, 장시간 안정성, Kakao 실제 fallback과
주소 전체 sweep, Track 1/2 미검증 운영 수용의 완료를 주장하지 않는다.
이 수용 기록은 PR #117에 포함하며 아래 pending 문장들은 해당 작성 시점의 이력이다.

## 2026-10-18 운영 배포·제한된 실제 수용 완료

Weather #115 배포와 migration0021을 완료했다. 기존 UI36(WSL)·새 주소 UI10(n150),
실제 제공자 단일 대상 갱신 및 원천 위치1,450행 보존을 확인했다.
[운영 결과와 미검증 범위](reviews/2026-10-18-address-live-deployment.md)를 따른다.
Daemon OFF를 유지하며 아래의 운영 미실행 문장은 각 작성 시점의 이력이다.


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


## 2026-10-18 주소 확인 집계 후속 종결

Common40·Weather113은 두 독립 FULL SOURCE PASS/CI 후 머지했다. 제품2bd779의 전체661·CI661,
새 pin의 loopback UI13과 원천 보존을 [최종 원문·수용 범위](reviews/2026-10-18-address-summary-final.md)에
보존했다. 운영 migration/provider/배포·수집 CPU/RSS와 Transport 별도 gate는 후속이다.
아래 구현 당시 대기 문장은 당시 이력이며 Daemon OFF를 유지한다.

## 2026-10-18 현재 원천의 주소 확인 시각 후속

Common40의 522525aed3db934767c1c9e742b3bfc68e91679c로 pin을 갱신한다. 비활성·좌표 이동 전의
파생 결과가 현재 최근 정상 확인 시각에 남는 공통 집계를 수정한다. Weather 실제 모델의
비활성/경도 이동/위도 이동 반례는 기존 pin에서 3 FAIL→새 pin의 주소 회귀 4 PASS다.
원천 주소·격자·관리자 metadata·과거 sidecar를 보존한다. 새 CI·두 독립 검토·UI가 후속이며
이전111/112의 PASS를 새 pin 검증으로 세지 않는다. Track1·2 전체 종료 뒤 수집 CPU/RSS를 개선한다.
Daemon OFF를 유지하며 운영 배포·provider 실호출은 이번 검증에서 실행하지 않았다.

## 2026-10-18 주소 갱신 구현·로컬 검증

VWorld 우선·Kakao fallback, 위치별 달력 6개월 자동 갱신과 Admin 수동 실행을 구현했다. 두 앱은 같은 Common Python 엔진을 고정 commit으로 사용한다. [설계·설정 및 검증 범위](architecture/reverse-address-refresh.md)를 참조한다. 원천 주소·좌표는 보존한다.

로컬 실브라우저 최종 재검증은 앱별 13개(합계 26개) 통과했고 실제 인증·상태 API·Dagster 큐 예약·중복 차단·모바일/키보드·오류 복구를 포함한다. 제공자는 주입 fixture다. Python 전체 검증은 Common 509개, Weather 658개, Transport 838개 통과·환경 조건 10개 skip이다. Common39·Weather111은 두 독립 리뷰/CI 통과 후 머지했다. [최종 리뷰 기록](reviews/2026-10-18-address-refresh-final.md)을 참조한다. Transport 정식 gate는 별도이며 운영 migration·실제 제공자 실호출·배포·운영 UI 수용은 미실행이다. Daemon은 중지 상태를 유지한다.

2026-10-17 main39aafe0/109까지 MERGED. 이 문서 PR 생성 전 OPEN PR0 시점의 정산이다. [감사](audits/2026-10-17-remaining-work.md)와 [남은 작업](tasks.md)을 읽는다.

root 11:58:07 UTC RO는 API8d2777b·CS8cdb78d healthy/restart0/OOMfalse·점검90/90초, UI기존 noHC, 전체77/16running·공유 daemon OFF를 확인했다. label을 전체 module 검증으로 바꾸지 않는다.109 UI36PASS, native retention run8d87945 SUCCESS/complete_snapshot·8필드 Observation1개는 완료된 한정 수용이다.

다음은 지역 freshness·정식 NVMe source/build 경로·consumer/관측 증거의 RO 정산이다. Manager 정본의 옛 probe와 운영 안전 override 차이는 공통 소유자가 후속 통합한다. 현재 운영 kill-probe라고 주장하지 않는다.

이미 있는 adapter/sampling/recovery/retention을 재구현하지 않는다. daemon 자동 복구/스케줄 start·새 SQL/DDL·초기정리 반복0. 별도 수집 재개 승인 뒤 장시간 자원·단일 retry 소유권·정기 처리량을 수용한다.

이전 백로그와 당시 상태는 deploy/n150.md에 그대로 남기며 vendored provider 문서는 편집하지 않는다. 이번 docs4개 commit은 사용자 승인 [skip ci]이고 full suite/새 build·live UI0, 독립2문서 리뷰 후 root merge한다.


## 2026-11-20 공용 application Python 버전 정렬

SQLAlchemy2.1.9, FastAPI0.165.0, Pydantic2.14.4/core2.50.5, settings2.16.3, Alembic1.20.1, Uvicorn0.54.0, httpx0.28.1을 실제 사용하는 root/API/Dagster 선언과 uv.lock에 고정했다. Psycopg/binary3.3.9, Dagster1.13.24/PG0.29.24, CS Psycopg2 2.9.13은 유지한다. 미사용 asyncpg는 추가하지 않는다. Common Python67efe는 이전aa232와 전체 패키지 바이트가 같으며, health 시험의 기대 커밋도 실제 선언에 맞춘다. 기존 backend-dependency-policy job은 병합된 Common74의 immutable b566 및 strict application 검사로 확장한다.

로컬: lock offline 확인, 설치103개 dependency graph/lock 대조, Common18개 Python 원본 바이트, Ruff, 직렬화·liveness·첫 예보/시각 경계/fallback·cross-limit·auth/gzip/cursor 58건 PASS(34.62초). 이전 묶음 시험의600초 중단/41개 진행 표시는 PASS로 취급하지 않는다. 정상 이미지 설치는 기존 locked uv sync 경로를 사용한다. 전체 CI와 merged source의 실제 image/native/공식 배포는 별도 확인하며, 버전 정렬만으로 운영 지연 개선을 주장하지 않는다. UI/DB schema/수집 정책/TTL/공용 host daemon은 이 변경 범위 밖이다.


## 2026-11-20 지역 마커 배치 cleanup 전 포커스 복구

마커/viewport/상세 변경으로 배치 effect가 다시 실행될 때, 숨김 직후 다음 frame에 예약한 포커스 복구가 cleanup에서 취소되면 BODY에 남았다. 모든 카드 배치/숨김을 끝낸 같은 callback에서 최종 보이는 마커 또는 지도 캔버스로 복구하고, 다른 입력으로 이미 옮긴 포커스는 유지한다. 별도 focus RAF를 제거했다.

실제 앱 effect/layout AST와 실제 CSS를 native Chromium RAF에서 실행한 회귀: 기존1c79는 cleanup 경계1건 FAIL·다른 입력 유지1건 PASS, 수정 뒤4건 PASS. 전체 프런트엔드202개 추적 파일이 후보와 같은 바이트인 기존 캐시 환경에서 unit507개·fixture34개·의존성/lint/ReactDoctor/typecheck/build PASS(빌드55.055초). 임시 검증용 소스3개는 원래 바이트로 복구했다. 기존 CI의 드문390px 마커 실패 원인 전체를 이 기전 하나로 확정하지는 않는다. 최신 source의 exact CI 및 실제 UI 이미지·화면 수용은 병합 후 확인한다.


## 2026-11-20 — projection FK plan 성능 후보

projection의 기존 UPSERT/FK를 유지하면서 그 구간만 LOCAL generic plan을 사용하고
정상 종료 때 이전 값을 복원한다. 오류는 원형 전파하고 TX/savepoint rollback이 설정과
데이터를 복원한다. 로컬 5-grid 실제 ingest 3쌍 median 3.055→2.426초(-20.6%),
raw/lineage/current pointer SHA·5,360 저장 계수 동일. 새 guard13+retention10은
23 PASS(12.73초), 기존 ingest/core/GC39 PASS. 운영 latency는 미검증이다.
65f(base, canonical merge1f368과 tree 동일)에서 분리했으며 parent의 fullshared/provider
정렬과 하나의 후속 PR로 통합한다. 별도 중간 PR/운영 변경은 하지 않는다.
