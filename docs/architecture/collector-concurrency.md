# 수집 요청·게시 병행 구조

## 목표와 불변 조건

KMA 격자/중기 수집은 최대 두 격자를 선행 요청하고 기존 순서대로 소비한다.
DB 게시자는 하나이며 기존 source lineage, 고유 키/upsert, 실행 소유권 fencing,
격자별 중복 요청 제거, 위치별 게시 묶음과 전체 실행 fact/row 예산을 유지한다.
전체 Dagster 동시 실행 수와 기존 provider 실행 그룹 한도는 변경하지 않는다.

## 메모리·실패 경계

- 선행 요청/완료 대기 합계 최대 두 격자다. 전체 격자별 task를 한꺼번에 만들지 않는다.
- 격자당 raw source JSON은 UTF-8 기준 8MiB, 원천 행과 정규화 fact는 각각 5,000개 이하다.
  이는 대기 응답의 크기 제한이며 Python 객체 전체 RSS나 provider 내부 일시적 할당의 상한은 아니다.
- 소비자가 DB에 게시하는 동안 추가 요청은 슬롯 수를 넘겨 시작하지 않는다.
  기존 게시 staging은 fact 2,500개·source 25개와 위치별 chunk 규칙을 유지한다.
- 전체 실행 예산은 소비할 때 다시 검사하므로 선행 요청이 예산을 우회하지 못한다.
- fetch 실패, DB 게시 실패, 취소 시 모든 미소비 task를 cancel/gather하고 provider context를 닫는다.
  먼저 commit된 chunk는 보존하고 실패 실행에는 실제 commit 수를 남긴다.
- source JSON 바이트 상한 초과는 조용히 자르지 않고 실패로 기록한다.

## export 게시의 격자당 transaction(단기·초단기예보)

게시자는 하나라 격자마다 쓰는 transaction 왕복과 Python CPU가 곧 run 시간이다(odroid는 CPU가 포화돼
문장 실행보다 왕복·스케줄링 대기가 더 든다). 격자 하나(chunk 하나)의 순서와 transaction:

1. 준비(HTTP 전, 모든 격자를 먼저): `ExportHeads.begin_declared` — attempt 생성·scope claim·descriptor
   선언을 **한 transaction**으로 한다. 실행 방식(`dagster`/`native`)은 collector가 run마다 한 번 읽는다.
   실패하면 셋 다 rollback되고, 사유를 남길 attempt를 새로 만들어 `PREPARE_FAILED:<사유>`로 거절한다.
   그 실패 attempt가 scope를 claim(이전 소유 attempt를 밀어냄)하는 것은 선언 검사(`proof`)로 실패했을
   때뿐이다. 잠금 경합·문장 상한·DB 오류로 실패하면 claim하지 않아 살아 있는 이전 소유자가 그대로 남는다.
2. `bind_kma_response` — 원천 전체(선언 위치 모두)를 정규화해 계획(plan)에 완결 증거를 고정한다.
3. chunk마다 `expect_chunk` → `ingest_batch(export_capture=…)`(fact·receipt·artifact 한 transaction).
   chunk 입력 digest(`normalization_input_digest`)는 collector가 한 번 계산해 두 호출에 같이 넘긴다.
   capture 검증은 같은 프로세스에서 bind가 정규화한 semantic point 집합을 다시 쓴다(key가 plan의
   `normalization_digest`라 계획이 확정한 집합일 때만 찾아진다). 없으면 전처럼 다시 정규화한다.
4. `ExportLifecycle.close_source_and_plan` — source 완결 선언과 계획 닫기(seal)를 **한 transaction**으로.

`ExportLifecycle._locked`는 한 번 본 attempt의 `run_id`(바뀌지 않는 열)를 기억해 다시 묻지 않고, 잠근
attempt 행과 대조한다. 1개 chunk 격자의 게시 transaction은 9개 → 5개, 문장은 약 96개 → 73개다
(2026-12-11 로컬 측정, 300격자·410위치, `benchmarks/results/kma-export-publish-*.json`).
KMA 정규화의 날짜·시각 해석(`_parse_datetime`)은 같은 문자열이 되풀이되어 결과를 기억한다.

attempt 행(`weather_export_attempts`)은 정상 준비 경로(`ExportHeads.begin_declared`)에서 attempt 하나에 INSERT 1번과
UPDATE 3번만 받는다. 그 경로의 claim은 owner epoch를 먼저 올리고 그 epoch를 attempt INSERT에 담는다(따로 UPDATE하지
않는다). 준비가 실패해 사유를 남길 attempt를 새로 만드는 거절 경로(`_begin_declared`의 fallback — `begin_export_attempt`
뒤 `ExportLifecycle.claim`)와 따로 만든 attempt를 claim하는 경로는 여전히 `owner_epochs`를 UPDATE한다. 예상 chunk의
계획 참조 상한은 attempt 행의 카운터 대신 이미 있는 예상 행에서 센다. 남은 UPDATE는 계획 닫기(`plan_closed_at`·
`seal_digest`), 봉인(`status`·`sealed_at`), 게시(`published_at`) 또는 퇴역(`status = 'failed'`)이다. 두 partial
색인(sweep·GC용 `attempt_id`, fresh 후보용 `(run_id, attempt_id)`)의 predicate는 생성 열 `pending`
(`status IN ('preparing','sealed') AND published_at IS NULL`) 하나라, 계획 닫기·봉인은 색인 열을 바꾸지 않아
HOT이 될 수 있다(fillfactor 80 — 같은 page에 자리가 있을 때만이라 동시 쓰기가 많으면 비율이 낮아진다). 게시·퇴역만
`pending`을 바꾸는 non-HOT update다. fresh 후보의 `status = 'preparing'`·`plan_closed_at IS NOT NULL`은 미결 행(운영
약 1천 행) 안에서 heap으로 거른다(이 두 열을 색인에 넣으면 계획 닫기·봉인이 다시 non-HOT이 된다).
scope plan(`weather_export_scope_plans`)도 선언 INSERT 뒤 응답 bind UPDATE가 HOT이 되도록 fillfactor 80이다.

측정은 `benchmarks/kma_export_publish/bench.py`(실제 collector 순서, 단계별 벽시계·DB 시간·문장 수).

point마다 되풀이되는 Python 일은 값을 바꾸지 않는 지름길로 한다(단기예보 run 한 번에 약 37만 point).
- semantic point digest: `WeatherValue`는 `model_dump(mode="json")` 왕복 없이 속성에서 같은 dict를 만들고,
  문자열·None만 담은 평평한 dict·list의 정규 JSON은 같은 escape 함수로 바로 잇는다(`_flat_json_text`).
  digest bytes는 이전과 같다(`tests/test_export_semantic_serialization.py`가 대조한다).
- chunk 입력 digest는 프로세스 안 대조용이라 pydantic JSON 대신 필드 값 문자열을 잇는다.
- capture export point는 저장 행에서 검증 없이(`model_construct`) 만든다(dump는 `_value_model`과 같다).
- 새 fact `COPY`는 미리 만든 열 순서 tuple 묶음을 단건 INSERT 문맥(첫 행만 bind 처리)의 `do_execute` hook으로
  보낸다(executemany의 행·열별 bind 처리를 건너뛰고, 오류 변환·문장 hook은 그대로).
  포인터 upsert는 열마다 배열 10개 대신 행 묶음 JSON 문자열 하나를 `json_array_elements`로 펼친다.
- 원천 payload·source key는 격자 응답마다 한 번 만든다. sync run lease 갱신은 15초에 한 번이다.
run 전체 CPU는 `benchmarks/kma_short_forecast_cpu/bench.py`(실제 `run_weather_sync` + HTTP mock)로 잰다.

## 끝난 export attempt 보존(7일, ADR-111)

보존 정리 job(`weather_retention_job`, 매일 01:45 KST)의 같은 run에서 fact 정리와 그 resume 상태 observation 뒤에
끝난 attempt를 지운다(`export_attempt_retention.prune_export_attempts`). 예산은 `min(1800초, run 상한 − 지금까지 −
600초)`이다 — 이 job의 `dagster/max_runtime`은 7200초(`_job_policy` 기본값, 2026-12-12 운영 run 태그도 7200)이고
최근 보존 run은 1,834~2,634초 걸렸다. 보존 기간 전에 시작한 run을 시작 순으로 100개씩 고르고, 그 run의 attempt
중 지울 것을 한 문장으로 판정해(5천 개부터, `FOR UPDATE SKIP LOCKED`) scope plan·승격 pin과 attempt를 지운다.
예상 chunk·receipt chunk(→ 검증 행)·완결·terminal 증거는 FK cascade다. 문장·잠금 상한(120초·2초)에 걸린 batch는
반으로 줄여(최소 250) 같은 묶음을 다시 시도한다. batch마다 commit하고 한 실행은 40만 개에서 멈추며, 멈춘 run 위치를
observation `export_attempts_resume_after`에 남겨 다음 밤이 잇는다(끝까지 걸었으면 다음 밤은 처음부터 다시 걸어
남겼던 attempt를 다시 판정한다). 지우지 않는 attempt(미결, 7일 안에 끝남 — 퇴역은 `failed_at`부터, 현재 소유, 읽히는
generation, 남은 artifact의 receipt)는 ADR-111 그대로다. 실패해도 보존 run은 실패하지 않고 metadata
`export_attempts.error`에 분류만 남는다. 한 run의 attempt·수령 행은 함께 삽입되어 heap에서 이웃이라 run 순서로
지우면 쪽마다 FPI가 한 번이다.

경합 두 가지:

- snapshot 발급: 정리는 지울 게시 attempt의 generation 행을 `FOR UPDATE SKIP LOCKED`로 잠근 뒤 snapshot ref를 다시
  본다. 발급은 ref INSERT(FK 검사가 generation을 KEY SHARE로 잠근다) 뒤 참조 세대의 plan이 남았는지 확인하고,
  없으면 `AtomicPinMissing`으로 되돌려 새 head로 다시 발급한다(`insert_snapshot_refs`).
- 재사용 페이지: plan 삭제는 완료 페이지 생존 epoch를 올린다. 재사용 검산은 epoch가 바뀌어도 바로 무결성 오류로
  보지 않고 그 페이지가 쓴 generation·plan을 직접 확인한다(사라졌을 때만 오류). epoch에 묶인 선택 캐시·사전 구성
  build는 정리 batch가 commit될 때마다 무효가 되어 다시 읽거나 다시 짓는다. 첫 정리(적체를 지우는 4~5밤)는 batch가
  수십 개라 그 창(01:45 KST 뒤 몇 분~30분) 동안 Map의 :25·:40 읽기가 사전 구성 대신 전체 freeze 경로를 탈 수 있다
  — 느려질 뿐 결과는 같다. 재시도 발급(`AtomicPinMissing`)은 앞 시도의 재사용 증거를 버리고(`reset_reuse_proof`),
  사전 구성 handle 복사가 plan 유실 경합에 지면 사전 구성만 버리고 일반 freeze로 넘어간다(503 아님).

로컬(PG 18, 운영 1/4 규모 attempt 43.65만·퇴역 30%·묶음 1.39 GB, artifact 포함): 첫 정리 31.4만 개 38초·WAL
875 MiB(attempt당 2.9 KB), 하루치 1.74만 개 2.5초·WAL 49 MiB, 지울 것이 없는 실행(run 3,240개 순회) 0.2초.
batch 하나(약 5천 개)는 0.6초다. 운영(attempt 176만, 지울 대상 약 151만)은 밤마다 최대 40만 개·WAL 약 1.1 GB씩
약 4~5밤(odroid가 batch를 느리게 돌려 30분 예산에 먼저 닿으면 5밤), 그 뒤로는 하루치(약 4~7만 개, WAL
110~200 MiB)다. 디스크는 줄지 않고 VACUUM이 돌려준 자리를 새 행이 쓴다(VACUUM FULL은 하지 않는다).

## 검증과 배포

두 요청의 겹침, 소비자 backpressure, 순서가 뒤집힌 provider 실패, DB 실패 시 회수,
응답 크기 초과, 전체 예산/기존 lineage 회귀를 테스트한다.
전용 PostgreSQL 전체 테스트와 프런트 검사, 두 독립 리뷰, live UI/API를 통과한 뒤 배포한다.
code-server 교체 전 이 location의 instigator를 기록·일시 중지하고 활성 worker를 비운다.
공용 daemon은 계속 실행하고 교체 실패 시에도 원래 instigator 상태를 복원한다.
배포 전후 같은 수집 범위의 wall time·CPU·RSS/cgroup 메모리·실패율과 API 지연을 비교한다.
PR [#130](https://github.com/digitie/kor-travel-weather/pull/130)의 source
`40bcce6cba282d56ededa59504fd6fd49aa1a65e`를 Odroid code-server에 배포했다.
최종 제품 CI Python 727개·frontend 223개/type-check·Ruff, 독립 적대 리뷰 2인을 통과했다.
배포 전 Docker 격리 브라우저의 공개 HTTPS UI 22개 case와 배포 후 실제 Dagster nowcast
300격자/446위치/3,554값 게시가 성공했다. 원래 instigator 상태도 복원했다.

실제 SyncRun은 151.781초였다. 이를 포함한 218.810초의 code-server cgroup 관측 평균은
CPU 59.934%(1코어 기준), memory.peak 411.559MiB/마지막 memory.current 271.699MiB다.
cgroup은 프로세스 RSS와 다르며 이 peak를 해당 run만의 메모리로 해석하지 않는다.
6격자 warm replay는 신규 게시 0개인 소표본이고, 첫 1/2요청 실험은 게시량이 16/0개로 달랐다.
동일 입력·부하의 전후 비교가 아니므로 **전체 job CPU/RAM 감소를 달성했다고 판정하지 않는다**.
초기 n150 UI의 504 원인은 미확정이다. 배포 후에도 별도 최종 공개 HTTPS UI 22개 case가
모두 통과했고 예상 밖 JS/HTTP 오류 0, VWorld 48회 성공/0회 실패를 확인했다. API/Web은
PR #128 이미지를 유지했다. 이 성공이 최초 504 원인을 확정하거나 영구 해결을 증명하지는 않는다.
세부 수치·실패 기록·범위는 [배포 증거 보고](../reviews/2026-10-23-weather130-runtime-evidence.md)를 본다.
