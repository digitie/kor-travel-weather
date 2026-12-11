# 쓰기 경로 상한: 이력 정리 batch·수집 문장 상한·payload 미적재·migration lock 기본값

2026-11-24 [Map 호출 검토](../reports/2026-11-24-map-call-performance-review.md) §3.2의 L4~L7을
반영한다. L8(freeze RR 분리)은 A4와 같은 일이라 이 묶음에 넣지 않았다.

| # | 위치 | 전 | 후 |
| --- | --- | --- | --- |
| L4 | `purge_expired_history` 포인터·원천 정리 | 상한 없는 단일 DELETE 두 문장 | 포인터는 heap page 2,048개 TID 범위 batch(0052 전 `(known_at, value_id)` 색인 keyset 1,000행), 원천은 기본키 keyset batch 1,000행, batch마다 commit·문장 10초·lock 1초. 원천은 실행당 1,800초 예산과 다음 실행 이어 읽기 — 운영 job은 2026-11-30부터 원천 단계를 건너뛴다 |
| L5 | 수집 writer transaction | lock 대기 상한만 | 문장 300초·문장 사이 유휴 60초를 그 transaction에만 |
| L6 | 재수집 판정 조회 | 원천 원문 payload(최대 8MiB)까지 읽어 identity map에 보관 | `defer(SourceRecordRow.payload)` |
| L7 | `alembic/env.py` | migration 기본 `lock_timeout` 없음 | 연결 시작 옵션 `-c lock_timeout=5s`, migration 자신의 설정이 우선 |

## L4 야간 이력 정리의 batch

`purge_expired_history`의 두 DELETE를 같은 틀(`_run_history_purge_batches`)로 나눈다.

- **현재값 포인터**(`pointer_purge_sql`): heap page `POINTER_PURGE_BATCH_BLOCKS`(2,048)개 범위마다
  TID 범위 읽기로 `known_at < cutoff`인 포인터 중 보존할 단기예보(최근 6시간·미래 `valid_at`)를 가리키지
  않는 것과, 대상 시각이 단기예보 보존 밖인데 fact가 없는 단기예보 포인터(ADR-109의 경합 창)를 지운다. 다음 batch는 다음 page 범위이고, 표 끝(batch마다 다시 읽는 page 수)에 닿으면 끝이다.
  0052 전에는 `(known_at, value_id)` 색인(0045) keyset으로 만료 포인터만 읽었지만, 그 색인이 포인터
  이동을 HOT이 못 되게 해 0052가 지웠다([ADR-109](../adr/109-current-pointer-hot.md)). 밤마다 heap을
  한 번(운영 약 5 GB, page당 순차 읽기) 읽는 비용과 맞바꿨다. 아래 "keyset 순서"의 포인터 항목은 그
  이전 기록이다.
- **원천 기록**(`source_purge_sql`): `fetched_at < cutoff`인 원천을 `source_record_key`(기본키) 순서로
  1,000개 후보로 고르고, 기존 `PURGE_SOURCE_RECORDS_SQL`(fact·run 연결·특보 인용 세 `NOT EXISTS`)과
  떼어 두고 아직 못 지운 표의 인용 조건을 만족하는 것만 지운다. 그 표 목록은 batch마다 advisory lock
  아래에서 다시 읽는다.

한 문장이 (후보 수, 마지막 후보 키, 지운 수)를 돌려준다. 다음 batch는 마지막 후보 키 뒤에서 시작하므로
지우지 않은 후보(보존·인용 중)도 다시 읽지 않는다. 후보 수가 1,000보다 적으면 끝이다. DELETE는 후보
키 배열(`= ANY`)을 기본키 조건으로 쓸 수 있게 썼다(`IN (SELECT ...)` semi-join은 hash join으로 표를
훑을 수 있다). 운영 규모의 실제 계획은 확인하지 않았다. LIMIT은 상수로 넣는다(psycopg가 같은 문장을
여러 번 실행한 뒤 prepare하면 generic plan이 매개변수 LIMIT을 행의 10%로 추정해 정렬로 갈 수 있다).

**상한과 순서.** batch마다 새 transaction에서 `weather_history_purge` advisory lock을 먼저 기다려
잡고(예전과 같이 상한 없이), 그 뒤에 `SET LOCAL statement_timeout = '10000ms'`와
`lock_timeout = '1000ms'`를 건다. lock 상한을 먼저 걸면 운영자 DEFAULT 교체가 쥔 advisory lock
대기까지 1초에 끊긴다. 1,000행은 단기예보 정리 batch와 같은 크기다. 그쪽 운영 실측은 약 3초/1,000행
(`docs/architecture/shortterm-retention.md`)이라 10초 안에 든다. 이 두 DELETE의 운영 batch 시간은 재지 않았다.

**keyset 순서.** 처음(2026-11-24)에는 새 색인 없이 두 표 모두 기본키 순서로 읽었다.

- **포인터**는 그 추정이 틀렸다. 기본키 순서로 1,000개를 찾는 데 약 8,000개 항목을 읽으리라 봤지만,
  planner는 `known_at` 조건을 거를 색인이 없어 batch마다 표 전체를 Parallel Seq Scan으로 훑었다.
  2026-11-26~30 odroid에서 표는 약 700만 행, batch 평균 6.1초 × 하루 약 690개로 포인터 단계만 약
  70분이었고, 원천 단계 30분과 합쳐 `weather_retention_job`이 7,200초 상한을 두 번 넘겼다(11-28·11-30).
  그래서 `(known_at, value_id)` 색인(0045, `CREATE INDEX CONCURRENTLY`)을 두고 그 순서로 읽는다.
  batch는 만료 포인터만 범위로 읽는다. `known_at` 단독 색인은 같은 `known_at` 묶음(표본 최대 약
  1.2만 행)마다 `value_id` 정렬이 batch마다 다시 들어가 고르지 않았다.
- **원천**은 이 추정이 맞지 않는다. `PURGE_SOURCE_RECORDS_SQL`은 수집 run에 연결된 원천
  (`weather_sync_run_sources`)을 지우지 않고, 그 연결 행이나 `weather_sync_runs`를 지우는 코드는
  없다. Dagster 수집기(KMA·AirKorea·외부·지역 원천)는 모든 원천에 `run_id`를 붙이므로
  `fetched_at < cutoff` 후보는 보존 기간보다 오래된 원천 이력 **거의 전부**이고, 날마다 늘지만 거의
  지워지지 않는다. KMA 원천 키는 `sr_` + sha256이라 기본키 순서와 heap 순서가 무관해 후보 하나가
  heap 임의 읽기 하나다. 예전 단일 DELETE도 밤마다 이 전체를 한 문장으로 훑었다(순차 읽기를 고를 수
  있었다). batch로 나누면 그 전체를 1,000행 transaction 수천 개로 읽게 되어 `weather_retention_job`의
  7,200초 실행 상한에 닿을 수 있다.

**원천 정리의 시간 예산과 이어 읽기.** 그래서 원천 단계는 한 실행에 이력 전체를 읽지 않는다.
`HISTORY_SOURCE_PURGE_BUDGET_SECONDS`(1,800초, 실행 상한의 1/4)가 지나면 batch 하나를 commit한
경계에서 멈추고, 마지막 후보 키를 `sources_resume_after`로 보고한다. Dagster asset은 이 값을 실행
기록(파티션 표시를 넘기는 것과 같은 `AssetObservation`)에 남기고 다음 실행이 `sources_after`로 그 뒤부터
읽는다. 끝에 닿으면 `None`이 되어 다음 실행은 처음부터 다시 훑는다. 위치 앞에 새로 들어온 원천은 다음
한 바퀴에서 읽으므로 빠지는 것은 없고, 지울 수 있는 원천이 지워지기까지 한 바퀴(이력 크기 ÷ 밤당 읽는
양)만큼 늦어질 수 있다. 한 실행은 batch 하나는 늘 한다. 예산으로 멈춘 것은 연기가 아니라 정상
진행이다(`sources_scanned`가 그 실행이 읽은 후보 수다). 1,800초는 재지 않은 값이며, 운영 원천 수와
batch 시간을 재면 다시 정한다. 후보를 줄이는 근본 방법(오래된 run 연결의 보존 정책, 또는 run 연결
원천을 후보에서 미리 빼는 조회)은 이 PR 범위 밖이다.

**운영 job은 원천 단계를 건너뛴다(2026-11-30).** 위 예상대로 2026-11-26~30 odroid 원천 단계는 매일
30분 예산으로 60만~70만 건을 읽고 0건을 지웠다. 그래서 `weather_retention_job`은
`RETENTION_PURGE_SOURCES = False`로 이 단계를 읽지 않는다(`purge_expired_history(purge_sources=False)`,
실행 기록 `sources_purge_skipped: true`). 앞 실행이 넘긴 `sources_after`는 그대로 다음 실행에 넘겨,
run 연결 보존 정책이 생겨 다시 켜면 그 위치에서 이어 읽는다. `weather_source_records`는 지금처럼 계속
늘어난다. repository 기본값(`purge_sources=True`)은 그대로라 직접 호출은 예전처럼 원천을 정리한다.

**재시도와 연기.** lock/문장 상한·deadlock(57014·55P03·40P01)에 진 batch는 rollback되고 같은
위치에서 2·4·8초 뒤 다시 시도한다(모두 4회, 위치 하나에 최대 약 54초). 57014도 재시도하는 이유:
수집 문장(L5)과 달리 이 batch는 짧고 멱등이며, n150처럼 디스크 대기가 몰리는 순간에 한 번 넘긴 문장은
몇 초 뒤 다시 들어갈 수 있다. 그래도 지면 앞 batch의 commit은 그대로 두고 그 단계를 멈춘다.

- 포인터: `pointers_deferred`. 이번 실행은 **만료 일자를 떼지 않는다.** 남은 포인터가 가리키는 fact를
  떼어 내면 그 포인터가 fact 없이 남기 때문이다(0052 전에는 FK 검증이 그 포인터를 상한 없는 DELETE로
  지웠다. 지금은 FK가 없고 쓰는 쪽이 이 순서를 지킨다, ADR-109). 그 날들은 할 일을 못 한 것으로 표시되고(`partitions_deferred`) 다음 밤에도 못 하면
  overdue → `partial`/`failed`다. 이미 떼어 둔 표의 DROP은 계속한다. `failed`의 Failure 설명에 포인터
  연기가 원인이었음을 덧붙인다. 포인터 표는 실행마다 처음부터 읽는다(만료 일자를 떼기 전에 끝까지
  해야 하므로).
- 원천: `sources_deferred`. 진 batch의 시작 위치가 `sources_resume_after`가 되어 다음 실행이 그
  batch부터 다시 한다. 원천에는 파티션 표시가 없으므로 Dagster asset이 연기가 이어진 실행 수
  (`sources_deferred_runs`)를 같은 실행 기록으로 넘기고, **연속 2회 이상이면 `partial`**이다
  (`SOURCES_DEFERRED_PARTIAL_RUNS`). 연기가 없는 실행에서 0으로 돌아간다.
- 첫 연기는 실행 상태 `deferred`다. asset은 두 연기를 경고 로그로도 남긴다(metadata에 지운 수·연속
  횟수·위치가 나간다).

**예전과 달라진 점.** 예전에는 한 DELETE가 한 transaction이라 원자적이었다. 이제 batch 사이에 다른
transaction이 끼어든다: 같은 advisory lock을 try로 잡는 단기예보 정리 batch, 운영자 DEFAULT 교체,
수집. 지우는 조건은 각 batch의 DELETE가 다시 평가하므로 그 사이 수집 CAS가 더 새 판으로 옮긴 포인터는
지우지 않는다. 특보 이벤트 정리(`purge_alert_events`)는 바꾸지 않았다(표가 작고 31일 보존). 원천
정리보다 먼저 자기 transaction에서 끝낸다.

## L5 수집 transaction의 문장·유휴 상한

`_set_ingest_write_limits`가 원천·fact를 게시하는 transaction(`ingest_batch`·`ingest_skip_locked`·
`publish_and_finish`)에 `set_config(..., true)`로 두 상한을 건다. transaction이 끝나면 연결 설정으로
돌아가고, 연결·role에 이미 더 엄격한 값이 있으면 그 값을 둔다.

- **문장 하나 300초**(`INGEST_STATEMENT_TIMEOUT_MS`). 보고서 권고는 30초였다. 그러나 odroid의 KMA
  단기예보 게시는 run당 384~441천 fact에 5,539~7,881초(weather PR #286의 14일 운영 Dagster storage
  읽기 전용 조회, 그 PR의 `docs/archive/kma-short-forecast-runtime.md`)라 2,500 fact chunk 하나가 평균 약
  45초(추산)이고, n150 디스크 대기 때는 chunk 하나가 수 분이었다
  (`docs/architecture/dagster-boundary.md`). 30초는 디스크가 밀릴 때 정상 문장을 거짓 실패시켜 몇
  시간짜리 run 전체를 버린다. 300초는 그 최악 chunk 평균(약 150초)의 두 배이고, 계획 회귀로 fact 표를
  훑는 문장이 location lock을 몇 시간 쥐는 일(2026-10-02)을 5분으로 끊는다.
- **문장 사이 유휴 60초**(`INGEST_IDLE_IN_TRANSACTION_TIMEOUT_MS`). transaction 안의 Python 일(원천
  정규화 묶음, export chunk 준비)은 보통 1초 미만이고 provider HTTP와 재시도 휴지는 transaction
  밖이다. 프로세스가 멈추거나 연결이 끊긴 채 lock을 쥔 writer를 서버가 60초 뒤 끊는다.
- 넘기면 재시도하지 않는다(57014·25P03은 lock 경합이 아니다). 그 chunk가 실패하고 앞 chunk는
  남는다(기존 부분 게시 의미 그대로).
- **writer 경로에만.** `_set_ingest_lock_timeout`만 쓰는 export 읽기·lifecycle transaction
  (`ExportLifecycle._transaction`, export heads의 문장 5초 transaction)에는 걸지 않는다. 특보 게시
  (`publish_alert_events`)는 이미 문장 30초를 스스로 걸고 있고 다른 PR(#285)이 같은 함수를 바꾸고
  있어 이번에는 유휴 상한을 넣지 않았다.
- **role 수준 설정은 권하지 않는다.** 보고서는 writer role에 `idle_in_transaction_session_timeout`을
  권했지만 지금 API·Dagster·migration이 같은 role이다. role에 걸면 export freeze 같은 읽기
  transaction도 끊긴다. 전용 writer role을 나누기 전까지는 위 transaction 단위 설정으로 대신한다.

## L6 재수집 판정의 payload 미적재

`_record_source_session`의 기본키 조회(`session.get`)와 identity 조회, `_resolve_fact_session`의
기본키 조회에 `defer(SourceRecordRow.payload)`를 준다. 판정은 identity 열(`provider`·`dataset_key`·
`source_entity_type`·`source_entity_id`·`raw_payload_hash`)과 `fetched_at`만 쓴다. 배치 원천
prefetch는 이미 payload를 빼고 있었다. 새 원천의 INSERT는 그대로 payload를 쓴다.

## L7 migration 기본 lock_timeout

`alembic/env.py`의 engine이 `connect_args`(`kortravelweather.migration_limits.migration_connect_args`)로
`-c lock_timeout=5s`를 준다. 시작 옵션은 그 연결의 기본값(reset 값)이 되므로 migration 자신의 설정이
늘 우선한다.

- `SET LOCAL lock_timeout`·`set_config(..., true)`는 그 transaction에서 이긴다.
- `SET lock_timeout`(0012의 `SET lock_timeout = 0` 포함)은 그 연결의 남은 migration에 간다. 새 DB에서
  0012부터 한 번에 올리면 0013 이후는 상한 없이 돈다(경합이 없는 새 DB라 그대로 둔다).
- `SET LOCAL lock_timeout TO DEFAULT`(0017)·`RESET`은 서버 기본(0)이 아니라 이 5초로 돌아간다. 0017의
  주석이 말하는 "세션 자신의 값"이 바로 이것이다.
- 0022·0032~0043의 "현재 값과 상한 중 더 엄격한 값" 규칙은 5초가 더 엄격하면 5초를 쓴다. 이 규칙의
  상한이 5초보다 큰 것은 0022(30초)뿐이고 운영 DB에는 이미 적용됐다.
- 운영자 설정은 그대로 산다. libpq는 `options` 인자가 있으면 `PGOPTIONS` 환경변수를 읽지 않으므로
  `migration_connect_args`가 기본값 → `PGOPTIONS` → URL의 `options` 순서로 직접 이어 붙인다. 같은
  설정을 여러 번 주면 뒤의 값이 이기므로 `PGOPTIONS`나 URL로 준 `lock_timeout`·`search_path`가 이
  기본값보다 우선한다(URL이 환경변수를 이기는 것은 libpq 자신의 순서와 같다).
  `tests/test_marker_migration_guard.py`의 다른 schema 우선 시험이 `PGOPTIONS`로 `search_path`를
  바꾸므로, 그 시험과 `test_migration_lock_timeout.py`가 migration 연결에 그 값이 실제로 있는지 확인한다.

**재시도 헬퍼는 표준화하지 않았다.** 지금 있는 것은 0012의 짧은 `lock_timeout`·30회 재시도,
`default_partition._with_lock_retries`(운영자 DEFAULT 교체), `partitions.lock_for_partition_ddl`
(0017·야간 유지보수와 같은 lock 순서)다. 대상 표·lock 순서·실패 뒤 처리(멱등 재실행인지, 버전 미기록으로
다음 배포에 맡기는지)가 서로 달라 하나로 묶으면 각 migration의 근거를 지운다. 새 migration은 다음을 따른다.

1. 기본 5초로 충분하면 아무것도 하지 않는다. 넘기면 migration이 실패하고 배포가 멈춘다.
2. 더 기다려야 하면(예: `CREATE INDEX CONCURRENTLY`가 긴 수집 transaction을 기다리는 단계) 그
   transaction이나 autocommit 블록에서 명시적으로 늘리고, 끝나면 `RESET`이나 이전 값으로 되돌린다.
3. 짧게 물러나 다시 시도해야 하는 DDL은 0012처럼 멱등 문장(`IF NOT EXISTS`)과 짧은 상한·유한 횟수로 쓴다.

## 검증

로컬(Windows 개발 PC, WSL docker `postgres:16` 전용 컨테이너)만 확인했다. 운영 batch 시간·수집 문장
시간 분포는 재지 않았다.

- `tests/test_history_purge_batches.py`: batch마다 advisory lock → 문장 10초 → lock 1초 순서와 별도
  commit, `:after` 이어 읽기, 지우지 않는 보존 후보가 위치를 멈추지 않음, 잠긴 포인터에서 연기되면
  앞 batch는 남고 만료 일자는 붙은 채 다음 실행이 지움, 원천 batch의 57014 연기와 앞 commit 보존 및
  진 batch 위치에서 다음 실행이 이어 지움, 예산 0이면 batch 하나 뒤 멈추고 위치를 넘겨 세 실행에 걸쳐
  끝까지 읽음(run 연결 원천은 남음), 빈 위치 거절, 다른 SQL 오류는 그대로 실패, 후보 조회가 기본키
  순서(정렬 없음)로 가능함.
- `tests/test_ingest_write_limits.py`: 세 writer 경로의 상한(`5min`·`1min`)과 transaction 뒤 원복,
  더 엄격한 연결 설정 유지, export 쪽 `_set_ingest_lock_timeout`은 상한 없음, 유휴 writer가 25P03으로
  끊겨 commit되지 않음, 느린 문장이 57014로 한 번만 실패.
- `tests/test_replay_source_payload.py`: 같은 키 재수집·새 키 같은 원문(identity 조회)·원천 키 없는
  fact의 대체 원천 재조회에서 `weather_source_records` SELECT에 payload 열이 없음. `defer`를 빼면
  실패함을 로컬에서 확인했다.
- `tests/test_migration_lock_timeout.py`: 연결 옵션과 `PGOPTIONS`·URL 순서, `SET LOCAL`·`TO DEFAULT`·
  `RESET` 우선순위, 빈 schema에서 `alembic upgrade head`가 실제로 여는 연결의 `lock_timeout`이 5초이고
  `PGOPTIONS`의 `search_path`도 남음(시험 순서와 무관).
- `packages/kor-travel-weather-dagster/tests/test_retention_status.py`: 두 연기 값이 `deferred`·metadata로,
  원천 연기 연속 2회는 `partial`이고 끊기면 0, 원천 위치와 연기 횟수가 실패한 실행을 지나서도 실행
  기록(ephemeral Dagster instance)으로 다음 실행에 넘어감.
