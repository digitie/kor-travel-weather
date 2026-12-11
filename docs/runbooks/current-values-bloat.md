# `weather_current_values` 색인 비대 정리 runbook

> **0052 뒤(ADR-109)에는 이 runbook의 REINDEX가 필요 없다.** 0052가 표를 HOT 모양(포인터 이동 열이 어떤
> 색인에도 없음, fillfactor 50)으로 다시 지어 포인터 이동이 색인에 새 항목을 쓰지 않는다. 아래는 0052 전
> schema용 기록이다. 배포 절차는 맨 아래 "0052~0055 배포" 절.

운영자 단계다. 코드 배포·migration이 하지 않는다. 언제 하는지·무엇을 확인하는지·되돌리는 법을 적는다.
**효과는 오래가지 않는다**(아래 "다시 부푸는 속도") — 근본 해결은 색인 수를 줄이는 것이고, 이
runbook은 그 결정 전까지의 완화다.

## 왜

`weather_current_values`(현재값 포인터)는 수집 batch마다 행의 `value_id`·`known_at`을 새 revision으로
옮긴다. 둘 다 색인 열이라 UPDATE가 HOT이 되지 못하고 **매번 모든 색인에 새 항목**을 쓰며, 옛 항목은
vacuum이 지울 때까지 남는다. 그래서 heap보다 색인이 먼저 부푼다.

2026-12-03 odroid(읽기 전용 조회):

| | 값 |
| --- | --- |
| 살아 있는 행 | 750만 |
| heap | 1.9 GB(행당 약 270 B — 정상) |
| 색인 12개 합 | **20 GB** |
| 같은 모양 합성 자료로 새로 지은 색인(행 수 비례 환산) | 약 6.7 GB |
| 호스트 RAM / PG `shared_buffers` / `effective_cache_size` | 7 GB / 768 MB / 2 GB |
| 포인터 upsert | 77만 번 × 평균 587 ms = 456,000초/16일(weather DB 문장 시간의 약 1/3) |
| 단기예보 run 중 3분 표본 | 포인터 upsert가 DB 시간의 38%(행당 5.8 ms), fact `COPY`가 21% |
| 색인 블록 디스크 읽기(`pg_statio_user_indexes.idx_blks_read`) | 합 2억 8,700만 블록(8 KB) |

포인터 한 번을 옮기는 비용은 거의 "색인 수 × 그 색인 leaf가 cache에 없을 확률"이다. 색인이 RAM의
몇 배라 대부분 디스크를 읽는다. 큰 색인별 비대(같은 모양 새 색인 대비): `location_current` 4.4 GB(약
3.4배), `uq_..._logical_point` 2.75 GB(약 2.9배), `location_target` 2.38 GB(약 3배),
`known_at_value` 1.34 GB(약 2배).

heap은 정상이라 **`VACUUM FULL`·`pg_repack`은 필요 없다**(둘 다 표 전체를 다시 쓰고, `VACUUM FULL`은
그동안 읽기·쓰기를 모두 막는다. `pg_repack` 확장은 설치돼 있지도 않다). 색인만 다시 짓는다.

## 다시 부푸는 속도 — 기대치

- `known_at_value`는 새로 지은 뒤 약 2.25일 만에 576 MB → 1.34 GB가 됐다(측정).
- `location_current`는 이미 정상 상태(steady state)다: 566,388 page 중 25~32%가 재사용 가능한 빈
  공간이다. 다시 지으면 줄지만 같은 쓰기 패턴이면 그 상태로 돌아간다.
- 그래서 **이득은 며칠~2주 안에 대부분 사라진다**고 본다. 아래 "확인"의 48시간·7일 재측정으로
  실제 속도를 남긴다.
- 근본 해결은 **색인 수를 줄이는 것**이다 — 0049가 하나(2.9 GB), 0051이 제공처 전용 셋(3.7 GB)을
  지웠다.

## 무엇을

`REINDEX INDEX CONCURRENTLY` — 읽기·쓰기를 막지 않고 새 색인을 지은 뒤 바꿔 끼운다. **창 하나에 큰
색인 하나**.

순서(큰 비대·잦은 쓰기 먼저):

1. `ix_weather_current_values_location_current`
2. `ix_weather_current_values_location_target`
3. `ix_weather_current_values_known_at_value`
4. `ix_weather_current_values_marker_forecast`
5. 나머지 작은 색인(`marker_current`·`alert_lookup`. `marker_provider_*`·`provider_marker`는 0051 뒤 없다)
6. **`uq_weather_current_values_logical_point`·`weather_current_values_pkey`는 수집을 멈춘 drain 창에서만**
   (아래 "unique 색인").

migration 0049 뒤라면 `ix_weather_current_values_location_style_target`(2.9 GB, `idx_scan` 0)은 이미
없다 — 다시 짓지 않는다.

### unique 색인(`uq_..._logical_point`·`pkey`)

포인터 upsert는 `INSERT ... ON CONFLICT ON CONSTRAINT uq_weather_current_values_logical_point`다.
`REINDEX CONCURRENTLY`가 그 arbiter 색인을 바꿔 끼우는 동안 동시에 도는 `ON CONFLICT`와 경합할 수
있다(PostgreSQL minor 버전에 따라 고쳐진 버그가 있다). 그래서 이 둘은 `docs/runbooks/odroid-deploy-drain.md`의
drain처럼 **weather 수집을 모두 멈추고 active run이 0일 때만** 다시 짓는다. 시작 전에
`SELECT version();`으로 PostgreSQL minor 버전을 기록한다.

## 언제 — 금지 시간과 창

시각은 KST.

**하지 않는다:**

- **01:30~05:00**: 매일 이력 정리(`daily_weather_retention`)와 그 backfill이 `weather_values`에 ACCESS
  EXCLUSIVE를 잡은 뒤 `weather_current_values`에 충돌하는 lock을 요청한다. 그 사이에 REINDEX가 끼면
  수집이 멈춘다. 꼭 이 시간에 해야 하면 `daily_weather_retention`과 그 backfill schedule을 먼저 멈춘다.
- **05:45~07:00**도 피한다.
- 배포 drain, Manager의 weather DB dump, codex `apply-when-ready`·`codex-*` timer와 겹치지 않게 한다.
  시작 전 확인:
  - odroid `systemctl list-timers --all | grep -E 'codex-|apply-when-ready'` — 창 안에 도는 timer가 없는지
  - `SELECT pid, application_name, query_start FROM pg_stat_activity WHERE datname = 'kor_travel_weather'
    AND (application_name ILIKE '%dump%' OR query ILIKE 'COPY%TO STDOUT%');` — 0행

**창(단기예보 run 사이, 평균 120분·최대 156분):** 약 **22:20~23:15, 10:35~11:15, 16:00~17:15**.

- 매시 관측·실황(observation·nowcast) schedule은 **멈추지 않는다**(놓친 시각은 다시 받을 수 없다).
- 단기예보는 멈춰도 된다(+1시간·+2시간 backfill이 있다).
- 수집과 겹치는 동안은 `SET max_parallel_maintenance_workers = 0`(병렬 worker가 수집 CPU를 빼앗지 않게).
- **예상 시간**: 큰 색인 하나에 10~30분(A55, load 약 12.6). 첫 번째로 재고 나머지 일정을 정한다.

**디스크**: PGDATA는 NVMe `/mnt/media/kor-travel/pg/pgdata`이고 media·geo와 같은 볼륨이다(2026-12-03 95%
사용, 약 52 GB 남음). 짓는 동안 새 색인 크기만큼(가장 큰 `location_current`도 새로 지으면 2 GB 안팎)
더 쓰고, 정렬이 넘치면 같은 볼륨에 임시 파일을 쓴다(`temp_tablespaces`가 비어 있다). 시작 전:

```bash
df -h /mnt/media/kor-travel/pg/pgdata   # 10 GB 이상 남았는지
```

## 시작 전 점검

```sql
-- 이 표에 autovacuum이 돌고 있으면 기다린다: REINDEX가 시작되면 그 vacuum은 취소되고 13~33분 치
-- 일을 잃는다. REINDEX 동안 이 표의 autovacuum은 건너뛰고, REINDEX의 snapshot은 다른 표의
-- vacuum(xmin)도 붙잡는다 — 긴 REINDEX를 한 창에 몰지 않는 이유다.
SELECT pid, phase, heap_blks_scanned, heap_blks_total FROM pg_stat_progress_vacuum
WHERE relid = 'weather_current_values'::regclass;

-- 앞선 실패가 남긴 INVALID 색인이 없는지(아래 "실패했을 때")
SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE i.indrelid = 'weather_current_values'::regclass AND NOT i.indisvalid;

SELECT version();
```

## 어떻게

공용 PG에 앱 계정이 아니라 관리자 계정으로 접속한다(odroid `kor-travel-shared-postgres`, DB
`kor_travel_weather`). 세션마다:

```sql
SET statement_timeout = 0;                  -- REINDEX가 한 문장이다
SET lock_timeout = 0;                       -- 아래 설명
SET maintenance_work_mem = '256MB';         -- 기존 서버 값과 같다. 더 키우지 않는다(RAM 7 GB)
SET max_parallel_maintenance_workers = 0;   -- 수집과 겹치는 창이면

SELECT pg_size_pretty(pg_relation_size('ix_weather_current_values_location_current'));
REINDEX INDEX CONCURRENTLY ix_weather_current_values_location_current;
SELECT pg_size_pretty(pg_relation_size('ix_weather_current_values_location_current'));
```

`REINDEX CONCURRENTLY`가 표에 잡는 lock은 SHARE UPDATE EXCLUSIVE뿐이고 DML(수집의 INSERT·UPDATE·
DELETE)을 막지 않는다. 단계 사이의 기다림은 그 단계 전부터 열린 transaction이 끝나기를 기다리는
virtualxid 대기인데, 이것도 `lock_timeout`을 받는다 — 짧게 두면 운영 수집(문장 하나 최대 300초) 중에
거의 늘 INVALID로 끝난다. 그래서 `lock_timeout = 0`(또는 수 분)으로 두고 아래로 지켜본다.

진행·막힘(다른 세션):

```sql
SELECT pid, phase, blocks_done, blocks_total, tuples_done, tuples_total, lockers_done, lockers_total
FROM pg_stat_progress_create_index;
-- "waiting for ..." phase가 오래 가면 무엇을 기다리는지
SELECT pid, pg_blocking_pids(pid), wait_event_type, wait_event, state, left(query, 80)
FROM pg_stat_activity WHERE datname = 'kor_travel_weather' AND cardinality(pg_blocking_pids(pid)) > 0;
```

### 실패했을 때

취소·연결 끊김으로 멈추면 `_ccnew`(새로 짓던 것)나 `_ccold`(바꿔 끼운 뒤 지울 옛것) 이름의
**INVALID 색인**이 남는다(번호가 붙을 수 있다: `_ccnew1` …). 쓰기마다 유지 비용이 들므로 **조회 결과에
나온 것 전부**를 지운다.

```sql
SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE i.indrelid = 'weather_current_values'::regclass AND NOT i.indisvalid
  AND c.relname ~ '_cc(new|old)[0-9]*$';
-- 위 결과마다
DROP INDEX CONCURRENTLY IF EXISTS <relname>;
```

원래 이름의 색인은 그대로 유효하다. 다시 `REINDEX INDEX CONCURRENTLY`하면 된다.

## 확인

전, 직후, **48시간 뒤, 7일 뒤**에 같은 조회를 남긴다(읽기 전용):

```sql
SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) AS size, idx_scan
FROM pg_stat_user_indexes WHERE relname = 'weather_current_values'
ORDER BY pg_relation_size(indexrelid) DESC;
SELECT pg_size_pretty(pg_indexes_size('weather_current_values'));
```

효과는 공용 PG `pg_stat_statements`(kor_travel_geo DB의 `x_extension`)에서 포인터 upsert
(`INSERT INTO weather_current_values AS cv ...`)의 `mean_exec_time`과, 단기예보 job 시간
(`dagster_shared.runs`, `kma_short_forecast_job`)으로 본다. 48시간·7일 재측정에서 크기가 원래로
돌아갔으면 이 runbook을 주기 작업으로 올리지 말고 색인 수를 줄이는 결정을 먼저 한다.

## 결정할 것(이 runbook이 하지 않음)

- (결정됨, 소유자 2026-12-04) **제공처 전용 색인 셋**(`ix_weather_current_values_provider_marker` 2.2 GB,
  `marker_provider_forecast` 1.4 GB, `marker_provider_current` 118 MB, 합 3.7 GB)은 0051이 지웠다. 운영
  `idx_scan` 0인데 유지로만 블록 3,530만 개를 읽었다(색인 읽기의 약 12%). 소비자 조사(2026-12-04):
  Map(export만 읽음)·PinVi(`markers`에 `location_id`만)·concierge(호출 없음)는 `markers?provider=`를 쓰지
  않고, **weather 관리 지도** 소스 필터만 `getCompactMarkers(..., providers, kinds)`로 부른다. 소유자는
  선택지 1(색인을 지우고 그 필터가 느려지는 것을 받아들인다)을 골랐다. 그 조회는 남은 색인으로 같은 결과를
  내고 위치의 그 종류 slice를 읽는다 — 시험(60개 위치 × 6 metric × 80 시각) generic plan에서 360행 →
  선택 제공처마다 최대 28,800행(`test_marker_metric_batch_work`의 상한). 종류를 지정하지 않은 공개
  `markers?provider=`도 같은 두 마커 부분 색인으로 (위치, metric) 범위만 읽는다. 셋은 마커 metric(행의 약 22%)에만
  걸린 부분 색인이라 색인 쓰기는 마커 행 8 → 6, 나머지 5 → 5(가중 약 5.7 → 5.2)이고, 큰 이득은 I/O다(색인 블록 읽기
  약 -13.6%, cache 3.8 GB, vacuum 색인 훑기 약 -22%). 포인터 upsert 평균(594 ms)은 약 10% 개선 추정(미측정).
- `ix_weather_values_dataset_metric`(파티션당 35 MB)도 `idx_scan` 0이다.
- (결정됨) `weather_values`의 `uq_weather_values_identity`는 0050이 지웠다 —
  [ADR-108](../adr/108-fact-identity-by-hash-key.md). 배포·되돌리기는 아래 절.

## 0050 배포와 되돌리기(`uq_weather_values_identity` 제거)

배포 전(읽기 전용):

1. 보존 따라잡기([weather-retention-catch-up.md](weather-retention-catch-up.md))를 먼저 끝낸다. 0050과
   따라잡기 run이 같은 fact 트리 lock을 다툰다.
2. 등식 점검 — 어긋난 행이 있으면(종료 코드 1) 배포하지 않는다:
   `docker exec -i kor-travel-weather-dagster-code-server-latest python - < scripts/weather_values_identity_audit.py`
3. 지울 사본의 수와 크기를 기록한다.

   ```sql
   SELECT count(*), pg_size_pretty(sum(pg_relation_size(c.conindid)))
   FROM pg_constraint c JOIN pg_inherits i ON i.inhrelid = c.conrelid
   WHERE i.inhparent = 'weather_values'::regclass AND c.contype = 'u';
   ```
4. Manager dump가 따라잡기·migrate와 겹치지 않게 한다. 0050의 사전 백업은 schema-only
   `pg_dump -s`로 충분하다(행을 바꾸지 않는다).

배포: [odroid-deploy-drain.md](odroid-deploy-drain.md)로 수집을 drain한 뒤 one-shot migrate를 따로 돌린다
(0048 → 0049 → 0050), 그다음 `up -d --no-deps` api·code-server. 0050은 fact 트리 ACCESS EXCLUSIVE를 시도마다
400 ms만 기다리고 300초까지 다시 하며, 잡은 뒤 수십~수백 ms(파티션 색인 파일 unlink·buffer 정리)를 쥔다.
실패하면 아무것도 바뀌지 않았으므로 그대로 다시 migrate한다.

**되돌리기는 앞으로 고친다.** downgrade는 파티션마다 unique 색인을 다시 지어 시간과 디스크(추정 색인 × 2)가
들고, 추정이 1 GiB를 넘으면 `KOR_TRAVEL_WEATHER_0050_DOWNGRADE_FREE_BYTES`(운영자가 `df -B1`로 확인한 PG 볼륨
여유)가 필요량 이상일 때만 진행한다. **이미지만 이전 버전으로 되돌릴 때**는 migrate를 건너뛰거나 먼저
`alembic stamp 0049_current_style_index_drop`을 한다 — 아니면 이전 이미지의 one-shot migrate가 "Can't locate
revision 0050_values_identity_drop"로 실패하고 api·code-server가 시작하지 않는다(`service_completed_successfully`).
이전 코드는 이 제약 없이도 그대로 동작한다(제약 이름에 기대는 코드가 없다).

## 0051 배포와 되돌리기(제공처 전용 포인터 색인 셋 제거)

운영 weather alembic은 이미 `0049_current_style_index_drop`이다. 남은 0050·0051을 **보존 따라잡기 뒤 한 drain 창에서
함께** 돌린다(위 0050 절의 순서: 따라잡기 → 등식 점검 → schema-only dump → drain → migrate만 따로 → `up -d --no-deps`
api·code-server).

- 시작 전: `SELECT relid::regclass FROM pg_stat_progress_vacuum`에 `weather_current_values`가 없어야 한다. 0051의
  `DROP INDEX CONCURRENTLY`가 잡는 SHARE UPDATE EXCLUSIVE는 DML을 막지 않지만 autovacuum(1초 뒤 취소되어 진행분을
  잃는다)·수동 VACUUM·REINDEX·`pg_dump`와 충돌한다. 그쪽이 300초 넘게 쥐면 실패하고, 아무것도 바뀌지 않았으므로
  다시 migrate한다(이미 지운 색인은 건너뛴다). 이 대기는 이 표에 lock을 쥔 transaction만 기다린다(DB 전체 snapshot이
  아니다).
- 디스크: 약 3.7 GB가 돌아온다(`provider_marker` 2.2 GB·`marker_provider_forecast` 1.4 GB·`marker_provider_current`
  118 MB, 2026-12-03 측정). 새로 쓰는 공간은 없다.
- 확인: `SELECT indexrelname FROM pg_stat_user_indexes WHERE relname='weather_current_values'`에 세 이름이 없다.
- 감시: 포인터 upsert(`INSERT INTO weather_current_values AS cv ...`)의 `mean_exec_time`(594 ms, 약 10% 개선 추정),
  `pg_statio_user_indexes` 색인 블록 읽기, 관리 지도에서 소스 필터를 고른 마커 응답 시간(느려지는 것은 받아들인 비용).
- **되돌리기는 앞으로 고친다.** downgrade는 셋을 `CREATE INDEX CONCURRENTLY`로 다시 지어 약 3.7 GB와 같은 양의
  WAL이 든다. 추정 필요량이 1 GiB를 넘으면 `KOR_TRAVEL_WEATHER_0051_DOWNGRADE_FREE_BYTES`(운영자가 `df -B1`로
  확인한 PG 볼륨 여유)가 필요량 이상일 때만 진행한다. **이미지만 되돌릴 때**: 0050 이미지로는 `alembic stamp
  0050_values_identity_drop`, 0050 전 이미지로는 `alembic stamp 0049_current_style_index_drop`을 먼저 하거나 migrate를
  건너뛴다(아니면 one-shot migrate가 "Can't locate revision"으로 실패해 api·code-server가 뜨지 않는다).

## 0052~0055 배포(포인터 표 HOT 모양 ADR-109, fact 색인 정리·요약 covering key ADR-110)

시스템이 내부 시험 단계라 무중단을 목표로 하지 않는다. **0052~0055를 한 창에서 한 번에 올린다** — 0052만 올리고 0054
이후 코드(#345)를 늦게 올리면 그 사이 단기예보 행 정리 job이 포인터 FK 없이 fact를 지워 fact 없는 포인터가 생길 수
있고, #345 코드는 그 포인터를 치우던 야간 조건을 걷어냈다. 그래서 이미지(#343·#345 포함)와 migration을 같은 창에서
배포한다.

**하지 않는다**: 호스트 load average가 수백(2026-12-11 약 400 — `kma_short_forecast_job` 겹침, weather #342 배포가
줄인다)인 동안. 0052 재작성·0054 파티션 색인 빌드가 몇 배 늘어난다. `uptime`이 코어 수의 2배 아래일 때 시작한다.

- **0052**: 한 transaction에서 포인터 표를 새로 쓴다(fact가 있는 포인터만, 위치·대상 시각 순서, fillfactor 50).
  기본키를 논리 지점으로, 색인 6개를 새 모양으로 짓고, 포인터 → fact FK를 지운다. 그동안 **포인터 표에만**
  ACCESS EXCLUSIVE를 쥔다(현재값 읽기·수집이 기다린다). fact 표는 잠그지 않는다.
- **0053**: 0052가 commit된 뒤 자기 transaction에서 fact 표 `ix_weather_values_dataset_metric`을 지운다. fact 표
  트리에 ACCESS EXCLUSIVE를 짧게(색인 파일 unlink) 쥐고, lock 대기는 5초까지다.
- **0054**: fact 표 부모에 `ON ONLY`로 `ix_weather_values_short_forecast_valid`를 만들고 파티션마다 `CREATE INDEX
  CONCURRENTLY` + `ATTACH PARTITION`으로 채운다 — 빌드 동안 fact 읽기·쓰기를 막지 않는다(시작 전에 열린 transaction이
  끝나기를 파티션마다 기다리며, 그 대기 상한은 300초). 모든 파티션이 붙어 새 색인이 유효해진 뒤에야 옛 색인 둘
  (`short_forecast_retention`·`location_time`)을 각각 짧은 transaction으로 지운다(0053과 같은 짧은 ACCESS EXCLUSIVE,
  lock 대기 5초). 중간에 끊기면 그대로 다시 migrate한다(남은 무효 파티션 색인은 지우고 다시 짓는다). 운영 파티션
  8개 × 단기예보 약 350만 행.
- **0055**: 일별 요약 기본키를 `INCLUDE (summary)`로 다시 짓고(표 약 235 MB — 그동안 요약 읽기·쓰기가 기다린다)
  크기 CHECK를 `NOT VALID`로 붙인 뒤 따로 검증·VACUUM한다. migration마다 자기 transaction이라(`alembic/env.py`)
  0055가 lock을 못 잡아도 0052~0054는 되돌아가지 않는다.

1. 보존 정리(01:30~05:00 KST)와 겹치지 않는 **1시간 반 창**. [odroid-deploy-drain.md](odroid-deploy-drain.md)로 수집을
   drain한다. 0052는 lock을 30초, 0053·0054의 DROP·0055는 5초만 기다리고, 못 잡으면 그 revision은 아무것도 바꾸지 않고
   실패한다 — 그대로 다시 migrate(끝난 revision 다음부터 이어 간다).
2. 디스크: 새 표(약 5 GB, 운영 915만 행 × fillfactor 50) + 정렬 임시 파일 + WAL(새 표·색인 약 8~10 GB, 공용
   인스턴스 `max_wal_size` 2 GB라 도중에 checkpoint가 몇 번 강제된다)만큼 여유. 끝나면 옛 표(약 18 GB)가
   돌아온다. `df -h /mnt/media/kor-travel/pg/pgdata`.
3. one-shot migrate만 따로 돌린 뒤 `up -d --no-deps` api·code-server(0051과 같다). **예상 20~50분**(로컬 PG 18
   tmpfs 297만 행 20초를 운영 행 수·Cortex-A55·NVMe·포인터마다 fact 기본키 확인·checkpoint로 늘려 잡은 값,
   재지 않았다). `pg_stat_progress_copy`는 안 보이므로 진행은 `pg_stat_activity`의 `INSERT INTO
   weather_current_values_0052`·`CREATE INDEX` 문장과 `pg_relation_size('weather_current_values_0052')`로 본다.
   0054 진행은 `pg_stat_progress_create_index`로 본다(파티션 하나씩). 0054는 수집을 drain하지 않아도 되지만 0052와
   같은 창에서 이어 돌린다.
4. 확인: `SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname='weather_current_values'`의
   HOT 비율이 다음 단기예보 run 뒤 대부분이어야 한다. `pg_stat_statements`의 포인터 upsert
   (`INSERT INTO weather_current_values AS cv ...`) `mean_exec_time`과 `kma_short_forecast_job` 시간을 전후 비교한다.
   0054·0055 뒤: `ix_weather_values_short_forecast_valid`의 `indisvalid`, 옛 두 색인 없음, `weather_daily_summaries_pkey`
   정의에 `INCLUDE (summary)`. 다음 날 `pg_stat_statements`의 `retained_short_first_keys`(6.3초 기준)·요약 reader
   (143 ms 기준)·`COPY weather_values`(333 ms 기준) 평균. Dagster에 `weather_short_forecast_retention_job` schedule이
   없다(남은 run 이력은 그대로).

**되돌리기**: 이전 이미지를 올리기 **전에** 새 이미지로 `alembic downgrade 0051_provider_pointer_index_drop`을
돌린다. 0055·0054 downgrade가 먼저 돈다 — 0054 downgrade는 옛 두 색인을 부모 색인으로 다시 지어 그동안 fact 쓰기를
막는다(CONCURRENTLY 아님). downgrade가 fact 색인(0053)을 다시 짓고, 포인터 표를 0051 모양(기본키 `value_id`, unique 논리 지점, 색인
6개, `NOT VALID` FK)으로 다시 쓴다(0052와 같은 lock·시간). `alembic stamp`만으로 버전을 맞추면 안 된다 — 0051
이전 코드는 `ON CONFLICT ON CONSTRAINT uq_weather_current_values_logical_point`로 upsert하므로 0052 schema에서는
그 제약이 없어 수집이 실패한다.
