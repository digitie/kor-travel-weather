# `weather_current_values` 색인 비대 정리 runbook

운영자 단계다. 코드 배포·migration이 하지 않는다. 언제 하는지·무엇을 확인하는지·되돌리는 법을 적는다.

## 왜

`weather_current_values`(현재값 포인터)는 수집 batch마다 행의 `value_id`·`known_at`을 새 revision으로
옮긴다. 둘 다 색인 열이라 UPDATE가 HOT이 되지 못하고 **매번 모든 색인에 새 항목**을 쓰며, 옛 항목은
vacuum이 지울 때까지 남는다. 그래서 heap보다 색인이 먼저 부푼다.

2026-12-03 odroid(읽기 전용 조회):

| | 값 |
| --- | --- |
| 살아 있는 행 | 740만 |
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

## 무엇을

`REINDEX INDEX CONCURRENTLY` — 쓰기·읽기를 막지 않고 새 색인을 지은 뒤 바꿔 끼운다. 한 번에 하나씩.

순서(큰 비대·잦은 쓰기 먼저):

1. `ix_weather_current_values_location_current`
2. `uq_weather_current_values_logical_point`
3. `ix_weather_current_values_location_target`
4. `weather_current_values_pkey`
5. `ix_weather_current_values_known_at_value`
6. `ix_weather_current_values_marker_forecast`
7. 나머지(`marker_current`·`alert_lookup`·`marker_provider_*`·`provider_marker`)

migration 0049 뒤라면 `ix_weather_current_values_location_style_target`(2.9 GB, `idx_scan` 0)은 이미
없다 — 다시 짓지 않는다.

## 언제

- **디스크**: 짓는 동안 그 색인 크기만큼 더 필요하다(새 색인은 비대 전 크기라 원래보다 작다). 가장 큰
  `location_current`도 2 GB 안팎이면 된다. 시작 전 `df -h`로 PG 볼륨 여유가 10 GB 이상인지 본다.
- **시간대**: 단기예보 run(약 3시간마다 2시간)과 겹치지 않는 창이 가장 좋다. `CONCURRENTLY`는 쓰기를
  막지 않지만 표를 두 번 훑고 끝에서 열린 transaction이 끝나기를 기다린다. 겹치면 둘 다 느려질 뿐
  틀리지는 않는다. 진행 중 run은 `SELECT dataset_key, started_at FROM weather_sync_runs WHERE
  status = 'running'`.
- **예상 시간**: odroid(eMMC·CPU 포화)에서 색인 하나에 수 분~수십 분. 처음 하나로 재고 나머지를 정한다.

## 어떻게

공용 PG에 앱 계정이 아니라 관리자 계정으로 접속한다(odroid `kor-travel-shared-postgres`, DB
`kor_travel_weather`). 세션마다:

```sql
SET statement_timeout = 0;          -- REINDEX가 한 문장이다
SET lock_timeout = '5s';            -- 끝의 짧은 잠금이 오래 막히면 포기한다
SET maintenance_work_mem = '256MB'; -- 기존 서버 값과 같다. 더 키우지 않는다(RAM 7 GB)

SELECT pg_size_pretty(pg_relation_size('ix_weather_current_values_location_current'));
REINDEX INDEX CONCURRENTLY ix_weather_current_values_location_current;
SELECT pg_size_pretty(pg_relation_size('ix_weather_current_values_location_current'));
```

진행: 다른 세션에서 `SELECT phase, blocks_done, blocks_total, tuples_done, tuples_total FROM
pg_stat_progress_create_index;`

### 실패했을 때

`lock_timeout`·취소·연결 끊김으로 멈추면 `_ccnew`(새로 짓던 것)나 `_ccold`(바꿔 끼운 뒤 지울 옛것)
이름의 **INVALID 색인**이 남는다. 쓰기마다 유지 비용이 들므로 지운다.

```sql
SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE i.indrelid = 'weather_current_values'::regclass AND NOT i.indisvalid;
DROP INDEX CONCURRENTLY IF EXISTS ix_weather_current_values_location_current_ccnew;
```

원래 이름의 색인은 그대로 유효하다. 다시 `REINDEX INDEX CONCURRENTLY`하면 된다.

## 확인

전후로 같은 조회를 남긴다(읽기 전용):

```sql
SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)), idx_scan
FROM pg_stat_user_indexes WHERE relname = 'weather_current_values' ORDER BY 2 DESC;
SELECT pg_size_pretty(pg_indexes_size('weather_current_values'));
```

효과는 공용 PG `pg_stat_statements`(kor_travel_geo DB의 `x_extension`)에서 포인터 upsert
(`INSERT INTO weather_current_values AS cv ...`)의 `mean_exec_time`과, 단기예보 job 시간
(`dagster_shared.runs`, `kma_short_forecast_job`)으로 본다. 색인이 다시 부푸는 속도도 몇 주 뒤 같은
조회로 본다 — 빨리 부풀면 이 runbook을 주기 작업으로 올릴지 정한다.

## 결정할 것(이 runbook이 하지 않음)

- **제공처 전용 색인 셋**(`ix_weather_current_values_provider_marker` 2.2 GB,
  `marker_provider_forecast` 1.4 GB, `marker_provider_current` 118 MB): 운영 `idx_scan`이 0인데 유지로만
  블록 3,530만 개를 읽었다(색인 읽기의 약 12%). 공개 API `markers?provider=`(제공처 필터) 조회를 위치·
  제공처 prefix로 묶는 색인이라 시험 상한(`test_provider_filter`, `test_marker_metric_batch_work` — 60개
  위치 generic plan 360행)이 걸려 있다. 지우면 그 조회는 위치 하나의 현재값 전체를 읽는다(시험에서
  28,800행). 그 필터를 쓰는 소비자가 없다고 정하면 지우는 migration을 따로 낸다.
- **`weather_values`의 `uq_weather_values_identity`**: 일별 파티션마다 가장 큰 색인(2026-12-02 1.38 GB,
  파티션 색인 합의 약 절반)이고 모든 파티션에서 `idx_scan` 0이다. 열이 `value_id`
  (`WeatherValue.identity_key` = 같은 열의 sha256)와 같아 기본키 `(value_id, known_at)`가 이미 같은
  중복을 막는다. 지우면 fact `COPY`의 색인 쓰기가 절반 가까이 준다. 다만 분할 표의 제약 삭제는 부모와
  모든 파티션의 ACCESS EXCLUSIVE가 필요하고(수집과의 잠금 순서는 `partitions.lock_for_partition_ddl`),
  "unique key와 upsert를 함께 유지한다"(AGENTS.md)는 규칙을 기본키 hash로 대신한다는 결정이 먼저다.
  `ix_weather_values_dataset_metric`(파티션당 35 MB)도 `idx_scan` 0이다.
