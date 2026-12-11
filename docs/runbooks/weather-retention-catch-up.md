# weather_values 보존 정리 따라잡기(배포 직후 1회)

2026-12-04 odroid: `weather_retention_job`이 12-03·04 두 밤 연속 만료 partition을 떼지 못해(12-04 run `failed`,
`overdue ['weather_values_20261125']`) 데이터 볼륨이 95%까지 찼다. 이 문서는 수정 배포 직후 Codex가 한 번 돌리는
따라잡기 run과 그 확인 절차다. 원인·수정은 `docs/journal.md` 2026-12-04 "보존 정리가 권한 없는 role에서
autovacuum을 못 알아봄" 항목.

## 원인 한 줄

detach는 `weather_current_values`에 ACCESS EXCLUSIVE를 400 ms까지만 기다린다. 그 시각 그 표에는 retention 자신의 포인터
정리(약 70만 행 삭제)가 깨운 autovacuum이 20~27분 돌고 있었다. autovacuum이면 길게 기다려(3초) deadlock 검사로 취소하는
예외가 있었지만, 공용 PostgreSQL의 앱 role(`kor_travel_weather_app`)은 `pg_read_all_stats`가 없어 autovacuum이
`unknown`으로 보여 그 예외가 한 번도 열리지 않았다(서버 log: 시도마다 `canceling statement due to lock timeout` /
`LOCK TABLE weather_current_values IN ACCESS EXCLUSIVE MODE`, 하루 6번씩).

## 배포(odroid)

- 바뀐 것은 Python core(`kortravelweather.partitions`·`repository`·`models`)와 Dagster 패키지(`retention`·`definitions`)뿐이다.
  **migration 없음**, OpenAPI 변경 없음, env 변경 없음.
- 보존 정리는 Weather Dagster code-server에서 돈다. 최소 배포 = `kor-travel-weather-dagster-code-server-latest` 이미지
  교체. API 이미지는 같은 core를 쓰므로 함께 올려도 되지만 이 수정에는 필요 없다.
- 절차는 [odroid-deploy-drain](odroid-deploy-drain.md) 그대로(긴 run drain → 교체). 01:30~05:00 KST(정규 보존 01:45와
  보충 02:45~04:45)에는 배포하지 않는다 — 보존 run이 중간에 끊기면(`Interrupted`) 그 밤이 통째로 빠진다.

## 배포 전에도 해 볼 수 있는 완화(선택)

지금 코드로도, `weather_current_values`에 autovacuum이 돌지 않는 순간에 보존 job을 손으로 돌리면 detach가 이길
가능성이 높다(12-01·02는 그렇게 성공했다). 그날 밤 포인터 정리가 이미 끝나 새로 지울 포인터가 적으므로 run이 autovacuum을
다시 깨우지도 않는다. 시작 전에 확인한다(관리자 role로, 읽기 전용):

```sql
SELECT relid::regclass, phase, heap_blks_scanned, heap_blks_total FROM pg_stat_progress_vacuum;
-- weather_current_values 행이 없을 때 시작. 있으면 끝나길 기다린다(보통 20~27분).
```

## 배포 직후 따라잡기 run

1. **언제**: 배포 직후 아무 때나, 단 **01:30~05:00 KST 밖**(정규 보존·보충 run과 겹치지 않게. 겹쳐도 advisory lock
   `weather_history_purge`로 직렬화되지만 한 run이 다른 run 뒤에서 기다리며 2시간 상한을 쓴다). 운영자가
   `current-values-bloat.md`의 `REINDEX CONCURRENTLY`를 돌리는 중이면 끝난 뒤에 한다 — 그 문장은 SHARE UPDATE
   EXCLUSIVE를 수십 분 쥐는 client backend라 detach가 물러난다.
2. **무엇을**: Dagster UI(공용 webserver)에서 `weather_retention_job`을 config 없이 Launch. 또는 GraphQL
   `launchRun`(repository location `kortravelweather_dagster.definitions`, job `weather_retention_job`).
3. **예상 시간**: 15~40분. 대부분은 포인터 정리(`pointers_deleted`, 만료 일자 하나에 약 60만~70만 행, batch마다
   commit)다. detach·drop은 일자마다 수 초다.
4. **예상 확보 공간**: 만료 일자마다 약 5 GB(즉시 반환 — DROP은 파일을 지운다). 2026-12-04 낮 기준 cutoff는
   `now() - 7일`이라 `weather_values_20261125`(5,073 MB)·`…26`(5,155 MB) ≈ **10 GB**. 12-05 01:45 정규 run도 졌다면
   `…27`(5,615 MB)까지 ≈ 16 GB.
5. **run이 하는 일**: 만료 일자를 오래된 것부터 하나씩 떼고 지운다. 앞 실행이 표시한 일자(`kortravelweather retention:
   deferred` 주석, 지금 `…25`·`…26`)는 짧은 시도가 모두 지면 lock마다 3초까지 기다리는 시도를 한 번 더 한다 — 그
   사이 지도 reader가 최대 몇 초 줄을 설 수 있다.

## 확인

- run metadata: `partitions_dropped`에 위 일자들, `partitions_deferred`·`partitions_overdue` 빈 목록, `status`는 `ok`
  또는 `deferred`(FK 검증 연기만 남은 경우, 아래). `partition_ddl_losses`가 비어 있지 않으면 그 줄이 진 lock과 차단자 종류다.
- Prometheus: `ktw_oldest_partition_age_days`가 7~8로 내려온다.
- 읽기 전용 SQL:

```sql
SELECT c.relname, pg_size_pretty(pg_total_relation_size(c.oid))
FROM pg_class c WHERE c.relname ~ '^weather_values_[0-9]{8}$' ORDER BY 1;
```

- 호스트: `df -h /mnt/media` 사용 가능 공간이 위 크기만큼 는다.

## 그래도 연기되면

- `partition_ddl_losses`의 차단자 종류로 가른다. `client backend`면 긴 수집 transaction이나 긴 읽기다 — 한 시간 뒤 다시
  Launch한다(단기예보 3시간 주기 run이 도는 동안은 피한다). `unknown`이면 다른 role의 세션(운영자 psql 등)이다.
- 같은 날이 사흘째 남으면 `KorTravelWeather*` 보존 경보와 함께 소유자에게 알린다. 손으로 DDL을 치지 않는다 — 포인터
  정리·단기예보 보존 검사·lock 순서를 건너뛰게 된다.

## 남는 것(이 수정 범위 밖)

- 밤마다 `foreign_key_validation_deferred=True`: 끝의 `VALIDATE CONSTRAINT`가 `weather_current_values` autovacuum을 취소하고
  자신은 10분 상한에 진다. 그 FK는 계속 `NOT VALID`이고, 취소된 autovacuum은 다시 처음부터 돈다. FK 자체를 없앨지(포인터
  정리 + detach 안의 범위 확인으로 대신) 결정이 필요하다 — 그러면 detach가 `weather_current_values`를 잠글 일이 없어진다.
  **→ migration 0052([ADR-109](../adr/109-current-pointer-hot.md))가 그 FK를 지웠다.** 0052 뒤 partition DDL은 포인터 표를
  잠그지 않고 `VALIDATE CONSTRAINT` 단계도 없다(검증할 FK가 없다).
- 하루 fact가 2.0M → 5.1M 행으로 늘었다. 보존이 정상이어도 dated partition 8~9개 × 약 5.5 GB ≈ 45~50 GB에
  `weather_current_values` 22 GB(색인 20 GB)다. 볼륨 여유는 보존 정상화로 하루 약 5 GB씩의 증가를 멈출 뿐, 다른 표 증가는 남는다.
