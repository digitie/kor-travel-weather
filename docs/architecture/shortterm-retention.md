# KMA 단기예보의 보존

> 2026-12-11부터 단기예보 fact를 행 단위로 지우는 정리 job은 없다([ADR-110](../adr/110-short-forecast-partition-retention.md)).
> 단기예보 fact도 다른 fact처럼 `known_at` 일자 partition DROP으로만 사라진다. 이 문서는 그 뒤에 남은
> 단기예보 고유 규칙의 정본이다. 행 정리 job(2026-10-16~12-11)의 구현·운영 기록은 git 이력과
> `docs/reviews/2026-10-17-weather-short-forecast-initial-purge.md`에 있다.

## 범위와 판정

대상은 provider=`python-kma-api`, dataset_key=weather_domain=`kma_short_forecast`, forecast_style=`short`다
(`retention.SHORT_FORECAST_PREDICATE`). 초단기·중기·실황과 다른 provider는 포함하지 않는다.

판정 경계는 대상시각 `valid_at`이 현재보다 6시간 넘게 지났는지다(`short_forecast_cutoff`). 발표 시각
(`issued_at`)이나 수집 시각(`known_at`)의 나이로 판정하지 않는다. 경계와 같은 행과 미래 예보는 "보존 대상"
(`retained_short_forecast`)이다. timezone-aware 입력만 허용하고 UTC로 비교한다.

## 경로별 규칙

| 경로 | source | 규칙 |
| --- | --- | --- |
| 수집·재수집 | `repository._ingest_batch_session` / `retention.expired_short_forecast` | 대상시각이 6시간 넘게 지난 단기예보는 새 fact도 replay projection도 저장하지 않는다. source/raw는 보존한다 |
| 전역 일별 정리 | `repository.purge_expired_history` / `_detach_expired` / `_drop_detached` | 보존 대상 단기예보를 가리키는 포인터는 남기고, 보존 대상 fact가 남은 partition은 DDL을 보류한다(표 lock 전 검사·lock 뒤 짧은 재확인) |
| 수동 DEFAULT 부분 정리 | `default_partition.purge_expired_rows` | 같은 보존 대상 fact와 포인터를 삭제 대상에서 제외한다 |
| 수동 DEFAULT 전체 교체·잔여 DROP | `default_partition.swap_default` / `drop_old_default` | 테이블 잠금 후 보존 대상 fact 존재 검사, 있으면 작업 거절 |

지난 대상시각의 단기예보 revision은 그 revision을 받은 날의 partition이 보존 기간
(`KOR_TRAVEL_WEATHER_RETENTION_DAYS`, 운영 7일)을 넘길 때 함께 사라진다. revision 이력을 직접 읽는 fact
경로(`timeline(include_revisions=True)` 등)는 보존 기간 안의 지난 revision을 본다.

지난 대상시각의 단기예보 **포인터**는 야간 포인터 정리(`pointer_purge_sql`의 둘째 조건 — 대상시각이 6시간 넘게
지난 단기예보 포인터, 포인터 열만 본다)가 지운다. 그래서 대상시각 6시간 뒤부터 다음 야간 정리까지(길어야 하루
남짓) 포인터를 읽는 현재값 경로(지난 구간 `timeline`, 위치별 LIMIT 꼬리의 `latest_values`, `prefer_current`의 예보
fallback)가 지난 단기예보를 고를 수 있다([ADR-110](../adr/110-short-forecast-partition-retention.md) "결과").

## partition 보존 검사

partition 보존 검사는 `EXISTS (… 단기예보 … AND valid_at >= :short_cutoff)` 하나이고, 좁은 부분 색인
`ix_weather_values_short_forecast_valid` `(valid_at) WHERE <단기예보 조건>`을 읽는다(0054). 조회는 기존
`statement_timeout`과 5초 중 더 작은 문장 예산을 쓴다. 0(무제한)이면 5초로 제한하며 성공 후 기존 설정 원문을
복원하므로 후속 DDL 예산은 바꾸지 않는다. 확정 False일 때만 DDL을 허용한다. timeout·DB 오류·NULL은 삭제
허가로 바꾸지 않는다. 보존된 일별 partition은 `partitions_retained_short_forecast`로 따로 보고한다. partition
전체가 더 오래 남으므로 그 안의 다른 product도 함께 남는다.

야간 일별 정리의 검사 순서(2026-11-24, Map 호출 검토 L1·L2):

- `_detach_expired`: 검사를 표 lock 전에 한 번(5초 상한) 한다. 그 날 파티션의 ACCESS SHARE만 잡으므로
  수집·읽기를 막지 않고, 보존 대상이면 표 lock 없이 끝난다. ACCESS EXCLUSIVE를 쥔 뒤에는 같은 조회를
  `PARTITION_RECHECK_STATEMENT_TIMEOUT_MS`(300ms) 상한으로 한 번 더 한다. 두 조회 사이에 같은 날짜로 보존할
  단기예보가 commit되면 이 재확인이 잡아 DETACH를 거절한다. 재확인이 상한을 넘기면 DDL 없이 rollback하고
  lock 경합에 진 시도처럼 다시 시도하거나 다음 실행으로 연기한다(`partitions_deferred`, 실패 아님).
- `_drop_detached`: 떼어낸 표에는 수집이 쓰지 않는다. 그 표만 SHARE로 잠가 쓰기를 막은 뒤 참조 표 ACCESS
  EXCLUSIVE 전에 한 번만 조회한다.

## 늦은 미래 응답의 재입장

원 known_at이 DEFAULT 또는 실제 dated partition에 수용되면 그대로 저장한다. 원 fact가 없고 그 clock이
retention gap으로 수용 불가하면 보존 대상 단기예보만 실제 재입장 시각을 known_at으로 사용한다(ADR-072의
좁은 예외). 기존 source의 earliest retained row가 있으면 그 pair가 우선이며, 다음 replay도 같은 pair를
재사용한다. source.fetched_at에 원 canonical clock을 남기고 collected_at/issued_at/valid_at/payload/
source_record_key는 바꾸지 않는다. 현재 재입장 시각 자체도 수용할 partition이 없으면 schema 오류를 숨기지
않고 실패한다.

earliest retained row 조회(`_readmit_retained_short_session`)는 원 source를 이미 가진 재입장 후보만
`value_id`별로 최대 1,000개씩 묻는다. `value_id`는 원천 키를 hash에 넣으므로 같은 `value_id`의 행은 모두 그
원천을 인용하고, 그 `known_at`은 원천의 첫 수신 시각(`fetched_at`) 그대로거나 그 뒤의 재입장·재수집
시각이다. 그래서 조회를 `known_at ∈ [묶음의 가장 이른 첫 수신 시각, 배치 시각 + 1시간]`으로 좁혀 그 범위의
partition만 읽는다. 범위가 없던 때는 날짜 partition 전부(운영 16개)의 기본키를 1,000번씩 찾았다
(2026-11-17~12-11 odroid 8,812번 × 평균 6.3초, 결과는 늘 0행 — 대개 한 원천을 여러 위치 chunk가 나눠 쓸 때
뒤 chunk의 새 fact다).
