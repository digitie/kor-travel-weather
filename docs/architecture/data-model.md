# Data model

## 산불위험예보 (`0074_wildfire_risks`)

- `weather_wildfire_risks`는 시군구 코드마다 한 행이다. 최근에 받은 지금 분석과 약 나흘치 예보를 대상 시각 순서로 `forecasts`에 담는다. `analysis_at`은 예보를 뺀 응답(`excludeForecast=1`)을 따로 받아 정한 그 시군구의 분석 시각이다. 시각만 보고는 분석과 예보를 가릴 수 없어 추측하지 않고, 확실하지 않으면 비운다. 위치 좌표가 없는 자료라 `weather_locations`와 `weather_values`에는 넣지 않는다.
- 원문, 표, 수집 성공 기록은 한 transaction이다. 줄 수가 `totalCount`와 다르거나, 시군구 코드가 없는 줄이 있거나, 쓰지 못할 시군구가 열에 하나를 넘으면 통째로 거절하고 이전 값을 둔다. 명세와 달라 뺀 곳, 옛 줄만 온 곳, 저장돼 있는데 오지 않은 곳을 더해서 센다. 분석을 정하지 못한 시군구가 절반을 넘을 때도 거절한다. 원문은 `weather_source_records`에 회차당 한 건으로 남긴다.
- 원천이 몇 달 전 줄을 섞어 보낸다(2027-01 울릉군). 12시간 넘게 지난 대상 시각은 저장하지 않는다. 이번에 빠진 시군구는 이전 행을 5일까지 두고, 수집 시각으로 오래된 값임을 알 수 있다.
- 시군구 하나만 이상하면 그 시군구만 빼고 이전 행을 둔다. 지수가 0~100이고 최소 ≤ 평균 ≤ 최대인지, 등급 비율의 합이 100(반올림 오차 2)인지, 이름과 시각이 있는지, 전국에 있는 예보 시각이 빠지지 않았는지 본다. 갱신이 이르거나 늦어 예보 기간이 다른 시군구는 자기 기간 안만 견준다. 받지 못한 시군구(저장돼 있는데 옛 줄만 온 곳도 든다)와 까닭을 성공한 run의 기록(`weather_sync_runs.error`)과 metadata에 남기고 보충 회차가 다시 받는다. 같은 시각이 두 번 왔고 값이 다르면 평균, 최대 순서로 더 위험한 쪽을 쓰고 그 수를 남긴다. 분석 시각에는 예보를 뺀 응답의 줄을 쓴다.
- 위치는 저장된 주소의 10자리 법정동 코드로 잇는다. 도로명 주소가 있는 위치는 그 칸에 7자리 도로명 코드가 들어 있어 쓰지 않고, 시도와 시군구 이름이 둘 다 같은 곳에 잇는다. 좌표로 주소를 찾지 못한 위치는 특보와 같이 원천 주소나 확인된 표의 시군구에 잇는다([규칙](pinvi-alert-events.md)). 예보가 시 하나로 주는 일반구는 그 시에 잇고, 이웃 군의 코드에는 잇지 않는다. 이은 수, 이름으로 이은 수, 주소 없이 이은 수, 못 이은 수를 수집 run의 metadata에 남긴다.

## 외부 읽기 키 (`0073_public_api_keys`)

- [0073](../../alembic/versions/0073_public_api_keys.py)이 공용 저장소의 표 세 개를 만든다. `weather_public_api_keys`는 UUID, 지문·끝자리, 공개 권한, 만료·한도·사이트, 발급·폐기 이력을 저장한다. 발급 원문은 저장하지 않는다. 기상 공급자 키와 별개다.
- `weather_public_api_keys_counters`는 재기동 뒤에도 이어 쓸 분·일별 계수, `weather_public_api_keys_usage`는 키·한국 날짜·경로 틀별 허용·제한 횟수다. 야간 이력 정리에서 오늘보다 90일 넘게 오래된 사용량만 지운다. 날씨 자료의 보존 기간을 적용하지 않는다.
- 발급·수정·폐기와 `weather_admin_audit_events` 기록은 같은 트랜잭션이다. 원문·지문은 감사 대상에서 제외한다. 이력이 있으면 자동 downgrade를 중단한다. [실행 권한과 복귀 조건](../integration-map.md#외부-기상-조회-전환)을 따른다.

## 특보구역 상태와 위치 대응 (`0072_alert_states`)

- `weather_alert_events`는 관측한 발표다. `weather_alert_states`는 구역과 특보 종류마다 한 행을 두고, 발표 순서대로 접은 결과와 근거 관측을 저장한다. 정정과 취소는 같은 발표 식별자 안에서 처리한다. 미래의 해제는 종료 시각부터 반영한다.
- `weather_location_alert_areas`는 위치·구역을 키로 둔다. 좌표가 일치하는 주소나, 그것이 없을 때 원천 주소와 확인된 표에서 얻은 근거와 대응표 버전을 함께 보존한다. 대응을 확인하지 못한 위치는 구역 행을 임의로 만들지 않는다.
- 발표 게시와 상태 갱신은 같은 트랜잭션에서 처리한다. 재구성에는 `rebuild_alert_states(session)`을 쓴다. 호출자가 커밋하거나 되돌린다. 조회 시각마다 달라지는 예정·만료 여부는 읽을 때 계산한다.
- 위치 좌표·활성 여부나 역주소가 바뀌면 같은 트랜잭션에서 이전 연결을 지운다. 변경 추적용 표 `weather_alert_area_pending`에 처리할 위치를 남겨 수집할 때마다 전체 위치를 다시 계산하지 않는다. 기존 매시 수집과 복제 행은 유지한다. [조회 계약](pinvi-alert-events.md)을 참조한다.

## 저배율 대표 위치 참조 (`0040_region_locations`)

`weather_region_locations`의 PK는 `(level, region_key)`이며, 실제 `weather_locations`의 FK·주소 좌표 키·
위치 수정 시각과 지역 라벨·멤버 수를 저장한다. 기상값·원본·영구 통계와 구분되는 파생 캐시다.
`weather_region_projection_states`의 global 행은 계산 시각과 전체 게시 행 수를 보존한다.
재계산은 자체 비대기 writer lock과 단일 transaction으로 게시하고, 읽기는 같은 snapshot에서
현재 위치/주소와 대조한다. 참조 불일치나 미준비는 기존 전체 위치 조회로 돌아간다.
[읽기 계약과 한계](../reports/2026-11-13-region-location-read-model.md).

## Location

`weather_locations.location_id`는 consumer가 참조하는 안정적인 catalog key다.
좌표는 WGS84 범위(대한민국 33–43N, 124–132E), `nx`/`ny`는 KMA grid다. admin은
삭제하지 않고 `enabled=false`로 비활성화한다. 이미 fact가 있는 location의 좌표/grid
변경은 과거 fact 의미를 바꾸므로 API가 거부한다.

## Source lineage

`weather_source_records`에는 provider 응답 전체(raw rows와 endpoint/request metadata)를
canonical JSON과 SHA-256으로 저장한다. 같은 `source_record_key`의 payload/메타데이터
변경은 충돌로 거부한다. `weather_sync_run_sources`가 실행과 응답을 다대다로 연결하므로
replay도 원본 lineage를 잃지 않는다.

## Fact identity and time axes

ADR-089 축은 `(location, provider, dataset, weather_domain, forecast_style, metric_key,
target_at, source_record_key)`다. `value_id`는 이 축의 hash이며 source response 수정은
새 key로 append된다. 중복은 기본키 `(value_id, known_at)` 하나가 막는다 — 같은 열의 unique 제약은
0050이 지웠다([ADR-108](../adr/108-fact-identity-by-hash-key.md)). `issued_at`, `valid_at`, `observed_at`은 provider 원본 시각이고
`known_at`은 수신 시각이다. public latest/timeline은 logical target별 최신 revision 하나를
선택하며 `history=true`일 때만 모든 revision을 반환한다.

`weather_values`와 `weather_source_records`는 PostgreSQL DB trigger로 UPDATE/DELETE를 막는다.
PostgreSQL `timestamptz`가 timezone-aware 값의 저장·조회 기준이다.


KMA 단기예보의 미래·최근6시간 값은 원 fact가 없고 원 clock이 retention gap으로 저장 불가한
경우에만 재입장 시각을 known_at으로 사용한다. source.fetched_at으로 원 clock을 복원할 수 있고
collected_at/issued_at/valid_at/payload/lineage는 불변이다. 정상 DEFAULT 첫 입장과
이미 보유한 최초 복합키는 유지한다. 자세한 예외는 [ADR-072](../adr/072-weather-bitemporal.md)를 따른다.

fact는 행 단위로 지우지 않는다. KMA 단기예보도 다른 fact처럼 `known_at` 일자 partition DROP으로만 사라진다
([ADR-110](../adr/110-short-forecast-partition-retention.md), [단기예보 보존](shortterm-retention.md)).

fact 색인(0054 기준, partition마다): 기본키 `(value_id, known_at)`, 위치 앞 열 `(location_id, target_at,
known_at)`, 마커 두 개(`marker_lookup`·`marker_observed`, 부분), 특보(부분), 원천 인용 `(source_record_key)`
(원천 정리의 인용 확인·FK), 단기예보 보존 검사 `(valid_at)`(부분). 2026-12-11 odroid에서 `idx_scan`이
0이거나 partition 수명 동안 수십 번이던 `(dataset_key, metric_key)`(0053)·`(location_id, valid_at,
observed_at)`(0054)과 단기예보 행 정리 keyset 색인(0054)은 지웠다.

## 일별 요약 (`weather_daily_summaries`, 0055)

위치·날짜·구간마다 요약 `summary`(작은 고정 모양 JSON)와 시간별 winner `hourly_winners`(평균 약 1 KB)를
둔다. 기본키 `(location_id, date, slot) INCLUDE (summary)` — reader(export W5·상세 fallback)는 위치 묶음 ×
날짜 범위의 `summary`만 읽으므로 index-only scan이다. 같은 날 행을 여러 번 다시 쓰는 표라 autovacuum 문턱을
2%로 낮춰 visibility map을 자주 채운다. 요약 JSON은 2,000 B 상한(`export_daily.SUMMARY_MAX_BYTES`, 같은 값의 CHECK)
안에서만 쓴다 — 기본키 색인 항목 상한(2,704 B)을 넘으면 upsert가 실패하기 때문이다(넘으면 제공처 목록을 줄인다).
그날 다시 쓰인 행은 vacuum 전까지 heap을 다시 읽으므로 로컬 측정(vacuum 직후)의 이득은 상한이다.

## 현재값 포인터 (`weather_current_values`, 0052)

논리 지점(위치·제공처·dataset·domain·형식·metric·대상 시각)마다 최신 fact revision 하나를 가리킨다.
기본키가 그 논리 지점이고, 가리키는 판은 `value_id`·`known_at`·`source_record_key` 세 열이다. 수집은 fact를
쓴 같은 transaction에서 compare-and-set upsert로 포인터를 더 새 판으로만 옮긴다(같은 판이나 옛 판은 쓰지 않는다).

- 세 열은 어떤 색인에도 없다. 그래서 포인터 이동은 HOT update이고 색인에 쓰지 않는다. 표는 fillfactor 50이다.
- 포인터는 fact를 FK로 참조하지 않는다. 가리키는 fact가 있다는 것은 수집(fact 먼저)과 야간 정리(partition을
  떼기 전 만료 포인터 삭제)가 지킨다 — fact는 partition 단위로만 사라진다([ADR-110](../adr/110-short-forecast-partition-retention.md)).
  야간 정리는 대상시각이 6시간 넘게 지난 단기예보 포인터도 지운다(fact는 남는다).
  읽기는 fact가 없는 포인터를 뺀다.
  [ADR-109](../adr/109-current-pointer-hot.md).
- 읽기 색인(위치·선호·대상 시각, 마커 두 개, 특보, 위치·대상 시각)은 대상 시각까지다. revision 동률 깨기는
  Incremental Sort가 한다.
- 야간 포인터 정리는 heap을 TID 범위 batch로 한 번 훑는다(`docs/architecture/write-path-bounds.md` L4).

## 좌표 기반 파생 주소

`0021_reverse_addresses`에서 `reverse_address_entries`와 `reverse_address_control`을 추가한다.
`provider_id`·`target_key` 복합 식별자로 현재 좌표의 주소·행정구역·확인일·다음 갱신일과 오류/backoff를 분리 보관하고,
제어 행은 수동 cycle·커서·만료 lease를 보관한다. 원천 주소·좌표·관리자 설정과 과거 관측은 변경하지 않는다.
달력 6개월 갱신, VWorld 우선·Kakao fallback, 수동 실행과 복구 계약은 [구현 가이드](reverse-address-refresh.md)를 따른다.


## 0039 완료 페이지의 삭제 변경 번호

`weather_page_liveness_epochs`는 불변 plan·공개 generation·현재 head용3행(target_name/epoch)의 파생 검산 표다. 각 대상의 DELETE/TRUNCATE statement trigger와 같은 TX에서 갱신한다. 일반 publication INSERT/UPDATE에는 counter쓰기/잠금이 없으며 원본 행·참조 FK·보존 정책은 바꾸지 않는다. API는 전체 승인 검산 시의 epoch와 재사용 시 epoch/활성 trigger 존재를 비교한다. DROP·DISABLE·불완전 counter는 정상 cache hit로 내보내지 않는다. source 데이터 캐시나 분석 집계 표가 아니며 기간별 원본/영구 통계를 대체하지 않는다. 0039 downgrade는 이 파생 counter/trigger/function만 제거한다.

0039 설치 검산은 PG16/18의 NOT NULL 카탈로그 표현을 정규화한다. 양쪽 모두 attnotnull을 필수로 확인하고 열·PK/CHECK/FK·추가제약의 exact 검산은 유지한다. 매 요청 읽기 proof와 trigger 본문/DDL은 이 호환 보정에서 바뀌지 않는다.
