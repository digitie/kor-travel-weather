# ADR-108: fact 중복은 identity hash 기본키 하나로 막는다

- 상태: 채택(소유자 승인 2026-12-04)
- 결정일: 2026-12-04

## 맥락

`weather_values`(일별 분할 fact 표)는 같은 중복을 두 번 막고 있었다. 기본키 `(value_id, known_at)`와
identity 열 9개의 unique 제약 `uq_weather_values_identity`다. `value_id`는 ADR-089 fact 축
`(location, provider, dataset, weather_domain, forecast_style, metric_key, target_at, source_record_key)`의
sha256이고(`WeatherValue.identity_key`), unique 제약의 열은 그 축에 분할 키 `known_at`을 더한 것이다.

운영(odroid, 2026-12-02~03 읽기 전용 측정)에서 그 unique 색인은 일별 파티션마다 가장 큰 색인(약 1.4 GB,
파티션 색인 합의 약 절반)이고 모든 파티션에서 한 번도 읽히지 않았다. fact `COPY`는 단기예보 run DB 시간의
약 21%이고, 행마다 이 색인에도 쓴다.

AGENTS.md는 "동일 identity를 재수집해도 결과가 하나만 남도록 unique key와 upsert를 함께 유지한다"고 한다.

## 결정

- fact 표의 중복 방지는 **기본키 하나**가 맡는다. identity 열 unique 제약은 두지 않는다(migration 0050).
- 이것은 AGENTS.md 규칙의 예외가 아니라 그 규칙을 지키는 방식이다. unique key는 hash 기본키이고, "upsert"는
  쓰기 전에 기존 fact를 찾아 같은 fact면 건너뛰는 append-only 재수집 판정(`_existing_facts_session`)이다.
  - 2026-12-12 보충: 그 조회는 기본키가 아니라 `(source_record_key, known_at)` 쌍으로 원천 색인을 읽고 요청한
    `(value_id, known_at)`만 남긴다. 아래 불변식 1이 있어 결과가 기본키 조회와 같다 — `value_id`가 원천 키를
    hash에 넣으므로 `(value_id, known_at)` 행은 늘 그 원천 키를 열에 갖는다. 조회가 행을 놓쳐도 중복은
    생기지 않는다(기본키가 삽입을 거부해 배치가 실패할 뿐이다). 무작위 hash 기본키의 fact별 leaf 읽기가
    운영 상위 문장이었다(약 44,600초, `docs/journal.md` 2026-12-12).
- 이 동치는 아래 세 불변식에 기대며, 셋 중 하나를 깨는 변경은 identity unique를 되살리거나 같은 보장을 다시
  증명해야 한다.
  1. **hash 입력 = 저장 열.** fact를 쓰는 길은 `_resolve_fact_session` → 삽입 하나뿐이고, 그 길은 hash에 넣은
     정규 `target_at`(UTC 순간)과 `source_record_key`를 그대로 열에 저장한다. 다른 hash 버전이나 `value_id`
     없는 삽입 경로가 없다(`identity_key`는 저장소 첫 commit 이후 바뀌지 않았다).
  2. **행은 바뀌지 않는다.** DB trigger가 UPDATE를 막아 저장 뒤 열과 `value_id`가 어긋나지 않는다.
  3. **기본키가 `(value_id, known_at)`다.** 분할 키가 들어간 것은 unique 제약과 같다.
- 그러면 identity 9열이 같은 두 행은 `value_id`도 같고 `known_at`도 같아 기본키가 거부한다. 반대로 기본키가
  더 거부하는 경우는 sha256 128비트 충돌뿐이다(삽입이 실패할 뿐 중복이 생기지 않는다).

## 검토한 대안

- **그대로 둔다.** 같은 보장을 두 번 사고, 파티션마다 1.4 GB와 COPY 행마다의 색인 쓰기를 계속 낸다.
- **기본키를 identity 열로 바꾸고 `value_id`를 일반 열로.** 외래키(`weather_current_values`)·export·API가
  `value_id`로 fact를 가리키므로 파급이 크고, 기본키 색인이 더 넓어진다.
- **이 결정(hash 기본키 하나).** 불변식이 코드 한 곳(쓰기 길)과 trigger에 있어 시험으로 묶을 수 있다
  (`tests/test_values_identity_drop.py`가 저장된 열로 다시 계산한 hash와 `value_id`를 비교한다).

## 결과

- 일별 파티션마다 약 1.3~1.4 GB, 보존 기간 전체로는 파티션 수 × 그만큼의 디스크가 돌아온다. fact 행당 색인 삽입이
  10 → 9이고 색인 바이트·WAL은 약 절반으로 본다. `COPY` 시간은 10~30% 줄 것으로 추정한다(미측정).
- 쓰기 길을 우회해 `value_id`를 임의로 넣는 시험 fixture·운영 SQL은 identity가 같은 행을 막지 못한다. 운영
  쓰기는 늘 쓰기 길을 거친다.
- 되돌리기(0050 downgrade)는 파티션마다 다시 짓는 일이라 운영 크기에서 시간과 디스크가 많이 든다.
