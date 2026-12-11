# ADR-109: 현재값 포인터는 논리 지점이 키이고 fact를 FK로 참조하지 않는다

- 상태: 제안(PR 검토 중)
- 결정일: 2026-12-11

## 맥락

`weather_current_values`는 논리 지점(위치·제공처·dataset·domain·형식·metric·대상 시각)마다 최신 fact
revision 하나를 가리키는 포인터다(ADR-089). 수집 batch는 같은 transaction에서 fact를 `weather_values`에
쓰고 포인터를 그 fact로 옮긴다(`value_id`·`known_at`·`source_record_key`를 바꾸는 compare-and-set upsert).

0051까지 그 세 열은 기본키(`value_id`), 야간 정리 keyset 색인 `(known_at, value_id)`, 읽기 색인 네 개의 뒤쪽
동률 깨기 열에 들어 있었고, 포인터는 fact `(value_id, known_at)`을 FK로 참조했다. 그래서 포인터 이동은
HOT update가 될 수 없어 매번 색인 8개에 새 항목을 쓰고, 행마다 partitioned fact로 FK 검사를 했다.
2026-12-11 odroid(읽기 전용 조회): UPDATE 9,274만 번 중 HOT 0, 색인 합 약 15.5 GB(heap 2.5 GB, 호스트
RAM 7.6 GB), 포인터 upsert 평균 533 ms × 115만 번 = 612,684초(weather DB 문장 시간의 약 1/3), 포인터 →
fact FK 검사 1억 1,900만 번, 단기예보 정리의 역방향 FK 검사 4,670만 번. KMA 단기예보 run이 2시간 10분~
3시간으로 발표 간격(3시간)을 넘었다. 같은 FK 때문에 야간 partition DDL이 포인터 표에 SHARE ROW
EXCLUSIVE·ACCESS EXCLUSIVE를 잡아야 했다(2026-12-03·04 보존 연기의 원인).

## 결정

- 포인터 표의 기본키는 **논리 지점**이다(예전 unique 제약). `value_id`는 일반 열이다.
- 포인터 이동 때 바뀌는 `value_id`·`known_at`·`source_record_key`는 **어떤 색인에도 넣지 않는다**(키·
  INCLUDE·부분 조건 모두). 그래서 포인터 이동은 HOT update다. 표는 fillfactor로 같은 page에 새 판 자리를
  남긴다.
- 포인터는 fact를 **FK로 참조하지 않는다.** "포인터가 가리키는 fact가 있다"는 쓰는 쪽이 지킨다.
  1. 수집은 같은 transaction에서 fact를 먼저 쓰고 그 fact로 포인터를 옮긴다(fact는 지워지지 않는 한
     바뀌지 않는다, ADR-074).
  2. 단기예보 정리는 fact를 지우는 transaction에서 그 fact를 가리키는 포인터를 먼저 지운다.
  3. 야간 정리는 만료 일자의 partition을 떼기 전에 그 일자를 가리키는 포인터를 지우고, 그 단계를 끝내지
     못한 밤에는 partition을 떼지 않는다.
- 그래도 남는 창이 둘이다. (가) 단기예보 정리가 fact를 지우는 사이 수집이 그 fact를 "이미 있는 판"으로 읽고
  포인터를 옮기는 경합, (나) 야간 정리의 포인터 단계와 partition detach 사이에 그 일자로 쓰인 포인터. 야간
  포인터 정리가 둘을 지운다 — (가)는 "대상 시각이 단기예보 보존 밖이고 fact가 없는 단기예보 포인터" 조건으로
  같은 밤에, (나)는 `known_at` 만료 조건으로 다음 밤에. 0052도 fact가 없는 포인터는 옮기지 않는다.
- 그동안 fact 없는 포인터는 읽기에서 빠지지만(포인터 → fact 조회 결과에 없는 키는 건너뛴다), 위치별 LIMIT이
  fact 조회 전에 걸리므로 한 자리를 차지하고 위치별 "값 있음" 확인에도 잡힌다. 두 창 모두 드물고 길어야 하루라
  받아들였다. 읽기의 LIMIT을 fact 조회 뒤로 옮기는 안은 모든 현재값 읽기 계획을 바꿔 버렸다.
- 정렬의 revision 동률 깨기(`known_at`·`source_record_key`·`value_id`)는 색인 앞부분(위치·선호·대상 시각)이
  같은 작은 묶음 안에서 Incremental Sort가 한다. 야간 포인터 정리는 `known_at` 색인 대신 heap을 TID 범위로
  한 번 훑는다.

## 버린 대안

- **FK를 두고 색인만 줄인다.** FK 검사는 포인터마다 fact 기본키를 찾아야 하고, fact를 지울 때의 역방향
  검사는 포인터 표에 `(value_id, known_at)` 색인을 요구한다. 그 색인이 있으면 HOT이 불가능하다.
- **값이 같으면 포인터를 옮기지 않는다.** 포인터는 최신 revision을 가리켜야 한다(ADR-089). 같은 값이라도
  새 발표의 `issued_at`·`known_at`·lineage가 응답에 나간다. 같은 판(같은 `value_id`)의 재수집은 지금도
  compare-and-set이 쓰지 않는다.
- **포인터를 없애고 fact에서 바로 현재값을 고른다.** ADR-089가 포인터를 둔 이유(위치마다 수개월 revision을
  순위 매기는 읽기)가 그대로다.

## 결과

- 포인터 이동이 색인에 쓰지 않는다. 색인은 8개(기본키·unique 포함, 0051) → 6개, 크기는 운영 기준 수 GB 줄고 heap은
  fillfactor만큼 커진다.
- partition DDL은 포인터 표를 잠그지 않는다(FK trigger 복제·제거가 없다).
- 읽기 비용: 포인터 색인으로 revision 열을 index-only로 읽던 제공처 필터 마커(관리 지도 소스 필터 하나,
  0051에서 이미 느려짐을 받아들인 길)가 로컬 측정 약 4배 느려진다. 나머지 공개 읽기는 측정 잡음 안이다.
- DB는 포인터 → fact 무결성을 더는 강제하지 않는다. 위 세 쓰기 경로를 바꾸는 변경은 이 불변식을 다시
  증명해야 한다.
- 배포는 표를 다시 쓰는 migration 0052다(수집 drain 창, 시스템이 내부 시험 단계라 무중단을 목표로 하지
  않았다).
