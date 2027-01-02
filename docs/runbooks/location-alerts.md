# 지점 경보 대응

실행은 성공했는데 일부 지점의 값이 오지 않을 때의 확인 순서다.

| 경보 | 뜻 |
|---|---|
| `KorTravelWeatherLocationsShrunk` | 제때 받은 지점이 받은 적 있는 지점의 70%보다 적다 |
| `KorTravelWeatherLocationsLost` | 만료해 값을 내지 않는 지점이 있다 |
| `KorTravelWeatherLocationsUnknown` | 지점 수를 오래 세지 못했다. 위 둘이 옛 수로 판정하고 있을 수 있다 |

## 1. 어느 지점인지 본다

운영 콘솔의 "데이터셋 신선도" 아래 "제때 받지 못한 지점"에서 데이터셋을 펼친다. 까닭별로 오래된 10곳의 이름과
마지막 수신 시각이 나온다. 모두 보려면 읽기 전용으로 아래를 실행한다. psql에서 먼저
`\set dataset <경보의 dataset>`으로 값을 넣는다.

```sql
SET default_transaction_read_only = on;
SET statement_timeout = '8s';
SELECT l.location_id, l.name, a.source_collected_at, a.data_revision_at
FROM weather_export_approved_locations a
JOIN weather_locations l USING (location_id)
WHERE a.dataset_key = :'dataset' AND l.enabled
  AND a.source_collected_at < now() - interval '24 hours'
ORDER BY a.source_collected_at;
```

최근 회차에서 빠진 지점까지 보려면 `24 hours`를 그 데이터셋의 수집 간격보다 조금 길게 바꾼다.

## 2. 원천이 준 응답과 견준다

원천을 새로 부르지 않고 마지막으로 받은 응답을 본다. 같은 응답은 한 번만 저장하고 `fetched_at`을 고치지 않으므로,
받은 때는 그 응답을 기록한 수집 실행의 시작 시각이다. 대기질과 지역 관측은 `entity`가 `location_id`이고, 기상청 격자는
`grid:<nx>:<ny>`다. `\set provider <경보의 provider>`와 `\set entity <값>`을 먼저 넣는다.

```sql
SELECT u.started_at, r.payload
FROM weather_sync_runs u
JOIN weather_sync_run_sources s USING (run_id)
JOIN weather_source_records r USING (source_record_key)
WHERE u.provider = :'provider' AND u.dataset_key = :'dataset'
  AND u.started_at >= now() - interval '8 hours' AND r.source_entity_id = :'entity'
ORDER BY u.started_at DESC LIMIT 3;
```

## 3. 까닭에 맞게 한다

| 본 것 | 할 일 |
|---|---|
| 최근 응답이 있고 값이 결측이다 | 원천의 점검이나 통신 장애다. "원천 미제공"으로 옮겨지고 `Lost`는 저절로 풀린다 |
| 기상청이 그 격자에 빈 응답을 준다(실행 기록의 `KMA_GRID_DEFERRED {"PROVIDER_NO_DATA":…}`) | 원천에 자료가 없는 것이다. "원천 미제공"으로 센다. 다음 차례에 값을 주면 저절로 돌아온다. 되풀이되면 기상청에 문의한다 |
| 최근 응답이 없고 원천의 목록에서도 사라졌다 | 없어진 지점이다. "위치 카탈로그"에서 그 위치를 끈다 |
| 최근 응답이 없고 한 회차만 빠졌다 | 다음 회차까지 기다린다. 나눠 도는 격자는 한 바퀴 뒤에 차례가 온다 |
| 최근 응답에 값이 있다 | 우리 쪽에서 끊긴 것이다. "수집 실행"에서 그 데이터셋의 오류를 보고, API와 수집 로그의 `weather_export_rejected`를 찾는다 |
| 최근 응답에 값이 있지만 대기질의 관측 시각이 만료 기간보다 옛것이다 | 원천이 옛 값을 되풀이해 주는 것이다. 결측처럼 "원천 미제공"으로 옮겨진다 |
| 원천이 철에 따라 통째로 쉰다 | 쉬는 동안 그 위치들을 끈다. 모두 함께 끊긴 것은 원천 미제공으로 옮겨지지 않는다 |
| 데이터셋의 상태가 SLA 초과나 실패다 | 지점이 아니라 수집이 멈춘 것이다. [dagster-recovery.md](dagster-recovery.md)를 따른다 |

까닭을 가리지 못한 지점도 다른 지점이 오는데 만료의 세 배를 넘기면 "원천 미제공"으로 옮겨져 `Lost`에서 빠진다. 화면에는 계속 남는다.
초단기실황과 대기질은 최근 응답에 새 값이 있으면 우리 쪽 문제이므로 옮기지 않는다.
최근 8시간의 수집 실행에 응답이 없으면 원천 탓인지 가를 수 없어, 위의 세 배가 지나기 전에는 `Lost`로 둔다.
한꺼번에 많이 옮겨지면 `Shrunk`가 울린다.

## `KorTravelWeatherLocationsUnknown`

API는 세지 못해도 마지막 수를 계속 낸다. 그 수가 언제 것인지는
`time() - ktw_collection_locations_counted_timestamp_seconds`로 본다. 경보의 `provider`와 `dataset`이 비어 있으면 API가
지점 수를 아예 내지 않는 것이므로 API가 떠 있는지 먼저 본다. 원천 이름이 있으면 그 원천만 세지 못하는 것이다.
`ktw_metrics_errors_total{operation="collection_locations"}`가 느는지와 API 로그의 `collection location count failed`에서 멈춘
문장을 본다. 이전 이미지로 되돌린 뒤라면 그 이미지에 센 때가 없는 것이므로 규칙을 끈다.
