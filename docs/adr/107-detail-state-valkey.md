# ADR-107: 소비자 상세 읽기를 위해 weather가 자기 Valkey 상태 캐시를 갖는다

- 상태: 제안
- 결정일: 2026-12-02(소유자 결정), 운영 Valkey 기동 전

## 맥락

PinVi가 여는 날씨 **상세**(예보 팝업의 시간별 띠·일별 최고/최저·특보·제공처 상세, "+N" 펼침의
체감·습도·바람, 지난 날의 아침/점심/저녁, 관리 weather-values)는 PinVi 서버가 Map을 거치지 않고
weather에서 직접 읽는다(Map ADR-135, PinVi ADR-086). 늘 보이는 기본 화면(지도 마커, 작은 배지,
날짜 칩)은 그대로 Map의 Valkey(Map ADR-114)를 읽는다. Map의 `weather.daily_summaries` 데이터셋은
Map에서 퇴역하고 세 구간 요약 상세는 weather가 낸다.

weather의 기존 읽기 경로는 이 요구에 맞지 않는다. 공개 `/v1/weather/*`는 요청마다 큰 사실 표를
읽어 차가운 묶음이 수 초~수십 초 걸린다(`docs/architecture/weather-api-prewarm.md`). 서비스
export(W1~W5)는 전체 집합을 cursor로 순회하는 Map 동기화용이라 위치 몇 곳을 고르는 읽기가 아니다.
2026-11-09 성능 설계 §6.2는 새 의존성·장애면 때문에 공유 캐시를 미뤘다 — 이번 결정은 그 보류를
소비자 상세 읽기에 한해 푼다.

## 결정

- weather는 **자기 Valkey**를 가진다. Map Valkey와 같은 값이 두 곳에 있게 되는 중복을 받아들인다
  (서로의 장애·배포가 묶이지 않는다).
- Valkey에는 데이터셋(위치·관측·예보 style 넷·세 구간 요약)마다 **세대**를 쓴다. 쓰는 쪽은 weather
  Dagster writer 하나이고, 값은 서비스 export의 승인 집합(ADR-104)을 같은 reader로 끝까지 읽어 만든다.
  그래서 Map 기본 화면과 PinVi 상세가 같은 승인 값을 본다. 포인터 교체는 원자적이며, 교체 직후
  지금·직전 세대 밖의 키는 지운다.
- **DB가 정본이다.** Valkey를 잃거나 writer가 늦으면(데이터셋별 지연 상한) API는 같은 모양을 DB에서
  만든다. 정확성을 속도보다 앞에 두며, 응답의 부분마다 값의 출처(`valkey`·`database`)를 알린다.
- 소비자는 새 **전용 읽기 token**으로 `/v1/service/weather/*`를 부른다. admin token으로는 열리지
  않는다(읽기 소비자가 admin 표면을 쥐지 않게). production에서 token이 없으면 그 표면은 404다.
- 응답 모양은 Map `/v1/service/weather/*` 묶음을 따르되 Map 전용 `feature_id`는 없다.

## 검토한 대안

- **Map Valkey를 그대로 읽기(Map 경유 유지):** 상세 화면이 Map 배포·장애에 묶이고, weather에만 있는
  상세(세 구간 요약 등)를 Map이 계속 들고 있어야 한다. 소유자 결정(Map ADR-135)과 반대다.
- **공개 `/v1/weather/*`를 빠르게 만들기(인덱스·projection):** 차가운 묶음 비용이 사실 표 크기에 비례해
  남고, 공개 경로의 "지금 projection"은 Map의 승인 집합과 다른 값을 낼 수 있다.
- **API 프로세스 메모리 캐시:** 프로세스·재시작마다 비고 다중 worker에서 중복된다. writer가 미리
  채울 수 없다.
- **Map Valkey 인스턴스 공유(다른 DB 번호):** 메모리 상한·`noeviction`·백업 정책이 한 프로세스에
  묶여 한쪽의 OOM이 다른 쪽 쓰기를 막는다.

## 결과

- 상세 읽기는 Valkey 왕복 두 번으로 끝난다. 관측 묶음 writer는 Map W2 적재(:25·:40) 1분 뒤
  (:26·:41)에 같은 export를 읽어 Map 기본 화면과 상세 팝업이 같은 승인 관측을 본다. 예보 writer는
  매시 :18이라 Map 예보 배지와 예보 팝업은 최대 약 1시간(+run 시간) 다른 발표를 보일 수 있다.
  값이 같으면 새 세대를 만들지 않는다.
- 좌표 해석(`/resolve`)은 공개 `/v1/weather/resolve`와 같은 원천 집합(가장 가까운 측정소 + 주변
  격자)을 내고 부분별 선택을 더한다 — 상세 경로로 옮겨도 측정소 값(PM10·PM2.5)이 빠지지 않는다.
- 새 장애면(Valkey)과 운영 비용(컨테이너·메모리·비밀번호)이 생긴다. Valkey가 없어도 표면은 DB로
  동작하지만, 그동안 상세 읽기 비용은 DB로 간다.
- Map과 weather의 Valkey가 같은 export를 따로 읽어 export 읽기 부하가 늘어난다(같은 사전 구성
  페이지·승인 선택 캐시를 쓴다).
- 키 모양·TTL·메모리 추정·장애 대응은 [`../design/weather-detail-state-cache.md`](../design/weather-detail-state-cache.md),
  응답 계약은 [`../architecture/weather-api.md`](../architecture/weather-api.md) "소비자 상세 읽기",
  운영 절차는 [`../runbooks/detail-state-valkey.md`](../runbooks/detail-state-valkey.md)가 정본이다.
