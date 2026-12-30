# Integration map

| consumer | reads | owns | does not own |
| --- | --- | --- | --- |
| PinVi | public weather REST/OpenAPI (`/resolve`, `/markers`, `/latest`, `/forecast`, `/nearby`). 상세 화면은 PinVi **서버**가 `/v1/service/weather/{resolve,locations/batch,status}`(전용 읽기 token `x-kor-travel-weather-service-token`, ADR-107 — Map ADR-135·PinVi ADR-086)로 읽는다. 기본 화면(마커·배지·날짜 칩)은 Map을 읽는다 | UI presentation, 장소별 `source_location_ids` 보관 | KMA credentials/ETL, weather Valkey(상세 상태 세대는 weather writer만 쓴다) |
| kor-travel-map | service export `GET /v1/service/exports/{locations,current,forecasts,daily-summaries}`(W1·W2·W3·W5, `X-Admin-Token`; W5는 Map `weather.daily_summaries` 퇴역 뒤 지운다 — [순서](design/weather-detail-state-cache.md#9-daily_summaries-퇴역-순서-2026-12-05)). Map Dagster `weather_state_*` job 일곱이 첫 페이지 `If-None-Match`·cursor로 끝까지 읽어 **Valkey에 세대 단위로 교체**한다 | Valkey의 weather 상태 세대, Map REST `/v1/service/weather/*`(PinVi용) | weather 수집·승인·export 계약, Map PG의 날씨 저장(Map ADR-105 — Map DB에 날씨를 **저장하지 않는다**는 결정이며 Map ADR-114가 Valkey로 부분 대체) |
| Dagster | WeatherLocation catalog, KMA | source/fact publication, sync runs | consumer UI |
| admin UI | admin REST proxy | location enablement, run observation | direct DB/raw SQL |

kor-travel-map 행의 근거(kor-travel-map `origin/main@ac45ce883`, 2026-11-24): 호출 경로 상수
`src/kortravelmap/providers/kor_travel_weather.py:63-66`, job·schedule 정의
`packages/kor-travel-map-dagster/src/kortravelmap/dagster/weather_state.py:1-10`(module docstring — "PG를 읽지도
쓰지도 않는다")·`:915-980`(`WEATHER_STATE_SPECS`)·`:982`(공용 읽기 자리 `weather.export_read`), 값 변환
`src/kortravelmap/providers/kor_travel_weather_state.py`, 결정 `docs/adr/114-weather-transport-state-in-memory-db.md`
"구현 설계 — 2단계" W0(원천 계약)·W7(Map REST), `docs/adr/105-map-drops-weather-functionality.md`(상태 줄의
"2026-10-23 ADR-114가 부분 대체"). 이 저장소 쪽 계약은
`packages/kor-travel-weather-api/src/kortravelweather_api/routers/service_exports.py`와
`docs/design/map-service-exports.md`이고, 호출 비용·개선 이력은
`docs/reports/2026-11-24-map-call-performance-review.md`(§9 이행 현황)에 있다.

Consumer는 `source_record_key`로 원본을 추적할 수 있지만 raw payload를 public
응답에서 직접 받지 않는다. 위치 lifecycle은 weather source가 소유하고, 지도
feature/POI identity는 map 프로젝트가 소유한다.

PinVi의 소비 표면과 호출 순서는 PinVi 저장소의 `docs/integrations/kor-travel-weather.md`
§2.1과 클라이언트 `apps/api/app/clients/kor_travel_weather.py`가 정본이다(여기 복제하지
않는다). 본 서비스 쪽 계약만 적으면, `GET /v1/weather/resolve`는 좌표 1회 해석이고 그 응답
하나에 `measurement_point`·`latest`·`forecast`·`alerts`가 담긴다
(`packages/kor-travel-weather-api/src/kortravelweather_api/routers/weather.py:145-155`
`ResolvedWeatherOut`) — 별도 호출 순서가 아니다. 이 프로젝트는 `/v1/features/*` feature
identity를 소유하지 않지만 weather alerts를 KMA `alerts` bundle로 소유한다.

## 외부 기상 조회 전환

### 호출자와 인증

| 호출자 | 전환할 내용 |
| --- | --- |
| PinVi API | `210f5dcc`의 `apps/api/app/clients/kor_travel_weather.py`는 상세 시계열·특보·좌표 해석·마커·주변 조회에 인증을 붙이지 않는다. 같은 디렉터리의 `kor_travel_weather_detail.py`가 쓰는 서비스 헤더를 기존 조회에도 서버에서만 넣고 리디렉션을 따르지 않는다. 여행자 세션·외부 키를 내부 자격으로 바꾸지 않는다. |
| Map | `94097308f`의 서버 전용 export는 기존 관리자 토큰을 유지한다. 공개 키는 export와 `/v1/service/weather/`에 쓸 수 없다. |
| 관리 웹 | `/api/weather/`가 세션과 계정 권한, 변경 요청의 출처를 확인한다. 서버가 관리자 프록시 헤더·역할·계정을 구성한다. 조회는 viewer 이상, 키 목록·발급·변경·폐기·사용량은 admin만 가능하다. |
| 기타 | 로컬 Map·Geo·Forest·Transport·Concierge·Manager의 Python·TypeScript 소스에서 `/v1/weather/` 직접 호출을 찾지 못했다. Weather 자체 MCP 경로는 없다. 동적 URL·사설 호출자나 운영 트래픽은 미확인이다. |

`/v1/weather/` 아래 **GET·HEAD** 중 `regions`, `locations`, `locations/{location_id}`, 해당 위치의 `latest`·`forecast`, `nearby`, `resolve`, `markers`, `alert-events`만 대상으로 한다. 기존 공개 응답 필드와 필터를 유지한다. 내부 경로, 쓰기, 임의의 접두사 일치, 접속 IP 예외는 허용하지 않는다.

- 서버·앱은 `X-KTW-API-Key` 헤더를 한 번 보낸다. 브라우저 지도는 발급 때 사이트를 등록하고 `?key=`를 쓸 수 있다. 헤더와 주소 혼용·중복은 거부한다. 사이트가 등록된 키는 헤더로 보내도 Origin(없으면 Referer)의 스킴·호스트·포트가 맞아야 한다. 주소에 쓰는 키는 사용자에게 보인다. 사이트는 브라우저 밖에서 위조 가능하므로 공개 자료 읽기만 허용한다. 교차 출처는 `KOR_TRAVEL_WEATHER_CORS_ORIGINS`와 사이트 설정을 각각 확인한다.
- 내부 서버는 `X-Kor-Travel-Weather-Service-Token` 한 개를 보낸다. 기존 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN`과 교체용 `_NEXT`를 함께 인식한다. 상세 조회까지 신뢰하는 서버에만 준다. 잘못된 내부 인증을 외부 키로 보완하지 않는다.
- `/v1/admin/public-api-keys`의 POST 응답에만 원문이 있다. 목록은 GET, 변경과 폐기는 `/{key_id}`의 PATCH와 DELETE, 한국 날짜 기준 오늘 포함 30일은 `/{key_id}/usage`의 GET이다. 권한은 `public:read` 하나다. 분·일 한도는 각각 필수 입력이고 null은 무제한이다. 서비스 토큰을 외부 키로 등록하지 않는다.
- 공용 저장소는 프로세스마다 메모리에서 확인하고 2.5초 간격으로 동기화한다. 키를 확인할 때 DB 조회를 기다리지 않는다. 한도는 여러 프로세스에서 합산 전 오차가 있으므로 과금에 쓰지 않는다. 마지막 갱신 후 60초 초과 또는 최초 동기화 실패 시 외부 요청은 503이다. 401은 인증 누락·무효, 403은 권한·사이트·전달 방식 오류, 429는 한도 초과다. Retry-After를 따른다.

### 설치와 복귀 순서

1. 이용 조건과 대상별 공개 가능 필드를 확인한다. 게이트웨이·CDN·프록시와 호출자 로그는 쿼리·인증 헤더·응답 본문을 수집하지 않게 한다. 검증한 로그인은 세션 또는 신뢰한 백엔드를 거친다. 로그인 표시 헤더 자체를 신뢰하지 않는다.
2. **PinVi 등 기존 호출자의 서비스 인증을 먼저 배포하고 검증한다.** 이전 API가 살아 있을 때 외부 진입을 제한하고 익명 사용처를 전환한다. 소비자 변경과 계정별 배포 확인 전에는 강제 인증 버전으로 전환하지 않는다.
3. 공용 ExternalReadPolicy가 포함된 Python 패키지와 UI를 고정하고, 0072에서 `alembic upgrade head`를 실행한다. API 프로세스마다 키 전용 DB 연결 최대 2개를 예산에 넣는다. 세 표 모두 PUBLIC 권한을 회수한다. 실행 역할과 소유자가 다르면 [권한 스크립트](../scripts/grant_external_keys.sql)를 기존 DB의 배포 계정으로 `psql -v api_role=API역할 -v retention_role=정리역할 -f scripts/grant_external_keys.sql`로 적용한다. 정리 역할에는 사용량 날짜 조회와 삭제만 추가한다. 일반 수집기·외부 호출자에게 키 표를 열지 않는다.
4. 새 API와 관리 웹에서 로그인 조회·내부 상세·export, 두 종류의 발급과 조회, 허용되지 않은 사이트·키 없는 요청·혼용 거부, 한도·폐기와 다른 프로세스 반영을 확인한다. 자격이나 실제 주소 대신 상태별 합계만 남긴다.
5. 이전 API는 익명 조회를 허용한다. 복귀 전 외부 경로를 먼저 차단하고 신규 발급을 중지한다. 구버전과 신버전으로 외부 트래픽을 분산하지 않는다. DB 이력과 권한은 유지하고 사용 중인 키의 폐기·재발급 여부를 검토한다. 차단을 보장할 수 없으면 이전 API로 복귀하지 않는다.

## PinVi → weather 호출 호스트(계획, Manager ADR-58 proposed, 미구현)

오늘 PinVi는 weather를 같은 호스트(n150) loopback으로 부른다. weather 스택이 odroid
(`192.168.1.13`)로 옮겨가면(`deploy/n150.md` "계획: odroid 호스트") 그 호출이 LAN을 건넌다.
본 서비스 쪽 계약은 **바뀌지 않는다** — 공개 read(`/v1/weather/*`)는 여전히 무인증이고 포트
`14101`도 같다. 바뀌는 것은 PinVi가 들고 있는 base URL의 **값**이며, 그 값의 자리는 Manager
compose다(PinVi 저장소 `.env.example`은 개발용 기본값만 가진다). 아래 행 번호는 PinVi
`origin/main@97f2baf2`, Manager `origin/main@094d397`(2026-10-13) 기준이고 심볼·env 키 이름이 정본이다.

| PinVi 호출자 | 값의 자리(운영 정본) | 지금 | 계획 |
| --- | --- | --- | --- |
| ETL code-server(Dagster resource `kor_travel_weather` = `KorTravelWeatherResource(base_url=EnvVar("PINVI_KOR_TRAVEL_WEATHER_BASE_URL"))`, `apps/etl/pinvi/etl/definitions.py:66-68`) | Manager `docker-compose.yml:2134` 리터럴(`PINVI_KOR_TRAVEL_WEATHER_BASE_URL`) | `http://127.0.0.1:14101` | `${PINVI_KOR_TRAVEL_WEATHER_BASE_URL:-http://192.168.1.13:14101}` — registry에서 계산한 커밋된 파생물(Manager ADR-58 결정 4 R2·결정 5; weather 플립 PR, Manager T-MGR-01c/06) |
| **pinvi-api 런타임**(trip 날씨·weather card·location resolver·admin weather values; `apps/api/app/core/config.py:903` `pinvi_kor_travel_weather_base_url` 기본 `http://localhost:14101`) | **없음** — Manager compose의 pinvi-api 블록에 이 변수가 주입되지 않아 코드 기본값으로 돈다 | `localhost:14101`(같은 호스트라 동작) | 같은 변수를 pinvi-api 블록에도 주입(T-MGR-01c, Manager ADR-58 결정 4 R2). 없으면 이전 뒤 PinVi 여행 날씨가 **조용히 빈다** — pinvi-api는 `KorTravelWeatherError`를 삼켜 빈 날씨로 응답한다 |

- 전환 게이트(Manager ADR-58 결정 13; Manager `docs/prod-deployment.md` §9.2 **순서 7**(target당 절차 ③·④),
  HAProxy 전환표 §9.4; weather 행만 추린 표는 `deploy/n150.md` "전환 절차"): **n150 weather-api가
  stop인 상태에서** PinVi ETL 1 run 성공 **+** PinVi trip view weather card가 비어 있지 않음 + odroid
  weather access log의 peer가 `192.168.1.14` — 이것이 ③이고, HAProxy `.13` 전환(④)은 그 뒤다. "200이면
  통과"로 보지 않는다.
- 장애 의미의 변화: 지금은 피호출자가 같은 호스트라 다운 시 커널이 RST를 즉시 돌려주지만,
  odroid가 꺼지거나 링크가 끊기면 SYN이 **connect timeout까지** 기다린다 — PinVi 클라이언트는
  timeout 10 s × `max_attempts` 3회 + backoff(`config.py:904-905`
  `pinvi_kor_travel_weather_timeout_seconds`/`_max_attempts`; `apps/api/app/clients/kor_travel_weather.py:464-473`
  `__init__` 기본값 `max_attempts=3`·`backoff_base_seconds=0.2`, 재시도 루프 `:486-499`)라
  trip 화면의 weather card 하나가 ≈30 s를 블록한다. 대응은 PinVi 쪽 과제(T-PNV-02: connect
  ≤ 2 s 분리 + 짧은 회로차단, 목표 trip view p95 < 3 s — PinVi 저장소 백로그가 정의한다, 예정)이고
  본 서비스는 바꾸지 않는다.
- 본 서비스가 geo를 호출하지 않으므로 Track 1(아래 kor-travel-geo 절)과 이 이전은 서로 닿지
  않는다 — geo가 odroid로 옮겨도 weather의 저장 데이터·공개 계약은 그대로다.

## kor-travel-geo

본 서비스는 kor-travel-geo를 호출하지 않으며, geo 주소 데이터셋 릴리스(kor-travel-geo
`docs/adr/069-*.md` proposed, 미구현 — 응답 `dataset{version_token,data_token}` 도입 계획)는
본 서비스의 저장 데이터·공개 계약(`packages/kor-travel-weather-api/openapi.json`)에 영향을
주지 않는다. 따라서 본 서비스에 geo 릴리스 감지·재처리 경로를 두지 않는다.
`weather_locations.region_code`는 법정동·행정동 행정코드가 아니며 geo에서 유도되지 않는다.
본 서비스가 공급한 좌표·주소에서 다른 서비스가 행정코드를 유도한다면 그 갱신은 그쪽 소관이다
(Map은 weather 위치를 PG feature로 적재하지 않고 Valkey 상태에서도 W1의 `legal_dong_code`를 그대로
쓰므로 — Map ADR-105, map `weather_state.py` module docstring "geo를 부르지 않는다", 표 참조 — 그런
유도가 지금은 없고, 장래 생기더라도 Map 측 재지오코딩 경로(kor-travel-map `docs/adr/109-*.md`
proposed, 미구현)의 범위에서 다룰 일이다). 두 ADR 번호는 2026-10-13 설계에서 선점한 것이며
본 저장소 `docs/adr/`에는 없다(이 디렉터리는 Map 번호 체계의 부분 거울이다).

근거(worktree head 기준; 경로는 첫 언급만 저장소 루트 기준 전체 경로, 이후 괄호의 축약형):

- geo 미호출: geo HTTP base URL·API key env·클라이언트 모듈이 하나도 없다 — 저장소 전체
  `kor-travel-geo`/`geo` 언급 가운데 `http`·`_URL`·`_KEY`·import 형태의 hit는 0건이고,
  남는 언급은 전부 admin 로그인·세션 계약을 geo와 맞춘 주석(대표:
  `packages/kor-travel-weather-admin/frontend/lib/session.ts:235,329`, `.env.example:92`,
  `compose.yaml:432`)과 공용 Dagster 배선 주석(`compose.yaml:228`)이다. 배포 env
  계약(`compose.yaml` 각 service `environment`)에도 geo URL/키 env가 없다(geo hit는
  :228·:432 주석뿐).
- 위치 해석 경로: `weather_locations` Haversine 최근접 조회
  (`src/kortravelweather/repository.py:2777-2844`; `/v1/weather/resolve`는
  `packages/kor-travel-weather-api/src/kortravelweather_api/routers/weather.py:636-766`,
  이하 `routers/weather.py`), KMA 격자 변환
  (`packages/kor-travel-weather-dagster/src/kortravelweather_dagster/kma_weather.py:218-224`,
  이하 `kma_weather.py`), 그리고 외부 provider 자체의 위치 키 조회(AccuWeather geoposition,
  `src/kortravelweather/providers/external.py:807-817`, 이하 `providers/*.py`)가 전부다 —
  마지막 것도 provider API이지 geo가 아니다.
- `region_code`의 실체: `alembic/versions/0001_weather_source.py:22` `String(32)` 자유
  문자열이고, 0002~0018은 이 표의 열을 바꾸지 않는다(0007·0015가 FK로 참조할 뿐).
  provider가 적재한 anchor에서는 provider 주소·지역명 문자열 앞 32자다 — AirKorea
  `providers/airkorea.py:127`(측정소 주소), KHOA `providers/khoa.py:65,71`(도로명/지번 주소),
  KREX `providers/krex.py:133`(주소), KRForest `providers/krforest.py:75`(`local_area` 지역명),
  KRForest 청정넷 `providers/krforest_dust.py:80`(측정소 주소). admin이 만든 anchor에서는
  운영자가 입력한 임의 문자열이다(`routers/weather.py:277,290` `max_length=32`; KMA 경보
  매칭용 구역 식별자 용도, `kma_weather.py:515-523` docstring).

간접 영향 메모 — 원인은 geo 릴리스가 아니라 provider 문자열·행정구역 개편이며, geo는
이를 알려 주지 않는다(백로그화 여부는 소유자 결정 대기, 2026-10-13 — 그 전까지는 메모만):

- `_SIDO_ALIASES`(`providers/airkorea.py:25-63`) 하드코딩 시도 표는 행정구역 개편 시
  사람이 갱신한다. 통합 주소 측정소의 통합 전 시도를 가리는 자치구·시·군 표
  `_MERGED_DISTRICT_SIDOS`(`providers/airkorea.py:81-94`)도 같다. 원천 행 `sidoName`과
  대조하는 규칙은 `docs/design/airkorea-merged-sido-check-20261124.md`.
- AirKorea 측정소 `location_id`는 측정소 코드가 없을 때 provider 주소 문자열을 포함한
  해시다(`providers/airkorea.py:104-107`) — 도로명 개편으로 provider 문자열이 바뀌면
  재키된다(provider 주도).
- KMA 경보 fan-out `_warning_matches_target`은 `region_code` 부분문자열 비교다
  (`kma_weather.py:515-545`) — 행정구역 명칭 개편이 provider 문자열에 반영되면 매칭이
  어긋날 수 있다. 기존 하드닝 항목 "지역별 발령기관 매핑"([ADR-101](adr/101-kma-alert-dataset.md))과
  같은 축이다.

## 공용 운영 콘솔 채택 (kor-travel-common ops console, 2026-12-12)

> 정본은 kor-travel-common이다 — 설계 [`docs/architecture/ops-console.md`](https://github.com/digitie/kor-travel-common/blob/main/docs/architecture/ops-console.md)(accepted 2026-12-12, common PR #112),
> 결정 [ADR-022](https://github.com/digitie/kor-travel-common/blob/main/docs/adr/022-ops-live-websocket-protocol-and-fanout.md)(WS 실시간 채널·이벤트 원장·fan-out)·
> [ADR-023](https://github.com/digitie/kor-travel-common/blob/main/docs/adr/023-ops-telemetry-commonization-reopens-adr-020.md)(요청 ID·로그·호출 로그 공통화, common ADR-020 일부 대체).
> 이 절은 weather에 무엇을 뜻하는지만 요약하고 계약을 복사하지 않는다. 채택 작업은 `docs/tasks.md`의 **OPS-CONSOLE-ADOPT-20261212**.

- Weather는 공용 운영 콘솔의 자원 화면을 `/admin/ops/resources`에 연결했다. 호스트 지표는 Manager가 제공하는 조회 경로를 사용한다.
- **채택 화면**: 운영 개요·Dagster 카탈로그·job 상세·실행 상세·실패 알림·스케줄·센서·데이터셋 신선도·자원·실시간 지표·API 호출·로그
  (공용 관리자 셸 "운영" 묶음). weather 고유 화면은 확장 칸 `/ops/x/<section>`에 남는다.
- **대체되는 weather 자산**: Next `/api/dagster/graphql`(이름 붙은 작업만)과 `/api/dagster/console`(`catalog`·`detail`·`requestStatus`·`action`,
  transport와 **중복 구현된** dagster-console)은 공용 명명 operation 레지스트리(common `ops.dagster_bridge`)와 `{ops}/dagster/*`·`POST {ops}/actions`로
  바뀌고 Next 프록시는 지운다. 결과 5종·상태 확인·파생 제출 키·run tag 방식은 공용 계약이 그대로 받아들인 선례다. 실행 상세 5초·나머지 30~60초
  polling은 원장 WS로 바뀐다. weather Valkey는 상세 상태 캐시로 남고 **fan-out에 쓰지 않는다**(설계 Q9).
- **백엔드 계약**: `{ops}` = `/v1/ops`(앱 API). 공용 접미사·envelope·서명 keyset cursor, 쓰기는 `POST {ops}/actions` 하나(`Idempotency-Key`,
  결과 `accepted·unchanged·blocked·unknown·rejected`, 서버가 `allowed_actions`·확인 단계 판정, 감사는 stdout이 아니라 `ops_action` 표).
- **WS `{ops}/live`**: 브라우저가 weather **API origin에 직접** 붙는다(Next BFF 중계 없음 — Next route handler는 WS upgrade를 못 한다). 서버 `Origin`
  허용 목록(관리자 화면 origin만) + 30초 1회용 ticket(`kt1.…`, `Sec-WebSocket-Protocol`로 전달, 서버는 `kt-ops-live.v1`만 되돌림, 세션이 BFF에 있으므로
  BFF `POST /api/ops/live-ticket`이 발급), lease 15분 뒤 `since` 재개. 채택 PR이 `{ops}/live`를 노출할 API origin과 앞단 proxy(upgrade 허용·idle timeout ≥ 60초)를 확인한다.
- **이벤트 원장**: weather DB에 `ops_event`(transactional outbox). 도메인 쓰기와 같은 transaction에서 `emit_event`, commit 순서 `seq`(원장 advisory
  잠금 + `CACHE 1` sequence), 두 번 미루는 deferred trigger로 원장 잠금이 transaction의 마지막 잠금이다. runtime 역할은 `emit_event` EXECUTE만, 보존 24시간.
- **Dagster 브리지**: API 프로세스 중 leader 하나(pooler를 거치지 않는 전용 세션 advisory lock + epoch fencing)가 공용 Dagster webserver를 weather code
  location으로 한정해 2~5초 적응형 polling하고 run·step·schedule·sensor 변화를 원장에 낸다. 
- **자원 화면**(`/admin/ops/resources`)은 관리자 세션과 `resources` 기능을 확인한 뒤 Common `ResourceBoard`를 표시한다.
  서버의 `GET /v1/ops/resources`에는 `ops:metrics` 권한이 필요하다. 브라우저에서 쿼리나 주소를 지정할 수 없다.
  Common `read_resources`가 PostgreSQL의 `ops_monitor`, Dagster, Prometheus를 각각 조회한다. Valkey가 설정돼 있으면 메모리 사용량과 연결 수도 별도로 표시한다.
  한 원천에서 실패해도 나머지를 표시한다. 확인할 수 없는 값과 실제 0은 구분한다.
- **Odroid 설정**. 배포할 때 Manager의 `ktdctl ops-console env weather`에서 제공하는 `KT_OPS_PROMETHEUS_URL`을
  `api` 런타임에만 주입한다. 경로나 인증 정보가 붙지 않은 조회 게이트웨이의 origin을 사용한다.
  기존 호스트 Compose를 유지하는 배포에서는 해당 변수가 실제 API 컨테이너에도 설정됐는지 값 노출 없이 확인한다.
  주소가 비면 호스트·컨테이너는 확인 불가로 나타난다. Dagster는 기존 `KOR_TRAVEL_WEATHER_OPS_DAGSTER_ORIGIN`을 사용하며
  대기열 합계와 동시 실행 한도는 공용 인스턴스 기준이다. DB 원천 장애 시 Manager의 `ktdctl ops-monitor verify`로 권한을 확인한다.
- **실측 범위**. N150과 Odroid의 `/`, Odroid의 `/mnt/media`를 구분한다.
  Weather API·웹·코드 서버·Valkey, 공용 PostgreSQL·Dagster 데몬·웹서버까지 7개를 조회한다.
  호스트 네트워크의 RX/TX를 각 컨테이너에 중복 귀속하지 않는다. Odroid는 커널에서 PSI를 지원하지 않아
  `psi_unsupported_hosts=("odroid",)`를 지정한다. 커널이 바뀌면 네 PSI 시계열을 확인한 뒤 예외를 해제한다.
- **경보**: 다섯 앱 공용 Telegram 운영 bot·그룹 하나(메시지에 앱 이름, 비밀은 Manager 주입).
- **가림·보존**: 가림 규칙 정본은 common `kortravelcommon/ops/redaction.json`(앱은 더할 수만 있다), 저장 전·외부 전송 전·응답 직렬화 전 적용,
  원장에 자유 텍스트 없음. 보존: 원장 24시간·`ops_log` 14일·요청 로그 7일·호출 로그 30일·`ops_action` 400일.

## Common 연결 경로

관측 시점과 예보 발표 시점을 분리한다. 수집 작업이 저장한 기상 값을 지도와 여행 일정에서 읽는다.

| 경계 | 확인 위치 | 확인할 동작 |
|---|---|---|
| 소비 범위 | [kor-travel-common.lock.json](../kor-travel-common.lock.json) | 패키지 버전과 잠금 파일 경로를 대조한다. |
| API | [packages/kor-travel-weather-api/src/kortravelweather_api/app.py](../packages/kor-travel-weather-api/src/kortravelweather_api/app.py) | 잘못된 입력의 응답과 공개 필드, 관리자 권한을 확인한다. |
| 관리 화면 | [packages/kor-travel-weather-admin/frontend/app/layout.tsx](../packages/kor-travel-weather-admin/frontend/app/layout.tsx) | 세션 변경 후 이전 데이터가 남는지 확인한다. |
| 수집 | [packages/kor-travel-weather-dagster/src/kortravelweather_dagster/definitions.py](../packages/kor-travel-weather-dagster/src/kortravelweather_dagster/definitions.py) | 예약 상태와 실행 주체가 둘 이상 생기지 않는지 확인한다. |
| 검사 | [kor-travel-common.policy.toml](../kor-travel-common.policy.toml) · [ci.yml](../.github/workflows/ci.yml) | `policy` job이 이 설정으로 공용 검사를 한 번에 돌린다. 필수 검사는 `gate` 하나다. |

## 공용 패키지를 갱신할 때

Common의 `docs/evidence/releases/frontend-artifact-update.md`에 따라 제작 커밋과 카탈로그 커밋을 구분한다. 산출물의 SHA-256과 npm 잠금 파일의 무결성 값을 각각 대조한다.
`tools/update_frontend_artifacts.py`의 기본 실행으로 변경 계획부터 확인한다. 이 저장소의 대상 인자는 `--frontend packages/kor-travel-weather-admin/frontend`이다.

| 대조 대상 | 확인 위치 |
|---|---|
| 프런트 선언 | [packages/kor-travel-weather-admin/frontend/package.json](../packages/kor-travel-weather-admin/frontend/package.json) |
| npm 잠금 | [packages/kor-travel-weather-admin/frontend/package-lock.json](../packages/kor-travel-weather-admin/frontend/package-lock.json) |
| 산출물 기록 | [packages/kor-travel-weather-admin/frontend/common-artifacts.json](../packages/kor-travel-weather-admin/frontend/common-artifacts.json) |
| Python 잠금과 제약 | [uv.lock](../uv.lock) |
| 공용 검사기의 커밋(`policy`와 `gate`가 같은 값) | [ci.yml](../.github/workflows/ci.yml) |
| 본문·보조문과 페이지 배경의 대비 | [packages/kor-travel-weather-admin/frontend/app/globals.css (both)](../packages/kor-travel-weather-admin/frontend/app/globals.css) |

1. [채택 명세](../kor-travel-common.lock.json)의 종류·경로·범위를 [정책 설정](../kor-travel-common.policy.toml)의 `[adoption]` `lock` 순서와 대조한다. push 전에는 저장소 루트에서 `python ../kor-travel-common/tools/policy.py`로 CI와 같은 검사를 돌린다.
2. Common #286 검사기는 `palette`에 지정한 색상 두 쌍과 `ux`의 변경분을 검사한다. Common `docs/standards/ux-guide.md` UX-G9에 따라 실제 화면에서 키보드 이동과 초점 표시도 확인한다.
3. 운영 정보 가림은 정책 설정의 `[redaction]`에서 `docs` 범위를 확인한다. Common #286은 문서 링크 전체와 변경 문서의 새 가림 대상을 따로 검사한다.
4. 워크플로 버전 정책은 소비자 루트에서 Common의 `tools/check_versions.py`에 `. --manifest kor-travel-common.lock.json`을 넘겨 별도로 확인한다. 루트 경로를 생략하면 엄격 검사 범위가 달라진다.
5. [OpenAPI 검사](../.github/workflows/ci.yml)와 경보 규칙 검사(정책 설정의 `[alerts]`)의 [규칙 설정](../prometheus-rules-lint.toml)은 별도로 확인한다. 채택 명세만으로 API 응답이나 경보 규칙을 검증할 수 없다.

### 관리자 설정과 접근성

[설정 화면](../packages/kor-travel-weather-admin/frontend/components/admin-settings.tsx) · [연결 점검](../packages/kor-travel-weather-admin/frontend/app/api-test/page.tsx) · [세션 검사](../packages/kor-travel-weather-admin/frontend/components/settings-session.ts)

Common #286과 #288은 UI 1.7.3·Python 1.9.2 통합 발행본에 함께 포함된다. 설정 구역은 Common `packages/ui/README.md`의 ‘관리자 설정 구역’을 따른다. `SettingsWorkspace`에는 권한과 표시 조건을 확인한 구역만 전달한다.

| 앱 내 경로 | 구역과 접근 조건 |
|---|---|
| [/settings](../packages/kor-travel-weather-admin/frontend/app/settings/page.tsx) | `providers`에서 제공기관 키 상태·출처·마지막 변경 정보을 확인한다. 관리자에게만 `credentials`의 비밀번호 변경과 `audit`의 로그인 기록을 표시한다. |
| [/settings/providers](../packages/kor-travel-weather-admin/frontend/app/settings/providers/page.tsx) | 이전 경로는 `/settings`로 영구 리디렉션한다. |
| [/settings/credentials](../packages/kor-travel-weather-admin/frontend/app/settings/credentials/page.tsx) | `providers`와 관리자용 `credentials`를 표시한다. 감사 기록은 조회하지 않는다. |
| [/settings/audit](../packages/kor-travel-weather-admin/frontend/app/settings/audit/page.tsx) | `audit`만 표시한다. 비관리자에게는 조회 권한 안내만 보인다. |
| [/api-test](../packages/kor-travel-weather-admin/frontend/app/api-test/page.tsx) | 관리자에게 날씨 DB 수동 점검을 `checks` 한 구역으로 제공한다. |

암호화 키가 없으면 관리자도 제공기관 키를 편집할 수 없다. 삭제는 편집이 허용된 DB 저장 항목에만 표시한다. 권한 확인, 키 상태, 로그인 기록은 각각 다시 조회할 수 있다. 키 삭제 실패 안내는 자동 재전송을 뜻하지 않는다.

[화면 오류 패널](../packages/kor-travel-weather-admin/frontend/components/app-error-panel.tsx)은 복구 방법을 결정한 뒤 표시용 상세 정보만 가린다. 화면 복구와 설정 조회 재시도는 별개다.

[서버 점검 시험](../packages/kor-travel-weather-api/tests/test_admin_roles.py)에서 허용된 작업과 거부 응답을 대조한다. DB 점검은 관리자만 허용한다. 운영자 요청은 403, 관리자가 대소문자를 바꾼 점검 ID를 보내면 404여야 한다.

[화면 회귀 시험](../packages/kor-travel-weather-admin/frontend/components/admin-settings.test.tsx) · [날씨 차트의 행별 시간 선택](../packages/kor-travel-weather-admin/frontend/components/weather-details.tsx) · [지도 표식 이동](../packages/kor-travel-weather-admin/frontend/components/vworld-map-view.tsx)

같은 화면에서 표시할 구역이 둘 이상이면 이동 버튼으로 초점을 옮긴다. 주소와 입력값은 유지한다. 구역이 사라지면 남은 허용 영역으로 초점을 복구하며 설정 밖의 초점은 가져오지 않는다.

Common `docs/standards/admin-console.md` AC-12·17에 따라 역할 응답이 잘못되면 쓰기를 잠그고 안내한다. 조회 재시도는 저장·삭제·점검을 재실행하지 않는다. 실행 권한은 서버에서 다시 확인한다.
