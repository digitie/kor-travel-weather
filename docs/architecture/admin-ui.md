# Admin UI boundary

weather admin은 `kor-travel-map` admin의 운영 workbench 패턴을 공유하되, 지도
feature 대신 weather location과 provider run을 중심으로 구성한다.

## Information architecture

| Group | Route | Purpose |
| --- | --- | --- |
| 개요 | `/` | API health, catalog 수, 최근 run 요약 |
| Weather source | `/weather` | 지도/목록 전환, 위치 선택, latest·forecast inspector |
| Weather source | `/locations` | enabled location catalog 등록·비활성화 |
| Weather source | `/datasets` | provider/dataset 계약과 credential configured 상태 |
| 운영 | `/sync-runs` | immutable source lineage와 publish counter |
| 운영 | `/admin/dagster` | repository/job/schedule/recent run 관찰 및 원본 UI 링크 |
| 운영 | `/api-test` | server-side proxy를 통한 API 요청/Problem 응답 확인 |

## UX contract

- 운영 기준, 최근 실행, 위치 관리, API 시험과 공급자 설정은 공용 섹션 카드를 쓴다.
  제목·설명과 동작의 배치는 카드 너비를 따르고 색상은 Weather 토큰을 사용한다.
- 지도에서 개별 지점과 행정구역 대표 카드의 배치, 기온·특보 표시는 Weather가 맡는다.
  묶음은 MapLibre가 집계한 지점 수를 공용 버튼에 표시한다. 키보드로 확대한 경우
  열었던 버튼에 초점이 남아 있을 때만 지도 캔버스로 옮긴다.
- 배경 타일 하나가 실패해도 목록 보기 안내를 표시한다. 요청 취소는 제외한다.
  현재 범위의 타일이 확인되고 실패한 타일이 그 범위에 없으면 안내를 지운다.
  타일을 특정할 수 없는 오류는 정상 타일 수신만으로 해제하지 않는다.

- 좌측 rail은 데스크톱에서 고정되고 62rem 이하에서는 map admin과 같이 가로
  navigation으로 바뀐다. 320px 폭에서도 버튼·입력은 44px touch target을 유지한다.
- `/weather`는 VWorld 지도/목록 탭과 동일 stage 내부의 선택 상세 overlay를 제공한다.
  지도·attribution과 public enabled 위치 catalog를 사용한다. 상세의 존재와
  실제 운영에서의 외곽·가용 높이 수용은 별개다.
- 모든 비동기 panel은 loading, empty, error 상태를 같은 위치에 표시한다. latest
  projection과 forecast history는 서로 다른 섹션으로 구분한다.
- 2026-10-25 [사전 조사](../research/2026-10-25-weather-ux.md)와
  [공용 지도·정보 우선순위 설계](../design/2026-10-25-weather-map-improvements.md)는 단계별 후속 계획이다.
  기존 메뉴/조회 흐름을 유지하고 Map 외곽·가용 높이·Weather 토큰 연결·시간별 정보와 필요한 API를 보완한다.
  첫 [작은 UI 묶음](../reports/2026-10-25-weather-ui-compact.md)은 Weather navy/dark 토큰 연결과 제목·상세 메타의
  `i`, `/weather` 전용 compact 헤더만 반영했다. 특보·오류·오래됨·수집 시각은 접지 않으며 공용 높이 전체 수용은 미완이다.
- 로그인·로그아웃을 포함한 상태 변경 요청은 Docker Manager와 동일하게
  등록된 same-origin Origin 검증과 HttpOnly signed session을 거친다. 로그인 응답은
  안전한 local `next`를 반환하고 세션 cookie는 `SameSite=Strict`다.
  Next server proxy가 `x-admin-token`을 주입하며 browser/client bundle에는 token을
  포함하지 않는다. proxy는 `v1/` API와 상태 점검(`health`·`ready` 읽기)만 중계하고, `proxy.ts`와 같은
  세션 확인을 route에서도 한다(`lib/route-session.ts`). Web UI는 Geo와 같이 signed session만 사용하고 Basic Auth는
  별도 Dagster gateway 경계에서만 사용한다.
- `/admin/dagster`의 GraphQL은 server-side internal URL로만 전달한다. 운영 외부
  링크는 `NEXT_PUBLIC_DAGSTER_URL`로 명시하고, 상태 확인 실패도 UI에 error
  banner로 남긴다.
- Dagster 조회는 모두 이 프로젝트의 code location
  (`kortravelweather_dagster.definitions`)으로 한정한다. 저장소는
  `repositoryOrError(repositorySelector)`로, 실행 목록과 실패 원인 조회는
  `runsOrError(filter: {tags: [.dagster/repository = __repository__@<location>]})`로
  읽는다. 여러 프로젝트가 한 Dagster webserver를 공유해도 다른 프로젝트의
  스케줄·실행이 섞이지 않고, 지금의 전용 webserver에서도 결과가 같다(Dagster가
  모든 run에 이 tag를 붙인다). 브라우저는 GraphQL 문서를 보내지 않고
  `{operationName, variables}`만 보낸다. `/api/dagster/graphql` proxy는
  `lib/dagster-scope.ts`에 등록된 operation만 받아 query 본문과 location scope를
  서버에서 채우며, 그 밖의 요청(raw query, mutation, scope 변수를 직접 넣은 요청)은
  400으로 거부한다. location 이름은 `deploy/workspace.yaml`이 정본이고
  `tests/test_dagster_location_scope.py`가 TypeScript 사본과 묶는다. Dagster UI 링크는
  `/locations/<location>`(스케줄은 `/locations/<location>/schedules/<name>`)으로,
  run 링크는 instance 전역에서 유일한 `/runs/<id>`로 연다.

## Configuration

로컬 frontend `.env.local`에는 `WEATHER_API_INTERNAL_URL`,
`DAGSTER_UI_INTERNAL_URL`, `WEATHER_ADMIN_TOKEN`, `WEATHER_UI_USER`,
`WEATHER_UI_PASSWORD`, `WEATHER_UI_SESSION_SECRET`를 설정한다. 필요하면
`WEATHER_UI_PASSWORD_HASH`에 `pbkdf2_sha256$iterations$salt$hash` 형식의
호환 해시를 설정한다. 서버에서 공용 검증기로 패딩 없는 Base64URL과 10만~200만 회의
반복 횟수를 확인한다. 해시가 있으면 검증 실패 시에도 평문으로 재시도하지 않는다. 해시가
설정된 경우에도 Web UI는 Basic fallback을 사용하지 않으며, 평문 값은 로그인
검증과 Dagster gateway 등 별도 호환 경계에서만 사용한다.
Compose에서는
`DAGSTER_UI_INTERNAL_URL=http://dagster-webserver:14102`를 web 컨테이너에 주입한다. 세션
서명키와 backend token은 저장소/브라우저 로그에 기록하지 않는다. production 세션
서명키는 최소 32바이트의 무작위 값이어야 하며, 예제의 placeholder는 거부된다.
`WEATHER_UI_TRUSTED_PROXY_HOPS`는 화면 앞에서 `X-Forwarded-For`를 덧붙이는 reverse proxy의 수다.
비우면 옛 이름 `WEATHER_UI_TRUST_PROXY`를 읽고 `true`는 1과 같다(기본값은 신뢰하지 않음). 문서화된
loopback Compose 프로필은 외부에 노출되지 않으므로 IP를 제공하지 않는 경우에도 제한된
공용 bucket으로 로그인 smoke를 허용한다. 비-loopback production origin에서
신뢰된 IP가 없으면 login endpoint는 rate-limit 우회를 막기 위해 503으로 닫힌다.
운영에서는 HAProxy 등 신뢰된 경계에서 클라이언트 IP를 덮어써 전달하고 이 옵션을 켠다.
실패 bucket은 API의 PostgreSQL 공유 저장소에도 SHA-256으로
기록하므로 web 재시작·다중 replica에서도 제한이 유지된다. 접속 주소와 아이디의 짝마다 10분에 5회, 주소 전체는 20회다.
한 계정의 실패가 같은 주소의 다른 계정을 막지 않고, 자기 계정으로 로그인해 다른 계정의 실패를 지울 수도 없다. 내부 API가
응답하지 않으면 production 로그인은 fail-closed(503)하며, gateway/WAF에도 보조
rate-limit을 둘 수 있다.
로그인·로그아웃·비밀번호 변경은 common `@kor-travel/ui/admin-auth`의 처리기를 쓰고 `lib/admin-auth.ts`가
Weather 설정을 넘긴다. 비밀번호를 바꾸면 바꾼 기기에는 새 세션을 주고, 그 전에 발급한 다른 세션은 화면과
API에서 모두 끝난다. 계정과 권한은 [계정과 비밀번호](../admin-password-rotation.md#계정)에 있다. 이 판정은 비밀번호 저장소(SQLite)를 읽으므로 화면 진입 검사는 Node에서 도는 `proxy.ts`가 한다.
production 상태 변경 요청은 `WEATHER_UI_PUBLIC_ORIGIN` 또는
`WEATHER_UI_PUBLIC_ORIGINS`에 등록된 Origin만 허용한다. 이 값을 비워 두면
CSRF 검사는 fail-closed로 동작하며, 요청자가 보낸 `X-Forwarded-Host`/`X-Forwarded-Proto`는
Origin 검증에 사용하지 않는다. 로그아웃한 세션 cookie는 서버 revocation store에서
폐기된다. revocation marker는 PostgreSQL에 저장되므로 web 프로세스 재시작이나
다중 replica에서도 같은 cookie가 계속 승인되지는 않는다. 다만 web은 GET/HEAD 요청의 폐기
확인 active 판정을 프로세스 메모리에 `WEATHER_UI_SESSION_CHECK_CACHE_SECONDS`(기본 10초,
최대 60초, `0`이면 끔) 동안 재사용한다. 그래서 로그아웃을 처리한 같은 프로세스에서는 즉시
반영되지만, 다른 replica에서는
읽기 요청에 최대 그 시간만큼 늦게 반영되고, 그 사이 탈취된 cookie가 읽기를 통과할 수 있다.
상태 변경 요청(POST/PATCH/PUT/DELETE, Dagster console·주소 갱신 POST 포함)은 캐시 없이 매번
저장소에서 확인하고, 저장소 장애(확인 실패)는 캐시하지 않고 계속 503으로 닫힌다. 자세한 계약은
[관리 지도 호출 무실패화](weather-admin-map-call-resilience.md)를 따른다.

Provider API key override는 시스템 › 설정(`/settings`)에서 관리한다(예전 `/settings/providers`는
`/settings`로 영구 이동한다). 화면은 공용 설정 구역(`@kor-travel/ui/settings`)으로 이루어진다.

- 제공처 API 키(`SecretSettingsForm`): `GET/PATCH /v1/admin/settings`. 여러 키를 한 번에 저장하고
  비워 둔 칸은 유지한다. 관리자(`admin`)가 아니거나 `writable=false`(API와 Dagster가 공유하는
  `KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`가 없음)면 상태만 읽기 전용으로 보인다.
  API hint(`***1234`)는 공용 배지의 끝 4자로 바꾸고 끝자리를 숨기는 짧은 키(`***`)는 상태만 보인다.
  저장한 값을 읽을 수 없으면(API `error`) 공용 `SecretStatus.error`로 넘겨 "읽을 수 없음" 배지와 이유를
  보이고 그 칸은 읽기 전용·저장 제외다(키 출처 표의 삭제는 된다).
- 키 출처 표: 키마다 상태, 출처(관리 화면에서 저장·환경 변수·미설정), 환경 변수 이름, 저장 시각·저장자를
  보인다. 관리 화면에서 저장한 키만 확인 후 삭제(`PATCH`의 `null`)해 환경 변수로 되돌린다.
  행 anchor `#provider-key-<키>`는 데이터셋 화면의 키 링크가 쓴다. 예전 화면의 fingerprint 앞자리와
  제공처 base URL은 표시하지 않는다(base URL은 데이터셋 화면에 있다).
- 계정(`AdminAccountsSection`): `/settings/credentials`에서 관리자가 계정을 관리한다. 운영자에게는 자기 비밀번호만 보인다.
- 로그인 기록(`AuthEventTable`): `GET /v1/admin/auth-events` 최근 50건. 관리자에게만 보인다.
- 작업 기록: `GET /v1/admin/audit-events` 최근 50건. 위치와 제공처 키를 누가 바꿨는지 보인다. 관리자에게만 보인다.
  수집 간격 변경과 작업 실행의 기록은 운영 콘솔에 있다.

## 관리자 rail·메뉴

- 공용 `AdminShell railTone="brand"`(브랜드 색 어두운 rail, 공용 AC-7)를 쓴다. rail 안 브랜드 링크·로그아웃은
  공용 기본 `kt-` 토큰만 쓰며 앱 접두 토큰 덮어쓰기를 두지 않는다.
- rail 하단에 공용 `AdminIdentity`로 `GET /v1/admin/me`의 actor와 가장 높은 역할(조회자·운영자·관리자)을
  보이고 그 아래에 로그아웃을 둔다. 조회 전이나 실패하면 계정 표시를 생략한다.
- 주 메뉴는 공용 `buildAdminMenu`로 만든다: 홈 → 날씨(날씨 지도·위치 카탈로그·데이터셋) → 수집 파이프라인 →
  모니터링 → 앱 확장 칸(수집 실행) → 시스템(설정·API 점검).

## 날씨 지도 제공처 다중 선택

날씨 지도 소스 필터는 shadcn/ui Radix Dropdown Menu의 체크 항목으로 구현한다.
관측소의 출처가 아니라 저장된 날씨의 `provider`(KMA·OpenWeatherMap 등)를 선택하며,
여러 제공처는 OR로 결합하고 위치 검색은 AND로 적용한다. 기본적으로 선택 제공처의 일반값이 있는 위치만 표시한다. `특보만 있는 위치 포함`을 켜면 특보 전용 위치도 포함하며 전체 제공처에서도 같은 규칙을 쓴다. 전체 해제는 위치·상세를 비우며 DB 요청을 보내지 않는다.
제공처별 위치가 로딩 중이면 이전 제공처의 위치·마커·상세를 표시하지 않는다.

공개 `locations`, `latest`, `forecast`, `markers` API는 반복 `provider` query를 받는다.
위치는 current projection의 제공처 존재 여부를 pagination 전에 검사한다. `weather_only=true`이면 같은 행이 metric/domain/dataset의 alert/warning에 속하지 않는지도 검사한다. API 옵션 기본은 false로 기존 계약을 보존하며 미래 예보를 수집 시각 6시간으로 제외하지 않는다. 관측·예보와
마커 데이터도 SQL LIMIT 전에 제공처를 제한한다. 마커는 기존 metric별 대표 값과
특보 이벤트별 revision 선택을 유지한다. 마커의 일반 값은 현재 projection에서
위치·제공처·지표별 대표 1개를 고르고, 특보는 기존 fact 이벤트 경로를 유지한다.
제공처 전용 색인(0022·0034)은 migration 0051이 지웠다(소유자 결정 2026-12-04): 소스 필터를
쓰는 곳이 이 관리 지도뿐이라, 필터를 고르면 위치의 그 종류 slice를 읽는 비용을 받아들였다
(60개 위치 시험에서 360행 → 최대 28,800행). 결과는 같다. 마커 캐시는 제공처 조합별로 구분하고 필터 변경 시
기존 위치·마커·상세 요청을 취소한다. 키보드 방향키·Space/Enter·Escape와 모바일
화면을 지원한다.

마커는 `view=compact`로 받고, 실패한 위치는 시간 기반으로 다시 묻는다. 지도 load 전에도
첫 카메라로 범위를 계산해 마커 요청을 시작하고, 위치 카탈로그는 나머지 페이지를 병렬로
받아 화면·필터 사이에 캐시하며 페이지 ETag로 다시 확인한다. 새로고침은 그린 마커를 남긴 채
다시 받는다. 자세한 계약은 [관리 지도 호출 줄이기](weather-admin-map-calls.md)를 따른다.

제공처 필터의 특보는 이벤트별 revision·상한을 적용한 key를 먼저 확정하고,
`(value_id, known_at)` PK LATERAL 조회와 날짜 범위로 전체 fact를 읽는다.
큰 fact JOIN이 특보 ranking 앞에 배치되는 계획을 피하며 원본 payload는 보존한다.

## 수집 일정 화면

`/admin/ops/collections`는 공용 화면이다. 일정마다 언제·왜 그 간격인지, 최근 실행의 시간과 부하, 하루 호출
한도를 보인다. 로그인하면 볼 수 있고, `admin` 역할만 바꾼다. 바꿀 수 있는 일정과 규칙은
[dagster-boundary.md](dagster-boundary.md) "화면에서 바꾸는 수집 일정"에 있다. Dagster 연결이 꺼져 있으면 메뉴에 나오지 않는다.

## 운영 콘솔의 호출과 로그 조회

실패 알림은 기본 50개씩 표시하며 상태·취소 포함 여부·쪽 크기를 바꾸면 첫 쪽으로 돌아간다.
공용 훅은 화면 상태만 관리한다. 조회 커서, 동작 권한과 실시간 구독은 Weather가 연결한다.

실시간 허용 목록, Dagster와 Prometheus의 출처 설정은 공용 검증기를 사용한다.
명시적인 HTTP와 HTTPS를 허용하고 기본 포트를 생략한 뒤 비교한다. 잘못된 실시간·Dagster
출처는 설정 오류로 처리하고 선택 항목인 Prometheus 주소 오류는 해당 지표만 비활성화한다.

`/admin/ops/calls`는 최근 24시간의 대상별 호출을 최대 200개로 집계한다.
`calls` 권한으로 집계와 의존성을 보고, `logs`도 있으면 개별 호출과 수신 요청 표본을 조회한다.
수신 표본 수는 전체 트래픽이 아니다. 상세 JSON에도 호출 URL과 사용자 식별 정보는 싣지 않는다.
첫 요청 실패, 조회된 기록 없음, 일부 원천 누락과 검색 한도 도달을 구분한다.

저장 로그의 다음 쪽은 첫 조회에서 정한 상한과 정렬 경계를 따른다.
이후에 저장된 과거 시각의 기록까지 고정되지는 않는다. 최신 상태는 첫 쪽부터 다시 조회한다.
브라우저가 다른 탭의 로그아웃이나 접근 거부를 감지하면 이전 조회 결과를 비우고 접근 권한을 다시 확인한다.
