## 2027-01-02 — 산불위험예보 후속

- [ ] `W-AREA-SYNC-EVENT-20270102` — 구역 예보와 특보 게시가 `sync.finished` 성공 이벤트를 남기게 한다. `area_forecast_store._publish`와 `alert_event_store`는 게시와 성공 기록을 한 transaction에 쓰느라 `finish_sync_run`을 거치지 않아 지표만 남긴다.

## 2026-12-26 — 기상특보 구조 바꾸기

- [ ] `W-ALERT-AREAS-20261226` — 기상특보를 위치마다 복제하지 않고 특보구역마다 한 벌로 저장한다. [설계](design/2026-12-26-weather-alert-areas.md)에 따라 지도 화면과 함께 구현했다. 현재 매시 복제 작업도 유지한다.
  - [x] 지도 카드와 상세의 특보 시안을 소유자에게 확인받는다.
  - [x] #437에서 구역별 상태와 위치 대응, 변경 추적 및 읽기 경로 구현
  - [x] 공식 파일 두 개로 대응표를 갱신하고 이전 유효기간의 이력 유지
  - [ ] 후속 검토: 매시 복제 작업과 기존 행은 유지한다. 변경하려면 별도 확인을 받는다.

## 2026-12-26 — 지도 날씨와 신선도의 첫 응답

- [ ] `W-FIRST-LOAD-20261226` — 관리 지도의 날씨와 데이터셋 신선도가 첫 요청에서 늦게 오는 것을 고친다.
  - [ ] 관리 지도의 마커 한 묶음(60곳)이 1초 안에 오게 한다. 응답의 뜻과 값은 바꾸지 않는다.
  - [x] 매시 특보 수집이 이미 넣은 발표를 모든 위치에 다시 처리하지 않게 한다.
  - [x] 신선도 첫 응답이 느린 원인을 가르고 고친다. 데이터셋마다 최근 실행을 찾는 색인을 더하고, 지점 수는 경보 지표와 한 표본을 함께 쓴다.
  - [x] 지도에서 "받는 중", "받지 못함", "자료 없음"을 나눠 보인다.
  - [x] 휴대폰 지도의 상세를 아래 시트로 옮기고, 지역 카드를 짧은 이름과 그림으로 실제 위치 가까이 둔다.
  - [x] 값 없는 응답을 되풀이하는 측정소를 "끊김"이 아니라 "원천 미제공"으로 센다.
  - [x] 공용 Python 1.17.0과 UI 1.15.1을 채택한다.
  - [ ] 배포한 뒤 지도와 신선도의 첫 응답 시간을 다시 잰다.

## 2026-12-26 — 지연 표시 다듬기

- [ ] `W-DELAY-FOLLOWUPS-20261226` — `W-ROTATION-FRESHNESS-20261226` 뒤에 남은 것을 한 PR로 고친다.
  - [x] 산악기상을 최근 관측 시각 세 개에서 관측소마다 가장 새 값으로 받는다. 방금 지난 시각만 받아 아직 올라오지 않은 관측소가 빠지고 있었다.
  - [x] 받은 지점이 크게 줄면 실행이 성공이어도 운영 화면과 경보에 드러낸다.
  - [x] 원천이 더는 주지 않거나 결측만 주는 지점을 "원천 미제공"으로 따로 세고, 제때 받지 못한 지점의 이름과 마지막 수신 시각을 운영 화면에 보인다.
  - [x] 일부 격자나 지점만 끊긴 것을 알리는 경보를 더한다. 차례를 기다리는 격자와 원천이 주지 않는 지점으로는 울리지 않는다.
  - [x] 데이터셋 화면과 알림에 코드가 아니라 한글 이름을 보인다.
  - [x] 데이터셋 화면의 지점 수 조회를 줄인다. 승인표에 기준 시각을 함께 적어 세대 표를 지점마다 찾지 않는다(마이그레이션 `0069_inventory_revision`).
  - [x] 상세 읽기의 `freshness.stale`이 받은 시각만 본다는 설명을 명세에 더한다.
  - [x] 예보 상세 상태를 매시 18분이 아니라 28분에 쓴다. 초단기예보의 승인보다 먼저 쓰면 그 차례의 격자가 한 시간 더 옛 값으로 남았다. 수집 간격은 그대로다.
  - [x] 글자를 키워도 지도 상세 카드가 행정 경계 문구와 요청 번호를 가리지 않게 한다.
  - [ ] 관리 저장소의 경보 규칙 사본에 새 규칙 세 개(`KorTravelWeatherLocationsShrunk`, `KorTravelWeatherLocationsLost`, `KorTravelWeatherLocationsUnknown`)를 옮긴다. 이 판을 배포한 뒤에 켠다.
- [ ] `W-NOWCAST-MISSING-GRIDS` — 기상청이 초단기실황을 결측으로만 주는 섬·해안 격자에 가까운 육지 격자의 실황을 쓸지 정한다. 지금은 쓰지 않는다.
  - 장점: 해수욕장과 섬에도 지금 기온과 바람이 보인다. 이미 받는 격자를 쓰면 원천 호출이 늘지 않는다.
  - 단점: 바다와 육지는 기온, 바람, 습도가 크게 다를 수 있어 틀린 값을 실제 관측처럼 보일 수 있다. 어느 격자까지 가까운 것으로 볼지 정해야 하고, 다른 격자의 값이라는 표시를 weather 명세와 PinVi 화면에 함께 넣어야 한다.
  - 다른 방법: 같은 격자의 초단기예보 첫 시각을 "예보"라고 밝혀 보인다. 자리는 맞지만 관측이 아니다.

## 2026-12-26 — 순환 수집의 지연 판정

- [ ] `W-ROTATION-FRESHNESS-20261226` — 격자를 나눠 도는 원천을 한 바퀴 안에서는 지연으로 보지 않고, 차례를 놓친 격자는 지연으로 보인다.
  - [x] export의 `source_status` 상한을 수집기가 센 회차 수에서 계산하고, 매 회차 받는 격자는 고정 상한으로 본다. 상세의 `max_age_seconds`는 원천마다의 상한에서 구한다. 필드의 이름과 뜻은 그대로다.
  - [x] 지점마다 판단하기: 상세 읽기의 각 부분과 마커에 `delay`를 더하고, 운영 화면에 데이터셋마다 몇 곳이 지연이고 끊겼는지 보인다. 기존 필드는 그대로다.
  - [ ] "지연 지점" 열을 상태 뒤로 옮기고 휴대폰에서도 보이게 한다. 지금은 상태를 가리지 않도록 640px보다 좁은 폭에서 뺀다. 공용 표가 열 자리를 고르게 해 줄 때(공용 T-534) 한다.
  - [ ] PinVi가 `delay`를 읽게 한다. 값마다 붙이는 지연 표시를 묶음의 `freshness` 대신 `delay.sources`에서 그 값의 `provider`로 정하고, `unknown`은 정상으로 보이지 않게 한다. PinVi 저장소의 일이고 이 API를 배포한 뒤에 한다.
  - 되돌리기는 이전 이미지로 바꾸면 된다. DB 변경은 없고, 상세 Valkey 값의 모양도 그대로다.

## 2026-12-25 — 공용 Python 1.16.0과 UI 1.14.0

- [ ] `W-COMMON-1-16-20261225` — 공용 두 버전을 채택하고, 묶음과 상관없는 정리를 같은 PR에서 먼저 한다.
  - API 계약을 규약과 대조해 맞춘다: 관리 헤더의 새 이름(옛 이름도 함께 받음), `/readyz`, OpenAPI 산출물의 직렬화. 화면 서버는 두 이름을 같은 값으로 보낸다.
    검증 오류 항목의 `field`·`message`, 지도 범위의 네 값.
  - 화면 규칙: 색 값은 `app/colors.css`에서만 정한다. 정책 검사에 색 정의 파일로 선언한다.
  - 화면 규칙: 글자는 12px 이상, 한글 라벨에 대문자 변환과 넓은 자간을 쓰지 않음, 빈 상태는 왼쪽 정렬, 전환 폭은 640·768·1024·1280px, 메뉴의 초점 표시.
  - 지도의 지역 카드는 고른 카드와 가리킨 카드까지 서로 겹치지 않고, 막히면 이웃 바로 옆으로 비킨다. 상세의 기온 글자는 상세 폭에 맞춘다.
  - 실패한 요청의 번호를 오류에 남기고, 공용 부품으로 오류 문구 아래에 보인다.
  - 탭 제목은 공용 셸이 "날씨 - 페이지"로 맞춘다.
  - 처리할 시간이 지난 동작을 로그 화면과 요청 추적에서도 운영 개요처럼 "결과 미확정"으로 보인다.
  - 공용 채택 검사는 이미 `policy` job이 `[adoption]` 설정으로 돌린다. 새 job은 더하지 않는다.
  - CORS가 요청 ID·`ETag`·`Retry-After` 헤더를 브라우저에 보이고, 명세에서 쓰지 않는 검증 오류 모델을 지운다.
  - 배포 때 일정을 멈추고 되살리는 일을 공용 도구로 바꾼다.
  - 되돌리기는 화면을 먼저, API와 code server를 다음에 이전 이미지로 바꾼다. DB 변경은 없다.
  - 나중: 지도의 지역 카드가 빽빽할 때 배치 계산을 줄인다. 연결선이 다른 카드 위를 지나는 것도 함께 본다.
  - 1.16을 배포한 뒤: 화면 서버가 옛 관리 헤더를 보내지 않게 하고, 그다음에 API가 옛 이름을 받지 않게 한다.
  - 핀과 묶음을 바꾸고, 지도 상세의 제목 높이를 묶은 임시 CSS를 지운다. 요청 번호를 꺼내는 앱의 함수를 공용 `readRequestId`로 바꾼다.

## 2026-12-25 — 공용 Python 1.15.0과 UI 1.13.0

- [x] `W-COMMON-1-15-20261225` — 공용 두 버전을 채택한다(common T-532). 되돌리기는 이전 이미지로 바꾸면 된다.
  - 수집 목록과 하루 시간표의 기록을 API가 뜰 때 미리 읽는다.
  - "결과 미확정"은 앱의 문구를 지우고 공용 문구를 쓴다. 누가 했는지는 이미 계정 이름으로 저장하고 있어 바꾸지 않는다.
  - 외부 작업을 기다리며 멈춘 실행(`SUSPENDED`)도 취소할 수 있고 실행 목록에서 거를 수 있다. 운영 개요의 진행 중 실행 수에는 넣지 않는다.
  - 2026-12-25에 배포했다. 세 화면에 걸리는 시간은 `W-COMMON-1-16-20261225`에서 이어 본다.

## 2026-12-25 — 공용 Python 1.14.1과 UI 1.12.1

- [x] `W-COMMON-1-14-20261225` — 공용 두 버전을 채택한다. 로그인과 첫 비밀번호 화면의 색, 첫 메뉴 "홈", 주소 갱신 대상이
  없는 까닭, 터치 화면 높이, 운영 개요의 "최근 동작"을 함께 고친다. 되돌리기는 이전 이미지로 바꾸면 된다(DB 변경 없음).
  2026-12-25에 배포했다. 세 화면에 걸리는 시간은 `W-COMMON-1-15-20261225`에서 이어 본다.

## 2026-12-24 — 공용 Python 1.13.1과 UI 1.11.1

- [x] `W-COMMON-1-13-20261224` — 공용 두 버전을 채택한다. 작업 기록을 자기 것만 보이는 조건과 실시간 `action`의
  권한을 공용 코드로 바꾸고, 위치 주소 갱신을 수집 화면에 보인다. 되돌리기는 이전 이미지로 바꾸면 된다(DB 변경 없음).
  2026-12-25에 배포했다. 주기 바꾸기 창의 속도는 `W-COMMON-1-14-20261225`에서 이어 본다.

## 2026-12-24 — 여러 계정 로그인과 Python 3.14

- [x] `W-ADMIN-ACCOUNTS-20261224` — 관리 화면에서 계정을 만들고 권한(관리자, 운영자)을 나눈다. 운영자는 조회, 수집,
  작업 실행을 하고 계정, 설정, 키, 삭제, 로그인 기록 조회는 관리자만 한다. 수집 간격 변경과 운영 동작의 기록에
  로그인한 계정을 남긴다(`W-ADMIN-ACTOR-20261223` 포함). 다른 계정의 동작 기록은 관리자만 본다.
  2026-12-24에 배포했다. 두 번째 계정을 만들어 기록에 이름이 남는지 보는 것은 NOT_RUN(소유자가 확인).
- [x] `W-PYTHON-314-20261224` — 이미지, CI, 잠금 파일을 Python 3.14로 옮긴다(common T-519). 공용 Dagster 호스트는 3.12
  그대로 두고 3.14 code server가 붙는지 확인한다. DB와 파일 형식은 바꾸지 않아 3.12 이미지로 되돌릴 수 있다.
  개발 PC에서 연결, 실행 하나, 되돌리기를 확인했다. 2026-12-24에 배포했고 수집과 감지기가 정상으로 돈다.

## 2026-12-23 — export 사전 구성 제거와 일정 조정 후속

- [x] `W-EXPORT-PREBUILT-DROP-20261223` — 쓰지 않는 표 `weather_export_prebuilt_builds`·`weather_export_prebuilt_pages`와
  함수 `weather_export_prebuilt_pages_reject_update`를 지우는 migration `0065_export_prebuilt_drop`. 배포 순서와 되돌리기는
  `docs/runbooks/odroid-deploy-drain.md` §2.0.1에 있다. 2026-12-23에 배포했다.
- [ ] `W-NOWCAST-DELAY-20261223` — 초단기실황을 그 시각에 받는다. 기상청은 정시 약 10분 뒤에 올리는데
  `python-kma-api`가 `HH:40`부터로 보아 `:20` 수집이 한 시간 전 자료를 받았다. 소유자가 15분 뒤로 정했고
  (2026-12-23) 라이브러리(python-kma-api #38)와 이 저장소의 고정 커밋을 바꿨다. 늦게 올라올 때의 처리는
  [dagster-boundary.md](architecture/dagster-boundary.md) "신선도"에 있다.
  - 근거: 2026-12-23 16시 자료가 16:12에 이미 모두 나와 있었고, 뒤에 다시 물어도 값이 같았다. 한 시각만 본 결과다.
  - 남은 확인: 배포 첫날 빈 응답과 물러난 횟수, 받은 값이 나중에 바뀌는지
    ([절차](runbooks/odroid-deploy-drain.md) §2.0.2).
- [ ] `W-PROVIDER-KEY-OLD-TABLE-DROP-20261223` — `0066`이 남겨 둔 옛 외부 API 키 표를 지우는 migration. `0066`을
  배포하고 새 표로 수집이 도는 것을 확인한 다음 배포에 넣는다.
- [ ] `W-OWM-FORECAST-SLOT-20261223` — 옮긴 시각을 배포한 뒤 하루치 run으로 `openweathermap_forecast`가 단기예보
  전에 끝나는지, `weatherapi_forecast`의 대기와 01:45 보존 정리가 늘지 않았는지 본다.
- [x] `W-ADMIN-ACTOR-20261223` — (`W-ADMIN-ACCOUNTS-20261224`에 합침) 여러 계정 로그인을 켤 때 수집 간격 변경과 운영 동작의 기록에 로그인한 아이디를 남긴다.
  동작 기록은 만든 사람만 다시 확인할 수 있으므로 계정을 나누는 변경과 함께 넣는다.
- [ ] `W-RELAY-PATH-20261223` — 중계 경로 정리.
- [ ] `W-CONTAINER-LOG-LIMIT-20261223` — 컨테이너 로그 보관 설정 정리.

## 2026-12-23 — [향후] 쓰는 곳이 없어진 service export 퇴역 검토

- [ ] `W-EXPORT-RETIRE-20261223` — `/v1/service/exports/*`를 부르는 곳이 남았는지 확인하고, 없으면 퇴역할지
  정한다(소유자 결정). 이 항목은 기록만이며 코드는 바꾸지 않았다.
  - 근거(2026-12-23): Map의 날씨 수집은 kor-travel-map #1706으로 끝났다. Map·PinVi·transport·forest·concierge·
    geo·Manager·common의 main에서 호출하는 코드를 찾지 못했다(PinVi에는 계약 사본만 있다).
  - 남는 것: export reader 코드는 Dagster의 상세 상태 writer(ADR-107)가 함께 쓰므로 API 경로와 나눠 본다.
    API의 페이지·선택 캐시가 export 전용인지 확인한다. 사전 구성은 2026-12-23에 먼저 없앴다.
  - 먼저 볼 이유: export를 다시 부르면 API가 몇 초씩 멈추는 현상이 되살아날 수 있다
    ([observability.md](architecture/observability.md)).

## 2026-12-18 — [향후] 컨테이너 베이스 이미지를 common T-510 권장안으로 통일

- [ ] `W-BASE-IMAGE-UNIFY-20261218` — 모든 이미지를 common [컨테이너 베이스 이미지 권장안](https://github.com/digitie/kor-travel-common/blob/main/docs/standards/container-base-images.md)
  (common T-510, 권장안·강제 아님)의 베이스로 통일하고, 발견 사항 최적화도 함께 진행한다. common §9 도입 순서 2번, 크기 S.
  odroid(arm64) 이미지라 QEMU 빌드 비용이 줄어드는 쪽이다. 이 항목은 기록만이며 Dockerfile은 아직 바꾸지 않았다.
  - python(`deploy/Dockerfile.python`): 이미 `python:3.12-slim@sha256:f77ac9e4…`(3.12.14/trixie), 단일 단계, root(`USER` 없음) →
    권장 `python:3.12-slim-trixie@sha256:<multi-arch index digest>`(§3·§4). uv cache id
    `weather-uv-py312-f77ac9e44ae9-uv01121-${TARGETARCH}`의 digest 앞자리도 함께 바꾼다. non-root 전환을 검토한다(§6.2).
  - uv 단계: `ghcr.io/astral-sh/uv:0.11.21` tag만 → `@sha256:ff07b86a…` digest 병기(PinVi·transport와 같은 값).
  - web(`deploy/Dockerfile.web`): `node:26.13.1-alpine@sha256:6bd9ab43…`, 전 단계가 대상 arch → `node:26.13.1-trixie-slim`.
    `next build`는 `$BUILDPLATFORM`에서, 런타임 node_modules만 대상 arch로 설치(transport frontend 선례, §7.1).
  - gateway(`deploy/Dockerfile.dagster-gateway`): `nginx:1.27-alpine` tag만 → digest 병기 + 권장 안정 줄(§3·§5.3).
  - QEMU 팁(§7): JS는 `$BUILDPLATFORM`, Python 의존은 wheel, cache mount id에 `${TARGETARCH}`, buildx builder 하나 공유.
  - 증거(§9 측정 항목): 두 arch 빌드 성공, 전후 이미지 크기, 같은 builder cold·warm 빌드 시간. 고른 digest는 common T-510
    §최근 채택 digest 표에 남긴다. 권장과 다르게 남기는 것은 이유 한 줄(§10).

## 2026-12-18 — [향후] 자격증명 암호화 key를 URL-safe Fernet 형식으로 정규화

- [x] `W-CREDKEY-URLSAFE-20261218` — **완료(2026-12-18, 배포에서 적용)**: odroid `.env` 백업(`.env.bak-wxkeyurlsafe-20261218T115936Z`, root 0600) 뒤 값 비출력 스크립트로 한 줄만 치환(32바이트 digest 일치), weather `fe1e0dcf` 배포(13:12Z API·13:17Z CS)로 반영. 새 API·CS 컨테이너 키 검사 OK(1개, URL-safe), 설정 화면 읽을 수 없음 0. 저장된 DB credential은 0행이라 재암호화 대상 없음. 아래는 원래 계획: odroid 공용 env의
  `KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`를 URL-safe Fernet 문자(`-`·`_`)로 바꿔 쓴다.
  - 사실(2026-12-18, 값은 출력하지 않고 확인): `/opt/kor-travel-odroid/.env`에 이 변수가 1개, 44자, 표준 base64
    문자(`+` 또는 `/` 포함)이고 디코드하면 32바이트다. common 1.8.1 `SecretCipher`가 받는 형식(정규식
    `[A-Za-z0-9_+/-]{43}=`)이고, #391의 `tests/test_credential_cipher.py`가 이런 key로 옛 token이 복호화됨을 증명한다.
  - 이유: concierge·transport key(URL-safe Fernet)와 형식을 맞춰 문서화된 형식 하나·검사 명령 하나로 두고,
    URL-safe 문자만 받는 비 Python Fernet 라이브러리에서도 안전하게 한다. 오늘 동작상 문제는 없다.
  - 핵심: `+`→`-`, `/`→`_` 치환은 **같은 32바이트**, 즉 같은 key다. key 교체(rotation)가 아니며 DB에 저장된 값을
    다시 암호화하지 않는다. 기존 token은 그대로 복호화된다.
  - 절차: (1) env 파일을 권한·소유자를 보존해 백업한다. (2) 값을 절대 출력하지 않는 스크립트(예: 파일을 읽고 쓰는
    python)로 그 한 줄의 값만 제자리에서 바꾼다. (3) 재시작 전에 새 형식으로 저장된 token 하나(또는 알려진 시험
    token)를 복호화해 확인한다. (4) weather API·Dagster 서비스를 재시작한다. (5) 확인이 끝날 때까지 백업을 둔다.
  - 쉼표로 구분한 여러 key 목록을 쓰게 되면 항목마다 정규화한다.
  - 시점: transport key를 같은 odroid 공용 `.env`로 옮기는 작업(digitie/kor-travel-transport draft PR #423)과 함께
    해 파일을 한 번만 건드린다.
  - 선택: weather 쪽 문서(`deploy/README.md` 형식 검사 명령)나 검사에 URL-safe가 아닌 key를 **경고만** 하는 항목을 더한다.

## 2026-12-12 — 단기예보 승인 만료(W9), PR 리뷰 대기

- [ ] `W-KMA-GRID-PARTIAL-DEPLOY-20261212` — API·CS 재빌드 → 0062 적용 확인 → 두 서비스 교체 순서다.
  부분 완료 시 `status='partial'`과 경보가 유지되는지,
  `allow_partial_grid_export`가 켜진 실행에서 정상 격자만 공개되는지 확인한다. 배포 24시간 뒤 단기예보 승인이
  24시간 이상 지난 위치 수를 기준값(2026-12-12 12시Z 288곳·220격자)과 비교한다.
- [ ] `W-KMA-FLAKY-GRID-20261212`(관찰): 격자 (59,125)(`krforest-dust-0051`)가 단기예보에서 KMA NO_DATA를 자주 받는다
  (12-04 이후 방문 14번 중 10번). 앱 재시도는 두지 않는 정책이다. 계속되면 KMA 문의나 라이브러리 차원의 NO_DATA 재시도
  (python-kma-api, ADR-004)를 검토한다. 지점 수에서는 수집이 끊긴 것이 아니라 원천 미제공으로 센다.

## 2026-12-12 — H1 healthcheck 인터프리터 제거

- [ ] H1-REPIN: kor-travel-common 핀 py-v0.1.0.dev7(`088fa94`)은 H1 2단계 PR #350이 올린다 — Manager compose가 weather code server를
  heartbeat 래퍼로 실행하려면 이미지에 dev7 `kortravelcommon.heartbeat`가 있어야 한다.
- [ ] H1-DEPLOY: 이 저장소 H1 1단계(api·web 이미지 curl) 배포가 Manager H1 PR 배포보다 먼저.

## 2026-12-12 — weather code server Python CPU(W8), PR 리뷰 대기

- `W-CODE-SERVER-CPU-DEPLOY-20261212`: code server 이미지 배포만(migration 없음). 배포 뒤 확인: 다음
  `kma_short_forecast_job`·`kma_ultra_short_forecast_job`의 publish_ms·fetch_ms, cAdvisor의 weather code server CPU
  (기준 1코어의 116~126%), 포인터 upsert(`INSERT INTO weather_current_values … json_array_elements`) 평균이 옛
  `unnest` 문장보다 늘지 않는지. 기준 run은 **2026-12-12 이후** 것만 쓴다 — 이 PR 전에 이미 단기예보 run이 약
  3,300초로 줄었다(그 전 publish 2,647초·fetch 1,086초는 비교 기준이 아니다). `pg_stat_statements`는 weather DB가
  아니라 공용 인스턴스의 `kor_travel_geo` DB, `x_extension` schema에 있다(`dbid`로 weather DB 문장을 거른다).
- `W-KMA-SDK-DATETIME-CACHE-20261212`(후속, python-kma-api): SDK `_forecast_item`이 행마다 `parse_kma_datetime`
  (`strptime`)을 두 번 부른다. 운영 초단기예보 run 표본에서 SDK 해석이 busy의 약 8%, 그중 `strptime` 약 4%다.
  weather에서 다시 구현하지 않고(ADR-004) 라이브러리에서 결과를 기억하게 고친 뒤 핀을 올린다.
- 남은 큰 몫(조사 결과): bind의 원천 재정규화(증명 계약이라 그대로), `WeatherValue` 생성 검증, artifact point JSON.

## 2026-12-12 — export attempt bookkeeping(W7), PR 리뷰 대기

- `W-EXPORT-ATTEMPT-HOT-DEPLOY-20261212`: 이미지 배포와 **같은 창**에서 one-shot migrate 0057. 운영 attempt 176만 행
  (failed 52.5만, 미결 1,147)을 다시 쓰고 기본키·`run_id`·미결 색인 둘을 새로 짓는다 — odroid에서 heap 읽기 약 12초 +
  en_US.utf8 기본키 정렬 약 40초 + 색인 빌드로 **ACCESS EXCLUSIVE 1.5~3분**(로컬 11.5초는 참고값만). 순서:
  1. 실행 중인 run을 먼저 비운다(2026-12-12 확인: 05:16부터 `running`인 단기예보 run `bd76…`, 계획이 안 닫힌 attempt 140개).
     run이 끝나거나 실패 처리될 때까지 migrate하지 않는다.
  2. instigator를 멈추고 API(`kor-travel-weather-api-latest`)와 Dagster code server를 멈춘다. Manager `ensure weather`는
     `docker compose up -d …`(kor-travel-docker-manager `backend/src/kor_travel_docker_manager/services/compose_service.py` `ensure_target`, 4874행, main `7d6917ff`)로 migrate one-shot을 먼저 끝낸 뒤 의존
     서비스를 새로 띄우므로, **옛 API·code server는 migrate 동안 계속 돈다** — API export 조회(`lock_timeout` 2초)가 그동안
     실패하고 옛 collector는 지운 `plan_reference_count`를 읽는다. 그래서 먼저 손으로 멈춘다.
  3. Manager migrate 단계에는 시간 상한이 없다: compose 호출이 `subprocess.run`에 timeout 없이 돈다(`compose_service.py`
     4366행), `kor-travel-weather-migrate`는 `restart: "no"` one-shot이고 API·Dagster가
     `service_completed_successfully`로 기다린다(`docker-compose.yml` 2507행). 4분 넘게 걸려도 끊기지 않으니 migrate
     컨테이너를 죽이지 않는다(죽이면 transaction이 rollback되고 처음부터 다시 돈다). 잠금 10초를 못 잡으면 이 revision만 실패한다.
  4. 배포 뒤 다시 잰다(기준 2026-12-12 1.4시간 창): attempt update/attempt(5 → 3 기대), `n_tup_hot_upd` 비율(9% → 계획
     닫기·봉인 몫. 로컬 67%였지만 운영은 동시 쓰기로 page 여유가 줄어 더 낮을 것 — 리뷰 부하 재현 49%),
     `n_tup_newpage_upd`, scope plan HOT(36%), 누적 attempt UPDATE WAL(12.3 GB/25일) 증가 속도, sweep 문장 평균(운영
     159.9 ms × 34,133번), fresh run 창 평균(운영 370.8 ms × 33,105번).
- `W-EXPORT-ATTEMPT-RETENTION-20261212`(후속, 소유자 결정): attempt와 수령 표 묶음(attempt 175만·scope plan 170만·
  chunk 167만·expected 167만·closure 161만·evidence 114만·validated 115만 행, 합 약 5.2 GiB)은 지우는 경로가 없다.
  게시 generation은 attempt FK가 없어 정리할 수 있게 설계됐다(W-MAP-07의 F6 잔여와 같은 일). 표가 커질수록 non-HOT
  update·삽입의 기본키 leaf FPI가 커진다.
- `W-EXPORT-PUBLISH-HOT-20261212`(후속 메모): 남은 non-HOT은 게시·퇴역 한 번이다(기본키 leaf FPI). 이것까지 없애려면
  미결 집합을 attempt 행의 색인 predicate가 아니라 작은 별도 표(삽입·삭제)로 옮겨야 하고, sweep·fresh·GC·퇴역 조회가
  모두 그 표를 따라야 한다. 0057 배포 뒤 운영 WAL로 이득을 다시 본 다음 정한다.
- `W-FACT-FK-CHECKS-20261212`(후속 메모): 1.4시간 창 FK 검사 약 91만 회(75.6초)는 `weather_values`의 위치·원천 FK와
  `weather_current_values` 위치 FK다. ingest는 이미 위치 행을 KEY SHARE로 잠근다. 지우는 것은 fact 무결성 결정이라 이번
  범위가 아니다(ADR-109가 포인터 → fact FK를 지운 것과 같은 판단이 필요하다).
- `W-EXPORT-ARTIFACT-DELETE-WAL-20261212`(조사 결과, 보류): artifact DELETE WAL은 행마다 압축 TOAST 쪽의 FPI라 GC
  순서로 더 줄지 않는다. 오래된 artifact의 절반이 아직 참조 중이라 시간 partition drop도 이득이 없다. client 압축(zstd)은
  DB의 `octet_length`·`sha256` CHECK(내용 증명)를 바꿔야 해 하지 않았다.
## 2026-12-12 — 끝난 export attempt 보존 7일(ADR-111, W8), PR 리뷰 대기

- `W-EXPORT-ATTEMPT-RETENTION-DEPLOY-20261212`: 앱 배포 + migrate 0058(`failed_at` nullable 열 추가 — catalog만, 잠금
  10초 상한). 첫 밤부터 보존 run metadata `export_attempts`의 `deleted`(밤마다 최대 40만)·`complete`·`timeouts`·
  `batch_size`·`error`와 observation `export_attempts_resume_after`를 본다. 첫 정리 대상 약 151만 → 약 4~5밤, 밤마다
  WAL 약 1.1 GB. run 전체가 7200초 상한 안에 끝나는지(정리 예산은 남은 시간에서 600초를 뺀다), 그 시간대 export
  503(재사용 페이지)이 없는지 확인한다. 첫 정리 밤에는 batch마다
  선택 캐시가 무효가 되어 Map :25·:40 읽기가 전체 freeze 경로로 느려질 수 있다(정상, 결과는 같다). 그 뒤 attempt `n_live_tup`가
  7일치(약 30~50만)에서 멈추는지, 표 파일 크기가 더 커지지 않는지(줄지는 않는다) 본다.

## 2026-12-12 — 공용 운영 콘솔(common ops console) 채택

- [ ] **OPS-CONSOLE-ADOPT-20261212 / P2 / Codex(진행 중, 2026-12-12 Claude에서 인계)** — PR① draft #360(원장·저장 표 0059). 인계 안내·남은 순서는 [ops-console-adoption-guide.md](ops-console-adoption-guide.md). common P0·Map/PinVi P1 뒤. common `docs/architecture/ops-console.md` §13.1 앱 채택 체크리스트 15항(common py `ops` extra 핀, 원장·로그 표 migration과 runtime `emit_event` EXECUTE만·CI `SET CONSTRAINTS ALL` grep, `{ops}`·capabilities, ticket·`Origin` 허용 목록, API origin WS 직결, 명명 operation 레지스트리, `emit_event` 생산 지점, Dagster tag·`application_name`, `calllog.instrument`, `RequestIdMiddleware`·`OpsLogHandler`, Manager `ops_monitor` 함수(외부 선행), 공용 Telegram 비밀, `purge_older_than`, 공용 화면, 라이브 e2e)을 끝낸다. weather 고유: Next
  `/api/dagster/{graphql,console}` 프록시 삭제(transport와 중복된 dagster-console), stdout 감사 → `ops_action`, polling → 원장 WS, Valkey는 fan-out에
  쓰지 않는다. 요약 [integration-map.md](integration-map.md#공용-운영-콘솔-채택-kor-travel-common-ops-console-2026-12-12).

## 2026-12-12 — export 읽기 상위 문장(일별 요약 건강도·fresh 후보·artifact payload, W4), PR 리뷰 대기

- `W-EXPORT-READ-QUERIES-DEPLOY-20261212`: 이미지 배포 + one-shot migrate 0056(fresh 후보 색인 `CONCURRENTLY` 교체 +
  artifact payload `SET COMPRESSION lz4`). 색인은 쓰기를 막지 않지만 `SET COMPRESSION`은 `weather_export_artifacts`의
  ACCESS EXCLUSIVE를 잡는다(한 번 1.5초 대기, 못 잡으면 2초 쉬고 다시, 5번까지 — 잡은 뒤에는 catalog만 바꿔 즉시 끝난다).
  대기마다 artifact 읽기·쓰기(export 페이지·publisher·GC)가 그 뒤에 줄 서 최대 1.5초씩 멈출 수 있으므로 **조용한 창**(사전
  구성·W5 순회·publisher tick이 몰리지 않는 때)에 돌린다. 다섯 번 모두 못 잡으면 이 revision만 실패하고 다시 migrate한다(멱등). 0052~0055와 같은 창이어도 되고 따로여도 된다. 배포 뒤 `pg_stat_statements`로 다시 잰다(기준 2026-11-17~12-11): 일별 요약 scope 상태
  join(31,687번 × 907 ms)·coverage(24,333번 × 267 ms) 호출 수, fresh 후보(26,396번 × 937 ms), artifact payload 묶음
  읽기(321,824번 × 66.5 ms)·단건(1,965,646번 × 6.4 ms)·INSERT(313,253번 × 41.9 ms). `pg_column_compression(payload)`의
  lz4 비율이 1주 안에 대부분이 되는지.
- `W-EXPORT-GC-REFERENCE-PASS-20261212`(조사 결과, 후속): DB artifact GC 참조 판정(`gc_candidates`, 92,643번 ×
  159 ms)은 digest당 블록 약 22개로 이미 색인 길이다(운영 EXPLAIN: 가장 오래된 64개 모두 live, 1,429 블록 중 570 디스크
  읽기, 계획 190 ms). 비용은 live 약 10만 개 전체를 하루 2.5번 다시 판정하는 전체 순회 자체다. 줄이려면 순회 주기를
  늦추거나(삭제 지연과 교환) 최근 live 판정을 기억해 건너뛰어야 한다(정리 job은 run마다 새 프로세스라 기억할 곳이
  필요하다). 소유자 결정 전에는 손대지 않는다.
- `W-EXPORT-PLAN-PRESENCE-20261212`(조사 결과, 후속): 승인 선택 캐시 hit의 plan 존재 검산(`scope_plans.attempt_id =
  ANY`, 198,483번 × 68 ms, 호출당 596행)은 캐시 항목이 같은 삭제 변경 번호에서만 재사용되므로 대부분 중복이다. 다만
  다른 요청의 더 새 RR에서 읽힌 선택을 이 요청의 RR로 검산하는 역할(새 세대가 안 보이면 다시 읽기)도 겸해 그대로 뒀다.
- 제공처 필터 마커(`markers?provider=`): 운영 호출 0건이라 그대로 둔다(#343이 받아들인 비용, 로컬 200위치 243 → 980 ms).
  fact 표 마커 색인으로 돌리는 안은 그 색인에 `provider`가 없어 선택 제공처가 그 위치의 주 제공처가 아니면 최신 revision을
  heap에서 하나씩 걸러야 해 지금보다 낫다고 볼 수 없다. 쓰이기 시작하면 다시 잰다(`W-MARKER-LOOKUP-INDEX-20261211`과 함께).

## 2026-12-11 — weather DB 상위 문장(재입장 조회·단기예보 행 정리·fact 색인·일별 요약), 배포 대기

- `W-DB-HOTSPOTS-DEPLOY-20261211`: `W-CURRENT-HOT-DEPLOY-20261211`과 **한 창에서** 0052~0055를 함께 올린다
  (`docs/runbooks/current-values-bloat.md` "0052~0055 배포"). 0054는 파티션별 `CREATE INDEX CONCURRENTLY`라 fact 읽기·쓰기를
  막지 않고, 옛 색인 DROP만 짧은 ACCESS EXCLUSIVE다. 호스트 load가 수백인 동안은 하지 않는다(weather #342 배포 뒤).
  배포 뒤 `weather_short_forecast_retention_job` schedule이 사라졌는지, `pg_stat_statements`의 `retained_short_first_keys`
  평균(6.3초 기준)·요약 reader 평균(143 ms 기준)·`COPY weather_values` 평균(333 ms 기준)을 다시 잰다.
- `W-EXISTING-FACTS-JOIN-20261211`(PR 리뷰 대기): 재수집 확인을 `(원천, known_at)` 쌍의 원천 색인 조회로 바꿨다(원인: 무작위 hash
  기본키 leaf 디스크 읽기, 계획은 이미 bounded). 배포 뒤 `pg_stat_statements`에서 `WITH fact_source_rows AS MATERIALIZED …`
  평균(운영 EXPLAIN 10~59 ms 기대)과 옛 `JOIN (VALUES … requested_fact_keys` 문장이 더 늘지 않는지 확인한다.
- `W-MARKER-LOOKUP-INDEX-20261211`(결정 필요): fact `ix_weather_values_marker_lookup`(파티션마다 약 300 MB)은
  `kinds` 없는 마커 fallback(운영 24일 35번)만 읽는다. 그 경로를 포인터 표로 옮기면 지울 수 있다.

## 2026-12-11 — 포인터 표 HOT 모양(0052, ADR-109) 배포·후속

- `W-CURRENT-HOT-DEPLOY-20261211`: drain 창에서 one-shot migrate 0052·0053 — 0054·0055(`W-DB-HOTSPOTS-DEPLOY-20261211`)와
  같은 창에서 함께(`docs/runbooks/current-values-bloat.md` "0052~0055 배포").
  확인: 다음 단기예보 run 뒤 `pg_stat_user_tables` HOT 비율 대부분, 포인터 upsert `mean_exec_time`(533 ms 기준),
  `kma_short_forecast_job` 시간이 발표 간격(3시간) 안.
- `W-SHARED-WAL-CONFIG-20261211`(소유자 결정, docker-manager 소관): 공용 인스턴스 WAL 설정. 11-17~ 24일 동안 cluster WAL
  2.46 TB 중 포인터 upsert가 923 GB(FPI 1억 7,800만)였고 checkpoint의 약 40%가 `max_wal_size`(2 GB)로 강제됐다.
  `wal_compression` off. `max_wal_size` 8~16 GB·`wal_compression=lz4`를 검토한다. 0052 뒤 WAL 양을 다시 재고 정한다.
- `W-SHORT-EXPORT-LIFECYCLE-20261211`(W1 PR, 리뷰 대기): 비용 분해 결과 export lifecycle 문장 시간은 작고 Python CPU
  (증명용 재정규화·digest)와 왕복이 컸다. 준비·close를 각각 한 transaction으로, capture 검증은 bind 집합 재사용(로컬
  collector 게시 −21%). 배포 뒤 단기예보 publish_ms 확인.
- ~~`W-EXPORT-READER-STATE-JOIN-20261211`~~ → 2026-12-12 W4 PR(`W-EXPORT-READ-QUERIES-DEPLOY-20261212`). 4표 join은 예보가
  아니라 **일별 요약** reader(`DailySummaryExports._selected_coverage`)였다 — cursor 페이지가 첫 페이지 판정을 잇는다.
  fresh 후보는 run 하나씩 색인 순서로 `limit`에서 멈춘다.
- 받아들인 비용: 제공처 필터 마커(관리 지도 소스 필터, `markers?provider=`)가 포인터 색인에서 revision 열을 index-only로
  읽지 못해 로컬 측정 약 4배 느려졌다(200위치 243 → 980 ms). 문제가 되면 그 경로만 fact 표 마커 색인으로 돌린다.

## 2026-12-05 — `daily_summaries` 퇴역 순서(Map `weather.daily_summaries` → weather W5 HTTP)

결정은 이미 있다(Map ADR-135·PinVi ADR-086·이 저장소 ADR-107): 지난 날 아침/점심/저녁 요약은 상세라 PinVi가 weather
`/v1/service/weather/*`에서 직접 읽고, Map은 `weather.daily_summaries` 데이터셋을 걷는다. 여기는 **순서와 이 저장소 몫**만
적는다. 정본 순서·읽는 곳 표는 [`weather-detail-state-cache.md`](design/weather-detail-state-cache.md) §9.

**weather 안에서 퇴역하지 않는 것**: 표 `weather_daily_summaries`·`_coverage`·`_progress`, publisher `refresh_daily_summaries`·
`prune_daily_summaries`, reader `DailySummaryExports`. 이 셋이 상세 표면의 `daily_summaries` 부분(writer `detail_builder`의
W5 순회, DB 경로 `detail_fallback.fallback_daily`)의 원천이다. 퇴역하는 것은 **W5 HTTP 경로 하나**
(`GET /v1/service/exports/daily-summaries`)이고, 그 유일한 외부 호출자가 Map Dagster `weather_state_daily_summaries`다.

순서(앞 단계가 운영에서 확인돼야 다음으로 간다):

1. **PinVi** — trip view(`trip_weather_batch.py`)의 지난 날·오늘 끝난 구간 요약을 Map `sections=daily_summaries`에서
   weather `POST /v1/service/weather/locations/batch`(`sections=["daily_summaries"]`)로. resolver
   (`weather_map_resolver.RESOLVER_SECTIONS`)에서도 `daily_summaries`를 빼고, 요약 위치는 weather `/resolve`의
   `daily_summaries` 선택으로 고른다. 배포 뒤 PinVi가 Map에 `daily_summaries`를 요청하지 않음을 확인한다.
2. **Map** (`T-STATE-WEATHER-DAILY-RETIRE`) — 데이터셋·job·schedule·묶음 `sections=daily_summaries`·설정
   `weather_daily_summary_days` 제거, OpenAPI 재생성 → PinVi 재vendor → pair 회전. **job을 지운 배포가 먼저**, 그 뒤
   일회 정리로 Valkey 키(Map 설계 D3 7). `weather.forecast_external`은 PinVi 기본 화면(카드·trip·resolver가 style 기본값
   또는 명시로 `external`을 받는다)이 쓰므로 **남긴다**.
3. **weather** (`W-DAILY-W5-HTTP-RETIRE-20261205`) — 아래.
4. **weather, 소유자 결정** (`W-DAILY-RETENTION-20261205`) — 아래.

- [ ] **W-DAILY-W5-HTTP-RETIRE-20261205 / P2** — 선행: 2단계 Map 배포가 운영에 있고, weather API 접근 log에서
  `GET /v1/service/exports/daily-summaries`가 하루 이상 0건(2026-12-05 실측: 컨테이너 기동 약 20시간 동안 310건, 전부
  n150 `192.168.1.14` = Map Dagster). 그러면 route·`ExportPage[ExportDailySummary]` 응답 등록·frozen export 계약 시험의
  W5 항목을 지우고 OpenAPI를 재생성한다. **reader(`DailySummaryExports`)와 `export_reader_factory`의 `daily-summaries`는
  남긴다** — `detail_builder.traverse_export`가 in-process로 쓴다. 같은 PR에서 `integration-map.md` Map 행의 W5를 지우고
  PinVi에 vendored weather OpenAPI(`kor-travel-weather-openapi.json`·`-detail-openapi.json`) 재vendor를 요청한다.
  `W-EXPORT-PREBUILT-W5-20261124`(Map 소비자용 W5 사전 구성)는 이 시점에 소비자가 없어 닫는다(취소).
- [ ] **W-DAILY-RETENTION-20261205 / 소유자 결정** — 위 뒤에 남는 독자는 상세 표면뿐이고 그 창은 14일
  (`DAILY_SUMMARY_DAYS`, PinVi `MAX_DAILY_DAYS`)이다. 지금 보존 31일(`prune_daily_summaries`, W5 `days≤31`·backfill 31일과
  맞춘 값)을 15일(14일 + cursor 유예 1일)로 줄이면 운영 표(2026-12-05 실측 257 MB·약 13만 행·1,450위치,
  2026-11-04~12-04)가 약 절반이 된다. 정규화 fact 보존은 7일이라 **지운 15~31일 전 요약은 되살릴 수 없다**(되돌림 불가).
  선택지: (a) 15일로 줄인다, (b) 31일 유지(향후 trip 회고 등 긴 창 여지). 줄이면 reader `days` 상한·backfill 창도 14로
  맞추고, 공간 회수는 autovacuum에 맡긴다(VACUUM FULL은 잠금 때문에 하지 않는다).

## 2026-12-02 — 소비자 상세 상태 Valkey(ADR-107) 후속

코드·문서는 `feat/valkey-detail-service-api`에 있다(설계 [`weather-detail-state-cache.md`](design/weather-detail-state-cache.md),
운영 [`detail-state-valkey.md`](runbooks/detail-state-valkey.md)).

- [ ] **W-DETAIL-VALKEY-DEPLOY-20261202 / P1 (odroid, Codex)** — `/opt/kor-travel-odroid/compose.yml`에
  `kor-travel-weather-valkey`(`127.0.0.1:12204`, runbook §2 snippet) 추가, API·code-server에
  `KOR_TRAVEL_WEATHER_VALKEY_URL`·`_VALKEY_PASSWORD`, API에 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN` 주입, 두 writer
  job 수동 1회, `/v1/service/weather/status`가 `valkey: ok`·전 데이터셋 `loaded`. Manager `docs/ports.md`에 `12204` 등록.
- [ ] **W-DETAIL-VALKEY-MEASURE-20261202 / P2** — 배포 뒤 writer run metadata `{dataset}.bytes`·`.seconds`와
  `info memory` 최고점으로 설계 문서 §4 메모리 표와 `maxmemory 256mb`를 고친다. batch(50곳)·resolve p95를 Valkey/DB
  경로별로 잰다.
- [ ] **W-DETAIL-PINVI-20261202 / P1 (PinVi 저장소)** — PinVi 서버 상세 경로를 Map `/v1/service/weather/*`에서 weather
  `/v1/service/weather/*`로(Map 묶음 parser의 `MapWeatherLocation`·`MapWeatherSource` `feature_id` 선택화,
  서버 env `PINVI_KOR_TRAVEL_WEATHER_SERVICE_TOKEN`, `/resolve`의 `source_location_ids`를 장소별 보관). 계약은
  [`weather-api.md`](architecture/weather-api.md) "소비자 상세 읽기".
- [ ] **W-DETAIL-ALERT-CACHE-20261202 / P3** — 특보 부분은 지금 요청 때 DB에서 읽는다. 운영 지연을 보고 데이터셋으로 올릴지 정한다.

## 2026-11-24 — Map 호출 검토 이행 후속

코드 항목은 모두 머지됐다([검토 문서 §9](reports/2026-11-24-map-call-performance-review.md)). 아래는 남은 일이다.

- [ ] **MAP-CALL-ACCEPT-20261124 / P1** — odroid weather API·Dagster를 #290~#305 이후 이미지와 migration 0044로 배포(Codex)한 뒤 검토 문서 §7 수용 기준을 잰다: Map current run 시간·상한 초과 건수(7일 전후), 응답 header `x-export-status-proof`·`x-export-prebuilt` 분포, 첫 페이지 304 비율, 499(`weather_service_export_cancelled`) 건수, 야간 유지보수 중 지도 읽기 p95·`partitions_deferred`, 배포 직후 첫 마커 묶음 대 두 번째 묶음. `W-EXPORT-CURSOR-REUSE-20261124`의 수용과 함께 한다. 로컬 수치를 운영 수치로 옮기지 않는다.
- [x] **W-EXPORT-PREBUILT-TIMING-20261125 / 소유자 결정** — 결정 (a): cron `23,38` 유지, `weather_export_prebuild_job`의 `dagster/priority` 0→10(공통 규칙 예외). queue 대기 원인은 공용 instance 상한(weather location 3·instance 5)이 찬 동안의 대기와 tick 30초·직렬 launch 바닥(45~60초)이라 우선순위만으로는 꼬리(최대 5,742→579초, 시뮬레이션)만 줄고 예상 적중은 18%→19%다([`export-prebuilt-pages.md`](archive/export-prebuilt-pages.md) "결정과 적용").
- [x] **W-EXPORT-PREBUILT-ACCEPT-20261126 / P2** — 우선순위 10 배포(Codex) 뒤 하루: 사전 구성 run 생성→시작 분포·꼬리, `ktw_export_prebuilt_decisions_total{outcome}` 적중 비율, 같은 기간 특보 발표 관측·transport 10 run의 queue 대기가 늘지 않았는지 본다(근거 수치는 위 문서 표). **닫음(2026-12-23)**: 사전 구성을 없애 더 볼 것이 없다(취소).
- [x] **W-EXPORT-PREBUILT-CAPACITY-20261126 / 소유자 결정 (Manager 저장소)** — 적중 29%(시작 지연 ≤30초 가정 수치)에 닿으려면 공용 instance 용량이 필요하다: 시뮬레이션상 weather `dagster/code_location` 상한 3→4만이면 22%, 4 + `max_concurrent_runs` 5→6이면 29%(우선순위 무관). odroid 부하·provider 동시 호출과 함께 Manager가 정한다. 37%를 넘으려면 Map 순회 시각(b) 또는 부분 재사용(d)이다. **결정·머지(2026-11-28)**: 소유자가 odroid weather location 상한 3→4·`max_concurrent_runs` 5→6을 승인했고 Manager PR #657(머지 `4f7ede8`, Manager ADR-69)이 `hosts.odroid`에 반영했다. transport 3·geo 1은 그대로다. 우선순위 10 예외도 Manager `docs/dagster-tenant-fairness.md` §3에 기록됐다. 운영 적용(Manager 설치 → `dagster-plane converge`)은 소유자 몫이며 아직이다 — 2026-11-28 읽기 전용 확인으로 odroid daemon은 여전히 5·weather 3이다.
- [ ] **W-EXPORT-PREBUILT-CAPACITY-DEPLOY-20261128 / P2** — Manager #657 운영 적용 뒤: daemon `dagster.yaml`이 `max_concurrent_runs` 6·weather 4인지, 사전 구성 run 생성→시작 p75(시뮬레이션 42초)와 적중 비율(`W-EXPORT-PREBUILT-ACCEPT-20261126`과 함께), weather code-server 메모리(상한 2.5 GB)·OOM, 외부 provider 429, 다른 테넌트(transport·geo) queue 대기와 odroid load를 1~2주 본다. 나빠지면 Manager에서 두 값을 되돌린다. **2026-12-23**: 사전 구성 run 항목은 빠진다. 상한 두 값의 관찰만 남는다.
- [x] **W-EXPORT-PREBUILT-W5-20261124 / P2** — A3의 W5(daily-summaries, days 14) 사전 구성 프로필. 설계 `docs/design/weather-performance-use-cases-20261109.md` §P0-A대로 요약 watermark·coverage digest·날짜창·partial 경계를 key/proof에 넣고, 가산 opt-in 계약(`summary_watermark`·`summary_as_of`·전체 count/hash)을 OpenAPI·TS 타입과 Map 소비자 검증과 함께 바꾼다([`docs/archive/export-prebuilt-pages.md`](archive/export-prebuilt-pages.md)). **닫음(2026-12-23)**: 사전 구성을 없애 더 볼 것이 없다(취소).
- [ ] **W-EXPORT-FREEZE-STALE-20261124 / 소유자 결정** — current freeze 예산 초과 때 503 대신 `_previous_success`를 `source_status=stale`로 줄지 정한다. Map #1542가 503을 상류 미준비로 건너뛰므로 지금은 필요가 크지 않다. 근거 [`reports/2026-11-24-export-freeze-split.md`](reports/2026-11-24-export-freeze-split.md).
- [ ] **MGR-WEATHER-READY-20261124 / P2 (Manager 저장소)** — Manager 배포 verify가 `/ready`를 최대 60초 보고(초과는 경고), web healthcheck를 Manager 선언에 옮긴다(사전 구성 hook은 2026-12-23에 없어졌다). HAProxy 트래픽 게이트 여부도 Manager가 정한다([`weather-api-prewarm.md`](architecture/weather-api-prewarm.md)).

## 2026-11-17 — 공통화 재조사 계획 포인터

- [ ] **COMMON-PLAN-20261117 / P2** — kor-travel-common의 공통화 재조사 계획(`docs/plan/commonization-plan-2026-11-17.md`) 가운데 Weather가 실행하는 task를 추적한다. 선행 없음: Common `T-468`(공용 UI를 직접 쓰도록 수정, 검증 중), `T-465`(관리자 프론트 `lib/navigation.ts`의 판정 본체를 공통 `sanitizeLocalPath` 호출로 바꾸는 중복 제거. 구현 간 검증 차이는 #244로 이미 맞췄다. `%20`이 든 경로처럼 결과가 달라지는 입력이 있어 받아들일지 먼저 정한다). Common 작업 뒤: `T-467`(guard 호출 SHA를 Common이 지정한 채택 커밋으로, `T-024` 뒤), `T-466`(선택형 패키지 `@kor-travel/admin-kit` 채택, `T-221` 뒤), `T-481a`(기존 공용 태그 함수에 위임하는 시험 추가, 검증 중). Common `T-025`(ui·tokens patch 릴리스) 전에 `T-467`이 병합되지 않으면 그날 ui·tokens를 재vendor해야 한다(Common은 릴리스 전에 이 팀의 확인을 받는다). `T-466`은 새 guard를 쓰고 있으면 첫 단계로 호출 SHA를 Common이 지정한 admin-kit 채택 커밋으로 올리고 ui·tokens를 재vendor한다. 범위·수용 기준·되돌리기는 Common `docs/tasks/`의 상세 파일이 정본이며 여기 복제하지 않는다. 시점은 Weather 유지 팀이 정한다.

## 2026-11-17 — 읽기 성능 계획(세 서비스 공통)

- [ ] **READ-PLAN-20261117** — Map 저장소의 [읽기 성능 계획](https://github.com/digitie/kor-travel-map/blob/main/docs/reports/2026-11-17-read-performance-plan.md) §8(단계 순 작업 목록)이 weather 쪽 요청 `T-READ-WEA-01`~`04`(공개 읽기 시간 상한·단계별 지표, export의 싼 304와 페이지 고정 비용, cursor 페이지의 snapshot 만료 연장, 특보 최신성 조회의 색인 또는 상태 행)의 정본이다. 내부 개선의 정본은 그대로 [실사용 성능 개선안](design/weather-performance-use-cases-20261109.md)과 `W-EXPORT-SLOW-20261108`이며 겹치는 부분은 그쪽이 우선한다. 운영 PinVi는 날씨를 Map의 Valkey 표면으로 읽고 이 서비스를 직접 부르는 곳은 특보(`/v1/weather/markers`)뿐이므로, 이 저장소에서의 우선순위는 Map 적재의 완주와 odroid 부하다. 착수할 때 항목마다 이 원장에 개별 task로 옮긴다. Map PR이 머지되기 전에는 Map 브랜치 `docs/read-performance-plan-20261117`에서 읽는다.

## 2026-11-15 — Dagster 운영 수용 후속

- [ ] **DAGSTER-CONSOLE-RUNTIME-20261115** — 별도 배포 담당이 머지 소스로 이미지 적용 뒤 상세·경고 표시와 권한/상태별 실제 액션을 수용한다. 모의 요청·읽기 전용 schema 검증을 실제 액션 성공으로 소급하지 않는다. KMA 운영10/2와 소스 권고20/4를 구분하고 실제 계정 할당 범위도 확인한다.

## 2026-11-15 — 수집 신뢰성 후속

- [ ] **COLLECTOR-RELIABILITY-RUNTIME-20261115** — 배포 담당이 새 소스 이미지와 KMA 명시적20회/초를 적용하고 정규 수집·관리자 상세를 실제 수용한다. 이 작업의 테스트·머지 범위에서 운영 변경은 하지 않는다.




- [ ] **W-EXPORT-CURSOR-REUSE-20261124** — current cursor 페이지의 상태 판정 공유·페이지 상한512·artifact 64개 묶음 읽기를 배포 뒤 수용한다(배포는 Codex). 수용 기준: Map current cursor 페이지 p50 1초 미만, current 1 run 90초 미만, current `statement_timeout` 503 0건. 응답 header `x-export-status-proof`(`frozen`/`reused`/`computed`)와 `Server-Timing`, `ktw_read_stage_duration_seconds{resource="current",page="cursor"}`로 전후를 본다. 로컬 운영 규모 비교는 [journal](journal.md) 2026-11-24.
- [ ] **W-EXPORT-SLOW-20261108** — 완료 페이지 재사용은66.73~340.44ms이지만 최초·60초 만료 뒤 전체 구성19.70~54.41초로1초 목표는 미달이다. 원천 신선도·GC pin·불변 plan/세대 검증을 유지한 공유 읽기 모델의 비용을 다음 단계에서 검산한다. 반복 전체 재구성 worker는 폐기했고 SQL5초·상태60초와 원503/UNKNOWN을 보존한다. [최신 실측](reports/2026-11-08-aggressive-export-read.md), [이전 표본](reports/2026-11-08-remaining-read-and-overlap.md). 2026-11-10 이미지 배포 성공과 조회 한계는 [배포 정산](reports/2026-11-10-latest-main-image-release.md)에 기록했다.



# Weather 남은 작업

W-READ-COST-01 구현·DB0036·API 이미지·실제200/304 수용은 [완료 목록](tasks-done.md)과
[검증 기록](reports/2026-11-03-weather-read-performance.md)에 정산했다. 최초503의 지속 경합 유무와
운영 전후 성능 배율을 완료로 꾸미지 않는다. 문서·시험 전용 CI 후속은 제품 배포와 구분한다.

PR198의 API 새 이미지 반영·읽기 경합 재시도 분류는 [완료 목록](tasks-done.md)과 [운영 기록](reports/2026-11-03-pr198-api-release.md)에 정산했다. 아래 별도 과제는 그대로 남는다.

## 2026-11-03 — 전체 PR 새 이미지 반영 정산

새 이미지 반영·원 일정 복원·Manager 표식·PC/모바일 실제 검사는 [완료 목록](tasks-done.md)과 [배포 기록](reports/2026-11-02-all-pr-images-release.md)에 기록했다. 아래 미제공 자료·주차 보존 등의 별도 기능 과제를 이번 배포 성공으로 완료 처리하지 않는다.


## 2026-10-31 — 특보의 실제 구역 자료 연결

- [ ] **W-ALERT-ZONE-01 / P1** — 기존 KMA 특보 목록은 발표 관서·제목만 제공한다.
  공식 특보구역과 위치의 관계를 provider 라이브러리에서 연결하고 실제 구역별 적용을 검산한다.
  현재 API는 구역을 확인할 수 없는 특보를 위치에 적용하지 않고 미확인 안내를 반환한다.
  이를 실제 모든 구역의 특보 수용 완료로 확대하지 않는다. [판정 계약](reports/2026-10-31-alert-weather-separation.md).

## 2026-10-31 — 지역 대표값 운영 관측 후속

- [ ] **W-REGION-ALIAS-01 / P2** — 실제 지도에서 `경기`/`경기도`, `경북`/`경상북도`가
  별도 대표 그룹으로 나타난다. 행정구역 별칭을 정규화하고 동일 시도·시군구의 중복 대표값을 검사한다.
- [ ] **W-DETAIL-CURRENT-01 / P2** — 현재 일 최저/최고가 `/latest`에 없고 같은 날짜의 예보에만 있는 경우,
  날짜·제공처·발표 기준을 보존하는 명시적 보완을 검토한다. 관측 기온을 미래 예보로 바꾸지 않는다.

[운영 실제 화면과 미제공 경계](reports/2026-10-31-details-regional-live.md).

## 2026-10-29 — 최신 배포와 UI 수용 경계

API·웹·코드서버 `ad4ee535`와 schema0035·운영 표식 등록을 반영했다.
[실제 배포·복구·검증](reports/2026-10-29-latest-weather-deployment.md)을 따른다.
기능 재검증 15항목은 통과했고 최초 지도 조회의 HTTP504는 별개로 보존한다. 아래 **W-UI-CURRENT-01**의
최초 전체 조회·장시간 성능, retention 물리 정리, export 재개·Map 소비자 수용은 완료로 바꾸지 않는다.


## 2026-10-28 — 특보 후보 제한 한정 수용

W-MARKER-PREFIX-01의 원 후보 API-only 배포·첫60지점×3 수용은
[완료 목록](tasks-done.md#2026-10-28--특보-후보-제한-api-단독-배포와-첫-cold-수용)으로 옮겼다.
[운영 수용 범위](reports/2026-10-28-marker-prefix-deployment-acceptance.md)를 따른다.
아래 기존 마커·UI 과제의 이전 실패는 이력으로 보존하며 전국 전체·장시간 성능,
공유 plane 건강·retention·특보 지역 적용 정합까지 완료로 확대하지 않는다.

## 2026-10-28 — retention 현재 수용 경계

- [ ] **W-RET-COMPLETE-01 / P1** — 자연7 SUCCESS·8 materialization 21만facts 진척과 별개로 과거6h 물리 정리 완료·미래값 보존을 수용한다. 8 materialization은remaining/budget_exhausted이며 lag는위치상한이다.
- [ ] **W-RET-COST-01 / P2** — parent+16leaf retention index와 current PK는정상이다. current11index/INCLUDE4·NOT VALID FK17·통계추정만으로 비용원인을단정하지말고 한가지가설을별도검토된측정으로확인한다.
- [x] **W-UI-BASIC210-01** — 현재API210/웹5098의 기존 공개기본UI21·실제 인증/지도/목록·소유정리를 후속20.241초 실행으로 수용했다. 첫125실패·옛39이미지비증명은보존한다.
- [ ] **W-UI-CURRENT-01 / P2** — 2026-10-29 현재 ad4ee535의 기능15(상세·제공처·PC/모바일)는 별도로 통과했다. 최초 HTTP504·전국 마커/장시간 성능·공유 plane 장시간 검증은 미완이며, 옛 API210/웹5098의 기본21이나 cold 25초 수용과 합치지 않는다.

[실측·소스정합·원실패와한계](reports/2026-10-28-retention-catalog-and-current-source.md)를따른다. 아래W-OPS-04의첫자연SUCCESS는현재부분수용됐지만6h완료/유입비교는미완이다. export publisher는취소desired STOPPED로유지하며재개/GC설정전환은이번범위가아니다. 아래기록은각시점의이력이다.

## 2026-10-27 — Codex PR 리뷰 정리(W01~W15) 후속

리뷰 정리 PR(브랜치 `review/codex-10d-weather`)에 넣지 않고 남긴 항목이다. 상세 근거는 PR 본문.

- [ ] **W-OPS-08 / P0 (소유자 결정)** — 운영 `KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS` 확인. 기본값의
  tomorrow_io·weatherbit·weatherstack·accuweather는 export 경로가 없어 `/current`·external·W5가 설계상
  503이다. Manager env 명시 또는 W1~W5·W4에 '실제 구성된 provider' 판정 도입(설계 변경) 중 결정.
- [ ] **W-MAP-06 / P1** — publisher 처리량·후보 단위 격리·잠금 없는 판정·tick 단위 Dagster 조회
  기억(리뷰 W08)은 #176(머지됨)이 고쳤다. 배포 뒤 운영 처리량과 pending 수·oldest age·결과별 gauge를
  실측한다.
- [ ] **W-MAP-07 / P1** — owner epoch fencing(F4): 봉인된 정확 성공 후보가 새 claim만으로 퇴역하는
  문제. export_heads.py(#175 수정 중)와 함께 설계한다. bind 잠금 범위(F9)·planless/unclosed 성공 run
  attempt 정리(F6 잔여)도 #175 머지 뒤.
- [ ] **W-MAP-08 / P2** — 신선도/상태 의미(F12/F30/F46), since delta tombstone(F14/F25), selection_key
  열+인덱스(F16), artifact guard 모드 분리(F10/F19/F20), 위치별 quarantine(F21/F31), 별도 problem code
  (F8/F23), 410 media type(F26), approved_locations GC(F35), winner 정책 revision(F36),
  per-metric sample count(F28), marker 특보 projection identity(F37).
- [ ] **W-OPS-09 / P2** — CI Playwright 실행(F44), KMA fill quota 기본300의 키별 허용량 확인(F47),
  metrics mmap 압축(F48), ValuesMissingHigh 경보 재보정(F49). #174 범위: retention 관측 이벤트(F50),
  0021 parity 시험(F51), 주소 문서(F52).

## 2026-10-27 — 소유자 결정: export 일시중지·current job 분리·artifact GC 전환

[결정 기록](decisions.md)을 따른다. 소유자 "권장대로"(2026-10-27).

- **상태 — export 목표 일시중지(소유자 2026-10-27).** Map `weather_state_*` schedule(locations 제외)과
  PinVi weather flag는 꺼 둔 채로 둔다. 다시 켜는 것은 소유자 재개 지시 뒤다. KHOA 해수욕장 한 곳의
  catalog 좌표 수정도 재개 때까지 미룬다. 아래 W-MAP-05·Map 소비자 수용은 재개 전까지 진행하지 않는다.
- [ ] **W-EXP-SPLIT-01 / P1 (2026-11-02 #194 배포 — 승격 지연 실측 수용 대기)** — openweathermap·weatherapi·open_meteo의
  `<provider>_weather_job`이 current와 forecast를 한 run에서 받아, 승격이 run 전체 SUCCESS를 기다리는
  동안 current가 약 1시간 늦게 공개된다. current와 forecast를 **별도 job**(별도 schedule·run group)으로
  나눈다. "run SUCCESS 뒤에만 승격" 규칙은 그대로 두고 step 단위 승격 판정은 도입하지 않는다. 수용:
  current 승격 지연이 current job 소요 시간 수준으로 줄고, forecast 실패가 current 승격을 막지 않으며,
  provider 호출 수·quota가 분리 전과 같거나 적다.
- [ ] **W-EXP-LANE-01 / P1 (소유자 2026-11-02: 지금은 그대로, #196 배포 뒤 재측정)** — 외부 slow lane(상한 1)은
  분리 전부터 용량을 넘었다. 2026-10-29~11-02 성공 run 소요는 open_meteo 200~223분, openweathermap 60~82분,
  weatherapi 26~36분이다. 3시간 주기에 sweep이 약 5시간이다. 분리 뒤 2026-11-02 12:10Z에는 open_meteo_forecast가
  09:57Z부터 2시간 넘게 돌았고, 그 뒤에 open_meteo_current·weatherapi_forecast·openweathermap_forecast가 대기열에 있었다.
  current part도 긴 forecast sweep 뒤에서 기다린다. 선택지: (a) current part를 fast lane으로(동시 sweep·
  openweathermap 겹침 위험), (b) open_meteo 위치 상한 380→약 150(env만, quota 중립), (c) 둘 다. #196 배포 뒤
  같은 지표(provider별 sweep 소요·slow lane 대기 수·current 승격 지연)를 다시 재고 결정한다.
  2026-11-02 #196 배포 뒤 재측정(12:00Z~): current part는 3~11분, forecast part는 여전히 길다(open_meteo
  forecast tick 11:17 겹침 skip, inventory p50 5.3h; openweathermap forecast 마지막 10:57, p50 1.9h). export 첫 페이지
  freeze는 slow lane 한가할 때 current 27·short 118·external 89초, 동시 진행 때 46·196·149초(journal 11-03).
- [ ] **W-EXP-GC-01 / P1 (2026-11-17 보완)** — 운영 artifact 볼륨 약 72.36GB에서 GC가
  여전히 dry_run이며 전체 참조 조회 timeout과 매 tick flat 디렉터리 재시작이 관측됐다.
  제품 기본을 delete로 바꾸고 후보 digest별 참조 확인·tick 간 탐색 재개를 적용했다.
  운영의 명시 dry_run은 정상 release 적용 시 별도 조정해야 한다. 부모의 파일 정리와
  동시 수동 unlink/GC 호출은 하지 않는다. 실제 deleted counter·볼륨 변화·참조 안전성을
  확인하기 전까지 운영 해결 완료로 표시하지 않는다. GC의 제한된 eligible byte를 72GB
  전체 회수량으로 읽지 않는다. 의존성/GDAL/BuildKit cache 정리는 이 작업 범위가 아니다.
- [ ] **W-OPS-ODROID-01 / P2 (Codex 합의 필요)** — odroid에 현재 weather release 기록이 없어 최신
  `images.yml` 없이 재생성하면 조용히 옛 이미지로 돌아간다(2026-10-27 weather173/176 배포가 엇갈림).
  `/srv/ktdm-releases/weather-current` 표지와 runbook 문구를 [제안](reports/2026-10-27-odroid-weather-current-release-pointer.md)했다.
  합의 전 odroid는 바꾸지 않는다.

## 2026-10-27 — 실제 마커 지연과 다음 배포 절차

- [ ] **W-MARKER-01 / P1** — #173의 배포/0034·PC375 지도 수용은 통과했으나 실제60×3
  본문19.506/29.884/28.324초로25초 상한 미달. 저장된 요청/시각과 SQL predicate/index/조인/정렬로
  병목 하나를 식별하고 최소 변경을 제안한다. 전체 전국 완료·빠른 응답 수용으로 세지 않는다.
  PR180의 무필터API 경로와 실제6종류기본지도 경로를혼동한 분석은
  [정정보고서](reports/2026-10-27-marker-disconnect-admission.md)로정정했다.
  입장전취소DB진입 최소수정은전체게이트와운영효과가남았으며25초목표를완료로바꾸지않는다.
- [ ] **W-DEP-02 / P1** — 빈 drain 반환·safe_to_restore 변경·정방향 변이 앞의 취소 safepoint를
  검증하고 배포 전 존재한 marker4 인덱스 baseline을 rollback에서도 보존한다.
- [ ] **W-DEP-03 / P1** — 장기 예보 자연 종료는 pause/G 전에 기다리고 최종 짧은 재확인 후
  교체해 실황/특보·publisher 일정 중지 구간을 줄인다. 현재 r3를 소급 변경하지 않는다.

[실제 배포·수용 실패·원장과 한계](reports/2026-10-27-weather173-deployment-and-latency.md)를 따른다.
새 current1197행은 자연 재개 확인이며 예보 전체 완주·이전 공백 자동 backfill은 아니다.

## 2026-10-26 — metrics scrape CPU 후속

- [ ] **W-METRICS-01 / P1** — [PR #171](https://github.com/digitie/kor-travel-weather/pull/171)의 per-preflight raw key 제한 메모 구현·새10회귀·합성 비교·최종 CI/독립2인 검토와95020 병합·공식3이미지/0033 배포·기존 listener HTTP200·공개 UI21은 수용했다. **운영 ARM CPU/RSS 개선·실제 memo-hit·장시간 수용은 미완**이므로 이 상위 비용 과제는 완료로 바꾸지 않는다. 원래21RUN/2STOP만 복원했고 Map 연동 신규 활성화0이다. [배포 수용과 한계](reports/2026-10-27-weather171-deployment-closure.md), [합성 측정](design/2026-10-26-metrics-scrape-key-validation.md).

## 2026-10-25 — 조사 기반 지도·날씨 정보 후속

[웹·Android/iOS 조사](research/2026-10-25-weather-ux.md)와 [설계·수용 기준](design/2026-10-25-weather-map-improvements.md)을 따른다.
기존 admin 메뉴·조회 구조를 유지하며 필요한 API만 보완한다. 첫 [작은 UI 묶음](reports/2026-10-25-weather-ui-compact.md)은
색상·안내·헤더를 부분 구현했으며, 아래 항목의 전체 수용을 완료로 세지 않는다.

- [ ] **C-MAP-01 / P0** — Common 담당 공유 작업: Map 기준 외곽·가용 높이·상세 슬롯/테마 계약·Map 회귀·패키지 인계. Transport와 같은 작업이며 별도 구현하지 않는다.
- [ ] **W-UX-01 / P0** — 톤·compact 헤더 PR #169 머지 완료. 공용 dev.8 작업면·남은 높이·필터/상세 접기·명시 확장을 구현·검증 중이다.
  [최종 로컬 실측](reports/2026-10-25-weather-map-workspace.md)의 Common `a74ac80`/pack `71d9f6…`·UI34·타일 주입10·타입/lint/253단위·package build는 PASS다.
  독립 리뷰의 타일 회복 안내·목록 첫행 가림 P2를 실제 앱으로 재현·수정했다.
  [PR #170](https://github.com/digitie/kor-travel-weather/pull/170)의 최종 Docker·CI·독립 리뷰와 양 소비자/Common 통합 수용은 남아 있다.
- [ ] **W-UX-02 / P1** — 출처 i·긴 메타 압축 부분 구현. 특보·선택 시각·이후 시간별 흐름 우선 상세, 관심 요소·관측/미래 분리 유지의 전체 수용은 남아 있음.
- [ ] **W-UX-03 / P1** — 기존 forecast/marker 계약, DB 밖 목적지 좌표→적합 저장 anchor/부재·대표성·필터 보강, 주소/실행/교통 연결·API 동일 시나리오 수용.

아래 기존 인덱스는 2026-10-17 main39aafe0 기준 이력이다. 현재 PR #118의 부분 수용과 남은 게이트는 아래 최신 절을 따른다. 문서 PR 생성 전 감사 조회에서 OPEN PR0이었다. [전체 감사·증거·선행 관계](audits/2026-10-17-remaining-work.md)를 함께 읽는다. 과거 이전 백로그는 [deploy/n150.md](../deploy/n150.md)에 보존한다. python-airkorea-api의 tasks/resume/journal은 그 라이브러리 저장소의 문서다(2026-12-02부터 저장소 안 복사본 없음, git SHA pin).

코드·PR merge·실배포·운영 수용은 다른 상태다. 증거 미확인을 미배포 확정으로 쓰지 않는다. 현재 daemon 정책은 최신 사용자 지시에 따라 Geo·Weather·Transport RUNNING이다. 과거 OFF 기록은 당시 이력이며 현재 실행 지시가 아니다.


## 2026-10-24 Map 서비스 export — producer 구현 완료, 운영·소비자 수용은 별도

감사 기준 main은 `9aa0d339d016aaa80798c75de7115f14b043cbe5`(#164)다. W1~W5의
실제 collector/승인 head·현재/예보/상태/사전 요약 reader는 구현·머지됐다.
[현재 계약·PR 인계](reports/2026-10-23-map-service-api-handoff.md)를 따른다.
아래 source 완료 표시는 실제 운영 bootstrap·Map 소비·ARM 비용/GC 수용을 포함하지 않는다.

- [x] W-MAP-01 — 기존 X-Admin-Token 인증·DTO/OpenAPI/TS 및 웹 service 프록시 차단(#135).
- [x] W-MAP-02 제품 — receipt/계획·성공 head와 SDK/HTTP/KMA native 수집 연결,
  inventory·W1/W2 frozen reader·W3 외부/단기/중기 grouped reader 구현(#136~#160).
  root/epoch·실패 stale·미승인503·publication watermark를 유지한다. reader 수명 #162와
  source vector8,192/메타데이터 상한 #164를 포함한다.
- [x] W-MAP-03 — 사용자 승인에 따른 OBSERVED와 KMA 실관측 NOWCAST의 W5 관측 eligibility 선택.
  일반 예보·외부 예측 NOWCAST는 제외한다.
- [x] W-MAP-04 제품 — 승인 관측 기반 bounded 사전 요약/coverage/checkpoint와 REST,
  다중 제공처 eligibility·새 SDK station·교차 provider 누락/이전 roster stale를 구현(#148/#152/#163).
  [집계](reports/2026-10-23-daily-summaries.md)와 [다중 원천](reports/2026-10-23-daily-source-eligibility.md)을 따른다.
- [ ] W-MAP-05 — API·CS·publisher의 같은 false-default flag/공유 NVMe artifact 권한을
  실제 배포하고 승인 source별 정상 bootstrap·필요 요약 초기 투영을 수용한다. 운영 #130 관련
  배포 이력은 후속 #135~#164 전체 API 적용의 증거가 아니다.
- [ ] Map 소비자 수용 — 응답 예시/OpenAPI/PR 전달 자료는 작성됐으나 실제 담당자 수령·
  reader/Valkey·REST/UI 적용 완료는 별도 확인한다. W1 null/stale 최초 참조와 W3
  next_since 전체 페이지 완료, W5 세 구간·미계산 stale/503을 검증한다.
- [ ] 운영 비용/GC — 실제 configured source 수가 catalog/cohort5,000·vector8,192·inventory20,000
  및 byte 상한을 만족하는지 확인한다. 같은 입력의 ARM CPU/RSS/PG WAL/latency·writer 영향,
  미처리 generation/checkpoint/frozen cursor live-root 보존·GC/파일 pin 수용 전 자동 ON하지 않는다.

아래 감사·인덱스는 당시 기준선이며 이미 구현된 W1~W5를 다시 만드는 목록이 아니다.

[2026-10-23 API 남은 작업 감사](audits/2026-10-23-map-api-remaining.md)를 함께 읽는다.

## 완료한 한정 범위

- [x] #107/#108 수집 CPU/복사 경로 개선 source MERGED. 실제 이미지/UI 수용과 동일 workload 전체 수집 성능 측정은 구분한다.
- [x] #109 source MERGED/CI 성공·CS 최신 이벤트 모듈 배포·UI36PASS·native retention complete_snapshot/영속8필드 Observation1개 확인. 정기 스케줄 완주 보증은 아니다.
- [x] KREX/KRForest adapter·산악 gate/streaming/공유 잠금, Common executor·분산예약/recovery, sampling/health 코드 존재와 머지 확인. 실제 최신성·복구/장시간 부하 수용은 별도다.

## 남은 단계

- [ ] W-OPS-01 / P1: 휴게소·산악 개별 native run/관측 최신성·누락 원인 RO 정산.
- [ ] W-OPS-02 / P1: NVMe canonical source/build 경로·consumer/관측 효과 증거 정산. source probe 부재와 대체 경로 미확인을 구분한다.
- [ ] W-DEP-01 / P1: Manager 정본의 옛 Weather probe와 실제 안전 override drift를 공통 소유자가 최신 main에 통합. #486/#488의 구 head를 blind merge하거나 현재 운영이 kill-probe라 단정하지 않는다.
- [ ] W-OPS-03 / P2: native/Common 단일 retry 소유권·선택 센서 상태·첫 평가/중단재개 수용. OFF에서 자동 활성화하지 않는다.
- [ ] W-OPS-04 / P2: 별도 승인된 재개 뒤 정기6시간 정리 처리량/deferred·미래 보존/진행 이벤트 수용.
  2026-10-27: 운영 job이 10-20 22:50Z 마지막 성공 뒤 상시 FAILURE(최근7일 FAILURE835)임을 읽기 전용으로 실측했다.
  원인(인덱스 머리 dead 재탐색·진척에도 Failure)과 수정(검사한 위치 이어 읽기·ctid 삭제·예산150초 설정·
  진척0/뒤처진 채 7회 연속 미감소만 실패)은
  [PR #174](https://github.com/digitie/kor-travel-weather/pull/174)와 [보존정책 2026-10-27 절](architecture/shortterm-retention.md#2026-10-27-상시-실패와-이어-읽기).
  남은 수용: 배포 뒤 첫 run SUCCESS·`resumed` 전환·`backlog_lag_seconds` 감소와 처리량/유입 비교.
- [ ] W-OPS-05 / P2: 같은 workload CPU/RSS·3h/12h 포함24h OOM/swap·실제 memory 정책 수용. PR #118의 고정 격자 입력 RSS 약15% 감소·DB 포함 CPU 동등 및 복구2건은 아래와 같이 부분 수용했으며 전체·장시간 조건은 남는다.
- [ ] W-DOC-01 / P2: 실제 경로/효과 증거 확정 뒤 옛 runbook 현행 절차만 최소 갱신. T-WEA-03/04는 조건부 후보로 유지한다.
- [ ] W-OPS-06 / P2: 회수 sensor 예산·정체 경보(2026-10-21 PR) 배포 뒤 수용. code-server 재빌드, 규칙 reload, `ktw_sync_recovery_stalled` series(dagster job, 0) 존재, sensor tick이 `stall:null` cursor로 성공하는지 확인. daemon 재개는 별도 승인.
- [ ] W-OPS-07 / P2: 외부 provider run group 분리(2026-10-21 PR) 배포 뒤 수용. 공용 instance `tag_concurrency_limits`에 `kortravelweather/run_group=external_weather_slow` `limit: 1` 추가(Manager), slow 항목을 code-server 갱신 **전에** 넣는다(없으면 slow run이 group 상한 없이 돈다). 갱신 뒤 fast provider run이 `open_meteo` 진행 중에도 바로 시작하는지, 외부 run이 최대 2개(fast 1 + slow 1) 겹칠 때 odroid CPU·load가 견디는지 확인.

2026-10-17 당시 작업은 docs4개뿐이었다. 당시 사용자 승인 [skip ci] 문서 검토 범위이며 현재 PR #118의 제품 검증을 뜻하지 않는다.


## 2026-10-18 수집 카탈로그 CPU/할당 peak 개선

metadata 포함 카탈로그를 ORM 대신 DTO 컬럼 projection으로 조회한다. 실제 DB→DTO→target
1,450행 로컬 비교와 한계를 [측정 기록](archive/collector-catalog-cpu-20261018.md)에 기록했다.
두 명의 독립 소스 리뷰·exact-head CI·ARM64 API/CS native build·r4 prepare는 통과했다.
ARM 격리 fixture 10표본에서 CPU 중앙값 약 12.2%, Python 할당 peak 약 16.0% 감소했고
RSS의 실질적 저감은 주장하지 않는다. API/CS 배포065661ca PASS와 배포 후 WSL
Chromium1243 UI36 PASS/exit0를 확인했다. 이 수용 기록은 PR #117에 포함한다.
실제 provider 전체 수집 CPU/RSS·장시간 안정성·Kakao 실제 fallback/주소 전체 sweep 및
Track 1/2의 미검증 수용은 별도로 남긴다. 이전 pending 문장은 각 기록 시점의 이력이다.
Dagster daemon OFF를 유지한다.


## 2026-10-18 PR #118 비특보 예보 배치 메모리 개선 — 배포·UI 수용

제품 a8949778은 다음 위치가 상한을 넘기기 전에 기존 묶음을 게시하고,
격자·중기 예보의 staging·게시 상한을2500으로 분리했다. 특보 staging과
다른 provider의 공용 게시 상한은5000을 유지하며 한 위치는 나누지 않는다.
격리 PostgreSQL 전체667개·Ruff·최종 Python/frontend CI·독립 소스 리뷰2건이 통과했다.

Odroid의 고정 합성 입력(792fact×10위치)에서 기준/후보 각3회 비교를 두 측정군으로
수행했다. PostgreSQL을 포함한 측정군은 worker RSS 중앙값 약14.99% 감소,
합산 CPU 약1.29% 감소, 처리 시간 약2.02% 증가였다. CPU는 작은 표본에서 동등
수준으로 판단한다. SQL은107→125이며 전체 provider·전체 job·호스트의 개선율은 아니다.
실측은6421a4b에 상수2500을 주입한 결과이고, 실제 a8949778 기본값은 별도로
rollback+alias 및 commit 후 응답 오류의 복구2건을 통과했다.
각각2376+5544,4752+3168건으로 총7920건을 복구하고 정상 기준의 원천·fact·current
의미 digest 일치와 다음 재수집0건을 확인했다.

[상세 측정·원시 증거·복구 및 한계](reviews/collector-bounded-stage-20261018.md)를 따른다.
이번 제품의 ARM64 API/CS native 이미지 빌드와 각 이미지의 설치 소스67파일 검증이
통과했다. 운영 전환 f5cc3880에서 API/CS READY·기존 큐와 env 파일 보존·버전 외 runtime
환경 동일·daemon OFF를 확인했다. 배포 후 WSL Chromium1243 live UI는36/36 PASS,
exit0이며 Weather 세 역할의 실행 상태가 유지됐다.
[배포·UI 수용 증거](reviews/collector-bounded-stage-deployment-20261018.json)를 따른다.
PR #118은 머지·배포·UI 수용을 완료했으며 daemon OFF를 유지한다. 전체 수집·24시간 OOM/swap·자동 복구·Track1/2의 미검증
운영 수용을 완료로 바꾸지 않는다. PR #117의 RSS 미입증 문장은 당시
카탈로그 조회 범위의 기록이며 이번 격자 저장 실측과 구분한다.

## 2026-10-19 지역 관측 정산 진행

휴게소·산악 최근 성공 native 실행과 실제 저장 행을 대조했다. [개별 제외 원인과 최신성 한계](audits/2026-10-19-regional-acceptance.md)를 따른다. 좌표 없는 응답과 관측값 없는 응답은 별도로 집계한다. 당시 자동 재개·신규 live 수집 수용은 대기 중이었다. 신규 두 asset 수동 수용은 아래 후속 기록으로 완료했고 자동 재개는 보류한다.

지역 제외 집계 제품683e446d의 전체668·frontend214·CI·두 독립 소스 리뷰와 운영 API/CS 배포·UI36은 완료했다. 이 배포 수용과 후속 실제 신규 지역 수집·자동 주기 검증은 구분한다.


## 지역 수동 수집 후속 수용

[수동 지역 수집 수용](audits/2026-10-19-regional-live-collection.md)을 완료했다. 첫 probe 실패와 두 번째 DB6403건 저장 뒤 native IO 실패를 보존했고, 보강 후 r3의 두 asset native SUCCESS·DB 연결6403건/신규5256건과 수집 후 UI36 PASS를 확인했다. 휴게소 신규0건은 정상 재수집이며 산악은 좌표59·빈값16 제외를 실측했다. 제품 변경과 daemon 재개는 없다. 전체 주소 수동 갱신은 미검증, 예약 주소 갱신·보관·자동 복구·장시간 전체 수집은 daemon OFF 제약 아래 별도 수용으로 남는다.

## 2026-10-23 KMA 페이지 완결성 선행 보강 마감

KMA PR32와 Weather PR141을 머지했다. public PaginationReceipt를 lineage에 보존하고
불완전 페이지가 성공 staging으로 넘어가지 않게 한다. [검증·키 전환·한계](reports/2026-10-23-kma-pagination-contract.md).
최종 CI/두 리뷰·로컬PG788/frontend243·격리API3/UI11이 통과했다. W-MAP-01/02의 실제
collector/head·정상0·비용/frozen·W3/W5·운영 수용을 완료 처리하지 않는다.

## 2026-10-23 W-MAP-02 단계별 수용 정산

- 3B 내부KMA실황성공head는PR143 main476c9f11로수용(전체PG812·정확CI·2리뷰·격리API/UI).
- 실제nonempty collector opt-in/별도정확성공publisher는PR144 main089bdc32로수용(정확CI전체·집중33·2리뷰·격리API/UI). 기본OFF다.
- W-MAP-02 전체는계속미완이다. strict8category/실제KMA W1/W2 frozen reader는PR145 진행중이며, 모든provider/current·forecast W3·상태W4·사전요약W5·GC/비용gate·Map소비/운영수용은남는다. 위초기진행이력의3B미착수표현은이정산으로갱신한다.
