# Docker/app runbook

1. Compose 환경 파일에 PostgreSQL/UI secret,
   `KOR_TRAVEL_WEATHER_ADMIN_TOKEN`, 별도의 16자 이상
   `KOR_TRAVEL_WEATHER_METRICS_TOKEN`,
   `KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`(Fernet key, 교체 중에는 쉼표 목록 — `deploy/README.md`)를 주입한다.
   VWorld 지도 타일을 사용하려면 공개 타일 식별자
   `NEXT_PUBLIC_VWORLD_API_KEY`도 주입한다(Next.js 빌드 시 고정되며, 빈 값이면
   중립 배경 fallback).
   API와 Dagster에 같은 encryption key를 전달해야 시스템 › 설정(`/settings`)에서
   provider key override를 저장·복호화할 수 있다. `POSTGRES_PASSWORD`는
   `PGPASSWORD`로 전달되므로 URL-unsafe punctuation도 허용한다.
   Compose의 API/Dagster는 production profile을 강제로 사용하므로 admin token이
   없으면 기동하지 않는다.
   metrics token은 admin token과 달라야 하며 API Prometheus scrape 전용이다.
2. `deploy/deploy.sh`를 실행한다. `docker compose`를 손으로 직접 띄우지 않는다 —
   이 단계는 두 번 틀렸고, 스크립트는 두 경우를 모두 막는다.

   - **compose 파일**: `compose.yaml` 하나만 쓰면 모든 포트가 loopback에 묶인다.
     n150의 HAProxy는 Docker 밖에서 LAN 주소로 접속하므로, 그렇게 배포하면
     컨테이너는 전부 healthy인데 공개 hostname 3개가 모두 503을 답한다.
     `deploy/compose.n150.yaml`이 그 포트들을 LAN에 묶어 두므로, 배포 호스트의
     `.env`에 `COMPOSE_FILE=compose.yaml:deploy/compose.n150.yaml`을 넣어
     compose 명령이 무엇이든 이 override를 집어 들게 한다.
   - **`GIT_COMMIT`**: 이미지에 구워져 `/version`이 답하는 값이 된다. 빼먹으면
     `unknown`이 구워지고, 그러면 `/version`은 200과 함께 무엇과도 어긋날 수 없는
     값을 답한다 — 5번의 스모크 확인이 통과하면서 아무것도 확인하지 못한다.

   스크립트는 빌드를 detach해서 SSH가 끊겨도 중단되지 않게 하고, 확인할 주소를
   `docker compose port api 14101`로 compose에게 물어본 뒤 `/version`이 방금 배포한
   commit을 답할 때까지 기다린다. `migrate` one-shot 서비스가 `alembic upgrade head`를
   완료한 뒤 API/Dagster가 시작된다.
   이어서 `/ready`를 최대 60초 확인한다. 실패해도 경고만 하고 배포는 성공이다.
3. migration 복구가 필요하면 `docker compose -f compose.yaml run --rm migrate`를
   별도로 실행하고, `docker compose ... ps`에서 완료 상태를 확인한다.
4. API/Dagster/DB는 compose 기본값처럼 loopback/internal network에 두고,
   필요한 경우 인증된 gateway 또는 SSH tunnel만 web/API에 연결한다. DB port를
   인터넷에 직접 publish하지 않는다.
5. `/health`, `/version`, admin sync-runs에서 smoke를 확인한다. n150 운영 endpoint는
   API `https://weather-api.digitie.mywire.org`, Basic Auth로 보호된 Dagster
   `https://weather-dagster.digitie.mywire.org`(2026-09-30 공용 plane 전환 뒤에는
   `https://dagster.digitie.mywire.org` — Manager ADR-54; `14102`는 legacy profile로 운영에서
   기동하지 않는다, `deploy/n150.md`), web
   `https://weather.digitie.mywire.org`를 사용한다. 로컬 loopback 포트는 각각
   `14101`, `14102`, `14105`이며 PostgreSQL은 `14100`이다.
   Prometheus는 `14104` loopback에서만 동작한다(standalone compose 기준; Manager compose는
   `:14104` 전 인터페이스 bind — Manager `docker-compose.yml:3189` — 이고 `14103`도 `0.0.0.0` 기본,
   `src/kortravelweather/metrics.py:746`; LAN 경계는 호스트 방화벽, 아래 "odroid 운영 메모"). `curl -H
   "Authorization: Bearer $KOR_TRAVEL_WEATHER_METRICS_TOKEN"
   http://127.0.0.1:14101/metrics`와 `curl http://127.0.0.1:14104/-/ready`로 scrape를
   확인하고 public gateway에는 14104를 연결하지 않는다.

현재 migration head는 `0071_sync_run_dataset_index`이다. 장시간 KMA 실행은 그룹마다
heartbeat를 갱신하므로, 180분 동안 heartbeat가 없는 running row만 자동으로 failed
회수된다.

Next.js admin은 내부 네트워크에서만 노출한다. Dagster 14102는
`dagster-gateway` Basic Auth 뒤에 있으며, web의 server-side GraphQL proxy와
활성화한 API Dagster 브리지가 내부 `dagster-webserver:14102`에 직접 접근한다. Web UI 자체는 kor-travel-geo와 같이
로그인 form에서 발급한 signed session만 사용하고 Basic Auth를 허용하지 않는다.
n150 reverse proxy에서 외부 접근을 허용할 때는 조직 SSO 또는 TLS로 보호된
세션 로그인 경계를 사용한다. `WEATHER_API_INTERNAL_URL`과 `WEATHER_ADMIN_TOKEN`은
server-side 환경변수로만 주입한다. Next proxy가 브라우저에 backend token을
전달하지 않도록 한다. web middleware는 로그아웃 marker를 API의 PostgreSQL에
기록하므로 web replica가 늘어나도 세션 폐기가 공유된다. 이를 위해 web 컨테이너의
`WEATHER_API_INTERNAL_URL`과 `WEATHER_ADMIN_TOKEN`을 API와 동일하게 설정한다.
web은 GET/HEAD 요청의 폐기 확인 active 판정만 `WEATHER_UI_SESSION_CHECK_CACHE_SECONDS`(기본 10초,
`0`이면 끔) 동안 프로세스 메모리에 재사용하므로, 다른 replica에서 한 로그아웃은 읽기에 최대 그
시간만큼 늦게 반영된다. 상태 변경 요청(POST/PATCH/PUT/DELETE)은 캐시 없이 매번 확인한다. 저장소
장애는 캐시하지 않고 계속 503이다(`docs/architecture/weather-admin-map-call-resilience.md`).

서비스 key가 없거나 target이 비어 있으면 Dagster run은 실패해야 하며, 기존
immutable facts를 삭제하거나 부분 publish하지 않는다. MVP는 durable cursor 없이
매 실행에서 provider 응답을 재검증한다.

## odroid 운영 메모(계획, Manager ADR-58 proposed, 미구현)

- 위 1~5의 **로컬 compose 절차는 그대로다** — `compose.yaml`·`deploy/deploy.sh`·loopback 포트
  (`14100`/`14101`/`14102`/`14104`/`14105`)는 호스트와 무관하다. 운영은 이 저장소 compose가 아니라
  Manager compose(host network)이고 호스트는 Manager registry의 `weather` target이 정한다 — 지금
  n150, 계획은 odroid `192.168.1.13`. 운영 값(포트 동일·web `12205`·공용/자체 Dagster plane·전용
  PG `11000`·fresh DB·메모리·시계·전환 절차·odroid 상태)은 `deploy/n150.md` "계획: odroid 호스트"
  한 곳에 두고 여기 복제하지 않는다.
- 5의 운영 endpoint(`weather-api.`·`weather.`)는 HAProxy backend만 `.13`으로 바뀌고 이름은
  같다. odroid 자체 plane의 공개 host는 Manager ADR-58 열린 결정 §14-4(`weather-dagster.` 재사용 또는
  새 이름; Manager `KTDM_PROD_URL_DAGSTER` 선행)로 아직 정해지지 않았다 — 결정 전에는 URL을 쓰지
  않고, 5의 Dagster 주소는 n150 공용 plane 링크(`dagster.`)를 쓴다. smoke는 `/version`의 `git_commit`과 odroid access log의 peer(`192.168.1.14` =
  PinVi)로 확인한다 — 200만으로 판단하지 않는다.
- 운영자가 odroid에서 손으로 하는 것(계획): 규칙 변경 SIGHUP(`docs/architecture/observability.md`, 같은 절차를
  odroid 체크아웃에서), `scripts/weather_values_forward_partitions.py`·`weather_values_purge_default.py`
  (`deploy/n150.md` "0017" 절, 컨테이너명 동일). 접속은 WSL에서 `ssh digitie@192.168.1.13`(직접,
  2026-10-13부터), root 작업은 `sudo -n`(NOPASSWD 설정 완료). 긴 작업은 ssh timeout 밖(tmux/nohup)에서.
- 보류된 소유자 결정 중 이 runbook에 닿는 것: `KOR_TRAVEL_WEATHER_RETENTION_AHEAD_DAYS=7`
  축소 여부(Manager ADR-58 열린 결정 §14-17; `compose.yaml:66` 기본 7, 운영 `.env`로만 바뀐다) — 결정
  전에는 7 유지.
  `KOR_TRAVEL_WEATHER_RETENTION_DAYS`는 운영 7(2026-10-13 결정, `deploy/n150.md`)을 odroid root
  `.env`에도 명시한다.

## Dagster 버전 순서

code-server의 Dagster는 공용 webserver·daemon보다 높으면 안 된다. 배포 도구는 이 순서를 검사하지 않으므로 직접 확인한다.

- 배포 전: 공용 webserver의 GraphQL에 `{ version }`을 물어 `uv.lock`의 Dagster 버전(지금 `1.13.35`) 이상인지 본다. 낮으면 배포하지 않고
  공용 host를 먼저 올린다. 배포 서버에서 `odroid-deploy-drain.md`의 loopback 주소로 부른다.

  ```bash
  curl -fsS http://127.0.0.1:11002/graphql -H 'content-type: application/json' -d '{"query":"{ version }"}'
  ```

- 되돌릴 때: Weather를 먼저 이전 이미지로 돌리고 공용 host는 그 다음에 내린다.

## 운영 콘솔 실시간 채널 (PR③)

- 원장 migration `0059_ops_console_ledger`와 telemetry(PR②)를 먼저 배포한다. 이 단계는
  Weather API만 재생성한다. 브라우저는 Weather 공개 **API** origin의
  `wss://<weather-api-origin>/v1/ops/live`에 직접 연결한다. Next와 Dagster gateway를 경유하지
  않는다.
- Manager의 `ktdctl ops-console env weather` 결과에서 `KT_OPS_APP=weather`와
  `KT_OPS_LIVE_ALLOWED_ORIGINS`(관리 UI origin의 쉼표 구분 목록)를 API 서비스에 주입한다.
  `log.tail` 생산에는 PR②의 `KOR_TRAVEL_WEATHER_OPS_TELEMETRY_ACTIVE=true`가 필요하다.
  allowlist에는 API origin이나 wildcard를 넣지 않는다. `KT_OPS_LIVE_TICKET_SECRET`은 배포
  secret에서 32바이트 이상의 전용 값을 주입한다. API admin token, 세션 키와 공유하지 않는다. 키나 origin이 비어 있으면 capabilities에서 live가 빠지고,
  polling은 404, WebSocket은 연결 수락 전에 403이다.
- Manager 운영 Compose의 Weather API command가 Uvicorn을 직접 시작하므로 standalone Compose와
  같은 옵션을 추가한다.
  `--ws websockets --ws-ping-interval 20 --ws-ping-timeout 20 --ws-max-size 16384 --ws-per-message-deflate false`.
  OPNsense HAProxy의 **Weather API** backend는 WebSocket HTTP/1.1 upgrade를 허용하고
  `timeout tunnel`을 60초 이상으로 둔다. `Origin`과 `Sec-WebSocket-Protocol`을 upstream에
  전달하고 protocol 요청 헤더는 access log에 저장하지 않는다.
- 확인은 서버 측 admin token으로 `GET /v1/ops/capabilities`를 호출하여 `live`와
  `log.tail`을 확인한다. disposable 환경에서는 Common ticket 발급기로 만든 30초 ticket을
  `Sec-WebSocket-Protocol`의 두 번째 값으로 전달하여 HTTP 101, 선택된 `kt-ops-live.v1`,
  첫 `hello`의 `ledger_id`를 확인한다. ticket을 URL에 넣지 않는다. Next의 세션 기반 발급
  endpoint는 PR⑥이 연결한다. PR③의 Weather API는 검증을 담당한다.
- 되돌리기는 이전 Weather API 이미지/command로 재생성한다. live만 끌 때는 allowlist를 비운다.

## 운영 콘솔 Dagster 브리지 (PR④)

- `0059_ops_console_ledger`에서 `0060_ops_console_bridge`로 migration 한다. `alembic heads`는
  head 하나를 반환해야 한다. API를 켜기 전에 API와 Dagster code-server가 같은 Weather DB를
  가리키고 새 표 4개(run 요약, 실패 서명·발생, 경보 전달)를 읽을 수 있는지 확인한다.
- Manager API 환경에 `KOR_TRAVEL_WEATHER_OPS_DAGSTER_ORIGIN`으로 공용 내부 Dagster 웹서버
  origin을 넣는다. Manager의 web 서비스가 사용하는 내부 origin과 같다. standalone Compose는
  `http://dagster-webserver:14102`를 사용한다. 브라우저 공개 gateway 주소는 사용하지 않는다.
  브리지의 PostgreSQL DSN은 세션 advisory lock을 유지하는 직접 연결이어야 한다.
- `KOR_TRAVEL_WEATHER_OPS_BRIDGE_ENABLED=true`는 API와 Dagster code-server에 주입한다.
  API의 한 leader가 Weather 저장소의 run·step과 실패 서명을 기록하고, code-server는 기존
  retention job의 별도 예산에서 완료 기록을 정리한다. WebSocket에는 `dagster.run`,
  `dagster.step`, `failure.signature`가 추가된다. 실패 원문과 exception stack은 저장하지 않는다.
- Telegram은 기본 꺼짐이다. 실제 경보를 승인한 뒤에만 API에
  `KOR_TRAVEL_WEATHER_OPS_TELEGRAM_ENABLED=true`와 Manager의
  `KT_OPS_TELEGRAM_BOT_TOKEN`·`KT_OPS_TELEGRAM_CHAT_ID`를 주입한다. 전송 승인 전에는
  이 옵션을 켜지 않는다. 경보는 run 종료 transaction이 commit된 뒤에만 전달된다.
- 브리지·경보를 중단하려면 먼저 API와 code-server의 해당 옵션을 끄고 재생성한다. 새 표까지
  제거해야 한다면 `alembic downgrade 0059_ops_console_ledger`를 실행한다. 이 downgrade는
  0060의 run 요약·실패·전달 기록을 삭제한다.

## 운영 콘솔 REST와 동작 (PR⑤)

- PR①~④ 및 `0060_ops_console_bridge` 적용 후 API와 Dagster code-server/worker 이미지를
  함께 갱신한다. 새 migration은 없다. Common Python은 `0.1.0.dev8`을 유지한다.
- 기존 서버 측 관리자 token(`KOR_TRAVEL_WEATHER_ADMIN_TOKEN`)과 내부
  `KOR_TRAVEL_WEATHER_OPS_DAGSTER_ORIGIN`을 사용한다. Run 제출은 기존 native
  `launchIdempotentRun`을 제공하는 Dagster webserver가 필요하다. 새 REST cursor와 요청 지문은
  관리자 token에서 각각 파생하므로 token을 교체하기 전 진행 중인 동작을 정리한다.
- 서버 측 token으로 `GET /v1/ops/capabilities`, `/v1/ops/dagster/catalog`,
  `/v1/ops/datasets`를 확인한다. 카탈로그는 Weather 코드 위치·저장소만 포함한다. 조회 원천이
  응답하지 않으면 envelope의 `meta.sources`를 확인한다. Freshness는 반영 행 수가 있는
  완료 기록을 근거로 삼고 부분 수집과 건너뜀을 표시한다.
- 상태 변경은 `POST /v1/ops/actions`에 UUID `Idempotency-Key`를 보낸다. 같은 사용자 동작은
  같은 키를 재사용한다. `unknown`은 상태 조회 후 recover로 확인한다. Dagster에서 결과를
  확인할 수 없는 취소·스케줄/센서 동작은 자동으로 재전송하지 않는다. 확인 사유는 감사에
  가려서 저장한다.
- 수집 건별 종료 topic `x.weather.sync`는 기존 브리지 옵션을 켠 code-server/worker에서
  사용한다. 상태 transition마다 한 건이며 fact COPY·partition·보존 경로에는 연결하지 않는다.
  WS에서 받으려면 API의 브리지와 실시간 채널도 켜야 한다.
- 기존 Next Dagster 경로에서 공용 REST로 전환하는 작업은 PR⑥에서 한다. 이 단계의 확인은
  격리 환경에서 수행한다. 되돌릴 때는 이전 API와 code-server/worker 이미지로 재생성한다.

## Common Python 1.7.0 운영자 확정 (`0064_ops_operator_resolve`)

- Common `py-v1.7.0`은 운영 동작 원장 `ops_console.ops_action`에 운영자 확정 열(`resolution_actor`,
  `resolution_reason`)·제약(`ops_action_operator_resolution`, `resolved_by`에 `operator` 허용)·대상 이력
  색인(`ops_action_target_idx`)과 새 감사 보호 함수를 요구한다. API·Dagster 이미지를 바꾸기 전에
  `migrate`(`alembic upgrade head`)로 `0063_admin_settings` → `0064`를 적용한다. 문장은 Common
  `store_patch_sql`을 revision 파일에 얼렸고 `lock_timeout`은 5초다.
- 되돌리기는 이전 이미지로 재생성한 뒤 `alembic downgrade 0063_admin_settings`다. 0061 감사 보호
  함수를 먼저 되돌리고 늘어난 열·제약·색인을 지운다. 운영자가 확정한 행이 있으면 좁힌 `resolved_by`
  제약은 `NOT VALID`로 걸린다.

## 프로세스별 DB 접속 수

프로세스 하나가 여는 접속 수를 API와 수집이 따로 정한다. 값은 `늘 두는 수+몰릴 때 더 여는 수`다.

| 설정 | 쓰는 곳 | 기본값 |
|---|---|---|
| `KOR_TRAVEL_WEATHER_API_DB_POOL` | API | `5+7` |
| `KOR_TRAVEL_WEATHER_RUN_DB_POOL` | 수집 실행과 code server | `2+2` |

- 형식이 틀리면 프로세스가 뜨지 않는다. 운영 콘솔과 실시간 구독의 접속은 따로 센다.
- 되돌리는 값과 순서는 [odroid-deploy-drain.md](odroid-deploy-drain.md) §2.0.2에 있다.
- `pg_stat_activity.application_name`으로 구분한다. API는 `weather-api`, 수집 실행은 `dagster-run:<실행 번호 앞 8자>`,
  일정 평가와 센서는 `weather-code-server`다.
- 접속을 기다리다 15초가 지나면 `QueuePool limit … reached` 오류가 난다. 공개 조회는 오류 로그 없이
  `POOL_BUSY` 503으로 답한다. 둘 다 그 전에 API의 느린 요청 기록(`slow_request`)의 `pool_ms`로 먼저 보인다.
