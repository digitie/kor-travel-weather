# 공용 운영 콘솔 채택 — Codex 인계 안내 (OPS-CONSOLE-ADOPT-20261212)

- 작성 2026-12-12(Claude). **소유자 결정으로 이 작업은 Codex가 이어받는다.** Claude는 PR① 초안까지만 했다.
- 설계 정본은 kor-travel-common [`docs/architecture/ops-console.md`](https://github.com/digitie/kor-travel-common/blob/main/docs/architecture/ops-console.md)
  (§13.1 앱 채택 체크리스트)와 ADR-022(WS·원장·fan-out)·ADR-023(요청 ID·로그·호출 로그)다. 이 문서는 weather에 적용할 때의
  현재 상태·남은 순서·함정만 적는다. 계약을 복사하지 않는다. weather 요약 포인터는
  [integration-map.md](integration-map.md#공용-운영-콘솔-채택-kor-travel-common-ops-console-2026-12-12).

## 1. 인계 시점 상태 (2026-12-12)

| 항목 | 값 |
|---|---|
| draft PR | **#360** `claude/ops-console-ledger`, head `a43ae08d6d28b056b852cba3956d1185ddf1a4ac`(base `21baba05`) — **머지 안 됨** |
| 내용 | common 핀 dev8 `[ops]`, migration `0059_ops_console_ledger`(동결 DDL), 현재 DDL `src/kortravelweather/ops_console_sql.py` + 생성기 `scripts/gen_ops_console_sql.py`, `create_schema` fresh init, `ktwctl ops-console-reset`, 시험, `benchmarks/ops_ledger_lock` |
| 로컬 확인 | PG18에서 upgrade·downgrade·재upgrade, 새 시험 21건 통과, PG16(CI 이미지)에서 ledger 시험 7건 통과, `ruff check .` 통과 |
| 미확인 | 전체 pytest·mypy(CI에 맡김), 적대 리뷰 2인, odroid 원장 잠금 재측정 |

PR①을 이어받을 때: origin/main을 병합하고(다른 PR이 `0059`를 먼저 쓰면 revision 번호·`down_revision`·시험의 sha256·파일명을 함께
바꾼다), CI를 보고, 리뷰 2인(DB 수명주기 렌즈 + 의존성/보안 렌즈 — geo #669에서 실제로 결함을 찾은 조합) 뒤 머지한다.

### PR①의 결정(바꾸려면 근거를 남길 것)

- 스키마 **`ops_console`**(concierge·PinVi와 같은 이름) — weather 업무 표(`public`)와 분리.
- advisory 키 두 정수 `(0x4B5700B0 = 1263993008, k)`: `k=0` 스키마 적용·복원 정리, `1` 원장 반영, `2` 브리지 leader. weather의 다른
  잠금(`hashtext` 단일 키, `(1465017671, 1)`)과 겹치지 않는다.
- **동결 migration**: `0059`는 생성기 출력을 파일 안에 얼린다(sha256 시험). common 핀을 올려 생성기 출력이 바뀌면 `0059`는 그대로 두고
  차이를 **새 revision**으로 옮긴 뒤 `python scripts/gen_ops_console_sql.py`로 현재 DDL만 다시 만든다(그때 "현재 DDL == 0059" 시험을
  "0059 + 새 revision == 현재 DDL"로 바꾼다).
- **runtime 역할 = 소유 역할** `kor_travel_weather_app`(odroid 공용 instance DB `kor_travel_weather`, migration도 이 역할). §5.7 "runtime은
  `emit_event` EXECUTE만"은 권한으로 강제되지 않는다 — `tests/test_ops_console_sql.py`가 `SET CONSTRAINTS ALL`·원장 표 직접 쓰기를 grep으로
  막는다. 역할 분리는 Manager db-init 외부 선행이고 채택을 막지 않는다. **migration은 반드시 앱 역할로**(superuser로 돌리면 소유자가
  superuser가 되어 앱이 원장을 못 쓴다).
- `uv.lock`은 **uv 0.11.21**(`deploy/Dockerfile.python`과 같은 판)로 만든다. uv 0.13은 lock `revision = 5`를 써서 common
  `check_versions.py`가 "uv.lock 지원 형식 오류"로 거부한다.
- plpgsql 본문의 `%` 때문에 DDL은 `op.execute`/`text()`로 보낸다(`exec_driver_sql`은 psycopg 자리표시로 읽어 깨진다).

## 2. common 핀

- **지금**: py `0.1.0.dev8` = `060ee844b6e57db68b17a32344201e41b9316315`
  (`git+https://github.com/digitie/kor-travel-common.git@060ee844…#subdirectory=packages/py/kor-travel-common`), 루트
  `[ops,prometheus,reverse-address]`, dagster extra `[dagster,grpc-health,ops,prometheus,reverse-address]`, dagster 패키지
  `[dagster,grpc-health,ops,reverse-address]`. CI `backend-dependency-policy` ref `02d08af847a4994e7a9e76f5c66b8dc7ecc2e871`(dev8
  `versions.json`). 핀을 옮기면 `tests/test_common_health_adoption.py`의 `COMMON_COMMIT`·extras 문자열도 같이 바꾼다.
- **곧**: py dev9 + ui ~0.2.11(공용 화면 부품 `OpsOverview`·`DagsterCatalog`·`RunDetail`·`FailureInbox`·`DatasetFreshness`·`CallExplorer`·
  `LogExplorer`·`RequestTimeline` 등과 수정)을 묶은 릴리스가 준비 중이다(2026-12-12 기준 GitHub release는 py dev8까지 —
  `gh release list -R digitie/kor-travel-common`으로 확인). **백엔드는 dev8로 시작하고, UI PR 앞에서 Common dev10 저장 표 패치를 적용하고, UI는 동결한 0.2.12를 쓴다.**
  ui tarball은 `packages/kor-travel-weather-admin/frontend/vendor/` + `common-artifacts.json`, CI `common-policy` 재사용 workflow ref도 함께.

## 3. 남은 단계 — §13.1 체크리스트 대응과 권장 PR 분할

geo #669~#673 순서를 그대로 따르는 것을 권한다(각 PR: draft 일찍, push 전 origin/main 병합, CI green, 렌즈가 다른 적대 리뷰 2인, 반영,
`--match-head-commit`으로 머지, PR마다 배포 노트).

| PR | §13.1 | 내용 | 선례 |
|---|---|---|---|
| ① #360 | 1·2 | 핀·원장·저장 표·grep 시험(위) | geo #669, concierge #299 |
| ② | 9·10·13 | `RequestIdMiddleware`(신뢰 peer만 `trust_incoming`)·`OpsLogHandler`·요청 로그 미들웨어, provider httpx client(`providers/base.py` — KMA·AirKorea·KHOA·krforest·krex·OWM 등)에 `calllog.instrument`(+ API·Dagster run worker 각 `QueueCallSink`), quota 원천 주입, 보존 job에 `purge_older_than`·`purge_ledger` | geo #670, Map #1650 |
| ③ | 3·4·5 | `GET /v1/ops/capabilities`, `/v1/ops/live` WS(`build_live_router`)·ticket 검증(전용 `KT_OPS_LIVE_TICKET_SECRET`)·`Origin` 허용 목록·polling 대체 `/v1/ops/live/events`, API 앞 proxy upgrade·idle ≥60초 | geo #671, concierge #300·#303 |
| ④ | 8·12 + 브리지 | Dagster 브리지 leader(pooler 미경유 전용 세션)·`ops_run_summary`·실패 서명·`ops_alert_delivery`·공용 Telegram, Dagster 자원 `application_name = dagster-run:<id8>`·run tag `kortravel/action_id`·`kortravel/request_id`·contextvar `run_id`/`step_key`. 브리지 표 migration은 새 revision | geo #672, Map #1651 |
| ⑤ | 6·7 | `{ops}` REST(카탈로그·job·run·실패·스케줄·데이터셋·호출·로그·타임라인)·`POST /v1/ops/actions`(`ActionStore`, `Idempotency-Key`, 5결과), 명명 operation 레지스트리에 weather code location 등록, stdout 감사 → `ops_action`, 도메인 이벤트 `emit_event`(한 사실 한 지점), 앱 확장 topic `x.weather.*` | geo #673 |
| ⑥ | 14·15 | 공용 화면 채택(dev10 저장 표 패치·ui 0.2.12 동결본 사용), BFF live ticket route, Next `/api/dagster/{graphql,console}` 프록시와 `lib/dagster-console-client.ts`·`lib/dagster.ts` 중복 삭제, `listSources` 전달, `onResult` accepted → 스냅샷 재조회, `ops-status` 레지스트리 밖 enum 렌더 금지 시험, 라이브 e2e(연결·재연결·since 재개·reset·polling·tier 3·`unknown` 복구) | concierge #301, PinVi #873~#875 |
| 외부 | 11 | Manager `ktdctl ops-monitor provision`(DB `kor_travel_weather`, 앱 역할은 모니터 역할 구성원 아님) — 앱은 존재만 확인, 없으면 자원 화면 DB 항목 `unavailable` | Manager `docs/ops-console-prerequisites.md` |

참고 PR: geo #669~#673(가장 가까운 모양 — alembic + src + Dagster 패키지), concierge #299~#303, Map #1649~#1651(열림, 2026-12-12),
PinVi #873~#875.

## 4. 리뷰에서 반복해서 나온 결함(먼저 막을 것)

1. **가림**: URL query(`serviceKey`·`authKey`·`key`·`apiKey`)와 httpx 예외 message 안의 URL, SQL 오류 문장(파라미터 값)까지
   `kortravelcommon.ops.redaction`으로 저장 전 가린다. data.go.kr·KMA 키가 URL에 있다.
2. **요청 ID 신뢰**: 브라우저가 보낸 `X-Request-ID`는 믿지 않는다 — BFF·서비스 호출자(신뢰 peer)만 `trust_incoming`.
3. **`ledger_id` 변경**: DB 복원 뒤 `ktwctl ops-console-reset`(PR①)으로 재발급하지 않으면 클라이언트가 재사용 seq를 조용히 놓친다.
   Manager 복원 runbook에 이 명령을 넣는다. 클라이언트는 `ledger_id`가 바뀌면 모든 구독을 reset.
4. **재연결**: 서버 재시작 close(`1001`/`1012`)는 jitter 뒤 `since`로 재개해야 하고 unauthorized로 멈추면 안 된다.
5. **calllog는 예외를 삼킨다**: 호출 로그 sink 실패·큐 넘침이 provider 호출을 느리게 하거나 실패시키면 안 된다(버린 수만 지표).
6. **ticket 비밀은 전용**: `KT_OPS_LIVE_TICKET_SECRET`을 admin proxy 비밀·세션 비밀과 공유하지 않는다(BFF 발급자 = API 검증자만).
7. **동작 멱등**: `Idempotency-Key` 재전송은 같은 결과를 돌려주고 Dagster launch를 두 번 하지 않는다(`ActionStore.begin` replay,
   파생 제출 키·run tag로 `unknown` 복구).
8. **명명 operation 보존**: 지금 weather Next 프록시가 지키는 성질 — 이름 붙은 GraphQL operation만 허용, code location scope 주입,
   멱등 launch — 을 공용 `ops.dagster_bridge` 레지스트리로 옮긴 뒤에도 잃지 않는다(임의 GraphQL 통과 금지).

## 5. weather 고유 주의

- **고빈도 쓰기 경로에 원장 부하 금지.** `weather_values` COPY·partition 생성/swap·보존 정리 transaction에서 `emit_event`를 부르지
  않는다. 이벤트는 **run·batch 단위로만**(예: `weather_sync_runs` 상태를 기록하는 짧은 transaction), 행 단위 금지. 원장 잠금은 이벤트를
  낸 transaction의 commit 꼬리에서만 잡히므로 이벤트를 내지 않는 transaction은 비용 0이다(`test_non_emitting_hot_path_never_waits_on_the_ledger_lock`).
- **원장 잠금 실측**(설계 P0 수용 기준): 개발 장비(x86 WSL Docker PG18, writers 4 × batch 2000, 60초) 결과는
  `benchmarks/results/ops-ledger-lock-devbox-20261212.jsonl`(PR #360) — 원장 꼬리 ≈ +1.8 ms p50, 생산자 4개 포화(초당 ~30) 중에도 비생산
  fact 쓰기 처리량은 두 baseline 사이(장비 잡음 ±11%). **odroid(ARM) 재측정이 남았다**: disposable DB에서
  `PYTHONPATH=src python benchmarks/ops_ledger_lock/bench.py <url> 60 4 2000`(운영 DB 금지 — fact는 불변이라 지울 수 없다).
- **보존 job 잠금 동작 유지(#337)**: 새 `purge_older_than`/`purge_ledger`는 기존 보존 정리(`weather_history_purge` 잠금, lock-cycle
  읽기 경로)와 같은 transaction에 넣지 말고 별도 짧은 transaction·예산으로 돈다. 기존 보존 job의 잠금 순서·시간 상한을 바꾸지 않는다.
- **Valkey는 fan-out에 쓰지 않는다**(설계 Q9). weather Valkey는 상세 상태 캐시(ADR-107)로만 남는다.
- **sync_runs ↔ Dagster run 교차 링크**: run 목록·상세에서 `weather_sync_runs` 행과 Dagster `run_id`를 서로 잇는다(앱 확장 칸 또는
  데이터셋 상세).
- **"실행 성공 ≠ 자료 최신화"**: 데이터셋 신선도는 run 성공이 아니라 실제 반영 시각·부분 수집(일부 provider/격자 실패, `record_sync_skip`,
  stale grid)을 신호로 판정한다 — `freshness` `stale`/`failing`과 부분 수집 플래그를 서버가 계산.
- **API 시험 페이지 → request explorer**: 기존 관리자 API 시험 화면은 공용 `CallExplorer`/`RequestTimeline`로 대체한다.
- 시각은 KST(`+09:00`), 상태 라벨은 `ops-status` 레지스트리만.

## 6. 시험·CI 요령

- 로컬은 Docker(WSL): Postgres 18 컨테이너 + `python:3.13` 컨테이너(`--network container:<pg>`), `pip install uv==0.11.21`,
  `UV_PROJECT_ENVIRONMENT=/venv uv sync --locked --extra dev --extra dagster`. 시험 DB는 `KOR_TRAVEL_WEATHER_TEST_DATABASE_URL`.
  (WSL에서 `docker network create`가 address pool 소진으로 실패할 수 있다 — netns 공유로 피한다.)
- CI Python job은 `postgres:18` 서비스에서 `alembic upgrade head` 뒤 전체 pytest를 실행한다.
  실제 복원 시험은 같은 서비스의 컨테이너 ID를 `KOR_TRAVEL_WEATHER_TEST_PG_CONTAINER`로 받아
  별도 임시 DB에 `pg_dump`·`pg_restore`를 실행한다.
- ruff 줄 길이는 **표시 폭**(한글 2칸) 기준 100. 생성·동결 SQL 파일은 `# ruff: noqa: E501`.
- 관리자 e2e는 CI가 없다 — 라이브로 돌려야 한다. OpenAPI가 바뀌면 `packages/kor-travel-weather-api/openapi.json` export 확인 단계(CI)가 있다.

## 7. 배포 노트(odroid, Codex)

- weather는 odroid 호스트 compose(`/opt/kor-travel-odroid`)에서 돈다. 공용 운영 콘솔 env는 Manager registry `ops_console` 블록에서
  파생한다: `ktdctl ops-console env weather` → `KT_OPS_APP`·`KT_OPS_LIVE_ALLOWED_ORIGINS`·`KT_OPS_PROMETHEUS_URL`(odroid 앱은
  n150 질의 gateway `http://192.168.1.14:12107`)·`KT_OPS_TELEGRAM_BOT_TOKEN`·`KT_OPS_TELEGRAM_CHAT_ID`·`KT_OPS_LIVE_TICKET_SECRET`
  (BFF 발급자·API 검증자 둘 다). PR①은 새 env를 읽지 않는다 — PR③(live)부터.
- PR① 배포: 이미지 재빌드(api·code-server — common 커밋 + `greenlet`) → `migrate`(`alembic upgrade head`, 0058→0059, 새 표·함수만, 업무 표
  잠금 없음) → 재생성. 확인 `SELECT count(*) FROM information_schema.tables WHERE table_schema='ops_console'` = 11,
  `SELECT * FROM ops_console.ops_event_watermark` 1행. 되돌리기 `alembic downgrade 0058_export_attempt_failed_at`.
- 이후 PR마다 배포 노트(순서·env·확인 SQL·되돌리기)를 PR 본문에 남긴다.
