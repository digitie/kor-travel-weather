# Docker 배포 표면

`compose.yaml`은 PostgreSQL과 세 실행 표면을 고정된 포트로 묶는다. 기본 host
binding은 모두 `127.0.0.1`이다. n150처럼 gateway가 Docker 호스트 외부에서 실행되는
환경은 `deploy/compose.n150.yaml` override를 함께 사용해 API/Dagster/web만 LAN
주소에 바인딩한다. PostgreSQL은 항상 loopback에 둔다.

| 서비스 | 포트 | 역할 |
| --- | ---: | --- |
| `db` | 14100 | PostgreSQL 16 |
| `api` | 14101 | FastAPI + Alembic |
| `dagster-gateway` | 14102 | Basic Auth로 보호된 Dagster webserver gateway |
| `prometheus` | 14104 | 내부 전용 Prometheus scrape/alerting |
| `web` | 14105 | Next.js admin |

실행 전 compose가 읽는 환경 파일에 `POSTGRES_PASSWORD`,
`KOR_TRAVEL_WEATHER_ADMIN_TOKEN`, 별도의 16자 이상
`KOR_TRAVEL_WEATHER_METRICS_TOKEN`, `WEATHER_UI_PASSWORD`,
`KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`를 설정한다. root `.env`를
사용해도 되지만 이 변수들은 compose 전용이며 애플리케이션 설정에서는 무시된다.
Compose의 API/Dagster 컨테이너는 `KOR_TRAVEL_WEATHER_ENV=production`을 고정해
`.env.example`의 개발 프로파일이 인증을 우회하지 않도록 한다.
`KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`는 API 키 설정 화면의 DB override를
암호화하는 Fernet key(common `kortravelcommon.secrets.SecretCipher`)이며 API와 Dagster에
동일하게 전달해야 한다. 쉼표로 구분한 key 목록도 받는다(첫 key로 암호화, 모두로 복호화 — 교체 중).
기존 단일 key(URL-safe 또는 `openssl rand -base64 32`의 표준 base64)는 그대로 읽힌다. 형식이
틀리면 API가 시작하지 않고 Dagster code location도 적재되지 않는다(`SecretKeyInvalid`, 메시지에는
변수 이름·항목 순번만). 형식은 항목마다 정확히 `[A-Za-z0-9_+/-]{43}=`(44자, 앞뒤 공백만 허용)이고
따옴표·덧붙은 `=`·가운데 공백·끝 쉼표·줄 끝 주석은 거절한다(옛 코드는 느슨하게 받았다 — 정리한
key로 고치면 저장 값은 그대로 읽힌다). 배포 전 값 출력 없이 점검:
`docker exec <api> python -c 'import os,re;v=os.environ.get("KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY","");ks=[p.strip() for p in v.split(",")] if v.strip() else [];ok=bool(ks) and len(set(ks))==len(ks) and all(re.fullmatch(r"[A-Za-z0-9_+/-]{43}=",k) for k in ks);print(("OK" if ok else "FAIL")+" keys=%d"%len(ks))'`
(Dagster code-server 컨테이너에서도 같게). 이 값이
없으면 환경변수 credential만 사용할 수 있고 설정 화면 저장은 503 `SECRET_KEY_MISSING`으로
거부된다. DB에 저장한 키가 있는데 key가 없거나 맞지 않으면 그 provider는 환경변수로 넘어가지
않고 실패한다(설정 화면에는 "읽을 수 없음"). key 교체는 ① 새 key를 목록 맨 뒤에 더해 API·Dagster
배포 → ② 맨 앞으로 옮겨 배포 → ③ `ktwctl rotate-credentials`(API 컨테이너, 지금 목록으로 못 읽는 행이
있으면 바꾸지 않고 provider 이름만 알린다) → ③' `ktwctl rotate-credentials --check`가 종료 코드 0(모든
행이 첫 key만으로 읽힘 — ③ 뒤에 옛 설정 프로세스가 쓴 행이 있으면 1과 provider 이름) → ④ 옛 key 제거다.
metrics token은 admin token과 달라야 하며 Prometheus API scrape에만 사용한다. 비어
있으면 Compose interpolation 단계에서 실패한다.
지도 타일은 VWorld WMTS를 사용하므로 `NEXT_PUBLIC_VWORLD_API_KEY`를 함께 설정한다.
이 값은 브라우저 요청에 포함되는 공개 타일 식별자이며 Next.js 빌드 시 번들에
고정된다. 비어 있으면 `/weather`가 중립 배경으로 동작하고 marker/날씨 조회는
계속 사용할 수 있다.
KMA live
수집을 사용할 때만 `KOR_TRAVEL_WEATHER_DATA_GO_KR_SERVICE_KEY`와 JSON target을
추가한다. PostgreSQL 비밀번호는 `PGPASSWORD`로 컨테이너에 전달하므로 `@`, `:` 같은
문자가 포함되어도 DSN URL 파싱을 깨뜨리지 않는다.

```bash
GIT_COMMIT=$(git describe --always --dirty --abbrev=7) docker compose -f compose.yaml up -d --build
docker compose -f compose.yaml ps
curl http://127.0.0.1:14101/health
# 시작 warmup 상태. 진행 중이면 503, 완료·생략·비활성이면 200(docs/architecture/weather-api-prewarm.md)
curl http://127.0.0.1:14101/ready
# Map 표준 프로필 export 페이지 사전 구성 1회(멱등, docs/architecture/export-prebuilt-pages.md). deploy.sh가 자동 실행
docker compose -f compose.yaml exec -T api timeout 280 python -m kortravelweather.export_prebuilt --budget-seconds 240
open http://127.0.0.1:14105
curl http://127.0.0.1:14104/-/ready
```

**운영 호스트 규칙(2026-10-13).** 운영 배포는 이 저장소의 compose가 아니라 Manager
compose(host network)이고, 호스트는 Manager registry의 `weather` target이 정한다 — 지금은
n150(`192.168.1.14`), odroid(`192.168.1.13`)로 옮기는 계획은 Manager ADR-58(proposed, 미구현)과
`deploy/n150.md` "계획: odroid 호스트"에 있다. 포트·컨테이너명·경로는 호스트와 무관하게 같고
바뀌는 것은 호스트 주소뿐이다. LAN에서 `14101`(API)에 닿아야 하는 것은 HAProxy(OPNsense)와
n150(PinVi ETL code-server·pinvi-api 런타임)뿐이고, `12205`(web, Manager ADR-57)는 HAProxy만,
`14103`·`14104`는 n150 Prometheus만이다. 그 경계는 bind 주소가 아니라 호스트 방화벽이다
(odroid는 nftables 정책 (가) "우리 포트만 제한, 그 외는 accept" — ADR-58 "열린 결정" §14-28의
추천이며 소유자 결정 전, 절차는 Manager `docs/prod-deployment.md` §9.1; 오늘 odroid에 방화벽은
없음). 아래 standalone override의 `14102`·`14105`는 Manager 운영에서 쓰지 않는다(Dagster는
공용/자체 plane `11001`, web은 `12205`).

**base image digest와 arm64(odroid 현지 빌드 전제).** `deploy/Dockerfile.python:6`의
`python:3.12-slim@sha256:f77ac9e4…` 핀(그리고 `:1`의 `ghcr.io/astral-sh/uv:0.11.21`)은 그 참조가
manifest list(`linux/arm64` 포함)인지 확인한 뒤에만 odroid에서 그대로 쓴다 — Dockerfile에서 파생한
참조로
`docker buildx imagetools inspect "$(grep -o 'python:3.12-slim@sha256:[0-9a-f]*' deploy/Dockerfile.python)"`
의 platform 목록에 `linux/arm64`가 있어야 한다. 이 확인은 binfmt와 무관해 buildx가 있는 n150에서
지금 할 수 있다(읽기 전용) — 2026-10-13 문서 PR에서는 **실행하지 않았다**(ADR-58 결정 9 끝 "남은
미검증 = 이미지 내용물"의 open 항목, T-WEA-02가 결과를 기록한다). amd64 단일 manifest로 판명되면
이 Dockerfile에는 base를 바꾸는 build arg가 **없으므로**(`ARG`는 `INSTALL_DAGSTER`·`GIT_COMMIT`뿐)
`ARG PYTHON_BASE` 도입이 필요한 코드 변경이다(`deploy/n150.md` "후속 작업" T-WEA-03 후보) — 문서
PR은 핀을 바꾸지 않는다. 빌드 결과는
`docker image inspect <img> --format '{{.Os}}/{{.Architecture}}'` = `linux/arm64`로 확인한다.

n150 배포(standalone override, 역사 기록)는 다음처럼 gateway가 접근할 LAN 주소를 명시한다.
LAN 방화벽에서는 HAProxy 호스트에서 오는 `14101`, `14102`, `14105`만 허용한다.

```bash
GIT_COMMIT=$(git describe --always --dirty --abbrev=7) docker compose --env-file .env \
  -f compose.yaml -f deploy/compose.n150.yaml up -d --build
docker compose --env-file .env \
  -f compose.yaml -f deploy/compose.n150.yaml ps
curl http://192.168.1.14:14101/health
curl -u admin:'<WEATHER_UI_PASSWORD>' http://192.168.1.14:14102/server_info
# Web UI는 /login에서 세션을 발급한다(웹 Basic Auth는 사용하지 않음).
open http://192.168.1.14:14105/login
```

n150 운영에서는 다음 HTTPS 도메인을 reverse proxy의 정본으로 사용한다.

| 서비스 | 운영 URL |
| --- | --- |
| API | `https://weather-api.digitie.mywire.org` |
| Dagster | `https://weather-dagster.digitie.mywire.org` |
| admin web | `https://weather.digitie.mywire.org` |

admin web 로그인 아이디는 `admin`이며 비밀번호는 배포 secret 파일로만 주입한다.
웹은 kor-travel-geo와 동일한 signed session 로그인 form을 사용하고, Basic Auth는
Dagster gateway에만 적용한다. 비밀번호를 저장소나 로그에 기록하지 않는다.
Dagster 도메인도 같은 gateway Basic Auth로 보호하며, web의 `/admin/dagster` 화면은
인증된 Next server-side proxy를 통해 내부 Dagster service를 조회한다.

`migrate` one-shot 컨테이너가 API/Dagster보다 먼저 `alembic upgrade head`를 한 번
수행하고, 두 서비스는 migration 성공 후에만 시작한다. migration이 실패하거나
기존 볼륨을 복구한 경우에는 `docker compose -f compose.yaml run --rm migrate`를
실행해 상태를 확인한다. `db` 볼륨은 `weather-postgres`에 유지되며,
삭제/초기화는 운영 백업 확인 후에만 수행한다.

## PostgreSQL 논리 백업 복구와 운영 콘솔 원장

Manager는 실제 복원을 각 앱에 위임한다
([Manager 백업·복원 정책](https://github.com/digitie/kor-travel-docker-manager/blob/2679386/docs/docker-management.md#L1930-L1933)).
공용 PostgreSQL의 복원 대상 준비·소유권 매핑은
[Manager 공용 PostgreSQL 복원 절차](https://github.com/digitie/kor-travel-docker-manager/blob/main/docs/shared-postgres-onboarding.md#7-cutover-절차)를
따른다. Manager 소유의 모니터링 스키마를 별도로 복원하는 경우에는
[Manager 운영 콘솔 선행 작업 §3.5](https://github.com/digitie/kor-travel-docker-manager/blob/main/docs/ops-console-prerequisites.md#35-백업복원과의-관계)를
따른다.

### Weather 소유 역할로 원자적으로 복원

API와 Dagster 쓰기를 멈춘 상태에서 **새 빈 DB**를 준비한다. 아래에서 `weather_restore_owner`
libpq 서비스는 새 DB와 Weather migration 소유 역할(`kor_travel_weather_app`)을 가리킨다.
`WEATHER_DUMP`에는 복원할 PostgreSQL archive 파일 경로를 지정한다.

PostgreSQL 18 클라이언트로 Manager의 두 스키마와 `pg_stat_statements`를 복원 목록에서 제외한다.
`--exclude-schema`만으로는 TOC의 스키마 정의·메타데이터와 확장 선언이 남을 수 있다.
필터가 실패하거나 restore 오류가 발생하면 쓰기를 재개하지 않는다.

```bash
set -euo pipefail
weather_restore_toc=$(mktemp)
trap 'rm -f "$weather_restore_toc"' EXIT

pg_restore --list --exclude-schema=ops_monitor --exclude-schema=ops_monitor_ext "$WEATHER_DUMP" |
  awk '
    function manager_schema(name) { return name == "ops_monitor" || name == "ops_monitor_ext" }
    $4 == "SCHEMA" && $5 == "-" && manager_schema($6) { next }
    $4 == "EXTENSION" && $5 == "-" && $6 == "pg_stat_statements" { next }
    ($4 == "COMMENT" || $4 == "ACL") && $5 == "-" &&
      (($6 == "SCHEMA" && manager_schema($7)) ||
        ($6 == "EXTENSION" && $7 == "pg_stat_statements")) { next }
    $4 == "SECURITY" && $5 == "LABEL" && $6 == "-" &&
      (($7 == "SCHEMA" && manager_schema($8)) ||
        ($7 == "EXTENSION" && $8 == "pg_stat_statements")) { next }
    { print }
  ' > "$weather_restore_toc"

pg_restore --single-transaction --exit-on-error --no-owner --no-privileges \
  --exclude-schema=ops_monitor --exclude-schema=ops_monitor_ext \
  --use-list="$weather_restore_toc" --dbname='service=weather_restore_owner' "$WEATHER_DUMP"
```

### 원장 초기화와 모니터 복구

1. 앱의 `KOR_TRAVEL_WEATHER_DATABASE_URL`을 새 DB의 migration 소유 역할 DSN으로 설정하고
   `alembic upgrade head`를 실행한다. 0059 이전 백업이면 여기서 원장이 생긴다.
   0059 이후 백업이면 복원된 원장의 `ledger_id`를 기록한다. 소스 체크아웃에서는
   uv **0.11.21**로 `uv run --locked alembic upgrade head`를 실행한다.
2. 같은 소유 역할과 DSN으로 `ktwctl ops-console-reset`을 실행한다. 소스 체크아웃에서는
   uv **0.11.21**로 `uv run --locked ktwctl ops-console-reset`을 실행한다.
   종료 코드가 0이며 JSON의 `ops_console_reset`이 `true`인지 확인한다.
3. SQL로 새 `ledger_id`가 한 행에 있고 기존 값이 있었다면 달라졌는지 확인한다.
   `public_can_emit`은 `false`여야 한다.
4. Manager의 Weather registry 대상이 복원한 DB를 가리키는지 확인한다. Manager 운영자가
   해당 DB 호스트에서 `sudo ktdctl ops-monitor provision --target weather`를 실행해
   Manager 소유 스키마와 확장을 다시 구성한다. 이어서
   `sudo ktdctl ops-monitor verify --target weather --json`으로 Weather DB와 권한 상태를
   확인한다. 종료 코드 0은 `unavailable`도 포함하므로 Weather 결과가 `ok`인지 확인한
   뒤 새 DB로 연결을 전환하고 쓰기를 재개한다.

```sql
SELECT ledger_id FROM ops_console.ops_event_watermark WHERE id = 1;
SELECT has_function_privilege(
    'public', 'ops_console.emit_event(text,text,text,jsonb,text,text)', 'EXECUTE'
) AS public_can_emit;
```

Weather의 앱 역할은 `ops_console`의 소유자이므로 원장과 감사 테이블을 직접 변경할 권한이
있다. 복구 명령은 PUBLIC 권한을 제거하며, 앱 코드의 SQL guard는 실수로 원장을 우회하는
문장을 검사한다. 앱 런타임을 별도 DB 역할로 제한하려면 Manager가 역할을 준비해야 한다.
