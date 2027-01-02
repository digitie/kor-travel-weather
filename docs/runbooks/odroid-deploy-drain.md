# odroid 배포 때 일정을 멈추고 되살리는 순서 — 5분 주기 특보를 오래 멈추지 않는다

odroid weather 배포(Manager `ktdctl service-release apply-core-candidate weather`)의 사전 pause·drain과 사후 restore 절차다.
배포 담당(Codex)이 이 순서대로 한다. Manager factory는 이 상태를 **검사만** 한다(weather schedule·sensor 전부 STOPPED, 다른
location 불변, weather active run 0, code-server worker 0 — Manager `docs/service-current-release.md` weather 절).

## 0. 왜 바꿨나 (2026-12-03 실측, 읽기 전용)

- 5분 주기 KMA 특보(`regional_alert_events_every_five_minutes` schedule, `*/5`)의 35~90분 공백 8건이 **모두** 배포의 code-server 교체와 겹쳤다.
  transport 5분 주기 공백 11건도 같다.
- 옛 절차는 weather instigator를 **전부 멈춘 뒤** active run이 0이 되기를 기다렸다. 2시간짜리 `kma_short_forecast_job`이
  남아 있으면 30~50분(관측 최장 1시간 46분 대기) 동안 특보 tick도 없었다. 교체 순간 daemon 로그의
  `127.0.0.1:12206 Connection refused`는 교체 자체(수 분)이고, 긴 공백은 대기였다.
- code-server 교체는 그 컨테이너 안에서 도는 run worker를 죽인다. 그래서 "교체 직전 run 0"은 없앨 수 없다. 바꿀 수 있는 것은
  **긴 run을 기다리는 동안 짧은 주기까지 멈춰 둘 이유가 없다**는 점이다.

## 1. CPU 설정(odroid 호스트 compose, 1회)

`/opt/kor-travel-odroid/compose.yml`(저장소 밖, root 소유, project `kor-travel-odroid`)을 Manager `docs/cpu-weights.md` 규칙에
맞춘다. 공용 daemon·webserver도 이 파일에 있다(약 738·805행) — Manager compose 변경은 odroid에 닿지 않는다.

- `kor-travel-dagster-daemon`·`kor-travel-dagster-webserver`: `cpu_shares: 2048` 추가(cgroup v2에서 기본 대비 약 1.74배).
- `kor-travel-weather-dagster-code-server`: `cpu_shares: 4096` 삭제(기본). **`cpus:` 상한은 두지 않는다** — weather batch는
  I/O 위주(단기예보 약 0.34코어)라 상한은 CPU를 아끼지 못하고 run이 슬롯을 더 오래 쥐어 특보 큐 대기를 키운다.
- `kor-travel-weather-api`: `cpu_shares: 4096` **유지**.

재생성 없이 바로 적용하려면(실행 중 run에 영향 없음, 다음 재생성 때 compose 값이 이어받는다):

```bash
docker update --cpu-shares 2048 kor-travel-dagster-daemon kor-travel-dagster-webserver
docker update --cpu-shares 1024 kor-travel-weather-dagster-code-server-latest
```

특보 지연의 실제 원인은 run 큐다(tick은 제시간, 생성→시작 p50 145초) — 해법은 weather 슬롯 예약(weather
`capacity.py` + Manager `hosts.odroid`: weather location 4·`kortravelweather/capacity=batch` 3, 전역 5 그대로)이다.

**instance 설정은 두 군데다.** daemon·webserver는 지금 Manager가 렌더한 `/var/lib/kor-travel-docker-manager/dagster-instance/<sha>.yaml`을
붙이고 있지만, `/opt/kor-travel-odroid/compose.yml`은 daemon을 호스트 파일 `/opt/kor-travel-odroid/config/dagster-shared/dagster.yaml`로
정의한다. 두 파일 모두에 같은 tag 상한(weather 4·batch 3)을 넣는다 — 호스트 파일에 없으면 호스트 compose 전체 `up -d`가 daemon을
상한 없는 설정으로 재생성한다. 절차는 Manager `docs/cpu-weights.md` §4.

**weather 컨테이너 교체는 언제나 `--no-deps <서비스 이름들>`로 한다** — 예:
`docker compose -f /opt/kor-travel-odroid/compose.yml -f <images.yml> up -d --no-deps kor-travel-weather-api kor-travel-weather-dagster-code-server kor-travel-weather-web`.
`--no-deps` 없이 올리면 depends_on으로 공용 PG·plane까지 재생성될 수 있다(위 호스트 파일 문제와 겹치면 tag 상한이 사라진다).

## 2. 배포 순서

공용 도구 `scripts/_common/dagster_quiesce.py`로 멈추고 되살린다. 표준 라이브러리만 쓴다(Python 3.11 이상). 옆의
`dagster_deploy_runs.py`와 함께 저장소 밖의 배포 기록 폴더에 복사해 두고, `pause`부터 `restore`까지 그 사본을 부른다. 저장소를 앞
커밋으로 되돌려도 `restore`를 부를 수 있어야 하기 때문이다. 종료 코드별 할 일은 common의 `docs/runbooks/dagster-quiesce.md`에 있다.
전에 쓰던 transport의 `scripts/dagster-transport-quiesce.py`와 함께 쓰지 않는다. 그 도구의 snapshot은 이 도구가 읽지 못하므로, 그
도구로 멈춘 것이 있으면 그 도구로 먼저 되살린다.

```bash
set -o pipefail
D=<배포 기록 디렉터리, NVMe·0700>
S=$D/weather-quiesce-<배포 이름>.json       # 배포마다 새 이름. /tmp는 쓰지 않는다
cp <저장소>/scripts/_common/dagster_{quiesce,deploy_runs}.py "$D"/
q() { python3 "$D/dagster_quiesce.py" --location kortravelweather_dagster.definitions \
        --code-server kor-travel-weather-dagster-code-server-latest "$@"; }

# 0. 이미지 빌드·적재와 멈춰도 바뀌지 않는 입력 준비를 끝낸다(아무것도 멈추지 않은 상태)
ls $D/weather-quiesce-*.json                # 끝나지 않은 상태 파일이 있으면 그것으로 restore부터
pgrep -af 'apply-when-ready|rollout\.py' && echo "중단: 다른 배포 도구가 돈다"
systemctl list-units --no-legend --plain 'codex-*'      # 출력이 있으면 중단
q status

# 1. 멈춘다. 긴 수집부터 비우고, 그동안 5분 주기 특보는 계속 돈다
q pause --timeout 600 --long-first --state "$S" \
  --expect-stopped three_hourly_open_meteo_current_weather \
  --expect-stopped three_hourly_open_meteo_forecast_weather \
  --expect-stopped weather_native_incarnation_recovery

# 2. 0으로 끝났을 때만 증빙과 receipt를 만들고 교체한다. receipt의 instigators = $S의 "instigators"
ktdctl service-release apply-core-candidate weather ... --dry-run
q check --state "$S"                        # 교체 직전. 0이 아니면 교체하지 않는다
ktdctl service-release apply-core-candidate weather ... --confirm

# 3. 성공이든 실패든 교체가 끝나면 되살린다. 배포를 접을 때도 같다
q restore --state "$S"
q status
```

- **`pause --timeout 600`을 쓴다.** 모두 멈춘 뒤 기다리는 시간의 상한이다. 기본값 1,800초는 5분 주기 특보를 멈춰 두기에 길다. 넘으면
  도구가 멈춘 것을 되살리고 3으로 끝난다. 오래 도는 실행을 확인하고 나중에 다시 한다.
- `--long-first`는 매시간 15분 이하 간격으로 도는 일정(`regional_alert_events_every_five_minutes`)과, 긴 작업을 띄우지 않는 감지기를
  남기고 나머지를 먼저 멈춘다. 긴 수집은 최대 3시간 기다린다(`--long-timeout`). 이 시간은 위의 600초에 들지 않는다. 출력의 "계속 도는
  것"에 특보 일정이 있는지 본다. 함께 돌게 둘 것이 더 있으면 `--keep`으로 적는다.
- `weather_infrastructure_retry`는 긴 작업도 다시 띄우므로 먼저 멈춘다. 그동안 특보 실행의 인프라 재시도는 없지만 다음 5분 회차가
  최신 특보를 다시 읽는다.
- `pause`는 도는 실행, 코드 서버 안의 작업, 일정과 감지기의 도는 확인이 모두 없는 것을 30초 넘게 떨어진 두 번의 확인으로 보고 끝난다.
  그래서 도는 회차가 증빙을 만드는 사이에 Dagster state를 바꿔 "live schema/state가 승인 입력과 다릅니다"로 멈추는 일을 막는다.
  증빙은 `pause`가 0으로 끝난 뒤에 만든다. 멈추기 전에 만든 증빙은 쓰지 않는다.
- 원래 꺼 둔 이름은 위의 셋이다(2026-12-26에 확인). 멈추기 전에 `q status`로 다시 맞춰 본다. 다르다고 거절하면 앞 배포의 멈춤이 남은 것일 수 있다. 남은 상태 파일로 `restore`하거나 마지막
  배포자와 확인한다. 이름을 늘려 넘기지 않는다.
- **종료 코드 4는 꺼진 것이 남았거나 확인하지 못했다는 뜻이다.** 적힌 이름을 보고 원인을 고친 뒤 `restore`를 다시 부른다.
  앞에서 `pause`가 성공했다면 `check`나 `restore`가 2로 끝나도 모두 꺼진 채다.
- **모두 멈춘 창 = 짧은 실행 비우기(최대 10분) + 증빙과 `--dry-run` + 교체 + `restore`.** `restore`는 새 코드 서버의 목록을 읽었는지
  확인한 뒤에 켜고, 켜진 채 남았는지 90초 넘게 본다. 접속이 끊겨도 되게 `tmux`에서 부른다.
- 멈춘 동안 놓친 시각은 실행하지 않고 `restore`가 이름과 시각을 적는다. 특보는 다음 5분 회차가 최신 것을 읽어 메운다. 하루 두 번이나
  세 시간마다 도는 수집이 적혀 있으면 그 작업을 손으로 한 번 실행할지 정한다.
- 되살린 것은 "직접 켬"으로 남는다. 코드에서 기본값을 꺼짐으로 바꾼 버전을 배포할 때는 `--expect-lowered`에 그 이름을 적는다.
  없어진 이름은 `--expect-removed`, 새 이름은 `--expect-added`에 적는다.

### 2.0 일정이 바뀐 버전의 첫 배포 (2026-12-23, `claude/schedule-cleanup`)

이 절은 끝난 배포의 기록이다. 여기의 `snapshot`과 transport PR은 그때 쓴 옛 도구를 말한다.

배포 전

- **00:57~01:57부터 3시간마다 같은 한 시간**(03:57~04:57, 06:57~07:57 …)에는 code-server를 바꾸지 않는다.
  `openweathermap` 예보의 새 시각은 이미 지났고 옛 시각은 오지 않아 한 회차가 빠진다. 피하지 못했으면 배포 뒤
  `openweathermap_forecast_weather_job`을 한 번 돌린다. 이전 버전으로 되돌릴 때는 그 한 시간에 두 번 돌 수 있다.
- 켜져 있는 일정마다 마지막 실행이 성공인지 본다. 실패가 있으면 원인을 본 뒤 배포한다.
- `weather_detail_state_current_job`(:26, :41)의 실행 시간과 `retries`를 배포 전 24시간만큼 재서 비공개 배포 기록에
  적어 둔다. 배포 뒤에는 이 값과 비교한다.
- 이 일정이 사라지는 것을 허용하는 Manager 버전(Manager PR #779)을 먼저 설치한다. 그 전 버전은 교체 뒤 일정 목록이
  다르다며 발행하지 않고 멈춘다. 그때 컨테이너는 이미 새 버전이다.
- `weather_export_prebuild` 일정은 새 버전에 없다. 지금은 STOPPED라서 snapshot에 `--expect-stopped weather_export_prebuild`를
  더한다. Manager receipt에는 snapshot의 `instigators`를 그대로 넣는다. 이 일정을 빼면 교체 전에 거절된다.

배포 뒤

- `restore`에 `--expect-removed weather_export_prebuild`를 준다(transport PR #476부터 있는 옵션). 이 이름만 사라졌고 나머지를 모두
  되돌렸으면 0이다. Manager 결과의 `instigators_removed`도 이 이름 하나여야 한다.
- 옵션이 없는 옛 스크립트는 종료 코드 2로 끝난다. 출력이 다음과 모두 같을 때만 정상으로 본다: "새 release에 없는 instigator"가
  `schedule weather_export_prebuild` 하나, "snapshot에 없던 새 instigator" 없음, "restore 뒤 다름"·실패 없음. 하나라도 다르면 멈춘다.
- 어느 쪽이든 `status`로 나머지 일정이 배포 전 snapshot과 같은지 확인한다.
- `weather_detail_state_current_job`의 실행 시간과 `retries`를 하루 동안 배포 전 값과 견준다.
- 배포 전에 만든 일정 snapshot은 되돌릴 버전이 필요 없어질 때까지 보관한다.

되돌리기

- 이전 버전에는 `weather_export_prebuild`가 다시 나타난다. 소유자가 끄기로 한 일정이다. Dagster는 코드에서 사라진 일정의 꺼짐
  상태를 약 11~12시간 뒤에 지우고, 그 뒤에는 코드 기본값대로 **켜진 채** 돌아온다.
- 되돌린 직후 `status`로 이 일정을 보고, `RUNNING`이면 다른 일정을 되살리기 전에 공용 Dagster에서 멈춘다. 그다음 `STOPPED`인지 다시 본다.
- 코드를 되돌려 Manager로 배포한다면 이 일정의 `default_status`를 `STOPPED`로 바꾼다. 켜진 채 나타나면 Manager가 발행하지 않는다.

그 밖에

- 표 `weather_export_prebuilt_builds`·`weather_export_prebuilt_pages`는 이 배포 뒤에도 DB에 남는다. 다음 배포의 migration
  `0065_export_prebuilt_drop`이 지운다(§2.0.1).

### 2.0.1 export 사전 구성 표를 지우는 배포(`0065_export_prebuilt_drop`)

- §2.0의 배포가 끝난 뒤에만 한다. 그 전 이미지는 두 표를 읽으므로 먼저 지우면 실패한다.
- migration은 5초 안에 잠금을 얻지 못하면 아무것도 바꾸지 않고 실패한다. 다시 실행하면 된다.
- 되돌리기
  - §2.0의 이미지는 두 표를 쓰지 않으므로 표가 없어도 동작한다. 다만 그 이미지의 `alembic upgrade head`는 `0065`를
    몰라 실패한다. migration 단계를 빼고 API·code server만 재생성하거나, 아래처럼 먼저 내린다.
  - 내리기는 `0065`가 든 **새 이미지로** `alembic downgrade 0064_ops_operator_resolve`를 실행한다. 같은 모양의 빈 표가
    생긴다. §2.0보다 앞 이미지로 되돌릴 때는 꼭 먼저 한다.
  - 지운 행은 돌아오지 않는다. 다시 만들 수 있는 응답 사본이다.

### 2.0.2 공용 1.12.0 배포(`0066_provider_keys`, `0067_collection_console`, `0068_outbound_rate`)

배포 전

- 호스트 compose의 code server는 이 저장소 `compose.yaml`과 같아야 한다. 명령은 `dagster code-server start`, heartbeat의
  probe는 `kortravelcommon.dagster_heartbeat:code_server_probe`다. `dagster api grpc`로 두면 수집은
  돌지만 화면에서 바꾼 일정이 반영되지 않는다.
- 호스트 compose의 API에 `KOR_TRAVEL_WEATHER_API_DB_POOL`, code server에 `KOR_TRAVEL_WEATHER_RUN_DB_POOL`을 이 저장소
  `compose.yaml`과 같게 넣는다. 매핑이 없으면 기본값으로 돌고, `.env`만 고쳐서는 되돌릴 수 없다.
- 호스트 compose의 API에 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN_NEXT`를 이 저장소 `compose.yaml`과 같게 넣는다. 비워 두면
  지금 키 하나만 받는다. 매핑이 없으면 다음 키를 넣어도 API가 읽지 못한다.
- 상세 읽기 키가 규칙에 맞는지 새 이미지로 먼저 본다. API에 넣을 환경 변수를 그대로 준 일회용 컨테이너에서 아래를
  실행한다. 이름과 판정만 나오고 값과 길이는 나오지 않는다. "쓸 수 있음"이고 종료 코드가 0이어야 한다.
  "쓸 수 없음"이면 배포하지 않고 [detail-state-valkey.md](detail-state-valkey.md)의 키 바꾸기 순서로 키를 먼저 바꾼다. 다음 키를 넣었으면
  그 이름도 함께 준다.

  ```bash
  python -m kortravelcommon.service_tokens KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN
  ```

- 표를 만드는 역할과 API·수집이 쓰는 역할이 다르면 새 표의 권한을 준다.
- 배포하는 동안 외부 API 키를 바꾸지 않는다. 바꾸면 옛 표에만 남는다.
- 저장한 키가 새 상한(1,024자)을 넘지 않는지 개수로만 확인한다. 암호문이 1,464자를 넘는 행이 없으면 된다
  (`count(*) FILTER (WHERE length(ciphertext) > 1464)`). 값과 길이는 적지 않는다.
- migration을 적용한 뒤 API와 code server를 바꾸기 전에 새 이미지로 `ktwctl provider-keys status`를 실행한다. 저장한
  키는 모두 `available source=db`여야 한다. `unreadable`이 있으면 멈추고 되돌린다.
- 경보 규칙 사본을 쓰는 Prometheus에는 `KorTravelWeatherProviderKeyUnreadable`이 든 새 `alerts.yml`을 함께 올린다.

배포 뒤 확인

- `ktw_secret_unreadable`이 모두 0이고, 외부 제공처 수집이 하나 이상 성공한다.
- 운영 콘솔의 "수집 일정"에 일정이 모두 보이고 "반영됨"이다. 처음에는 바꾼 값이 없으므로 모두 기본값이다.
- 첫날에는 `kma_ultra_short_nowcast_job`의 실행 결과에서 `nowcast_empty_responses`와 `nowcast_fallbacks`를 본다.
  둘 다 대개 0이어야 한다. `nowcast_fallbacks`가 여러 회차에서 격자 대부분이면 15분이 이른 것이므로 라이브러리의
  지연값을 다시 정한다. 한 시각의 관측이 다음 회차 값과 다른지도 함께 본다.
- 배포한 뒤 첫 실행은 `nowcast_backfilled`가 앞 실행과 함께 받은 격자 수만큼 나올 수 있다. 이 배포부터 `:20`이 한 시간 전이 아니라 그
  시각의 자료를 받으므로 그 사이 한 시간을 채우는 것이다. 그 뒤에는 `nowcast_fallbacks`가 있던 회차 다음에만 나온다.
  `nowcast_backfill_skipped`가 0이 아니면 보충 호출의 하루 상한에 닿은 것이다. 정상 수집은 계속된다.
- `pg_stat_activity`에 `weather-api`와 `dagster-run:…` 이름이 보인다.
- 접속을 기다린 시간: 배포한 직후, 한 시간 뒤, 하루 뒤에 API 로그의 `slow_request`에서 `pool_ms`를 본다. 배포 전 같은
  길이의 기록과 견주어 1,000을 넘는 요청이 늘지 않아야 한다. 공개 조회가 접속을 얻지 못하면 `POOL_BUSY` 503으로
  답하고 오류 로그는 남기지 않으므로 이 값으로만 보인다.

  ```bash
  docker logs --since 1h "$API" 2>&1 | grep -oP 'slow_request .*\bpool_ms=\K[0-9.]+' \
    | awk '{n++; if ($1 > m) m = $1; if ($1 >= 1000) w++} END {printf "느린 요청 %d, 최대 %.0fms, 1초 넘게 기다림 %d\n", n, m, w}'
  ```

- 접속 묶음 부족: API와 code server 로그, 실패한 수집 실행의 오류에 `QueuePool limit`이 없다. 하나라도 있거나 위의
  1초 넘게 기다린 요청이 늘면 아래 두 설정을 되돌린다.

되돌리기

- 접속 수만 되돌릴 때는 `KOR_TRAVEL_WEATHER_API_DB_POOL=10+10`(API)과 `KOR_TRAVEL_WEATHER_RUN_DB_POOL=10+10`(code
  server와 수집 실행)으로 두고 두 컨테이너를 다시 만든다. 이미지와 DB는 그대로 둔다. code server를 다시 만들 때도
  도는 수집이 없는지 먼저 본다([docker-app.md](docker-app.md) "프로세스별 DB 접속 수").
- 이미지를 되돌릴 때는 **새 이미지로** 먼저 `alembic downgrade 0065_export_prebuilt_drop`을 한다. 내리면 이렇게 된다.
  - `0068`: 그날 센 보충 호출의 횟수가 지워진다.
  - `0067`: 바꾼 일정과 측정 기록이 지워지고 기본 일정으로 돈다.
  - `0066`: 옛 키 표를 다시 쓴다.

### 2.0.3 공용 1.16.0과 UI 1.14.0 배포

- API와 화면을 한 배포로 함께 바꾼다. 나눠서 바꿔야 하면 배포는 API를 먼저, 되돌리기는 화면을 먼저 한다. 새 화면이 옛 API를
  부르는 동안에는 수집 일정의 미리 보기가 422로 실패한다. 다른 화면은 그대로 된다.
- 바꾸거나 되돌리는 동안에는 수집 일정을 고치지 않는다.
- DB 변경이 없다. 되돌리기는 API, code server, 화면을 이전 이미지로 바꾸면 된다.
- 새로 더하거나 바꾼 환경값이 없다.

### 2.0.4 승인표에 기준 시각을 더하는 배포(`0069_inventory_revision`)

- 수집을 멈춘 상태에서 migration을 적용하고, 이어서 API와 code server를 바꾼다. 그 사이에 이전 code server가 승인을 쓰면 새로
  받은 시각 옆에 앞 세대의 기준 시각이 남는다. 새 API는 이 열이 없으면 지점 수를 읽지 못한다. 잠금을 5초 안에
  얻지 못하면 아무것도 바꾸지 않고 실패한다. 다시 실행하면 된다.
- 되돌리기의 첫 단계는 관리 저장소의 새 규칙 세 개(`KorTravelWeatherLocationsShrunk`, `KorTravelWeatherLocationsLost`,
  `KorTravelWeatherLocationsUnknown`)를 끄는 것이다. 이전 이미지에는 지표 `ktw_collection_locations`가 없어, 켠 채로
  되돌리면 30분 뒤 `KorTravelWeatherLocationsUnknown`이 울리고 나머지 둘은 판정하지 못한다.
- 이전 이미지는 열이 있는 DB에서도 그대로 뜨고 읽고 쓴다. 다만 그 이미지의 `alembic upgrade head`는 `0069`를
  몰라 실패한다. migration 단계를 빼고 API·code server만 재생성한다. 그 뒤 **새 이미지로**
  `alembic downgrade 0068_outbound_rate`를 실행한다. 내리지 않고 다시 올리면 그사이 이전 이미지가 쓴 승인에 앞
  세대의 기준 시각이 남아, 다음 수집 때까지 지연으로 보일 수 있다.
- 새 API의 `/metrics`에 `ktw_collection_locations`가 보이고 산악기상의 첫 수집이 끝난 뒤에 관리 저장소의 새 경보 규칙을 켠다.

### 2.0.5 특보와 수집 실행 색인을 더하는 배포(`0070_other_alert_index`, `0071_sync_run_dataset_index`)

- 색인을 `CONCURRENTLY`로 지어 수집 쓰기를 막지 않는다. 먼저 열린 transaction이 끝나기를 300초까지 기다린다. 그 안에
  끝나지 않으면 INVALID 색인을 남기고 실패한다. 다시 실행하면 그 색인을 지우고 새로 짓는다.
- 새 API는 색인이 없어도 같은 답을 낸다. 지도의 특보 조회와 운영 화면의 데이터셋 조회가 느릴 뿐이다.
- 이전 이미지는 색인이 있는 DB에서도 그대로 돈다. 다만 그 이미지의 `alembic upgrade head`는 `0071`을 몰라 실패한다.
  되돌릴 때는 migration 단계를 빼고 API·code server만 재생성한 뒤, **새 이미지로**
  `alembic downgrade 0069_inventory_revision`을 실행한다.

### 2.1 다른 배포 도구와 절대 함께 돌리지 않는다

Codex의 `apply-when-ready.sh`·`rollout.py`(와 `codex-*` systemd unit)는 **자체 pause→drain→restore**를 한다. 이 절차와
겹치면 한쪽이 다른 쪽의 pause를 "원래 상태"로 snapshot하거나(restore가 영영 켜지 않는다), 상대가 멈춘 것을 restore로
되살린다(교체 중 run이 뜬다). 둘 중 하나만 쓴다.

- 시작 전: `pgrep -af 'apply-when-ready|rollout\.py'`와 `systemctl list-units --no-legend --plain 'codex-*'`가 모두 비어야 한다.
- 공용 도구는 다른 배포 도구가 도는지 보지 않는다. 위 두 명령을 사람이 먼저 확인한다. 같은 서버에서 같은 위치에 이 도구를 둘 띄우면
  둘째는 거절된다.
- 이 절차로 바꾼다면 Codex 도구의 대기 helper(예: 2026-12-03 `deploy-evidence/weather-wsl-a114e057-20261203/apply-when-ready.sh`)를
  먼저 끝내고(그 도구의 restore까지) 시작한다.

## 3. 쓰지 않는 대안과 이유

- **긴 run을 옛 location에서 계속 돌리고 새 location만 올리기**: run worker가 code-server 컨테이너 안 프로세스이고 공용 workspace의
  weather location은 포트 하나(`12206`)다. 옛 컨테이너를 남긴 채 새 컨테이너를 같은 포트로 올릴 수 없고, 두 번째 location을 두면
  schedule이 이중 발화한다.
- **schedule을 멈추지 않고 location reload만**: 이미지가 바뀌는 배포는 컨테이너 교체라 reload로 대신할 수 없다. 이미지가 같고
  정의만 바뀌는 경우는 이 저장소 배포 경로에 없다.
- **긴 run 취소**: 2시간 단기예보 sweep을 버리고 다시 돌리면 CPU를 두 번 쓴다. 기다리는 동안 특보가 돌면 기다리는 비용이 없다.


## 운영 관측(원장 migration 0059 이후)

Odroid Weather는 `/opt/kor-travel-odroid/compose.yml`을 사용한다. 관측을 켜는 배포에서
호스트 Compose의 `kor-travel-weather-api`와 `kor-travel-weather-dagster-code-server`의
`environment`에 아래 매핑을 넣는다. 프로젝트 `.env`에만 추가하면 컨테이너에는 전달되지 않는다.

```yaml
KOR_TRAVEL_WEATHER_OPS_TELEMETRY_ACTIVE: ${KOR_TRAVEL_WEATHER_OPS_TELEMETRY_ACTIVE:-false}
```

신뢰할 BFF의 IP 대역을 확인한 경우 API에만 아래 매핑을 추가한다. 공개 게이트웨이의 공용
대역 전체를 신뢰하지 않는다. 주소가 확인되기 전까지 빈 값을 사용한다.

```yaml
KOR_TRAVEL_WEATHER_OPS_REQUEST_ID_PEER_CIDRS: ${KOR_TRAVEL_WEATHER_OPS_REQUEST_ID_PEER_CIDRS:-}
```

migration 0059와 `ktdctl ops-monitor verify`를 확인한 뒤 호스트 프로젝트 `.env`에서
관측을 켜고 위 두 서비스만 교체한다. 배포 후 API 500 응답의 `X-Request-ID`가 운영 로그에
남는지 확인한다. 환경을 검증할 때는 두 키만 조회한다.

## 0072 구역별 특보 상태

1. 기존 일정과 센서의 상태를 저장하고 이 문서의 두 단계 중지를 모두 마친다. 기존 버전은 새 게시 잠금을 모르므로 구 수집기와 별도 게시 프로세스가 모두 멈췄는지, 미완료 쓰기 트랜잭션이 없는지 확인한다. 이관과 동시에 구 버전으로 게시하면 안 된다.
2. 0071에서 새 이미지로 0072를 적용한다. 과거 관측과 역주소로 두 파생 표를 구성한다. 기존 복제 특보와 매시 작업은 유지한다. 소유자와 실행 역할이 다르면 표 권한을 점검한다. API는 두 표와 발표·실행 기록 및 현재값·관측 표(`weather_current_values`, `weather_values`)의 조회, 수집기는 두 표의 조회·삽입·변경·삭제와 위치·역주소·발표 조회가 필요하다. 위치·주소를 바꾸는 역할에는 트리거가 실행하는 위치 조회, 대기 표 조회·삽입·갱신 및 위치 대응 조회·삭제가 필요하다. 수집기에도 대기 표를 읽고 갱신할 권한이 필요하다. 공개 역할에는 부여하지 않는다.
3. 예약을 복원하기 전 새 버전에서 별도 트랜잭션으로 `rebuild_alert_states(session)`을 호출한다. 이전 게시가 뒤늦게 반영된 경우에도 이 단계로 전체 발표를 다시 접는다. 구역·특보 종류에 따라 마지막 관측 식별자와 상태를 비교한다. 재구성 전후가 다르면 원인을 확인하고, 같은 입력으로 재실행할 때 결과가 같아야 한다.
4. API와 코드 서버, 관리 화면을 교체한다. 기본·부분 포함 요청에서 발효 범위와 발표 시각, 미확인 위치를 확인하고 원래 일정과 센서만 복원한다. 다음 구역 발표 수집의 성공 여부와 매시 작업 유지 여부를 확인한다.
5. 되돌릴 때도 두 단계 중지를 지킨다. 새 이미지로 0071로 되돌리면 파생 표와 변경 추적용 표·트리거·함수가 제거된다. 기존 이미지로 교체하고 원래 일정과 센서를 복원한다. 기존 관측이나 복제 행은 지우지 않는다.

## 0074 산불위험예보

배포

1. 표 하나(`weather_wildfire_risks`)만 더한다. 기존 표와 자료는 건드리지 않는다. 0073에서 새 이미지로 `alembic upgrade head`를 실행한다.
2. 표를 만드는 역할과 실행 역할이 다르면 새 표의 권한을 준다. API는 조회, 수집기는 조회·삽입·변경·삭제다. 공개 역할에는 주지 않는다.
3. 새 일정 `twice_daily_krforest_wildfire`는 꺼진 채 나온다. `restore`에 `--expect-added twice_daily_krforest_wildfire`를 준다. 도구는 새 일정을 켜지 않는다.
4. **배포 직후 이 일정을 공용 Dagster에서 켠다.** 켜지 않으면 수집이 멈춘 것으로 보여 경보가 울린다.
5. `krforest_wildfire_job`을 한 번 실행하고 실행 metadata를 본다. 첫 수집은 견줄 저장 값이 없어 일부만 온 응답을 스스로 가리지 못한다. 사람이 수를 확인한다.
   - `regions_loaded`는 229 안팎이어야 한다(2027-01 기준 230곳 가운데 울릉군은 옛 줄만 온다). 200보다 적으면 일정을 끄고 원인을 본다. 행정구역이 바뀌었으면 그 수를 기준으로 삼는다.
   - `regions_rejected`, `regions_absent`, `regions_stopped`, `regions_without_analysis`는 0이어야 한다. 아니면 `request_failures`에 까닭이 있다.
   - `locations_matched`가 0이 아니고, `GET /v1/weather/wildfire-risk?bjd_code=51750`이 `known`을 주는지 본다.

문제가 생겼을 때

1. 공용 Dagster에서 `twice_daily_krforest_wildfire`를 끄고, 도는 `krforest_wildfire_job`이 끝나기를 기다린다. 다른 수집과 조회는 이 표를 쓰지 않아 그대로 둔다. 끈 동안에는 수집 정지 경보가 울린다.
2. **고친 release를 앞으로 배포한다.** 일정 이름과 `0074`는 남긴다. 일정을 꺼 두었으므로 `pause`에 `--expect-stopped twice_daily_krforest_wildfire`를 더한다. 주지 않으면 앞 배포의 멈춤이 남은 것으로 보고 거절한다. 배포한 뒤 위의 4번과 5번을 다시 한다.
3. 이전 release로 되돌리지 않는다. 이전 버전에는 이 일정과 `0074`가 없어서 Manager의 `apply-core-candidate`로 내릴 수 없고, 켠 적이 있는 일정이 사라지면 `restore`도 끝나지 않는다.

## 지점 수 지표와 상태 볼륨 (migration 없음)

지점 수 경보

1. 새 API는 세지 못해도 마지막 수를 계속 낸다. 그래서 관리 저장소의 경보 사본 `KorTravelWeatherLocationsUnknown`도 이 저장소의 식(센 때를 보는 식)으로 함께 바꾼다. 예전 식은 새 API에서 거의 울리지 않아, 세지 못하는 것을 놓친다.
2. 순서는 API가 먼저, 규칙이 나중이다. 이전 API에는 센 때가 없어 새 규칙을 먼저 켜면 30분 뒤 울린다. 이전 release로 되돌릴 때는 규칙부터 되돌린다.
3. 교체하고 몇 분 뒤 `/metrics`에서 `ktw_collection_locations_counted_timestamp_seconds`가 모두 0이 아닌지 본 다음 규칙을 바꾼다. 그 뒤 `ktw_metrics_errors_total{operation="collection_locations"}`가 계속 느는지 본다. 늘면 세는 일이 시간 상한에 걸리는 것이다.
4. 지표가 더는 끊기지 않으므로, 전에는 끊길 때마다 처음부터 다시 재던 `KorTravelWeatherLocationsLost`가 교체 한 시간 뒤 울릴 수 있다. 새로 생긴 일이 아니라 이미 수집되지 않던 지점이 드러난 것이다. 교체 전에 운영 화면에서 그런 지점이 있는지 먼저 본다.

시군구가 정해지는 위치

- 따로 할 일은 없다. 교체 뒤 첫 특보 수집이 대응이 달라진 위치만 다시 잇는다. 다른 위치의 특보는 그동안에도 그대로 보인다.

상태 볼륨으로 옮기기

관리 저장소가 weather의 볼륨을 아직 허용하지 않아 **지금은 쓸 수 없다**. 관리 저장소의 허용 목록에 들어간 뒤에 한다. 첫 전환의 자세한 절차는 관리 저장소의 [첫 전환](https://github.com/digitie/kor-travel-docker-manager/blob/main/docs/service-current-release.md#첫-전환)이 정본이다.

1. code server의 `/opt/dagster/state`(실행 로그와 결과물)를 전용 볼륨 `kor-travel-weather-dagster-state`로 옮긴다. 이미지는 바뀌지 않는다. 배포 compose의 마운트와 관리 저장소의 전환 기능이 한다. 전환이 끝나면 배포할 때마다 상태 파일을 세고 옮기지 않는다.
2. 운영에 깔린 관리 저장소가 weather의 볼륨 전환을 지원하는 버전인지 먼저 확인한다. 아니면 예전 방식으로 배포하고 볼륨은 다음에 옮긴다.
3. 일정을 멈추고 도는 run이 없을 때 이전 상태를 보관본으로 뜨고, 볼륨에 복사해 내용을 대조한다. 그다음 마운트를 더해 교체한다.
4. 일정을 되살린 뒤에는 새 로그가 볼륨에만 있다. 이미지를 바꾸더라도 같은 볼륨을 쓴다. 컨테이너 안에 두던 방식으로 돌아가지 않는다.
5. 전환이 도중에 실패하면 보관본과 볼륨을 둘 다 남긴다. 어느 쪽도 지우거나 다시 만들지 않는다. 지금 떠 있는 컨테이너와 그 마운트를 먼저 확인한다. 새 마운트로 한 번이라도 떴으면 옛 이미지로 되돌리더라도 같은 볼륨을 붙인다. 마운트 없이 되돌리면 그 사이의 로그가 보이지 않는다.

실행 로그 정리

- `python -I -m kortravelweather.compute_log_retention --dry-run`은 끝난 지 7일이 지난 weather 실행의 로그 파일을 세기만 한다. `--apply`를 주어야 지운다. 실행 기록은 지우지 않는다. 상태가 전용 볼륨에 있지 않으면 지우지 않고 실패한다.
- 지우는 것은 소유자가 승인한 뒤 관리 저장소의 정리 실행기로 한다. 등록해도 먼저 `--dry-run` 결과를 본다.
- 남겨야 하는 실행에는 `kortravelweather/compute-log-retention-hold` 태그를 단다.
- 감지기와 일정의 회차 로그(`compute_logs/__repository__`)와 실행 결과물(`artifacts/storage`)은 이 명령이 지우지 않는다. 게시 감지기는 미룬 일이나 실패가 있을 때만 회차 로그를 남긴다.
