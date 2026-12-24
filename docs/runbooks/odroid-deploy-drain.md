# odroid 배포 drain — 5분 주기 특보를 멈추지 않는 2단계 절차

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

도구는 transport 저장소의 `scripts/dagster-transport-quiesce.py`(표준 라이브러리만, 공용 webserver loopback GraphQL
`127.0.0.1:11002`만 쓴다)를 `--location`으로 weather에 쓴다. transport 승인 clone의 것을 쓴다(2단계 명령이 있는 버전).

```bash
TSRC=<transport 승인 clone>   # pause-long·drain-long이 있는 main
Q="python3 $TSRC/scripts/dagster-transport-quiesce.py --location kortravelweather_dagster.definitions --code-server kor-travel-weather-dagster-code-server-latest"
D=<배포 기록 디렉터리, NVMe·0700>
S=$D/weather-quiesce-$(date -u +%Y%m%dT%H%M%SZ).json   # 배포마다 새 파일
ls $D/weather-quiesce-*.json   # 앞선 배포가 남긴 snapshot이 있으면 그것으로 restore부터

# 0단계 — 이미지 빌드·적재와 멈춰도 바뀌지 않는 입력 준비는 여기서 끝낸다(아무것도 멈추지 않은 상태).
# 0'. 다른 배포 도구와 겹치지 않는다(아래 §2.1). 스크립트도 snapshot·pause-long·pause에서 같은 검사로 거절한다.
pgrep -af 'apply-when-ready|rollout\.py' && echo "중단: 다른 배포 도구가 돈다"
systemctl list-units --no-legend --plain 'codex-*'      # 출력이 있으면 중단
$Q status
# 원래 STOPPED 세 개(2026-12-03 odroid 실측)를 정확히 준다 — 집합이 다르면 거절(앞선 pause 잔재 보호).
$Q snapshot --out "$S" \
  --expect-stopped three_hourly_open_meteo_current_weather \
  --expect-stopped three_hourly_open_meteo_forecast_weather \
  --expect-stopped weather_native_incarnation_recovery

# 1단계 — 긴 것만 멈추고 긴 run을 기다린다. 특보(*/5)·짧은 보존(*/10) 같은 15분 이하 주기는 계속 돈다.
$Q pause-long --snapshot "$S"     # 출력의 "계속 도는 짧은 주기"에 regional alert schedule이 있는지 확인한다
$Q drain-long --snapshot "$S"     # 기본 상한 3시간. 넘으면 종료 3 — 특보는 계속 돌고 있으니 다시 drain-long 하거나 restore로 접는다

# 2단계 — 나머지까지 멈추고 짧은 run을 비운다. 여기서부터 restore까지가 "모두 멈춘" 창이다.
$Q pause --snapshot "$S"
$Q drain --snapshot "$S" --timeout 600   # 넘으면 오래 기다리지 말고 restore 후 원인 확인
$Q check --snapshot "$S"                 # Manager와 같은 조건(0 통과)

# 3단계 — 도는 schedule·sensor 회차(tick)가 0인 것을 두 번 이어서 본 다음 state·schema 증빙과 receipt를 만든다(아래 "도는 회차").
ktdctl service-release apply-core-candidate weather ... --dry-run   # 통과하면 바로 이어서 --confirm

ktdctl service-release apply-core-candidate weather ... --confirm   # receipt의 instigators = $S의 "instigators"

$Q restore --snapshot "$S"
$Q status
```

- `pause-long`이 1단계에 남기는 것(transport 스크립트가 자동으로 고른다 — 출력의 "계속 도는 짧은 주기"로 확인):
  - schedule: `regional_alert_events_every_five_minutes`(`*/5`, 특보). 단기예보 행 정리(`short_forecast_retention_every_ten_minutes`)는
    2026-12-11에 걷어냈다(ADR-110) — 남아 있는 배포라면 그 schedule도 여기 남는다.
  - sensor: `weather_sync_recovery`(끼인 sync run 정산 — 특보 run이 끼면 이것이 푼다, 겨누는 job 없음),
    `weather_native_incarnation_recovery`(설정돼 있으면, 겨누는 job 없음), `weather_export_publisher`(RUNNING이면; run을 내지 않아
    drain에 영향 없음).
  - 멈추는 것: `weather_infrastructure_retry`(켜져 있으면) — 특보 job과 함께 2시간 `kma_short_forecast_job` 등 긴 job 전부를 겨누므로
    남기면 1단계 동안 긴 run 재시도를 다시 띄울 수 있다. 그동안 특보 run의 인프라 재시도는 없지만 다음 5분 tick이 최신 특보를 다시
    읽는다. address refresh sensor도 멈춘다.
  - `--keep NAME`으로 더 남길 수 있다(없는 이름·schedule/sensor 동명은 거절, STOPPED는 경고). 남긴 sensor가 긴 job run을 내면
    `drain-long`은 그 run도 기다린다(run의 job으로 가른다).
- `drain-long`은 짧은 job(지금 RUNNING인 schedule의 job)이 아닌 run — 1단계에서 멈춘 schedule의 run, 손으로 띄운 run, job을 모르는
  run, 출처 불명 run — 을 기다린다.
- **도는 회차:** `pause`는 새 회차만 막고 이미 시작한 schedule·sensor 회차는 끝까지 돈다. run을 내지 않는 회차는 `drain`과
  `check`에도 보이지 않는다. 그 회차가 증빙을 만드는 사이에 Dagster state에 로그를 쓰면 state 지문이 달라져 apply가
  `--dry-run`에서 "live schema/state가 승인 입력과 다릅니다"로 멈춘다. 그래서 다음 순서를 지킨다.
  1. `pause`와 `drain`이 끝난 뒤, Dagster GraphQL의 `repositoriesOrError`에서 각 schedule·sensor의 최근 tick 세 개를 본다.
  2. `STARTED`인 tick이 하나도 없는 것을 몇 초 간격으로 두 번 이어서 확인한다. 2분이 넘으면 `restore`하고 어느 회차인지 본다.
     tick의 시작 시각도 함께 본다. 컨테이너가 죽어 `STARTED`로 남은 옛 tick이면 기다려도 끝나지 않는다.
  3. 그 뒤에 state·schema 증빙을 만들고 `--dry-run`과 apply를 이어서 한다. 멈추기 전에 만든 증빙은 쓰지 않는다.
- `--code-server`는 **필수**다(기본값은 transport 컨테이너라, 빠뜨리면 weather worker가 살아 있어도 drain이 통과할 수 있었다 —
  이제 스크립트가 거절한다). snapshot이 code-server를 적어 두므로 다른 값으로 부른 drain·check·restore는 거절된다.
- **종료 코드 2는 멈춤 신호다**(snapshot 뒤 instigator drift, 잘못된 `--keep`, code-server 불일치, GraphQL 오류). 다음 단계로
  가지 말고 원인을 본 뒤 `restore`로 되돌린다. 종료 코드 3은 drain 상한 초과다.
- `snapshot`이 STOPPED 집합 불일치로 거절하면(위 세 개 말고 STOPPED가 있거나 셋 중 하나가 RUNNING) 앞선 배포의 pause 잔재다 —
  앞선 snapshot으로 `restore`부터 하거나 마지막 배포자와 확인한다. 이름을 늘려 우회하지 않는다.
- `weather_export_publisher` sensor는 run을 내지 않으므로 1단계에도 기본으로 계속 돈다(export 발행 공백 없음).
- **모두 멈춘 창 = 2단계 drain(짧은 run, 보통 1~3분) + 도는 회차 기다리기(최대 2분) + 증빙과 `--dry-run` + apply(Manager factory: 정지·state archive·weather DB dump·필요 시
  migration·새 컨테이너 시작·health) + restore.** factory의 DB dump·migration이 이 창 안에 있으므로, 창을 더 줄이려면 그 시간을
  따로 재서 기록한다(후속: Manager에 "dump를 pause 전에" 선택지를 요청할지 판단).
- 짧은 주기는 공백 없이 다시 돈다: restore 뒤 첫 tick부터. Dagster는 STOPPED였던 동안의 tick을 따라잡지 않는다 — 놓친 특보
  tick은 다음 5분 tick이 최신 특보를 읽어 메운다.
- 실패 처리는 transport와 같다(transport `docs/runbooks/deployment.md` "Odroid 배포 전후 Transport pause·drain·restore"): apply가
  `--confirm`까지 갔으면 성공이든 실패든 끝난 뒤 `restore`, 배포를 접을 때도 `restore`.

### 2.0 일정이 바뀐 버전의 첫 배포 (2026-12-23, `claude/schedule-cleanup`)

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

### 2.1 다른 배포 도구와 절대 함께 돌리지 않는다

Codex의 `apply-when-ready.sh`·`rollout.py`(와 `codex-*` systemd unit)는 **자체 pause→drain→restore**를 한다. 이 2단계 절차와
겹치면 한쪽이 다른 쪽의 pause를 "원래 상태"로 snapshot하거나(restore가 영영 켜지 않는다), 상대가 멈춘 것을 restore로
되살린다(교체 중 run이 뜬다). 둘 중 하나만 쓴다.

- 시작 전: `pgrep -af 'apply-when-ready|rollout\.py'`와 `systemctl list-units --no-legend --plain 'codex-*'`가 모두 비어야 한다.
- quiesce 스크립트의 `snapshot`·`pause-long`·`pause`는 같은 검사를 하고 무엇이 있거나 확인할 수 없으면 거절한다(종료 2).
  `drain`·`check`·`restore`는 막지 않는다 — 사고 중에도 되돌릴 수 있어야 한다.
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
