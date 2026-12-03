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

`/opt/kor-travel-odroid/compose.yml`(저장소 밖, root 소유)의 weather 두 서비스를 Manager `docs/cpu-weights.md` 규칙에 맞춘다.

- `kor-travel-weather-dagster-code-server`: `cpu_shares: 4096` 삭제, `cpus: 2` 추가.
- `kor-travel-weather-api`: `cpu_shares: 4096` 삭제(API는 기본 비중).

재생성 없이 바로 적용하려면(실행 중 run에 영향 없음, 다음 재생성 때 compose 값이 이어받는다):

```bash
docker update --cpu-shares 1024 --cpus 2 kor-travel-weather-dagster-code-server-latest
docker update --cpu-shares 1024 kor-travel-weather-api-latest
```

공용 daemon·webserver의 2048은 odroid Manager 설치본이 다음 plane 수렴에서 붙인다(Manager PR). 그 전에 바로 붙이려면
`docker update --cpu-shares 2048 kor-travel-dagster-daemon kor-travel-dagster-webserver`.

## 2. 배포 순서

도구는 transport 저장소의 `scripts/dagster-transport-quiesce.py`(표준 라이브러리만, 공용 webserver loopback GraphQL
`127.0.0.1:11002`만 쓴다)를 `--location`으로 weather에 쓴다. transport 승인 clone의 것을 쓴다(2단계 명령이 있는 버전).

```bash
TSRC=<transport 승인 clone>   # pause-long·drain-long이 있는 main
Q="python3 $TSRC/scripts/dagster-transport-quiesce.py --location kortravelweather_dagster.definitions --code-server kor-travel-weather-dagster-code-server-latest"
D=<배포 기록 디렉터리, NVMe·0700>
S=$D/weather-quiesce-$(date -u +%Y%m%dT%H%M%SZ).json   # 배포마다 새 파일
ls $D/weather-quiesce-*.json   # 앞선 배포가 남긴 snapshot이 있으면 그것으로 restore부터

# 0단계 — 이미지 빌드·적재, receipt 준비, apply --dry-run은 여기서 끝낸다(아무것도 멈추지 않은 상태).
$Q status
$Q snapshot --out "$S"

# 1단계 — 긴 것만 멈추고 긴 run을 기다린다. 특보(*/5)·짧은 보존(*/10) 같은 15분 이하 주기는 계속 돈다.
$Q pause-long --snapshot "$S"     # 출력의 "계속 도는 짧은 주기"에 regional alert schedule이 있는지 확인한다
$Q drain-long --snapshot "$S"     # 기본 상한 3시간. 넘으면 종료 3 — 특보는 계속 돌고 있으니 다시 drain-long 하거나 restore로 접는다

# 2단계 — 나머지까지 멈추고 짧은 run을 비운다. 여기서부터 restore까지가 "모두 멈춘" 창이다.
$Q pause --snapshot "$S"
$Q drain --snapshot "$S" --timeout 600   # 넘으면 오래 기다리지 말고 restore 후 원인 확인
$Q check --snapshot "$S"                 # Manager와 같은 조건(0 통과)

ktdctl service-release apply-core-candidate weather ... --confirm   # receipt의 instigators = $S의 "instigators"

$Q restore --snapshot "$S"
$Q status
```

- `pause-long`이 1단계에 남기는 것(transport 스크립트가 자동으로 고른다 — 출력의 "계속 도는 짧은 주기"로 확인):
  - schedule: `regional_alert_events_every_five_minutes`(`*/5`, 특보), `short_forecast_retention_every_ten_minutes`(`*/10`).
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
- `--code-server`는 **필수**다(기본값은 transport 컨테이너라, 빠뜨리면 weather worker가 살아 있어도 drain이 통과할 수 있었다 —
  이제 스크립트가 거절한다). snapshot이 code-server를 적어 두므로 다른 값으로 부른 drain·check·restore는 거절된다.
- **종료 코드 2는 멈춤 신호다**(snapshot 뒤 instigator drift, 잘못된 `--keep`, code-server 불일치, GraphQL 오류). 다음 단계로
  가지 말고 원인을 본 뒤 `restore`로 되돌린다. 종료 코드 3은 drain 상한 초과다.
- **모두 멈춘 창 = 2단계 drain(짧은 run, 보통 1~3분) + apply(Manager factory: 정지·state archive·weather DB dump·필요 시
  migration·새 컨테이너 시작·health) + restore.** factory의 DB dump·migration이 이 창 안에 있으므로, 창을 더 줄이려면 그 시간을
  따로 재서 기록한다(후속: Manager에 "dump를 pause 전에" 선택지를 요청할지 판단).
- 짧은 주기는 공백 없이 다시 돈다: restore 뒤 첫 tick부터. Dagster는 STOPPED였던 동안의 tick을 따라잡지 않는다 — 놓친 특보
  tick은 다음 5분 tick이 최신 특보를 읽어 메운다.
- 실패 처리는 transport와 같다(transport `docs/runbooks/deployment.md` "Odroid 배포 전후 Transport pause·drain·restore"): apply가
  `--confirm`까지 갔으면 성공이든 실패든 끝난 뒤 `restore`, 배포를 접을 때도 `restore`.

## 3. 쓰지 않는 대안과 이유

- **긴 run을 옛 location에서 계속 돌리고 새 location만 올리기**: run worker가 code-server 컨테이너 안 프로세스이고 공용 workspace의
  weather location은 포트 하나(`12206`)다. 옛 컨테이너를 남긴 채 새 컨테이너를 같은 포트로 올릴 수 없고, 두 번째 location을 두면
  schedule이 이중 발화한다.
- **schedule을 멈추지 않고 location reload만**: 이미지가 바뀌는 배포는 컨테이너 교체라 reload로 대신할 수 없다. 이미지가 같고
  정의만 바뀌는 경우는 이 저장소 배포 경로에 없다.
- **긴 run 취소**: 2시간 단기예보 sweep을 버리고 다시 돌리면 CPU를 두 번 쓴다. 기다리는 동안 특보가 돌면 기다리는 비용이 없다.
