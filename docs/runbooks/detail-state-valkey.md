# 상세 상태 Valkey 운영 (ADR-107)

weather 자체 Valkey를 odroid(`192.168.1.13`)에 올리고 API·Dagster writer를 붙이는 절차다. 결정은
[ADR-107](../adr/107-detail-state-valkey.md), 설계는
[`../design/weather-detail-state-cache.md`](../design/weather-detail-state-cache.md).

odroid의 weather 스택은 `/opt/kor-travel-odroid/compose.yml`(이 저장소·Manager 저장소 밖)이 띄운다.
이 저장소는 설정 계약·snippet만 준다. 아래 값은 그 compose와 `.env`에 운영자가 넣는다.

## 1. 포트와 이름

| 항목 | 값 | 근거 |
| --- | --- | --- |
| 컨테이너 | `kor-travel-weather-valkey` | weather 이름 규칙 |
| 포트 | `127.0.0.1:12204` (loopback 전용) | odroid weather 대역 `12200-12299`의 `+4`(Map Valkey `12704`와 같은 자리). 사용 중: API `12201`, code-server metrics `12203`, web `12205`, code-server gRPC `12206` |
| 이미지 | `valkey/valkey:9.0-alpine@sha256:187679e3bd4036959631e3f03983ab2ba503ab21e6fd0454d508e909db2ee989` | Map Valkey와 같은 digest |

기동 전 `ss -ltn | grep 12204`로 비어 있는지 확인하고, Manager `docs/ports.md` odroid 표에 등록한다
(Manager 저장소 작업).

## 2. compose snippet (`/opt/kor-travel-odroid/compose.yml`)

```yaml
services:
  kor-travel-weather-valkey:
    image: valkey/valkey:9.0-alpine@sha256:187679e3bd4036959631e3f03983ab2ba503ab21e6fd0454d508e909db2ee989
    container_name: kor-travel-weather-valkey
    restart: unless-stopped
    init: true
    network_mode: host
    # 종료 때 마지막 RDB 저장을 기다린다.
    stop_grace_period: 60s
    mem_limit: 384m
    memswap_limit: 384m
    environment:
      VALKEYCLI_AUTH: ${KOR_TRAVEL_WEATHER_VALKEY_PASSWORD:?KOR_TRAVEL_WEATHER_VALKEY_PASSWORD must be set}
    entrypoint: ["/bin/sh", "-ec"]
    command:
      - |
        PW="$${VALKEYCLI_AUTH}"
        case "$$PW" in
          '' | *[!A-Za-z0-9._~-]*)
            echo "KOR_TRAVEL_WEATHER_VALKEY_PASSWORD must be URI unreserved characters" >&2
            exit 64 ;;
        esac
        unset VALKEYCLI_AUTH
        exec docker-entrypoint.sh valkey-server - \
          --bind 127.0.0.1 --port 12204 --dir /data \
          --maxmemory 256mb --maxmemory-policy noeviction \
          --save "900 1" --appendonly no <<CONF
        requirepass $$PW
        CONF
    volumes:
      - kor-travel-weather-valkey-data:/data
    healthcheck:
      # -e: 오류 응답(NOAUTH·LOADING)이면 실패로 끝난다.
      test: ["CMD", "valkey-cli", "-e", "-h", "127.0.0.1", "-p", "12204", "ping"]
      interval: 10s
      timeout: 5s
      retries: 6
      start_period: 60s

volumes:
  kor-travel-weather-valkey-data: {}
```

- `noeviction`: 세대 키를 Valkey가 임의로 지우면 세대가 반쯤 사라진다. 꽉 차면 쓰기가 거부되고 writer
  run이 실패(`detail_store_oom`)하며 API는 직전 세대를 계속 읽는다.
- `save "900 1"`·AOF 없음: DB가 정본이라 잃어도 된다. RDB는 재시작 뒤 첫 writer run(최대 1시간)까지
  DB 경로로 가는 시간을 줄이는 용도다.
- `maxmemory 256mb`: 설계 문서 §4 추정 최고점 약 60 MB의 4배. 배포 뒤 실측으로 고친다.

## 3. 비밀 값 만들기

비밀번호와 읽기 token은 서로 다른 값으로 만든다. hex라 URI unreserved 조건(`[A-Za-z0-9._~-]`)을 만족한다.
화면에 출력하지 말고 `.env`에 바로 쓴다.

```bash
umask 077
printf 'KOR_TRAVEL_WEATHER_VALKEY_PASSWORD=%s\n' "$(openssl rand -hex 32)" >> /opt/kor-travel-odroid/.env
printf 'KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN=%s\n' "$(openssl rand -hex 32)" >> /opt/kor-travel-odroid/.env
```

## 4. API·code-server env

`kor-travel-weather-api`와 `kor-travel-weather-dagster-code-server`(writer) 둘 다:

```dotenv
KOR_TRAVEL_WEATHER_VALKEY_URL=redis://127.0.0.1:12204/0
KOR_TRAVEL_WEATHER_VALKEY_PASSWORD=${KOR_TRAVEL_WEATHER_VALKEY_PASSWORD}   # 컨테이너와 같은 값
```

API만:

```dotenv
KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN=${KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN}
# 선택(기본 0.5초). 넘으면 그 요청은 DB에서 읽는다.
KOR_TRAVEL_WEATHER_VALKEY_TIMEOUT_SECONDS=0.5
```

writer는 `KOR_TRAVEL_WEATHER_SERVICE_EXPORTS_ENABLED=true`와
`KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_ROOT`(이미 Map export 때문에 켜져 있다)도 필요하다.

PinVi(n150, pinvi-api 서버 env — Manager compose의 pinvi-api 블록, PinVi·Manager 저장소 작업):

```dotenv
PINVI_KOR_TRAVEL_WEATHER_SERVICE_TOKEN=<위 KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN과 같은 값>
# base URL은 이미 있는 값을 그대로 쓴다(odroid weather API 12201).
PINVI_KOR_TRAVEL_WEATHER_BASE_URL=http://192.168.1.13:12201
```

값을 출력하거나 저장소에 넣지 않는다. 브라우저 쪽(web) env에는 넣지 않는다.

## 5. 켜는 순서

1. 이미지 확인 — 받은 이미지가 고정 digest인지 본다:

   ```bash
   docker image inspect --format '{{join .RepoDigests "\n"}}' valkey/valkey:9.0-alpine \
     | grep -F 'sha256:187679e3bd4036959631e3f03983ab2ba503ab21e6fd0454d508e909db2ee989'
   ```

2. Valkey 컨테이너 기동 → `docker inspect -f '{{.State.Health.Status}}' kor-travel-weather-valkey`가
   `healthy`, `docker inspect -f '{{.Config.Image}}' kor-travel-weather-valkey`가 위 digest 참조.
3. API·code-server를 새 env로 재생성(이미지가 이 PR 이상인지 먼저 확인 — `/version`의 `git_commit`).
4. Dagster UI에서 `weather_detail_state_current`(:26·:41)·`weather_detail_state_forecast`(:18) schedule이
   RUNNING인지 보고(기본 RUNNING, Valkey·export 설정이 없으면 run을 만들지 않는다), 두 job을 한 번씩 수동
   실행한다. run metadata `{dataset}.outcome`이 `swapped`(또는 export 미준비면 `not_ready`)이고
   `{dataset}.bytes`를 기록해 설계 문서 §4를 고친다.
5. 확인(비밀 값을 argv·화면에 내지 않는다):

   ```bash
   # API — token은 .env에서 읽어 header 파일(stdin)로 넘긴다.
   ( set -a; . /opt/kor-travel-odroid/.env; set +a
     printf 'x-kor-travel-weather-service-token: %s\n' "$KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN" \
       | curl -s -H @- http://127.0.0.1:12201/v1/service/weather/status ) | jq '.data'
   # Valkey — 컨테이너 env(VALKEYCLI_AUTH)로 인증한다. -a를 쓰지 않는다.
   docker exec kor-travel-weather-valkey valkey-cli -p 12204 info memory | grep used_memory_human
   docker exec kor-travel-weather-valkey valkey-cli -p 12204 --scan --pattern 'ktw:detail:*' | wc -l
   ```

   `valkey: "ok"`, 데이터셋마다 `loaded: true`·`lagging: false`.
6. PinVi env를 넣고 PinVi 상세 경로를 켠다(PinVi 작업). PinVi가 켜지기 전에는 이 표면을 부르는 곳이 없다.

### 읽기 token 바꾸기

API가 지금 키와 다음 키를 함께 받으므로 PinVi와 동시에 배포하지 않아도 된다.

1. 새 값을 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN_NEXT`에 넣고 API를 다시 만든다. 값은 3절과 같은 방법으로 만든다.
2. PinVi의 `PINVI_KOR_TRAVEL_WEATHER_SERVICE_TOKEN`을 새 값으로 바꾼다.
3. 옛 키가 더 쓰이지 않는지 본다. 하루 동안 바뀌지 않아야 한다.
   `max_over_time(weather_service_token_last_used_timestamp_seconds{key="service-read",slot="current"}[1d])`
4. `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN`을 새 값으로 바꾸고 `_NEXT`를 비운 뒤 API를 다시 만든다.

production은 32자보다 짧거나 예시 값이거나 admin·metrics token과 같은 값이면 뜨지 않는다. 배포 전에 새 이미지에서
`python -m kortravelcommon.service_tokens KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN`으로 값을 보이지 않고 확인한다.

## 6. 되돌리기

순서가 중요하다 — **읽기 token은 PinVi가 그 경로를 끈 뒤에만 지운다.**

| 되돌릴 것 | 방법 | 영향 |
| --- | --- | --- |
| Valkey만 끄기(안전) | API·code-server에서 `KOR_TRAVEL_WEATHER_VALKEY_URL`을 비우고 재생성 | 상세 응답은 그대로, 모든 부분이 DB에서 읽힌다(`served_from=database`, 느려짐). writer schedule은 run을 만들지 않는다. 그 뒤 Valkey 컨테이너를 내려도 된다 |
| Valkey 데이터만 비우기 | `docker exec kor-travel-weather-valkey valkey-cli -p 12204 flushdb` | 다음 writer run(최대 15분·1시간)까지 DB 경로. 정확성은 그대로 |
| 상세 표면 끄기 | 먼저 PinVi `PINVI_KOR_TRAVEL_WEATHER_SERVICE_TOKEN`·상세 경로를 끄고(PinVi가 Map 경로로 돌아간다), 그 뒤 API의 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN`을 지운다 | token을 먼저 지우면 production에서 이 표면이 404가 되어 **PinVi 상세 날씨가 깨진다** |
| writer만 멈추기 | Dagster에서 두 schedule을 STOPPED | 3시간 뒤부터 데이터셋별로 DB 경로. `/status`의 `lagging: true` |

## 7. 장애 대응

| 증상 | 확인 | 조치 |
| --- | --- | --- |
| `/status`의 `valkey: "unavailable"` | 컨테이너 health, 비밀번호 env 일치 | 컨테이너 재기동. 그동안 상세는 DB에서 읽힌다(느리지만 정확) |
| `lagging: true` | 두 writer job의 최근 run | run 실패 원인(`reason`)을 본다. 3시간을 넘기면 API가 그 데이터셋을 DB에서 읽는다 |
| writer `locked_stale` | 잠금이 run 상한(20분)보다 오래 쥐어짐 — 죽거나 멈춘 run | 그 run을 정리한다. 잠금은 25분 TTL로 풀린다 |
| writer `detail_store_oom` | `info memory` | `maxmemory`·`mem_limit`을 올리고 재기동(데이터는 다음 run이 다시 쓴다) |
| writer `refused` | 그 데이터셋 export가 빈 집합 | export 쪽 원인을 본다. 직전 세대가 계속 쓰인다 |
| 키가 쌓임 | 위 `--scan` 개수 | 데이터셋당 세대 둘(지금·grace 중) 이하가 정상. TTL 없이 남은 세대는 writer가 매 run 지운다 |

Valkey를 비워도(`FLUSHDB`) 정확성은 잃지 않는다. 다음 writer run까지 DB 경로로 읽힌다.
