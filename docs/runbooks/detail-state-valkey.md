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

## 3. API·code-server env

`kor-travel-weather-api`와 `kor-travel-weather-dagster-code-server`(writer) 둘 다:

```dotenv
KOR_TRAVEL_WEATHER_VALKEY_URL=redis://127.0.0.1:12204/0
KOR_TRAVEL_WEATHER_VALKEY_PASSWORD=<URI unreserved 문자 무작위 값, 컨테이너와 같은 값>
```

API만:

```dotenv
KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN=<admin·metrics token과 다른 16자 이상 무작위 값>
# 선택(기본 0.5초). 넘으면 그 요청은 DB에서 읽는다.
KOR_TRAVEL_WEATHER_VALKEY_TIMEOUT_SECONDS=0.5
```

writer는 `KOR_TRAVEL_WEATHER_SERVICE_EXPORTS_ENABLED=true`와
`KOR_TRAVEL_WEATHER_SERVICE_EXPORT_ARTIFACT_ROOT`(이미 Map export 때문에 켜져 있다)도 필요하다.
PinVi에는 같은 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN` 값을 서버 env로만 준다(PinVi 저장소·Manager 작업).
값을 출력하거나 저장소에 넣지 않는다.

## 4. 켜는 순서

1. Valkey 컨테이너 기동 → `docker inspect -f '{{.State.Health.Status}}' kor-travel-weather-valkey`가
   `healthy`.
2. API·code-server를 새 env로 재생성(이미지가 이 PR 이상인지 먼저 확인).
3. Dagster UI에서 `weather_detail_state_current`·`weather_detail_state_forecast` schedule이 RUNNING인지
   보고(기본 RUNNING, Valkey·export 설정이 없으면 run을 만들지 않는다), 두 job을 한 번씩 수동 실행한다.
   run metadata `{dataset}.outcome`이 `swapped`(또는 export 미준비면 `not_ready`)이고 `{dataset}.bytes`를
   기록해 설계 문서 §4를 고친다.
4. 확인:

   ```bash
   curl -s -H "x-kor-travel-weather-service-token: $TOKEN" \
     http://127.0.0.1:12201/v1/service/weather/status | jq '.data'
   ```

   `valkey: "ok"`, 데이터셋마다 `loaded: true`·`lagging: false`. `valkey-cli -p 12204 --no-auth-warning
   -a "$PW" info memory | grep used_memory_human`으로 메모리를 본다.

## 5. 장애 대응

| 증상 | 확인 | 조치 |
| --- | --- | --- |
| `/status`의 `valkey: "unavailable"` | 컨테이너 health, 비밀번호 env 일치 | 컨테이너 재기동. 그동안 상세는 DB에서 읽힌다(느리지만 정확) |
| `lagging: true` | 두 writer job의 최근 run | run 실패 원인(`reason`)을 본다. 3시간을 넘기면 API가 그 데이터셋을 DB에서 읽는다 |
| writer `detail_store_oom` | `info memory` | `maxmemory`·`mem_limit`을 올리고 재기동(데이터는 다음 run이 다시 쓴다) |
| writer `refused` | 그 데이터셋 export가 빈 집합 | export 쪽 원인을 본다. 직전 세대가 계속 쓰인다 |
| 키가 쌓임 | `valkey-cli --scan --pattern 'ktw:detail:*' | wc -l` | 데이터셋당 세대 둘(지금·물러나는 중) 이하가 정상. writer가 매 run 지운다 |

Valkey를 비워도(`FLUSHDB`) 정확성은 잃지 않는다. 다음 writer run까지 DB 경로로 읽힌다.
