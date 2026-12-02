# Provider contract

provider adapter는 외부 client의 응답 shape만 정규화하며, 공통 transport 경계가
인증·재시도·HTTP 오류를 분류한다. adapter는 live credential을 source payload에
기록하지 않고, `ProviderResponse(source_record, values)`를 반환한다. KMA의 기존
`python-kma-api` 경로와 `WeatherValue`/source lineage 저장 계약은 그대로 유지한다.

국내 공공 API client(`python-kma-api`·`python-airkorea-api`·`python-khoa-api`·`python-krforest-api`·
`python-krex-api`)는 모두 외부 저장소를 `pyproject.toml`에서 git SHA로 고정해 쓴다. 이 저장소 안에
client 복사본을 두지 않는다 — client 수정은 그 라이브러리 PR로 하고, 여기서는 pin만 올린다.
`python-airkorea-api`는 2026-12까지 `packages/python-airkorea-api`에 복사본을 두었으나 upstream과
동기 절차가 없어 외부 pin으로 바꿨다.

| dataset | client call | normalized styles | 주요 metric |
| --- | --- | --- | --- |
| `kma_ultra_short_nowcast` | `KmaClient.now` | nowcast | T1H, REH, WSD, VEC, RN1, PTY, SKY |
| `kma_ultra_short_forecast` | `KmaClient.forecast.short` | ultra_short | TMP, POP, PTY, SKY, WSD… |
| `kma_short_forecast` | `KmaClient.forecast.vilage` | short | TMP, TMN, TMX, POP… |
| `kma_mid_forecast` | `DataGoKrClient.mid_*` | mid | SKY, POP, TMN, TMX |

외부 provider catalog는 다음 stable key를 사용한다.

| provider | dataset key | 인증 | 단위/시간대 |
| --- | --- | --- | --- |
| `weatherapi` | `weatherapi_current`, `weatherapi_forecast` | `WEATHERAPI_API_KEY` | metric, provider timezone → UTC |
| `openweathermap` | `openweathermap_current`, `openweathermap_forecast` | `OPENWEATHERMAP_API_KEY` | metric, epoch UTC |
| `open_meteo` | `open_meteo_current`, `open_meteo_forecast` | 없음 | deg C/mm/%/m/s, UTC 요청 |
| `visual_crossing` | `visual_crossing_timeline` | `VISUAL_CROSSING_API_KEY` | metric, timezone → UTC |
| `tomorrow_io` | `tomorrow_io_realtime`, `tomorrow_io_forecast` | `TOMORROW_IO_API_KEY` | SI, ISO-8601 → UTC |
| `weatherbit` | `weatherbit_current`, `weatherbit_forecast` | `WEATHERBIT_API_KEY` | metric, timestamp → UTC |
| `weatherstack` | `weatherstack_current` | `WEATHERSTACK_API_KEY` | HTTPS only, timezone → UTC |
| `accuweather` | `accuweather_current`, `accuweather_forecast` | `ACCUWEATHER_API_KEY` | metric, ISO/epoch → UTC |
| `wttr_in` | `wttr_in_current`, `wttr_in_forecast` | 없음 | metric, location timezone → UTC |

모든 provider의 canonical metric은 `TEMP`, `FEELS_LIKE`, `HUMIDITY`, `PRESSURE`,
`WIND_SPEED`, `WIND_DIRECTION`, `PRECIP`, `PRECIP_PROB`, `CLOUD_COVER`,
`VISIBILITY`, `UV_INDEX`, `WEATHER_CODE`이며 속도는 `m/s`, 기온은 `deg_c`,
강수량은 `mm`, 습도·확률은 `%`, 풍향은 `deg`로 저장한다.

camelCase와 snake_case fixture를 모두 허용하되 필수 필드 누락은 명시적으로 실패한다.
지원하지 않는 category는 quarantine/실패하고, `"1mm 미만"`은 숫자 0과 원문 qualifier를
함께 보존한다. 중기 육상(`wf3Am`, `rnSt3Am`)과 기온(`taMin3`, `taMax3`)은 day/period
window로 fan-out한다. 2026-11-27부터 중기예보는 18시 1회 발표이고 그 발표는 5일 뒤
(`wf5Am`·`taMin5`)부터만 싣는다 — 3·4일 키는 옛 raw 재생을 위해 읽기만 한다. 중기예보 형식
검사는 날짜별 키가 아니라 키 묶음(`wf*`·`rnSt*`·`taMin*`·`taMax*`) 단위다(날짜 범위 변경은 형식
변경이 아니다).

## 형식 변경 감지 (schema drift)

원천이 필드 이름을 바꾸면 파서가 오류 없이 None만 채워 값이 조용히 사라진다(2026-09 휴게소
표준데이터 `routeNm`→`roadRouteNm` 사고). 이 저장소가 원천 키를 직접 읽는 곳 — 외부 provider 9종
(`providers/external.py`), KMA 중기예보·기상특보 행(`providers/kma.py`) — 은 다음 규칙으로 막는다.

- adapter마다 "metric → 원천 키 alias" 표를 둔다(`*_FIELDS`, `MID_LAND_SCHEMA` 등). 응답 하나의
  행이 1개 이상일 때, 표의 필드가 **모든 행에서 키째 없으면** `ProviderSchemaDriftError`
  (`ProviderError`, `code="schema_drift"`)다. 값이 빈 것(`""`·null)은 정상이고, 일부 행에만 없는
  것은 희소 필드라 정상이다. 시각 필드와 상위 블록(`forecast`, `hourly`, `list` 등)도 검사한다 —
  사라지면 값이 "지금"으로 찍히거나 예보가 통째로 빠지기 때문이다.
- 원천 문서상 조건부로만 오는 필드는 provider별 optional로 명시해 뺀다(예: OpenWeatherMap
  `rain`은 비가 올 때만, Tomorrow.io realtime·Weatherbit/AccuWeather 현재 관측에는 강수확률·누적
  강수가 없다).
- Open-Meteo는 응답의 `*_units`가 환산 가정(풍속 km/h 등)과 다르면 같은 코드로 실패한다.
- 예외 메시지에는 provider·dataset·endpoint(query 제외)·사라진 필드와 alias·처음 보는 키(최대 12개)만
  싣고 값은 싣지 않는다. 새 키가 보이는 것만으로는 실패하지 않는다.
- 국내 provider 라이브러리(`python-*-api`)의 `*SchemaDriftError`도 `is_schema_drift()`로 같은
  결정적 실패로 다룬다.

실패 경로: 외부 provider는 `schema_drift`가 위치 격리 대상(`client`·`schema`·`server`·`network`)이
아니라 첫 위치에서 sweep을 멈추고 그 dataset run을 failed로 닫는다(받은 응답은 게시). provider
asset은 다음 dataset을 계속하고, 모두 실패하면 그 provider run만 실패한다. KMA는 격자 하나의 parse
실패로 미루지 않고 그 dataset run(중기·특보·초단기 등 job별)을 failed로 닫는다. AirKorea는 측정소별
`request_error`(일시 오류)로 세지 않고 측정 run을 failed로 닫는다. 어느 경우든 `weather_sync_runs.error`
에 사라진 필드가 남고 `ktw_provider_requests_total{outcome="error"}`·
`ktw_sync_runs_finished_total{status="failed"}`와 그 경보로 드러난다. 다른 provider·job은 영향받지 않는다.

실제 응답 표본(`tests/fixtures/provider_responses/`, 2026-12-02 읽기 전용 GET, 목록 앞 3개만)이 지금
키 집합으로 drift 없이 정규화되는지 시험이 고정한다.
