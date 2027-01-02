# Weather API contract

`kor-travel-weather` is a provider-independent, read-optimized weather source.
The API keeps immutable source responses and normalized facts together so a
consumer can resolve one requested coordinate to the nearest published
measurement point, then read all available provider observations, forecasts,
and KMA advisories from that point.

이 문서가 weather REST API의 유일한 설명서다(예전 `rest-api.md`를 합쳤다). 필드명과 DTO 형식의 정본은
`packages/kor-travel-weather-api/openapi.json`이며, 이 문서는 경로·인증·오류·신선도 같은 의미만 설명한다.

## 경로 목록과 공통 규칙

운영 Base URL은 `https://weather-api.digitie.mywire.org`이며, 로컬 Compose Base URL은
`http://127.0.0.1:14101`이다. 성공 응답은 `{data, meta}` envelope다.
목록의 `meta.page`에는 `limit`, `offset`, `returned`, `total`이 포함된다.
`meta.request_id`는 `X-Request-ID`와 같다. raw payload는 public response에 노출하지 않고
`source_record_key`만 반환한다.

### Public

- `GET /health`, `GET /version`
- `GET /ready` (API 시작 warmup 상태. 진행 중이면 503·`retry-after: 1`, 완료·생략·비활성이면
  200. DB를 읽지 않으며 DB 건강 검사가 아니다. 본문·공개 범위는
  [weather-api-prewarm.md](weather-api-prewarm.md))
- `GET /readyz` (DB 연결과 시작 warmup을 함께 본다. 모두 준비됐으면 200, 아니면 503·`retry-after: 1`.
  본문은 `status`, `ready`, `components[]`(`name`·`status`·`latency_ms`)이고 예외 원문은 담지 않는다.
  배포 확인은 계속 `/ready`를 읽는다)
- `GET /v1/weather/locations?search=&limit=&offset=` (항상 enabled만. 페이지 내용의 약한 `ETag`,
  `If-None-Match`가 맞으면 본문 없는 304)
- `GET /v1/weather/markers?location_id=...&view=full|compact` (기본 full. compact는 같은 행의 지도
  표시 필드만, [weather-admin-map-calls.md](weather-admin-map-calls.md). compact에 `kind`를 주면 현재값과 예보를
  승인된 상세 상태에서 먼저 읽고, 없거나 오래된 위치만 DB로 읽는다)
- `GET /v1/weather/locations/{location_id}`
- `GET /v1/weather/locations/{location_id}/latest?limit=`
- `GET /v1/weather/locations/{location_id}/forecast?from=&to=&dataset_key=&metric_key=&history=&limit=`
- `GET /v1/weather/wildfire-risk?bjd_code=` 또는 `?location_id=` (시군구 산불위험예보. 아래
  [산불위험예보](#산불위험예보))
- `GET /v1/weather/nearby?lat=&lon=&radius_km=&limit=` (각 결과에 측정소,
  `latest`, `forecast`, `alerts` 포함)
- `GET /v1/weather/resolve?lat=&lon=&radius_km=` (가장 가까운 AirKorea 측정소의
  모든 provider bundle)

`from > to`, timezone 없는 ISO-8601, 대한민국 밖 좌표, 과도한 limit은 422다.
disabled location은 404로 숨긴다. forecast의 기본 응답은 current projection이고
`history=true`가 명시된 경우에만 correction revision이 포함된다.

공개 200 응답은 `Vary: Accept-Encoding`을 붙이고, 요청이 gzip을 허용하고 본문이 1,024 bytes
이상이면 gzip으로 보낸다. 일시 지연·경합은 `503`, `retry-after: 1`, problem `code`
(`READ_TIMEOUT`·`POOL_BUSY`·`DB_UNAVAILABLE`·`LOCK_TIMEOUT`·`MARKER_BUSY`)로 알리며 같은 요청을
다시 보내면 된다. 자세한 계약은 [weather-public-read-path.md](weather-public-read-path.md)다.

### Admin

admin token이 설정된 환경에서는 constant-time 비교로 보호한다. header는
`X-Kor-Travel-Weather-Admin-Proxy-Secret`(OpenAPI `AdminProxySecret`)이고, 옮기는 동안 옛 이름
`X-Admin-Token`(`AdminToken`)도 받는다. 계정 이름도 `X-Kor-Travel-Weather-Actor`와 옛 이름
`X-Weather-Admin-Actor`를 함께 받는다. 두 이름을 다 보냈는데 값이 다르면 거절한다.

- `GET /v1/admin/locations`
- `POST /v1/admin/locations`
- `PATCH /v1/admin/locations/{location_id}` (`enabled=false` 비활성화)
- `GET /v1/admin/sync-runs`
- `GET /v1/admin/sync-runs/{run_id}/sources` (raw rows를 제외한 redacted lineage)

admin에도 DELETE는 없다. 운영 설정에서 token이 없으면 app startup이 실패한다.
오류는 `application/problem+json`의 `status`, `code`, `request_id`를 사용한다.

#### 관리자 역할

역할은 `viewer`(조회) ⊂ `operator`(수집 실행·운영 조작) ⊂ `admin`(계정·설정·키·파괴적 작업)이다.
관리 웹 서버가 로그인한 계정의 권한을 `x-kor-travel-weather-roles`로, 이름을 `x-kor-travel-weather-actor`로 넘기고,
API는 admin token과 함께 온 이 header만 믿는다. 이름은 작업 기록, 요청 기록, 로그, Dagster run tag에 남는다.
이름의 형식이 틀리면 403이다. 이름이 없으면 서버가 직접 부른 것으로 보고 `admin-token`(운영 동작은 `weather-admin`)으로 남긴다.
production에서 역할 header가 없거나 형식이 틀리면 403이다. 개발 환경에서 header가 없으면 `admin`이다.
역할 해석·계층은 공용 `kortravelcommon.admin_roles`(`parse_roles_header`·`expand_roles`·`has_role`)를 쓰고
Weather는 기존 header·env 이름, 128자 상한, 개발 환경 fallback만 더한다.
운영자가 `curl`로 관리 API를 부를 때도 production에서는 이 header가 필요하다.

| 경로 | 최소 역할 |
| --- | --- |
| `GET /v1/admin/locations·providers·sync-runs·address-refresh·settings·me` | viewer |
| `POST /v1/admin/locations`, `PATCH /v1/admin/locations/{id}` | operator |
| `PATCH /v1/admin/settings`, `GET /v1/admin/auth-events·audit-events` | admin |
| `POST /v1/admin/auth-events`, `session-revocations/*`, `login-rate-limit/*` | token만(로그인 경계, 브라우저 proxy는 차단) |
| `/v1/ops/*` 읽기·로그 | viewer |
| `/v1/ops/actions` 등급 0~2(실행·일정·센서·취소·실패 음소거) | operator |
| `/v1/ops/actions` 등급 3(`run.force_terminate`), 수집 간격 변경 | admin |

ops `capabilities.actions`는 역할로 좁힌 동작만 보여 준다. 주소 수동 갱신 실행은 관리 웹이 Dagster로
바로 보내므로 관리 웹 route가 계정을 확인하고 이름을 run tag `kortravel/actor`에 남긴다. `GET /v1/admin/me`는 `{actor, roles}`(낮은 순으로
펼친 역할)를 돌려줘 공용 AdminIdentity footer가 쓴다.

#### 설정 화면 (provider 키·로그인 기록)

외부 API 키는 공용 `kortravelcommon.provider_keys`의 응답을 그대로 쓴다. 로그인 기록의 정수 `id`는 기존 응답을
유지하고 관리 웹 어댑터가 공용 UI 모양으로 바꾼다.
모든 경로가 `x-admin-token` 뒤에 있고 token이 설정돼 있으면 없거나 틀린 요청은 401이다.

- `GET /v1/admin/settings` → `{writable, provider_keys: [{key, label, env_var, env_visible, source, status,
  updated_at, updated_by}]}`. `status`는 `{configured, hint, error}`이고 `hint`는 끝 네 글자다. `error`는 저장한
  값을 지금 읽을 수 없을 때만 `SECRET_KEY_MISSING`(암호화 키 없음)·`SECRET_DECRYPT_FAILED`(지금 키 목록으로 풀 수
  없음)이고 평소에는 `null`이다. 이때 환경변수 값으로 대신하지 않으므로 그 제공처의 수집은 멈춘다. `source`는
  `db|env|none`이다. `writable=false`면 `KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`가 없어 저장할 수 없고, 저장하면
  503 problem `code=SECRET_KEY_MISSING`이다.
- `PATCH /v1/admin/settings` 본문 `{provider_keys: {키: 값}}`. 문자열은 저장·교체(공백 없는 ASCII 8~1024자),
  빈 문자열은 유지, `null`은 DB 값 삭제(환경변수로 복귀). 허용 목록 밖의 키는 422이고 오류에 값을
  담지 않는다. 저장은 공용 표(`weather_provider_keys`, common `SecretCipher`·Fernet)에 하고, 한 요청의 변경
  전체와 키마다 한 줄인 감사 기록(`weather_admin_audit_events`, 값 없음)이 한 transaction이다.
  actor는 관리 웹 proxy가 붙이는 `x-kor-travel-weather-actor`(세션 사용자. 옛 이름도 같은 값으로 보낸다)이고 없으면 `admin-token`이다.
- `ktwctl provider-keys status|rotate [--check]|clear <이름>`은 상태를 보고 암호화 키를 바꾼다. 값은 출력하지 않는다.
  저장한 키를 쓸 수 없으면 지표 `ktw_secret_unreadable{code}`가 1이고 `KorTravelWeatherProviderKeyUnreadable`이 울린다.
- `GET /v1/admin/auth-events?limit=&offset=` 로그인·로그아웃 기록 최신순. 행은 공용
  `AuthEventRecord` `{id, at(UTC), type: login|logout, outcome: success|failure, username?,
  reason?, client?}`. 기록은 365일 보존한다.
- `POST /v1/admin/auth-events` 관리 웹 서버의 로그인·로그아웃 route만 쓴다. 브라우저 proxy
  (`/api/weather/...`)는 이 경로의 GET 외 method를 404로 막는다.

허용 키: 인증이 필요한 수집 provider(`python-kma-api`, `python-airkorea-api`, `python-khoa-api`,
`python-krforest-api`, `python-krex-api`, `weatherapi`, `openweathermap`, `visual_crossing`,
`tomorrow_io`, `weatherbit`, `weatherstack`, `accuweather`)와 주소 갱신 `vworld`, `kakao`.
실효값은 항상 DB override → 환경변수 순서이고, API·Dagster는 client를 만드는 실행 시점에 다시
읽으므로 재시작 없이 다음 수집부터 반영된다(`kortravelweather.secret_settings`).

### Service detail (PinVi 서버 전용, ADR-107)

`x-kor-travel-weather-service-token`(전용 읽기 token, OpenAPI `ServiceReadToken`). admin token으로는
열리지 않는다. 아래 [소비자 상세 읽기](#소비자-상세-읽기-adr-107) 절이 계약이다.

- `POST /v1/service/weather/locations/batch`
- `GET /v1/service/weather/resolve?lat=&lon=&radius_m=`
- `POST /v1/service/weather/resolve/batch`
- `GET /v1/service/weather/markers?min_lon=&min_lat=&max_lon=&max_lat=&limit=`(전부터 쓰던 `bbox=`도 받는다)
- `GET /v1/service/weather/status`

## Base URL and authentication

The public API is served under `/v1/weather` by `weather-api`. Public reads do
not require a token. `/v1/admin/*` requires the admin token header (see Admin) and is
for catalog, provider credential, and run operations only.

All timestamps are ISO-8601 with an explicit timezone. `target_at` is the
instant represented by a fact; `known_at` is when this revision was received.
Provider and source identifiers are returned with each value so consumers can
choose a preferred source without losing provenance.

## Coordinate resolution

Use `GET /v1/weather/resolve?lat=37.5665&lon=126.9780` when a user supplies a
coordinate. The response selects the nearest enabled AirKorea measurement
anchor within the requested radius and returns:

```json
{
  "data": {
    "requested": {"latitude": 37.5665, "longitude": 126.978},
    "location": {"location_id": "airkorea-jongno", "name": "종로구", "latitude": 37.572025, "longitude": 127.005028},
    "measurement_point": {"provider": "python-airkorea-api", "station_name": "종로구", "distance_km": 2.4},
    "latest": [],
    "forecast": [],
    "alerts": []
  }
}
```

`latest` contains current/observed values from every enabled source, and
`alerts` contains the active KMA weather-warning facts. The point metadata is
an explicit allow-list; private catalog metadata is never exposed.

`forecast` means different things on the two bundle routes, so parse them
separately:

- `/resolve` returns this point's newest 2000 projected rows per source,
  newest first, which includes recent past targets as well as future ones. It
  is the full-history bundle for one coordinate.
- `/nearby` returns upcoming values only, read forward from the current hour
  (see below).

`alerts` is read on its own budget on both routes, so the two never disagree
about the warning state of the same coordinate.

`GET /v1/weather/nearby` remains the batch form for map views. It returns the
same `latest`, `forecast`, `alerts`, and `measurement_point` fields for each
nearby anchor, ordered by distance. Use `limit` and `radius_km` to bound a map
viewport request.

Every nearby row carries a whole bundle, so the response shares one row budget
across the locations it returns instead of giving each a fixed cap: a wide
request gets a shorter forecast horizon per location in exchange for a bounded
body. The forecast is read forward from the current hour, so the cap shortens
the horizon from its far end rather than from the near end. How far it reaches
depends on how densely a location is forecast: at `limit=100` the cap is 25
rows per location, which for a multi-metric provider is only the next few
target hours. The caps actually applied are published in `meta.bundle`
(`latest_per_location`, `forecast_per_location`), and a single-location request
keeps the full depth. A per-location floor keeps a wide request useful, so the
worst-case body is larger than the row budget alone suggests: at `limit=100`
that is 60 current + 25 forecast rows per location, about 6-8 MB. Follow up on `/resolve` or
`/v1/weather/locations/{id}/forecast` when one location needs everything.

`alerts` is read on its own budget and is never shortened by `limit`. A warning
is announced once and stays active for as long as its validity window says,
while observations keep arriving behind it, so a shared cap would hide exactly
the warnings a map needs to show.

`GET /v1/weather/markers?location_id=...` is a bounded marker projection. Pass
up to 500 enabled location IDs (the admin map sends batches of 60); each item
contains only the current metrics and KMA alert facts needed to choose an icon
and severity badge. It is safe to refresh on every map viewport update.

`view=compact` (opt-in; default `view=full`) returns the same rows with only the
fields a map draws: `provider`, `metric_key`, `metric_name`, `value_number`,
`value_text`, `target_at` for current/forecast rows and `value_id`,
`metric_name`, `value_text`, `severity` for alerts (`WeatherMarkerCompactOut`).
The default response and its OpenAPI 200 schema are unchanged; the compact shape
is published as `Envelope_list_WeatherMarkerCompactOut__` and referenced from the
200 response's `x-compact-schema`. See [admin map calls](weather-admin-map-calls.md).

## Location and history routes

- `GET /v1/weather/locations` — enabled location catalog (paginated). Each page
  carries a weak content `ETag` (the page's `data` plus `limit`/`offset`/`total`,
  not the per-request meta); a matching `If-None-Match` gets an empty `304`. The
  query still runs, so this saves transfer and parsing, not database work.
- `GET /v1/weather/locations/{location_id}/latest` — current projection,
  deduplicated to the newest immutable revision per logical metric.
- `GET /v1/weather/locations/{location_id}/forecast` — forecast/history query;
  supports `from`, `to`, `dataset_key`, `metric_key`, and `history=true` for
  explicit revision history. This is a timeline read, so rows come back
  chronologically and `limit` truncates the far end. Callers that want upcoming
  values must pass `from`; without it the window opens at the oldest row the
  projection still holds and the response can be entirely in the past.
- `GET /v1/weather/resolve` — nearest-anchor all-source bundle described above.

## Hourly ingestion and providers

KMA runs one schedule per dataset, each in Asia/Seoul: `hourly_kma_ultra_short_forecast`
(`0 * * * *`), `hourly_kma_ultra_short_nowcast` (`20 * * * *`),
`kma_short_forecast_publish_hours` (`15 2,5,8,11,14,17,20,23 * * *`, matching KMA's
real 단기예보 publish times), `kma_mid_forecast_publish_hours` (`30 18 * * *` — 중기예보 is
issued once a day at 18 KST since 2026-11-27; data.go.kr "2026.11.26. 이후 18시 1회 발표"), and
`hourly_kma_weather_alerts` (`5 * * * *`). `hourly_airkorea_weather` refreshes
AirKorea's station catalog and measurements independently at `35 * * * *`. The
ultra-short forecast, nowcast and AirKorea take turns because they lock the same
station anchors; see [Dagster boundary](dagster-boundary.md#매시-station-lock-job의-시간-분리).
The short and mid forecast schedules and the daily retention each have a `<name>_catch_up`
schedule on the same job: it ticks between the regular times and creates a run only when no run
of that job was created after the last regular tick (for example while a deploy paused the
Weather schedules, or when a run still going at the regular tick made it coalesce). See
[Dagster boundary](dagster-boundary.md#놓친-정규-tick-보충).
A `three_hourly_<provider>_<part>_weather`
schedule per sweeping external provider (Open-Meteo, OpenWeatherMap, WeatherAPI; current and
forecast each) then collects from the latest enabled AirKorea station anchors. An AirKorea
quota or provider outage must not prevent already-known anchors from receiving external
updates. The other external providers (Visual Crossing, Tomorrow.io, Weatherbit, Weatherstack,
AccuWeather, wttr.in) keep their jobs for manual runs but have no schedule until they are added
to the slow sweep group (`SLOW_EXTERNAL_PROVIDER_KEYS`), which also creates their schedules.
wttr.in needs no key but is off by default. A 429 waits once for a `Retry-After` of 30 s or
less; otherwise the run stops that provider's sweep and records it as deferred for the next
three-hourly cycle.

What "deferred" and "partial" do and do not keep:

- A sweep the provider stops (rate limit, auth, five failed locations in a row, or more than
  20 % of the targets failed) publishes every response it already received, including those
  still staged below the publish batch limit, then closes its `weather_sync_runs` row as
  `failed`. Dagster shows a 429 as a SUCCESS run tagged `kortravel/collection-outcome=deferred`,
  but the native row is `failed`, so the run's export cohort is not approved and its export
  attempts are retired. The Map exports that read that dataset (`<provider>_current`: current
  and daily summaries; `<provider>_forecast`: external forecasts) keep serving the previously
  approved values with `source_status=stale` until the next successful sweep.
- A client, schema, server or network error at one location skips only that location. The
  facts and the native run succeed and Dagster tags the run `partial`, but the cohort declared
  before the first request still lists the skipped location, whose export head stays on an
  earlier run. The cohort is therefore unconfirmed and those Map exports stay `stale` (a request
  without a provider selection falls back to the previous approved snapshot) until a sweep
  reaches every location. Skipping does not make Map fresher than a failed run did. The
  skipped count is recorded only in the Dagster metadata (`locations_failed`,
  `location_failure_counts`), not in `weather_sync_runs`.

### 순환 수집의 신선도 상한

KMA 실황·초단기예보·단기예보는 한 회차에 전체 격자의 일부만 받고 여러 회차로 한 바퀴를 돈다. 그래서 정상으로
돌아도 가장 오래된 격자의 나이는 한 바퀴까지 늘어난다. `source_status`는 이 원천을 다음 상한으로 판정한다.

- 회차 수는 수집기가 센다: (전체 격자 − 매 회차 받는 격자) ÷ (회차의 격자 − 매 회차 받는 격자), 올림. 수집기는
  이 값을 회차마다 선언하는 위치 목록에 위치별로 적고, 읽는 쪽은 다시 계산하지 않는다.
- 나눠 도는 격자의 상한 = 수집 간격 × (회차 수 + 1). 원천의 고정 상한이 더 길면 고정 상한을 쓴다. 더한 한
  간격은 그 회차의 수집과 보충 회차가 끝나는 시간이다. 그때까지 새로 받지 못한 격자는 차례를 놓친 것이므로
  지연이다. 초단기예보는 정시에 한 시간 전 발표를 받으므로 한 시간을 더 더한다.
- 직접 지정한 격자처럼 매 회차 받는 격자는 차례를 기다리지 않으므로 고정 상한을 쓴다.
- 상한은 승인 만료(24시간)보다 한 간격 이상 짧다. 만료와 같으면 지연으로 보일 틈이 없이 값이 사라진다.

**한 바퀴가 만료보다 길 때.** 회차 크기가 너무 작으면 정상으로 돌아도 차례가 오기 전에 만료하는 격자가 생긴다.
만료를 한 바퀴에 맞춰 늘리지 않는다. 하루가 넘은 실황과 예보를 현재값으로 내게 되기 때문이다. 수집을 거절하지도
않는다. 지점이 늘어 한계를 넘는 순간 제때 받을 수 있는 격자까지 모두 멈추기 때문이다. 대신 수집 기록에 경고를
남기고, 그 격자는 만료 전에는 지연으로, 만료 뒤에는 끊김으로 보인다. `KMA_STATION_FILL_MAX_GRIDS`를 늘리면
풀린다.

**격자 수가 바뀐 직후.** 순환 구간은 전체 격자 수로 정하므로, 지점이 늘거나 줄면 다음 한 바퀴 동안 어떤 격자는
차례가 최대 한 바퀴 늦게 온다. 그동안 정상 격자가 한 번 지연으로 보일 수 있다. 다음 차례에 풀린다. 배포 직후에도
수집기가 회차 수를 처음 선언할 때까지는 고정 상한으로 판정한다.

export snapshot은 만들 때의 상한을 manifest의 격자마다 담아 같은 cursor의 판정이 흔들리지 않는다.

`freshness`는 원천 여럿이 섞인 묶음의 상태다. `source_collected_at`은 가장 이른 시각 하나뿐이라, 상세 상태를 만들
때 가장 먼저 상한에 닿는 원천에 맞춰 `max_age_seconds`를 정한다. 그래서 측정소처럼 나눠 돌지 않는 원천은 격자의 긴
상한에 가려지지 않는다. 그 값을 모르면(DB에서 읽었을 때 등) 데이터셋의 고정 상한을 쓴다.

### 지점마다의 지연

`source_status`와 `freshness`는 묶음 전체의 상태라 한 지점만 늦어도 지연이다. `/v1/service/weather/locations/batch`의
현재값·예보·일별 요약과 마커는 그 위치만의 지연을 `delay`로 함께 준다.

- `delay.sources`는 그 부분의 값을 낸 원천마다 받은 시각(`collected_at`), 값의 기준 시각(`data_revision_at`),
  상한(`max_age_seconds`), `status`를 담는다. 두 시각 가운데 이른 쪽이 상한을 넘으면 지연이다. 원천이 옛 관측을
  계속 주면 방금 받았어도 지연이다.
  측정소와 격자가 따로 나오므로 한쪽이 늦어도 다른 쪽 값은 정상으로 읽을 수 있다.
- `delay.status`는 하나라도 늦으면 `delayed`, 모두 제때 받았으면 `ok`, 늦은 것은 없지만 모르는 원천이 있으면 `unknown`이다.
- 값이 없을 때, DB에서 읽었을 때, 이전 버전이 만든 세대를 읽을 때는 `unknown`이다. 정상으로 읽지 않는다.
- 일별 요약은 응답에 담긴 가장 최근 날을 만든 원천만 보고, 승인이 아니라 그 요약을 계산한 원천의 시각을 쓴다.
  요약이 멈추면 원천을 방금 받았어도 지연이다.

운영 화면의 데이터셋 표(`/ops/datasets`의 `locations`)는 같은 상한으로 세 수를 준다.

- `total`: 켜진 지점 가운데 승인된 적이 있고 원천이 아직 주는 지점. 끊긴 지점도 든다.
- `delayed`: 상한을 넘었지만 아직 값을 내는 지점.
- `lost`: 만료해 값을 내지 않는 지점(끊김). 원천이 더는 주지 않는 지점은 세지 않는다. 지점마다 요청하는 원천은 최근
  회차가 요청하지 않은 지점을, 한 응답에 관측망 전체를 주는 원천은 다른 지점보다 만료 기간 넘게 뒤처진 지점을 그렇게
  본다. 관측망이 통째로 끊기면 모두 끊김이다.

지점별로 세지 않는 자료(특보, 측정소 목록)는 `locations`가 null이고 화면에 "—"로 보인다. 1초 안에 읽지 못하면
`status`가 `unknown`이고 "모름"으로 보인다. 나머지 화면은 그대로 보인다.

## 산불위험예보

산림청 국립산림과학원 산불위험예보정보([15084817](https://www.data.go.kr/data/15084817/openapi.do), 이용허락범위 제한 없음)를
시군구로 조회한다. 법정동 코드(5·10자리)나 위치 ID 중 하나를 보낸다.

- `status`: `known`, `unknown_region`(예보에 없는 시군구), `address_unknown`(위치의 주소를 아직 모름),
  `not_collected`(한 번도 받지 않음). `known`이 아니면 값이 없다.
- `current`는 지금 시각에 맞는 값이다. `is_forecast=false`면 그 시각의 분석이고 `true`면 예보다. 지금에서 6시간 안의 값이
  없으면 `null`이다. `forecast`는 앞으로 약 나흘을 3시간 간격으로 준다.
- `class_percent`는 시군구 안에서 네 등급이 차지하는 비율(%)이다. `leading_class`는 그중 가장 큰 등급이고, 비율이 같으면
  더 위험한 쪽이다. 지수로 등급을 다시 계산하지 않는다.
- `analysis_at`, `collected_at`, `source`를 화면에 함께 적는다. `analysis_at`이 18시간 넘게 지났으면 방금 받았어도 `stale=true`다.
  분석 줄이 오지 않은 시군구는 `analysis_at`이 `null`이고 `stale=true`다.
- 입산통제 정보는 담지 않는다. 값이 없거나 낮다고 입산이 허용된다는 뜻이 아니다.

## Regional observation networks

Collected twice a day (05·17시 Asia/Seoul), one job and schedule per source so one
source's failure does not hold back the others' promotion: `twice_daily_krforest_mountain`
(:30), `twice_daily_khoa_beach_index` (:40), `twice_daily_krex_restarea` (:45),
`twice_daily_krforest_dust` (:50), `twice_daily_krforest_wildfire` (:54, 코드 기본값은 꺼짐). Each schedule also ticks 1 and 3 hours later, and those
catch-up ticks run only when the regular tick left no successful run. DNS·connection·timeout
errors are retried in the same run (up to 3 times, 60–240 s with jitter). The five jobs share
the `kortravelweather/run_group=regional_weather` tag, which the Dagster instance caps at one
run, so they still take one weather run slot at a time like the old bundled job.

| Provider | Dataset | What |
| --- | --- | --- |
| `python-khoa-api` | `khoa_beach_index` | 해수욕장별 파고·수온·기온·풍속 일별 **예보** |
| `python-krforest-api` | `krforest_mountain_weather` | 산악관측소 기온·습도·기압·강수·지면온도·풍향풍속 |
| `python-krforest-api` | `krforest_dust` | 청정넷(AICAN) PM10·PM2.5·PM1.0과 기온·습도·풍향풍속 |
| `python-krforest-api` | `krforest_wildfire_risk` | 시군구별 산불위험예보지수의 지금 분석과 약 나흘치 **예보** (위치를 만들지 않음) |
| `python-krex-api` | `krex_restarea_weather` | 고속도로 휴게소 기온·습도·풍속·강수·적설·이슬점 |

They differ from the hourly providers in shape: one call returns every station
in the country and each row carries its own coordinates, so there is no station
catalog to refresh and no per-location fan-out. Anchors are created insert-only
under the `khoa-`, `krforest-`, `krforest-dust-` and `krex-` id prefixes, so an
administrator can disable one without the next run restoring it.

The KHOA rows are recorded as forecasts (`forecast_style=short`), not
observations — they are next-day outlooks, and a beach carries a morning and an
afternoon one for the same date, so they take target times of 09:00 and 15:00
KST rather than sharing midnight.

**Mountain readings need an explicit observation time.** The vendor returns a
row per station either way, but every metric comes back as `"-"` unless a
ten-minute mark is named. The fetch asks for the current mark and walks back up
to two hours until it finds one with readings; a mark that has rows and no
readings is treated as no mark at all, because publishing it would anchor
several hundred stations and no facts.

**청정넷 needs two data.go.kr approvals, and they are separate.** `15078005`
carries the readings; `15078013` is the station catalog and the only place the
coordinates live — a measurement names a station code and nothing else. A key
approved for the first and not the second fetches perfectly good numbers that
cannot be placed anywhere, so the asset reports a skip naming the dataset to
apply for rather than failing.

The vendor returns a window oldest-first and the window spans days, so the fetch
pages **backwards** from `total_count`. Paging forward and stopping at the
record budget collects the oldest rows in the window, which the recency cutoff
then discards — the first run against an approved catalog fetched three-day-old
rows and published nothing.

`python-krex-api` needs a data.ex.co.kr key
(`KOR_TRAVEL_WEATHER_KREX_API_KEY`), which is a different key from the shared
data.go.kr one and is not a fallback. It is off by default; add it to
`KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS` with the key to turn it on. A provider
that is not in that list is skipped before its credential is even requested.

**A data.ex.co.kr edge block still fails the krex step, labelled.** When the
edge answers with its "Request Blocked" page (HTTP 400/403, HTML) the step fails
as before, but its error and metadata carry `failure_kind=upstream_blocked` and
`http_status`, and the request counts as
`ktw_provider_requests_total{outcome="blocked"}` (`docs/architecture/observability.md`).
The other regional assets are separate steps and are not affected by it. Every
other krex error fails the step unlabelled, as it always did.

`KOR_TRAVEL_WEATHER_REGIONAL_MAX_RECORDS` bounds one run; a run that hits the
value budget cuts between stations, never inside one, and reports
`values_truncated`. A run that fetches rows and publishes none reports
`produced_nothing` and logs a warning.

## Retention

`weather_values` is partitioned by day on `known_at`, and retention drops the
days that have fallen out of the window rather than deleting the rows in them.
Deleting three million facts a night writes a tombstone and a WAL record for
every one and then needs a vacuum to return the space; dropping a partition is a
catalog change, so nothing is scanned, nothing is vacuumed, and the space comes
back at once. That difference is why the table could reach 33 GB with no way to
shed anything.

The Dagster `daily_weather_retention` schedule (01:45 Asia/Seoul, the measured
low point of the ingest schedules) keeps `KOR_TRAVEL_WEATHER_RETENTION_DAYS`
days, default 2. Production (n150) runs 7 since 2026-10-13 (owner decision; it
was 16). PinVi's minimum history requirement moved to 7 days at the same time,
so 7 is also the floor for production: going lower breaks PinVi. Each run also
creates the coming week's partitions: a missing partition sends rows to DEFAULT, where retention can never
reach them.

Ingestion never pauses, and creating, detaching or dropping a partition needs
the fact table to itself for a moment. So each of those steps is one short
transaction for one day, takes its locks in the ingest's order (source records
and locations, then facts, then the projection), and gets a few attempts spaced
by waits for a moment when nobody holds the fact table. A day that still loses
is **deferred**: listed in the run's metadata (`partitions_deferred`,
`partitions_not_created`) and retried by the next run, while the run stays
green. The run turns `partial` -- or fails, if it also made no progress -- only
for work missed on consecutive nights (`partitions_overdue`, or a forward
window down to three days). A miss is a day that was due and not done -- tried
and lost, or skipped by the circuit breaker: it is marked with a table comment,
and is overdue only when an earlier run had marked it -- a night the job did
not run is not a miss. The comment gets three short tries; one that still loses
its lock race is listed in `partitions_unmarked`, recorded as an asset
observation (no table lock, written even when the run fails) and handed to the
next run, which counts it as marked. Detach and drop
are separate transactions; while a detached day waits for its drop no further
day is detached (those held-back days are not marked: the waiting drop is the
miss), so at most one ever waits, and only the source records it
cites are held back from the source purge. After three deferred steps in a row
of one kind -- forward creation, or detach/drop, each with its own breaker, so
a stuck forward step cannot starve retention -- the run stops trying that kind
(`partition_ddl_stopped`) rather than spend its 2h cap. `KorTravelWeatherRetentionStale` pages when the
oldest dated partition (`ktw_oldest_partition_age_days`) is more than
retention + 2 days old.

`DETACH PARTITION ... CONCURRENTLY` would avoid the exclusive lock on the
parent, but PostgreSQL refuses it while the table has a DEFAULT partition, and
this one keeps DEFAULT on purpose (its floor is what lets a partition be created
without scanning it, and what the replay skip reads). Retention uses a plain
`DETACH`, one day per transaction.

**지도 읽기를 세우는 구간 줄이기(2026-11-24, Map 호출 검토 L1·L2·L3).** ACCESS EXCLUSIVE 요청이
대기열에 있는 동안에는 뒤에 온 읽기도 그 뒤에 선다. 그래서 야간 단계는 다음처럼 lock 구간을 줄인다.

1. 첫 시도 앞에서도 조용한 순간을 기다린다(`_await_quiet_tables`, 예전에는 두 번째 시도부터).
   floor 확인과 SHARE UPDATE EXCLUSIVE의 FK VALIDATE는 수집·읽기와 충돌하지 않아 첫 대기를 건너뛴다.
2. 표 lock을 `BRIEF_DDL_LOCK_TIMEOUT_MS`(400ms)까지만 기다리고 물러나 다음 조용한 순간에 다시
   시도한다. 예전에는 `ddl_lock_timeout_ms`(deadlock_timeout의 세 배, 기본 3초)를 시도마다 기다렸다.
   짧은 대기에 진 뒤 차단자가 autovacuum worker뿐이면 그 lock만 `ddl_lock_timeout_ms`까지 다시
   기다린다. autovacuum은 대기자가 deadlock_timeout을 넘겨 기다려야 deadlock 검사가 취소하기 때문이다.
   차단자는 `pg_locks`의 granted 보유자를 충돌표로 거르고 `pg_stat_activity.backend_type`으로 가린다.
   이때 LOCK 전과 짧은 대기에 진 직후에 한 번씩 보유자를 읽고, 직후의 보유자 중 **LOCK 전부터 같은
   transaction(`pg_locks.virtualtransaction`)이 쥐고 있던 것과 autovacuum worker만** 센다. 부모에 거는
   LOCK은 부모를 먼저 잡고 autovacuum이 쥔 파티션에서 기다리므로, 그동안 온 지도 reader·수집은 우리
   뒤에 줄을 섰다가 savepoint로 되돌리는 순간 lock을 받아 직후의 보유자에 섞인다. 그들까지 세면 읽기가
   도는 밤에는 autovacuum만 막는 경우를 놓쳐 detach·미래 파티션 생성이 autovacuum을 끝내 이기지 못한다.
   `pg_stat_activity`는 transaction 안에서 처음 읽은 snapshot에 고정되므로 읽을 때마다
   `pg_stat_clear_snapshot()`으로 버린다. superuser나 `pg_read_all_stats`가 아닌 role에는 autovacuum의
   `backend_type`이 NULL로 보여 이 예외가 동작하지 않는다(연기 쪽으로 간다). compose의
   `POSTGRES_USER`는 superuser다.
3. 단기예보 보존 검사(최대 5초)를 표 lock 전에 하고, lock 뒤에는 300ms 상한의 재확인만 한다. 떼어낸
   표의 DROP은 그 표만 SHARE로 잠근 뒤 참조 표 lock 전에 한 번만 검사한다
   ([단기예보 보존](shortterm-retention.md)).

운영자 DEFAULT 교체 스크립트·migration·수집의 lock 대기는 그대로 `ddl_lock_timeout_ms`다. 로컬
PostgreSQL 16 시험(`tests/test_retention_under_ingest.py`)은 수집에 진 DDL 시도 뒤에 선 읽기의 가장 긴
대기가 짧은 상한에서 1.5초 미만이고 예전 상한에서 2초 이상임을 확인한다(2026-11-24 Windows 개발
PC·WSL docker PostgreSQL 16 로컬 3회: 0.37~0.40초 대 약 2.98초). 운영(야간 유지보수 중 지도 읽기
p95·lock 대기)은 아직 재지 않았다.

**포인터·원천 정리의 batch(2026-11-24, Map 호출 검토 L4).** 만료 일자를 가리키는 현재값 포인터와
아무것도 인용하지 않는 만료 원천 기록은 예전에 각각 상한 없는 DELETE 한 문장이었다. 밀린 뒤 첫
실행이면 수백만 행의 WAL·bloat가 한 transaction에 몰리고, 그동안 같은 포인터 행을 쓰는 수집
CAS가 그 행 lock 뒤에 섰다. 지금은 keyset batch(1,000행, 포인터는 2026-11-30부터 `(known_at,
value_id)` 색인 순서, 원천은 기본키 순서 — 운영 job은 원천 단계를 건너뛴다)마다 commit하고, batch마다
`weather_history_purge` advisory lock을 먼저 기다려 잡은 뒤 문장 10초·lock 1초 상한을 건다. 지우는
대상은 그대로다(보존할 최근6시간·미래 단기예보 포인터, 떼어 두고 아직 못 지운 표가 인용하는 원천은
남긴다). batch가 lock/문장 상한·deadlock에 지면 같은 위치에서 세 번 더(2·4·8초 뒤) 시도하고, 그래도
지면 앞 batch의 commit은 둔 채 멈춘다(`pointers_deferred`·`sources_deferred`, 실행은 `deferred`).
포인터를 끝내지 못한 밤에는 만료 일자를 떼지 않는다: 남은 포인터가 가리키는 fact를 떼면 FK 검증이 그
포인터를 상한 없는 DELETE(`delete_dangling_projection_rows`)로 지우게 되기 때문이다. 그 날들은
`partitions_deferred`로 표시되고 다음 밤에도 못 하면 overdue다. 수집 run에 연결된 원천은 지우지
않으므로 원천 후보는 오래된 원천 이력 거의 전부다. 그래서 원천 단계는 실행당 1,800초 예산만큼 읽고
멈춘 위치(`sources_resume_after`)를 Dagster 실행 기록으로 다음 실행에 넘겨 이어 읽는다. 원천 batch
연기가 연속 2회면 실행은 `partial`이다. 자세한 근거는 [쓰기 경로 상한](write-path-bounds.md).

**A replay outlives its first fetch's day.** A response the store already holds
is replayed with its first fetch time as `known_at`, so an identical re-fetch is
a no-op instead of a new row. Retention drops days, not responses: an alert in
force for longer than the window, or a forecast nobody revised, is still served
by the provider after its first fetch's partition is gone, and its source record
survives too (every run that fetches it cites it). Such a replay -- source
stored before this batch, first-fetch date below the oldest kept partition
(the *horizon*), stored fact gone -- is **re-dated to this fetch**: a new row
with `known_at = collected_at =` the re-fetch time, as a first fetch would get.
Later replays find that row (the earliest at or above the horizon) and replay
against it, so a response re-fetched hourly makes one row per retention period.
This keeps the bitemporal rules: facts stay append-only, source records are
untouched, and `known_at` only moves forward for a `value_id` -- it is when the
store knew the fact, and the oldest knowledge it still holds is the re-fetch.
A replay whose own fetch time is below the horizon too (an old batch published
again) and a response first stored by a late batch with an old `fetched_at` are
past retention and skipped, as before. The accepted cost: if a provider serves
an old response again after a newer revision of the same logical point, the
re-dated old one becomes the projection's newest -- it is what the provider
serves now.

Two consequences worth stating plainly.

**A location that stops reporting loses its current value** once its last
reading ages out. A partition cannot be dropped selectively, so the projection's
pointers into it are deleted first — which is what "we keep N days" actually
means (until a re-fetch re-dates a value the provider still serves, above). The
previous batched delete spared any fact a pointer named, and so kept stale
readings for ever.

**`rows_outside_any_partition` is the field to watch.** Rows in the DEFAULT
partition are never dropped, so a non-zero count is the table quietly starting
to grow again. The asset logs a warning; nothing else in the result
distinguishes it from a healthy run.

History remains append-only. The immutability trigger still refuses every
UPDATE, including inside the purge's own transaction; the purge opens a
`SET LOCAL` permission that applies to `DELETE` only — used now just for source
records, which are small and not partitioned.

## Consumer guidance

1. Call `/resolve` for a coordinate and retain `location.location_id` plus
   `measurement_point` in the client state.
2. Render `latest` first; group `forecast` by `target_at` and use `provider` /
   `dataset_key` as the source label.
3. If `alerts` is non-empty, display the highest `severity` and the warning
   text before normal conditions.
4. Treat an empty list as a valid no-data state. Use `known_at` and
   `collected_at` to show freshness, not the browser clock alone.

The checked-in OpenAPI document is generated from the running FastAPI app with
`python scripts/export_openapi.py`; clients should regenerate typed models from
that document rather than infer fields from a single provider.

### Consumer adapter boundary

이 서비스의 canonical key는 `location_id`다. `kor-travel-map` feature는 자체
feature identity와 좌표를 유지하고, `/resolve`로 가장 가까운 AirKorea 측정소의
all-source bundle을 받는다. PinVi도 같은 adapter를 사용한다. 지도 전용
`/v1/features/*` 경로는 이 source가 소유하지 않지만, KMA 특보는 `alerts`와
지도 marker 상태로 제공한다.

## 소비자 상세 읽기 (ADR-107)

PinVi 서버가 상세 화면(예보 팝업·"+N" 펼침·지난 날의 아침/점심/저녁·관리 weather-values)을 위해
부르는 표면이다(Map ADR-135, PinVi ADR-086). 기본 화면의 마커·배지·날짜 칩도 아래 좌표 묶음과
마커 경로로 직접 읽을 수 있다. 기존 Map 경로와 단건 소비자는 그대로 동작한다.
값은 Dagster writer가 서비스 export 승인 집합을 Valkey 세대로 옮긴 것이고, 데이터셋마다 Valkey가
없거나 writer가 늦으면 DB에서 같은 모양을 만든다. 저장 구조·장애 동작은
[`../design/weather-detail-state-cache.md`](../design/weather-detail-state-cache.md)가 정본이다.

**인증.** `x-kor-travel-weather-service-token: <KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN>`. 없거나 다르면 401,
production에서 token이 설정되지 않았으면 404. admin token은 401이다. server-to-server 전용이다
(브라우저에 token을 주지 않는다). 키를 바꾸는 동안은 `KOR_TRAVEL_WEATHER_SERVICE_READ_TOKEN_NEXT`도 받는다
([순서](../runbooks/detail-state-valkey.md#읽기-token-바꾸기)). 같은 헤더가 둘 이상이면 값이 맞아도 401이다.

**응답 모양.** Map `/v1/service/weather/*`(Map ADR-114 W7) 묶음과 같고 Map 전용 `feature_id`만 없다.
PinVi Map 묶음 parser(`weather_map_state.py`)에서 바꿀 것은 셋이다: `MapWeatherLocation.feature_id`,
`MapWeatherSource.feature_id`(둘 다 이 응답에 없다 — 선택으로), `MapWeatherBatchMissing.feature_id`(이 응답은
`"feature_id": null`을 늘 싣지만 그 모델은 기본값 없는 `str | None`이라 null은 받는다 — 바꿀 필요는 없고
`location_id`로 매칭한다). 위치에는 `station`(측정소 여부)이 더 있다(`extra="ignore"`라 무해하다). 부분(`current`·`forecasts.<style>`·`daily_summaries`)마다 `status`
(`ok`·`not_loaded`·`unavailable`·`no_data`)·`source`·`freshness`가 따로 있다. `unavailable`·`not_loaded`는
"모른다"이지 "없다"가 아니다. `freshness`:

| 필드 | valkey | database |
| --- | --- | --- |
| `served_from` | `valkey` | `database` |
| `generation`·`checked_at`·`writer_lag_seconds`·`item_count` | 세대 값 | null |
| `source_collected_at` | export 집합의 가장 이른 원천 수집 시각 | 이 위치 값의 가장 늦은 `known_at`(일별 요약은 사전 계산 checkpoint) |
| `source_status` | export 집합 상태(위치 목록은 null) | null |
| `loaded_at` | 세대 교체 시각 | 이 요청이 DB를 읽은 시각 |
| `stale` | `age_seconds > max_age_seconds` | 같은 식(위 `source_collected_at` 기준) |

DB 경로에서 그 위치에 값이 없으면(`no_data`) 원천 시각을 알 수 없으므로 `freshness`는 null이다(stale을
false로 꾸미지 않는다). DB 경로의 관측·예보는 `KOR_TRAVEL_WEATHER_ENABLED_PROVIDERS`를 export 선택
(`select_export_sources`)과 같은 규칙으로 적용한다 — 꺼진 provider 값은 나오지 않는다.

`meta`에는 `served_from`(`valkey`·`database`·`mixed`)과 이 요청의 `valkey`(`ok`·`not_configured`·
`unavailable`)가 있고 header `x-weather-detail-source`·`x-weather-detail-valkey`도 같은 값이다.

### `POST /v1/service/weather/locations/batch`

```json
{
  "location_ids": ["kma:60:127", "airkorea:111123"],
  "sections": ["current", "forecasts", "daily_summaries", "alerts"],
  "forecast_styles": ["ultra_short", "short"],
  "forecast_from": "2026-12-02T09:00:00+09:00",
  "forecast_to": "2026-12-04T00:00:00+09:00",
  "daily_days": 3
}
```

- `location_ids` 1~50개, 중복 금지, weather `location_id` 형식. 활성 위치가 아니면 `data.missing`에 넣는다
  (위치를 Valkey에서 읽었으면 그 세대 기준이라 새로 켠 위치는 다음 writer run까지 missing일 수 있다).
- `sections`를 생략하면 `current`·`forecasts`·`daily_summaries`다(빈 목록 `[]`은 422). `alerts`는 요청할 때만 DB에서 읽는다
  (`/markers`와 같은 "지금 유효한 특보" 투영, 캐시하지 않음).
- `forecast_styles`를 생략하면 네 가지(빈 목록은 422). `forecast_from`은 지금보다 이르면 지금이고 지금부터
  15일 뒤면 422. `forecast_to`는 과거·지금부터 15일 뒤면 422. 잘린 시각의 값은 같은 자리에서 뗀다.
- `daily_days` 1~14(기본 14, 오늘 포함). 구간마다 읽는 시각 기준 `partial`과, 둘 다 끝난 구간끼리만
  `vs_previous_day`를 싣는다. 표본이 하나도 없으면 `no_data`다.

```json
{
  "data": {
    "items": [{
      "location": {"location_id": "kma:60:127", "name": "서울 종로구", "coord": {"lon": 126.98, "lat": 37.57},
                   "address": {"sido_name": "서울특별시", "sigungu_name": "종로구", "bjd_code": "1111010100"},
                   "distance_m": null},
      "location_freshness": {"dataset": "locations", "served_from": "valkey", "...": "..."},
      "current": {"status": "ok", "source": {"location_id": "kma:60:127", "distance_m": null},
                  "freshness": {"dataset": "current", "served_from": "valkey", "stale": false, "...": "..."},
                  "observations": [{"provider": "python-kma-api", "metric_key": "T1H", "value": 3.1,
                                    "unit": "deg_c", "target_at": "...", "known_at": "...",
                                    "forecast_style": "nowcast"}]},
      "forecasts": {"ultra_short": {"status": "ok", "groups": [{"provider": "python-kma-api",
                     "known_at": "...", "published_at": "...", "target_at": ["..."],
                     "metrics": {"T1H": [3.0]}}], "...": "..."},
                    "short": {"status": "no_data", "source": null, "...": "..."}, "mid": null, "external": null},
      "daily_summaries": {"status": "ok", "slots": [{"date": "2026-12-01", "slot": "morning", "partial": false,
                          "vs_previous_day": null, "...": "..."}], "...": "..."},
      "alerts": {"status": "ok", "served_from": "database", "alert_scope_unverified": false, "items": []}
    }],
    "missing": [{"location_id": "airkorea:111123", "feature_id": null}]
  },
  "meta": {"request_id": "...", "generated_at": "...", "duration_ms": 4, "served_from": "valkey",
           "valkey": "ok"}
}
```

위치를 Valkey·DB 어느 쪽에서도 못 읽으면 503 `DETAIL_UNAVAILABLE`(`retry-after: 5`). 부분 하나의 실패는
그 부분 `unavailable`로만 나타난다.

### `GET /v1/service/weather/resolve`

좌표(`lat` 33~43, `lon` 124~132) 반경 `radius_m`(기본 20 km, 최대 100 km)에서 두 가지를 준다.

1. **원천 집합 `sources`** — 공개 `/v1/weather/resolve`의 `location`·`source_locations`와 같은 규칙
   (`repository.resolve_locations`): 반경 안 가장 가까운 **측정소**(`station=true`, AirKorea 등; 없으면 가장
   가까운 위치)가 `anchor`이고, 요청 좌표에서 `max(5 km, anchor 거리 + 5 km)` 안의 측정소가 아닌 위치가
   거리·id 순으로 붙는다. KMA 격자가 측정소보다 가까워도 측정소(PM10·PM2.5)가 빠지지 않는다. DB 경로는
   공개 경로와 같은 SQL 함수를 쓰고, Valkey 경로는 측정소 전용 GEO 키로 같은 규칙을 따른다(거리 계산식이
   달라 경계에서 수 m 차이는 있을 수 있다).
2. **부분별 선택** — 부분(관측·예보 style·세 구간 요약)마다 **값이 실제로 있는** 가장 가까운 위치
   (관측·요약은 가까운 10곳, 예보는 50곳까지 — Map `/nearest`와 같은 규칙).

공개 `/resolve`와 달리 값 묶음은 싣지 않는다 — 값은 `POST /locations/batch`로 읽는다. Valkey 단계 전체에
1초 상한이 있고 넘으면 DB 경로로 간다(`meta.valkey=unavailable`).

```json
{"data": {
  "requested": {"latitude": 37.57, "longitude": 126.98, "radius_m": 20000},
  "anchor": {"location_id": "airkorea:111123", "station": true, "distance_m": 412.3, "...": "..."},
  "sources": [{"location_id": "airkorea:111123", "distance_m": 412.3},
              {"location_id": "kma:60:127", "distance_m": 1180.0}],
  "current": {"status": "ok", "source": {"location_id": "airkorea:111123", "distance_m": 412.3}, "freshness": {"...": "..."}},
  "forecasts": {"ultra_short": {"status": "ok", "source": {"location_id": "kma:60:127", "distance_m": 1180.0}},
                "short": {"...": "..."}, "mid": {"status": "no_data", "source": null}, "external": {"...": "..."}},
  "daily_summaries": {"status": "ok", "source": {"location_id": "kma:60:127", "distance_m": 1180.0}},
  "source_location_ids": ["airkorea:111123", "kma:60:127"]
}, "meta": {"...": "..."}}
```

PinVi는 `source_location_ids`(`sources` 먼저, 부분별 위치를 더해 dedupe)를 장소별로 보관하고 `POST
/locations/batch`에 그대로 넣은 뒤 provider별로 합친다(지금 공개 `/resolve`의 `source_location_ids`와 같은 용법). 반경 안에
위치가 없으면 404. 약한 `ETag`를 주고 `If-None-Match`가 맞으면 304다(나이 필드와 DB 경로의 읽은 시각은
ETag에서 뺀다).

### `POST /v1/service/weather/resolve/batch`

여행·공유 목록에서 저장한 POI 좌표를 보낸다. Map ID와 사용자 정보는 보내지 않는다.

```json
{"coordinates":[{"lat":37.5,"lon":127},{"lat":37.51,"lon":127.01}],"radius_m":20000}
```

- 1~50개. 위도 33~43, 경도 124~132, 공통 반경은 0 초과 100000 m 이하(생략 시 20000).
  JSON 숫자만 받는다. 하나라도 잘못되면 요청 전체가 422다.
- `data.items`는 입력과 길이·순서가 같다. 각 항목은 단건 `/resolve`의 `data`다. 단건의 반경 내
  위치 없음(404)은 이 배열에서만 `null`이다. 위치 저장소 장애는 503이고 부분별 장애는 각 상태로 구별한다.
  세대에 기록된 일반 위치 GEO 인덱스가 사라졌으면 단건·묶음 전체를 DB에서 다시 조회한다.
  측정소 전용 인덱스가 비는 것은 허용한다. 같은 내용으로 갱신해도 일반 인덱스가 유실되면 새 세대를 게시한다.
- 같은 좌표는 한 번만 찾는다. Valkey는 측정소·주변 후보와 원천 범위를 두 단계로 묶어 찾는다.
  DB는 좌표별 거리 순위와 기준 측정소를 한 문장으로 구한다. 값은 중복 위치를 제거한 후 읽는다.
  DB에서 예보를 비롯한 값 조회는 한 번에 50곳으로 제한하므로 서로 먼 좌표는 여러 묶음이 될 수 있다.
- 응답별 `source_location_ids`의 순서와 소속을 보관하고, 전체에서 중복을 제거한 뒤 50개씩
  `POST /locations/batch`에 `location_ids`와 `sections=["current","forecasts","daily_summaries","alerts"]`를
  보낸다. 반환 순서가 아닌 `location_id`로 조립한다. 특보는 명시해야 하며 기존 범위 검증 표시를 유지한다.

### `GET /v1/service/weather/markers?min_lon=126.9&min_lat=37.3&max_lon=127.3&max_lat=37.7&limit=100`

경도 124~132, 위도 33~43 안에 자른 사각형의 네 값을 모두 보낸다. 너비와 높이는 양수다. 네 값이 모자라거나 순서가
틀리면 422다. 전부터 쓰던 `bbox=서,남,동,북`도 받는다. 둘을 함께 보내면 400이다.
`limit`은 1~100(기본 100)이다. DB에서 경계 포함 활성 위치를 먼저 거른 뒤 중심 거리·ID 순으로
한 건 더 확인해 `data.truncated`를 정한다. `data.items`의 각 항목은 `location_id`, `name`,
`coord`(lon·lat), `observations`(묶음의 current와 같은 관측 배열)와 공용 날씨 마커 필드를 싣는다.
`feature_id`는 종전 지도와 같은 위치 자연키를 사용한다. 예를 들어 `grid:60:127`은
`f_global_w_e606421dd527f2af`다. `kind=weather`, `category=99000000`, `marker_icon=weather`,
`marker_color=P-01`은 위치 좌표와 독립적이다. 상세 조회에는 계속 `location_id`를 보낸다.
유효한 식별자를 만들 수 없으면 부분 목록을 내지 않고 503을 반환한다. 서비스가 주소나 키를
브라우저로 전달할 필요가 없다. 같은 조건의 재요청에 ETag와 304를 지원한다.

위치가 없으면 빈 목록, 관측이 없는 위치는 빈 관측 배열이다. `freshness`는 위치 목록의 DB 읽기,
`current_freshness`는 관측 세대 또는 DB에서 각 위치의 최신 원천 시각 중 가장 오래된 시각 기준이다.
DB 관측이 하나도 없으면 이 값은 null이다. 위치가 있는데 관측 저장소와 대체 경로가 모두 실패하면
503이다. 정상 빈 배열과 구분한다. 관측의 provider·metric 선택과 상태 문구는 소비자가 결정한다.

### `GET /v1/service/weather/status`

Valkey 연결과 데이터셋별 세대(`loaded`·`lagging`·`freshness`). DB는 읽지 않는다.

**캐시·시간 상한.** 응답은 `cache-control: private, no-cache`와 약한 `ETag`다(batch는 POST라 304가 없고
ETag만 준다). Valkey 왕복은 `KOR_TRAVEL_WEATHER_VALKEY_TIMEOUT_SECONDS`(기본 0.5초)를 넘으면 그 요청은 DB로
간다. DB 경로는 공개 읽기 마감(`KOR_TRAVEL_WEATHER_PUBLIC_READ_TIMEOUT_SECONDS`, 기본 15초)을 쓴다.
PinVi 쪽 권장 timeout은 connect 2초·read 20초다.

## current·daily·forecasts export의 검증 완료 결과 재사용

forecasts(중기 제외)의 cursor 페이지도 상태 검사에 같은 앱 공용 승인 선택(최대60초)을 쓴다.
그 페이지의 승인/실패 반영은 최대60초 늦을 수 있다(소유자 결정 2026-11-11, current·daily와 같은
허용). 첫 페이지는 예전처럼 승인 선택을 새로 읽어 바로 반영하고 60초 상한을 걸지 않는다. 완성
페이지 재사용은 하지 않는다. 삭제 epoch token으로 head·plan 삭제 뒤에는 공용 선택을 다시 읽는다.

API만 승인 상태 조회 시작 뒤 최대60초의 완성 페이지를 재사용한다. 인증은 매 요청 수행하며 provider/limit/cursor/days/location와 설정·서명키 범위를 구분한다. x-export-read는 generated/reused다. generated_at은 wire 생성 시각이고 source_collected_at·snapshot_generated_at·as_of는 실제 검증한 데이터의 시각을 유지한다. 승인/실패·derived summary 반영은 이60초 한도 안에 지연될 수 있다.

cache hit는 snapshot TTL·manifest fingerprint·세대/plan/head와 실제 사용 파일 hash/count를 확인한다. 만료/재검산/갱신 실패를 이전 정상200/304로 연장하지 않는다. 주기적 전체 재생성은 없으며 요청이 있는 miss만 생성하고 같은 키는 합친다. 최초 미준비나 상한 밖 요청은 원 경로다. current의 긴 metadata 구성은 파일 guard 밖이고 새 pin의 파일 존재 검사와 DB commit만 GC와 직렬화한다. current freeze는 읽기 전용 선택 RR(manifest·digest·상태 판정 계산)과 짧은 READ COMMITTED 발급 TX(`lock_timeout` 1초, 계산한 값만 INSERT)로 나뉜다. 참조 INSERT는512개 묶음으로 발급 TX 안에서 처리한다([freeze 분리](../reports/2026-11-24-export-freeze-split.md)). SDK 기본 경로·SQL5초·파일 FD 검산은 유지한다. [근거와 실제 수용 단계](../reports/2026-11-08-aggressive-export-read.md).


0039의 API 완료 페이지 모드는 같은 RR의 삭제 epoch3행으로 불변 plan/세대/head 삭제 유무를 대조한다. 최초 전체 검산과 실제 사용 파일 hash/count는 유지한다. DELETE/TRUNCATE와 epoch 변경은 원자적이며 일반 수집 INSERT/UPDATE는 epoch를 쓰지 않는다. plan/세대 삭제는503·폐기, head 삭제는 재구성/stale, PG proof 미설치는503이다. 새로운 FK·원본 삭제·자동 backfill은 없다. worker 대기는 승인 조회 전이며60초는 실제 miss 읽기 시작부터 센다. 기존 캐시 hit나 이미 읽은 페이지의 시점은 다시 시작하지 않는다.
