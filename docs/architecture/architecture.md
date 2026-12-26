# Weather source architecture

`kor-travel-weather`는 장소·축제·가격을 소유하지 않는 독립 provider data source다.
`WeatherLocation`은 KMA grid anchor catalog이고 `WeatherValue`는 append-only normalized fact다.

```text
python-kma-api ──(raw response)──> Dagster stage
                                      │ complete manifest
                                      ▼
                              SQLAlchemy repository
                         source_records + weather_values
                                      │
                     FastAPI public/admin REST + OpenAPI
                                      │
                         Next.js operator console
```

API와 Dagster는 같은 DB를 사용하지만 provider I/O와 HTTP를 서로 호출하지 않는다.
외부 consumer(PinVi, kor-travel-map)는 REST contract만 사용한다. 운영 schema는
Alembic이 소유하고 `create_all`은 개발 fixture에서만 사용한다.

## Package boundaries

- `src/kortravelweather`: domain DTO, validation, repository, provider adapters
- `packages/kor-travel-weather-api`: FastAPI app, public/admin routers, OpenAPI
- `packages/kor-travel-weather-dagster`: KMA resources, stage/publish asset, schedule
- `packages/kor-travel-weather-admin/frontend`: server-side API proxy와 operator UI

## 지도 행정 경계

관리자 BFF의 `/api/region-boundary`는 세션과 viewer 권한을 확인한 뒤 선택 좌표와
단계에 맞는 실제 Polygon/MultiPolygon 하나를 돌려준다. 웹 서버의 비공개 설정
`WEATHER_GEO_INTERNAL_URL`·`WEATHER_GEO_API_KEY`가 모두 있으면 Geo의 `/v2/reverse`로
법정 코드를 찾고 Weather API로 해당 코드의 VWorld 경계를 조회한다. 이 경계가 없으면
기존 Geo `/v2/search` 결과에서 같은 코드를 찾는다. Weather는 Geo DB에 직접 접근하지 않는다.

Geo 설정이 하나라도 없으면 BFF는 관리자 토큰과 세션 역할을 붙여 Weather API의
`/v1/admin/region-boundary`에 좌표를 보낸다. API는 법정 코드 하나 또는 위도(32, 39)와
경도(123, 132) 한 쌍만 받는다. 좌표는 VWorld 지번 역조회 결과가 하나일 때만
`level4LC` 10자리에서 시도·시군구·읍면동·리 코드(2·5·8·10자리)를 얻는다.
끝 두 자리가 00이면 리 경계를 요청하지 않는다. SDK Data API 인증 실패 때만 OGC로
재시도하며 요청 단계와 코드가 모두 일치하는 단일 결과만 사용한다.

일반 날씨 프록시는 경계 API로 가는 요청과 자동 리디렉션을 차단한다. 전용 BFF는
두 조회 경로 모두 SDK 단계와 요청 단계를 대조하고, Geo가 제공한 코드가 있으면 그 값도
대조한다. 좌표의 선택적 고도는 유한한 수만 허용하고, 화면에는 경도·위도 쌍으로
재구성한 도형만 보낸다. 원본의 추가 속성과 bbox는 복사하지 않는다.

SDK 호출별 제한은 3초, 전체 제한은 7초다. BFF는 8초, 동시 4건, 응답당 4MiB,
좌표 10만 점으로 제한하고 검증된 경계만 경로별로 메모리에 보관한다(128개/16MiB/6시간).
브라우저 응답은 `no-store, private`이며 서버 키와 토큰은 브라우저나 URL에 넣지 않는다.
경계를 확인할 수 없어도 기존 날씨 조회는 유지한다. 이때 화면에 보이는 요청 번호는 geo가 만든 것일 수 있다. weather 로그에 없으면 geo 로그에서 찾는다. [검증 범위](../reports/2026-11-13-selected-region-boundary.md).
