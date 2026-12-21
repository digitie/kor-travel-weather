# Weather 작업 시작점

[작업 원칙](AGENTS.md)과 [기상 데이터 연동 범위](docs/integration-map.md)를 먼저 확인한다.

| 작업 | 시작 위치 | 확인할 동작 |
|---|---|---|
| 관측·예보 적재 | [수집 정의](packages/kor-travel-weather-dagster/src/kortravelweather_dagster/definitions.py) | 발표 시각과 유효 시각을 구분하고 재수집 시 중복을 막는다. |
| API | [앱 조립](packages/kor-travel-weather-api/src/kortravelweather_api/app.py) | 권한, 좌표 범위, 시간대와 응답 계약을 확인한다. |
| 관리자 | [관리자 화면](packages/kor-travel-weather-admin/frontend/app/layout.tsx) | 검색·지도·로그와 모바일 조작을 확인한다. |
| 운영 인계 | [문서 지도](docs/README.md) | 실행 이력과 남은 검증을 구분해 기록한다. |
