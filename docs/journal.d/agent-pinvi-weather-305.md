## 2026-12-21 — feat: Pinvi 기본 화면용 Weather 직접 조회 계약과 묶음 처리

- 서비스 읽기 인증 아래 좌표 1~50개를 입력 순서대로 해석하고 사각형 안의 관측 마커를 제공한다. 기존 단건과 위치 ID 묶음의 특보·예보·요약 계약을 유지한다.
- PostgreSQL 좌표별 순위와 Valkey 검색 묶음으로 중복 조회를 줄였다. [직접 조회 계약](architecture/weather-api.md)에 빈 결과와 장애, 위치별 조립 절차를 기록했다.
- PostgreSQL 회귀시험 60건과 Ruff, OpenAPI 및 생성 타입 검사를 통과했다. Valkey 실서버 전용 19건은 로컬에서 건너뛰었고 합성 파이프라인을 확인했다.
- ww334rev0 P2 수정. 일반 GEO 유실 시 빈 위치로 캐시되던 회귀를 재현하고 DB 복구와 동시 장애 503을 확인했다. 같은 digest도 누락 시 다시 게시한다. PostgreSQL 61건 통과, 실서버 전용 20건 미실행. Ruff·OpenAPI 통과.
- Common의 GeoPoint로 단건과 묶음 좌표의 축을 구분하고 마커 범위를 검사한다. Weather 경계와 위치 ID, 중복 순서를 PostgreSQL에서 확인했다. 관련 42건 통과, 실제 Valkey 전용 8건 제외. 공용 패키지 고정은 별도 진행한다.
- Common 날씨 마커와 카테고리를 연결하고 기존 위치 ID의 상세 조회와 지도 ID를 대조했다. 전체 OpenAPI 재생성, TypeScript 검사 및 PostgreSQL 62건 통과, 전용 Valkey 20건 미실행.
- 다음: CI의 Valkey 실서버 시험과 Pinvi 소비자의 빈 관측·특보·부분 장애 처리를 확인한다.

- Common Python 1.10.0 제작본 `dae61aeb`과 소비자 정책을 고정했다. 프런트 패키지는 1.7.3을 유지한다.
