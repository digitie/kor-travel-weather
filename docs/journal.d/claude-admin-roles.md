## 2026-12-17 — 관리자 역할(viewer·operator·admin) 가드

- 관리 웹 서버가 `KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES`(기본 `admin`)를 `x-kor-travel-weather-roles` header로 넘기고, API가 조회 viewer·운영 operator·설정과 키·강제 종료 admin으로 가른다. production에서 header가 없거나 틀리면 403이다.
- ops scope를 역할로 좁혀 `capabilities.actions`와 동작 실행이 함께 바뀐다. 등급 3(`run.force_terminate`)만 admin이다.
- 로그인 경계 내부 경로(세션 폐기·rate-limit·로그인 기록 쓰기)는 token만 요구하고 브라우저 proxy에서 막았다. 주소 수동 갱신 실행은 관리 웹 route가 operator를 확인한다.
- `GET /v1/admin/me`로 actor와 역할을 공용 AdminIdentity footer에 제공한다. 역할 계약은 kor-travel-common 배포 후 import를 바꾼다.
- 검증: 역할 행렬 시험, ops 권한 시험, 바뀐 프런트엔드 파일의 vitest·tsc·eslint. 전체 시험은 CI에 맡겼다.
- 다음: 운영 환경의 `KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES` 값을 확인하고, `curl`로 관리 API를 쓰는 운영 절차에 역할 header를 더한다.
