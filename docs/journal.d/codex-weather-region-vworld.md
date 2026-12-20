## 2026-12-21 — Geo 연결이 없는 날씨 지도의 선택 지역

- Geo 설정이 없을 때 viewer 권한으로 Weather API에 좌표를 보내 VWorld 지번 법정 코드와 일치하는 경계만 표시한다. 기존 Geo 경로와 화면 응답 형식은 유지한다.
- WSL에서 SDK 대역을 쓴 API 시험 33건과 프론트엔드 시험 597건, Ruff·의존성·ESLint·React Doctor·TypeScript 검사를 통과했다. 로컬 PostgreSQL이 없어 DB 초기화와 공통 DB fixture를 제외했다.
- OpenAPI 생성 결과를 검산하고 Pinvi M05 사본과 바이트 일치를 확인했다. 실제 VWorld 호출과 운영 화면은 확인하지 않았다.
- 다음: 독립 리뷰 후 승인된 환경에서 PC와 모바일의 경계 응답 및 실제 리가 없는 위치의 표시를 확인한다.
