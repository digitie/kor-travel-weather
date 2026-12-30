## 2026-12-30 — 운영 동작 기록의 관리자 구분

- 관리자 요청과 실시간 채널에서 인증한 계정과 동작 기록을 대조한다. API와 Dagster가 같은 Common 소스를 사용한다.
- [Common #382](https://github.com/digitie/kor-travel-common/pull/382)의 Python 1.19.1 제작 커밋 `dc906a64f1c22832e2639c882a563a2e117faf6c`과 UI·tokens·toast 1.18.1 중 이 앱이 사용하는 패키지를 반영한다. 정책 기준은 [Common #383](https://github.com/digitie/kor-travel-common/pull/383)의 병합본 `7835473e45c9df50eedd7a1fabc6caa1a7c7735d`이다.
- CI는 PR에서 의존성 캐시를 읽고 main 푸시에서만 새 항목을 저장한다.
- scripts/dagster-release.sh에서 대상 위치와 코드 서버를 고정하고 공용 도구로 수집 상태를 확인·정지·복구한다.
- 백엔드 시험 목록을 만들지 못하거나 결과가 비면 즉시 실패해 전체 시험이 조각마다 중복 실행되지 않게 한다.
- 화면 하단의 안전 영역을 이용하는 경로에만 viewport 설정과 브라우저 회귀 시험을 추가했다.
- 외부 예보의 시각 설명을 실제 주기에 맞추고 정규 실행과의 간격을 검증한다.
