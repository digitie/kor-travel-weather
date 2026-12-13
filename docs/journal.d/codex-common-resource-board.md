## 2026-12-13 — 공용 자원 화면과 수집 원천 연결

- [Common #148](https://github.com/digitie/kor-travel-common/pull/148)의 Python dev14 소스와 #150의 UI 0.2.15·Tokens 0.1.16을 고정했다.
- [운영 설정](integration-map.md)에 관리자 자원 화면 `/admin/ops/resources`, 게이트웨이 주입 위치, 공유 네트워크와 디스크·PSI 범위를 기록했다.
- 로컬에서 패키지 무결성, 의존성 검사, API 접근 제한과 부분 장애, 관리자 화면 회귀 시험을 확인했다.
- Valkey 원문 URL에 비밀번호가 남아 있어도 명시적으로 지정한 비밀번호가 상세 저장소와 자원 조회 양쪽에서 우선하도록 맞췄다.
- 다음: 배포 시 실제 API 환경의 `KT_OPS_PROMETHEUS_URL` 설정 여부와 원천별 상태를 확인한다.
