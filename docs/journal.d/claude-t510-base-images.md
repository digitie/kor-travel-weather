## 2026-12-21 (Codex) — 공용 버전과 정책 검사 동기화

- UI·토큰·토스트 1.7.0과 Python 1.9.0의 제작 커밋은 `bb84a156bec1303ebc87a3ed6e4f478e58dcb6bb`이다. Common 카탈로그와 CI 검사 기준은 `6bb9d09412436f67277fe1faaaff0caf5b673f43`에 고정한다.
- UI 제작본을 바이트 단위로 대조했다. 독립 리뷰, 소비자 CI와 운영 교체 결과는 별도로 기록한다.

## 2026-12-20 — Common 관리 화면 통합 후보

- Common #272의 서비스별 메뉴 색상과 대비 규칙을 공용 셸에서 받는다. 지도 마커와 범례의 의미 색은 유지한다.
- 바탕지도 다섯 종류의 선택기를 관리자 지도에 연결한다. 타일 장애 감지와 복구는 SDK와 공용 UI가 담당한다.
- 다음: 후보 빌드와 최종 배포 산출물의 해시 대조, 독립 리뷰, 브라우저 검증, 운영 전환과 재검사를 진행한다.

## 2026-12-18 — [향후] 컨테이너 베이스 이미지 common T-510 권장안 통일 계획

- common 컨테이너 베이스 이미지 권장안(T-510, 강제 아님)에 맞춘 이미지 통일·최적화를 `docs/tasks.md`에 `W-BASE-IMAGE-UNIFY-20261218`로 기록했다. Dockerfile은 바꾸지 않았다.
- 다음: python digest·uv digest·web trixie-slim + BUILDPLATFORM `next build`·gateway digest를 한 PR에서 옮기고 두 arch 빌드로 확인한다.
