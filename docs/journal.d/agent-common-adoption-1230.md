## 2026-12-30 — 기상특보 발표 시각과 지도 마커 표시

- 지도 특보의 발표 시각에서 고정 글자 크기를 빼고, 마커 표시 여부를 공용 함수로 판정한다. 관리 화면의 표와 입력 칸은 공용 부품을 쓴다.
- 수집 결과 중 `deferred`와 `partial`만 기존 공용 태그 함수에 넘기는지 시험을 추가했다. CI 변경 경로 판정은 공용 도구로 옮겼다.
- [Common #371](https://github.com/digitie/kor-travel-common/pull/371)과 [#372](https://github.com/digitie/kor-travel-common/pull/372)를 통합한 Python 1.19.0과 UI·tokens·toast 1.18.0을 채택했다. 제작 커밋은 `87faca4454f0f3561c6d56c869acbaf27477e60c`이고 중앙 정책과 카탈로그는 [Common #376](https://github.com/digitie/kor-travel-common/pull/376)의 `27b878aba72911037e67d093e4f17a7f1b2ff7be`에 고정했다.
- WSL Ubuntu 26.04에서 `python3 -B ../common/tools/fragments.py --root . check`로 문서 조각을 검사했다(종료 코드 0).
- Ubuntu 26.04 WSL2 ext4에서 프론트엔드 단위 시험 668건과 의존성·타입·lint 검사를 통과했다. 관리 화면 브라우저 시험 55건이 통과했다. 수집 결과·설치본·복구 검증 48건이 통과했다. 첫 가상환경에 없던 VCS 메타데이터는 실제 제작 SHA로 패키지를 설치해 확인했다. 복구 시험은 Weather가 지정한 SQLAlchemy 2.1.10 환경에서 확인했다. 격리한 webpack 빌드에서 동적 import 해석이 실패해 공식 기본 Turbopack 빌드를 다시 실행해 성공했다.
- Common 1.19.0 wheel로 격리 DB에서 Weather Dagster 전체 560건이 통과했다. 이전 시험 ID와 순서가 일치했다.
