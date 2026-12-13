## 2026-12-13 — 작은 화면의 운영 자원 표기와 후속 검증

- [Common #152](https://github.com/digitie/kor-travel-common/pull/152)와 [#154](https://github.com/digitie/kor-travel-common/pull/154)의 단위 표기와 장애 안내 줄바꿈을 반영하고 관리자 문서와 본문 양쪽에 가로 넘침 방지를 적용했다.
- Weather 조회·내보내기·캐시와 관측 모듈을 수정해 mypy가 import한 코드의 오류 45건을 해결했다. 18개 모듈의 mypy와 전체 Ruff를 통과했다.
- [Python dev14](https://github.com/digitie/kor-travel-common/releases/tag/py-v0.1.0.dev14)와 소스가 동일하다. 스키마 변경은 없다.
- 다음: 배포 뒤 관리 화면에서 데이터 원천과 320px 가로 넘침을 확인한다.
