## 2026-12-17 — Common Python 1.6.0·프런트 1.4.0 전환

- Python `kor-travel-common`을 1.3.0(`52fab28`)에서 1.6.0(`51a7a81`)으로 올렸다. 루트·Dagster pyproject, uv.lock, 공용 health 채택 시험의 고정값을 함께 바꿨다.
- 프런트 consumer guard·`common-ref`와 백엔드 정책 checkout을 `51a7a81`로 맞췄다. 백엔드 정책 원장의 ref는 `04c7ea3`이고 패키지 트리가 같아 통과한다.
- UI·tokens·toast를 1.3.1에서 1.4.0으로 올렸다. tgz는 Common 카탈로그의 SHA-256·SRI와 대조했고 Transport main과 같은 바이트다.
- package.json·lock이 참조하지 않는 옛 0.x·1.3.1 공용 tgz 23개를 지웠다. 지도·lightningcss·radix 보정본과 원장에 있는 vworld-map-rn은 유지한다.
- 다음: 공용 1.6.0 ops 모듈로 수집 실패·신선도 경보를 옮긴다.
