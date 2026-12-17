## 2026-12-17 — Common Python 1.6.0·프런트 1.4.0 전환

- Python `kor-travel-common`을 1.3.0(`52fab28`)에서 1.6.0(`51a7a81`)으로 올렸다. 루트·Dagster pyproject, uv.lock, 공용 health 채택 시험의 고정값을 함께 바꿨다.
- 프런트 consumer guard·`common-ref`와 백엔드 정책 checkout을 `51a7a81`로 맞췄다. 백엔드 정책 원장의 ref는 `04c7ea3`이고 패키지 트리가 같아 통과한다.
- UI·tokens·toast를 1.3.1에서 1.4.0으로 올렸다. tgz는 Common 카탈로그의 SHA-256·SRI와 대조했고 Transport main과 같은 바이트다.
- package.json·lock이 참조하지 않는 옛 0.x·1.3.1 공용 tgz 23개를 지웠다. 지도·lightningcss·radix 보정본과 원장에 있는 vworld-map-rn은 유지한다.
- 조사: `sync_failure`·`sync_freshness`는 공용 `ops.signature`·`stall`·`alert_delivery`로 옮기지 않는다. 공용 모듈은 Dagster run 단위 실패 원장(`v1:` 해시 서명·Telegram 전달)이고 Weather는 이미 `ops_failures`·`ops_bridge`에서 그것을 쓴다. 두 파일은 provider/dataset 단위 Prometheus 상태(`ktw_sync_failing`의 사람이 읽는 `cause`, 경보 규칙의 `.*SchemaDriftError.*` 정규식, 정규 schedule별 정지 임계)라 해시 서명으로 바꾸면 경보 계약이 깨진다.
- 조사: `components/ui/badge-variants.ts`는 이미 공용 `Badge`에 덧입히는 recipe다. 공용 `badgeVariants`에는 success·warning·info·neutral 변형이 없고 높이·모서리·글자 크기가 달라 그대로 바꾸면 화면이 바뀐다. 공용에 상태 변형을 먼저 올려야 한다.
- 다음: 공용 UI에 상태 배지 변형이 생기면 Transport와 함께 `badge-variants.ts`를 지운다.
