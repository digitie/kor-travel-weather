## 2026-12-17 — 공용 설정 구역·관리자 메뉴·역할 채택

- 관리 웹에 시스템 › 설정(`/settings`)을 새로 두고 공용 `@kor-travel/ui/settings`로 구성했다. 제공처 API 키는 `SecretSettingsForm`(관리자이고 `writable`일 때만 쓰기, 아니면 읽기 전용 안내), 키 출처 표(출처·환경 변수·저장 시각·저장자, 관리 화면에서 저장한 키만 확인 후 삭제), 로그인 기록은 관리자에게만 `AuthEventTable`로 보인다. 예전 `/settings/providers`는 `/settings`로 영구 이동하고 데이터셋 화면의 키 링크는 `#provider-key-<키>`로 바꿨다. 예전 화면의 fingerprint 앞자리는 설정 API에 없어 표시하지 않는다.
- rail을 공용 `railTone="brand"`로 바꾸고 브랜드 링크·로그아웃의 앱 토큰 덮어쓰기를 지웠다. rail 하단에 `/v1/admin/me` 기반 `AdminIdentity`(가장 높은 역할 하나)를 두고 그 아래에 로그아웃을 둔다.
- 주 메뉴를 공용 `buildAdminMenu`로 만든다: 홈 → 날씨 → 수집 파이프라인 → 모니터링 → 앱 확장 칸 → 시스템(설정·API 점검). `설정·도구`·`API 키 설정` 라벨은 없어졌다.
- API 역할 가드(`kortravelweather_api.roles`)의 해석·계층을 공용 `kortravelcommon.admin_roles`로 바꿨다. header·env 이름, 128자 상한, 개발 환경 fallback과 응답은 같다. 프런트 `lib/admin-roles.ts`는 공용 `ADMIN_BASELINE_ROLES`를 쓴다.
- `kortravelweather.secret_settings`의 hint(`***` + 저장한 끝 4자, 8자 이상)는 공용 `secret_hint`(12자 이상, 끝 4자만)와 달라 그대로 두고, 설정 응답 DTO 필드가 공용 `SecretStatus`·`AuthEventRecord`와 같은지 시험으로 고정했다. DTO·OpenAPI는 바뀌지 않았다.
- 공용 UI·tokens·toast 1.5.0(제작 `ddee232`, 카탈로그 `36d305b`)과 Python 1.7.0(`py-v1.7.0` 커밋 `ddee232` SHA 핀, 백엔드 정책이 40자리 SHA만 인정)으로 올렸다. 프런트 guard·백엔드 정책 checkout ref도 `36d305b`로 맞췄다.
- Python 1.7.0은 운영 동작 원장에 운영자 확정 열·제약·대상 이력 색인을 요구한다(Common `store_patch_sql`). 새 revision `0064_ops_operator_resolve`에 patch를 얼리고 현재 DDL(`ops_console_sql.py`)과 OpenAPI(공용 ops 모델의 매개변수 명세 등, 추가만)를 다시 만들었다. 올림·내림·재올림 시험을 더했다.
- 검증: Node 26.13.1·npm 12.0.1 `npm ci --engine-strict`로 check:dependencies·lint·type-check·vitest 52파일·build, Playwright fixture e2e 전체와 지도 타일 e2e를 통과했다. react-doctor는 손대지 않은 `scripts/run-browser-fixtures.mjs`의 경고 한 건이 Windows 로컬에서만 나온다(main CI는 통과). Python은 임시 Postgres 18·Valkey에서 ruff와 전체 pytest를 돌렸다.
- 다음: 배포 때 이미지 교체 전에 `alembic upgrade head`(0064)를 실행한다.
