## 2026-12-17 — 공용 설정 구역·관리자 메뉴·역할 채택

- 관리 웹에 시스템 › 설정(`/settings`)을 새로 두고 공용 `@kor-travel/ui/settings`로 구성했다. 제공처 API 키는 `SecretSettingsForm`(관리자이고 `writable`일 때만 쓰기, 아니면 읽기 전용 안내), 키 출처 표(출처·환경 변수·저장 시각·저장자, 관리 화면에서 저장한 키만 확인 후 삭제), 로그인 기록은 관리자에게만 `AuthEventTable`로 보인다. 예전 `/settings/providers`는 `/settings`로 영구 이동하고 데이터셋 화면의 키 링크는 `#provider-key-<키>`로 바꿨다. 예전 화면의 fingerprint 앞자리는 설정 API에 없어 표시하지 않는다.
- rail을 공용 `railTone="brand"`로 바꾸고 브랜드 링크·로그아웃의 앱 토큰 덮어쓰기를 지웠다. rail 하단에 `/v1/admin/me` 기반 `AdminIdentity`(가장 높은 역할 하나)를 두고 그 아래에 로그아웃을 둔다.
- 주 메뉴를 공용 `buildAdminMenu`로 만든다: 홈 → 날씨 → 수집 파이프라인 → 모니터링 → 앱 확장 칸 → 시스템(설정·API 점검). `설정·도구`·`API 키 설정` 라벨은 없어졌다.
- API 역할 가드(`kortravelweather_api.roles`)의 해석·계층을 공용 `kortravelcommon.admin_roles`로 바꿨다. header·env 이름, 128자 상한, 개발 환경 fallback과 응답은 같다. 프런트 `lib/admin-roles.ts`는 공용 `ADMIN_BASELINE_ROLES`를 쓴다.
- `kortravelweather.secret_settings`의 hint(`***` + 저장한 끝 4자, 8자 이상)는 공용 `secret_hint`(12자 이상, 끝 4자만)와 달라 그대로 두고, 설정 응답 DTO 필드가 공용 `SecretStatus`·`AuthEventRecord`와 같은지 시험으로 고정했다. DTO·OpenAPI는 바뀌지 않았다.
- 임시: 공용 UI·tokens·toast 1.5.0은 #248 브랜치(`03be919`)에서 만든 로컬 tgz, Python은 같은 커밋 git 고정이다. `common-artifacts.json` 상태는 `LOCAL_PREVIEW_NOT_RELEASED`다.
- 다음: 공용 UI 1.5.0·Python 1.7.0 배포 뒤 공식 tgz·lock integrity·`common-artifacts.json`·`COMMON-RELEASE.md`·Python 고정(루트·Dagster pyproject, uv.lock, `tests/test_common_health_adoption.py`)과 CI common-ref를 바꾼다.
