## 2026-12-17 — 관리자 설정 화면 백엔드(provider 키·로그인 기록)

- `GET`/`PATCH /v1/admin/settings`로 provider 키 상태(공용 `SecretStatus` 모양)와 저장·교체·삭제를 제공한다. 빈 값은 유지, `null`은 DB 값 삭제다. 값은 기존 Fernet 암호화 표에 두고 평문 키-값 표는 만들지 않았다.
- 실효값은 DB override → 환경변수다. 수집 provider는 원래 실행 시점에 이 순서로 읽었고, 주소 갱신(VWorld·카카오)도 같은 순서로 바꿨다.
- 설정 변경은 `weather_admin_audit_events`에 값 대신 `"***"`로 남긴다. 기존 `provider-credentials` PUT·DELETE도 같은 감사 기록과 `updated_by`를 남긴다.
- `GET`/`POST /v1/admin/auth-events`와 `weather_admin_auth_events`(0063)를 추가했다. 관리 웹 로그인·로그아웃 route가 서버에서 성공·실패, 사용자 이름, 원인, 신뢰 client IP를 남긴다. 기록 실패는 로그만 남기고 로그인을 막지 않는다. 브라우저 proxy는 이 경로의 쓰기를 막는다.
- 검증: ruff, 새 API·실효값 시험, 마이그레이션 시험과 0062↔0063 왕복, 바뀐 프런트엔드 파일의 vitest·tsc·eslint. 전체 시험은 CI에 맡겼다.
- 다음: 공용 `@kor-travel/ui/settings`와 `kortravelcommon.settings`가 배포되면 화면을 붙이고 import를 공용 계약으로 바꾼다. 역할(viewer·operator·admin) 가드는 후속 PR에서 다룬다.
