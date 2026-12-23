# Weather 관리 UI 비밀번호 교체

`WEATHER_UI_PASSWORD_DB`를 생략하면 기존 로그인 설정을 사용하고 교체는 503으로 닫힌다. 준비 상태 조회는 200과 `state: "unconfigured"`로 답한다.
빈 값도 설정으로 간주한다. 활성화한 뒤에는 파일 누락, 권한 오류, 계정 불일치 시 로그인을 거부한다.
저장소를 읽을 수는 있지만 쓸 수 없으면 조회는 200과 `version`, `state: "read_only"`로 답하고 교체는 503으로 닫힌다. 로그인은 계속 된다.
교체를 켠 앱은 조회 응답에 `version`이 있고 `state`가 없어야 정상이다. 상태 코드 200만으로 판정하지 않는다.

## 최초 준비

- 기존 `WEATHER_UI_PASSWORD_HASH`에 `pbkdf2_sha256$반복수$salt$hash` 해시를 사용한다. salt와 32바이트 해시의 인코딩은 패딩 없는 Base64URL이다.
- `WEATHER_UI_SESSION_SECRET`에는 독립적인 무작위 비밀을 유지한다. 계정은 `WEATHER_UI_USER`의 앞뒤 공백을 제거한 값이며 기본값은 admin이다.
- `KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES`에서 admin 역할이 있는 세션만 교체할 수 있다. 프록시가 외부 Host와 전달 헤더를 검증하고 덮어써야 한다. POST에는 허용된 Origin이 필수다.

기존 평문 설정 `WEATHER_UI_PASSWORD`만으로는 저장소를 초기 사용하지 못한다.
활성화 전에 동일 비밀번호를 비밀 관리 도구에서 PBKDF2 해시로 변환해 `WEATHER_UI_PASSWORD_HASH`에 넣고 기존 로그인으로 검증한다.
반복 상한은 2,000,000회다. 평문 대체 설정은 제거한다.
운영에서는 기존 Weather API 세션 폐기·로그인 제한 저장소도 필요하다. 비밀번호 요청은 세션 폐기 캐시를 우회한다.

단일 호스트의 전용 영속 디렉터리 `/var/lib/kor-travel/weather-ui/auth`를 컨테이너의 같은 경로에 읽기·쓰기로 연결한다.
UI 실행 사용자 node 소유, 모드 0700으로 준비한다. SQLite 저널도 함께 쓸 수 있도록 디렉터리 전체를 연결한다.
다른 서비스와 공유하거나 네트워크 파일시스템에 두지 않는다.

서버 시작 전에 동일 마운트와 계정 설정을 사용해 한 번만 실행한다.
Node 26과 해당 릴리스의 전체 UI 의존성이 있는 /app에서 node 사용자로 실행한다.

```sh
cd /app
umask 077
node --input-type=module <<'NODE'
import { initializePasswordStore } from "@kor-travel/ui/admin-password-rotation";
const actor = process.env.WEATHER_UI_USER?.trim() || "admin";
initializePasswordStore("/var/lib/kor-travel/weather-ui/auth/password.sqlite", actor);
NODE
```

기존 파일은 덮어쓰지 않는다. 파일 소유자와 모드 0600을 확인하고 UI 서버에 다음 값을 설정한다.

```dotenv
WEATHER_UI_PASSWORD_DB=/var/lib/kor-travel/weather-ui/auth/password.sqlite
```

## 검증과 복구

로그인 후 `GET /api/auth/password`의 버전 0을 확인한다. 같은 경로에 JSON으로
`current_password`, `new_password`, `expected_version`을 POST한다.
10분 동안 처리 중이거나 거부된 시도 5건부터 429가 적용된다. 로그인 제한은 별도다.
기존 세션은 유지된다. 버전 1과 새 로그인 성공, 이전 비밀번호 거부를 확인한 다음 초기 해시를 환경에서 제거한다.
재시작 후에도 같은 계정, 마운트, DB 경로와 새 로그인을 확인한다.

DB에는 해시와 감사 기록이 있다. 중지 상태에서 안전하게 백업하고 장애 시 같은 경로와 권한으로 복원한다.
이전 백업은 당시 비밀번호를 다시 활성화할 수 있다. 초기화 재실행이나 경로 해제로 복구하지 않는다.
