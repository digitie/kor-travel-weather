# Weather 관리 UI 계정과 비밀번호

`WEATHER_UI_PASSWORD_DB`를 생략하면 기존 로그인 설정을 사용하고 교체는 503으로 닫힌다. 준비 상태 조회는 200과 `state: "unconfigured"`로 답한다.
빈 값도 설정으로 간주한다. 활성화한 뒤에는 파일 누락, 권한 오류, 계정 불일치 시 로그인을 거부한다.
저장소를 읽을 수는 있지만 쓸 수 없으면 조회는 200과 `version`, `state: "read_only"`로 답하고 교체는 503으로 닫힌다. 로그인은 계속 된다.
교체를 켠 앱은 조회 응답에 `version`이 있고 `state`가 없어야 정상이다. 상태 코드 200만으로 판정하지 않는다.

## 최초 준비

- 기존 `WEATHER_UI_PASSWORD_HASH`에 `pbkdf2_sha256$반복수$salt$hash` 해시를 사용한다. salt와 32바이트 해시의 인코딩은 패딩 없는 Base64URL이다.
- `WEATHER_UI_SESSION_SECRET`에는 독립적인 무작위 비밀을 유지한다. 계정은 `WEATHER_UI_USER`의 앞뒤 공백을 제거한 값이며 기본값은 admin이다.
- 누구나 자기 비밀번호를 바꾼다. 다른 계정의 비밀번호는 관리자가 임시 비밀번호로 초기화한다. 프록시가 외부 Host와 전달 헤더를 검증하고 덮어써야 한다. POST에는 허용된 Origin이 필수다.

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

## 계정

계정은 같은 비밀번호 저장소에 여럿 둔다(설계: common ADR-028). 첫 계정은 `WEATHER_UI_USER`이고 관리자다. 저장소를 처음 열 때
계정 표가 생기며, 첫 계정의 비밀번호와 남아 있던 로그인은 그대로다. 저장소를 켜지 않으면 첫 계정 하나로만 로그인한다.

- `시스템 › 비밀번호·키`(`/settings/credentials`)에서 관리자가 계정을 더하고 권한을 바꾸고 멈춘다. 바꿀 때마다 자기 비밀번호를
  다시 묻는다. 새 계정에는 3일 동안 쓸 수 있는 임시 비밀번호를 한 번만 보여 주고, 그 계정은 `/password`에서 새 비밀번호를
  정해야 다른 화면을 연다.
- 권한은 둘이다. 관리자는 모든 것을 한다. 운영자는 조회, 위치 추가와 수정, 수집과 작업 실행을 하고 계정, 설정, 키, 수집 간격,
  실행 강제 종료, 로그인과 작업 기록은 다루지 못한다. API가 요청마다 막는다([표](architecture/weather-api.md#관리자-역할)).
- 운영 화면의 동작 기록은 관리자가 모두 보고 운영자는 자기 것만 본다. 함께 보는 상태 둘은 예외다. 수집 간격을 바꾼 계정과 사유,
  장애를 확인한 계정과 메모는 운영자에게도 보인다. 지금 상태가 왜 그런지 알아야 하기 때문이다.
- 권한 변경과 사용 중지는 다음 요청부터 적용된다. 이미 열린 실시간 연결(WebSocket)은 다시 인증할 때까지 최대 15분 이어지고,
  관리자였던 계정은 그동안 다른 계정의 동작도 받는다.
- 계정을 지우지는 않는다. 멈추면 기록은 남는다.

이전 버전으로 되돌리면 첫 계정만 로그인된다. 더한 계정은 저장소에 남아 있다가 새 버전에서 다시 쓸 수 있다.

배포한 뒤 관리자로 `GET /api/auth/accounts`를 읽어 `state`가 `ready`인지 본다. `unconfigured`는 저장소 경로가 빠진 것이고
`read_only`는 쓰지 못하는 것이다. 둘 다 배포 실패로 본다.

동작 기록은 시작한 계정만 다시 확인할 수 있다. 계정이 하나이던 때의 기록은 `weather-admin`이라는 이름이라, 결과를 확인하지 못한
동작이 남아 있으면 이 버전을 배포하기 전에 확인을 끝낸다.

## 검증과 복구

로그인 후 `GET /api/auth/password`의 버전 0을 확인한다. 같은 경로에 JSON으로
`current_password`, `new_password`, `expected_version`을 POST한다.
10분 동안 처리 중이거나 거부된 시도 5건부터 429가 적용된다. 로그인 제한은 별도다.
바꾼 기기에는 새 세션을 주고 그 계정의 다른 세션은 끝난다. 버전 1과 새 로그인 성공, 이전 비밀번호 거부를 확인한 다음 초기 해시를 환경에서 제거한다.
재시작 후에도 같은 계정, 마운트, DB 경로와 새 로그인을 확인한다.

DB에는 해시와 감사 기록이 있다. 중지 상태에서 안전하게 백업하고 장애 시 같은 경로와 권한으로 복원한다.
이전 백업은 당시 비밀번호를 다시 활성화할 수 있다. 초기화 재실행이나 경로 해제로 복구하지 않는다.
