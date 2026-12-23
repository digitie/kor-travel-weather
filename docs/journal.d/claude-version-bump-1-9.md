## 2026-12-23 — 공용 1.9.0과 의존성 기준 적용, PR 검사를 gate 하나로 모음

- Common UI·tokens·toast 1.9.0과 Python 1.11.0, Dagster 1.13.35, Node 26.15.1, npm 12.2.3, uv 0.14.0, TypeScript 6으로 올렸다.
  나머지 의존성도 공용 기준과 같은 버전이다. Dagster가 새 버전이므로 odroid의 공용 host를 먼저 올린 뒤 병합한다.
- 최상위 화면에 `BackDismissRoot`를 두었다. 비밀번호 변경을 켜지 않은 상태의 조회는 503이 아니라 200과
  `state: "unconfigured"`다.
- 짧은 정책 검사 workflow 여섯 개와 job 두 개를 `policy` 하나로 합쳤다. 설정은 `kor-travel-common.policy.toml`이다.
- 화면 job을 돌릴지는 `changes` job이 `scripts/ci_scope.py`로 정한다. `gate`가 모든 job의 결과를 모은다. push로 도는 CI는
  main만 둔다.
- cryptography 51의 `Fernet`은 표준 base64 키를 거절한다. 제품은 `SecretCipher`가 키를 url-safe로 바꿔 넘기므로 그대로 읽는다.
  옛 코드를 흉내 내는 시험 도우미만 고쳤다.
- 배포 전 공용 Dagster 버전 확인과 되돌리는 순서를 `docs/runbooks/docker-app.md`에 적었다. `.gitattributes`가 바뀌어도 화면 job을 돌린다.
- 다음: odroid 공용 Dagster가 1.13.35가 된 뒤 병합한다. 필수 검사에 `gate`를 넣는 일은 유지자가 한다.
