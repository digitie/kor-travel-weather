## 2026-12-22 — Dependabot 정기 버전 PR 끄기

- 소유자 결정으로 모든 저장소에서 정기 버전 PR을 끄고 보안 수정 PR만 받는다. `.github/dependabot.yml`의 모든 항목을 `open-pull-requests-limit: 0`으로 바꿨다.
- 새 버전은 common 기준을 올린 뒤 앱마다 PR 하나로 묶어 맞춘다.
