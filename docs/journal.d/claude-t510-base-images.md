## 2026-12-18 — [향후] 컨테이너 베이스 이미지 common T-510 권장안 통일 계획

- common 컨테이너 베이스 이미지 권장안(T-510, 강제 아님)에 맞춘 이미지 통일·최적화를 `docs/tasks.md`에 `W-BASE-IMAGE-UNIFY-20261218`로 기록했다. Dockerfile은 바꾸지 않았다.
- 다음: python digest·uv digest·web trixie-slim + BUILDPLATFORM `next build`·gateway digest를 한 PR에서 옮기고 두 arch 빌드로 확인한다.
