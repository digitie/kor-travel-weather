## 2026-12-23 — ruff와 mypy의 Python 기준을 3.12로

- CI와 운영 이미지, `requires-python`은 이미 3.12인데 ruff와 mypy의 기준만 3.11로 남아 있어 맞췄다.
- ruff의 3.12 규칙이 요구한 제네릭 문법 다섯 곳을 새 문법으로 바꿨다. 동작과 OpenAPI는 달라지지 않는다.
