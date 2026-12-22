## 2026-12-22 — 웹 이미지에 실행 파일만 담기

- 웹 이미지가 Next standalone이 고른 파일만 담고 `node server.js`로 뜬다. eslint와 typescript 같은 개발 도구가 빠졌다. 이미지 최적화는 쓰지 않아 껐다.
- Manager의 비밀번호 명령이 쓰는 모듈은 이미지에 남긴다. 브라우저 시험은 배포와 같은 서버로 돈다.
- 배포용 이미지 감사(`scripts/weather-build-contract.py`)를 줄인 이미지에 맞췄다. CI가 실제 이미지를 만들어 같은 감사를 돌린다. 브라우저 시험은 실행 파일을 저장소 밖으로 복사해 띄운다.
- 다음: Common 1.9.0 적용과 의존성 갱신. 배포는 digitie/kor-travel-docker-manager#762를 설치하고 운영 Compose의 시작 명령을 바꾼 뒤에 한다.
