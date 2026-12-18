## 2026-12-18 — [향후] 자격증명 암호화 key URL-safe 정규화 계획 기록

- 코드·운영 변경 없이 후속 계획만 [tasks.md](tasks.md)의 `W-CREDKEY-URLSAFE-20261218`로 남겼다.
- 사실: odroid `.env`의 `KOR_TRAVEL_WEATHER_CREDENTIAL_ENCRYPTION_KEY`는 표준 base64 문자 44자(32바이트)로, common 1.8.1 `SecretCipher`가 받는다. `+`→`-`·`/`→`_` 치환은 같은 key라 교체·재암호화가 필요 없다.
- 검증: 문서만 바꿨다(조각 형식 검사).
- 다음: transport key 이전(digitie/kor-travel-transport #423) 때 같은 `.env`를 한 번에 고치며 정규화한다.
