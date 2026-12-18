## 2026-12-19 — 관리 UI `/admin` 진입 뒤 로그인 404 수정

- 증상: odroid 배포(#391) 뒤 로그인하면 `https://weather.digitie.mywire.org/admin`으로 가서 404가 났다. 관리 홈은 `/`다.
- 원인: 날씨·공용 UI 코드에는 `/admin` 기본값이 없다(`/login`·`/` 진입은 `next=/`로 홈에 돌아온다 — 운영에서 확인). `/admin`으로 들어오면(관리 화면이 `/admin`에 있는 geo와 같은 주소 습관·북마크) middleware가 `next=/admin`을 정상 로컬 경로로 보존하고, 로그인 뒤 그 경로로 돌아왔는데 `/admin`에는 화면이 없었다(`/admin/ops`·`/admin/dagster`만 있다).
- 수정: `app/admin/page.tsx`가 `/admin`을 `/`로 보낸다. `next` 정제 규칙(안전한 로컬 경로 유지, 외부·프로토콜 상대 주소 차단)은 그대로다. 단위 시험과 fixture e2e(`/admin`·`/login`·`next=/admin`→`/`, `next=/locations` 유지, 외부 `next`→`/`)를 더했다.
- 다음: weather web 이미지만 다시 빌드해 배포한다.
