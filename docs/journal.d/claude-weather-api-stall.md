## 2026-12-22 — API가 몇 초씩 멈추는 원인 조사와 수정

- 조사: API scrape가 3초를 넘긴 12번을 Prometheus·cAdvisor·Docker 기록으로 나눴다. API 자체가 멈춘 것은
  swap에 밀린 메모리를 한꺼번에 되읽은 3번이 뚜렷하고, 7번은 scrape하는 서버나 두 서버 사이 연결이
  느린 때였다. 되읽기를 일으킨 것이 전체 가비지 수집이라는 부분은 정황에 따른 추정이다. 근거와 측정은
  PR #422 본문에 있다.
- 수정: 기동 객체를 가비지 수집에서 빼고, 만료된 export 캐시는 요청이 없어도 지우며, export가 20분
  없으면 복호 artifact와 해석한 plan도 놓아준다(`kortravelweather_api.runtime_memory`).
- 관측: 느린 요청 기록(common `web.timing`), 이벤트 루프 지연·전체 가비지 수집 지표와
  `event_loop_stall` 로그를 더했다. 매개변수 없는 경로가 지표에서 `unmatched`로 합쳐지던 것을 고쳤다.
- 관리 화면: API 중계의 세션 확인과 허용 경로를 route에서 정한다.
- 다음: 배포한 뒤 `event_loop_stall`의 `gc_ms`·`major_faults`로 추정한 원인을 확인한다.
