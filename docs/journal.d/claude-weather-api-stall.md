## 2026-12-22 — API가 몇 초씩 멈추는 원인 조사와 수정

- 조사: API scrape가 3초를 넘긴 12번을 Prometheus·cAdvisor·Docker 기록으로 나눴다. swap에 밀린 메모리를
  한꺼번에 되읽으며 API가 멈춘 것이 3번이고(표를 만든 뒤 한 번 더 있었다), 7번은 scrape하는 서버나 두
  서버 사이 연결이 느린 때였다. 되읽기를 일으킨 것이 전체 가비지 수집이라는 부분은 정황에 따른
  추정이다. 근거와 측정은 PR #422 본문에 있다.
- 수정: 기동 객체를 가비지 수집에서 뺀다(`kortravelweather_api.runtime_memory`). export 캐시를 쉬는 동안
  비우는 방법도 만들었으나, export를 부르는 곳이 없어져 뺐다.
- 관측: 느린 요청 기록(common `web.timing`), 이벤트 루프 지연·전체 가비지 수집 지표와
  `event_loop_stall` 로그를 더했다. 매개변수 없는 경로가 지표에서 `unmatched`로 합쳐지던 것을 고쳤다.
- 관리 화면: API 중계의 세션 확인과 허용 경로를 route에서 정한다.
- 다음: 배포한 뒤 24시간 동안 `event_loop_stall`을 본다. 판정 기준과 명령은
  [observability.md](architecture/observability.md)의 "API가 느리거나 멈췄을 때"에 있다.
