# ADR-111: 끝난 export attempt와 수령 행은 7일 뒤 지운다

- 상태: 채택
- 결정일: 2026-12-12 (소유자 결정 "7일")

## 맥락

export attempt는 scope마다 run마다 하나다. attempt 행과 그 수령 행(scope plan·예상 chunk·receipt
chunk·검증·완결·terminal 증거)을 지우는 경로가 없어 2026-12-12 odroid에서 attempt 176만 행(그중 퇴역
52.5만), 묶음 약 5.2 GiB가 됐다. 표가 커질수록 attempt 삽입·update의 기본키 leaf FPI와 정리 조회가
비싸진다. 한편 attempt id는 공개 generation의 scope plan을 찾는 열쇠이기도 하다(일별 집계·승인
inventory·snapshot 검산, scope 상태 조회).

## 결정

퇴역했거나 게시된 attempt는 끝난 지(게시 시각, 퇴역 시각) 7일이 지나면 수령 행과 함께 지운다. 공개 성공 증거인 generation은
지우지 않는다(attempt FK가 없다). 다음 attempt는 기간과 관계없이 남긴다: 미결(준비·봉인 미게시),
scope의 현재 소유 attempt, generation이 현재 head·승인 inventory·남은 snapshot handle에 쓰이거나 일별
요약 checkpoint가 아직 읽지 않은 attempt, receipt가 가리키는 artifact가 아직 남은 attempt. 정리는 매일
보존 정리 job 안에서 batch마다 commit하며 돈다.

## 검토한 대안

- 지우지 않음: 저장량과 쓰기 비용이 끝없이 는다.
- 퇴역 attempt만 지움: 게시된 attempt(약 70%)가 계속 쌓인다.
- 시간 partition drop: 남겨야 하는 attempt(현재 소유·head)가 오래된 partition마다 흩어져 drop할 수 없다.

## 결과

- 7일보다 오래된 실패·퇴역의 진단 근거(오류 코드·수령 행)는 사라진다. 그 기간 안에 조사한다.
- 디스크는 줄지 않는다: 지운 자리는 VACUUM이 같은 표의 새 행에 돌려준다(VACUUM FULL은 하지 않는다).
- 실행 상한·순서 같은 운영 값은 `src/kortravelweather/export_attempt_retention.py`가 정본이다.
