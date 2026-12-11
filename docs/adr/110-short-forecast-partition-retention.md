# ADR-110: KMA 단기예보 fact는 행 단위로 지우지 않고 일별 partition과 함께 사라진다

- 상태: 제안(PR 검토 중)
- 결정일: 2026-12-11
- 대체: [ADR-105](105-kma-short-forecast-retention.md)의 "대상시각 6시간 뒤 행 단위 정리" 부분

## 맥락

ADR-105는 KMA 단기예보 fact를 대상시각(`valid_at`)이 6시간 지나면 행 단위로 지우게 했다(10분 주기 job,
1,000행 batch, 전용 keyset 색인). 결정 당시의 이유는 공용 PostgreSQL 디스크였다. 그런데 fact 표는 이제
`known_at` 일자 partition이고(0015), 새 행은 오늘 partition에만 들어간다. 지난 partition에서 지운 행의
자리는 그 partition에 다시 쓰일 일이 없어 **디스크가 돌아오지 않는다** — VACUUM이 page를 비워도 표 파일은
partition DROP 때까지 그대로다(지운 행 사이에 다른 dataset 행이 섞여 끝 page truncate도 거의 없다).

2026-12-11 odroid(읽기 전용 조회, `pg_stat_statements` 2026-11-17~):

- 정리 문장(후보 `SELECT … FOR UPDATE` + ctid `DELETE`)이 약 9만 5천 번, 합 31,171초(하루 약 1,300초).
  포인터 역방향 FK 검사(0052 전) 몫을 빼도 1,000행에 약 0.5초다.
- 12월 들어 job이 하루 2~6번만 돌아 backlog가 7.2일 뒤처졌다(`backlog_lag_seconds` 619,197). 보존 7일
  partition 중 12-05~12-11의 `n_tup_del`은 0 — 정리는 곧 DROP될 가장 오래된 partition의 행만 지우고 있었다.
- 전용 색인 `(valid_at, known_at, value_id)`는 partition마다 약 400 MB(fact 색인 중 기본키 다음)이고 fact
  `COPY`마다 단기예보 행 수만큼 쓰였다.
- 수집의 재입장 조회(ADR-072의 좁은 예외)는 이 정리와 별개로 남는다.

## 결정

- KMA 단기예보 fact도 다른 fact처럼 **`known_at` 일자 partition DROP으로만** 사라진다. 행 단위 정리
  job·CLI·전용 keyset 색인을 걷어낸다.
- ADR-105의 나머지는 그대로다: 수집은 대상시각이 6시간 넘게 지난 단기예보를 저장하지 않고, 미래·최근 6시간
  대상시각의 단기예보가 남은 partition은 떼지 않으며(좁은 부분 색인 `(valid_at)`이 이 검사를 받친다), 잊힌
  수신 시각의 미래 예보는 재입장한다(ADR-072 예외).
- 그래서 지난 대상시각의 단기예보 revision은 대상시각 6시간 뒤가 아니라 그 revision을 받은 날의 partition이
  보존 기간(`KOR_TRAVEL_WEATHER_RETENTION_DAYS`, 운영 7일)을 넘길 때 사라진다.
- [ADR-109](109-current-pointer-hot.md)의 포인터 불변식에서 "단기예보 정리는 fact를 지우기 전에 포인터를
  지운다"와 경합 창 (가)가 없어진다. fact는 partition 단위로만 사라지고, 야간 정리가 그 일자를 가리키는
  포인터를 먼저 지운다. 야간 포인터 정리의 "fact 없는 단기예보 포인터" 조건(포인터마다 fact 기본키 확인)은
  "대상시각이 6시간 넘게 지난 단기예보 포인터" 조건(포인터 열만 본다)으로 바꾼다 — 행 정리가 fact와 함께
  지우던 포인터를 밤마다 지운다.

## 검토한 대안

- **정리를 싸게 고친다**(FOR UPDATE 없이 한 문장 삭제, 더 큰 batch). 문장 비용은 줄어도 디스크는 여전히
  돌아오지 않는다 — 비용을 줄이는 것이지 쓸모를 만드는 것이 아니다.
- **단기예보만 대상시각 일자로 partition한 별도 표.** 대상시각이 지난 날을 통째로 DROP할 수 있어 ADR-105의
  원래 목적(디스크)을 이룬다. fact 표가 둘이 되어 identity·재입장·포인터·export 경로를 모두 나눠야 한다.
  디스크가 실제로 모자라면 그때 새 ADR로 연다.
- **보존 기간을 줄인다.** 다른 dataset까지 함께 줄어든다(PinVi 최소 요구 7일).

## 결과

- 하루 약 1,300초의 정리 문장과 partition마다 약 400 MB 색인 유지가 없어진다. 디스크 사용은 그대로다(이미
  partition DROP이 정하고 있었다).
- 지난 대상시각 단기예보 revision을 직접 읽는 fact 경로(revision 이력 `timeline` 등)는 최대 보존 기간까지 그
  revision을 본다.
- 지난 대상시각의 단기예보 **포인터**는 대상시각 6시간 뒤가 아니라 그 다음 야간 정리에서 지워진다(길어야 하루
  남짓 더 남는다). 그동안 포인터를 읽는 현재값 경로 — 지난 구간을 묻는 `timeline`, 위치별 LIMIT이 꼬리까지 닿는
  `latest_values`, 관측·실황이 없을 때 예보로 물러서는 `prefer_current` — 는 6시간 넘게 지난 단기예보를 고를 수
  있다. 행 정리가 제때 돌던 때와의 차이는 이 하루 남짓이고, 운영은 12월에 정리가 7일 밀려 이미 그보다 길게
  남아 있었다. 포인터 표는 위치마다 하루치(약 수백 행)만큼 더 크다. 읽기 경로에서 지난 단기예보를 거르는 것은
  하지 않았다(경로가 여럿이고 행 정리 시절에도 6시간~정리 지연만큼 같은 창이 있었다).
- 되돌리려면 이 ADR을 대체하는 새 ADR과 정리 job·색인을 다시 들이는 작업이 필요하다.
