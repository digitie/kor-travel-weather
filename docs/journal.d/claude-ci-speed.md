## 2026-12-17 — CI 시간 단축(Python 시험 shard·CI DB 튜닝·프런트엔드 경로 생략)

- 측정: 최근 성공 CI wall-clock 중앙 약 20분, 최대 29분. `python` job 17~22분 중 pytest가 16~21분(3419개, 시험당 평균 0.36초)이고 프런트엔드는 4~6분이다.
- Python 시험을 측정 시간 기반 4개 shard로 나눴다(`scripts/ci_test_shards.py`). 각 shard는 자기 PostgreSQL·Valkey service를 쓰고, `python-static` job이 분할 합집합과 전체 수집이 같은지(누락·중복 없음) 검사한다. lint·Prometheus·OpenAPI drift는 한 번만 돈다. 기존 `python` check 이름은 집계 job으로 유지한다.
- CI 전용 버리는 DB에 `fsync`·`synchronous_commit`·`full_page_writes`를 끈다. 시험의 트랜잭션·격리 의미는 같다.
- 프런트엔드 job은 `common-policy`를 기다리지 않고, PR이 관리 UI·OpenAPI·워크플로·Node 설정을 건드리지 않으면 건너뛴다. Python 시험은 문서·배포·프런트엔드 파일도 읽으므로 경로로 건너뛰지 않는다.
- 다음: 시험마다 도는 `TRUNCATE`·`create_schema()` 고정 비용 축소는 별도 PR에서 전체 CI 통과 후 진행한다.
