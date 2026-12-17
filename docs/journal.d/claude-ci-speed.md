## 2026-12-17 — CI 시간 단축(Python 시험 shard·CI DB 튜닝·중복 실행 취소)

- 측정: 최근 성공 CI wall-clock 중앙 약 20분, 최대 29분. `python` job 17~22분 중 pytest가 16~21분(3419개, 시험당 평균 0.36초)이고 프런트엔드는 4~6분이다.
- Python 시험을 측정 시간 기반 3개 shard로 나눴다(`scripts/ci_test_shards.py`). 전체 실행과 같은 파일 순서를 연속 구간으로 자른다. 일부 시험이 schema를 지우거나 과거 revision으로 둔 채 끝나 뒤 시험에 영향을 주므로 순서를 섞으면 실패한다(시간 균형 LPT 분할에서 실제로 실패함).
- 각 shard는 자기 PostgreSQL·Valkey service를 쓰고, `python-static` job이 분할 합집합 == 전체 수집, 이어 붙인 파일 순서 == 전체 순서를 검사한다. lint·Prometheus는 한 번, OpenAPI drift는 shard 1에서 한 번 돈다.
- CI 전용 버리는 DB에 `fsync`·`synchronous_commit`·`full_page_writes`를 끈다. 합계 시험 시간은 1230초에서 약 1080초로 줄었다.
- 같은 PR의 이전 CI·Journal 실행은 새 push 때 취소한다. push 실행은 run마다 그룹을 따로 둬 취소·교체하지 않는다.
- 프런트엔드 job은 `common-policy`를 기다리지 않고, PR이 관리 UI·OpenAPI·워크플로·Node 설정을 건드리지 않으면 같은 job 첫 단계 판정으로 나머지 단계를 건너뛴다. 별도 판정 job은 runner 대기 약 19분을 직렬로 더해 없앴다. Python 시험은 문서·배포·프런트엔드 파일도 읽으므로 경로로 건너뛰지 않는다. `python` 집계 job은 필수 check가 없어 없앴다.
- 다음: 루트 `clean_postgresql_database`는 표 하나라도 없으면 "does not exist"를 삼키고 아무 표도 비우지 않는다. schema를 지우는 시험 뒤 행이 새는 격리 결함이라 별도 PR에서 고친다. 시험마다 도는 `create_schema()` 고정 비용 축소도 함께 본다.
