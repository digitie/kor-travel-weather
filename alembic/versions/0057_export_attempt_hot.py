"""export attempt 행의 update를 줄이고 계획 닫기·봉인 update가 HOT이 되게 한다.

2026-12-12 odroid 측정(1.4시간 창): ``weather_export_attempts``는 attempt 2,374개에 update
11,722번(attempt당 약 5번), 그중 HOT 9%, dead tuple 20.9만. ``pg_stat_statements`` 누적
(2026-11-17~)으로 이 표의 UPDATE 문장 WAL은 약 12.3 GB였다(봉인 update만 4.8 GB, FPI 73만).

attempt 하나의 update는 claim(``owner_epochs``) → 예상 chunk(``plan_reference_count``) → 계획
닫기(``plan_closed_at``·``seal_digest``) → 봉인(``status``·``sealed_at``) → 게시(``published_at``)
였다. 두 partial 색인의 predicate가 ``status``·``published_at``·``plan_closed_at``을 가리켜 뒤의
셋은 HOT이 될 수 없었고, 앞의 둘은 HOT이 될 수 있었지만 page에 자리가 없었다(fillfactor 100).

- ``plan_reference_count``를 지운다. 예상 chunk가 이미 있는 예상 행의 개수를 세던 조회에서 source
  scope 수의 합을 같이 센다(상한 검사는 같다). 예상 chunk마다의 UPDATE가 없어진다.
- 새 attempt의 ``owner_epochs``는 attempt INSERT가 담는다(앱 변경). claim UPDATE가 없어진다.
- ``pending``(``status IN ('preparing','sealed') AND published_at IS NULL``의 STORED 생성 열)을
  더하고 두 partial 색인의 predicate를 ``WHERE pending`` 하나로 바꾼다. ``pending``은 게시·퇴역
  때만 값이 바뀌므로 계획 닫기·봉인은 색인 열을 바꾸지 않는다(HOT 가능). fresh 후보의
  ``status = 'preparing'``·``plan_closed_at IS NOT NULL``은 미결 행(운영 약 400행) 안에서 heap으로
  거른다.
- ``fillfactor``: attempt 80, scope plan 80. 새 page에만 적용된다(기존 행은 다시 update되지 않는다).
  scope plan은 계획 선언(INSERT) 뒤 응답 bind가 한 번 UPDATE한다(색인 열 없음, HOT 가능, 운영 HOT
  36%였다).

배포: 한 transaction이다. 처음에 attempt 표 ACCESS EXCLUSIVE와 scope plan 표
SHARE UPDATE EXCLUSIVE를
함께 잡는다(10초 안에 못 잡으면 아무것도 바꾸지 않고 실패 — 다시 migrate한다). 생성 열 추가가
``weather_export_attempts``(운영 176만 행·heap 약 1.1 GB)를 다시 쓰고
기본키·``run_id``·미결 색인 둘을
새로 짓는다. 로컬 PG 18(빠른 CPU·tmpfs)은 11.5초였지만 odroid는 heap 읽기 약 12초, en_US.utf8 정렬의
기본키 정렬 약 40초, 나머지 색인 빌드를 더해 **1.5~3분** ACCESS EXCLUSIVE를 쥔다고 본다. 그동안
attempt를 읽는 API export 조회(``lock_timeout`` 2초)는 실패하고 collector·publisher는 기다린다.
그래서 API·Dagster code server를 멈추고(instigator 정지, 활성 run 비움) 돌린다. 끝에 두 표를
ANALYZE한다(새 열 통계). 옛 코드는 지운 ``plan_reference_count``를 읽으므로 앱과 함께 배포한다.

downgrade는 옛 두 색인과 ``plan_reference_count``를 되살리고(계획이 열린 attempt는 예상 행의 source
scope 수 합으로 채운다) ``pending``·fillfactor를 지운다.
"""

from __future__ import annotations

from alembic import op

revision = "0057_export_attempt_hot"
down_revision = "0056_export_read_queries"
branch_labels = None
depends_on = None

ATTEMPTS = "weather_export_attempts"
PLANS = "weather_export_scope_plans"
EXPECTED = "weather_export_expected_chunks"
#: migration의 역사적 정의는 런타임 모델과 독립적으로 고정한다.
PENDING_EXPRESSION = "status IN ('preparing', 'sealed') AND published_at IS NULL"
FILLFACTOR = 80
NEW_INDEXES = (
    ("ix_weather_export_attempts_pending_ids", "attempt_id"),
    ("ix_weather_export_attempts_pending_runs", "run_id, attempt_id"),
)
OLD_INDEXES = (
    (
        "ix_weather_export_attempts_pending", "attempt_id",
        "status IN ('preparing', 'sealed') AND published_at IS NULL",
    ),
    (
        "ix_weather_export_attempts_fresh_keys", "run_id, attempt_id",
        "status = 'preparing' AND published_at IS NULL AND plan_closed_at IS NOT NULL",
    ),
)
LOCK_TIMEOUT = "10s"


def _bounded() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
    op.execute("SET LOCAL statement_timeout = 0")


def upgrade() -> None:
    _bounded()
    # 두 표의 잠금을 처음에 잡는다. 다시 쓰기(분 단위) 뒤에 scope plan 잠금을 기다리다 시간이
    # 넘으면 다시 쓰기 전체가 rollback된다. scope plan의 fillfactor 변경은 SHARE UPDATE
    # EXCLUSIVE만 필요하다(읽기·쓰기는 막지 않는다). attempt는 다시 쓰기 전에 옛 색인을 지워
    # 함께 다시 짓지 않는다.
    op.execute(f"LOCK TABLE {ATTEMPTS} IN ACCESS EXCLUSIVE MODE")
    op.execute(f"LOCK TABLE {PLANS} IN SHARE UPDATE EXCLUSIVE MODE")
    for name, _, _ in OLD_INDEXES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
    op.execute(
        f"ALTER TABLE {ATTEMPTS} DROP COLUMN IF EXISTS plan_reference_count, "
        f"ADD COLUMN IF NOT EXISTS pending boolean NOT NULL "
        f"GENERATED ALWAYS AS ({PENDING_EXPRESSION}) STORED"
    )
    for name, columns in NEW_INDEXES:
        op.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {ATTEMPTS} ({columns}) WHERE pending")
    # 다시 쓰기 뒤에 둔다: 기존 175만 행(다시 update되지 않는다)을 빈자리와 함께 쓰지 않는다.
    op.execute(f"ALTER TABLE {ATTEMPTS} SET (fillfactor = {FILLFACTOR})")
    op.execute(f"ALTER TABLE {PLANS} SET (fillfactor = {FILLFACTOR})")
    # 새 ``pending`` 열은 통계가 없다(다시 쓰기는 통계를 만들지 않는다). 미결 수 어림 없이
    # publisher·GC 조회 계획이 정해지지 않도록 바로 모은다(표본 3만 행, 몇 초).
    op.execute(f"ANALYZE {ATTEMPTS}")
    op.execute(f"ANALYZE {PLANS}")


def downgrade() -> None:
    _bounded()
    op.execute(f"LOCK TABLE {ATTEMPTS} IN ACCESS EXCLUSIVE MODE")
    op.execute(f"LOCK TABLE {PLANS} IN SHARE UPDATE EXCLUSIVE MODE")
    op.execute(f"ALTER TABLE {PLANS} RESET (fillfactor)")
    op.execute(f"ALTER TABLE {ATTEMPTS} RESET (fillfactor)")
    for name, _ in NEW_INDEXES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
    op.execute(
        f"ALTER TABLE {ATTEMPTS} DROP COLUMN IF EXISTS pending, "
        f"ADD COLUMN IF NOT EXISTS plan_reference_count integer NOT NULL DEFAULT 0"
    )
    # 옛 앱은 계획이 열린 attempt의 예상 chunk 상한에만 카운터를 읽는다(닫힌 계획에는 예상
    # chunk를 더할 수 없다). 그 attempt들만 예상 행의 source scope 수 합으로 채운다.
    op.execute(
        f"UPDATE {ATTEMPTS} AS a SET plan_reference_count = s.total "
        f"FROM (SELECT e.attempt_id, sum(json_array_length(e.source_scopes))::integer AS total "
        f"FROM {EXPECTED} AS e JOIN {ATTEMPTS} AS o ON o.attempt_id = e.attempt_id "
        f"WHERE o.status = 'preparing' AND o.plan_closed_at IS NULL "
        f"GROUP BY e.attempt_id) AS s WHERE a.attempt_id = s.attempt_id"
    )
    for name, columns, predicate in OLD_INDEXES:
        op.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {ATTEMPTS} ({columns}) WHERE {predicate}")
