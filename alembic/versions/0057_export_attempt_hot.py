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

배포: 한 transaction이다. 생성 열 추가가 ``weather_export_attempts``를 다시 쓴다(ACCESS EXCLUSIVE —
표 크기만큼 걸린다. 운영 약 1.1 GB heap·175만 행, 로컬 PG 18 같은 행 수 11.5초·WAL 1.0 GB).
그동안 attempt를
읽고 쓰는 collector·publisher·export 읽기가 기다리므로 instigator를 멈춘 창에서 돌린다. 잠금을
10초 안에 못 잡으면 실패하고 다시 migrate한다(아무것도 바뀌지 않는다). 옛 코드는 지운
``plan_reference_count``를 읽으므로 앱과 함께 배포한다.

downgrade는 옛 두 색인과 ``plan_reference_count``(0으로)를 되살리고 ``pending``·fillfactor를 지운다.
"""

from __future__ import annotations

from alembic import op

revision = "0057_export_attempt_hot"
down_revision = "0056_export_read_queries"
branch_labels = None
depends_on = None

ATTEMPTS = "weather_export_attempts"
PLANS = "weather_export_scope_plans"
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
    # 표 잠금을 먼저 잡는다: 다시 쓰기 전에 옛 색인을 지워 함께 다시 짓지 않는다.
    op.execute(f"LOCK TABLE {ATTEMPTS} IN ACCESS EXCLUSIVE MODE")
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


def downgrade() -> None:
    _bounded()
    op.execute(f"LOCK TABLE {ATTEMPTS} IN ACCESS EXCLUSIVE MODE")
    op.execute(f"ALTER TABLE {PLANS} RESET (fillfactor)")
    op.execute(f"ALTER TABLE {ATTEMPTS} RESET (fillfactor)")
    for name, _ in NEW_INDEXES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
    op.execute(
        f"ALTER TABLE {ATTEMPTS} DROP COLUMN IF EXISTS pending, "
        f"ADD COLUMN IF NOT EXISTS plan_reference_count integer NOT NULL DEFAULT 0"
    )
    for name, columns, predicate in OLD_INDEXES:
        op.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {ATTEMPTS} ({columns}) WHERE {predicate}")
