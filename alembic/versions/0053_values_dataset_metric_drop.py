"""운영에서 읽히지 않은 fact 색인 ``ix_weather_values_dataset_metric``을 지운다.

2026-12-11 odroid(읽기 전용 조회): 파티션 16개 모두 ``idx_scan`` 0, 합 261 MB. fact ``COPY``마다
쓰인다(fact 색인 9 → 8). 이 색인을 쓰는 조회는 코드에 없다.

0052와 한 transaction에 두면 fact 표 트리 전체의 ACCESS EXCLUSIVE를 포인터 표 재작성 내내 쥐게
되고(fact 읽기가 모두 멈춘다), 현재값 reader의 lock 순서(포인터 → fact)와 반대가 된다. 그래서
0052가 commit된 뒤 자기 transaction(autocommit 블록)에서 지운다. 분할 표의 부모 색인이라
``CONCURRENTLY``는 쓸 수 없다. 색인 파일 unlink뿐이라 lock은 짧게 쥐고, lock 대기는 5초까지다 —
못 잡으면 아무것도 바뀌지 않고 실패하므로 다시 migrate한다.

downgrade는 부모 색인을 다시 짓는다(파티션마다 색인이 생긴다, fact 표 쓰기를 그동안 막는다).
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0053_values_dataset_metric_drop"
down_revision = "0052_current_pointer_hot"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # autocommit 블록이 앞 revision(0052)의 transaction을 먼저 commit한다. lock 대기는 migration
    # 연결의 기본값(5초, ``migration_limits``)이다.
    with op.get_context().autocommit_block():
        op.get_bind().execute(sa.text("DROP INDEX IF EXISTS ix_weather_values_dataset_metric"))


def downgrade() -> None:
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_weather_values_dataset_metric "
        "ON weather_values (dataset_key, metric_key)"
    )
