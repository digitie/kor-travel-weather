"""수집 정지 경보가 읽는 의도된 건너뜀 표 ``weather_sync_skips``.

credential 없는 외부 provider, 중기 지역 target이 없는 중기예보처럼 run 행 없이 끝나는
tick이 pair마다 마지막 시각 한 행을 덮어쓴다. run 행이 아니므로 export·상태 조회에는 보이지 않는다.
"""

import sqlalchemy as sa

from alembic import op

revision = "0047_sync_skips"
down_revision = "0046_sync_alive_index"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "weather_sync_skips",
        sa.Column("provider", sa.String(120), primary_key=True),
        sa.Column("dataset_key", sa.String(160), primary_key=True),
        sa.Column("skipped_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        if_not_exists=True,
    )


def downgrade():
    op.drop_table("weather_sync_skips", if_exists=True)
