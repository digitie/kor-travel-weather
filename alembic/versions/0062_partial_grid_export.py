"""부분 완료한 KMA 격자 수집의 공개 허용 여부를 수집 상태와 분리한다."""

from alembic import op

revision = "0062_partial_grid_export"
down_revision = "0061_ops_console_store_patch"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE weather_sync_runs ADD COLUMN IF NOT EXISTS "
        "allow_partial_grid_export boolean NOT NULL DEFAULT false"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE weather_sync_runs DROP COLUMN IF EXISTS allow_partial_grid_export")
