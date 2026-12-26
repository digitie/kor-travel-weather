"""승인표에 승인한 세대의 기준 시각을 함께 적는다.

운영 화면과 지표가 지점마다 세대 표를 찾지 않게 한다. 열은 비어 있을 수 있게 두고(교체하는 동안 앞
버전도 이 표에 쓴다) 이미 있는 승인은 여기서 채운다. 승인표는 위치마다 한 행이라 작다.
"""

from alembic import op

revision = "0069_inventory_revision"
down_revision = "0068_outbound_rate"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE weather_export_approved_locations"
        " ADD COLUMN IF NOT EXISTS data_revision_at timestamptz"
    )
    op.execute(
        """
        UPDATE weather_export_approved_locations a SET data_revision_at = g.data_revision_at
        FROM weather_export_generations g
        WHERE g.generation_id = a.generation_id AND a.data_revision_at IS NULL
        """
    )


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE weather_export_approved_locations DROP COLUMN data_revision_at")
