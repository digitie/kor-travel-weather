"""구역별 특보 상태와 위치 대응을 추가한다. 기존 복제 자료는 건드리지 않는다."""

import sqlalchemy as sa
from sqlalchemy.orm import Session

from alembic import op
from kortravelweather.alert_state_store import rebuild_alert_states
from kortravelweather.location_alert_areas import drop_area_tracking, install_area_tracking

revision = "0072_alert_states"
down_revision = "0071_sync_run_dataset_index"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "weather_location_alert_areas",
        sa.Column(
            "location_id",
            sa.String(120),
            sa.ForeignKey("weather_locations.location_id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("area_code", sa.String(32), primary_key=True),
        sa.Column("scope", sa.String(12), nullable=False),
        sa.Column("evidence", sa.Text(), nullable=False),
        sa.Column("mapping_version", sa.String(128), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("scope IN ('exact', 'partial')", name="ck_weather_alert_area_scope"),
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_alert_area_locations",
        "weather_location_alert_areas",
        ["area_code", "location_id"],
        if_not_exists=True,
    )
    op.create_table(
        "weather_alert_states",
        sa.Column("area_code", sa.String(32), primary_key=True),
        sa.Column("warn_var", sa.String(32), primary_key=True),
        sa.Column("warn_stress", sa.String(32)),
        sa.Column("status", sa.String(12), nullable=False),
        sa.Column("starts_at", sa.DateTime(timezone=True)),
        sa.Column("ends_at", sa.DateTime(timezone=True)),
        sa.Column("last_issued_at", sa.DateTime(timezone=True)),
        sa.Column("last_first_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "last_event_id",
            sa.String(68),
            sa.ForeignKey("weather_alert_events.event_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("needs_review", sa.Boolean(), nullable=False),
        sa.Column("event", sa.JSON(), nullable=False),
        sa.Column("issue_history", sa.JSON(), nullable=False),
        sa.CheckConstraint(
            "status IN ('active', 'released', 'unknown')",
            name="ck_weather_alert_state_status",
        ),
        if_not_exists=True,
    )
    install_area_tracking(op.get_bind())
    # 첫 조회부터 기존 발표와 저장된 주소를 함께 사용한다. 외부 요청은 하지 않는다.
    with Session(bind=op.get_bind()) as session, session.begin():
        rebuild_alert_states(session)


def downgrade():
    drop_area_tracking(op.get_bind())
    op.drop_table("weather_alert_states")
    op.drop_table("weather_location_alert_areas")
