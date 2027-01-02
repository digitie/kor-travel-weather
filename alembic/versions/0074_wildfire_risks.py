"""시군구별 산불위험예보 표를 더한다. 기존 표와 자료는 건드리지 않는다."""

import sqlalchemy as sa

from alembic import op

revision = "0074_wildfire_risks"
down_revision = "0073_public_api_keys"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "weather_wildfire_risks",
        sa.Column("sigungu_code", sa.String(5), primary_key=True),
        sa.Column("sigungu_name", sa.String(64), nullable=False),
        sa.Column("sido_name", sa.String(64)),
        sa.Column("analysis_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("collected_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("forecasts", sa.JSON(), nullable=False),
        sa.Column(
            "source_record_key",
            sa.String(255),
            sa.ForeignKey("weather_source_records.source_record_key", ondelete="CASCADE"),
            nullable=False,
        ),
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_wildfire_risks_source_record_key",
        "weather_wildfire_risks",
        ["source_record_key"],
        if_not_exists=True,
    )


def downgrade():
    op.drop_table("weather_wildfire_risks")
