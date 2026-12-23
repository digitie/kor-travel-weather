"""외부 호출의 하루 횟수를 세는 표를 만든다.

열은 common ``rate_state_ddl``과 같다. 내리면 그날 센 횟수가 사라진다.
"""

from alembic import op

revision = "0068_outbound_rate"
down_revision = "0067_collection_console"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    # 개발 경로(``create_schema``)가 먼저 만든 표가 있어도 다시 실행할 수 있게 IF NOT EXISTS로 둔다.
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS weather_outbound_rate (
            key text PRIMARY KEY,
            minute_start timestamptz NOT NULL,
            minute_count integer NOT NULL DEFAULT 0,
            minute_tokens bigint NOT NULL DEFAULT 0,
            day text NOT NULL DEFAULT '',
            day_count integer NOT NULL DEFAULT 0
        )
        """
    )


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE weather_outbound_rate")
