"""관리자 설정 화면: 로그인 기록·설정 감사 기록 표와 provider 키 변경자 열.

provider 키 DB override는 기존 암호화 표(``weather_provider_credentials``)를 설정 키-값
저장소로 그대로 쓴다. 평문 키-값 표를 새로 만들지 않고 마지막 변경자(``updated_by``)만 더한다.
"""

from alembic import op

revision = "0063_admin_settings"
down_revision = "0062_partial_grid_export"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 개발 경로(``create_schema``)가 먼저 만든 표가 있어도 다시 실행할 수 있게 IF NOT EXISTS로 둔다.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE weather_provider_credentials "
        "ADD COLUMN IF NOT EXISTS updated_by varchar(64)"
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS weather_admin_auth_events (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            at timestamptz NOT NULL,
            event_type varchar(16) NOT NULL,
            outcome varchar(16) NOT NULL,
            username varchar(64),
            reason varchar(64),
            client varchar(64),
            CONSTRAINT ck_weather_admin_auth_events_type
                CHECK (event_type IN ('login', 'logout')),
            CONSTRAINT ck_weather_admin_auth_events_outcome
                CHECK (outcome IN ('success', 'failure'))
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_weather_admin_auth_events_at "
        "ON weather_admin_auth_events (at, id)"
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS weather_admin_audit_events (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            at timestamptz NOT NULL,
            actor varchar(64) NOT NULL,
            action varchar(64) NOT NULL,
            target varchar(120),
            payload json NOT NULL DEFAULT '{}'
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_weather_admin_audit_events_at "
        "ON weather_admin_audit_events (at, id)"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE IF EXISTS weather_admin_audit_events")
    op.execute("DROP TABLE IF EXISTS weather_admin_auth_events")
    op.execute("ALTER TABLE weather_provider_credentials DROP COLUMN IF EXISTS updated_by")
