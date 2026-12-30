"""외부 읽기 키와 한도·사용량. Weather DB 소유자만 관리한다."""
from alembic import op

revision = "0073_public_api_keys"
down_revision = "0072_alert_states"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE weather_public_api_keys (
            public_api_key_id UUID NOT NULL,
            key_hash TEXT NOT NULL,
            key_hint TEXT NOT NULL,
            label TEXT,
            state TEXT NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE NOT NULL,
            created_by TEXT,
            revoked_at TIMESTAMP WITH TIME ZONE,
            revoked_by TEXT,
            scopes TEXT[] NOT NULL,
            expires_at TIMESTAMP WITH TIME ZONE,
            per_minute INTEGER,
            per_day INTEGER,
            sites TEXT[],
            PRIMARY KEY (public_api_key_id),
            UNIQUE (key_hash)
        )
    """)
    op.execute("REVOKE ALL ON weather_public_api_keys FROM PUBLIC")
    op.execute("""
        CREATE TABLE weather_public_api_keys_counters (
            key_id UUID NOT NULL,
            last_used_at TIMESTAMP WITH TIME ZONE NOT NULL,
            day DATE NOT NULL,
            day_count BIGINT NOT NULL,
            minute TIMESTAMP WITH TIME ZONE NOT NULL,
            minute_count INTEGER NOT NULL,
            PRIMARY KEY (key_id)
        )
    """)
    op.execute("REVOKE ALL ON weather_public_api_keys_counters FROM PUBLIC")
    op.execute("""
        CREATE TABLE weather_public_api_keys_usage (
            key_id UUID NOT NULL,
            day DATE NOT NULL,
            operation TEXT NOT NULL,
            requests BIGINT NOT NULL,
            limited BIGINT NOT NULL,
            PRIMARY KEY (key_id, day, operation)
        )
    """)
    op.execute("REVOKE ALL ON weather_public_api_keys_usage FROM PUBLIC")


def downgrade() -> None:
    # 폐기·한도 이력을 잃은 채 구버전으로 돌아가지 않는다.
    if op.get_bind().exec_driver_sql("SELECT 1 FROM weather_public_api_keys LIMIT 1").first():
        raise RuntimeError("외부 키 이력이 있어 자동 삭제할 수 없습니다.")
    op.drop_table("weather_public_api_keys_usage")
    op.drop_table("weather_public_api_keys_counters")
    op.drop_table("weather_public_api_keys")
