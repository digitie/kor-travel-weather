"""관리 화면에서 저장한 외부 API 키를 공용 모양의 표 ``weather_provider_keys``로 옮긴다.

암호문은 풀지 않고 그대로 복사한다. 옛 표 ``weather_provider_credentials``는 이전 이미지로 되돌릴 수
있도록 남긴다. 새 코드는 읽지 않는다. 지우는 일은 ``W-PROVIDER-KEY-OLD-TABLE-DROP-20261223``이다.

내리면 새 표의 내용을 옛 표에 되돌려 적는다. 그래서 새 버전에서 바꾸거나 지운 키도 이어진다. 그 사이
바뀐 행의 ``fingerprint``는 값을 풀어야 알 수 있으므로 비운다. 화면에 보이기만 하던 칸이다.
"""

from alembic import op

revision = "0066_provider_keys"
down_revision = "0065_export_prebuilt_drop"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    # 개발 경로(``create_schema``)가 먼저 만든 표가 있어도 다시 실행할 수 있게 IF NOT EXISTS로 둔다.
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS weather_provider_keys (
            key varchar(64) PRIMARY KEY,
            ciphertext text NOT NULL,
            hint varchar(8),
            updated_at timestamptz NOT NULL,
            updated_by varchar(200),
            CONSTRAINT ck_weather_provider_keys_ciphertext CHECK (ciphertext LIKE 'gAAAAA%')
        )
        """
    )
    # 복사하는 동안 옛 화면이 키를 바꾸지 못하게 한다. 읽기는 막지 않는다.
    op.execute("LOCK TABLE weather_provider_credentials IN SHARE MODE")
    op.execute(
        """
        INSERT INTO weather_provider_keys (key, ciphertext, hint, updated_at, updated_by)
        SELECT provider, ciphertext, last4, updated_at, updated_by
        FROM weather_provider_credentials
        ON CONFLICT (key) DO NOTHING
        """
    )


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("LOCK TABLE weather_provider_keys IN SHARE MODE")
    op.execute(
        "DELETE FROM weather_provider_credentials AS old WHERE NOT EXISTS "
        "(SELECT 1 FROM weather_provider_keys AS new WHERE new.key = old.provider)"
    )
    op.execute(
        """
        INSERT INTO weather_provider_credentials AS old
            (provider, ciphertext, fingerprint, last4, created_at, updated_at, updated_by)
        SELECT key, ciphertext, '', left(coalesce(hint, ''), 4), updated_at, updated_at,
               left(updated_by, 64)
        FROM weather_provider_keys
        ON CONFLICT (provider) DO UPDATE SET
            ciphertext = excluded.ciphertext, fingerprint = '', last4 = excluded.last4,
            updated_at = excluded.updated_at, updated_by = excluded.updated_by
        WHERE old.ciphertext <> excluded.ciphertext
        """
    )
    op.execute("DROP TABLE weather_provider_keys")
