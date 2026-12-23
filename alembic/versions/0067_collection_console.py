"""수집 화면의 표를 만든다: 바꾼 주기, 실행마다 잰 사용량, 실시간 화면을 보는 중인지.

열과 제약은 common의 ``schedule_settings_table``·``collection_load_tables``와 같다. 내리면 화면에서
바꾼 주기가 사라지고 모든 수집이 코드의 기본 주기로 돌아간다.
"""

from alembic import op

revision = "0067_collection_console"
down_revision = "0066_provider_keys"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    # 개발 경로(``create_schema``)가 먼저 만든 표가 있어도 다시 실행할 수 있게 IF NOT EXISTS로 둔다.
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS dagster_schedule_settings (
            schedule_name varchar(200) PRIMARY KEY,
            cron varchar(120),
            base_cron varchar(500) NOT NULL,
            revision integer NOT NULL,
            applied_cron varchar(500),
            applied_revision integer,
            applied_at timestamptz,
            updated_at timestamptz NOT NULL DEFAULT now(),
            updated_by varchar(200) NOT NULL,
            reason varchar(500) NOT NULL,
            CONSTRAINT dagster_schedule_settings_revision_check CHECK (revision >= 1),
            CONSTRAINT dagster_schedule_settings_applied_revision_check
                CHECK (applied_revision IS NULL OR applied_revision <= revision),
            CONSTRAINT dagster_schedule_settings_applied_shape_check
                CHECK ((applied_revision IS NULL) = (applied_at IS NULL)
                       AND (applied_revision IS NULL) = (applied_cron IS NULL))
        )
        """
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS collection_run_load (
            run_id varchar(36) PRIMARY KEY,
            job_name varchar(200) NOT NULL,
            started_at timestamptz NOT NULL,
            sampled_at timestamptz NOT NULL,
            finished boolean NOT NULL,
            samples integer NOT NULL,
            cpu_seconds double precision NOT NULL,
            peak_rss_bytes bigint NOT NULL,
            read_bytes bigint NOT NULL,
            write_bytes bigint NOT NULL,
            db_active_seconds double precision NOT NULL,
            db_lock_seconds double precision NOT NULL,
            db_read_bytes bigint NOT NULL,
            db_wal_bytes bigint NOT NULL,
            now_cpu_cores double precision NOT NULL,
            now_rss_bytes bigint NOT NULL,
            now_read_per_second double precision NOT NULL,
            now_write_per_second double precision NOT NULL,
            now_db_sessions integer NOT NULL,
            now_db_active integer NOT NULL,
            now_db_waiting integer NOT NULL
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS collection_run_load_job_idx "
        "ON collection_run_load (job_name, started_at)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS collection_run_load_started_idx "
        "ON collection_run_load (started_at)"
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS collection_run_load_watch (
            id smallint PRIMARY KEY,
            until timestamptz NOT NULL,
            CONSTRAINT collection_run_load_watch_one_row_check CHECK (id = 1)
        )
        """
    )


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE collection_run_load_watch")
    op.execute("DROP TABLE collection_run_load")
    op.execute("DROP TABLE dagster_schedule_settings")
