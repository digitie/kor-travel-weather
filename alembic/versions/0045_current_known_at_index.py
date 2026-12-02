"""야간 포인터 정리의 keyset 색인 ``(known_at, value_id)``.

포인터 정리는 ``known_at < cutoff``인 포인터를 batch로 지운다. ``known_at`` 색인이 없어 batch마다
``weather_current_values`` 전체(운영 약 700만 행)를 훑었다(2026-11-26~30 odroid batch 평균 6.1초,
보존 정리 실행 상한 7,200초 초과 2회). 동시 빌드가 실패해 INVALID로 남은 같은 이름의 색인만
CONCURRENTLY 지우고 다시 만든다. 이미 유효한 색인은 그대로 둔다.
"""

from contextlib import contextmanager

import sqlalchemy as sa

from alembic import op

revision = "0045_current_known_at_index"
down_revision = "0044_export_prebuilt_pages"
branch_labels = None
depends_on = None

INDEX = "ix_weather_current_values_known_at_value"
TABLE = "weather_current_values"
# 같은 표의 0022와 같은 대기·실행 상한. 더 엄격한 호출자 설정은 유지한다.
LIMITS = (("statement_timeout", 900000), ("lock_timeout", 30000))


@contextmanager
def bounded_autocommit():
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        previous = dict(
            bind.execute(
                sa.text(
                    "SELECT name, setting::bigint FROM pg_settings "
                    "WHERE name IN ('statement_timeout','lock_timeout')"
                )
            ).all()
        )
        try:
            for name, maximum in LIMITS:
                value = min(previous[name] or maximum, maximum)
                bind.execute(
                    sa.text("SELECT set_config(:name,:value,false)"),
                    {"name": name, "value": f"{value}ms"},
                )
            yield bind
        finally:
            for name, value in previous.items():
                bind.execute(
                    sa.text("SELECT set_config(:name,:value,false)"),
                    {"name": name, "value": f"{value}ms"},
                )


def existing_index(bind):
    row = (
        bind.execute(
            sa.text("""
        SELECT i.indrelid=to_regclass(:table) AS own_table,
               a.amname,i.indisvalid,i.indisready,i.indisunique,i.indnkeyatts,i.indnatts,
               i.indoption::smallint[] AS options,
               i.indpred IS NULL AS no_predicate,i.indexprs IS NULL AS no_expression,
               ARRAY(SELECT pg_get_indexdef(c.oid,k,false)
                     FROM generate_series(1,i.indnkeyatts) k) AS keys,
               EXISTS(SELECT 1 FROM pg_stat_progress_create_index p
                      WHERE p.index_relid=c.oid) AS building
        FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid
        JOIN pg_am a ON a.oid=c.relam
        WHERE c.relname=:name AND c.relnamespace=(
            SELECT relnamespace FROM pg_class WHERE oid=to_regclass(:table)
        )
    """),
            {"table": TABLE, "name": INDEX},
        )
        .mappings()
        .one_or_none()
    )
    if row is not None and not (
        row["own_table"]
        and row["amname"] == "btree"
        and not row["indisunique"]
        and row["indnkeyatts"] == 2
        and row["indnatts"] == 2
        and row["no_predicate"]
        and row["no_expression"]
        and row["keys"] == ["known_at", "value_id"]
        and row["options"] == [0, 0]
    ):
        raise RuntimeError("current value known_at index 이름 또는 정의가 충돌합니다.")
    if row is not None and row["building"]:
        raise RuntimeError("current value known_at index 빌드가 진행 중입니다.")
    return row


def upgrade():
    with bounded_autocommit() as bind:
        row = existing_index(bind)
        if row is not None and row["indisvalid"] and row["indisready"]:
            return
        if row is not None:
            # 취소된 이 revision 소유 INVALID 빌드만 지우고 재시도한다.
            op.drop_index(INDEX, table_name=TABLE, postgresql_concurrently=True)
        op.create_index(INDEX, TABLE, ["known_at", "value_id"], postgresql_concurrently=True)
        row = existing_index(bind)
        if row is None or not (row["indisvalid"] and row["indisready"]):
            raise RuntimeError("current value known_at index가 valid/ready 상태가 아닙니다.")


def downgrade():
    with bounded_autocommit() as bind:
        if existing_index(bind) is not None:
            op.drop_index(INDEX, table_name=TABLE, postgresql_concurrently=True)
