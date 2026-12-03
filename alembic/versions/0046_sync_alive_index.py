"""수집 정지 경보의 마지막 살아 있는 run 시작 조회용 partial index.

API metrics가 scrape(30초)마다 켜진 정규 수집 pair마다
``status IN ('success','partial')``인 가장 최근 ``started_at`` 한 행을 읽는다. 기존 성공
index(0043)는 ``status='success'``·``finished_at``이라 partial과 시작 시각을 읽지 못한다.
동시 빌드가 실패해 INVALID로 남은 같은 이름의 색인만 CONCURRENTLY 지우고 다시 만든다.
"""

import re
from contextlib import contextmanager

import sqlalchemy as sa

from alembic import op

revision = "0046_sync_alive_index"
down_revision = "0045_current_known_at_index"
branch_labels = None
depends_on = None

INDEX = "ix_weather_sync_runs_alive_started"
TABLE = "weather_sync_runs"


@contextmanager
def bounded_autocommit():
    # 기존 concurrent-index migration과 같이 더 엄격한 caller 한도는 유지한다.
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
            for name, maximum in (("statement_timeout", 180000), ("lock_timeout", 5000)):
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


#: PostgreSQL이 ``status IN ('success', 'partial')``을 펼친 형태(공백 제거), 예:
#: ``((status)::text=ANY((ARRAY['success'::charactervarying,...])::text[]))``.
_ANY_ARRAY = re.compile(
    r"^\(\(status\)::text=ANY\(\(?ARRAY\[(?P<items>[^\]]*)\]\)?(?:::text\[\])?\)\)$"
)
_LITERAL = re.compile(r"^'(?P<value>[a-z_]+)'(?:::[a-z]+)?$")
ALIVE_STATUSES = frozenset({"success", "partial"})


def alive_predicate(predicate):
    """색인 조건이 정확히 ``status IN ('success', 'partial')``인가(다른 상태가 끼면 아니다)."""
    if not predicate:
        return False
    match = _ANY_ARRAY.match(predicate.replace(" ", ""))
    if match is None:
        return False
    values = []
    for item in match.group("items").split(","):
        literal = _LITERAL.match(item)
        if literal is None:
            return False
        values.append(literal.group("value"))
    return len(values) == len(ALIVE_STATUSES) and set(values) == ALIVE_STATUSES


def existing_index(bind):
    row = (
        bind.execute(
            sa.text("""
        SELECT i.indrelid=to_regclass(:table) AS own_table,
               a.amname,i.indisvalid,i.indisready,i.indisunique,i.indnkeyatts,i.indnatts,
               i.indoption::smallint[] AS options,
               pg_get_expr(i.indpred,i.indrelid) AS predicate,i.indexprs IS NULL AS no_expression,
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
        and row["indnkeyatts"] == 3
        and row["indnatts"] == 3
        and alive_predicate(row["predicate"])
        and row["no_expression"]
        and row["keys"] == ["provider", "dataset_key", "started_at"]
        and row["options"] == [0, 0, 3]
    ):
        raise RuntimeError("sync alive index 이름 또는 정의가 충돌합니다.")
    if row is not None and row["building"]:
        raise RuntimeError("sync alive index 빌드가 진행 중입니다.")
    return row


def upgrade():
    with bounded_autocommit() as bind:
        row = existing_index(bind)
        if row is not None and row["indisvalid"] and row["indisready"]:
            return
        if row is not None:
            # 취소된 이 revision 소유 INVALID 빌드만 지우고 재시도한다.
            op.drop_index(INDEX, table_name=TABLE, postgresql_concurrently=True)
        op.create_index(
            INDEX, TABLE, ["provider", "dataset_key", sa.text("started_at DESC")],
            postgresql_where=sa.text("status IN ('success', 'partial')"),
            postgresql_concurrently=True,
        )
        row = existing_index(bind)
        if row is None or not (row["indisvalid"] and row["indisready"]):
            raise RuntimeError("sync alive index가 valid/ready 상태가 아닙니다.")


def downgrade():
    with bounded_autocommit() as bind:
        if existing_index(bind) is not None:
            op.drop_index(INDEX, table_name=TABLE, postgresql_concurrently=True)
