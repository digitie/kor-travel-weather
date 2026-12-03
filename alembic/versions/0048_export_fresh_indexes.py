"""export fresh run 조회의 두 partial index, 쓰이지 않는 heartbeat index 제거.

``_fresh_run_window``(publisher sensor가 매 tick 부르는 조회)는 승격 후보가 남은 가장 최근
SUCCESS run 몇 개를 고른다. 운영(odroid, 2026-11-17~12-03)에서 21,545번 × 평균 534 ms였다.

- 후보 attempt는 ``ix_weather_export_attempts_pending``(preparing·sealed, 미게시)으로 찾았다.
  그 predicate는 ``status``와 ``published_at``이 서로 독립이라는 가정 아래 29만 행으로
  추정되어(실제 1,450행) bitmap heap scan(1 GB 표)과 그 비용 때문에 JIT 컴파일(호출당 234 ms)이
  붙었다. ``ix_weather_export_attempts_fresh``는 조회 조건 그대로의 partial index라 heap을
  읽지 않는다(index-only).
- run은 ``weather_sync_runs``를 seq scan했다(21,417번, 2억 4,880만 행). ``finished_at DESC,
  run_id DESC`` 순서의 SUCCESS partial index가 있으면 최신 run부터 위 index로 하나씩 확인하고
  ``LIMIT``에서 멈춘다.

대가: fresh 색인 predicate에 ``plan_closed_at``이 있어 계획을 닫는 UPDATE(하루 약 4만 번)는 그 행을
색인에 새로 넣어야 하므로 HOT이 되지 못한다. 조회 절감에 비해 작아 받아들인다.

``ix_weather_sync_runs_heartbeat``는 지운다. heartbeat 조건은 모두
``coalesce(heartbeat_at, started_at)``라 이 index를 쓸 수 없고(운영 idx_scan 0), 14.7천 행에
52 MB로 부풀었다. 무엇보다 heartbeat UPDATE(운영 175만 번)가 index 열을 바꾸므로 HOT update가
되지 못했다.

동시 빌드가 실패해 INVALID로 남은 같은 이름의 색인만 CONCURRENTLY 지우고 다시 만든다. 같은
이름에 다른 정의가 있으면 멈춘다. 기대 정의는 빈 임시 표에 같은 색인을 만들어 PostgreSQL이
펼친 모양 그대로 비교한다.
"""

from contextlib import contextmanager

import sqlalchemy as sa

from alembic import op

revision = "0048_export_fresh_indexes"
down_revision = "0047_sync_skips"
branch_labels = None
depends_on = None

ATTEMPTS = "weather_export_attempts"
RUNS = "weather_sync_runs"
FRESH_ATTEMPTS = "ix_weather_export_attempts_fresh"
RECENT_SUCCESS = "ix_weather_sync_runs_success_recent"
HEARTBEAT = "ix_weather_sync_runs_heartbeat"

#: (색인, 표, 열, predicate)
INDEXES = (
    (
        FRESH_ATTEMPTS, ATTEMPTS, ["run_id"],
        "status = 'preparing' AND published_at IS NULL AND plan_closed_at IS NOT NULL",
    ),
    (
        RECENT_SUCCESS, RUNS, [sa.text("finished_at DESC"), sa.text("run_id DESC")],
        "status = 'success' AND finished_at IS NOT NULL",
    ),
)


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
            for name, maximum in (("statement_timeout", 900000), ("lock_timeout", 5000)):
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


#: ``CREATE/DROP INDEX CONCURRENTLY``의 lock 대기 상한(ms). 동시 빌드는 마지막에 시작 전부터 열린
#: transaction이 모두 끝나기를 기다리는데(virtualxid), 그 대기도 ``lock_timeout``을 받는다. 수집·
#: export transaction은 문장 하나 300초까지 가므로 5초면 운영 수집 중에 거의 늘 INVALID로 끝나고,
#: 재실행도 처음부터 다시 지어 또 끝난다. 이 문장들이 잡는 SHARE UPDATE EXCLUSIVE는 DML을 막지
#: 않으므로 길게 기다려도 수집·읽기는 멈추지 않는다.
CONCURRENT_LOCK_TIMEOUT_MS = 300_000


@contextmanager
def concurrent_wait(bind):
    """이 블록의 CONCURRENTLY 문장만 ``CONCURRENT_LOCK_TIMEOUT_MS``까지 기다린다."""
    previous = bind.execute(sa.text("SELECT current_setting('lock_timeout')")).scalar_one()
    bind.execute(
        sa.text("SELECT set_config('lock_timeout', :value, false)"),
        {"value": f"{CONCURRENT_LOCK_TIMEOUT_MS}ms"},
    )
    try:
        yield
    finally:
        bind.execute(
            sa.text("SELECT set_config('lock_timeout', :value, false)"), {"value": previous},
        )


_SHAPE = sa.text("""
    SELECT i.indrelid = to_regclass(:table) AS own_table,
           a.amname, i.indisvalid, i.indisready, i.indisunique, i.indnkeyatts, i.indnatts,
           i.indoption::smallint[] AS options,
           pg_get_expr(i.indpred, i.indrelid) AS predicate, i.indexprs IS NULL AS no_expression,
           ARRAY(SELECT pg_get_indexdef(c.oid, k, false)
                 FROM generate_series(1, i.indnkeyatts) k) AS keys,
           EXISTS(SELECT 1 FROM pg_stat_progress_create_index p
                  WHERE p.index_relid = c.oid) AS building
    FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid
    JOIN pg_am a ON a.oid = c.relam
    WHERE c.relname = :name AND c.relnamespace = (
        SELECT relnamespace FROM pg_class WHERE oid = to_regclass(:table)
    )
""")

_DEFINITION = (
    "amname", "indisunique", "indnkeyatts", "indnatts", "options", "predicate",
    "no_expression", "keys",
)


def _shape(bind, name, table):
    return bind.execute(_SHAPE, {"table": table, "name": name}).mappings().one_or_none()


def expected_shape(bind, name, table, columns, predicate):
    """빈 임시 표에 같은 색인을 만들어 PostgreSQL이 펼친 정의를 얻는다."""
    probe = f"ktw_probe_{table}"
    bind.execute(sa.text(f"CREATE TEMP TABLE {probe} (LIKE {table})"))
    try:
        keys = ", ".join(str(column) for column in columns)
        bind.execute(sa.text(f"CREATE INDEX {name} ON {probe} ({keys}) WHERE {predicate}"))
        row = _shape(bind, name, f"pg_temp.{probe}")
        return {key: row[key] for key in _DEFINITION}
    finally:
        bind.execute(sa.text(f"DROP TABLE {probe}"))


def existing_index(bind, name, table, columns, predicate):
    row = _shape(bind, name, table)
    if row is None:
        return None
    expected = expected_shape(bind, name, table, columns, predicate)
    if not row["own_table"] or {key: row[key] for key in _DEFINITION} != expected:
        raise RuntimeError(f"{name} 이름 또는 정의가 충돌합니다.")
    if row["building"]:
        raise RuntimeError(f"{name} 빌드가 진행 중입니다.")
    return row


def upgrade():
    with bounded_autocommit() as bind:
        for name, table, columns, predicate in INDEXES:
            row = existing_index(bind, name, table, columns, predicate)
            if row is not None and row["indisvalid"] and row["indisready"]:
                continue
            with concurrent_wait(bind):
                if row is not None:
                    # 취소된 이 revision 소유 INVALID 빌드만 지우고 재시도한다.
                    op.drop_index(name, table_name=table, postgresql_concurrently=True)
                op.create_index(
                    name, table, columns, postgresql_where=sa.text(predicate),
                    postgresql_concurrently=True,
                )
            row = existing_index(bind, name, table, columns, predicate)
            if row is None or not (row["indisvalid"] and row["indisready"]):
                raise RuntimeError(f"{name}이 valid/ready 상태가 아닙니다.")
        with concurrent_wait(bind):
            op.drop_index(
                HEARTBEAT, table_name=RUNS, postgresql_concurrently=True, if_exists=True,
            )


def downgrade():
    with bounded_autocommit() as bind, concurrent_wait(bind):
        heartbeat = _shape(bind, HEARTBEAT, RUNS)
        if heartbeat is not None and not heartbeat["indisvalid"]:
            op.drop_index(HEARTBEAT, table_name=RUNS, postgresql_concurrently=True)
            heartbeat = None
        if heartbeat is None:
            op.create_index(HEARTBEAT, RUNS, ["heartbeat_at"], postgresql_concurrently=True)
        for name, table, columns, predicate in INDEXES:
            if existing_index(bind, name, table, columns, predicate) is not None:
                op.drop_index(name, table_name=table, postgresql_concurrently=True)
