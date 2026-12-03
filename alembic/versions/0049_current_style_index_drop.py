"""운영에서 한 번도 읽히지 않은 ``ix_weather_current_values_location_style_target``을 지운다.

포인터 표(``weather_current_values``)는 수집 batch마다 행의 ``value_id``·``known_at``(색인 열)을 새
revision으로 옮기므로 UPDATE가 HOT이 되지 못하고, 그때마다 **모든 색인**에 새 항목을 쓴다.
2026-12-03 odroid: 색인 12개 합 20 GB(heap 1.9 GB, 750만 행, 호스트 RAM 7 GB), 포인터 upsert
77만 번 × 평균 587 ms = 456,000초(weather DB 문장 시간의 약 1/3). 단기예보 run 중 3분 표본에서
포인터 upsert가 DB 시간의 38%(행당 5.8 ms), fact COPY가 21%였다.

근거(운영 읽기 전용 조회, 2026-12-03):

- 이 색인(0007, ``(location_id, forecast_style, target_at, value_id)``)은 2,935 MB다.
- ``pg_stat_user_indexes.idx_scan`` 0, ``last_idx_scan`` NULL,
  ``pg_stat_database.stats_reset`` NULL. 표는 2026-10-14에 만들어졌고 PG는 2026-11-09에
  다시 시작했다 — 통계는 적어도 24일 치다.
- ``pg_stat_statements``(16일)에 이 색인 모양을 쓸 조회가 없다. 유지 비용으로만 디스크 블록
  2,798만 개를 읽었다(이 표 색인 읽기 합의 약 10%).
- ``(location_id, forecast_style)`` prefix로 거르는 조회는 둘이다 —
  ``WeatherRepository._catalog_values_exist``(위치 목록의 종류 필터 EXISTS)와 ``timeline``의
  종류 필터(``_current_value_models_many``). 둘 다 이 색인 없이 ``location_current``·
  ``location_target``으로 위치 단위 범위를 읽는다(``tests/test_current_style_index_drop.py``의
  계획 비교).

지우면 포인터 한 번 옮길 때의 색인 쓰기가 12 → 11이다.

``idx_scan`` 0인 색인은 셋 더 있다(``provider_marker``·``marker_provider_current``·
``marker_provider_forecast``, 합 3.7 GB). 공개 API ``provider`` 필터 마커의 시험 상한
(``test_provider_filter``·``test_marker_metric_batch_work``)을 지키는 색인이라 이 revision은 남긴다
— 지울지는 운영 runbook ``docs/runbooks/current-values-bloat.md``의 결정 항목이다.

같은 이름에 다른 정의가 있거나 빌드가 진행 중이면 어느 방향으로도 손대지 않고 멈춘다. 기대
정의는 빈 임시 표에 같은 색인을 만들어 PostgreSQL이 펼친 모양 그대로 비교한다(0048과 같다).
CONCURRENTLY 문장의 lock 대기는 300초다: 이 문장들도 시작 전부터 열린 transaction이 끝나기를
기다리고(virtualxid) 그 대기가 ``lock_timeout``을 받는다. 잡는 lock(SHARE UPDATE EXCLUSIVE)은
DML을 막지 않는다. downgrade는 0007 정의를 ``CREATE INDEX CONCURRENTLY``로 다시 만들고, 이
revision이 남긴 INVALID 빌드는 지우고 다시 만든다.
"""

from contextlib import contextmanager

import sqlalchemy as sa

from alembic import op

revision = "0049_current_style_index_drop"
down_revision = "0048_export_fresh_indexes"
branch_labels = None
depends_on = None

TABLE = "weather_current_values"
INDEX = "ix_weather_current_values_location_style_target"
#: downgrade가 다시 만들 정의(0007과 같은 열).
COLUMNS = "(location_id, forecast_style, target_at, value_id)"
#: CONCURRENTLY 문장의 lock 대기 상한(ms). 0048의 ``CONCURRENT_LOCK_TIMEOUT_MS``와 같은 이유다.
CONCURRENT_LOCK_TIMEOUT_MS = 300_000


@contextmanager
def bounded_autocommit():
    # 기존 concurrent-index migration과 같이 더 엄격한 caller 한도는 유지한다. downgrade의
    # 재생성은 750만 행 표를 두 번 훑으므로 문장 상한을 1시간까지 둔다.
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
            for name, maximum in (("statement_timeout", 3600000), ("lock_timeout", 5000)):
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


def _shape(bind, table):
    return bind.execute(_SHAPE, {"table": table, "name": INDEX}).mappings().one_or_none()


def expected_shape(bind):
    """빈 임시 표에 0007 정의를 만들어 PostgreSQL이 펼친 모양을 얻는다."""
    probe = f"ktw_probe_{TABLE}"
    bind.execute(sa.text(f"CREATE TEMP TABLE {probe} (LIKE {TABLE})"))
    try:
        bind.execute(sa.text(f"CREATE INDEX {INDEX} ON {probe} {COLUMNS}"))
        row = _shape(bind, f"pg_temp.{probe}")
        return {key: row[key] for key in _DEFINITION}
    finally:
        bind.execute(sa.text(f"DROP TABLE {probe}"))


def existing_index(bind):
    """이 revision이 다루는 색인(정의가 0007과 같다)이면 그 행, 없으면 None. 아니면 멈춘다."""
    row = _shape(bind, TABLE)
    if row is None:
        return None
    if not row["own_table"] or {key: row[key] for key in _DEFINITION} != expected_shape(bind):
        raise RuntimeError(f"{INDEX} 이름 또는 정의가 충돌합니다.")
    if row["building"]:
        raise RuntimeError(f"{INDEX} 빌드가 진행 중입니다.")
    return row


def upgrade():
    with bounded_autocommit() as bind:
        if existing_index(bind) is None:
            return
        with concurrent_wait(bind):
            op.drop_index(INDEX, table_name=TABLE, postgresql_concurrently=True, if_exists=True)


def downgrade():
    with bounded_autocommit() as bind:
        row = existing_index(bind)
        if row is not None and row["indisvalid"] and row["indisready"]:
            return
        with concurrent_wait(bind):
            if row is not None:
                # 취소된 이 revision 소유 INVALID 빌드만 지우고 다시 만든다.
                op.drop_index(INDEX, table_name=TABLE, postgresql_concurrently=True)
            op.execute(f"CREATE INDEX CONCURRENTLY {INDEX} ON {TABLE} {COLUMNS}")
        row = existing_index(bind)
        if row is None or not (row["indisvalid"] and row["indisready"]):
            raise RuntimeError(f"{INDEX}이 valid/ready 상태가 아닙니다.")
