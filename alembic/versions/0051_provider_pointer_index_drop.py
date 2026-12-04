"""포인터 표의 제공처 전용 색인 셋을 지운다(소유자 결정 2026-12-04).

지우는 색인(``weather_current_values``):

- ``ix_weather_current_values_provider_marker``(0022, 운영 약 2,230 MB)
- ``ix_weather_current_values_marker_provider_forecast``(0034, 약 1,440 MB)
- ``ix_weather_current_values_marker_provider_current``(0034, 약 118 MB)

근거(운영 읽기 전용 조회, 2026-12-03 odroid): 셋 다 ``idx_scan`` 0(통계는 적어도 24일 치)인데
유지로만 디스크 블록 3,530만 개를 읽었다(이 표 색인 읽기의 약 12%). 포인터 이동은 색인 열을
바꿔 HOT이 되지 못하고 조건에 맞는 모든 색인에 쓴다. 셋은 마커 metric(행의 약 22%)에만 걸린
부분 색인이라 색인 쓰기는 마커 행에서 8 → 6, 나머지 행은 5 → 5, 가중 평균 약 5.7 → 5.2다. 큰
이득은 I/O 쪽이다: 색인 블록 읽기 약 -13.6%, cache를 다투던 3.8 GB가 빠지고 vacuum의 색인 훑기가
약 -22%. 포인터 upsert 평균(594 ms)은 약 10% 나아질 것으로 본다(미측정).

이 색인들이 받치던 것은 ``markers?provider=``(제공처 필터 마커) 하나다. 쓰는 곳은 weather 관리
지도의 소스 필터뿐이고(Map·PinVi·concierge는 보내지 않는다), 소유자가 그 조회가 느려지는 것을
받아들였다. 조회는 남은 종류별 마커 부분 색인(``marker_current``·``marker_forecast``, INCLUDE
``provider``)으로 같은 결과를 내고, (위치, metric)의 그 종류 범위를 읽는다(시험 60개 위치
generic plan 360행 → 선택 제공처마다 최대 28,800행). 종류를 지정하지 않은 공개
``markers?provider=``도 같은 두 색인으로 관측·실황과 예보를 따로 찾는다
(``WeatherRepository.marker_values_many``).

``DROP INDEX CONCURRENTLY``는 이 표에 lock을 쥔 transaction(DB 전체 snapshot이 아니다)이 끝나기를
기다리고, 그 대기가 ``lock_timeout``(300초, 0048·0049와 같다)을 받는다. 잡는 SHARE UPDATE
EXCLUSIVE는 DML을 막지 않지만 autovacuum(1초 뒤 취소되어 진행분을 잃는다)·수동 VACUUM·REINDEX·
``pg_dump``와는 충돌한다. 그쪽이 300초 넘게 쥐면 실패하고, 아무것도 바뀌지 않았으므로 다시 돌리면
된다.

같은 이름에 다른 정의가 있거나 빌드가 진행 중이면 어느 방향으로도 손대지 않고 멈춘다. 기대
정의는 빈 임시 표에 같은 색인을 만들어 PostgreSQL이 펼친 모양으로 비교한다(0049와 같다). 같은
색인을 그 ``pg_get_indexdef``로 다시 만든 모양도 받아들인다 — PostgreSQL 16은 ``IN (...)`` 조건을
처음 만들 때와 다시 펼칠 때 형 변환 위치를 다르게 적는다(0034의 ``expected_predicates``).

downgrade는 원래 정의를 ``CREATE INDEX CONCURRENTLY``로 다시 짓고, 이 revision이 남긴 INVALID
빌드는 지우고 다시 짓는다. 운영 크기에서는 합 약 3.7 GB와 같은 양의 WAL이 들므로, 추정
필요량이 ``SMALL_REBUILD_BYTES``를 넘으면 운영자가 확인한 여유(``REBUILD_FREE_BYTES_ENV``)가
그 이상일 때만 짓는다(0050과 같은 방식).
"""

from __future__ import annotations

import os
import re
from contextlib import contextmanager

import sqlalchemy as sa

from alembic import op

revision = "0051_provider_pointer_index_drop"
down_revision = "0050_values_identity_drop"
branch_labels = None
depends_on = None

TABLE = "weather_current_values"
_METRICS = "metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY')"
_TAIL = "known_at DESC NULLS LAST, source_record_key DESC NULLS LAST, value_id DESC"
#: 이름 → (원래 정의, 크기 추정용 열 폭 목록). 0022·0034와 ORM이 쓰던 정의 그대로다.
INDEXES = {
    "ix_weather_current_values_provider_marker": (
        "(location_id, provider, metric_key, "
        "(CASE WHEN forecast_style IN ('observed', 'nowcast') THEN 0 ELSE 1 END), "
        f"{_TAIL}) WHERE {_METRICS}",
        ("location_id", "provider", "metric_key", "known_at", "source_record_key", "value_id"),
    ),
    "ix_weather_current_values_marker_provider_current": (
        f"(location_id, provider, metric_key, target_at DESC, {_TAIL}) "
        "INCLUDE (forecast_style, weather_domain, dataset_key) "
        f"WHERE {_METRICS} AND forecast_style IN ('observed', 'nowcast')",
        ("location_id", "provider", "metric_key", "target_at", "known_at", "source_record_key",
         "value_id", "forecast_style", "weather_domain", "dataset_key"),
    ),
    "ix_weather_current_values_marker_provider_forecast": (
        f"(location_id, provider, metric_key, target_at ASC, {_TAIL}) "
        "INCLUDE (forecast_style, weather_domain, dataset_key) "
        f"WHERE {_METRICS} AND forecast_style IN ('ultra_short', 'short', 'mid')",
        ("location_id", "provider", "metric_key", "target_at", "known_at", "source_record_key",
         "value_id", "forecast_style", "weather_domain", "dataset_key"),
    ),
}
#: CONCURRENTLY 문장의 lock 대기 상한(ms). 0048·0049와 같은 이유다.
CONCURRENT_LOCK_TIMEOUT_MS = 300_000
#: 이 이하의 추정 필요량(색인 + WAL)이면 여유 확인 없이 downgrade한다(개발·시험 DB).
SMALL_REBUILD_BYTES = 1 << 30
#: 운영자가 확인한 PG 데이터 볼륨 여유(바이트). 큰 downgrade는 이 값이 필요량 이상일 때만 한다.
REBUILD_FREE_BYTES_ENV = "KOR_TRAVEL_WEATHER_0051_DOWNGRADE_FREE_BYTES"


@contextmanager
def bounded_autocommit():
    # 0049와 같다. 더 엄격한 caller 한도는 유지하고, downgrade 재생성은 큰 표를 두 번 훑으므로
    # 문장 상한을 1시간까지 둔다.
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
    """이 블록의 CONCURRENTLY 문장만 ``CONCURRENT_LOCK_TIMEOUT_MS``까지 기다린다(0049와 같다)."""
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
    SELECT c.oid, i.indrelid = to_regclass(:table) AS own_table,
           a.amname, i.indisvalid, i.indisready, i.indisunique, i.indnkeyatts, i.indnatts,
           i.indoption::smallint[] AS options,
           pg_get_expr(i.indpred, i.indrelid) AS predicate, i.indexprs IS NULL AS no_expression,
           ARRAY(SELECT pg_get_indexdef(c.oid, k, false)
                 FROM generate_series(1, i.indnatts) k) AS columns,
           pg_get_indexdef(c.oid) AS definition, c.reltablespace, c.reloptions,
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
    "no_expression", "columns", "reltablespace", "reloptions", "normalized",
)


def _normalized(definition: str) -> str:
    """``pg_get_indexdef`` 전체에서 색인·표 이름만 지운 것. opclass·collation·WITH 등은 남는다."""
    return re.sub(r"^CREATE INDEX \S+ ON \S+ USING ", "CREATE INDEX _ ON _ USING ", definition)


def _shape(bind, table: str, name: str):
    row = bind.execute(_SHAPE, {"table": table, "name": name}).mappings().one_or_none()
    return None if row is None else {**row, "normalized": _normalized(row["definition"])}


def expected_shapes(bind, name: str) -> list[dict]:
    """빈 임시 표에 원래 정의와, 그 정의를 PostgreSQL이 다시 펼친 정의를 만들어 두 모양을 얻는다."""
    probe = f"ktw_probe_{TABLE}"
    again = f"{name[:55]}_again"
    bind.execute(sa.text(f"CREATE TEMP TABLE {probe} (LIKE {TABLE})"))
    try:
        bind.execute(sa.text(f"CREATE INDEX {name} ON {probe} {INDEXES[name][0]}"))
        first = _shape(bind, f"pg_temp.{probe}", name)
        regenerated = first["definition"].replace(
            f"CREATE INDEX {name} ON", f"CREATE INDEX {again} ON", 1,
        )
        bind.execute(sa.text(regenerated))
        second = _shape(bind, f"pg_temp.{probe}", again)
        return [{key: row[key] for key in _DEFINITION} for row in (first, second)]
    finally:
        bind.execute(sa.text(f"DROP TABLE {probe}"))


def existing_index(bind, name: str):
    """이 revision이 다루는 색인(정의가 원래와 같다)이면 그 행, 없으면 None. 아니면 멈춘다."""
    row = _shape(bind, TABLE, name)
    if row is None:
        return None
    if not row["own_table"] or (
        {key: row[key] for key in _DEFINITION} not in expected_shapes(bind, name)
    ):
        raise RuntimeError(f"{name} 이름 또는 정의가 충돌합니다: {row['definition']}")
    if row["building"]:
        raise RuntimeError(f"{name} 빌드가 진행 중입니다.")
    return row


def upgrade() -> None:
    with bounded_autocommit() as bind:
        # 셋을 모두 검산한 다음에만 지우기 시작한다.
        present = [name for name in INDEXES if existing_index(bind, name) is not None]
        with concurrent_wait(bind):
            for name in present:
                op.drop_index(name, table_name=TABLE, postgresql_concurrently=True, if_exists=True)


#: 다시 지을 색인 크기 추정: 부분 조건을 만족하는 행 수 × (색인 tuple header 8 + 열 평균 폭 합,
#: 8바이트 정렬 + line pointer 4) ÷ fillfactor 0.9. 통계가 없는 열은 16바이트로 본다.
_ESTIMATE = sa.text("""
    SELECT (greatest(c.reltuples, 0) * ((8 + coalesce((
                SELECT sum(coalesce(s.avg_width, 16)) FROM unnest(CAST(:columns AS text[])) col
                LEFT JOIN pg_stats s ON s.schemaname = n.nspname AND s.tablename = c.relname
                                    AND s.attname = col), 0) + 7) / 8 * 8 + 4) / 0.9)::bigint
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = to_regclass(:table)
""")


def estimate_rebuild_bytes(bind, names: list[str]) -> int:
    """``names``를 다시 지을 때의 색인 크기 추정(바이트). 부분 조건은 무시해 넉넉히 잡는다."""
    return sum(
        int(bind.execute(_ESTIMATE, {"table": TABLE, "columns": list(INDEXES[name][1])})
            .scalar_one() or 0)
        for name in names
    )


def require_rebuild_headroom(bind, names: list[str]) -> None:
    """큰 downgrade는 운영자가 확인한 디스크 여유가 필요량(색인 + WAL, 추정의 2배) 이상일 때만."""
    needed = 2 * estimate_rebuild_bytes(bind, names)
    if needed <= SMALL_REBUILD_BYTES:
        return
    raw = os.environ.get(REBUILD_FREE_BYTES_ENV, "").strip()
    free = int(raw) if raw.isdigit() else None
    if free is None or free < needed:
        raise RuntimeError(
            f"0051 downgrade는 {TABLE}에 색인 {len(names)}개를 다시 짓습니다(추정 색인+WAL "
            f"{needed:,} bytes). PG 데이터 볼륨 여유를 확인해(df -B1) {REBUILD_FREE_BYTES_ENV}에 "
            f"그 바이트 수를 주어야 합니다(현재 {raw or '없음'})."
        )


def downgrade() -> None:
    with bounded_autocommit() as bind:
        rows = {name: existing_index(bind, name) for name in INDEXES}
        todo = [
            name for name, row in rows.items()
            if row is None or not (row["indisvalid"] and row["indisready"])
        ]
        if not todo:
            return
        require_rebuild_headroom(bind, todo)
        with concurrent_wait(bind):
            for name in todo:
                if rows[name] is not None:
                    # 취소된 이 revision 소유 INVALID 빌드만 지우고 다시 짓는다.
                    op.drop_index(name, table_name=TABLE, postgresql_concurrently=True)
                op.execute(f"CREATE INDEX CONCURRENTLY {name} ON {TABLE} {INDEXES[name][0]}")
        for name in todo:
            row = existing_index(bind, name)
            if row is None or not (row["indisvalid"] and row["indisready"]):
                raise RuntimeError(f"{name}이 valid/ready 상태가 아닙니다.")
