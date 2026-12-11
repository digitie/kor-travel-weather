"""fact 표 색인 정리: 단기예보 행 정리 색인 → 좁은 보존 검사 색인, 위치·시각 색인 제거.

ADR-110: KMA 단기예보 fact를 행 단위로 지우던 정리 job을 걷어냈다(일별 partition DROP이 유일한
정리). 그 job의 keyset 색인 ``ix_weather_values_short_forecast_retention`` ``(valid_at, known_at,
value_id)``는 2026-12-11 odroid에서 파티션마다 약 400 MB(fact 색인 중 기본키 다음으로 컸다)이고
fact ``COPY``마다 단기예보 행 수만큼 쓰였다. 남는 쓰임은 야간 partition 정리의 "그 날에 지나지 않은
단기예보가 남았나" 검사 하나다 — 대상 시각 하나의 부분 색인
``ix_weather_values_short_forecast_valid``로 충분하다(같은 값이 많아 btree 중복 제거로 작다).

``ix_weather_values_location_time`` ``(location_id, valid_at, observed_at)``은 같은 날 파티션마다
``idx_scan`` 1~36(파티션이 살아 있는 8일 동안)이었고 약 60 MB였다. 위치만으로 찾는
조회(``has_values`` 등)는 ``ix_weather_values_location_target_known``의 앞 열로 똑같이 읽는다.

배포: 읽기·쓰기를 세우지 않는다. 분할 표 부모 색인에는 ``CONCURRENTLY``를 쓸 수 없으므로

1. 부모에 ``ON ONLY``로 빈(무효) 색인을 만든다(부모 표만 잠깐 잠근다),
2. 파티션마다 ``CREATE INDEX CONCURRENTLY``로 짓고(SHARE UPDATE EXCLUSIVE — 읽기·쓰기를 막지 않는다)
   ``ALTER INDEX ... ATTACH PARTITION``으로 붙인다(마지막 파티션이 붙으면 부모 색인이 유효해진다),
3. 두 옛 색인을 따로 지운다. 분할 표 부모 색인 DROP은 표 트리 전체의 ACCESS EXCLUSIVE를 잡지만
   색인 파일 unlink뿐이라 짧다(0053과 같다). lock 대기는 5초까지 — 못 잡으면 다시 migrate한다.

모두 autocommit이다. CONCURRENTLY 빌드는 시작 전에 열린 transaction이 끝나기를 기다리고 그
대기가 ``lock_timeout``을 받으므로 300초까지 둔다(0049와 같다). 중간에 끊기면 남은 무효 파티션
색인을 지우고 다시 짓는다(멱등).

downgrade는 옛 두 색인을 부모 색인으로 다시 짓고(파티션마다 행을 읽는 동안 fact 쓰기를 막는다)
새 색인을 지운다.
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0054_fact_index_trim"
down_revision = "0053_values_dataset_metric_drop"
branch_labels = None
depends_on = None

#: migration의 역사적 정의는 런타임 정책 상수와 독립적으로 고정한다(0020과 같다).
PREDICATE = (
    "provider = 'python-kma-api' AND dataset_key = 'kma_short_forecast' "
    "AND weather_domain = 'kma_short_forecast' AND forecast_style = 'short' "
    "AND valid_at IS NOT NULL"
)
TABLE = "weather_values"
NEW_INDEX = "ix_weather_values_short_forecast_valid"
OLD_RETENTION_INDEX = "ix_weather_values_short_forecast_retention"
LOCATION_TIME_INDEX = "ix_weather_values_location_time"
#: CONCURRENTLY 문장의 lock 대기 상한(ms). 0049의 ``CONCURRENT_LOCK_TIMEOUT_MS``와 같은 이유다.
CONCURRENT_LOCK_TIMEOUT_MS = 300_000
#: 부모 색인 생성·ATTACH·DROP의 lock 대기 상한(ms). migration 연결 기본값과 같다.
BRIEF_LOCK_TIMEOUT_MS = 5_000


def child_index_name(partition: str) -> str:
    """파티션 색인 이름. 63자 상한 안이다(``weather_values_default_short_valid_idx``)."""
    return f"{partition}_short_valid_idx"


def _partitions(bind) -> list[str]:
    return list(bind.execute(sa.text(
        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        "WHERE i.inhparent = to_regclass(:table) ORDER BY c.relname"
    ), {"table": TABLE}).scalars())


def _attached(bind, partition: str) -> bool:
    """파티션에 이미 ``NEW_INDEX``의 자식 색인이 붙어 있는가."""
    return bool(bind.execute(sa.text(
        "SELECT EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_index x ON x.indexrelid = i.inhrelid "
        "WHERE i.inhparent = to_regclass(:parent) AND x.indrelid = to_regclass(:partition))"
    ), {"parent": NEW_INDEX, "partition": partition}).scalar())


def _index_state(bind, name: str) -> bool | None:
    """색인이 없으면 None, 있으면 ``indisvalid``."""
    return bind.execute(sa.text(
        "SELECT x.indisvalid FROM pg_index x WHERE x.indexrelid = to_regclass(:name)"
    ), {"name": name}).scalar()


def upgrade() -> None:
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        bind.execute(sa.text("SET statement_timeout = 0"))
        bind.execute(sa.text(f"SET lock_timeout = '{BRIEF_LOCK_TIMEOUT_MS}ms'"))
        bind.execute(sa.text(
            f"CREATE INDEX IF NOT EXISTS {NEW_INDEX} ON ONLY {TABLE} (valid_at) WHERE {PREDICATE}"
        ))
        for partition in _partitions(bind):
            if _attached(bind, partition):
                continue
            child = child_index_name(partition)
            if _index_state(bind, child) is False:
                # 앞 실행이 남긴 무효 CONCURRENTLY 빌드.
                bind.execute(sa.text(f"SET lock_timeout = '{CONCURRENT_LOCK_TIMEOUT_MS}ms'"))
                bind.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{child}"'))
            bind.execute(sa.text(f"SET lock_timeout = '{CONCURRENT_LOCK_TIMEOUT_MS}ms'"))
            bind.execute(sa.text(
                f'CREATE INDEX CONCURRENTLY IF NOT EXISTS "{child}" ON "{partition}" (valid_at) '
                f"WHERE {PREDICATE}"
            ))
            bind.execute(sa.text(f"SET lock_timeout = '{BRIEF_LOCK_TIMEOUT_MS}ms'"))
            bind.execute(sa.text(f'ALTER INDEX {NEW_INDEX} ATTACH PARTITION "{child}"'))
        if _index_state(bind, NEW_INDEX) is not True:
            raise RuntimeError(f"{NEW_INDEX}가 모든 파티션에 붙지 않았습니다. 다시 migrate합니다.")
        # 옛 색인은 새 색인이 유효해진 뒤에만 지운다. 문장마다 자기 transaction이다
        # (짧은 ACCESS EXCLUSIVE).
        bind.execute(sa.text(f"DROP INDEX IF EXISTS {OLD_RETENTION_INDEX}"))
        bind.execute(sa.text(f"DROP INDEX IF EXISTS {LOCATION_TIME_INDEX}"))
        bind.execute(sa.text("RESET lock_timeout"))
        bind.execute(sa.text("RESET statement_timeout"))


def downgrade() -> None:
    bind = op.get_bind()
    bind.execute(sa.text("SET LOCAL statement_timeout = 0"))
    bind.execute(sa.text("SET LOCAL lock_timeout = '30s'"))
    bind.execute(sa.text("SET LOCAL maintenance_work_mem = '256MB'"))
    bind.execute(sa.text(
        f"CREATE INDEX IF NOT EXISTS {OLD_RETENTION_INDEX} ON {TABLE} "
        f"(valid_at, known_at, value_id) WHERE {PREDICATE}"
    ))
    bind.execute(sa.text(
        f"CREATE INDEX IF NOT EXISTS {LOCATION_TIME_INDEX} ON {TABLE} "
        "(location_id, valid_at, observed_at)"
    ))
    bind.execute(sa.text(f"DROP INDEX IF EXISTS {NEW_INDEX}"))
