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

배포: 분할 표의 부모 색인이라 ``CONCURRENTLY``를 쓸 수 없다. 새 색인은 파티션마다 단기예보 행을
읽어 짓고, 그동안 fact 쓰기를 막는다(SHARE lock). 운영 파티션 8개 × 단기예보 약 350만 행 — 수집을
drain한 창에서 돌린다. 한 transaction이라 실패하면 아무것도 바뀌지 않는다.

downgrade는 두 옛 색인을 다시 짓고 새 색인을 지운다.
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
NEW_INDEX = "ix_weather_values_short_forecast_valid"
OLD_RETENTION_INDEX = "ix_weather_values_short_forecast_retention"
LOCATION_TIME_INDEX = "ix_weather_values_location_time"


def _bound(bind) -> None:
    # 파티션마다 색인을 새로 짓는다. 문장 상한은 두지 않고(행 수에 비례), lock 대기는 30초까지.
    bind.execute(sa.text("SET LOCAL statement_timeout = 0"))
    bind.execute(sa.text("SET LOCAL lock_timeout = '30s'"))
    bind.execute(sa.text("SET LOCAL maintenance_work_mem = '256MB'"))


def upgrade() -> None:
    bind = op.get_bind()
    _bound(bind)
    bind.execute(sa.text(f"DROP INDEX IF EXISTS {OLD_RETENTION_INDEX}"))
    bind.execute(sa.text(f"DROP INDEX IF EXISTS {LOCATION_TIME_INDEX}"))
    bind.execute(sa.text(
        f"CREATE INDEX IF NOT EXISTS {NEW_INDEX} ON weather_values (valid_at) WHERE {PREDICATE}"
    ))


def downgrade() -> None:
    bind = op.get_bind()
    _bound(bind)
    bind.execute(sa.text(
        f"CREATE INDEX IF NOT EXISTS {OLD_RETENTION_INDEX} ON weather_values "
        f"(valid_at, known_at, value_id) WHERE {PREDICATE}"
    ))
    bind.execute(sa.text(
        f"CREATE INDEX IF NOT EXISTS {LOCATION_TIME_INDEX} ON weather_values "
        "(location_id, valid_at, observed_at)"
    ))
    bind.execute(sa.text(f"DROP INDEX IF EXISTS {NEW_INDEX}"))
