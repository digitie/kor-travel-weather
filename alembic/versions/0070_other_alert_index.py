"""KMA 밖 특보만 담는 부분 색인을 현재값 표에 더한다.

특보구역이 없는 위치는 KMA 특보 가운데 한 행("적용 지역 미확인" 표식)만 쓰고, 다른 제공처의 특보는
그대로 읽는다. ``ix_weather_current_values_alert_lookup``만으로는 다른 제공처의 특보가 없다는 답을
얻으려고 위치마다 복제된 KMA 행을 모두 지나가야 했다. 새 색인에는 그 행이 없다.

색인은 ``CONCURRENTLY``로 짓는다(수집 쓰기를 막지 않는다). 시작 전에 열린 transaction을 기다리고 그
대기가 ``lock_timeout``을 받으므로 300초까지 둔다(0048·0056과 같다). 중간에 끊긴 빌드가 남긴 INVALID
색인은 지우고 다시 짓는다. 이전 이미지는 이 색인이 있어도 그대로 돈다(쓰지 않을 뿐이다).
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0070_other_alert_index"
down_revision = "0069_inventory_revision"
branch_labels = None
depends_on = None

NAME = "ix_weather_current_values_alert_other"
#: migration의 역사적 정의는 런타임 모델과 독립적으로 고정한다.
PREDICATE = (
    "(metric_key = 'ALERT' OR weather_domain ILIKE '%alert%' OR weather_domain ILIKE '%warning%'"
    " OR dataset_key ILIKE '%alert%' OR dataset_key ILIKE '%warning%')"
    " AND provider NOT IN ('kma', 'python-kma-api')"
)
LOCK_TIMEOUT_MS = 300_000


def _valid(bind) -> bool | None:
    """색인이 없으면 None, 있으면 valid·ready 여부."""
    return bind.execute(sa.text(
        "SELECT x.indisvalid AND x.indisready FROM pg_index x "
        "WHERE x.indexrelid = to_regclass(:name)"
    ), {"name": NAME}).scalar()


def _apply(*, build: bool) -> None:
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        previous = bind.execute(sa.text(
            "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')"
        )).one()
        bind.execute(sa.text("SET statement_timeout = 0"))
        bind.execute(sa.text(f"SET lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
        try:
            if build and _valid(bind):
                return
            bind.execute(sa.text(f"DROP INDEX CONCURRENTLY IF EXISTS {NAME}"))
            if build:
                bind.execute(sa.text(
                    f"CREATE INDEX CONCURRENTLY {NAME} ON weather_current_values"
                    f" (location_id, target_at DESC) WHERE {PREDICATE}"
                ))
                if not _valid(bind):
                    raise RuntimeError(f"{NAME}이 valid/ready 상태가 아닙니다.")
        finally:
            for name, value in zip(("statement_timeout", "lock_timeout"), previous, strict=True):
                bind.execute(sa.text("SELECT set_config(:name, :value, false)"),
                             {"name": name, "value": value})


def upgrade() -> None:
    _apply(build=True)


def downgrade() -> None:
    _apply(build=False)
