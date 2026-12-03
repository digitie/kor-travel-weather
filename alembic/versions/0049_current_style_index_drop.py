"""운영에서 한 번도 읽히지 않은 ``ix_weather_current_values_location_style_target``을 지운다.

포인터 표(``weather_current_values``)는 수집 batch마다 행의 ``value_id``·``known_at``(색인 열)을 새
revision으로 옮기므로 UPDATE가 HOT이 되지 못하고, 그때마다 **모든 색인**에 새 항목을 쓴다.
2026-12-03 odroid: 색인 12개 합 20 GB(heap 1.9 GB, 740만 행, 호스트 RAM 7 GB), 포인터 upsert
77만 번 × 평균 587 ms = 456,000초(weather DB 문장 시간의 약 1/3). 단기예보 run 중 3분 표본에서
포인터 upsert가 DB 시간의 38%(행당 5.8 ms), fact COPY가 21%였다.

이 색인(0007, (위치, 형식, 대상 시각, value_id), 2.9 GB)은 ``idx_scan`` 0인데 유지 비용으로만
블록 2,798만 개를 디스크에서 읽었다(표 색인 읽기 합의 약 10%). 그 읽기는 이후 생긴
``location_current``·``marker_*``·``location_target`` 색인이 대신한다. 지우면 포인터 한 번 옮길 때의
색인 쓰기가 12 → 11이다.

``idx_scan`` 0인 색인은 셋 더 있다(``provider_marker``·``marker_provider_current``·
``marker_provider_forecast``, 합 3.7 GB). 공개 API ``provider`` 필터 마커의 시험 상한
(``test_provider_filter``·``test_marker_metric_batch_work``)을 지키는 색인이라 이 revision은 남긴다
— 지울지는 운영 runbook ``docs/runbooks/current-values-bloat.md``의 결정 항목이다.

``DROP INDEX CONCURRENTLY IF EXISTS``라 쓰기를 막지 않고 다시 실행해도 된다. downgrade는 같은
정의를 ``CREATE INDEX CONCURRENTLY``로 다시 만든다(INVALID로 남은 것은 지우고 다시 만든다).
"""

from contextlib import contextmanager

import sqlalchemy as sa

from alembic import op

revision = "0049_current_style_index_drop"
down_revision = "0048_export_fresh_indexes"
branch_labels = None
depends_on = None

TABLE = "weather_current_values"

#: 지울 색인과 downgrade가 다시 만들 정의(0007과 같은 글자).
DEFINITIONS = {
    "ix_weather_current_values_location_style_target": (
        "(location_id, forecast_style, target_at, value_id)"
    ),
}


@contextmanager
def bounded_autocommit():
    # 기존 concurrent-index migration과 같이 더 엄격한 caller 한도는 유지한다. downgrade의
    # 재생성은 740만 행 표를 두 번 훑으므로 문장 상한을 1시간까지 둔다.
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


def _state(bind, name):
    return bind.execute(
        sa.text(
            "SELECT i.indisvalid FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid "
            "WHERE c.relname = :name AND i.indrelid = to_regclass(:table)"
        ),
        {"name": name, "table": TABLE},
    ).scalar_one_or_none()


def upgrade():
    with bounded_autocommit():
        for name in DEFINITIONS:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")


def downgrade():
    with bounded_autocommit() as bind:
        for name in DEFINITIONS:
            valid = _state(bind, name)
            if valid is True:
                continue
            if valid is False:
                op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
            op.execute(f"CREATE INDEX CONCURRENTLY {name} ON {TABLE} {DEFINITIONS[name]}")
