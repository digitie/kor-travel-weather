"""데이터셋마다 최근 수집 실행을 바로 찾는 색인을 더한다.

운영 개요와 데이터셋 신선도는 데이터셋마다 마지막 실행과 이어진 실패를 읽는다. ``started_at``만 담은
색인으로는 다른 데이터셋의 실행을 모두 지나가야 했고, 실행이 드문 데이터셋은 이력 끝까지 읽었다.

``0070``처럼 ``CONCURRENTLY``로 짓고, 끊긴 빌드가 남긴 INVALID 색인은 지우고 다시 짓는다.
이전 이미지는 이 색인이 있어도 그대로 돈다.
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0071_sync_run_dataset_index"
down_revision = "0070_other_alert_index"
branch_labels = None
depends_on = None

NAME = "ix_weather_sync_runs_dataset_started"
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
                    f"CREATE INDEX CONCURRENTLY {NAME} ON weather_sync_runs"
                    " (provider, dataset_key, started_at DESC, run_id DESC)"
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
