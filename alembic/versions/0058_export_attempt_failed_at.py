"""export attempt 퇴역 시각 ``failed_at``을 더한다(끝난 attempt 보존 정리, ADR-111).

끝난 attempt 보존 정리(7일)는 끝난 시각부터 센다. 게시는 ``published_at``이 있지만 퇴역(failed)은
시각이 없어 생성 시각을 썼고, 그러면 7일 넘게 미결이던 attempt가 퇴역하자마자 지워졌다.
퇴역 UPDATE가 이 열을 함께 채운다. 이미 퇴역한 행은 시각을 알 수 없어 NULL로 두고 정리는
생성 시각을 쓴다.

nullable 열 추가라 catalog만 바뀐다(ACCESS EXCLUSIVE는 잠깐 — 10초 안에 못 잡으면 실패하고 다시
migrate한다). 열은 색인되지 않아 퇴역 update의 HOT 여부를 바꾸지 않는다(퇴역은 ``pending``을 바꿔
원래 non-HOT이다).
"""

from __future__ import annotations

from alembic import op

revision = "0058_export_attempt_failed_at"
down_revision = "0057_export_attempt_hot"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '10s'")
    op.execute(
        "ALTER TABLE weather_export_attempts ADD COLUMN IF NOT EXISTS failed_at timestamptz"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '10s'")
    op.execute("ALTER TABLE weather_export_attempts DROP COLUMN IF EXISTS failed_at")
