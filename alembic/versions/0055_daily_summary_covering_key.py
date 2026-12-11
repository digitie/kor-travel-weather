"""일별 요약 기본키에 ``summary``를 실어 reader가 index-only scan으로 읽게 한다.

2026-11-17~12-11 odroid ``pg_stat_statements``: 요약 reader 문장(``location_id = ANY(...)`` + 날짜
범위, ``summary``만)이 149,733번 × 평균 143 ms = 21,456초, 호출당 약 288행에 블록 약 297개, cache
적중 59%. 표는 heap 235 MB에 약 12만 4천 행(행당 약 1.9 KB — 읽지 않는 ``hourly_winners`` 평균
1,080 B가 대부분)이고, 한 위치의 날짜·구간 행은 publisher가 그 구간 관측이 들어올 때마다 넣고 다시
써서 heap 곳곳에 흩어져 있다 — 행마다 heap page 하나를 읽었다.

``summary``는 모양이 고정된 작은 JSON이다(운영 표본 최대 418 B, btree 항목 상한 2,704 B). 기본키
``(location_id, date, slot) INCLUDE (summary)``이면 한 위치의 행들이 색인 leaf에 이어져 있어 묶음
하나가 leaf 몇 개로 끝난다. index-only scan은 visibility map에 기대므로 이 표의 autovacuum 문턱을
2%로 낮춘다(그 날 행을 여러 번 다시 쓰는 표다 — 기본 20%면 며칠에 한 번 vacuum된다).

배포: 표가 작아(운영 235 MB) 기본키를 다시 짓는 동안의 ACCESS EXCLUSIVE는 짧다. lock 대기는
migration 연결의 기본값(5초)이다. 뒤의 VACUUM은 visibility map을 바로 채운다(autocommit 블록).

downgrade는 원래 기본키와 표 설정으로 되돌린다.
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0055_daily_summary_covering_key"
down_revision = "0054_fact_index_trim"
branch_labels = None
depends_on = None

TABLE = "weather_daily_summaries"
PKEY = "weather_daily_summaries_pkey"


def upgrade() -> None:
    bind = op.get_bind()
    bind.execute(sa.text("SET LOCAL statement_timeout = 0"))
    bind.execute(sa.text("SET LOCAL maintenance_work_mem = '256MB'"))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} DROP CONSTRAINT {PKEY}, "
        f"ADD CONSTRAINT {PKEY} PRIMARY KEY (location_id, date, slot) INCLUDE (summary)"
    ))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} SET (autovacuum_vacuum_scale_factor = 0.02, "
        "autovacuum_vacuum_insert_scale_factor = 0.02)"
    ))
    with op.get_context().autocommit_block():
        op.get_bind().execute(sa.text(f"VACUUM (ANALYZE) {TABLE}"))


def downgrade() -> None:
    bind = op.get_bind()
    bind.execute(sa.text("SET LOCAL statement_timeout = 0"))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} DROP CONSTRAINT {PKEY}, "
        f"ADD CONSTRAINT {PKEY} PRIMARY KEY (location_id, date, slot)"
    ))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} RESET (autovacuum_vacuum_scale_factor, "
        "autovacuum_vacuum_insert_scale_factor)"
    ))
