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

``summary``가 기본키 색인에 들어가므로 그 크기는 btree 항목 상한(2,704 B) 안이어야 한다 —
넘으면 upsert가 실패한다. writer는 ``export_daily.bounded_summary``로 2,000 B 안에 맞추고, CHECK
``ck_weather_daily_summaries_summary_size``가 DB에서도 지킨다(``NOT VALID``로 붙인 뒤 따로 검증
— 검증은 쓰기를 막지 않는다).

배포: 표가 작아(운영 235 MB) 기본키를 다시 짓는 동안의 ACCESS EXCLUSIVE는 짧다(그동안 요약
읽기·쓰기가 기다린다). migration마다 자기 transaction이라(``alembic/env.py``) lock 대기는 migration
연결의 기본값 5초다 — 못 잡으면 이 revision만 실패하고 다시 migrate한다. 뒤의 VACUUM은 visibility
map을 바로 채운다(autocommit 블록).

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
CHECK = "ck_weather_daily_summaries_summary_size"
#: ``export_daily.SUMMARY_MAX_BYTES``의 이 revision 시점 값(역사적 정의는 고정한다).
SUMMARY_MAX_BYTES = 2000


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
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT {CHECK} "
        f"CHECK (octet_length(summary::text) <= {SUMMARY_MAX_BYTES}) NOT VALID"
    ))
    with op.get_context().autocommit_block():
        autocommit = op.get_bind()
        autocommit.execute(sa.text("SET statement_timeout = 0"))
        autocommit.execute(sa.text(f"ALTER TABLE {TABLE} VALIDATE CONSTRAINT {CHECK}"))
        autocommit.execute(sa.text(f"VACUUM (ANALYZE) {TABLE}"))
        autocommit.execute(sa.text("RESET statement_timeout"))


def downgrade() -> None:
    bind = op.get_bind()
    bind.execute(sa.text("SET LOCAL statement_timeout = 0"))
    bind.execute(sa.text(f"ALTER TABLE {TABLE} DROP CONSTRAINT IF EXISTS {CHECK}"))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} DROP CONSTRAINT {PKEY}, "
        f"ADD CONSTRAINT {PKEY} PRIMARY KEY (location_id, date, slot)"
    ))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} RESET (autovacuum_vacuum_scale_factor, "
        "autovacuum_vacuum_insert_scale_factor)"
    ))
