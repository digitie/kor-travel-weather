"""export publisher fresh 후보 색인에 ``attempt_id``를 더하고, artifact payload를 lz4로 압축한다.

**fresh 후보 색인** — 2026-11-17~12-11 odroid ``pg_stat_statements``: publisher의 fresh 후보 조회
(``publish_fresh_exports``)가 26,396번 × 평균 937 ms = 24,740초. 최근 run 2개의 후보 634행 전부에
소유권 판정(JSON)을 걸고 ``(finished_at, attempt_id)``로 정렬한 뒤 앞 128행만 썼다. 이제 run 하나씩
attempt_id 내림차순으로 걸어 ``limit``개를 채우면 멈추므로, run 안의 순서를 색인이 준다:
``ix_weather_export_attempts_fresh`` ``(run_id)``를 ``ix_weather_export_attempts_fresh_keys``
``(run_id, attempt_id)``(같은 partial predicate)로 바꾼다. run 창 조회(``_fresh_run_window``)는
앞 열 ``run_id``로 지금처럼 index-only다.

**artifact payload 압축** — ``weather_export_artifacts.payload``(평균 약 67만 B JSON Lines, 운영
표본 10.6배 압축)를 pglz에서 lz4로 바꾼다. 같은 운영 표본 400개(308 MB)로 로컬 PG 18에서 INSERT
p50 22.7 → 15.5 ms, 21행 압축 해제 8.9 → 4.1 ms, 저장 크기 30.5 → 26.1 MB. 기존 행은 다시 쓰지
않는다 — 이 표는 내용 주소(불변)라 GC가 지우고 새 artifact가 들어오면서(운영 약 1주) 바뀐다.
TOAST 값마다 압축 방식이 기록되어 두 방식이 섞여도 그대로 읽힌다.

배포: 색인은 ``CONCURRENTLY``로 짓고 지운다(SHARE UPDATE EXCLUSIVE — 수집·publisher 쓰기를 막지
않는다). 빌드는 시작 전에 열린 transaction을 기다리고 그 대기가 ``lock_timeout``을 받으므로
300초까지 둔다(0048과 같다). 새 색인이 먼저 생기고 옛 색인을 지우므로 그 사이에도 fresh 조회는
색인을 쓴다. 중간에 끊긴 빌드가 남긴 INVALID 새 색인은 지우고 다시 짓는다(멱등).
``SET COMPRESSION``은 catalog만 바꾸지만 표 ACCESS EXCLUSIVE를 잡는다 — 그 대기(한 번 최대 1.5초,
못 잡으면 2초 쉬고 다시, 5번까지) 동안 artifact 읽기·쓰기(export 페이지·publisher·GC)가 뒤에 줄 서
최대 1.5초씩 멈출 수 있으므로 조용한 창에서 돌린다. 다섯 번 모두 못 잡으면 이 revision만 실패하고
다시 migrate한다. 모두 autocommit이라 압축만 바뀌고 색인 빌드가 끊겨도
다시 돌리면 이어진다(멱등).

downgrade는 옛 색인을 다시 짓고 새 색인을 지우며 압축을 열 기본값(``DEFAULT``, 0056 전과 같이 명시
없음)으로 되돌린다(행은 다시 쓰지 않는다).
"""

from __future__ import annotations

import time

import sqlalchemy as sa

from alembic import op

revision = "0056_export_read_queries"
down_revision = "0055_daily_summary_covering_key"
branch_labels = None
depends_on = None

ATTEMPTS = "weather_export_attempts"
ARTIFACTS = "weather_export_artifacts"
#: migration의 역사적 정의는 런타임 모델과 독립적으로 고정한다.
PREDICATE = "status = 'preparing' AND published_at IS NULL AND plan_closed_at IS NOT NULL"
NEW_INDEX = "ix_weather_export_attempts_fresh_keys"
OLD_INDEX = "ix_weather_export_attempts_fresh"
CONCURRENT_LOCK_TIMEOUT_MS = 300_000
#: ``SET COMPRESSION``의 lock 대기 상한(ms)과 재시도. 기다리는 동안 그 뒤의 artifact 읽기·쓰기가
#: 줄 서므로 한 번은 짧게 기다리고, 못 잡으면 쉬었다가 다시 시도한다.
BRIEF_LOCK_TIMEOUT_MS = 1_500
BRIEF_LOCK_ATTEMPTS = 5
BRIEF_LOCK_PAUSE_SECONDS = 2.0


def _valid(bind, name: str) -> bool | None:
    """색인이 없으면 None, 있으면 valid·ready 여부."""
    return bind.execute(sa.text(
        "SELECT x.indisvalid AND x.indisready FROM pg_index x "
        "WHERE x.indexrelid = to_regclass(:name)"
    ), {"name": name}).scalar()


def _rebuild(bind, name: str, columns: str) -> None:
    """``name``이 valid가 아니면(없거나 끊긴 빌드) CONCURRENTLY로 새로 짓는다."""
    state = _valid(bind, name)
    if state:
        return
    if state is not None:
        bind.execute(sa.text(f"DROP INDEX CONCURRENTLY {name}"))
    bind.execute(sa.text(
        f"CREATE INDEX CONCURRENTLY {name} ON {ATTEMPTS} ({columns}) WHERE {PREDICATE}"
    ))
    if not _valid(bind, name):
        raise RuntimeError(f"{name}이 valid/ready 상태가 아닙니다.")


def _set_compression(bind, compression: str) -> None:
    for attempt in range(BRIEF_LOCK_ATTEMPTS):
        try:
            bind.execute(sa.text(
                f"ALTER TABLE {ARTIFACTS} ALTER COLUMN payload SET COMPRESSION {compression}"
            ))
            return
        except sa.exc.OperationalError as exc:
            # 55P03 lock_not_available만 다시 시도한다(autocommit이라 실패한 문장만 되돌아간다).
            if getattr(exc.orig, "sqlstate", None) != "55P03" or attempt + 1 == BRIEF_LOCK_ATTEMPTS:
                raise
            time.sleep(BRIEF_LOCK_PAUSE_SECONDS)


def _apply(*, compression: str, build: str, columns: str, drop: str) -> None:
    """모두 autocommit: 압축 방식(짧은 ACCESS EXCLUSIVE, 1.5초 대기 × 재시도) → 색인 교체."""
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        previous = bind.execute(sa.text(
            "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')"
        )).one()
        bind.execute(sa.text("SET statement_timeout = 0"))
        try:
            bind.execute(sa.text(f"SET lock_timeout = '{BRIEF_LOCK_TIMEOUT_MS}ms'"))
            _set_compression(bind, compression)
            bind.execute(sa.text(f"SET lock_timeout = '{CONCURRENT_LOCK_TIMEOUT_MS}ms'"))
            _rebuild(bind, build, columns)
            bind.execute(sa.text(f"DROP INDEX CONCURRENTLY IF EXISTS {drop}"))
        finally:
            for name, value in zip(("statement_timeout", "lock_timeout"), previous, strict=True):
                bind.execute(sa.text("SELECT set_config(:name, :value, false)"),
                             {"name": name, "value": value})


def upgrade() -> None:
    _apply(compression="lz4", build=NEW_INDEX, columns="run_id, attempt_id", drop=OLD_INDEX)


def downgrade() -> None:
    # 0056 전의 열 설정은 명시 방식 없음(``attcompression`` '',
    # ``default_toast_compression``을 따름)이다.
    _apply(compression="default", build=OLD_INDEX, columns="run_id", drop=NEW_INDEX)
