"""``weather_values``의 ``uq_weather_values_identity``를 지운다(ADR-108).

중복은 기본키가 막는다. 근거(운영 읽기 전용 조회, 2026-12-02~03 odroid):

- 일별 파티션마다 가장 큰 색인이다(2026-12-02 파티션 1.38 GB, 파티션 색인
  합의 약 절반).
- 모든 파티션에서 ``idx_scan`` 0이다. 읽는 조회가 없고 fact ``COPY``(단기예보
  run DB 시간의 약 21%)마다 쓰기만 한다.

기본키 ``(value_id, known_at)``가 같은 중복을 이미 막는다. ``value_id``는 같은
identity 열 ``(location_id, provider, dataset_key, weather_domain,
forecast_style, metric_key, target_at, source_record_key)``의 sha256
(``WeatherValue.identity_key``)이고, fact를 쓰는 길은 ``_resolve_fact_session``
하나뿐이며 그 길은 hash에 넣은 값과 같은 값을 열에 저장한다. 행은 trigger로
UPDATE가 막혀 열과 ``value_id``가 나중에 어긋나지 않는다. 그래서 identity 열이
같은 두 행은 ``value_id``도 같고, ``known_at``까지 같으면 기본키가 거부한다. 이
unique는 그 위에 아무것도 더 막지 않는다. 동치 논증과 규칙 예외는
``docs/adr/108-fact-identity-by-hash-key.md``.

## 잠금

분할 표의 unique는 부모 색인에 파티션 색인이 붙은 모양이라 파티션 쪽만
``DROP INDEX CONCURRENTLY``할 수 없다(붙은 색인은 부모와 함께만 지워진다).
``ALTER TABLE weather_values DROP CONSTRAINT``가 부모와 모든 파티션의 ACCESS
EXCLUSIVE를 잡는다. 잡은 뒤의 일은 catalog 삭제뿐이라 짧다(파일은 commit 때
지운다).

그 lock을 기다리는 동안 뒤에 온 reader도 줄을 서므로, 시도마다
``BRIEF_DDL_LOCK_TIMEOUT_MS``(400 ms)만 기다리고 지면 rollback 뒤 잠깐 쉬었다가
다시 한다(``partitions.lock_table``의 brief — 막은 것이 autovacuum뿐이면 그때만
길게 기다린다). 전체 재시도 상한은 ``LOCK_RETRY_SECONDS``(300초, 0048·0049의
CONCURRENTLY 대기와 같은 크기)다. 넘으면 아무것도 바꾸지 않은 채 실패하고 그대로
다시 ``upgrade head``하면 된다. 이 문장은 fact 표만 잠그고 다른 표 lock을 쥐지
않으므로(외래키는 기본키를 가리킨다) 수집과 lock 순서가 엇갈릴 일이 없다.
alembic의 바깥 transaction은 ``autocommit_block``으로 먼저 끝내 앞 revision이 쥔
lock을 이 연결이 기다리지 않게 한다.

파티션은 늘 ``CREATE TABLE ... PARTITION OF weather_values``로 만들어 부모의
색인만 복제하므로(``partitions.ensure_partitions``·``ensure_forward_partitions``·
``ensure_default_partition``), 부모에서 지우면 이후 파티션에도 생기지 않는다.
이미 떼어 내어 지우기를 기다리는 표(``DETACH``된 파티션)는 자기 사본을 가진 채
표째 지워진다.

## 모양 검사

같은 이름의 제약이 다른 정의(열·종류·표)이거나 같은 이름의 다른 relation이
있으면 어느 방향으로도 손대지 않고 멈춘다. 기본키가 ``(value_id, known_at)``가
아니면 upgrade는 지우지 않는다 — 그 기본키가 이 삭제의 전제다.

## downgrade

다시 만드는 일은 운영 크기에서 무겁다(파티션마다 약 1.4 GB, 합은 디스크 여유를
넘을 수 있다). 수집을 막지 않게 파티션마다 ``CREATE UNIQUE INDEX CONCURRENTLY``
→ ``ADD CONSTRAINT ... USING INDEX``로 붙이고, 마지막에 부모에
``ADD CONSTRAINT``를 하면 PostgreSQL이 파티션의 같은 제약을 찾아 붙인다(새로
짓지 않는다). 그 사이 새로 생긴 파티션만 부모 문장이 짓는다(아직 비어 있다).
중단돼 남은 INVALID 빌드는 지우고 다시 짓는다.
"""

from __future__ import annotations

import time
from contextlib import contextmanager

import sqlalchemy as sa
from sqlalchemy.exc import OperationalError

from alembic import op
from kortravelweather.partitions import (
    BRIEF_DDL_LOCK_TIMEOUT_MS,
    VALUES_TABLE,
    existing_partitions,
    is_lock_conflict,
    lock_table,
    set_ddl_timeouts,
)

revision = "0050_values_identity_drop"
down_revision = "0049_current_style_index_drop"
branch_labels = None
depends_on = None

CONSTRAINT = "uq_weather_values_identity"
PRIMARY_KEY = "weather_values_pkey"
#: PostgreSQL이 펼친 두 제약 정의(``pg_get_constraintdef``). 0015가 만든 모양이다.
IDENTITY_DEFINITION = (
    "UNIQUE (location_id, provider, dataset_key, weather_domain, forecast_style, metric_key, "
    "target_at, source_record_key, known_at)"
)
PRIMARY_KEY_DEFINITION = "PRIMARY KEY (value_id, known_at)"
IDENTITY_COLUMNS = (
    "(location_id, provider, dataset_key, weather_domain, forecast_style, metric_key, "
    "target_at, source_record_key, known_at)"
)
#: 표 lock을 다시 시도하는 전체 상한(초). 0048·0049의 ``CONCURRENT_LOCK_TIMEOUT_MS``와 같은 크기다.
LOCK_RETRY_SECONDS = 300.0
#: 진 시도 뒤 쉬는 시간(초). 시도마다 뒤에 온 reader가 최대 400 ms 줄을 서므로 너무 잦지 않게 둔다.
LOCK_RETRY_PAUSE_SECONDS = 2.0
#: downgrade의 CONCURRENTLY 문장 lock 대기(ms). 0048·0049와 같다.
CONCURRENT_LOCK_TIMEOUT_MS = 300_000
#: downgrade의 파티션 색인 빌드 문장 상한. 운영 파티션 하나(약 1.4 GB 색인)를 짓는 시간.
BUILD_STATEMENT_TIMEOUT = "3600s"

_CONSTRAINT_SHAPE = sa.text("""
    SELECT con.contype, con.conrelid = to_regclass(:table) AS own_table,
           pg_get_constraintdef(con.oid) AS definition
    FROM pg_constraint con
    WHERE con.conname = :name
      AND con.connamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass(:table))
""")

_RELATION_NAMED = sa.text("""
    SELECT 1 FROM pg_class
    WHERE relname = :name
      AND relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass(:table))
""")

_CHILD_CONSTRAINT = sa.text("""
    SELECT conname FROM pg_constraint
    WHERE conrelid = to_regclass(:partition) AND contype = 'u'
      AND pg_get_constraintdef(oid) = :definition
""")

_INDEX_STATE = sa.text("""
    SELECT i.indisvalid AND i.indisready AS usable, i.indisunique,
           i.indrelid = to_regclass(:partition) AS own_table, pg_get_indexdef(c.oid) AS definition,
           EXISTS(SELECT 1 FROM pg_stat_progress_create_index p
                  WHERE p.index_relid = c.oid) AS building
    FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid
    WHERE c.oid = to_regclass(:name)
""")


def _constraint(bind, name: str, table: str = VALUES_TABLE):
    return bind.execute(_CONSTRAINT_SHAPE, {"table": table, "name": name}).mappings().one_or_none()


def identity_constraint(bind) -> bool:
    """이 revision이 다루는 제약이 있으면 True, 없으면 False. 모양이 다르면 멈춘다."""
    row = _constraint(bind, CONSTRAINT)
    if row is None:
        if bind.execute(_RELATION_NAMED, {"table": VALUES_TABLE, "name": CONSTRAINT}).first():
            raise RuntimeError(f"{CONSTRAINT} 이름의 다른 relation이 있어 충돌합니다.")
        return False
    if row["contype"] != "u" or not row["own_table"] or row["definition"] != IDENTITY_DEFINITION:
        raise RuntimeError(f"{CONSTRAINT} 이름 또는 정의가 충돌합니다: {row['definition']}")
    return True


def require_hash_primary_key(bind) -> None:
    """이 삭제의 전제: 기본키가 ``(value_id, known_at)``다."""
    row = _constraint(bind, PRIMARY_KEY)
    if row is None or row["contype"] != "p" or not row["own_table"] or (
        row["definition"] != PRIMARY_KEY_DEFINITION
    ):
        found = None if row is None else row["definition"]
        raise RuntimeError(
            f"{PRIMARY_KEY}가 {PRIMARY_KEY_DEFINITION}가 아니라 지우지 않습니다: {found}"
        )


@contextmanager
def _session_settings(bind, **settings: str):
    """autocommit 연결의 세션 설정을 잠시 바꾸고 되돌린다(0049 ``concurrent_wait``와 같다)."""
    previous = {
        name: bind.execute(sa.text("SELECT current_setting(:name)"), {"name": name}).scalar_one()
        for name in settings
    }
    try:
        for name, value in settings.items():
            bind.execute(sa.text("SELECT set_config(:name, :value, false)"),
                         {"name": name, "value": value})
        yield
    finally:
        for name, value in previous.items():
            bind.execute(sa.text("SELECT set_config(:name, :value, false)"),
                         {"name": name, "value": value})


def under_table_lock(bind, table: str, work):
    """``table``(파티션 포함)의 ACCESS EXCLUSIVE를 짧게 기다려 잡고 ``work(connection)``을 한다.

    lock 경합(55P03·40P01)에 지면 rollback하고 ``LOCK_RETRY_PAUSE_SECONDS`` 뒤 다시 한다.
    ``LOCK_RETRY_SECONDS``가 지나면 마지막 오류를 그대로 올린다(아무것도 바뀌지 않았다).
    """
    deadline = time.monotonic() + LOCK_RETRY_SECONDS
    with bind.engine.connect() as ddl:
        while True:
            try:
                with ddl.begin():
                    set_ddl_timeouts(ddl, lock_timeout_ms=BRIEF_DDL_LOCK_TIMEOUT_MS)
                    lock_table(ddl, table, "ACCESS EXCLUSIVE", brief=True)
                    return work(ddl)
            except OperationalError as exc:
                if not is_lock_conflict(exc) or time.monotonic() >= deadline:
                    raise
            time.sleep(LOCK_RETRY_PAUSE_SECONDS)


def remaining_identity_copies(bind) -> list[str]:
    """붙어 있는 파티션 중 identity unique 사본을 가진 것."""
    return [
        partition for partition, _day in existing_partitions(bind)
        if bind.execute(_CHILD_CONSTRAINT, {
            "partition": partition, "definition": IDENTITY_DEFINITION,
        }).first()
    ]


def upgrade() -> None:
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        if not identity_constraint(bind):
            return
        require_hash_primary_key(bind)

        def drop(ddl) -> None:
            # lock을 잡은 뒤 다시 본다 — 기다리는 사이 다른 배포가 지웠을 수 있다.
            if identity_constraint(ddl):
                require_hash_primary_key(ddl)
                ddl.execute(sa.text(f"ALTER TABLE {VALUES_TABLE} DROP CONSTRAINT {CONSTRAINT}"))

        under_table_lock(bind, VALUES_TABLE, drop)
        left = remaining_identity_copies(bind)
        if identity_constraint(bind) or left:
            raise RuntimeError(f"{CONSTRAINT}가 남아 있습니다: {left}")


def _child_name(partition: str) -> str:
    return f"{partition}_identity_key"


def _build_child(bind, partition: str) -> None:
    """파티션 하나에 identity unique 제약을 수집을 막지 않고 붙인다(이미 있으면 그대로)."""
    if bind.execute(_CHILD_CONSTRAINT, {
        "partition": partition, "definition": IDENTITY_DEFINITION,
    }).first():
        return
    name = _child_name(partition)
    state = bind.execute(
        _INDEX_STATE, {"name": name, "partition": partition}
    ).mappings().one_or_none()
    if state is not None:
        if state["building"]:
            raise RuntimeError(f"{name} 빌드가 진행 중입니다.")
        if not (state["own_table"] and state["indisunique"]) or not state["definition"].endswith(
            f" USING btree {IDENTITY_COLUMNS}"
        ):
            raise RuntimeError(f"{name} 이름 또는 정의가 충돌합니다: {state['definition']}")
    with _session_settings(bind, lock_timeout=f"{CONCURRENT_LOCK_TIMEOUT_MS}ms",
                           statement_timeout=BUILD_STATEMENT_TIMEOUT):
        if state is not None and not state["usable"]:
            # 이 revision이 남긴, 취소된 INVALID 빌드만 지우고 다시 짓는다.
            bind.execute(sa.text(f"DROP INDEX CONCURRENTLY {name}"))
            state = None
        if state is None:
            bind.execute(sa.text(
                f"CREATE UNIQUE INDEX CONCURRENTLY {name} ON {partition} {IDENTITY_COLUMNS}"
            ))
    under_table_lock(bind, partition, lambda ddl: ddl.execute(sa.text(
        f"ALTER TABLE {partition} ADD CONSTRAINT {name} UNIQUE USING INDEX {name}"
    )))


def downgrade() -> None:
    with op.get_context().autocommit_block():
        bind = op.get_bind()
        if identity_constraint(bind):
            return
        for partition, _day in existing_partitions(bind):
            _build_child(bind, partition)

        def attach(ddl) -> None:
            if not identity_constraint(ddl):
                # 파티션마다 같은 제약이 있으므로 PostgreSQL이 그것을 붙인다(다시 짓지 않는다).
                ddl.execute(sa.text(
                    f"ALTER TABLE {VALUES_TABLE} ADD CONSTRAINT {CONSTRAINT} UNIQUE "
                    f"{IDENTITY_COLUMNS}"
                ))

        under_table_lock(bind, VALUES_TABLE, attach)
        covered = set(remaining_identity_copies(bind))
        missing = [
            partition for partition, _day in existing_partitions(bind) if partition not in covered
        ]
        if not identity_constraint(bind) or missing:
            raise RuntimeError(f"{CONSTRAINT}가 모든 파티션에 붙지 않았습니다: {missing}")
