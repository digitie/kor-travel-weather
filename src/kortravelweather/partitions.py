"""``weather_values``의 일별 파티션 관리.

Why the fact table is partitioned at all: retention by ``DELETE`` writes a
tombstone and a WAL record for every row and then needs a vacuum to give the
space back.  At roughly three million facts a day on a disk that sustains about
160 random reads a second, that is hours of work every night to remove data
nobody wants.  Dropping a partition is a catalog change -- no scan, no WAL for
the rows, no vacuum, and the space is returned at once.

The partition key is ``known_at``: it is the axis retention is expressed in,
the projection already carries it, and it is never null in practice or in
principle (the insert path falls back to ``collected_at``, which has a default).

Three callers share this module rather than each spelling the DDL out --
``create_schema`` for development and tests, the revision that converts the
table, and the nightly maintenance job.  A partition that exists in one of those
and not the others is an insert that fails at midnight.

범용 일별 파티션 동작(이름·KST 경계·생성·경계 읽기·만료·DETACH/DROP·DEFAULT floor·감시 수치)의
정본은 common ``kortravelcommon.pg_partitions``(extra ``pg``)다(2026-12 이관, 원천은 이 모듈).
여기서는 :data:`SPEC`으로 그 함수를 감싸고, lock 순서·autovacuum 양보·FK 떼기·보류 표식 같은
weather 고유 절차만 소유한다. 이관으로 바뀐 점:

- ``expired_partitions``·``drop_partitions_before``는 이름이 ``weather_values_YYYYMMDD``인 날짜
  파티션만 보고, "첫 날 + 1일 ≤ cutoff" 대신 **상한 경계 ≤ cutoff의 KST 자정**으로 판정한다.
  KST 하루 파티션은 결과가 같다. 옛 UTC 경계 파티션(상한이 KST 09시)은 하루 늦게 만료된다 —
  범위 전체가 cutoff 전이어야 한다는 원래 규칙에 맞는 쪽이다.
- ``ensure_partitions``는 이미 있는 이름을 다시 CREATE하지 않고, 같은 이름의 떨어진 표가 있으면
  조용히 넘어가지 않고 ``ValueError``다. 상한까지 기존 파티션이 덮는 날은 목록에서 빠진다.
- ``drop_detached_partition``은 부모에 붙지 않은 보통 날짜 표만 지운다(붙은 파티션이면
  ``ValueError``). 떨어진 옛 DEFAULT는 :func:`drop_detached_default`가 지운다.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from typing import NamedTuple

from kortravelcommon import pg_partitions as pgp
from kortravelcommon.pg_errors import original_sqlstate
from sqlalchemy import Connection, text
from sqlalchemy.exc import OperationalError

from . import guc
from .models import KST

logger = logging.getLogger(__name__)

VALUES_TABLE = "weather_values"
#: Everything outside the declared ranges lands here.  It should stay empty; it
#: exists so that a missing partition degrades to "collected but awkward to
#: drop" instead of "ingestion stops".  ``report_default_partition_rows`` is how
#: anyone finds out it did not stay empty.
DEFAULT_PARTITION = f"{VALUES_TABLE}_default"


#: common ``pg_partitions``에 넘기는 fact 표 설정. floor 제약 이름
#: (``weather_values_default_known_at_floor``)과 파티션 이름은 이관 전과 같다.
SPEC = pgp.DailyPartitions(parent=VALUES_TABLE, column="known_at", tz=KST)


def partition_name(day: date) -> str:
    return SPEC.partition_name(day)


def _kst_midnight(day: date) -> datetime:
    """A day boundary as an explicit KST instant, not a bare date.

    A bare ``'2026-09-11'`` literal is cast to ``timestamptz`` using the
    session's timezone -- UTC on this deployment -- so the boundary actually
    sat at UTC midnight, nine hours before the KST day it was named for
    started.  Spelling out the offset anchors the boundary to KST regardless of
    what timezone the connection happens to default to (common ``day_start``).
    """
    return SPEC.day_start(day)


def ensure_default_partition(connection: Connection) -> None:
    pgp.ensure_default_partition(connection, SPEC)


#: The DEFAULT partition's upper bound: ``CHECK (known_at < floor)``.
#:
#: Creating a partition while a DEFAULT partition exists makes PostgreSQL prove
#: that DEFAULT holds no row for the new range.  Without a constraint that
#: proves it, the proof is a full scan of DEFAULT under an ACCESS EXCLUSIVE
#: lock on it -- which, on the 36 GB DEFAULT the fresh 2026-09-20 database grew
#: because no dated partition was ever created, is every writer stopped for as
#: long as the disk takes to read it.  With this constraint validated, every day
#: at or after the floor is proven empty from the catalog alone and the
#: partition is created in milliseconds.
#:
#: The floor is set once, at the first forward day, and never moves: every day
#: from it onwards gets its own partition, so DEFAULT only ever receives rows
#: dated before it (a backfill into a day nobody partitioned).  The trade-off is
#: deliberate: a fact dated past the forward window is now refused instead of
#: landing in DEFAULT, where retention could never reach it.  The window is
#: ``retention_ahead_days`` long and the maintenance job extends it nightly.
DEFAULT_FLOOR_CONSTRAINT = f"{DEFAULT_PARTITION}_known_at_floor"

#: A partition-DDL statement that runs longer than this is cancelled.  Every
#: statement inside the ACCESS EXCLUSIVE window is meant to be a catalog
#: change; one that turns into a scan (a floor missing, a foreign key still in
#: place) must fail rather than hold every writer for as long as it reads.
DDL_STATEMENT_TIMEOUT = "60s"


def kst_midnight(day: date) -> datetime:
    """Public name of the KST day boundary every partition bound uses."""
    return _kst_midnight(day)


def ddl_lock_timeout_ms(connection: Connection) -> int:
    """How long partition DDL waits for a lock: three ``deadlock_timeout``s.

    It must outlast ``deadlock_timeout``.  An autovacuum that blocks a lock
    request is cancelled only by the waiter's deadlock check, which runs once
    the waiter has waited ``deadlock_timeout``; a lock timeout shorter than
    that gives up first, every time, and the DDL can never get past an
    autovacuum of DEFAULT (production's DEFAULT is due for one within a day).

    Against an ingest, which locks in the same order (facts, then
    projection), the DDL is normally the first to wait in a cycle, so its
    deadlock check fires first and the DDL aborts (40P01, retried).  That is
    not guaranteed for every session: a read of ``weather_current_values``
    that then reads the fact table -- the API's current-value path -- takes
    the two in the other order, and if it starts waiting first it is the one
    the deadlock check cancels.  That is accepted: it needs a read to
    interleave with the nightly drop or the one-time swap, the only DDL that
    takes the projection lock strongly enough, and the reader gets an error it
    can retry.  Changing the readers' lock order is out of scope.  The cost
    for everyone else is that they queue behind the waiting request for at
    most this long.
    """
    return guc.ddl_lock_timeout_ms(connection)


#: The order an ingest transaction takes the fact table's referenced tables in:
#: it inserts the source records its facts cite before the facts.
_INGEST_REFERENCE_ORDER = ("weather_source_records", "weather_locations")


def referenced_tables(connection: Connection) -> list[str]:
    """Tables the fact table's own foreign keys point at, in the ingest's order.

    Partition DDL locks them too, mid statement, unless they are taken first:
    ``CREATE TABLE ... PARTITION OF`` and ``DETACH`` take SHARE ROW EXCLUSIVE
    on each (they clone or create the foreign keys' triggers), and dropping a
    detached partition takes ACCESS EXCLUSIVE on each (it removes them) --
    measured on PostgreSQL 16.  Taken lazily after the fact table, that is
    the reverse of an ingest, which writes source records before facts: the
    ingest then waits for the fact table, the DDL for the source records, and
    the deadlock check kills whichever waited first -- usually the ingest.
    """
    tables = connection.execute(
        text(
            "SELECT DISTINCT confrelid::regclass::text FROM pg_constraint "
            "WHERE contype = 'f' AND conrelid = to_regclass(:t) AND conparentid = 0"
        ),
        {"t": VALUES_TABLE},
    ).scalars().all()
    order = {name: index for index, name in enumerate(_INGEST_REFERENCE_ORDER)}
    return sorted(
        (str(table) for table in tables if table != VALUES_TABLE),
        key=lambda table: (order.get(table, len(order)), table),
    )


#: 야간 유지보수(``WeatherRepository.purge_expired_history``)가 표 lock을 기다리는 기본
#: 상한(ms). 운영자 스크립트·migration·수집은 그대로 ``ddl_lock_timeout_ms``를 쓴다.
#:
#: ACCESS EXCLUSIVE 요청이 대기열에 서 있는 동안 뒤에 온 reader(지도 읽기)도 그 뒤에 줄을
#: 선다. ``ddl_lock_timeout_ms``(deadlock_timeout의 세 배, 기본 3초)를 그대로 쓰면 시도마다
#: reader가 최대 3초 멈췄다(2026-11-24 Map 호출 검토 L3). 수집 transaction에 진 시도는 짧게
#: 포기하고 다음 조용한 순간(``WeatherRepository._await_quiet_tables``)에 다시 한다.
#: 차단자가 autovacuum worker뿐이면 그때만 ``ddl_lock_timeout_ms``로 다시 기다린다
#: (``lock_table``): autovacuum은 대기자가 ``deadlock_timeout``을 넘겨 기다려야 그 deadlock
#: 검사가 취소하므로, 짧은 상한으로는 autovacuum을 영영 이기지 못한다.
BRIEF_DDL_LOCK_TIMEOUT_MS = 400

#: ``pg_stat_activity.backend_type``에서 autovacuum이 쓰는 이름.
AUTOVACUUM_BACKEND = "autovacuum worker"
#: 이 transaction이 이미 쥔 lock을 기다리는 보유자(``pg_blocking_pids``에 우리 pid가 있다).
#: 우리를 기다리면서 우리가 기다리는 lock을 쥐었으니 lock 순환이고, 대기가 ``deadlock_timeout``을
#: 넘기면 먼저 기다린 쪽의 deadlock 검사가 순환을 끊는다. 운영의 실례: 현재값 읽기가
#: ``weather_current_values``(ACCESS SHARE)를 쥔 채 ``weather_values``를 읽으려다 detach가 쥔
#: ACCESS EXCLUSIVE 뒤에 선다. 짧은 상한(400 ms)은 그 검사(1 s)보다 먼저 끝나 매번 졌다.
WAITING_ON_US = "waiting on this transaction"
#: 짧은 상한에 진 뒤 ``ddl_lock_timeout_ms``까지 기다려도 되는 차단자 종류. 둘 다 그 대기 안에
#: deadlock 검사가 치운다(autovacuum은 취소되고, 순환의 reader는 40P01을 받는다).
YIELDING_BLOCKERS = frozenset({AUTOVACUUM_BACKEND, WAITING_ON_US})

#: 요청한 표 lock mode와 충돌하는, 이미 잡힌 lock mode(PostgreSQL 문서 "Table-Level Lock
#: Modes"의 충돌표). 이 모듈이 요청하는 mode만 둔다.
_CONFLICTING_MODES: dict[str, tuple[str, ...]] = {
    "SHARE": (
        "RowExclusiveLock", "ShareUpdateExclusiveLock", "ShareRowExclusiveLock",
        "ExclusiveLock", "AccessExclusiveLock",
    ),
    "SHARE ROW EXCLUSIVE": (
        "RowExclusiveLock", "ShareUpdateExclusiveLock", "ShareLock",
        "ShareRowExclusiveLock", "ExclusiveLock", "AccessExclusiveLock",
    ),
    "ACCESS EXCLUSIVE": (
        "AccessShareLock", "RowShareLock", "RowExclusiveLock", "ShareUpdateExclusiveLock",
        "ShareLock", "ShareRowExclusiveLock", "ExclusiveLock", "AccessExclusiveLock",
    ),
}


def set_ddl_timeouts(connection: Connection, *, lock_timeout_ms: int | None = None) -> None:
    """DDL transaction의 lock·문장 상한. ``lock_timeout_ms``가 없으면 ``ddl_lock_timeout_ms``."""
    timeout = ddl_lock_timeout_ms(connection) if lock_timeout_ms is None else lock_timeout_ms
    connection.execute(text(f"SET LOCAL lock_timeout = '{int(timeout)}ms'"))
    connection.execute(text(f"SET LOCAL statement_timeout = '{DDL_STATEMENT_TIMEOUT}'"))


class LockHolder(NamedTuple):
    """표 lock을 쥔 다른 transaction 하나(``conflicting_lock_holders``)."""

    #: ``pg_locks.virtualtransaction``. transaction마다 새로 받으므로 같은 연결(pid)을
    #: 다시 쓰는 다음 transaction과 구별된다.
    transaction: str
    pid: int | None
    #: ``pg_stat_activity.backend_type``. 모르면 ``"unknown"``.
    kind: str


def conflicting_lock_holders(connection: Connection, table: str, mode: str) -> set[LockHolder]:
    """``table``(파티션 포함)에 ``mode``와 충돌하는 lock을 이미 쥔 다른 transaction.

    세션 정보가 없는 보유자(준비된 transaction 등)의 ``kind``는 ``"unknown"``이다. superuser나
    ``pg_read_all_stats``가 아닌 role에는 background process(autovacuum 포함)의
    ``backend_type``이 NULL로 보여 역시 ``"unknown"``이 된다(compose의 ``POSTGRES_USER``는
    superuser다). granted 보유자를 충돌표로 걸러 읽는다. 파티션 부모에 거는 ``LOCK TABLE``은
    모든 파티션으로 내려가고 autovacuum은 파티션 하나를 잡으므로 ``table`` 자신과 그 파티션
    트리 전체를 본다.

    ``pg_stat_activity``는 transaction 안에서 처음 읽은 snapshot을 계속 돌려주므로(그 뒤에
    생긴 pid는 보이지 않는다) 읽기 전에 ``pg_stat_clear_snapshot()``으로 버린다.

    권한 없는 role의 autovacuum 판정(2026-12-04): 운영 odroid의 공용 PostgreSQL에서 앱 role
    (``kor_travel_weather_app``)은 superuser도 ``pg_read_all_stats``도 아니라 autovacuum의
    ``backend_type``이 NULL로 보였고, 그래서 autovacuum만 막는 경우의 긴 대기가 운영에서 한 번도
    열리지 않았다. ``usesysid``는 권한 없이도 보이고 background process에서만 NULL이다. 그 중
    이 DB에 붙어 ``ShareUpdateExclusiveLock``을 쥔 것은 autovacuum worker다(사람이 돌린
    VACUUM은 client backend라 usesysid가 있다). 그래서 ``backend_type``이 안 보일 때 그 lock을
    쥔 background 세션을 autovacuum으로 본다. 다른 mode를 쥔 background 세션은 ``unknown``이다.

    우리를 기다리는 읽기 보유자(쥔 lock이 ACCESS SHARE)는 ``WAITING_ON_US``다
    (``pg_blocking_pids``는 권한이 필요 없다). 쓰기 lock을 쥔 채 우리를 기다리는 수집은 여기에
    넣지 않는다: 길게 기다리면 deadlock 검사가 그 수집을 죽일 수 있어, 예전처럼 짧게 물러난다.
    """
    connection.execute(text("SELECT pg_stat_clear_snapshot()"))
    rows = connection.execute(
        text(
            "SELECT DISTINCT l.virtualtransaction, l.pid, "
            "CASE WHEN l.pid IS NOT NULL AND l.mode = 'AccessShareLock' "
            f"  AND pg_backend_pid() = ANY (pg_blocking_pids(l.pid)) THEN '{WAITING_ON_US}' "
            "ELSE coalesce(a.backend_type, "
            "  CASE WHEN a.pid IS NOT NULL AND a.usesysid IS NULL "
            "    AND l.mode = 'ShareUpdateExclusiveLock' "
            f"  THEN '{AUTOVACUUM_BACKEND}' END, 'unknown') END "
            "FROM pg_locks l "
            "LEFT JOIN pg_stat_activity a ON a.pid = l.pid "
            "WHERE l.locktype = 'relation' AND l.granted "
            "AND l.pid IS DISTINCT FROM pg_backend_pid() "
            "AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) "
            "AND l.mode = ANY (CAST(:modes AS text[])) "
            # pg_partition_tree는 파티션이 아닌 보통 표에는 행을 내지 않는다(PostgreSQL 16).
            "AND l.relation IN (SELECT to_regclass(:t) "
            "UNION ALL SELECT relid FROM pg_partition_tree(to_regclass(:t)))"
        ),
        {"t": table, "modes": list(_CONFLICTING_MODES[mode])},
    ).all()
    return {
        LockHolder(str(transaction), None if pid is None else int(pid), str(kind))
        for transaction, pid, kind in rows
    }


def blocking_holder_kinds(
    before: Iterable[LockHolder], after: Iterable[LockHolder]
) -> set[str]:
    """짧은 대기에 진 직후의 보유자(``after``) 중 차단자로 볼 것의 종류.

    ``after``에는 우리 요청 뒤에 줄 섰던 reader·수집도 섞인다. 부모에 거는 ``LOCK TABLE``은
    부모를 먼저 잡고 파티션을 차례로 잡으므로, autovacuum이 쥔 파티션에서 기다리는 동안
    이미 쥔 부모 lock 뒤에 그들이 줄을 서고, savepoint로 되돌리는 순간 lock을 받는다.
    그래서 LOCK 전(``before``)부터 같은 transaction이 쥐고 있던 보유자만 센다. transaction은
    끝날 때까지 표 lock을 놓지 않으므로 그 보유자는 대기 내내 쥐고 있었다.

    autovacuum worker는 대기 중에 시작했어도 센다. 아직 잡지 않은 파티션을 처리하기 시작한
    것이고, wraparound 방지가 아닌 autovacuum은 lock을 조건부(SKIP LOCKED)로만 잡아 누구 뒤에도
    줄 서지 않는다. 대기 직전에 시작해 대기 내내 쥔 수집은 놓칠 수 있으나, 그때도 autovacuum이
    함께 있어야 긴 대기로 가고 그 대기는 예전 상한(``ddl_lock_timeout_ms``)과 같다.
    """
    held_before = {holder.transaction for holder in before}
    return {
        holder.kind
        for holder in after
        if holder.transaction in held_before or holder.kind == AUTOVACUUM_BACKEND
    }


def lock_table(connection: Connection, table: str, mode: str, *, brief: bool = False) -> None:
    """``LOCK TABLE table IN mode MODE``.

    ``brief``이면 호출자가 둔 짧은 ``lock_timeout``(``BRIEF_DDL_LOCK_TIMEOUT_MS``)으로 먼저
    시도한다. 그 상한에 지면 savepoint로 되돌린 뒤, 차단자가 autovacuum worker나 우리를 기다리는
    세션(``YIELDING_BLOCKERS``)뿐일 때만 ``ddl_lock_timeout_ms``로 한 번 더 기다리고 짧은
    상한을 되돌린다. 그 밖의
    보유자(수집·API reader·다른 DDL)에게 지면 lock 경합(55P03)을 그대로 올려 호출자가
    transaction을 rollback하고 조용한 순간에 다시 시도하게 한다.

    차단자는 LOCK 전과 짧은 대기에 진 직후의 보유자로 가린다(``blocking_holder_kinds``).
    ``pg_blocking_pids``는 그 세션이 기다리는 동안에만 답하므로 대기 중인 이 연결로는 물을 수
    없고, 다른 연결로 대기 중에 물으려면 시도마다 연결과 thread가 하나씩 더 든다.
    """
    statement = text(f"LOCK TABLE {table} IN {mode} MODE")
    if not brief:
        connection.execute(statement)
        return
    before = conflicting_lock_holders(connection, table, mode)
    try:
        with connection.begin_nested():
            connection.execute(statement)
        return
    except OperationalError as exc:
        if original_sqlstate(exc) != "55P03":
            raise
        after = conflicting_lock_holders(connection, table, mode)
        kinds = blocking_holder_kinds(before, after)
        if not kinds or not kinds <= YIELDING_BLOCKERS:
            logger.warning(
                "partition_ddl_lock_lost table=%s mode=%s blockers=%s",
                table, mode, sorted(kinds) or ["gone"],
            )
            exc.add_note(f"lock {table} {mode}: blockers {sorted(kinds) or ['gone']}")
            raise
        logger.info(
            "partition_ddl_lock_long_wait table=%s mode=%s blockers=%s", table, mode, sorted(kinds)
        )
    connection.execute(text(f"SET LOCAL lock_timeout = '{ddl_lock_timeout_ms(connection)}ms'"))
    connection.execute(statement)
    connection.execute(text(f"SET LOCAL lock_timeout = '{BRIEF_DDL_LOCK_TIMEOUT_MS}ms'"))


def lock_for_partition_ddl(
    connection: Connection, *, drop_foreign_keys: bool = False, brief: bool = False
) -> None:
    """Take every lock partition DDL needs, in the ingest's order, up front.

    An ingest writes source records, then facts, then the projection, so the
    DDL takes the fact table's referenced tables first (``referenced_tables``),
    the fact table second and ``weather_current_values`` last.  Taken lazily,
    mid statement, the projection lock is what deadlocked the retention run of
    2026-09-30 against an ingest, and the referenced tables are what made the
    DDL kill an ingest in ``tests/test_retention_under_ingest.py``.

    ``CREATE TABLE ... PARTITION OF`` needs SHARE ROW EXCLUSIVE on the
    projection (it clones the foreign key's triggers).  Dropping that foreign
    key -- what keeps a DETACH from checking every projection row while it
    holds the whole tree -- needs ACCESS EXCLUSIVE on it.  All are held only
    for the catalog changes that follow, bounded by ``DDL_STATEMENT_TIMEOUT``.

    ``brief``: 야간 유지보수용. 각 lock을 ``BRIEF_DDL_LOCK_TIMEOUT_MS``까지만 기다리고
    autovacuum에게 진 경우만 길게 다시 기다린다(``lock_table``).
    """
    set_ddl_timeouts(connection, lock_timeout_ms=BRIEF_DDL_LOCK_TIMEOUT_MS if brief else None)
    for table in referenced_tables(connection):
        lock_table(connection, table, "SHARE ROW EXCLUSIVE", brief=brief)
    lock_table(connection, VALUES_TABLE, "ACCESS EXCLUSIVE", brief=brief)
    # 포인터 표가 fact를 FK로 참조할 때만 그 표가 partition DDL에 끼어든다(FK trigger 복제·
    # 제거). 0052가 그 FK를 지웠으므로(ADR-109) 지금 schema에서는 포인터 표를 잠그지 않는다 —
    # 수집·지도 읽기와 야간 보존이 이 표에서 서로 기다리지 않는다. 0052 전 schema(옛 migration
    # 시험·되돌린 DB)는 예전처럼 잠근다.
    has_projection_key = connection.execute(
        text(
            "SELECT count(*) > 0 FROM pg_constraint WHERE contype = 'f' "
            "AND conrelid = to_regclass('weather_current_values') "
            "AND confrelid = to_regclass(:t)"
        ),
        {"t": VALUES_TABLE},
    ).scalar_one()
    if has_projection_key:
        mode = "ACCESS EXCLUSIVE" if drop_foreign_keys else "SHARE ROW EXCLUSIVE"
        lock_table(connection, "weather_current_values", mode, brief=brief)


def is_lock_conflict(exc: BaseException) -> bool:
    """A lock timeout or a deadlock: the DDL lost a race and can retry."""
    sqlstate = original_sqlstate(exc)
    return sqlstate in {"55P03", "40P01"}


def drop_foreign_keys_into_facts(connection: Connection) -> list[tuple[str, str, str]]:
    """Drop every foreign key that references the fact table; return them.

    A DETACH of a partition the projection references checks every projection
    row against it, under ACCESS EXCLUSIVE on the whole tree: on production's
    3.6M-row projection that is a nested loop of millions of probes or a hash
    join over the 21 GB DEFAULT -- minutes to hours with every ingest blocked,
    which ``lock_timeout`` does nothing to bound.  Without the foreign key the
    DETACH is a catalog change.  The caller re-adds it ``NOT VALID`` in the
    same transaction and validates it afterwards under SHARE UPDATE EXCLUSIVE,
    while writers carry on.  Returns ``(table, name, definition)``.
    """
    rows = connection.execute(
        text(
            "SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
            "FROM pg_constraint WHERE contype = 'f' AND confrelid = to_regclass(:t) "
            "AND conparentid = 0 ORDER BY 1, 2"
        ),
        {"t": VALUES_TABLE},
    ).all()
    keys = [
        (table, name, definition.replace(" NOT VALID", ""))
        for table, name, definition in rows
        if table != VALUES_TABLE and not table.startswith(f"{VALUES_TABLE}_")
    ]
    for table, name, _ in keys:
        connection.execute(text(f"ALTER TABLE {table} DROP CONSTRAINT {name}"))
    return keys


def readd_foreign_keys_not_valid(
    connection: Connection, keys: list[tuple[str, str, str]]
) -> None:
    """New rows are checked from now on; existing ones by ``validate_foreign_keys``."""
    for table, name, definition in keys:
        connection.execute(
            text(f"ALTER TABLE {table} ADD CONSTRAINT {name} {definition} NOT VALID")
        )


def unvalidated_foreign_keys_into_facts(connection: Connection) -> list[tuple[str, str]]:
    return [
        (str(table), str(name))
        for table, name in connection.execute(
            text(
                "SELECT conrelid::regclass::text, conname FROM pg_constraint "
                "WHERE contype = 'f' AND confrelid = to_regclass(:t) "
                "AND conparentid = 0 AND NOT convalidated"
            ),
            {"t": VALUES_TABLE},
        ).all()
    ]


def default_partition_floor(connection: Connection) -> datetime | None:
    """The validated floor of DEFAULT, or ``None`` when there is none yet.

    A floor added ``NOT VALID`` and not yet validated proves nothing to the
    planner, so it counts as absent here.
    """
    return pgp.default_partition_floor(connection, SPEC)


def add_default_floor(connection: Connection, floor: datetime) -> bool:
    """Add the floor ``NOT VALID``; return whether it was added.

    An existing floor -- validated or not -- is left alone: the floor never moves.
    """
    return pgp.add_default_floor(connection, SPEC, floor)


def validate_default_floor(connection: Connection) -> None:
    """Prove the floor against every existing DEFAULT row (SHARE UPDATE EXCLUSIVE)."""
    pgp.validate_default_floor(connection, SPEC)


def default_partition_is_empty(connection: Connection) -> bool:
    """Cheap even on a huge DEFAULT: it stops at the first visible row."""
    return pgp.default_partition_is_empty(connection, SPEC)


def missing_forward_days(
    connection: Connection, *, floor: datetime, start: date, end: date
) -> list[date]:
    """Days in ``[start, end]`` at or after the floor that have no partition."""
    existing = {name for name, _ in existing_partitions(connection)}
    days: list[date] = []
    day = start
    while day <= end:
        if _kst_midnight(day) >= floor and partition_name(day) not in existing:
            days.append(day)
        day += timedelta(days=1)
    return days


def ensure_forward_partitions(
    connection: Connection, *, floor: datetime, start: date, end: date
) -> list[str]:
    """Create the missing partitions at or after the floor; return their names.

    Only days the floor proves DEFAULT-free are touched, so nothing here scans
    DEFAULT.  Days before the floor are left to DEFAULT.
    """
    return pgp.ensure_forward_partitions(connection, SPEC, floor=floor, start=start, end=end)


def ensure_partitions(connection: Connection, *, start: date, end: date) -> list[str]:
    """Create the daily partitions covering ``[start, end]`` inclusive (common).

    Idempotent, so the maintenance job can run it every night and the migration
    can run it over whatever range the existing data occupies.

    Partitions created before the KST fix used UTC-midnight bounds (up to
    ``weather_values_20260917``).  A new day's lower bound is clamped to the
    upper bound of any existing partition it would genuinely overlap, so it
    never collides with the legacy ones (``partition ... would overlap``
    aborted the nightly job before this).  Existing partitions are never
    rewritten.
    """
    return pgp.ensure_partitions(connection, SPEC, start=start, end=end)


def existing_partitions(connection: Connection) -> list[tuple[str, date | None]]:
    """Return ``(name, first KST day covered)`` for each partition, oldest first.

    The DEFAULT partition has no bound and sorts last with ``None``.  Bounds are
    read back as UTC by PostgreSQL itself, so the session's display timezone
    cannot shift the day (common ``existing_partitions``).
    """
    return pgp.existing_partitions(connection, SPEC)


def drop_partitions_before(connection: Connection, cutoff: date) -> list[str]:
    """Drop every dated partition whose whole range precedes ``cutoff``.

    The day the cutoff falls in is kept whole.  Callers must have removed the
    projection rows pointing into it first, or the detach is refused -- which is
    the behaviour we want: a fact must never vanish from under a pointer.  The
    detach takes a brief ``ACCESS EXCLUSIVE`` on the parent, so the maintenance
    job runs at a quiet hour and after the ingest schedules.
    """
    return pgp.drop_partitions_before(connection, SPEC, cutoff)


def expired_partitions(connection: Connection, cutoff: date) -> list[tuple[str, date]]:
    """Dated partitions whose whole range precedes ``cutoff``, oldest first."""
    return pgp.expired_partitions(connection, SPEC, cutoff)


def detach_partition(connection: Connection, name: str) -> None:
    """Detach one dated partition.  A plain DETACH, not ``CONCURRENTLY``.

    PostgreSQL refuses ``DETACH ... CONCURRENTLY`` while the table has a DEFAULT
    partition, and this table has one by design (its floor is what lets a
    partition be created without scanning it).  So the detach takes ACCESS
    EXCLUSIVE on the parent and the caller keeps that window to one partition,
    after locking in the ingest's order.
    """
    pgp.detach_partition(connection, SPEC, name)


def lock_for_detached_drop(connection: Connection, *, brief: bool = False) -> None:
    """Dropping a detached partition removes the foreign-key triggers DETACH
    gave it on the referenced tables, under ACCESS EXCLUSIVE on each: take
    them up front, in the ingest's order, with the DDL timeouts.

    ``brief``는 ``lock_for_partition_ddl``과 같다.
    """
    set_ddl_timeouts(connection, lock_timeout_ms=BRIEF_DDL_LOCK_TIMEOUT_MS if brief else None)
    for table in referenced_tables(connection):
        lock_table(connection, table, "ACCESS EXCLUSIVE", brief=brief)


def drop_detached_partition(connection: Connection, name: str) -> None:
    """Drop a detached dated table (common: refuses one still attached)."""
    pgp.drop_detached_partition(connection, SPEC, name)


#: The old DEFAULT between the operator swap's two transactions
#: (``default_partition.purge_execute``): detached and renamed in the first,
#: dropped in the second.  Found again by this name when the second one did
#: not commit; until then its facts still cite source records.
DETACHED_DEFAULT = f"{DEFAULT_PARTITION}_detached"


def drop_detached_default(connection: Connection) -> None:
    """Drop the old DEFAULT the swap detached and renamed (not a dated table)."""
    connection.execute(text(f"DROP TABLE {DETACHED_DEFAULT}"))


def detached_default_present(connection: Connection) -> bool:
    return (
        connection.execute(
            text(
                "SELECT 1 FROM pg_class WHERE relname = :name AND relkind = 'r' "
                "AND NOT relispartition AND relnamespace = current_schema()::regnamespace"
            ),
            {"name": DETACHED_DEFAULT},
        ).first()
        is not None
    )


def detached_leftovers(connection: Connection) -> list[tuple[str, date]]:
    """Dated tables no longer attached: a drop that lost its lock race.

    Retention detaches and drops in separate transactions, so a run can stop
    in between.  The table is then invisible to ``existing_partitions``; this
    is how the next run finds it.
    """
    return pgp.detached_leftovers(connection, SPEC)


def other_sessions_locking(connection: Connection, tables: tuple[str, ...]) -> int:
    """How many other sessions hold or await a lock on any of ``tables``.

    A partition-DDL attempt made while this is non-zero queues behind those
    sessions and makes every newcomer queue behind it for up to a lock
    timeout; made while it is zero, it usually just succeeds.
    """
    return int(
        connection.execute(
            text(
                "SELECT count(DISTINCT l.pid) FROM pg_locks l "
                "WHERE l.locktype = 'relation' AND l.pid <> pg_backend_pid() "
                "AND l.relation = ANY ("
                "  SELECT to_regclass(t) FROM unnest(CAST(:tables AS text[])) t)"
            ),
            {"tables": list(tables)},
        ).scalar_one()
    )


def oldest_partition_age_days(connection: Connection, *, today: date) -> int | None:
    """Whole days from the oldest dated partition's first day to ``today``.

    The retention staleness signal; a detached table whose drop keeps losing
    counts too.  ``None`` when there is no dated partition.
    """
    return pgp.oldest_partition_age_days(connection, SPEC, today=today)


#: Retention's mark on a day that was due and not done: tried and lost, or
#: skipped by the circuit breaker.  Kept on the relation itself (a table
#: comment): it survives the detach, goes with the drop, and needs no table
#: of its own.  ``partitions_overdue`` is "missed tonight and marked by an
#: earlier run"; a day held back behind a waiting drop is not marked.
DEFERRAL_MARK = "kortravelweather retention: deferred"


def deferral_marked(connection: Connection, name: str) -> bool | None:
    """Whether an earlier run marked ``name``; ``None`` if the table is gone.

    A catalog read: no lock on the table.
    """
    row = connection.execute(
        text(
            "SELECT to_regclass(:t) IS NOT NULL, obj_description(to_regclass(:t), 'pg_class')"
        ),
        {"t": name},
    ).one()
    if not row[0]:
        return None
    return bool(row[1]) and str(row[1]).startswith(DEFERRAL_MARK)


def write_deferral_mark(connection: Connection, name: str, *, lock_timeout_ms: int) -> None:
    """Mark ``name`` deferred.

    ``COMMENT`` takes SHARE UPDATE EXCLUSIVE on the table -- free on an
    expired day nobody writes to, but autovacuum holds the same lock, so it
    can lose; the caller retries and records a mark that never lands.
    """
    connection.execute(text(f"SET LOCAL lock_timeout = '{int(lock_timeout_ms)}ms'"))
    connection.execute(text(f"COMMENT ON TABLE {name} IS '{DEFERRAL_MARK}'"))


#: ``default_partition_rows`` stops counting here: it runs nightly, and a full
#: count of a large DEFAULT is a full read of it.
DEFAULT_ROWS_COUNT_CAP = 100_000


def default_partition_rows(connection: Connection) -> int:
    """How many rows are in DEFAULT, counted up to ``DEFAULT_ROWS_COUNT_CAP``.

    Retention never drops them; only ``scripts/weather_values_purge_default.py``
    does.  The count is capped so the nightly job reads at most that many rows.
    """
    return pgp.default_partition_rows(connection, SPEC, cap=DEFAULT_ROWS_COUNT_CAP)


#: The end-of-run VALIDATE reads the whole projection.  Past this it is
#: cancelled and the key stays ``NOT VALID`` (new rows are still checked);
#: the next run validates it.
VALIDATE_STATEMENT_TIMEOUT = "10min"


def validate_foreign_keys_into_facts(connection: Connection) -> list[str]:
    """Validate what ``readd_foreign_keys_not_valid`` left unvalidated.

    ``VALIDATE CONSTRAINT`` takes SHARE UPDATE EXCLUSIVE on the referencing
    table and ROW SHARE on the fact table: readers and writers carry on while
    it reads the projection once.  Raises the foreign-key violation if a row
    points at a fact that is gone.
    """
    connection.execute(text(f"SET LOCAL lock_timeout = '{ddl_lock_timeout_ms(connection)}ms'"))
    connection.execute(text(f"SET LOCAL statement_timeout = '{VALIDATE_STATEMENT_TIMEOUT}'"))
    validated: list[str] = []
    for table, name in unvalidated_foreign_keys_into_facts(connection):
        connection.execute(text(f"ALTER TABLE {table} VALIDATE CONSTRAINT {name}"))
        validated.append(name)
    return validated


def forward_partition_days(connection: Connection, *, today: date) -> int | None:
    """Whole days of dated partitions ahead of ``today``; ``None`` if there are none.

    0 means today's partition is the last one: tomorrow's facts have nowhere
    to go -- with a floor they are refused, without one they sink into DEFAULT.
    """
    return pgp.forward_partition_days(connection, SPEC, today=today)


def dated_partition_bounds(connection: Connection) -> list[tuple[datetime, datetime]]:
    """``(lower, upper)`` of every bounded partition (UTC-aware)."""
    return [(bound.lower, bound.upper) for bound in pgp.partition_bounds(connection, SPEC)]


def drop_unvalidated_floor(connection: Connection) -> bool:
    """Drop the floor if it exists but was never validated; return whether it did.

    An unvalidated floor refuses new DEFAULT rows from it on yet proves nothing
    to the planner -- only ever a step in progress; anywhere else a harmful leftover.
    """
    return pgp.drop_unvalidated_floor(connection, SPEC)


def floor_constraint_present(connection: Connection) -> bool:
    """Whether DEFAULT has the floor constraint at all, validated or not."""
    return pgp.floor_constraint_present(connection, SPEC)
