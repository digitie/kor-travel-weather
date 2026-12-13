"""공용 운영 콘솔(common ops console) 원장·저장 표 — weather 설정과 스키마 적용.

정본 설계는 kor-travel-common `docs/architecture/ops-console.md` §5.7·§9.2·§13.1-2, 결정은 common
ADR-022·ADR-023이다. DDL은 common 생성기(`kortravelcommon.ops.events.ledger_upgrade_sql`·
`ops.store.store_upgrade_sql`)가 만든다. 작업은 `docs/tasks.md` OPS-CONSOLE-ADOPT-20261212.

- **현재 DDL** `ops_console_sql.py`: 핀한 common 생성기 출력(`scripts/gen_ops_console_sql.py`가
  만들고
  drift 시험이 대조). fresh init(`ktwctl init-db`·시험의 ``create_schema``)이 쓴다.
- **revision DDL**: alembic `0059_ops_console_ledger`는 자기 문장을 파일 안에 얼려 둔다(sha256
  고정).
  생성기 출력이 바뀌면 차이를 새 revision으로 옮기고 현재 DDL만 다시 만든다.

weather 값:

- 스키마 ``ops_console`` — weather 업무 표(``public``)와 섞지 않는다(concierge·PinVi와 같은 이름).
  백업·보존을 업무 표와 따로 다룬다.
- advisory 키는 두 정수 형식 ``(OPS_CONSOLE_NAMESPACE, 0)``=스키마 적용·복원 뒤 정리,
  ``(…, 1)``=원장 반영, ``(…, 2)``=Dagster 브리지 leader. weather의 다른 잠금은 bigint 한 개 키
  (``hashtext``·``hashtextextended``)이거나 다른 첫 정수(``1465017671``)라 겹치지 않는다.
- **원장은 고빈도 쓰기 경로에 없다.** ``weather_values`` COPY·partition 관리·보존 정리 transaction은
  ``emit_event``를 부르지 않는다 — 원장 advisory 잠금은 이벤트를 낸 transaction의 commit 꼬리에서만
  잡히므로 이벤트를 내지 않는 transaction은 원장 비용이 0이다. 이벤트는 run·batch 단위로만 낸다
  (행 단위 금지). 측정은 ``benchmarks/ops_ledger_lock``.
- **runtime 역할 = 소유 역할**: weather는 운영 DB(odroid 공용 instance의 ``kor_travel_weather``)에
  앱
  역할 ``kor_travel_weather_app`` 하나만 쓰고 그 역할이 migration도 돌린다(``compose.yaml``의
  ``KOR_TRAVEL_WEATHER_DATABASE_URL`` 하나; Manager registry ``ops_console.runtime_roles``도 같다).
  그래서
  설계 §5.7 "원장 우회는 권한으로 막는다"(runtime 역할은 ``emit_event`` EXECUTE만)는 **권한으로
  강제되지
  않는다**. 소유자이므로 앱은 ① 원장 표(``ops_event``·pending·txmark·watermark)에 직접 쓸 수 있고
  ② ``ops_action`` guard trigger의 "끝난 감사 행은 정비 역할만 지운다"를 소유자 예외로 통과하며
  ③ ``TRUNCATE``·``ALTER TABLE … DISABLE TRIGGER``로 감사·원장을 비울 수 있다. 즉 감사 흔적은 지금
  **관례로만** 변조 불가다. 별도 runtime 역할은 역할 생성 권한이 없는 앱이 만들 수 없는 외부 선행
  (Manager db-init)이며, 생기면 그 역할로 API를 붙이고 ``OPS_CONSOLE_RUNTIME_ROLES``와 grant
  revision을
  더한다. 그 전까지 우회 방지는 코드 규칙(원장 표 직접 쓰기 금지, ``emit_event``만)과 CI grep이다.
- DDL은 **앱 역할로** 적용한다. superuser로 돌리면 표·SECURITY DEFINER 함수의 소유자가 superuser가
  되고
  grant가 없으므로 앱 역할은 원장을 읽지도 쓰지도 못한다.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import text

from .ops_console_sql import OPS_CONSOLE_UPGRADE_SQL

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

__all__ = [
    "OPS_CONSOLE_BRIDGE_KEY",
    "OPS_CONSOLE_LEDGER_KEY",
    "OPS_CONSOLE_LOCK_TIMEOUT",
    "OPS_CONSOLE_MAINTENANCE_ROLES",
    "OPS_CONSOLE_NAMESPACE",
    "OPS_CONSOLE_RUNTIME_ROLES",
    "OPS_CONSOLE_SCHEMA",
    "OPS_CONSOLE_SCHEMA_KEY",
    "ensure_ops_console_schema",
    "reset_ops_console_after_restore",
]

OPS_CONSOLE_SCHEMA = "ops_console"
SYNC_CONSOLE_TOPIC = "x.weather.sync"
#: 'KW' + 0x00B0 — geo(``0x4B47_00B0``)와 같은 규칙으로 고른 앱 네임스페이스 int4.
OPS_CONSOLE_NAMESPACE = 0x4B57_00B0
OPS_CONSOLE_SCHEMA_KEY = 0
OPS_CONSOLE_LEDGER_KEY = 1
OPS_CONSOLE_BRIDGE_KEY = 2
OPS_CONSOLE_LOCK_TIMEOUT = "30s"
OPS_CONSOLE_RUNTIME_ROLES: tuple[str, ...] = ()
OPS_CONSOLE_MAINTENANCE_ROLES: tuple[str, ...] = ()

_LOCK_SQL = text("SELECT pg_advisory_xact_lock(:ns, :key)")
_LOCK_ARGS = {"ns": OPS_CONSOLE_NAMESPACE, "key": OPS_CONSOLE_SCHEMA_KEY}
_LEDGER_EXISTS_SQL = text(f"SELECT to_regclass('{OPS_CONSOLE_SCHEMA}.ops_event') IS NOT NULL")
_ALEMBIC_EXISTS_SQL = text("SELECT to_regclass('public.alembic_version') IS NOT NULL")


def ensure_ops_console_schema(engine: Engine) -> bool:
    """원장·저장 표가 없으면 만든다(fresh init). 만들었으면 True.

    common DDL은 ``IF NOT EXISTS``가 아니므로 ``ops_console.ops_event``의 존재로 판정하고 한
    transaction에서 전부 적용한다(부분 적용 상태를 남기지 않는다). 두 프로세스가 동시에 불러도
    한쪽만 만들도록 판정 전에 transaction advisory 잠금을 잡는다.
    Alembic으로 관리되는 DB의 DDL은 migration에서 적용한다.
    """
    with engine.begin() as conn:
        conn.execute(_LOCK_SQL, _LOCK_ARGS)
        if conn.scalar(_LEDGER_EXISTS_SQL) or conn.scalar(_ALEMBIC_EXISTS_SQL):
            return False
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {OPS_CONSOLE_SCHEMA}"))
        for statement in OPS_CONSOLE_UPGRADE_SQL:
            # text(): plpgsql RAISE 형식의 '%'를 psycopg 자리표시로 오해하지 않게 한다.
            conn.execute(text(statement))
    return True


#: 복원 뒤 다시 거는 권한 문장 — role-neutral 복원(``--no-privileges``)은 ACL을 버린다.
_ACL_SQL = tuple(s for s in OPS_CONSOLE_UPGRADE_SQL if s.startswith(("REVOKE ", "GRANT ")))


def reset_ops_console_after_restore(engine: Engine) -> bool:
    """``pg_restore``로 만든(또는 덮어쓴) DB의 원장을 정리한다. 원장이 없으면(옛 백업) False.

    - **``ledger_id``를 새로 뽑는다**(설계 §5.3). 복원한 원장의 seq는 백업 시점으로 돌아가므로 같은
      ``ledger_id``로 두면 이미 그 뒤 번호를 받은 클라이언트가 재사용된 seq를 조용히 놓친다. 새 id를
      본
      클라이언트는 모든 구독을 reset하고 스냅샷부터 다시 읽는다.
    - singleton 행(``ops_event_watermark``·``ops_bridge_state``)을 다시 심는다 — partial restore가
      그 표
      데이터를 건너뛰었을 수 있다. watermark가 없으면 ``purged_through``는 남은 원장의 최대 seq다.
    - 백업에 sequence 상태가 빠졌으면 남은 최대 seq와 삭제 경계보다 앞으로 옮긴다.
    - role-neutral 복원이 버린 ``REVOKE … FROM PUBLIC``(과 runtime 역할이 생기면 그 grant)을 다시
      건다. 복원한 DB를 제공하기 전에 앱 소유 역할로 실행한다.

    weather에는 저장소 안 복원 경로가 없다 — 공용 instance 백업·복원은 Manager가 맡는다. 복원
    runbook이
    ``ktwctl ops-console-reset``으로 이 함수를 부른다.
    """
    schema = OPS_CONSOLE_SCHEMA
    with engine.begin() as conn:
        conn.execute(
            text("SELECT set_config('lock_timeout', :timeout, true)"),
            {"timeout": OPS_CONSOLE_LOCK_TIMEOUT},
        )
        conn.execute(_LOCK_SQL, _LOCK_ARGS)
        if not conn.scalar(_LEDGER_EXISTS_SQL):
            return False
        conn.execute(
            _LOCK_SQL,
            {"ns": OPS_CONSOLE_NAMESPACE, "key": OPS_CONSOLE_LEDGER_KEY},
        )
        conn.execute(
            text(
                f"INSERT INTO {schema}.ops_event_watermark (id, purged_through, ledger_id) "
                f"VALUES (1, COALESCE((SELECT max(seq) FROM {schema}.ops_event), 0), "
                "gen_random_uuid()) ON CONFLICT (id) DO UPDATE SET ledger_id = gen_random_uuid()"
            )
        )
        conn.execute(
            text(
                f"INSERT INTO {schema}.ops_bridge_state (id) VALUES (1) "
                "ON CONFLICT (id) DO NOTHING"
            )
        )
        sequence = f"{schema}.ops_event_seq"
        floor = conn.execute(text(
            f"SELECT GREATEST(purged_through, (SELECT max(seq) FROM {schema}.ops_event)) "
            f"FROM {schema}.ops_event_watermark WHERE id = 1"
        )).scalar_one()
        last_value, is_called = conn.execute(
            text(f"SELECT last_value, is_called FROM {sequence}")
        ).one()
        if last_value + int(is_called) <= floor:
            # RESTART is transactional and the ledger lock serializes it with event commits.
            conn.execute(text(f"ALTER SEQUENCE {sequence} RESTART WITH {int(floor) + 1}"))
        for statement in _ACL_SQL:
            conn.execute(text(statement))
        # PostgreSQL can issue only a warning when the caller cannot revoke an ACL.
        public_access = conn.scalar(
            text(
                "SELECT EXISTS ("
                "SELECT 1 FROM pg_catalog.pg_proc p "
                "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = :schema AND p.prosecdef "
                "AND pg_catalog.has_function_privilege('public', p.oid, 'EXECUTE')"
                ") OR EXISTS ("
                "SELECT 1 FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) acl "
                "WHERE n.nspname = :schema AND c.relkind IN ('r', 'S') AND acl.grantee = 0"
                ")"
            ),
            {"schema": schema},
        )
        if public_access:
            raise RuntimeError("ops_console PUBLIC ACL 복구 실패: migration 소유 역할로 실행")
    return True
