"""운영 콘솔 원장 DDL 시험(OPS-CONSOLE-ADOPT-20261212).

- 현재 DDL(``ops_console_sql.py``)은 핀한 kor-travel-common 생성기 출력과 같아야 한다(drift).
- revision ``0059``는 자기 문장을 파일 안에 얼린다 — sha256으로 고정한다(한 번 적용된 migration은
  바뀌면
  안 된다). common 핀을 올려 생성기 출력이 달라지면 0059는 그대로 두고 차이를 새 revision으로 옮긴
  뒤
  ``scripts/gen_ops_console_sql.py``로 현재 DDL을 다시 만든다. 그때 "현재 DDL == 0059" 시험은
  "0059 + 새 revision == 현재 DDL"을 확인하는 시험으로 바꾼다.
- 원장 우회 금지(설계 §5.7 "금지"): 앱 코드에 ``SET CONSTRAINTS ALL``이 없다. weather는 runtime 역할
  =
  소유 역할이라 권한으로 강제되지 않으므로, 원장 표 직접 쓰기도 코드에서 찾아 막는다.
"""

from __future__ import annotations

import hashlib
import importlib.util
import re
from pathlib import Path
from types import ModuleType

from sqlalchemy import text

from kortravelweather import ops_console_sql
from kortravelweather.ops_console import OPS_CONSOLE_NAMESPACE, OPS_CONSOLE_SCHEMA

ROOT = Path(__file__).resolve().parents[1]
_0059_UPGRADE_SHA256 = "e1b584540f0a959ae7c66ef56097dfe8b7bfb6051421b2c8abcc40f2cb8eb206"
_0059_DOWNGRADE_SHA256 = "e5a5fc843a2211c15a4efd4a89a70cbbf4429dc5f0af6a49c963224a290d668d"


def _load(path: Path, name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _migration_0059() -> ModuleType:
    return _load(ROOT / "alembic/versions/0059_ops_console_ledger.py", "ops_console_0059")


def _sha(statements: tuple[str, ...]) -> str:
    return hashlib.sha256("\0".join(statements).encode("utf-8")).hexdigest()


def test_current_ddl_matches_pinned_common_generator() -> None:
    generator = _load(ROOT / "scripts/gen_ops_console_sql.py", "gen_ops_console_sql")
    assert generator.TARGET.read_text(encoding="utf-8") == generator.render()


def test_revision_0059_is_frozen() -> None:
    migration = _migration_0059()
    assert migration.revision == "0059_ops_console_ledger"
    assert migration.down_revision == "0058_export_attempt_failed_at"
    assert _sha(migration.UPGRADE_SQL) == _0059_UPGRADE_SHA256
    assert _sha(migration.DOWNGRADE_SQL) == _0059_DOWNGRADE_SHA256


def test_fresh_init_ddl_equals_migrated_ddl_while_0059_is_the_only_revision() -> None:
    migration = _migration_0059()
    assert migration.UPGRADE_SQL == ops_console_sql.OPS_CONSOLE_UPGRADE_SQL
    assert migration.DOWNGRADE_SQL == ops_console_sql.OPS_CONSOLE_DOWNGRADE_SQL


def test_ddl_has_the_ledger_and_store_objects() -> None:
    joined = "\n".join(ops_console_sql.OPS_CONSOLE_UPGRADE_SQL)
    s = OPS_CONSOLE_SCHEMA
    for name in (f"{s}.ops_event ", f"{s}.ops_event_seq", f"{s}.ops_event_watermark",
                 f"{s}.ops_event_pending", f"{s}.ops_event_txmark", f"{s}.emit_event(",
                 f"{s}.ops_live_ticket_claim", f"{s}.ops_bridge_state", f"{s}.ops_bridge_run",
                 f"{s}.ops_action ", f"{s}.ops_log ", f"{s}.ops_request_log", f"{s}.ops_call_log"):
        assert name in joined, name
    # seq 순서 = commit 순서의 전제(설계 §5.7): CACHE 1, 두 정수 advisory 키(weather 네임스페이스).
    assert "CACHE 1" in joined
    assert f"pg_advisory_xact_lock({OPS_CONSOLE_NAMESPACE}, 1)" in joined
    # 저장 표를 먼저, 원장을 나중에 지운다.
    down = ops_console_sql.OPS_CONSOLE_DOWNGRADE_SQL
    assert down.index(f"DROP TABLE IF EXISTS {s}.ops_action") < down.index(
        f"DROP TABLE IF EXISTS {s}.ops_event"
    )


def test_statements_carry_no_bind_markers() -> None:
    # 0059·init-db는 text()로 보낸다 — ':name' 표식이 있으면 bind로 오해된다.
    migration = _migration_0059()
    for statement in (*migration.UPGRADE_SQL, *migration.DOWNGRADE_SQL,
                      *ops_console_sql.OPS_CONSOLE_UPGRADE_SQL):
        assert not text(statement).compile().params, statement[:60]


_SOURCE_DIRS = (
    "src", "packages/kor-travel-weather-api/src", "packages/kor-travel-weather-dagster/src",
)
_GENERATED = {ROOT / "src/kortravelweather/ops_console_sql.py",
              ROOT / "src/kortravelweather/ops_console.py"}
# SQL 원문에서 확인하는 방어선이다. 운영 DB 역할 분리는 별도로 필요하다.
_LEDGER_TABLE = (
    r'(?:(?:"ops_console"|ops_console)\s*\.\s*)?'
    r'"?ops_event(?:_pending|_txmark|_watermark)?"?(?![\w])'
)
_DIRECT_LEDGER_WRITE = re.compile(
    rf"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?:ONLY\s+)?{_LEDGER_TABLE}"
    rf"|\bTRUNCATE(?:\s+TABLE)?\s+(?:[^;]*?,\s*)?(?:ONLY\s+)?{_LEDGER_TABLE}",
    re.IGNORECASE,
)
_SET_LEDGER_CONSTRAINTS = re.compile(
    r"\bSET\s+CONSTRAINTS\s+(?:ALL\b|[^;]*?\bops_event_txmark_apply\b)",
    re.IGNORECASE,
)


def _app_sources() -> list[Path]:
    files: list[Path] = []
    for directory in _SOURCE_DIRS:
        files += [p for p in (ROOT / directory).rglob("*.py") if p not in _GENERATED]
    return files


def test_app_code_never_changes_ledger_constraint_timing() -> None:
    # 원장 trigger가 transaction 중간에 원장 잠금을 잡게 된다(설계 §5.7 금지 ①).
    offenders = [str(p.relative_to(ROOT)) for p in _app_sources()
                 if _SET_LEDGER_CONSTRAINTS.search(p.read_text(encoding="utf-8"))]
    assert offenders == []


def test_app_code_never_writes_the_ledger_tables_directly() -> None:
    # runtime 역할 = 소유 역할이라 권한이 막지 않는다 — 코드 규칙을 시험으로 고정한다.
    offenders = [str(p.relative_to(ROOT)) for p in _app_sources()
                 if _DIRECT_LEDGER_WRITE.search(p.read_text(encoding="utf-8"))]
    assert offenders == []


def test_guard_detects_named_constraints_and_truncate_targets() -> None:
    assert _SET_LEDGER_CONSTRAINTS.search(
        "SET CONSTRAINTS ops_console.ops_event_txmark_apply IMMEDIATE"
    )
    assert _SET_LEDGER_CONSTRAINTS.search(
        'SET CONSTRAINTS other, "ops_console"."ops_event_txmark_apply" IMMEDIATE'
    )
    assert _DIRECT_LEDGER_WRITE.search('TRUNCATE TABLE other, ONLY "ops_console"."ops_event"')
    assert _DIRECT_LEDGER_WRITE.search("TRUNCATE ops_console.ops_event_watermark")
    assert not _DIRECT_LEDGER_WRITE.search("TRUNCATE ops_console.ops_event_backup")
