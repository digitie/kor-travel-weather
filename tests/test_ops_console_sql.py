# SPDX-License-Identifier: GPL-3.0-or-later
"""운영 콘솔 원장 DDL 시험(OPS-CONSOLE-ADOPT-20261212).

- 현재 DDL(``ops_console_sql.py``)은 핀한 kor-travel-common 생성기 출력과 같아야 한다(drift).
- revision 0059와 0061은 각자의 SQL을 파일 안에 얼리고 sha256으로 고정한다.
- 0061 변경은 기존 DB와 fresh init의 action store 선언에 모두 들어가야 한다.
- 원장 우회 금지(설계 §5.7 "금지"): 앱 코드에 ``SET CONSTRAINTS ALL``이 없다. weather는 runtime 역할
  =
  소유 역할이라 권한으로 강제되지 않으므로, 원장 표 직접 쓰기도 코드에서 찾아 막는다.
"""

from __future__ import annotations

import hashlib
import importlib.util
import re
import shutil
import subprocess
import sys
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
    assert generator.TARGET.read_bytes() == generator.render().encode("utf-8")


def test_revision_0059_is_frozen() -> None:
    migration = _migration_0059()
    assert migration.revision == "0059_ops_console_ledger"
    assert migration.down_revision == "0058_export_attempt_failed_at"
    assert _sha(migration.UPGRADE_SQL) == _0059_UPGRADE_SHA256
    assert _sha(migration.DOWNGRADE_SQL) == _0059_DOWNGRADE_SHA256


def _migration_0061() -> ModuleType:
    return _load(ROOT / "alembic/versions/0061_ops_console_store_patch.py", "ops_console_0061")


def test_revision_0061_is_frozen() -> None:
    migration = _migration_0061()
    assert migration.down_revision == "0060_ops_console_bridge"
    assert _sha(migration.UPGRADE_SQL) == (
        "edd7d17a08813ae1c44b3e870f09a8ea64d6c6b9ef1d3d7422d312bd67fd897f"
    )
    assert _sha(migration.DOWNGRADE_SQL) == (
        "766bad46a99a28afc7c1eae563e197e364ce47bef00ad1354dbe3e502e70610b"
    )


def _migration_0064() -> ModuleType:
    return _load(ROOT / "alembic/versions/0064_ops_operator_resolve.py", "ops_console_0064")


def test_revision_0064_freezes_common_store_patch() -> None:
    from kortravelcommon.ops.store import store_patch_sql

    migration = _migration_0064()
    assert migration.down_revision == "0063_admin_settings"
    generator = _load(ROOT / "scripts/gen_ops_console_sql.py", "gen_ops_console_sql_0064")
    # 핀한 Common(py-v1.7.0)의 patch와 같다. 핀을 올려 patch가 바뀌면 새 revision으로 옮긴다.
    frozen, expected = migration.UPGRADE_SQL, tuple(store_patch_sql(generator.ledger_config()))
    assert frozen == expected
    # 내림은 Common store_patch_downgrade_sql과 같다: 운영자 확정 행이 있으면 거절하고,
    # 0061의 감사 보호 함수로 되돌린 뒤 늘어난 열·제약·색인을 지운다.
    from kortravelcommon.ops.store import store_patch_downgrade_sql

    assert migration.DOWNGRADE_SQL == tuple(store_patch_downgrade_sql(generator.ledger_config()))
    assert migration.DOWNGRADE_SQL[2] == _migration_0061().UPGRADE_SQL[2]


def test_fresh_init_and_migration_use_the_same_action_audit_guard() -> None:
    current = ops_console_sql.OPS_CONSOLE_UPGRADE_SQL
    guard = next(sql for sql in _migration_0064().UPGRADE_SQL
                 if sql.startswith("CREATE OR REPLACE FUNCTION ops_console.ops_action_guard()"))
    assert guard in current
    action = next(sql for sql in current if sql.startswith("CREATE TABLE ops_console.ops_action "))
    for column in ("resolved_by", "resolved_request_id", "resolution_actor", "resolution_reason"):
        assert column in action
    assert _migration_0059().DOWNGRADE_SQL == ops_console_sql.OPS_CONSOLE_DOWNGRADE_SQL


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
                      *_migration_0061().UPGRADE_SQL, *_migration_0061().DOWNGRADE_SQL,
                      *_migration_0064().UPGRADE_SQL, *_migration_0064().DOWNGRADE_SQL,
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


def test_freeze_cli_does_not_import_output_or_write_during_check(tmp_path: Path) -> None:
    script = tmp_path / "scripts/gen_ops_console_sql.py"
    package = tmp_path / "src/kortravelweather"
    script.parent.mkdir()
    package.mkdir(parents=True)
    shutil.copyfile(ROOT / "scripts" / script.name, script)
    (package / "__init__.py").touch()
    shutil.copyfile(ROOT / "src/kortravelweather/ops_console_config.py",
                    package / "ops_console_config.py")
    target = package / "ops_console_sql.py"
    expected = (ROOT / "src/kortravelweather/ops_console_sql.py").read_bytes()

    def cli(*args: str) -> int:
        return subprocess.run(
            [sys.executable, "-B", str(script), *args],
            cwd=tmp_path,
            env={"PYTHONPATH": ":".join([str(package.parent), *sys.path])},
            capture_output=True, check=False,
        ).returncode

    assert cli("--check") == 1 and not target.exists()
    for invalid in (b"raise RuntimeError()", expected.replace(b"\n", b"\r\n")):
        target.write_bytes(invalid)
        assert cli("--check") == 1 and target.read_bytes() == invalid
    assert cli() == 0 and target.read_bytes() == expected
    assert cli("--check") == 0
