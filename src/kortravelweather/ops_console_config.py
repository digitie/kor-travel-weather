# SPDX-License-Identifier: GPL-3.0-or-later
# Origin: kor-travel-weather@ab6a2b21010b8e443e5d5e6f12f1fc9f7fc83204
# Derived-From: src/kortravelweather/ops_console.py
"""생성된 SQL 모듈을 읽지 않아도 쓸 수 있는 Weather 운영 원장 설정."""

OPS_CONSOLE_SCHEMA = "ops_console"
#: 'KW' + 0x00B0 — geo(``0x4B47_00B0``)와 같은 규칙으로 고른 앱 네임스페이스 int4.
OPS_CONSOLE_NAMESPACE = 0x4B57_00B0
OPS_CONSOLE_SCHEMA_KEY = 0
OPS_CONSOLE_LEDGER_KEY = 1
OPS_CONSOLE_BRIDGE_KEY = 2
OPS_CONSOLE_LOCK_TIMEOUT = "30s"
OPS_CONSOLE_RUNTIME_ROLES: tuple[str, ...] = ()
OPS_CONSOLE_MAINTENANCE_ROLES: tuple[str, ...] = ()
