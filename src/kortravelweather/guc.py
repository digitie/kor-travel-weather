"""연결의 시간 GUC를 ms로 읽는다 — ``pg_settings`` 대신 ``current_setting``.

``pg_settings`` 뷰는 이름 하나를 찾을 때도 서버의 GUC 전체(수백 개)를 펼친다
(``pg_show_all_settings()``). CPU가 포화된 odroid(Cortex-A55)에서 한 번에 약 11 ms였고, 수집·export
transaction마다 lock 상한을 정하려고 읽어 2026-11-17~12-03 760만 번, 88,000초를 썼다.
``current_setting``은 이름 하나를 hash로 찾는다.

값은 매번 서버에서 읽는다(프로세스 cache 아님). ``statement_timeout``·``lock_timeout``은
session·transaction마다 바뀌고, ``deadlock_timeout``도 reload로 바뀔 수 있다.
"""

from __future__ import annotations

import os
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import make_url

#: ``current_setting(n)``을 ms 정수로. 시간 GUC는 0이면 단위 없이 ``0``, 아니면 나누어떨어지는
#: 가장 큰 단위로 보인다(``1s``, ``1500ms``, ``1min``). 단위 없는 정수는 이미 기본 단위(ms)다.
_MS = (
    "CASE WHEN current_setting({n}) ~ '^-?[0-9]+$' THEN current_setting({n})::bigint "
    "ELSE round(extract(epoch FROM current_setting({n})::interval) * 1000)::bigint END"
)

#: partition DDL·수집 transaction의 lock 상한: ``deadlock_timeout``의 세 배, 최소 2초
#: (``partitions.ddl_lock_timeout_ms``가 이유를 적는다).
DDL_LOCK_TIMEOUT_FLOOR_MS = 2000
DDL_LOCK_TIMEOUT_DEADLOCK_FACTOR = 3
_DDL_LOCK_TIMEOUT_MS = (
    f"greatest({DDL_LOCK_TIMEOUT_FLOOR_MS}, "
    f"{DDL_LOCK_TIMEOUT_DEADLOCK_FACTOR} * {_MS.format(n=repr('deadlock_timeout'))})"
)


#: 앱 연결(``WeatherRepository``)의 시작 옵션. JIT은 끈다: odroid(Cortex-A55)에서 LLVM JIT이
#: 함수 하나에 17~31 ms였고 비용 10만을 넘는 짧은 OLTP 조회마다 수백 ms를 더했다
#: (2026-11-17~12-03 weather DB 5,783초, 대부분 export fresh run 조회의 호출당 234 ms).
#: 큰 정리 조회도 JIT이 오히려 느렸고(단기예보 정리 on 1,541 ms·off 747 ms,
#: ``docs/architecture/shortterm-retention.md``) 이미 ``SET LOCAL jit = off``를 건다.
APP_STARTUP_OPTIONS = ("-c jit=off",)


def startup_options(database_url: str, defaults: tuple[str, ...]) -> dict[str, str]:
    """``connect_args``의 libpq ``options``: 기본값, ``PGOPTIONS``, URL ``options`` 순서.

    libpq는 ``options`` 인자가 있으면 ``PGOPTIONS`` 환경변수를 읽지 않고, SQLAlchemy는
    ``connect_args``가 URL의 같은 이름 인자를 덮어쓴다. 그래서 셋을 이어 붙인다. 같은 설정을
    여러 번 주면 뒤의 것이 이기므로 운영자가 ``PGOPTIONS``나 URL로 준 값이 기본값보다 우선한다.
    """
    parts = list(defaults)
    environment = os.environ.get("PGOPTIONS", "").strip()
    if environment:
        parts.append(environment)
    given = make_url(database_url).query.get("options")
    if isinstance(given, tuple):
        given = " ".join(given)
    if given:
        parts.append(given)
    return {"options": " ".join(parts)} if parts else {}


def settings_ms(connection: Any, *names: str) -> dict[str, int]:
    """``names``의 현재 값(ms). ``connection``은 SQLAlchemy ``Connection``이나 ``Session``."""
    rows = connection.execute(
        text(f"SELECT n, {_MS.format(n='n')} FROM unnest(CAST(:names AS text[])) AS n"),
        {"names": list(names)},
    ).all()
    return {str(name): int(value) for name, value in rows}


def ddl_lock_timeout_ms(connection: Any) -> int:
    """``deadlock_timeout``의 세 배(최소 2초)를 ms로."""
    return int(connection.execute(text(f"SELECT {_DDL_LOCK_TIMEOUT_MS}")).scalar_one())


def set_local_ddl_lock_timeout(connection: Any) -> None:
    """``SET LOCAL lock_timeout``을 ``ddl_lock_timeout_ms``로 — 왕복 한 번.

    읽고(SELECT) 다시 쓰는(SET LOCAL) 두 왕복을 한 문장으로 합친다. 수집·export transaction마다
    부르는 가장 잦은 경로다.
    """
    connection.execute(
        text(f"SELECT set_config('lock_timeout', ({_DDL_LOCK_TIMEOUT_MS})::text || 'ms', true)")
    )


def set_local_statement_limits(connection: Any, *, statement_cap_ms: int, idle_cap_ms: int) -> None:
    """이 transaction의 문장·유휴 상한을 연결의 지금 값과 상한 중 더 엄격한 값으로 — 왕복 한 번.

    0은 무제한이라 상한을 쓴다. 예전에는 두 값을 읽고(SELECT) 다시 쓰는(set_config) 두 왕복이었다 —
    수집 chunk transaction마다 든다.
    """
    statement = _MS.format(n="'statement_timeout'")
    idle = _MS.format(n="'idle_in_transaction_session_timeout'")
    connection.execute(
        text(
            "SELECT set_config('statement_timeout', (CASE WHEN s = 0 THEN :statement_cap "
            "ELSE least(s, :statement_cap) END)::text || 'ms', true), "
            "set_config('idle_in_transaction_session_timeout', (CASE WHEN i = 0 THEN :idle_cap "
            "ELSE least(i, :idle_cap) END)::text || 'ms', true) "
            f"FROM (SELECT {statement} AS s, {idle} AS i) AS current_limits"
        ),
        {"statement_cap": int(statement_cap_ms), "idle_cap": int(idle_cap_ms)},
    )
