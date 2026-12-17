"""연결의 시간 GUC를 ms로 읽는다 — ``pg_settings`` 대신 ``current_setting``.

``pg_settings`` 뷰는 이름 하나를 찾을 때도 서버의 GUC 전체(수백 개)를 펼친다
(``pg_show_all_settings()``). CPU가 포화된 odroid(Cortex-A55)에서 한 번에 약 11 ms였고, 수집·export
transaction마다 lock 상한을 정하려고 읽어 2026-11-17~12-03 760만 번, 88,000초를 썼다.
``current_setting``은 이름 하나를 hash로 찾는다.

값은 매번 서버에서 읽는다(프로세스 cache 아님). ``statement_timeout``·``lock_timeout``은
session·transaction마다 바뀌고, ``deadlock_timeout``도 reload로 바뀔 수 있다.

GUC 읽기·transaction 상한 도우미의 정본은 common ``kortravelcommon.pg_guc``(extra ``pg``)다(2026-12
이관, 원천은 이 모듈). 이 모듈은 앱 시작 옵션(:data:`APP_STARTUP_OPTIONS`)만 소유하고 나머지는 다시
내보낸다. 이관으로 ``set_local_statement_limits``의 상한 인자가 양의 정수가 아니면 ``ValueError``다.
"""


from __future__ import annotations

from kortravelcommon.pg_guc import (
    DDL_LOCK_TIMEOUT_DEADLOCK_FACTOR,
    DDL_LOCK_TIMEOUT_FLOOR_MS,
    ddl_lock_timeout_ms,
    set_local_ddl_lock_timeout,
    set_local_statement_limits,
    settings_ms,
    startup_options,
)

__all__ = [
    "APP_STARTUP_OPTIONS",
    "DDL_LOCK_TIMEOUT_DEADLOCK_FACTOR",
    "DDL_LOCK_TIMEOUT_FLOOR_MS",
    "ddl_lock_timeout_ms",
    "set_local_ddl_lock_timeout",
    "set_local_statement_limits",
    "settings_ms",
    "startup_options",
]

#: 앱 연결(``WeatherRepository``)의 시작 옵션. JIT은 끈다: odroid(Cortex-A55)에서 LLVM JIT이
#: 함수 하나에 17~31 ms였고 비용 10만을 넘는 짧은 OLTP 조회마다 수백 ms를 더했다
#: (2026-11-17~12-03 weather DB 5,783초, 대부분 export fresh run 조회의 호출당 234 ms).
#: 큰 정리 조회도 JIT이 오히려 느렸다(옛 단기예보 행 정리 on 1,541 ms·off 747 ms, 2026-10).
APP_STARTUP_OPTIONS = ("-c jit=off",)
