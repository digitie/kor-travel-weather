"""export 내부의 일시적 DB 읽기 오류 분류. 메시지나 SQL 원문을 사용하지 않는다."""

from kortravelcommon.pg_errors import original_sqlstate
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

#: API db_errors.CONTENTION_SQLSTATES와 동일한 읽기 경합.
_CONTENTION_SQLSTATES = frozenset({"57014", "55P03", "40P01", "40001", "53300"})


def is_transient_read_error(exc: Exception) -> bool:
    state = original_sqlstate(exc)
    return (
        state in _CONTENTION_SQLSTATES
        or isinstance(exc, PoolTimeoutError)
        or (isinstance(exc, OperationalError) and exc.connection_invalidated)
    )
