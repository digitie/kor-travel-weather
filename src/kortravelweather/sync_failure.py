"""실패한 sync run의 안정된 원인 서명(signature).

같은 원인이 이어지는 실패를 한 번만 알리려면 오류 메시지가 아니라 원인으로 비교해야 한다.
메시지에는 행 수·page·``totalCount`` 같은 값이 섞여 매 run 달라진다(python-krforest-api
envelope 메시지 등). 서명은 ``예외 클래스 이름`` + (있으면) ``:failure_kind``/``code``/
``result_code`` 하나다. 값·키·URL은 싣지 않는다.

서명은 ``weather_sync_runs.error`` 앞에 ``[서명] 메시지``로 붙여 둔다(열을 더하지 않는다).
API metrics scrape가 이것을 읽어 ``ktw_sync_failing{provider,dataset,cause}``의 ``cause``로 쓴다.
failed run 행은 실패마다 남기고(감사 기록, 마지막 메시지가 보인다), 같은 원인이 다시 울리지 않게
하는 것은 그 상태 경보다.
"""

from __future__ import annotations

import re

#: 서명 최대 길이. Prometheus label 값이 되므로 짧게 자른다.
SIGNATURE_MAX = 80
#: 서명 없는 failed run(서명을 붙이지 않는 수집 경로)의 cause.
UNCLASSIFIED = "unclassified"

_UNSAFE = re.compile(r"[^A-Za-z0-9_.:-]")
_PREFIX = re.compile(r"^\[(?P<signature>[A-Za-z0-9_.:-]{1,80})\] ")
_KIND_ATTRIBUTES = ("failure_kind", "code", "result_code")


def _clean(value: str) -> str:
    return _UNSAFE.sub("_", value)[:SIGNATURE_MAX]


def failure_signature(exc: BaseException) -> str:
    """``exc``의 원인 서명. 같은 클래스·같은 종류면 메시지가 달라도 같다."""
    name = type(exc).__name__
    for attribute in _KIND_ATTRIBUTES:
        kind = getattr(exc, attribute, None)
        if isinstance(kind, str) and kind.strip():
            return _clean(f"{name}:{kind.strip()}")
    return _clean(name)


def error_with_signature(exc: BaseException, message: str) -> str:
    """``[서명] 메시지``. 메시지는 호출부가 이미 가렸다(redact)고 본다."""
    return f"[{failure_signature(exc)}] {message}"


def signature_of(error: str | None) -> str | None:
    """``weather_sync_runs.error``에 붙인 서명. 없으면 None."""
    if not error:
        return None
    match = _PREFIX.match(error)
    return match.group("signature") if match else None
