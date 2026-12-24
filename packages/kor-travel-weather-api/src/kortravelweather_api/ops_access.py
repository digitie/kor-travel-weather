"""Weather가 지원하는 동작과 서버가 인증한 관리자 권한의 교집합."""

from kortravelcommon.ops.action_handler import ActionAccess
from kortravelcommon.ops.actions import DEFAULT_ACTION_TIERS
from kortravelcommon.ops.collection_console import COLLECTION_ACTIONS
from kortravelcommon.ops.dagster_actions import DAGSTER_TARGETS
from kortravelcommon.ops.failure_actions import FAILURE_TARGETS
from kortravelcommon.ops.live import Principal

#: 서버가 계정 없이 admin token만으로 부른 운영 요청의 이름.
#: 계정이 하나이던 때의 기록도 이 이름이다.
ADMIN_ACTOR = "weather-admin"

#: 다른 계정의 동작까지 읽는 권한. 관리자만 가진다. 없으면 자기 동작만 본다.
AUDIT_SCOPE = "ops:audit"

# 공용 실행기에 동작이 추가돼도 Weather가 검토한 대상만 등록한다.
_TARGETS = {
    "job.launch": "job",
    **{
        name: DAGSTER_TARGETS[name]
        for name in (
            "run.cancel",
            "run.force_terminate",
            "run.reexecute",
            "schedule.start",
            "schedule.stop",
            "sensor.start",
            "sensor.stop",
        )
    },
    **{
        name: "signature"
        for name in (
            "failure.ack",
            "failure.mute",
            "failure.unmute",
        )
        if name in FAILURE_TARGETS
    },
    **COLLECTION_ACTIONS,
}
ACTION_SPECS = {name: (kind, DEFAULT_ACTION_TIERS[name]) for name, kind in _TARGETS.items()}
ACTION_SCOPES = {name: f"ops:action:{name}" for name in ACTION_SPECS}


def record_viewer(caller: Principal | ActionAccess) -> str | None:
    """동작 기록을 볼 계정. ``None``이면 모든 계정의 기록을 본다."""
    if AUDIT_SCOPE in caller.scopes:
        return None
    return caller.sub if isinstance(caller, Principal) else caller.actor


#: 동작 기록과 이름을 읽는 SQL의 조건. ``viewer``에 ``record_viewer``의 값을 준다.
OWN_RECORD = "(CAST(:viewer AS text) IS NULL OR actor=CAST(:viewer AS text))"


def action_access(principal: Principal, grants: frozenset[str] | None = None) -> ActionAccess:
    # 주체와 권한은 admin token을 확인한 뒤 읽은 것만 받는다. 본문의 것은 쓰지 않는다.
    actions = frozenset(
        name
        for name, scope in ACTION_SCOPES.items()
        if principal.sub.strip()
        and scope in principal.scopes
        and (grants is None or name in grants)
    )
    return ActionAccess(principal.sub, principal.scopes, actions)
