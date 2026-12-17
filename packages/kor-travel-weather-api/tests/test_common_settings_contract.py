"""설정 응답 DTO가 공용 ``kortravelcommon`` 설정·역할 계약과 어긋나지 않는지 확인한다.

hint 형식(``***`` + 저장한 끝 4자)과 기록 id(정수)는 기존 API 그대로 두므로 필드 이름만 대조한다.
"""

from __future__ import annotations

from dataclasses import fields

from kortravelcommon import admin_roles, settings
from kortravelweather_api.roles import ROLE_ORDER, expand_roles, parse_roles
from kortravelweather_api.routers.admin_settings import AuthEventRecord, SecretStatus


def test_secret_status_fields_match_common() -> None:
    assert set(SecretStatus.model_fields) == {item.name for item in fields(settings.SecretStatus)}


def test_auth_event_fields_match_common() -> None:
    assert set(AuthEventRecord.model_fields) == {
        item.name for item in fields(settings.AuthEventRecord)
    }


def test_roles_follow_common_baseline() -> None:
    assert ROLE_ORDER == admin_roles.BASELINE_ROLES
    assert parse_roles(" Admin ") == frozenset({"admin"})
    assert parse_roles("viewer,operator") == frozenset({"viewer", "operator"})
    for raw in (None, "", " , ", "root", "viewer,root", "x" * 200):
        assert parse_roles(raw) is None
    assert expand_roles(frozenset({"operator"})) == ("viewer", "operator")
    assert expand_roles(frozenset({"admin"})) == ROLE_ORDER
