"""`ktwctl` 개발/운영 보조 명령."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence

from .models import WeatherLocation
from .repository import repository_from_settings
from .settings import get_settings


def _init_db() -> int:
    settings = get_settings()
    if not settings.database_url.startswith(("postgresql://", "postgresql+psycopg://")):
        raise RuntimeError(
            "ktwctl init-db는 PostgreSQL 전용입니다. "
            "운영 DB는 alembic upgrade head를 사용하세요."
        )
    repository = repository_from_settings(settings)
    repository.create_schema()
    for raw in settings.targets:
        provider_fields = {
            "mid_region_code",
            "mid_land_region_code",
            "mid_temperature_region_code",
            "mid_land_reg_id",
            "mid_ta_reg_id",
        }
        provider_values = {
            key: raw[key] for key in provider_fields if raw.get(key) is not None
        }
        payload = {key: value for key, value in raw.items() if key not in provider_fields}
        if provider_values:
            metadata = dict(payload.get("metadata") or {})
            metadata.update(provider_values)
            payload["metadata"] = metadata
        location = WeatherLocation.model_validate(payload)
        # Bootstrap is intentionally insert-only. Existing rows are owned by
        # the admin catalog; rerunning init-db must not resurrect disabled
        # anchors or overwrite coordinates/metadata after facts exist.
        if repository.get_location(location.location_id) is not None:
            continue
        try:
            repository.create_location(location)
        except ValueError:
            # Another bootstrap worker won the insert race.
            continue
    print(json.dumps({"database": settings.database_url, "targets_loaded": len(settings.targets)}))
    return 0


def _ops_console_reset() -> int:
    """DB 복원 뒤 운영 콘솔 원장 ``ledger_id``를 새로 뽑고 singleton·ACL을 다시 건다."""
    from .ops_console import reset_ops_console_after_restore

    engine = repository_from_settings().engine
    try:
        reset = reset_ops_console_after_restore(engine)
    finally:
        engine.dispose()
    print(json.dumps({"ops_console_reset": reset}))
    return 0


def _rotate_credentials(*, check: bool = False) -> int:
    """DB provider 키를 첫 암호화 key로 다시 암호화한다(key 교체 3단계, common AC-16).

    ① 새 key를 목록 맨 뒤에 더해 API·Dagster 모두 배포 → ② 맨 앞으로 옮겨 배포 → ③ 이 명령
    → ③' ``--check``로 모든 행이 첫 key만으로 읽히는지 확인(③ 뒤에 옛 설정 프로세스가 쓴 행을
    잡는다) → ④ 옛 key 제거. key가 없으면 ``SecretKeyMissing``으로 멈춘다. 지금 key 목록으로 읽을 수
    없는 행이 있으면 아무것도 바꾸지 않고 그 provider 이름만 알린다. 출력에 키·암호문은 없다.
    """
    settings = get_settings()
    cipher = settings.require_credential_cipher()
    repository = repository_from_settings(settings)
    try:
        if check:
            primary = settings.primary_credential_cipher()
            assert primary is not None  # require_credential_cipher가 막았다
            stale = sorted(repository.unreadable_provider_credentials(primary))
            print(json.dumps({"provider_credentials": {"needs_rotation": stale}}))
            return 1 if stale else 0
        unreadable = sorted(repository.unreadable_provider_credentials(cipher))
        if unreadable:
            print(json.dumps({"provider_credentials": {"unreadable": unreadable}}))
            return 1
        result = repository.rotate_provider_credentials(cipher)
    finally:
        repository.engine.dispose()
    print(json.dumps({"provider_credentials": result}))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ktwctl")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init-db", help="schema를 생성하고 env target을 등록")
    subparsers.add_parser(
        "ops-console-reset",
        help="DB 복원 뒤 운영 콘솔 원장 ledger_id 재발급(구독자가 스냅샷부터 다시 읽는다)",
    )
    rotate = subparsers.add_parser(
        "rotate-credentials",
        help="DB provider 키를 첫 암호화 key로 다시 암호화(key 교체 3단계)",
    )
    rotate.add_argument(
        "--check",
        action="store_true",
        help="바꾸지 않고 모든 행이 첫 key만으로 읽히는지 확인(옛 key 제거 전, 아니면 종료 코드 1)",
    )
    args = parser.parse_args(argv)
    if args.command == "init-db":
        return _init_db()
    if args.command == "ops-console-reset":
        return _ops_console_reset()
    if args.command == "rotate-credentials":
        return _rotate_credentials(check=args.check)
    parser.error(f"알 수 없는 명령: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
