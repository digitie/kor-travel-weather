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


def _provider_keys(arguments: Sequence[str]) -> int:
    """저장한 외부 API 키의 상태를 보고 암호화 키를 바꾼다(명령은 common ``provider_keys.cli``).

    키 교체: ① 새 암호화 키를 목록 맨 뒤에 더해 API·Dagster 모두 배포 → ② 맨 앞으로 옮겨 배포
    → ③ ``rotate`` → ④ ``rotate --check``가 0인지 확인 → ⑤ 옛 키를 뺀다.
    값과 암호문은 출력하지 않는다.
    """
    from kortravelcommon.provider_keys.cli import main as provider_keys_main

    from .provider_keys import build_provider_keys

    settings = get_settings()
    engine = repository_from_settings(settings).engine
    try:
        return provider_keys_main(
            build_provider_keys(engine, settings), arguments, actor="ktwctl"
        )
    finally:
        engine.dispose()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ktwctl")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init-db", help="schema를 생성하고 env target을 등록")
    subparsers.add_parser(
        "ops-console-reset",
        help="DB 복원 뒤 운영 콘솔 원장 ledger_id 재발급(구독자가 스냅샷부터 다시 읽는다)",
    )
    provider_keys = subparsers.add_parser(
        "provider-keys", add_help=False,
        help="저장한 외부 API 키: status, rotate [--check], clear <이름>",
    )
    provider_keys.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    if args.command == "init-db":
        return _init_db()
    if args.command == "ops-console-reset":
        return _ops_console_reset()
    if args.command == "provider-keys":
        return _provider_keys(args.arguments)
    parser.error(f"알 수 없는 명령: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
