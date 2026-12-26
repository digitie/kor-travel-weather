"""저장된 역주소로 특보구역 대응을 갱신한다. 호출자가 트랜잭션을 소유한다."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from functools import cache
from itertools import batched

from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from sqlalchemy import and_, delete, insert, select, text
from sqlalchemy.orm import Session

from .alert_area_mapping import AreaMatch, area_mapping, location_areas
from .models import kst_now
from .repository import Base


def refresh_location_alert_areas(
    session: Session, *, location_ids: Sequence[str] | None = None
) -> int:
    """같은 좌표의 마지막 성공 주소만 허용한다. 누락·비활성은 기존 대응도 지운다."""
    if location_ids is not None and not location_ids:
        return 0
    # 발표와 수동 재구축 사이에 서로 다른 판의 행을 섞지 않는다.
    session.execute(text("SELECT pg_advisory_xact_lock(1465017671, 437)"))
    session.flush()
    tables = Base.metadata.tables
    target = tables["weather_location_alert_areas"]
    loc = tables["weather_locations"]
    addr = tables["reverse_address_entries"]
    version = area_mapping()["version"]
    now = kst_now()

    @cache
    def matches(code: str | None, sido: str | None, sigungu: str | None) -> tuple[AreaMatch, ...]:
        return tuple(location_areas(code, sido=sido, sigungu=sigungu, at=now))

    old = select(
        target.c.location_id,
        target.c.area_code,
        target.c.scope,
        target.c.evidence,
        target.c.mapping_version,
    )
    addresses = (
        select(
            loc.c.location_id,
            loc.c.longitude,
            loc.c.latitude,
            addr.c.coordinate_key,
            addr.c.payload["address"]["legal_dong_code"].as_string().label("bjd"),
            addr.c.payload["region"]["sido"].as_string().label("sido"),
            addr.c.payload["region"]["sigungu"].as_string().label("sigungu"),
        )
        .join(
            addr,
            and_(
                addr.c.provider_id == VworldKakaoAddressResolver.provider_id,
                addr.c.target_key == loc.c.location_id,
                addr.c.status.in_(["ok", "error"]),
            ),
        )
        .where(loc.c.enabled.is_(True))
    )
    if location_ids is not None:
        addresses = addresses.where(loc.c.location_id.in_(location_ids))
        old = old.where(target.c.location_id.in_(location_ids))

    existing: dict[str, set[AreaMatch]] = defaultdict(set)
    changed = set()
    for link in session.execute(old):
        existing[link.location_id].add(AreaMatch(link.area_code, link.scope, link.evidence))
        if link.mapping_version != version:
            changed.add(link.location_id)
    replacements: list[dict[str, object]] = []
    for row in session.execute(addresses):
        key = row.location_id
        if AddressTarget(key, row.longitude, row.latitude).coordinate_key != row.coordinate_key:
            continue
        desired = matches(row.bjd, row.sido, row.sigungu)
        if existing.pop(key, set()) == set(desired) and key not in changed:
            continue
        changed.add(key)
        replacements.extend(
            dict(
                location_id=key,
                area_code=m.area_code,
                scope=m.scope,
                evidence=m.evidence,
                mapping_version=version,
                updated_at=now,
            )
            for m in desired
        )
    changed.update(existing)
    for keys in batched(sorted(changed), 2000, strict=False):
        session.execute(delete(target).where(target.c.location_id.in_(keys)))
    for rows in batched(replacements, 2000, strict=False):
        session.execute(insert(target), list(rows))
    return len(changed)
