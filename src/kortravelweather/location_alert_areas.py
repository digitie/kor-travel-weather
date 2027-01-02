"""저장된 역주소로 특보구역 대응을 갱신한다. 호출자가 트랜잭션을 소유한다."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime
from functools import cache
from itertools import batched

from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from sqlalchemy import (
    Connection,
    Row,
    Select,
    and_,
    delete,
    func,
    insert,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.orm import Session

from .alert_area_mapping import AreaMatch, area_mapping, location_areas
from .location_regions import location_region
from .models import kst_now
from .repository import Base


def install_area_tracking(connection: Connection) -> None:
    """0072와 create_schema에서 공용으로 사용한다."""
    pending = Base.metadata.tables["weather_alert_area_pending"]
    pending.create(connection, checkfirst=True)
    # 대기 행을 먼저 잠근다. 게시가 먼저 잠갔다면 게시 종료 후 새 링크도 제거한다.
    connection.exec_driver_sql("""
        CREATE OR REPLACE FUNCTION weather_mark_area_pending(key_id text)
        RETURNS void LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE weather_alert_area_pending SET mapping_version = NULL
                WHERE location_id = key_id;
            IF NOT FOUND THEN
                INSERT INTO weather_alert_area_pending (location_id)
                    SELECT location_id FROM weather_locations WHERE location_id = key_id
                    ON CONFLICT (location_id) DO UPDATE SET mapping_version = NULL;
            END IF;
            DELETE FROM weather_location_alert_areas WHERE location_id = key_id;
        END $$""")
    connection.exec_driver_sql("""
        CREATE OR REPLACE FUNCTION weather_location_area_changed()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'INSERT' OR
               (OLD.latitude, OLD.longitude, OLD.enabled) IS DISTINCT FROM
               (NEW.latitude, NEW.longitude, NEW.enabled) THEN
                PERFORM weather_mark_area_pending(NEW.location_id);
            END IF;
            RETURN NULL;
        END $$""")
    connection.exec_driver_sql("""
        CREATE OR REPLACE TRIGGER weather_location_area_dirty
        AFTER INSERT OR UPDATE OF latitude, longitude, enabled ON weather_locations
        FOR EACH ROW EXECUTE FUNCTION weather_location_area_changed()""")
    connection.exec_driver_sql("""
        CREATE OR REPLACE FUNCTION weather_address_area_changed()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'TRUNCATE' THEN
                UPDATE weather_alert_area_pending SET mapping_version = NULL;
                DELETE FROM weather_location_alert_areas;
                RETURN NULL;
            END IF;
            IF TG_OP = 'UPDATE' AND
                (OLD.provider_id, OLD.target_key, OLD.coordinate_key,
                 OLD.status IN ('ok','error'), OLD.payload #>> '{address,legal_dong_code}',
                 OLD.payload #>> '{region,sido}', OLD.payload #>> '{region,sigungu}')
                IS NOT DISTINCT FROM
                (NEW.provider_id, NEW.target_key, NEW.coordinate_key,
                 NEW.status IN ('ok','error'), NEW.payload #>> '{address,legal_dong_code}',
                 NEW.payload #>> '{region,sido}', NEW.payload #>> '{region,sigungu}')
            THEN RETURN NULL; END IF;
            IF TG_OP <> 'INSERT' AND OLD.provider_id = TG_ARGV[0] THEN
                PERFORM weather_mark_area_pending(OLD.target_key);
            END IF;
            IF TG_OP <> 'DELETE' AND NEW.provider_id = TG_ARGV[0] AND
               (TG_OP = 'INSERT' OR (OLD.provider_id, OLD.target_key)
                    IS DISTINCT FROM (NEW.provider_id, NEW.target_key)) THEN
                PERFORM weather_mark_area_pending(NEW.target_key);
            END IF;
            RETURN NULL;
        END $$""")
    connection.exec_driver_sql("""
        CREATE OR REPLACE TRIGGER weather_address_area_dirty
        AFTER INSERT OR UPDATE OR DELETE ON reverse_address_entries
        FOR EACH ROW EXECUTE FUNCTION weather_address_area_changed('vworld-kakao-reverse-v1')""")
    connection.exec_driver_sql("""
        CREATE OR REPLACE TRIGGER weather_address_area_reset
        AFTER TRUNCATE ON reverse_address_entries
        FOR EACH STATEMENT EXECUTE FUNCTION weather_address_area_changed()""")
    connection.exec_driver_sql("""
        INSERT INTO weather_alert_area_pending (location_id)
        SELECT location_id FROM weather_locations ON CONFLICT DO NOTHING""")


def drop_area_tracking(connection: Connection) -> None:
    connection.exec_driver_sql(
        "DROP TRIGGER IF EXISTS weather_address_area_reset ON reverse_address_entries"
    )
    connection.exec_driver_sql(
        "DROP TRIGGER IF EXISTS weather_address_area_dirty ON reverse_address_entries"
    )
    connection.exec_driver_sql(
        "DROP TRIGGER IF EXISTS weather_location_area_dirty ON weather_locations"
    )
    connection.exec_driver_sql("DROP FUNCTION IF EXISTS weather_address_area_changed()")
    connection.exec_driver_sql("DROP FUNCTION IF EXISTS weather_location_area_changed()")
    connection.exec_driver_sql("DROP FUNCTION IF EXISTS weather_mark_area_pending(text)")
    Base.metadata.tables["weather_alert_area_pending"].drop(connection, checkfirst=True)


def _located() -> Select:
    """켜진 위치의 좌표와 원천 주소, 마지막 성공 주소(없으면 비어 있다)."""
    loc = Base.metadata.tables["weather_locations"]
    addr = Base.metadata.tables["reverse_address_entries"]
    return (
        select(
            loc.c.location_id,
            loc.c.longitude,
            loc.c.latitude,
            loc.c.metadata["measurement_point"]["address"].as_string().label("source_address"),
            addr.c.coordinate_key,
            addr.c.payload["address"]["legal_dong_code"].as_string().label("bjd"),
            addr.c.payload["region"]["sido"].as_string().label("sido"),
            addr.c.payload["region"]["sigungu"].as_string().label("sigungu"),
        )
        .outerjoin(
            addr,
            and_(
                addr.c.provider_id == VworldKakaoAddressResolver.provider_id,
                addr.c.target_key == loc.c.location_id,
                addr.c.status.in_(["ok", "error"]),
            ),
        )
        .where(loc.c.enabled.is_(True))
    )


def _has_address(row: Row) -> bool:
    """좌표로 찾은 주소가 있는가. 조회가 오류로 끝나면 내용이 빈 행만 남을 수 있다."""
    return bool(row.bjd or row.sido) and row.coordinate_key == AddressTarget(
        row.location_id, row.longitude, row.latitude,
    ).coordinate_key


def _unaddressed_areas(row: Row, now: datetime) -> set[AreaMatch]:
    """주소를 찾지 못한 위치는 원천 주소나 확인된 표의 시군구로 잇는다."""
    region = location_region(
        row.location_id, float(row.latitude), float(row.longitude), row.source_address
    )
    if region is None:
        return set()
    return {
        AreaMatch(m.area_code, m.scope, f"{region.evidence}:{m.evidence.partition(':')[2]}")
        for m in location_areas(region.bjd_code, at=now)
    }


def _changed_without_address(session: Session, now: datetime) -> list[str]:
    """주소를 찾지 못한 위치 가운데 지금 대응이 저장된 것과 다른 것.

    원천 주소나 확인된 표가 바뀌어도 대기 표에는 남지 않는다. 몇 곳뿐이라 갱신할 때마다 견준다.
    """
    target = Base.metadata.tables["weather_location_alert_areas"]
    addr = Base.metadata.tables["reverse_address_entries"]
    blank = [
        func.coalesce(addr.c.payload[group][key].as_string(), "") == ""
        for group, key in (("address", "legal_dong_code"), ("region", "sido"))
    ]
    desired = {
        row.location_id: _unaddressed_areas(row, now)
        for row in session.execute(
            _located().where(or_(addr.c.target_key.is_(None), and_(*blank)))
        )
    }
    existing: dict[str, set[AreaMatch]] = defaultdict(set)
    if desired:
        for link in session.execute(
            select(target.c.location_id, target.c.area_code, target.c.scope, target.c.evidence)
            .where(target.c.location_id.in_(desired))
        ):
            existing[link.location_id].add(AreaMatch(link.area_code, link.scope, link.evidence))
    return [key for key, areas in desired.items() if areas != existing.get(key, set())]


def refresh_location_alert_areas(
    session: Session, *, location_ids: Sequence[str] | None = None, rebuild: bool = False
) -> int:
    """같은 좌표의 마지막 성공 주소를 쓰고, 없으면 원천 주소나 확인된 표의 시군구를 쓴다.

    어느 것도 없거나 비활성인 위치는 기존 대응도 지운다.
    """
    if location_ids is not None and not location_ids:
        return 0
    # 발표와 수동 재구축 사이에 서로 다른 판의 행을 섞지 않는다.
    session.execute(text("SELECT pg_advisory_xact_lock(1465017671, 437)"))
    session.flush()
    tables = Base.metadata.tables
    target = tables["weather_location_alert_areas"]
    version = area_mapping()["version"]
    now = kst_now()
    pending = tables["weather_alert_area_pending"]
    work = select(pending.c.location_id).order_by(pending.c.location_id).with_for_update()
    if location_ids is not None:
        work = work.where(pending.c.location_id.in_(location_ids))
    elif not rebuild:
        # IS DISTINCT FROM 대신 세 인덱스 범위로 NULL과 구판만 가져온다.
        v = pending.c.mapping_version
        work = work.where(or_(
            v.is_(None), v < version, v > version,
            pending.c.location_id.in_(_changed_without_address(session, now)),
        ))
    keys_to_process = session.scalars(work).all()
    if not keys_to_process:
        return 0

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
    addresses, location_id = _located(), tables["weather_locations"].c.location_id
    count = 0
    for batch in batched(keys_to_process, 2000, strict=False):
        existing: dict[str, set[AreaMatch]] = defaultdict(set)
        changed = set()
        for link in session.execute(old.where(target.c.location_id.in_(batch))):
            existing[link.location_id].add(AreaMatch(link.area_code, link.scope, link.evidence))
            if link.mapping_version != version:
                changed.add(link.location_id)
        replacements: list[dict[str, object]] = []
        for row in session.execute(addresses.where(location_id.in_(batch))):
            key = row.location_id
            if _has_address(row):
                desired = set(matches(row.bjd, row.sido, row.sigungu))
            else:
                desired = _unaddressed_areas(row, now)
            if existing.pop(key, set()) == desired and key not in changed:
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
        if changed:
            session.execute(delete(target).where(target.c.location_id.in_(changed)))
        if replacements:
            session.execute(insert(target), replacements)
        session.execute(
            update(pending).where(pending.c.location_id.in_(batch)).values(mapping_version=version)
        )
        count += len(batch)
    return count
