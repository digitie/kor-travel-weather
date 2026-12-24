"""파생 주소 갱신은 원천·좌표·관리자 설정을 수정하지 않는다."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from kortravelcommon.reverse_address import AddressResolver, reverse_address_tables
from sqlalchemy import MetaData, create_engine, insert, select, update

from kortravelweather.address_refresh import (
    address_source,
    address_targets,
    run_address_refresh,
)
from kortravelweather.repository import WeatherLocationRow
from kortravelweather.settings import WeatherSettings


class Resolver(AddressResolver):
    provider_id = "vworld-kakao-reverse-v1"

    def reverse(self, target):
        return {
            "provider": "fixture",
            "address": {"full": "새 주소"},
            "region": {"sido": "새 지역"},
        }


def test_current_address_is_separate_from_weather_source(tmp_path):
    engine = create_engine("sqlite:///" + str(tmp_path / "address.db"))
    metadata = MetaData()
    reverse_address_tables(metadata)
    WeatherLocationRow.__table__.to_metadata(metadata)
    metadata.create_all(engine)
    now = datetime.now(UTC)
    with engine.begin() as conn:
        conn.execute(
            insert(WeatherLocationRow.__table__),
            [
                {
                    "location_id": "active",
                    "name": "기준 지점",
                    "longitude": 127,
                    "latitude": 37,
                    "region_code": "원천 지역",
                    "nx": 60,
                    "ny": 127,
                    "enabled": True,
                    "metadata": {"admin_note": "보존"},
                    "created_at": now,
                    "updated_at": now,
                },
                {
                    "location_id": "disabled",
                    "name": "비활성",
                    "longitude": 127,
                    "latitude": 37,
                    "enabled": False,
                    "region_code": None,
                    "nx": None,
                    "ny": None,
                    "metadata": {},
                    "created_at": now,
                    "updated_at": now,
                },
            ],
        )
    repository = SimpleNamespace(engine=engine)
    settings = WeatherSettings(_env_file=None, environment="development")
    try:
        result = run_address_refresh(repository, settings, force=True, resolver=Resolver())
        assert result["processed"] == result["requests"] == 1
        source = address_source(repository)
        assert source.summary()["total"] == 1
        assert source.sample()[0]["address"]["full"] == "새 주소"
        with engine.connect() as conn:
            row = (
                conn.execute(
                    select(WeatherLocationRow.__table__).where(
                        WeatherLocationRow.location_id == "active"
                    )
                )
                .mappings()
                .one()
            )
        assert row["region_code"] == "원천 지역"
        assert row["metadata"] == {"admin_note": "보존"}
        assert (row["nx"], row["ny"], float(row["longitude"]), float(row["latitude"])) == (
            60,
            127,
            127,
            37,
        )
    finally:
        engine.dispose()


def test_targets_count_the_same_due_locations_as_the_refresh(tmp_path):
    """수집 화면이 세는 "때가 된 위치"가 실제로 갱신할 위치와 같다."""
    engine = create_engine("sqlite:///" + str(tmp_path / "targets.db"))
    metadata = MetaData()
    entries, _ = reverse_address_tables(metadata)
    WeatherLocationRow.__table__.to_metadata(metadata)
    metadata.create_all(engine)
    now = datetime.now(UTC)
    past, soon, later = (now + timedelta(days=days) for days in (-1, 3, 90))
    provider = address_source(SimpleNamespace(engine=engine)).store.provider_id
    # 이름: (상태, 다음 갱신, 다음 재시도, 경도, 켜짐, 제공자)
    cases = {
        "none": None,
        "fresh": ("ok", later, None, 127, True, provider),
        "nothing-there": ("not_found", soon, None, 127, True, provider),
        "old": ("ok", past, None, 127, True, provider),
        "unknown": ("ok", None, None, 127, True, provider),
        "moved": ("ok", later, None, 126, True, provider),
        "failed-waiting": ("error", past, later, 127, True, provider),
        "failed-due": ("error", later, past, 127, True, provider),
        "off": ("ok", past, None, 127, False, provider),
        "other-provider": ("ok", later, None, 127, True, "other"),
    }
    with engine.begin() as conn:
        for name, case in cases.items():
            conn.execute(insert(WeatherLocationRow.__table__), {
                "location_id": name, "name": name, "longitude": 127, "latitude": 37,
                "enabled": case is None or case[4], "metadata": {},
                "created_at": now, "updated_at": now,
            })
            if case is not None:
                conn.execute(insert(entries), {
                    "provider_id": case[5], "target_key": name, "coordinate_key": name,
                    "longitude": case[3], "latitude": 37, "status": case[0], "checked_at": now,
                    "next_refresh_at": case[1], "next_retry_at": case[2], "failures": 0,
                })
        found = conn.execute(address_targets(now)).one()
    try:
        summary = address_source(SimpleNamespace(engine=engine)).summary()
        due = found.total - found.waiting
        assert (found.total, due) == (summary["total"], summary["due"]) == (9, 6)
        assert found.next_check_at.replace(tzinfo=UTC) == soon
    finally:
        engine.dispose()


@pytest.mark.parametrize("change", [{"enabled": False}, {"longitude": 128}, {"latitude": 38}])
def test_summary_does_not_reuse_confirmation_from_disabled_or_moved_location(tmp_path, change):
    engine = create_engine("sqlite:///" + str(tmp_path / "moved-address.db"))
    metadata = MetaData()
    reverse_address_tables(metadata)
    WeatherLocationRow.__table__.to_metadata(metadata)
    metadata.create_all(engine)
    now = datetime.now(UTC)
    with engine.begin() as conn:
        conn.execute(insert(WeatherLocationRow.__table__), {
            "location_id": "active", "name": "기준 지점", "longitude": 127, "latitude": 37,
            "enabled": True, "region_code": "원천 지역", "nx": 60, "ny": 127,
            "metadata": {"admin_note": "보존"}, "created_at": now, "updated_at": now,
        })
    repository = SimpleNamespace(engine=engine)
    settings = WeatherSettings(_env_file=None, environment="development")
    try:
        run_address_refresh(repository, settings, force=True, resolver=Resolver())
        source = address_source(repository)
        previous = source.store.row("active")
        assert source.summary()["last_resolved_at"] is not None
        with engine.begin() as conn:
            conn.execute(update(WeatherLocationRow.__table__).values(**change))
        summary = source.summary()
        assert summary["last_resolved_at"] is None
        assert summary["items"] == []
        assert source.store.row("active") == previous
        with engine.connect() as conn:
            current = conn.execute(select(WeatherLocationRow.__table__)).mappings().one()
        assert current["region_code"] == "원천 지역"
        assert current["metadata"] == {"admin_note": "보존"}
        assert (current["nx"], current["ny"]) == (60, 127)
    finally:
        engine.dispose()
