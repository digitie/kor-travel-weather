from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from sqlalchemy import insert, select, update
from sqlalchemy.orm import Session

from kortravelweather.location_alert_areas import refresh_location_alert_areas
from kortravelweather.models import kst_now
from kortravelweather.repository import Base, WeatherRepository


def test_area_refresh_delta_coordinate_and_transaction(weather_test_database_url):
    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    tables = Base.metadata.tables
    loc = tables["weather_locations"]
    addr = tables["reverse_address_entries"]
    target = tables["weather_location_alert_areas"]
    now = kst_now()
    try:
        with Session(repo.engine) as session:
            for key in ("a", "b"):
                session.execute(
                    insert(loc).values(
                        location_id=key,
                        name=key,
                        longitude=128,
                        latitude=37,
                        created_at=now,
                        updated_at=now,
                        region_code="11B10101",
                    )
                )
                session.execute(
                    insert(addr).values(
                        provider_id=VworldKakaoAddressResolver.provider_id,
                        target_key=key,
                        coordinate_key=AddressTarget(key, 128, 37).coordinate_key,
                        longitude=128,
                        latitude=37,
                        checked_at=now,
                        failures=0,
                        status="ok",
                        payload={"address": {"legal_dong_code": "5115000000"}},
                    )
                )
            session.commit()
            assert refresh_location_alert_areas(session, location_ids=[]) == 0
            assert refresh_location_alert_areas(session, location_ids=["a"]) == 1
            assert set(session.scalars(select(target.c.location_id))) == {"a"}
            assert refresh_location_alert_areas(session) == 1
            assert set(session.scalars(select(target.c.scope))) == {"exact", "partial"}
            assert refresh_location_alert_areas(session) == 0
            session.commit()
            pending = tables["weather_alert_area_pending"]
            session.execute(
                update(pending).where(pending.c.location_id == "b").values(mapping_version="old")
            )
            assert refresh_location_alert_areas(session) == 1
            session.execute(update(loc).where(loc.c.location_id == "a").values(latitude=36))
            session.execute(
                update(addr)
                .where(addr.c.target_key == "b")
                .values(
                    # VWorld 도로명 항목이 남긴 7자리 도로명 코드
                    payload={
                        "address": {"legal_dong_code": "3185001"},
                        "region": {"sido": "경기", "sigungu": "광주시"},
                    },
                    status="error",
                )
            )
            assert session.scalar(select(target.c.location_id)) is None
            assert refresh_location_alert_areas(session) == 2
            assert set(session.scalars(select(target.c.location_id))) == {"b"}
            assert "L1013400" in session.scalars(select(target.c.area_code)).all()
            session.execute(update(loc).where(loc.c.location_id == "b").values(enabled=False))
            assert session.scalar(select(target.c.location_id)) is None
            assert refresh_location_alert_areas(session) == 1
            assert session.scalar(select(target.c.location_id)) is None
            session.rollback()
            assert set(session.scalars(select(target.c.location_id))) == {"a", "b"}
    finally:
        repo.engine.dispose()


def test_partial_publication_is_opt_in_and_does_not_cross_districts(weather_test_database_url):
    from datetime import timedelta

    from test_alert_event_store import publish, raw_row, source

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    try:
        since = kst_now() - timedelta(days=1)
        publish(repo, [source([raw_row(areaCode="L1022510", areaName="강릉평지")])])
        assert not repo.read_alert_events(bjd_code="51150", since=since)["events"]
        result = repo.read_alert_events(bjd_code="51150", since=since, include_partial=True)
        assert [event["scope"] for event in result["events"]] == ["partial"]
        assert result["events"][0]["bjd_prefixes"] == ["51150"]
        assert not repo.read_alert_events(bjd_code="51820", since=since, include_partial=True)[
            "events"
        ]
    finally:
        repo.engine.dispose()


def test_late_observation_uses_issue_time_for_retired_muan(weather_test_database_url):
    from datetime import timedelta

    from test_alert_event_store import publish, raw_row, source

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    try:
        since = kst_now() - timedelta(days=1)
        from kortravelweather.alert_projection import read_alerts

        tables = Base.metadata.tables
        with repo.engine.begin() as conn:
            conn.execute(
                insert(tables["weather_locations"]).values(
                    location_id="muan",
                    name="무안",
                    longitude=126.48,
                    latitude=34.99,
                    created_at=since,
                    updated_at=since,
                )
            )
            conn.execute(
                insert(tables["reverse_address_entries"]).values(
                    provider_id=VworldKakaoAddressResolver.provider_id,
                    target_key="muan",
                    coordinate_key=AddressTarget("muan", 126.48, 34.99).coordinate_key,
                    longitude=126.48,
                    latitude=34.99,
                    checked_at=since,
                    failures=0,
                    status="ok",
                    payload={
                        "address": {"legal_dong_code": "4684000000"},
                        "region": {"sido": "전남", "sigungu": "무안군"},
                    },
                )
            )
        rows = [
            raw_row(areaCode="L1053400", areaName="무안", tmFc=ts)
            for ts in ("202611050800", "202611250859", "202611250900")
        ]
        rows.append(raw_row(areaCode="L1182400", areaName="무안", tmFc="202611250901"))
        publish(repo, [source(rows)])
        for opt_in in (False, True):
            current = read_alerts(repo, ["muan"], include_partial=opt_in, now=kst_now())
            # 통합 뒤에는 옛 코드도 새 무안 구역에 잇는다. 구역을 나눈 북부와 남부는 일부다.
            assert current["muan"].context.mapping_status == "partial"
            body = repo.read_alert_events(bjd_code="46840", since=since, include_partial=opt_in)
            assert body["unverified_scope_count"] == 1
            assert sorted((e["area_code"], e["bjd_prefixes"]) for e in body["events"]) == [
                ("L1053400", ["46840"]),
                ("L1182400", ["12810", "46840"]),
            ]
            for event in body["events"]:
                assert event["scope_status"] == "verified" and event["area_name"] == "무안"
                assert ("scope" in event) == opt_in
    finally:
        repo.engine.dispose()


def test_no_stale_links_between_address_or_coordinate_change_and_publish(weather_test_database_url):
    from sqlalchemy import delete

    from kortravelweather.models import WeatherLocation

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    addr = Base.metadata.tables["reverse_address_entries"]
    links = Base.metadata.tables["weather_location_alert_areas"]
    location = WeatherLocation(location_id="moving", name="moving", longitude=128, latitude=37)
    now = kst_now()
    try:
        repo.upsert_location(location)
        with Session(repo.engine) as session:
            session.execute(
                insert(addr).values(
                    provider_id=VworldKakaoAddressResolver.provider_id,
                    target_key="moving",
                    coordinate_key=AddressTarget("moving", 128, 37).coordinate_key,
                    longitude=128,
                    latitude=37,
                    checked_at=now,
                    failures=0,
                    status="ok",
                    payload={"address": {"legal_dong_code": "5115000000"}},
                )
            )
            assert refresh_location_alert_areas(session) == 1
            session.commit()
            repo.patch_location("moving", {"name": "rename"})
            session.execute(update(addr).values(failures=1, status="error"))
            assert refresh_location_alert_areas(session) == 0
            assert session.scalar(select(links.c.area_code))
            session.commit()
            repo.patch_location("moving", {"latitude": 36})
            assert session.scalar(select(links.c.area_code)) is None
            assert refresh_location_alert_areas(session) == 1
            assert session.scalar(select(links.c.area_code)) is None
            session.commit()
            repo.upsert_location(location)
            assert refresh_location_alert_areas(session) == 1
            assert session.scalar(select(links.c.area_code))
            session.commit()
            repo.upsert_location(location.model_copy(update={"longitude": 129}))
            assert session.scalar(select(links.c.area_code)) is None
            session.execute(
                update(addr).values(
                    longitude=129, coordinate_key=AddressTarget("moving", 129, 37).coordinate_key
                )
            )
            assert refresh_location_alert_areas(session) == 1
            assert session.scalar(select(links.c.area_code))
            with session.begin_nested() as nested:
                session.connection().exec_driver_sql("TRUNCATE reverse_address_entries")
                assert session.scalar(select(links.c.area_code)) is None
                nested.rollback()
            assert session.scalar(select(links.c.area_code))
            session.execute(delete(addr))
            assert session.scalar(select(links.c.area_code)) is None
            assert refresh_location_alert_areas(session) == 1
            assert refresh_location_alert_areas(session) == 0
    finally:
        repo.engine.dispose()


def test_address_invalidation_waits_for_publish_and_removes_just_created_links(
    weather_test_database_url,
):
    from concurrent.futures import ThreadPoolExecutor
    from queue import Queue
    from time import monotonic, sleep

    from sqlalchemy import text

    from kortravelweather.models import WeatherLocation

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    addr = Base.metadata.tables["reverse_address_entries"]
    links = Base.metadata.tables["weather_location_alert_areas"]
    worker_pid: Queue[int] = Queue()

    def change_address():
        with repo.engine.begin() as conn:
            conn.exec_driver_sql("SET LOCAL lock_timeout = '10s'")
            worker_pid.put(conn.scalar(text("select pg_backend_pid()")))
            conn.execute(
                update(addr)
                .where(addr.c.target_key == "race")
                .values(payload={"address": {"legal_dong_code": "4161000000"}})
            )

    try:
        repo.upsert_location(
            WeatherLocation(location_id="race", name="race", longitude=128, latitude=37)
        )
        with ThreadPoolExecutor(max_workers=1) as pool, Session(repo.engine) as session:
            session.execute(
                insert(addr).values(
                    provider_id=VworldKakaoAddressResolver.provider_id,
                    target_key="race",
                    coordinate_key=AddressTarget("race", 128, 37).coordinate_key,
                    longitude=128,
                    latitude=37,
                    checked_at=kst_now(),
                    failures=0,
                    status="ok",
                    payload={"address": {"legal_dong_code": "5115000000"}},
                )
            )
            session.commit()
            assert refresh_location_alert_areas(session) == 1
            assert session.scalar(select(links.c.area_code))
            future = pool.submit(change_address)
            pid = worker_pid.get(timeout=5)
            deadline = monotonic() + 5
            while not session.scalar(
                text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))"), {"pid": pid}
            ):
                assert monotonic() < deadline
                sleep(0.02)
            session.commit()
            future.result(timeout=5)
            assert session.scalar(select(links.c.area_code)) is None
            assert refresh_location_alert_areas(session) == 1
            assert "L1013400" in session.scalars(select(links.c.area_code)).all()
    finally:
        repo.engine.dispose()
