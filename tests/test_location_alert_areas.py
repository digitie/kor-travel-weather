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
            session.execute(
                update(target).where(target.c.location_id == "b").values(mapping_version="old")
            )
            assert refresh_location_alert_areas(session) == 1
            session.execute(update(loc).where(loc.c.location_id == "a").values(latitude=36))
            session.execute(
                update(addr)
                .where(addr.c.target_key == "b")
                .values(payload={"region": {"sido": "경기", "sigungu": "광주시"}}, status="error")
            )
            assert refresh_location_alert_areas(session) == 2
            assert set(session.scalars(select(target.c.location_id))) == {"b"}
            assert "L1013400" in session.scalars(select(target.c.area_code)).all()
            session.execute(update(loc).values(enabled=False))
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
            assert current["muan"].context.mapping_status == "unknown"
            assert current["muan"].unverified and not current["muan"].items
            body = repo.read_alert_events(bjd_code="46840", since=since, include_partial=opt_in)
            assert body["unverified_scope_count"] == 2
            assert len(body["events"]) == 1
            event = body["events"][0]
            assert event["area_code"] == "L1053400" and event["scope_status"] == "verified"
            assert event["area_name"] == "무안" and event["bjd_prefixes"] == ["46840"]
            assert ("scope" in event) == opt_in
    finally:
        repo.engine.dispose()
