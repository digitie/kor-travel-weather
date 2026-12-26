"""0072는 수집을 기다리지 않고 기존 주소와 발표만으로 읽을 수 있어야 한다."""

from runpy import run_path

from alembic.migration import MigrationContext
from alembic.operations import Operations
from kortravelcommon.address_providers import VworldKakaoAddressResolver
from kortravelcommon.reverse_address import AddressTarget
from sqlalchemy import insert, inspect, select
from test_alert_event_store import publish, raw_row, source
from test_alert_event_store import repo as repo

from kortravelweather.models import kst_now
from kortravelweather.repository import Base


def test_0072_round_trip_keeps_observations_and_projects_existing_addresses(repo):
    migration = run_path("alembic/versions/0072_alert_states.py")
    assert migration["down_revision"] == "0071_sync_run_dataset_index"
    tables = Base.metadata.tables
    events = tables["weather_alert_events"]
    areas = tables["weather_location_alert_areas"]
    states = tables["weather_alert_states"]
    publish(repo, [source([raw_row()])])
    with repo.engine.begin() as conn, Operations.context(MigrationContext.configure(conn)):
        event_id = conn.scalar(select(events.c.event_id))
        migration["downgrade"]()
        assert not inspect(conn).has_table(areas.name)
        assert not inspect(conn).has_table(states.name)
        assert conn.scalar(select(events.c.event_id)) == event_id
        now = kst_now()
        conn.execute(
            insert(tables["weather_locations"]).values(
                location_id="test-area",
                name="test",
                longitude=128,
                latitude=37,
                created_at=now,
                updated_at=now,
            )
        )
        conn.execute(
            insert(tables["reverse_address_entries"]).values(
                provider_id=VworldKakaoAddressResolver.provider_id,
                target_key="test-area",
                coordinate_key=AddressTarget("test-area", 128, 37).coordinate_key,
                longitude=128,
                latitude=37,
                checked_at=now,
                failures=0,
                status="ok",
                payload={"address": {"legal_dong_code": "5115000000"}},
            )
        )
        migration["upgrade"]()
        assert conn.scalar(select(states.c.last_event_id)) == event_id
        links = list(conn.execute(select(areas.c.location_id, areas.c.area_code, areas.c.scope)))
        assert links and all(link.location_id == "test-area" for link in links)
        migration["downgrade"]()
        migration["upgrade"]()
        assert conn.scalar(select(states.c.last_event_id)) == event_id
        assert set(
            conn.execute(select(areas.c.location_id, areas.c.area_code, areas.c.scope))
        ) == set(links)
